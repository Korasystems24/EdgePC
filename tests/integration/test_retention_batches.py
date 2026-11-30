"""Очистка порциями (прод 30.11.2026).

После фикса db-lock первая очистка на проде впервые пошла до конца — одной
транзакцией по всем накопленным за месяцы пакетам. Пока она шла (минуты), лок
БД был занят, и новые пакеты не сохранялись. Здесь: очистка стирает порциями,
между порциями запись проходит, неотправленные и свежие пакеты не трогаются.
"""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import func, select, text

from src.application.dispatch.service import DispatchService
from src.domain.entities.telemetry_packet import TelemetryPacket
from src.domain.value_objects.beam import Beam
from src.infrastructure.database.models import TelemetryPacketModel
from src.infrastructure.database.repositories.telemetry_repository import (
    SqlAlchemyTelemetryRepository,
)
from src.infrastructure.database.sqlite_client import SqliteClient

OLD = 1000  # отправлены давно — под очистку
FRESH = 5  # отправлены недавно — оставить
UNSENT = 5  # не отправлены — оставить
BATCH = 50


def _packet() -> TelemetryPacket:
    beams = [Beam(height=1.0, raw_status=0, status=()) for _ in range(64)]
    return TelemetryPacket(
        ts=datetime.now(UTC), avg_level=1.0, mass=1.0, volume=1.0, beams=beams
    )


@pytest.fixture
async def client(tmp_path: Path) -> AsyncIterator[SqliteClient]:
    db = SqliteClient(url=f"sqlite+aiosqlite:///{tmp_path / 'edge.db'}")
    await db.init_database()
    repo = SqlAlchemyTelemetryRepository(db)
    for _ in range(OLD + FRESH + UNSENT):
        await repo.save(_packet())
    async with db.session() as session:
        await session.execute(
            text("UPDATE telemetry_packet SET sent_at = '2000-01-01' WHERE id <= :n"),
            {"n": OLD},
        )
        await session.execute(
            text(
                "UPDATE telemetry_packet SET sent_at = :now WHERE id > :a AND id <= :b"
            ),
            {"now": datetime.now(UTC).isoformat(), "a": OLD, "b": OLD + FRESH},
        )
        await session.commit()
    yield db
    await asyncio.wait_for(db.close(), 15)


def _service(repo: SqlAlchemyTelemetryRepository) -> DispatchService:
    return DispatchService(
        repository=repo,
        events=None,  # pyright: ignore[reportArgumentType]
        gateway=None,  # pyright: ignore[reportArgumentType]
        health=None,  # pyright: ignore[reportArgumentType]
        batch_size=50,
        event_batch_size=50,
        retention_ttl=timedelta(days=7),
        retention_batch_size=BATCH,
        mass_rejection_sample=4,
        quarantine_after_attempts=3,
        isolation_budget=1.0,
    )


async def _count(client: SqliteClient) -> int:
    async with client.session() as session:
        query = select(func.count()).select_from(TelemetryPacketModel)
        return (await session.execute(query)).scalar_one()


async def test_repository_deletes_at_most_limit(client: SqliteClient) -> None:
    repo = SqlAlchemyTelemetryRepository(client)
    cutoff = datetime.now(UTC) - timedelta(days=7)

    assert await repo.delete_sent_older_than(cutoff, limit=BATCH) == BATCH
    assert await _count(client) == OLD + FRESH + UNSENT - BATCH


async def test_service_deletes_only_old_sent_in_batches(client: SqliteClient) -> None:
    repo = SqlAlchemyTelemetryRepository(client)

    progress = await _service(repo).delete_sent_older_than(budget=60)

    assert progress.finished
    assert progress.deleted == OLD
    assert await _count(client) == FRESH + UNSENT
    assert await repo.get_pending_count() == UNSENT


async def test_service_stops_when_budget_is_spent(client: SqliteClient) -> None:
    repo = SqlAlchemyTelemetryRepository(client)

    progress = await _service(repo).delete_sent_older_than(budget=0)

    assert not progress.finished
    assert progress.deleted == BATCH, "за нулевой бюджет — ровно одна порция"
    rest = await _service(repo).delete_sent_older_than(budget=60)
    assert rest.finished
    assert rest.deleted == OLD - BATCH


async def test_writes_pass_between_batches(client: SqliteClient) -> None:
    """Запись нового пакета не ждёт конца всей очистки."""
    repo = SqlAlchemyTelemetryRepository(client)
    retention = asyncio.create_task(_service(repo).delete_sent_older_than(budget=60))
    await asyncio.sleep(0.01)  # очистка уже стирает порции

    await repo.save(_packet())

    assert not retention.done(), "запись ждала, пока очистка сотрёт всё"
    progress = await retention
    assert progress.finished
    assert progress.deleted == OLD
