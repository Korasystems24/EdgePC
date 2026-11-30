"""Что происходит с операцией БД, если вызывающего отменили (фикс db-lock).

SqliteClient.run доделывает начатую операцию в фоне (docs/plans/edgepc-tests-db-lock.md,
notes/db-lock-critique.md п. 2–5). Здесь проверяется, что для каждой записи это
даёт ровно один результат — без потери и без дубля, — что операция из очереди
за локом тоже выполняется ровно один раз, и что close() не висит.
"""

import asyncio
import sqlite3
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path

import pytest
from loguru import logger
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.entities.edge_event import EdgeEvent
from src.domain.entities.telemetry_packet import TelemetryPacket
from src.domain.value_objects.beam import Beam
from src.infrastructure.database import sqlite_client
from src.infrastructure.database.models import EventOutboxModel, TelemetryPacketModel
from src.infrastructure.database.repositories.event_repository import (
    SqlAlchemyEventRepository,
)
from src.infrastructure.database.repositories.telemetry_repository import (
    SqlAlchemyTelemetryRepository,
)
from src.infrastructure.database.sqlite_client import SqliteClient

HOLD_S = 2.0  # чужая блокировка, меньше busy_timeout (5 с)


def _packet() -> TelemetryPacket:
    beams = [Beam(height=1.0, raw_status=0, status=()) for _ in range(64)]
    return TelemetryPacket(
        ts=datetime.now(UTC), avg_level=1.0, mass=1.0, volume=1.0, beams=beams
    )


@pytest.fixture
async def client(tmp_path: Path) -> AsyncIterator[SqliteClient]:
    db = SqliteClient(url=f"sqlite+aiosqlite:///{tmp_path / 'edge.db'}")
    await db.init_database()
    yield db
    await asyncio.wait_for(db.close(), 15)


def _db_path(client: SqliteClient) -> str:
    path = client.engine.url.database
    assert path
    return path


def _hold_write_lock(path: str, seconds: float) -> threading.Thread:
    """Чужой писатель в своём потоке держит блокировку записи `seconds` секунд."""
    locked = threading.Event()

    def hold() -> None:
        conn = sqlite3.connect(path, timeout=0, isolation_level=None)
        try:
            conn.execute("BEGIN IMMEDIATE")
            locked.set()
            time.sleep(seconds)
            conn.execute("COMMIT")
        finally:
            conn.close()

    thread = threading.Thread(target=hold, daemon=True)
    thread.start()
    assert locked.wait(5), "чужой писатель не взял блокировку"
    return thread


async def _cancel_while_waiting_for_lock(
    client: SqliteClient, operation: Callable[[], Awaitable[object]]
) -> None:
    """Запустить операцию, пока БД заблокирована чужим писателем, отменить
    вызывающего, дождаться снятия блокировки и фонового завершения."""
    holder = _hold_write_lock(_db_path(client), HOLD_S)
    caller = asyncio.ensure_future(operation())
    await asyncio.sleep(0.3)  # SQL уже ждёт блокировку
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    await asyncio.to_thread(holder.join, HOLD_S + 5)
    await asyncio.sleep(0.3)  # фоновая операция доделывается после снятия блокировки
    assert client.engine.pool.checkedout() == 0, client.engine.pool.status()  # pyright: ignore[reportAttributeAccessIssue]


async def _scalar(client: SqliteClient, query: object) -> int:
    async with client.session() as session:
        return (await session.execute(query)).scalar_one()  # pyright: ignore[reportArgumentType]


async def _saved_ids(repo: SqlAlchemyTelemetryRepository, n: int) -> list[int]:
    for _ in range(n):
        await repo.save(_packet())
    return [p.id for p in await repo.get_pending(limit=100)]


async def test_cancelled_save_writes_packet_exactly_once(client: SqliteClient) -> None:
    repo = SqlAlchemyTelemetryRepository(client)

    await _cancel_while_waiting_for_lock(client, lambda: repo.save(_packet()))

    count = select(func.count()).select_from(TelemetryPacketModel)
    assert await _scalar(client, count) == 1, "пакет потерян или записан дважды"


async def test_cancelled_set_sent_marks_once(client: SqliteClient) -> None:
    repo = SqlAlchemyTelemetryRepository(client)
    ids = await _saved_ids(repo, 3)

    await _cancel_while_waiting_for_lock(client, lambda: repo.set_sent(ids))

    assert await repo.get_pending_count() == 0, "пометка «отправлено» потерялась"


async def test_cancelled_update_rejected_counts_attempt_once(
    client: SqliteClient,
) -> None:
    repo = SqlAlchemyTelemetryRepository(client)
    ids = await _saved_ids(repo, 2)

    await _cancel_while_waiting_for_lock(
        client, lambda: repo.update_rejected(ids, quarantine_after=3)
    )

    attempts = select(func.sum(TelemetryPacketModel.attempts))
    assert await _scalar(client, attempts) == 2, "попытка засчитана не ровно один раз"


async def test_cancelled_event_save_writes_once(client: SqliteClient) -> None:
    events = SqlAlchemyEventRepository(client)

    await _cancel_while_waiting_for_lock(
        client, lambda: events.save(EdgeEvent.radar_down(reason="тест"))
    )

    count = select(func.count()).select_from(EventOutboxModel)
    assert await _scalar(client, count) == 1, "событие потеряно или записано дважды"


async def test_cancelled_while_queued_behind_lock_runs_once_later(
    client: SqliteClient,
) -> None:
    """Операция, отменённая ещё в очереди за локом сессии (SQL не начат),
    тоже выполняется позже ровно один раз и ничего не вешает."""
    repo = SqlAlchemyTelemetryRepository(client)
    release = asyncio.Event()

    async def hold_session(_session: AsyncSession) -> None:
        await release.wait()

    holder = asyncio.ensure_future(client.run(hold_session))
    await asyncio.sleep(0.05)
    caller = asyncio.ensure_future(repo.save(_packet()))
    await asyncio.sleep(0.05)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller

    release.set()
    await holder
    await asyncio.sleep(0.3)

    count = select(func.count()).select_from(TelemetryPacketModel)
    assert await _scalar(client, count) == 1


async def test_close_does_not_hang_and_reports_unfinished(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """close() ждёт фоновые операции не дольше отведённого и пишет, сколько
    не доделано (критика п. 1, 4)."""
    monkeypatch.setattr(sqlite_client, "SQLITE_BACKGROUND_GRACE_S", 0.3)
    db = SqliteClient(url=f"sqlite+aiosqlite:///{tmp_path / 'edge.db'}")
    await db.init_database()
    messages: list[str] = []
    sink_id = logger.add(lambda m: messages.append(str(m)), level="ERROR")
    release = asyncio.Event()

    async def slow(_session: AsyncSession) -> None:
        await release.wait()

    caller = asyncio.ensure_future(db.run(slow))
    await asyncio.sleep(0.05)
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    try:
        started = time.monotonic()
        await asyncio.wait_for(db.close(), 5)
        assert time.monotonic() - started < 2, "close() ждал дольше отведённого"
    finally:
        logger.remove(sink_id)
        release.set()
        await asyncio.sleep(0.1)

    assert any("не доделано фоновых операций: 1" in m for m in messages), messages
