"""`database is locked` на проде (BACKLOG §2, §3, §9 п. 1).

На проде раз в ~61 мин ежечасная очистка отправленных пакетов зависает, watchdog
перезапускает dispatch, и сразу после этого идёт `database is locked`
(логи edgepc 30.11.2026, docs/plans/edgepc-tests-db-lock.md).

Здесь: файловая SQLite, настоящие SqliteClient и репозиторий. Чужая связь держит
блокировку записи, очистка ждёт её в потоке aiosqlite, а её отменяют — таймаутом
очистки и отменой задачи, как при рестарте воркера.
"""

import asyncio
import sqlite3
import threading
import time
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from loguru import logger
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from src.domain.entities.telemetry_packet import TelemetryPacket
from src.domain.exceptions import TelemetryStorageError
from src.domain.value_objects.beam import Beam
from src.infrastructure.database.repositories.telemetry_repository import (
    SqlAlchemyTelemetryRepository,
)
from src.infrastructure.database.sqlite_client import SqliteClient

RETENTION_TIMEOUT_S = 1.0  # на проде retention_timeout = 5 с; здесь ужато
GRACE_S = 0.5


def _packet() -> TelemetryPacket:
    beams = [Beam(height=1.0, raw_status=0, status=()) for _ in range(64)]
    return TelemetryPacket(
        ts=datetime.now(UTC), avg_level=1.0, mass=1.0, volume=1.0, beams=beams
    )


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "edge.db"


@pytest.fixture
async def client(db_path: Path) -> AsyncIterator[SqliteClient]:
    db = SqliteClient(url=f"sqlite+aiosqlite:///{db_path}")
    await db.init_database()
    repo = SqlAlchemyTelemetryRepository(db)
    for _ in range(20):
        await repo.save(_packet())
    async with db.session() as session:
        await session.execute(
            text("UPDATE telemetry_packet SET sent_at = '2000-01-01'")
        )
        await session.commit()
    yield db
    await asyncio.wait_for(db.close(), 10)


FOREIGN_HOLD_S = 3.0


@pytest.fixture
def foreign_writer(db_path: Path) -> Iterator[threading.Thread]:
    """Чужой писатель в своём потоке держит блокировку записи FOREIGN_HOLD_S секунд
    (как другая связь, зависшая в транзакции), потом коммитит."""
    locked = threading.Event()

    def hold() -> None:
        conn = sqlite3.connect(db_path, timeout=0, isolation_level=None)
        try:
            conn.execute("BEGIN IMMEDIATE")
            locked.set()
            time.sleep(FOREIGN_HOLD_S)
            conn.execute("COMMIT")
        finally:
            conn.close()

    thread = threading.Thread(target=hold, daemon=True)
    thread.start()
    assert locked.wait(5), "чужой писатель не взял блокировку"
    yield thread
    thread.join(FOREIGN_HOLD_S + 5)


async def _retention(repo: SqlAlchemyTelemetryRepository) -> int:
    # Как DispatchWorker._clear_ttl: очистка под asyncio.timeout.
    async with asyncio.timeout(RETENTION_TIMEOUT_S):
        return await repo.delete_sent_older_than(datetime.now(UTC) + timedelta(days=1))


async def test_retention_timeout_ends_retention_in_time(
    client: SqliteClient, foreign_writer: threading.Thread
) -> None:
    """Таймаут очистки обязан её закончить; иначе dispatch висит и его рестартят."""
    repo = SqlAlchemyTelemetryRepository(client)
    started = time.monotonic()
    task = asyncio.create_task(_retention(repo))

    done, _ = await asyncio.wait({task}, timeout=RETENTION_TIMEOUT_S + GRACE_S)

    assert task in done, (
        f"очистка не закончилась через {time.monotonic() - started:.1f} с "
        f"при таймауте {RETENTION_TIMEOUT_S} с"
    )
    with pytest.raises(TimeoutError):
        task.result()


async def test_cancelled_retention_returns_connection_and_db_stays_writable(
    client: SqliteClient, foreign_writer: threading.Thread, db_path: Path
) -> None:
    """После отмены очистки (рестарт воркера) соединение возвращается в пул,
    лок сессии свободен, запись пакетов проходит."""
    repo = SqlAlchemyTelemetryRepository(client)
    task = asyncio.create_task(_retention(repo))
    await asyncio.sleep(RETENTION_TIMEOUT_S + GRACE_S)
    task.cancel()  # watchdog: рестарт dispatch
    await asyncio.wait({task}, timeout=2)
    await asyncio.to_thread(
        foreign_writer.join, FOREIGN_HOLD_S + 5
    )  # чужая блокировка ушла

    assert task.done(), "отменённая очистка не завершилась"
    # Запись ждёт, пока доделается начатая очистка, и обязана пройти.
    async with asyncio.timeout(10):
        await repo.save(_packet())
    assert not client._session_lock.locked(), "лок сессии остался захваченным"  # pyright: ignore[reportPrivateUsage]
    assert client.engine.pool.checkedout() == 0, (  # pyright: ignore[reportAttributeAccessIssue]
        f"соединение не вернулось в пул: {client.engine.pool.status()}"
    )
    probe = sqlite3.connect(db_path, timeout=0)
    try:
        probe.execute("BEGIN IMMEDIATE")
        probe.execute("ROLLBACK")
    finally:
        probe.close()


async def test_abandoned_operation_error_is_logged(client: SqliteClient) -> None:
    """Ошибка операции, которую доделали в фоне после отмены вызывающего,
    попадает в лог, а не теряется."""
    messages: list[str] = []
    sink_id = logger.add(lambda m: messages.append(str(m)), level="ERROR")
    started = asyncio.Event()

    async def work(_session: AsyncSession) -> None:
        started.set()
        await asyncio.sleep(0.2)
        raise RuntimeError("сбой после отмены")

    try:
        caller = asyncio.create_task(client.run(work))
        await started.wait()
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
        await asyncio.sleep(0.5)
    finally:
        logger.remove(sink_id)

    assert any("сбой после отмены" in m for m in messages), messages


async def test_cancelled_caller_without_timeout_does_not_hang(
    client: SqliteClient, foreign_writer: threading.Thread, db_path: Path
) -> None:
    """Отмена воркера watchdog'ом (без таймаута) посреди SQL, ждущего чужую
    блокировку: вызывающий отпускается сразу, БД после этого пишется."""
    repo = SqlAlchemyTelemetryRepository(client)
    caller = asyncio.create_task(
        repo.delete_sent_older_than(datetime.now(UTC) + timedelta(days=1))
    )
    await asyncio.sleep(0.5)  # SQL уже ждёт блокировку в потоке aiosqlite
    started = time.monotonic()
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller
    assert time.monotonic() - started < GRACE_S, "отмена не отпустила вызывающего"

    await asyncio.to_thread(foreign_writer.join, FOREIGN_HOLD_S + 5)
    async with asyncio.timeout(10):
        await repo.save(_packet())
    assert client.engine.pool.checkedout() == 0, client.engine.pool.status()  # pyright: ignore[reportAttributeAccessIssue]


async def test_lock_longer_than_busy_timeout_recovers(db_path: Path) -> None:
    """Чужая блокировка дольше busy_timeout (5 с): операция честно получает
    `database is locked`, а после освобождения БД всё снова пишется — без
    зависаний и брошенных соединений (продовый симптом)."""
    db = SqliteClient(url=f"sqlite+aiosqlite:///{db_path}")
    await db.init_database()
    repo = SqlAlchemyTelemetryRepository(db)
    released = threading.Event()

    def hold() -> None:
        conn = sqlite3.connect(db_path, timeout=0, isolation_level=None)
        try:
            conn.execute("BEGIN IMMEDIATE")
            released.wait(15)
            conn.execute("COMMIT")
        finally:
            conn.close()

    holder = threading.Thread(target=hold, daemon=True)
    holder.start()
    await asyncio.sleep(0.2)
    try:
        with pytest.raises(TelemetryStorageError, match="database is locked"):
            async with asyncio.timeout(10):
                await repo.save(_packet())
    finally:
        released.set()
        await asyncio.to_thread(holder.join, 10)

    async with asyncio.timeout(10):
        await repo.save(_packet())
    assert db.engine.pool.checkedout() == 0, db.engine.pool.status()  # pyright: ignore[reportAttributeAccessIssue]
    await asyncio.wait_for(db.close(), 10)
