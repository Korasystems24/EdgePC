from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from sqlite3 import Connection as SQLite3Connection
from typing import TYPE_CHECKING, Any

from alembic.util.exc import CommandError
from loguru import logger
from sqlalchemy import event, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import (
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import ConnectionPoolEntry, StaticPool

from src.domain.exceptions import StorageError
from src.infrastructure.database.base_client import DatabaseClient
from src.infrastructure.database.migrations import upgrade_schema

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

# Две записи SQLite всё равно сериализует, поэтому второй транзакции нужно дать
# дождаться писателя вместо немедленного "database is locked".
SQLITE_BUSY_TIMEOUT_MS = 5000

# Durability дороже скорости: один INSERT в 5 секунд позволяет синхронизировать
# WAL на каждом commit.
SQLITE_SYNCHRONOUS = "FULL"

# Сколько ждать при закрытии клиента операции, которые доделываются в фоне после
# отмены вызывающего: дольше busy_timeout они не висят.
SQLITE_BACKGROUND_GRACE_S = SQLITE_BUSY_TIMEOUT_MS / 1000 + 5


def _log_abandoned_result(task: asyncio.Task[Any]) -> None:
    """Итог операции, которую доделали в фоне после отмены вызывающего.

    Без этого ошибка такой операции терялась бы в «Task exception was never
    retrieved», а успех — молча.
    """
    if task.cancelled():
        logger.warning("Операция с БД после отмены вызывающего была отменена")
        return
    error = task.exception()
    if error is not None:
        logger.error("Операция с БД после отмены вызывающего упала: {}", error)
    else:
        logger.info("Операция с БД доделана в фоне после отмены вызывающего")


class SqliteClient(DatabaseClient):
    def __init__(
        self,
        url: str,
        echo: bool = False,
        echo_pool: bool = False,
    ):
        is_memory = ":memory:" in url
        self._ensure_db_dir_exists(url, is_memory)

        if is_memory:
            self.engine = create_async_engine(
                url=url,
                echo=echo,
                echo_pool=echo_pool,
                poolclass=StaticPool,
                connect_args={"check_same_thread": False},
            )
        else:
            self.engine = create_async_engine(
                url=url,
                echo=echo,
                echo_pool=echo_pool,
            )

        self._register_per_connection_pragmas()
        self._session_lock = asyncio.Lock()
        self._background: set[asyncio.Task[object]] = set()
        self.session_factory: async_sessionmaker[AsyncSession] = async_sessionmaker(
            bind=self.engine,
            autoflush=False,
            autocommit=False,
            expire_on_commit=False,
        )

    @staticmethod
    def _ensure_db_dir_exists(url: str, is_memory: bool) -> None:
        if is_memory:
            return
        database = make_url(url).database
        if not database:
            return
        try:
            Path(database).parent.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            raise StorageError(
                f"Не удалось создать каталог БД {Path(database).parent}: {e}"
            ) from e

    def _register_per_connection_pragmas(self) -> None:
        event.listen(self.engine.sync_engine, "connect", self._apply_sqlite_pragmas)

    @staticmethod
    def _apply_sqlite_pragmas(
        dbapi_connection: SQLite3Connection,
        _connection_record: ConnectionPoolEntry,
    ) -> None:
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute(f"PRAGMA synchronous={SQLITE_SYNCHRONOUS};")
            cursor.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS};")
            cursor.execute("PRAGMA foreign_keys=ON;")
        finally:
            cursor.close()

    async def init_database(self) -> None:
        try:
            async with self.engine.connect() as conn:
                await conn.execute(text("PRAGMA journal_mode=WAL;"))
                await conn.commit()
            # begin() коммитит alembic_version: у SQLite DDL живёт вне транзакции,
            # и без commit SQLAlchemy 2 откатывает только строку версии.
            async with self.engine.begin() as conn:
                await conn.run_sync(upgrade_schema)
        except (SQLAlchemyError, CommandError) as e:
            raise StorageError(f"Не удалось инициализировать SQLite: {e}") from e

    @asynccontextmanager
    async def session(self) -> AsyncGenerator[AsyncSession, None]:
        async with self._session_lock, self.session_factory() as session:
            yield session

    async def run[T](self, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        """Работа с БД в отдельной задаче, вызывающий ждёт её через shield.

        Отмена посреди SQL-операции (таймаут очистки, рестарт воркера watchdog'ом)
        ломает связку SQLAlchemy + aiosqlite: соединение объявляется испорченным,
        его закрытие встаёт в очередь занятого потока aiosqlite, event loop
        зависает, а брошенное соединение держит блокировку записи — отсюда
        `database is locked` на проде (tests/integration/test_sqlite_lock.py).
        Поэтому отмена сюда не доходит: вызывающий получает CancelledError/
        TimeoutError сразу, а начатая операция завершается в фоне (не дольше
        busy_timeout) и возвращает соединение в пул.
        """
        task: asyncio.Task[T] = asyncio.ensure_future(self._run_in_session(work))
        self._background.add(task)  # pyright: ignore[reportArgumentType]
        task.add_done_callback(self._background.discard)  # pyright: ignore[reportArgumentType]
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            # Вызывающий ушёл; итог фоновой операции больше никто не прочтёт.
            task.add_done_callback(_log_abandoned_result)
            raise

    async def _run_in_session[T](
        self, work: Callable[[AsyncSession], Awaitable[T]]
    ) -> T:
        async with self.session() as session:
            return await work(session)

    async def close(self) -> None:
        if self._background:
            _, pending = await asyncio.wait(
                set(self._background), timeout=SQLITE_BACKGROUND_GRACE_S
            )
            if pending:
                logger.error(
                    "При закрытии БД не доделано фоновых операций: {} "
                    "(отменятся при выходе; последние записи могли потеряться)",
                    len(pending),
                )
        await self.engine.dispose()
