from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager

from sqlalchemy.ext.asyncio import AsyncSession


class DatabaseClient(ABC):
    @abstractmethod
    async def init_database(self) -> None: ...

    @abstractmethod
    def session(self) -> AbstractAsyncContextManager[AsyncSession]: ...

    @abstractmethod
    async def run[T](self, work: Callable[[AsyncSession], Awaitable[T]]) -> T:
        """Выполнить работу с БД в своей сессии. Отмена вызывающего не прерывает
        уже начатую SQL-операцию (см. SqliteClient.run)."""
        ...

    @abstractmethod
    async def close(self) -> None: ...
