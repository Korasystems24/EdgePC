import asyncio
import time

from src.application.dispatch.service import DispatchService
from src.application.tick_worker import TickWorker
from src.config.settings import DispatchSettings
from src.domain.exceptions import (
    DispatchMisconfigured,
    NetworkUnavailable,
    StorageError,
)

NETWORK_LOG_KEY = "network"
RETENTION_LOG_KEY = "retention"


class DispatchWorker(TickWorker):
    def __init__(
        self,
        name: str,
        service: DispatchService,
        settings: DispatchSettings,
        heartbeat_max_silence: float,
    ) -> None:
        super().__init__(
            name=name,
            interval=settings.interval,
            heartbeat_max_silence=heartbeat_max_silence,
        )
        self._service = service
        self._settings = settings
        self._retention_deadline: float = 0.0
        self._retention_deleted = 0
        self._network_unavailable = False

    def _on_started(self) -> None:
        self._set_retention_deadline()

    async def _safe_tick(self) -> None:
        sent: int | None = None
        try:
            async with asyncio.timeout(self._settings.tick_deadline):
                sent = await self._service.dispatch_once()
        except TimeoutError:
            self._on_network_unavailable(
                NetworkUnavailable("тик отправки превысил дедлайн")
            )
        except NetworkUnavailable as e:
            self._on_network_unavailable(e)
        except DispatchMisconfigured as e:
            self._stop_misconfigured(e, fallback="dispatch misconfigured")
            return
        except StorageError as e:
            self._fail("ERROR", "Ошибка хранилища: {}", e)
            return
        else:
            self._on_success(sent)

        await self._clear_ttl()

    def _on_success(self, sent: int) -> None:
        if self._network_unavailable:
            self._network_unavailable = False
            self._log_throttle.clear(NETWORK_LOG_KEY)
            if sent:
                self._log.info("Сеть восстановилась, отправлено {} пакетов", sent)
            else:
                self._log.info("Сеть восстановилась")
        elif sent:
            self._log.info("Отправлено {} пакетов", sent)
        self._reset_failures()

    def _on_network_unavailable(self, error: NetworkUnavailable) -> None:
        """Оффлайн — штатный режим: пакеты копятся в outbox, счётчик сбоев не
        растёт (он про нашу сторону, а не про канал)."""
        self._network_unavailable = True
        if not self._log_throttle.allows(NETWORK_LOG_KEY):
            return
        self._log.warning("Сети нет, пакеты копятся в outbox: {}", error)

    async def _clear_ttl(self) -> None:
        if time.monotonic() <= self._retention_deadline:
            return
        timeout = self._settings.retention_timeout
        try:
            async with asyncio.timeout(timeout):
                # Бюджет вдвое меньше таймаута: последняя порция успевает
                # закончиться до него.
                progress = await self._service.delete_sent_older_than(timeout / 2)
        except TimeoutError:
            self._log.error(
                "Ретенция превысила таймаут, повтор через {}",
                self._settings.retention_retry,
            )
            self._set_retention_deadline(retry=True)
            return
        except StorageError as e:
            self._log.error("Не удалось удалить отправленные пакеты: {}", e)
            self._set_retention_deadline(retry=True)
            return
        self._retention_deleted += progress.deleted
        if not progress.finished:
            # Старых пакетов много (накопились): продолжаем на следующем тике,
            # каждый раз отдавая БД записи между порциями.
            if not self._log_throttle.allows(RETENTION_LOG_KEY):
                return
            self._log.info(
                "Очистка: удалено {} отправленных пакетов, продолжу на следующем тике",
                self._retention_deleted,
            )
            return
        self._log.info(
            "Удалены отправленные пакеты: {}, установлен новый дедлайн",
            self._retention_deleted,
        )
        self._retention_deleted = 0
        self._log_throttle.clear(RETENTION_LOG_KEY)
        self._set_retention_deadline()

    def _set_retention_deadline(self, *, retry: bool = False) -> None:
        pause = (
            self._settings.retention_retry
            if retry
            else self._settings.retention_interval
        )
        self._retention_deadline = time.monotonic() + pause.total_seconds()
