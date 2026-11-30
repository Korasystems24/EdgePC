"""Очистка после сбоя не повторяется каждый тик (критика db-lock, п. 3)."""

import asyncio
import time
from datetime import timedelta

import pytest

from src.application.dispatch.worker import DispatchWorker
from src.config.settings import DispatchSettings
from src.domain.exceptions import StorageError


class _SlowRetention:
    def __init__(self, *, fail: bool = False) -> None:
        self.calls = 0
        self._fail = fail

    async def delete_sent_older_than(self) -> int:
        self.calls += 1
        if self._fail:
            raise StorageError("database is locked")
        await asyncio.sleep(1)  # дольше retention_timeout
        return 0


def _worker(service: _SlowRetention) -> DispatchWorker:
    settings = DispatchSettings(retention_timeout=0.05)
    worker = DispatchWorker(
        name="dispatch",
        service=service,  # pyright: ignore[reportArgumentType]
        settings=settings,
        heartbeat_max_silence=60,
    )
    worker._retention_deadline = 0.0  # pyright: ignore[reportPrivateUsage]
    return worker


@pytest.mark.parametrize("fail", [False, True], ids=["таймаут", "ошибка БД"])
async def test_failed_retention_waits_retry_pause(fail: bool) -> None:
    service = _SlowRetention(fail=fail)
    worker = _worker(service)

    await worker._clear_ttl()  # pyright: ignore[reportPrivateUsage]
    await (
        worker._clear_ttl()
    )  # следующий тик сразу же  # pyright: ignore[reportPrivateUsage]

    assert service.calls == 1, "после сбоя очистка повторилась на следующем тике"
    left = worker._retention_deadline - time.monotonic()  # pyright: ignore[reportPrivateUsage]
    retry = DispatchSettings().retention_retry.total_seconds()
    assert retry - 5 < left <= retry, (
        f"до повтора {left:.0f} с, ожидалось ~{retry:.0f} с"
    )
    assert DispatchSettings().retention_retry < timedelta(hours=1)


class _FastRetention:
    def __init__(self) -> None:
        self.calls = 0

    async def delete_sent_older_than(self) -> int:
        self.calls += 1
        return 3


async def test_successful_retention_keeps_hourly_interval() -> None:
    service = _FastRetention()
    worker = _worker(service)  # pyright: ignore[reportArgumentType]

    await worker._clear_ttl()  # pyright: ignore[reportPrivateUsage]
    await worker._clear_ttl()  # pyright: ignore[reportPrivateUsage]

    assert service.calls == 1
    left = worker._retention_deadline - time.monotonic()  # pyright: ignore[reportPrivateUsage]
    hour = DispatchSettings().retention_interval.total_seconds()
    assert hour - 5 < left <= hour, f"до следующей очистки {left:.0f} с, ожидался час"
