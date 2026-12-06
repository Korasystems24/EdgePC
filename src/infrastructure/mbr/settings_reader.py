"""Чтение SRP (точки отсчёта радара) из файла настроек MBR.

WCF GetVessel отдаёт `SensorPosition` = 0, а для отрисовки поверхности нужна
реальная точка установки радара. Она лежит в VesselSettings_tank.xml секции
`SensorsSettings/SensorSettings/SRP` (не в `CameraSettings/Target` — там цель
камеры).

Любой сбой чтения — это `None`, а не исключение: геометрия не должна ронять
сбор телеметрии. Файл перечитывается только когда изменились mtime или размер.
"""

import time
import xml.etree.ElementTree as ET
from pathlib import Path

from loguru import logger

from src.domain.entities.vessel_geometry import Point3
from src.domain.ports.sensor_position_source import SensorPositionSource

WARN_INTERVAL_S = 60.0
SRP_PATH = "SensorsSettings/SensorSettings/SRP"


class MbrSettingsSrpReader(SensorPositionSource):
    def __init__(self, path: Path) -> None:
        self._path = path
        self._stat_key: tuple[int, int] | None = None
        self._cached: Point3 | None = None
        self._last_warn_at: dict[str, float] = {}
        self._log = logger.bind(name="mbr-settings")

    def read(self) -> Point3 | None:
        try:
            stat = self._path.stat()
        except OSError as exc:
            self._warn(
                "missing",
                "Файл настроек MBR не читается ({}): {}",
                self._path,
                exc,
            )
            self._stat_key = None
            self._cached = None
            return None

        stat_key = (stat.st_mtime_ns, stat.st_size)
        if stat_key == self._stat_key:
            return self._cached

        self._stat_key = stat_key
        self._cached = self._parse()
        return self._cached

    def _parse(self) -> Point3 | None:
        try:
            root = ET.parse(self._path).getroot()
        except ET.ParseError as exc:
            self._warn("broken", "Битый XML настроек MBR ({}): {}", self._path, exc)
            return None
        except OSError as exc:
            self._warn(
                "unreadable",
                "Файл настроек MBR не читается ({}): {}",
                self._path,
                exc,
            )
            return None

        node = root.find(SRP_PATH)
        if node is None:
            self._warn(
                "no-srp",
                "В настройках MBR ({}) нет узла {}",
                self._path,
                SRP_PATH,
            )
            return None

        try:
            return Point3(
                x=float(node.findtext("X") or ""),
                y=float(node.findtext("Y") or ""),
                z=float(node.findtext("Z") or ""),
            )
        except (TypeError, ValueError) as exc:
            self._warn(
                "bad-number",
                "SRP в настройках MBR ({}) — не число: {}",
                self._path,
                exc,
            )
            return None

    def _warn(self, key: str, message: str, *args: object) -> None:
        now = time.monotonic()
        last = self._last_warn_at.get(key)
        if last is not None and now - last < WARN_INTERVAL_S:
            return
        self._last_warn_at[key] = now
        self._log.warning(message, *args)
