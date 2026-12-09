from abc import ABC, abstractmethod

from src.domain.entities.telemetry_packet import TelemetryPacket
from src.domain.entities.vessel_geometry import VesselGeometry


class RadarAdapter(ABC):
    @abstractmethod
    async def read_packet(self) -> TelemetryPacket: ...

    def latest_geometry(self) -> VesselGeometry | None:
        """Геометрия, прочитанная вместе с последним пакетом, если источник её даёт."""
        return None

    def latest_geometry_problem(self) -> str | None:
        """Почему геометрии нет, если источник её не отдал."""
        return None

    def raise_if_hung(self) -> None:
        return None

    async def close(self) -> None:
        return None
