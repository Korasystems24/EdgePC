from loguru import logger

from src.application.geometry_store import GeometryStore
from src.domain.entities.telemetry_packet import TelemetryPacket
from src.domain.ports.radar_adapter import RadarAdapter
from src.domain.ports.telemetry_repository import TelemetryRepository


class IngestionService:
    def __init__(
        self,
        radar_adapter: RadarAdapter,
        repository: TelemetryRepository,
        geometry_store: GeometryStore | None = None,
    ) -> None:
        self._radar_adapter = radar_adapter
        self._repository = repository
        self._geometry_store = geometry_store
        self._log = logger.bind(name="ingestion")

    def raise_if_hung(self) -> None:
        self._radar_adapter.raise_if_hung()

    async def collect_once(self) -> TelemetryPacket:
        packet = await self._radar_adapter.read_packet()
        await self._repository.save(packet)
        self._log.info(
            "Собран и сохранён пакет: avg_level={} mass={} beams={}",
            packet.avg_level,
            packet.mass,
            len(packet.beams),
        )
        if self._geometry_store is not None:
            geometry = self._radar_adapter.latest_geometry()
            if geometry is not None:
                self._geometry_store.put(geometry)
            else:
                problem = self._radar_adapter.latest_geometry_problem()
                if problem is not None:
                    self._geometry_store.put_problem(problem)
        return packet
