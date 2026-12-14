from datetime import UTC, datetime

from src.domain.entities.telemetry_packet import TelemetryPacket
from src.domain.enums import BeamStatus
from src.domain.value_objects.beam import Beam
from src.infrastructure.radar.wcf.dto import WCFBeamDTO, WCFDataDTO, WCFVesselDTO

# Свой код edgepc: MBR считает с неверной крышей (у отключённого луча высота
# больше порога, сбой MBR 10.2.5).
WRONG_ROOF_SENSOR_STATUS = 98
# Свой код edgepc: нули по всем величинам при нормальном статусе датчика.
ZERO_VALUES_SENSOR_STATUS = 99
# Высота отключённого луча (м), выше которой считаем, что крыша задана неверно.
DISABLED_BEAM_HEIGHT_THRESHOLD = 0.01


class RadarMapper:
    def to_entity(self, vessel: WCFVesselDTO, tank_data: WCFDataDTO) -> TelemetryPacket:
        sensor_status = self._resolve_sensor_status(vessel, tank_data)
        values_hidden = sensor_status is not None and sensor_status >= 1

        return TelemetryPacket(
            ts=datetime.now(UTC),
            avg_level=None if values_hidden else vessel.average_level,
            mass=None if values_hidden else tank_data.mass,
            volume=None if values_hidden else tank_data.volume,
            sensor_status=sensor_status,
            beams=self._map_beams(vessel),
        )

    @staticmethod
    def _resolve_sensor_status(
        vessel: WCFVesselDTO, tank_data: WCFDataDTO
    ) -> int | None:
        # Коды Limaco важнее своих: любой >= 1 берём как есть.
        if tank_data.sensor_status is not None and tank_data.sensor_status >= 1:
            return tank_data.sensor_status

        if RadarMapper._has_wrong_roof(vessel):
            return WRONG_ROOF_SENSOR_STATUS

        if tank_data.mass == 0 and tank_data.volume == 0 and vessel.average_level == 0:
            return ZERO_VALUES_SENSOR_STATUS

        return tank_data.sensor_status

    @staticmethod
    def _has_wrong_roof(vessel: WCFVesselDTO) -> bool:
        return any(
            BeamStatus.DISABLED in (beam.status or [])
            and beam.end_point_height is not None
            and beam.end_point_height > DISABLED_BEAM_HEIGHT_THRESHOLD
            for beam in vessel.first_sensor_beams()
        )

    @staticmethod
    def _map_beams(vessel: WCFVesselDTO) -> list[Beam]:
        return [RadarMapper._to_beam(raw) for raw in vessel.first_sensor_beams()]

    @staticmethod
    def _to_beam(raw: WCFBeamDTO) -> Beam:
        return Beam(
            height=raw.end_point_height,
            raw_status=raw.raw_status,
            status=tuple(BeamStatus(s) for s in (raw.status or [])),
        )
