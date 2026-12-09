import asyncio
from concurrent.futures import CancelledError as FuturesCancelledError
from concurrent.futures import Future, ThreadPoolExecutor
from typing import cast

from loguru import logger
from pydantic_core import ValidationError
from requests import RequestException
from zeep.exceptions import Error as ZeepError

from src.domain.entities.telemetry_packet import TelemetryPacket
from src.domain.entities.vessel_geometry import VesselGeometry
from src.domain.exceptions import (
    RadarDataInvalid,
    RadarSourceError,
    RadarSourceHung,
    RadarSourceMisconfigured,
    RadarSourceUnavailable,
)
from src.domain.ports.radar_adapter import RadarAdapter
from src.domain.ports.sensor_position_source import SensorPositionSource
from src.infrastructure.radar.wcf.dto import WCFDataDTO, WCFVesselDTO
from src.infrastructure.radar.wcf.exceptions import (
    ClientNotInitialized,
    RadarCatalogNotReady,
    RadarSelectionError,
    ValueRadarError,
)
from src.infrastructure.radar.wcf.geometry_dto import WCFGeometryDTO
from src.infrastructure.radar.wcf.mapping.vessel_mapper import RadarMapper
from src.infrastructure.radar.wcf.selector import WCFResourceSelector
from src.infrastructure.radar.wcf.wcf_client import WCFClient

SUPPORTED_VESSEL_TYPES = ("Rectangular", "Round", "Star")


def _read_vessel_type(raw_vessel: object) -> str | None:
    """Тип сосуда до разбора размеров: у неподдержанного типа их набор другой."""
    if isinstance(raw_vessel, dict):
        value = cast(dict[str, object], raw_vessel).get("VesselType")
    else:
        value = getattr(raw_vessel, "VesselType", None)
    return value if isinstance(value, str) and value else None


class WCFRadarAdapter(RadarAdapter):
    def __init__(
        self,
        client: WCFClient,
        mapper: RadarMapper,
        srp_source: SensorPositionSource | None = None,
    ) -> None:
        self._client = client
        self._mapper = mapper
        self._srp_source = srp_source
        self._park_name: str | None = None
        self._vessel_name: str | None = None
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="wcf")
        self._in_flight: Future[TelemetryPacket] | None = None
        self._latest_geometry: VesselGeometry | None = None
        self._latest_geometry_problem: str | None = None

    def latest_geometry(self) -> VesselGeometry | None:
        return self._latest_geometry

    def latest_geometry_problem(self) -> str | None:
        return self._latest_geometry_problem

    def raise_if_hung(self) -> None:
        if self._in_flight is not None and not self._in_flight.done():
            raise RadarSourceHung(
                "источник не вернул управление после дедлайна тика"
            )

    def _ensure_ready(self) -> None:
        if not self._client.is_initialized:
            self._client.initialize()
        if self._park_name is not None and self._vessel_name is not None:
            return

        park_name, vessel_name = WCFResourceSelector(self._client).select()
        self._park_name = park_name
        self._vessel_name = vessel_name

    def _read_packet_sync(self) -> TelemetryPacket:
        self._ensure_ready()
        assert self._park_name is not None
        assert self._vessel_name is not None

        raw_vessel = self._client.get_vessel(self._park_name, self._vessel_name)
        self._read_geometry(raw_vessel)
        vessel = WCFVesselDTO.from_zeep(raw_vessel)

        raw_data = self._client.get_data()
        tank_data = WCFDataDTO.from_raw(raw_data)

        return self._mapper.to_entity(vessel, tank_data)

    def _read_geometry(self, raw_vessel: object) -> None:
        """Геометрия — необязательное дополнение к телеметрии: любой сбой гасим
        здесь, чтобы пакет всё равно ушёл. Вместо геометрии запоминаем причину."""
        try:
            if self._srp_source is None:
                self._set_problem("путь к файлу настроек MBR не задан")
                return
            srp = self._srp_source.read()
            if srp is None:
                self._set_problem(
                    "положение датчика (SRP) из настроек MBR не прочитано"
                )
                return
            vessel_type = _read_vessel_type(raw_vessel)
            if vessel_type is not None and vessel_type not in SUPPORTED_VESSEL_TYPES:
                self._set_problem(
                    f"тип сосуда {vessel_type} пока не поддерживается"
                )
                return
            geometry = WCFGeometryDTO.from_zeep(raw_vessel).to_entity(srp)
        except Exception as exc:
            self._set_problem(
                f"геометрия MBR не разобрана: {type(exc).__name__}"
            )
            return
        self._latest_geometry = geometry
        self._latest_geometry_problem = None

    def _set_problem(self, reason: str) -> None:
        if reason != self._latest_geometry_problem:
            logger.warning(
                "Геометрия недоступна, телеметрия идёт без неё: {}",
                reason,
            )
        self._latest_geometry = None
        self._latest_geometry_problem = reason

    async def read_packet(self) -> TelemetryPacket:
        try:
            return await self._read_packet_in_executor()
        except asyncio.CancelledError:
            raise
        except FuturesCancelledError:
            raise
        except ClientNotInitialized as e:
            raise RadarSourceUnavailable(str(e)) from e
        except (RequestException, ZeepError) as e:
            raise RadarSourceUnavailable(
                f"WCF недоступен: {e}"
            ) from e
        except RadarCatalogNotReady as e:
            raise RadarSourceUnavailable(str(e)) from e
        except RadarSelectionError as e:
            raise RadarSourceMisconfigured(str(e)) from e
        except (ValidationError, ValueRadarError) as e:
            raise RadarDataInvalid(
                f"Некорректные данные от WCF: {e}"
            ) from e
        except RadarSourceError:
            raise
        except Exception as e:
            raise RadarSourceUnavailable(
                f"неожиданная ошибка источника: {e}"
            ) from e

    async def _read_packet_in_executor(self) -> TelemetryPacket:
        self._in_flight = self._executor.submit(self._read_packet_sync)
        try:
            return await asyncio.wrap_future(self._in_flight)
        finally:
            if self._in_flight.done():
                self._in_flight = None

    async def close(self) -> None:
        self._executor.shutdown(wait=False, cancel_futures=True)
        self._client.close()
