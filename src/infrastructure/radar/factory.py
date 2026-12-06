from loguru import logger

from src.config.enums import RadarSourceType
from src.config.settings import MbrSettings, MockIOSettings, WcfSettings
from src.domain.exceptions import RadarSourceMisconfigured
from src.domain.ports.radar_adapter import RadarAdapter
from src.domain.ports.sensor_position_source import SensorPositionSource
from src.infrastructure.mbr.settings_reader import MbrSettingsSrpReader
from src.infrastructure.radar.mock_adapter import MockRadarAdapter
from src.infrastructure.radar.wcf.mapping.vessel_mapper import RadarMapper
from src.infrastructure.radar.wcf.wcf_client import WCFClient
from src.infrastructure.radar.wcf_adapter import WCFRadarAdapter


def create_radar_adapter(
    source: RadarSourceType,
    *,
    wcf: WcfSettings,
    mock: MockIOSettings,
    mbr: MbrSettings,
) -> RadarAdapter:
    if source == RadarSourceType.MOCK:
        return MockRadarAdapter(delay=mock.delay, fail=mock.fail_rate)

    if source == RadarSourceType.WCF:
        if not wcf.wsdl_url or not wcf.wsdl_url.strip():
            raise RadarSourceMisconfigured("WCF__WSDL_URL не задан")
        return WCFRadarAdapter(
            client=WCFClient(
                wsdl_url=wcf.wsdl_url,
                timeout=wcf.timeout,
                loopback_alias=wcf.loopback_alias,
            ),
            mapper=RadarMapper(),
            srp_source=_create_srp_source(mbr),
        )

    raise RadarSourceMisconfigured(
        f"Неподдерживаемый источник данных: {source}"
    )


def _create_srp_source(mbr: MbrSettings) -> SensorPositionSource | None:
    if mbr.settings_path is None:
        logger.warning(
            "MBR__SETTINGS_PATH не задан: геометрия на backend не отправляется"
        )
        return None
    return MbrSettingsSrpReader(mbr.settings_path)
