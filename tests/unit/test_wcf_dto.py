"""Разбор живых ответов WCF прода в DTO и пакет телеметрии (BACKLOG §9 п. 2, §11)."""

from typing import Any

import pytest
from pydantic import ValidationError

from src.domain.enums import BeamStatus
from src.infrastructure.radar.wcf.dto import WCFDataDTO, WCFVesselDTO
from src.infrastructure.radar.wcf.mapping.vessel_mapper import RadarMapper


def test_prod_vessel_parses_64_beams(prod_vessel: dict[str, Any]) -> None:
    vessel = WCFVesselDTO.from_zeep(prod_vessel)

    beams = vessel.first_sensor_beams()
    assert len(beams) == 64
    assert vessel.average_level == pytest.approx(1.7793876552203247)
    assert beams[0].name == "A1"
    assert beams[-1].name == "H8"
    assert beams[0].raw_status == 2048
    assert beams[0].status == [
        BeamStatus.TOO_SHORT,
        BeamStatus.NOT_USED,
        BeamStatus.WEAK_SIGNAL,
    ]


def test_prod_data_parses_mass_and_volume(prod_data: str) -> None:
    data = WCFDataDTO.from_raw(prod_data)

    assert data.mass == pytest.approx(9.162)
    assert data.volume == pytest.approx(10.18)
    assert data.density == pytest.approx(900.0)


def test_prod_data_value_with_colon_is_kept_whole(prod_data: str) -> None:
    # На проде у ключей @gur/@txt в значении есть «:» (путь Windows); разбор
    # по split(":", 2) не должен ломать соседние ключи.
    assert r"0:@gur:C:\Program Files (x86)" in prod_data
    assert WCFDataDTO.from_raw(prod_data).volume == pytest.approx(10.18)


def test_prod_packet_maps_all_beams(
    prod_vessel: dict[str, Any], prod_data: str
) -> None:
    packet = RadarMapper().to_entity(
        WCFVesselDTO.from_zeep(prod_vessel), WCFDataDTO.from_raw(prod_data)
    )

    assert len(packet.beams) == 64
    assert packet.avg_level == pytest.approx(1.7793876552203247)
    assert packet.mass == pytest.approx(9.162)
    assert packet.volume == pytest.approx(10.18)


def test_vessel_without_sensors_is_rejected(prod_vessel: dict[str, Any]) -> None:
    # Как на проде 30.11.2026: GetVessel пришёл с Sensors = None →
    # «Input should be a valid list», тик пропускается (BACKLOG §9 п. 2).
    # Тест фиксирует текущее поведение; менять его — отдельным решением.
    prod_vessel["Sensors"] = None

    with pytest.raises(ValidationError, match="valid list"):
        WCFVesselDTO.from_zeep(prod_vessel)
