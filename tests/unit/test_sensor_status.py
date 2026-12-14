"""Статус датчика в пакете телеметрии.

Edge-agent docs/plans/sensor-status-alarm.md, шаг 3.
`sensor_status` — ключ `status` из WCF `GetData`: 0 норма, 1 нет обмена с MBR,
2 нет связи RS485, 3 оба. Свои коды edgepc при `status` = 0 (или без ключа):
98 — MBR считает с неверной крышей (у отключённого луча высота > 0.01 м,
сбой MBR 10.2.5); 99 — нули при норме (mass = v = AverageLevel = 0).
Коды Limaco 1–3 важнее 98, 98 важнее 99.
При коде >= 1 avg_level/mass/volume = None, лучи как есть.
"""

import copy
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from src.config.settings import HttpTransportSettings
from src.domain.entities.telemetry_packet import TelemetryPacket
from src.domain.enums import BeamStatus
from src.domain.value_objects.beam import Beam
from src.infrastructure.database.repositories.telemetry_repository import (
    SqlAlchemyTelemetryRepository,
)
from src.infrastructure.database.sqlite_client import SqliteClient
from src.infrastructure.network.http_gateway import HttpGateway
from src.infrastructure.radar.wcf.dto import WCFDataDTO, WCFVesselDTO
from src.infrastructure.radar.wcf.mapping.vessel_mapper import RadarMapper
from tests.conftest import _soap_result, _to_value
from tests.unit.test_geometry_dispatch import _assert_matches, _schema

FIXTURES = Path(__file__).parent.parent / "fixtures"
LOW = FIXTURES / "wcf-prod-2026-12-09-low"


def _vessel(path: Path) -> dict[str, Any]:
    return _to_value(_soap_result(path, "GetVesselResult"))


def _data(path: Path) -> str:
    return _soap_result(path, "GetDataResult").text or ""


def _set_key(raw: str, key: str, value: str) -> str:
    """Заменяет значение ключа `0:<key>:` в сырой строке GetData."""
    lines = raw.splitlines()
    prefix = f"0:{key}:"
    hits = [i for i, line in enumerate(lines) if line.startswith(prefix)]
    assert len(hits) == 1, key
    lines[hits[0]] = prefix + value
    return "\n".join(lines)


def _drop_key(raw: str, key: str) -> str:
    prefix = f"0:{key}:"
    return "\n".join(line for line in raw.splitlines() if not line.startswith(prefix))


def _map(vessel: dict[str, Any], data: str) -> TelemetryPacket:
    return RadarMapper().to_entity(
        WCFVesselDTO.from_zeep(vessel), WCFDataDTO.from_raw(data)
    )


def _beams(vessel: dict[str, Any]) -> list[dict[str, Any]]:
    return vessel["Sensors"]["SensorCalculatedData"][0]["Beams"]["BeamCalculatedData"]


def _disabled(vessel: dict[str, Any]) -> list[dict[str, Any]]:
    return [b for b in _beams(vessel) if BeamStatus.DISABLED.value in b["BeamStatus"]]


def _assert_fault(packet: TelemetryPacket, code: int) -> None:
    assert packet.sensor_status == code
    assert packet.avg_level is None
    assert packet.mass is None
    assert packet.volume is None
    assert len(packet.beams) == 64


# --- 1. DTO: ключ status из GetData -------------------------------------------


class TestDataDto:
    def test_prod_status_is_zero(self, prod_data: str) -> None:
        assert WCFDataDTO.from_raw(prod_data).sensor_status == 0

    def test_rs485_status(self, prod_data: str) -> None:
        raw = _set_key(prod_data, "status", "2")

        assert WCFDataDTO.from_raw(raw).sensor_status == 2

    def test_missing_status_is_none(self, prod_data: str) -> None:
        raw = _drop_key(prod_data, "status")

        assert WCFDataDTO.from_raw(raw).sensor_status is None


# --- 2. Маппер: коды Limaco и правило 99 ---------------------------------------


class TestMapperLimacoAndZeros:
    def test_normal_keeps_wcf_values(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        packet = _map(prod_vessel, prod_data)

        assert packet.sensor_status == 0
        assert packet.avg_level == pytest.approx(1.7793876552203247)
        assert packet.mass == pytest.approx(9.162)
        assert packet.volume == pytest.approx(10.18)

    def test_missing_status_without_faults_is_none(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        packet = _map(prod_vessel, _drop_key(prod_data, "status"))

        assert packet.sensor_status is None
        assert packet.mass == pytest.approx(9.162)

    @pytest.mark.parametrize("code", [1, 2, 3])
    def test_limaco_fault_nulls_values(
        self, prod_vessel: dict[str, Any], prod_data: str, code: int
    ) -> None:
        packet = _map(prod_vessel, _set_key(prod_data, "status", str(code)))

        _assert_fault(packet, code)

    def test_all_zero_with_normal_status_is_99(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        # Случай Б (30.11): час нулей при status = 0.
        vessel = dict(prod_vessel, AverageLevel="0")
        data = _set_key(_set_key(prod_data, "mass", "0.000000"), "v", "0.000000")

        _assert_fault(_map(vessel, data), 99)

    def test_all_zero_without_status_key_is_99(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        vessel = dict(prod_vessel, AverageLevel="0")
        data = _set_key(_set_key(prod_data, "mass", "0.000000"), "v", "0.000000")

        _assert_fault(_map(vessel, _drop_key(data, "status")), 99)

    def test_zero_level_with_live_mass_is_not_fault(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        # Случай В: ноль только у среднего уровня — не тревога (отдельный план).
        packet = _map(dict(prod_vessel, AverageLevel="0"), prod_data)

        assert packet.sensor_status == 0
        assert packet.avg_level == 0
        assert packet.mass == pytest.approx(9.162)
        assert packet.volume == pytest.approx(10.18)

    def test_rs485_with_zeros_stays_2(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        vessel = dict(prod_vessel, AverageLevel="0")
        data = _set_key(_set_key(prod_data, "mass", "0.000000"), "v", "0.000000")

        _assert_fault(_map(vessel, _set_key(data, "status", "2")), 2)


# --- 4. Код 98: MBR 10.2.5 с неверной крышей (эталоны 09.12) -----------------


class TestMapperWrongRoof:
    @pytest.mark.parametrize("pair", ["26", "27"])
    def test_wrong_roof_is_98(self, pair: str) -> None:
        # -26: нули (подходит и под 99 — 98 важнее);
        # -27: «плоскость по одному лучу» 1.39 м / 7.18 т.
        packet = _map(
            _vessel(LOW / f"GetVessel-{pair}.xml"), _data(LOW / f"GetData-{pair}.xml")
        )

        _assert_fault(packet, 98)

    @pytest.mark.parametrize("pair", ["after-mbr-restart", "after-autostart-fix"])
    def test_after_fix_is_normal(self, pair: str) -> None:
        vessel = _vessel(LOW / f"GetVessel-{pair}.xml")
        data = _data(LOW / f"GetData-{pair}.xml")

        packet = _map(vessel, data)

        dto = WCFDataDTO.from_raw(data)
        assert packet.sensor_status == 0
        assert packet.mass == pytest.approx(dto.mass)
        assert packet.volume == pytest.approx(dto.volume)
        assert packet.avg_level == pytest.approx(float(vessel["AverageLevel"]))

    def test_avg0_case_v_is_not_98(self, prod_data: str) -> None:
        # 01.12: AverageLevel = 0 при живой массе, отключённые лучи с высотой 0.
        vessel = _vessel(FIXTURES / "wcf-prod-2026-12-01-avg0" / "GetVessel-avg0.xml")
        assert _disabled(vessel)

        packet = _map(vessel, prod_data)

        assert packet.sensor_status == 0
        assert packet.mass == pytest.approx(9.162)

    @pytest.mark.parametrize(
        ("height", "expected"), [("0.005", 0), ("0.02", 98)], ids=["0.005", "0.02"]
    )
    def test_disabled_beam_height_threshold(
        self,
        prod_vessel: dict[str, Any],
        prod_data: str,
        height: str,
        expected: int,
    ) -> None:
        vessel = copy.deepcopy(prod_vessel)
        disabled = _disabled(vessel)
        assert disabled, "в эталоне прода 30.11 есть отключённые лучи"
        disabled[0]["BeamEndPointHeight"] = height

        packet = _map(vessel, prod_data)

        assert packet.sensor_status == expected
        if expected == 0:
            assert packet.mass == pytest.approx(9.162)
        else:
            _assert_fault(packet, expected)

    def test_rs485_beats_wrong_roof(self) -> None:
        data = _set_key(_data(LOW / "GetData-27.xml"), "status", "2")

        _assert_fault(_map(_vessel(LOW / "GetVessel-27.xml"), data), 2)


# --- 3. Хранение в SQLite и отправка на backend ------------------------------


def _packet(sensor_status: int | None) -> TelemetryPacket:
    beams = [Beam(height=1.4, raw_status=0, status=()) for _ in range(64)]
    return TelemetryPacket(
        ts=datetime.now(UTC), beams=beams, sensor_status=sensor_status
    )


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[SqliteClient]:
    client = SqliteClient(url=f"sqlite+aiosqlite:///{tmp_path / 'edge.db'}")
    await client.init_database()
    yield client
    await client.close()


@pytest.mark.parametrize("code", [98, 0, None])
async def test_repository_roundtrip(db: SqliteClient, code: int | None) -> None:
    repo = SqlAlchemyTelemetryRepository(db)
    await repo.save(_packet(code))

    stored = await repo.get_pending(10)

    assert len(stored) == 1
    assert stored[0].packet.sensor_status == code


async def test_http_payload_has_sensor_status_and_matches_contract() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"received": 1, "inserted": 1, "duplicates": 0})

    gateway = HttpGateway(
        HttpTransportSettings(
            server_url="http://backend/api/v1", auth_token=SecretStr("t")
        ),
        bunker_id="bunker-1",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    await gateway.send_telemetry([_packet(2)])

    body = json.loads(requests[0].content)
    assert body["packets"][0]["sensor_status"] == 2
    _assert_matches(body, _schema("TelemetryRequest"), "TelemetryRequest")
    await gateway.close()
