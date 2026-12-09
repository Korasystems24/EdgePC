"""Геометрия из MBR: GetVessel (WCF) + SRP из VesselSettings_tank.xml.

edge-agent, docs/plans/mbr-surface-rendering.md, шаг 5. Сбой геометрии не
должен мешать сбору телеметрии.
"""

import copy
from pathlib import Path
from typing import Any

import pytest

from src.application.geometry_store import GeometryStore
from src.application.ingestion.service import IngestionService
from src.domain.entities.telemetry_packet import TelemetryPacket
from src.domain.entities.vessel_geometry import Point3, VesselGeometry
from src.domain.ports.sensor_position_source import SensorPositionSource
from src.infrastructure.mbr.settings_reader import MbrSettingsSrpReader
from src.infrastructure.radar.wcf.geometry_dto import WCFGeometryDTO
from src.infrastructure.radar.wcf.mapping.vessel_mapper import RadarMapper
from src.infrastructure.radar.wcf_adapter import WCFRadarAdapter

MBR_SETTINGS = (
    Path(__file__).parent.parent
    / "fixtures"
    / "mbr-configs"
    / "VesselSettings_tank-head.xml"
)
SRP = Point3(x=1.2, y=-1.19712, z=3.2)


class TestGeometryDto:
    def test_prod_vessel_geometry(self, prod_vessel: dict[str, Any]) -> None:
        geometry = WCFGeometryDTO.from_zeep(prod_vessel).to_entity(SRP)

        assert geometry.vessel_type == "Rectangular"
        dims = geometry.dimensions
        assert (dims.bottom_height, dims.middle_height, dims.top_height) == (
            0.0,
            1.4,
            2.0,
        )
        assert (dims.bottom_x, dims.bottom_y) == (1.8, 2.4)
        assert (dims.middle_x, dims.middle_y) == (2.4, 2.4)
        assert (dims.top_x, dims.top_y) == (3.2, 3.2)
        assert geometry.sensor.alfa == pytest.approx(-0.90000000000000568)
        assert geometry.sensor.beta == pytest.approx(25.899999999999991)
        assert geometry.sensor.gamma == -45.0
        assert geometry.sensor.srp == SRP

    def test_prod_vessel_beams(self, prod_vessel: dict[str, Any]) -> None:
        geometry = WCFGeometryDTO.from_zeep(prod_vessel).to_entity(SRP)

        assert [beam.index for beam in geometry.beams] == list(range(1, 65))
        first = geometry.beams[0]
        assert (first.alfa, first.beta) == (11.1, 0.0)
        assert first.min_height == pytest.approx(0.0002916787128670606)
        assert geometry.beams[1].alfa == 16.1

    def test_json_matches_backend_request_fields(
        self, prod_vessel: dict[str, Any]
    ) -> None:
        payload = (
            WCFGeometryDTO.from_zeep(prod_vessel).to_entity(SRP).model_dump(mode="json")
        )

        assert set(payload) == {"vessel_type", "dimensions", "sensor", "beams"}
        assert set(payload["sensor"]) == {"alfa", "beta", "gamma", "srp"}
        assert set(payload["sensor"]["srp"]) == {"x", "y", "z"}
        assert set(payload["beams"][0]) == {"index", "alfa", "beta", "min_height"}
        assert len(payload["dimensions"]) == 9

    # Round и Star — синтетика по полям RoundDimensions/StarDimensions
    # (edge-agent, notes/mbr-vessel-models-wcf.md), не сверено с живым WCF.
    @pytest.mark.parametrize(
        ("vessel_type", "dimensions", "expected"),
        [
            (
                "Round",
                {
                    "BottomHeight": 0.0,
                    "MiddleHeight": 1.4,
                    "TopHeight": 2.0,
                    "BottomDiameter": 2.4,
                    "MiddleDiameter": 2.4,
                    "TopDiameter": 3.2,
                },
                {
                    "bottom_height": 0.0,
                    "middle_height": 1.4,
                    "top_height": 2.0,
                    "bottom_diameter": 2.4,
                    "middle_diameter": 2.4,
                    "top_diameter": 3.2,
                },
            ),
            (
                "Star",
                {"Diameter": 3.2, "Height": 3.4},
                {"diameter": 3.2, "height": 3.4},
            ),
        ],
        ids=["Round", "Star"],
    )
    def test_round_and_star_parsed(
        self,
        prod_vessel: dict[str, Any],
        vessel_type: str,
        dimensions: dict[str, float],
        expected: dict[str, float],
    ) -> None:
        vessel = copy.deepcopy(prod_vessel)
        vessel["VesselType"] = vessel_type
        vessel["Dimensions"] = dimensions

        payload = (
            WCFGeometryDTO.from_zeep(vessel).to_entity(SRP).model_dump(mode="json")
        )

        assert payload["vessel_type"] == vessel_type
        assert payload["dimensions"] == expected
        assert len(payload["beams"]) == 64

    @pytest.mark.parametrize(
        ("vessel_type", "dimensions"),
        [
            ("Round", {"Diameter": 3.2, "Height": 3.4}),
            (
                "Star",
                {
                    "BottomHeight": 0.0,
                    "MiddleHeight": 1.4,
                    "TopHeight": 2.0,
                    "BottomDiameter": 2.4,
                    "MiddleDiameter": 2.4,
                    "TopDiameter": 3.2,
                },
            ),
            ("Rectangular", {"Diameter": 3.2, "Height": 3.4}),
        ],
        ids=["Round со звездой", "Star с кругом", "Rectangular со звездой"],
    )
    def test_type_dimensions_mismatch_raises(
        self,
        prod_vessel: dict[str, Any],
        vessel_type: str,
        dimensions: dict[str, float],
    ) -> None:
        vessel = copy.deepcopy(prod_vessel)
        vessel["VesselType"] = vessel_type
        vessel["Dimensions"] = dimensions

        with pytest.raises(Exception):  # noqa: B017 — любой отказ разбора, но не тихий успех
            WCFGeometryDTO.from_zeep(vessel).to_entity(SRP)

    @pytest.mark.parametrize(
        "spoil",
        [
            lambda v: v.pop("Dimensions"),
            lambda v: v["Dimensions"].pop("TopX"),
            lambda v: v["Dimensions"].__setitem__("TopX", "NaN"),
            lambda v: v["Sensors"]["SensorCalculatedData"][0].pop("Gamma"),
            lambda v: v["Sensors"]["SensorCalculatedData"][0]["Beams"][
                "BeamCalculatedData"
            ].pop(),
        ],
        ids=["нет Dimensions", "нет TopX", "NaN", "нет Gamma", "63 луча"],
    )
    def test_broken_geometry_raises(
        self, prod_vessel: dict[str, Any], spoil: Any
    ) -> None:
        vessel = copy.deepcopy(prod_vessel)
        spoil(vessel)

        with pytest.raises(Exception):  # noqa: B017 — любой отказ разбора, но не тихий успех
            WCFGeometryDTO.from_zeep(vessel).to_entity(SRP)


class TestSrpReader:
    def test_reads_sensor_srp_not_camera_target(self) -> None:
        # Выше SRP в файле есть CameraSettings/Target с X/Y/Z = 0/0/1.7.
        assert MbrSettingsSrpReader(MBR_SETTINGS).read() == SRP

    def test_missing_file_is_none(self, tmp_path: Path) -> None:
        assert MbrSettingsSrpReader(tmp_path / "nope.xml").read() is None

    def test_broken_xml_is_none(self, tmp_path: Path) -> None:
        path = tmp_path / "VesselSettings_tank.xml"
        path.write_text("<RectangularTankSettings><SensorsSettings>", encoding="utf-8")

        assert MbrSettingsSrpReader(path).read() is None

    def test_no_srp_is_none(self, tmp_path: Path) -> None:
        path = tmp_path / "VesselSettings_tank.xml"
        path.write_text(
            "<RectangularTankSettings><SensorsSettings><SensorSettings Name='UMB01'>"
            "<SensorType>MultiBeam64</SensorType></SensorSettings></SensorsSettings>"
            "</RectangularTankSettings>",
            encoding="utf-8",
        )

        assert MbrSettingsSrpReader(path).read() is None

    def test_non_numeric_srp_is_none(self, tmp_path: Path) -> None:
        text = MBR_SETTINGS.read_text(encoding="utf-8").replace(
            "<X>1.2</X>", "<X>abc</X>"
        )
        path = tmp_path / "VesselSettings_tank.xml"
        path.write_text(text, encoding="utf-8")

        assert MbrSettingsSrpReader(path).read() is None

    def test_change_on_disk_is_picked_up(self, tmp_path: Path) -> None:
        path = tmp_path / "VesselSettings_tank.xml"
        path.write_text(MBR_SETTINGS.read_text(encoding="utf-8"), encoding="utf-8")
        reader = MbrSettingsSrpReader(path)
        assert reader.read() == SRP

        path.write_text(
            MBR_SETTINGS.read_text(encoding="utf-8").replace(
                "<Z>3.2</Z>", "<Z>3.5</Z>"
            ),
            encoding="utf-8",
        )

        assert reader.read() == Point3(x=1.2, y=-1.19712, z=3.5)


class _FakeClient:
    """Минимум WCFClient для адаптера: каталог из одного бункера и прод-ответы."""

    is_initialized = True

    def __init__(self, vessel: dict[str, Any], data: str) -> None:
        self._vessel = vessel
        self._data = data

    def initialize(self) -> None:
        return None

    def get_park_names(self) -> list[str]:
        return ["Default Vessel Park"]

    def get_vessel_names(self, park_name: str) -> list[str]:
        return ["tank"]

    def get_vessel(self, park_name: str, vessel_name: str) -> object:
        return self._vessel

    def get_data(self) -> str:
        return self._data

    def close(self) -> None:
        return None


class _FixedSrp(SensorPositionSource):
    def __init__(self, point: Point3 | None) -> None:
        self._point = point

    def read(self) -> Point3 | None:
        return self._point


def _adapter(
    vessel: dict[str, Any], data: str, srp: SensorPositionSource | None
) -> WCFRadarAdapter:
    return WCFRadarAdapter(
        client=_FakeClient(vessel, data),  # pyright: ignore[reportArgumentType]
        mapper=RadarMapper(),
        srp_source=srp,
    )


class TestAdapter:
    async def test_packet_and_geometry(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        adapter = _adapter(prod_vessel, prod_data, _FixedSrp(SRP))
        try:
            assert adapter.latest_geometry() is None

            packet = await adapter.read_packet()

            assert len(packet.beams) == 64
            geometry = adapter.latest_geometry()
            assert geometry is not None
            assert geometry.sensor.srp == SRP
            assert geometry.dimensions.top_height == 2.0
        finally:
            await adapter.close()

    async def test_broken_geometry_keeps_telemetry(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        vessel = copy.deepcopy(prod_vessel)
        vessel.pop("Dimensions")
        adapter = _adapter(vessel, prod_data, _FixedSrp(SRP))
        try:
            packet = await adapter.read_packet()

            assert len(packet.beams) == 64
            assert adapter.latest_geometry() is None
            assert adapter.latest_geometry_problem() == (
                "геометрия MBR не разобрана: ValidationError"
            )
        finally:
            await adapter.close()

    async def test_unsupported_type_is_problem(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        vessel = copy.deepcopy(prod_vessel)
        vessel["VesselType"] = "Unknown"
        vessel["Dimensions"] = {"BottomHeight": 0.0}
        adapter = _adapter(vessel, prod_data, _FixedSrp(SRP))
        try:
            packet = await adapter.read_packet()

            assert len(packet.beams) == 64
            assert adapter.latest_geometry() is None
            assert adapter.latest_geometry_problem() == (
                "тип сосуда Unknown пока не поддерживается"
            )
        finally:
            await adapter.close()

    async def test_good_geometry_clears_problem(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        vessel = copy.deepcopy(prod_vessel)
        vessel["VesselType"] = "Unknown"
        client = _FakeClient(vessel, prod_data)
        adapter = WCFRadarAdapter(
            client=client,  # pyright: ignore[reportArgumentType]
            mapper=RadarMapper(),
            srp_source=_FixedSrp(SRP),
        )
        try:
            await adapter.read_packet()
            assert adapter.latest_geometry_problem() is not None

            vessel["VesselType"] = "Rectangular"
            await adapter.read_packet()

            assert adapter.latest_geometry() is not None
            assert adapter.latest_geometry_problem() is None
        finally:
            await adapter.close()

    @pytest.mark.parametrize(
        ("srp", "reason"),
        [
            (None, "путь к файлу настроек MBR не задан"),
            (_FixedSrp(None), "положение датчика (SRP) из настроек MBR не прочитано"),
        ],
        ids=["нет источника", "нет SRP"],
    )
    async def test_no_srp_no_geometry(
        self,
        prod_vessel: dict[str, Any],
        prod_data: str,
        srp: SensorPositionSource | None,
        reason: str,
    ) -> None:
        adapter = _adapter(prod_vessel, prod_data, srp)
        try:
            await adapter.read_packet()

            assert adapter.latest_geometry() is None
            assert adapter.latest_geometry_problem() == reason
        finally:
            await adapter.close()

    async def test_srp_reader_failure_keeps_telemetry(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        class _Exploding(SensorPositionSource):
            def read(self) -> Point3 | None:
                raise OSError("диск отвалился")

        adapter = _adapter(prod_vessel, prod_data, _Exploding())
        try:
            packet = await adapter.read_packet()

            assert len(packet.beams) == 64
            assert adapter.latest_geometry() is None
        finally:
            await adapter.close()


class _StubRadar:
    def __init__(
        self,
        packet: TelemetryPacket,
        geometry: VesselGeometry | None,
        problem: str | None = None,
    ) -> None:
        self._packet = packet
        self._geometry = geometry
        self._problem = problem

    async def read_packet(self) -> TelemetryPacket:
        return self._packet

    def latest_geometry(self) -> VesselGeometry | None:
        return self._geometry

    def latest_geometry_problem(self) -> str | None:
        return self._problem

    def raise_if_hung(self) -> None:
        return None


class _MemoryRepo:
    def __init__(self) -> None:
        self.saved: list[TelemetryPacket] = []

    async def save(self, packet: TelemetryPacket) -> None:
        self.saved.append(packet)


class TestIngestionPutsGeometry:
    async def test_geometry_goes_to_store(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        adapter = _adapter(prod_vessel, prod_data, _FixedSrp(SRP))
        try:
            packet = await adapter.read_packet()
            geometry = adapter.latest_geometry()
        finally:
            await adapter.close()
        store = GeometryStore()
        repo = _MemoryRepo()
        service = IngestionService(
            radar_adapter=_StubRadar(packet, geometry),  # pyright: ignore[reportArgumentType]
            repository=repo,  # pyright: ignore[reportArgumentType]
            geometry_store=store,
        )

        await service.collect_once()

        assert repo.saved == [packet]
        assert store.current() == geometry

    async def test_no_geometry_keeps_previous(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        adapter = _adapter(prod_vessel, prod_data, _FixedSrp(SRP))
        try:
            packet = await adapter.read_packet()
            geometry = adapter.latest_geometry()
        finally:
            await adapter.close()
        assert geometry is not None
        store = GeometryStore()
        store.put(geometry)
        service = IngestionService(
            radar_adapter=_StubRadar(packet, None),  # pyright: ignore[reportArgumentType]
            repository=_MemoryRepo(),  # pyright: ignore[reportArgumentType]
            geometry_store=store,
        )

        await service.collect_once()

        assert store.current() == geometry

    async def test_problem_replaces_geometry(
        self, prod_vessel: dict[str, Any], prod_data: str
    ) -> None:
        adapter = _adapter(prod_vessel, prod_data, _FixedSrp(SRP))
        try:
            packet = await adapter.read_packet()
            geometry = adapter.latest_geometry()
        finally:
            await adapter.close()
        assert geometry is not None
        store = GeometryStore()
        store.put(geometry)
        service = IngestionService(
            radar_adapter=_StubRadar(
                packet, None, "тип сосуда Round пока не поддерживается"
            ),  # pyright: ignore[reportArgumentType]
            repository=_MemoryRepo(),  # pyright: ignore[reportArgumentType]
            geometry_store=store,
        )

        await service.collect_once()

        assert store.current() is None
        assert store.problem() == "тип сосуда Round пока не поддерживается"
