"""Отправка геометрии MBR на backend: POST /api/v1/geometry отдельно от телеметрии.

Решение человека 06.12.2026 (edge-agent, docs/plans/mbr-surface-rendering.md,
шаг 4–5): ошибка геометрии не должна останавливать отправку телеметрии.
"""

import json
from datetime import timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from src.application.dispatch.service import DispatchService
from src.application.geometry_store import GeometryStore
from src.application.health_store import HealthStore
from src.config.settings import HttpTransportSettings
from src.domain.entities.edge_event import EdgeEvent
from src.domain.entities.health_snapshot import HealthSnapshot
from src.domain.entities.telemetry_packet import TelemetryPacket
from src.domain.entities.vessel_geometry import Point3, VesselGeometry
from src.domain.exceptions import (
    DispatchEndpointMissing,
    DispatchRejected,
    NetworkUnavailable,
)
from src.domain.ports.network_gateway import NetworkGateway
from src.infrastructure.network.http_gateway import HttpGateway
from src.infrastructure.radar.wcf.geometry_dto import WCFGeometryDTO

CONTRACT = (
    Path(__file__).parent.parent / "fixtures" / "backend-contract" / "openapi.json"
)
SRP = Point3(x=1.2, y=-1.19712, z=3.2)


@pytest.fixture
def geometry(prod_vessel: dict[str, Any]) -> VesselGeometry:
    return WCFGeometryDTO.from_zeep(prod_vessel).to_entity(SRP)


class _Gateway(NetworkGateway):
    def __init__(self) -> None:
        self.geometries: list[VesselGeometry] = []
        self.telemetry_calls = 0
        self.geometry_error: Exception | None = None
        self.problems: list[str] = []
        self.problem_error: Exception | None = None

    async def send_geometry_problem(self, reason: str) -> None:
        if self.problem_error is not None:
            raise self.problem_error
        self.problems.append(reason)

    async def send_geometry(self, geometry: VesselGeometry) -> None:
        if self.geometry_error is not None:
            raise self.geometry_error
        self.geometries.append(geometry)

    async def send_telemetry(self, packets: list[TelemetryPacket]) -> None:
        self.telemetry_calls += 1

    async def send_events(self, events: list[EdgeEvent]) -> None:
        return None

    async def send_health(self, snapshot: HealthSnapshot) -> None:
        return None


class _NoPending:
    async def get_pending(self, limit: int) -> list[Any]:
        return []


class _OnePending:
    """Одна запись телеметрии в очереди: проверяем, что телеметрия всё равно ушла."""

    def __init__(self) -> None:
        self.sent: list[int] = []

    async def get_pending(self, limit: int) -> list[Any]:
        class _Item:
            id = 1
            packet = None

        return [] if self.sent else [_Item()]

    async def set_sent(self, ids: list[int]) -> None:
        self.sent.extend(ids)


def _service(
    gateway: _Gateway, store: GeometryStore, repository: Any = None
) -> DispatchService:
    return DispatchService(
        repository=repository or _NoPending(),  # pyright: ignore[reportArgumentType]
        events=_NoPending(),  # pyright: ignore[reportArgumentType]
        gateway=gateway,
        health=HealthStore(),
        batch_size=10,
        event_batch_size=10,
        retention_ttl=timedelta(days=1),
        retention_batch_size=100,
        mass_rejection_sample=5,
        quarantine_after_attempts=3,
        isolation_budget=1.0,
        geometry=store,
    )


def _changed(geometry: VesselGeometry) -> VesselGeometry:
    sensor = geometry.sensor.model_copy(update={"gamma": -40.0})
    return geometry.model_copy(update={"sensor": sensor})


class TestDispatchGeometry:
    async def test_nothing_in_store_nothing_sent(self) -> None:
        gateway = _Gateway()

        await _service(gateway, GeometryStore()).dispatch_once()

        assert gateway.geometries == []

    async def test_sent_once_until_changed(self, geometry: VesselGeometry) -> None:
        gateway = _Gateway()
        store = GeometryStore()
        store.put(geometry)
        service = _service(gateway, store)

        await service.dispatch_once()
        await service.dispatch_once()
        assert gateway.geometries == [geometry]

        store.put(_changed(geometry))
        await service.dispatch_once()
        assert gateway.geometries == [geometry, _changed(geometry)]

    async def test_network_failure_retried_next_tick(
        self, geometry: VesselGeometry
    ) -> None:
        gateway = _Gateway()
        store = GeometryStore()
        store.put(geometry)
        service = _service(gateway, store)
        gateway.geometry_error = NetworkUnavailable("нет сети")

        await service.dispatch_once()
        gateway.geometry_error = None
        await service.dispatch_once()

        assert gateway.geometries == [geometry]

    async def test_rejected_not_raised_and_not_repeated(
        self, geometry: VesselGeometry
    ) -> None:
        gateway = _Gateway()
        store = GeometryStore()
        store.put(geometry)
        repository = _OnePending()
        service = _service(gateway, store, repository)
        gateway.geometry_error = DispatchRejected("HTTP 422")

        await service.dispatch_once()  # не падает

        assert gateway.telemetry_calls == 1, (
            "телеметрия должна уйти и при отказе геометрии"
        )
        gateway.geometry_error = None
        await service.dispatch_once()
        assert gateway.geometries == [], (
            "отвергнутую геометрию не повторяем, пока она не изменится"
        )

        store.put(_changed(geometry))
        await service.dispatch_once()
        assert gateway.geometries == [_changed(geometry)]

    async def test_unexpected_error_does_not_stop_telemetry(
        self, geometry: VesselGeometry
    ) -> None:
        gateway = _Gateway()
        store = GeometryStore()
        store.put(geometry)
        repository = _OnePending()
        gateway.geometry_error = TimeoutError()

        await _service(gateway, store, repository).dispatch_once()

        assert gateway.telemetry_calls == 1


REASON = "тип сосуда Round пока не поддерживается"


class TestDispatchGeometryProblem:
    async def test_problem_sent_once(self) -> None:
        gateway = _Gateway()
        store = GeometryStore()
        store.put_problem(REASON)
        service = _service(gateway, store)

        await service.dispatch_once()
        await service.dispatch_once()

        assert gateway.problems == [REASON]
        assert gateway.geometries == []

    async def test_same_geometry_resent_after_problem(
        self, geometry: VesselGeometry
    ) -> None:
        gateway = _Gateway()
        store = GeometryStore()
        service = _service(gateway, store)
        store.put(geometry)
        await service.dispatch_once()

        store.put_problem(REASON)
        await service.dispatch_once()
        store.put(geometry)
        await service.dispatch_once()

        assert gateway.problems == [REASON]
        assert gateway.geometries == [geometry, geometry], (
            "та же геометрия после проблемы уходит заново: "
            "по ней сервер снимает отметку"
        )

    async def test_same_problem_after_recovery_sent_again(
        self, geometry: VesselGeometry
    ) -> None:
        gateway = _Gateway()
        store = GeometryStore()
        service = _service(gateway, store)
        store.put_problem(REASON)
        await service.dispatch_once()
        store.put(geometry)
        await service.dispatch_once()
        store.put_problem(REASON)
        await service.dispatch_once()

        assert gateway.problems == [REASON, REASON]

    async def test_network_failure_retried(self) -> None:
        gateway = _Gateway()
        store = GeometryStore()
        store.put_problem(REASON)
        service = _service(gateway, store)
        gateway.problem_error = NetworkUnavailable("нет сети")

        await service.dispatch_once()
        gateway.problem_error = None
        await service.dispatch_once()

        assert gateway.problems == [REASON]

    async def test_old_backend_404_not_repeated_and_telemetry_goes(self) -> None:
        gateway = _Gateway()
        store = GeometryStore()
        store.put_problem(REASON)
        repository = _OnePending()
        service = _service(gateway, store, repository)
        gateway.problem_error = DispatchEndpointMissing("HTTP 404")

        await service.dispatch_once()  # не падает
        gateway.problem_error = None
        await service.dispatch_once()

        assert gateway.telemetry_calls == 1
        assert gateway.problems == []

    async def test_rejected_geometry_reported_as_problem(
        self, geometry: VesselGeometry
    ) -> None:
        gateway = _Gateway()
        store = GeometryStore()
        store.put(geometry)
        gateway.geometry_error = DispatchRejected('HTTP 422: {"detail": [...]}')

        await _service(gateway, store).dispatch_once()

        assert gateway.problems == ["сервер не принял геометрию: HTTP 422"]


class TestHttpGateway:
    @pytest.mark.parametrize(
        ("vessel_type", "dimensions"),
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
            ),
            ("Star", {"Diameter": 3.2, "Height": 3.4}),
        ],
        ids=["Round", "Star"],
    )
    async def test_round_and_star_match_contract(
        self,
        prod_vessel: dict[str, Any],
        vessel_type: str,
        dimensions: dict[str, float],
    ) -> None:
        """Синтетика, не сверено с живым WCF: проверяем только контракт с backend."""
        vessel = dict(prod_vessel, VesselType=vessel_type, Dimensions=dimensions)
        geometry = WCFGeometryDTO.from_zeep(vessel).to_entity(SRP)
        requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(200, json={"changed": True})

        gateway = HttpGateway(
            HttpTransportSettings(
                server_url="http://backend/api/v1", auth_token=SecretStr("t")
            ),
            bunker_id="bunker-1",
            client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        await gateway.send_geometry(geometry)

        body = json.loads(requests[0].content)
        assert body["vessel_type"] == vessel_type
        _assert_matches(body, _schema("GeometryRequest"), "GeometryRequest")
        await gateway.close()

    async def test_posts_geometry_with_bunker_id(
        self, geometry: VesselGeometry
    ) -> None:
        requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(200, json={"changed": True})

        gateway = HttpGateway(
            HttpTransportSettings(
                server_url="http://backend/api/v1", auth_token=SecretStr("t")
            ),
            bunker_id="bunker-1",
            client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        await gateway.send_geometry(geometry)

        assert len(requests) == 1
        request = requests[0]
        assert str(request.url) == "http://backend/api/v1/geometry"
        assert request.headers["Authorization"] == "Bearer t"
        body = json.loads(request.content)
        assert body == {"bunker_id": "bunker-1", **geometry.model_dump(mode="json")}
        _assert_matches(body, _schema("GeometryRequest"), "GeometryRequest")
        await gateway.close()

    async def test_posts_problem_matching_contract(self) -> None:
        requests: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(200, json={"changed": True})

        gateway = HttpGateway(
            HttpTransportSettings(
                server_url="http://backend/api/v1", auth_token=SecretStr("t")
            ),
            bunker_id="bunker-1",
            client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        await gateway.send_geometry_problem(REASON)

        assert str(requests[0].url) == "http://backend/api/v1/geometry/problem"
        body = json.loads(requests[0].content)
        assert body == {"bunker_id": "bunker-1", "reason": REASON}
        _assert_matches(
            body, _schema("GeometryProblemRequest"), "GeometryProblemRequest"
        )
        await gateway.close()

    async def test_404_is_endpoint_missing(self) -> None:
        gateway = HttpGateway(
            HttpTransportSettings(
                server_url="http://backend/api/v1", auth_token=SecretStr("t")
            ),
            bunker_id="bunker-1",
            client=httpx.AsyncClient(
                transport=httpx.MockTransport(lambda r: httpx.Response(404, json={}))
            ),
        )

        with pytest.raises(DispatchEndpointMissing):
            await gateway.send_geometry_problem(REASON)
        await gateway.close()

    async def test_422_is_rejected(self, geometry: VesselGeometry) -> None:
        gateway = HttpGateway(
            HttpTransportSettings(
                server_url="http://backend/api/v1", auth_token=SecretStr("t")
            ),
            bunker_id="bunker-1",
            client=httpx.AsyncClient(
                transport=httpx.MockTransport(lambda r: httpx.Response(422, json={}))
            ),
        )

        with pytest.raises(DispatchRejected):
            await gateway.send_geometry(geometry)
        await gateway.close()


# --- контракт backend: подмножество OpenAPI, нужное для схемы приёма ---


def _components() -> dict[str, Any]:
    return json.loads(CONTRACT.read_text(encoding="utf-8"))["components"]["schemas"]


def _schema(name: str) -> dict[str, Any]:
    return _components()[name]


def _assert_matches(value: Any, schema: dict[str, Any], path: str) -> None:
    if "$ref" in schema:
        _assert_matches(value, _schema(schema["$ref"].rsplit("/", 1)[-1]), path)
        return
    if "anyOf" in schema:
        errors: list[str] = []
        for option in schema["anyOf"]:
            try:
                _assert_matches(value, option, path)
            except AssertionError as exc:
                errors.append(str(exc))
            else:
                return
        raise AssertionError(f"{path}: ни один вариант anyOf не подошёл: {errors}")
    if "const" in schema:
        assert value == schema["const"], path
    kind = schema.get("type")
    if kind == "object":
        assert isinstance(value, dict), path
        props: dict[str, Any] = schema.get("properties", {})
        for key in schema.get("required", []):
            assert key in value, f"{path}: нет обязательного {key}"
        if schema.get("additionalProperties") is False:
            extra = set(value) - set(props)
            assert not extra, f"{path}: лишние поля {extra}"
        for key, item in value.items():
            if key in props:
                _assert_matches(item, props[key], f"{path}.{key}")
    elif kind == "array":
        assert isinstance(value, list), path
        assert len(value) >= schema.get("minItems", 0), path
        assert len(value) <= schema.get("maxItems", len(value)), path
        for i, item in enumerate(value):
            _assert_matches(item, schema["items"], f"{path}[{i}]")
    elif kind == "number":
        assert isinstance(value, int | float) and not isinstance(value, bool), path
    elif kind == "integer":
        assert isinstance(value, int) and not isinstance(value, bool), path
    elif kind == "string":
        assert isinstance(value, str), path
    if "minimum" in schema:
        assert value >= schema["minimum"], path
    if "maximum" in schema:
        assert value <= schema["maximum"], path
    if "exclusiveMinimum" in schema:
        assert value > schema["exclusiveMinimum"], path


def test_contract_has_geometry_endpoint() -> None:
    paths = json.loads(CONTRACT.read_text(encoding="utf-8"))["paths"]
    assert "post" in paths["/api/v1/geometry"]
