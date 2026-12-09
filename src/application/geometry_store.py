from src.domain.entities.vessel_geometry import VesselGeometry


class GeometryStore:
    """Одно актуальное состояние геометрии сосуда в памяти.

    Заполняется сбором (вместе с пакетом), читается отправкой. Хранится либо
    геометрия, либо причина, по которой её нет: новое значение вытесняет прежнее.
    `None` в обоих методах — состояние ещё не получено.
    """

    def __init__(self) -> None:
        self._geometry: VesselGeometry | None = None
        self._problem: str | None = None

    def put(self, geometry: VesselGeometry) -> None:
        self._geometry = geometry
        self._problem = None

    def put_problem(self, reason: str) -> None:
        self._geometry = None
        self._problem = reason

    def current(self) -> VesselGeometry | None:
        return self._geometry

    def problem(self) -> str | None:
        return self._problem
