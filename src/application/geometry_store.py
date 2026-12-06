from src.domain.entities.vessel_geometry import VesselGeometry


class GeometryStore:
    """Одна актуальная геометрия сосуда в памяти.

    Заполняется сбором (вместе с пакетом), читается отправкой. `None` —
    геометрия ещё не прочитана или источник её не отдаёт.
    """

    def __init__(self) -> None:
        self._geometry: VesselGeometry | None = None

    def put(self, geometry: VesselGeometry) -> None:
        self._geometry = geometry

    def current(self) -> VesselGeometry | None:
        return self._geometry
