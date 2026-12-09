"""Геометрия сосуда и радара для отрисовки поверхности на backend.

Имена полей повторяют схему `GeometryRequest` контракта backend: так
`model_dump(mode="json")` кладётся в запрос POST /api/v1/geometry без
переименований. `bunker_id` сюда не входит — его добавляет шлюз.
"""

from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

# Координата не может быть NaN/Inf: backend отрисовывает поверхность, и такое
# число превратило бы её в мусор.
FiniteFloat = Annotated[float, Field(allow_inf_nan=False)]


class Point3(BaseModel):
    model_config = ConfigDict(frozen=True)

    x: FiniteFloat
    y: FiniteFloat
    z: FiniteFloat


class VesselDimensions(BaseModel):
    """Прямоугольные сечения сосуда: низ, середина, верх (метры)."""

    model_config = ConfigDict(frozen=True)

    bottom_height: FiniteFloat
    middle_height: FiniteFloat
    top_height: FiniteFloat
    bottom_x: FiniteFloat
    bottom_y: FiniteFloat
    middle_x: FiniteFloat
    middle_y: FiniteFloat
    top_x: FiniteFloat
    top_y: FiniteFloat


class VesselRoundDimensions(BaseModel):
    """Круглые сечения сосуда: низ, середина, верх (метры)."""

    model_config = ConfigDict(frozen=True)

    bottom_height: FiniteFloat
    middle_height: FiniteFloat
    top_height: FiniteFloat
    bottom_diameter: FiniteFloat
    middle_diameter: FiniteFloat
    top_diameter: FiniteFloat


class VesselStarDimensions(BaseModel):
    """Размеры сосуда формы «звезда»: диаметр и высота (метры)."""

    model_config = ConfigDict(frozen=True)

    diameter: FiniteFloat
    height: FiniteFloat


class SensorPose(BaseModel):
    """Положение и ориентация радара. `srp` — из настроек MBR, не из WCF."""

    model_config = ConfigDict(frozen=True)

    alfa: FiniteFloat
    beta: FiniteFloat
    gamma: FiniteFloat
    srp: Point3


class BeamGeometry(BaseModel):
    model_config = ConfigDict(frozen=True)

    index: int
    alfa: FiniteFloat
    beta: FiniteFloat
    min_height: FiniteFloat


class VesselGeometry(BaseModel):
    model_config = ConfigDict(frozen=True)

    vessel_type: Literal["Rectangular", "Round", "Star"]
    dimensions: VesselDimensions | VesselRoundDimensions | VesselStarDimensions
    sensor: SensorPose
    beams: tuple[BeamGeometry, ...]

    @model_validator(mode="after")
    def dimensions_match_type(self) -> Self:
        if self.vessel_type == "Rectangular":
            matches = isinstance(self.dimensions, VesselDimensions)
        elif self.vessel_type == "Round":
            matches = isinstance(self.dimensions, VesselRoundDimensions)
        else:
            matches = isinstance(self.dimensions, VesselStarDimensions)
        if not matches:
            raise ValueError(
                f"dimensions do not match vessel type {self.vessel_type}"
            )
        return self
