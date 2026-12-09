"""Геометрия сосуда из WCF GetVessel.

Отдельно от DTO телеметрии (`dto.py`): здесь читаются `Dimensions`, углы
сенсора и параметры 64 лучей, нужные backend для отрисовки поверхности.
WCF отдаёт `SensorPosition` = 0, поэтому SRP подставляется снаружи.
"""

from typing import Literal, Self, cast

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from src.domain.constants import BEAM_COUNT
from src.domain.entities.vessel_geometry import (
    BeamGeometry,
    FiniteFloat,
    Point3,
    SensorPose,
    VesselDimensions,
    VesselGeometry,
    VesselRoundDimensions,
    VesselStarDimensions,
)


def _unwrap_array(value: object, item_key: str) -> object:
    """Распаковать массив zeep: словарь-обёртка или атрибут объекта.

    Копия `_unwrap_array` из `dto.py`: массивы WCF приходят либо словарём
    `{"BeamCalculatedData": [...]}`, либо объектом с таким атрибутом.
    """
    if isinstance(value, dict):
        typed_value = cast(dict[str, object], value)
        return typed_value.get(item_key, [])
    if hasattr(value, item_key):
        return getattr(value, item_key) or []
    return value


_CONFIG = ConfigDict(
    populate_by_name=True,
    extra="ignore",
    from_attributes=True,
)


class _GeometryModel(BaseModel):
    model_config = _CONFIG


class _BeamDTO(_GeometryModel):
    index: int = Field(alias="Index")
    alfa: FiniteFloat = Field(alias="Alfa")
    beta: FiniteFloat = Field(alias="Beta")
    min_height: FiniteFloat = Field(alias="MinHeight")


class _SensorDTO(_GeometryModel):
    alfa: FiniteFloat = Field(alias="Alfa")
    beta: FiniteFloat = Field(alias="Beta")
    gamma: FiniteFloat = Field(alias="Gamma")
    beams: list[_BeamDTO] = Field(
        alias="Beams",
        min_length=BEAM_COUNT,
        max_length=BEAM_COUNT,
    )

    @field_validator("beams", mode="before")
    @classmethod
    def _unwrap_beams(cls, value: object) -> object:
        return _unwrap_array(value, "BeamCalculatedData")


class _RectangularDimensionsDTO(_GeometryModel):
    bottom_height: FiniteFloat = Field(alias="BottomHeight")
    middle_height: FiniteFloat = Field(alias="MiddleHeight")
    top_height: FiniteFloat = Field(alias="TopHeight")
    bottom_x: FiniteFloat = Field(alias="BottomX")
    bottom_y: FiniteFloat = Field(alias="BottomY")
    middle_x: FiniteFloat = Field(alias="MiddleX")
    middle_y: FiniteFloat = Field(alias="MiddleY")
    top_x: FiniteFloat = Field(alias="TopX")
    top_y: FiniteFloat = Field(alias="TopY")

    def to_entity(self) -> VesselDimensions:
        return VesselDimensions(
            bottom_height=self.bottom_height,
            middle_height=self.middle_height,
            top_height=self.top_height,
            bottom_x=self.bottom_x,
            bottom_y=self.bottom_y,
            middle_x=self.middle_x,
            middle_y=self.middle_y,
            top_x=self.top_x,
            top_y=self.top_y,
        )


class _RoundDimensionsDTO(_GeometryModel):
    bottom_height: FiniteFloat = Field(alias="BottomHeight")
    middle_height: FiniteFloat = Field(alias="MiddleHeight")
    top_height: FiniteFloat = Field(alias="TopHeight")
    bottom_diameter: FiniteFloat = Field(alias="BottomDiameter")
    middle_diameter: FiniteFloat = Field(alias="MiddleDiameter")
    top_diameter: FiniteFloat = Field(alias="TopDiameter")

    def to_entity(self) -> VesselRoundDimensions:
        return VesselRoundDimensions(
            bottom_height=self.bottom_height,
            middle_height=self.middle_height,
            top_height=self.top_height,
            bottom_diameter=self.bottom_diameter,
            middle_diameter=self.middle_diameter,
            top_diameter=self.top_diameter,
        )


class _StarDimensionsDTO(_GeometryModel):
    diameter: FiniteFloat = Field(alias="Diameter")
    height: FiniteFloat = Field(alias="Height")

    def to_entity(self) -> VesselStarDimensions:
        return VesselStarDimensions(
            diameter=self.diameter,
            height=self.height,
        )


_DimensionsDTO = (
    _RectangularDimensionsDTO | _RoundDimensionsDTO | _StarDimensionsDTO
)


class WCFGeometryDTO(_GeometryModel):
    vessel_type: Literal["Rectangular", "Round", "Star"] = Field(
        alias="VesselType"
    )
    dimensions: _DimensionsDTO = Field(alias="Dimensions")
    sensors: list[_SensorDTO] = Field(alias="Sensors", min_length=1)

    @model_validator(mode="after")
    def dimensions_match_type(self) -> Self:
        if self.vessel_type == "Rectangular":
            matches = isinstance(self.dimensions, _RectangularDimensionsDTO)
        elif self.vessel_type == "Round":
            matches = isinstance(self.dimensions, _RoundDimensionsDTO)
        else:
            matches = isinstance(self.dimensions, _StarDimensionsDTO)
        if not matches:
            raise ValueError(
                f"dimensions do not match vessel type {self.vessel_type}"
            )
        return self

    @field_validator("sensors", mode="before")
    @classmethod
    def _unwrap_sensors(cls, value: object) -> object:
        return _unwrap_array(value, "SensorCalculatedData")

    @classmethod
    def from_zeep(cls, raw_vessel: object) -> Self:
        return cls.model_validate(raw_vessel)

    def to_entity(self, srp: Point3) -> VesselGeometry:
        sensor = self.sensors[0]
        beams = sorted(sensor.beams, key=lambda beam: beam.index)
        return VesselGeometry(
            vessel_type=self.vessel_type,
            dimensions=self.dimensions.to_entity(),
            sensor=SensorPose(
                alfa=sensor.alfa,
                beta=sensor.beta,
                gamma=sensor.gamma,
                srp=srp,
            ),
            beams=tuple(
                BeamGeometry(
                    index=beam.index,
                    alfa=beam.alfa,
                    beta=beam.beta,
                    min_height=beam.min_height,
                )
                for beam in beams
            ),
        )
