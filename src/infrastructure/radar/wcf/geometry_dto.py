"""Геометрия сосуда из WCF GetVessel.

Отдельно от DTO телеметрии (`dto.py`): здесь читаются `Dimensions`, углы
сенсора и параметры 64 лучей, нужные backend для отрисовки поверхности.
WCF отдаёт `SensorPosition` = 0, поэтому SRP подставляется снаружи.
"""

from typing import Self, cast

from pydantic import BaseModel, ConfigDict, Field, field_validator

from src.domain.constants import BEAM_COUNT
from src.domain.entities.vessel_geometry import (
    BeamGeometry,
    FiniteFloat,
    Point3,
    SensorPose,
    VesselDimensions,
    VesselGeometry,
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


class _DimensionsDTO(_GeometryModel):
    bottom_height: FiniteFloat = Field(alias="BottomHeight")
    middle_height: FiniteFloat = Field(alias="MiddleHeight")
    top_height: FiniteFloat = Field(alias="TopHeight")
    bottom_x: FiniteFloat = Field(alias="BottomX")
    bottom_y: FiniteFloat = Field(alias="BottomY")
    middle_x: FiniteFloat = Field(alias="MiddleX")
    middle_y: FiniteFloat = Field(alias="MiddleY")
    top_x: FiniteFloat = Field(alias="TopX")
    top_y: FiniteFloat = Field(alias="TopY")


class WCFGeometryDTO(_GeometryModel):
    vessel_type: str = Field(alias="VesselType")
    dimensions: _DimensionsDTO = Field(alias="Dimensions")
    sensors: list[_SensorDTO] = Field(alias="Sensors", min_length=1)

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
            dimensions=VesselDimensions(
                bottom_height=self.dimensions.bottom_height,
                middle_height=self.dimensions.middle_height,
                top_height=self.dimensions.top_height,
                bottom_x=self.dimensions.bottom_x,
                bottom_y=self.dimensions.bottom_y,
                middle_x=self.dimensions.middle_x,
                middle_y=self.dimensions.middle_y,
                top_x=self.dimensions.top_x,
                top_y=self.dimensions.top_y,
            ),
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
