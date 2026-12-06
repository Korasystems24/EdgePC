from abc import ABC, abstractmethod

from src.domain.entities.vessel_geometry import Point3


class SensorPositionSource(ABC):
    """Положение радара в системе координат сосуда (SRP из настроек MBR).

    WCF отдаёт `SensorPosition` = 0, поэтому эталонная точка читается из файла
    настроек MBR. `None` — точка неизвестна, геометрию отправлять нельзя.
    """

    @abstractmethod
    def read(self) -> Point3 | None: ...
