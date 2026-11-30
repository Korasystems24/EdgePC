"""Общие фикстуры тестов edgepc.

Живые ответы WCF OPC с прода (30.11.2026) лежат в tests/fixtures/wcf-prod-2026-11-30/.
GetVessel переводится в вложенные словари той же формы, что отдаёт zeep
(массивы — через обёртки SensorCalculatedData / BeamCalculatedData, xs:list — списком).
"""

import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import pytest

FIXTURES = Path(__file__).parent / "fixtures" / "wcf-prod-2026-11-30"

# Элементы-массивы WCF и имя их элемента-обёртки, как их отдаёт zeep.
_ARRAYS = {"Sensors": "SensorCalculatedData", "Beams": "BeamCalculatedData"}
# xs:list — строка через пробел, zeep отдаёт список.
_LISTS = {"BeamStatus", "Status"}


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _is_nil(element: ET.Element) -> bool:
    return any(_local(k) == "nil" and v == "true" for k, v in element.attrib.items())


def _to_value(element: ET.Element) -> Any:
    name = _local(element.tag)
    if _is_nil(element):
        return None
    children = list(element)
    if name in _ARRAYS:
        return {_ARRAYS[name]: [_to_value(child) for child in children]}
    if children:
        return {_local(child.tag): _to_value(child) for child in children}
    text = (element.text or "").strip()
    if name in _LISTS:
        return text.split() if text else []
    return text


def _soap_result(path: Path, result_tag: str) -> ET.Element:
    root = ET.parse(path).getroot()
    return next(e for e in root.iter() if _local(e.tag) == result_tag)


@pytest.fixture
def prod_vessel() -> dict[str, Any]:
    """GetVessel прода в форме zeep-объекта (словарём)."""
    return _to_value(_soap_result(FIXTURES / "GetVessel.xml", "GetVesselResult"))


@pytest.fixture
def prod_data() -> str:
    """GetData прода — сырая строка, как её отдаёт OPC."""
    return _soap_result(FIXTURES / "GetData.xml", "GetDataResult").text or ""
