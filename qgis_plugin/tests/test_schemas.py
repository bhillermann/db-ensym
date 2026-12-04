"""Tests for the output schemas and field spec parsing."""

import pytest
from db_nvrmap_qgis.schemas import (
    ENSYM_2013,
    ENSYM_2017,
    FORMAT_LABELS,
    NVRMAP,
    SCHEMAS,
    field_names,
    parse_field_spec,
)


def test_field_names_follow_schema_order():
    assert field_names(NVRMAP)[:3] == ["site_id", "zone_id", "prop_id"]
    assert field_names(ENSYM_2017)[:3] == ["HH_PAI", "HH_D", "HH_CP"]
    assert field_names(ENSYM_2013)[-3:] == ["HH_H_S", "G_HA", "HH_A"]


def test_formats_are_offered_in_order():
    assert list(FORMAT_LABELS) == [NVRMAP, ENSYM_2017, ENSYM_2013]


@pytest.mark.parametrize(
    "spec,expected",
    [
        ("str:11", ("str", 11, 0)),
        ("int", ("int", 0, 0)),
        ("int:2", ("int", 2, 0)),
        ("float:5.4", ("float", 5, 4)),
        ("float:3.2", ("float", 3, 2)),
        ("date", ("date", 0, 0)),
    ],
)
def test_parse_field_spec(spec, expected):
    assert parse_field_spec(spec) == expected


def test_parse_field_spec_rejects_unknown_type():
    with pytest.raises(ValueError):
        parse_field_spec("blob:4")


def test_schemas_match_the_cli():
    """The plugin must write the same fields as db_nvrmap.core."""
    core = pytest.importorskip("db_nvrmap.core")
    assert dict(SCHEMAS[NVRMAP]) == core.NVRMAP_SCHEMA["properties"]
    assert dict(SCHEMAS[ENSYM_2017]) == core.ENSYM_2017_SCHEMA["properties"]
    assert dict(SCHEMAS[ENSYM_2013]) == core.ENSYM_2013_SCHEMA["properties"]
