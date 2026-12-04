"""Tests for the attribute logic (site/zone IDs, codes, output records)."""

from datetime import date

import pytest
from db_nvrmap_qgis.attributes import (
    build_records,
    canonical_pfi,
    format_bioevc_ensym,
    format_bioevc_nvrmap,
    generate_zone_id,
    normalise_bcs,
    site_index_map,
)
from db_nvrmap_qgis.schemas import ENSYM_2013, ENSYM_2017, NVRMAP

SURVEY_DATE = date(2026, 12, 4)


def make_rows():
    """Three rows in bioregion order, as the database returns them."""
    return [
        {"view_pfi": "1", "bioregcode": "GipP", "evc": 11, "area_ha": 4.5872},
        {"view_pfi": "1", "bioregcode": "VVP", "evc": 11, "area_ha": 0.94},
        {"view_pfi": "1", "bioregcode": "VVP", "evc": 22, "area_ha": 1.7672},
    ]


@pytest.mark.parametrize(
    "value,expected",
    [
        (378176, "378176"),
        (378176.0, "378176"),
        ("378176", "378176"),
        ("  378176 ", "378176"),
        ("378176.0", "378176"),
        ("00123", "00123"),
        ("A12", "A12"),
    ],
)
def test_canonical_pfi(value, expected):
    assert canonical_pfi(value) == expected


@pytest.mark.parametrize("value", [None, "", "   ", 12.5, True])
def test_canonical_pfi_rejects_bad_values(value):
    with pytest.raises(ValueError):
        canonical_pfi(value)


@pytest.mark.parametrize(
    "count,expected",
    [(1, "A"), (2, "B"), (26, "Z"), (27, "AA"), (28, "BB"), (52, "ZZ")],
)
def test_generate_zone_id(count, expected):
    counts = [count - 1]
    counts[0] += 1
    assert generate_zone_id(counts, 1) == expected


@pytest.mark.parametrize(
    "bioregcode,evc,expected",
    [
        ("GipP", 11, "GipP0011"),
        ("VVP", 22, "VVP_0022"),
        ("Gip", 5, "Gip_0005"),
        ("Gippsland", 5, "Gippsland0005"),
    ],
)
def test_format_bioevc_nvrmap(bioregcode, evc, expected):
    assert format_bioevc_nvrmap(bioregcode, evc) == expected


def test_format_bioevc_ensym():
    assert format_bioevc_ensym("GipP", 11) == "GipP0011"
    assert format_bioevc_ensym("VVP", 22) == "VVP_0022"
    assert format_bioevc_ensym("Gip", 5) == "Gip_0005"
    # The CLI leaves codes longer than four characters empty for EnSym.
    assert format_bioevc_ensym("Gippsland", 5) == ""


@pytest.mark.parametrize(
    "value,expected",
    [
        ("Endangered", "E"),
        ("Vulnerable", "V"),
        ("LC", "LC"),
        ("TBC", "LC"),
        ("", "LC"),
        (None, "LC"),
        (5, "LC"),
    ],
)
def test_normalise_bcs(value, expected):
    assert normalise_bcs(value) == expected


def test_site_index_map():
    assert site_index_map(["1"]) == {}
    assert site_index_map(["1", "2"]) == {"1": 1, "2": 2}


def test_nvrmap_records_for_one_site():
    records = build_records(
        make_rows(),
        ["1"],
        NVRMAP,
        project="Scenario Test",
        collector="VegLink",
        gain_score=0.22,
        habitat_score=0.4,
        survey_date=SURVEY_DATE,
    )
    assert [record["zone_id"] for record in records] == ["A", "B", "C"]
    assert [record["site_id"] for record in records] == [1, 1, 1]
    assert [record["veg_codes"] for record in records] == [
        "GipP0011",
        "VVP_0011",
        "VVP_0022",
    ]
    assert records[0] == {
        "site_id": 1,
        "zone_id": "A",
        "prop_id": "Scenario Test",
        "vlot": 0,
        "lot": 0,
        "recruits": 0,
        "type": "p",
        "cp": "VegLink",
        "veg_codes": "GipP0011",
        "lt_count": 0,
        "cond_score": 0.4,
        "gain_score": 0.22,
        "surv_date": 20261204,
    }


def test_zone_ids_restart_for_each_site():
    rows = [
        {"view_pfi": "1", "bioregcode": "GipP", "evc": 11, "area_ha": 1.0},
        {"view_pfi": "2", "bioregcode": "GipP", "evc": 11, "area_ha": 2.0},
        {"view_pfi": "1", "bioregcode": "VVP", "evc": 22, "area_ha": 3.0},
        {"view_pfi": "2", "bioregcode": "VVP", "evc": 22, "area_ha": 4.0},
    ]
    records = build_records(
        rows,
        ["1", "2"],
        NVRMAP,
        project="P",
        collector="C",
        gain_score=0.1,
        habitat_score=0.2,
        survey_date=SURVEY_DATE,
    )
    assert [(r["site_id"], r["zone_id"]) for r in records] == [
        (1, "A"),
        (2, "A"),
        (1, "B"),
        (2, "B"),
    ]


def test_ensym_2017_records():
    records = build_records(
        make_rows(),
        ["1"],
        ENSYM_2017,
        project="Scenario Test",
        collector="VegLink",
        gain_score=0.3,
        habitat_score=0.5,
        bcs_lookup=lambda code: {"GipP0011": "E", "VVP_0011": "V"}.get(code, "LC"),
        survey_date=SURVEY_DATE,
    )
    assert list(records[0]) == [
        "HH_PAI",
        "HH_D",
        "HH_CP",
        "HH_SI",
        "HH_ZI",
        "HH_VAC",
        "HH_EVC",
        "BCS",
        "LT_CNT",
        "HH_H_S",
        "G_S",
        "HH_A",
    ]
    assert records[0]["HH_PAI"] == "Scenario Test"
    assert records[0]["HH_D"] == SURVEY_DATE
    assert records[0]["HH_CP"] == "VegLink"
    assert records[0]["HH_SI"] == 1
    assert records[0]["HH_ZI"] == "A"
    assert records[0]["HH_VAC"] == "P"
    assert records[0]["HH_EVC"] == "GipP0011"
    assert records[0]["BCS"] == "E"
    assert records[0]["LT_CNT"] == 0
    assert records[0]["HH_H_S"] == 0.5
    assert records[0]["G_S"] == 0.3
    assert records[0]["HH_A"] == pytest.approx(4.5872)
    assert [record["BCS"] for record in records] == ["E", "V", "LC"]


def test_ensym_2013_drops_evc_fields_and_renames_gain():
    records = build_records(
        make_rows(),
        ["1"],
        ENSYM_2013,
        project="P",
        collector="C",
        gain_score=0.3,
        habitat_score=0.5,
        survey_date=SURVEY_DATE,
    )
    assert list(records[0]) == [
        "HH_PAI",
        "HH_SI",
        "HH_ZI",
        "HH_VAC",
        "HH_CP",
        "HH_D",
        "HH_H_S",
        "G_HA",
        "HH_A",
    ]
    assert records[0]["G_HA"] == 0.3
    assert "HH_EVC" not in records[0]
    assert "BCS" not in records[0]


def test_build_records_rejects_unknown_format():
    with pytest.raises(ValueError):
        build_records([], ["1"], "csv", "", "", 0.1, 0.2)


def test_build_records_defaults_to_today():
    records = build_records(make_rows()[:1], ["1"], NVRMAP, "P", "C", 0.1, 0.2)
    assert records[0]["surv_date"] == int(date.today().strftime("%Y%m%d"))
