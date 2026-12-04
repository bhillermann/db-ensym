"""Integration tests for the PostGIS queries.

These need the sample database from ``setup_test_db.sh``.
"""

from dataclasses import replace

import pytest
from db_nvrmap_qgis.db import DatabaseError, NvrmapDb
from db_nvrmap_qgis.models import (
    GEOMETRY_TABLES,
    PFI_TABLES,
    DbSettings,
    TableNames,
)
from fixture_names import FIXTURE_COLUMNS, FIXTURE_TABLES

#: The same data under other table names, with the usual column names.
ALT_NAMES = TableNames(
    parcel_view="v2.parcels",
    nv1750_evc="v2.evc",
    bioregions="v2.bioregion",
    parcel_property="v2.parcel_property_link",
    parcel_detail="v2.parcel_detail_v2",
    property_detail="v2.property_detail_v2",
)

#: Different table names *and* different column names.
RENAMED_TABLES = TableNames(
    parcel_view="v3.parcels",
    nv1750_evc="v3.evc",
    bioregions="v3.bioregion",
    parcel_property="v3.parcel_property_link",
    parcel_detail="v3.parcel_detail_v2",
    property_detail="v3.property_detail_v2",
)
RENAMED_COLUMNS = {
    "parcel_view.pfi": "parcel_pfi",
    "parcel_view.geom": "geometry",
    "nv1750_evc.evc": "evc_code",
    "nv1750_evc.geom": "geometry",
    "bioregions.bioregcode": "code",
    "bioregions.geom": "geometry",
    "parcel_property.pr_pfi": "property_pfi",
    "parcel_property.parcel_pfi": "parcel_pfi",
    "parcel_detail.pfi": "parcel_pfi",
    "parcel_detail.view_pfi": "parcel_view_pfi",
    "property_detail.pfi": "property_pfi",
    "property_detail.view_pfi": "property_view_pfi",
}


def wkb_of_box(minx, miny, maxx, maxy):
    """WKB for a simple box, built with PyQGIS when available, else shapely."""
    wkt = (
        f"POLYGON(({minx} {miny}, {maxx} {miny}, {maxx} {maxy}, "
        f"{minx} {maxy}, {minx} {miny}))"
    )
    try:
        from qgis.core import QgsGeometry
    except ImportError:
        pass
    else:
        return bytes(QgsGeometry.fromWkt(wkt).asWkb())

    shapely = pytest.importorskip("shapely.geometry")
    from shapely import wkb

    return wkb.dumps(shapely.box(minx, miny, maxx, maxy))


def summary(rows):
    """The comparable part of a result set."""
    return [
        (row["view_pfi"], row["bioregcode"], row["evc"], round(row["area_ha"], 4))
        for row in rows
    ]


# -- resolving table names ----------------------------------------------
def test_resolve_tables_quotes_the_real_names(tables):
    parcel = tables["parcel_view"]
    assert parcel.configured == "parcel_view"
    assert parcel.schema == "public"
    assert parcel.name == "parcel_view"
    assert parcel.sql == '"public"."parcel_view"'
    assert str(parcel) == "public.parcel_view"
    assert set(tables) == set(PFI_TABLES)


def test_resolve_tables_for_geometry_mode(db):
    tables = db.resolve_tables(FIXTURE_TABLES, GEOMETRY_TABLES)
    assert set(tables) == set(GEOMETRY_TABLES)


def test_resolve_tables_accepts_a_dict(db):
    tables = db.resolve_tables({"parcel_view": "parcel_view"}, ("parcel_view",))
    assert tables["parcel_view"].name == "parcel_view"


def test_resolve_tables_reports_missing_tables(db):
    names = replace(
        FIXTURE_TABLES, parcel_view="not_a_table", bioregions="also_missing"
    )
    with pytest.raises(DatabaseError) as excinfo:
        db.resolve_tables(names)
    message = str(excinfo.value)
    assert "parcel_view (not_a_table)" in message
    assert "bioregions (also_missing)" in message
    # Tables that do exist are not reported.
    assert "nv1750_evc" not in message


def test_resolve_tables_reports_unset_names(db):
    with pytest.raises(DatabaseError, match="bioregions \\(no name set\\)"):
        db.resolve_tables(TableNames(bioregions=""))


def test_resolve_tables_handles_schema_qualified_names(db):
    tables = db.resolve_tables(ALT_NAMES)
    assert tables["parcel_view"].schema == "v2"
    assert tables["parcel_view"].name == "parcels"
    assert tables["parcel_view"].sql == '"v2"."parcels"'


def test_resolve_tables_handles_quoted_case_sensitive_names(db):
    names = TableNames(parcel_view='v2."ParcelView"')
    tables = db.resolve_tables(names, ("parcel_view",))
    assert tables["parcel_view"].sql == '"v2"."ParcelView"'


# -- resolving column names ---------------------------------------------
def test_table_columns_lists_the_real_columns(db, tables):
    columns = db.table_columns(tables["bioregions"])
    assert columns == ["bioregcode", "bioregion", "geom"]


def test_resolve_columns_uses_the_defaults(db, tables):
    columns = db.resolve_columns(tables, FIXTURE_COLUMNS)
    code = columns["bioregions.bioregcode"]
    assert code.configured == "bioregcode"
    assert code.table == "bioregions"
    assert code.name == "bioregcode"
    assert code.sql == '"bioregcode"'
    assert str(code) == "bioregions.bioregcode"


def test_resolve_columns_only_covers_resolved_tables(db):
    tables = db.resolve_tables(FIXTURE_TABLES, GEOMETRY_TABLES)
    columns = db.resolve_columns(tables, FIXTURE_COLUMNS)
    assert set(columns) == {
        "parcel_view.pfi",
        "parcel_view.geom",
        "nv1750_evc.evc",
        "nv1750_evc.geom",
        "bioregions.bioregcode",
        "bioregions.geom",
    }


def test_resolve_columns_reports_what_the_table_has(db, tables):
    columns = {**FIXTURE_COLUMNS, "bioregions.bioregcode": "nope"}
    with pytest.raises(DatabaseError) as excinfo:
        db.resolve_columns(tables, columns)
    message = str(excinfo.value)
    assert "bioregions.bioregcode" in message
    assert "'nope'" in message
    assert "that table has: bioregcode, bioregion, geom" in message


def test_resolve_columns_reports_unset_names(db, tables):
    columns = {**FIXTURE_COLUMNS, "nv1750_evc.evc": "  "}
    with pytest.raises(DatabaseError, match="nv1750_evc.evc \\(no name set\\)"):
        db.resolve_columns(tables, columns)


def test_resolve_columns_accepts_quoted_names(db, tables):
    columns = {**FIXTURE_COLUMNS, "bioregions.bioregcode": '"bioregcode"'}
    resolved = db.resolve_columns(tables, columns)
    assert resolved["bioregions.bioregcode"].name == "bioregcode"


def test_resolve_columns_matches_regardless_of_case(db):
    names = TableNames(
        parcel_view="v3.parcels",
        nv1750_evc="v3.evc",
        bioregions='v3."BioregionMixed"',
    )
    tables = db.resolve_tables(names, GEOMETRY_TABLES)
    columns = {
        **FIXTURE_COLUMNS,
        "bioregions.bioregcode": "bioregcode",  # the real column is BioRegCode
        "parcel_view.pfi": "parcel_pfi",
        "parcel_view.geom": "geometry",
        "nv1750_evc.evc": "evc_code",
        "nv1750_evc.geom": "geometry",
    }
    resolved = db.resolve_columns(tables, columns)
    assert resolved["bioregions.bioregcode"].name == "BioRegCode"
    assert resolved["bioregions.bioregcode"].sql == '"BioRegCode"'


def test_resolve_schema_resolves_everything(db):
    schema = db.resolve_schema(FIXTURE_TABLES, FIXTURE_COLUMNS)
    assert schema.table("parcel_view") == '"public"."parcel_view"'
    assert schema.column("bioregions.bioregcode") == '"bioregcode"'


# -- queries -------------------------------------------------------------
def test_parcel_srid(db, schema):
    assert db.parcel_srid(schema) == 7899


def test_resolve_parcel_pfis_passthrough(db, schema):
    assert db.resolve_parcel_pfis([1, "2"], schema) == ["1", "2"]


def test_resolve_property_view_pfis(db, schema):
    assert db.resolve_parcel_pfis([500], schema, property_view=True) == ["1"]
    assert db.resolve_parcel_pfis([501], schema, property_view=True) == ["2"]
    assert db.resolve_parcel_pfis([999], schema, property_view=True) == []


def test_fetch_for_pfis(db, schema):
    rows = db.fetch_for_pfis([1], schema)
    assert [(row["bioregcode"], row["evc"]) for row in rows] == [
        ("GipP", 11),
        ("VVP", 11),
        ("VVP", 22),
    ]
    assert {row["view_pfi"] for row in rows} == {"1"}
    assert [round(row["area_ha"], 4) for row in rows] == [4.5872, 0.94, 1.7672]
    for row in rows:
        assert isinstance(row["geom_wkb"], bytes)
        assert row["geom_wkb"][:2] == b"\x01\x03"  # little-endian polygon


def test_fetch_for_pfis_orders_by_bioregion(db, schema):
    rows = db.fetch_for_pfis([1, 2], schema)
    assert [row["bioregcode"] for row in rows] == sorted(
        row["bioregcode"] for row in rows
    )
    assert {row["view_pfi"] for row in rows} == {"1", "2"}


def test_fetch_for_pfis_without_matches(db, schema):
    assert db.fetch_for_pfis([999], schema) == []


def test_fetch_for_geometry(db, schema):
    rows = db.fetch_for_geometry(wkb_of_box(0, 0, 400, 200), schema)
    assert [(row["bioregcode"], row["evc"]) for row in rows] == [
        ("GipP", 11),
        ("VVP", 11),
        ("VVP", 22),
    ]
    assert [round(row["area_ha"], 4) for row in rows] == [4.5872, 0.94, 1.7672]
    # Geometry mode has no parcel PFI; the task assigns site keys itself.
    assert all(row["view_pfi"] is None for row in rows)


def test_fetch_for_geometry_clips_to_the_parcel_buffer(db, schema):
    """The input box is 400 x 200, but the 6 m inward buffer shrinks it."""
    rows = db.fetch_for_geometry(wkb_of_box(0, 0, 400, 200), schema)
    total = sum(row["area_ha"] for row in rows)
    assert total == pytest.approx(388 * 188 / 10000)


def test_fetch_for_geometry_outside_any_parcel(db, schema):
    far_away = wkb_of_box(10000, 10000, 10100, 10100)
    assert db.count_parcels(far_away, schema) == 0
    assert db.fetch_for_geometry(far_away, schema) == []


def test_count_parcels(db, schema):
    # A box strictly inside parcel 1, and one spanning both parcels. Boxes that
    # merely touch a parcel edge also count, as ST_Intersects includes touching.
    assert db.count_parcels(wkb_of_box(10, 10, 390, 190), schema) == 1
    assert db.count_parcels(wkb_of_box(0, 0, 600, 200), schema) == 2


def test_geometry_covering_two_parcels_keeps_the_gap(db, schema):
    """Buffering before unioning keeps the gap between adjacent parcels."""
    rows = db.fetch_for_geometry(wkb_of_box(0, 0, 600, 200), schema)
    assert len(rows) == 4
    total = sum(row["area_ha"] for row in rows)
    # Parcel 1 buffers to 388 m wide, parcel 2 to 188 m. Buffering the union
    # instead would have added the 12 m gap between them.
    assert total == pytest.approx((388 + 188) * 188 / 10000)


def test_numeric_pfi_column_rejects_non_numeric_values(db, schema):
    with pytest.raises(ValueError, match="not a whole number"):
        db.fetch_for_pfis(["not-a-number"], schema)


def test_text_pfi_columns_get_string_parameters(db, schema, monkeypatch):
    """When the PFI column is text the values must stay strings."""
    seen = {}

    def spy(self, sql, params=None):
        if params and "pfis" in params:
            seen["pfis"] = params["pfis"]
        return []

    monkeypatch.setattr(NvrmapDb, "_execute", spy)
    monkeypatch.setattr(NvrmapDb, "_column_type", lambda self, table, column: "text")
    db.fetch_for_pfis(["1"], schema)
    assert seen["pfis"] == ["1"]


def test_numeric_pfi_columns_get_integer_parameters(db, schema, monkeypatch):
    seen = {}

    def spy(self, sql, params=None):
        if params and "pfis" in params:
            seen["pfis"] = params["pfis"]
        return []

    monkeypatch.setattr(NvrmapDb, "_execute", spy)
    monkeypatch.setattr(NvrmapDb, "_column_type", lambda self, table, column: "bigint")
    db.fetch_for_pfis(["1", 2], schema)
    assert seen["pfis"] == [1, 2]


# -- configurable names --------------------------------------------------
def test_queries_work_against_renamed_tables(db, schema):
    alt = db.resolve_schema(ALT_NAMES, FIXTURE_COLUMNS)

    assert summary(db.fetch_for_pfis([1], alt)) == summary(
        db.fetch_for_pfis([1], schema)
    )
    assert summary(db.fetch_for_geometry(wkb_of_box(0, 0, 400, 200), alt)) == summary(
        db.fetch_for_geometry(wkb_of_box(0, 0, 400, 200), schema)
    )
    assert db.resolve_parcel_pfis([500], alt, property_view=True) == ["1"]
    assert db.count_parcels(wkb_of_box(0, 0, 600, 200), alt) == 2


def test_queries_work_against_a_quoted_case_sensitive_table(db, schema):
    names = TableNames(
        parcel_view='v2."ParcelView"',
        nv1750_evc="v2.evc",
        bioregions="v2.bioregion",
    )
    alt = db.resolve_schema(names, FIXTURE_COLUMNS, GEOMETRY_TABLES)
    assert summary(db.fetch_for_pfis([1], alt)) == summary(
        db.fetch_for_pfis([1], schema)
    )


def test_queries_work_against_renamed_tables_and_columns(db, schema):
    """The v3 views also drop the columns the plugin does not need."""
    alt = db.resolve_schema(RENAMED_TABLES, RENAMED_COLUMNS)

    assert summary(db.fetch_for_pfis([1], alt)) == summary(
        db.fetch_for_pfis([1], schema)
    )
    assert summary(db.fetch_for_geometry(wkb_of_box(0, 0, 400, 200), alt)) == summary(
        db.fetch_for_geometry(wkb_of_box(0, 0, 400, 200), schema)
    )
    assert db.resolve_parcel_pfis([500], alt, property_view=True) == ["1"]
    assert db.count_parcels(wkb_of_box(0, 0, 600, 200), alt) == 2


def test_renamed_columns_are_reported_when_wrong(db):
    columns = {**RENAMED_COLUMNS, "bioregions.bioregcode": "bioregcode"}
    with pytest.raises(DatabaseError) as excinfo:
        db.resolve_schema(RENAMED_TABLES, columns)
    message = str(excinfo.value)
    assert "bioregions.bioregcode" in message
    assert "that table has: code, geometry" in message


# -- connecting ----------------------------------------------------------
def test_service_connection(service_file):
    """A service name is enough; libpq reads the rest from the file."""
    db = NvrmapDb.connect(DbSettings(service="nvrmap-test"))
    try:
        schema = db.resolve_schema(FIXTURE_TABLES, FIXTURE_COLUMNS)
        assert schema.tables["parcel_view"].name == "parcel_view"
        assert db.fetch_for_pfis([1], schema)
    finally:
        db.close()


def test_unknown_service_fails(service_file):
    with pytest.raises(DatabaseError, match="Could not connect"):
        NvrmapDb.connect(DbSettings(service="no-such-service"))


def test_connect_failure_is_wrapped():
    with pytest.raises(DatabaseError, match="Could not connect"):
        NvrmapDb.connect(
            DbSettings(
                host="127.0.0.1",
                port=1,
                database="nope",
                username="nobody",
                service="",
            ),
            password="",
            connect_timeout=1,
        )
