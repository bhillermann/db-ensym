"""Integration tests for the PostGIS queries.

These need the sample database from ``setup_test_db.sh``.
"""

import pytest
from db_nvrmap_qgis.db import GEOMETRY_TABLES, PFI_TABLES, NvrmapDb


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


def test_required_tables_are_present(db):
    assert db.missing_tables(PFI_TABLES) == []
    assert db.missing_tables(GEOMETRY_TABLES) == []


def test_missing_tables_are_reported(db):
    assert db.missing_tables(["parcel_view", "no_such_table"]) == ["no_such_table"]


def test_parcel_srid(db):
    assert db.parcel_srid() == 7899


def test_resolve_parcel_pfis_passthrough(db):
    assert db.resolve_parcel_pfis([1, "2"]) == ["1", "2"]


def test_resolve_property_view_pfis(db):
    assert db.resolve_parcel_pfis([500], property_view=True) == ["1"]
    assert db.resolve_parcel_pfis([501], property_view=True) == ["2"]
    assert db.resolve_parcel_pfis([999], property_view=True) == []


def test_fetch_for_pfis(db):
    rows = db.fetch_for_pfis([1])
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


def test_fetch_for_pfis_orders_by_bioregion(db):
    rows = db.fetch_for_pfis([1, 2])
    assert [row["bioregcode"] for row in rows] == sorted(
        row["bioregcode"] for row in rows
    )
    assert {row["view_pfi"] for row in rows} == {"1", "2"}


def test_fetch_for_pfis_without_matches(db):
    assert db.fetch_for_pfis([999]) == []


def test_fetch_for_geometry(db):
    rows = db.fetch_for_geometry(wkb_of_box(0, 0, 400, 200))
    assert [(row["bioregcode"], row["evc"]) for row in rows] == [
        ("GipP", 11),
        ("VVP", 11),
        ("VVP", 22),
    ]
    assert [round(row["area_ha"], 4) for row in rows] == [4.5872, 0.94, 1.7672]
    # Geometry mode has no parcel PFI; the task assigns site keys itself.
    assert all(row["view_pfi"] is None for row in rows)


def test_fetch_for_geometry_clips_to_the_parcel_buffer(db):
    """The input box is 400 x 200, but the 6 m inward buffer shrinks it."""
    rows = db.fetch_for_geometry(wkb_of_box(0, 0, 400, 200))
    total = sum(row["area_ha"] for row in rows)
    assert total == pytest.approx(388 * 188 / 10000)


def test_fetch_for_geometry_outside_any_parcel(db):
    far_away = wkb_of_box(10000, 10000, 10100, 10100)
    assert db.count_parcels(far_away) == 0
    assert db.fetch_for_geometry(far_away) == []


def test_count_parcels(db):
    # A box strictly inside parcel 1, and one spanning both parcels. Boxes that
    # merely touch a parcel edge also count, as ST_Intersects includes touching.
    assert db.count_parcels(wkb_of_box(10, 10, 390, 190)) == 1
    assert db.count_parcels(wkb_of_box(0, 0, 600, 200)) == 2


def test_geometry_covering_two_parcels_keeps_the_gap(db):
    """Buffering before unioning keeps the gap between adjacent parcels."""
    rows = db.fetch_for_geometry(wkb_of_box(0, 0, 600, 200))
    assert len(rows) == 4
    total = sum(row["area_ha"] for row in rows)
    # Parcel 1 buffers to 388 m wide, parcel 2 to 188 m. Buffering the union
    # instead would have added the 12 m gap between them.
    assert total == pytest.approx((388 + 188) * 188 / 10000)


def test_numeric_pfi_column_rejects_non_numeric_values(db):
    with pytest.raises(ValueError, match="not a whole number"):
        db.fetch_for_pfis(["not-a-number"])


def test_text_pfi_columns_get_string_parameters(db, monkeypatch):
    """When the PFI column is text the values must stay strings."""
    seen = {}

    def spy(self, sql, params=None):
        if params and "pfis" in params:
            seen["pfis"] = params["pfis"]
        return []

    monkeypatch.setattr(NvrmapDb, "_execute", spy)
    monkeypatch.setattr(NvrmapDb, "_column_type", lambda self, table, column: "text")
    db.fetch_for_pfis(["1"])
    assert seen["pfis"] == ["1"]


def test_numeric_pfi_columns_get_integer_parameters(db, monkeypatch):
    seen = {}

    def spy(self, sql, params=None):
        if params and "pfis" in params:
            seen["pfis"] = params["pfis"]
        return []

    monkeypatch.setattr(NvrmapDb, "_execute", spy)
    monkeypatch.setattr(NvrmapDb, "_column_type", lambda self, table, column: "bigint")
    db.fetch_for_pfis(["1", 2])
    assert seen["pfis"] == [1, 2]


def test_connect_failure_is_wrapped():
    from db_nvrmap_qgis.db import DatabaseError

    with pytest.raises(DatabaseError, match="Could not connect"):
        NvrmapDb.connect(
            host="127.0.0.1",
            port=1,
            database="nope",
            username="nobody",
            password="",
            connect_timeout=1,
        )
