"""Tests for the PyQGIS glue: reading the selection and writing shapefiles."""

import pytest

pytest.importorskip("qgis.core")

from db_nvrmap_qgis.compat import make_field  # noqa: E402
from db_nvrmap_qgis.qgis_io import (  # noqa: E402
    build_fields,
    build_memory_layer,
    default_output_path,
    load_shapefile_layer,
    pfi_values,
    polygon_geometry,
    polygon_layers,
    selected_polygons,
    write_shapefile,
)
from db_nvrmap_qgis.schemas import (  # noqa: E402
    ENSYM_2013,
    ENSYM_2017,
    NVRMAP,
    field_names,
    parse_field_spec,
)
from qgis.core import (  # noqa: E402
    QgsCoordinateReferenceSystem,
    QgsFeature,
    QgsGeometry,
    QgsProject,
    QgsVectorLayer,
)


def box_wkt(minx, miny, maxx, maxy):
    return (
        f"POLYGON(({minx} {miny}, {maxx} {miny}, {maxx} {maxy}, "
        f"{minx} {maxy}, {minx} {miny}))"
    )


def wkb_of(wkt):
    """WKB bytes for a WKT string, built with PyQGIS."""
    return bytes(QgsGeometry.fromWkt(wkt).asWkb())


def memory_layer(name="input", crs="EPSG:7899", fields=(), features=()):
    """Build a memory polygon layer.

    ``fields`` are ``(name, kind)`` pairs for :func:`make_field` and
    ``features`` are ``(wkt, attributes)``.
    """
    layer = QgsVectorLayer(f"Polygon?crs={crs}", name, "memory")
    provider = layer.dataProvider()
    provider.addAttributes([make_field(fname, kind) for fname, kind in fields])
    layer.updateFields()

    built = []
    for wkt, attributes in features:
        feature = QgsFeature(layer.fields())
        feature.setGeometry(QgsGeometry.fromWkt(wkt) if wkt else QgsGeometry())
        feature.setAttributes(list(attributes))
        built.append(feature)
    provider.addFeatures(built)
    layer.updateExtents()
    return layer


def add_to_project(layer):
    QgsProject.instance().addMapLayer(layer)
    return layer


def select_all(layer):
    layer.selectAll()
    return layer


# -- reading the selection ------------------------------------------------
def test_selected_polygons(qgis_app):
    layer = add_to_project(
        memory_layer(
            features=[
                (box_wkt(0, 0, 400, 200), [1]),
                (box_wkt(400, 0, 600, 200), [2]),
            ]
        )
    )
    select_all(layer)
    polygons = selected_polygons(layer)
    assert len(polygons) == 2
    assert [polygon.feature_id for polygon in polygons] == [1, 2]
    for polygon in polygons:
        geometry = polygon_geometry(polygon.wkb)
        assert geometry is not None
        assert geometry.area() > 0
    assert polygon_geometry(polygons[0].wkb).boundingBox().width() == pytest.approx(400)


def test_only_selected_features_are_used(qgis_app):
    layer = add_to_project(
        memory_layer(
            features=[
                (box_wkt(0, 0, 400, 200), [1]),
                (box_wkt(400, 0, 600, 200), [2]),
            ]
        )
    )
    layer.selectByIds([2])
    polygons = selected_polygons(layer)
    assert [polygon.feature_id for polygon in polygons] == [2]


def test_multipolygons_are_exploded(qgis_app):
    wkt = (
        "MULTIPOLYGON(((0 0, 100 0, 100 100, 0 100, 0 0)),"
        "((200 0, 300 0, 300 100, 200 100, 200 0)))"
    )
    layer = add_to_project(memory_layer(features=[(wkt, [1])]))
    select_all(layer)
    polygons = selected_polygons(layer)
    assert len(polygons) == 2
    assert [polygon.part for polygon in polygons] == [1, 2]
    assert all("part" in polygon.label for polygon in polygons)


def test_geometries_are_reprojected_to_7899(qgis_app):
    # A small box near Melbourne in WGS84.
    wkt = "POLYGON((144.9 -37.8, 145.0 -37.8, 145.0 -37.7, 144.9 -37.7, 144.9 -37.8))"
    layer = add_to_project(memory_layer(crs="EPSG:4326", features=[(wkt, [1])]))
    select_all(layer)
    polygons = selected_polygons(layer)
    assert len(polygons) == 1
    bounds = polygon_geometry(polygons[0].wkb).boundingBox()
    assert bounds.xMinimum() > 1_000_000  # Victorian grid coordinates
    assert bounds.width() > 1000  # degrees became metres


def test_invalid_geometry_is_repaired(qgis_app):
    bowtie = "POLYGON((0 0, 10 10, 10 0, 0 10, 0 0))"  # self intersecting
    layer = add_to_project(memory_layer(features=[(bowtie, [1])]))
    select_all(layer)
    messages = []
    polygons = selected_polygons(layer, log=messages.append)
    assert polygons
    assert any("invalid" in message for message in messages)
    for polygon in polygons:
        assert polygon_geometry(polygon.wkb).isGeosValid()


def test_empty_geometry_is_skipped(qgis_app):
    layer = add_to_project(
        memory_layer(
            features=[(None, [1]), (box_wkt(0, 0, 10, 10), [2])],
        )
    )
    select_all(layer)
    messages = []
    polygons = selected_polygons(layer, log=messages.append)
    assert [polygon.feature_id for polygon in polygons] == [2]
    assert any("no geometry" in message for message in messages)


def test_pfi_values(qgis_app):
    layer = add_to_project(
        memory_layer(
            fields=[("pfi", "int"), ("label", "str")],
            features=[
                (box_wkt(0, 0, 10, 10), [378176, "a"]),
                (box_wkt(20, 0, 30, 10), [87654321, "b"]),
            ],
        )
    )
    select_all(layer)
    assert pfi_values(layer, "pfi") == ["378176", "87654321"]


def test_pfi_values_rejects_nulls(qgis_app):
    layer = add_to_project(
        memory_layer(
            fields=[("pfi", "int")],
            features=[(box_wkt(0, 0, 10, 10), [None])],
        )
    )
    select_all(layer)
    with pytest.raises(ValueError, match="no pfi value"):
        pfi_values(layer, "pfi")


def test_pfi_values_unknown_field(qgis_app):
    layer = add_to_project(memory_layer(fields=[("pfi", "int")]))
    with pytest.raises(ValueError, match="not found"):
        pfi_values(layer, "nope")


def test_polygon_layers_only_lists_polygons(qgis_app):
    add_to_project(memory_layer(name="polygons"))
    line = QgsVectorLayer("LineString?crs=EPSG:7899", "lines", "memory")
    QgsProject.instance().addMapLayer(line)
    names = [layer.name() for layer in polygon_layers()]
    assert "polygons" in names
    assert "lines" not in names


# -- writing --------------------------------------------------------------
def _qt_candidates(*names):
    """Every Qt enum value that could represent the given type names."""
    from db_nvrmap_qgis.compat import enum_int
    from qgis.PyQt.QtCore import QMetaType, QVariant

    values = []
    for name in names:
        for owner, path in ((QVariant, name), (QMetaType, f"Type.{name}")):
            value = owner
            for part in path.split("."):
                value = getattr(value, part, None)
                if value is None:
                    break
            if value is not None:
                values.append(enum_int(value))
    return values


def test_build_fields_matches_the_schema(qgis_app):
    from db_nvrmap_qgis.compat import enum_int
    from db_nvrmap_qgis.schemas import SCHEMAS

    expected_types = {
        "str": ("String",),
        "int": ("Int",),
        "float": ("Double",),
        "date": ("Date", "QDate"),
    }
    for output_format in (NVRMAP, ENSYM_2017, ENSYM_2013):
        fields = build_fields(output_format)
        assert [field.name() for field in fields] == field_names(output_format)
        for field in fields:
            kind, length, precision = parse_field_spec(
                SCHEMAS[output_format][field.name()]
            )
            assert enum_int(field.type()) in _qt_candidates(*expected_types[kind]), (
                field.name()
            )
            assert field.length() == length, field.name()
            assert field.precision() == precision, field.name()


def _records_for(output_format):
    if output_format == NVRMAP:
        return [
            {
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
            },
            {
                "site_id": 1,
                "zone_id": "B",
                "prop_id": "Scenario Test",
                "vlot": 0,
                "lot": 0,
                "recruits": 0,
                "type": "p",
                "cp": "VegLink",
                "veg_codes": "VVP_0011",
                "lt_count": 0,
                "cond_score": 0.4,
                "gain_score": 0.22,
                "surv_date": 20261204,
            },
        ]
    from datetime import date

    record = {
        "HH_PAI": "Scenario Test",
        "HH_D": date(2026, 12, 4),
        "HH_CP": "VegLink",
        "HH_SI": 1,
        "HH_ZI": "A",
        "HH_VAC": "P",
        "HH_EVC": "GipP0011",
        "BCS": "E",
        "LT_CNT": 0,
        "HH_H_S": 0.4,
        "G_S": 0.22,
        "HH_A": 4.5872,
        "G_HA": 0.22,
    }
    return [
        {name: record[name] for name in field_names(output_format)},
        {name: record[name] for name in field_names(output_format)},
    ]


@pytest.mark.parametrize("output_format", [NVRMAP, ENSYM_2017, ENSYM_2013])
def test_write_shapefile_roundtrip(qgis_app, tmp_path, output_format):
    records = _records_for(output_format)
    geometries = [wkb_of(box_wkt(0, 0, 100, 100)), wkb_of(box_wkt(200, 0, 300, 100))]
    path = str(tmp_path / f"out_{output_format}.shp")

    written, skipped = write_shapefile(
        path, output_format, list(zip(records, geometries))
    )
    assert (written, skipped) == (2, 0)

    layer = load_shapefile_layer(path)
    assert layer.isValid()
    assert layer.crs().authid() == "EPSG:7899"
    assert [field.name() for field in layer.fields()] == field_names(output_format)
    assert layer.featureCount() == 2

    first = next(layer.getFeatures())
    assert first.geometry().area() == pytest.approx(10000)
    for name in field_names(output_format):
        expected = records[0][name]
        actual = first[name]
        if name == "HH_D":
            assert actual.toString("yyyy-MM-dd") == expected.isoformat()
        elif isinstance(expected, float):
            assert actual == pytest.approx(expected, abs=1e-4)
        else:
            assert actual == expected, name


def test_string_fields_widen_to_fit_the_data(qgis_app, tmp_path):
    """Like the CLI's fiona writer, long values widen the field instead of failing."""
    records = _records_for(ENSYM_2017)
    assert len(records[0]["HH_PAI"]) == 13  # the schema width is 11
    path = str(tmp_path / "wide.shp")
    messages = []

    written, _ = write_shapefile(
        path,
        ENSYM_2017,
        [(records[0], wkb_of(box_wkt(0, 0, 10, 10)))],
        log=messages.append,
    )

    assert written == 1
    assert any("HH_PAI widened from 11 to 13" in message for message in messages)
    layer = load_shapefile_layer(path)
    assert layer.fields().field("HH_PAI").length() == 13
    assert next(layer.getFeatures())["HH_PAI"] == "Scenario Test"


@pytest.mark.parametrize("output_format", [NVRMAP, ENSYM_2017, ENSYM_2013])
def test_build_memory_layer_has_the_same_fields(qgis_app, output_format):
    records = _records_for(output_format)
    geometries = [wkb_of(box_wkt(0, 0, 100, 100)), wkb_of(box_wkt(200, 0, 300, 100))]

    layer, written, skipped = build_memory_layer(
        output_format, list(zip(records, geometries)), name="test result"
    )

    assert (written, skipped) == (2, 0)
    assert layer.isValid()
    assert layer.name() == "test result"
    assert layer.crs().authid() == "EPSG:7899"
    assert [field.name() for field in layer.fields()] == field_names(output_format)
    assert layer.featureCount() == 2

    first = next(layer.getFeatures())
    assert first.geometry().area() == pytest.approx(10000)
    for name in field_names(output_format):
        expected = records[0][name]
        actual = first[name]
        if name == "HH_D":
            assert actual.toString("yyyy-MM-dd") == expected.isoformat()
        elif isinstance(expected, float):
            assert actual == pytest.approx(expected, abs=1e-4)
        else:
            assert actual == expected, name


def test_build_memory_layer_skips_non_polygons(qgis_app):
    records = _records_for(NVRMAP)
    geometries = [
        wkb_of("LINESTRING(0 0, 10 10)"),
        wkb_of(box_wkt(0, 0, 10, 10)),
    ]
    layer, written, skipped = build_memory_layer(
        NVRMAP, list(zip(records, geometries))
    )
    assert (written, skipped) == (1, 1)
    assert layer.featureCount() == 1


def test_write_shapefile_reports_creation_errors(qgis_app, tmp_path):
    records = _records_for(NVRMAP)
    path = str(tmp_path / "missing_folder" / "out.shp")
    with pytest.raises((OSError, ValueError)):
        write_shapefile(
            path, NVRMAP, [(records[0], wkb_of(box_wkt(0, 0, 10, 10)))]
        )


def test_write_shapefile_skips_non_polygons(qgis_app, tmp_path):
    records = _records_for(NVRMAP)
    geometries = [
        wkb_of("LINESTRING(0 0, 10 10)"),
        wkb_of(box_wkt(0, 0, 10, 10)),
    ]
    path = str(tmp_path / "mixed.shp")

    written, skipped = write_shapefile(
        path, NVRMAP, list(zip(records, geometries))
    )
    assert (written, skipped) == (1, 1)
    assert load_shapefile_layer(path).featureCount() == 1


def test_write_shapefile_without_polygons_fails(qgis_app, tmp_path):
    records = _records_for(NVRMAP)
    path = str(tmp_path / "empty.shp")
    with pytest.raises(ValueError, match="No polygon features"):
        write_shapefile(
            path, NVRMAP, [(records[0], wkb_of("LINESTRING(0 0, 1 1)"))]
        )


def test_default_output_path_sanitises_the_layer_name(qgis_app):
    path = default_output_path("My layer (2026)", NVRMAP, "/tmp")
    assert path == f"/tmp/My_layer__2026__{NVRMAP}.shp"


def test_polygon_geometry_rejects_empty_wkb(qgis_app):
    assert polygon_geometry(b"") is None
    assert polygon_geometry(None) is None


def test_output_crs_is_victorian(qgis_app):
    assert QgsCoordinateReferenceSystem("EPSG:7899").isValid()
