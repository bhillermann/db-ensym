"""Parity with the CLI implementation.

The same inputs are pushed through ``db_nvrmap.core`` (geopandas, the code
behind the CLI and web interface) and through the plugin's pipeline, and the
results are compared field by field. Needs the sample database and the repo's
dev shell (``nix develop``).
"""

import json
import os

import pytest
from db_nvrmap_qgis.attributes import build_records
from db_nvrmap_qgis.evc import EvcBenchmark
from db_nvrmap_qgis.schemas import ENSYM_2013, ENSYM_2017, NVRMAP, field_names

PROJECT = "Scenario Test"
COLLECTOR = "VegLink"
GAIN = 0.22
HABITAT = 0.4
FORMATS = [NVRMAP, ENSYM_2017, ENSYM_2013]

pytest.importorskip("geopandas")
pytest.importorskip("shapely")


@pytest.fixture(scope="module")
def core(tmp_path_factory, evc_workbook, db_settings):
    """The CLI module, configured against the sample database."""
    if db_settings["port"] != 5432:
        pytest.skip("The CLI connects without a port, so the test database must use 5432")
    module = pytest.importorskip("db_nvrmap.core")
    pytest.importorskip("sqlalchemy")
    pytest.importorskip("geoalchemy2")

    config_dir = tmp_path_factory.mktemp("nvrmap-config")
    (config_dir / "config.json").write_text(
        json.dumps(
            {
                "db_connection": {
                    "db_type": "postgresql+psycopg2",
                    "username": db_settings["user"],
                    "password": db_settings["password"],
                    "host": db_settings["host"],
                    "database": db_settings["database"],
                },
                "evc_data": evc_workbook,
                "attribute_table": {
                    "project": PROJECT,
                    "collector": COLLECTOR,
                    "default_gain_score": GAIN,
                    "default_habitat_score": HABITAT,
                },
            }
        )
    )
    # Environment overrides would win over the config file, so clear them.
    for name in (
        "NVRMAP_DB_TYPE",
        "NVRMAP_DB_USER",
        "NVRMAP_DB_PASSWORD",
        "NVRMAP_DB_HOST",
        "NVRMAP_DB_NAME",
        "NVRMAP_EVC_DATA",
    ):
        os.environ.pop(name, None)
    os.environ["NVRMAP_CONFIG"] = str(config_dir)
    return module


@pytest.fixture(scope="module")
def benchmark(evc_workbook):
    return EvcBenchmark.from_xlsx(evc_workbook)


def plugin_records(rows, view_pfis, output_format, benchmark):
    return build_records(
        rows,
        view_pfis,
        output_format,
        project=PROJECT,
        collector=COLLECTOR,
        gain_score=GAIN,
        habitat_score=HABITAT,
        bcs_lookup=benchmark.bcs if output_format == ENSYM_2017 else None,
    )


def core_format(core, output_format):
    """Translate the plugin's format key into the CLI's enum."""
    return {
        NVRMAP: core.OutputFormat.NVRMAP,
        ENSYM_2017: core.OutputFormat.ENSYM_2017,
        ENSYM_2013: core.OutputFormat.ENSYM_2013,
    }[output_format]


def assert_matches_cli(records, rows, cli_gdf, output_format):
    """Compare plugin records and geometries with a CLI GeoDataFrame."""
    from shapely import wkb

    assert len(records) == len(cli_gdf)
    for index, (record, row) in enumerate(zip(records, rows)):
        cli_row = cli_gdf.iloc[index]
        for name in field_names(output_format):
            expected = cli_row[name]
            actual = record[name]
            if name == "HH_D":
                # The CLI keeps the date as a string; the plugin uses a date.
                assert actual.isoformat() == str(expected), name
            elif name == "surv_date":
                # The CLI builds this as a string even though the schema is int.
                assert int(actual) == int(expected), name
            elif isinstance(expected, float) or isinstance(actual, float):
                assert actual == pytest.approx(expected, abs=1e-9), name
            else:
                assert actual == expected, name
        assert wkb.loads(row["geom_wkb"]).equals_exact(
            cli_gdf.geometry.iloc[index], 1e-6
        )


@pytest.mark.parametrize("output_format", FORMATS)
def test_pfi_mode_matches_the_cli(core, db, tables, benchmark, output_format):
    rows = db.fetch_for_pfis([1], tables)
    records = plugin_records(rows, ["1"], output_format, benchmark)

    options = core.ProcessingOptions(
        view_pfi=[1], output_format=core_format(core, output_format)
    )
    cli_gdf = core.generate_shapefile_to_gdf(options)

    assert_matches_cli(records, rows, cli_gdf, output_format)


@pytest.mark.parametrize("output_format", FORMATS)
def test_geometry_mode_matches_the_cli(core, db, tables, benchmark, tmp_path, output_format):
    import geopandas as gpd
    from shapely.geometry import box

    boundary = box(0, 0, 400, 200)
    input_path = tmp_path / "boundary.shp"
    gpd.GeoDataFrame({"name": ["site"]}, geometry=[boundary], crs="EPSG:7899").to_file(
        input_path
    )

    rows = db.fetch_for_geometry(boundary.wkb, tables)
    for row in rows:  # the task assigns the site key
        row["view_pfi"] = "0"
    records = plugin_records(rows, ["0"], output_format, benchmark)

    options = core.ProcessingOptions(
        view_pfi=[],
        input_shapefile=str(input_path),
        output_format=core_format(core, output_format),
    )
    cli_gdf = core.generate_shapefile_to_gdf(options)

    assert_matches_cli(records, rows, cli_gdf, output_format)


def test_multi_pfi_numbering(core, db, tables, benchmark):
    """Each parcel gets its own site, which the CLI does not manage.

    ``db_nvrmap.core`` keys its site lookup on the PFI values as strings while
    the rows carry whatever type the database column has, so with a numeric
    ``parcel_view.pfi`` every row falls back to site 1. The plugin normalises
    both sides, so each parcel becomes its own site.
    """
    rows = db.fetch_for_pfis([1, 2], tables)
    records = plugin_records(rows, ["1", "2"], NVRMAP, benchmark)

    zones_by_site = {}
    for record in records:
        zones_by_site.setdefault(record["site_id"], []).append(record["zone_id"])
    assert sorted(zones_by_site) == [1, 2]
    assert zones_by_site[1] == ["A", "B", "C"]
    assert zones_by_site[2] == ["A"]

    options = core.ProcessingOptions(view_pfi=[1, 2], output_format=core.OutputFormat.NVRMAP)
    cli_gdf = core.generate_shapefile_to_gdf(options)
    assert set(cli_gdf["site_id"]) == {1}


def test_property_view_pfis_match_the_cli(core, db, tables, benchmark):
    rows = db.fetch_for_pfis(
        db.resolve_parcel_pfis([500], tables, property_view=True), tables
    )
    records = plugin_records(rows, ["1"], NVRMAP, benchmark)

    options = core.ProcessingOptions(
        view_pfi=[500],
        property_view=True,
        output_format=core.OutputFormat.NVRMAP,
    )
    cli_gdf = core.generate_shapefile_to_gdf(options)

    assert_matches_cli(records, rows, cli_gdf, NVRMAP)
