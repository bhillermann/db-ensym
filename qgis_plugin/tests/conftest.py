"""Shared fixtures for the plugin tests.

The pure Python tests run anywhere. The database tests need a PostGIS instance
(see ``setup_test_db.sh``) and the QGIS tests need PyQGIS; both skip when their
pieces are not available.
"""

import os
import sys

import pytest

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
PLUGIN_DIR = os.path.dirname(TESTS_DIR)
for path in (PLUGIN_DIR, TESTS_DIR):
    if path not in sys.path:
        sys.path.insert(0, path)

from xlsx_helper import write_workbook  # noqa: E402

#: The EVC benchmark layout the CLI relies on: a BIOEVCCODE column anywhere,
#: and the BCS value in the sixth column.
EVC_HEADER = ["EVC", "EVCCODE", "BIOEVCCODE", "BIOREGION", "EVCNAME", "BCS", "NOTES"]
EVC_ROWS = [
    [11, "0011", "GipP0011", "Gippsland Plain", "EVC 11", "Endangered", ""],
    [11, "0011", "VVP_0011", "Victorian Volcanic Plain", "EVC 11", "Vulnerable", ""],
    [22, "0022", "VVP_0022", "Victorian Volcanic Plain", "EVC 22", "LC", ""],
    [22, "0022", "GipP0022", "Gippsland Plain", "EVC 22", "TBC", ""],
]


def db_env():
    """Return the test database settings, or None when they are not set."""
    host = os.environ.get("NVRMAP_TEST_HOST")
    if not host:
        return None
    return {
        "host": host,
        "port": int(os.environ.get("NVRMAP_TEST_PORT", 5432)),
        "database": os.environ.get("NVRMAP_TEST_DB", "gisdb_test"),
        "user": os.environ.get("NVRMAP_TEST_USER", "postgres"),
        "password": os.environ.get("NVRMAP_TEST_PASSWORD", ""),
    }


@pytest.fixture(scope="session")
def evc_workbook(tmp_path_factory):
    """Path to a small EVC benchmark workbook."""
    path = tmp_path_factory.mktemp("evc") / "evc_benchmark.xlsx"
    return write_workbook(path, EVC_HEADER, EVC_ROWS)


@pytest.fixture(scope="session")
def db_settings():
    settings = db_env()
    if settings is None:
        pytest.skip("Set NVRMAP_TEST_HOST (see setup_test_db.sh) for database tests")
    return settings


@pytest.fixture(scope="session")
def db_connection(db_settings):
    psycopg2 = pytest.importorskip("psycopg2")
    connection = psycopg2.connect(
        host=db_settings["host"],
        port=db_settings["port"],
        dbname=db_settings["database"],
        user=db_settings["user"],
        password=db_settings["password"],
    )
    yield connection
    connection.close()


@pytest.fixture
def db(db_connection):
    from db_nvrmap_qgis.db import NvrmapDb

    wrapper = NvrmapDb(db_connection)
    yield wrapper
    wrapper._conn.rollback()


@pytest.fixture
def tables(db):
    """The default table names, resolved against the sample database."""
    from db_nvrmap_qgis.models import TableNames

    return db.resolve_tables(TableNames())


@pytest.fixture
def schema(db):
    """The default table and column names, resolved against the database."""
    from db_nvrmap_qgis.models import TableNames, default_columns

    return db.resolve_schema(TableNames(), default_columns())


@pytest.fixture
def service_file(tmp_path, db_settings, monkeypatch):
    """A pg_service.conf pointing at the sample database, via PGSERVICEFILE."""
    path = tmp_path / "pg_service.conf"
    path.write_text(
        "[nvrmap-test]\n"
        f"host={db_settings['host']}\n"
        f"port={db_settings['port']}\n"
        f"dbname={db_settings['database']}\n"
        f"user={db_settings['user']}\n"
        "\n[other-service]\n"
        "host=example.invalid\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PGSERVICEFILE", str(path))
    return path


@pytest.fixture(scope="session")
def qgis_app():
    """A headless QgsApplication, skipped when PyQGIS is not installed."""
    pytest.importorskip("qgis.core")
    from qgis.core import QgsApplication

    app = QgsApplication.instance() or QgsApplication([], False)
    app.initQgis()
    yield app
