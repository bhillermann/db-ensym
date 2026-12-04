"""Tests for the settings store, service file handling and settings dialog."""

import pytest

pytest.importorskip("qgis.core")

from db_nvrmap_qgis import config  # noqa: E402
from db_nvrmap_qgis.models import (  # noqa: E402
    DbSettings,
    TableNames,
    default_columns,
)


class FakeSettings:
    """A minimal stand-in for ``QgsSettings`` backed by a dict."""

    def __init__(self, data=None):
        self.data = dict(data or {})
        self._stack = [""]

    @property
    def _prefix(self):
        return self._stack[-1]

    def _full(self, key):
        return f"{self._prefix}/{key}" if self._prefix else key

    def beginGroup(self, prefix):
        self._stack.append(self._full(prefix))

    def endGroup(self):
        if len(self._stack) > 1:
            self._stack.pop()

    def childGroups(self):
        prefix = f"{self._prefix}/" if self._prefix else ""
        groups = set()
        for key in self.data:
            if key.startswith(prefix) and "/" in key[len(prefix) :]:
                groups.add(key[len(prefix) :].split("/", 1)[0])
        return sorted(groups)

    def childKeys(self):
        prefix = f"{self._prefix}/" if self._prefix else ""
        return sorted(
            {
                key[len(prefix) :]
                for key in self.data
                if key.startswith(prefix) and "/" not in key[len(prefix) :]
            }
        )

    def value(self, key, default=None):
        return self.data.get(self._full(key), default)

    def setValue(self, key, value):
        self.data[self._full(key)] = value

    def sync(self):
        pass


@pytest.fixture
def fake_settings(monkeypatch):
    """Route every ``QgsSettings()`` in the config module to a dict."""
    store = FakeSettings()
    monkeypatch.setattr(config, "QgsSettings", lambda: store)
    return store


# -- the settings store --------------------------------------------------
def test_defaults_when_nothing_is_saved(fake_settings):
    values = config.load_settings()
    assert values.db.host == ""
    assert values.db.port == 5432
    assert values.db.service == "vicmap_vegetationlink"
    assert values.tables == TableNames()
    assert values.tables.parcel_view == "vicmap.vmprop_parcel_view"
    assert values.columns == default_columns()
    assert values.columns["bioregions.bioregcode"] == "bioregion_code"
    assert values.add_to_map is True
    assert values.save_to_file is False


def test_settings_round_trip(fake_settings):
    saved = config.PluginSettings(
        db=DbSettings(
            host="db.example",
            port=5433,
            database="veg",
            username="gisuser",
            service="",
        ),
        authcfg="abc1234",
        evc_path="/data/evc.xlsx",
        project="Scenario Test",
        collector="VegLink",
        gain_score=0.35,
        habitat_score=0.5,
        output_dir="/tmp/out",
        add_to_map=False,
        save_to_file=True,
        tables=TableNames(parcel_view="gis.parcels", bioregions="gis.bioregion"),
        columns={**default_columns(), "bioregions.bioregcode": "region_code"},
    )
    config.save_settings(saved)
    loaded = config.load_settings()

    assert loaded.db == saved.db
    assert loaded.authcfg == "abc1234"
    assert loaded.evc_path == "/data/evc.xlsx"
    assert loaded.project == "Scenario Test"
    assert loaded.collector == "VegLink"
    assert loaded.gain_score == pytest.approx(0.35)
    assert loaded.habitat_score == pytest.approx(0.5)
    assert loaded.output_dir == "/tmp/out"
    assert loaded.add_to_map is False
    assert loaded.save_to_file is True
    assert loaded.tables.parcel_view == "gis.parcels"
    assert loaded.tables.bioregions == "gis.bioregion"
    # Untouched names keep their defaults.
    assert loaded.tables.nv1750_evc == TableNames().nv1750_evc
    assert loaded.columns["bioregions.bioregcode"] == "region_code"
    assert loaded.columns["nv1750_evc.evc"] == default_columns()["nv1750_evc.evc"]


def test_service_is_saved(fake_settings):
    values = config.PluginSettings(db=DbSettings(service="vegdb"))
    config.save_settings(values)
    assert config.load_settings().db.service == "vegdb"


# -- pg_service.conf -----------------------------------------------------
def test_service_names_are_read_from_the_service_file(tmp_path, monkeypatch):
    path = tmp_path / "pg_service.conf"
    path.write_text(
        "# a comment\n[vegdb]\nhost=db.example\n\n[other]\nhost=elsewhere\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PGSERVICEFILE", str(path))
    assert config.service_names() == ["vegdb", "other"]


def test_service_names_without_a_service_file(monkeypatch):
    monkeypatch.setattr(config, "service_file_paths", lambda: ["/no/such/file"])
    assert config.service_names() == []


def test_service_file_paths_honour_the_environment(monkeypatch, tmp_path):
    monkeypatch.setenv("PGSERVICEFILE", str(tmp_path / "custom.conf"))
    assert config.service_file_paths()[0] == str(tmp_path / "custom.conf")


# -- QGIS's own connections ---------------------------------------------
def test_qgis_connections_are_listed_and_read(fake_settings):
    fake_settings.data.update(
        {
            "PostgreSQL/connections/vegdb/service": "veg",
            "PostgreSQL/connections/vegdb/authcfg": "abc1234",
            "PostgreSQL/connections/vegdb/host": "ignored",
            "PostgreSQL/connections/local/host": "localhost",
            "PostgreSQL/connections/local/port": "5432",
            "PostgreSQL/connections/local/database": "gisdb",
            "PostgreSQL/connections/local/username": "gisuser",
            "PostgreSQL/connections/local/sslmode": "prefer",
        }
    )
    assert config.qgis_postgres_connections() == ["local", "vegdb"]

    veg = config.qgis_connection("vegdb")
    assert veg["service"] == "veg"
    assert veg["authcfg"] == "abc1234"

    local = config.qgis_connection("local")
    assert local["host"] == "localhost"
    assert local["port"] == "5432"
    assert local["database"] == "gisdb"
    assert local["username"] == "gisuser"
    assert local["service"] == ""


# -- the settings dialog -------------------------------------------------
@pytest.fixture
def dialog(qgis_app, fake_settings):
    """A shown settings dialog reading and writing the fake store."""
    from db_nvrmap_qgis.settings_dialog import SettingsDialog

    dialog = SettingsDialog()
    dialog.show()
    yield dialog
    dialog.close()


def test_dialog_fits_on_the_screen_and_scrolls(dialog):
    from qgis.PyQt.QtWidgets import QScrollArea

    assert dialog.findChild(QScrollArea) is not None
    screen = dialog.screen()
    assert screen is not None
    available = screen.availableGeometry()
    assert dialog.width() <= available.width()
    assert dialog.height() <= available.height()


def test_dialog_saves_a_service_and_table_names(dialog, monkeypatch):
    saved = {}
    monkeypatch.setattr(config, "save_settings", lambda values: saved.update(vars(values)))

    dialog.serviceRadio.setChecked(True)
    dialog.serviceCombo.setCurrentText("vegdb")
    dialog.tableEdits["parcel_view"].setText("gis.parcels")
    dialog.columnEdits["bioregions.bioregcode"].setCurrentText("region_code")

    assert not dialog.hostEdit.isEnabled()
    assert dialog.serviceCombo.isEnabled()

    dialog.save()
    assert saved["db"].service == "vegdb"
    assert saved["tables"].parcel_view == "gis.parcels"
    assert saved["tables"].bioregions == TableNames().bioregions
    assert saved["columns"]["bioregions.bioregcode"] == "region_code"
    assert saved["columns"]["parcel_view.pfi"] == "pfi"


def test_dialog_requires_a_service_name(dialog):
    dialog.serviceRadio.setChecked(True)
    dialog.serviceCombo.setCurrentText("   ")
    with pytest.raises(ValueError, match="service name"):
        dialog._collect()


def test_dialog_requires_host_and_database(dialog):
    dialog.manualRadio.setChecked(True)
    dialog.hostEdit.setText("")
    with pytest.raises(ValueError, match="host and a database"):
        dialog._collect()


def test_dialog_requires_every_table_name(dialog):
    dialog.tableEdits["nv1750_evc"].setText("")
    with pytest.raises(ValueError, match="EVC"):
        dialog._collect()


def test_dialog_requires_every_column_name(dialog):
    dialog.columnEdits["bioregions.bioregcode"].setCurrentText("")
    with pytest.raises(ValueError, match="bioregions.bioregcode"):
        dialog._collect()


def test_dialog_resets_names(dialog):
    dialog.tableEdits["parcel_view"].setText("gis.parcels")
    dialog.columnEdits["bioregions.bioregcode"].setCurrentText("region_code")
    dialog._reset_names()
    assert dialog.tableEdits["parcel_view"].text() == TableNames().parcel_view
    assert (
        dialog.columnEdits["bioregions.bioregcode"].currentText()
        == default_columns()["bioregions.bioregcode"]
    )


def test_dialog_copies_a_qgis_connection(dialog, fake_settings):
    fake_settings.data.update(
        {
            "PostgreSQL/connections/vegdb/service": "veg",
            "PostgreSQL/connections/vegdb/authcfg": "abc1234",
        }
    )
    dialog.qgisConnectionCombo.clear()
    dialog.qgisConnectionCombo.addItems(config.qgis_postgres_connections())
    dialog.qgisConnectionCombo.setCurrentText("vegdb")
    dialog._copy_from_qgis_connection()

    assert dialog.serviceRadio.isChecked()
    assert dialog.serviceCombo.currentText() == "veg"
    assert dialog.savePasswordCheck.isChecked()
    assert "abc1234" in dialog.authInfoLabel.text()


def test_dialog_copies_a_host_based_qgis_connection(dialog, fake_settings):
    fake_settings.data.update(
        {
            "PostgreSQL/connections/local/host": "db.example",
            "PostgreSQL/connections/local/port": "5433",
            "PostgreSQL/connections/local/database": "veg",
            "PostgreSQL/connections/local/username": "gisuser",
        }
    )
    dialog.qgisConnectionCombo.clear()
    dialog.qgisConnectionCombo.addItems(config.qgis_postgres_connections())
    dialog.qgisConnectionCombo.setCurrentText("local")
    dialog._copy_from_qgis_connection()

    assert dialog.manualRadio.isChecked()
    assert dialog.hostEdit.text() == "db.example"
    assert dialog.portEdit.text() == "5433"
    assert dialog.databaseEdit.text() == "veg"
    assert dialog.userEdit.text() == "gisuser"


def test_dialog_unticking_the_box_drops_the_stored_password(
    qgis_app, fake_settings, monkeypatch
):
    from db_nvrmap_qgis.settings_dialog import SettingsDialog

    saved = {}
    monkeypatch.setattr(config, "save_settings", lambda values: saved.update(vars(values)))
    fake_settings.data["db-nvrmap/db/authcfg"] = "abc1234"

    dialog = SettingsDialog()
    dialog.show()
    assert dialog.savePasswordCheck.isChecked()
    dialog.savePasswordCheck.setChecked(False)
    dialog.save()

    assert saved["authcfg"] == ""
    dialog.close()
