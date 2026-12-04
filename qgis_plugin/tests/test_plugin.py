"""End-to-end tests for the background task, the dialog and the plugin wiring."""

import os
from dataclasses import replace

import pytest

pytest.importorskip("qgis.core")

from db_nvrmap_qgis import config  # noqa: E402
from db_nvrmap_qgis.compat import make_field, standard_button  # noqa: E402
from db_nvrmap_qgis.models import (  # noqa: E402
    MODE_GEOMETRY,
    MODE_PFI,
    DbSettings,
    InputPolygon,
    RunParams,
    TableNames,
)
from db_nvrmap_qgis.qgis_io import load_shapefile_layer, selected_polygons  # noqa: E402
from db_nvrmap_qgis.schemas import ENSYM_2017, NVRMAP  # noqa: E402
from db_nvrmap_qgis.task import GenerateShapefileTask  # noqa: E402
from fixture_names import FIXTURE_COLUMNS, FIXTURE_TABLES  # noqa: E402
from qgis.core import (  # noqa: E402
    QgsFeature,
    QgsGeometry,
    QgsProject,
    QgsVectorLayer,
)
from qgis.gui import QgisInterface  # noqa: E402
from qgis.PyQt.QtCore import QObject, pyqtSignal  # noqa: E402
from qgis.PyQt.QtWidgets import QWidget  # noqa: E402


def box_wkt(minx, miny, maxx, maxy):
    return (
        f"POLYGON(({minx} {miny}, {maxx} {miny}, {maxx} {maxy}, "
        f"{minx} {maxy}, {minx} {miny}))"
    )


def memory_layer(name="input", fields=(), features=()):
    layer = QgsVectorLayer("Polygon?crs=EPSG:7899", name, "memory")
    provider = layer.dataProvider()
    provider.addAttributes([make_field(fname, kind) for fname, kind in fields])
    layer.updateFields()
    built = []
    for wkt, attributes in features:
        feature = QgsFeature(layer.fields())
        feature.setGeometry(QgsGeometry.fromWkt(wkt))
        feature.setAttributes(list(attributes))
        built.append(feature)
    provider.addFeatures(built)
    layer.updateExtents()
    QgsProject.instance().addMapLayer(layer)
    return layer


class StubMessageBar:
    def __init__(self):
        self.messages = []

    def pushSuccess(self, *args):
        self.messages.append(args)


#: Every member the real ``QgisInterface`` offers, captured at import time.
#: Consulting this frozen set keeps the stub's guard below safe during
#: interpreter teardown, when touching the QGIS classes can crash.
IFACE_MEMBERS = frozenset(dir(QgisInterface))


class StubIface(QObject):
    """Just enough of ``qgis.utils.iface`` for the plugin and dialog.

    Any attribute the plugin asks for that the real ``QgisInterface`` does not
    have raises ``AttributeError``, so mistakes like reaching for a signal that
    only exists on ``QgsVectorLayer`` fail here instead of on a user's machine.
    """

    currentLayerChanged = pyqtSignal(object)

    def __init__(self):
        super().__init__()
        self._window = QWidget()
        self._bar = StubMessageBar()
        self._active_layer = None
        self.toolbar = []
        self.menu = []

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        if name not in IFACE_MEMBERS:
            raise AttributeError(f"QgisInterface has no attribute {name!r}")
        raise AttributeError(f"StubIface does not implement {name!r}")

    def mainWindow(self):
        return self._window

    def activeLayer(self):
        return self._active_layer

    def messageBar(self):
        return self._bar

    def addToolBarIcon(self, action):
        self.toolbar.append(action)

    def removeToolBarIcon(self, action):
        self.toolbar.remove(action)

    def addPluginToVectorMenu(self, menu, action):
        self.menu.append((menu, action))

    def removePluginVectorMenu(self, menu, action):
        self.menu.remove((menu, action))


@pytest.fixture
def settings(db_settings, evc_workbook, tmp_path, monkeypatch):
    """Plugin settings pointed at the sample database and workbook."""
    values = config.PluginSettings(
        db=DbSettings(
            host=db_settings["host"],
            port=db_settings["port"],
            database=db_settings["database"],
            username=db_settings["user"],
            password=db_settings["password"],
            service="",
        ),
        evc_path=evc_workbook,
        project="Scenario Test",
        collector="VegLink",
        gain_score=0.22,
        habitat_score=0.4,
        output_dir=str(tmp_path),
        add_to_map=False,
        tables=FIXTURE_TABLES,
        columns=dict(FIXTURE_COLUMNS),
    )
    monkeypatch.setattr(config, "load_settings", lambda: values)
    return values


def run_task(params):
    task = GenerateShapefileTask(params)
    messages = []
    task.logMessage.connect(messages.append)
    finished = task.run()
    return task, finished, messages


def base_params(settings, tmp_path, name="out.shp", output_format=NVRMAP):
    return RunParams(
        db=settings.db,
        evc_path=settings.evc_path,
        output_path=str(tmp_path / name),
        output_format=output_format,
        project=settings.project,
        collector=settings.collector,
        gain_score=settings.gain_score,
        habitat_score=settings.habitat_score,
        table_names=settings.tables,
        columns=dict(settings.columns),
    )


# -- the task -------------------------------------------------------------
def test_task_from_selected_polygons(qgis_app, settings, tmp_path):
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    layer.selectAll()
    params = base_params(settings, tmp_path)
    params.mode = MODE_GEOMETRY
    params.polygons = selected_polygons(layer)

    task, finished, messages = run_task(params)
    assert finished is True, task.error
    assert task.result.written == 3
    assert task.result.sites == 1
    assert any("EVC/bioregion polygon(s)" in message for message in messages)

    output = load_shapefile_layer(params.output_path)
    features = sorted(output.getFeatures(), key=lambda feature: feature["zone_id"])
    assert [feature["zone_id"] for feature in features] == ["A", "B", "C"]
    assert [feature["veg_codes"] for feature in features] == [
        "GipP0011",
        "VVP_0011",
        "VVP_0022",
    ]
    assert {feature["site_id"] for feature in features} == {1}
    assert {feature["prop_id"] for feature in features} == {"Scenario Test"}
    assert output.crs().authid() == "EPSG:7899"


def test_task_from_pfis(qgis_app, settings, tmp_path):
    params = base_params(settings, tmp_path, "pfi.shp")
    params.mode = MODE_PFI
    params.pfis = ["1"]

    task, finished, _ = run_task(params)
    assert finished is True, task.error
    assert task.result.written == 3
    output = load_shapefile_layer(params.output_path)
    assert output.featureCount() == 3


def test_task_from_property_view_pfis(qgis_app, settings, tmp_path):
    params = base_params(settings, tmp_path, "property.shp")
    params.mode = MODE_PFI
    params.pfis = ["500"]
    params.property_view = True

    task, finished, _ = run_task(params)
    assert finished is True, task.error
    assert task.result.written == 3


def test_task_without_an_output_path_keeps_features_in_memory(
    qgis_app, settings, tmp_path
):
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    layer.selectAll()
    params = base_params(settings, tmp_path, "unused.shp")
    params.mode = MODE_GEOMETRY
    params.polygons = selected_polygons(layer)
    params.output_path = ""

    task, finished, messages = run_task(params)
    assert finished is True, task.error
    assert task.result.output_path is None
    assert task.result.written == 3
    assert len(task.result.features) == 3
    assert not os.path.exists(str(tmp_path / "unused.shp"))
    assert any("memory layer" in message for message in messages)


def test_task_ensym_2017_output(qgis_app, settings, tmp_path):
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    layer.selectAll()
    params = base_params(settings, tmp_path, "ensym.shp", ENSYM_2017)
    params.mode = MODE_GEOMETRY
    params.polygons = selected_polygons(layer)

    task, finished, _ = run_task(params)
    assert finished is True, task.error

    output = load_shapefile_layer(params.output_path)
    features = sorted(output.getFeatures(), key=lambda feature: feature["HH_ZI"])
    assert [feature["HH_ZI"] for feature in features] == ["A", "B", "C"]
    assert [feature["BCS"] for feature in features] == ["E", "V", "LC"]
    assert [feature["HH_EVC"] for feature in features] == [
        "GipP0011",
        "VVP_0011",
        "VVP_0022",
    ]
    assert features[0]["HH_A"] == pytest.approx(4.5872, abs=1e-4)
    assert features[0]["HH_D"].toString("yyyy-MM-dd") == _today()


def _today():
    from datetime import date

    return date.today().isoformat()


def test_task_nvrmap_does_not_need_the_evc_workbook(qgis_app, settings, tmp_path):
    """NVRMap does not write a BCS, so a bad workbook path must not block it."""
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    layer.selectAll()
    params = base_params(settings, tmp_path, "no_evc.shp")
    params.mode = MODE_GEOMETRY
    params.polygons = selected_polygons(layer)
    params.evc_path = str(tmp_path / "not-there.xlsx")

    task, finished, messages = run_task(params)
    assert finished is True, task.error
    assert task.result.written == 3
    assert not any("EVC benchmark workbook" in message for message in messages)


def test_task_ensym_2017_reports_an_unusable_workbook(qgis_app, settings, tmp_path):
    from xlsx_helper import write_workbook

    workbook = write_workbook(
        tmp_path / "wrong.xlsx",
        ["Bioregion", "EVC Name", "veg_code", "Woody"],
        [],
    )
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    layer.selectAll()
    params = base_params(settings, tmp_path, "bad_evc.shp", ENSYM_2017)
    params.mode = MODE_GEOMETRY
    params.polygons = selected_polygons(layer)
    params.evc_path = workbook

    task, finished, _ = run_task(params)
    assert finished is False
    assert "BIOEVCCODE" in task.error


def test_task_two_polygons_become_two_sites(qgis_app, settings, tmp_path):
    layer = memory_layer(
        features=[
            (box_wkt(0, 0, 400, 200), []),
            (box_wkt(400, 0, 600, 200), []),
        ]
    )
    layer.selectAll()
    params = base_params(settings, tmp_path, "two_sites.shp")
    params.mode = MODE_GEOMETRY
    params.polygons = selected_polygons(layer)

    task, finished, _ = run_task(params)
    assert finished is True, task.error
    assert task.result.sites == 2

    output = load_shapefile_layer(params.output_path)
    site_ids = sorted({feature["site_id"] for feature in output.getFeatures()})
    assert site_ids == [1, 2]


def test_task_reports_polygons_outside_any_parcel(qgis_app, settings, tmp_path):
    params = base_params(settings, tmp_path, "nowhere.shp")
    params.mode = MODE_GEOMETRY
    params.polygons = [
        InputPolygon(
            feature_id=1,
            part=1,
            wkb=bytes(QgsGeometry.fromWkt(box_wkt(10000, 10000, 10100, 10100)).asWkb()),
            label="feature 1",
        )
    ]

    task, finished, messages = run_task(params)
    assert finished is False
    assert "No cadastral parcels" in task.error
    assert any("No cadastral parcels intersect" in message for message in messages)
    assert not os.path.exists(params.output_path)


def test_task_reports_a_bad_connection(qgis_app, settings, tmp_path):
    params = base_params(settings, tmp_path, "bad.shp")
    params.db = DbSettings(
        host="127.0.0.1",
        port=1,
        database="nope",
        username="nobody",
        password="",
        service="",
    )
    params.mode = MODE_PFI
    params.pfis = ["1"]

    task, finished, _ = run_task(params)
    assert finished is False
    assert "Could not connect" in task.error


def test_task_with_a_service_connection(qgis_app, settings, service_file, tmp_path):
    """A service name is enough; the task never needs host or user."""
    params = base_params(settings, tmp_path, "service.shp")
    params.db = DbSettings(service="nvrmap-test")
    params.mode = MODE_PFI
    params.pfis = ["1"]

    task, finished, messages = run_task(params)
    assert finished is True, task.error
    assert task.result.written == 3
    assert any("service nvrmap-test" in message for message in messages)


def test_task_with_custom_table_names(qgis_app, settings, tmp_path):
    params = base_params(settings, tmp_path, "alt.shp")
    params.mode = MODE_PFI
    params.pfis = ["1"]
    params.table_names = TableNames(
        parcel_view="v2.parcels",
        nv1750_evc="v2.evc",
        bioregions="v2.bioregion",
        parcel_property="v2.parcel_property_link",
        parcel_detail="v2.parcel_detail_v2",
        property_detail="v2.property_detail_v2",
    )

    task, finished, messages = run_task(params)
    assert finished is True, task.error
    assert task.result.written == 3
    assert any("v2.parcels" in message for message in messages)


def test_task_reports_a_missing_table(qgis_app, settings, tmp_path):
    params = base_params(settings, tmp_path, "missing.shp")
    params.mode = MODE_PFI
    params.pfis = ["1"]
    params.table_names = replace(FIXTURE_TABLES, parcel_view="not_a_table")

    task, finished, _ = run_task(params)
    assert finished is False
    assert "parcel_view (not_a_table)" in task.error


# -- the dialog -----------------------------------------------------------
# Every dialog is shown straight after it is built, as the plugin does. On
# Qt 6 a dialog that is constructed but never shown can crash during
# garbage collection at interpreter teardown.
def test_dialog_collects_geometry_input(qgis_app, settings, tmp_path):
    from db_nvrmap_qgis.dialog import NvrmapDialog

    iface = StubIface()
    layer = memory_layer(
        name="sites",
        features=[
            (box_wkt(0, 0, 400, 200), []),
            (box_wkt(400, 0, 600, 200), []),
        ],
    )
    layer.selectAll()
    iface._active_layer = layer

    dialog = NvrmapDialog(iface)
    dialog.show()
    assert dialog.current_layer() is layer
    assert "2 selected" in dialog.selectionLabel.text()

    dialog.saveToFileCheck.setChecked(True)
    dialog.outputEdit.setText(str(tmp_path / "result"))
    params = dialog._collect_params()
    assert params.mode == MODE_GEOMETRY
    assert len(params.polygons) == 2
    assert params.output_path == str(tmp_path / "result.shp")
    assert params.output_format == NVRMAP
    assert params.project == "Scenario Test"
    assert params.gain_score == 0.22
    dialog.close()


def test_dialog_collects_pfi_input(qgis_app, settings, tmp_path):
    from db_nvrmap_qgis.dialog import NvrmapDialog

    iface = StubIface()
    layer = memory_layer(
        name="parcels",
        fields=[("pfi", "int")],
        features=[
            (box_wkt(0, 0, 400, 200), [378176]),
            (box_wkt(400, 0, 600, 200), [87654321]),
        ],
    )
    layer.selectAll()
    iface._active_layer = layer

    dialog = NvrmapDialog(iface)
    dialog.show()
    dialog.pfiRadio.setChecked(True)
    dialog.pfiFieldCombo.setCurrentText("pfi")
    dialog.propertyRadio.setChecked(True)
    dialog.gainEdit.setText("0.35")
    dialog.saveToFileCheck.setChecked(True)
    dialog.outputEdit.setText(str(tmp_path / "pfi_out.shp"))

    params = dialog._collect_params()
    assert params.mode == MODE_PFI
    assert params.pfis == ["378176", "87654321"]
    assert params.property_view is True
    assert params.gain_score == 0.35
    dialog.close()


def test_dialog_defaults_to_a_memory_layer(qgis_app, settings, tmp_path):
    from db_nvrmap_qgis.dialog import NvrmapDialog

    iface = StubIface()
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    layer.selectAll()
    iface._active_layer = layer

    dialog = NvrmapDialog(iface)
    dialog.show()
    assert not dialog.saveToFileCheck.isChecked()
    assert not dialog.outputEdit.isEnabled()
    assert not dialog.browseButton.isEnabled()
    assert dialog.addToMapCheck.isChecked()
    assert not dialog.addToMapCheck.isEnabled()

    params = dialog._collect_params()
    assert params.output_path == ""

    dialog.saveToFileCheck.setChecked(True)
    assert dialog.outputEdit.isEnabled()
    assert dialog.browseButton.isEnabled()
    assert dialog.addToMapCheck.isEnabled()
    assert dialog.outputEdit.text().endswith(".shp")
    dialog.close()


def test_dialog_rounds_floating_point_progress(qgis_app, settings):
    from db_nvrmap_qgis.dialog import NvrmapDialog

    dialog = NvrmapDialog(StubIface())
    dialog.show()
    dialog._on_progress(42.6)
    assert dialog.progressBar.value() == 43
    dialog._on_progress(-5)
    assert dialog.progressBar.value() == 0
    dialog._on_progress(105)
    assert dialog.progressBar.value() == 100
    dialog.close()


def test_dialog_requires_a_selection(qgis_app, settings):
    from db_nvrmap_qgis.dialog import NvrmapDialog

    iface = StubIface()
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    iface._active_layer = layer

    dialog = NvrmapDialog(iface)
    dialog.show()
    assert "Nothing selected" in dialog.selectionLabel.text()
    with pytest.raises(ValueError, match="Select the polygon features"):
        dialog._collect_params()
    dialog.close()


def test_dialog_requires_an_evc_workbook_for_ensym_2017(qgis_app, monkeypatch):
    from db_nvrmap_qgis.dialog import NvrmapDialog

    monkeypatch.setattr(config, "load_settings", lambda: config.PluginSettings())
    iface = StubIface()
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    layer.selectAll()
    iface._active_layer = layer

    dialog = NvrmapDialog(iface)
    dialog.show()
    dialog.formatCombo.setCurrentIndex(dialog.formatCombo.findData(ENSYM_2017))
    with pytest.raises(ValueError, match="EVC benchmark"):
        dialog._collect_params()
    dialog.close()


def test_dialog_requires_database_settings(qgis_app, monkeypatch):
    from db_nvrmap_qgis.dialog import NvrmapDialog

    values = config.PluginSettings(db=DbSettings(host="", database="", service=""))
    monkeypatch.setattr(config, "load_settings", lambda: values)
    iface = StubIface()
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    layer.selectAll()
    iface._active_layer = layer

    dialog = NvrmapDialog(iface)
    dialog.show()
    with pytest.raises(ValueError, match="database connection"):
        dialog._collect_params()
    dialog.close()


def test_dialog_rejects_a_bad_gain_score(qgis_app, settings, tmp_path):
    from db_nvrmap_qgis.dialog import NvrmapDialog

    iface = StubIface()
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    layer.selectAll()
    iface._active_layer = layer

    dialog = NvrmapDialog(iface)
    dialog.show()
    dialog.gainEdit.setText("high")
    dialog.outputEdit.setText(str(tmp_path / "out.shp"))
    with pytest.raises(ValueError, match="gain score must be a number"):
        dialog._collect_params()
    dialog.close()


def test_dialog_asks_before_overwriting(qgis_app, settings, tmp_path, monkeypatch):
    from db_nvrmap_qgis.dialog import NvrmapDialog
    from qgis.PyQt.QtWidgets import QMessageBox

    iface = StubIface()
    layer = memory_layer(features=[(box_wkt(0, 0, 400, 200), [])])
    layer.selectAll()
    iface._active_layer = layer

    existing = tmp_path / "out.shp"
    existing.write_text("", encoding="utf-8")

    dialog = NvrmapDialog(iface)
    dialog.show()
    dialog.saveToFileCheck.setChecked(True)
    dialog.outputEdit.setText(str(existing))

    monkeypatch.setattr(
        QMessageBox, "question", staticmethod(lambda *a, **k: standard_button("No"))
    )
    with pytest.raises(ValueError, match="already exists"):
        dialog._collect_params()

    monkeypatch.setattr(
        QMessageBox, "question", staticmethod(lambda *a, **k: standard_button("Yes"))
    )
    params = dialog._collect_params()
    assert params.output_path == str(existing)
    dialog.close()


# -- the plugin -----------------------------------------------------------
def test_plugin_only_uses_real_iface_members(qgis_app):
    """Guards against reaching for iface members that do not exist."""
    for name in (
        "mainWindow",
        "activeLayer",
        "messageBar",
        "addToolBarIcon",
        "removeToolBarIcon",
        "addPluginToVectorMenu",
        "removePluginVectorMenu",
        "currentLayerChanged",
    ):
        assert hasattr(QgisInterface, name), f"QgisInterface has no {name}"
    # The selection signal lives on the layer, not on the interface.
    assert not hasattr(QgisInterface, "selectionChanged")
    assert hasattr(QgsVectorLayer, "selectionChanged")


def test_plugin_wiring(qgis_app):
    from db_nvrmap_qgis import classFactory

    iface = StubIface()
    first = memory_layer(name="first", features=[(box_wkt(0, 0, 10, 10), [])])
    second = memory_layer(name="second", features=[(box_wkt(0, 0, 10, 10), [])])
    iface._active_layer = first

    plugin = classFactory(iface)
    plugin.initGui()
    assert len(iface.toolbar) == 1
    assert len(iface.menu) == 2

    plugin.open_dialog()
    assert plugin.dialog is not None
    assert plugin.dialog.current_layer() is first

    # Changing the active layer makes the open dialog follow it.
    iface._active_layer = second
    iface.currentLayerChanged.emit(second)
    assert plugin.dialog.current_layer() is second

    plugin.unload()
    assert iface.toolbar == []
    assert iface.menu == []
    assert plugin.dialog is None


def test_dialog_follows_the_layer_selection(qgis_app):
    from db_nvrmap_qgis.dialog import NvrmapDialog
    from qgis.PyQt.QtTest import QTest

    iface = StubIface()
    layer = memory_layer(
        name="sites",
        features=[
            (box_wkt(0, 0, 400, 200), []),
            (box_wkt(400, 0, 600, 200), []),
        ],
    )
    iface._active_layer = layer

    dialog = NvrmapDialog(iface)
    dialog.show()
    assert dialog._selectionTimer.isActive()
    assert "Nothing selected" in dialog.selectionLabel.text()

    layer.selectAll()
    QTest.qWait(700)  # let the poll timer tick
    assert "2 selected" in dialog.selectionLabel.text()

    layer.removeSelection()
    QTest.qWait(700)
    assert "Nothing selected" in dialog.selectionLabel.text()

    dialog.close()
    assert not dialog._selectionTimer.isActive()


def test_dialog_stops_following_once_a_layer_is_picked(qgis_app):
    from db_nvrmap_qgis.dialog import NvrmapDialog

    iface = StubIface()
    first = memory_layer(name="first", features=[(box_wkt(0, 0, 10, 10), [])])
    second = memory_layer(name="second", features=[(box_wkt(0, 0, 10, 10), [])])
    iface._active_layer = first

    dialog = NvrmapDialog(iface)
    dialog.show()
    dialog.layerCombo.setCurrentIndex(dialog.layerCombo.findData(second.id()))
    dialog._on_layer_activated()  # what the combo emits when a user picks

    iface._active_layer = first
    dialog.follow_active_layer()
    assert dialog.current_layer() is second
    dialog.close()
