"""Checks on the plugin metadata and packaging."""

import configparser
import os

PLUGIN_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PACKAGE_DIR = os.path.join(PLUGIN_DIR, "db_nvrmap_qgis")


def read_metadata():
    parser = configparser.ConfigParser()
    parser.read(os.path.join(PACKAGE_DIR, "metadata.txt"), encoding="utf-8")
    return parser["general"]


def test_metadata_has_the_required_keys():
    metadata = read_metadata()
    for key in ("name", "qgisMinimumVersion", "description", "version", "author", "email"):
        assert metadata.get(key), f"metadata.txt is missing {key}"
    assert metadata["name"] == "db-nvrmap"


def test_metadata_points_at_existing_files():
    metadata = read_metadata()
    assert os.path.isfile(os.path.join(PACKAGE_DIR, metadata["icon"]))


def test_plugin_package_layout():
    for name in ("__init__.py", "plugin.py", "dialog.py", "metadata.txt"):
        assert os.path.isfile(os.path.join(PACKAGE_DIR, name)), name


def test_class_factory_is_importable_without_qgis():
    """``__init__`` must not import PyQGIS at module level."""
    import db_nvrmap_qgis

    assert callable(db_nvrmap_qgis.classFactory)
