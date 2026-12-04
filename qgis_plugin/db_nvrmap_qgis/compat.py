"""Compatibility helpers so the plugin works on QGIS 3.22+ and QGIS 4.

QGIS has been moving enums from the old classes (``QgsWkbTypes``,
``QgsVectorFileWriter``) onto ``Qgis``, and Qt 6 moved ``QAction`` and changed
how ``QVariant`` types are named. Everything here resolves the first name that
exists in the running QGIS, so the rest of the plugin can stay simple.
"""


def _resolve(*candidates):
    """Return the first ``(owner, dotted.path)`` attribute that exists."""
    for owner, path in candidates:
        value = owner
        for part in path.split("."):
            value = getattr(value, part, None)
            if value is None:
                break
        if value is not None:
            return value
    raise AttributeError(f"None of these QGIS API names exist: {candidates!r}")


def enum_int(value):
    """Return an enum member as a plain int, for comparisons across versions."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return getattr(value, "value", value)


def _qgis_enums():
    from qgis.core import Qgis, QgsMapLayer, QgsVectorFileWriter, QgsWkbTypes

    return {
        "vector_layer": _resolve(
            (Qgis, "LayerType.VectorLayer"), (QgsMapLayer, "VectorLayer")
        ),
        "polygon_geometry": _resolve(
            (Qgis, "GeometryType.Polygon"), (QgsWkbTypes, "PolygonGeometry")
        ),
        "multipolygon": _resolve(
            (Qgis, "WkbType.MultiPolygon"), (QgsWkbTypes, "MultiPolygon")
        ),
        "no_file_error": _resolve(
            (Qgis, "FileError.NoError"), (QgsVectorFileWriter, "NoError")
        ),
    }


_ENUMS = None


def enums():
    """Return a dict of the enum members the plugin needs (cached)."""
    global _ENUMS
    if _ENUMS is None:
        _ENUMS = _qgis_enums()
    return _ENUMS


def _resolve_quiet(owner, path):
    value = owner
    for part in path.split("."):
        value = getattr(value, part, None)
        if value is None:
            return None
    return value


def make_field(name, kind, length=0, precision=0):
    """Create a :class:`QgsField`, tolerating both QVariant and QMetaType APIs.

    ``kind`` is one of ``str``, ``int``, ``float``, ``date``. QMetaType is
    tried first because recent QGIS 3 releases deprecate the QVariant
    constructor; older releases only accept QVariant.
    """
    from qgis.core import QgsField
    from qgis.PyQt.QtCore import QMetaType, QVariant

    type_names = {
        "str": ("QString", "String", "String"),
        "int": ("Int", "Int", "Integer"),
        "float": ("Double", "Double", "Double"),
        "date": ("QDate", "Date", "Date"),
    }
    metatype_name, variant_name, type_label = type_names[kind]

    candidates = []
    for owner, path in ((QMetaType, f"Type.{metatype_name}"), (QVariant, variant_name)):
        value = _resolve_quiet(owner, path)
        if value is not None and value not in candidates:
            candidates.append(value)

    errors = []
    for candidate in candidates:
        try:
            if length or precision:
                return QgsField(name, candidate, type_label, length, precision)
            return QgsField(name, candidate, type_label)
        except TypeError as exc:  # wrong type flavour for this QGIS version
            errors.append(f"{candidate!r}: {exc}")
    raise TypeError(f"Could not create field {name!r}: {'; '.join(errors)}")


def qaction():
    """Return the ``QAction`` class for the running Qt version."""
    try:
        from qgis.PyQt.QtGui import QAction
    except ImportError:  # Qt 5
        from qgis.PyQt.QtWidgets import QAction
    return QAction


def geometry_from_wkb(wkb):
    """Build a geometry from WKB on both QGIS 3 and QGIS 4.

    QGIS 3 exposes ``QgsGeometry.fromWkb`` as a static constructor; QGIS 4
    turned it into an instance method that fills in an existing geometry.
    """
    from qgis.core import QgsGeometry

    try:
        created = QgsGeometry.fromWkb(wkb)
    except TypeError:
        created = None
    if isinstance(created, QgsGeometry):
        return created

    geometry = QgsGeometry()
    result = geometry.fromWkb(wkb)
    return result if isinstance(result, QgsGeometry) else geometry


def combo_no_insert_policy():
    """The combo box policy that keeps typed text out of the item list.

    Qt 5 exposes it as ``QComboBox.NoInsert``, Qt 6 as
    ``QComboBox.InsertPolicy.NoInsert``.
    """
    from qgis.PyQt.QtWidgets import QComboBox

    for path in ("NoInsert", "InsertPolicy.NoInsert"):
        value = _resolve_quiet(QComboBox, path)
        if value is not None:
            return value
    raise AttributeError("QComboBox has no NoInsert policy")


def password_echo_mode():
    """The line edit echo mode that masks typing.

    Qt 5 exposes it as ``QLineEdit.Password``, Qt 6 as
    ``QLineEdit.EchoMode.Password``.
    """
    from qgis.PyQt.QtWidgets import QLineEdit

    for path in ("Password", "EchoMode.Password"):
        value = _resolve_quiet(QLineEdit, path)
        if value is not None:
            return value
    raise AttributeError("QLineEdit has no Password echo mode")


def standard_button(name):
    """Resolve a ``QMessageBox`` button by name across Qt 5 and Qt 6.

    Qt 5 exposes ``QMessageBox.Yes``; Qt 6 expects
    ``QMessageBox.StandardButton.Yes``.
    """
    from qgis.PyQt.QtWidgets import QMessageBox

    for path in (name, f"StandardButton.{name}"):
        value = _resolve_quiet(QMessageBox, path)
        if value is not None:
            return value
    raise AttributeError(f"QMessageBox has no {name} button")


def exec_dialog(dialog):
    """Run a modal dialog on both Qt 5 (``exec_``) and Qt 6 (``exec``)."""
    runner = getattr(dialog, "exec", None) or dialog.exec_
    return runner()
