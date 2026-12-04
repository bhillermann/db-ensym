"""Output field schemas.

These mirror the fiona schemas in ``db_nvrmap.core`` so the plugin writes
shapefiles with the same fields, types, widths and precisions as the CLI and
web interface.

Field specs use fiona's notation:

* ``str:11``      string, 11 characters wide
* ``int``         integer, default width
* ``int:2``       integer, 2 characters wide
* ``float:5.4``   real, 5 characters wide with 4 decimal places
* ``date``        date
"""

from collections import OrderedDict

NVRMAP = "nvrmap"
ENSYM_2017 = "ensym_2017"
ENSYM_2013 = "ensym_2013"

#: Human readable names, in the order they are offered in the dialog.
FORMAT_LABELS = OrderedDict(
    (
        (NVRMAP, "NVRMap"),
        (ENSYM_2017, "EnSym 2017"),
        (ENSYM_2013, "EnSym 2013 SBEU"),
    )
)

#: Victorian CRS used by the source data and by every output shapefile.
DEFAULT_CRS = "EPSG:7899"
DEFAULT_SRID = 7899

#: Inward buffer applied to parcel geometry to avoid cadastral edge artefacts.
PARCEL_BUFFER_METERS = -6

SCHEMAS = {
    NVRMAP: OrderedDict(
        (
            ("site_id", "int:2"),
            ("zone_id", "str:2"),
            ("prop_id", "str:50"),
            ("vlot", "int"),
            ("lot", "int"),
            ("recruits", "int"),
            ("type", "str:2"),
            ("cp", "str:50"),
            ("veg_codes", "str:10"),
            ("lt_count", "int"),
            ("cond_score", "float:3.2"),
            ("gain_score", "float:5.4"),
            ("surv_date", "int"),
        )
    ),
    ENSYM_2017: OrderedDict(
        (
            ("HH_PAI", "str:11"),
            ("HH_D", "date"),
            ("HH_CP", "str:50"),
            ("HH_SI", "int:2"),
            ("HH_ZI", "str:2"),
            ("HH_VAC", "str:2"),
            ("HH_EVC", "str:10"),
            ("BCS", "str:2"),
            ("LT_CNT", "int:5"),
            ("HH_H_S", "float:3.2"),
            ("G_S", "float:5.4"),
            ("HH_A", "float:10.4"),
        )
    ),
    ENSYM_2013: OrderedDict(
        (
            ("HH_PAI", "str:11"),
            ("HH_SI", "int:2"),
            ("HH_ZI", "str:2"),
            ("HH_VAC", "str:2"),
            ("HH_CP", "str:50"),
            ("HH_D", "date"),
            ("HH_H_S", "float:3.2"),
            ("G_HA", "float:5.4"),
            ("HH_A", "float:10.4"),
        )
    ),
}


def field_names(output_format):
    """Return the output field names, in schema order."""
    return list(SCHEMAS[output_format].keys())


def parse_field_spec(spec):
    """Split a fiona field spec into ``(kind, length, precision)``.

    ``kind`` is one of ``str``, ``int``, ``float``, ``date``. ``length`` and
    ``precision`` are 0 when the spec does not set them.
    """
    kind, _, sizes = spec.partition(":")
    if kind not in ("str", "int", "float", "date"):
        raise ValueError(f"Unsupported field type in spec {spec!r}")
    if not sizes:
        return kind, 0, 0
    length, _, precision = sizes.partition(".")
    return kind, int(length or 0), int(precision or 0)
