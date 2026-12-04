"""Plain data structures passed between the GUI, the task and the writer."""

from __future__ import annotations

from dataclasses import dataclass, field

from .schemas import NVRMAP

MODE_GEOMETRY = "geometry"
MODE_PFI = "pfi"

#: The logical table roles, and which input modes need them.
GEOMETRY_TABLES = ("parcel_view", "nv1750_evc", "bioregions")
PFI_TABLES = GEOMETRY_TABLES + (
    "parcel_property",
    "parcel_detail",
    "property_detail",
)

#: The columns the plugin reads: (key, table role, default name, label).
#: Only the columns that affect the output are listed; ``x_evcname`` and the
#: bioregion name are not used, so they are not required.
#:
#: The default names are the VicMap Vegetation Link ones. Change them here to
#: ship a different deployment's names as the built-in defaults; the settings
#: dialog still lets each user override them.
COLUMN_ROLES = (
    ("parcel_view.pfi", "parcel_view", "pfi", "Parcel PFI"),
    ("parcel_view.geom", "parcel_view", "geom", "Parcel geometry"),
    ("nv1750_evc.evc", "nv1750_evc", "evc", "EVC code"),
    ("nv1750_evc.geom", "nv1750_evc", "geom", "EVC geometry"),
    ("bioregions.bioregcode", "bioregions", "bioregion_code", "Bioregion code"),
    ("bioregions.geom", "bioregions", "geom", "Bioregion geometry"),
    ("parcel_property.pr_pfi", "parcel_property", "property_pfi", "Property PFI"),
    ("parcel_property.parcel_pfi", "parcel_property", "parcel_pfi", "Parcel PFI"),
    ("parcel_detail.pfi", "parcel_detail", "pfi", "Parcel PFI"),
    ("parcel_detail.view_pfi", "parcel_detail", "view_pfi", "Parcel view PFI"),
    ("property_detail.pfi", "property_detail", "pfi", "Property PFI"),
    ("property_detail.view_pfi", "property_detail", "view_pfi", "Property view PFI"),
)


def default_columns() -> dict[str, str]:
    """The built-in column names, keyed by role."""
    return {key: default for key, _table, default, _label in COLUMN_ROLES}


@dataclass
class DbSettings:
    """Connection details for the PostGIS database.

    When ``service`` is set, libpq takes host, port, database and user from
    that entry in ``pg_service.conf`` and the other fields are ignored.
    """

    host: str = ""
    port: int = 5432
    database: str = ""
    username: str = ""
    password: str = ""
    #: VicMap Vegetation Link service; host/database are only used when this
    #: is blank.
    service: str = "vicmap_vegetationlink"


@dataclass
class TableNames:
    """Table names in the database, one per logical role.

    Values may be schema qualified (``gis.parcel_view``) and may be quoted to
    match case sensitive names (``gis."ParcelView"``). Column names are assumed
    to be the ones the CLI uses.
    """

    parcel_view: str = "vicmap.vmprop_parcel_view"
    nv1750_evc: str = "vicmap.florafauna1_nv1750_evcbcs"
    bioregions: str = "vicmap.florafauna1_vbioreg100"
    parcel_property: str = "vicmap.vmprop_parcel_property"
    parcel_detail: str = "vicmap.vmprop_parcel"
    property_detail: str = "vicmap.vmprop_property"

    def as_dict(self) -> dict[str, str]:
        """Return every role, keyed by role name."""
        return {key: getattr(self, key) for key in PFI_TABLES}

    def for_mode(self, mode: str) -> dict[str, str]:
        """Return only the roles an input mode needs."""
        keys = GEOMETRY_TABLES if mode == MODE_GEOMETRY else PFI_TABLES
        return {key: getattr(self, key) for key in keys}


@dataclass
class InputPolygon:
    """One single-part polygon picked from the QGIS layer."""

    feature_id: int
    part: int
    wkb: bytes
    label: str


@dataclass
class RunParams:
    """Everything the background task needs to generate output."""

    db: DbSettings
    evc_path: str
    #: Empty means the result stays in a memory layer.
    output_path: str = ""
    output_format: str = NVRMAP
    project: str = ""
    collector: str = ""
    gain_score: float = 0.0
    habitat_score: float = 0.0
    mode: str = MODE_GEOMETRY
    polygons: list[InputPolygon] = field(default_factory=list)
    pfis: list[str] = field(default_factory=list)
    property_view: bool = False
    table_names: TableNames = field(default_factory=TableNames)
    columns: dict[str, str] = field(default_factory=default_columns)


@dataclass
class RunResult:
    """Outcome of a run, used to report back to the dialog."""

    output_path: str | None = None
    output_format: str = NVRMAP
    #: ``(record, geometry WKB)`` pairs for a memory layer, when no file is written.
    features: list = field(default_factory=list)
    written: int = 0
    skipped: int = 0
    sites: int = 0
