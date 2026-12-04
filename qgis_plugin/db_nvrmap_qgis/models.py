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


@dataclass
class DbSettings:
    """Connection details for the PostGIS database.

    When ``service`` is set, libpq takes host, port, database and user from
    that entry in ``pg_service.conf`` and the other fields are ignored.
    """

    host: str = "localhost"
    port: int = 5432
    database: str = "gisdb"
    username: str = ""
    password: str = ""
    service: str = ""


@dataclass
class TableNames:
    """Table names in the database, one per logical role.

    Values may be schema qualified (``gis.parcel_view``) and may be quoted to
    match case sensitive names (``gis."ParcelView"``). Column names are assumed
    to be the ones the CLI uses.
    """

    parcel_view: str = "parcel_view"
    nv1750_evc: str = "nv1750_evc"
    bioregions: str = "bioregions"
    parcel_property: str = "parcel_property"
    parcel_detail: str = "parcel_detail"
    property_detail: str = "property_detail"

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
    """Everything the background task needs to generate a shapefile."""

    db: DbSettings
    evc_path: str
    output_path: str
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


@dataclass
class RunResult:
    """Outcome of a run, used to report back to the dialog."""

    output_path: str | None = None
    written: int = 0
    skipped: int = 0
    sites: int = 0
