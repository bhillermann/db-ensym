"""Plain data structures passed between the GUI, the task and the writer."""

from __future__ import annotations

from dataclasses import dataclass, field

from .schemas import NVRMAP

MODE_GEOMETRY = "geometry"
MODE_PFI = "pfi"


@dataclass
class DbSettings:
    """Connection details for the PostGIS database."""

    host: str = "localhost"
    port: int = 5432
    database: str = "gisdb"
    username: str = ""
    password: str = ""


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


@dataclass
class RunResult:
    """Outcome of a run, used to report back to the dialog."""

    output_path: str | None = None
    written: int = 0
    skipped: int = 0
    sites: int = 0
