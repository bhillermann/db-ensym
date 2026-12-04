"""PostGIS access for the plugin.

Only psycopg2 is used (QGIS ships it on every platform), with parameterised
SQL. The queries are the same spatial operations as ``db_nvrmap.core``:

* PFI mode buffers each parcel inward by 6 m, then intersects with the EVC and
  bioregion layers.
* Geometry mode buffers and unions every parcel that touches the input polygon,
  clips the input polygon to that union, then intersects with EVC and
  bioregions.

Table names are configurable. Each one is looked up in the catalog first
(:meth:`NvrmapDb.resolve_tables`), so the SQL always uses the real, quoted,
schema qualified name, and a typo or a missing schema is reported before any
query runs.

Geometry comes back as WKB, and areas are computed in the database so the
attribute logic stays free of any GIS library.
"""

from dataclasses import dataclass

from .attributes import canonical_pfi
from .models import GEOMETRY_TABLES, PFI_TABLES, TableNames
from .schemas import DEFAULT_SRID, PARCEL_BUFFER_METERS

try:  # pragma: no cover - depends on the QGIS install
    import psycopg2
except ImportError:  # pragma: no cover
    psycopg2 = None

__all__ = [
    "DatabaseError",
    "GEOMETRY_TABLES",
    "NvrmapDb",
    "PFI_TABLES",
    "ResolvedTable",
    "TableNames",
]

_NUMERIC_TYPES = frozenset(
    {
        "smallint",
        "integer",
        "bigint",
        "numeric",
        "decimal",
        "real",
        "double precision",
    }
)

_BUFFER = f"{PARCEL_BUFFER_METERS}"  # trusted constant, formatted into the SQL

_RESOLVE_TABLE_SQL = """
SELECT n.nspname, c.relname
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.oid = to_regclass(%(name)s)
"""

_COLUMN_TYPE_SQL = """
SELECT a.atttypid::regtype::text
FROM pg_attribute a
WHERE a.attrelid = to_regclass(%(table)s)
  AND a.attname = %(column)s
  AND a.attnum > 0
  AND NOT a.attisdropped
"""


def _quote(identifier):
    return '"' + identifier.replace('"', '""') + '"'


@dataclass(frozen=True)
class ResolvedTable:
    """A table as the user configured it, and as it exists in the database."""

    configured: str
    schema: str
    name: str

    @property
    def sql(self):
        """The quoted, schema qualified identifier to use in SQL."""
        return f"{_quote(self.schema)}.{_quote(self.name)}"

    def __str__(self):
        return f"{self.schema}.{self.name}"


def _property_pfi_sql(tables):
    return f"""
WITH property_pfi AS (
    SELECT pfi AS pr_pfi
    FROM {tables["property_detail"].sql}
    WHERE view_pfi = ANY(%(pfis)s)
), parcel_pfi AS (
    SELECT pp.parcel_pfi
    FROM {tables["parcel_property"].sql} pp
    JOIN property_pfi p ON pp.pr_pfi = p.pr_pfi
)
SELECT pd.view_pfi
FROM {tables["parcel_detail"].sql} pd
JOIN parcel_pfi pc ON pd.pfi = pc.parcel_pfi
"""


def _pfi_sql(tables):
    return f"""
WITH clipped AS (
    SELECT e.evc,
           e.x_evcname,
           pv.pfi AS view_pfi,
           (ST_Dump(ST_Intersection(ST_Buffer(pv.geom, {_BUFFER}), e.geom))).geom AS geom
    FROM {tables["parcel_view"].sql} pv
    JOIN {tables["nv1750_evc"].sql} e ON ST_Intersects(pv.geom, e.geom)
    WHERE pv.pfi = ANY(%(pfis)s)
), bio_clipped AS (
    SELECT c.evc,
           c.x_evcname,
           c.view_pfi,
           b.bioregcode,
           b.bioregion,
           (ST_Dump(ST_Intersection(c.geom, b.geom))).geom AS geom
    FROM clipped c
    JOIN {tables["bioregions"].sql} b ON ST_Intersects(c.geom, b.geom)
    WHERE ST_Dimension(c.geom) = 2
)
SELECT view_pfi,
       bioregcode,
       evc,
       x_evcname,
       ST_Area(geom) / 10000.0 AS area_ha,
       ST_AsBinary(geom) AS geom
FROM bio_clipped
ORDER BY bioregcode
"""


def _geometry_sql(tables):
    return f"""
WITH input AS (
    SELECT ST_SetSRID(ST_GeomFromWKB(%(wkb)s), %(srid)s) AS geom
), buffered_parcels AS (
    SELECT ST_Union(ST_Buffer(pv.geom, {_BUFFER})) AS geom
    FROM {tables["parcel_view"].sql} pv
    CROSS JOIN input i
    WHERE ST_Intersects(pv.geom, i.geom)
), clipped_input AS (
    SELECT ST_Intersection(i.geom, bp.geom) AS geom
    FROM input i
    CROSS JOIN buffered_parcels bp
), clipped AS (
    SELECT e.evc,
           e.x_evcname,
           (ST_Dump(ST_Intersection(ci.geom, e.geom))).geom AS geom
    FROM clipped_input ci
    JOIN {tables["nv1750_evc"].sql} e ON ST_Intersects(ci.geom, e.geom)
), bio_clipped AS (
    SELECT c.evc,
           c.x_evcname,
           b.bioregcode,
           b.bioregion,
           (ST_Dump(ST_Intersection(c.geom, b.geom))).geom AS geom
    FROM clipped c
    JOIN {tables["bioregions"].sql} b ON ST_Intersects(c.geom, b.geom)
    WHERE ST_Dimension(c.geom) = 2
)
SELECT bioregcode,
       evc,
       x_evcname,
       ST_Area(geom) / 10000.0 AS area_ha,
       ST_AsBinary(geom) AS geom
FROM bio_clipped
ORDER BY bioregcode
"""


def _count_parcels_sql(tables):
    return f"""
SELECT count(*)
FROM {tables["parcel_view"].sql} pv
WHERE ST_Intersects(pv.geom, ST_SetSRID(ST_GeomFromWKB(%(wkb)s), %(srid)s))
"""


class DatabaseError(RuntimeError):
    """A database problem that can be shown to the user as-is."""


class NvrmapDb:
    """Thin wrapper around a psycopg2 connection."""

    def __init__(self, connection):
        self._conn = connection
        self._type_cache = {}

    @classmethod
    def connect(cls, db_settings, password="", connect_timeout=15):
        """Open a connection from :class:`~db_nvrmap_qgis.models.DbSettings`.

        With a service name, libpq reads host, port, database and user from
        ``pg_service.conf``, and the password from the service file, ``pgpass``
        or ``PGPASSWORD`` when none is passed here.
        """
        if psycopg2 is None:
            raise DatabaseError(
                "psycopg2 is not available in this QGIS Python environment."
            )
        kwargs = {"connect_timeout": connect_timeout}
        if db_settings.service:
            kwargs["service"] = db_settings.service
        else:
            kwargs.update(
                host=db_settings.host,
                port=int(db_settings.port),
                dbname=db_settings.database,
                user=db_settings.username,
            )
        if password:
            kwargs["password"] = password
        try:
            connection = psycopg2.connect(**kwargs)
        except Exception as exc:  # psycopg2.Error and friends
            raise DatabaseError(f"Could not connect to the database: {exc}") from exc
        return cls(connection)

    def close(self):
        """Close the connection, ignoring errors."""
        try:
            self._conn.close()
        except Exception:  # pragma: no cover - best effort
            pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()
        return False

    def _execute(self, sql, params=None):
        try:
            with self._conn.cursor() as cursor:
                cursor.execute(sql, params or {})
                return cursor.fetchall()
        except Exception as exc:
            self._conn.rollback()
            raise DatabaseError(str(exc).strip()) from exc

    def _column_type(self, table, column):
        """Return the PostgreSQL type name of a column, or an empty string."""
        key = (table, column)
        if key not in self._type_cache:
            rows = self._execute(_COLUMN_TYPE_SQL, {"table": table, "column": column})
            self._type_cache[key] = rows[0][0] if rows else ""
        return self._type_cache[key]

    def _pfi_params(self, table, column, values):
        """Cast PFI values to match the type of the column they filter."""
        canonical = [canonical_pfi(value) for value in values]
        if self._column_type(table.configured, column) not in _NUMERIC_TYPES:
            return canonical
        numbers = []
        for text in canonical:
            try:
                numbers.append(int(text))
            except ValueError:
                raise ValueError(
                    f"PFI {text!r} is not a whole number, but "
                    f"{table.configured}.{column} is a numeric column."
                ) from None
        return numbers

    def resolve_tables(self, table_names, keys=PFI_TABLES):
        """Look each configured table up in the catalog.

        Args:
            table_names: a :class:`TableNames` or a ``{role: name}`` dict.
            keys: the roles to resolve.

        Returns:
            ``{role: ResolvedTable}``.

        Raises:
            DatabaseError: naming every table that is not visible, so a typo or
                a missing schema is reported before any query runs.
        """
        if isinstance(table_names, TableNames):
            names = table_names.as_dict()
        else:
            names = dict(table_names)

        resolved = {}
        missing = []
        for key in keys:
            configured = str(names.get(key, "") or "").strip()
            if not configured:
                missing.append(f"{key} (no name set)")
                continue
            rows = self._execute(_RESOLVE_TABLE_SQL, {"name": configured})
            if not rows:
                missing.append(f"{key} ({configured})")
                continue
            schema, name = rows[0]
            resolved[key] = ResolvedTable(
                configured=configured, schema=schema, name=name
            )
        if missing:
            raise DatabaseError(
                "These tables were not found in the database: " + ", ".join(missing)
            )
        return resolved

    def parcel_srid(self, tables):
        """Return the SRID of the parcel geometry, or None if unknown."""
        rows = self._execute(
            f"SELECT ST_SRID(geom) FROM {tables['parcel_view'].sql} "
            "WHERE geom IS NOT NULL LIMIT 1"
        )
        return rows[0][0] if rows else None

    def resolve_parcel_pfis(self, pfis, tables, property_view=False):
        """Return parcel view PFIs, converting property view PFIs if asked."""
        if not property_view:
            return [canonical_pfi(pfi) for pfi in pfis]
        params = self._pfi_params(tables["property_detail"], "view_pfi", pfis)
        rows = self._execute(_property_pfi_sql(tables), {"pfis": params})
        return [canonical_pfi(row[0]) for row in rows]

    def count_parcels(self, wkb, tables):
        """Count the cadastral parcels that intersect a WKB geometry."""
        rows = self._execute(
            _count_parcels_sql(tables), {"wkb": bytes(wkb), "srid": DEFAULT_SRID}
        )
        return int(rows[0][0]) if rows else 0

    def fetch_for_pfis(self, pfis, tables):
        """Return EVC/bioregion polygons for parcel view PFIs."""
        params = self._pfi_params(tables["parcel_view"], "pfi", pfis)
        rows = self._execute(_pfi_sql(tables), {"pfis": params})
        return [
            {
                "view_pfi": canonical_pfi(row[0]),
                "bioregcode": row[1],
                "evc": row[2],
                "x_evcname": row[3],
                "area_ha": float(row[4] or 0.0),
                "geom_wkb": bytes(row[5]),
            }
            for row in rows
        ]

    def fetch_for_geometry(self, wkb, tables):
        """Return EVC/bioregion polygons for an input boundary (WKB)."""
        rows = self._execute(
            _geometry_sql(tables), {"wkb": bytes(wkb), "srid": DEFAULT_SRID}
        )
        return [
            {
                "view_pfi": None,
                "bioregcode": row[0],
                "evc": row[1],
                "x_evcname": row[2],
                "area_ha": float(row[3] or 0.0),
                "geom_wkb": bytes(row[4]),
            }
            for row in rows
        ]
