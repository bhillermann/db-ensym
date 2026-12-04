"""PostGIS access for the plugin.

Only psycopg2 is used (QGIS ships it on every platform), with parameterised
SQL. The queries are the same spatial operations as ``db_nvrmap.core``:

* PFI mode buffers each parcel inward by 6 m, then intersects with the EVC and
  bioregion layers.
* Geometry mode buffers and unions every parcel that touches the input polygon,
  clips the input polygon to that union, then intersects with EVC and
  bioregions.

Geometry comes back as WKB, and areas are computed in the database so the
attribute logic stays free of any GIS library.
"""

from .attributes import canonical_pfi
from .schemas import DEFAULT_SRID, PARCEL_BUFFER_METERS

try:  # pragma: no cover - depends on the QGIS install
    import psycopg2
except ImportError:  # pragma: no cover
    psycopg2 = None

#: Tables needed by each input mode.
GEOMETRY_TABLES = ("parcel_view", "nv1750_evc", "bioregions")
PFI_TABLES = GEOMETRY_TABLES + (
    "parcel_property",
    "parcel_detail",
    "property_detail",
)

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

_PROPERTY_PFI_SQL = """
WITH property_pfi AS (
    SELECT pfi AS pr_pfi
    FROM property_detail
    WHERE view_pfi = ANY(%(pfis)s)
), parcel_pfi AS (
    SELECT pp.parcel_pfi
    FROM parcel_property pp
    JOIN property_pfi p ON pp.pr_pfi = p.pr_pfi
)
SELECT pd.view_pfi
FROM parcel_detail pd
JOIN parcel_pfi pc ON pd.pfi = pc.parcel_pfi
"""

_PFI_SQL = f"""
WITH clipped AS (
    SELECT e.evc,
           e.x_evcname,
           pv.pfi AS view_pfi,
           (ST_Dump(ST_Intersection(ST_Buffer(pv.geom, {_BUFFER}), e.geom))).geom AS geom
    FROM parcel_view pv
    JOIN nv1750_evc e ON ST_Intersects(pv.geom, e.geom)
    WHERE pv.pfi = ANY(%(pfis)s)
), bio_clipped AS (
    SELECT c.evc,
           c.x_evcname,
           c.view_pfi,
           b.bioregcode,
           b.bioregion,
           (ST_Dump(ST_Intersection(c.geom, b.geom))).geom AS geom
    FROM clipped c
    JOIN bioregions b ON ST_Intersects(c.geom, b.geom)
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

_GEOMETRY_SQL = f"""
WITH input AS (
    SELECT ST_SetSRID(ST_GeomFromWKB(%(wkb)s), %(srid)s) AS geom
), buffered_parcels AS (
    SELECT ST_Union(ST_Buffer(pv.geom, {_BUFFER})) AS geom
    FROM parcel_view pv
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
    JOIN nv1750_evc e ON ST_Intersects(ci.geom, e.geom)
), bio_clipped AS (
    SELECT c.evc,
           c.x_evcname,
           b.bioregcode,
           b.bioregion,
           (ST_Dump(ST_Intersection(c.geom, b.geom))).geom AS geom
    FROM clipped c
    JOIN bioregions b ON ST_Intersects(c.geom, b.geom)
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

_COUNT_PARCELS_SQL = """
SELECT count(*)
FROM parcel_view pv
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
    def connect(cls, host, port, database, username, password, connect_timeout=15):
        """Open a connection, raising :class:`DatabaseError` on failure."""
        if psycopg2 is None:
            raise DatabaseError(
                "psycopg2 is not available in this QGIS Python environment."
            )
        try:
            connection = psycopg2.connect(
                host=host,
                port=int(port),
                dbname=database,
                user=username,
                password=password or "",
                connect_timeout=connect_timeout,
            )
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
            rows = self._execute(
                """
                SELECT a.atttypid::regtype::text
                FROM pg_attribute a
                WHERE a.attrelid = to_regclass(%(table)s)
                  AND a.attname = %(column)s
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                """,
                {"table": table, "column": column},
            )
            self._type_cache[key] = rows[0][0] if rows else ""
        return self._type_cache[key]

    def _pfi_params(self, table, column, values):
        """Cast PFI values to match the type of the column they filter."""
        canonical = [canonical_pfi(value) for value in values]
        if self._column_type(table, column) not in _NUMERIC_TYPES:
            return canonical
        numbers = []
        for text in canonical:
            try:
                numbers.append(int(text))
            except ValueError:
                raise ValueError(
                    f"PFI {text!r} is not a whole number, but "
                    f"{table}.{column} is a numeric column."
                ) from None
        return numbers

    def missing_tables(self, tables):
        """Return the names of any required tables that are not visible."""
        missing = []
        for table in tables:
            rows = self._execute("SELECT to_regclass(%(table)s)", {"table": table})
            if not rows or rows[0][0] is None:
                missing.append(table)
        return missing

    def parcel_srid(self):
        """Return the SRID of ``parcel_view.geom``, or None if unknown."""
        rows = self._execute(
            "SELECT ST_SRID(geom) FROM parcel_view WHERE geom IS NOT NULL LIMIT 1"
        )
        return rows[0][0] if rows else None

    def resolve_parcel_pfis(self, pfis, property_view=False):
        """Return parcel view PFIs, converting property view PFIs if asked."""
        if not property_view:
            return [canonical_pfi(pfi) for pfi in pfis]
        params = self._pfi_params("property_detail", "view_pfi", pfis)
        rows = self._execute(_PROPERTY_PFI_SQL, {"pfis": params})
        return [canonical_pfi(row[0]) for row in rows]

    def count_parcels(self, wkb):
        """Count the cadastral parcels that intersect a WKB geometry."""
        rows = self._execute(
            _COUNT_PARCELS_SQL, {"wkb": bytes(wkb), "srid": DEFAULT_SRID}
        )
        return int(rows[0][0]) if rows else 0

    def fetch_for_pfis(self, pfis):
        """Return EVC/bioregion polygons for parcel view PFIs."""
        params = self._pfi_params("parcel_view", "pfi", pfis)
        rows = self._execute(_PFI_SQL, {"pfis": params})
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

    def fetch_for_geometry(self, wkb):
        """Return EVC/bioregion polygons for an input boundary (WKB)."""
        rows = self._execute(
            _GEOMETRY_SQL, {"wkb": bytes(wkb), "srid": DEFAULT_SRID}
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
