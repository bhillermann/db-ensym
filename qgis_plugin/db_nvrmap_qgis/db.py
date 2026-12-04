"""PostGIS access for the plugin.

Only psycopg2 is used (QGIS ships it on every platform), with parameterised
SQL. The queries are the same spatial operations as ``db_nvrmap.core``:

* PFI mode buffers each parcel inward by 6 m, then intersects with the EVC and
  bioregion layers.
* Geometry mode buffers and unions every parcel that touches the input polygon,
  clips the input polygon to that union, then intersects with EVC and
  bioregions.

Table and column names are configurable. Every one is looked up in the catalog
first, so the SQL is built from the real, quoted identifiers, nothing the user
typed is interpolated into a statement, and a wrong name is reported (with the
names that table does have) before any query runs.

Geometry comes back as WKB, and areas are computed in the database so the
attribute logic stays free of any GIS library.
"""

from dataclasses import dataclass

from .attributes import canonical_pfi
from .models import (
    COLUMN_ROLES,
    GEOMETRY_TABLES,
    PFI_TABLES,
    TableNames,
    default_columns,
)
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
    "ResolvedColumn",
    "ResolvedSchema",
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

_TABLE_COLUMNS_SQL = """
SELECT a.attname
FROM pg_attribute a
WHERE a.attrelid = to_regclass(%(table)s)
  AND a.attnum > 0
  AND NOT a.attisdropped
ORDER BY a.attnum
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


@dataclass(frozen=True)
class ResolvedColumn:
    """A column as the user configured it, and as it exists on its table."""

    configured: str
    table: str
    name: str

    @property
    def sql(self):
        """The quoted identifier to use in SQL."""
        return _quote(self.name)

    def __str__(self):
        return f"{self.table}.{self.name}"


@dataclass(frozen=True)
class ResolvedSchema:
    """Every table and column a run needs, resolved against the database."""

    tables: dict
    columns: dict

    def table(self, role):
        return self.tables[role].sql

    def column(self, key):
        return self.columns[key].sql


def _property_pfi_sql(schema):
    return f"""
WITH property_pfi AS (
    SELECT {schema.column("property_detail.pfi")} AS pr_pfi
    FROM {schema.table("property_detail")}
    WHERE {schema.column("property_detail.view_pfi")} = ANY(%(pfis)s)
), parcel_pfi AS (
    SELECT pp.{schema.column("parcel_property.parcel_pfi")} AS parcel_pfi
    FROM {schema.table("parcel_property")} pp
    JOIN property_pfi p
      ON pp.{schema.column("parcel_property.pr_pfi")} = p.pr_pfi
)
SELECT pd.{schema.column("parcel_detail.view_pfi")}
FROM {schema.table("parcel_detail")} pd
JOIN parcel_pfi pc ON pd.{schema.column("parcel_detail.pfi")} = pc.parcel_pfi
"""


def _pfi_sql(schema):
    return f"""
WITH clipped AS (
    SELECT e.{schema.column("nv1750_evc.evc")} AS evc,
           pv.{schema.column("parcel_view.pfi")} AS view_pfi,
           (ST_Dump(ST_Intersection(
               ST_Buffer(pv.{schema.column("parcel_view.geom")}, {_BUFFER}),
               e.{schema.column("nv1750_evc.geom")}
           ))).geom AS geom
    FROM {schema.table("parcel_view")} pv
    JOIN {schema.table("nv1750_evc")} e
      ON ST_Intersects(pv.{schema.column("parcel_view.geom")},
                       e.{schema.column("nv1750_evc.geom")})
    WHERE pv.{schema.column("parcel_view.pfi")} = ANY(%(pfis)s)
), bio_clipped AS (
    SELECT c.evc,
           c.view_pfi,
           b.{schema.column("bioregions.bioregcode")} AS bioregcode,
           (ST_Dump(ST_Intersection(c.geom, b.{schema.column("bioregions.geom")}))).geom AS geom
    FROM clipped c
    JOIN {schema.table("bioregions")} b
      ON ST_Intersects(c.geom, b.{schema.column("bioregions.geom")})
    WHERE ST_Dimension(c.geom) = 2
)
SELECT view_pfi,
       bioregcode,
       evc,
       ST_Area(geom) / 10000.0 AS area_ha,
       ST_AsBinary(geom) AS geom
FROM bio_clipped
ORDER BY bioregcode
"""


def _geometry_sql(schema):
    input_geom = "ST_SetSRID(ST_GeomFromWKB(%(wkb)s), %(srid)s)"
    parcel_geom = f"pv.{schema.column('parcel_view.geom')}"
    evc_geom = f"e.{schema.column('nv1750_evc.geom')}"
    bioregion_geom = f"b.{schema.column('bioregions.geom')}"
    return f"""
WITH input AS (
    SELECT {input_geom} AS geom
), buffered_parcels AS (
    SELECT ST_Union(ST_Buffer({parcel_geom}, {_BUFFER})) AS geom
    FROM {schema.table("parcel_view")} pv
    CROSS JOIN input i
    WHERE ST_Intersects({parcel_geom}, i.geom)
), clipped_input AS (
    SELECT ST_Intersection(i.geom, bp.geom) AS geom
    FROM input i
    CROSS JOIN buffered_parcels bp
), clipped AS (
    SELECT e.{schema.column("nv1750_evc.evc")} AS evc,
           (ST_Dump(ST_Intersection(ci.geom, {evc_geom}))).geom AS geom
    FROM clipped_input ci
    JOIN {schema.table("nv1750_evc")} e ON ST_Intersects(ci.geom, {evc_geom})
), bio_clipped AS (
    SELECT c.evc,
           b.{schema.column("bioregions.bioregcode")} AS bioregcode,
           (ST_Dump(ST_Intersection(c.geom, {bioregion_geom}))).geom AS geom
    FROM clipped c
    JOIN {schema.table("bioregions")} b ON ST_Intersects(c.geom, {bioregion_geom})
    WHERE ST_Dimension(c.geom) = 2
)
SELECT bioregcode,
       evc,
       ST_Area(geom) / 10000.0 AS area_ha,
       ST_AsBinary(geom) AS geom
FROM bio_clipped
ORDER BY bioregcode
"""


def _count_parcels_sql(schema):
    return f"""
SELECT count(*)
FROM {schema.table("parcel_view")} pv
WHERE ST_Intersects(
    pv.{schema.column("parcel_view.geom")},
    ST_SetSRID(ST_GeomFromWKB(%(wkb)s), %(srid)s)
)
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

    def _pfi_params(self, schema, table_role, column_key, values):
        """Cast PFI values to match the type of the column they filter."""
        table = schema.tables[table_role]
        column = schema.columns[column_key]
        canonical = [canonical_pfi(value) for value in values]
        if self._column_type(table.configured, column.name) not in _NUMERIC_TYPES:
            return canonical
        numbers = []
        for text in canonical:
            try:
                numbers.append(int(text))
            except ValueError:
                raise ValueError(
                    f"PFI {text!r} is not a whole number, but "
                    f"{table}.{column.name} is a numeric column."
                ) from None
        return numbers

    # -- names -----------------------------------------------------------
    def resolve_tables(self, table_names, keys=PFI_TABLES):
        """Look each configured table up in the catalog.

        Returns ``{role: ResolvedTable}`` and raises :class:`DatabaseError`
        naming every table that is not visible.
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

    def table_columns(self, table):
        """Return the column names of a :class:`ResolvedTable`, in order."""
        rows = self._execute(_TABLE_COLUMNS_SQL, {"table": table.configured})
        return [row[0] for row in rows]

    def resolve_columns(self, tables, columns):
        """Check each configured column exists on its table.

        Args:
            tables: ``{role: ResolvedTable}`` from :meth:`resolve_tables`.
            columns: ``{key: name}``, see
                :data:`~db_nvrmap_qgis.models.COLUMN_ROLES`.

        Returns ``{key: ResolvedColumn}`` for the roles whose table was
        resolved. Raises :class:`DatabaseError` naming every missing column
        together with the columns that table does have, so the settings can be
        fixed without guesswork. A name that differs only in case is accepted
        and resolved to the real spelling.
        """
        available = {}
        resolved = {}
        problems = []
        for key, table_role, default, _label in COLUMN_ROLES:
            table = tables.get(table_role)
            if table is None:
                continue  # this input mode does not read that table
            configured = str(columns.get(key, default) or "").strip().strip('"')
            if not configured:
                problems.append(f"{key} (no name set)")
                continue
            if table_role not in available:
                available[table_role] = self.table_columns(table)
            names = available[table_role]
            actual = configured if configured in names else None
            if actual is None:
                matches = [name for name in names if name.lower() == configured.lower()]
                if len(matches) == 1:
                    actual = matches[0]
            if actual is None:
                problems.append(
                    f"{key} as '{configured}' on {table} "
                    f"(that table has: {', '.join(names) or 'no columns'})"
                )
                continue
            resolved[key] = ResolvedColumn(
                configured=configured, table=table_role, name=actual
            )
        if problems:
            raise DatabaseError("These columns were not found: " + "; ".join(problems))
        return resolved

    def resolve_schema(self, table_names, columns=None, keys=PFI_TABLES):
        """Resolve tables and columns in one go."""
        tables = self.resolve_tables(table_names, keys)
        return ResolvedSchema(
            tables=tables,
            columns=self.resolve_columns(tables, columns or default_columns()),
        )

    # -- queries ---------------------------------------------------------
    def parcel_srid(self, schema):
        """Return the SRID of the parcel geometry, or None if unknown."""
        rows = self._execute(
            f"SELECT ST_SRID({schema.column('parcel_view.geom')}) "
            f"FROM {schema.table('parcel_view')} "
            f"WHERE {schema.column('parcel_view.geom')} IS NOT NULL LIMIT 1"
        )
        return rows[0][0] if rows else None

    def resolve_parcel_pfis(self, pfis, schema, property_view=False):
        """Return parcel view PFIs, converting property view PFIs if asked."""
        if not property_view:
            return [canonical_pfi(pfi) for pfi in pfis]
        params = self._pfi_params(
            schema, "property_detail", "property_detail.view_pfi", pfis
        )
        rows = self._execute(_property_pfi_sql(schema), {"pfis": params})
        return [canonical_pfi(row[0]) for row in rows]

    def count_parcels(self, wkb, schema):
        """Count the cadastral parcels that intersect a WKB geometry."""
        rows = self._execute(
            _count_parcels_sql(schema), {"wkb": bytes(wkb), "srid": DEFAULT_SRID}
        )
        return int(rows[0][0]) if rows else 0

    def fetch_for_pfis(self, pfis, schema):
        """Return EVC/bioregion polygons for parcel view PFIs."""
        params = self._pfi_params(schema, "parcel_view", "parcel_view.pfi", pfis)
        rows = self._execute(_pfi_sql(schema), {"pfis": params})
        return [
            {
                "view_pfi": canonical_pfi(row[0]),
                "bioregcode": row[1],
                "evc": row[2],
                "area_ha": float(row[3] or 0.0),
                "geom_wkb": bytes(row[4]),
            }
            for row in rows
        ]

    def fetch_for_geometry(self, wkb, schema):
        """Return EVC/bioregion polygons for an input boundary (WKB)."""
        rows = self._execute(
            _geometry_sql(schema), {"wkb": bytes(wkb), "srid": DEFAULT_SRID}
        )
        return [
            {
                "view_pfi": None,
                "bioregcode": row[0],
                "evc": row[1],
                "area_ha": float(row[2] or 0.0),
                "geom_wkb": bytes(row[3]),
            }
            for row in rows
        ]
