# NVOR-Mate QGIS plugin

Generate NVRMap, EnSym 2017 and EnSym 2013 SBEU output from QGIS, using the
same PostGIS database as the `db-nvrmap` command line tool and web interface.

Pick a polygon layer (or read PFIs from a field), choose a format, and the
plugin clips your polygons against the parcel, EVC and bioregion tables. By
default the result is added to the map as a memory layer; tick **Save to a
shapefile** to write it to disk instead.

## Requirements

- QGIS 3.22 or newer (developed against 4.0.3 and 3.44 LTR)
- A PostGIS database with the parcel, EVC and bioregion tables, and for PFI
  mode also the parcel/property link tables. The built-in defaults are the
  VicMap Vegetation Link names (see below); every table and column name is
  configurable, so a database that uses different names is fine.
- For EnSym 2017 output, the EVC benchmark workbook
  (`EVC benchmark data - external use.xlsx`). The BCS column is found by its
  heading (`BCS`, `BCS1`, `BCS2` or a conservation status heading), so newer
  workbook layouts with fewer columns, a cover sheet or title rows above the
  table also work. NVRMap and EnSym 2013 do not write a BCS and do not read the
  workbook, so any path is ignored for those formats.

No extra Python packages are needed. The plugin uses only what QGIS ships with:
PyQGIS, `psycopg2`, and the standard library. The workbook is read with
`openpyxl` when QGIS happens to have it, otherwise with a small built-in xlsx
reader.

## Install

```bash
./package.sh          # writes dist/NVOR-Mate-<version>.zip
```

Then in QGIS: **Plugins → Manage and Install Plugins → Install from ZIP**, pick
the zip, and enable **NVOR-Mate**. It appears under
**Plugins → NVOR-Mate → Generate NVRMap / EnSym output...** and as a toolbar
button.

The plugin folder is still called `db_nvrmap_qgis` in the zip, because QGIS
uses the folder name as the plugin id. Keeping it means existing settings carry
over; only the name shown in QGIS changed.

To install by hand, unzip into your QGIS profile's plugin folder:

| Platform | Folder |
| --- | --- |
| Linux | `~/.local/share/QGIS/QGIS3/profiles/default/python/plugins/` |
| Windows | `%APPDATA%\QGIS\QGIS3\profiles\default\python\plugins\` |

## Configure

**Plugins → NVOR-Mate → Settings...**

| Setting | Notes |
| --- | --- |
| Host, port, database, user | Used when the connection is not a service |
| Service | A `pg_service.conf` entry, default `vicmap_vegetationlink`. When set, host, port, database and user come from the service file |
| Copy a QGIS connection | Fills the fields above from a PostGIS connection you already have in QGIS, including its stored password |
| Password | Stored encrypted in the QGIS auth manager if you tick the box. Otherwise the plugin reads `NVRMAP_DB_PASSWORD`, `pgpass` or `PGPASSWORD`, or asks when a run starts |
| Table and column names | One field per table and per column (see below) |
| EVC benchmark workbook | Path to the Excel file used for BCS lookups in EnSym 2017; ignored by NVRMap and EnSym 2013 |
| Default project, collector | Prefill the main dialog (`prop_id` / `HH_PAI` and `cp` / `HH_CP`) |
| Default gain score, habitat score | Used unless you override the gain score per run |
| Save each run to a shapefile | Off by default, so results become memory layers. Tick it to prefill the output file fields |
| Default output folder | Where the suggested output path starts |

**Test connection** connects, looks every table and column up, and reports the
names it found (or which ones are missing, together with the names the table
does have). **Load columns from the database** fills each column field with the
real names from the database, which is the quickest way to fix a renamed
column.

### Connecting with a service

Choose **Service from pg_service.conf** and pick a service name. The list is
read from the service files libpq uses:

- `$PGSERVICEFILE` if set
- `%APPDATA%\postgresql\.pg_service.conf` on Windows
- `~/.pg_service.conf` and `/etc/postgresql-common/pg_service.conf` elsewhere

If no password is stored and the service connects without one (service file,
`pgpass` or `PGPASSWORD`), the plugin will not ask for it. **Copy a QGIS
connection** fills in either a service name or the host details, and reuses the
password QGIS already has for that connection.

### Different table and column names

Each of the six tables has its own field in Settings, and so does every column
the plugin reads, so a newer database with different names works without code
changes:

| Role | Default |
| --- | --- |
| Parcel view | `vicmap.vmprop_parcel_view` |
| EVC (1750) | `vicmap.florafauna1_nv1750_evcbcs` |
| Bioregions | `vicmap.florafauna1_vbioreg100` |
| Parcel to property | `vicmap.vmprop_parcel_property` |
| Parcel detail | `vicmap.vmprop_parcel` |
| Property detail | `vicmap.vmprop_property` |

| Column | Default |
| --- | --- |
| Parcel PFI, parcel geometry | `pfi`, `geom` |
| EVC code, EVC geometry | `evc`, `geom` |
| Bioregion code, bioregion geometry | `bioregion_code`, `geom` |
| Property PFI, parcel PFI | `property_pfi`, `parcel_pfi` |
| Parcel detail PFI, parcel view PFI | `pfi`, `view_pfi` |
| Property detail PFI, property view PFI | `pfi`, `view_pfi` |

Schema qualified names work (`vicmap.vmprop_parcel_view`), and quoting works
for case sensitive names (`gis."ParcelView"`, `"BioRegCode"`). Names are looked
up in the catalog before any query runs, so a typo or a missing schema is
reported up front instead of failing mid-run. A name that differs only in case
is accepted and matched to the real spelling.

If your database uses different names, change them in Settings. The output
field is still called `bioregcode`, whatever the source column is called, as
required by the output schemas.

**Reset names to defaults** puts the original table and column names back.

## Use

1. Select the features you want in a polygon layer. Each selected polygon
   becomes its own site, so zone IDs restart at `A` per polygon.
2. Open the dialog and pick the layer.
3. Choose the input:
   - **Selected features (clip to boundary)** — the same as the CLI's
     `-i boundary.shp`. Polygons are reprojected to EPSG:7899, multi-part
     features are split into parts, and each polygon is clipped to the
     buffered (−6 m) union of the parcels it touches.
   - **PFI values from a field** — the same as passing PFIs on the command
     line. Choose the field and whether the values are parcel view or property
     view PFIs.
4. Choose the format (NVRMap, EnSym 2017, EnSym 2013 SBEU) and optionally set
   the project, collector and gain score.
5. Leave **Save to a shapefile** unticked to add the result to the map as a
   memory layer. Tick it to choose an output file instead; the result is
   written to disk and, if ticked, added to the map.
6. **Run**. Progress and any warnings appear in the log box.

## How it maps to the CLI

| CLI | Plugin |
| --- | --- |
| `-i boundary.shp` | Selected features |
| `12345678 87654321` | PFI values from a field (parcel view) |
| `-p` | PFI type: property view |
| `-e` / `-b` / default | Format: EnSym 2017 / EnSym 2013 SBEU / NVRMap |
| `-g 0.35` | Gain score |
| `-s output` | Save to a shapefile, then the output file |
| `config.json` | Settings dialog |

Output fields, types, widths and precisions match the schemas in
`db_nvrmap/core.py`, and `qgis_plugin/tests/test_parity.py` checks the plugin
against `db_nvrmap.core` field by field for all three formats.

## Differences from the CLI

These are deliberate, and all covered by tests:

- **Site numbering with several PFIs.** The CLI keys its site lookup on the PFI
  values as strings while the rows carry the database column type, so with a
  numeric `parcel_view.pfi` every row falls back to site 1. The plugin
  normalises both sides, so each parcel gets its own site.
- **Duplicate PFIs** are de-duplicated, so one parcel is one site.
- **String fields widen to fit the data**, exactly as the CLI's fiona writer
  does (`HH_PAI` becomes `str:13` for a 13 character project name). QGIS would
  otherwise refuse to write the feature.
- **Invalid input geometry** is repaired before it is sent to PostGIS.
- **Results that are not polygons** (slivers from the intersection) are skipped
  with a log line instead of aborting the run.
- `surv_date` is written as an integer, matching the schema. The CLI builds it
  as a string and lets fiona convert it.
- `--site-id-field` is not implemented; the CLI does not implement it either.

## Development

```
qgis_plugin/
├── db_nvrmap_qgis/        the plugin package (this is what gets zipped)
│   ├── attributes.py      site/zone IDs, codes, output records (no QGIS imports)
│   ├── db.py              PostGIS queries with psycopg2 (no QGIS imports)
│   ├── evc.py             EVC benchmark reader and BCS lookup
│   ├── schemas.py         output field schemas
│   ├── models.py          dataclasses shared by GUI, task and writer
│   ├── qgis_io.py         read the selection, write the shapefile
│   ├── compat.py          QGIS 3 / QGIS 4 API differences
│   ├── config.py          settings and password handling
│   ├── task.py            background QgsTask
│   ├── dialog.py          main dialog
│   ├── settings_dialog.py settings dialog
│   └── plugin.py          toolbar and menu entries
└── tests/
```

### Running the tests

Pure Python tests run anywhere. The database tests need a PostGIS instance and
the QGIS tests need PyQGIS; both skip themselves when those are missing.

```bash
# 1. start a throwaway PostGIS with sample data (needs postgis on PATH)
qgis_plugin/tests/setup_test_db.sh start
export NVRMAP_TEST_HOST=/tmp/nvrmap-test-db/socket
export NVRMAP_TEST_PORT=5432 NVRMAP_TEST_DB=gisdb_test NVRMAP_TEST_USER=postgres

# 2. everything, including parity against db_nvrmap.core
nix develop -c pytest qgis_plugin/tests -q

# 3. inside QGIS's Python (no geopandas, so the parity tests skip)
QT_QPA_PLATFORM=offscreen python -m pytest qgis_plugin/tests -q

# 4. clean up
qgis_plugin/tests/setup_test_db.sh stop
```

The sample data in `tests/fixtures/test_data.sql` is a tiny hand-checkable
scene: two parcels, two EVCs and two bioregions, so expected areas and zone IDs
can be worked out on paper.
