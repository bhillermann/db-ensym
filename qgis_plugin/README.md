# db-nvrmap QGIS plugin

Generate NVRMap, EnSym 2017 and EnSym 2013 SBEU shapefiles from QGIS, using the
same PostGIS database as the `db-nvrmap` command line tool and web interface.

Pick a polygon layer (or read PFIs from a field), choose a format, and the
plugin clips your polygons against the parcel, EVC and bioregion tables and
writes the shapefile, then adds it to the map.

## Requirements

- QGIS 3.22 or newer (developed against 4.0.3 and 3.44 LTR)
- A PostGIS database with the tables the CLI needs: `parcel_view`,
  `nv1750_evc`, `bioregions`, and for PFI mode also `parcel_property`,
  `parcel_detail` and `property_detail`
- The EVC benchmark workbook (`EVC benchmark data - external use.xlsx`)

No extra Python packages are needed. The plugin uses only what QGIS ships with:
PyQGIS, `psycopg2`, and the standard library. The workbook is read with
`openpyxl` when QGIS happens to have it, otherwise with a small built-in xlsx
reader.

## Install

```bash
./package.sh          # writes dist/db_nvrmap_qgis-<version>.zip
```

Then in QGIS: **Plugins → Manage and Install Plugins → Install from ZIP**, pick
the zip, and enable **db-nvrmap**. It appears under
**Plugins → db-nvrmap → Generate NVRMap / EnSym shapefile...** and as a toolbar
button.

To install by hand, unzip into your QGIS profile's plugin folder:

| Platform | Folder |
| --- | --- |
| Linux | `~/.local/share/QGIS/QGIS3/profiles/default/python/plugins/` |
| Windows | `%APPDATA%\QGIS\QGIS3\profiles\default\python\plugins\` |

## Configure

**Plugins → db-nvrmap → Settings...**

| Setting | Notes |
| --- | --- |
| Host, port, database, user | Your PostGIS connection |
| Password | Stored encrypted in the QGIS auth manager if you tick the box. Otherwise the plugin reads `NVRMAP_DB_PASSWORD` from the environment, or asks when a run starts |
| EVC benchmark workbook | Path to the Excel file used for BCS lookups |
| Default project, collector | Prefill the main dialog (`prop_id` / `HH_PAI` and `cp` / `HH_CP`) |
| Default gain score, habitat score | Used unless you override the gain score per run |
| Default output folder | Where the suggested output path starts |

**Test connection** checks the connection and reports any missing tables.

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
4. Choose the format (NVRMap, EnSym 2017, EnSym 2013 SBEU), optionally set the
   project, collector and gain score, and pick the output file.
5. **Run**. Progress and any warnings appear in the log box. The result is
   written to disk and, if ticked, added to the map.

## How it maps to the CLI

| CLI | Plugin |
| --- | --- |
| `-i boundary.shp` | Selected features |
| `12345678 87654321` | PFI values from a field (parcel view) |
| `-p` | PFI type: property view |
| `-e` / `-b` / default | Format: EnSym 2017 / EnSym 2013 SBEU / NVRMap |
| `-g 0.35` | Gain score |
| `-s output` | Output file |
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
