"""Background task that runs the generation without blocking QGIS."""

import traceback

from qgis.core import Qgis, QgsMessageLog, QgsTask
from qgis.PyQt.QtCore import pyqtSignal

from .attributes import build_records
from .db import DatabaseError, NvrmapDb
from .evc import EvcBenchmark
from .models import GEOMETRY_TABLES, MODE_GEOMETRY, PFI_TABLES, RunParams, RunResult
from .qgis_io import write_shapefile
from .schemas import DEFAULT_SRID, ENSYM_2017

LOG_TAG = "NVOR-Mate"


class _Cancelled(Exception):
    """Raised internally when the user cancels the task."""


class GenerateShapefileTask(QgsTask):
    """Generate output from the picked polygons or PFIs.

    The task never touches the GUI. It reports progress through the normal
    :class:`QgsTask` signals and log lines through :attr:`logMessage`.
    """

    logMessage = pyqtSignal(str)

    def __init__(self, params: RunParams, description="Generating output"):
        super().__init__(description, QgsTask.CanCancel)
        self.params = params
        self.result = RunResult()
        self.error = None

    # -- helpers ---------------------------------------------------------
    def _log(self, message):
        self.logMessage.emit(message)
        QgsMessageLog.logMessage(message, LOG_TAG, Qgis.Info)

    def _check_cancelled(self):
        if self.isCanceled():
            raise _Cancelled()

    # -- QgsTask API -----------------------------------------------------
    def run(self):
        try:
            self._run()
        except _Cancelled:
            self._log("Cancelled.")
            return False
        except Exception as exc:  # noqa: BLE001 - reported back to the dialog
            self.error = str(exc).strip() or exc.__class__.__name__
            if not isinstance(exc, (DatabaseError, ValueError, OSError)):
                QgsMessageLog.logMessage(traceback.format_exc(), LOG_TAG, Qgis.Critical)
            return False
        return True

    def _run(self):
        params = self.params
        if params.db.service:
            target = f"service {params.db.service}"
        else:
            target = f"{params.db.host}:{params.db.port}/{params.db.database}"
        self._log(f"Connecting to {target} ...")
        db = NvrmapDb.connect(params.db, password=params.db.password)
        try:
            keys = GEOMETRY_TABLES if params.mode == MODE_GEOMETRY else PFI_TABLES
            schema = db.resolve_schema(params.table_names, params.columns, keys)
            self._log(
                "Tables: " + ", ".join(f"{key} = {schema.tables[key]}" for key in keys)
            )
            srid = db.parcel_srid(schema)
            if srid is not None and int(srid) != DEFAULT_SRID:
                self._log(
                    f"Warning: the parcel geometry is SRID {srid}, but the plugin "
                    f"assumes {DEFAULT_SRID}."
                )
            if params.mode == MODE_GEOMETRY:
                rows, view_pfis = self._rows_from_polygons(db, schema)
            else:
                rows, view_pfis = self._rows_from_pfis(db, schema)
        finally:
            db.close()

        if not rows:
            raise ValueError("No EVC/bioregion data was found for the input.")
        self._log(f"{len(rows)} EVC/bioregion polygon(s) across {len(view_pfis)} site(s).")

        self._check_cancelled()
        # Only EnSym 2017 writes a conservation status, so only that format
        # needs the benchmark workbook. NVRMap and EnSym 2013 must keep working
        # even when the configured workbook is a different kind of spreadsheet.
        benchmark = None
        if params.output_format == ENSYM_2017:
            self._log("Reading the EVC benchmark workbook ...")
            benchmark = EvcBenchmark.from_xlsx(params.evc_path)

        records = build_records(
            rows,
            view_pfis,
            params.output_format,
            project=params.project,
            collector=params.collector,
            gain_score=params.gain_score,
            habitat_score=params.habitat_score,
            bcs_lookup=benchmark.bcs if benchmark is not None else None,
        )

        self._check_cancelled()
        # build_records returns one record per row, in the same order.
        features = [
            (records[index], rows[index]["geom_wkb"]) for index in range(len(rows))
        ]
        if params.output_path:
            self._log(f"Writing {params.output_path} ...")
            written, skipped = write_shapefile(
                params.output_path,
                params.output_format,
                features,
                log=self._log,
            )
            if skipped:
                self._log(f"Skipped {skipped} non-polygon result(s).")
        else:
            # Building the QgsVectorLayer has to happen on the main thread, so
            # hand the records back to the dialog and keep them in memory.
            self._log(f"Preparing {len(features)} feature(s) for a memory layer ...")
            written, skipped = len(features), 0

        self.result = RunResult(
            output_path=params.output_path or None,
            output_format=params.output_format,
            features=[] if params.output_path else features,
            written=written,
            skipped=skipped,
            sites=len(view_pfis),
        )
        self.setProgress(100.0)

    # -- database passes -------------------------------------------------
    def _rows_from_polygons(self, db, schema):
        """Clip each picked polygon against parcels, EVC and bioregions."""
        rows = []
        view_pfis = []
        total = len(self.params.polygons)
        for index, polygon in enumerate(self.params.polygons, start=1):
            self._check_cancelled()
            self.setProgress(90.0 * (index - 1) / max(total, 1))
            self._log(f"Processing {polygon.label} ({index}/{total}) ...")

            if db.count_parcels(polygon.wkb, schema) == 0:
                self._log(f"  No cadastral parcels intersect {polygon.label}, skipped.")
                continue
            found = db.fetch_for_geometry(polygon.wkb, schema)
            if not found:
                self._log(f"  No EVC/bioregion data for {polygon.label}, skipped.")
                continue

            site_key = str(index - 1)
            for row in found:
                row["view_pfi"] = site_key
            rows.extend(found)
            view_pfis.append(site_key)
            self._log(f"  {len(found)} EVC/bioregion polygon(s).")

        if not rows:
            raise ValueError(
                "No cadastral parcels or EVC data were found for the selected "
                "features. Check that the selection overlaps parcel_view data."
            )
        return rows, view_pfis

    def _rows_from_pfis(self, db, schema):
        """Look parcels up by PFI, then clip them against EVC and bioregions."""
        pfis = list(dict.fromkeys(self.params.pfis))  # de-duplicate, keep order
        self._log(f"Resolving {len(pfis)} PFI value(s) ...")
        view_pfis = db.resolve_parcel_pfis(pfis, schema, self.params.property_view)
        if not view_pfis:
            raise ValueError("No parcel view PFIs matched the supplied PFI values.")
        view_pfis = list(dict.fromkeys(view_pfis))

        self._check_cancelled()
        self.setProgress(40.0)
        rows = db.fetch_for_pfis(view_pfis, schema)
        if not rows:
            raise ValueError(
                "No EVC/bioregion data was found for the resolved parcel view PFIs."
            )
        return rows, view_pfis
