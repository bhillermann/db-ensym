"""Main plugin dialog: pick the input, choose the output, run the task."""

import os

from qgis.core import QgsApplication, QgsProject
from qgis.PyQt.QtCore import QTimer
from qgis.PyQt.QtWidgets import (
    QButtonGroup,
    QCheckBox,
    QComboBox,
    QDialog,
    QFileDialog,
    QFormLayout,
    QGroupBox,
    QHBoxLayout,
    QInputDialog,
    QLabel,
    QLineEdit,
    QMessageBox,
    QProgressBar,
    QPushButton,
    QRadioButton,
    QTextEdit,
    QVBoxLayout,
)

from . import config
from .compat import password_echo_mode, standard_button
from .models import MODE_GEOMETRY, MODE_PFI, RunParams
from .qgis_io import (
    build_memory_layer,
    default_output_path,
    load_shapefile_layer,
    pfi_values,
    polygon_layers,
    selected_polygons,
)
from .schemas import ENSYM_2017, FORMAT_LABELS
from .task import GenerateShapefileTask


class NvrmapDialog(QDialog):
    """Dialog that drives a single generation run."""

    def __init__(self, iface, parent=None):
        super().__init__(parent or (iface.mainWindow() if iface else None))
        self.iface = iface
        self._task = None
        self._output_edited = False
        self._layer_pinned = False
        # The selection count is polled while the dialog is visible rather than
        # wired to each layer's selectionChanged signal: layers come and go
        # with the project, and a dialog that outlives them (or is garbage
        # collected alongside them) is a good way to crash Qt 6.
        self._selectionTimer = None
        self.setWindowTitle("NVOR-Mate")
        self.setMinimumWidth(560)
        self._build_ui()
        self.refresh_layers()

    # -- construction ----------------------------------------------------
    def _build_ui(self):
        layout = QVBoxLayout(self)

        # Input
        input_box = QGroupBox("Input")
        input_form = QFormLayout(input_box)

        self.layerCombo = QComboBox()
        self.layerCombo.currentIndexChanged.connect(self._on_layer_changed)
        self.layerCombo.activated.connect(self._on_layer_activated)
        self.selectionLabel = QLabel("")
        layer_row = QHBoxLayout()
        layer_row.addWidget(self.layerCombo, 1)
        layer_row.addWidget(self.selectionLabel)
        input_form.addRow("Layer", layer_row)

        self.geometryRadio = QRadioButton("Selected features (clip to boundary)")
        self.pfiRadio = QRadioButton("PFI values from a field")
        self.geometryRadio.setChecked(True)
        self.modeGroup = QButtonGroup(self)
        self.modeGroup.addButton(self.geometryRadio)
        self.modeGroup.addButton(self.pfiRadio)
        self.geometryRadio.toggled.connect(self._on_mode_changed)
        input_form.addRow("Use", self.geometryRadio)
        input_form.addRow("", self.pfiRadio)

        self.pfiFieldCombo = QComboBox()
        self.parcelRadio = QRadioButton("Parcel view")
        self.propertyRadio = QRadioButton("Property view")
        self.parcelRadio.setChecked(True)
        self.viewGroup = QButtonGroup(self)
        self.viewGroup.addButton(self.parcelRadio)
        self.viewGroup.addButton(self.propertyRadio)
        view_row = QHBoxLayout()
        view_row.addWidget(self.parcelRadio)
        view_row.addWidget(self.propertyRadio)
        input_form.addRow("PFI field", self.pfiFieldCombo)
        input_form.addRow("PFI type", view_row)
        layout.addWidget(input_box)

        # Output
        output_box = QGroupBox("Output")
        output_form = QFormLayout(output_box)

        self.formatCombo = QComboBox()
        for key, label in FORMAT_LABELS.items():
            self.formatCombo.addItem(label, key)
        self.formatCombo.currentIndexChanged.connect(self._update_output_path)
        output_form.addRow("Format", self.formatCombo)

        self.projectEdit = QLineEdit()
        self.collectorEdit = QLineEdit()
        output_form.addRow("Project", self.projectEdit)
        output_form.addRow("Collector", self.collectorEdit)

        self.gainEdit = QLineEdit()
        self.gainEdit.setPlaceholderText("blank uses the default from Settings")
        output_form.addRow("Gain score", self.gainEdit)

        self.saveToFileCheck = QCheckBox("Save to a shapefile")
        self.saveToFileCheck.toggled.connect(self._on_output_mode_changed)
        output_form.addRow("", self.saveToFileCheck)

        self.outputEdit = QLineEdit()
        self.outputEdit.textEdited.connect(self._on_output_edited)
        self.browseButton = QPushButton("Browse...")
        self.browseButton.clicked.connect(self._browse_output)
        output_row = QHBoxLayout()
        output_row.addWidget(self.outputEdit, 1)
        output_row.addWidget(self.browseButton)
        output_form.addRow("Output file", output_row)
        self.outputLabel = output_form.labelForField(output_row)
        self._add_to_map_before_memory = True

        self.addToMapCheck = QCheckBox("Add the result to the map")
        self.addToMapCheck.setChecked(True)
        output_form.addRow("", self.addToMapCheck)
        layout.addWidget(output_box)
        self._on_output_mode_changed()

        # Progress and log
        self.progressBar = QProgressBar()
        self.progressBar.setRange(0, 100)
        layout.addWidget(self.progressBar)

        self.logBox = QTextEdit()
        self.logBox.setReadOnly(True)
        self.logBox.setMinimumHeight(140)
        layout.addWidget(self.logBox, 1)

        # Buttons
        buttons = QHBoxLayout()
        self.settingsButton = QPushButton("Settings...")
        self.settingsButton.clicked.connect(self._open_settings)
        buttons.addWidget(self.settingsButton)
        buttons.addStretch(1)
        self.runButton = QPushButton("Run")
        self.runButton.setDefault(True)
        self.runButton.clicked.connect(self.start)
        buttons.addWidget(self.runButton)
        self.closeButton = QPushButton("Close")
        self.closeButton.clicked.connect(self.close)
        buttons.addWidget(self.closeButton)
        layout.addLayout(buttons)

        self._on_mode_changed()

    # -- state -----------------------------------------------------------
    def append_log(self, message):
        """Append a line to the log box."""
        self.logBox.append(message)
        self.logBox.verticalScrollBar().setValue(
            self.logBox.verticalScrollBar().maximum()
        )

    def current_layer(self):
        """Return the layer chosen in the combo, or None."""
        layer_id = self.layerCombo.currentData()
        return QgsProject.instance().mapLayer(layer_id) if layer_id else None

    def refresh_layers(self):
        """Reload the polygon layer list, keeping the current choice."""
        layers = polygon_layers()
        current_id = self.layerCombo.currentData()
        active = self.iface.activeLayer() if self.iface else None
        if active not in layers:
            active = None
        self._layer_pinned = False

        self.layerCombo.blockSignals(True)
        self.layerCombo.clear()
        for layer in layers:
            self.layerCombo.addItem(layer.name(), layer.id())
        ids = [layer.id() for layer in layers]
        target = current_id if current_id in ids else (active.id() if active else None)
        if target is not None:
            self.layerCombo.setCurrentIndex(self.layerCombo.findData(target))
        self.layerCombo.blockSignals(False)

        settings = config.load_settings()
        if not self.projectEdit.text():
            self.projectEdit.setText(settings.project)
        if not self.collectorEdit.text():
            self.collectorEdit.setText(settings.collector)
        self.addToMapCheck.setChecked(settings.add_to_map)
        self._add_to_map_before_memory = settings.add_to_map
        self.saveToFileCheck.setChecked(settings.save_to_file)
        self._on_output_mode_changed()
        self._on_layer_changed()

    def refresh_selection(self):
        """Update the "N selected" label for the current layer."""
        layer = self.current_layer()
        if layer is None:
            self.selectionLabel.setText("No polygon layers")
            return
        count = layer.selectedFeatureCount()
        if count:
            self.selectionLabel.setText(f"{count} selected")
        else:
            self.selectionLabel.setText("Nothing selected")

    def _on_layer_activated(self, *_):
        """The user picked a layer, so stop following the active layer."""
        self._layer_pinned = True

    def follow_active_layer(self):
        """Switch to the active layer, unless the user picked one explicitly."""
        if self._layer_pinned or self.iface is None:
            return
        layer = self.iface.activeLayer()
        if layer is None:
            return
        index = self.layerCombo.findData(layer.id())
        if index < 0 or index == self.layerCombo.currentIndex():
            return
        self.layerCombo.setCurrentIndex(index)

    def _on_layer_changed(self, *_):
        layer = self.current_layer()
        self.pfiFieldCombo.clear()
        if layer is not None:
            for field in layer.fields():
                self.pfiFieldCombo.addItem(field.name())
        self.refresh_selection()
        self._update_output_path()

    def _ensure_selection_timer(self):
        """Create the poll timer on first use, so it only exists once shown."""
        if self._selectionTimer is None:
            self._selectionTimer = QTimer(self)
            self._selectionTimer.setInterval(500)
            self._selectionTimer.timeout.connect(self.refresh_selection)
        return self._selectionTimer

    def showEvent(self, event):
        """Start watching the selection while the dialog is on screen."""
        super().showEvent(event)
        self.refresh_selection()
        self._ensure_selection_timer().start()

    def hideEvent(self, event):
        if self._selectionTimer is not None:
            self._selectionTimer.stop()
        super().hideEvent(event)

    def _on_mode_changed(self, *_):
        use_pfi = self.pfiRadio.isChecked()
        self.pfiFieldCombo.setEnabled(use_pfi)
        self.parcelRadio.setEnabled(use_pfi)
        self.propertyRadio.setEnabled(use_pfi)

    def _on_output_edited(self, *_):
        self._output_edited = True

    def _on_output_mode_changed(self, *_):
        """Enable the file fields only when the result is saved to disk."""
        save = self.saveToFileCheck.isChecked()
        for widget in (self.outputEdit, self.browseButton, self.outputLabel):
            if widget is not None:
                widget.setEnabled(save)
        if save:
            self.addToMapCheck.setEnabled(True)
            self.addToMapCheck.setChecked(self._add_to_map_before_memory)
            self._update_output_path()
        else:
            self._add_to_map_before_memory = self.addToMapCheck.isChecked()
            self.addToMapCheck.setChecked(True)
            self.addToMapCheck.setEnabled(False)

    def _update_output_path(self, *_):
        if self._output_edited:
            return
        layer = self.current_layer()
        settings = config.load_settings()
        name = layer.name() if layer is not None else "nvrmap"
        self.outputEdit.setText(
            default_output_path(name, self.formatCombo.currentData(), settings.output_dir)
        )

    def _browse_output(self):
        start = self.outputEdit.text() or os.path.expanduser("~")
        path, _ = QFileDialog.getSaveFileName(
            self, "Output shapefile", start, "Shapefile (*.shp)"
        )
        if path:
            self.outputEdit.setText(path)
            self._output_edited = True

    def _open_settings(self):
        from .compat import exec_dialog
        from .settings_dialog import SettingsDialog

        if exec_dialog(SettingsDialog(self)):
            self._output_edited = False
            self.refresh_layers()

    # -- running ---------------------------------------------------------
    def _collect_params(self):
        """Validate the form and build :class:`RunParams`.

        Raises ``ValueError`` with a message suitable for the user.
        """
        layer = self.current_layer()
        if layer is None:
            raise ValueError("Choose a polygon layer first.")

        settings = config.load_settings()
        output_format = self.formatCombo.currentData()
        # Only EnSym 2017 writes a BCS value; the other formats do not read the
        # workbook at all, so do not block them on it.
        if output_format == ENSYM_2017 and (
            not settings.evc_path or not os.path.isfile(settings.evc_path)
        ):
            raise ValueError(
                "Set the EVC benchmark workbook path in Settings before running "
                "an EnSym 2017 job."
            )
        if not settings.db.service and (
            not settings.db.host or not settings.db.database
        ):
            raise ValueError("Set the database connection details in Settings first.")

        params = RunParams(
            db=settings.db,
            evc_path=settings.evc_path,
            output_path="",
            output_format=self.formatCombo.currentData(),
            project=self.projectEdit.text().strip(),
            collector=self.collectorEdit.text().strip(),
            gain_score=settings.gain_score,
            habitat_score=settings.habitat_score,
            table_names=settings.tables,
            columns=dict(settings.columns),
        )

        gain_text = self.gainEdit.text().strip()
        if gain_text:
            try:
                params.gain_score = float(gain_text)
            except ValueError:
                raise ValueError("The gain score must be a number.") from None

        if self.pfiRadio.isChecked():
            params.mode = MODE_PFI
            params.property_view = self.propertyRadio.isChecked()
            field_name = self.pfiFieldCombo.currentText()
            if not field_name:
                raise ValueError("Choose the field that holds the PFI values.")
            if not layer.selectedFeatureCount():
                raise ValueError("Select the features to read PFI values from.")
            params.pfis = pfi_values(layer, field_name)
        else:
            params.mode = MODE_GEOMETRY
            if not layer.selectedFeatureCount():
                raise ValueError(
                    "Select the polygon features to process in the layer first."
                )
            params.polygons = selected_polygons(layer, log=self.append_log)
            if not params.polygons:
                raise ValueError("None of the selected features is a usable polygon.")

        if not self.saveToFileCheck.isChecked():
            # No file, no path validation; the result becomes a memory layer.
            params.output_path = ""
            return params

        output_path = self.outputEdit.text().strip()
        if not output_path:
            raise ValueError("Choose where to write the output shapefile.")
        if not output_path.lower().endswith(".shp"):
            output_path += ".shp"
        directory = os.path.dirname(output_path)
        if directory and not os.path.isdir(directory):
            raise ValueError(f"The output folder does not exist:\n{directory}")
        if os.path.exists(output_path):
            yes = standard_button("Yes")
            no = standard_button("No")
            answer = QMessageBox.question(
                self,
                "Overwrite?",
                f"{os.path.basename(output_path)} already exists. Overwrite it?",
                yes | no,
                no,
            )
            if answer != yes:
                raise ValueError("Cancelled: the output file already exists.")
        params.output_path = output_path
        return params

    def _connects_without_password(self, db_settings):
        """True when the service, pgpass or PGPASSWORD already covers the login."""
        from .db import NvrmapDb

        try:
            db = NvrmapDb.connect(db_settings, password="", connect_timeout=5)
        except Exception:  # noqa: BLE001 - any failure means we should ask
            return False
        db.close()
        return True

    def _resolve_password(self, db_settings):
        """Return the password to use, asking only when one is needed.

        Returns None when the user cancels. An empty string means "no
        password", which is what a service entry with pgpass needs.
        """
        password = config.resolve_password(config.load_settings().authcfg)
        if password:
            return password
        if db_settings.service and self._connects_without_password(db_settings):
            return ""

        target = (
            f"service {db_settings.service}"
            if db_settings.service
            else f"{db_settings.username}@{db_settings.host}"
        )
        typed, accepted = QInputDialog.getText(
            self,
            "Database password",
            f"Password for {target}:",
            password_echo_mode(),
        )
        return typed if accepted else None

    def start(self):
        """Validate the form and start the background task."""
        if self._task is not None:
            return
        try:
            params = self._collect_params()
        except ValueError as exc:
            QMessageBox.warning(self, "NVOR-Mate", str(exc))
            return

        password = self._resolve_password(params.db)
        if password is None:
            self.append_log("Cancelled: no database password supplied.")
            return
        params.db.password = password

        self.logBox.clear()
        self.progressBar.setValue(0)
        self.runButton.setEnabled(False)

        task = GenerateShapefileTask(params)
        task.logMessage.connect(self.append_log)
        # QgsTask reports progress as a double, but QProgressBar takes an int.
        task.progressChanged.connect(self._on_progress)
        task.taskCompleted.connect(lambda: self._on_finished(task, True))
        task.taskTerminated.connect(lambda: self._on_finished(task, False))
        self._task = task
        QgsApplication.taskManager().addTask(task)

    def _on_progress(self, value):
        """Update the progress bar from QgsTask's floating point progress."""
        self.progressBar.setValue(max(0, min(100, int(round(value)))))

    def _on_finished(self, task, success):
        self._task = None
        self.runButton.setEnabled(True)

        if not success:
            if task.error:
                self.append_log(f"Error: {task.error}")
                QMessageBox.critical(self, "NVOR-Mate", task.error)
            return

        result = task.result
        if result.output_path:
            self.append_log(
                f"Wrote {result.written} feature(s) for {result.sites} site(s) to "
                f"{result.output_path}"
            )
            if self.addToMapCheck.isChecked():
                try:
                    layer = load_shapefile_layer(result.output_path)
                except OSError as exc:
                    QMessageBox.warning(self, "NVOR-Mate", str(exc))
                else:
                    QgsProject.instance().addMapLayer(layer)
            if self.iface is not None:
                self.iface.messageBar().pushSuccess(
                    "NVOR-Mate", f"Wrote {os.path.basename(result.output_path)}"
                )
            return

        label = FORMAT_LABELS.get(result.output_format, "result")
        name = f"NVOR-Mate {label}"
        try:
            layer, written, skipped = build_memory_layer(
                result.output_format,
                result.features,
                name=name,
                log=self.append_log,
            )
        except (OSError, ValueError) as exc:
            self.append_log(f"Error: {exc}")
            QMessageBox.critical(self, "NVOR-Mate", str(exc))
            return
        result.features = []
        result.written = written
        result.skipped = skipped
        QgsProject.instance().addMapLayer(layer)
        self.append_log(
            f"Added {written} feature(s) for {result.sites} site(s) to the "
            f"memory layer {name!r}."
        )
        if skipped:
            self.append_log(f"Skipped {skipped} non-polygon result(s).")
        if self.iface is not None:
            self.iface.messageBar().pushSuccess(
                "NVOR-Mate", f"Added {name} to the map"
            )

    def closeEvent(self, event):
        """Cancel a running task when the dialog is closed."""
        if self._task is not None:
            self._task.cancel()
        super().closeEvent(event)
