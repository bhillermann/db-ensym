"""Settings dialog: database connection, table and column names, defaults."""

import os

from qgis.PyQt.QtWidgets import (
    QApplication,
    QButtonGroup,
    QCheckBox,
    QComboBox,
    QDialog,
    QFileDialog,
    QFormLayout,
    QGroupBox,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QMessageBox,
    QPushButton,
    QRadioButton,
    QScrollArea,
    QVBoxLayout,
    QWidget,
)

from . import config
from .compat import combo_no_insert_policy, password_echo_mode
from .db import DatabaseError, NvrmapDb
from .models import COLUMN_ROLES, PFI_TABLES, TableNames, default_columns

TABLE_LABELS = {
    "parcel_view": "Parcel view",
    "nv1750_evc": "EVC (1750)",
    "bioregions": "Bioregions",
    "parcel_property": "Parcel to property",
    "parcel_detail": "Parcel detail",
    "property_detail": "Property detail",
}

NAME_TOOLTIP = (
    "Schema qualified names are fine, e.g. gis.parcel_view. Quote the name to "
    'match a case sensitive table, e.g. gis."ParcelView".'
)


class SettingsDialog(QDialog):
    """Edit the plugin settings, including the database connection."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("NVOR-Mate settings")
        self.setMinimumWidth(600)
        self._settings = config.load_settings()
        self._build_ui()
        self._load()
        self._fit_to_screen()

    # -- construction ----------------------------------------------------
    def _build_ui(self):
        outer = QVBoxLayout(self)

        # The names section grows with the database, so keep the whole form in
        # a scroll area and leave the buttons where they can always be seen.
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        content = QWidget()
        layout = QVBoxLayout(content)

        # Connection
        connection_box = QGroupBox("Database connection")
        connection_form = QFormLayout(connection_box)

        self.manualRadio = QRadioButton("Host, port, database and user")
        self.serviceRadio = QRadioButton("Service from pg_service.conf")
        self.modeGroup = QButtonGroup(self)
        self.modeGroup.addButton(self.manualRadio)
        self.modeGroup.addButton(self.serviceRadio)
        self.manualRadio.toggled.connect(self._on_mode_changed)
        connection_form.addRow(self.manualRadio)

        self.hostEdit = QLineEdit()
        self.portEdit = QLineEdit()
        self.databaseEdit = QLineEdit()
        self.userEdit = QLineEdit()
        connection_form.addRow("Host", self.hostEdit)
        connection_form.addRow("Port", self.portEdit)
        connection_form.addRow("Database", self.databaseEdit)
        connection_form.addRow("User", self.userEdit)

        connection_form.addRow(self.serviceRadio)
        self.serviceCombo = QComboBox()
        self.serviceCombo.setEditable(True)
        self.serviceCombo.setInsertPolicy(combo_no_insert_policy())
        refresh = QPushButton("Refresh")
        refresh.clicked.connect(self._refresh_services)
        service_row = QHBoxLayout()
        service_row.addWidget(self.serviceCombo, 1)
        service_row.addWidget(refresh)
        connection_form.addRow("Service", service_row)

        self.qgisConnectionCombo = QComboBox()
        copy_button = QPushButton("Copy")
        copy_button.clicked.connect(self._copy_from_qgis_connection)
        copy_row = QHBoxLayout()
        copy_row.addWidget(self.qgisConnectionCombo, 1)
        copy_row.addWidget(copy_button)
        connection_form.addRow("Copy a QGIS connection", copy_row)

        self.passwordEdit = QLineEdit()
        self.passwordEdit.setEchoMode(password_echo_mode())
        self.passwordEdit.setPlaceholderText("leave blank to keep the stored password")
        self.savePasswordCheck = QCheckBox("Use a password from the QGIS auth manager")
        connection_form.addRow("Password", self.passwordEdit)
        connection_form.addRow("", self.savePasswordCheck)
        self.authInfoLabel = QLabel("")
        self.authInfoLabel.setWordWrap(True)
        connection_form.addRow("", self.authInfoLabel)
        layout.addWidget(connection_box)

        # Names
        names_box = QGroupBox("Table and column names")
        names_form = QFormLayout(names_box)
        self.tableEdits = {}
        for key in PFI_TABLES:
            edit = QLineEdit()
            edit.setToolTip(NAME_TOOLTIP)
            self.tableEdits[key] = edit
            names_form.addRow(f"{TABLE_LABELS.get(key, key)} table", edit)

        self.columnEdits = {}
        for key, table_role, default, label in COLUMN_ROLES:
            combo = QComboBox()
            combo.setEditable(True)
            combo.setInsertPolicy(combo_no_insert_policy())
            combo.setPlaceholderText(default)
            self.columnEdits[key] = combo
            names_form.addRow(f"{TABLE_LABELS.get(table_role, table_role)}: {label}", combo)

        load_columns = QPushButton("Load columns from the database")
        load_columns.clicked.connect(self.load_columns)
        reset = QPushButton("Reset names to defaults")
        reset.clicked.connect(self._reset_names)
        names_row = QHBoxLayout()
        names_row.addWidget(load_columns)
        names_row.addWidget(reset)
        names_form.addRow("", names_row)
        layout.addWidget(names_box)

        # Everything else
        other_box = QGroupBox("Other settings")
        other_form = QFormLayout(other_box)

        self.evcPathEdit = QLineEdit()
        evc_browse = QPushButton("Browse...")
        evc_browse.clicked.connect(self._browse_evc)
        evc_row = QHBoxLayout()
        evc_row.addWidget(self.evcPathEdit, 1)
        evc_row.addWidget(evc_browse)
        other_form.addRow("EVC benchmark workbook (EnSym 2017)", evc_row)

        self.projectEdit = QLineEdit()
        self.collectorEdit = QLineEdit()
        self.gainEdit = QLineEdit()
        self.habitatEdit = QLineEdit()
        other_form.addRow("Default project", self.projectEdit)
        other_form.addRow("Default collector", self.collectorEdit)
        other_form.addRow("Default gain score", self.gainEdit)
        other_form.addRow("Default habitat score", self.habitatEdit)

        self.saveToFileCheck = QCheckBox(
            "Save each run to a shapefile by default (otherwise a memory layer)"
        )
        other_form.addRow("", self.saveToFileCheck)

        self.outputDirEdit = QLineEdit()
        output_browse = QPushButton("Browse...")
        output_browse.clicked.connect(self._browse_output_dir)
        output_row = QHBoxLayout()
        output_row.addWidget(self.outputDirEdit, 1)
        output_row.addWidget(output_browse)
        other_form.addRow("Default output folder", output_row)
        layout.addWidget(other_box)

        hint = QLabel(
            "With a service, host, port, database and user come from "
            "pg_service.conf. A password can also come from pgpass, "
            f"{config.PASSWORD_ENV_VAR}, or be typed in when a run starts."
        )
        hint.setWordWrap(True)
        layout.addWidget(hint)

        scroll.setWidget(content)
        outer.addWidget(scroll, 1)

        buttons = QHBoxLayout()
        test = QPushButton("Test connection")
        test.clicked.connect(self.test_connection)
        buttons.addWidget(test)
        buttons.addStretch(1)
        save = QPushButton("Save")
        save.setDefault(True)
        save.clicked.connect(self.save)
        buttons.addWidget(save)
        cancel = QPushButton("Cancel")
        cancel.clicked.connect(self.reject)
        buttons.addWidget(cancel)
        outer.addLayout(buttons)

    def _fit_to_screen(self):
        """Start at a size that fits the screen, however long the form is."""
        screen = self.screen() or QApplication.primaryScreen()
        if screen is None:
            self.resize(640, 720)
            return
        available = screen.availableGeometry()
        width = max(520, min(680, available.width() - 80))
        height = max(400, min(820, available.height() - 120))
        self.resize(width, height)

    def _load(self):
        settings = self._settings
        self.hostEdit.setText(settings.db.host)
        self.portEdit.setText(str(settings.db.port))
        self.databaseEdit.setText(settings.db.database)
        self.userEdit.setText(settings.db.username)
        if settings.db.service:
            self.serviceRadio.setChecked(True)
        else:
            self.manualRadio.setChecked(True)

        self._refresh_services()
        if settings.db.service:
            self.serviceCombo.setCurrentText(settings.db.service)

        self.qgisConnectionCombo.clear()
        connections = config.qgis_postgres_connections()
        self.qgisConnectionCombo.addItems(connections)
        if not connections:
            self.qgisConnectionCombo.setPlaceholderText("no connections saved in QGIS")
            self.qgisConnectionCombo.setEnabled(False)

        self.savePasswordCheck.setChecked(bool(settings.authcfg))
        self._update_auth_info()
        for key, edit in self.tableEdits.items():
            edit.setText(getattr(settings.tables, key))
        for key, combo in self.columnEdits.items():
            combo.setCurrentText(settings.columns.get(key, ""))
        self.evcPathEdit.setText(settings.evc_path)
        self.projectEdit.setText(settings.project)
        self.collectorEdit.setText(settings.collector)
        self.gainEdit.setText(str(settings.gain_score))
        self.habitatEdit.setText(str(settings.habitat_score))
        self.outputDirEdit.setText(settings.output_dir)
        self.saveToFileCheck.setChecked(settings.save_to_file)
        self._on_mode_changed()

    # -- helpers ---------------------------------------------------------
    def _on_mode_changed(self, *_):
        use_service = self.serviceRadio.isChecked()
        for widget in (self.hostEdit, self.portEdit, self.databaseEdit, self.userEdit):
            widget.setEnabled(not use_service)
        self.serviceCombo.setEnabled(use_service)

    def _refresh_services(self):
        current = self.serviceCombo.currentText()
        self.serviceCombo.clear()
        self.serviceCombo.addItems(config.service_names())
        if current:
            self.serviceCombo.setCurrentText(current)

    def _copy_from_qgis_connection(self):
        name = self.qgisConnectionCombo.currentText()
        if not name:
            return
        connection = config.qgis_connection(name)
        if connection["service"]:
            self.serviceRadio.setChecked(True)
            self.serviceCombo.setCurrentText(connection["service"])
        else:
            self.manualRadio.setChecked(True)
            self.hostEdit.setText(connection["host"] or "localhost")
            self.portEdit.setText(connection["port"] or "5432")
            self.databaseEdit.setText(connection["database"])
            self.userEdit.setText(connection["username"])
        if connection["authcfg"]:
            # Reuse the password QGIS already has for that connection.
            self._settings.authcfg = connection["authcfg"]
            self.savePasswordCheck.setChecked(True)
        self._update_auth_info()

    def _update_auth_info(self):
        authcfg = self._settings.authcfg
        if authcfg:
            self.authInfoLabel.setText(f"Using the password stored in QGIS ({authcfg}).")
        else:
            self.authInfoLabel.setText("No stored password.")

    def _reset_names(self):
        defaults = TableNames()
        for key, edit in self.tableEdits.items():
            edit.setText(getattr(defaults, key))
        for key, combo in self.columnEdits.items():
            combo.setCurrentText(default_columns()[key])

    def _browse_evc(self):
        path, _ = QFileDialog.getOpenFileName(
            self,
            "EVC benchmark workbook",
            self.evcPathEdit.text() or os.path.expanduser("~"),
            "Excel workbook (*.xlsx *.xlsm);;All files (*)",
        )
        if path:
            self.evcPathEdit.setText(path)

    def _browse_output_dir(self):
        path = QFileDialog.getExistingDirectory(
            self,
            "Default output folder",
            self.outputDirEdit.text() or os.path.expanduser("~"),
        )
        if path:
            self.outputDirEdit.setText(path)

    def _collect(self):
        """Read the form into :class:`config.PluginSettings`."""
        values = config.PluginSettings(
            authcfg=self._settings.authcfg,
            evc_path=self.evcPathEdit.text().strip(),
            project=self.projectEdit.text().strip(),
            collector=self.collectorEdit.text().strip(),
            output_dir=self.outputDirEdit.text().strip(),
            save_to_file=self.saveToFileCheck.isChecked(),
        )
        values.db.host = self.hostEdit.text().strip()
        values.db.database = self.databaseEdit.text().strip()
        values.db.username = self.userEdit.text().strip()
        try:
            values.db.port = int(self.portEdit.text().strip() or 5432)
        except ValueError:
            raise ValueError("The port must be a whole number.") from None

        if self.serviceRadio.isChecked():
            values.db.service = self.serviceCombo.currentText().strip()
            if not values.db.service:
                raise ValueError("Choose or type a service name.")
        else:
            values.db.service = ""
            if not values.db.host or not values.db.database:
                raise ValueError("Enter a host and a database name.")

        for key, edit in self.tableEdits.items():
            name = edit.text().strip()
            if not name:
                raise ValueError(f"Enter a table name for {TABLE_LABELS.get(key, key)}.")
            setattr(values.tables, key, name)

        for key, combo in self.columnEdits.items():
            name = combo.currentText().strip()
            if not name:
                raise ValueError(f"Enter a column name for {key}.")
            values.columns[key] = name

        for text, label, attribute in (
            (self.gainEdit.text(), "gain score", "gain_score"),
            (self.habitatEdit.text(), "habitat score", "habitat_score"),
        ):
            try:
                setattr(values, attribute, float(text.strip()))
            except ValueError:
                raise ValueError(f"The default {label} must be a number.") from None
        return values

    def _password_for_test(self, values):
        return self.passwordEdit.text() or config.resolve_password(values.authcfg) or ""

    def _populate_columns(self, available):
        """Offer the real column names of each table in the column fields."""
        for key, table_role, _default, _label in COLUMN_ROLES:
            combo = self.columnEdits[key]
            current = combo.currentText()
            combo.clear()
            combo.addItems(available.get(table_role, []))
            if current:
                combo.setCurrentText(current)

    # -- actions ---------------------------------------------------------
    def load_columns(self):
        """Fill the column fields with the names each table really has."""
        try:
            values = self._collect()
        except ValueError as exc:
            QMessageBox.warning(self, "NVOR-Mate", str(exc))
            return

        try:
            db = NvrmapDb.connect(values.db, password=self._password_for_test(values))
        except Exception as exc:  # noqa: BLE001 - shown to the user
            QMessageBox.critical(self, "Connection failed", str(exc))
            return

        try:
            try:
                tables = db.resolve_tables(values.tables)
            except DatabaseError as exc:
                QMessageBox.warning(self, "Tables not found", str(exc))
                return
            available = {role: db.table_columns(table) for role, table in tables.items()}
        finally:
            db.close()

        self._populate_columns(available)
        QMessageBox.information(
            self,
            "Columns loaded",
            "Each column field now offers the names that table has. Pick the "
            "right one, then Save.",
        )

    def test_connection(self):
        """Try the connection details on the form and report the result."""
        try:
            values = self._collect()
        except ValueError as exc:
            QMessageBox.warning(self, "NVOR-Mate", str(exc))
            return

        try:
            db = NvrmapDb.connect(values.db, password=self._password_for_test(values))
        except Exception as exc:  # noqa: BLE001 - shown to the user
            QMessageBox.critical(self, "Connection failed", str(exc))
            return

        try:
            try:
                tables = db.resolve_tables(values.tables)
            except DatabaseError as exc:
                QMessageBox.warning(self, "Connected, but tables are missing", str(exc))
                return
            available = {role: db.table_columns(table) for role, table in tables.items()}
            self._populate_columns(available)
            try:
                db.resolve_columns(tables, values.columns)
            except DatabaseError as exc:
                QMessageBox.warning(self, "Connected, but columns are missing", str(exc))
                return
        finally:
            db.close()

        found = "\n".join(f"{key}: {table}" for key, table in tables.items())
        QMessageBox.information(
            self,
            "Connection OK",
            "Connected, and every table and column was found:\n\n" + found,
        )

    def save(self):
        """Validate, store the password if asked, and save the settings."""
        try:
            values = self._collect()
        except ValueError as exc:
            QMessageBox.warning(self, "NVOR-Mate", str(exc))
            return

        password = self.passwordEdit.text()
        if self.savePasswordCheck.isChecked():
            if password:
                target = values.db.service or f"{values.db.host}/{values.db.database}"
                try:
                    values.authcfg = config.store_password(
                        f"NVOR-Mate ({target})", values.db.username, password
                    )
                except RuntimeError as exc:
                    QMessageBox.warning(self, "Password not stored", str(exc))
                    return
            elif not values.authcfg:
                QMessageBox.warning(
                    self,
                    "NVOR-Mate",
                    "Enter a password to store, or untick the box to be asked "
                    "for it each time.",
                )
                return
        else:
            # Stop using a stored password. The QGIS entry itself is left alone,
            # because it may belong to one of the user's own connections.
            values.authcfg = ""

        config.save_settings(values)
        self._settings = values
        self.accept()
