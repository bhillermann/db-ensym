"""Settings dialog: database connection, EVC workbook, attribute defaults."""

import os

from qgis.PyQt.QtWidgets import (
    QCheckBox,
    QDialog,
    QFileDialog,
    QFormLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QMessageBox,
    QPushButton,
    QVBoxLayout,
)

from . import config
from .db import PFI_TABLES, NvrmapDb


class SettingsDialog(QDialog):
    """Edit the plugin settings, including the database connection."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("db-nvrmap settings")
        self.setMinimumWidth(520)
        self._settings = config.load_settings()
        self._build_ui()
        self._load()

    def _build_ui(self):
        layout = QVBoxLayout(self)
        form = QFormLayout()

        self.hostEdit = QLineEdit()
        self.portEdit = QLineEdit()
        self.databaseEdit = QLineEdit()
        self.userEdit = QLineEdit()
        form.addRow("Host", self.hostEdit)
        form.addRow("Port", self.portEdit)
        form.addRow("Database", self.databaseEdit)
        form.addRow("User", self.userEdit)

        self.passwordEdit = QLineEdit()
        self.passwordEdit.setEchoMode(QLineEdit.Password)
        self.passwordEdit.setPlaceholderText("leave blank to keep the stored password")
        self.savePasswordCheck = QCheckBox("Store the password in the QGIS auth manager")
        self.savePasswordCheck.setChecked(bool(self._settings.authcfg))
        form.addRow("Password", self.passwordEdit)
        form.addRow("", self.savePasswordCheck)

        self.evcPathEdit = QLineEdit()
        evc_browse = QPushButton("Browse...")
        evc_browse.clicked.connect(self._browse_evc)
        evc_row = QHBoxLayout()
        evc_row.addWidget(self.evcPathEdit, 1)
        evc_row.addWidget(evc_browse)
        form.addRow("EVC benchmark workbook", evc_row)

        self.projectEdit = QLineEdit()
        self.collectorEdit = QLineEdit()
        self.gainEdit = QLineEdit()
        self.habitatEdit = QLineEdit()
        form.addRow("Default project", self.projectEdit)
        form.addRow("Default collector", self.collectorEdit)
        form.addRow("Default gain score", self.gainEdit)
        form.addRow("Default habitat score", self.habitatEdit)

        self.outputDirEdit = QLineEdit()
        output_browse = QPushButton("Browse...")
        output_browse.clicked.connect(self._browse_output_dir)
        output_row = QHBoxLayout()
        output_row.addWidget(self.outputDirEdit, 1)
        output_row.addWidget(output_browse)
        form.addRow("Default output folder", output_row)
        layout.addLayout(form)

        hint = QLabel(
            "The password can also come from the "
            f"{config.PASSWORD_ENV_VAR} environment variable. If neither is set, "
            "you are asked for it when a run starts."
        )
        hint.setWordWrap(True)
        layout.addWidget(hint)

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
        layout.addLayout(buttons)

    def _load(self):
        settings = self._settings
        self.hostEdit.setText(settings.db.host)
        self.portEdit.setText(str(settings.db.port))
        self.databaseEdit.setText(settings.db.database)
        self.userEdit.setText(settings.db.username)
        self.evcPathEdit.setText(settings.evc_path)
        self.projectEdit.setText(settings.project)
        self.collectorEdit.setText(settings.collector)
        self.gainEdit.setText(str(settings.gain_score))
        self.habitatEdit.setText(str(settings.habitat_score))
        self.outputDirEdit.setText(settings.output_dir)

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
        )
        values.db.host = self.hostEdit.text().strip()
        values.db.database = self.databaseEdit.text().strip()
        values.db.username = self.userEdit.text().strip()

        try:
            values.db.port = int(self.portEdit.text().strip() or 5432)
        except ValueError:
            raise ValueError("The port must be a whole number.") from None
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
        return self.passwordEdit.text() or config.resolve_password(values.authcfg)

    def test_connection(self):
        """Try the connection details on the form and report the result."""
        try:
            values = self._collect()
        except ValueError as exc:
            QMessageBox.warning(self, "db-nvrmap", str(exc))
            return
        password = self._password_for_test(values)
        if not password:
            QMessageBox.warning(
                self, "db-nvrmap", "Enter a password to test the connection."
            )
            return

        try:
            db = NvrmapDb.connect(
                values.db.host,
                values.db.port,
                values.db.database,
                values.db.username,
                password,
            )
        except Exception as exc:  # noqa: BLE001 - shown to the user
            QMessageBox.critical(self, "Connection failed", str(exc))
            return

        try:
            missing = db.missing_tables(PFI_TABLES)
        finally:
            db.close()

        if missing:
            QMessageBox.warning(
                self,
                "Connected, but tables are missing",
                "The connection works, but these tables are not visible:\n\n"
                + "\n".join(missing),
            )
        else:
            QMessageBox.information(
                self,
                "Connection OK",
                "Connected, and every required table is present.",
            )

    def save(self):
        """Validate, store the password if asked, and save the settings."""
        try:
            values = self._collect()
        except ValueError as exc:
            QMessageBox.warning(self, "db-nvrmap", str(exc))
            return

        password = self.passwordEdit.text()
        if self.savePasswordCheck.isChecked():
            if password:
                label = (
                    f"db-nvrmap ({values.db.username}@{values.db.host}"
                    f"/{values.db.database})"
                )
                try:
                    values.authcfg = config.store_password(
                        label, values.db.username, password
                    )
                except RuntimeError as exc:
                    QMessageBox.warning(self, "Password not stored", str(exc))
                    return
            elif not values.authcfg:
                QMessageBox.warning(
                    self,
                    "db-nvrmap",
                    "Enter a password to store, or untick the box to be asked "
                    "for it each time.",
                )
                return
        else:
            config.remove_password(values.authcfg)
            values.authcfg = ""

        config.save_settings(values)
        self._settings = values
        self.accept()
