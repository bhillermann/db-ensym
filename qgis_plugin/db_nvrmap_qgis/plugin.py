"""QGIS plugin entry point."""

import os

from qgis.PyQt.QtGui import QIcon

from .compat import exec_dialog, qaction


class DbNvrmapPlugin:
    """Adds the db-nvrmap dialog to QGIS."""

    MENU = "db-nvrmap"

    def __init__(self, iface):
        self.iface = iface
        self.action = None
        self.settings_action = None
        self.dialog = None

    def initGui(self):
        """Create the toolbar button and menu entries."""
        QAction = qaction()
        parent = self.iface.mainWindow()
        icon = QIcon(os.path.join(os.path.dirname(__file__), "icon.svg"))

        self.action = QAction(icon, "Generate NVRMap / EnSym shapefile...", parent)
        self.action.triggered.connect(self.open_dialog)
        self.iface.addToolBarIcon(self.action)
        self.iface.addPluginToVectorMenu(self.MENU, self.action)

        self.settings_action = QAction("Settings...", parent)
        self.settings_action.triggered.connect(self.open_settings)
        self.iface.addPluginToVectorMenu(self.MENU, self.settings_action)

        self.iface.selectionChanged.connect(self._on_selection_changed)

    def unload(self):
        """Remove everything the plugin added to QGIS."""
        try:
            self.iface.selectionChanged.disconnect(self._on_selection_changed)
        except (TypeError, RuntimeError):
            pass
        self.iface.removePluginVectorMenu(self.MENU, self.action)
        self.iface.removePluginVectorMenu(self.MENU, self.settings_action)
        self.iface.removeToolBarIcon(self.action)
        if self.dialog is not None:
            self.dialog.close()
            self.dialog.deleteLater()
            self.dialog = None

    def open_dialog(self):
        """Show the main dialog."""
        from .dialog import NvrmapDialog

        if self.dialog is None:
            self.dialog = NvrmapDialog(self.iface, self.iface.mainWindow())
        self.dialog.refresh_layers()
        self.dialog.show()
        self.dialog.raise_()
        self.dialog.activateWindow()

    def open_settings(self):
        """Show the settings dialog."""
        from .settings_dialog import SettingsDialog

        dialog = SettingsDialog(self.iface.mainWindow())
        if exec_dialog(dialog) and self.dialog is not None:
            self.dialog.refresh_layers()

    def _on_selection_changed(self, *_):
        if self.dialog is not None and self.dialog.isVisible():
            self.dialog.refresh_selection()
