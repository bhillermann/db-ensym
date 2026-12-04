"""NVOR-Mate QGIS plugin.

Kept import-light on purpose: QGIS calls ``classFactory`` and everything else
is imported lazily so the pure Python modules can be tested without QGIS.
"""


def classFactory(iface):  # noqa: N802 - name required by QGIS
    """Return the plugin instance for the running QGIS."""
    from .plugin import DbNvrmapPlugin

    return DbNvrmapPlugin(iface)
