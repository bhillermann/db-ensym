"""The names the sample database uses.

The plugin's built-in defaults are the real VicMap Vegetation Link names. The
test database keeps its small tables in ``public`` with short column names, so
tests that exercise the sample data pass these names explicitly instead of
relying on the plugin defaults.
"""

from db_nvrmap_qgis.models import TableNames

FIXTURE_TABLES = TableNames(
    parcel_view="parcel_view",
    nv1750_evc="nv1750_evc",
    bioregions="bioregions",
    parcel_property="parcel_property",
    parcel_detail="parcel_detail",
    property_detail="property_detail",
)

FIXTURE_COLUMNS = {
    "parcel_view.pfi": "pfi",
    "parcel_view.geom": "geom",
    "nv1750_evc.evc": "evc",
    "nv1750_evc.geom": "geom",
    "bioregions.bioregcode": "bioregcode",
    "bioregions.geom": "geom",
    "parcel_property.pr_pfi": "pr_pfi",
    "parcel_property.parcel_pfi": "parcel_pfi",
    "parcel_detail.pfi": "pfi",
    "parcel_detail.view_pfi": "view_pfi",
    "property_detail.pfi": "pfi",
    "property_detail.view_pfi": "view_pfi",
}
