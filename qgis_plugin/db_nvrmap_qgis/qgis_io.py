"""PyQGIS glue: read the selection and turn results into layers or shapefiles."""

import os
from datetime import date, datetime

from qgis.core import (
    QgsCoordinateReferenceSystem,
    QgsCoordinateTransform,
    QgsFeature,
    QgsFields,
    QgsGeometry,
    QgsProject,
    QgsVectorFileWriter,
    QgsVectorLayer,
)

from .attributes import canonical_pfi
from .compat import enum_int, enums, geometry_from_wkb, make_field
from .models import InputPolygon
from .schemas import DEFAULT_CRS, SCHEMAS, field_names, parse_field_spec


def polygon_layers(project=None):
    """Return the polygon vector layers in a project."""
    project = project or QgsProject.instance()
    wanted = enum_int(enums()["polygon_geometry"])
    layers = []
    for layer in project.mapLayers().values():
        if enum_int(layer.type()) != enum_int(enums()["vector_layer"]):
            continue
        if enum_int(layer.geometryType()) != wanted:
            continue
        layers.append(layer)
    return layers


def _is_null(value):
    if value is None:
        return True
    is_null = getattr(value, "isNull", None)
    return bool(callable(is_null) and is_null())


def _polygon_parts(geometry):
    """Split a geometry into its single-part polygons."""
    wanted = enum_int(enums()["polygon_geometry"])
    return [
        part
        for part in geometry.asGeometryCollection()
        if enum_int(part.type()) == wanted
    ]


def _drop_z_m(geometry):
    """Drop Z and M values so the geometry matches the 2D shapefile schema."""
    for name in ("dropZValue", "dropMValue"):
        method = getattr(geometry, name, None)
        if method is None:
            continue
        try:
            method()
        except Exception:  # pragma: no cover - not fatal
            pass


def selected_polygons(layer, log=None):
    """Return the selected features as single-part polygons in EPSG:7899.

    Multi-part features are exploded so each part becomes its own site, which
    is what the CLI does with multi-polygon input shapefiles.
    """
    target = QgsCoordinateReferenceSystem(DEFAULT_CRS)
    source = layer.crs()
    transform = None
    if source.isValid() and source != target:
        transform = QgsCoordinateTransform(source, target, QgsProject.instance())

    def note(message):
        if log is not None:
            log(message)

    polygons = []
    # Feature id order keeps site numbering stable between runs.
    for feature in sorted(layer.selectedFeatures(), key=lambda item: item.id()):
        geometry = feature.geometry()
        if geometry is None or geometry.isNull() or geometry.isEmpty():
            note(f"Feature {feature.id()} has no geometry, skipped.")
            continue

        geometry = QgsGeometry(geometry)
        if transform is not None:
            if enum_int(geometry.transform(transform)) != 0:
                note(f"Feature {feature.id()} could not be reprojected, skipped.")
                continue
        if not geometry.isGeosValid():
            repaired = geometry.makeValid()
            if repaired is not None and not repaired.isNull():
                note(f"Feature {feature.id()} had invalid geometry, repaired.")
                geometry = repaired
        _drop_z_m(geometry)

        parts = _polygon_parts(geometry)
        if not parts:
            note(f"Feature {feature.id()} is not a polygon, skipped.")
            continue
        for index, part in enumerate(parts, start=1):
            label = f"feature {feature.id()}"
            if len(parts) > 1:
                label += f" part {index}"
            polygons.append(
                InputPolygon(
                    feature_id=feature.id(),
                    part=index,
                    wkb=bytes(part.asWkb()),
                    label=label,
                )
            )
    return polygons


def pfi_values(layer, field_name):
    """Return the PFI values of the selected features, as canonical strings."""
    index = layer.fields().indexFromName(field_name)
    if index < 0:
        raise ValueError(f"Field {field_name!r} was not found in {layer.name()}")

    values = []
    for feature in sorted(layer.selectedFeatures(), key=lambda item: item.id()):
        value = feature.attribute(index)
        if _is_null(value):
            raise ValueError(f"Feature {feature.id()} has no {field_name} value.")
        try:
            values.append(canonical_pfi(value))
        except ValueError as exc:
            raise ValueError(f"Feature {feature.id()}: {exc}") from None
    return values


def build_fields(output_format):
    """Build the :class:`QgsFields` for an output format."""
    fields = QgsFields()
    for name, spec in SCHEMAS[output_format].items():
        kind, length, precision = parse_field_spec(spec)
        fields.append(make_field(name, kind, length, precision))
    return fields


def polygon_geometry(wkb):
    """Turn WKB into a polygon geometry, or None if it is not usable."""
    if not wkb:
        return None
    geometry = geometry_from_wkb(bytes(wkb))
    if geometry is None or geometry.isNull() or geometry.isEmpty():
        return None
    if enum_int(geometry.type()) != enum_int(enums()["polygon_geometry"]):
        return None
    if geometry.area() <= 0:
        return None
    if not geometry.isMultipart():
        convert = getattr(geometry, "convertToMultiType", None)
        if convert is not None:
            convert()
    return geometry


def _attribute(value):
    """Convert a Python value into something QGIS can store in a field."""
    if isinstance(value, datetime):
        value = value.date()
    if isinstance(value, date):
        from qgis.PyQt.QtCore import QDate

        return QDate(value.year, value.month, value.day)
    return value


def _widened_fields(output_format, records):
    """Build the output fields, growing string fields to fit the data.

    The CLI writes with fiona, which lets OGR widen a string field when a value
    is longer than the schema width (``HH_PAI`` becomes ``str:13`` for a
    13 character project name, for example). The plugin does the same rather
    than truncating the value or refusing to write.

    Returns ``(fields, grown)`` where ``grown`` lists
    ``(name, schema_width, new_width)`` for every field that was widened.
    """
    fields = build_fields(output_format)
    widest = {}
    for record in records:
        for name, value in record.items():
            if isinstance(value, str):
                widest[name] = max(widest.get(name, 0), len(value))

    grown = []
    result = QgsFields()
    for field in fields:
        needed = widest.get(field.name(), 0)
        if field.length() and needed > field.length():
            result.append(make_field(field.name(), "str", needed))
            grown.append((field.name(), field.length(), needed))
        else:
            result.append(field)
    return result, grown


def write_shapefile(path, output_format, features, transform_context=None, log=None):
    """Write ``(record, wkb)`` pairs to a shapefile.

    Returns ``(written, skipped)``. Geometries that are not polygons (for
    example slivers from the database intersection) are skipped rather than
    aborting the whole run. ``log`` is called with a message for every warning.
    """
    features = list(features)
    fields, grown = _widened_fields(output_format, [record for record, _ in features])
    names = field_names(output_format)
    if log is not None:
        for name, old, new in grown:
            log(f"Field {name} widened from {old} to {new} characters to fit the data.")

    if transform_context is None:
        transform_context = QgsProject.instance().transformContext()

    options = QgsVectorFileWriter.SaveVectorOptions()
    options.driverName = "ESRI Shapefile"
    options.fileEncoding = "UTF-8"

    writer = QgsVectorFileWriter.create(
        path,
        fields,
        enums()["multipolygon"],
        QgsCoordinateReferenceSystem(DEFAULT_CRS),
        transform_context,
        options,
    )
    if writer is None:
        raise OSError(f"Could not create {path}")
    if enum_int(writer.hasError()) != enum_int(enums()["no_file_error"]):
        message = writer.errorMessage()
        del writer
        raise OSError(f"Failed to write {path}: {message}")

    written = 0
    skipped = 0
    errors = []
    try:
        for record, wkb in features:
            geometry = polygon_geometry(wkb)
            if geometry is None:
                skipped += 1
                continue
            feature = QgsFeature(fields)
            feature.setGeometry(geometry)
            feature.setAttributes([_attribute(record.get(name)) for name in names])
            if not writer.addFeature(feature):
                skipped += 1
                errors.append(writer.errorMessage() or "unknown error")
                continue
            written += 1
    finally:
        del writer  # flushes and closes the file

    if written == 0:
        detail = f" First error: {errors[0]}" if errors else ""
        raise ValueError(f"No polygon features could be written to {path}.{detail}")
    if errors and log is not None:
        log(f"{len(errors)} feature(s) could not be written: {errors[0]}")
    return written, skipped


def build_memory_layer(output_format, features, name="NVOR-Mate result", log=None):
    """Build an in-memory layer from ``(record, wkb)`` pairs.

    Returns ``(layer, written, skipped)``. This must run on the main thread,
    because the layer becomes part of the project. Non-polygon results are
    skipped, exactly like the shapefile writer.
    """
    features = list(features)
    fields, grown = _widened_fields(output_format, [record for record, _ in features])
    names = field_names(output_format)
    if log is not None:
        for field_name, old, new in grown:
            log(f"Field {field_name} widened from {old} to {new} characters to fit the data.")

    layer = QgsVectorLayer(f"MultiPolygon?crs={DEFAULT_CRS}", name, "memory")
    if not layer.isValid():
        raise OSError("Could not create a memory layer.")
    provider = layer.dataProvider()
    provider.addAttributes([fields.at(index) for index in range(fields.count())])
    layer.updateFields()

    built = []
    skipped = 0
    for record, wkb in features:
        geometry = polygon_geometry(wkb)
        if geometry is None:
            skipped += 1
            continue
        feature = QgsFeature(layer.fields())
        feature.setGeometry(geometry)
        feature.setAttributes([_attribute(record.get(field)) for field in names])
        built.append(feature)

    if not built:
        raise ValueError("No polygon features could be added to the memory layer.")
    if not provider.addFeatures(built):
        raise ValueError("QGIS could not add the features to the memory layer.")
    layer.updateExtents()
    return layer, len(built), skipped


def load_shapefile_layer(path, name=None):
    """Load a shapefile as a layer, raising ``OSError`` if it is not valid."""
    if name is None:
        name = os.path.splitext(os.path.basename(path))[0]
    layer = QgsVectorLayer(path, name, "ogr")
    if not layer.isValid():
        raise OSError(f"QGIS could not load {path}")
    return layer


def default_output_path(layer_name, output_format, output_dir):
    """Suggest an output file path for a layer and format."""
    safe = "".join(char if char.isalnum() or char in "-_" else "_" for char in layer_name)
    return os.path.join(output_dir or os.path.expanduser("~"), f"{safe}_{output_format}.shp")
