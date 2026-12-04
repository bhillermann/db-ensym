"""EVC benchmark spreadsheet lookup.

The CLI reads the benchmark workbook with pandas and looks up the BCS
(Bioregional Conservation Status) for a bioregion/EVC code. QGIS's Python has
no guarantee of pandas or openpyxl, so this module reads the workbook with
openpyxl when it happens to be installed and otherwise falls back to a small
built-in xlsx reader.

The lookup deliberately mirrors ``db_nvrmap.core.process_ensym_rows``:

* the ``BIOEVCCODE`` column is searched for the bioevc code as a substring,
* the BCS value is taken from the sixth column (index 5), positionally,
* the first matching row wins.
"""

import posixpath
import re
import zipfile
from xml.etree import ElementTree

BIOEVCCODE_COLUMN = "BIOEVCCODE"
BCS_COLUMN_INDEX = 5
DEFAULT_BCS = "LC"

_SHEET_PATH_RE = re.compile(r"^xl/worksheets/sheet\d+\.xml$")


def _local_name(tag):
    """Strip the XML namespace from a tag name."""
    return tag.rsplit("}", 1)[-1]


def _column_index(ref):
    """Turn a cell reference such as ``AB12`` into a 0-based column index."""
    letters = "".join(char for char in ref if char.isalpha()).upper()
    index = 0
    for char in letters:
        index = index * 26 + (ord(char) - 64)
    return max(index - 1, 0)


def _inline_string(element):
    """Read the text of a ``<si>`` or ``<is>`` element, skipping phonetic runs."""
    parts = []
    for child in element:
        tag = _local_name(child.tag)
        if tag == "t":
            parts.append(child.text or "")
        elif tag == "r":
            for sub in child:
                if _local_name(sub.tag) == "t":
                    parts.append(sub.text or "")
    return "".join(parts)


def _read_shared_strings(archive):
    """Read ``xl/sharedStrings.xml`` into a list of strings."""
    root = ElementTree.fromstring(archive.read("xl/sharedStrings.xml"))
    return [_inline_string(item) for item in root if _local_name(item.tag) == "si"]


def _first_sheet_path(archive):
    """Find the archive path of the first worksheet."""
    names = set(archive.namelist())
    try:
        workbook = ElementTree.fromstring(archive.read("xl/workbook.xml"))
        rels = ElementTree.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
    except KeyError:
        workbook = rels = None

    if workbook is not None and rels is not None:
        targets = {
            rel.get("Id"): rel.get("Target")
            for rel in rels
            if _local_name(rel.tag) == "Relationship"
        }
        for element in workbook.iter():
            if _local_name(element.tag) != "sheet":
                continue
            rel_id = None
            for key, value in element.attrib.items():
                if _local_name(key) == "id":
                    rel_id = value
            target = targets.get(rel_id)
            if target:
                if target.startswith("/"):
                    return target.lstrip("/")
                return posixpath.normpath(posixpath.join("xl", target))
            break

    for name in sorted(names):
        if _SHEET_PATH_RE.match(name):
            return name
    raise ValueError("No worksheet found in the workbook")


def _cell_value(cell, shared_strings):
    """Return the value of a ``<c>`` cell element."""
    cell_type = cell.get("t")
    value_element = None
    inline_element = None
    for child in cell:
        tag = _local_name(child.tag)
        if tag == "v":
            value_element = child
        elif tag == "is":
            inline_element = child

    if cell_type == "inlineStr":
        return _inline_string(inline_element) if inline_element is not None else None

    text = value_element.text if value_element is not None else None
    if text is None:
        return None

    if cell_type == "s":
        try:
            index = int(text.strip())
        except ValueError:
            return None
        if 0 <= index < len(shared_strings):
            return shared_strings[index]
        return None
    if cell_type == "b":
        return text.strip() == "1"
    if cell_type in ("str", "e", "d"):
        return text

    text = text.strip()
    try:
        number = float(text)
    except ValueError:
        return text
    return int(number) if number.is_integer() else number


def _parse_sheet(xml_bytes, shared_strings):
    """Parse worksheet XML into ``(header, rows)`` of positional values."""
    root = ElementTree.fromstring(xml_bytes)
    rows = []
    width = 0
    for row_element in root.iter():
        if _local_name(row_element.tag) != "row":
            continue
        values = []
        column = -1
        for cell in row_element:
            if _local_name(cell.tag) != "c":
                continue
            ref = cell.get("r")
            column = _column_index(ref) if ref else column + 1
            while len(values) <= column:
                values.append(None)
            values[column] = _cell_value(cell, shared_strings)
        width = max(width, len(values))
        rows.append(values)

    if not rows:
        raise ValueError("The EVC benchmark workbook has no rows")

    for row in rows:
        if len(row) < width:
            row.extend([None] * (width - len(row)))

    header = ["" if value is None else str(value) for value in rows[0]]
    return header, rows[1:]


def _read_xlsx_minimal(path):
    """Read the first worksheet of an xlsx file using only the stdlib."""
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        shared = (
            _read_shared_strings(archive) if "xl/sharedStrings.xml" in names else []
        )
        sheet_path = _first_sheet_path(archive)
        xml_bytes = archive.read(sheet_path)
    return _parse_sheet(xml_bytes, shared)


def _read_with_openpyxl(path):
    """Read the first worksheet of an xlsx file using openpyxl."""
    import openpyxl

    workbook = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        worksheet = workbook.worksheets[0]
        rows = [list(row) for row in worksheet.iter_rows(values_only=True)]
    finally:
        workbook.close()

    if not rows:
        raise ValueError("The EVC benchmark workbook has no rows")
    width = max(len(row) for row in rows)
    rows = [row + [None] * (width - len(row)) for row in rows]
    header = ["" if value is None else str(value) for value in rows[0]]
    return header, rows[1:]


def read_sheet(path):
    """Read the first worksheet of an xlsx file into ``(header, rows)``."""
    try:
        import openpyxl  # noqa: F401
    except ImportError:
        return _read_xlsx_minimal(path)
    try:
        return _read_with_openpyxl(path)
    except Exception as exc:  # noqa: BLE001 - retry with the built-in reader
        try:
            return _read_xlsx_minimal(path)
        except Exception as fallback_exc:
            raise ValueError(
                f"Could not read the EVC benchmark workbook {path}: {exc} "
                f"(built-in reader: {fallback_exc})"
            ) from exc


class EvcBenchmark:
    """BCS lookup backed by the EVC benchmark workbook."""

    def __init__(self, header, rows):
        if len(header) <= BCS_COLUMN_INDEX:
            raise ValueError(
                "Unexpected EVC benchmark layout: expected at least "
                f"{BCS_COLUMN_INDEX + 1} columns, found {len(header)}"
            )
        names = [name.strip() for name in header]
        if BIOEVCCODE_COLUMN in names:
            self._code_index = names.index(BIOEVCCODE_COLUMN)
        else:
            lowered = [name.lower() for name in names]
            if BIOEVCCODE_COLUMN.lower() not in lowered:
                raise ValueError(
                    f"Column {BIOEVCCODE_COLUMN} not found in the EVC benchmark "
                    f"workbook (found: {', '.join(names)})"
                )
            self._code_index = lowered.index(BIOEVCCODE_COLUMN.lower())
        self._rows = rows

    @classmethod
    def from_xlsx(cls, path):
        """Load the benchmark workbook at ``path``."""
        header, rows = read_sheet(path)
        return cls(header, rows)

    def bcs(self, bioevc):
        """Return the BCS value for a bioregion/EVC code."""
        from .attributes import normalise_bcs

        if not bioevc:
            return DEFAULT_BCS
        for row in self._rows:
            code = row[self._code_index] if self._code_index < len(row) else None
            if isinstance(code, str) and bioevc in code:
                value = row[BCS_COLUMN_INDEX] if BCS_COLUMN_INDEX < len(row) else None
                return normalise_bcs(value)
        return DEFAULT_BCS
