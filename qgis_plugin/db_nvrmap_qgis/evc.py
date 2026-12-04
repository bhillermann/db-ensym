"""EVC benchmark spreadsheet lookup.

The CLI reads the benchmark workbook with pandas and looks up the BCS
(Bioregional Conservation Status) for a bioregion/EVC code. QGIS's Python has
no guarantee of pandas or openpyxl, so this module reads the workbook with
openpyxl when it happens to be installed and otherwise falls back to a small
built-in xlsx reader.

The lookup deliberately mirrors ``db_nvrmap.core.process_ensym_rows``:

* the ``BIOEVCCODE`` column is searched for the bioevc code as a substring,
* the BCS value comes from the ``BCS``/``BCS1``/``BCS2`` (or similar) column
  when the workbook has one, falling back to the sixth column (index 5) that
  the CLI uses,
* the first matching row wins.

The header row does not have to be the first row, and the first worksheet is
not assumed to hold the data: the reader picks the first sheet and row that
contain a ``BIOEVCCODE`` heading. This tolerates workbooks with a cover sheet
or title rows above the table.
"""

import posixpath
import re
import zipfile
from xml.etree import ElementTree

BIOEVCCODE_COLUMN = "BIOEVCCODE"
#: Alternate headings for the same column, compared after normalising.
CODE_HEADINGS = (BIOEVCCODE_COLUMN, "BIOEVC")
BCS_COLUMN_INDEX = 5
DEFAULT_BCS = "LC"

#: How far into a sheet to look for the header row.
HEADER_SEARCH_ROWS = 20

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


def _sheet_paths(archive):
    """Return the archive paths of the worksheets, in workbook order."""
    names = set(archive.namelist())
    paths = []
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
            if not target:
                continue
            if target.startswith("/"):
                paths.append(target.lstrip("/"))
            else:
                paths.append(posixpath.normpath(posixpath.join("xl", target)))

    if not paths:
        paths = sorted(name for name in names if _SHEET_PATH_RE.match(name))
    if not paths:
        raise ValueError("No worksheet found in the workbook")
    return paths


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


def _normalise_heading(value):
    """Ignore case, spaces and underscores when matching a heading."""
    return re.sub(r"[\s_]+", "", str(value)).upper()


def _code_index(header):
    """Return the index of the BIOEVCCODE column, or None."""
    headings = [_normalise_heading(name) for name in header]
    for wanted in CODE_HEADINGS:
        if wanted in headings:
            return headings.index(wanted)
    return None


def _has_bioevccode(header):
    """Whether a header row contains a bioevc code heading."""
    return _code_index(header) is not None


def _header_index(rows):
    """Find the header row, skipping cover text or title rows if there are any."""
    for index, row in enumerate(rows[:HEADER_SEARCH_ROWS]):
        if _has_bioevccode(row):
            return index
    return 0


def _split_header(rows):
    """Pad rows and split them into ``(header, data rows)``."""
    if not rows:
        return [], []
    width = max(len(row) for row in rows)
    padded = [list(row) + [None] * (width - len(row)) for row in rows]
    index = _header_index(padded)
    header = ["" if value is None else str(value) for value in padded[index]]
    return header, padded[index + 1 :]


def _parse_sheet(xml_bytes, shared_strings):
    """Parse worksheet XML into ``(header, rows)`` of positional values."""
    root = ElementTree.fromstring(xml_bytes)
    rows = []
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
        rows.append(values)

    return _split_header(rows)


def _read_xlsx_minimal(path):
    """Read the data worksheet of an xlsx file using only the stdlib."""
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        shared = (
            _read_shared_strings(archive) if "xl/sharedStrings.xml" in names else []
        )
        fallback = None
        for sheet_path in _sheet_paths(archive):
            header, rows = _parse_sheet(archive.read(sheet_path), shared)
            if _has_bioevccode(header):
                return header, rows
            if fallback is None and header:
                fallback = (header, rows)
    if fallback is not None:
        return fallback
    raise ValueError("The EVC benchmark workbook has no rows")


def _read_with_openpyxl(path):
    """Read the data worksheet of an xlsx file using openpyxl."""
    import openpyxl

    workbook = openpyxl.load_workbook(path, read_only=True, data_only=True)
    fallback = None
    try:
        for worksheet in workbook.worksheets:
            rows = [list(row) for row in worksheet.iter_rows(values_only=True)]
            header, data = _split_header(rows)
            if _has_bioevccode(header):
                return header, data
            if fallback is None and header:
                fallback = (header, data)
    finally:
        workbook.close()

    if fallback is not None:
        return fallback
    raise ValueError("The EVC benchmark workbook has no rows")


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


def _find_bcs_column(names):
    """Return the index of the BCS column indicated by the headers, if any.

    The workbook in use has ``BCS1`` (the short code the CLI reads) and
    ``BCS2`` (the full description), so BCS1 wins over BCS2. Workbooks with
    only a handful of columns can name it plainly ``BCS`` or ``STATUS``.
    """
    lowered = [_normalise_heading(name).lower() for name in names]
    for wanted in ("bcs", "bcs1"):
        if wanted in lowered:
            return lowered.index(wanted)
    for index, name in enumerate(lowered):
        if "bcs" in name:
            return index
    for index, name in enumerate(lowered):
        if "conservation" in name and "status" in name:
            return index
    for index, name in enumerate(lowered):
        if "status" in name:
            return index
    return None


class EvcBenchmark:
    """BCS lookup backed by the EVC benchmark workbook."""

    def __init__(self, header, rows):
        names = [str(name).strip() for name in header]
        code_index = _code_index(header)
        if code_index is None:
            raise ValueError(
                f"Column {BIOEVCCODE_COLUMN} (or BIOEVC) not found in the EVC "
                f"benchmark workbook (found: {', '.join(names) or 'no columns'})"
            )
        self._code_index = code_index

        bcs_index = _find_bcs_column(names)
        if bcs_index is None:
            # Keep the CLI's positional fallback, but only when the sheet is
            # wide enough to have a sixth column.
            bcs_index = BCS_COLUMN_INDEX if len(names) > BCS_COLUMN_INDEX else None
        if bcs_index is None:
            raise ValueError(
                "Could not find a BCS column in the EVC benchmark workbook "
                f"(found: {', '.join(names)}). Name it BCS, BCS1 or "
                "Conservation Status, or add the sixth column the CLI expects."
            )
        self._bcs_index = bcs_index
        self._rows = rows

    @classmethod
    def from_xlsx(cls, path):
        """Load the benchmark workbook at ``path``."""
        header, rows = read_sheet(path)
        try:
            return cls(header, rows)
        except ValueError as exc:
            raise ValueError(f"{exc} (workbook: {path})") from None

    def bcs(self, bioevc):
        """Return the BCS value for a bioregion/EVC code."""
        from .attributes import normalise_bcs

        if not bioevc:
            return DEFAULT_BCS
        for row in self._rows:
            code = row[self._code_index] if self._code_index < len(row) else None
            if isinstance(code, str) and bioevc in code:
                value = row[self._bcs_index] if self._bcs_index < len(row) else None
                return normalise_bcs(value)
        return DEFAULT_BCS
