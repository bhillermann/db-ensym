"""Build small xlsx files without any third party library.

Used by the EVC reader tests so they run in QGIS's Python (which has no
openpyxl) as well as in a normal development environment.
"""

import zipfile
from xml.sax.saxutils import escape

MAIN_NS = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
DOC_REL_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
PKG_REL_NS = "http://schemas.openxmlformats.org/package/2006/relationships"


def column_letter(index):
    """0-based column index to spreadsheet letters (0 -> A, 25 -> Z, 26 -> AA)."""
    letters = ""
    index += 1
    while index:
        index, remainder = divmod(index - 1, 26)
        letters = chr(65 + remainder) + letters
    return letters


def _cell_xml(ref, value, shared_index, inline, omit_empty):
    if value is None and omit_empty:
        return ""
    if isinstance(value, str):
        if inline:
            return f'<c r="{ref}" t="inlineStr"><is><t>{escape(value)}</t></is></c>'
        return f'<c r="{ref}" t="s"><v>{shared_index[value]}</v></c>'
    if isinstance(value, bool):
        return f'<c r="{ref}" t="b"><v>{1 if value else 0}</v></c>'
    if value is None:
        return f'<c r="{ref}"/>'
    return f'<c r="{ref}"><v>{value}</v></c>'


def _sheet_xml(rows, shared_index, inline, omit_empty):
    row_xml = []
    for row_number, row in enumerate(rows, start=1):
        cells = []
        for column, value in enumerate(row):
            ref = f"{column_letter(column)}{row_number}"
            cells.append(_cell_xml(ref, value, shared_index, inline, omit_empty))
        row_xml.append(f'<row r="{row_number}">{"".join(cells)}</row>')
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        f'<worksheet xmlns="{MAIN_NS}"><sheetData>{"".join(row_xml)}</sheetData></worksheet>'
    )


def _shared_strings_xml(strings):
    items = "".join(f"<si><t>{escape(text)}</t></si>" for text in strings)
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        f'<sst xmlns="{MAIN_NS}" count="{len(strings)}">{items}</sst>'
    )


def write_workbook(
    path,
    header,
    rows,
    inline=False,
    omit_empty=False,
    title_rows=None,
    cover_rows=None,
):
    """Write a minimal but valid xlsx file.

    Args:
        path: file to write.
        header: the heading row.
        rows: remaining rows.
        inline: use inline strings instead of the shared string table.
        omit_empty: leave ``None`` cells out entirely (sparse rows).
        title_rows: rows to put above the heading row.
        cover_rows: if given, put the heading on a second worksheet and use
            these rows for the first worksheet.
    """
    all_rows = [list(row) for row in (title_rows or [])]
    all_rows += [list(header)] + [list(row) for row in rows]
    second_sheet_rows = [["ignore", "me"]]
    if cover_rows is None:
        first_sheet_rows, second_sheet_rows = all_rows, second_sheet_rows
        sheet_names = ("Benchmark", "Notes")
    else:
        first_sheet_rows, second_sheet_rows = [list(row) for row in cover_rows], all_rows
        sheet_names = ("Cover", "Benchmark")

    strings = []
    for row in first_sheet_rows + second_sheet_rows:
        for value in row:
            if isinstance(value, str) and value not in strings:
                strings.append(value)
    shared_index = {text: index for index, text in enumerate(strings)}

    content_types = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/sharedStrings.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml"/>'
        "</Types>"
    )
    workbook = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        f'<workbook xmlns="{MAIN_NS}" xmlns:r="{DOC_REL_NS}"><sheets>'
        f'<sheet name="{sheet_names[0]}" sheetId="1" r:id="rId1"/>'
        f'<sheet name="{sheet_names[1]}" sheetId="2" r:id="rId2"/>'
        "</sheets></workbook>"
    )
    workbook_rels = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        f'<Relationships xmlns="{PKG_REL_NS}">'
        f'<Relationship Id="rId1" Type="{DOC_REL_NS}/worksheet" Target="worksheets/sheet1.xml"/>'
        f'<Relationship Id="rId2" Type="{DOC_REL_NS}/worksheet" Target="worksheets/sheet2.xml"/>'
        f'<Relationship Id="rId3" Type="{DOC_REL_NS}/sharedStrings" Target="sharedStrings.xml"/>'
        "</Relationships>"
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        f'<Relationships xmlns="{PKG_REL_NS}">'
        f'<Relationship Id="rId1" Type="{DOC_REL_NS}/officeDocument" Target="xl/workbook.xml"/>'
        "</Relationships>"
    )
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("[Content_Types].xml", content_types)
        archive.writestr("_rels/.rels", root_rels)
        archive.writestr("xl/workbook.xml", workbook)
        archive.writestr("xl/_rels/workbook.xml.rels", workbook_rels)
        archive.writestr(
            "xl/worksheets/sheet1.xml",
            _sheet_xml(first_sheet_rows, shared_index, inline, omit_empty),
        )
        archive.writestr(
            "xl/worksheets/sheet2.xml",
            _sheet_xml(second_sheet_rows, shared_index, inline, omit_empty),
        )
        archive.writestr("xl/sharedStrings.xml", _shared_strings_xml(strings))
    return str(path)
