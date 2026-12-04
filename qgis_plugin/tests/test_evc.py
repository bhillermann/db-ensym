"""Tests for the EVC benchmark workbook reader and BCS lookup."""

import pytest
from conftest import EVC_HEADER, EVC_ROWS
from db_nvrmap_qgis.evc import EvcBenchmark, _read_xlsx_minimal, read_sheet
from xlsx_helper import write_workbook


@pytest.fixture
def workbook(tmp_path):
    return write_workbook(tmp_path / "benchmark.xlsx", EVC_HEADER, EVC_ROWS)


def test_minimal_reader_returns_header_and_rows(workbook):
    header, rows = _read_xlsx_minimal(workbook)
    assert header == EVC_HEADER
    assert len(rows) == len(EVC_ROWS)
    assert rows[0][2] == "GipP0011"
    assert rows[0][5] == "Endangered"
    assert rows[0][0] == 11  # numbers come back as numbers


def test_minimal_reader_matches_openpyxl(workbook):
    openpyxl = pytest.importorskip("openpyxl")
    assert openpyxl  # keep the import used
    minimal_header, minimal_rows = _read_xlsx_minimal(workbook)
    other_header, other_rows = read_sheet(workbook)
    assert minimal_header == other_header
    assert minimal_rows == other_rows


def test_reads_inline_strings_and_sparse_cells(tmp_path):
    rows = [list(row) for row in EVC_ROWS]
    rows[0][6] = None  # trailing NOTES cell left out of the XML
    rows[1][3] = None  # a cell missing from the middle of the row
    path = write_workbook(
        tmp_path / "inline.xlsx", EVC_HEADER, rows, inline=True, omit_empty=True
    )
    header, parsed = _read_xlsx_minimal(path)
    assert header == EVC_HEADER
    assert parsed[0][2] == "GipP0011"
    assert parsed[0][6] is None
    assert parsed[1][3] is None
    assert parsed[1][4] == "EVC 11"  # positions after a gap stay correct
    assert len(parsed[0]) == len(EVC_HEADER)


def test_ignores_the_second_worksheet(tmp_path):
    path = write_workbook(tmp_path / "two_sheets.xlsx", EVC_HEADER, EVC_ROWS)
    header, _ = _read_xlsx_minimal(path)
    assert header[0] == "EVC"


def test_skips_a_cover_sheet(tmp_path):
    path = write_workbook(
        tmp_path / "cover.xlsx",
        EVC_HEADER,
        EVC_ROWS,
        cover_rows=[["EVC benchmark"], ["external use"]],
    )
    header, rows = _read_xlsx_minimal(path)
    assert header == EVC_HEADER
    assert len(rows) == len(EVC_ROWS)


def test_finds_a_header_below_title_rows(tmp_path):
    path = write_workbook(
        tmp_path / "titles.xlsx",
        EVC_HEADER,
        EVC_ROWS,
        title_rows=[["EVC benchmark data"], ["Department of ..."]],
    )
    header, rows = _read_xlsx_minimal(path)
    assert header == EVC_HEADER
    assert len(rows) == len(EVC_ROWS)


def test_bcs_lookup(workbook):
    benchmark = EvcBenchmark.from_xlsx(workbook)
    assert benchmark.bcs("GipP0011") == "E"
    assert benchmark.bcs("VVP_0011") == "V"
    assert benchmark.bcs("VVP_0022") == "LC"
    assert benchmark.bcs("GipP0022") == "LC"  # TBC falls back to LC
    assert benchmark.bcs("NOPE9999") == "LC"  # unknown code
    assert benchmark.bcs("") == "LC"


def test_bcs_lookup_uses_the_first_matching_row(tmp_path):
    header = ["BIOEVCCODE", "A", "B", "C", "D", "BCS"]
    rows = [
        ["GipP0011", "", "", "", "", "Endangered"],
        ["GipP0011x", "", "", "", "", "Vulnerable"],
    ]
    benchmark = EvcBenchmark.from_xlsx(
        write_workbook(tmp_path / "dupes.xlsx", header, rows)
    )
    assert benchmark.bcs("GipP0011") == "E"


def test_bcs_lookup_ignores_non_string_codes(tmp_path):
    header = ["BIOEVCCODE", "A", "B", "C", "D", "BCS"]
    rows = [
        [11, "", "", "", "", "Endangered"],
        ["GipP0011", "", "", "", "", "Vulnerable"],
    ]
    benchmark = EvcBenchmark.from_xlsx(
        write_workbook(tmp_path / "numeric.xlsx", header, rows)
    )
    assert benchmark.bcs("GipP0011") == "V"


def test_bcs_column_is_read_positionally(tmp_path):
    """The CLI reads the sixth column, whatever it is called."""
    header = ["BIOEVCCODE", "A", "B", "C", "D", "STATUS"]
    rows = [["GipP0011", "", "", "", "", "Critically Endangered"]]
    benchmark = EvcBenchmark.from_xlsx(
        write_workbook(tmp_path / "positional.xlsx", header, rows)
    )
    assert benchmark.bcs("GipP0011") == "C"


def test_missing_biogevccode_column(tmp_path):
    path = write_workbook(tmp_path / "wrong.xlsx", ["A", "B", "C", "D", "E", "F"], [])
    with pytest.raises(ValueError, match="BIOEVCCODE"):
        EvcBenchmark.from_xlsx(path)


def test_bcs_column_found_by_name_in_a_narrow_workbook(tmp_path):
    """A four column workbook is fine when the BCS column says so."""
    header = ["BIOEVCCODE", "BIOREGION", "EVCNAME", "BCS"]
    rows = [["GipP0011", "Gippsland Plain", "EVC 11", "Endangered"]]
    benchmark = EvcBenchmark.from_xlsx(
        write_workbook(tmp_path / "narrow.xlsx", header, rows)
    )
    assert benchmark.bcs("GipP0011") == "E"


def test_bcs1_is_preferred_over_bcs2(tmp_path):
    """The real workbook has both a short code and a description."""
    header = ["BIOEVCCODE", "A", "B", "C", "D", "BCS1", "BCS2"]
    rows = [["GipP0011", "", "", "", "", "En", "Endangered"]]
    benchmark = EvcBenchmark.from_xlsx(
        write_workbook(tmp_path / "bcs1.xlsx", header, rows)
    )
    assert benchmark.bcs("GipP0011") == "E"


def test_no_bcs_column_in_a_narrow_workbook(tmp_path):
    path = write_workbook(
        tmp_path / "narrow.xlsx", ["BIOEVCCODE", "EVC", "EVCNAME"], []
    )
    with pytest.raises(ValueError, match="Could not find a BCS column"):
        EvcBenchmark.from_xlsx(path)


def test_bioevc_heading_is_accepted(tmp_path):
    """Some extracts call the same column BIOEVC instead of BIOEVCCODE."""
    header = ["BIOEVC", "BIOREGION", "EVCNAME", "BCS"]
    rows = [["GipP0011", "Gippsland Plain", "EVC 11", "Endangered"]]
    benchmark = EvcBenchmark.from_xlsx(
        write_workbook(tmp_path / "bioevc.xlsx", header, rows)
    )
    assert benchmark.bcs("GipP0011") == "E"


def test_biogevccode_column_name_is_case_insensitive(tmp_path):
    header = ["evc", "code", "bioevccode", "region", "name", "bcs"]
    rows = [["11", "0011", "GipP0011", "Gippsland Plain", "EVC 11", "Endangered"]]
    benchmark = EvcBenchmark.from_xlsx(
        write_workbook(tmp_path / "case.xlsx", header, rows)
    )
    assert benchmark.bcs("GipP0011") == "E"
