import json
from pathlib import Path

from data_engineering.audit.metrics import file_sha256
from data_engineering.common.paths import AUDIT_MISSING, AUDIT_SUMMARY, SOURCE_XLSX

# Figures locked from reports/audit/audit_summary.json after the checksum
# and the sheet arithmetic were checked against that file.
EXPECTED = {
    "total_rows": 1067371,
    "total_columns": 8,
    "sheet_counts": {"Year 2009-2010": 525461, "Year 2010-2011": 541910},
    "exact_duplicate_candidates": 34335,
    "negative_quantities": 22950,
    "zero_quantities": 0,
    "negative_prices": 5,
    "zero_prices": 6202,
    "cancelled_invoice_lines": 19494,
    "unique_invoices": 53628,
    "unique_products": 5305,
    "unique_customers": 5942,
    "unique_countries": 43,
    "first_transaction": "2009-12-01 07:45:00",
    "last_transaction": "2011-12-09 12:50:00",
    "source_sha256": "bcbe73b35f5b7babf197fb0cb983a11f5d9ff929078d4aa53d171b1f2df2e980",
    "columns": [
        "Invoice",
        "StockCode",
        "Description",
        "Quantity",
        "InvoiceDate",
        "Price",
        "Customer ID",
        "Country",
    ],
    "description_missing": 4382,
    "customer_id_missing": 243007,
}


def test_published_audit_matches_locked_figures():
    report = json.loads(AUDIT_SUMMARY.read_text(encoding="utf-8"))
    assert report["total_rows"] == EXPECTED["total_rows"]
    assert report["total_columns"] == EXPECTED["total_columns"]
    assert report["sheet_counts"] == EXPECTED["sheet_counts"]
    assert sum(report["sheet_counts"].values()) == report["total_rows"]
    assert report["columns"] == EXPECTED["columns"]
    assert report["exact_duplicate_candidates"] == EXPECTED["exact_duplicate_candidates"]
    assert report["negative_quantities"] == EXPECTED["negative_quantities"]
    assert report["zero_quantities"] == EXPECTED["zero_quantities"]
    assert report["negative_prices"] == EXPECTED["negative_prices"]
    assert report["zero_prices"] == EXPECTED["zero_prices"]
    assert report["cancelled_invoice_lines"] == EXPECTED["cancelled_invoice_lines"]
    assert report["invalid_or_missing_quantities"] == 0
    assert report["invalid_or_missing_prices"] == 0
    assert report["invalid_or_missing_dates"] == 0
    assert report["unique_invoices"] == EXPECTED["unique_invoices"]
    assert report["unique_products"] == EXPECTED["unique_products"]
    assert report["unique_customers"] == EXPECTED["unique_customers"]
    assert report["unique_countries"] == EXPECTED["unique_countries"]
    assert report["first_transaction"] == EXPECTED["first_transaction"]
    assert report["last_transaction"] == EXPECTED["last_transaction"]
    assert report["source_sha256"] == EXPECTED["source_sha256"]
    missing = report["missing_values"]
    assert missing["Description"]["missing_count"] == EXPECTED["description_missing"]
    assert missing["Customer ID"]["missing_count"] == EXPECTED["customer_id_missing"]
    for column, info in missing.items():
        recomputed = round(info["missing_count"] / report["total_rows"] * 100, 2)
        assert info["missing_percent"] == recomputed, column


def test_source_workbook_checksum_matches_the_audit():
    assert SOURCE_XLSX.is_file()
    assert file_sha256(SOURCE_XLSX) == EXPECTED["source_sha256"]


def test_missing_values_csv_matches_the_summary():
    report = json.loads(AUDIT_SUMMARY.read_text(encoding="utf-8"))
    lines = AUDIT_MISSING.read_text(encoding="utf-8").strip().splitlines()
    assert lines[0] == "column,missing_count,missing_percent"
    parsed = {}
    for line in lines[1:]:
        column, count, percent = line.split(",")
        parsed[column] = (int(count), float(percent))
    for column, info in report["missing_values"].items():
        assert parsed[column] == (info["missing_count"], info["missing_percent"])
    assert Path(AUDIT_MISSING).is_file()
