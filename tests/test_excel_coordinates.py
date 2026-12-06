from datetime import datetime
from pathlib import Path

import pandas as pd
from openpyxl import Workbook

from data_engineering.audit.metrics import read_sheets
from data_engineering.bronze.prepare import prepare_sheet, write_staging_parquet
from data_engineering.common.identity import source_row_id

HEADER = [
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "Customer ID",
    "Country",
]


def test_prepared_coordinates_follow_the_workbook_rows(tmp_path: Path):
    path = tmp_path / "tiny.xlsx"
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "Year 2010-2011"
    sheet.append(HEADER)
    sheet.append(["A1", "P1", "Mug", 2, datetime(2010, 12, 1, 8, 0), 1.5, "15", "France"])
    sheet.append(["A2", "P2", "Cup", 1, datetime(2010, 12, 1, 8, 5), 2.0, None, "France"])
    workbook.save(path)

    sheets = read_sheets(path)
    assert [name for name, _ in sheets] == ["Year 2010-2011"]
    prepared = prepare_sheet(sheets[0][1], path.name, "Year 2010-2011")
    assert prepared.loc[0, "_source_row_number"] == 1
    assert prepared.loc[0, "_excel_row_number"] == 2
    assert prepared.loc[1, "_excel_row_number"] == 3
    assert prepared.loc[0, "_source_row_id"] == source_row_id(
        "tiny.xlsx", "Year 2010-2011", 1
    )
    assert prepared.loc[0, "Invoice"] == "A1"
    assert prepared.loc[1, "Customer ID"] is None or str(prepared.loc[1, "Customer ID"]) in {
        "<NA>",
        "None",
        "nan",
    }


def test_numeric_description_is_landed_as_text(tmp_path: Path):
    frame = pd.DataFrame(
        [
            {
                "Invoice": "A1",
                "StockCode": "P1",
                "Description": 12345,
                "Quantity": 1,
                "InvoiceDate": datetime(2010, 12, 1, 8, 0),
                "Price": 1.5,
                "Customer ID": None,
                "Country": "France",
            }
        ]
    )
    prepared = prepare_sheet(frame, "tiny.xlsx", "Year 2010-2011")
    parquet_path = tmp_path / "stage.parquet"
    assert write_staging_parquet(prepared, parquet_path) == 1
    loaded = pd.read_parquet(parquet_path)
    assert loaded.loc[0, "Description"] == "12345"
    assert int(loaded.loc[0, "_source_row_number"]) == 1
