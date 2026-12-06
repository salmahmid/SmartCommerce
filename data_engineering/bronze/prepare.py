from pathlib import Path

import pandas as pd

from data_engineering.audit.metrics import read_sheets
from data_engineering.common.identity import excel_row_number, source_file_name, source_row_id
from data_engineering.common.schema import BUSINESS_COLUMNS

TEXT_COLUMNS = ["Invoice", "StockCode", "Description", "Customer ID", "Country"]


def _as_text(series: pd.Series) -> pd.Series:
    """Parquet rejects a text column that mixes str and int.

    The audit reader leaves Description as object. The full landing failed
    with ``ArrowTypeError: Expected bytes, got a 'int' object`` on that
    column. Bronze stores the pandas string form and keeps nulls.
    """
    return series.astype("string")


def prepare_sheet(frame: pd.DataFrame, source_file: str, source_sheet: str) -> pd.DataFrame:
    """Attach a stable source coordinate to each data row, in file order."""
    missing = [column for column in BUSINESS_COLUMNS if column not in frame.columns]
    if missing:
        raise ValueError(f"Missing source columns: {missing}")
    prepared = frame.loc[:, BUSINESS_COLUMNS].copy().reset_index(drop=True)
    for column in TEXT_COLUMNS:
        prepared[column] = _as_text(prepared[column])
    row_numbers = range(1, len(prepared) + 1)
    file_name = source_file_name(source_file)
    prepared["_source_file"] = file_name
    prepared["_source_sheet"] = source_sheet
    prepared["_source_row_number"] = list(row_numbers)
    prepared["_excel_row_number"] = [excel_row_number(number) for number in row_numbers]
    prepared["_source_row_id"] = [
        source_row_id(file_name, source_sheet, number) for number in row_numbers
    ]
    return prepared


def workbook_to_frame(path: Path) -> pd.DataFrame:
    sheets = read_sheets(path)
    prepared = [prepare_sheet(frame, path.name, name) for name, frame in sheets]
    if not prepared:
        raise ValueError(f"Workbook has no sheets: {path}")
    return pd.concat(prepared, ignore_index=True)


def write_staging_parquet(frame: pd.DataFrame, parquet_path: Path) -> int:
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(parquet_path, index=False)
    return len(frame)
