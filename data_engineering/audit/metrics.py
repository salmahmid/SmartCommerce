import hashlib
import json
from pathlib import Path

import pandas as pd

from data_engineering.common.schema import BUSINESS_COLUMNS

STRING_COLUMNS = {
    "Invoice": "string",
    "StockCode": "string",
    "Customer ID": "string",
}


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_sheets(path: Path) -> list[tuple[str, pd.DataFrame]]:
    frames: list[tuple[str, pd.DataFrame]] = []
    with pd.ExcelFile(path, engine="openpyxl") as workbook:
        for sheet in workbook.sheet_names:
            part = pd.read_excel(workbook, sheet_name=sheet, dtype=STRING_COLUMNS)
            frames.append((sheet, part))
    return frames


def concat_sheets(sheets: list[tuple[str, pd.DataFrame]]) -> tuple[pd.DataFrame, dict]:
    counts = {name: len(frame) for name, frame in sheets}
    combined = pd.concat([frame for _, frame in sheets], ignore_index=True)
    return combined, counts


def load_workbook(path: Path) -> tuple[pd.DataFrame, dict]:
    return concat_sheets(read_sheets(path))


def compute_report(df: pd.DataFrame, sheet_counts: dict, checksum: str) -> dict:
    missing = pd.DataFrame(
        {
            "missing_count": df.isna().sum(),
            "missing_percent": (df.isna().mean() * 100).round(2),
        }
    )
    quantity = pd.to_numeric(df["Quantity"], errors="coerce")
    price = pd.to_numeric(df["Price"], errors="coerce")
    dates = pd.to_datetime(df["InvoiceDate"], errors="coerce")
    cancelled = df["Invoice"].str.upper().str.startswith("C", na=False)
    return {
        "dataset": "Online Retail II",
        "source_sha256": checksum,
        "sheet_counts": sheet_counts,
        "total_rows": len(df),
        "total_columns": len(df.columns),
        "columns": df.columns.tolist(),
        "data_types": {col: str(dtype) for col, dtype in df.dtypes.items()},
        "missing_values": missing.to_dict(orient="index"),
        "exact_duplicate_candidates": int(df.duplicated().sum()),
        "negative_quantities": int((quantity < 0).sum()),
        "zero_quantities": int((quantity == 0).sum()),
        "negative_prices": int((price < 0).sum()),
        "zero_prices": int((price == 0).sum()),
        "invalid_or_missing_quantities": int(quantity.isna().sum()),
        "invalid_or_missing_prices": int(price.isna().sum()),
        "cancelled_invoice_lines": int(cancelled.sum()),
        "invalid_or_missing_dates": int(dates.isna().sum()),
        "first_transaction": str(dates.min()),
        "last_transaction": str(dates.max()),
        "unique_invoices": int(df["Invoice"].nunique()),
        "unique_products": int(df["StockCode"].nunique()),
        "unique_customers": int(df["Customer ID"].nunique()),
        "unique_countries": int(df["Country"].nunique()),
    }


def anomaly_profile(df: pd.DataFrame) -> dict:
    """Cross-tabs that the first audit summary does not contain.

    Counts use the same Invoice and numeric parsing as ``compute_report``.
    """
    cancelled = df["Invoice"].str.upper().str.startswith("C", na=False)
    quantity = pd.to_numeric(df["Quantity"], errors="coerce")
    price = pd.to_numeric(df["Price"], errors="coerce")
    duplicate_group = df.duplicated(keep=False)
    return {
        "cancelled_and_negative_quantity": int((cancelled & (quantity < 0)).sum()),
        "cancelled_and_non_negative_quantity": int(
            (cancelled & (quantity >= 0)).sum()
        ),
        "negative_quantity_without_cancellation_marker": int(
            (~cancelled & (quantity < 0)).sum()
        ),
        "zero_price_and_cancellation_marker": int((cancelled & (price == 0)).sum()),
        "negative_price_and_cancellation_marker": int(
            (cancelled & (price < 0)).sum()
        ),
        "rows_in_exact_duplicate_groups": int(duplicate_group.sum()),
        "business_columns": BUSINESS_COLUMNS,
    }


def write_report(report: dict, missing_frame: pd.DataFrame, output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    with (output_dir / "audit_summary.json").open("w", encoding="utf-8") as handle:
        json.dump(report, handle, indent=4, ensure_ascii=False)
    missing_frame.to_csv(output_dir / "missing_values.csv", index_label="column")


def missing_frame(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "missing_count": df.isna().sum(),
            "missing_percent": (df.isna().mean() * 100).round(2),
        }
    )
