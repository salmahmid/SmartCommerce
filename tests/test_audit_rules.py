from datetime import datetime

import pandas as pd

from data_engineering.audit.metrics import anomaly_profile, compute_report


def _frame() -> pd.DataFrame:
    stamp = datetime(2010, 1, 1, 8, 0, 0)
    return pd.DataFrame(
        {
            "Invoice": ["C1", "C1", "2", "3", "4"],
            "StockCode": ["S", "S", "S", "S", "T"],
            "Description": ["Mug", "Mug", "Mug", None, "Cup"],
            "Quantity": [-1, -1, -5, 1, 0],
            "InvoiceDate": [stamp, stamp, stamp, stamp, stamp],
            "Price": [1.0, 1.0, 0.0, -1.0, 2.0],
            "Customer ID": ["10", "10", pd.NA, "10", "11"],
            "Country": ["United Kingdom"] * 5,
        }
    )


def test_audit_definitions_on_a_synthetic_frame():
    frame = _frame()
    report = compute_report(frame, {"synthetic": len(frame)}, "abc")
    profile = anomaly_profile(frame)

    # duplicated() counts extra copies only. One repeated C1 line -> 1.
    assert report["exact_duplicate_candidates"] == 1
    assert report["negative_quantities"] == 3
    assert report["zero_quantities"] == 1
    assert report["negative_prices"] == 1
    assert report["zero_prices"] == 1
    assert report["cancelled_invoice_lines"] == 2
    # nunique skips missing customer ids.
    assert report["unique_customers"] == 2
    assert report["missing_values"]["Customer ID"]["missing_count"] == 1
    assert report["missing_values"]["Description"]["missing_count"] == 1
    assert profile["cancelled_and_negative_quantity"] == 2
    assert profile["cancelled_and_non_negative_quantity"] == 0
    assert profile["negative_quantity_without_cancellation_marker"] == 1
    assert (
        profile["cancelled_and_negative_quantity"]
        + profile["negative_quantity_without_cancellation_marker"]
        == report["negative_quantities"]
    )
    assert (
        profile["rows_in_exact_duplicate_groups"]
        == 2
    )
