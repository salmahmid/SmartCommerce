import argparse
import json
from pathlib import Path

from data_engineering.common.identity import source_row_id
from data_engineering.common.paths import STREAM_INBOX


def build_event(
    *,
    event_id: str,
    source_file: str,
    source_sheet: str,
    source_row_number: int,
    invoice: str,
    stock_code: str,
    description: str | None,
    quantity: int | None,
    invoice_date: str | None,
    price: float | None,
    customer_id: str | None,
    country: str | None,
    event_timestamp: str,
    excel_row_number: int | None = None,
) -> dict:
    """One JSON record with the same identity function as the batch path."""
    return {
        "event_id": event_id,
        "event_timestamp": event_timestamp,
        "source_file": source_file,
        "source_sheet": source_sheet,
        "source_row_number": source_row_number,
        "excel_row_number": excel_row_number,
        "source_row_id": source_row_id(source_file, source_sheet, source_row_number),
        "Invoice": invoice,
        "StockCode": stock_code,
        "Description": description,
        "Quantity": quantity,
        "InvoiceDate": invoice_date,
        "Price": price,
        "Customer ID": customer_id,
        "Country": country,
    }


def write_jsonl(path: Path, events: list[dict]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event, ensure_ascii=False) + "\n")
    return path


def sample_events() -> list[dict]:
    """Synthetic lines only. These are not rows from Online Retail II."""
    return [
        build_event(
            event_id="sim-1001",
            source_file="simulator",
            source_sheet="simulated",
            source_row_number=1,
            invoice="SIM-1001",
            stock_code="SIM-A",
            description="Synthetic mug",
            quantity=2,
            invoice_date="2011-06-01 09:15:00",
            price=1.25,
            customer_id="SIM-1",
            country="United Kingdom",
            event_timestamp="2026-12-05 23:50:00",
        ),
        build_event(
            event_id="sim-1002",
            source_file="simulator",
            source_sheet="simulated",
            source_row_number=2,
            invoice="C-SIM-1002",
            stock_code="SIM-A",
            description="Synthetic mug",
            quantity=-1,
            invoice_date="2011-06-01 09:20:00",
            price=1.25,
            customer_id=None,
            country="United Kingdom",
            event_timestamp="2026-12-05 23:51:00",
        ),
    ]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Write synthetic stream events")
    parser.add_argument("--output", type=Path, default=STREAM_INBOX / "sample.jsonl")
    args = parser.parse_args(argv)
    path = write_jsonl(args.output, sample_events())
    print(f"Wrote {len(sample_events())} synthetic events to {path}")


if __name__ == "__main__":
    main()
