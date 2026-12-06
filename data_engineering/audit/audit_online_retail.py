import argparse
import json
from pathlib import Path

from data_engineering.audit.metrics import (
    anomaly_profile,
    compute_report,
    file_sha256,
    load_workbook,
    missing_frame,
    write_report,
)
from data_engineering.common.paths import ANOMALY_PROFILE, AUDIT_SUMMARY, SOURCE_XLSX


def run_audit(data_path: Path, output_dir: Path, profile_path: Path | None = None) -> dict:
    if not data_path.is_file():
        raise FileNotFoundError(data_path)
    checksum = file_sha256(data_path)
    frame, sheet_counts = load_workbook(data_path)
    report = compute_report(frame, sheet_counts, checksum)
    write_report(report, missing_frame(frame), output_dir)
    if profile_path is not None:
        profile = anomaly_profile(frame)
        profile_path.parent.mkdir(parents=True, exist_ok=True)
        profile_path.write_text(
            json.dumps(profile, indent=4, ensure_ascii=False),
            encoding="utf-8",
        )
    return report


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Audit Online Retail II")
    parser.add_argument("--data", type=Path, default=SOURCE_XLSX)
    parser.add_argument("--output", type=Path, default=AUDIT_SUMMARY.parent)
    parser.add_argument("--profile", type=Path, default=ANOMALY_PROFILE)
    parser.add_argument("--skip-profile", action="store_true")
    args = parser.parse_args(argv)

    print("=" * 60)
    print("SMARTCOMMERCE - ONLINE RETAIL II AUDIT")
    print("=" * 60)
    report = run_audit(
        args.data,
        args.output,
        None if args.skip_profile else args.profile,
    )
    print("\nSheets:", report["sheet_counts"])
    print("Total rows:", f"{report['total_rows']:,}")
    print("Exact duplicate candidates:", report["exact_duplicate_candidates"])
    print("Cancelled invoice lines:", report["cancelled_invoice_lines"])
    print("Reports saved in:", args.output)
    if not args.skip_profile:
        print("Anomaly profile:", args.profile)


if __name__ == "__main__":
    main()
