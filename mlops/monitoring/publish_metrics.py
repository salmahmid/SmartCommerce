"""Publish aggregate pipeline metrics snapshots to public.pipeline_metrics.

Dry-run validates the JSON without PostgreSQL. Does not recompute metrics with Spark.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from mlops.bi.db import (
    BiDatabaseConfigError,
    BiDriverMissingError,
    connect_bi,
    load_bi_settings,
    require_psycopg,
)

REQUIRED_KEYS = (
    "generated_at",
    "grain",
    "bronze_batch_rows",
    "bronze_stream_rows",
    "silver_rows",
    "quarantine_rows",
    "gold_fact_rows",
    "rows_observed_on_both_paths",
    "silver_rows_with_customer_id_missing",
    "silver_cancellation_candidates",
)

COUNT_KEYS = (
    "bronze_batch_rows",
    "bronze_stream_rows",
    "silver_rows",
    "quarantine_rows",
    "gold_fact_rows",
    "rows_observed_on_both_paths",
    "silver_rows_with_customer_id_missing",
    "silver_cancellation_candidates",
)

FORBIDDEN_KEYS = frozenset(
    {
        "customer_id",
        "Customer ID",
        "customers",
        "invoice",
        "source_row_id",
    }
)

EXPECTED_GRAIN = "aggregate_counts_only"


class MetricsPublicationError(ValueError):
    """Raised when metrics validation or conflict detection fails."""


def parse_generated_at(value: Any) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise MetricsPublicationError("generated_at must be a non-empty ISO-8601 string")
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise MetricsPublicationError(f"generated_at is not a valid timestamp: {value!r}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise MetricsPublicationError(
            "generated_at must include a timezone (e.g. Z or +00:00); naive timestamps are rejected"
        )
    return parsed.astimezone(timezone.utc)


def _validate_count(name: str, value: Any) -> int | None:
    if value is None:
        return None
    # bool is a subclass of int in Python; reject explicitly.
    if isinstance(value, bool) or not isinstance(value, int):
        raise MetricsPublicationError(
            f"{name} must be an integer or null, got {type(value).__name__}: {value!r}"
        )
    if value < 0:
        raise MetricsPublicationError(f"{name} must be non-negative or null, got {value}")
    return value


def load_metrics(path: Path) -> dict[str, Any]:
    """Load and validate a pipeline_metrics JSON snapshot."""
    if not path.is_file():
        raise MetricsPublicationError(f"Missing metrics file: {path}")
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise MetricsPublicationError("Metrics JSON must be an object")

    forbidden = FORBIDDEN_KEYS.intersection(payload)
    if forbidden:
        raise MetricsPublicationError(
            "Metrics JSON contains forbidden individual identifiers: "
            + ", ".join(sorted(forbidden))
        )

    missing = [key for key in REQUIRED_KEYS if key not in payload]
    if missing:
        raise MetricsPublicationError(
            "Missing required metrics keys: " + ", ".join(missing)
        )

    grain = payload["grain"]
    if grain != EXPECTED_GRAIN:
        raise MetricsPublicationError(
            f"grain must be exactly {EXPECTED_GRAIN!r}, got {grain!r}"
        )

    generated_at = parse_generated_at(payload["generated_at"])
    counts = {key: _validate_count(key, payload[key]) for key in COUNT_KEYS}

    # Preserve NULL literally; never coerce to zero.
    return {
        "generated_at": generated_at,
        "grain": grain,
        **counts,
        "source_path": str(path),
    }


def _rows_conflict(existing: dict[str, Any], candidate: dict[str, Any]) -> bool:
    for key in ("grain", *COUNT_KEYS):
        if existing.get(key) != candidate.get(key):
            return True
    return False


def publish_metrics(metrics: dict[str, Any]) -> dict[str, Any]:
    """Insert one metrics snapshot transactionally with conflict detection."""
    settings = load_bi_settings()
    psycopg = require_psycopg()
    dict_row = psycopg.rows.dict_row

    conn = connect_bi(settings)
    conn.row_factory = dict_row
    try:
        with conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT grain,
                           bronze_batch_rows, bronze_stream_rows, silver_rows,
                           quarantine_rows, gold_fact_rows,
                           rows_observed_on_both_paths,
                           silver_rows_with_customer_id_missing,
                           silver_cancellation_candidates
                    FROM public.pipeline_metrics
                    WHERE generated_at = %s
                    """,
                    (metrics["generated_at"],),
                )
                existing = cursor.fetchone()
                if existing is not None:
                    existing_row = dict(existing)
                    if _rows_conflict(existing_row, metrics):
                        raise MetricsPublicationError(
                            "Conflict on public.pipeline_metrics for "
                            f"generated_at={metrics['generated_at'].isoformat()}: "
                            "existing values differ from the JSON snapshot"
                        )
                    return {
                        "status": "unchanged",
                        "generated_at": metrics["generated_at"].isoformat(),
                        "connection": settings.redacted(),
                    }
                cursor.execute(
                    """
                    INSERT INTO public.pipeline_metrics (
                        generated_at, grain,
                        bronze_batch_rows, bronze_stream_rows, silver_rows,
                        quarantine_rows, gold_fact_rows,
                        rows_observed_on_both_paths,
                        silver_rows_with_customer_id_missing,
                        silver_cancellation_candidates
                    ) VALUES (
                        %s, %s,
                        %s, %s, %s,
                        %s, %s,
                        %s,
                        %s,
                        %s
                    )
                    """,
                    (
                        metrics["generated_at"],
                        metrics["grain"],
                        metrics["bronze_batch_rows"],
                        metrics["bronze_stream_rows"],
                        metrics["silver_rows"],
                        metrics["quarantine_rows"],
                        metrics["gold_fact_rows"],
                        metrics["rows_observed_on_both_paths"],
                        metrics["silver_rows_with_customer_id_missing"],
                        metrics["silver_cancellation_candidates"],
                    ),
                )
        return {
            "status": "published",
            "generated_at": metrics["generated_at"].isoformat(),
            "connection": settings.redacted(),
        }
    finally:
        conn.close()


def format_dry_run_report(metrics: dict[str, Any]) -> str:
    lines = [
        "DRY-RUN OK — no PostgreSQL connection opened",
        f"source={metrics['source_path']}",
        f"generated_at={metrics['generated_at'].isoformat()}",
        f"grain={metrics['grain']}",
    ]
    for key in COUNT_KEYS:
        value = metrics[key]
        lines.append(f"{key}={'null' if value is None else value}")
    lines.append("note=NULL counts are preserved; not coerced to zero")
    lines.append("driver=psycopg not required for dry-run")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=Path("reports/ops/pipeline_metrics.json"),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate the metrics JSON without connecting to PostgreSQL",
    )
    args = parser.parse_args(argv)

    try:
        metrics = load_metrics(args.input)
        if args.dry_run:
            print(format_dry_run_report(metrics))
            return 0
        result = publish_metrics(metrics)
        print(json.dumps(result, default=str, indent=2))
        return 0
    except (MetricsPublicationError, BiDatabaseConfigError, BiDriverMissingError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
