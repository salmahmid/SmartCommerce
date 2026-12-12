"""Pipeline configuration for the SmartCommerce end-to-end DAG (plan + runtime)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Literal

IngestionMode = Literal["historical", "kafka"]
PublicationMode = Literal["dry-run", "live"]

DAG_ID = "smartcommerce_e2e"
DEFAULT_EXPERIMENT = "smartcommerce-sales-forecast"
DEFAULT_TOPIC = "smartcommerce.transactions.raw"
DEFAULT_LAST_COMPLETE_DATE = date(2011, 12, 8)
# Historical Online Retail II gold row count — only for historical validation.
HISTORICAL_GOLD_EXPECTED_COUNT = 1_067_371

RUN_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,119}$")
FORBIDDEN_RUN_ID_SUBSTRINGS = ("..", "/", "\\", "\0")

# BI / MLflow live prerequisites (values never logged).
LIVE_BI_ENV = (
    "SMARTCOMMERCE_BI_DB_NAME",
    "SMARTCOMMERCE_BI_DB_USER",
    "SMARTCOMMERCE_BI_DB_PASSWORD",
)
LIVE_MLFLOW_ENV = ("MLFLOW_TRACKING_URI",)

# Targeted Airflow API family for the proposed DAG surface (not a pinned deploy).
TARGET_AIRFLOW_API = (
    "3.4.1 hybrid WSL: airflow.sdk + standard providers; schedule=None; Params"
)
ExecutionMode = Literal["isolated", "replay"]
FORBIDDEN_DEMO_SCRIPT = "scripts/09_lambda_demo.sh"


class PipelineConfigError(ValueError):
    """Invalid orchestration configuration."""


def project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def sanitize_run_id(raw: str) -> str:
    """Derive a filesystem-safe business run id. Reject path traversal."""
    if raw is None or not str(raw).strip():
        raise PipelineConfigError("run_id is required")
    value = str(raw).strip()
    for token in FORBIDDEN_RUN_ID_SUBSTRINGS:
        if token in value:
            raise PipelineConfigError(f"run_id contains forbidden token {token!r}")
    # Airflow dag_run.run_id often looks like manual__2026-12-09T10:00:00+00:00
    value = (
        value.replace(":", "-")
        .replace("+", "-")
        .replace(" ", "_")
        .replace("/", "-")
        .replace("\\", "-")
    )
    if not RUN_ID_PATTERN.match(value):
        raise PipelineConfigError(
            "run_id must match "
            r"'^[A-Za-z0-9][A-Za-z0-9._-]{0,119}$' "
            f"after sanitization; got {value!r}"
        )
    if value in {"amal_run_5hSVrqrl", "data", "tmp"}:
        raise PipelineConfigError(f"run_id {value!r} is reserved / unsafe")
    return value


def parse_last_complete_date(value: str | date) -> date:
    if isinstance(value, date):
        parsed = value
    else:
        if not isinstance(value, str) or not value.strip():
            raise PipelineConfigError("last_complete_date is required")
        try:
            parsed = date.fromisoformat(value.strip()[:10])
        except ValueError as exc:
            raise PipelineConfigError(
                f"last_complete_date must be ISO YYYY-MM-DD, got {value!r}"
            ) from exc
    # Guardrail: do not silently use "today" from 2026 for UCI retail history.
    if parsed.year >= 2020:
        raise PipelineConfigError(
            f"last_complete_date {parsed.isoformat()} looks like a calendar/modern date; "
            "Online Retail II forecasting expects a historical cutoff "
            f"(reference {DEFAULT_LAST_COMPLETE_DATE.isoformat()})"
        )
    return parsed


@dataclass(frozen=True)
class PipelineConfig:
    ingestion_mode: IngestionMode
    publication_mode: PublicationMode
    run_id: str
    last_complete_date: date
    project_root: Path
    kafka_bootstrap: str = "localhost:9092"
    kafka_topic: str = DEFAULT_TOPIC
    kafka_connect_url: str = "http://localhost:8083"
    experiment_name: str = DEFAULT_EXPERIMENT
    expected_gold_count: int | None = None
    java_home: str | None = None
    isolate_outputs: bool = True
    execution_mode: ExecutionMode = "isolated"

    @property
    def run_dir(self) -> Path:
        return self.project_root / "data" / "tmp" / "airflow_runs" / self.run_id

    @property
    def cube_dir(self) -> Path:
        return self.run_dir / "cube"

    @property
    def ml_dir(self) -> Path:
        return self.run_dir / "ml"

    @property
    def metrics_path(self) -> Path:
        return self.run_dir / "pipeline_metrics.json"

    @property
    def isolated_delta_root(self) -> Path:
        return self.run_dir / "delta"

    @property
    def gold_path(self) -> Path:
        if self.isolate_outputs:
            return self.isolated_delta_root / "gold" / "fact_order_line"
        return self.project_root / "data" / "delta" / "gold" / "fact_order_line"

    @property
    def bronze_batch(self) -> Path:
        if self.isolate_outputs:
            return self.isolated_delta_root / "bronze" / "retail_batch"
        return self.project_root / "data" / "delta" / "bronze" / "retail_batch"

    @property
    def bronze_stream(self) -> Path:
        if self.isolate_outputs:
            return self.isolated_delta_root / "bronze" / "retail_stream"
        return self.project_root / "data" / "delta" / "bronze" / "retail_stream"

    @property
    def silver_path(self) -> Path:
        if self.isolate_outputs:
            return self.isolated_delta_root / "silver" / "retail_lines"
        return self.project_root / "data" / "delta" / "silver" / "retail_lines"

    @property
    def quarantine_path(self) -> Path:
        if self.isolate_outputs:
            return self.isolated_delta_root / "silver" / "retail_quarantine"
        return self.project_root / "data" / "delta" / "silver" / "retail_quarantine"

    @property
    def gx_report_path(self) -> Path:
        if self.isolate_outputs:
            return self.run_dir / "gx_silver_entry.json"
        return self.project_root / "reports" / "quality" / "gx_silver_entry.json"

    @property
    def kafka_checkpoint(self) -> Path:
        if self.isolate_outputs:
            return self.run_dir / "checkpoints" / "retail_kafka"
        return self.project_root / "data" / "checkpoints" / "retail_kafka"

    @property
    def versioned_metrics_report(self) -> Path:
        return self.project_root / "reports" / "ops" / "pipeline_metrics.json"

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "ingestion_mode": self.ingestion_mode,
            "publication_mode": self.publication_mode,
            "execution_mode": self.execution_mode,
            "isolate_outputs": self.isolate_outputs,
            "run_id": self.run_id,
            "run_dir": str(self.run_dir),
            "last_complete_date": self.last_complete_date.isoformat(),
            "kafka_bootstrap": self.kafka_bootstrap,
            "kafka_topic": self.kafka_topic,
            "kafka_connect_url": self.kafka_connect_url,
            "experiment_name": self.experiment_name,
            "expected_gold_count": self.expected_gold_count,
            "java_home_configured": bool(self.java_home),
            "retries_policy": "disabled (0) — analytics/ml outputs use exclusive create",
            "historical_stream_limitation": (
                "Silver always reconciles existing bronze/retail_stream when present; "
                "historical mode fails closed if Bronze Streaming Delta exists "
                "(preflight isolation; never deletes the stream table)"
            ),
        }


def build_config(
    *,
    ingestion_mode: str,
    publication_mode: str,
    run_id: str,
    last_complete_date: str | date = DEFAULT_LAST_COMPLETE_DATE,
    project_root_path: Path | None = None,
    kafka_bootstrap: str = "localhost:9092",
    kafka_topic: str = DEFAULT_TOPIC,
    kafka_connect_url: str = "http://localhost:8083",
    experiment_name: str = DEFAULT_EXPERIMENT,
    expected_gold_count: int | None = None,
    java_home: str | None = None,
    apply_historical_expected_count: bool = True,
    isolate_outputs: bool = True,
    execution_mode: str = "isolated",
) -> PipelineConfig:
    if ingestion_mode not in ("historical", "kafka"):
        raise PipelineConfigError(f"Unknown ingestion_mode: {ingestion_mode!r}")
    if publication_mode not in ("dry-run", "live"):
        raise PipelineConfigError(f"Unknown publication_mode: {publication_mode!r}")
    if execution_mode not in ("isolated", "replay"):
        raise PipelineConfigError(f"Unknown execution_mode: {execution_mode!r}")
    if execution_mode == "replay":
        isolate_outputs = True

    safe_run_id = sanitize_run_id(run_id)
    cutoff = parse_last_complete_date(last_complete_date)
    root = Path(project_root_path) if project_root_path else project_root()

    expected = expected_gold_count
    if expected is None and apply_historical_expected_count and ingestion_mode == "historical":
        expected = HISTORICAL_GOLD_EXPECTED_COUNT
    if ingestion_mode == "kafka":
        # New transactions may change Gold volume — do not force UCI count.
        expected = expected_gold_count  # only if caller set it explicitly

    return PipelineConfig(
        ingestion_mode=ingestion_mode,  # type: ignore[arg-type]
        publication_mode=publication_mode,  # type: ignore[arg-type]
        run_id=safe_run_id,
        last_complete_date=cutoff,
        project_root=root.resolve(),
        kafka_bootstrap=kafka_bootstrap,
        kafka_topic=kafka_topic,
        kafka_connect_url=kafka_connect_url,
        experiment_name=experiment_name,
        expected_gold_count=expected,
        java_home=java_home,
        isolate_outputs=isolate_outputs,
        execution_mode=execution_mode,  # type: ignore[arg-type]
    )
