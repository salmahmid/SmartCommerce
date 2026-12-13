"""Authoritative governance definitions derived from project contracts and code.

Evidence levels:
- observed: verified from local files/code in this repo
- documented: stated in contracts/docs
- proposed: team policy pending collective validation
"""

from __future__ import annotations

from typing import Any

CATALOG_SCHEMA_VERSION = "smartcommerce_catalog_v1"

STATUSES = frozenset(
    {
        "PROPOSED",
        "IMPLEMENTED",
        "TESTED",
        "STATIC_VALIDATED",
        "DRY_RUN_VALIDATED",
        "UNIT_TESTED",
        "PROVISIONING_VALIDATION_PENDING",
        "RUNTIME_VALIDATION_PENDING",
        "BUILD_PENDING",
    }
)

CLASSIFICATIONS = frozenset({"PUBLIC", "INTERNAL", "CONFIDENTIAL", "RESTRICTED"})
OWNERS = frozenset({"salma", "soumia", "amal", "collective"})


def _col(
    name: str,
    dtype: str,
    description: str,
    *,
    nullable: bool | None = None,
    role: str = "business",
    classification: str = "INTERNAL",
    origin: str = "",
    quality_rules: list[str] | None = None,
    evidence: str = "documented",
) -> dict[str, Any]:
    return {
        "name": name,
        "type": dtype,
        "description": description,
        "nullable": nullable,
        "role": role,
        "classification": classification,
        "origin": origin,
        "quality_rules": quality_rules or [],
        "evidence": evidence,
    }


def _asset(**kwargs: Any) -> dict[str, Any]:
    required = ("asset_id", "name", "asset_type", "technology", "layer", "owner", "status")
    for key in required:
        if key not in kwargs:
            raise ValueError(f"asset missing {key}")
    kwargs.setdefault("description", "")
    kwargs.setdefault("schema", [])
    kwargs.setdefault("columns", [])
    kwargs.setdefault("source", [])
    kwargs.setdefault("upstream_assets", [])
    kwargs.setdefault("downstream_assets", [])
    kwargs.setdefault("grain", None)
    kwargs.setdefault("logical_key", None)
    kwargs.setdefault("primary_key", None)
    kwargs.setdefault("partitioning", None)
    kwargs.setdefault("location", None)
    kwargs.setdefault("classification", "INTERNAL")
    kwargs.setdefault("contains_personal_data", False)
    kwargs.setdefault("quality_rules", [])
    kwargs.setdefault("retention_policy_reference", "privacy/retention_policy.md")
    kwargs.setdefault("access_policy_reference", "security/access_control_matrix.md")
    kwargs.setdefault("evidence_reference", [])
    kwargs.setdefault("evidence_level", "documented")
    kwargs.setdefault("materialization", "code_defined")
    return kwargs


def classification_policy() -> dict[str, Any]:
    return {
        "schema_version": "smartcommerce_classification_v1",
        "categories": {
            "PUBLIC": "Non-sensitive academic metadata, aggregate published KPIs without identifiers.",
            "INTERNAL": "Team operational artefacts, aggregate metrics, technical lineage.",
            "CONFIDENTIAL": (
                "Transaction-level lakehouse rows and Kafka payloads that may include "
                "customer identifiers or invoice identifiers. Restricted to pipeline workers."
            ),
            "RESTRICTED": "Secrets, credentials, private keys, admin passwords — never in catalog values.",
        },
        "notes": [
            "UCI Online Retail II being a public research dataset does not prove Customer ID is anonymous.",
            "Customer ID / customer_id treated as potentially pseudonymous / indirectly identifying until proven otherwise.",
            "source_row_id is a technical reconciliation key, not an anonymization of customers.",
            "No real Customer ID values are stored in this catalog.",
        ],
        "field_rules": [
            {"pattern": "Customer ID|customer_id", "classification": "CONFIDENTIAL", "contains_personal_data": True},
            {"pattern": "invoice", "classification": "CONFIDENTIAL", "contains_personal_data": False},
            {"pattern": "password|secret|fernet|token", "classification": "RESTRICTED", "contains_personal_data": False},
            {"pattern": "gross_sales_amount|pipeline_metrics", "classification": "INTERNAL", "contains_personal_data": False},
        ],
    }


def ownership_matrix() -> dict[str, Any]:
    return {
        "schema_version": "smartcommerce_ownership_v1",
        "members": {
            "salma": {
                "role": "Data Engineering",
                "scope": "sources, ingestion, Bronze, Silver, Gold, quality",
            },
            "soumia": {
                "role": "Analytics & Machine Learning",
                "scope": "cube, features, benchmark, final model",
            },
            "amal": {
                "role": "MLOps, BI & Governance",
                "scope": "Compose, Airflow, MLflow, Superset, Grafana, catalog, security",
            },
        },
        "asset_owners": {
            "src.*": "salma",
            "lake.*": "salma",
            "analytics.*": "soumia",
            "ml.*": "soumia",
            "bi.*": "amal",
            "ops.*": "amal",
            "gov.*": "amal",
            "orch.*": "amal",
        },
        "collective_validation_required": [
            "Common contracts under docs/",
            "Shared Compose image pins",
            "PostgreSQL role grants",
            "Spark lag instrumentation for monitoring",
            "Retention destruction procedures on Delta",
        ],
    }


def build_assets() -> list[dict[str, Any]]:
    bronze_cols = [
        _col("Invoice", "string", "Invoice identifier", nullable=True, classification="CONFIDENTIAL", origin="source"),
        _col("StockCode", "string", "Product code", nullable=True, origin="source"),
        _col("Description", "string", "Product description", nullable=True, origin="source"),
        _col("Quantity", "long", "Signed quantity", nullable=True, origin="source"),
        _col("InvoiceDate", "timestamp", "Invoice timestamp", nullable=True, origin="source"),
        _col("Price", "double", "Unit price", nullable=True, origin="source"),
        _col(
            "Customer ID",
            "string",
            "Customer identifier (text). Potentially pseudonymous — no sample values stored here.",
            nullable=True,
            classification="CONFIDENTIAL",
            origin="source",
            quality_rules=["preserved when blank; never imputed"],
        ),
        _col("Country", "string", "Country", nullable=True, origin="source"),
        _col("_source_row_id", "string", "Stable source coordinate hash", role="technical", origin="bronze"),
        _col("_bronze_event_id", "string", "Event identity (batch or kafka offset hash)", role="technical", origin="bronze"),
        _col("_ingestion_mode", "string", "batch|streaming", role="technical", origin="bronze"),
    ]
    gold_cols = [
        _col("source_row_id", "string", "Logical reconciliation key from Bronze _source_row_id", role="technical", origin="silver"),
        _col("invoice", "string", "Invoice id (normalized naming)", classification="CONFIDENTIAL", origin="Invoice"),
        _col("customer_id", "string", "Customer id; null if missing/blank", nullable=True, classification="CONFIDENTIAL", origin="Customer ID"),
        _col("customer_id_missing", "boolean", "True when customer_id absent", role="technical", origin="derived"),
        _col("price", "decimal(18,4)", "Rounded unit price (PROPOSED rounding)", origin="Price"),
        _col("price_raw", "double", "Original Price for trace", origin="Price"),
        _col("line_amount", "decimal", "quantity × price (PROPOSED, may be negative)", origin="derived", quality_rules=["not validated net CA"]),
        _col("is_cancellation_candidate", "boolean", "Invoice starts with C after trim/upper", origin="derived"),
        _col("seen_in_batch", "boolean", "Observed on batch path", role="technical"),
        _col("seen_in_stream", "boolean", "Observed on stream path", role="technical"),
    ]
    cube_cols = [
        _col("invoice_month", "date", "Month grain (first day)", nullable=True),
        _col("country", "string", "Country dimension", nullable=True),
        _col("line_category", "string", "sale|cancellation_candidate|adjustment", nullable=True),
        _col("grouping_level", "int64", "Spark CUBE grouping_id 0..7", role="technical", nullable=False),
        _col("line_count", "int64", "Row count at grain", nullable=False),
        _col("gross_sales_amount", "decimal(28,4)", "Proposed gross sales (sale lines only)", nullable=True),
        _col("signed_line_amount", "decimal(28,4)", "Signed amount — NOT validated net CA", nullable=True),
        _col("identified_customer_count", "int64", "Distinct customers (non-additive across groups)", nullable=False),
        _col("sales_invoice_count", "int64", "Distinct sale invoices", nullable=False),
        _col("average_sales_invoice_amount", "decimal(29,4)", "gross/sales_invoice_count", nullable=True),
    ]

    assets = [
        _asset(
            asset_id="src.online_retail_ii_xlsx",
            name="Online Retail II Excel",
            description="UCI Online Retail II workbook (research source).",
            asset_type="file",
            technology="excel",
            layer="source",
            owner="salma",
            status="TESTED",
            location="data/raw/online_retail_II.xlsx",
            classification="CONFIDENTIAL",
            contains_personal_data=True,
            evidence_level="observed",
            evidence_reference=["docs/DATA_CONTRACT.md", "data_engineering/common/paths.py"],
            columns=bronze_cols[:8],
            materialization="on_disk",
        ),
        _asset(
            asset_id="src.postgres_public_raw",
            name="PostgreSQL public.raw",
            description="JDBC outbox table for Kafka Connect (isolated/shared stacks).",
            asset_type="table",
            technology="postgresql",
            layer="source",
            owner="salma",
            status="TESTED",
            primary_key="event_seq",
            classification="CONFIDENTIAL",
            contains_personal_data=True,
            evidence_reference=[
                "data_engineering/ops/local/postgres/init/01_raw.sql",
                "mlops/infrastructure/postgres/init/01_source_raw.sql",
            ],
            materialization="runtime_dependent",
            evidence_level="documented",
        ),
        _asset(
            asset_id="src.kafka_topic_transactions_raw",
            name="Kafka topic smartcommerce.transactions.raw",
            description=(
                "JSON records from JDBC Source connector. Runtime topology on Amal WSL: "
                "Kafka local bind. Demo events are an isolated scenario, not historical sales."
            ),
            asset_type="topic",
            technology="kafka",
            layer="source",
            owner="salma",
            status="TESTED",
            classification="CONFIDENTIAL",
            contains_personal_data=True,
            evidence_reference=["docs/AMAL_STREAM_PARAMETERS.md", "docs/MLOPS_DEPLOYMENT.md"],
            materialization="runtime_dependent",
        ),
        _asset(
            asset_id="lake.bronze_batch",
            name="Bronze retail_batch",
            description="Historical batch landing Delta table.",
            asset_type="delta_table",
            technology="delta-spark",
            layer="bronze",
            owner="salma",
            status="TESTED",
            location="data/delta/bronze/retail_batch",
            grain="bronze event / source row landing",
            logical_key="_source_row_id (+ event identity)",
            columns=bronze_cols,
            classification="CONFIDENTIAL",
            contains_personal_data=True,
            upstream_assets=["src.online_retail_ii_xlsx"],
            downstream_assets=["lake.silver_accepted", "lake.silver_quarantine"],
            evidence_level="observed",
            evidence_reference=["docs/DATA_CONTRACT.md", "data/delta/bronze/retail_batch/_delta_log"],
            materialization="on_disk",
            quality_rules=["append-only landing", "no customer deletion"],
        ),
        _asset(
            asset_id="lake.bronze_stream",
            name="Bronze retail_stream",
            description="Streaming Bronze from Kafka availableNow micro-batches.",
            asset_type="delta_table",
            technology="delta-spark",
            layer="bronze",
            owner="salma",
            status="TESTED",
            location="data/delta/bronze/retail_stream",
            columns=bronze_cols,
            classification="CONFIDENTIAL",
            contains_personal_data=True,
            upstream_assets=["src.kafka_topic_transactions_raw"],
            downstream_assets=["lake.silver_accepted", "lake.silver_quarantine"],
            evidence_reference=["data_engineering/streaming/ingest_kafka.py"],
            materialization="on_disk",
        ),
        _asset(
            asset_id="lake.silver_accepted",
            name="Silver retail_lines (accepted)",
            description="Reconciled accepted Silver partition.",
            asset_type="delta_table",
            technology="delta-spark",
            layer="silver",
            owner="salma",
            status="TESTED",
            location="data/delta/silver/retail_lines",
            grain="one row per source_row_id",
            logical_key="source_row_id",
            columns=gold_cols,  # silver shares contract naming toward gold
            classification="CONFIDENTIAL",
            contains_personal_data=True,
            upstream_assets=["lake.bronze_batch", "lake.bronze_stream"],
            downstream_assets=["lake.gold_fact_order_line"],
            quality_rules=["GX silver-rules-v1-proposed on accepted", "no double count on source_row_id"],
            evidence_reference=["docs/DATA_CONTRACT.md", "reports/quality/gx_silver_entry.json"],
            materialization="on_disk",
            evidence_level="observed",
        ),
        _asset(
            asset_id="lake.silver_quarantine",
            name="Silver retail_quarantine",
            description="Structural quarantine — not business anomaly store.",
            asset_type="delta_table",
            technology="delta-spark",
            layer="silver",
            owner="salma",
            status="TESTED",
            location="data/delta/silver/retail_quarantine",
            classification="CONFIDENTIAL",
            contains_personal_data=True,
            upstream_assets=["lake.bronze_batch", "lake.bronze_stream"],
            evidence_reference=["docs/DATA_CONTRACT.md"],
            materialization="on_disk",
        ),
        _asset(
            asset_id="lake.gold_fact_order_line",
            name="Gold fact_order_line",
            description="Analytics/ML interface table — no KPI aggregation here.",
            asset_type="delta_table",
            technology="delta-spark",
            layer="gold",
            owner="salma",
            status="TESTED",
            location="data/delta/gold/fact_order_line",
            grain="source_row_id",
            logical_key="source_row_id",
            columns=gold_cols,
            classification="CONFIDENTIAL",
            contains_personal_data=True,
            upstream_assets=["lake.silver_accepted"],
            downstream_assets=[
                "analytics.cube",
                "ml.pred.seasonal_lag_7",
                "ml.pred.linear_regression",
                "ml.pred.random_forest",
                "ml.final_model",
            ],
            evidence_reference=["docs/DATA_CONTRACT.md", "data/delta/gold/fact_order_line/_delta_log"],
            materialization="on_disk",
            evidence_level="observed",
        ),
        _asset(
            asset_id="analytics.cube",
            name="Analytics KPI cube Parquet",
            description="CUBE over month/country/line_category — 8 grouping levels.",
            asset_type="parquet_dataset",
            technology="spark-sql",
            layer="analytics",
            owner="soumia",
            status="TESTED",
            grain="grouping_level + retained dimensions",
            columns=cube_cols,
            classification="INTERNAL",
            contains_personal_data=False,
            upstream_assets=["lake.gold_fact_order_line"],
            downstream_assets=["bi.sales_cube", "superset.dashboard.sales_performance"],
            evidence_reference=["docs/ANALYTICS_ML_OUTPUT_CONTRACT.md", "analytics_ml/kpis.py"],
            materialization="run_artefact",
            evidence_level="observed",
        ),
        _asset(
            asset_id="ml.metrics_json",
            name="ML metrics.json",
            description="Validation/test metrics + next_day forecast metadata.",
            asset_type="json",
            technology="filesystem",
            layer="ml",
            owner="soumia",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["lake.gold_fact_order_line"],
            downstream_assets=["bi.next_day_forecast", "mlflow.experiment.smartcommerce"],
            evidence_reference=["docs/ANALYTICS_ML_OUTPUT_CONTRACT.md"],
            materialization="run_artefact",
        ),
        _asset(
            asset_id="ml.pred.seasonal_lag_7",
            name="Benchmark predictions seasonal_lag_7",
            description="Test-partition predictions (benchmark estimator).",
            asset_type="parquet_dataset",
            technology="spark-mllib",
            layer="ml",
            owner="soumia",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["lake.gold_fact_order_line"],
            downstream_assets=["bi.ml_predictions", "superset.dashboard.sales_forecasting"],
            evidence_reference=["analytics_ml/forecast.py"],
            materialization="run_artefact",
        ),
        _asset(
            asset_id="ml.pred.linear_regression",
            name="Benchmark predictions linear_regression",
            asset_type="parquet_dataset",
            technology="spark-mllib",
            layer="ml",
            owner="soumia",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["lake.gold_fact_order_line"],
            downstream_assets=["bi.ml_predictions"],
            materialization="run_artefact",
        ),
        _asset(
            asset_id="ml.pred.random_forest",
            name="Benchmark predictions random_forest",
            asset_type="parquet_dataset",
            technology="spark-mllib",
            layer="ml",
            owner="soumia",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["lake.gold_fact_order_line"],
            downstream_assets=["bi.ml_predictions"],
            materialization="run_artefact",
        ),
        _asset(
            asset_id="ml.final_model",
            name="Final re-trained forecast model",
            description="Selected by validation MAE then re-trained on eligible dates — distinct from benchmark estimators.",
            asset_type="spark_model",
            technology="spark-mllib",
            layer="ml",
            owner="soumia",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["lake.gold_fact_order_line", "ml.metrics_json"],
            downstream_assets=["bi.next_day_forecast", "mlflow.experiment.smartcommerce"],
            evidence_reference=["docs/ANALYTICS_ML_OUTPUT_CONTRACT.md"],
            materialization="run_artefact",
        ),
        _asset(
            asset_id="bi.sales_cube",
            name="bi.sales_cube",
            description=(
                "BI restitution of Analytics cube (+ run_id) on PostgreSQL smartcommerce_bi. "
                "Live historical publications retained for amal-historical-validation and "
                "amal-airflow-3-20-hist-live2. Kafka DAG isolated2 used publication dry-run "
                "and did not write this table."
            ),
            asset_type="table",
            technology="postgresql",
            layer="bi",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["analytics.cube"],
            downstream_assets=[
                "bi.view.sales_global",
                "superset.dashboard.sales_performance",
            ],
            evidence_reference=["mlops/bi/init.sql", "mlops/bi/publish_to_postgres.py"],
            materialization="runtime_postgresql",
        ),
        _asset(
            asset_id="bi.ml_predictions",
            name="bi.ml_predictions",
            description=(
                "Benchmark test predictions published for BI/Superset. Live historical "
                "publication rows retained for both historical run_ids."
            ),
            asset_type="table",
            technology="postgresql",
            layer="bi",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            primary_key="(run_id, model_name, target_date)",
            upstream_assets=[
                "ml.pred.seasonal_lag_7",
                "ml.pred.linear_regression",
                "ml.pred.random_forest",
            ],
            downstream_assets=["superset.dashboard.sales_forecasting"],
            evidence_reference=["mlops/bi/init.sql", "mlops/bi/publish_to_postgres.py"],
            materialization="runtime_postgresql",
        ),
        _asset(
            asset_id="bi.next_day_forecast",
            name="bi.next_day_forecast",
            description=(
                "Final model next-day forecast row per run_id. Retained historical "
                "publications use the selected random_forest model."
            ),
            asset_type="table",
            technology="postgresql",
            layer="bi",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            primary_key="run_id",
            upstream_assets=["ml.final_model", "ml.metrics_json"],
            downstream_assets=["superset.dashboard.sales_forecasting"],
            evidence_reference=["mlops/bi/init.sql", "mlops/bi/publish_to_postgres.py"],
            materialization="runtime_postgresql",
        ),
        _asset(
            asset_id="bi.view.sales_global",
            name="bi.sales_global view",
            description="grouping_level=7 view — filter one run_id. Materialized on live PostgreSQL.",
            asset_type="view",
            technology="postgresql",
            layer="bi",
            owner="amal",
            status="TESTED",
            upstream_assets=["bi.sales_cube"],
            evidence_reference=["mlops/bi/init.sql"],
            materialization="runtime_postgresql",
        ),
        _asset(
            asset_id="ops.pipeline_metrics",
            name="public.pipeline_metrics",
            description=(
                "Aggregate pipeline counts only — Grafana quality panels. Historical "
                "publication row retained from the live historical DAG."
            ),
            asset_type="table",
            technology="postgresql",
            layer="ops",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            primary_key="generated_at",
            upstream_assets=["lake.bronze_batch", "lake.silver_accepted", "lake.gold_fact_order_line"],
            downstream_assets=["grafana.dashboard.pipeline_quality"],
            evidence_reference=["reports/ops/pipeline_metrics.json", "mlops/bi/init.sql"],
            materialization="runtime_postgresql",
        ),
        _asset(
            asset_id="ops.streaming_health",
            name="monitoring.streaming_health",
            description=(
                "Operational Kafka/Connect observations. Schema applied on smartcommerce_bi. "
                "Host collector publishes connector RUNNING / collection_status ok. "
                "kafka_protocol_healthy, consumer_lag and last_ingestion_at stay NULL "
                "until Spark lag instrumentation is collectively approved."
            ),
            asset_type="table",
            technology="postgresql",
            layer="ops",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["src.kafka_topic_transactions_raw", "ops.collector.streaming_health"],
            downstream_assets=["grafana.dashboard.streaming_ops"],
            evidence_reference=[
                "mlops/monitoring/streaming_health_schema.sql",
                "mlops/infrastructure/scripts/collector_local.sh",
            ],
            materialization="runtime_postgresql",
        ),
        _asset(
            asset_id="ops.collector.streaming_health",
            name="Streaming health collector",
            description=(
                "Host loop collector (publication venv), 60s, connector "
                "smartcommerce-transactions-raw. Compose collector image remains BUILD PENDING. "
                "Read-only Connect status + Kafka TCP probe; no Spark/Delta scan."
            ),
            asset_type="service",
            technology="python",
            layer="ops",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            evidence_reference=[
                "mlops/monitoring/collector.py",
                "mlops/infrastructure/scripts/collector_local.sh",
            ],
            materialization="host_loop",
        ),
        _asset(
            asset_id="superset.dashboard.sales_performance",
            name="Superset Sales Performance",
            description=(
                "Superset 4.1.2 dashboard on http://127.0.0.1:8088. Datasource uses "
                "bi_superset_reader. Filter one run_id before reading KPIs."
            ),
            asset_type="dashboard",
            technology="superset",
            layer="bi",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["bi.sales_cube", "bi.view.sales_global"],
            evidence_reference=["mlops/superset/dashboards/sales_performance.json"],
            materialization="runtime_ui",
        ),
        _asset(
            asset_id="superset.dashboard.sales_forecasting",
            name="Superset Sales Forecasting",
            description="Superset 4.1.2 forecasting dashboard. Filter one publication run_id.",
            asset_type="dashboard",
            technology="superset",
            layer="bi",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["bi.ml_predictions", "bi.next_day_forecast"],
            evidence_reference=["mlops/superset/dashboards/sales_forecasting.json"],
            materialization="runtime_ui",
        ),
        _asset(
            asset_id="grafana.dashboard.pipeline_quality",
            name="Grafana Pipeline Quality",
            description="Grafana 12.4.17 dashboard uid sc-pipeline-quality on http://127.0.0.1:3000.",
            asset_type="dashboard",
            technology="grafana",
            layer="ops",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["ops.pipeline_metrics"],
            evidence_reference=["mlops/monitoring/grafana/dashboards/pipeline_quality.json"],
            materialization="runtime_ui",
        ),
        _asset(
            asset_id="grafana.dashboard.streaming_ops",
            name="Grafana Streaming Operations",
            description=(
                "Grafana 12.4.17 dashboard uid sc-streaming-ops. Connect/TCP/RUNNING "
                "panels use collected values. Protocol, lag and last ingestion stay "
                "No data while those columns remain NULL."
            ),
            asset_type="dashboard",
            technology="grafana",
            layer="ops",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["ops.streaming_health"],
            evidence_reference=["mlops/monitoring/grafana/dashboards/streaming_operations.json"],
            materialization="runtime_ui",
        ),
        _asset(
            asset_id="mlflow.experiment.smartcommerce",
            name="MLflow tracking experiment",
            description=(
                "Live MLflow 3.18.1 at http://127.0.0.1:5000, experiment "
                "smartcommerce-sales-forecast. Eight FINISHED runs: four for "
                "amal-historical-validation and four for amal-airflow-3-20-hist-live2. "
                "Kafka isolated dry-run did not create new tracking runs."
            ),
            asset_type="experiment",
            technology="mlflow",
            layer="ml",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            upstream_assets=["ml.metrics_json", "ml.final_model", "ml.pred.random_forest"],
            evidence_reference=["mlops/mlflow/tracking_manifest.py", "mlops/mlflow/track_experiment.py"],
            materialization="runtime_tracking",
        ),
        _asset(
            asset_id="orch.airflow.dag.smartcommerce_e2e",
            name="Airflow DAG smartcommerce_e2e",
            description=(
                "Orchestration only — not a data transformation. Airflow 3.4.1 on WSL "
                "LocalExecutor, UI 127.0.0.1:8080. Validated modes: historical+isolated+live "
                "and kafka+isolated+dry-run. Compose orchestration profile is not the "
                "Amal runtime path."
            ),
            asset_type="dag",
            technology="airflow",
            layer="orchestration",
            owner="amal",
            status="TESTED",
            classification="INTERNAL",
            evidence_reference=[
                "mlops/airflow/dags/smartcommerce_e2e.py",
                "mlops/infrastructure/scripts/airflow_local_start.sh",
            ],
            materialization="runtime_wsl",
        ),
        _asset(
            asset_id="gov.catalog",
            name="SmartCommerce metadata catalog",
            description="This governance catalog.",
            asset_type="catalog",
            technology="json",
            layer="governance",
            owner="amal",
            status="IMPLEMENTED",
            classification="INTERNAL",
            location="mlops/governance/catalog.json",
            materialization="on_disk",
        ),
    ]

    # Wire downstream lists symmetrically where missing is OK; validate uses both directions optionally
    return assets


def build_lineage_edges() -> list[dict[str, Any]]:
    """Transformation lineage edges (Airflow orchestration edges are separate)."""
    def e(src, tgt, transformation, member, ref, status="TESTED", kind="transformation"):
        return {
            "source_asset_id": src,
            "target_asset_id": tgt,
            "transformation": transformation,
            "responsible_member": member,
            "implementation_reference": ref,
            "validation_status": status,
            "relation_kind": kind,
        }

    edges = [
        e("src.online_retail_ii_xlsx", "lake.bronze_batch", "batch_ingest", "salma", "scripts/02_bronze_batch.sh"),
        e("src.postgres_public_raw", "src.kafka_topic_transactions_raw", "jdbc_source_connect", "salma", "data_engineering/ops/kafka_connect/jdbc_source.local.template.json"),
        e("src.kafka_topic_transactions_raw", "lake.bronze_stream", "spark_structured_streaming_availableNow", "salma", "data_engineering/streaming/ingest_kafka.py"),
        e("lake.bronze_batch", "lake.silver_accepted", "reconcile_and_validate", "salma", "data_engineering/silver/build_silver.py"),
        e("lake.bronze_stream", "lake.silver_accepted", "reconcile_and_validate", "salma", "data_engineering/silver/build_silver.py"),
        e("lake.bronze_batch", "lake.silver_quarantine", "structural_quarantine", "salma", "docs/DATA_CONTRACT.md"),
        e("lake.bronze_stream", "lake.silver_quarantine", "structural_quarantine", "salma", "docs/DATA_CONTRACT.md"),
        e("lake.silver_accepted", "lake.gold_fact_order_line", "publish_gold_interface", "salma", "scripts/06_gold.sh"),
        e("lake.gold_fact_order_line", "analytics.cube", "spark_cube_kpis", "soumia", "analytics_ml/kpis.py"),
        e("lake.gold_fact_order_line", "ml.pred.seasonal_lag_7", "benchmark_forecast", "soumia", "analytics_ml/forecast.py"),
        e("lake.gold_fact_order_line", "ml.pred.linear_regression", "benchmark_forecast", "soumia", "analytics_ml/forecast.py"),
        e("lake.gold_fact_order_line", "ml.pred.random_forest", "benchmark_forecast", "soumia", "analytics_ml/forecast.py"),
        e("lake.gold_fact_order_line", "ml.metrics_json", "evaluate_and_select", "soumia", "analytics_ml/forecast.py"),
        e("ml.metrics_json", "ml.final_model", "retrain_selected_on_eligible_dates", "soumia", "docs/ANALYTICS_ML_OUTPUT_CONTRACT.md"),
        e("ml.final_model", "bi.next_day_forecast", "publish_next_day", "amal", "mlops/bi/publish_to_postgres.py", "TESTED"),
        e("analytics.cube", "bi.sales_cube", "publish_cube", "amal", "mlops/bi/publish_to_postgres.py", "TESTED"),
        e("ml.pred.seasonal_lag_7", "bi.ml_predictions", "publish_benchmark_predictions", "amal", "mlops/bi/publish_to_postgres.py", "TESTED"),
        e("ml.pred.linear_regression", "bi.ml_predictions", "publish_benchmark_predictions", "amal", "mlops/bi/publish_to_postgres.py", "TESTED"),
        e("ml.pred.random_forest", "bi.ml_predictions", "publish_benchmark_predictions", "amal", "mlops/bi/publish_to_postgres.py", "TESTED"),
        e("bi.sales_cube", "bi.view.sales_global", "sql_view_level_7", "amal", "mlops/bi/init.sql", "TESTED"),
        e("bi.sales_cube", "superset.dashboard.sales_performance", "bi_dashboard_consume", "amal", "mlops/superset/", "TESTED"),
        e("bi.ml_predictions", "superset.dashboard.sales_forecasting", "bi_dashboard_consume", "amal", "mlops/superset/", "TESTED"),
        e("bi.next_day_forecast", "superset.dashboard.sales_forecasting", "bi_dashboard_consume", "amal", "mlops/superset/", "TESTED"),
        e("ml.metrics_json", "mlflow.experiment.smartcommerce", "track_logical_runs", "amal", "mlops/mlflow/track_experiment.py", "TESTED"),
        e("ml.final_model", "mlflow.experiment.smartcommerce", "track_logical_runs", "amal", "mlops/mlflow/track_experiment.py", "TESTED"),
        e("ops.pipeline_metrics", "grafana.dashboard.pipeline_quality", "ops_dashboard_consume", "amal", "mlops/monitoring/grafana/", "TESTED"),
        e("ops.collector.streaming_health", "ops.streaming_health", "collect_publish_health", "amal", "mlops/infrastructure/scripts/collector_local.sh", "TESTED"),
        e("ops.streaming_health", "grafana.dashboard.streaming_ops", "ops_dashboard_consume", "amal", "mlops/monitoring/grafana/", "TESTED"),
        # Orchestration (not transformation)
        e(
            "orch.airflow.dag.smartcommerce_e2e",
            "lake.bronze_batch",
            "orchestrates_task",
            "amal",
            "mlops/airflow/dags/smartcommerce_e2e.py",
            "TESTED",
            "orchestration",
        ),
        e(
            "orch.airflow.dag.smartcommerce_e2e",
            "analytics.cube",
            "orchestrates_task",
            "amal",
            "mlops/airflow/dags/smartcommerce_e2e.py",
            "TESTED",
            "orchestration",
        ),
    ]
    return edges


def threat_model_entries() -> list[dict[str, Any]]:
    return [
        {
            "id": "T01",
            "asset": "secrets/.env",
            "scenario": "Committed or shared .env credentials",
            "impact": "high",
            "likelihood": "medium",
            "existing": ".gitignore blocks .env; local .env mode 600; examples use CHANGE_ME",
            "proposed": "secret manager / sealed local vault for demo machines",
            "owner": "amal",
            "status": "TESTED",
        },
        {
            "id": "T02",
            "asset": "lake.* customer_id",
            "scenario": "Unauthorized read of Delta / Kafka payloads with Customer ID",
            "impact": "high",
            "likelihood": "medium",
            "existing": "WSL local paths; BI readers have no SELECT on public.raw",
            "proposed": "filesystem ACLs on Delta lakehouse paths; encryption at rest not demonstrated",
            "owner": "amal",
            "status": "TESTED",
        },
        {
            "id": "T03",
            "asset": "postgres/kafka ports",
            "scenario": "Services bound beyond localhost",
            "impact": "high",
            "likelihood": "low",
            "existing": "Compose ports observed on 127.0.0.1 only: 5433/5434/9092/8083/5000/8088/3000; Airflow API 127.0.0.1:8080",
            "proposed": "verify bind on every machine; no internet exposure",
            "owner": "amal",
            "status": "TESTED",
        },
        {
            "id": "T04",
            "asset": "kafka-connect",
            "scenario": "Compromised JDBC connector exfiltrates source DB",
            "impact": "high",
            "likelihood": "low",
            "existing": "isolated credentials in env; read-mostly source intent",
            "proposed": "least-privilege DB user for Connect; no config GET in collectors",
            "owner": "salma",
            "status": "PROPOSED",
        },
        {
            "id": "T05",
            "asset": "superset/grafana SQL",
            "scenario": "SQL injection / over-privileged BI user",
            "impact": "high",
            "likelihood": "medium",
            "existing": "bi_superset_reader and bi_grafana_reader LOGIN NOSUPERUSER; SELECT-only grants verified",
            "proposed": "parameterized SQL review of every dashboard dataset",
            "owner": "amal",
            "status": "TESTED",
        },
        {
            "id": "T06",
            "asset": "airflow bash tasks",
            "scenario": "Command injection via unsanitized params",
            "impact": "high",
            "likelihood": "low",
            "existing": "task_commands path checks; enum params on DAG",
            "proposed": "runtime parse tests; no shell interpolation of secrets",
            "owner": "amal",
            "status": "UNIT_TESTED",
        },
        {
            "id": "T07",
            "asset": "logs",
            "scenario": "Customer identifiers or secrets in logs",
            "impact": "medium",
            "likelihood": "medium",
            "existing": "BI db redacts password; catalog forbids sample IDs",
            "proposed": "log review checklist before demos",
            "owner": "amal",
            "status": "PROPOSED",
        },
        {
            "id": "T08",
            "asset": "silver/gold",
            "scenario": "Concurrent overwrite / mixed run_id publication",
            "impact": "medium",
            "likelihood": "medium",
            "existing": "Airflow max_active_runs=1; BI unique keys; exclusive ML dirs",
            "proposed": "publication_registry for run completeness",
            "owner": "collective",
            "status": "PROPOSED",
        },
        {
            "id": "T09",
            "asset": "ml artefacts",
            "scenario": "Tampering with predictions / metrics.json",
            "impact": "medium",
            "likelihood": "low",
            "existing": "dry-run validation hashes/structure checks in tracking",
            "proposed": "checksum manifest in governance catalog for demo runs",
            "owner": "amal",
            "status": "PROPOSED",
        },
        {
            "id": "T10",
            "asset": "volumes/checkpoints",
            "scenario": "Accidental docker compose down -v or disk full",
            "impact": "high",
            "likelihood": "medium",
            "existing": "docs forbid down -v; storage checks in sessions",
            "proposed": "backup policy for demo day; WSL disk quota watch",
            "owner": "amal",
            "status": "PROPOSED",
        },
        {
            "id": "T11",
            "asset": "dependencies/images",
            "scenario": "Vulnerable container tags / pip packages",
            "impact": "medium",
            "likelihood": "medium",
            "existing": "pinned tags in Compose (no latest for stack)",
            "proposed": "periodic CVE review — not executed this session",
            "owner": "amal",
            "status": "PROPOSED",
        },
        {
            "id": "T12",
            "asset": "grafana/superset",
            "scenario": "Dashboards expose public.raw or customer-level data",
            "impact": "high",
            "likelihood": "low",
            "existing": "Superset/Grafana datasources use reader roles; readers cannot SELECT public.raw",
            "proposed": "human UI review that dashboards remain aggregate-only",
            "owner": "amal",
            "status": "TESTED",
        },
    ]
