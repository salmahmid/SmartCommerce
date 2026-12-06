"""PROPOSED Airflow DAG for Amal.

This file is not deployed and it is not part of a shared Docker Compose.
Amal sets the Airflow Variable ``smartcommerce_root`` to the checkout path
before enabling the DAG. The schedule is a proposal.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

ROOT = "{{ var.value.smartcommerce_root }}"

with DAG(
    dag_id="smartcommerce_lambda_pipeline",
    description="PROPOSED: batch Bronze, available stream, Silver, Gold, metrics",
    start_date=datetime(2026, 12, 6),
    schedule=None,
    catchup=False,
    tags=["smartcommerce", "proposed", "data-engineering"],
) as dag:
    env = f"cd {ROOT} && source scripts/env.sh"
    bronze = BashOperator(
        task_id="bronze_batch",
        bash_command=f"{env} && scripts/02_bronze_batch.sh",
    )
    simulate = BashOperator(
        task_id="simulate_synthetic_events",
        bash_command=f"{env} && scripts/03_simulate.sh",
    )
    stream = BashOperator(
        task_id="bronze_stream_available_now",
        bash_command=f"{env} && scripts/04_bronze_stream.sh",
    )
    silver = BashOperator(
        task_id="silver_reconcile_and_gx",
        bash_command=f"{env} && scripts/05_silver.sh",
    )
    gold = BashOperator(
        task_id="gold_order_line_interface",
        bash_command=f"{env} && scripts/06_gold.sh",
    )
    metrics = BashOperator(
        task_id="publish_aggregate_metrics",
        bash_command=f"{env} && scripts/07_metrics.sh",
    )
    bronze >> silver
    simulate >> stream >> silver
    silver >> gold >> metrics
