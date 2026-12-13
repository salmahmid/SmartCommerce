"""Airflow/WSL Kafka Bronze ingest using already-cached Spark Kafka jars.

Salma ``ingest_kafka`` requests ``spark-sql-kafka`` via Maven ``extra_packages``.
On this WSL host Maven is unreachable, so Ivy cannot resolve that coordinate
even when the jars already exist under ``~/.local/share/smartcommerce-spark-jars``.
This wrapper leaves Salma ingest logic unchanged: it supplies the local jars
and disables Maven package resolution for the Spark session only.
"""

from __future__ import annotations

import os
from pathlib import Path

from data_engineering.streaming.ingest_kafka import DEFAULT_TOPIC


def jar_list(jars_dir: Path) -> str:
    jars = sorted(jars_dir.glob("*.jar"))
    if not jars:
        raise RuntimeError(f"No Spark Kafka jars in {jars_dir}")
    return ",".join(str(path) for path in jars)


def configure_local_kafka_jars(jars_dir: Path | None = None) -> Path:
    jars_dir = Path(jars_dir) if jars_dir is not None else (
        Path.home() / ".local" / "share" / "smartcommerce-spark-jars"
    )
    os.environ["PYSPARK_SUBMIT_ARGS"] = f"--jars {jar_list(jars_dir)} pyspark-shell"
    os.environ.setdefault("JAVA_HOME", "/usr/lib/jvm/java-17-openjdk-amd64")

    from data_engineering.common import spark_session

    original = spark_session.build_spark

    def build_spark_without_maven(app_name, warehouse_dir=None, extra_packages=None):
        return original(app_name, warehouse_dir=warehouse_dir, extra_packages=None)

    spark_session.build_spark = build_spark_without_maven  # type: ignore[assignment]
    return jars_dir


def main(argv: list[str] | None = None) -> None:
    configure_local_kafka_jars()
    from data_engineering.streaming.ingest_kafka import main as ingest_main

    ingest_main(argv)


if __name__ == "__main__":
    main()
