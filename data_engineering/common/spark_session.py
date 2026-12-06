from pathlib import Path

from data_engineering.common.runtime import configure_process_env


def build_spark(
    app_name: str,
    warehouse_dir: Path | None = None,
    extra_packages: list[str] | None = None,
):
    """Local Spark session with the Delta Lake jar that matches PySpark.

    ``delta-spark`` 4.4.1 selects ``delta-spark_<spark minor>_2.13``.
    With PySpark 4.1.0 that coordinate is ``io.delta:delta-spark_4.1_2.13:4.4.1``.
    """
    configure_process_env()
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        active.stop()

    builder = (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.driver.memory", "2g")
        .config(
            "spark.databricks.delta.properties.defaults.columnMapping.mode",
            "name",
        )
        .config("spark.databricks.delta.properties.defaults.minReaderVersion", "2")
        .config("spark.databricks.delta.properties.defaults.minWriterVersion", "5")
    )
    if warehouse_dir is not None:
        warehouse_dir.mkdir(parents=True, exist_ok=True)
        builder = builder.config("spark.sql.warehouse.dir", str(warehouse_dir))
        builder = builder.config("spark.local.dir", str(warehouse_dir / "local"))
    session = configure_spark_with_delta_pip(
        builder, extra_packages=extra_packages
    ).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session
