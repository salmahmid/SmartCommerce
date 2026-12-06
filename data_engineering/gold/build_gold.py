import argparse
from pathlib import Path

from data_engineering.common.paths import GOLD_FACT, SILVER
from data_engineering.common.schema import GOLD_FACT_COLUMNS


def build_gold(spark, silver_path: Path, gold_path: Path) -> int:
    """Project accepted Silver lines. No business aggregation is computed here."""
    if not (silver_path / "_delta_log").is_dir():
        raise FileNotFoundError(silver_path)
    silver = spark.read.format("delta").load(str(silver_path))
    missing = [column for column in GOLD_FACT_COLUMNS if column not in silver.columns]
    if missing:
        raise ValueError(f"Silver is missing Gold interface columns: {missing}")
    fact = silver.select(*GOLD_FACT_COLUMNS)
    gold_path.parent.mkdir(parents=True, exist_ok=True)
    (
        fact.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(gold_path))
    )
    return fact.count()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Publish the Gold order-line interface")
    parser.add_argument("--silver", type=Path, default=SILVER)
    parser.add_argument("--gold", type=Path, default=GOLD_FACT)
    args = parser.parse_args(argv)

    from data_engineering.common.spark_session import build_spark

    spark = build_spark("smartcommerce-gold")
    try:
        count = build_gold(spark, args.silver, args.gold)
    finally:
        spark.stop()
    print({"gold_fact_rows": count})


if __name__ == "__main__":
    main()
