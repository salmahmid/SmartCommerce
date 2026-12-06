import json
from pathlib import Path

import great_expectations as gx
import great_expectations.expectations as gxe

from data_engineering.common.schema import RULE_SET_VERSION

STRUCTURAL_COLUMNS = [
    "Invoice",
    "StockCode",
    "Quantity",
    "Price",
    "InvoiceDate",
    "Country",
    "_source_row_id",
]


def structural_suite():
    suite = gx.ExpectationSuite(name="silver_entry_structural")
    for column in STRUCTURAL_COLUMNS:
        suite.add_expectation(gxe.ExpectColumnValuesToNotBeNull(column=column))
    return suite


def _expectation_summary(item: object) -> dict:
    config = getattr(item, "expectation_config", None)
    stats = getattr(item, "result", {}) or {}
    expectation_type = None
    column = None
    if config is not None:
        expectation_type = getattr(config, "type", None) or getattr(
            config, "expectation_type", None
        )
        kwargs = getattr(config, "kwargs", {}) or {}
        column = kwargs.get("column")
    return {
        "success": bool(getattr(item, "success", False)),
        "expectation_type": expectation_type,
        "column": column,
        "element_count": stats.get("element_count"),
        "unexpected_count": stats.get("unexpected_count"),
        "missing_count": stats.get("missing_count"),
    }


def summarize_validation(result: object) -> dict:
    """Keep counts only. Unexpected value samples can contain invoice ids."""
    children = getattr(result, "results", None)
    expectations = [_expectation_summary(item) for item in children] if children else []
    if not expectations and hasattr(result, "expectation_config"):
        expectations = [_expectation_summary(result)]
    return {
        "success": bool(getattr(result, "success", False)),
        "rule_set_version": RULE_SET_VERSION,
        "engine": "great_expectations",
        "expectations": expectations,
    }


def validate_spark_frame(spark_df) -> dict:
    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_spark(name="silver_entry_spark")
    asset = data_source.add_dataframe_asset(name="reconciled_retail")
    batch_definition = asset.add_batch_definition_whole_dataframe("whole")
    suite = context.suites.add(structural_suite())
    validation = context.validation_definitions.add(
        gx.ValidationDefinition(
            name="silver_entry_structural",
            data=batch_definition,
            suite=suite,
        )
    )
    result = validation.run(
        batch_parameters={"dataframe": spark_df},
        result_format="BASIC",
    )
    return summarize_validation(result)


def write_gx_report(payload: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=4, ensure_ascii=False), encoding="utf-8")
