"""INT-01 — historical Bronze Streaming isolation (no Spark, no deletes)."""

from __future__ import annotations

from pathlib import Path

import pytest

from mlops.orchestration.preflight import (
    PreflightError,
    check_historical_bronze_stream_isolation,
    check_pipeline,
    is_existing_delta_table,
)


def test_empty_dir_is_not_delta(tmp_path: Path) -> None:
    stream = tmp_path / "retail_stream"
    stream.mkdir()
    assert is_existing_delta_table(stream) is False
    result = check_historical_bronze_stream_isolation(stream)
    assert result["action"] == "allow_historical"
    assert result["is_delta_table"] is False


def test_absent_path_allows_historical(tmp_path: Path) -> None:
    stream = tmp_path / "missing"
    result = check_historical_bronze_stream_isolation(stream)
    assert result["action"] == "allow_historical"
    assert result["path_exists"] is False


def test_empty_delta_log_is_not_table(tmp_path: Path) -> None:
    stream = tmp_path / "retail_stream"
    (stream / "_delta_log").mkdir(parents=True)
    assert is_existing_delta_table(stream) is False
    check_historical_bronze_stream_isolation(stream)


def test_delta_log_with_file_fails_historical(tmp_path: Path) -> None:
    stream = tmp_path / "retail_stream"
    log = stream / "_delta_log"
    log.mkdir(parents=True)
    (log / "00000000000000000000.json").write_text("{}", encoding="utf-8")
    assert is_existing_delta_table(stream) is True
    with pytest.raises(PreflightError, match="Historical mode refused"):
        check_historical_bronze_stream_isolation(stream)
    # Non-destructive: table still present
    assert (log / "00000000000000000000.json").is_file()


def test_check_pipeline_historical_enforces_isolation(tmp_path: Path) -> None:
    stream = tmp_path / "bronze_stream"
    log = stream / "_delta_log"
    log.mkdir(parents=True)
    (log / "000.json").write_text("{}", encoding="utf-8")
    with pytest.raises(PreflightError, match="Bronze Streaming"):
        check_pipeline(
            "historical",
            "dry-run",
            "amal-isolation-test",
            bronze_stream=stream,
        )


def test_check_pipeline_kafka_skips_isolation(tmp_path: Path) -> None:
    stream = tmp_path / "bronze_stream"
    log = stream / "_delta_log"
    log.mkdir(parents=True)
    (log / "000.json").write_text("{}", encoding="utf-8")
    result = check_pipeline(
        "kafka",
        "dry-run",
        "amal-kafka-isolation",
        bronze_stream=stream,
    )
    assert result["bronze_stream_isolation"] is None
    assert any("kafka mode preserves" in n for n in result["notes"])


def test_historical_allow_when_clean(tmp_path: Path) -> None:
    stream = tmp_path / "clean"
    result = check_pipeline(
        "historical",
        "dry-run",
        "amal-hist-clean",
        bronze_stream=stream,
    )
    assert result["bronze_stream_isolation"]["action"] == "allow_historical"
