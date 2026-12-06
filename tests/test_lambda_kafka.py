import json
import os
import subprocess
import sys

import pytest

from data_engineering.common.paths import LAMBDA_OBSERVED

pytestmark = pytest.mark.kafka


def test_live_lambda_scenario_matches_the_expected_counts():
    """Requires the isolated stack from scripts/09_lambda_demo.sh.

    The scenario process has its own Spark session, so this test does not
    replace the session used by the other tests.
    """
    if os.environ.get("SMARTCOMMERCE_RUN_KAFKA") != "1":
        pytest.skip(
            "BLOCKED: SMARTCOMMERCE_RUN_KAFKA is not set. "
            "The live Kafka Connect scenario was not executed."
        )
    completed = subprocess.run(
        [sys.executable, "-m", "data_engineering.streaming.lambda_scenario"],
        check=False,
        text=True,
        capture_output=True,
    )
    assert LAMBDA_OBSERVED.is_file(), completed.stderr
    payload = json.loads(LAMBDA_OBSERVED.read_text(encoding="utf-8"))
    assert completed.returncode == 0, payload.get("error") or completed.stderr
    assert payload["mismatches"] == {}
    assert payload["evidence"]["historical_tables_unchanged"] is True
    assert payload["evidence"]["jdbc_plugin_present"] is True
    assert payload["evidence"]["checkpoint_offsets_present"] is True
