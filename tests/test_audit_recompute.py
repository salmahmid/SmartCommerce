import json

import pytest

from data_engineering.audit.audit_online_retail import run_audit
from data_engineering.common.paths import ANOMALY_PROFILE, AUDIT_SUMMARY, SOURCE_XLSX


@pytest.mark.slow
def test_recomputed_audit_matches_the_published_report(tmp_path):
    official = json.loads(AUDIT_SUMMARY.read_text(encoding="utf-8"))
    profile_path = tmp_path / "anomaly_profile.json"
    recomputed = run_audit(SOURCE_XLSX, tmp_path, profile_path=profile_path)
    assert recomputed == official
    profile = json.loads(profile_path.read_text(encoding="utf-8"))
    committed = json.loads(ANOMALY_PROFILE.read_text(encoding="utf-8"))
    assert profile == committed
    assert (
        profile["cancelled_and_negative_quantity"]
        + profile["cancelled_and_non_negative_quantity"]
        == official["cancelled_invoice_lines"]
    )
    assert (
        profile["cancelled_and_negative_quantity"]
        + profile["negative_quantity_without_cancellation_marker"]
        == official["negative_quantities"]
    )
