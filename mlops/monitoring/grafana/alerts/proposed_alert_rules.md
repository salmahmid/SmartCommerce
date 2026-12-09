# Proposed Grafana alert rules (NOT importable as-is)

Status: **PROPOSED** · **PROVISIONING VALIDATION PENDING**

Grafana 11.x supports file provisioning under `provisioning/alerting/`
([official docs](https://grafana.com/docs/grafana/latest/alerting/set-up/provision-alerting-resources/file-provisioning/)).
However, production-ready `data:` query models should be **exported from a live Grafana**
after SQL panels are validated. This file is therefore an explicit human specification,
**not** an operational import bundle.

Thresholds below are academic proposals — not collectively approved.

| ID | Condition (logical) | Proposed for | Notes |
| --- | --- | --- | --- |
| `sc_alert_connector_failed` | `connector_state = 'FAILED'` on latest `monitoring.streaming_health` | 1m | Distinct from Connect HTTP down |
| `sc_alert_task_failed` | `tasks_failed >= 1` | 1m | |
| `sc_alert_connect_unreachable` | `connect_reachable IS FALSE` for N consecutive observations | 3m | N PROPOSED = 3 |
| `sc_alert_collector_stale` | `max(observed_at)` older than 2 minutes while collector expected | 2m | Absence of data ≠ connector FAILED |
| `sc_alert_pipeline_snapshot_stale` | latest `pipeline_metrics.generated_at` older than 24h | 15m | Snapshot cadence ≠ dashboard refresh |
| `sc_alert_streaming_obs_stale` | latest `monitoring.streaming_health.observed_at` older than 3× collector interval (default 180s) | 2m | Align with COLLECTOR_INTERVAL_SECONDS |
| `sc_alert_quarantine_growth` | `quarantine_rows` increased vs previous snapshot | 15m | Quarantine ≠ automatic outage |
| `sc_alert_lag_high` | `consumer_lag > threshold` | — | **Disabled** while lag stays NULL |

## Semantic distinctions

- **No data** in Grafana ≠ service down (may be empty table / wrong time range).
- **Collection error** (`collection_status` in `timeout`/`error`) ≠ connector FAILED.
- **Business anomalies** (missing customer_id, cancellation candidates) stay in Silver and are **not** alerts for pipeline crash by default.
- Never alert on simulated metrics.

No email/Slack contact points are configured in this repository.
