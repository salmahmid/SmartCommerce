# SmartCommerce monitoring (Amal)

Status:

- Pipeline metrics publisher (`publish_metrics.py`): **TESTED** live historical snapshot `2026-12-12T22:43:00Z`
- Streaming health collector / publisher / schema: **IMPLEMENTED** (files)
- Grafana dashboards JSON: **IMPLEMENTED** · dry-run validated offline
- Live Grafana / Kafka / Connect / Postgres: **RUNTIME VALIDATED** on Amal 3.20 (collector host loop, not a new collector image)
- Grafana image `12.4.17`: **D-011**

## Architecture

```text
Airflow / scripts                     Collector (15s proposed)
   │                                      │
   ▼                                      ▼
reports/ops/pipeline_metrics.json    Connect REST (read-only) + Kafka TCP
   │                                      │
   ▼                                      ▼
public.pipeline_metrics              monitoring.streaming_health
   │                                      │
   └──────────────┬───────────────────────┘
                  ▼
         Grafana (PostgreSQL datasource uid=smartcommerce-bi)
         Dashboards: Pipeline Quality · Streaming Operations
```

PostgreSQL is the Grafana datasource (no Prometheus in this phase) because:

- Quality snapshots and operational rows already target Postgres.
- Team RAM/disk limits discourage an extra metrics stack before collective approval.
- This is **not** a claim that real-time monitoring is operational.

## Snapshot vs periodic collection

| Kind | Source | Cadence | Table |
| --- | --- | --- | --- |
| Quality snapshot | End of pipeline / Airflow | Per run | `public.pipeline_metrics` |
| Streaming ops | `collector.py` | Proposed 15s | `monitoring.streaming_health` |

Grafana **refresh** (e.g. 15s) only re-queries Postgres. It does **not** by itself collect Kafka metrics.

## Lag measurement strategy

Spark Structured Streaming progress lives in **checkpoints**, not classic consumer-group lag.

Until Salma collectively approves an instrumentation export (e.g. StreamingQueryProgress / processed offsets):

- `consumer_lag` = **NULL**
- `last_ingestion_at` = **NULL**
- `kafka_protocol_healthy` = **NULL** (no Kafka Python client installed)
- `kafka_tcp_reachable` may be true/false from TCP only

**Do not** compute fake lag as `kafka_messages - bronze_rows`.

## Commands

### Dry-run dashboards + historical metrics

```bash
python -m mlops.monitoring.grafana.validate_dashboards \
  --metrics reports/ops/pipeline_metrics.json \
  --dry-run
```

### Collector (host publication venv)

```bash
export PYTHONPATH="$PWD"
~/.venvs/smartcommerce-mlops-publish/bin/python -m mlops.monitoring.collector \
  --mode observe \
  --connect-url http://127.0.0.1:8083 \
  --kafka-bootstrap 127.0.0.1:9092 \
  --connector-name smartcommerce-transactions-raw \
  --max-iterations 1

bash mlops/infrastructure/scripts/collector_local.sh publish
bash mlops/infrastructure/scripts/collector_local_stop.sh
```

Observed fields stay NULL when not instrumented: `kafka_protocol_healthy`, `consumer_lag`, `last_ingestion_at`. Streaming Operations **No data** uses a gray first threshold.

Grafana Stat `lastNotNull` ignores non-numeric fields. Boolean, text and timestamp columns therefore looked like **No data** even when `/api/ds/query` returned `true`, `RUNNING` and a real `observed_at`. The provisioned dashboard now reduces those four panels as numeric codes or epoch milliseconds, with mappings `Yes / UP` and `RUNNING`. `NULL` stays `NULL`.

## Compose integration needed later (do not apply in 3.10)

Documented patch for the next integration session:

1. Keep datasource mount: `mlops/infrastructure/grafana/provisioning` → `/etc/grafana/provisioning` (existing).
2. **Additionally** mount:
   - `mlops/monitoring/grafana/dashboards` → `/var/lib/grafana/dashboards/smartcommerce:ro`
   - `mlops/monitoring/grafana/provisioning/dashboards/dashboards.yml` into provisioning dashboards path
   - `mlops/monitoring/grafana/provisioning/alerting` only after real exported rules exist
3. Apply `streaming_health_schema.sql` once (collective OK) without recreating volumes destructively.
4. Do **not** add a second Postgres datasource file.

## Coordination with Salma

- Connector name: `smartcommerce-transactions-raw`
- Connect status API: `GET /connectors/{name}/status` (read-only)
- Any Spark checkpoint metrics export requires her validation before changing `ingest_kafka.py`
