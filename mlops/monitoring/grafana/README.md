# Grafana dashboards — SmartCommerce monitoring

| Dashboard | UID | File | Refresh | Default time |
| --- | --- | ---: | ---: | --- |
| SmartCommerce — Pipeline Quality | `sc-pipeline-quality` | `dashboards/pipeline_quality.json` | 5m | now-90d → now |
| SmartCommerce — Streaming Operations | `sc-streaming-ops` | `dashboards/streaming_operations.json` | 60s (aligned with collector default; demo-15s optional) | now-1h → now |

Datasource UID (shared): **`smartcommerce-bi`** (`bi_grafana_reader`)
Classic Grafana JSON · `schemaVersion` 39 · **RUNTIME VALIDATED** on **Grafana 12.4.17** (Amal, 2026-12-09, D-011). Streaming Operations received live collector rows on 2026-12-12; **No data** first threshold is gray. Connect HTTP, connector state, Kafka TCP and last observation time are reduced as numeric Stat values (3.20.B).
## Pipeline Quality panels

1–8 Instant counters (latest `generated_at`)
9 Layer volumes timeseries
10 Both-path reconciliation timeseries
11 % unidentified customers
12 % cancellation candidates
13 Snapshot freshness (hours)
14 Quarantine rate = quarantine / (silver + quarantine)

## Streaming Operations panels

Connect reachability, connector state, task counts, Kafka TCP vs protocol health, lag (NULL), observation time, freshness, collection errors, state/task timeseries, last ingestion (NULL), limits note.

## Offline validation

```bash
python -m mlops.monitoring.grafana.validate_dashboards \
  --metrics reports/ops/pipeline_metrics.json \
  --dry-run
```
