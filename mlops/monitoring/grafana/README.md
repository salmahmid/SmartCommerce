# Grafana dashboards — SmartCommerce monitoring

| Dashboard | UID | File | Refresh | Default time |
| --- | --- | ---: | ---: | --- |
| SmartCommerce — Pipeline Quality | `sc-pipeline-quality` | `dashboards/pipeline_quality.json` | 5m | now-90d → now |
| SmartCommerce — Streaming Operations | `sc-streaming-ops` | `dashboards/streaming_operations.json` | 60s (aligned with collector default; demo-15s optional) | now-1h → now |

Datasource UID (shared): **`smartcommerce-bi`**  
Classic Grafana JSON · `schemaVersion` 39 · compatible intent for candidate **Grafana 11.2.0** (**PROVISIONING VALIDATION PENDING**).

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
