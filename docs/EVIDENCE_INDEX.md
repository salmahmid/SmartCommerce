# SmartCommerce — index des preuves de validation

**Membre :** Amal · **Date :** 13 décembre 2026 · **Étape :** 3.21

Les preuves volumineuses restent locales. `data/tmp/` est ignoré par Git. Les originaux sous `/tmp` n'ont pas été supprimés.

## Copies durables locales

Dossier : `data/tmp/amal-3-21-evidence/`

- copie de `/tmp/sc_3_20c/` (`baseline_before_isolated2.json`, `kafka_demo_preview.txt`, `ram_samples.txt`)
- extraits JSON des runs historiques et Kafka
- extraits du scénario Lambda isolé

## Orchestration

| Preuve | Emplacement | Statut |
| --- | --- | --- |
| DAG historique live | Airflow run `amal-airflow-3-20-hist-live2` ; `data/tmp/airflow_runs/amal-airflow-3-20-hist-live2/` | success |
| DAG Kafka dry-run | Airflow run `amal-airflow-3-20c-kafka-isolated2` ; `data/tmp/airflow_runs/amal-airflow-3-20c-kafka-isolated2/` | success |
| DAG Kafka en échec conservé | `amal-airflow-3-20c-kafka-isolated` | failed, non supprimé |
| Faux succès initial | `manual__2026-12-12T22:25:03.055169+00:00` | conservé, non retenu comme succès validé |

## Lambda, qualité, Kafka

| Preuve | Emplacement |
| --- | --- |
| Lambda isolé Amal 3.20 | `data/tmp/amal_3_20_lambda/wrapper_summary.json`, `.../amal_observed/` |
| Lambda Salma 6 décembre | `reports/ops/lambda_scenario_observed.json`, `reports/ops/lambda_scenario_gx.json` |
| GX historique | `data/tmp/airflow_runs/amal-airflow-3-20-hist-live2/gx_silver_entry.json` |
| GX Kafka isolé | `data/tmp/airflow_runs/amal-airflow-3-20c-kafka-isolated2/gx_silver_entry.json` |
| GX Silver historique versionné | `reports/quality/gx_silver_entry.json` |
| Métriques pipeline historiques versionnées | `reports/ops/pipeline_metrics.json` |
| Logs Bronze Kafka / preview | `data/tmp/amal-3-21-evidence/sc_3_20c/kafka_demo_preview.txt` |
| Checkpoint isolé | `data/tmp/airflow_runs/amal-airflow-3-20c-kafka-isolated2/checkpoints/retail_kafka` |

## Publications et ML

| Preuve | Emplacement / valeur |
| --- | --- |
| Cube BI | PostgreSQL `bi.sales_cube` : 1780 + 1780 |
| Prédictions BI | PostgreSQL `bi.ml_predictions` : 321 + 321 |
| Prévision | PostgreSQL `bi.next_day_forecast` : 2011-12-09, 70285.66812508549, `random_forest` |
| Métriques ML | `data/tmp/airflow_runs/amal-airflow-3-20-hist-live2/ml/metrics.json` |
| MLflow | `http://127.0.0.1:5000` experiment `smartcommerce-sales-forecast`, 8 runs FINISHED |
| Artefacts Soumia reproduits | `data/tmp/amal_run_5hSVrqrl/` |

## Interfaces et tests

| Preuve | Accès |
| --- | --- |
| Superset | `http://127.0.0.1:8088` — captures Windows non présentes comme fichiers du dépôt |
| Grafana Pipeline Quality | `http://127.0.0.1:3000/d/sc-pipeline-quality` |
| Grafana Streaming Operations | `http://127.0.0.1:3000/d/sc-streaming-ops` — captures session 13 décembre fournies par Amal dans le chat ; fichiers Windows d'origine non versionnés |
| Catalogue HTML | `mlops/governance/ui/index.html` |
| Tests MLOps légers | `tests/test_mlops_*.py` |
| Commits GitHub | `feature/amal-mlops-bi` : `ada2216`, `c8e48ad`, `6513854`, `1422af8`, `3d1bbfc` |

## Captures

Les captures Windows ne sont pas dans le dépôt. Ne pas les inventer. Les images reçues pendant les sessions Cursor restent hors Git.

Captures catalogue encore demandées à Amal : accueil, inventaire, lineage, ownership, classification.
