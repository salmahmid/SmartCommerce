# SmartCommerce — MLOps Integration Audit (Étape 3.12)

**Author:** Amal · **Date:** 2026-12-09 · **Branch:** `feature/amal-mlops-bi`
**Scope:** Static consolidation only — no Docker pull/build/up, no Spark, no live DB.

Status legend used below:

| Status | Meaning |
| --- | --- |
| FIXED AND UNIT TESTED | Code + unit tests in this session |
| STATIC VALIDATED | Compose/config/docs checked without runtime |
| PROPOSED | Needs collective approval |
| BUILD PENDING | Image/recipe exists but not built |
| RUNTIME VALIDATION PENDING | Needs real services |
| BLOCKED | Cannot complete without external decision or Salma/Soumia change |

## INT-01 … INT-12

| ID | Description | Priority | Cause | Files | Correction | Tests | Status | Collective? | Runtime? |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| INT-01 | Historical mode ambiguous if Bronze Streaming Delta exists | P0 | Silver auto-reconciles stream when present | `mlops/orchestration/preflight.py`, tests | Fail-closed preflight; never delete/move/reset | `test_mlops_historical_isolation.py` | FIXED AND UNIT TESTED | No (behaviour Amal-owned) | Yes (full DAG) |
| INT-02/03 | Airflow/Spark runtime recipe bind-mount wiped venv; JAVA_HOME arch drift | P0 | `.venv` under `/opt/smartcommerce` | `Dockerfile.runtime`, Compose env | Venv at `/opt/sc-runtime/.venv` + symlink helper; dual-env documented | infrastructure + integration | STATIC VALIDATED / BUILD PENDING | Yes (image pin) | Yes (build+import) |
| INT-04 | Monitoring schema not wired to BI init | P1 | Schema file orphaned | postgres init `03_*`, `monitoring-schema-init` service | Non-destructive apply to **BI** DB only | integration contracts | STATIC VALIDATED | Yes (apply SQL) | Yes |
| INT-05 | Grafana did not mount monitoring dashboards | P1 | Only infrastructure provisioning mounted | `docker-compose.yml`, dashboard provider | Split mounts: datasources + dashboards JSON | integration + grafana tests | STATIC VALIDATED | No | Yes (Grafana start) |
| INT-06 | Reader roles vs BI writer / JDBC | P1 | Apps shared writer; proposed SQL gated | `proposed_roles.sql`, `apply_proposed_roles.sh`, profile `governance-roles` | Conditional apply; keep Salma JDBC user | governance + integration | PROPOSED | **Yes** | Yes |
| INT-07 | Superset bootstrap API unconfirmed | P1 | REST adapter not proven on 4.0.2 | `bootstrap_dashboards.py`, `MANUAL_BOOTSTRAP.md` | Manual UI procedure; adapter stays pending | existing superset tests | PROPOSED / RUNTIME PENDING | Yes | Yes |
| INT-08 | pip install at every container start | P1 | Lean MLflow/Superset images | `Dockerfile.mlflow`, `Dockerfile.superset`, entrypoints | Bake driver in recipe; pip opt-in flags | integration | STATIC FIXED / BUILD PENDING | Yes | Yes |
| INT-09 | Collector not in Compose | P2 | Module-only | `streaming-health-collector` profile `collector` | Optional service; no Spark; interval ≥60s default | integration | STATIC VALIDATED / BUILD PENDING | Yes (enable profile) | Yes |
| INT-10 | Concurrency / resume | P1 | Parallel runs risk exclusive dirs | DAG flags already 1/1; `run_lock.py` | Advisory lock + docs; never auto-delete runs | `test_mlops_run_lock.py` | FIXED AND UNIT TESTED | No | Yes (multi-worker) |
| INT-11 | Versions / security | P1 | Pins are PROPOSED | `versions.md` | Document risks; no silent upgrades; no CVE claim | n/a | PROPOSED | **Yes** | Scan pending |
| INT-12 | Git inventory before save | P2 | Large uncommitted MLOps tree | audit section below | Inventory + commit split proposal only | n/a | STATIC VALIDATED | Yes (commit plan) | n/a |

## Architecture notes after consolidation

- Profiles: `streaming`, `orchestration`, `mlops`, `bi`, `monitoring`, `collector`, `governance-roles`
- Shared `postgres` always on; BI monitoring schema via init + oneshot
- Grafana mounts real JSON dashboards (`sc-pipeline-quality`, `sc-streaming-ops`) with datasource UID `smartcommerce-bi`
- Airflow/Spark: dual Python env strategy — Airflow image Python + `/opt/sc-runtime/.venv` for Spark/GX/BI
- MLflow/Superset: prefer baked images; `*_ALLOW_PIP_AT_START=true` bridge only

## Git inventory (INT-12) — do not commit in this session

**Candidate adds (MLOps + Amal docs/tests):**

- `mlops/**` (all Amal modules)
- `docker-compose.yml`, `.env.example`
- `docs/MLOPS_*.md`, `docs/MLOPS_INTEGRATION_AUDIT.md`, `docs/MLOPS_RUNTIME_CHECKLIST.md`
- `tests/test_mlops_*.py`

**Must remain untracked / ignored:**

- `.env`, secrets, private keys
- `data/**` Delta/Parquet/checkpoints, `data/tmp/**` run dirs (except empty placeholders if any)
- `.venv/`, `__pycache__/`, `.pytest_cache/`
- model binaries, large logs, personal notes

**Proposed commit split (future):**

1. Infrastructure Compose + env example + Dockerfiles recipes
2. Orchestration / Airflow DAG + preflight/lock
3. BI + monitoring publish
4. MLflow tracking helpers
5. Superset specs + Grafana dashboards
6. Governance catalog
7. Tests + audit/checklist docs

## Decisions requiring collective validation

1. Airflow 2.9.2 pin remains PROPOSED — **MLflow 3.18.1 (D-009), Superset 4.1.2 (D-010), Grafana 12.4.17 (D-011)** collectively approved 2026-12-09
2. Applying `streaming_health` schema — schema present; live collector still 3.20
3. Switching Grafana/Superset to dedicated reader identities — **applied** (`bi_superset_reader`, `bi_grafana_reader`)
4. Building and adopting `Dockerfile.runtime` / `.collector` — **`Dockerfile.mlflow` + `Dockerfile.superset` built & used** (Amal)
5. Enabling `collector` profile in demos

## Runtime update after 3.18–3.21

The 3.12 audit above remains the static consolidation record. Later runtime facts on Amal:

- Grafana 12.4.17, Superset 4.1.2 and MLflow 3.18.1 were started and used.
- Airflow 3.4.1 hybrid WSL executed the historical live DAG and the Kafka isolated dry-run DAG.
- Reader roles were applied. Salma JDBC rights were not changed.
- Host collector publishes `monitoring.streaming_health`. Compose collector image remains unbuilt.
- Runtime image `Dockerfile.runtime` remains unbuilt.

## Explicit non-claims

- Runtime image is **not** declared compatible (build/import pending).
- Versions are **not** declared secure (no scan).
- Concurrency is **not** impossible outside the advisory lock.
- Collective delivery / merge to `main` is **not** declared.

## FIX-01 … FIX-07 (étape 3.14 — post-push hardening)

| ID | Problème | Correction | Fichiers | Test | Résultat | Limite | Collective? | Runtime? |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| FIX-01 | Symlink `.venv` sur bind mount / réutilisation venv hôte | Venv image-only `/opt/sc-runtime/.venv` ; `runtime_python.sh` ; DAG invoque modules sans `scripts/env.sh` | `Dockerfile.runtime`, `runtime_python.sh`, DAG, `task_commands`, `runtime_python.py` | `test_mlops_runtime_python.py` | FIXED AND UNIT TESTED | BUILD PENDING | Non | Oui (build image) |
| FIX-02 | `run_lock` non acquis / non conservé sur le DAG | `--acquire-lock --persist-lock` au preflight ; `release_run_lock` ALL_DONE | `run_lock.py`, `preflight.py`, DAG, `pipeline_plan` | `test_mlops_run_lock.py` | FIXED AND UNIT TESTED | Pas de preuve multi-worker Airflow réel | Non | Oui (DAG live) |
| FIX-03 | Collector actif ≠ écriture PG | Modes `plan-only` / `observe` / `publish` ; Compose `COLLECTOR_PUBLISH` | `collector.py`, Compose | readiness + plan-only | FIXED AND UNIT TESTED | Publish non exécuté ici | Oui (activer publish) | Oui |
| FIX-04 | Refresh Grafana 15s vs collect 60s | Streaming refresh **60s** ; qualité **5m** ; alerte fraîcheur 3× interval | dashboards JSON, README, alerts | readiness | STATIC VALIDATED | Demo-15s optionnel | Oui (seuils) | Oui |
| FIX-05 | Grafana/Superset vs `bi_writer` | `.env.example` documente readers ; Compose fallback `bi_writer` ; rôles gated | `.env.example`, proposed roles | readiness | PROPOSED | Roles non appliqués | **Oui** | Oui |
| FIX-06 | Risques transverses Compose | Tests readiness : mounts, pip, privileged, URLs | `test_mlops_runtime_readiness.py` | readiness | STATIC VALIDATED | Pas de CVE/scan | Non | Oui |
| FIX-07 | Docs | Tableau FIX + checklist | `docs/MLOPS_*.md` | lecture | STATIC VALIDATED | — | — | — |

**Portée réelle du verrou (FIX-02) :** fichier sous `data/tmp/.smartcommerce_mlops_run.lock`, acquis au preflight (`persist=True`), libéré uniquement par `release-lock` si `run_id` correspond. `max_active_runs=1` / `max_active_tasks=1` restent la garde Airflow. Scripts manuels Salma/Soumia **non** couverts. Verrou résiduel après crash → retrait manuel.

## Étape 3.20 — runtime Amal (2026-12-12)

| Sujet | Résultat | Limite |
| --- | --- | --- |
| Airflow 3.4.1 WSL | Scheduler, API, DAG processor sains ; DAG 28 tâches | Triggerer non démarré (aucun opérateur deferrable) |
| DAG historique isolé live | `amal-airflow-3-20-hist-live2` success ; 24 success / 4 skipped | Branche Kafka du DAG exécutée ensuite en 3.20.C, run isolé dry-run |
| Faux succès initial | Run `manual__2026-12-12T22:25:03...` marqué success malgré `bronze_batch` failed | Corrigé : JAVA_HOME réel + `execution_join` NONE_FAILED |
| Kafka / Connect / JDBC | Broker healthy, connector RUNNING, 1 task, topic offsets 7 | Collecteur ne mesure pas lag / protocol / last_ingestion |
| Lambda isolé | mismatches `{}`, checkpoints, GX accepted true / reconciled false attendu | Données démo non publiées dans Superset historique |
| Grafana Streaming | `/api/ds/query` RUNNING, tasks 1/0, NULL conservés ; No data gris | Alertes non activées |

Modules Salma/Soumia non modifiés. Publications `amal-historical-validation` conservées.

## Étape 3.20.B — panels Grafana et faux succès Airflow

| Sujet | Constat | Correction |
| --- | --- | --- |
| Stat No data | `/api/ds/query` renvoyait booléen / texte / timestamp ; Stat `lastNotNull` ne réduit que les champs numériques | SQL numériques + mappings `Yes / UP` / `RUNNING` ; `NULL` conservé |
| Faux succès initial | Run `manual__2026-12-12T22:25:03...` success malgré `bronze_batch` failed | `execution_join` `NONE_FAILED` ; run retenu `amal-airflow-3-20-hist-live2` |
| Triggerer | health `unhealthy` | Non requis : aucun opérateur deferrable dans `smartcommerce_e2e` |
| DAG Kafka complet | Non exécuté | Prérequis documentés ; run non déclenché en 3.20.B |

## Étape 3.20.C — DAG Kafka isolé dry-run

| Sujet | Constat | Correction / résultat |
| --- | --- | --- |
| Premier run Kafka | `amal-airflow-3-20c-kafka-isolated` failed à `bronze_kafka` ; Ivy/Maven `NoRouteToHostException` | Run d’échec conservé |
| Jars locaux | `~/.local/share/smartcommerce-spark-jars` déjà présents | Wrapper MLOps `run_ingest_kafka_local` ; modules Salma inchangés |
| Run retenu | `amal-airflow-3-20c-kafka-isolated2` success ; 26 success / 2 skipped / 0 failed ; 24 min 22 s | `bronze_kafka` a lu 7 événements ; checkpoint offsets `0 → 7` |
| Isolation | Delta/checkpoint sous `data/tmp/airflow_runs/amal-airflow-3-20c-kafka-isolated2/` | Lac historique 1067371 / 0 quarantaine inchangé |
| Dry-run | BI/MLflow/monitoring : `DRY-RUN OK`, aucune connexion d’écriture | Publications historiques 1780/321/1 et 8 runs MLflow conservés |
| GX | accepted true ; reconciled false | Contrôles non désactivés |

Modules Salma/Soumia non modifiés. Le dry-run n’est pas une publication live.

### 3.15.A — Faux succès DAG / feuille ALL_DONE

| | |
| --- | --- |
| **Défaut** | `release_run_lock` était la **seule** feuille, avec `TriggerRule.ALL_DONE`. En Airflow 2.9.2, un DAG run est succès si toutes les feuilles sont `success`/`skipped` — une cleanup réussie masquait un échec amont. |
| **Correction** | Deux feuilles terminales sœurs : `release_run_lock` (`ALL_DONE`) + `pipeline_complete` (`EmptyOperator`, `ALL_SUCCESS`). Pas d’arête `release → complete`. |
| **Tests** | `tests/test_mlops_dag_terminal_status.py` (AST/plan + simulation légère — **pas** DagBag) |
| **Limite** | Parsing/scheduler Airflow réel **RUNTIME VALIDATION PENDING** |
| **Source** | https://airflow.apache.org/docs/apache-airflow/2.9.2/core-concepts/dag-run.html |
