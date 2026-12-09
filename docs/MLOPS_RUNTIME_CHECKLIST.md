# SmartCommerce — MLOps Runtime Checklist

**Status:** DOCUMENT ONLY — do **not** execute this checklist during étape 3.12.  
**Date:** 2026-12-09 · **Owner:** Amal

Each step lists prerequisites, future commands, expected result, verification, stop criteria, and non-destructive resume.

---

### 1. Validation collective des versions

- **Prérequis:** Équipe alignée sur pins dans `.env.example` / `versions.md`
- **Commandes:** Revue de `mlops/infrastructure/versions.md` (pas de `docker pull`)
- **Attendu:** Décision écrite Airflow/MLflow/Superset/Grafana/psycopg
- **Vérification:** Compte-rendu d’équipe
- **Arrêt:** Désaccord sur un pin majeur
- **Reprise:** Conserver les pins PROPOSED; ne pas upgrader silencieusement

### 2. Choix de la machine cible

- **Prérequis:** AMD64 ou ARM64 connu; WSL2 OK
- **Commandes:** `uname -m`; inventaire disque
- **Attendu:** Machine unique pour la démo
- **Vérification:** RAM ≥ 16 GiB recommandée pour Lambda léger
- **Arrêt:** Machine < 8 GiB RAM pour full stack
- **Reprise:** Réduire profils (postgres+bi+monitoring only)

### 3. Vérification RAM et stockage

- **Prérequis:** `df -B1`, `free -h`
- **Commandes:** `df -B1 /mnt/c`; `docker system df`
- **Attendu:** Marge > images + Delta + logs
- **Vérification:** Espace libre documenté
- **Arrêt:** < 10 GiB libre avant pulls
- **Reprise:** Ne pas prune sans accord; cibler profils minimaux

### 4. Configuration sécurisée de l’environnement

- **Prérequis:** Copie locale de `.env.example` → `.env` (non versionné)
- **Commandes:** Générer secrets; `GRAFANA_BI_PASSWORD`; pas de commit `.env`
- **Attendu:** Tous les `CHANGE_ME_*` remplacés
- **Vérification:** `git status` ne liste pas `.env`
- **Arrêt:** Secret dans un fichier suivi
- **Reprise:** Rotation manuelle; `.gitignore` déjà présent

### 5. Build des images nécessaires

- **Prérequis:** Étape 1 OK; réseau autorisé
- **Commandes (futures):**  
  `docker build -f mlops/infrastructure/Dockerfile.runtime -t smartcommerce-airflow-runtime:2.9.2 .`  
  `docker build -f mlops/infrastructure/Dockerfile.mlflow -t smartcommerce-mlflow:2.16.2 .`  
  `docker build -f mlops/infrastructure/Dockerfile.superset -t smartcommerce-superset:4.0.2 .`  
  `docker build -f mlops/infrastructure/Dockerfile.collector -t smartcommerce-collector:3.11 .`
- **Attendu:** Imports `pyspark` / `psycopg2` OK dans chaque image; **aucun** `.venv` créé sous le bind mount du dépôt
- **Vérification:** `docker run --rm IMAGE python -c '…'`; confirmer `SMARTCOMMERCE_VENV=/opt/sc-runtime/.venv`
- **Arrêt:** Conflit pip Airflow↔Spark non résolu; ou apparition d’un symlink `.venv` sur l’hôte
- **Reprise:** Garder image stock + hybrid host Spark; ne pas forcer pip-at-start durable; utiliser `runtime_python.sh`

### Critères d’arrêt transverses (3.14)

- Preflight historical refuse si Bronze Streaming Delta existe.
- Collector avec `COLLECTOR_PUBLISH=false` ne doit **pas** être présenté comme alimentant PostgreSQL.
- Readers Grafana/Superset : ne pas démarrer en mode « opérationnel » avant `governance-roles` validé.

### Airflow terminal status (3.15.A) — runtime futur

Sur environnement de test **isolé** (jamais sur artefacts historiques de démo) :

1. Exécution réussie du DAG → `pipeline_complete` et `release_run_lock` en success ; verrou absent.
2. Échec contrôlé d’une tâche obligatoire → DAG run **FAILED** (pas SUCCESS).
3. Vérifier que `release_run_lock` a quand même tourné (`ALL_DONE`) et libéré le verrou du `run_id`.
4. Vérifier qu’aucune donnée historique partagée n’est endommagée.

Ne pas provoquer cet échec réel durant les sessions offline.

### 6. PostgreSQL et initialisation

- **Prérequis:** `.env` prêt
- **Commandes:** `docker compose up -d postgres` puis oneshots `bi-schema-init` / `monitoring-schema-init`
- **Attendu:** DBs + schémas `bi` + `monitoring` présents
- **Vérification:** `\dn` / `\dt monitoring.*`
- **Arrêt:** Init échoue (volume partiel)
- **Reprise:** Relancer scripts idempotents; **jamais** `DROP DATABASE`

### 7. Permissions et rôles

- **Prérequis:** Collective OK sur `proposed_roles.sql`
- **Commandes:** `ENABLE_PROPOSED_ROLES=true` + profile `governance-roles`; `ALTER ROLE … PASSWORD`
- **Attendu:** Readers distincts; JDBC Salma inchangé
- **Vérification:** `\du`; `SET ROLE bi_grafana_reader; SELECT …`
- **Arrêt:** REVOKE casse Connect
- **Reprise:** Ne pas appliquer REVOKE non validés; rollback grants ciblés

### 8. Publication BI des artefacts historiques

- **Prérequis:** `data/tmp/amal_run_5hSVrqrl/` intact
- **Commandes:** `python -m mlops.bi.publish_to_postgres --run-dir … --run-id amal_run_5hSVrqrl` (dry-run puis live)
- **Attendu:** Tables `bi.*` peuplées pour un seul run_id
- **Vérification:** `SELECT DISTINCT run_id FROM bi.sales_cube`
- **Arrêt:** Dry-run échoue
- **Reprise:** Corriger mapping; ne pas écraser artefacts host

### 9. MLflow Tracking

- **Prérequis:** Image MLflow avec driver; profile `mlops`
- **Commandes:** `docker compose --profile mlops up -d mlflow` puis track live
- **Attendu:** 4 runs logiques sous expérience sales-forecast
- **Vérification:** UI `:5000`
- **Arrêt:** Backend URI invalide
- **Reprise:** Vérifier rôle `mlflow`; ne pas supprimer `mlflow_artifacts` sans accord

### 10. Superset

- **Prérequis:** `bi-schema-init` OK; secret key
- **Commandes:** profile `bi`; suivre `mlops/superset/MANUAL_BOOTSTRAP.md` si REST pending
- **Attendu:** Datasets + 2 dashboards; filtre run_id unique
- **Vérification:** UI `:8088`
- **Arrêt:** Metadata DB / driver manquant
- **Reprise:** Build `Dockerfile.superset` ou bridge pip flag temporaire

### 11. Grafana

- **Prérequis:** monitoring schema; `GRAFANA_BI_*`
- **Commandes:** `docker compose --profile monitoring up -d`
- **Attendu:** Datasource UID `smartcommerce-bi`; dashboards folder SmartCommerce
- **Vérification:** UI `:3000` — panels chargent (ou empty series si pas de collector)
- **Arrêt:** Provisioning path error
- **Reprise:** Vérifier mounts; ne pas monter `proposed_alerts.md` comme alert rules

### 12. Kafka et Kafka Connect

- **Prérequis:** Image Connect Salma disponible localement
- **Commandes:** `--profile streaming up`; `connect-init`
- **Attendu:** Connector `smartcommerce-transactions-raw` RUNNING
- **Vérification:** `curl kafka-connect:8083/connectors/.../status`
- **Arrêt:** Image absente (ne pas rebuild Salma ici)
- **Reprise:** Utiliser stack Salma isolée; ne pas toucher JDBC user sans accord

### 13. Collecteur opérationnel

- **Prérequis:** Étapes 6+12; image collector build
- **Commandes:** `--profile collector up` avec `COLLECTOR_PUBLISH=true` et interval ≥ 60s
- **Attendu:** Lignes `monitoring.streaming_health`; lag NULL si inconnu
- **Vérification:** SQL count + Grafana streaming dashboard
- **Arrêt:** Erreurs en boucle
- **Reprise:** `plan-only` / publish false; ne pas scanner Delta

### 14. Parsing Airflow

- **Prérequis:** Runtime image ou hybrid; DAGs montés
- **Commandes:** `airflow dags list` / UI parse
- **Attendu:** `smartcommerce_e2e` visible, paused
- **Vérification:** Pas d’import error
- **Arrêt:** PYTHONPATH / venv écrasé par bind-mount
- **Reprise:** Entrypoint symlink `/opt/sc-runtime/.venv`

### 15. Exécution Airflow historique

- **Prérequis:** Isolation INT-01 OK (pas de Bronze stream Delta)
- **Commandes:** Trigger DAG `ingestion_mode=historical`, `publication_mode` choisi
- **Attendu:** 19 tasks plan; métriques versionnées non écrasées
- **Vérification:** run_dir sous `data/tmp/airflow_runs/…`
- **Arrêt:** Preflight isolation fail
- **Reprise:** Nouveau `run_id`; **ne jamais** supprimer auto un ancien run

### 16. Scénario Lambda contrôlé

- **Prérequis:** Streaming healthy; historical artefacts protégés
- **Commandes:** DAG `ingestion_mode=kafka` (pas `09_lambda_demo.sh`)
- **Attendu:** Stream path préservé; gold non forcé au count UCI
- **Vérification:** Preflight kafka; connector RUNNING
- **Arrêt:** Conflit avec batch historique sur même volume
- **Reprise:** Séparer volumes / machines

### 17. Validation de la démonstration

- **Prérequis:** Étapes 8–16 ciblées selon scénario
- **Commandes:** Parcours UI BI + MLflow + Grafana + gouvernance HTML
- **Attendu:** Story bout-en-bout sans secrets exposés
- **Vérification:** Checklist sign-off équipe
- **Arrêt:** Donnée incorrecte / run_id multiple non filtré
- **Reprise:** Corriger publish; documenter écart; pas de rebuild dataset source
