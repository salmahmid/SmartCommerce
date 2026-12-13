# Décisions

## D-001 — Pile locale ARM64

- Date : 2026-12-05
- Statut : TESTED le 5 décembre 2026. PySpark 4.1.0 a chargé `delta-spark_4.1_2.13:4.4.1`. Les tests `tests/test_pipeline.py` passent, Great Expectations 1.25.0 compris. Pandas est resté en 3.1.2.

Contexte. Python 3.11.18 et Java 17 sont en place. Pandas 3.1.2 est déjà installé. La documentation Spark 4.2 indique que PySpark ne prend pas complètement en charge pandas 3 (`SPARK-57974`, avertissement dans `pyspark.sql.pandas.utils`). Spark 4.3.0 est publié, et Delta Lake 4.4.1 s'arrête à Spark 4.2. Great Expectations 1.25.0 déclare `pyspark>=2.3.2,<4.2`.

Décision. Installer, sans changer pandas :

- `pyspark==4.1.0`
- `delta-spark==4.4.1`, qui choisit le jar `io.delta:delta-spark_4.1_2.13:4.4.1`
- `great-expectations==1.25.0`
- `pyarrow==18.1.0`
- `pytest==9.2.0`

Le passage pandas vers Spark se fait par Parquet, pas par `createDataFrame(pandas)` ni `toPandas`.

Delta Lake refuse par défaut un nom de colonne contenant une espace. La session active le column mapping (`delta.columnMapping.mode=name`, reader 2, writer 5) pour conserver le nom source `Customer ID` dans Bronze.

Sources consultées : documentation Spark 4.0.1 (Java 17/21, Python 3.9+), notes Delta Lake 4.4.1, page PyPI de `delta-spark` 4.4.1 (`pyspark<=4.2.0,>=4.0.1`), page de compatibilité Great Expectations (Python 3.10 à 3.14, extra Spark `pyspark<4.2`).

## D-002 — Docker non utilisé pour cette itération

- Date : 2026-12-05
- Statut : VALIDATED comme contrainte d'exécution, pas comme état définitif de la machine

Le démon Docker répondait lors de l'inspection. Des conteneurs étrangers occupaient déjà la machine, dont le port 5432. Aucune action Docker n'a été faite. Kafka Connect reste PROPOSED et non testé.

## D-003 — Bronze append-only, Silver reconstruit

- Date : 2026-12-05
- Statut : IMPLEMENTED dans le code, en attente du résultat de test

Les lignes Bronze ne sont pas supprimées par la qualité. Un rejeu batch ignore les `source_row_id` déjà déposés. Silver, la quarantaine et Gold sont recalculés.

## D-004 — Priorité au batch en cas de double observation

- Date : 2026-12-05
- Statut : PROPOSED

Quand un même `source_row_id` arrive par le batch et par le flux, la charge métier du batch est retenue. Le flux n'additionne pas la quantité. Ce choix évite le double comptage sur un rejeu du classeur. Il est à confirmer avec Soumia si le flux doit, plus tard, corriger le batch.

Le mécanisme a été exécuté le 6 décembre 2026 sur le scénario isolé : la ligne historique rejouée dans Kafka reste une ligne Gold, avec la quantité du batch. La validation métier du choix reste PROPOSED.

## D-005 — Clients inconnus, quantités négatives, doublons

- Date : 2026-12-05
- Statut : PROPOSED

Ces trois populations restent dans Silver. Les flags sont une proposition de lecture, pas une décision de les exclure des KPI.

## D-007 — Description stockée en texte

- Date : 2026-12-06
- Statut : TESTED

Le premier `to_parquet` du classeur a levé `ArrowTypeError: Expected bytes, got a 'int' object` sur `Description`. Pandas avait laissé cette colonne en `object`. Bronze convertit Invoice, StockCode, Description, Customer ID et Country en chaîne pandas avant Parquet. Les nulls restent nulls. Le chargement suivant a déposé 1 067 371 lignes.

## D-008 — Pile Kafka isolée, sans toucher au Compose partagé

- Date : 2026-12-06
- Statut : TESTED sur arm64. AMD64 présent dans les manifestes, non exécuté ici.

Le port hôte 5432 reste occupé par `maintidoc-postgres`. La pile de test publie PostgreSQL sur 5433, Kafka sur 9092 et Kafka Connect sur 8083. Elle est dans `data_engineering/ops/local/docker-compose.yml`, avec le nom de projet `smartcommerce-salma-stream`. Les conteneurs étrangers n'ont pas été arrêtés. Le mot de passe de la base de démo n'est pas une valeur à réutiliser hors de cette pile, et aucun secret n'est commité.

Le topic exécuté est `smartcommerce.transactions.raw`. Le connecteur est JDBC Source en mode incrémental. Spark consomme ce topic avec `spark-sql-kafka-0-10_2.13:4.1.0`.

## D-006 — Pas de dépôt Git distant

- Date : 2026-12-05
- Statut : VALIDATED

Aucun remote n'existait. Aucun remote n'est créé sans accord. Les commits locaux, s'ils sont créés, restent sur `feature/salma-data-engineering`.

## D-009 — Pin MLflow 3.18.1 (serveur + client léger)

- Date : 2026-12-09
- Statut : COLLECTIVE VALIDATED · RUNTIME VALIDATED (Amal, étape 3.18.B)

Remplace le pin précédent `2.16.2` (avis de sécurité multiples). Version retenue :

- Serveur : `ghcr.io/mlflow/mlflow:v3.18.1` + image locale `smartcommerce-mlflow:3.18.1` avec `psycopg[binary]==3.2.3`
- Client publication : `mlflow-skinny==3.18.1` dans `/home/amald/.venvs/smartcommerce-mlops-publish` (pas la venv Spark)
- Backend PostgreSQL `smartcommerce_mlflow` ; artefacts volume `mlflow_artifacts` via proxy `--serve-artifacts`
- Hosts autorisés : `localhost:*,127.0.0.1:*` (pas de `*` global)

Cette décision **ne** couvre **pas** Airflow, Superset, Grafana ni les migrations de rôles readers (traités en D-010 / D-011). Aucune affirmation « sans CVE » : revue continue requise.

## D-010 — Superset 4.1.2 + rôles readers BI

- Date : 2026-12-09
- Statut : COLLECTIVE VALIDATED · RUNTIME VALIDATED (Amal, étape 3.19)

Pin démonstration académique locale (loopback, auth obligatoire, anonymat désactivé) :

- Image : `smartcommerce-superset:4.1.2` (base `apache/superset:4.1.2` + `psycopg2-binary==2.9.9`)
- Compromis temporaire : des CVE résiduelles existent encore (certaines corrigées seulement en 5.x/6.x) — **pas** « CVE-free »
- Métadonnées : rôle `superset` / base `smartcommerce_superset`
- Source analytique : `bi_superset_reader` SELECT-only sur objets `bi.*` nécessaires
- Port : `127.0.0.1:8088`

## D-011 — Grafana 12.4.17 + reader monitoring

- Date : 2026-12-09
- Statut : COLLECTIVE VALIDATED · RUNTIME VALIDATED sur Amal (dashboards Pipeline Quality et Streaming Operations)

Version retenue (hors 11.2.0 / 11.2.10) : **`grafana/grafana:12.4.17`**

- Ligne 12.4 encore sous support sécurité (jusqu’à mai 2027 selon endoflife.date)
- Correctifs récents incluant CVE-2026-111006, CVE-2026-88965, CVE-2026-89048 (release GitHub 2026-12-08)
- Datasource UID `smartcommerce-bi` via `bi_grafana_reader` (SELECT `pipeline_metrics` + `monitoring.*`)
- Port : `127.0.0.1:3000` ; anonymat désactivé ; alertes non approuvées restent PROPOSED
- Non affirmé exempt de vulnérabilités

## D-012 — Airflow 3.4.1, topologie hybride WSL, intégration 3.20

- Date : 2026-12-12
- Statut : COLLECTIVE VALIDATED · RUNTIME VALIDATED pour le DAG historique isolé Amal et pour le DAG Kafka isolé dry-run 3.20.C

Décision collective : adopter **Apache Airflow 3.4.1** en installation locale WSL, hors des venv Spark et publication.

- Venv : `~/.venvs/smartcommerce-airflow` (Python 3.11.18)
- Providers : `apache-airflow-providers-postgres==7.1.2`, `standard==1.22.1`, `fab==3.12.0`
- `AIRFLOW_HOME` : `~/.local/share/smartcommerce-airflow` (hors dépôt)
- Métadonnées : PostgreSQL existant `127.0.0.1:5433` / base `smartcommerce_airflow`
- Exécuteur : LocalExecutor ; `max_active_tasks=1` ; `max_active_runs=1` ; API `127.0.0.1:8080` ; authentification FAB obligatoire
- Trois interpréteurs : Airflow / Spark (`projet/.venv`) / publication (`~/.venvs/smartcommerce-mlops-publish`)
- Le profil Compose `orchestration` (image Airflow historique) **n’est pas** le déploiement runtime validé sur Amal
- `JAVA_HOME` runtime : `/usr/lib/jvm/java-17-openjdk-amd64` lorsque le chemin générique Compose n’existe pas
- Image locale `apache/airflow:2.7.1` : inventaire uniquement, non adoptée

Limite runtime 3.20 : le DAG historique `amal-airflow-3-20-hist-live2` reste le run live de référence. En 3.20.C, le même DAG a été exécuté en `ingestion_mode=kafka` + `isolated` + `dry-run` (`amal-airflow-3-20c-kafka-isolated2`). Ce run n’est pas une publication live. Les résultats ML/cube isolés ne sont pas des résultats commerciaux historiques validés.
