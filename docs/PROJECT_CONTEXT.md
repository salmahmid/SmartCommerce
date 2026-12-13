# SmartCommerce — contexte projet

Projet académique Big Data, EMSI. Livraison visée le 13 décembre 2026.
Responsable data engineering : Salma. Machine de travail : MacBook M4, ARM64.

## Équipe et périmètre

| Personne | Périmètre |
| --- | --- |
| Salma | Audit, ingestion batch et streaming, Kafka Connect, Spark, Delta Lake, Great Expectations |
| Soumia | Analytics, Spark SQL, KPI, feature engineering, Spark MLlib |
| Amal | Docker Compose, Airflow, MLflow, Superset, Grafana, gouvernance |

Les interfaces Gold et les fichiers `data_engineering/ops/` décrivent ce que Salma expose. Les agrégations métier restent à Soumia. Le Docker Compose partagé et le déploiement Airflow, MLflow, Superset et Grafana restent à Amal. Aucun de ces services n'est modifié ici.

## Dépôt

Au 5 décembre 2026, `/Users/hmid/Documents/SmartCommerce` n'est pas un dépôt Git et aucun dépôt parent n'existe. Aucun dépôt distant n'a été créé. La branche de travail prévue est `feature/salma-data-engineering`. `main` ne doit pas recevoir de commit direct.

## Données

Source locale : `data/raw/online_retail_II.xlsx`. Le classeur et le zip sont ignorés par Git. Les rapports d'audit agrégés dans `reports/audit/` ne contiennent pas de lignes clients.

## Environnement observé le 5 décembre 2026

- Python 3.11.18, arm64, environnement `.venv` conservé.
- Java Temurin 17.0.20+8 dans `/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home`.
- `/usr/bin/java` échoue tant que `JAVA_HOME` n'est pas défini. `scripts/env.sh` le définit.
- Pandas 3.1.2, NumPy 2.4.6, openpyxl 3.1.5, Matplotlib 3.11.2. Ces versions ne sont pas rétrogradées.
- Docker Desktop 29.6.2 répond, architecture aarch64. Le 5 décembre 2026, des conteneurs sans rapport avec SmartCommerce tournaient déjà, et le port 5432 était publié. Aucun de ces conteneurs n'a été arrêté.
- Le 6 décembre 2026, une pile isolée a été démarrée pour Kafka Connect. Elle publie 5433, 9092 et 8083. Le Compose partagé n'existe pas dans ce dépôt et n'a pas été modifié. Voir `docs/AMAL_STREAM_PARAMETERS.md`.

## Documents de coordination

- `docs/ARCHITECTURE.md` — chemins Lambda, Bronze, Silver, Gold.
- `docs/DATA_CONTRACT.md` — dictionnaire, anomalies mesurées, règles, contrat Silver et Gold.
- `docs/DECISIONS.md` — versions et choix ouverts.
- `docs/TASKS.md` — tâches et statuts.
- `docs/STATUS.md` — preuves d'exécution.
- `docs/INSTALL.md` — installation et commandes.
- `docs/DEMO_PROCEDURE.md` — démonstration Amal.
- `docs/EVIDENCE_INDEX.md` — index des preuves.
- `docs/AMAL_CONTRIBUTION.md` — contribution individuelle Amal.

## Machine Amal observée le 13 décembre 2026

Les paragraphes ci-dessus décrivent le contexte initial Salma. Ils ne sont pas réécrits.

Amal travaille sur Ubuntu 22.04 WSL2 AMD64, dépôt `/home/amald/projects/SmartCommerce`, branche `feature/amal-mlops-bi`. Airflow 3.4.1 est installé dans `~/.venvs/smartcommerce-airflow`. Spark reste dans `.venv`. La publication MLOps utilise `~/.venvs/smartcommerce-mlops-publish`. Le Compose partagé `smartcommerce` est déployé localement. `main` n'est pas fusionné.
