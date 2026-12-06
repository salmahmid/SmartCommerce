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
- Docker Desktop 29.6.2 répond, architecture aarch64. Quatre conteneurs sans rapport avec SmartCommerce tournent déjà, et le port 5432 est publié. Aucun conteneur n'a été arrêté, relancé ou supprimé. Aucun Compose SmartCommerce n'a été démarré.

## Documents de coordination

- `docs/ARCHITECTURE.md` — chemins Lambda, Bronze, Silver, Gold.
- `docs/DATA_CONTRACT.md` — dictionnaire, anomalies mesurées, règles, contrat Silver et Gold.
- `docs/DECISIONS.md` — versions et choix ouverts.
- `docs/TASKS.md` — tâches et statuts.
- `docs/STATUS.md` — preuves d'exécution.
- `docs/INSTALL.md` — installation et commandes.
