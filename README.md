# SmartCommerce

Projet académique Big Data, EMSI. Livraison visée le 13 décembre 2026.

Le travail data engineering est publié sur `feature/salma-data-engineering`. La branche `main` n'existe pas encore : elle sera créée plus tard, avec un historique commun, seulement après validation collective.

## Versions

Python 3.11, Java 17.

| Paquet | Version |
| --- | --- |
| pyspark | 4.1.0 |
| delta-spark | 4.4.1 |
| great-expectations | 1.25.0 |
| pyarrow | 18.1.0 |
| pytest | 9.2.0 |

Pandas 3.1.2, NumPy 2.4.6, openpyxl 3.1.5 et Matplotlib 3.11.2 sont figés dans `constraints-runtime.txt`. Le détail du choix est dans `docs/DECISIONS.md`.

## Dataset

Le classeur Online Retail II n'est pas dans Git. Il contient des transactions individuelles.

```bash
scripts/00_download_dataset.sh
```

Source : Chen, D. (2012), [Online Retail II](https://doi.org/10.24432/C5CG6D), UCI. Le script vérifie le SHA-256 de l'archive et celui du classeur.

## Installation

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r data_engineering/requirements-spark.txt -c constraints-runtime.txt
```

Java 17 doit être disponible. Sur le Mac de Salma, `scripts/env.sh` pointe vers Temurin 17. Sur une autre machine :

```bash
export JAVA_HOME="/chemin/vers/jdk-17"
source scripts/env.sh
```

Le guide complet est `docs/INSTALL.md`.

## Reconstruire Bronze, Silver et Gold

```bash
source scripts/env.sh
scripts/02_bronze_batch.sh
scripts/05_silver.sh
scripts/06_gold.sh
scripts/07_metrics.sh
```

Ces commandes relisent `data/raw/online_retail_II.xlsx` et écrivent les tables locales ignorées par Git :

- `data/delta/bronze/retail_batch`
- `data/delta/silver/retail_lines`
- `data/delta/silver/retail_quarantine`
- `data/delta/gold/fact_order_line`

Le passage batch déjà exécuté a déposé 1 067 371 lignes. Un second passage batch n'ajoute pas les identifiants déjà présents. Les métriques agrégées sortent dans `reports/ops/pipeline_metrics.json`.

Tests :

```bash
source scripts/env.sh
python -m pytest
```

## Soumia

Lire `data/delta/gold/fact_order_line` et `docs/DATA_CONTRACT.md`. Aucun KPI n'est calculé ici. Les clients absents, les quantités négatives, les prix nuls ou négatifs, les doublons exacts et les factures commençant par `C` restent dans Gold, avec `quality_flags`.

Règles proposées, pas encore validées par l'équipe (`silver-rules-v1-proposed`) :

- une facture qui commence par `C` est une annulation candidate ;
- `line_amount = quantity × price`, arrondi à 4 décimales ;
- si le batch et le flux portent le même `source_row_id`, la charge métier du batch est retenue et les quantités ne sont pas additionnées ;
- le fuseau `Europe/London` n'est pas appliqué ;
- les clients inconnus, les quantités négatives et les doublons exacts ne sont pas supprimés.

## Démo Kafka

Pile isolée, sans le port 5432 :

```bash
source scripts/env.sh
scripts/09_lambda_demo.sh
```

Le résultat du 6 décembre 2026 est dans `reports/ops/lambda_scenario_observed.json`.

## Amal

Commandes : `scripts/`. Paramètres du flux testé : `docs/AMAL_STREAM_PARAMETERS.md`. DAG proposé, non déployé : `data_engineering/ops/airflow/smartcommerce_pipeline.py`. SQL Grafana proposé : `data_engineering/ops/grafana/pipeline_metrics.sql`.

Le connecteur exécuté est décrit par `data_engineering/ops/kafka_connect/jdbc_source.local.template.json`. Le fichier `jdbc_source.proposed.json` reste une proposition non exécutée.

Le 5 décembre 2026, le port hôte 5432 était déjà publié par le conteneur Postgres `maintidoc-postgres`, qui n'appartient pas à SmartCommerce. Ne pas l'arrêter. La pile de test publie PostgreSQL sur 5433.

Le Compose partagé n'a pas été modifié.

## Non testé

- Le rejeu des 1 067 371 lignes dans Kafka. Le scénario Lambda utilise neuf identifiants de démo.
- L'exécution AMD64 du connecteur. Les manifestes contiennent `linux/amd64` ; cette machine a exécuté `linux/arm64`.
- Le déploiement Airflow, Grafana, MLflow et Superset.

## Données qui restent locales

`.gitignore` exclut `.venv`, les classeurs, les archives, Parquet, Delta, les checkpoints et les secrets. Les rapports suivis par Git sont des agrégats, sans ligne client.
