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

Branche `feature/amal-mlops-bi`. Topologie validée sur WSL : Compose `smartcommerce` en local, Airflow 3.4.1 et collector sur l'hôte.

Démarrage / arrêt quotidiens :

```bash
cd /home/amald/projects/SmartCommerce
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode demo
bash mlops/infrastructure/scripts/stop_smartcommerce.sh --mode demo
```

Interfaces : Airflow `http://127.0.0.1:8080`, Superset `http://127.0.0.1:8088`, Grafana `http://127.0.0.1:3000`, MLflow `http://127.0.0.1:5000`.

Démonstration : `docs/DEMO_PROCEDURE.md`. Preuves : `docs/EVIDENCE_INDEX.md`. Catalogue : `mlops/governance/ui/index.html`.

Le DAG historique `amal-airflow-3-20-hist-live2` a publié en live. Le DAG Kafka `amal-airflow-3-20c-kafka-isolated2` a tourné en dry-run. Les événements Kafka de démo ne sont pas des ventes historiques.

Le 5 décembre 2026, le port hôte 5432 était déjà publié par un Postgres étranger. Ne pas l'arrêter. SmartCommerce publie PostgreSQL sur 5433 et 5434.

## Limites restantes

- Le classeur complet n'a pas été rejoué dans Kafka.
- Le DAG Kafka de référence est un scénario isolé en dry-run.
- Lag Spark, protocole Kafka et `last_ingestion_at` restent non instrumentés.
- Aucune conformité RGPD n'est déclarée. Customer ID n'est pas anonymisé.
- La fusion dans `main` et les livrables collectifs restent à organiser par l'équipe.

## Données qui restent locales

`.gitignore` exclut `.venv`, les classeurs, les archives, Parquet, Delta, les checkpoints et les secrets. Les rapports suivis par Git sont des agrégats, sans ligne client.
