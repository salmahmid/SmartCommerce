# Installation et exécution

Machine visée : macOS ARM64, Python 3.11, Java 17. Le virtualenv `.venv` existe déjà sur la machine de Salma. Ne pas le supprimer. Sur une autre machine, créer un virtualenv Python 3.11 avant l'installation.

Versions exactes du lac : `pyspark==4.1.0`, `delta-spark==4.4.1`, `great-expectations==1.25.0`, `pyarrow==18.1.0`, `pytest==9.2.0`. Le fichier est `data_engineering/requirements-spark.txt`. Pandas 3.1.2, NumPy 2.4.6, openpyxl 3.1.5 et Matplotlib 3.11.2 restent ceux de `constraints-runtime.txt`.

## 0. Dataset officiel

Le classeur n'est pas dans Git. Source : Chen, D. (2012), Online Retail II, UCI, https://doi.org/10.24432/C5CG6D.

```bash
scripts/00_download_dataset.sh
```

L'archive UCI `https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip` a été téléchargée le 6 décembre 2026. Son SHA-256 est `572e36277c2390fbfde10664750731e0a86f55e33470d91919085f0408e67bfb`. Le classeur extrait a le SHA-256 `bcbe73b35f5b7babf197fb0cb983a11f5d9ff929078d4aa53d171b1f2df2e980`, le même que l'audit. Le script s'arrête si l'un des deux diffère.

## 1. Java

```bash
export JAVA_HOME="/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
```

Résultat attendu : Temurin 17. Le stub `/usr/bin/java` ne suffit pas. Sur une autre machine, exporter `JAVA_HOME` vers un JDK 17 avant `scripts/env.sh`. Le chemin Temurin du script est celui du Mac de Salma.

## 2. Paquets Python

Depuis la racine du projet :

```bash
source .venv/bin/activate
pip install -r data_engineering/requirements-spark.txt -c constraints-runtime.txt
```

`constraints-runtime.txt` garde pandas 3.1.2, numpy 2.4.6, openpyxl 3.1.5 et matplotlib 3.11.2.

## 3. Tests

```bash
source scripts/env.sh
python -m pytest tests/test_audit_report.py tests/test_audit_rules.py tests/test_identity.py tests/test_excel_coordinates.py
python -m pytest tests/test_pipeline.py
python -m pytest tests/test_audit_recompute.py
```

Le dernier test relit les deux feuilles Excel. Il est marqué `slow`.

## 4. Pipeline local

```bash
source scripts/env.sh
scripts/02_bronze_batch.sh
scripts/03_simulate.sh
scripts/04_bronze_stream.sh
scripts/05_silver.sh
scripts/06_gold.sh
scripts/07_metrics.sh
```

`02_bronze_batch.sh` lit `data/raw/online_retail_II.xlsx` et écrit `data/delta/bronze/retail_batch`. Le premier passage Spark télécharge le jar Delta depuis Maven. Les données Delta, checkpoints et fichiers de flux sont gitignorés.

Le simulateur écrit des événements synthétiques dans `data/stream_inbox/sample.jsonl`. Il ne copie pas les clients du classeur.

## 5. Interfaces

- Soumia lit `data/delta/gold/fact_order_line`. Schéma : `docs/DATA_CONTRACT.md`.
- Amal trouve les commandes dans `scripts/`, les paramètres du flux testé dans `docs/AMAL_STREAM_PARAMETERS.md`, le DAG proposé dans `data_engineering/ops/airflow/smartcommerce_pipeline.py`, et le SQL Grafana dans `data_engineering/ops/grafana/pipeline_metrics.sql`.
- Les métriques agrégées sortent dans `reports/ops/pipeline_metrics.json`.

Airflow, Grafana et le Compose partagé ne sont pas démarrés par ces commandes. La démo Kafka est `scripts/09_lambda_demo.sh`.

## 6. Port PostgreSQL 5432, pour Amal

Le 5 décembre 2026, le port hôte 5432 était déjà publié par un conteneur Postgres en cours, `maintidoc-postgres`. Ce conteneur ne fait pas partie de SmartCommerce. Il ne doit pas être arrêté, et aucun service SmartCommerce ne doit publier 5432.

Le 6 décembre 2026, la pile de test a publié PostgreSQL sur 5433, Kafka sur 9092 et Kafka Connect sur 8083. Kafka Connect JDBC a été exécuté sur cette pile. Le résultat est dans `docs/AMAL_STREAM_PARAMETERS.md`.

## 7. Reconstruction Bronze, Silver et Gold

Après le téléchargement, Java 17 et `pip install` :

```bash
source scripts/env.sh
scripts/02_bronze_batch.sh
scripts/05_silver.sh
scripts/06_gold.sh
scripts/07_metrics.sh
```

`scripts/03_simulate.sh` puis `scripts/04_bronze_stream.sh` ajoutent le chemin flux fichier. Ils ne rejouent pas les 1 067 371 lignes du classeur. Un second `scripts/02_bronze_batch.sh` n'ajoute pas les lignes déjà déposées.

`scripts/09_lambda_demo.sh` démarre uniquement le projet Docker `smartcommerce-salma-stream`, publie les événements de démo dans Kafka, puis lance le test du scénario Lambda. Il ne lit pas le classeur et n'écrit pas dans les tables historiques.
