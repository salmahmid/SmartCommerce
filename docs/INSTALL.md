# Installation et exécution

Machine visée : macOS ARM64, Python 3.11, Java 17. Le virtualenv `.venv` existe déjà. Ne pas le supprimer.

## 1. Java

```bash
export JAVA_HOME="/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
```

Résultat attendu : Temurin 17. Le stub `/usr/bin/java` ne suffit pas.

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
- Amal trouve les commandes dans `scripts/`, le DAG proposé dans `data_engineering/ops/airflow/smartcommerce_pipeline.py`, le connecteur proposé dans `data_engineering/ops/kafka_connect/jdbc_source.proposed.json`, et le SQL Grafana dans `data_engineering/ops/grafana/pipeline_metrics.sql`.
- Les métriques agrégées sortent dans `reports/ops/pipeline_metrics.json`.

Kafka, Airflow, Grafana et le Compose partagé ne sont pas démarrés par ces commandes.
