# Statut d'exécution

Dernière mise à jour : 6 décembre 2026, 00:07 UTC. Tous les chiffres ci-dessous viennent d'une commande réellement exécutée.

## Inspection

- Pas de dépôt Git au départ (`fatal: not a git repository`). Aucun dépôt parent. Aucun remote créé.
- SHA-256 du classeur : `bcbe73b35f5b7babf197fb0cb983a11f5d9ff929078d4aa53d171b1f2df2e980`, identique à `reports/audit/audit_summary.json`.
- Somme des feuilles 525 461 + 541 910 = 1 067 371. Pourcentages de manquants recalculés et égaux au rapport.
- Python 3.11.18 arm64. Pandas 3.1.2, NumPy 2.4.6, openpyxl 3.1.5, Matplotlib 3.11.2. Ces versions sont inchangées après l'installation Spark.
- Java : OpenJDK Temurin 17.0.20+8. `/usr/bin/java` échoue sans `JAVA_HOME`.
- Docker Desktop 29.6.2 répond, aarch64, 4 conteneurs étrangers en cours, port 5432 occupé. Aucune commande Docker de modification.

## Pile installée

`pip install -r data_engineering/requirements-spark.txt -c constraints-runtime.txt` a terminé avec le code 0.

Versions retenues et chargées : PySpark 4.1.0, delta-spark 4.4.1, Great Expectations 1.25.0, PyArrow 18.1.0, pytest 9.2.0.

Le premier `SparkSession` a téléchargé `io.delta:delta-spark_4.1_2.13:4.4.1` depuis Maven Central.

## Tests

```text
.venv/bin/python -m pytest -q --tb=line
```

Résultat : `12 passed in 64.24s`.

Cette commande relit le classeur, compare le rapport recalculé au rapport publié, et exécute Bronze, le checkpoint de flux, la réconciliation, Great Expectations et Gold sur des jeux synthétiques.

Après coup, le chargement complet a échoué :

```text
pyarrow.lib.ArrowTypeError: ("Expected bytes, got a 'int' object", 'Conversion failed for column Description with type object')
```

`Description` est en type objet et contient au moins un entier. Le correctif convertit les colonnes texte en chaîne pandas avant Parquet, sans supprimer les nulls. Test ciblé : `2 passed in 2.06s` sur `tests/test_excel_coordinates.py`.

## Chargement complet du classeur

Premier passage :

```text
{'staged_rows': 1067371, 'appended_rows': 1067371}
```

Second passage, même commande :

```text
{'staged_rows': 1067371, 'appended_rows': 0}
```

Silver, Gold et métriques, sur le Bronze batch seul (pas encore de table de flux pour ce classeur) :

| Mesure | Valeur |
| --- | --- |
| bronze_batch_rows | 1 067 371 |
| bronze_stream_rows | absent |
| silver_rows | 1 067 371 |
| quarantine_rows | 0 |
| gold_fact_rows | 1 067 371 |
| silver_rows_with_customer_id_missing | 243 007 |
| silver_cancellation_candidates | 19 494 |
| rows_observed_on_both_paths | 0 |

Great Expectations sur la partition acceptée et sur le jeu réconcilié : `success: true`, `element_count: 1067371`, `unexpected_count: 0` pour Invoice, StockCode, Quantity, Price, InvoiceDate, Country et `_source_row_id`. Rapport : `reports/quality/gx_silver_entry.json`. Métriques : `reports/ops/pipeline_metrics.json`, horodaté `2026-12-06T00:07:35Z`.

Les 243 007 clients absents et les 19 494 factures en `C` sont donc encore dans Silver et Gold. La quarantaine est vide sur ce chargement : aucune ligne structurellement nulle ou blanche n'a été écartée.

## Croisements d'audit

`tests/test_audit_recompute.py` a affiché, puis le test suivant a verrouillé `reports/audit/anomaly_profile.json` :

- facture en `C` et quantité négative : 19 493
- facture en `C` et quantité non négative : 1
- quantité négative sans `C` : 3 457
- prix négatif avec `C` : 0
- prix nul avec `C` : 0
- lignes membres d'un groupe de doublon exact : 67 242

Le rapport publié est resté identique après recalcul (`1 passed in 25.04s` sur cette commande isolée, puis de nouveau dans les 12 tests).

## Flux Kafka Connect, 6 décembre 2026

`scripts/09_lambda_demo.sh` a construit la pile isolée et `tests/test_lambda_kafka.py` a terminé par `1 passed in 131.04s`. Les comptes attendus étaient écrits dans `data_engineering/ops/lambda_scenario/expected.json` avant cette exécution. Les comptes observés sont dans `reports/ops/lambda_scenario_observed.json`. `mismatches` est vide.

Ensuite, `bash scripts/08_test.sh -q`, sans relancer le scénario Kafka : `18 passed, 1 skipped in 101.18s`. Le test sauté est le scénario live, déjà passé. Les 13 tests du commit `75d7133` et les 5 tests de `tests/test_kafka_bronze.py` font les 18 succès.

| Contrôle | Attendu et observé |
| --- | --- |
| Lignes batch du scénario, avant et après le flux | 4 |
| Lignes Bronze stream après la première vague, puis après redémarrage | 5, puis 5. `numInputRows` du redémarrage : 0 |
| Lignes Bronze stream après la seconde vague, puis après second redémarrage | 7, puis 7. `numInputRows` : 0 |
| Offsets Kafka distincts | 7 |
| Lignes réconciliées, Silver, quarantaine, Gold | 9, 7, 2, 7 |
| Second calcul Silver et Gold | Gold 7, quarantaine 2 |
| Rejeu historique | facture `H-100`, quantité 4, vue batch et flux, `bronze_event_count` 2 |
| Nouvelle ligne de flux rejouée | quantité 8, `bronze_event_count` 2 |
| Annulation, client inconnu, retour sans `C` | chacun présent une fois dans Gold |
| Facture absente et prix absent | chacun une fois en quarantaine, et toujours dans Bronze |

Le topic observé est `smartcommerce.transactions.raw`. Le connecteur et sa tâche étaient `RUNNING`. Le plugin JDBC était listé. Great Expectations sur les 7 lignes acceptées : `success true`, `unexpected_count 0`. Sur les 9 lignes réconciliées : `success false`, une facture nulle et un prix nul. Rapport : `reports/ops/lambda_scenario_gx.json`.

Les tables historiques sont restées à 1 067 371 lignes Bronze, Silver et Gold, et 0 en quarantaine, avant et après le scénario.

Images exécutées en `linux/arm64` : `postgres:16-alpine`, `apache/kafka:3.9.1`, `smartcommerce-salma-connect:7.8.0`. Les manifestes de ces images contiennent aussi `linux/amd64`. Cette machine ne l'a pas exécuté.

Les conteneurs étrangers étaient encore là après le test : `maintidoc-postgres` sur 5432, `e2s-security-platform-backend-1`, son Postgres et Valkey, et les conteneurs `permis_axel` qui redémarrent déjà. Aucun n'a été arrêté.

## Encore ouvert au 6 décembre 2026

- Le classeur complet n'a pas été publié dans Kafka. Le double chemin sur 1 067 371 lignes n'est pas demandé pour cette démo.
- Les règles métier restent `silver-rules-v1-proposed`. Soumia ne les a pas validées.
- Airflow, Grafana, MLflow, Superset et le Compose partagé n'étaient pas déployés sur la machine Salma.
- L'image Connect n'a pas été exécutée en AMD64 sur la machine Salma.

## Amal — finalisation 3.21, 13 décembre 2026

Constat WSL, sans relancer les traitements déjà validés.

- HEAD initial de session : `3d1bbfc20d83cfd7aaee41e3b692203e5f0bbc0d` sur `feature/amal-mlops-bi`.
- PostgreSQL 16.16 healthy. Services Compose : Kafka, Connect, MLflow, Superset, Grafana healthy. Ports observés sur `127.0.0.1`.
- Airflow 3.4.1 : API, scheduler et DAG processor actifs. Triggerer non démarré.
- Collector hôte actif, intervalle 60 s. Connecteur `smartcommerce-transactions-raw` RUNNING.
- DAG historique `amal-airflow-3-20-hist-live2` toujours success. Publication live conservée : cube 1780, prédictions 321, prévision 1.
- DAG Kafka `amal-airflow-3-20c-kafka-isolated2` toujours success. Dry-run : aucune nouvelle ligne BI/MLflow.
- MLflow : 8 runs FINISHED.
- Catalogue : 28 assets, 60 colonnes, 30 relations.
- Scripts : `mlops/infrastructure/scripts/start_smartcommerce.sh` et `stop_smartcommerce.sh`.
- Réserve disque 14 Gio respectée. Aucune image, conteneur ou volume supprimé.

Limites encore ouvertes : lag Spark non instrumenté ; règles métier PROPOSED ; RGPD non certifié ; fusion `main` non faite.
