# Passation Data Engineering — Salma

Date : 6 décembre 2026. Branche : `feature/salma-data-engineering`. Dépôt : https://github.com/salmahmid/SmartCommerce.git.

Ce document décrit le travail réellement exécuté. L'intégration collective avec les briques de Soumia et d'Amal n'a pas été jouée de bout en bout. Elle n'est pas validée.

## Périmètre

Salma couvre l'audit, l'ingestion batch, l'ingestion streaming, Kafka Connect, Spark, Delta Lake et Great Expectations.

Hors périmètre, et non implémenté ici : KPI, Spark SQL métier, features, MLlib, dashboards, Airflow déployé, MLflow, Superset, Grafana déployé, Compose partagé.

## Commits

| Commit | Contenu |
| --- | --- |
| `943f9758486bce71b060a522f940dd7e7bb0b7cf` | Lac Delta local et audit verrouillé |
| `75d71332f74fbd45f6e818ce76bc5231564cc117` | Installation, téléchargement UCI, port 5432 |
| `141672acc4a4b46edbbf42a934157a95b02d92be` | Ingestion Kafka JDBC et réconciliation Lambda isolée |

`main` n'existe pas. Elle ne doit être créée qu'à partir d'un commit commun, avec le même historique, après validation collective.

## Preuves d'exécution

Audit et batch historique, déjà publiés avant ce commit :

- Classeur Online Retail II, SHA-256 `bcbe73b35f5b7babf197fb0cb983a11f5d9ff929078d4aa53d171b1f2df2e980`.
- 1 067 371 lignes. Premier passage Bronze : 1 067 371 ajoutées. Second passage : 0.
- Silver 1 067 371, quarantaine 0, Gold 1 067 371.
- Great Expectations sur ce chargement : succès, `element_count` 1 067 371, `unexpected_count` 0. Rapport : `reports/quality/gx_silver_entry.json`.
- Métriques : `reports/ops/pipeline_metrics.json`, horodaté `2026-12-06T00:07:35Z`.
- 243 007 clients absents et 19 494 factures en `C` sont encore dans Silver et Gold.

Scénario Lambda isolé, 6 décembre 2026. Les comptes étaient fixés dans `data_engineering/ops/lambda_scenario/expected.json` avant l'exécution. L'observé est `reports/ops/lambda_scenario_observed.json`. `mismatches` est vide.

Le flux Kafka de cette démo compte 7 événements, pas le classeur. Quatre lignes étaient déjà dans le batch de démo. Cinq événements forment la première vague, dont le rejeu de la ligne historique. Deux événements suivent le premier redémarrage. Bronze streaming finit à 7 offsets distincts. Silver réconcilie 9 identifiants de démo : 7 acceptés dans Gold, 2 en quarantaine.

| Contrôle | Observé |
| --- | --- |
| Batch de démo, avant et après le flux | 4 |
| Stream après la première vague, puis après redémarrage | 5, puis 5. `numInputRows` = 0 |
| Stream final, puis après second redémarrage | 7, puis 7. `numInputRows` = 0 |
| Réconcilié, Silver, quarantaine, Gold | 9, 7, 2, 7 |
| Second calcul | Gold 7, quarantaine 2 |
| Rejeu de la ligne historique | facture `H-100`, quantité 4, vue des deux chemins, 2 événements Bronze |
| Nouvelle ligne rejouée | quantité 8, 2 événements Bronze |
| Annulation, client inconnu, retour sans `C` | chacun présent dans Gold |
| Facture absente et prix absent | quarantaine, et JSON d'origine encore dans Bronze |

Great Expectations sur les 7 lignes acceptées : succès, 0 valeur inattendue. Sur les 9 lignes réconciliées : échec, 1 facture nulle et 1 prix nul. Rapport : `reports/ops/lambda_scenario_gx.json`.

Les tables historiques sont restées à 1 067 371 / 1 067 371 / 1 067 371 / 0 avant et après cette démo.

Tests :

- `scripts/09_lambda_demo.sh` : `1 passed in 131.04s`.
- `bash scripts/08_test.sh -q`, sans relancer Kafka : `18 passed, 1 skipped in 101.18s`. Le test sauté est le scénario live, déjà passé. Les 13 tests du commit `75d7133` et les 5 tests de `tests/test_kafka_bronze.py` sont dans les 18.

Images exécutées en `linux/arm64` : `postgres:16-alpine`, `apache/kafka:3.9.1`, `smartcommerce-salma-connect:7.8.0` (base `confluentinc/cp-kafka-connect:7.8.0` plus JDBC `10.7.4`). Les manifestes contiennent aussi `linux/amd64`. AMD64 n'a pas été exécuté.

## Reproduire

Prérequis : Java 17, le virtualenv documenté dans `docs/INSTALL.md`, Docker Engine. Ne pas publier PostgreSQL sur 5432.

```bash
source scripts/env.sh
scripts/00_download_dataset.sh
scripts/02_bronze_batch.sh
scripts/05_silver.sh
scripts/06_gold.sh
scripts/07_metrics.sh
bash scripts/08_test.sh -q
scripts/09_lambda_demo.sh
```

`scripts/09_lambda_demo.sh` est la seule commande qui lance le scénario live. Elle exporte `SMARTCOMMERCE_RUN_KAFKA=1`. Un `pytest` ordinaire saute ce test et affiche `BLOCKED` : ce n'est pas un échec, et ce n'est pas une deuxième preuve.

La commande refuse le port hôte 5432. Elle exécute `docker compose down -v` uniquement sur le projet `smartcommerce-salma-stream`, vérifie que 5433, 9092 et 8083 sont libres, reconstruit la pile, puis lance `tests/test_lambda_kafka.py`. Les volumes de cette pile sont donc recréés à chaque relance. Sans ce reset, Kafka contient encore les 7 événements et le test ne peut plus retrouver les comptes attendus.

Cette commande ne stoppe pas les conteneurs étrangers. Le 6 décembre 2026, `maintidoc-postgres` occupait toujours 5432 après le test.

Le mot de passe `local-dev-only` de `data_engineering/ops/local/.env.example` ne sert qu'à cette base de démo. Ce n'est pas un secret de production. Aucun fichier `.env` réel n'est suivi.

## Interface pour Soumia

Lire `data/delta/gold/fact_order_line` et `docs/DATA_CONTRACT.md`. Aucun KPI n'est calculé.

Le grain est la ligne. `source_row_id` est stable. Si le batch et le flux portent le même identifiant, la charge retenue est celle du batch et les quantités ne sont pas additionnées. `seen_in_batch`, `seen_in_stream` et `bronze_event_count` gardent la trace.

Les clients absents, les quantités négatives, les prix nuls ou négatifs, les doublons exacts et les factures qui commencent par `C` restent dans Gold, avec `quality_flags`. Les écarts structurels vont dans `data/delta/silver/retail_quarantine`. L'original reste dans Bronze.

`line_amount`, le marqueur d'annulation et le fuseau `Europe/London` sont proposés. La version est `silver-rules-v1-proposed`. Soumia ne l'a pas validée.

## Interface pour Amal

Les paramètres tenus par l'exécution locale sont dans `docs/AMAL_STREAM_PARAMETERS.md`.

- Topic : `smartcommerce.transactions.raw`
- Connecteur : JDBC Source, table `public.raw`, mode `incrementing`, colonne `event_seq`
- Réseau interne utilisable tel quel : `postgres:5432`, `kafka:29092`, `kafka-connect:8083`
- Kafka vu depuis la machine hôte : `localhost:9092`
- PostgreSQL hôte de la pile de test : `localhost:5433`. Ne pas prendre 5432.
- Paquet Spark : `org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0`
- Colonnes Kafka dans Bronze streaming : `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_timestamp`, `_kafka_value`

Le fichier `data_engineering/ops/kafka_connect/jdbc_source.proposed.json` n'a pas été exécuté. Le modèle exécuté est `jdbc_source.local.template.json`. Le DAG Airflow et le SQL Grafana restent des propositions. Le Compose partagé n'est pas dans ce dépôt et n'a pas été modifié.

## Limites restantes

- AMD64 : présent dans les manifestes, non exécuté.
- Streaming : 7 événements de démo. Les 1 067 371 lignes du classeur n'ont pas été publiées dans Kafka.
- Règles métier : `silver-rules-v1-proposed`, en attente de Soumia.
- Infrastructure d'Amal : non intégrée. Airflow, Grafana, MLflow, Superset et le Compose partagé n'ont pas tourné avec ce pipeline.
- L'intégration collective n'est pas validée. Aucun passage commun batch, flux, KPI et orchestration n'a été exécuté.
