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
