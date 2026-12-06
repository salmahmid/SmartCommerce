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

## Encore ouvert

- Kafka Connect : PROPOSED, non exécuté. Le flux testé est la source fichier Spark, avec checkpoint. Le rejeu synthétique ne redépose pas les fichiers déjà commités.
- Aucune ligne du classeur n'a été rejouée dans Bronze stream. Le double chemin batch + flux est testé sur un jeu synthétique, pas sur les 1 067 371 lignes.
- Les règles métier restent `silver-rules-v1-proposed`. Soumia ne les a pas validées.
- Airflow, Grafana et le Compose partagé ne sont pas déployés.
- Pas de publication distante.
