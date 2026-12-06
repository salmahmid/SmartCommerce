# Contrat de données

Statut du contrat : PROPOSED pour les règles métier, IMPLEMENTED pour le schéma technique dès que `docs/STATUS.md` cite une exécution de tests réussie. Les chiffres de cette page viennent de `reports/audit/audit_summary.json`, vérifié le 5 décembre 2026 : somme des feuilles égale au total, pourcentages de manquants recalculés, SHA-256 du classeur identique au rapport.

## Dictionnaire source

Jeu : Online Retail II, deux feuilles `Year 2009-2010` et `Year 2010-2011`.

| Colonne source | Type observé à l'audit | Rôle | Nulls observés |
| --- | --- | --- | --- |
| Invoice | string | Identifiant de facture. Une valeur qui commence par `C` est, dans la documentation UCI du jeu, une annulation. | 0 |
| StockCode | string | Code produit. Le jeu contient aussi des codes non produits ; leur liste n'est pas mesurée ici. | 0 |
| Description | object | Libellé produit. | 4 382 (0,41 %) |
| Quantity | int64 | Quantité de la ligne. Peut être négative. | 0 |
| InvoiceDate | datetime64[us], sans fuseau | Horodatage métier de la facture. | 0 |
| Price | float64 | Prix unitaire. | 0 |
| Customer ID | string | Identifiant client. Conservé en texte. | 243 007 (22,77 %) |
| Country | str | Pays du client tel que publié. | 0 |

Période métier publiée : `2009-12-01 07:45:00` à `2011-12-09 12:50:00`.

Volumes publiés : 1 067 371 lignes, dont 525 461 sur 2009-2010 et 541 910 sur 2010-2011. 53 628 factures, 5 305 produits, 5 942 clients identifiés, 43 pays. Le décompte des clients ignore les identifiants absents, comme `Series.nunique`.

## Anomalies mesurées

| Constat | Mesure | Traitement dans ce pipeline |
| --- | --- | --- |
| Clients non identifiés | 243 007 | Conservés. Flag `customer_id_missing`. Aucune suppression. |
| Descriptions absentes | 4 382 | Conservées. Flag `description_missing`. |
| Doublons exacts, copies supplémentaires | 34 335 | `duplicated()` avec conservation de la première occurrence. Les deux lignes source restent. Flag `exact_duplicate_candidate` sur chaque membre du groupe. La suppression est PROPOSED comme interdite tant que le sens métier n'est pas validé. |
| Quantités négatives | 22 950 | Conservées. Ce ne sont pas toutes des lignes invalides. |
| Quantités nulles | 0 | Flag `zero_quantity` prévu, non observé sur le classeur. |
| Prix négatifs | 5 | Conservés. Flag `negative_price`. |
| Prix nuls | 6 202 | Conservés. Flag `zero_price`. |
| Lignes dont la facture commence par `C` | 19 494 | Flag `cancellation_candidate`. Le lien avec un avoir ou un retour reste PROPOSED. |
| Quantités, prix ou dates illisibles | 0 | — |

Croisements mesurés par `anomaly_profile` le 5 décembre 2026, au cours de `tests/test_audit_recompute.py` (`1 passed in 25.04s`). Le test a aussi revu le rapport publié et l'a trouvé identique. Le fichier `reports/audit/anomaly_profile.json` reprend ces comptes.

| Croisement | Mesure |
| --- | --- |
| Facture en `C` et quantité négative | 19 493 |
| Facture en `C` et quantité positive ou nulle | 1 |
| Quantité négative sans marqueur `C` | 3 457 |
| Prix négatif et marqueur `C` | 0 |
| Prix nul et marqueur `C` | 0 |
| Lignes qui appartiennent à un groupe de doublon exact | 67 242 |

Contrôles d'identité, tous vrais sur cette exécution :

- 19 493 + 1 = 19 494 lignes dont la facture commence par `C`.
- 19 493 + 3 457 = 22 950 quantités négatives.
- Le jeu n'a aucune quantité nulle, donc l'unique ligne en `C` non négative a une quantité positive.
- Les 5 prix négatifs et les 6 202 prix nuls sont portés par des factures qui ne commencent pas par `C`.
- 67 242 − 34 335 = 32 907 groupes de doublons exacts. `34 335` compte les copies supplémentaires (`duplicated()`, on garde la première). `67 242` compte chaque ligne du groupe (`duplicated(keep=False)`).

Ces croisements décrivent la source. Ils ne décident pas quels lignes exclure.

## Bronze

Les huit colonnes source gardent leur nom, y compris `Customer ID`. Colonnes techniques :

| Colonne | Sens |
| --- | --- |
| `_source_row_id` | Identité stable de la ligne source |
| `_source_file` | Nom du fichier, sans répertoire |
| `_source_sheet` | Nom de la feuille, ou `simulated` pour le simulateur |
| `_source_row_number` | Rang de la ligne de données, à partir de 1 |
| `_excel_row_number` | Rang Excel si l'en-tête occupe la ligne 1. Nul pour un événement simulé sans classeur. |
| `_ingestion_mode` | `batch` ou `streaming` |
| `_ingestion_timestamp` | Horloge d'ingestion |
| `_batch_id` | Identifiant du passage |
| `_bronze_event_id` | Identité de l'événement de dépôt |
| `_event_timestamp` | Horloge du simulateur, nulle en batch |

Tables : `data/delta/bronze/retail_batch` et `data/delta/bronze/retail_stream`. Elles sont locales et ignorées par Git.

Delta Lake refuse une espace dans un nom de colonne tant que le column mapping n'est pas actif. La session l'active (`name`, reader 2, writer 5) pour garder `Customer ID`.

## Silver

Chargement batch du 6 décembre 2026 : 1 067 371 lignes Silver, 0 en quarantaine, 243 007 `customer_id_missing`, 19 494 `cancellation_candidate`. Ces deux derniers comptes rejoignent l'audit. Le flux du classeur n'était pas chargé, donc `rows_observed_on_both_paths` vaut 0. Détail dans `docs/STATUS.md`.

Grain : une ligne par `source_row_id`.

| Colonne | Source | Règle |
| --- | --- | --- |
| `source_row_id` | `_source_row_id` | Clé de réconciliation |
| `invoice` | Invoice | Texte trimé |
| `invoice_date`, `business_timestamp` | InvoiceDate | Horloge métier, sans conversion de fuseau |
| `stock_code` | StockCode | Texte trimé |
| `description` | Description | Vide ramené à null |
| `quantity` | Quantity | Entier long, signe conservé |
| `price` | Price | `decimal(18,4)` après arrondi à 4 décimales. Arrondi PROPOSED. |
| `price_raw` | Price | Double d'origine, pour trace |
| `line_amount` | quantity × price | PROPOSED. Peut être négatif. |
| `customer_id` | Customer ID | Null si absent ou blanc. Jamais imputé. |
| `customer_id_missing` | dérivé | Booléen |
| `country` | Country | Texte trimé |
| `is_cancellation_candidate` | Invoice commence par `C` | PROPOSED |
| `quality_flags` | liste | Anomalies métier conservées |
| `quality_status` | constant | `accepted` |
| `rule_set_version` | constant | `silver-rules-v1-proposed` |
| `seen_in_batch`, `seen_in_stream`, `bronze_event_count` | réconciliation | Trace Lambda |
| `first_ingestion_timestamp`, `last_ingestion_timestamp` | Bronze | Première et dernière ingestion de cet identifiant |
| `selected_ingestion_mode` | Bronze | `batch` si les deux chemins existent |
| `selected_ingestion_timestamp` | Bronze | Horloge du dépôt retenu |
| `event_timestamp` | flux | Nulle en batch |
| `bronze_event_id`, `source_file`, `source_sheet`, `source_row_number`, `excel_row_number`, `batch_id` | Bronze | Traçabilité |

### Quarantaine

`data/delta/silver/retail_quarantine`. La ligne Bronze d'origine est conservée, avec `hard_failures` et `quality_status = quarantined`. Elle n'entre pas dans Silver accepté ni dans Gold.

Défauts structurels, IMPLEMENTED comme porte :

- `source_row_id_missing`
- `invoice_missing` (null ou blanc)
- `stock_code_missing`
- `quantity_missing`
- `price_missing`
- `invoice_date_missing`
- `country_missing`

### Flags métier conservés dans Silver

- `customer_id_missing`
- `description_missing`
- `negative_quantity`
- `zero_quantity`
- `negative_price`
- `zero_price`
- `cancellation_candidate`
- `negative_quantity_without_cancellation_marker`
- `cancellation_marker_without_negative_quantity`
- `exact_duplicate_candidate`

Great Expectations contrôle, à l'entrée de la partition acceptée, que `Invoice`, `StockCode`, `Quantity`, `Price`, `InvoiceDate`, `Country` et `_source_row_id` sont non nulles. Un échec sur cette partition arrête le job Silver. Le contrôle GX du jeu réconcilié complet est enregistré dans `reports/quality/gx_silver_entry.json` et peut échouer : c'est le signal qu'une ligne est partie en quarantaine. Les chaînes blanches sont quarantainées par Spark ; GX ne les traite que comme nulles si elles le sont vraiment. Cette différence est volontaire et testée.

## Gold — interface pour Soumia

Table dérivée : `data/delta/gold/fact_order_line`.

Même colonnes que Silver accepté, listées dans `data_engineering/common/schema.py` (`GOLD_FACT_COLUMNS`). Aucun KPI n'est calculé. Soumia agrège cette table. Les annulations, retours candidats, prix nuls ou négatifs et clients inconnus y sont encore présents, avec leurs flags.

`line_amount` est une colonne PROPOSED. Soumia peut la recalculer.

## Bronze streaming Kafka

Présent seulement sur le chemin `readStream.format("kafka")`. Le Bronze batch et le flux fichier n'ont pas ces colonnes. `unionByName` tolère l'écart.

| Colonne | Sens |
| --- | --- |
| `_kafka_topic` | Topic lu. Le scénario exécuté utilise `smartcommerce.transactions.raw`. |
| `_kafka_partition` | Partition du record. |
| `_kafka_offset` | Offset du record. Identifie le message, pas la ligne métier. |
| `_kafka_timestamp` | Horodatage du record Kafka. Recopié dans `_ingestion_timestamp` sur ce chemin. |
| `_kafka_value` | JSON d'origine, y compris pour une ligne ensuite mise en quarantaine. |

`_source_row_id` reste `SHA-256(fichier|feuille|numéro)`. Il peut se répéter si le même événement est inséré deux fois dans la table source. `_bronze_event_id` vaut `SHA-256(topic|partition|offset)` et ne se répète pas pour un même record.

## Contrat pour Amal

Métriques agrégées écrites par `scripts/07_metrics.sh` dans `reports/ops/pipeline_metrics.json` :

- `bronze_batch_rows`, `bronze_stream_rows`, `silver_rows`, `quarantine_rows`, `gold_fact_rows`
- `rows_observed_on_both_paths`
- `silver_rows_with_customer_id_missing`
- `silver_cancellation_candidates`
- `generated_at`

Pas d'identifiant client dans ce fichier. Le SQL proposé pour Grafana est `data_engineering/ops/grafana/pipeline_metrics.sql`. Le DAG proposé est `data_engineering/ops/airflow/smartcommerce_pipeline.py`.

Les paramètres du flux exécuté sont dans `docs/AMAL_STREAM_PARAMETERS.md`. Le Compose partagé n'est pas dans ce dépôt et n'a pas été modifié.
