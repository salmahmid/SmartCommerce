# Architecture

Architecture Lambda. Le batch et le streaming atterrissent dans deux tables Bronze distinctes. Silver réconcilie ces tables. Gold publie le grain ligne de commande pour Soumia.

```text
online_retail_II.xlsx
        │
        ▼
  staging Parquet ─────────► Bronze batch Delta
                                    │
simulateur JSON                     │
        │                           │
        ▼                           │
  Spark Structured Streaming        │
  checkpoint + reprise              │
        │                           │
        ▼                           │
  Bronze stream Delta               │
        │                           │
        └──────────┬────────────────┘
                   ▼
        réconciliation par source_row_id
        batch prioritaire, pas de somme
                   │
                   ▼
        règles structurelles + flags métier
                   │
         ┌─────────┴──────────┐
         ▼                    ▼
   Silver accepté      Quarantaine
         │
         ▼
   Great Expectations
   sur la partition acceptée
         │
         ▼
   Gold fact_order_line
```

Kafka Connect JDBC Source est décrit dans `data_engineering/ops/kafka_connect/jdbc_source.proposed.json`. Statut : PROPOSED. Le classeur Excel n'est pas une source JDBC. Le connecteur suppose une table `retail_stream_outbox`. Ce chemin n'a pas été exécuté.

Le moteur de flux testé localement est Spark Structured Streaming sur des fichiers JSON. Le simulateur écrit le même contrat d'événement que le futur message Kafka. Le remplacement de la source fichier par `readStream.format("kafka")` reste à faire quand un broker validé par l'équipe sera disponible.

## Horloges

| Horloge | Colonne | Sens |
| --- | --- | --- |
| Métier | `InvoiceDate`, puis `business_timestamp` | Date de facture publiée par la source. Elle est naïve, sans fuseau appliqué. |
| Événement | `event_timestamp` | Horloge du simulateur. Nulle sur le chemin batch. |
| Ingestion | `_ingestion_timestamp`, `selected_ingestion_timestamp`, `first_ingestion_timestamp`, `last_ingestion_timestamp` | Moment du dépôt dans Bronze. |

Le fuseau `Europe/London` est une hypothèse PROPOSED. Aucune conversion n'est appliquée.

## Identité et réconciliation

`source_row_id = SHA-256(nom_de_fichier|feuille|numéro_de_ligne)`.

Le numéro de ligne commence à 1 pour la première ligne de données. Avec l'en-tête lu par pandas, cela correspond à la ligne Excel 2. Deux feuilles peuvent donc porter le numéro 1 sans collision.

Silver garde une ligne par `source_row_id`. Si le batch et le flux portent le même identifiant, la charge métier retenue est celle du batch. Les quantités ne sont pas additionnées. `seen_in_batch`, `seen_in_stream` et `bronze_event_count` conservent la trace des deux chemins.

Les deux tables Bronze restent append-only. Silver et Gold sont des dérivés reconstruits en écrasement. Un second passage batch n'ajoute pas une ligne dont le `source_row_id` est déjà présent.

## Qualité

Les contrôles structurels envoient la ligne en quarantaine. Les anomalies métier restent dans Silver avec `quality_flags`. Great Expectations 1.25 vérifie la non-nullité des colonnes structurelles sur la partition acceptée. Le rapport GX ne conserve que des comptes, pas les valeurs inattendues.

Le détail des règles est dans `docs/DATA_CONTRACT.md`. Tant que l'équipe ne les a pas validées, leur version est `silver-rules-v1-proposed`.

## Ce qui n'est pas dans ce dépôt

- Agrégats de chiffre d'affaires, RFM, segmentation : Soumia, à partir de `gold/fact_order_line`.
- Orchestration déployée, dashboards, MLflow, Superset : Amal. Les commandes, le DAG proposé, le SQL Grafana et le dictionnaire de métriques sont dans `scripts/` et `data_engineering/ops/`.
