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

Deux chemins de flux existent.

Le chemin fichier lit des JSON dans `data/stream_inbox`. Il reste couvert par les tests d'origine. Il ne porte pas de métadonnées Kafka.

Le chemin Kafka lit `smartcommerce.transactions.raw`. Kafka Connect JDBC Source publie la table PostgreSQL `public.raw`. Spark Structured Streaming dépose chaque record dans Bronze streaming avec le topic, la partition, l'offset, l'horodatage Kafka et le JSON d'origine. Le checkpoint reprend au dernier offset commité. Un même offset n'est pas réécrit. Un rejeu métier est un nouvel offset et reste dans Bronze. Silver garde une seule ligne par `source_row_id`.

Ce chemin a été exécuté le 6 décembre 2026 sur une pile Docker isolée, décrite dans `docs/AMAL_STREAM_PARAMETERS.md`. Le classeur complet n'a pas été rejoué dans Kafka. Le fichier `jdbc_source.proposed.json` reste une proposition non exécutée pour le Compose partagé.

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

## Couche MLOps validée sur la machine d'Amal

Après Gold, Soumia produit le cube et les prévisions. Amal publie ces agrégats, orchestre le DAG et expose les interfaces.

```text
Online Retail II → Batch / Kafka → Bronze → Silver → Gold
        → Analytics / ML
        → Publication BI PostgreSQL / MLflow / Grafana
```

Topologie Amal : PostgreSQL, Kafka, Connect, MLflow, Superset et Grafana dans Compose `smartcommerce`, liés à `127.0.0.1`. Airflow 3.4.1 et le collector tournent sur l'hôte WSL. Le profil Compose `orchestration` n'est pas le runtime Airflow utilisé pour la démonstration.

Deux modes DAG ont été validés : historique isolé avec publication live, et Kafka isolé avec publication dry-run. Les chemins isolés sont sous `data/tmp/airflow_runs/<run_id>/`. Les tables historiques restent inchangées.

## Ce qui n'est pas dans ce dépôt

- Agrégats de chiffre d'affaires, RFM, segmentation : Soumia, à partir de `gold/fact_order_line`.
- Les modules Salma et Soumia restent propriétaires de leurs contrats. Amal ne les a pas modifiés pendant la finalisation 3.21.
