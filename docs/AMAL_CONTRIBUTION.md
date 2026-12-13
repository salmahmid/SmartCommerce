# Contribution individuelle — Amal

**Périmètre :** MLOps, BI, monitoring, orchestration, gouvernance.  
**Branche :** `feature/amal-mlops-bi`  
**Date du constat :** 13 décembre 2026

Ce texte décrit uniquement le travail d'Amal observable dans le dépôt, les commits et les preuves locales. Il ne rédige pas les contributions de Salma ou de Soumia.

## Responsabilités exercées

- Compose partagé `smartcommerce`, distinct de la pile isolée Salma
- Publications PostgreSQL BI et monitoring
- MLflow tracking 3.18.1
- Superset 4.1.2 et Grafana 12.4.17
- Airflow 3.4.1 en topologie hybride WSL
- Collector hôte pour `monitoring.streaming_health`
- Catalogue JSON/HTML, lineage, classification, ownership
- Scripts de démarrage et d'arrêt reproductibles

## Commits de la branche (Amal)

- `9d5c0e7` feat(mlops): add end-to-end orchestration, BI and governance
- `ada2216` fix(mlops): harden runtime isolation and preserve Airflow failure status
- `c8e48ad` fix(mlops): finalize validated BI dashboards and tracking deployment
- `6513854` feat(mlops): integrate local Airflow orchestration and Kafka monitoring
- `1422af8` fix(mlops): render live Grafana streaming stats and document Airflow failure gates
- `3d1bbfc` fix(mlops): run isolated Kafka DAG ingest with local Spark jars

Le commit de finalisation 3.21 est ajouté après ces sauvegardes.

## Résultats Amal retenus

- DAG historique live `amal-airflow-3-20-hist-live2` : success, publication BI réelle, 4 nouveaux runs MLflow
- DAG Kafka isolé dry-run `amal-airflow-3-20c-kafka-isolated2` : success, aucune nouvelle publication BI/MLflow
- Lecteurs PostgreSQL `bi_superset_reader` et `bi_grafana_reader` appliqués, Salma JDBC inchangé
- Catalogue : 28 assets, 60 colonnes, 30 relations de lineage

## Limites de cette contribution

- Pas de fusion dans `main`
- Pas de déclaration de livraison collective
- Pas de conformité RGPD certifiée
- Lag Spark non instrumenté
- Image runtime Airflow+Spark et image collector Compose non construites
- Captures catalogue HTML encore à confirmer visuellement par Amal
