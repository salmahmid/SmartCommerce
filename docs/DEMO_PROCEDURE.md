# SmartCommerce — procédure de démonstration reproductible

**Membre :** Amal · **Date :** 13 décembre 2026 · **Étape :** 3.21  
**Topologie :** WSL hybride. Compose sur `127.0.0.1`. Airflow 3.4.1 et collector sur l'hôte WSL.

La soutenance réutilise les résultats déjà calculés. Ne pas relancer un DAG complet, ne pas réinjecter Kafka, ne pas réinitialiser un checkpoint, ne pas réentraîner.

Le DAG historique `amal-airflow-3-20-hist-live2` a exécuté une **publication live**.  
Le DAG Kafka `amal-airflow-3-20c-kafka-isolated2` a été exécuté en **publication dry-run**.  
Les événements Kafka de démonstration sont un scénario isolé. Ils ne sont pas des ventes historiques.

RAM WSL observée : 6,6 Gio. Utiliser les services de façon séquentielle si plusieurs UI doivent rester ouvertes. Les scripts quotidiens :

```bash
cd /home/amald/projects/SmartCommerce
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode demo --plan-only
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode demo
bash mlops/infrastructure/scripts/stop_smartcommerce.sh --mode demo --plan-only
```

Le mode `demo` réutilise les conteneurs déjà sains. Il n'arrête rien et ne déclenche aucun DAG.

Ordre conseillé si la RAM est tendue :

1. BI : `start_smartcommerce.sh --mode bi` — catalogue, Superset, Grafana qualité
2. ML : `start_smartcommerce.sh --mode ml` — MLflow
3. Streaming : `start_smartcommerce.sh --mode streaming` — Kafka Connect + Grafana streaming
4. Orchestration : `start_smartcommerce.sh --mode orchestration` — Airflow

---

## 1. Architecture générale

- **Service :** aucun, ou stack déjà démarrée
- **Commande :** aucune
- **Support :** `docs/ARCHITECTURE.md`, `docs/MLOPS_DEPLOYMENT.md`
- **Manipulation :** présenter Lambda puis la couche MLOps (Compose, Airflow WSL, MLflow, Superset, Grafana, catalogue)
- **Valeur attendue :** PostgreSQL 16.16, Kafka 3.9.1, Connect 7.8.0, Airflow 3.4.1, MLflow 3.18.1, Superset 4.1.2, Grafana 12.4.17, Spark 4.1.0, Delta 4.4.1, GX 1.25.0
- **Preuve :** `mlops/infrastructure/versions.md`, `docs/DECISIONS.md` D-009 à D-012
- **Limite :** le profil Compose `orchestration` n'est pas le runtime Airflow validé sur Amal

## 2. Dataset Online Retail II

- **Service :** aucun
- **Chemin :** `data/raw/online_retail_II.xlsx` (local, hors Git)
- **Manipulation :** citer UCI / Chen 2012 et le SHA-256 du rapport d'audit
- **Valeur attendue :** 1 067 371 lignes source
- **Preuve :** `reports/audit/audit_summary.json`, `docs/STATUS.md`
- **Limite :** le classeur n'est pas versionné ; Customer ID n'est pas déclaré anonymisé

## 3. Bronze / Silver / Gold et qualité

- **Service :** aucun pour les tables historiques déjà présentes
- **Chemins :** `data/delta/bronze/retail_batch`, `data/delta/silver/retail_lines`, `data/delta/gold/fact_order_line`
- **Manipulation :** montrer les chemins et les métriques agrégées, sans ouvrir de lignes clients
- **Valeur attendue :** Bronze/Silver/Gold historiques 1 067 371 ; quarantaine historique 0 ; GX accepted/reconciled true sur le run historique
- **Preuve :** `reports/ops/pipeline_metrics.json` ; `data/tmp/airflow_runs/amal-airflow-3-20-hist-live2/gx_silver_entry.json`
- **Limite :** règles métier encore `silver-rules-v1-proposed`

## 4. Scénario Lambda isolé

- **Service :** aucun pendant la soutenance si les artefacts locaux existent
- **Chemin :** `data/tmp/amal_3_20_lambda/`
- **Manipulation :** lire `wrapper_summary.json` et `amal_observed/`
- **Valeur attendue :** Bronze batch 4 ; Bronze stream 7 ; Silver 7 ; Gold 7 ; quarantaine 2 ; mismatches `{}`
- **Preuve :** `data/tmp/amal_3_20_lambda/wrapper_summary.json` ; rapport historique Salma `reports/ops/lambda_scenario_observed.json`
- **Limite :** jeu de démonstration, pas le classeur complet rejoué dans Kafka

## 5. Kafka Connect RUNNING

- **Service :** Kafka, Connect, collector
- **Commande :** `bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode streaming`
- **URL :** `http://127.0.0.1:8083/connectors/smartcommerce-transactions-raw/status`
- **Manipulation :** montrer `connector.state=RUNNING` et la tâche `RUNNING`. Topic high watermark observé : 7
- **Valeur attendue :** RUNNING / RUNNING ; collector `collection_status=ok`
- **Preuve :** `monitoring.streaming_health` ; captures Grafana session
- **Limite :** ne pas réinjecter d'événement. Lag, protocole Kafka et last ingestion restent NULL / No data

## 6. DAG Airflow historique réussi

- **Service :** Airflow local
- **Commande :** `bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode orchestration`
- **URL :** `http://127.0.0.1:8080`
- **Manipulation :** Runs → `amal-airflow-3-20-hist-live2`. Ne pas relancer
- **Valeur attendue :** success ; 17 min 56 s ; 24 success / 4 skipped / 0 failed ; mode historical + isolated + **live**
- **Preuve :** UI Airflow ; `data/tmp/airflow_runs/amal-airflow-3-20-hist-live2/` ; BI 1780 / 321 / 1
- **Limite :** le run `manual__2026-12-12T22:25:03.055169+00:00` est un faux succès conservé comme preuve, pas le run de référence. Triggerer non démarré

## 7. DAG Airflow Kafka réussi

- **Service :** Airflow + Kafka déjà utilisés
- **URL :** `http://127.0.0.1:8080`
- **Manipulation :** Runs → `amal-airflow-3-20c-kafka-isolated2`
- **Valeur attendue :** success ; 24 min 22 s ; 26 success / 2 skipped ; kafka + isolated + **dry-run** ; Bronze stream 7 ; Silver/Gold isolés 1 067 375 ; quarantaine 2 ; cube isolé 1781 ; GX accepted true ; GX reconciled false
- **Preuve :** `data/tmp/airflow_runs/amal-airflow-3-20c-kafka-isolated2/`
- **Limite :** aucune nouvelle publication BI/MLflow. Le run `amal-airflow-3-20c-kafka-isolated` a échoué (Maven) et est conservé

## 8. MLflow et comparaison des modèles

- **Service :** MLflow
- **Commande :** `bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode ml`
- **URL :** `http://127.0.0.1:5000`
- **Manipulation :** experiment `smartcommerce-sales-forecast`. Comparer les 4 runs `amal-airflow-3-20-hist-live2` et les 4 runs `amal-historical-validation`
- **Valeur attendue :** 8 runs FINISHED. Test MAE : random_forest 10710.54 ; linear_regression 12545.29 ; seasonal_lag_7 13663.03. Modèle retenu : random_forest. Prévision 2011-12-09 : 70285.67
- **Preuve :** API MLflow ; `data/tmp/airflow_runs/amal-airflow-3-20-hist-live2/ml/metrics.json`
- **Limite :** aucun nouvel entraînement. Le DAG Kafka dry-run n'a pas ajouté de run MLflow

## 9. Superset Sales Performance

- **Service :** Superset + PostgreSQL BI
- **Commande :** `bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode bi`
- **URL :** `http://127.0.0.1:8088`
- **Manipulation :** dashboard Sales Performance. Filtrer `run_id = amal-airflow-3-20-hist-live2`
- **Valeur attendue :** cube historique 1780 lignes pour ce run_id
- **Preuve :** `bi.sales_cube` ; `mlops/superset/dashboards/sales_performance.json`
- **Limite :** sans filtre run_id, deux publications historiques coexistent (`amal-historical-validation` et `amal-airflow-3-20-hist-live2`)

## 10. Superset Sales Forecasting

- **Service :** Superset
- **URL :** `http://127.0.0.1:8088`
- **Manipulation :** dashboard Sales Forecasting, même `run_id`
- **Valeur attendue :** 321 prédictions ; next-day 70285.66812508549 ; modèle `random_forest`
- **Preuve :** `bi.ml_predictions`, `bi.next_day_forecast`
- **Limite :** mêmes filtres run_id obligatoires

## 11. Grafana Pipeline Quality

- **Service :** Grafana
- **URL :** `http://127.0.0.1:3000/d/sc-pipeline-quality`
- **Manipulation :** vérifier les compteurs agrégés du dernier snapshot
- **Valeur attendue :** Bronze/Silver/Gold 1 067 371 sur le snapshot historique live du 2026-12-12 22:43:00Z
- **Preuve :** `public.pipeline_metrics`
- **Limite :** table d'agrégats uniquement

## 12. Grafana Streaming Operations

- **Service :** Grafana + collector
- **URL :** `http://127.0.0.1:3000/d/sc-streaming-ops`
- **Manipulation :** Connect HTTP Yes / UP ; connector RUNNING ; tasks 1 / 0 ; Kafka TCP Yes / UP ; freshness récente
- **Valeur attendue :** collection_status `ok`. Protocol, lag et last ingestion : No data
- **Preuve :** captures session 13 décembre 2026 ; `monitoring.streaming_health`
- **Limite :** No data est attendu tant que le lag Spark n'est pas instrumenté

## 13. Catalogue de métadonnées et lineage

- **Service :** aucun serveur
- **Chemin :** `mlops/governance/ui/index.html`
- **Commande Windows :**

```bash
explorer.exe "$(wslpath -w /home/amald/projects/SmartCommerce/mlops/governance/ui/index.html)"
```

- **Manipulation :** accueil, inventaire, lineage, ownership, classification
- **Valeur attendue :** 28 assets, 60 colonnes, 30 relations (28 transformation, 2 orchestration)
- **Preuve :** `mlops/governance/catalog.json`, `lineage.json`, validateur
- **Limite :** captures HTML encore à prendre par Amal dans le navigateur Windows

## 14. Sécurité et limites

- **Service :** aucun changement de droits
- **Manipulation :** rappeler localhost, authentification UI, rôles reader SELECT-only, `.env` hors Git
- **Valeur attendue :** `bi_superset_reader` SELECT `bi.*` ; `bi_grafana_reader` SELECT metrics/health ; pas de SELECT `public.raw`
- **Preuve :** `mlops/governance/security/access_control_matrix.md`, `privacy/rgpd_assessment.md`
- **Limite :** pas de conformité RGPD certifiée. Customer ID non anonymisé. CONNECT source résiduel pour les readers. Fusion `main` et livrables Salma/Soumia non confirmés ici
