# Contrat de sorties Analytics & Machine Learning

Ce contrat décrit l’exécution historique du 7 décembre 2026. Soumia publie le cube, l’évaluation et le modèle. Salma fournit la table Gold. Amal est responsable de l’intégration Airflow, MLflow et Superset. Ces trois intégrations restent à réaliser.

## Environnement et entrée

Exécution vérifiée sous Ubuntu 26.04 WSL2 AMD64, avec Python 3.11.11, Java 17.0.21.1 et le virtualenv utilisateur `~/.venvs/smartcommerce-3.11`. Spark tourne sur CPU avec `local[2]`, un tas driver de 2 Gio et quatre partitions de shuffle. La session Spark utilise UTC, comme le pipeline Gold. Aucune conversion métier vers Europe/London n’est appliquée.

| Dépendance | Version utilisée |
|---|---:|
| PySpark | 4.1.0 |
| Delta Lake (`delta-spark`) | 4.4.1 |
| Great Expectations | 1.25.0 |
| PyArrow | 18.1.0 |
| pytest | 9.2.0 |
| Pandas | 3.1.2 |
| NumPy | 2.4.6 |
| openpyxl | 3.1.5 |
| Matplotlib | 3.11.2 |

Les versions sont définies dans `data_engineering/requirements-spark.txt`, `data_engineering/audit/requirements-audit.txt` et `constraints-runtime.txt`. Spark résout `io.delta:delta-spark_4.1_2.13:4.4.1`. `pip check` a réussi dans l’environnement utilisé.

L’entrée est `data/delta/gold/fact_order_line`, au grain `source_row_id`. Le batch historique contient 1 067 371 lignes et autant d’identifiants distincts. Les commandes Analytics lisent Gold existante.

## Commandes à orchestrer dans Airflow

Configurer ces commandes dans deux tâches après la publication de Gold. Le répertoire de travail, le virtualenv et la table doivent être accessibles sur le worker. Les valeurs ci-dessous correspondent au worker WSL utilisé pour le test et au batch historique.

```bash
# Préambule pour chacune des deux tâches Bash
set -euo pipefail
cd /mnt/c/Users/SOUMIA/SmartCommerce
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
PYTHON="$HOME/.venvs/smartcommerce-3.11/bin/python"
export PYSPARK_PYTHON="$PYTHON"
: "${SMARTCOMMERCE_RUN_DIR:?Définir un dossier de sortie unique pour ce run}"
GOLD="$PWD/data/delta/gold/fact_order_line"
```

```bash
# Tâche Analytics, après le préambule
"$PYTHON" -m analytics_ml.kpis \
  --gold "$GOLD" \
  --expected-count 1067371 \
  --cube-output "$SMARTCOMMERCE_RUN_DIR/cube"
```

```bash
# Tâche ML, après le préambule
"$PYTHON" -m analytics_ml.forecast \
  --gold "$GOLD" \
  --last-complete-date 2011-12-08 \
  --output "$SMARTCOMMERCE_RUN_DIR/ml"
```

- `--gold` désigne une table Delta. Par défaut, les deux CLI utilisent la table Gold du dépôt.
- `--expected-count` rend le contrôle du volume bloquant. La valeur ci-dessus est propre à l’historique UCI. Le CLI KPI contrôle aussi le grain même lorsque cet argument est absent.
- `--cube-output` active l’export Parquet. `--output` active l’écriture des artefacts ML. Chaque chemin de sortie doit être neuf.
- `--last-complete-date` est une date ISO inclusive. La date historique du 8 décembre exclut les transactions partielles du 9 décembre, dont la dernière est à 12 h 50.
- Les tâches propagent un code de sortie non nul en cas d’échec. Un export interrompu peut laisser un dossier partiel. Utiliser un nouveau chemin pour une nouvelle tentative. Dans ce dépôt, placer les sorties locales sous `data/tmp/`, ignoré par Git.

## Classification métier et profil

Les règles restent **PROPOSED**. Le flag Gold `is_cancellation_candidate` a priorité. Il correspond à une facture commençant par C après suppression des espaces périphériques et passage en majuscules. Les lignes restantes deviennent des ventes si `quantity > 0` et `price > 0`. Les autres deviennent des ajustements. Dans Gold, les 6 202 lignes à prix nul, les 5 à prix négatif et les 3 457 à quantité négative sans marqueur d’annulation relèvent des ajustements. Ces conditions peuvent se recouper.

Les **67 242 lignes membres d’un groupe de doublons candidats restent conservées** et participent aux mesures. Le montant signé somme `line_amount` de Gold, calculé dans Silver à partir de la quantité et du prix arrondi à quatre décimales. **Ce montant signé ne représente pas un CA net comptable validé.** Les valeurs de clients absentes restent dans les lignes et sont ignorées par le décompte distinct des clients identifiés.

| Profil global | Mesure observée |
|---|---:|
| Lignes et identifiants distincts | 1 067 371 chacun |
| Premier et dernier horodatage de facture | 2009-12-01 07:45 et 2011-12-09 12:50 |
| Factures, codes produits et pays distincts | 53 628, 5 304, 43 |
| Lignes avec client absent | 243 007 |
| Lignes marquées doublons candidats | 67 242 |
| Percentiles approximatifs P1, P50 et P99 de `line_amount` | −7,9500, 9,9000 et 180,0000 |

Silver retire l’espace final qui distingue les codes bruts `47503J ` et `47503J`. Cette normalisation explique l’écart entre 5 305 codes dans le staging et 5 304 dans Gold.

## Cube Spark SQL et KPIs

Les dimensions sont le mois de `invoice_date`, représenté par le premier jour du mois, le pays Gold et la catégorie de ligne. **Le produit ne fait pas partie des dimensions du cube implémenté.** Le code produit sert au profil global.

```sql
SELECT invoice_month, country, line_category,
       grouping_id(invoice_month, country, line_category) AS grouping_level,
       count(*) AS line_count,
       count(DISTINCT invoice) AS invoice_count,
       count(DISTINCT customer_id) AS identified_customer_count,
       sum(quantity) AS signed_quantity,
       sum(line_amount) AS signed_line_amount,
       sum(CASE WHEN line_category = 'sale' THEN line_amount ELSE 0 END)
           AS gross_sales_amount,
       count(DISTINCT CASE WHEN line_category = 'sale' THEN invoice END)
           AS sales_invoice_count
FROM {categories}
GROUP BY CUBE(invoice_month, country, line_category)
```

`{categories}` est le DataFrame transmis à `spark.sql`. PySpark ajoute `average_sales_invoice_amount = round(try_divide(gross_sales_amount, sales_invoice_count), 4)`. La valeur est `NULL` lorsque le nombre de factures avec vente est nul.

| Niveau | Dimensions conservées | Lignes |
|---:|---|---:|
| 0 | Mois × pays × catégorie | 949 |
| 1 | Mois × pays | 594 |
| 2 | Mois × catégorie | 75 |
| 3 | Mois | 25 |
| 4 | Pays × catégorie | 90 |
| 5 | Pays | 43 |
| 6 | Catégorie | 3 |
| 7 | Total global | 1 |

Les bits 4, 2 et 1 indiquent l’agrégation du mois, du pays et de la catégorie. Les huit niveaux ont été rapprochés du volume Gold et du CA brut global.

| KPI | Global | Ventes | Annulations candidates | Ajustements |
|---|---:|---:|---:|---:|
| `line_count` | 1 067 371 | 1 041 670 | 19 494 | 6 207 |
| `invoice_count` | 53 628 | 40 077 | 8 292 | 5 384 |
| `identified_customer_count` | 5 942 | 5 878 | 2 572 | 51 |
| `signed_quantity` | 10 608 492 | 11 420 305 | −490 992 | −320 821 |
| `signed_line_amount` | 19 287 250,5680 | 20 972 594,5680 | −1 526 667,8600 | −158 676,1400 |
| `gross_sales_amount` | 20 972 594,5680 | 20 972 594,5680 | 0,0000 | 0,0000 |
| `sales_invoice_count` | 40 077 | 40 077 | 0 | 0 |
| `average_sales_invoice_amount` | 523,3075 | 523,3075 | `NULL` | `NULL` |

Une facture ou un client peut apparaître dans plusieurs groupes. Les distincts se lisent au grain recherché. Pour Superset, filtrer un niveau du cube et utiliser une **interface de données compatible avec le Parquet**, dont le moteur SQL et le raccordement restent à définir avec Amal.

## Schémas Parquet observés

`cube/` contient 1 780 lignes avec une clé de groupe composée du niveau et des dimensions conservées.

| Colonne | Type Parquet lu via PyArrow | Nullable |
|---|---|---|
| `invoice_month` | `date32[day]` | Oui |
| `country` | `string` | Oui |
| `line_category` | `string` | Oui |
| `grouping_level` | `int64` | Non |
| `line_count` | `int64` | Non |
| `invoice_count` | `int64` | Non |
| `identified_customer_count` | `int64` | Non |
| `signed_quantity` | `int64` | Oui |
| `signed_line_amount` | `decimal128(28, 4)` | Oui |
| `gross_sales_amount` | `decimal128(28, 4)` | Oui |
| `sales_invoice_count` | `int64` | Non |
| `average_sales_invoice_amount` | `decimal128(29, 4)` | Oui |

`ml/test_predictions/{seasonal_lag_7,linear_regression,random_forest}/` contient un Parquet par modèle, avec une ligne par date cible et 107 lignes par modèle.

| Colonne | Type Parquet lu via PyArrow | Nullable |
|---|---|---|
| `target_date` | `date32[day]` | Non |
| `actual` | `double` | Non |
| `prediction` | `double` | Oui pour la baseline, non pour les deux régressions |

## Features et benchmark J+1

La cible y(t) est le CA brut proposé du jour t, tous pays confondus. Le calendrier journalier comble les dates internes sans transaction à zéro. Les 28 premiers jours initialisent les fenêtres. L’ordre des features fait partie du contrat d’inférence.

| Position | Feature | Définition |
|---:|---|---|
| 1 | `lag_1` | y(t−1) |
| 2 | `lag_7` | y(t−7) |
| 3 | `lag_14` | y(t−14) |
| 4 | `lag_28` | y(t−28) |
| 5 | `prior_mean_7` | Moyenne de y(t−7) à y(t−1) |
| 6 | `prior_mean_28` | Moyenne de y(t−28) à y(t−1) |
| 7 | `day_of_week` | Jour de semaine de t, dimanche = 1 et samedi = 7 |
| 8 | `day_of_month` | Jour du mois de t |
| 9 | `month` | Mois de t |
| 10 | `is_weekend` | 1 le samedi ou le dimanche, 0 sinon |

| Partition chronologique | Début inclus | Fin incluse | Dates |
|---|---|---|---:|
| Entraînement | 2009-12-29 | 2011-05-09 | 497 |
| Validation | 2011-05-10 | 2011-08-23 | 106 |
| Test | 2011-08-24 | 2011-12-08 | 107 |

Le découpage 70/15/15 utilise les rangs des dates cibles. Les fenêtres s’arrêtent à t−1. Le test de fuite vérifie que la modification de la cible ou du futur laisse ses features inchangées. Les estimateurs du benchmark sont ajustés sur la seule partition d’entraînement. La sélection utilise le MAE de validation. Les trois modèles ont été évalués sur les mêmes couples de date et de valeur réelle.

- `seasonal_lag_7` prédit y(t−7), sans apprentissage.
- `linear_regression` utilise `labelCol="actual"` et les défauts PySpark. Les paramètres principaux sont `solver="auto"`, `loss="squaredError"`, `maxIter=100`, `regParam=0.0`, `elasticNetParam=0.0`, `tol=1e-6`, `fitIntercept=True` et `standardization=True`.
- `random_forest` utilise `labelCol="actual"`, `numTrees=30`, `maxDepth=5` et `seed=42`. Parmi les défauts appliqués figurent `maxBins=32`, `minInstancesPerNode=1`, `minInfoGain=0.0`, `impurity="variance"`, `featureSubsetStrategy="auto"`, `subsamplingRate=1.0` et `bootstrap=True`.

Une configuration par approche a été évaluée, sans grille. Le MAE est la moyenne des erreurs absolues et le RMSE la racine de la moyenne des erreurs au carré. Le R² vaut 1 moins la MSE divisée par la variance population de la cible. Le WAPE divise la somme des erreurs absolues par la somme des valeurs absolues de la cible. Le R² et le WAPE sont `null` si leur dénominateur est nul. Le JSON exprime le WAPE comme ratio.

| Partition | Modèle | MAE | RMSE | R² | WAPE |
|---|---|---:|---:|---:|---:|
| Validation | Baseline J−7 | 10 017,40 | 13 886,52 | 0,3057 | 39,88 % |
| Validation | Régression linéaire | 9 034,25 | 11 659,96 | 0,5105 | 35,97 % |
| Validation | **Random Forest** | **8 403,90** | 11 649,01 | 0,5114 | 33,46 % |
| Test | Baseline J−7 | 13 663,03 | 19 480,36 | 0,4046 | 33,78 % |
| Test | Régression linéaire | 12 545,29 | 16 490,34 | 0,5733 | 31,02 % |
| Test | **Random Forest** | **10 710,54** | **15 951,66** | **0,6007** | **26,48 %** |

Le Random Forest a été retenu sur la validation. **Le modèle final sauvegardé a été réentraîné sur les 710 dates éligibles après le benchmark.** Les métriques de test se rapportent aux estimateurs ajustés sur les 497 dates d’entraînement. La prévision rétrospective du modèle final vaut **70 285,66812508549** pour le 9 décembre 2011. Les transactions partielles de cette date ne fournissent pas de vérité terrain pour la journée complète.

## Chargement du modèle et inférence

Exemple à exécuter depuis la racine avec le virtualenv et `JAVA_HOME` configurés. Il ouvre le modèle existant et utilise la même série historique que l’exécution publiée localement. Les opérations se limitent à la lecture de Gold, à la construction des features et à l’inférence.

```python
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressionModel
from pyspark.sql import functions as F

from analytics_ml.forecast import FEATURES, daily_sales, forecast_features
from analytics_ml.kpis import load_fact
from data_engineering.common.paths import GOLD_FACT
from data_engineering.common.spark_session import build_spark

model_path = Path("data/tmp/analytics_run/ml/forecast_model").resolve()

with TemporaryDirectory(prefix="smartcommerce-inference-") as work:
    spark = build_spark("smartcommerce-model-reload", Path(work))
    try:
        daily = daily_sales(load_fact(spark, GOLD_FACT), date(2011, 12, 8))
        tomorrow = daily.agg(
            F.date_add(F.max("target_date"), 1).alias("target_date")
        ).withColumn("actual", F.lit(None).cast("double"))
        future = forecast_features(daily.unionByName(tomorrow)).filter("actual IS NULL")
        features = VectorAssembler(
            inputCols=list(FEATURES), outputCol="features"
        ).transform(future)

        model = RandomForestRegressionModel.load(str(model_path))
        model.transform(features).select("target_date", "prediction").show()
    finally:
        spark.stop()
```

Contrôle exécuté sous Ubuntu le 7 décembre 2026. Le modèle sauvegardé a été rechargé avec 30 arbres et 10 features. Il a reproduit la prévision de 70 285,66812508549 pour le 9 décembre 2011, sans réentraînement.

## Artefacts pour MLflow

L’exécution de référence se trouve dans `data/tmp/analytics_run/`. Le JSON et les Parquet ont été relus. Les quatre métriques de test ont été recalculées à partir des prédictions exportées.

| Chemin relatif au run | Format et usage |
|---|---|
| `ml/metrics.json` | JSON UTF-8, un document par run. `periods` contient `rows`, `first_date`, `last_date` pour chaque partition. `selected_by_validation_mae` contient le modèle retenu. `validation` et `test` contiennent `MAE`, `RMSE`, `R2`, `WAPE` par modèle. `next_day` contient `target_date` et `prediction`. |
| `ml/test_predictions/` | Les trois Parquet de benchmark au grain quotidien décrits ci-dessus. |
| `ml/forecast_model/` | Modèle natif Spark MLlib 4.1.0. `metadata/` contient la classe et ses paramètres. `data/` contient `treeID: int32` et `nodeData: struct` au grain nœud, 1 382 lignes pour ce run. `treesMetadata/` contient `_1: int32`, `_2: string`, `_3: double` au grain arbre, 30 lignes. Une baseline retenue ne produit pas de dossier de modèle. |
| `cube/` | Cube Parquet au grain des dimensions conservées et du niveau, destiné à la consommation BI. |

Pour préserver la distinction entre benchmark et modèle final, enregistrer les métriques par partition et par approche. Le modèle fourni est le résultat du réentraînement final. MLflow, Airflow et Superset ne sont pas encore intégrés. Aucun suivi MLflow natif ni jeu de données Superset n’est généré par ces CLI.

## Tests exécutés

Depuis la racine et dans le même virtualenv que Spark :

```bash
PYTHONDONTWRITEBYTECODE=1 python -m pytest -vv -p no:cacheprovider tests/test_analytics_ml.py
PYTHONDONTWRITEBYTECODE=1 python -m pytest -vv -p no:cacheprovider --tb=short
```

La suite détaillée a donné **21 réussites, dont les 3 tests Analytics, et 1 test ignoré en 154,36 s**. Les trois tests Analytics contrôlent la classification et la conservation des doublons dans le cube, l’absence de fuite dans les fenêtres, et les métriques avec les cas de dénominateur nul. Le scénario Kafka live a été ignoré car `SMARTCOMMERCE_RUN_KAFKA` était absent.

## Limites

- Les règles métier restent proposées. Le marquage d’une annulation candidate ne la relie pas à la facture d’origine.
- Le banc d’essai couvre un historique et une seule coupure chronologique. Il suppose le CA réel de la veille disponible et ne mesure pas une prévision à plusieurs jours.
- Une date interne sans transaction est interprétée comme un CA nul. La complétude de l’ingestion et la dernière journée complète doivent être contrôlées en amont.
- Le code vérifie la présence des colonnes Gold attendues. Le CLI KPI vérifie aussi le grain. Le numéro de version Delta et le hash Git ne sont pas enregistrés dans `metrics.json`.
- Les sorties sont locales et exclues de Git sous `data/tmp/`. Le contrat, les modules et les tests sont les fichiers à versionner.
