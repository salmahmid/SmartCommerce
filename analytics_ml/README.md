# Analytics SmartCommerce

Exécuter depuis la racine avec Python 3.11, Java 17 et les dépendances du dépôt.

```bash
python -m analytics_ml.kpis --expected-count 1067371
```

Le module lit Gold, affiche son schéma, vérifie son grain et calcule le profil global. Le cube Spark SQL croise le mois de facture, le pays et la catégorie de ligne. Le champ `grouping_level` identifie les sous-totaux. Les nombres de factures et de clients distincts sont recalculés à chaque niveau.

La classification analytique reste **PROPOSED**. Le marqueur Gold d'annulation est prioritaire. Les lignes restantes de quantité et de prix strictement positifs sont classées comme ventes. Les autres sont des ajustements. Le CA brut proposé additionne les montants des ventes. Le montant signé inclut toutes les catégories. Le panier moyen proposé divise le CA brut par le nombre de factures avec vente pour le groupe. Les clients absents et les doublons candidats restent dans les données.

## Prévision à J+1

`python -m analytics_ml.forecast` compare le même jour de la semaine précédente, LinearRegression et RandomForestRegressor. Pour écarter une dernière journée partiellement couverte, utiliser `--last-complete-date AAAA-MM-JJ`. Les jours internes sans transactions sont interprétés comme des journées à zéro dans le batch historique. Cette hypothèse exige un historique complet.

Chaque ligne vise une date et utilise les montants antérieurs à cette date. Les 28 premiers jours servent à initialiser les fenêtres. Le découpage chronologique est 70/15/15 sur les dates éligibles. À J+1, les observations réelles de la veille sont disponibles, y compris lorsque deux jours appartiennent à des périodes différentes. Les modèles sont ajustés sur l'entraînement et comparés sur la validation. Le test rapporte les quatre métriques pour chaque modèle. Le WAPE est un ratio, avec valeur nulle si son dénominateur est nul. Le R² vaut `null` lorsque la cible est constante.

## Relais à Amal

Le [contrat de sorties](../docs/ANALYTICS_ML_OUTPUT_CONTRACT.md) décrit les commandes Airflow, les schémas exportés et le rechargement du modèle.

Pour le batch historique, utiliser un nouveau dossier de sortie à chaque exécution.

```bash
python -m analytics_ml.kpis --expected-count 1067371 --cube-output data/tmp/analytics_run/cube
python -m analytics_ml.forecast --last-complete-date 2011-12-08 --output data/tmp/analytics_run/ml
```

Airflow peut exécuter ces commandes après la publication de Gold en fournissant ses chemins de sortie propres à chaque exécution. Le code de sortie signale l'échec. Le cube Parquet expose les niveaux d'agrégation via `grouping_level`. Les bits 4, 2 et 1 correspondent respectivement au mois, au pays et à la catégorie agrégés. Le total global est au niveau 7. Pour éviter les doubles comptes, les requêtes Superset doivent sélectionner un seul niveau et recalculer les ratios à partir des mesures au grain adapté. Amal choisit le moteur SQL qui expose le Parquet à Superset.

Pour MLflow, le JSON contient les dates de découpage et les quatre métriques par modèle. Les prédictions de test sont en Parquet et le modèle MLlib final est enregistré lorsque la méthode retenue est une régression. Après l'évaluation, la méthode choisie est ajustée sur tout l'historique disponible pour la prévision du lendemain. La baseline saisonnière ne nécessite aucun modèle sérialisé. Les intégrations et le déploiement Airflow, MLflow et Superset relèvent d'Amal.

## Exécution historique sous Ubuntu WSL2

Le batch UCI reconstruit le 7 décembre 2026 contient 1 067 371 lignes dans Bronze, Silver et Gold. Gold contient autant d'identifiants de ligne distincts. La quarantaine est vide et les deux validations Great Expectations ont réussi. Gold compte 5 304 codes produits après normalisation Silver. Le staging en compte 5 305, car la variante `47503J ` rejoint `47503J` après suppression de l'espace final.

Spark réutilise la configuration du dépôt sur CPU, avec `local[2]`, un tas JVM de 2 Gio et quatre partitions de shuffle. Le virtualenv utilisé est `~/.venvs/smartcommerce-3.11`. Sous Ubuntu, exporter `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64` et activer le virtualenv avant d'appeler les modules.

Les 710 dates cibles sont réparties en 497 dates d'entraînement, 106 de validation et 107 de test. La dernière date Gold, le 9 décembre 2011, s'arrête à 12 h 50. Le benchmark prend le 8 décembre comme dernière journée complète. La prévision calculée pour le 9 décembre s'interprète donc comme une prévision rétrospective de la journée complète.
