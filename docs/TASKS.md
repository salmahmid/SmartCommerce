# Tâches data engineering

Statuts : PROPOSED, IN_PROGRESS, IMPLEMENTED, TESTED, VALIDATED, BLOCKED.

| # | Tâche | Statut | Preuve ou suite |
| --- | --- | --- | --- |
| 1 | Vérifier le rapport d'audit | TESTED | Checksum, somme des feuilles, pourcentages. `docs/STATUS.md` |
| 2 | Tests reproductibles de l'audit | TESTED | 12 tests, dont le recalcul du classeur |
| 3 | Anomalies, dictionnaire, règles | IMPLEMENTED | Règles métier encore PROPOSED. Croisements mesurés |
| 4 | Contrat Silver | IMPLEMENTED | `docs/DATA_CONTRACT.md` |
| 5 | Compatibilité ARM64 | TESTED | PySpark 4.1.0, Delta 4.4.1, GX 1.25.0, Java 17, pandas 3.1.2 conservé |
| 6 | Ingestion batch vers Bronze | TESTED | 1 067 371 lignes au premier passage, 0 au second |
| 7 | Simulateur | TESTED | Événements synthétiques. Kafka Connect PROPOSED, non exécuté |
| 8 | Structured Streaming, checkpoint | TESTED | Source fichier. Source Kafka BLOCKED |
| 9 | Silver, GX, quarantaine | TESTED | GX succès sur 1 067 371 lignes, quarantaine 0 |
| 10 | Réconciliation sans double comptage | TESTED | Jeu synthétique. Pas encore de flux sur le classeur complet |
| 11 | Interface Gold | TESTED | 1 067 371 lignes, sans KPI. Soumia agrège |
| 12 | Interfaces Amal | IMPLEMENTED | Scripts, DAG, SQL, métriques. Déploiement non fait |
| 13 | Tests unitaires et d'intégration | TESTED | `12 passed in 64.24s`, plus le chargement complet |
| 14 | Installation | IMPLEMENTED | `docs/INSTALL.md` |

Validation métier des flags : PROPOSED, en attente de Soumia.
Déploiement Airflow, Grafana, Kafka : en attente d'Amal, sans Compose partagé modifié.
