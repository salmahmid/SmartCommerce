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
| 7 | Simulateur et JDBC Source | TESTED | JSON fichier inchangé. JDBC Source exécuté, topic `smartcommerce.transactions.raw` |
| 8 | Structured Streaming, checkpoint | TESTED | Source fichier et source Kafka. Redémarrage Kafka : 0 ligne relue |
| 9 | Silver, GX, quarantaine | TESTED | GX succès sur 1 067 371 lignes, quarantaine 0 |
| 10 | Réconciliation sans double comptage | TESTED | Jeu fichier et scénario Kafka isolé. Le classeur complet n'est pas rejoué en flux |
| 11 | Interface Gold | TESTED | 1 067 371 lignes, sans KPI. Soumia agrège |
| 12 | Interfaces Amal | TESTED | Compose, Airflow 3.4.1 WSL, MLflow, Superset, Grafana, catalogue. DAG historique live et DAG Kafka dry-run isolé. Voir `docs/DEMO_PROCEDURE.md` |
| 13 | Tests unitaires et d'intégration | TESTED | Scénario Kafka `1 passed in 131.04s`. Suite suivante : `18 passed, 1 skipped in 101.18s` |
| 14 | Installation | IMPLEMENTED | `docs/INSTALL.md` |

Validation métier des flags : PROPOSED, en attente de Soumia.
Le flux Kafka local est testé. Sur la machine d'Amal, Airflow 3.4.1, Grafana, MLflow, Superset et le Compose partagé sont déployés en topologie hybride WSL. Les paramètres de flux restent dans `docs/AMAL_STREAM_PARAMETERS.md`.
