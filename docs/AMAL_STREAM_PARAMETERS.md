# Paramètres d'intégration streaming, pour Amal

Statut : TESTED le 6 décembre 2026 sur la pile isolée de Salma, machine arm64. Le Compose partagé n'a pas été modifié. Les conteneurs étrangers, dont `maintidoc-postgres` sur le port hôte 5432, n'ont pas été arrêtés.

Le détail d'exécution est dans `reports/ops/lambda_scenario_observed.json`.

## Ce qui a réellement tourné

| Rôle | Image exécutée | Architecture exécutée | Manifeste |
| --- | --- | --- | --- |
| PostgreSQL | `postgres:16-alpine` | linux/arm64 | amd64 et arm64 présents |
| Kafka | `apache/kafka:3.9.1` | linux/arm64 | amd64 et arm64 présents |
| Kafka Connect | `confluentinc/cp-kafka-connect:7.8.0`, image locale `smartcommerce-salma-connect:7.8.0` | linux/arm64 | amd64 et arm64 présents sur l'image de base |

Le connecteur `io.confluent.connect.jdbc.JdbcSourceConnector` était présent dans `GET /connector-plugins`. Version installée : `confluentinc/kafka-connect-jdbc:10.7.4`, avec le driver `postgresql-42.7.4.jar`. L'exécution AMD64 n'a pas été faite sur cette machine. Le manifeste des trois images contient `linux/amd64`.

## Noms internes, déjà ceux proposés

Dans le réseau Compose de la pile de test :

- PostgreSQL : `postgres:5432`
- Kafka pour Connect : `kafka:29092`
- Kafka pour un client sur la machine hôte : `localhost:9092`
- Kafka Connect : `kafka-connect:8083`

Ces noms peuvent rester dans le Compose d'Amal. La pile de test ne demande pas de les changer.

## Ports hôte de la pile de test

| Service | Port hôte | Variable |
| --- | --- | --- |
| PostgreSQL | 5433 | `SMARTCOMMERCE_POSTGRES_HOST_PORT` |
| Kafka | 9092 | `SMARTCOMMERCE_KAFKA_HOST_PORT` |
| Kafka Connect | 8083 | `SMARTCOMMERCE_CONNECT_HOST_PORT` |

Ne pas publier PostgreSQL sur 5432. Ce port est déjà pris par `maintidoc-postgres`.

Les autres variables sont dans `data_engineering/ops/local/.env.example`. Le mot de passe n'est pas commité. La valeur `local-dev-only` ne sert qu'à la base de démo, qui ne contient pas les clients du classeur.

## Topic et connecteur

- Topic lu par Spark : `smartcommerce.transactions.raw`
- Connecteur : `io.confluent.connect.jdbc.JdbcSourceConnector`
- Table : `public.raw`
- Mode : `incrementing`, colonne `event_seq`
- `topic.prefix` : `smartcommerce.transactions.`
- `RegexRouter` force le nom exact du topic
- `validate.non.null=false`, pour laisser passer une facture ou un prix absent
- `numeric.mapping=best_fit`
- `quote.sql.identifiers=always`
- `db.timezone=UTC`
- `poll.interval.ms=1000`

Le modèle est `data_engineering/ops/kafka_connect/jdbc_source.local.template.json`. Le fichier `jdbc_source.proposed.json` reste la proposition d'origine, avec la table `retail_stream_outbox`. Il n'a pas été exécuté.

`event_seq` augmente à chaque insert. Un rejeu métier est une nouvelle ligne Kafka avec le même `source_row_id`. Spark ne déduplique pas cet identifiant dans Bronze. Silver le fait.

## Spark

Paquet ajouté seulement pour la session Kafka :

`org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0`

Bootstrap hôte : `localhost:9092`.

Colonnes Bronze ajoutées par ce chemin : `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_kafka_timestamp`, `_kafka_value`. `_ingestion_timestamp` reprend l'horodatage du record Kafka. `_bronze_event_id` est le SHA-256 de `topic|partition|offset`. `_source_row_id` reste l'identifiant métier.

Checkpoint d'un futur passage complet : `data/checkpoints/retail_kafka`. Le scénario de démo écrit dans `data/checkpoints/lambda_demo` et `data/delta/demo/lambda/`. Il ne touche pas `data/delta/bronze/retail_batch`.

## Commande

```bash
source scripts/env.sh
scripts/09_lambda_demo.sh
```

Cette commande fait `docker compose down -v` uniquement sur le projet `smartcommerce-salma-stream`, puis relance le test. Elle ne supprime pas les autres conteneurs.
