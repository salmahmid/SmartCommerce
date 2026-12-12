-- SmartCommerce operational streaming health schema (Amal)
-- Status: IMPLEMENTED (file) — collective validation required before Postgres init
-- Non-destructive: CREATE IF NOT EXISTS only. No DROP / TRUNCATE.
-- Distinct from public.pipeline_metrics (Airflow end-of-run quality snapshots).
-- Do not execute during étape 3.10 offline sessions.

BEGIN;

CREATE SCHEMA IF NOT EXISTS monitoring;

COMMENT ON SCHEMA monitoring IS
    'Operational Kafka/Connect observations. Not business transactions. '
    'Not a substitute for public.pipeline_metrics quality snapshots.';

CREATE TABLE IF NOT EXISTS monitoring.streaming_health (
    observation_id TEXT PRIMARY KEY,
    observed_at TIMESTAMPTZ NOT NULL,
    source_id TEXT NOT NULL,
    kafka_bootstrap TEXT,
    connect_url TEXT,
    kafka_tcp_reachable BOOLEAN,
    kafka_protocol_healthy BOOLEAN,
    connect_reachable BOOLEAN,
    connector_name TEXT,
    connector_state TEXT,
    tasks_total INTEGER,
    tasks_running INTEGER,
    tasks_failed INTEGER,
    consumer_lag BIGINT,
    last_ingestion_at TIMESTAMPTZ,
    collection_status TEXT NOT NULL,
    error_code TEXT,
    CONSTRAINT streaming_health_collection_status_check
        CHECK (collection_status IN (
            'ok',
            'partial',
            'connect_unreachable',
            'connector_missing',
            'invalid_response',
            'timeout',
            'error'
        )),
    CONSTRAINT streaming_health_tasks_nonneg_check
        CHECK (
            (tasks_total IS NULL OR tasks_total >= 0)
            AND (tasks_running IS NULL OR tasks_running >= 0)
            AND (tasks_failed IS NULL OR tasks_failed >= 0)
        ),
    CONSTRAINT streaming_health_tasks_consistency_check
        CHECK (
            tasks_total IS NULL
            OR tasks_running IS NULL
            OR tasks_failed IS NULL
            OR tasks_running + tasks_failed <= tasks_total
        ),
    CONSTRAINT streaming_health_lag_nonneg_check
        CHECK (consumer_lag IS NULL OR consumer_lag >= 0),
    CONSTRAINT streaming_health_source_observed_unique
        UNIQUE (source_id, observed_at)
);

COMMENT ON TABLE monitoring.streaming_health IS
    'Read-only collector snapshots. NULL means unknown — never coerce to RUNNING/0. '
    'kafka_tcp_reachable is not kafka_protocol_healthy. '
    'consumer_lag stays NULL without a reliable Spark/Kafka lag signal.';

COMMENT ON COLUMN monitoring.streaming_health.kafka_tcp_reachable IS
    'TCP connect to bootstrap host:port succeeded. Not a Kafka API proof.';
COMMENT ON COLUMN monitoring.streaming_health.kafka_protocol_healthy IS
    'Reserved for a real Kafka protocol/client check. NULL when unavailable.';
COMMENT ON COLUMN monitoring.streaming_health.connect_reachable IS
    'HTTP reachability of Connect REST root. Not connector RUNNING proof.';
COMMENT ON COLUMN monitoring.streaming_health.consumer_lag IS
    'Classic consumer-group lag if measured; NULL for Spark Structured Streaming '
    'until an explicit checkpoint instrumentation is collectively approved.';

-- Collector publishes with the existing BI writer. Grafana reader stays SELECT-only.
GRANT USAGE ON SCHEMA monitoring TO bi_writer;
GRANT SELECT, INSERT ON TABLE monitoring.streaming_health TO bi_writer;
GRANT USAGE ON SCHEMA monitoring TO bi_grafana_reader;
GRANT SELECT ON TABLE monitoring.streaming_health TO bi_grafana_reader;

COMMIT;
