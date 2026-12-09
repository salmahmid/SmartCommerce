-- Kafka JDBC source outbox (same contract as Salma's isolated stack).
-- Applied to POSTGRES_DB (smartcommerce) on first data-dir initialization only.

CREATE TABLE IF NOT EXISTS raw (
    event_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    source_file TEXT NOT NULL,
    source_sheet TEXT NOT NULL,
    source_row_number BIGINT NOT NULL,
    excel_row_number BIGINT NOT NULL,
    source_row_id TEXT NOT NULL,
    invoice TEXT,
    stock_code TEXT,
    description TEXT,
    quantity BIGINT,
    invoice_date TIMESTAMP,
    price DOUBLE PRECISION,
    customer_id TEXT,
    country TEXT
);
