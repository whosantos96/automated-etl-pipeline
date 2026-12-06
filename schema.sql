CREATE TABLE IF NOT EXISTS ingest_batch (
    digest CHAR(64) PRIMARY KEY,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    inserted INTEGER NOT NULL DEFAULT 0,
    duplicates INTEGER NOT NULL DEFAULT 0,
    rejected INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS sale (
    event_id VARCHAR(64) PRIMARY KEY,
    sale_date DATE NOT NULL,
    region VARCHAR(16) NOT NULL,
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    batch_digest CHAR(64) NOT NULL REFERENCES ingest_batch(digest)
);
CREATE TABLE IF NOT EXISTS ingest_reject (
    batch_digest CHAR(64) REFERENCES ingest_batch(digest),
    source_line INTEGER,
    reason TEXT NOT NULL,
    raw_row JSONB NOT NULL,
    PRIMARY KEY (batch_digest, source_line)
);
CREATE OR REPLACE VIEW daily_sales AS
SELECT sale_date, region, COUNT(*) AS transactions, SUM(amount_cents) AS total_cents
FROM sale
GROUP BY sale_date, region;
