-- spring-dlt-deck PostgreSQL 17 Schema (V002)
-- Additive zero-downtime upgrade: persistent idempotency, cluster-wide blast-radius,
-- frozen plan stripe_count + targeted replay filters, forensic last_error_reason, and SLO/purge indexes.

ALTER TABLE dlt_deck_messages
    ADD COLUMN IF NOT EXISTS last_error_reason VARCHAR(512);

ALTER TABLE dlt_deck_replay_plans
    ADD COLUMN IF NOT EXISTS stripe_count INTEGER NOT NULL DEFAULT 8;

ALTER TABLE dlt_deck_replay_plans
    ADD COLUMN IF NOT EXISTS target_message_id UUID;

ALTER TABLE dlt_deck_replay_plans
    ADD COLUMN IF NOT EXISTS key_fingerprint_filter VARCHAR(64);

CREATE TABLE IF NOT EXISTS dlt_deck_idempotency_keys (
    idempotency_key VARCHAR(255) PRIMARY KEY,
    created_at      TIMESTAMPTZ NOT NULL,
    expires_at      TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dlt_deck_idem_expires
    ON dlt_deck_idempotency_keys (expires_at ASC);

CREATE TABLE IF NOT EXISTS dlt_deck_blast_radius_events (
    id          BIGSERIAL PRIMARY KEY,
    plan_id     UUID NOT NULL REFERENCES dlt_deck_replay_plans(id) ON DELETE CASCADE,
    is_re_dlt   BOOLEAN NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dlt_deck_br_plan_recent
    ON dlt_deck_blast_radius_events (plan_id, recorded_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_dlt_deck_msg_status_ingested
    ON dlt_deck_messages (status, ingested_at ASC);

CREATE INDEX IF NOT EXISTS idx_dlt_deck_msg_ingested_at
    ON dlt_deck_messages (ingested_at ASC);

CREATE INDEX IF NOT EXISTS idx_dlt_deck_msg_consumer_group
    ON dlt_deck_messages (original_consumer_group, ingested_at DESC);
