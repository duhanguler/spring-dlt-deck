-- spring-dlt-deck H2 Schema (V003)
-- Additive zero-downtime upgrade: crash-safe progressive canary replay columns,
-- topic-scoped audit ledger column, and topic-pushdown RBAC pagination index.

ALTER TABLE dlt_deck_replay_plans
    ADD COLUMN IF NOT EXISTS canary_count INTEGER NOT NULL DEFAULT 0;

ALTER TABLE dlt_deck_replay_plans
    ADD COLUMN IF NOT EXISTS canary_soak_seconds INTEGER NOT NULL DEFAULT 0;

ALTER TABLE dlt_deck_replay_plans
    ADD COLUMN IF NOT EXISTS canary_max_failures INTEGER NOT NULL DEFAULT 0;

ALTER TABLE dlt_deck_replay_plans
    ADD COLUMN IF NOT EXISTS canary_soak_until TIMESTAMP WITH TIME ZONE;

ALTER TABLE dlt_deck_replay_plans
    ADD COLUMN IF NOT EXISTS canary_baseline_re_dlt INTEGER NOT NULL DEFAULT 0;

ALTER TABLE dlt_deck_replay_plans
    ADD COLUMN IF NOT EXISTS canary_target_claimed INTEGER NOT NULL DEFAULT 0;

ALTER TABLE dlt_deck_replay_plans
    ADD COLUMN IF NOT EXISTS canary_passed BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE dlt_deck_audit_ledger
    ADD COLUMN IF NOT EXISTS dlt_topic VARCHAR(255);

CREATE INDEX IF NOT EXISTS idx_dlt_deck_audit_topic_seq
    ON dlt_deck_audit_ledger (dlt_topic, sequence_no DESC);

CREATE INDEX IF NOT EXISTS idx_dlt_deck_msg_topic_ingested
    ON dlt_deck_messages (dlt_topic, ingested_at DESC, id DESC);
