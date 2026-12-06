ALTER TABLE calendar_events
    ADD COLUMN dtstart_tz TEXT,
    ADD COLUMN dtstart_local TEXT,
    ADD COLUMN exdates JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN rdates JSONB NOT NULL DEFAULT '[]'::jsonb;

-- NULL keeps existing snapshots eligible until the worker refreshes them.
ALTER TABLE calendar_events ADD COLUMN recurrence_ends_by TIMESTAMPTZ;

ALTER TABLE calendar_sources
    ADD COLUMN sync_schema_version INTEGER NOT NULL DEFAULT 0;

ALTER TABLE calendar_sources ADD COLUMN sync_feed_digest BYTEA;
ALTER TABLE calendar_sources ADD COLUMN config_feed_digest BYTEA;

ALTER TABLE mail_messages
    ADD COLUMN enrichment_attempts INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN enrichment_next_retry_at TIMESTAMPTZ,
    ADD COLUMN enrichment_last_error TEXT;

CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE INDEX mail_messages_subject_trgm ON mail_messages USING GIN (subject gin_trgm_ops);
CREATE INDEX mail_messages_from_addr_trgm ON mail_messages USING GIN (from_addr gin_trgm_ops);
CREATE INDEX mail_messages_from_name_trgm ON mail_messages USING GIN (from_name gin_trgm_ops);
CREATE INDEX mail_messages_body_text_trgm ON mail_messages USING GIN (body_text gin_trgm_ops);
