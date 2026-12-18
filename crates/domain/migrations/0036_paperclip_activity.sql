-- Only the coarse state survives a Hub restart. Task and agent identifiers
-- are served from a fresh, authorized Board response, never from this table.
CREATE TABLE paperclip_activity_samples (
    company_id uuid NOT NULL,
    sampled_at bigint NOT NULL,
    state jsonb NOT NULL,
    PRIMARY KEY (company_id, sampled_at)
);
CREATE INDEX paperclip_activity_expiry ON paperclip_activity_samples (sampled_at);
