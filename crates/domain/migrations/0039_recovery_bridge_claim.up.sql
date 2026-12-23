-- Pre-upgrade leases may already have launched a browser. Let them finish
-- or expire rather than permitting a second bridge to consume them.
alter table provider_recovery_attempts add column claimed_at timestamptz;
update provider_recovery_attempts set claimed_at = started_at where finished_at is null;
