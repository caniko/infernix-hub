alter table principals drop constraint if exists principals_role_check;
alter table principals add constraint principals_role_check
    check (role in ('operator', 'agent', 'procedure', 'ingest', 'member', 'collector', 'recovery_tray'));

-- Never expose the private login mapping in general provider inventory.
create table if not exists provider_recovery_identities (
    provider_id text not null,
    account_id text not null,
    host text not null,
    unix_user text not null,
    credential_fingerprint text,
    email text not null,
    primary key (provider_id, account_id),
    foreign key (provider_id, account_id) references model_accounts(provider_id, id) on delete cascade
);

-- Workstation evidence is independent of the proxy's selected routing account.
-- Keep bindings and history even when an inventory refresh prunes an account.
create table if not exists provider_account_presence (
    provider_id text not null,
    host text not null,
    unix_user text not null,
    last_seen_at timestamptz not null,
    reachable boolean not null,
    keyring_state text not null check (keyring_state in ('unlocked','locked','unavailable')),
    auth_state text not null check (auth_state in ('authenticated','unauthenticated','expired','suspended','ambiguous','unknown')),
    last_known_account text,
    last_verified_at timestamptz,
    -- Latest native samples by inventory id and window. A sign-in switch
    -- must not resurrect the previous account's older positive proxy sample.
    quota jsonb not null default '{}',
    primary key (provider_id, host, unix_user)
);

create table if not exists provider_recovery_tasks (
    id uuid primary key,
    provider_id text not null,
    host text not null,
    unix_user text not null,
    current_account_id text not null,
    trigger text not null check (trigger in ('quota_exhausted_switch','credential_reauth')),
    recommended_account_id text,
    expected_account text,
    actual_signed_in_account text,
    actual_quota_valid_until timestamptz,
    suspension_cleared_at timestamptz,
    auth_state text not null check (auth_state in ('authenticated','unauthenticated','expired','suspended','ambiguous','unknown')),
    quota_state text not null check (quota_state in ('available','exhausted','stale','unknown')),
    recovery_state text not null check (recovery_state in
        ('healthy','queued','action_required','awaiting_approval','verifying','authenticated','waiting','failed')),
    wait_reason text check (wait_reason in ('offline_host','keyring_locked','all_accounts_exhausted','snoozed')),
    resume_after timestamptz,
    failure_code text check (failure_code in
        ('account_mismatch','approval_cancelled','approval_expired','account_suspended','transport_failed','verification_failed')),
    lease_id uuid,
    lease_expires_at timestamptz,
    queue_position integer check (queue_position > 0),
    queued_at timestamptz not null,
    acknowledged_at timestamptz,
    closed_reason text,
    coverage_gaps jsonb not null default '[]',
    check ((recovery_state = 'waiting') = (wait_reason is not null)),
    check ((recovery_state = 'failed') = (failure_code is not null)),
    check ((recovery_state = 'awaiting_approval') = (lease_id is not null)),
    check ((recovery_state = 'awaiting_approval') = (lease_expires_at is not null)),
    check ((recovery_state in ('healthy','authenticated')) = (closed_reason is not null)),
    check (recommended_account_id <> current_account_id)
);
create unique index if not exists recovery_open_workstation
    on provider_recovery_tasks (provider_id, host, unix_user) where closed_reason is null;
create unique index if not exists recovery_browser_owner
    on provider_recovery_tasks (unix_user) where recovery_state = 'awaiting_approval';

create table if not exists provider_account_reservations (
    provider_id text not null,
    account_id text not null,
    task_id uuid not null unique references provider_recovery_tasks(id) on delete cascade,
    reserved_at timestamptz not null default clock_timestamp(),
    primary key (provider_id, account_id)
);

-- Ordered, replayable, post-commit domain events. Only typed recovery fields,
-- never a workstation request body or a provider diagnostic, enter this log.
create table if not exists provider_recovery_events (
    event_id bigserial primary key,
    occurred_at timestamptz not null default clock_timestamp(),
    provider_id text not null,
    unix_user text,
    host text,
    account_id text not null,
    event_type text not null,
    actor text not null,
    task_id uuid,
    task jsonb
);
create index if not exists recovery_personal_events on provider_recovery_events (unix_user, event_id);
create index if not exists recovery_account_events on provider_recovery_events (provider_id, account_id, event_id desc);
create index if not exists recovery_restrictions on provider_recovery_events (provider_id, account_id, event_id desc)
    where task_id is null and event_type in ('account_suspended','suspension_cleared');
