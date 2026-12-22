-- Preserve the existing queue, bindings, event cursors and in-flight approvals.
alter table provider_account_presence rename to provider_workstation_presence;
alter table provider_workstation_presence add column current_account text;
update provider_workstation_presence set current_account = last_known_account
    where reachable and auth_state = 'authenticated';
alter table provider_recovery_events rename to provider_recovery_audit_events;
-- Version 37 stored override IDs without quota. Do not invent historical
-- measurements or let that old projection break event replay.
update provider_recovery_audit_events
    set task = (task - 'eligible_overrides') || jsonb_build_object('legacy_override_ids',task->'eligible_overrides')
    where jsonb_typeof(task->'eligible_overrides'->0) = 'string';

alter table provider_recovery_tasks rename column trigger to trigger_kind;
alter table provider_recovery_tasks
    drop constraint provider_recovery_tasks_trigger_check,
    drop constraint provider_recovery_tasks_recovery_state_check,
    drop constraint provider_recovery_tasks_check4,
    add column snooze_until timestamptz,
    add column explicit_target boolean not null default false,
    add column verified_account jsonb,
    add column verified_at timestamptz,
    add column closed_at timestamptz;
update provider_recovery_tasks set
    trigger_kind = case trigger_kind when 'credential_reauth' then 'auth_expired' else 'quota_exhausted' end,
    snooze_until = case when wait_reason = 'snoozed' then resume_after end,
    closed_at = case when closed_reason is not null then queued_at end,
    recovery_state = case when closed_reason = 'recovered_automatically' then closed_reason else recovery_state end;
alter table provider_recovery_tasks
    add check (trigger_kind in ('quota_exhausted','auth_expired','account_suspended')),
    add check (recovery_state in ('healthy','queued','action_required','awaiting_approval','verifying',
        'authenticated','waiting','failed','completed','skipped','cancelled','recovered_automatically')),
    add constraint recovery_closed check ((recovery_state in ('healthy','authenticated','completed','skipped','cancelled','recovered_automatically'))
        = (closed_reason is not null) and (closed_reason is null) = (closed_at is null));
create index recovery_dismissals on provider_recovery_tasks(provider_id, host, unix_user, closed_at desc)
    where recovery_state in ('skipped','cancelled');

alter table provider_account_reservations
    drop constraint provider_account_reservations_pkey,
    drop constraint provider_account_reservations_task_id_key,
    add column released_at timestamptz;
create unique index recovery_active_account on provider_account_reservations(provider_id,account_id) where released_at is null;
create unique index recovery_active_task on provider_account_reservations(task_id) where released_at is null;

create table provider_recovery_attempts (
    attempt_id uuid primary key,
    task_id uuid not null references provider_recovery_tasks(id) on delete cascade,
    unix_user text not null,
    expected_account text not null,
    started_at timestamptz not null default clock_timestamp(),
    lease_expires_at timestamptz not null,
    finished_at timestamptz,
    outcome text,
    check ((finished_at is null) = (outcome is null))
);
create unique index recovery_active_attempt on provider_recovery_attempts(unix_user) where finished_at is null;
insert into provider_recovery_attempts(attempt_id, task_id, unix_user, expected_account, started_at, lease_expires_at)
    select lease_id, id, unix_user, expected_account, lease_expires_at - interval '5 minutes', lease_expires_at
    from provider_recovery_tasks where lease_id is not null;
