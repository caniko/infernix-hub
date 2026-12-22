drop table provider_recovery_attempts;
delete from provider_account_reservations where released_at is not null;
alter table provider_account_reservations drop column released_at, add primary key(provider_id,account_id), add unique(task_id);

alter table provider_recovery_tasks drop constraint recovery_closed,
    drop constraint provider_recovery_tasks_trigger_kind_check,
    drop constraint provider_recovery_tasks_recovery_state_check;
update provider_recovery_tasks set
    trigger_kind = case when trigger_kind = 'auth_expired' and recommended_account_id is null
        then 'credential_reauth' else 'quota_exhausted_switch' end,
    recovery_state = case when closed_reason is not null and recovery_state <> 'authenticated' then 'healthy' else recovery_state end;
alter table provider_recovery_tasks rename column trigger_kind to trigger;
alter table provider_recovery_tasks
    drop column snooze_until, drop column explicit_target, drop column verified_account, drop column verified_at, drop column closed_at,
    add check (trigger in ('quota_exhausted_switch','credential_reauth')),
    add check (recovery_state in ('healthy','queued','action_required','awaiting_approval','verifying','authenticated','waiting','failed')),
    add constraint provider_recovery_tasks_check4 check ((recovery_state in ('healthy','authenticated')) = (closed_reason is not null));
update provider_recovery_audit_events
    set task = (task - 'legacy_override_ids') || jsonb_build_object('eligible_overrides',task->'legacy_override_ids')
    where task ? 'legacy_override_ids';
alter table provider_recovery_audit_events rename to provider_recovery_events;
alter table provider_workstation_presence drop column current_account;
alter table provider_workstation_presence rename to provider_account_presence;
