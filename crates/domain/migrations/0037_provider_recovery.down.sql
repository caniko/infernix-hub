drop table if exists provider_recovery_events;
drop table if exists provider_account_reservations;
drop table if exists provider_recovery_tasks;
drop table if exists provider_account_presence;
drop table if exists provider_recovery_identities;

-- A downgrade must never promote a tray token to member privileges.
delete from principals where role = 'recovery_tray';
alter table principals drop constraint if exists principals_role_check;
alter table principals add constraint principals_role_check
    check (role in ('operator', 'agent', 'procedure', 'ingest', 'member', 'collector'));
