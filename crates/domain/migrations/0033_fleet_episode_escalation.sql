alter table fleet_issue_episodes
    alter column notification_id drop not null,
    drop constraint fleet_issue_episodes_notification_id_fkey,
    add foreign key (notification_id) references notifications(id) on delete set null,
    add column last_synced_title text not null default '',
    add column escalated_at timestamptz,
    add column escalation_reason text,
    add column paperclip_status text,
    add column paperclip_checked_at timestamptz,
    add column paperclip_done_seen_at timestamptz,
    add column last_observed_at timestamptz default now();

update fleet_issue_episodes e set last_synced_title = n.title
from notifications n where n.id = e.notification_id;

update notifications
set resolved_at = now(), seq = nextval('notifications_seq'), updated_at = now()
where owner is null and resolved_at is null
  and (starts_with(source, 'providers-poller:')
       or (source = 'fleet' and starts_with(dedupe_key, 'fleet:warn:'))
       or (source = 'paperclip' and dedupe_key = 'paperclip:delivery:error')
       or (starts_with(source, 'providers:') and subject_id is null));
