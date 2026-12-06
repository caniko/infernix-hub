alter table outbox
    add column leased_until timestamptz,
    add column lease_token uuid;

alter table release_revisions add column approval_dispatch_started_at timestamptz;
-- Even a legacy first attempt may have reached Paperclip before its receipt committed.
update release_revisions r set approval_dispatch_started_at = now()
where r.paperclip_approval_id is null and exists (
    select 1 from outbox o where o.topic = 'paperclip.create_approval'
        and o.payload->>'release_revision_id' = r.id::text and o.state = 'pending'
);

alter table intel_sources add column last_success_at timestamptz;
update intel_sources s set last_success_at = coalesce(
    (select max(a.at) from audit_log a
     where a.subject_type = 'intel_source' and a.subject_id = s.id and a.action = 'intel.ingest'
       and a.detail->>'status' = 'ok'
       and not exists (
           select 1 from intel_deliveries d where d.company_id = s.company_id and d.source_id = s.id
             and d.operation = 'promotion' and d.receipt_json->>'delivery_id' = a.detail->>'delivery_id'
       )),
    case when s.last_status = 'ok' then s.last_ingest_at end
);

alter table postiz_sync_state add column integrations_synced_at timestamptz;
create table postiz_sync_windows (
    covered tstzrange not null,
    synced_at timestamptz not null,
    exclude using gist (covered with &&) deferrable initially deferred
);

alter table publication_intents
    add column last_reconciled_at timestamptz,
    add column reconcile_leased_until timestamptz;
alter table reply_drafts
    add column last_reconciled_at timestamptz,
    add column reconcile_leased_until timestamptz;

alter table release_revisions add column approval_polled_at timestamptz;
alter table generation_requests
    add column windmill_dispatch_started_at timestamptz,
    add column windmill_cancel_requested boolean not null default false;
-- A legacy pending command may have reached Windmill before its receipt committed.
update generation_requests g set windmill_dispatch_started_at = now()
where exists (
    select 1 from outbox o where o.topic = 'windmill.run_generation'
        and o.payload->>'generation_request_id' = g.id::text and o.state = 'pending'
) and not exists (
    select 1 from execution_attempts a where a.generation_request_id = g.id and a.kind = 'windmill_root'
);

create index relationships_inbound_cursor on relationships (last_inbound_at desc nulls last, id desc);
create index content_items_updated_cursor on content_items (updated_at desc, id desc);
