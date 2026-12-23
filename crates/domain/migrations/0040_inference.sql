-- Installed only by trusted registry writers. One immutable runtime per revision.
create table inference_targets (
    provider_id text not null,
    model_id text not null,
    revision text not null check (revision ~ '^[0-9a-f]{40}$'),
    region text not null check (region <> ''),
    controller text not null,
    capabilities jsonb not null,
    manifest jsonb not null,
    wake_cost bigint not null check (wake_cost >= 0),
    enabled boolean not null default false,
    primary key(provider_id, model_id, revision)
);
create table inference_grants (
    source_grant uuid not null references model_source_grants(id) on delete cascade,
    provider_id text not null,
    model_id text not null,
    revision text not null,
    region text not null,
    allow_prompt boolean not null default false,
    allow_image boolean not null default false,
    spend_remaining bigint not null check (spend_remaining >= 0),
    max_vram_mib bigint not null check (max_vram_mib >= 0),
    valid_until timestamptz not null,
    primary key(source_grant, provider_id, model_id, revision),
    foreign key(provider_id, model_id, revision) references inference_targets
);
create table inference_wakes (
    id uuid primary key,
    provider_id text not null,
    model_id text not null,
    revision text not null,
    capability text not null check (capability in ('chat','vision','embeddings','rerank')),
    manifest_digest text not null check (manifest_digest ~ '^[0-9a-f]{64}$'),
    principal_id uuid not null references principals(id) on delete cascade,
    source_grant uuid not null,
    deadline timestamptz not null default clock_timestamp() + interval '10 minutes',
    state text not null default 'pending' check(state in ('pending','ready','failed','idle')),
    cooldown_until timestamptz,
    unique(provider_id, model_id, revision),
    check ((state = 'failed') = (cooldown_until is not null)),
    foreign key(source_grant, provider_id, model_id, revision)
        references inference_grants on delete cascade
);
create index inference_wakes_pending on inference_wakes(provider_id, model_id, revision)
    where state = 'pending';
create index inference_grants_target on inference_grants(provider_id, model_id, revision);

-- A controller must still have provider authority, and the original caller
-- must still be entitled to this deployment when it is started or settled.
create view authorized_inference_wakes as
select w.*, t.controller
from inference_wakes w
join inference_targets t using(provider_id, model_id, revision)
join inference_grants g using(source_grant, provider_id, model_id, revision, region)
join model_source_grants s on s.id = g.source_grant
join principals p on p.id = w.principal_id and p.name = s.principal_name
where w.state = 'pending' and t.enabled and p.role in ('member','agent')
  and jsonb_typeof(s.provider_ids) = 'array' and s.provider_ids ? t.provider_id
  and g.valid_until > clock_timestamp() and g.allow_prompt
  and (w.capability <> 'vision' or g.allow_image)
  and g.max_vram_mib >= (t.manifest->>'vram_mib')::bigint
  and exists (select 1 from model_source_grants c
              where c.principal_name = t.controller and c.can_claim_operations
                and jsonb_typeof(c.provider_ids) = 'array' and c.provider_ids ? t.provider_id);

alter table model_provider_instances
    add column if not exists inference_capabilities jsonb not null default '{}'::jsonb;
