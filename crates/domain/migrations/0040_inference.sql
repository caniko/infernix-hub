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
    -- Cooldown belongs to the target, not to the principal or grant that paid.
    principal_id uuid references principals(id) on delete set null,
    source_grant uuid,
    deadline timestamptz not null default clock_timestamp() + interval '10 minutes',
    state text not null default 'pending' check(state in ('pending','ready','failed','idle')),
    cooldown_until timestamptz,
    unique(provider_id, model_id, revision),
    check ((state = 'failed') = (cooldown_until is not null)),
    foreign key(provider_id, model_id, revision) references inference_targets on delete cascade,
    foreign key(source_grant, provider_id, model_id, revision)
        references inference_grants on delete set null (source_grant)
);
create index inference_wakes_pending on inference_wakes(provider_id, model_id, revision)
    where state = 'pending';
create index inference_grants_target on inference_grants(provider_id, model_id, revision);

-- Inference requires explicit membership, never a wildcard or a mixed array.
create function inference_grant_covers(ids jsonb, provider text) returns boolean
language sql immutable strict as $$
    select case when jsonb_typeof(ids) = 'array' then
        ids ? provider and not exists (
            select 1 from jsonb_array_elements(ids) elem where jsonb_typeof(elem) <> 'string'
        )
    else false end
$$;

-- One row per eligible controller grant so a cold wake can lock its authority.
create view inference_controller_grants as
select t.provider_id, t.model_id, t.revision, t.controller
from inference_targets t
join principals p on p.name = t.controller and p.role = 'collector'
join model_source_grants c on c.principal_name = p.name
where t.enabled and c.can_claim_operations and inference_grant_covers(c.provider_ids, t.provider_id);

-- The domain checks the current runtime and canonical digest before replay,
-- dispatch and settlement. Neither a grant nor a paid wake pins serving policy.
create view inference_wake_candidates as
select w.id, w.provider_id, w.model_id, w.revision, to_jsonb(w.capability) as capability,
       w.manifest_digest, w.deadline, t.controller, t.region, t.manifest, t.capabilities,
       g.max_vram_mib, floor(extract(epoch from (w.deadline-clock_timestamp()))*1000)::bigint remaining_ms
from inference_wakes w
join inference_targets t using(provider_id, model_id, revision)
join inference_grants g using(source_grant, provider_id, model_id, revision, region)
join model_source_grants s on s.id = g.source_grant
join principals p on p.id = w.principal_id and p.name = s.principal_name
where w.state = 'pending' and t.enabled and p.role in ('member','agent')
  and inference_grant_covers(s.provider_ids, t.provider_id)
  and g.valid_until > clock_timestamp() and g.allow_prompt
  and (w.capability <> 'vision' or g.allow_image)
  and exists (select 1 from inference_controller_grants c
              where (c.provider_id, c.model_id, c.revision) = (t.provider_id, t.model_id, t.revision));

alter table model_provider_instances
    add column if not exists inference_capabilities jsonb not null default '{}'::jsonb;
