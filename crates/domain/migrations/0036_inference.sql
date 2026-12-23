-- Installed only by trusted registry writers. One immutable runtime per revision.
create table inference_targets (
    provider_id text not null,
    model_id text not null,
    revision text not null,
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
    capability text not null,
    manifest_digest text not null,
    principal_id uuid not null,
    deadline timestamptz not null default clock_timestamp() + interval '10 minutes',
    state text not null default 'pending' check(state in ('pending','ready','failed')),
    cooldown_until timestamptz,
    unique(provider_id, model_id, revision),
    foreign key(provider_id, model_id, revision) references inference_targets
);
