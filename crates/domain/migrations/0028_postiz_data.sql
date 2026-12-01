create table postiz_integrations (
    id text primary key,
    name text not null,
    identifier text not null,
    profile text,
    disabled boolean not null default false,
    picture text,
    raw jsonb not null default '{}'::jsonb,
    synced_at timestamptz not null default now()
);
create index postiz_integrations_identifier_idx on postiz_integrations (identifier);

create table postiz_posts (
    post_id text not null,
    integration_id text not null,
    state text not null,
    publish_date timestamptz not null,
    release_url text,
    content_preview text not null default '',
    raw jsonb not null default '{}'::jsonb,
    synced_at timestamptz not null default now(),
    primary key (post_id, publish_date)
);
create index postiz_posts_post_id_idx on postiz_posts (post_id);
create index postiz_posts_integration_date_idx on postiz_posts (integration_id, publish_date);
create index postiz_posts_publish_date_idx on postiz_posts (publish_date);

create table postiz_sync_state (
    singleton boolean primary key default true check (singleton),
    generation bigint not null default 0
);
