-- The singleton also serializes ingest transactions with full activity clears.
create table activity_clear_cutoff (
    singleton boolean primary key default true check (singleton),
    cleared_at timestamptz
);
insert into activity_clear_cutoff default values;

-- Preserve only replay keys, using the same scope as activity_identities.
create table activity_clear_tombstones (
    source_host text not null,
    source_user text not null,
    source_exchange_id text not null,
    primary key (source_host, source_user, source_exchange_id)
);
