-- Track per-half, per-field, and per-lane routing provenance, ordered policy
-- invalidation, independent preference revisions, router-move watermarks, and
-- upstream-vs-local revision separation. Existing rows remain NULL for all
-- provenance columns and migrate pre-0029 positive counters into
-- `local_revision` with `revision_tracked = false` so existing headerless
-- routers are never stranded (A94, A132, A152, A155, A156).
alter table provider_routing_state
    add column if not exists policy_revision bigint,
    add column if not exists policy_invalidated_revision bigint,
    add column if not exists rolling_starter_revision bigint,
    add column if not exists preferences_revision bigint,
    add column if not exists policy_field_revisions jsonb not null default '{}'::jsonb,
    add column if not exists lane_preference_revisions jsonb not null default '{}'::jsonb,
    add column if not exists lane_transition_cleared_at jsonb not null default '{}'::jsonb,
    add column if not exists unscoped_preferred_account_id text,
    add column if not exists local_revision bigint not null default 0,
    add column if not exists revision_tracked boolean not null default false,
    add column if not exists router_observed_at timestamptz,
    add column if not exists router_watermark_initialized boolean not null default false;

update provider_routing_state
set local_revision = greatest(local_revision, revision),
    revision = 0,
    revision_tracked = false
where not revision_tracked
  and policy_revision is null
  and rolling_starter_revision is null
  and preferences_revision is null;

-- A152 + A171: backfill router_observed_at from the matching descriptor timestamp on
-- upgraded rows and mark `router_watermark_initialized = true` so never-observed owners
-- are distinguishable from unmigrated legacy rows.
update provider_routing_state r
set router_observed_at = p.last_observed_at,
    router_watermark_initialized = true
from model_provider_instances p
where r.provider_id = p.id
  and r.router_id is not null
  and r.router_observed_at is null
  and p.router_id = r.router_id
  and p.last_observed_at is not null;

update provider_routing_state
set router_watermark_initialized = true
where router_observed_at is not null
  and not router_watermark_initialized;

-- A322 + R45.7 + R46.5 + R60.4: retain per-account, per-source-identity, per-lane departure
-- timestamps independently of `model_accounts` rows so complete-inventory pruning cannot erase a
-- departed account's pre-transition guard and a mirror prune never blocks a distinct native
-- account sharing the same textual ID and lane.
create table if not exists provider_account_lane_clearances (
    provider_id text not null,
    account_id text not null,
    source_account_id text not null default '',
    lane text not null,
    cleared_at_us bigint not null,
    updated_at timestamptz not null default now(),
    primary key (provider_id, account_id, source_account_id, lane)
);

alter table provider_account_lane_clearances
    add column if not exists source_account_id text not null default '';

update provider_account_lane_clearances
set source_account_id = ''
where source_account_id is null;

alter table provider_account_lane_clearances
    alter column source_account_id set default '',
    alter column source_account_id set not null;

alter table provider_account_lane_clearances
    drop constraint if exists provider_account_lane_clearances_pkey;

alter table provider_account_lane_clearances
    add primary key (provider_id, account_id, source_account_id, lane);

-- R47.4 + R48.3 + R59.2: retain per-account, per-source-identity complete-inventory prune
-- timestamps and publisher ownership independently of deleted `model_accounts` rows so repeated
-- complete inventories advance the absence watermark without allowing a mirror tombstone to bleed
-- its timestamp onto a distinct native account sharing the same textual ID.
create table if not exists provider_account_prunes (
    provider_id text not null,
    account_id text not null,
    source_account_id text not null default '',
    publisher_host text not null,
    publisher_user text not null,
    source_publisher text not null,
    pruned_at_us bigint not null,
    updated_at timestamptz not null default now(),
    primary key (provider_id, account_id, source_account_id)
);

alter table provider_account_prunes
    add column if not exists source_account_id text not null default '';

update provider_account_prunes
set source_account_id = ''
where source_account_id is null;

alter table provider_account_prunes
    alter column source_account_id set default '',
    alter column source_account_id set not null;

alter table provider_account_prunes
    drop constraint if exists provider_account_prunes_pkey;

alter table provider_account_prunes
    add primary key (provider_id, account_id, source_account_id);

alter table model_operations
    add column if not exists router_id text,
    add column if not exists submitted_family text;

-- R52.1 + R57.3 + R58.3: preserve the immutable first-seen/re-add batch timestamp separately from
-- `observation_batch_at` so routine telemetry refreshes do not look like a post-prune re-add,
-- and backfill existing pre-upgrade accounts using the earliest of `created_at` and the recorded
-- batch timestamp so accounts created before a prune and refreshed before migration 0029 still
-- retain their pre-prune existence timestamp.
alter table model_accounts
    add column if not exists created_batch_at timestamptz;

update model_accounts
set created_batch_at = least(
    created_at,
    coalesce(observation_batch_at, last_observed_at, created_at)
)
where created_batch_at is null;

-- A164: retain per-router, per-field policy invalidation watermarks keyed by
-- router lock key (`provider-router:<router_id>` or `provider-standalone:<provider_id>`)
-- so later-joining siblings and delayed partial polls cannot re-certify or
-- resurrect an invalidated field at the same or older revision.
create table if not exists provider_router_policy_invalidations (
    router_key text not null,
    field_key text not null,
    invalidated_revision bigint not null,
    updated_at timestamptz not null default now(),
    primary key (router_key, field_key)
);

-- A201 + A315: retain per-router local AND tracked CAS revision watermarks independently of
-- current member rows so a sibling leaving the router cannot move either CAS token backwards.
create table if not exists provider_router_local_revisions (
    router_key text primary key,
    local_revision bigint not null default 0,
    tracked_revision bigint not null default 0,
    revision_tracked boolean not null default false,
    updated_at timestamptz not null default now()
);

alter table provider_router_local_revisions
    add column if not exists tracked_revision bigint not null default 0,
    add column if not exists revision_tracked boolean not null default false;

insert into provider_router_local_revisions (router_key, local_revision, tracked_revision, revision_tracked, updated_at)
select
    case when coalesce(r.router_id, p.router_id) is not null
         then 'provider-router:' || coalesce(r.router_id, p.router_id)
         else 'provider-standalone:' || r.provider_id end as router_key,
    max(case when not r.revision_tracked then r.local_revision else 0 end) as local_revision,
    max(case when r.revision_tracked then r.revision else 0 end) as tracked_revision,
    bool_or(r.revision_tracked) as revision_tracked,
    now()
from provider_routing_state r
left join model_provider_instances p on p.id = r.provider_id
where (not r.revision_tracked and r.local_revision > 0) or r.revision_tracked
group by 1
on conflict (router_key) do update set
    local_revision = greatest(provider_router_local_revisions.local_revision, excluded.local_revision),
    tracked_revision = greatest(provider_router_local_revisions.tracked_revision, excluded.tracked_revision),
    revision_tracked = provider_router_local_revisions.revision_tracked or excluded.revision_tracked,
    updated_at = now();

-- Reconcile pre-upgrade unbound pending/dispatched router-executed operations
-- on routed providers so native workers cannot execute an unbound operation on
-- the wrong proxy after rollout.
update model_operations o
set status = case when o.status = 'pending' then 'cancelled' else 'ambiguous' end,
    error = case
        when o.status = 'pending' then 'cancelled during migration 0029: pre-upgrade operation had no router binding, resubmit against current router'
        else 'reconcile after migration 0029: pre-upgrade dispatched operation had no router binding'
    end,
    updated_at = now()
where o.router_id is null
  and o.status in ('pending', 'dispatched')
  and o.command_kind not in (
      'account.select_local',
      'account.select_persistent',
      'probe.configure_canary_schedule',
      'probe.run_canary',
      'probe.run_thinking_test',
      'probe.replay_text_eval'
  )
  and exists (
      select 1
      from model_provider_instances p
      left join provider_routing_state r on r.provider_id = p.id
      where p.id = o.provider_id
        and coalesce(r.router_id, p.router_id) is not null
  );

-- R54.7 + R55.1 + R55.2 + R55.3 + R56.1: re-key pre-upgrade `model_quota_latest` rows using the
-- injective scope key without losing retention-orphaned snapshots, resolving normalized-key
-- collisions by `(observed_at DESC, sample_id DESC)`, and recovering collided legacy
-- `model_scoped` siblings from `model_quota_samples` ONLY from the winning inventory write
-- (`s.recorded_at = winning_recorded_at`, matching PostgreSQL's per-transaction `now()`), so
-- separate inventories with the same cached `observed_at` never resurrect omitted windows while
-- siblings from the same inventory with differing `observed_at` timestamps are both recovered.
-- Step 1: upsert canonicalized winning rows before deleting superseded legacy keys.
with pre_latest as (
    select
        sample_id, provider_id, account_id, window_key, scope_model_key, label, kind, unit,
        used_percent, remaining_percent, used_amount, limit_amount, currency, resets_at,
        window_duration_mins, cadence, scope_model, status, observation_state, observed_at,
        recorded_at, stale, error_reason,
        case
            when nullif(btrim(coalesce(scope_model, ''), E' \t\n\r\f'), '') is not null then
                case
                    when left(btrim(scope_model, E' \t\n\r\f'), 1) = '~'
                        then '~' || btrim(scope_model, E' \t\n\r\f')
                    else btrim(scope_model, E' \t\n\r\f')
                end
            when kind = 'model_scoped' and nullif(btrim(coalesce(label, ''), E' \t\n\r\f'), '') is not null then
                '~L:' || btrim(label, E' \t\n\r\f')
            else ''
        end as new_scope_model_key,
        nullif(btrim(coalesce(scope_model, ''), E' \t\n\r\f'), '') as new_scope_model
    from model_quota_latest
),
legacy_collided_keys as (
    select distinct on (p.provider_id, p.account_id, p.window_key)
        p.provider_id,
        p.account_id,
        p.window_key,
        coalesce(win_sample.recorded_at, p.recorded_at) as winning_recorded_at
    from pre_latest p
    left join model_quota_samples win_sample
      on win_sample.id = p.sample_id
     and win_sample.provider_id = p.provider_id
     and win_sample.account_id = p.account_id
    where p.new_scope_model is null
      and btrim(p.scope_model_key, E' \t\n\r\f') = ''
    order by p.provider_id, p.account_id, p.window_key, p.observed_at desc, p.sample_id desc
),
candidates as (
    select
        sample_id, provider_id, account_id, window_key,
        new_scope_model_key as scope_model_key,
        label, kind, unit,
        used_percent, remaining_percent, used_amount, limit_amount, currency, resets_at,
        window_duration_mins, cadence,
        new_scope_model as scope_model,
        status, observation_state, observed_at, recorded_at, stale, error_reason
    from pre_latest
    where scope_model_key <> new_scope_model_key
       or scope_model is distinct from new_scope_model
    union all
    -- R58.1 + R59.1: recover ALL collided empty-scope_model siblings from the winning inventory
    -- write regardless of kind (including mixed-kind session + labeled model_scoped siblings, and
    -- blank-label model_scoped siblings), computing each row's exact canonical scope_model_key.
    select
        s.id as sample_id, s.provider_id, s.account_id, s.window_key,
        case
            when s.kind = 'model_scoped' and nullif(btrim(coalesce(s.label, ''), E' \t\n\r\f'), '') is not null
                then '~L:' || btrim(s.label, E' \t\n\r\f')
            else ''
        end as scope_model_key,
        s.label, s.kind, s.unit,
        s.used_percent, s.remaining_percent, s.used_amount, s.limit_amount, s.currency, s.resets_at,
        s.window_duration_mins, s.cadence,
        null::text as scope_model,
        s.status, s.observation_state, s.observed_at, s.recorded_at, s.stale, s.error_reason
    from model_quota_samples s
    join legacy_collided_keys k
      on k.provider_id = s.provider_id
     and k.account_id = s.account_id
     and k.window_key = s.window_key
     and s.recorded_at = k.winning_recorded_at
    where nullif(btrim(coalesce(s.scope_model, ''), E' \t\n\r\f'), '') is null
)
insert into model_quota_latest (
    sample_id, provider_id, account_id, window_key, scope_model_key, label, kind, unit,
    used_percent, remaining_percent, used_amount, limit_amount, currency, resets_at,
    window_duration_mins, cadence, scope_model, status, observation_state, observed_at,
    recorded_at, stale, error_reason
)
select distinct on (provider_id, account_id, window_key, scope_model_key)
    sample_id, provider_id, account_id, window_key, scope_model_key, label, kind, unit,
    used_percent, remaining_percent, used_amount, limit_amount, currency, resets_at,
    window_duration_mins, cadence, scope_model, status, observation_state, observed_at,
    recorded_at, stale, error_reason
from candidates
order by
    provider_id,
    account_id,
    window_key,
    scope_model_key,
    observed_at desc,
    sample_id desc
on conflict (provider_id, account_id, window_key, scope_model_key) do update set
    sample_id = excluded.sample_id,
    label = excluded.label,
    kind = excluded.kind,
    unit = excluded.unit,
    used_percent = excluded.used_percent,
    remaining_percent = excluded.remaining_percent,
    used_amount = excluded.used_amount,
    limit_amount = excluded.limit_amount,
    currency = excluded.currency,
    resets_at = excluded.resets_at,
    window_duration_mins = excluded.window_duration_mins,
    cadence = excluded.cadence,
    scope_model = excluded.scope_model,
    status = excluded.status,
    observation_state = excluded.observation_state,
    observed_at = excluded.observed_at,
    recorded_at = excluded.recorded_at,
    stale = excluded.stale,
    error_reason = excluded.error_reason
where model_quota_latest.scope_model_key <> (
    case
        when nullif(btrim(coalesce(model_quota_latest.scope_model, ''), E' \t\n\r\f'), '') is not null then
            case
                when left(btrim(model_quota_latest.scope_model, E' \t\n\r\f'), 1) = '~'
                    then '~' || btrim(model_quota_latest.scope_model, E' \t\n\r\f')
                else btrim(model_quota_latest.scope_model, E' \t\n\r\f')
            end
        when model_quota_latest.kind = 'model_scoped' and nullif(btrim(coalesce(model_quota_latest.label, ''), E' \t\n\r\f'), '') is not null then
            '~L:' || btrim(model_quota_latest.label, E' \t\n\r\f')
        else ''
    end
)
   or (excluded.observed_at, excluded.sample_id) >= (model_quota_latest.observed_at, model_quota_latest.sample_id);

-- Step 2: remove legacy non-canonical rows now that canonical rows are safely in place.
delete from model_quota_latest
where scope_model_key <> (
    case
        when nullif(btrim(coalesce(scope_model, ''), E' \t\n\r\f'), '') is not null then
            case
                when left(btrim(scope_model, E' \t\n\r\f'), 1) = '~'
                    then '~' || btrim(scope_model, E' \t\n\r\f')
                else btrim(scope_model, E' \t\n\r\f')
            end
        when kind = 'model_scoped' and nullif(btrim(coalesce(label, ''), E' \t\n\r\f'), '') is not null then
            '~L:' || btrim(label, E' \t\n\r\f')
        else ''
    end
);
