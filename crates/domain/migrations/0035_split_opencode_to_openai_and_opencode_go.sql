-- The account map is built before moving inventory so history can be classified
-- even when an account's lane cannot be inferred from its ID.
create temporary table split_opencode_accounts (
    id text primary key,
    family text not null
) on commit drop;

create function pg_temp.split_opencode_family(account text, source_account text default null, lane text default null)
returns text language sql stable as $$
    select coalesce((select family from split_opencode_accounts where id = account), case
        when lane in ('opencode-go', 'go', 'opencode')
          or starts_with(source_account, 'local-opencode-go-') or source_account = 'go'
          or account like 'opencode:%:go' or account like 'opencode:%:local-opencode-go-%'
          or account in ('go', 'opencode:go') or starts_with(account, 'opencode-go:')
          or starts_with(account, 'local-opencode-go-') or starts_with(account, 'opencode:local-opencode-go-')
        then 'opencode-go' else 'openai'
    end)
$$;

create function pg_temp.split_opencode_id(account text, family text)
returns text language sql immutable strict as $$
    select case when starts_with(account, 'opencode:') then family || substr(account, 9) else account end
$$;

-- Rewrite structured IDs only, not text in notes, prompts, or diagnostics.
create function pg_temp.split_opencode_json(doc jsonb, family text)
returns jsonb language plpgsql stable strict as $$
begin
    case jsonb_typeof(doc)
        when 'array' then
            return (select coalesce(jsonb_agg(pg_temp.split_opencode_json(value, family) order by ord), '[]')
                    from jsonb_array_elements(doc) with ordinality as item(value, ord));
        when 'object' then
            return (select coalesce(jsonb_object_agg(key, case
                        when key in ('provider_id', 'provider_family', 'submitted_family') and value = '"opencode"'
                            then to_jsonb(family)
                        when key in ('account_id', 'target_account_id', 'source_account_id', 'moved_from_account_id',
                                     'preferred_account_id', 'requested_preferred_account_id', 'last_used_account_id')
                             and jsonb_typeof(value) = 'string'
                            then to_jsonb(pg_temp.split_opencode_id(value #>> '{}', pg_temp.split_opencode_family(value #>> '{}')))
                        when key in ('requested_preferred_by_lane', 'applied_preferred_by_lane', 'last_used_by_lane')
                             and jsonb_typeof(value) = 'object'
                            then (select coalesce(jsonb_object_agg(lane,
                                case when jsonb_typeof(id) = 'string' then
                                    to_jsonb(pg_temp.split_opencode_id(id #>> '{}', pg_temp.split_opencode_family(id #>> '{}')))
                                else id end), '{}') from jsonb_each(value) as pref(lane, id))
                        else pg_temp.split_opencode_json(value, family)
                    end), '{}') from jsonb_each(doc));
        else null;
    end case;
    return doc;
end
$$;

create function pg_temp.split_opencode_routing_map(doc jsonb, family text)
returns jsonb language sql stable as $$
    select coalesce(jsonb_object_agg(
        case when key = '__unscoped__' then key when family = 'openai' then 'codex' else 'opencode-go' end,
        value order by
            (key in ('codex', 'opencode-go')), key), '{}')
    from jsonb_each(case when jsonb_typeof(doc) = 'object' then doc else '{}' end)
    where key = '__unscoped__'
       or (family = 'openai' and key in ('codex', 'openai', 'openai_compat'))
       or (family = 'opencode-go' and key in ('opencode-go', 'go', 'opencode'))
$$;

create function pg_temp.split_merge_watermarks(left_map jsonb, right_map jsonb)
returns jsonb language sql immutable as $$
    select coalesce(jsonb_object_agg(coalesce(l.key, r.key), greatest(l.value, r.value)), '{}')
    from jsonb_each(left_map) l full join jsonb_each(right_map) r using (key)
$$;

-- A native proxy's OpenCode client label identifies its Go lane; unlike CLI
-- imports it does not use this label for Codex traffic.
create function pg_temp.split_opencode_activity_family(account text, source text, client text)
returns text language sql stable as $$
    select case when nullif(account, '') is null and source = 'proxy' and client = 'opencode'
        then 'opencode-go' else pg_temp.split_opencode_family(account) end
$$;

-- Keep the submitted request hash; runtime retries can reverse these typed
-- changes before hashing, including the original explicit/implicit router target.
alter table model_operations add column if not exists split_intent jsonb;

do $$
declare
    child record;
    row_exists boolean;
    route provider_routing_state;
    family_id text;
    field text;
    old_id text;
    target_id text;
    operation record;
    migrated_command jsonb;
    migrated_target text;
begin
    perform 1 from model_provider_instances where id = 'opencode' for update;

    insert into model_provider_instances (id, label, family, mode, verification, router_id, health,
        status_message, capabilities, evidence_kinds, last_observed_at, created_at, updated_at)
    select f.id, f.label, f.id, p.mode, p.verification, p.router_id, p.health,
        p.status_message, p.capabilities, p.evidence_kinds, p.last_observed_at, p.created_at, p.updated_at
    from model_provider_instances p
    cross join (values ('openai', 'OpenAI'), ('opencode-go', 'OpenCode Go')) f(id, label)
    where p.id = 'opencode'
    on conflict (id) do nothing;

    insert into split_opencode_accounts
    select id, case when lane in ('opencode-go', 'go', 'opencode')
        or starts_with(source_account_id, 'local-opencode-go-') or source_account_id = 'go'
        or id like 'opencode:%:go' or id like 'opencode:%:local-opencode-go-%'
        then 'opencode-go' else 'openai' end
    from model_accounts where provider_id = 'opencode';

    -- Historical samples have their own PK; never deduplicate or discard them.
    update model_quota_samples s
    set provider_id = pg_temp.split_opencode_family(s.account_id),
        account_id = pg_temp.split_opencode_id(s.account_id, pg_temp.split_opencode_family(s.account_id))
    where s.provider_id = 'opencode';

    -- Materialized latest windows retain the newest observation; the other
    -- observation still exists in the sample history.
    insert into model_quota_latest as current
    select distinct on (m.provider_id, m.account_id, m.window_key, m.scope_model_key) m.*
    from model_quota_latest q
    cross join lateral jsonb_populate_record(q, jsonb_build_object(
        'provider_id', pg_temp.split_opencode_family(q.account_id),
        'account_id', pg_temp.split_opencode_id(q.account_id, pg_temp.split_opencode_family(q.account_id)))) m
    where q.provider_id = 'opencode'
    order by m.provider_id, m.account_id, m.window_key, m.scope_model_key, m.observed_at desc, m.sample_id desc
    on conflict (provider_id, account_id, window_key, scope_model_key) do update
    set (sample_id, label, kind, unit, used_percent, remaining_percent, used_amount, limit_amount, currency,
         resets_at, window_duration_mins, cadence, scope_model, status, observation_state, observed_at, recorded_at, stale, error_reason) =
        (excluded.sample_id, excluded.label, excluded.kind, excluded.unit, excluded.used_percent,
         excluded.remaining_percent, excluded.used_amount, excluded.limit_amount, excluded.currency, excluded.resets_at,
         excluded.window_duration_mins, excluded.cadence, excluded.scope_model, excluded.status, excluded.observation_state,
         excluded.observed_at, excluded.recorded_at, excluded.stale, excluded.error_reason)
    where (excluded.observed_at, excluded.sample_id) > (current.observed_at, current.sample_id);
    delete from model_quota_latest where provider_id = 'opencode';

    insert into model_accounts as current
    select distinct on (m.provider_id, m.id) m.* from model_accounts a
    join split_opencode_accounts map on map.id = a.id
    cross join lateral jsonb_populate_record(a, jsonb_build_object(
        'provider_id', map.family, 'id', pg_temp.split_opencode_id(a.id, map.family),
        'lane', case when a.lane is not null then case map.family when 'openai' then 'codex' else 'opencode-go' end end,
        'source_account_id', pg_temp.split_opencode_id(a.source_account_id, map.family))) m
    where a.provider_id = 'opencode'
    order by m.provider_id, m.id, greatest(a.last_observed_at, a.observation_batch_at, a.updated_at) desc, a.updated_at desc, a.id
    on conflict (provider_id, id) do update
    set (source_account_id, display_name, email, masked_email, note, plan, tier_multiplier, enabled, priority,
         weight, cooldown_until, status_message, is_active, is_preferred, is_next_pick, enrollment_state,
         host, unix_user, credential_fingerprint, last_used_at, last_observed_at, capabilities, success_count,
         failure_count, rolling_starter, created_at, updated_at, error_kind, error_source, error_http_status,
         error_code, error_message, error_action_hint, error_action_url, error_at, error_consecutive_count,
         error_backoff_until, observation_batch_at, publisher_host, publisher_user, source_publisher, lane, created_batch_at) =
        (excluded.source_account_id, excluded.display_name, excluded.email, excluded.masked_email, excluded.note,
         excluded.plan, excluded.tier_multiplier, excluded.enabled, excluded.priority, excluded.weight,
         excluded.cooldown_until, excluded.status_message, excluded.is_active, excluded.is_preferred, excluded.is_next_pick,
         excluded.enrollment_state, excluded.host, excluded.unix_user, excluded.credential_fingerprint, excluded.last_used_at,
         excluded.last_observed_at, excluded.capabilities, excluded.success_count, excluded.failure_count,
         excluded.rolling_starter, least(current.created_at, excluded.created_at), excluded.updated_at, excluded.error_kind,
         excluded.error_source, excluded.error_http_status, excluded.error_code, excluded.error_message, excluded.error_action_hint,
         excluded.error_action_url, excluded.error_at, excluded.error_consecutive_count, excluded.error_backoff_until,
         excluded.observation_batch_at, excluded.publisher_host, excluded.publisher_user, excluded.source_publisher,
         excluded.lane, least(current.created_batch_at, excluded.created_batch_at))
    where (greatest(excluded.last_observed_at, excluded.observation_batch_at, excluded.updated_at), excluded.updated_at)
        > (greatest(current.last_observed_at, current.observation_batch_at, current.updated_at), current.updated_at);
    delete from model_accounts where provider_id = 'opencode';

    insert into model_reset_grants as current
    select distinct on (m.provider_id, m.account_id) m.* from model_reset_grants g
    cross join lateral jsonb_populate_record(g, jsonb_build_object(
        'provider_id', pg_temp.split_opencode_family(g.account_id),
        'account_id', pg_temp.split_opencode_id(g.account_id, pg_temp.split_opencode_family(g.account_id)))) m
    where g.provider_id = 'opencode'
    order by m.provider_id, m.account_id, m.checked_at desc, m.updated_at desc
    on conflict (provider_id, account_id) do update
    set (grant_id, available_count, applicable, checked_at, expires_at, scope, cleared_windows,
         weekly_credit_back, unavailable_reason, updated_at) =
        (excluded.grant_id, excluded.available_count, excluded.applicable, excluded.checked_at, excluded.expires_at,
         excluded.scope, excluded.cleared_windows, excluded.weekly_credit_back, excluded.unavailable_reason, excluded.updated_at)
    where (excluded.checked_at, excluded.updated_at) > (current.checked_at, current.updated_at);
    delete from model_reset_grants where provider_id = 'opencode';

    insert into provider_account_lane_clearances as current
    select f.id, pg_temp.split_opencode_id(c.account_id, f.id), pg_temp.split_opencode_id(c.source_account_id, f.id),
        case f.id when 'openai' then 'codex' else 'opencode-go' end, max(c.cleared_at_us), max(c.updated_at)
    from provider_account_lane_clearances c
    cross join lateral (select case when c.lane in ('opencode-go', 'go', 'opencode') then 'opencode-go' else 'openai' end id) f
    where c.provider_id = 'opencode'
    group by f.id, pg_temp.split_opencode_id(c.account_id, f.id), pg_temp.split_opencode_id(c.source_account_id, f.id)
    on conflict (provider_id, account_id, source_account_id, lane) do update
    set cleared_at_us = greatest(current.cleared_at_us, excluded.cleared_at_us),
        updated_at = greatest(current.updated_at, excluded.updated_at);
    delete from provider_account_lane_clearances where provider_id = 'opencode';

    insert into provider_account_prunes as current
    select distinct on (m.provider_id, m.account_id, m.source_account_id) m.* from provider_account_prunes a
    cross join lateral (select pg_temp.split_opencode_family(a.account_id, a.source_account_id) id) f
    cross join lateral jsonb_populate_record(a, jsonb_build_object('provider_id', f.id,
        'account_id', pg_temp.split_opencode_id(a.account_id, f.id),
        'source_account_id', pg_temp.split_opencode_id(a.source_account_id, f.id))) m
    where a.provider_id = 'opencode'
    order by m.provider_id, m.account_id, m.source_account_id, m.pruned_at_us desc, m.updated_at desc
    on conflict (provider_id, account_id, source_account_id) do update
    set (publisher_host, publisher_user, source_publisher, pruned_at_us, updated_at) =
        (excluded.publisher_host, excluded.publisher_user, excluded.source_publisher, excluded.pruned_at_us, excluded.updated_at)
    where (excluded.pruned_at_us, excluded.updated_at) > (current.pruned_at_us, current.updated_at);
    delete from provider_account_prunes where provider_id = 'opencode';

    -- Provider-wide key groups and catalog rows lack an account owner. Keep them
    -- with OpenAI unless the group's own family or endpoint identifies Go.
    insert into model_key_groups
    select m.* from model_key_groups g
    cross join lateral (select pg_temp.split_opencode_family(null, null,
        case when g.base_url like 'https://opencode.ai/zen/go/%' then 'go'
             when g.family <> 'opencode' then g.family end) id) f
    cross join lateral jsonb_populate_record(g, jsonb_build_object('provider_id', f.id,
        'family', f.id, 'id', pg_temp.split_opencode_id(g.id, f.id))) m
    where g.provider_id = 'opencode' order by g.updated_at desc, g.id
    on conflict (provider_id, id) do nothing;
    insert into model_catalog
    select m.* from model_catalog c
    left join model_key_groups g on g.provider_id = 'opencode' and g.id = c.group_id
    cross join lateral (select pg_temp.split_opencode_family(null, null,
        case when g.base_url like 'https://opencode.ai/zen/go/%' then 'go'
             when g.family <> 'opencode' then g.family
             when c.family <> 'opencode' then c.family end) id) f
    cross join lateral jsonb_populate_record(c, jsonb_build_object('provider_id', f.id,
        'family', f.id, 'group_id', pg_temp.split_opencode_id(c.group_id, f.id))) m
    where c.provider_id = 'opencode'
    on conflict (provider_id, model_id) do nothing;
    delete from model_catalog where provider_id = 'opencode';
    delete from model_key_groups where provider_id = 'opencode';

    insert into model_provider_publishers as current
    select m.* from model_provider_publishers publisher
    cross join (values ('openai'), ('opencode-go')) f(id)
    cross join lateral jsonb_populate_record(publisher, jsonb_build_object('provider_id', f.id)) m
    where publisher.provider_id = 'opencode'
    on conflict (provider_id, source_host, source_user, source_publisher) do update
    set last_observed_at = excluded.last_observed_at
    where excluded.last_observed_at > current.last_observed_at;
    delete from model_provider_publishers where provider_id = 'opencode';

    foreach family_id in array array['openai', 'opencode-go'] loop
        select * into route from provider_routing_state where provider_id = 'opencode';
        if found then
            route.provider_id := family_id;
            foreach field in array array['requested_preferred_by_lane', 'applied_preferred_by_lane', 'last_used_by_lane', 'last_used_at_by_lane'] loop
                if route.policy ? field then
                    route.policy := jsonb_set(route.policy, array[field], pg_temp.split_opencode_routing_map(route.policy -> field, family_id));
                end if;
            end loop;
            foreach field in array array['requested_preferred_account_id', 'last_used_account_id'] loop
                old_id := route.policy ->> field;
                if old_id is not null and pg_temp.split_opencode_family(old_id) <> family_id then
                    route.policy := route.policy - field;
                    if field = 'last_used_account_id' then
                        route.policy := route.policy - 'last_used_at';
                    end if;
                end if;
            end loop;
            route.policy := pg_temp.split_opencode_json(route.policy, family_id);
            route.lane_preference_revisions := pg_temp.split_opencode_routing_map(route.lane_preference_revisions, family_id);
            route.lane_transition_cleared_at := pg_temp.split_opencode_routing_map(route.lane_transition_cleared_at, family_id);
            route.unscoped_preferred_account_id := pg_temp.split_opencode_id(
                route.unscoped_preferred_account_id, pg_temp.split_opencode_family(route.unscoped_preferred_account_id));
            if route.routed_account_ids is not null then
                route.routed_account_ids := array(select pg_temp.split_opencode_id(a.id, family_id)
                    from unnest(route.routed_account_ids) with ordinality a(id, ord)
                    where pg_temp.split_opencode_family(a.id) = family_id order by a.ord);
            end if;
            if route.rolling_starter ->> 'provider_id' = 'opencode' then
                -- Go never supported rolling-window targets; the shared config targeted Codex.
                route.rolling_starter := jsonb_set(route.rolling_starter, '{provider_id}', '"openai"');
            end if;
            insert into provider_routing_state as current select route.*
            on conflict (provider_id) do update
            set (router_id, revision, runtime, policy, clients, lockouts, recent_logs, rolling_starter, updated_at,
                 routed_account_ids, routed_accounts_collected_at, policy_revision, policy_invalidated_revision,
                 rolling_starter_revision, preferences_revision, policy_field_revisions, unscoped_preferred_account_id,
                 local_revision, revision_tracked, router_observed_at, router_watermark_initialized) =
                (excluded.router_id, excluded.revision, excluded.runtime, excluded.policy, excluded.clients,
                 excluded.lockouts, excluded.recent_logs, excluded.rolling_starter, excluded.updated_at,
                 excluded.routed_account_ids, excluded.routed_accounts_collected_at, excluded.policy_revision,
                 excluded.policy_invalidated_revision, excluded.rolling_starter_revision, excluded.preferences_revision,
                 excluded.policy_field_revisions, excluded.unscoped_preferred_account_id, excluded.local_revision,
                 excluded.revision_tracked, excluded.router_observed_at, excluded.router_watermark_initialized)
            where excluded.updated_at > current.updated_at;

            -- These ordering fences are independent of snapshot freshness.
            update provider_routing_state as r
            set lane_preference_revisions = pg_temp.split_merge_watermarks(r.lane_preference_revisions, route.lane_preference_revisions),
                lane_transition_cleared_at = pg_temp.split_merge_watermarks(r.lane_transition_cleared_at, route.lane_transition_cleared_at)
            where r.provider_id = family_id and r.router_id is not distinct from route.router_id;
        end if;
    end loop;
    -- Take the newest known router-wide preference, including explicit null,
    -- without copying one family's lane telemetry onto the other.
    with shared as (
        select distinct on (r.router_id) r.router_id, r.policy -> 'preferred_account_id' as preference
        from provider_routing_state r
        join provider_routing_state legacy on legacy.provider_id = 'opencode' and r.router_id is not distinct from legacy.router_id
        where r.provider_id in ('openai', 'opencode-go') and r.policy ? 'preferred_account_id'
        order by r.router_id, r.updated_at desc, r.provider_id
    )
    update provider_routing_state r
    set policy = jsonb_set(r.policy, '{preferred_account_id}', shared.preference)
    from shared where r.provider_id in ('openai', 'opencode-go') and r.router_id is not distinct from shared.router_id;

    update provider_routing_state r set policy = pg_temp.split_opencode_json(r.policy, r.provider_id),
        unscoped_preferred_account_id = pg_temp.split_opencode_id(
            r.unscoped_preferred_account_id, pg_temp.split_opencode_family(r.unscoped_preferred_account_id))
    where r.provider_id in ('openai', 'opencode-go', 'claude', 'antigravity');
    delete from provider_routing_state where provider_id = 'opencode';

    insert into provider_router_policy_invalidations as current
    select 'provider-standalone:' || f.id, i.field_key, i.invalidated_revision, i.updated_at
    from provider_router_policy_invalidations i cross join (values ('openai'), ('opencode-go')) f(id)
    where i.router_key = 'provider-standalone:opencode'
    on conflict (router_key, field_key) do update
    set invalidated_revision = greatest(current.invalidated_revision, excluded.invalidated_revision),
        updated_at = greatest(current.updated_at, excluded.updated_at);
    delete from provider_router_policy_invalidations where router_key = 'provider-standalone:opencode';
    insert into provider_router_local_revisions as current
    select m.* from provider_router_local_revisions r cross join (values ('openai'), ('opencode-go')) f(id)
    cross join lateral jsonb_populate_record(r, jsonb_build_object('router_key', 'provider-standalone:' || f.id)) m
    where r.router_key = 'provider-standalone:opencode'
    on conflict (router_key) do update
    set local_revision = greatest(current.local_revision, excluded.local_revision),
        tracked_revision = greatest(current.tracked_revision, excluded.tracked_revision),
        revision_tracked = current.revision_tracked or excluded.revision_tracked,
        updated_at = greatest(current.updated_at, excluded.updated_at);
    delete from provider_router_local_revisions where router_key = 'provider-standalone:opencode';

    update model_source_grants g
    set provider_ids = (select jsonb_agg(distinct v order by v)
        from jsonb_array_elements((g.provider_ids - 'opencode') || '["openai", "opencode-go"]') v)
    where jsonb_typeof(g.provider_ids) = 'array' and g.provider_ids ? 'opencode';

    -- Retain operation UUIDs and receipts. If an already-existing family used
    -- the same idempotency key, give the historical operation a distinct key.
    for operation in select * from model_operations where provider_id = 'opencode' order by id loop
        old_id := coalesce(operation.target_account_id, operation.command #>> '{payload,account_id}',
            operation.command #>> '{payload,target_account_id}', operation.command #>> '{payload,policy,preferred_account_id}');
        family_id := pg_temp.split_opencode_family(old_id, null, operation.command #>> '{payload,lane}');
        migrated_target := pg_temp.split_opencode_id(operation.target_account_id, family_id);
        migrated_command := pg_temp.split_opencode_json(operation.command, family_id);
        if operation.command_kind = 'key_group.upsert' and operation.command #>> '{payload,family}' = 'opencode' then
            migrated_command := jsonb_set(migrated_command, '{payload,family}', to_jsonb(family_id));
        end if;
        target_id := operation.idempotency_key;
        while exists (select 1 from model_operations where provider_id = family_id and idempotency_key = target_id) loop
            target_id := target_id || ':split:' || operation.id;
        end loop;
        update model_operations set provider_id = family_id, idempotency_key = target_id,
            target_account_id = migrated_target,
            submitted_family = case when operation.submitted_family = 'opencode' then family_id else operation.submitted_family end,
            split_intent = case when (operation.command, operation.target_account_id) is distinct from (migrated_command, migrated_target)
                then jsonb_build_object('original_command', operation.command, 'command', migrated_command,
                    'original_target', operation.target_account_id, 'target', migrated_target) end,
            command = migrated_command,
            receipt = pg_temp.split_opencode_json(operation.receipt, family_id)
        where id = operation.id;
    end loop;
    update model_operations set submitted_family = provider_id where submitted_family = 'opencode';

    update activity_attempts a
    set provider_id = pg_temp.split_opencode_activity_family(coalesce(a.account_id, a.moved_from_account_id, e.account_id), e.source, e.client),
        account_id = pg_temp.split_opencode_id(a.account_id, pg_temp.split_opencode_family(a.account_id)),
        moved_from_account_id = pg_temp.split_opencode_id(a.moved_from_account_id, pg_temp.split_opencode_family(a.moved_from_account_id))
    from activity_exchanges e where a.exchange_id = e.id and a.provider_id = 'opencode';
    update activity_exchanges e
    set provider_id = pg_temp.split_opencode_activity_family(coalesce(e.account_id, e.moved_from_account_id), e.source, e.client),
        account_id = pg_temp.split_opencode_id(e.account_id, pg_temp.split_opencode_family(e.account_id)),
        moved_from_account_id = pg_temp.split_opencode_id(e.moved_from_account_id, pg_temp.split_opencode_family(e.moved_from_account_id))
    where e.provider_id = 'opencode';

    insert into activity_totals as current
    select hour_bucket, source, f.id, pg_temp.split_opencode_id(account_id, f.id), client, effective_model, effort,
        sum(requests), sum(failures), sum(input_tokens), sum(output_tokens), sum(cache_read_tokens),
        sum(cache_write_tokens), sum(thinking_tokens), sum(api_equivalent_cost_usd), sum(unpriced_requests)
    from activity_totals t cross join lateral (select pg_temp.split_opencode_activity_family(t.account_id, t.source, t.client) id) f
    where t.provider_id = 'opencode'
    group by hour_bucket, source, f.id, pg_temp.split_opencode_id(account_id, f.id), client, effective_model, effort
    on conflict (hour_bucket, source, provider_id, account_id, client, effective_model, effort) do update
    set requests = current.requests + excluded.requests, failures = current.failures + excluded.failures,
        input_tokens = current.input_tokens + excluded.input_tokens, output_tokens = current.output_tokens + excluded.output_tokens,
        cache_read_tokens = current.cache_read_tokens + excluded.cache_read_tokens,
        cache_write_tokens = current.cache_write_tokens + excluded.cache_write_tokens,
        thinking_tokens = current.thinking_tokens + excluded.thinking_tokens,
        api_equivalent_cost_usd = current.api_equivalent_cost_usd + excluded.api_equivalent_cost_usd,
        unpriced_requests = current.unpriced_requests + excluded.unpriced_requests;
    delete from activity_totals where provider_id = 'opencode';

    with classified as (
        select p.id, coalesce(o.provider_id, pg_temp.split_opencode_family(p.payload ->> 'account_id', null, p.payload ->> 'lane')) family
        from model_probe_runs p left join model_operations o on o.id = p.id and p.kind = 'canary'
        where p.provider_id = 'opencode'
    )
    update model_probe_runs p set provider_id = c.family, payload = pg_temp.split_opencode_json(p.payload, c.family)
    from classified c where p.id = c.id;
    update model_eval_cases c set provider_id = coalesce((select e.provider_id from activity_exchanges e
        where e.id::text = c.source_exchange_id), (select pg_temp.split_opencode_family(r.account_id)
        from model_eval_replays r where r.case_id = c.id order by r.replayed_at desc, r.id limit 1), 'openai')
    where c.provider_id = 'opencode';
    update model_eval_replays set account_id = pg_temp.split_opencode_id(account_id, pg_temp.split_opencode_family(account_id))
    where starts_with(account_id, 'opencode:');

    -- Combined pool alerts are no longer valid. Keep their history and let each
    -- new family reconcile its own alerts independently on the next poll.
    update notifications set subject_id = case when subject_type = 'model_provider' and subject_id = 'opencode' then 'openai' else subject_id end,
        resolved_at = coalesce(resolved_at, now()), seq = nextval('notifications_seq'), updated_at = now()
    where (subject_type = 'model_provider' and subject_id = 'opencode')
       or source in ('providers:opencode', 'providers-health:opencode', 'providers-poller:opencode');
    update settings s set value = jsonb_set(s.value, '{tray_slots}', (
        select coalesce(jsonb_agg(pg_temp.split_opencode_json(slot, pg_temp.split_opencode_family(slot ->> 'account_id')) order by ord), '[]')
        from jsonb_array_elements(s.value -> 'tray_slots') with ordinality as slots(slot, ord)
    ))
    where s.key = 'provider_panel_settings' and jsonb_typeof(s.value -> 'tray_slots') = 'array';
    update settings s set value = pg_temp.split_opencode_json(s.value, 'openai')
    where s.key = 'provider_canary_schedule';

    -- Check the actual FK inventory before deletion. A newly introduced FK is
    -- a migration error, not permission to cascade-delete its legacy rows.
    for child in select c.conrelid::regclass as relation, a.attname as column_name
        from pg_constraint c join pg_attribute a on a.attrelid = c.conrelid and a.attnum = any(c.conkey)
        where c.contype = 'f' and c.confrelid = 'model_provider_instances'::regclass
    loop
        execute format('select exists (select 1 from %s where %I = $1)', child.relation, child.column_name)
            into row_exists using 'opencode';
        if row_exists then
            raise exception 'OpenCode split left legacy references in %.%', child.relation, child.column_name;
        end if;
    end loop;
    delete from model_provider_instances where id = 'opencode';
end
$$;

drop function pg_temp.split_opencode_routing_map(jsonb, text);
drop function pg_temp.split_merge_watermarks(jsonb, jsonb);
drop function pg_temp.split_opencode_activity_family(text, text, text);
drop function pg_temp.split_opencode_json(jsonb, text);
drop function pg_temp.split_opencode_id(text, text);
drop function pg_temp.split_opencode_family(text, text, text);
