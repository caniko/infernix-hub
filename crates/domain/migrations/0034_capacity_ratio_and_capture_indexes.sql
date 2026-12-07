-- Covering expression index matching `compute_observed_capacity_ratios` stream partitioning
-- so PostgreSQL can Index-Only Scan `model_quota_samples` in `(account_id, window_key, scope_key, observed_at, id desc)`
-- order without external disk sorts or heap fetches.
create index if not exists model_quota_samples_capacity_idx
    on model_quota_samples (
        provider_id,
        account_id,
        window_key,
        (case
            when nullif(btrim(coalesce(scope_model, ''), E' \t\n\r\f'), '') is not null then
                case when left(btrim(scope_model, E' \t\n\r\f'), 1) = '~'
                     then '~' || btrim(scope_model, E' \t\n\r\f')
                     else btrim(scope_model, E' \t\n\r\f') end
            when kind = 'model_scoped' and nullif(btrim(coalesce(label, ''), E' \t\n\r\f'), '') is not null then
                '~L:' || btrim(label, E' \t\n\r\f')
            else ''
        end),
        observed_at,
        id desc
    )
    include (kind, scope_model, label, window_duration_mins, unit, observation_state, used_percent, remaining_percent, resets_at);

-- Covering index for `compute_observed_capacity_ratios` exchange range sums and per-account
-- min/max bounds so lateral probes run as Index-Only Scans without fetching wide heap rows.
create index if not exists activity_exchanges_capacity_idx
    on activity_exchanges (provider_id, account_id, occurred_at)
    include (effective_model, input_tokens, output_tokens);

-- Partial index for `get_capture_policy` dropped/rejected exchange counts so it never
-- full-scans `activity_exchanges`.
create index if not exists activity_exchanges_capture_issues_idx
    on activity_exchanges (capture_state)
    where capture_state in ('dropped', 'rejected');
