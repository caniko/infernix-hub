use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use contracts::providers::{QuotaWindow, infer_window_duration_mins, window_scope_family};
use serde_json::Value;
use sqlx::PgPool;

use crate::DResult;

#[derive(sqlx::FromRow)]
struct EligibleAccount {
    id: String,
    tier_multiplier: Option<f64>,
    min_occurred_at: DateTime<Utc>,
    max_occurred_at: DateTime<Utc>,
}

pub(super) async fn compute_observed_capacity_ratios(
    db: &PgPool,
    provider_id: &str,
    as_of: DateTime<Utc>,
    exclude_fixture_host: bool,
) -> DResult<BTreeMap<String, f64>> {
    // Cohorts require at least two accounts with positive-token activity exchanges.
    // Checking eligible accounts first lets inactive providers skip `model_quota_samples`
    // altogether and bounds span probes to each account's observed exchange range.
    let eligible: Vec<EligibleAccount> = sqlx::query_as(
        "select a.id, a.tier_multiplier, b.min_occurred_at, b.max_occurred_at
         from model_accounts a
         cross join lateral (
             select min(e.occurred_at) as min_occurred_at, max(e.occurred_at) as max_occurred_at
             from activity_exchanges e
             where e.provider_id = $1
               and e.account_id = a.id
               and e.occurred_at <= $2
               and e.input_tokens::double precision + e.output_tokens > 0
         ) b
         where a.provider_id = $1
           and (not $3 or not (a.host = 'fixture-host' and a.source_publisher is null and a.publisher_host is null))
           and b.min_occurred_at is not null",
    )
    .bind(provider_id)
    .bind(as_of)
    .bind(exclude_fixture_host)
    .fetch_all(db)
    .await?;
    if eligible.len() < 2 {
        return Ok(BTreeMap::new());
    }

    let mut account_ids = Vec::with_capacity(eligible.len());
    let mut tier_multipliers = Vec::with_capacity(eligible.len());
    let mut min_occurred_ats = Vec::with_capacity(eligible.len());
    let mut max_occurred_ats = Vec::with_capacity(eligible.len());
    for acct in eligible {
        account_ids.push(acct.id);
        tier_multipliers.push(acct.tier_multiplier);
        min_occurred_ats.push(acct.min_occurred_at);
        max_occurred_ats.push(acct.max_occurred_at);
    }

    // Split each stream on reset changes or falling usage. Measuring the entire
    // monotonic span also captures burn when no individual step reaches 2%.
    // R55.12 + R55.13: partition by the case-sensitive injective `scope_key` (lowercase only
    // `scope_match` for activity exchange matching) and select the latest `id` per timestamp
    // before computing boundaries so superseded readings at the same timestamp never create
    // fictitious burn spans.
    let rows: Vec<(String, Option<f64>, Value, String, f64, f64)> = sqlx::query_as(
        "with eligible_accounts as (
            select id, tier_multiplier, min_occurred_at, max_occurred_at
            from unnest($3::text[], $4::double precision[], $5::timestamptz[], $6::timestamptz[])
                as t(id, tier_multiplier, min_occurred_at, max_occurred_at)
         ), raw_samples as (
            select s.id, s.account_id, s.window_key, s.kind, s.window_duration_mins,
                   s.observed_at, s.resets_at,
                   nullif(btrim(coalesce(s.scope_model, ''), E' \\t\\n\\r\\f'), '') as scope,
                   case
                       when nullif(btrim(coalesce(s.scope_model, ''), E' \\t\\n\\r\\f'), '') is not null then
                           case when left(btrim(s.scope_model, E' \\t\\n\\r\\f'), 1) = '~'
                                then '~' || btrim(s.scope_model, E' \\t\\n\\r\\f')
                                else btrim(s.scope_model, E' \\t\\n\\r\\f') end
                       when s.kind = 'model_scoped' and nullif(btrim(coalesce(s.label, ''), E' \\t\\n\\r\\f'), '') is not null then
                           '~L:' || btrim(s.label, E' \\t\\n\\r\\f')
                       else ''
                   end as scope_key,
                   coalesce(
                       lower(nullif(btrim(coalesce(s.scope_model, ''), E' \\t\\n\\r\\f'), '')),
                       case when s.kind = 'model_scoped'
                            then lower(nullif(btrim(coalesce(s.label, ''), E' \\t\\n\\r\\f'), '')) end
                   ) as scope_match,
                   coalesce(s.used_percent, 100.0 - s.remaining_percent) as used,
                   (s.unit = 'percent' and s.observation_state = 'measured'
                    and coalesce(s.used_percent, 100.0 - s.remaining_percent) between 0 and 100) as is_measured_percent,
                   coalesce(
                       s.unit = 'percent' and s.observation_state = 'measured'
                       and coalesce(s.used_percent, 100.0 - s.remaining_percent) between 0 and 100
                       and s.observed_at < s.resets_at,
                       false
                   ) as in_span
            from model_quota_samples s
            where s.provider_id = $1
              and s.account_id = any($3)
              and s.observed_at <= $2
         ), latest as (
            select distinct on (account_id, window_key, scope_key, observed_at)
                   account_id, window_key, scope_key, scope, scope_match, kind, window_duration_mins,
                   observed_at, resets_at, used, is_measured_percent, in_span
            from raw_samples
            order by account_id, window_key, scope_key, observed_at, id desc
         ), boundaries as (
            -- R60.10: evaluate segment boundaries BEFORE dropping non-percent / non-measured rows
            -- so `Percent -> Currency -> Percent` breaks the span rather than attributing currency
            -- interval tokens to inference quota burn. `latest` is unique on `(..., observed_at)`
            -- so ordering by `observed_at` preserves the index order without a re-sort.
            select account_id, window_key, scope_key, scope, scope_match, kind, window_duration_mins,
                   observed_at, used, in_span,
                   case when not is_measured_percent
                             or not coalesce(lag(is_measured_percent) over stream, false)
                             or resets_at is distinct from lag(resets_at) over stream
                             or used < lag(used) over stream then 1 else 0 end as boundary,
                   (
                       in_span
                       and coalesce(lag(in_span) over stream, false)
                       and coalesce(lead(in_span) over stream, false)
                       and resets_at is not distinct from lag(resets_at) over stream
                       and resets_at is not distinct from lead(resets_at) over stream
                       and used >= lag(used) over stream
                       and lead(used) over stream >= used
                       and kind is not distinct from lag(kind) over stream
                       and window_duration_mins is not distinct from lag(window_duration_mins) over stream
                   ) as redundant_interior
            from latest
            window stream as (partition by account_id, window_key, scope_key order by observed_at)
         ), pruned as (
            -- Keep every boundary=1 row (so running segment counts stay exact) plus segment
            -- endpoints and metadata transitions; drop interior monotonic rows that cannot alter
            -- min/max observed_at, min/max used, or max(kind/duration).
            select account_id, window_key, scope_key, scope, scope_match, kind, window_duration_mins,
                   observed_at, used, in_span, boundary
            from boundaries
            where boundary = 1 or (in_span and not redundant_interior)
         ), segments as (
            select account_id, window_key, scope_key, scope, scope_match, kind, window_duration_mins,
                   observed_at, used, in_span,
                   sum(boundary) over (
                       partition by account_id, window_key, scope_key order by observed_at
                   ) as segment
            from pruned
         ), spans as (
            select account_id, window_key, scope_key, max(scope) as scope, max(scope_match) as scope_match, segment,
                   max(kind) as kind, max(window_duration_mins) as duration, min(observed_at) as start_at,
                   max(observed_at) as end_at, max(used) - min(used) as burn
            from segments where in_span
            group by account_id, window_key, scope_key, segment
            having max(used) - min(used) >= 2.0 and max(observed_at) > min(observed_at)
         )
         select a.id, a.tier_multiplier,
                jsonb_build_object('window_key', s.window_key, 'label', s.window_key, 'kind', s.kind,
                                  'window_duration_mins', s.duration, 'scope_model', s.scope),
                s.scope_key,
                sum(t.tokens)::double precision, sum(s.burn)
         from spans s
         join eligible_accounts a on a.id = s.account_id
           and s.end_at >= a.min_occurred_at
           and s.start_at < a.max_occurred_at
         cross join lateral (
            select sum(input_tokens::double precision + output_tokens) as tokens
            from activity_exchanges
            where provider_id = $1 and account_id = s.account_id
              and occurred_at > s.start_at and occurred_at <= s.end_at
              and (
                   (s.scope_match is null and s.kind <> 'model_scoped')
                   or (s.scope_match is not null and (
                       -- R58.11 + R58.12 + R59.11: match proxy `window_applies` precedence (bucket
                       -- window_key rules BEFORE scope_match rules) and exact prefix-anchored model
                       -- family definitions (`gemini-%`, `claude-%`, `gpt-%`/`o1`/`o3`/`o4`/`codex`),
                       -- reserve Argon family wildcard for family display scopes, and use literal
                       -- prefix matching instead of SQL `LIKE` on concrete model scopes.
                       case
                           when lower(s.window_key) like 'gemini-argon%'
                               then lower(effective_model) like 'gemini-%' and lower(effective_model) like '%argon%'
                           when lower(s.window_key) like 'gemini-%'
                               then lower(effective_model) like 'gemini-%' and lower(effective_model) not like '%argon%'
                           when lower(s.window_key) like '3p-%'
                               then lower(effective_model) like 'claude-%'
                                 or lower(effective_model) like 'gpt-%'
                                 or lower(effective_model) in ('o1', 'o3', 'o4', 'codex')
                                 or lower(effective_model) like any (array['o1-%', 'o3-%', 'o4-%', 'codex-%'])
                           when lower(s.window_key) = 'seven_day_opus'
                               then lower(effective_model) like '%opus%'
                           when lower(s.window_key) = 'seven_day_sonnet'
                               then lower(effective_model) like '%sonnet%'
                           when lower(s.window_key) = 'seven_day_haiku'
                               then lower(effective_model) like '%haiku%'
                           when lower(s.window_key) in ('seven_day_oauth_apps', 'seven_day_cowork')
                               then strpos(lower(effective_model), s.scope_match) > 0
                           when s.scope_match in ('argon', 'gemini-argon', 'gemini 4 argon', 'argon preview')
                                or (s.scope_match like '%argon%' and s.scope_match like '% %')
                               then lower(effective_model) like 'gemini-%' and lower(effective_model) like '%argon%'
                           when s.scope_match = 'gemini'
                               then lower(effective_model) like 'gemini-%' and lower(effective_model) not like '%argon%'
                           when s.scope_match in ('3p', 'claude & gpt (shared)', 'claude-gpt')
                               then lower(effective_model) like 'claude-%'
                                 or lower(effective_model) like 'gpt-%'
                                 or lower(effective_model) in ('o1', 'o3', 'o4', 'codex')
                                 or lower(effective_model) like any (array['o1-%', 'o3-%', 'o4-%', 'codex-%'])
                           when s.scope_match in ('opus', 'claude opus')
                               then lower(effective_model) like '%opus%'
                           when s.scope_match in ('sonnet', 'claude sonnet')
                               then lower(effective_model) like '%sonnet%'
                           when s.scope_match in ('haiku', 'claude haiku')
                               then lower(effective_model) like '%haiku%'
                           when s.scope_match = 'claude'
                               then lower(effective_model) like 'claude-%'
                           when s.scope_match in ('gpt', 'codex')
                               then lower(effective_model) like 'gpt-%'
                                 or lower(effective_model) in ('o1', 'o3', 'o4', 'codex')
                                 or lower(effective_model) like any (array['o1-%', 'o3-%', 'o4-%', 'codex-%'])
                           when strpos(s.scope_match, ' ') = 0
                                and s.scope_match not in ('gemini-argon', 'claude-gpt', 'codex')
                                and (
                                    s.scope_match like 'gemini-%'
                                    or s.scope_match like 'claude-%'
                                    or s.scope_match like 'gpt-%'
                                    or s.scope_match in ('o1', 'o3', 'o4')
                                    or s.scope_match like any (array['o1-%', 'o3-%', 'o4-%', 'codex-%'])
                                )
                               then lower(effective_model) = s.scope_match
                                 or (
                                     left(lower(effective_model), length(s.scope_match) + 1) = s.scope_match || '-'
                                     and substr(lower(effective_model), length(s.scope_match) + 2)
                                         ~ '^(latest|[0-9]{3,}|[0-9]{4}-[0-9]{2}-[0-9]{2})$'
                                 )
                           else lower(effective_model) = s.scope_match
                                or left(lower(effective_model), length(s.scope_match) + 1) = s.scope_match || '-'
                                or (
                                    strpos(s.scope_match, ' ') = 0
                                    and (
                                        right(lower(effective_model), length(s.scope_match) + 1) = '-' || s.scope_match
                                        or strpos(lower(effective_model), '-' || s.scope_match || '-') > 0
                                    )
                                )
                       end
                   ))
              )
         ) t
         where t.tokens > 0
         group by a.id, a.tier_multiplier, s.window_key, s.scope_key, s.scope, s.kind, s.duration
         order by a.id, s.window_key, s.scope_key, s.scope, s.kind, s.duration",
    )
    .bind(provider_id)
    .bind(as_of)
    .bind(&account_ids)
    .bind(&tier_multipliers)
    .bind(&min_occurred_ats)
    .bind(&max_occurred_ats)
    .fetch_all(db)
    .await?;

    // Compare only matching streams. Within a cohort, use the largest burn
    // per account rather than counting overlapping quota observations twice.
    let mut cohorts = BTreeMap::<_, BTreeMap<_, _>>::new();
    for (account_id, multiplier, window, scope_key, tokens, burn) in rows {
        let window: QuotaWindow = crate::decode_one(window)?;
        let Some(horizon) = infer_window_duration_mins(&window) else {
            continue;
        };
        let implied = tokens / (burn / 100.0);
        if implied.is_finite() && implied > 0.0 {
            let cohort = (horizon, window_scope_family(&window.window_key), scope_key.to_lowercase());
            let entry = cohorts.entry(cohort).or_default().entry(account_id).or_insert((burn, multiplier, implied));
            if burn > entry.0 {
                *entry = (burn, multiplier, implied);
            }
        }
    }
    // Normalize within each cohort; visit the longest first so each account keeps its best comparison.
    let mut ratios = BTreeMap::new();
    for observed in cohorts.into_values().rev().filter(|accounts| accounts.len() >= 2) {
        let mut baselines = observed
            .values()
            .filter_map(|&(_, multiplier, implied)| multiplier.is_none_or(|m| (0.9..=1.1).contains(&m)).then_some(implied))
            .collect::<Vec<_>>();
        if baselines.is_empty() {
            baselines.extend(
                observed
                    .values()
                    .filter_map(|&(_, multiplier, implied)| multiplier.filter(|m| m.is_finite() && *m > 0.0).map(|m| implied / m)),
            );
        }
        baselines.sort_by(f64::total_cmp);
        let middle = baselines.len() / 2;
        let Some(&upper) = baselines.get(middle) else { continue };
        let baseline = if baselines.len() % 2 == 0 { upper.midpoint(baselines[middle - 1]) } else { upper };
        if !baseline.is_finite() || baseline <= 0.0 {
            continue;
        }
        for (id, (_, _, implied)) in observed {
            let ratio = implied / baseline;
            if ratio.is_finite() {
                ratios.entry(id).or_insert(ratio);
            }
        }
    }
    Ok(ratios)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn observed_ratios(scoped: bool) -> Option<BTreeMap<String, f64>> {
        let Ok(url) = std::env::var("HUB_TEST_DATABASE_URL") else {
            eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
            return None;
        };
        let db = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        let at = DateTime::parse_from_rfc3339("2026-11-21T12:00:00Z").unwrap().to_utc();
        sqlx::raw_sql(
            "create temporary table model_accounts (
                id text, provider_id text, tier_multiplier double precision, host text, source_publisher text, publisher_host text
            );
            create temporary table model_quota_samples (
                id bigint generated always as identity, provider_id text, account_id text, window_key text, label text, kind text,
                scope_model text, window_duration_mins int, unit text, observation_state text, used_percent double precision,
                remaining_percent double precision, observed_at timestamptz, resets_at timestamptz
            );
            create temporary table activity_exchanges (
                provider_id text, account_id text, effective_model text, input_tokens bigint, output_tokens bigint, occurred_at timestamptz
            );
            insert into model_accounts (id, provider_id, tier_multiplier)
            values ('weekly-base', 'test', 1), ('weekly-max', 'test', 2), ('short-base', 'test', 1), ('short-max', 'test', 3);",
        )
        .execute(&db)
        .await
        .unwrap();
        sqlx::query(
            "insert into model_quota_samples
                (provider_id, account_id, window_key, kind, scope_model, unit, observation_state, used_percent, observed_at, resets_at)
             select 'test', id, window_key, kind, case when $2 then scope end, 'percent', 'measured',
                    used + case when id = 'weekly-max' and kind = 'session' and used = 15 then 5 else 0 end,
                    $1::timestamptz + elapsed, $1 + interval '1 hour'
             from (values ('weekly-base', 'weekly', 'weekly', 'Gemini'),
                          ('weekly-max', 'weekly', 'weekly', 'Gemini'),
                          ('weekly-max', '5h', 'session', 'Claude & GPT (shared)'),
                          ('short-base', '5h', 'session', 'Claude & GPT (shared)'),
                          ('short-max', '5h', 'session', 'Claude & GPT (shared)')) as cohort(id, window_key, kind, scope)
             cross join (values (10, interval '-1 minute'), (15, interval '0')) as sample(used, elapsed)",
        )
        .bind(at)
        .bind(scoped)
        .execute(&db)
        .await
        .unwrap();
        sqlx::query(
            "insert into activity_exchanges
             select 'test', id, model, tokens, 0, $1 from (values
                ('weekly-base', 'gemini-3.8-flash', 1000), ('weekly-max', 'gemini-3.8-flash', 2000),
                ('short-base', 'claude-opus-5-5', 100), ('short-max', 'o3-mini', 300),
                ('weekly-base', 'claude-opus-5-5', 9000), ('short-base', 'gemini-3.8-flash', 900)
             ) as exchange(id, model, tokens) where $2 or tokens not in (9000, 900)",
        )
        .bind(at)
        .bind(scoped)
        .execute(&db)
        .await
        .unwrap();
        Some(compute_observed_capacity_ratios(&db, "test", at, false).await.unwrap())
    }

    #[tokio::test]
    async fn model_scopes_match_production_buckets() {
        if let Some(ratios) = observed_ratios(true).await {
            assert_eq!(ratios.get("weekly-max"), Some(&2.0));
            assert_eq!(ratios.get("short-max"), Some(&3.0));
        }
    }

    #[tokio::test]
    async fn independently_normalizes_weekly_and_short_cohorts() {
        if let Some(ratios) = observed_ratios(false).await {
            assert_eq!(
                ratios,
                BTreeMap::from([
                    ("weekly-base".into(), 1.0),
                    ("weekly-max".into(), 2.0),
                    ("short-base".into(), 1.0),
                    ("short-max".into(), 3.0)
                ])
            );
        }
    }

    #[tokio::test]
    async fn pruned_interior_preserves_monotonic_spans_and_out_of_span_boundaries() {
        let Ok(url) = std::env::var("HUB_TEST_DATABASE_URL") else {
            eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
            return;
        };
        let db = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        let at = DateTime::parse_from_rfc3339("2026-11-21T12:00:00Z").unwrap().to_utc();
        sqlx::raw_sql(
            "create temporary table model_accounts (
                id text, provider_id text, tier_multiplier double precision, host text, source_publisher text, publisher_host text
            );
            create temporary table model_quota_samples (
                id bigint generated always as identity, provider_id text, account_id text, window_key text, label text, kind text,
                scope_model text, window_duration_mins int, unit text, observation_state text, used_percent double precision,
                remaining_percent double precision, observed_at timestamptz, resets_at timestamptz
            );
            create temporary table activity_exchanges (
                provider_id text, account_id text, effective_model text, input_tokens bigint, output_tokens bigint, occurred_at timestamptz
            );
            insert into model_accounts (id, provider_id, tier_multiplier)
            values ('base', 'prune-test', 1), ('double', 'prune-test', 2);",
        )
        .execute(&db)
        .await
        .unwrap();
        // `base`: long monotonic span with redundant interior samples (10 -> 10 -> 14 -> 14 -> 20 = 10% burn, 1000 tokens).
        // `double`: span 1 (50 -> 60 = 10% burn, 2000 tokens), then an out-of-span falling sample
        // (`observed_at >= resets_at`, used=10) that starts a new segment, then a single in-span sample
        // (`used=20`, < 2 points so not a valid span on its own) — pruning must NOT merge the two spans.
        sqlx::query(
            "insert into model_quota_samples
                (provider_id, account_id, window_key, kind, unit, observation_state, used_percent, observed_at, resets_at)
             values
                ('prune-test', 'base', 'weekly', 'weekly', 'percent', 'measured', 10, $1 - interval '10 minutes', $1 + interval '1 hour'),
                ('prune-test', 'base', 'weekly', 'weekly', 'percent', 'measured', 10, $1 - interval '8 minutes', $1 + interval '1 hour'),
                ('prune-test', 'base', 'weekly', 'weekly', 'percent', 'measured', 14, $1 - interval '6 minutes', $1 + interval '1 hour'),
                ('prune-test', 'base', 'weekly', 'weekly', 'percent', 'measured', 14, $1 - interval '4 minutes', $1 + interval '1 hour'),
                ('prune-test', 'base', 'weekly', 'weekly', 'percent', 'measured', 20, $1 - interval '2 minutes', $1 + interval '1 hour'),
                ('prune-test', 'double', 'weekly', 'weekly', 'percent', 'measured', 50, $1 - interval '10 minutes', $1 + interval '1 hour'),
                ('prune-test', 'double', 'weekly', 'weekly', 'percent', 'measured', 55, $1 - interval '8 minutes', $1 + interval '1 hour'),
                ('prune-test', 'double', 'weekly', 'weekly', 'percent', 'measured', 60, $1 - interval '6 minutes', $1 + interval '1 hour'),
                ('prune-test', 'double', 'weekly', 'weekly', 'percent', 'measured', 10, $1 - interval '4 minutes', $1 - interval '5 minutes'),
                ('prune-test', 'double', 'weekly', 'weekly', 'percent', 'measured', 20, $1 - interval '2 minutes', $1 + interval '1 hour')",
        )
        .bind(at)
        .execute(&db)
        .await
        .unwrap();
        sqlx::query(
            "insert into activity_exchanges (provider_id, account_id, effective_model, input_tokens, output_tokens, occurred_at)
             values
                ('prune-test', 'base', 'gemini-3-pro', 1000, 0, $1 - interval '5 minutes'),
                ('prune-test', 'double', 'gemini-3-pro', 2000, 0, $1 - interval '7 minutes'),
                ('prune-test', 'double', 'gemini-3-pro', 9000, 0, $1 - interval '3 minutes')",
        )
        .bind(at)
        .execute(&db)
        .await
        .unwrap();
        let ratios = compute_observed_capacity_ratios(&db, "prune-test", at, false).await.unwrap();
        assert_eq!(ratios.get("base"), Some(&1.0));
        assert_eq!(ratios.get("double"), Some(&2.0));
    }
}
