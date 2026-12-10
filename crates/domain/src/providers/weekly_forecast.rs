use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};
use contracts::providers::{
    BucketDemandForecast, RoutingForecastSnapshot, WEEKLY_FORECAST_LOOKBACK_HOURS, WeeklyForecastRescuePolicy, gemini_quota_bucket,
    is_weekly_quota_window, quota_scope_key, trim_quota_scope,
};
use sqlx::PgPool;

use super::reset_boundary_crossed;

#[derive(sqlx::FromRow)]
struct Sample {
    account_id: String,
    tier_multiplier: Option<f64>,
    credential_fingerprint: Option<String>,
    priority: i32,
    window_key: String,
    scope_model: Option<String>,
    label: String,
    kind: String,
    unit: String,
    window_duration_mins: Option<i32>,
    observation_state: String,
    stale: bool,
    status: String,
    used_percent: Option<f64>,
    remaining_percent: Option<f64>,
    observed_at: DateTime<Utc>,
    resets_at: Option<DateTime<Utc>>,
}

pub(super) async fn snapshot(
    db: &PgPool,
    now: DateTime<Utc>,
    policy: &WeeklyForecastRescuePolicy,
    router_id: Option<&str>,
) -> sqlx::Result<Option<RoutingForecastSnapshot>> {
    let mut tx = db.begin().await?;
    sqlx::query("set transaction isolation level repeatable read read only").execute(&mut *tx).await?;
    let Some(routed_account_ids) = sqlx::query_scalar::<_, Vec<String>>(
        "select coalesce(r.routed_account_ids, '{}'::text[])
         from model_provider_instances p join provider_routing_state r on r.provider_id = p.id
         where p.id = 'antigravity' and p.router_id is not distinct from $1 and r.router_id is not distinct from $1",
    )
    .bind(router_id)
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(None);
    };
    let expires_at = i64::try_from(policy.snapshot_ttl_secs)
        .ok()
        .and_then(TimeDelta::try_seconds)
        .and_then(|ttl| now.checked_add_signed(ttl))
        .unwrap_or(DateTime::<Utc>::MAX_UTC);
    let mut snapshot = RoutingForecastSnapshot {
        provider_id: "antigravity".into(),
        lookback_hours: WEEKLY_FORECAST_LOOKBACK_HOURS,
        computed_at: now,
        expires_at,
        buckets: Vec::new(),
    };
    if routed_account_ids.is_empty() {
        return Ok(Some(snapshot));
    }
    // Keep every routed alias until per-bucket coverage and freshness are known.
    // Do not filter stale/unmeasured rows before forming adjacent pairs.
    let samples = sqlx::query_as::<_, Sample>(
        r"select s.account_id, a.tier_multiplier, a.credential_fingerprint, a.priority, s.window_key, s.scope_model, s.label, s.kind, s.unit,
                s.window_duration_mins, s.observation_state, s.stale, s.status, s.used_percent,
                s.remaining_percent, s.observed_at, s.resets_at
         from model_quota_samples s join model_accounts a on a.id = s.account_id
         where s.provider_id = 'antigravity' and a.provider_id = 'antigravity' and a.enabled and a.id = any($3)
           and s.observed_at between $1 and $2
           and (lower(s.window_key) like 'gemini%' or lower(ltrim(s.scope_model, E' \t\n\r\f')) like 'gemini%'
                or lower(ltrim(s.scope_model, E' \t\n\r\f')) like 'argon%'
                or (s.kind = 'model_scoped' and (lower(ltrim(s.label, E' \t\n\r\f')) like 'gemini%' or lower(ltrim(s.label, E' \t\n\r\f')) like 'argon%')))
         order by s.observed_at, s.id desc",
    )
    .bind(now - TimeDelta::hours(i64::from(WEEKLY_FORECAST_LOOKBACK_HOURS)))
    .bind(now)
    .bind(routed_account_ids)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    snapshot.buckets = aggregate(&samples, now, policy.min_coverage_secs, policy.snapshot_ttl_secs);
    Ok(Some(snapshot))
}

impl Sample {
    fn measured(&self) -> Option<(&'static str, f64)> {
        if self.unit != "percent"
            || self.kind == "spend"
            || self.kind == "monthly"
            || !is_weekly_quota_window(
                self.kind == "weekly",
                self.window_duration_mins.and_then(|m| u32::try_from(m).ok()),
                &self.window_key,
            )
            || self.observation_state != "measured"
            || self.stale
        {
            return None;
        }
        let effective_scope = self
            .scope_model
            .as_deref()
            .map(trim_quota_scope)
            .filter(|s| !s.is_empty())
            .or_else(|| (self.kind == "model_scoped").then_some(trim_quota_scope(&self.label)).filter(|s| !s.is_empty()));
        let bucket = gemini_quota_bucket(&self.window_key, effective_scope)?;
        let used = self
            .used_percent
            .filter(|pct| pct.is_finite())
            .or_else(|| self.remaining_percent.filter(|pct| pct.is_finite()).map(|pct| 100.0 - pct))?
            .clamp(0.0, 100.0);
        // Antigravity's missing-fraction fallback is Measured + Rejected + 100% used;
        // an explicit fraction has status Unknown. This also covers historical fallback rows.
        (self.status != "rejected" || used < 100.0).then_some((bucket, used))
    }
}

#[derive(Default)]
struct Series<'a> {
    last: Option<(&'a Sample, Option<(&'static str, f64)>)>,
    bucket: Option<&'static str>,
    elapsed: i64,
    delta: f64,
    latest: Option<DateTime<Utc>>,
}

/// Inputs are ordered by observation time, newest write first at equal timestamps.
fn aggregate(samples: &[Sample], now: DateTime<Utc>, min_coverage_secs: u64, max_evidence_age_secs: u64) -> Vec<BucketDemandForecast> {
    let min_coverage_secs = i64::try_from(min_coverage_secs).unwrap_or(i64::MAX);
    let mut series = BTreeMap::<_, Series<'_>>::new();
    for s in samples {
        let kind = if s.kind == "model_scoped" {
            contracts::providers::QuotaWindowKind::ModelScoped
        } else {
            contracts::providers::QuotaWindowKind::Custom
        };
        let key = (&s.account_id, &s.window_key, quota_scope_key(s.scope_model.as_deref(), kind, &s.label));
        let entry = series.entry(key).or_default();
        if entry.last.is_some_and(|(prev, _)| prev.observed_at == s.observed_at) {
            continue;
        }
        let measured = s.measured();
        if let (Some((prev, Some((_, old)))), Some((bucket, used))) = (entry.last, measured) {
            let elapsed = (s.observed_at - prev.observed_at).num_seconds();
            if used >= old
                && (1..=21600).contains(&elapsed)
                && !reset_boundary_crossed(prev.resets_at, s.resets_at, s.observed_at, old, used)
            {
                entry.bucket = Some(bucket);
                entry.elapsed += elapsed;
                entry.delta += used - old;
                entry.latest = Some(s.observed_at);
            }
        }
        entry.last = Some((s, measured));
    }

    let mut entitlements = BTreeMap::<_, (&Series<'_>, &Sample)>::new();
    for series in series.values() {
        let Some((last, _)) = series.last else { continue };
        let Some(bucket) = series.bucket else { continue };
        let Some(latest) = series.latest else { continue };
        if latest > now || (now - latest).num_seconds() as u64 >= max_evidence_age_secs || series.elapsed < min_coverage_secs {
            continue;
        }
        // Select among qualified account series for each bucket; aliases do not add demand.
        let entitlement = last.credential_fingerprint.as_deref().unwrap_or(&last.account_id);
        let best = entitlements.entry((bucket, entitlement)).or_insert((series, last));
        if (last.priority, series.latest, series.elapsed)
            .cmp(&(best.1.priority, best.0.latest, best.0.elapsed))
            .then_with(|| best.1.account_id.cmp(&last.account_id))
            .is_gt()
        {
            *best = (series, last);
        }
    }

    let mut buckets = BTreeMap::<_, BucketDemandForecast>::new();
    for ((bucket, _), (series, account)) in entitlements {
        let multiplier = account.tier_multiplier.filter(|m| m.is_finite() && *m > 0.0).unwrap_or(1.0);
        let demand = multiplier * (series.delta / (series.elapsed as f64 / 3600.0));
        let row = buckets.entry(bucket).or_insert_with(|| BucketDemandForecast {
            bucket: bucket.into(),
            demand_pro_pp_per_hour: 0.0,
            elapsed_seconds: series.elapsed,
            latest_observed_at: series.latest,
        });
        row.demand_pro_pp_per_hour += demand;
        row.elapsed_seconds = row.elapsed_seconds.min(series.elapsed);
        row.latest_observed_at = row.latest_observed_at.min(series.latest);
    }
    buckets.into_values().filter(|row| row.demand_pro_pp_per_hour.is_finite()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weekly_forecast_does_not_bridge_unusable_samples() {
        let now = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let point = |hour, used| Sample {
            account_id: "agam".into(),
            tier_multiplier: Some(20.0),
            credential_fingerprint: None,
            priority: 0,
            window_key: "gemini-weekly".into(),
            scope_model: Some("Gemini".into()),
            label: "Weekly".into(),
            kind: "weekly".into(),
            unit: "percent".into(),
            window_duration_mins: Some(10080),
            observation_state: "measured".into(),
            stale: false,
            status: "unknown".into(),
            used_percent: Some(used),
            remaining_percent: Some(100.0 - used),
            observed_at: now + TimeDelta::hours(hour),
            resets_at: Some(now + TimeDelta::days(7)),
        };
        let short = [point(0, 0.0), Sample { observed_at: now + TimeDelta::seconds(20), ..point(0, 1.0) }];
        let short_buckets = aggregate(&short, now + TimeDelta::seconds(20), 20, 900);
        assert_eq!(short_buckets[0].elapsed_seconds, 20);
        assert_eq!(short_buckets[0].demand_pro_pp_per_hour, 3600.0);

        let expired = [
            Sample { resets_at: Some(now + TimeDelta::hours(1)), ..point(0, 8.0) },
            Sample { resets_at: None, ..point(1, 8.0) },
            Sample { resets_at: None, ..point(2, 10.0) },
        ];
        let after_reset = aggregate(&expired, now + TimeDelta::hours(2), 3600, 900);
        assert_eq!(after_reset[0].elapsed_seconds, 3600);
        assert_eq!(after_reset[0].demand_pro_pp_per_hour, 40.0);

        let reset_hint_lost = [point(0, 0.5), Sample { resets_at: None, ..point(1, 0.8) }];
        let continued = aggregate(&reset_hint_lost, now + TimeDelta::hours(1), 3600, 900);
        assert_eq!(continued[0].elapsed_seconds, 3600);
        assert!((continued[0].demand_pro_pp_per_hour - 6.0).abs() < 1e-10);

        assert!(aggregate(&short, now + TimeDelta::seconds(20), 21, 900).is_empty());

        let mut rows = [
            point(0, 0.0),
            Sample { observation_state: "stale_last_good".into(), ..point(1, 10.0) },
            point(2, 20.0),
            Sample { stale: true, ..point(3, 30.0) },
            point(4, 40.0),
            Sample { status: "rejected".into(), ..point(5, 100.0) },
            point(6, 60.0),
            point(7, 62.0),
            point(8, 63.0),
            // An explicit measured zero counts; this reset shift means the edge does not.
            Sample { resets_at: Some(now + TimeDelta::days(8)), ..point(9, 64.0) },
            Sample { resets_at: Some(now + TimeDelta::days(8)), ..point(10, 100.0) },
            Sample { stale: true, ..point(11, 100.0) },
            Sample { account_id: "burst".into(), observed_at: now + TimeDelta::minutes(615), ..point(10, 0.0) },
            Sample { account_id: "burst".into(), observed_at: now + TimeDelta::minutes(630), ..point(10, 100.0) },
        ];
        rows.sort_by_key(|s| s.observed_at);
        let buckets = aggregate(&rows, now + TimeDelta::hours(11), 3600, 3601);
        assert_eq!(
            buckets,
            [BucketDemandForecast {
                bucket: "gemini".into(),
                demand_pro_pp_per_hour: 260.0,
                elapsed_seconds: 10800,
                latest_observed_at: Some(now + TimeDelta::hours(10)),
            }]
        );

        let contributor = |id: &str, hour, used| Sample { account_id: id.into(), ..point(hour, used) };
        let rows = [
            contributor("stale", -4, 0.0),
            contributor("stale", -3, 80.0),
            contributor("older-fresh", -3, 0.0),
            contributor("fresh", -1, 0.0),
            contributor("older-fresh", -1, 2.0),
            contributor("future", -1, 0.0),
            contributor("fresh", 0, 1.0),
            contributor("future", 1, 80.0),
        ];
        let buckets = aggregate(&rows, now, 3600, 10800);
        assert_eq!(
            buckets,
            [BucketDemandForecast {
                bucket: "gemini".into(),
                demand_pro_pp_per_hour: 40.0,
                elapsed_seconds: 3600,
                latest_observed_at: Some(now - TimeDelta::hours(1)),
            }]
        );
    }

    #[tokio::test]
    async fn weekly_forecast_snapshot_excludes_nonweekly_and_duplicate_accounts() {
        let Ok(url) = std::env::var("HUB_TEST_DATABASE_URL") else { return };
        let db = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        sqlx::raw_sql(
            "create temporary table model_accounts (
                id text, provider_id text, tier_multiplier double precision, credential_fingerprint text,
                priority int, enabled boolean
            );
            create temporary table model_quota_samples (
                id bigint generated always as identity, provider_id text, account_id text, window_key text, label text,
                kind text, unit text, window_duration_mins int, observation_state text, stale boolean, status text,
                scope_model text, used_percent double precision, remaining_percent double precision,
                observed_at timestamptz, resets_at timestamptz
            );
            create temporary table model_provider_instances (id text, router_id text);
            create temporary table provider_routing_state (provider_id text, router_id text, routed_account_ids text[]);
            insert into model_provider_instances values ('antigravity', 'current-router');
            insert into provider_routing_state values ('antigravity', 'current-router', null);
            insert into model_accounts values
                ('base', 'antigravity', 'NaN', 'base', 0, true),
                ('agam', 'antigravity', 20, 'shared', 10, true),
                ('alias', 'antigravity', 20, 'shared', 0, true),
                ('unrouted-winner', 'antigravity', 200, 'shared', 99, true),
                ('unrouted-only', 'antigravity', 200, null, 0, true),
                ('disabled', 'antigravity', 20, 'shared', 100, false),
                ('other', 'other', 20, null, 0, true);",
        )
        .execute(&db)
        .await
        .unwrap();
        let now = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        sqlx::query(
            "insert into model_quota_samples
                (provider_id, account_id, window_key, label, kind, unit, window_duration_mins, observation_state,
                 stale, status, scope_model, used_percent, observed_at, resets_at)
             select a.provider_id, a.id, s.key, coalesce(s.label, s.key), s.kind, s.unit, s.mins, 'measured', false, 'unknown', s.scope,
                    case when dt = interval '0' then s.delta * case when a.id = 'alias' then 2 else 1 end
                         when dt = interval '-25 hours' then 90 else 0 end,
                    $1::timestamptz + dt, $1 + interval '19 hours'
               from model_accounts a
              cross join (values
                ('seven_day', 'model_scoped', 'percent', 10080, null, 2, 'Gemini'),
                ('gemini-legacy-conflict-weekly', 'model_scoped', 'percent', 10080, null, 90, 'Claude'),
                ('gemini-argon-weekly', 'custom', 'percent', 10080, 'Weekly quota (shared)', 3, null),
                ('gemini-5h', 'session', 'percent', 300, 'Gemini', 90, null),
                ('gemini-monthly', 'monthly', 'percent', 43200, 'Gemini', 90, null),
                ('gemini-seven-day', 'weekly', 'percent', 43200, 'Gemini', 90, null),
                ('gemini-48h', 'custom', 'percent', 2880, 'Gemini', 90, null),
                ('gemini-credits', 'weekly', 'credits', 10080, 'Gemini', 90, null),
                ('gemini-spend', 'spend', 'percent', 10080, 'Gemini', 90, null),
                ('3p-weekly', 'weekly', 'percent', 10080, 'Claude & GPT (shared)', 90, null)
              ) s(key, kind, unit, mins, scope, delta, label)
              cross join (values (interval '-26 hours'), (interval '-25 hours'), (interval '-1 hour'), (interval '0')) times(dt)
              where not (a.id = 'agam' and s.key = 'gemini-argon-weekly')",
        )
        .bind(now)
        .execute(&db)
        .await
        .unwrap();
        let policy: WeeklyForecastRescuePolicy =
            serde_json::from_str(r#"{"enabled":true,"lookback_hours":168,"snapshot_ttl_secs":180}"#).unwrap();
        let forecast = |router| snapshot(&db, now, &policy, Some(router));
        assert!(forecast("old-router").await.unwrap().is_none());
        assert!(forecast("current-router").await.unwrap().unwrap().buckets.is_empty());
        sqlx::query("update provider_routing_state set routed_account_ids = '{base,agam,alias,disabled,other}'")
            .execute(&db)
            .await
            .unwrap();
        let snapshot = forecast("current-router").await.unwrap().unwrap();
        assert_eq!(snapshot.lookback_hours, 24);
        assert_eq!(snapshot.expires_at, now + TimeDelta::minutes(3));
        assert_eq!(
            snapshot.buckets,
            [("gemini", 42.0), ("gemini-argon", 123.0)].map(|(bucket, demand)| BucketDemandForecast {
                bucket: bucket.into(),
                demand_pro_pp_per_hour: demand,
                elapsed_seconds: 3600,
                latest_observed_at: Some(now),
            })
        );
        sqlx::query("update model_provider_instances set router_id = 'new-router'").execute(&db).await.unwrap();
        assert!(forecast("current-router").await.unwrap().is_none(), "stale routing row cannot authorize a forecast after handoff");
    }

    #[tokio::test]
    async fn weekly_forecast_ingest_requires_reported_policy_and_legacy_evidence_preserves_rescue() {
        use crate::mail_calendar_tests::{test_database, test_hub};
        use crate::providers::{decode_pushed_observation_batch, get_routing, ingest_pushed_observations, internal_operator};
        use contracts::providers::{ObservedPolicyField, RouteStrategy, RoutingPolicy};
        use serde_json::json;

        let Some((db, admin, database)) = test_database().await else { return };
        let hub = test_hub(db, Default::default());
        let actor = internal_operator("weekly-forecast-test");
        let t0 = Utc::now() - TimeDelta::seconds(10);
        let decode = |routing_status, revision| {
            decode_pushed_observation_batch(json!({
                "provider_id": "antigravity", "provider_label": "antigravity", "provider_family": "antigravity",
                "source_host": "atlas", "source_user": "can", "source_publisher": "fleetix-agent-proxy",
                "account_inventory_complete": true, "router_id": "fleetix-proxy:weekly-test",
                "collected_at": t0 + TimeDelta::seconds(revision), "accounts": [], "routing_status": routing_status,
            }))
            .unwrap()
        };
        let ingest = |routing_status, revision| ingest_pushed_observations(&hub, &actor, "antigravity", decode(routing_status, revision));
        let routing = |revision, policy: serde_json::Value| {
            json!({
                "provider_id": "antigravity", "router_id": "fleetix-proxy:weekly-test", "revision": revision,
                "provenance_version": 1, "policy_revision": revision, "revision_observed": true,
                "clients": [], "lockouts": [], "recent_logs": [], "policy": policy,
                "rolling_starter": contracts::providers::RollingWindowStarterConfig::default(),
            })
        };
        let mut policy = RoutingPolicy::default();
        assert!(ingest(serde_json::Value::Null, 1).await.unwrap().routing_forecast.is_none());
        assert!(ingest(routing(2, json!(policy)), 2).await.unwrap().routing_forecast.is_none());
        policy.weekly_forecast_rescue.enabled = true;
        policy.strategy = RouteStrategy::RoundRobin;
        assert!(ingest(routing(3, json!(policy)), 3).await.unwrap().routing_forecast.is_none());
        policy.strategy = RouteStrategy::TierAscending;
        policy.weekly_forecast_rescue.min_coverage_secs = 0;
        assert!(ingest(routing(4, json!(policy)), 4).await.unwrap().routing_forecast.is_none());
        policy.weekly_forecast_rescue.min_coverage_secs = 3600;
        assert!(ingest(routing(5, json!(policy)), 5).await.unwrap().routing_forecast.unwrap().buckets.is_empty());
        assert!(get_routing(&hub, &actor, "antigravity").await.unwrap().policy.weekly_forecast_rescue.enabled);
        assert!(ingest(routing(4, json!(policy)), 4).await.unwrap().routing_forecast.is_none());

        let mut partial = routing(6, json!(policy));
        partial["observed_policy_fields"] = json!([ObservedPolicyField::WeeklyForecastRescue]);
        assert!(ingest(partial, 6).await.unwrap().routing_forecast.is_none());
        let mut partial = routing(7, json!(policy));
        partial["observed_policy_fields"] = json!([ObservedPolicyField::Strategy]);
        assert!(ingest(partial, 7).await.unwrap().routing_forecast.is_none());

        let mut anonymous = routing(8, json!(policy));
        anonymous["router_id"] = serde_json::Value::Null;
        let mut batch = decode(anonymous, 8);
        batch.router_id = None;
        assert!(ingest_pushed_observations(&hub, &actor, "antigravity", batch).await.unwrap().routing_forecast.is_none());

        policy.strategy = RouteStrategy::FillFirst;
        let mut legacy = json!(policy);
        legacy.as_object_mut().unwrap().remove("weekly_forecast_rescue");
        let legacy_fields = ObservedPolicyField::ALL.into_iter().filter(|f| *f != ObservedPolicyField::WeeklyForecastRescue).collect();
        let legacy_routing = routing(9, legacy);
        let probe = decode(legacy_routing.clone(), 9);
        assert_eq!(probe.routing_status.unwrap().observed_policy_fields, Some(legacy_fields));
        assert!(ingest(legacy_routing, 9).await.unwrap().routing_forecast.is_none());
        let view = get_routing(&hub, &actor, "antigravity").await.unwrap();
        assert_eq!(view.policy.strategy, RouteStrategy::FillFirst);
        assert!(view.policy.weekly_forecast_rescue.enabled);

        hub.db.close().await;
        sqlx::query(&format!("drop database {database} with (force)")).execute(&admin).await.unwrap();
    }
}
