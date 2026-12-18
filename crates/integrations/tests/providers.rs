use chrono::{DateTime, TimeDelta, Utc};
use contracts::providers::*;
use domain::ports::{ModelProvider, PortError, ProviderDispatch, ProviderIntent, ProviderReconciliation};
use hub_integrations::providers::{
    SpillwayProxyProvider,
    antigravity::{parse_antigravity_models_fallback, parse_antigravity_summary, parse_antigravity_summary_detail},
    claude::{parse_claude_oauth_usage, parse_meridian_quota_all},
    fixture::{FullFixtureModelProvider, ReadOnlyFixtureModelProvider},
    http_client,
    opencode::{parse_chatgpt_wham_usage, parse_opencode_go_usage},
    push::PushModelProvider,
};
use serde_json::{Value, json};
use uuid::Uuid;

fn now() -> DateTime<Utc> {
    "2026-11-21T12:00:00Z".parse().unwrap()
}

#[test]
fn claude_windows_keep_nulls_and_converts_minor_units() {
    let windows = parse_claude_oauth_usage(
        &json!({
            "five_hour": {"utilization": 0},
            "seven_day": {"utilization": null, "resets_at": "2026-11-24T00:00:00Z"},
            "seven_day_opus": null,
            "seven_day_sonnet": {"utilization": 60},
            "seven_day_haiku": {"utilization": 100},
            "seven_day_oauth_apps": {"utilization": 12},
            "seven_day_cowork": {"utilization": 18},
        "model_scoped": [{"model_id": "custom-one", "display_name": "Custom One", "utilization": 66}],
            "limits": [{"kind": "weekly_scoped", "percent": 42, "scope": {"model": {"id": "opus-4", "display_name": "Claude Opus 4"}}}],
            "extra_usage": {"is_enabled": true, "used_credits": 570, "monthly_limit": 1000, "utilization": null},
        "spend": {"enabled": true, "used": {"amount_minor": 850, "currency": "EUR", "exponent": 2},
                  "limit": {"amount_minor": 20000, "currency": "EUR", "exponent": 3}}
        }),
        now(),
    );
    let get = |key| windows.iter().find(|w| w.window_key == key).unwrap();
    assert_eq!(get("five_hour").used_percent, Some(0.0));
    assert_eq!(get("seven_day").observation_state, QuotaObservationState::Unavailable);
    assert_eq!(get("seven_day").used_percent, None);
    assert_eq!(get("seven_day_opus").used_percent, None);
    assert_eq!(get("seven_day_sonnet").scope_model.as_deref(), Some("sonnet"));
    assert_eq!(get("seven_day_haiku").scope_model.as_deref(), Some("haiku"));
    assert_eq!(get("seven_day_haiku").kind, QuotaWindowKind::ModelScoped);
    assert_eq!(get("extra_usage").used_amount, Some(5.7));
    assert_eq!(get("extra_usage").used_percent, None);
    assert_eq!(get("spend").used_amount, Some(8.5));
    assert_eq!(get("spend").limit_amount, Some(20.0));
    assert_eq!(get("spend").used_percent, Some(42.5));
    assert_eq!(get("seven_day_custom_one").window_duration_mins, Some(10080));
    assert!(windows.iter().any(|w| w.scope_model.as_deref() == Some("custom-one")));
    assert!(windows.iter().any(|w| w.scope_model.as_deref() == Some("opus-4")));
}

#[test]
fn meridian_preserves_last_good_and_distinguishes_unsupported_and_failed() {
    let accounts = parse_meridian_quota_all(
        &json!({
            "activeProfile": "max",
            "profiles": [
                {"id": "max", "stale": true, "fetchedAt": 1700000000000_i64,
                 "failure": {"reason": "rate_limited", "consecutiveFailures": 3},
                 "windows": [{"type": "five_hour", "utilization": 0.67, "resetsAt": 1700000010000_i64}]},
                {"id": "key", "type": "vertex", "error": "not_oauth", "fetchedAt": null},
                {"id": "missing", "error": "no_token", "windows": []},
                {"id": "unseen", "fetchedAt": null}
            ]
        }),
        "custom-claude",
        now(),
    );
    let [max, key, missing, unseen] = &accounts[..] else { panic!("expected four profiles") };
    assert!(max.is_active);
    assert_eq!(max.windows[0].used_percent, Some(67.0));
    assert_eq!(max.windows[0].observation_state, QuotaObservationState::StaleLastGood);
    assert_eq!(max.last_observed_at, DateTime::from_timestamp_millis(1700000000000));
    assert!(max.status_message.as_deref().unwrap().contains("rate_limited"));
    assert_eq!(key.windows[0].observation_state, QuotaObservationState::Unsupported);
    assert_eq!(missing.windows[0].observation_state, QuotaObservationState::ProbeFailed);
    assert_eq!(unseen.windows[0].observation_state, QuotaObservationState::NeverObserved);
}

#[test]
fn meridian_rate_limit_is_a_quota_error_even_without_a_successful_probe() {
    let accounts = parse_meridian_quota_all(
        &json!({
            "profiles": [
                {"id":"first", "fetchedAt":null, "error":"rate_limited", "failure":{"consecutiveFailures":2}},
                {"id":"cached", "fetchedAt":null, "failure":{"reason":"rate_limited"},
                 "lastGood":{"fetchedAt":1700000000000_i64,"windows":[{"type":"five_hour","utilization":0.4}]}}
            ]
        }),
        "claude",
        now(),
    );
    let [first, cached] = &accounts[..] else { panic!("expected two profiles") };
    assert_eq!(first.enrollment_state, EnrollmentState::Unobserved);
    assert_ne!(first.status, AccountStatus::Error);
    assert_eq!(first.last_observed_at, None);
    assert_eq!(first.windows[0].observation_state, QuotaObservationState::ProbeFailed);
    let error = first.last_error.as_ref().unwrap();
    assert_eq!(
        (error.kind, error.source, error.http_status),
        (AccountErrorKind::QuotaExhausted, AccountErrorSource::QuotaProbe, Some(429))
    );
    assert_eq!(error.consecutive_count, 2);
    assert!(!error.blocks_routing(now()));
    assert_eq!(cached.enrollment_state, EnrollmentState::Verified);
    assert_eq!(cached.last_observed_at, DateTime::from_timestamp_millis(1700000000000));
    assert_eq!(cached.windows[0].observation_state, QuotaObservationState::StaleLastGood);
    assert_eq!(cached.windows[0].used_percent, Some(40.0));
}

#[test]
fn antigravity_merges_summary_and_filters_only_untouched_resets() {
    let reset = now() + TimeDelta::hours(5) + TimeDelta::seconds(60);
    let windows = parse_antigravity_summary(
        &json!({
            "groups": [{"displayName": "Argon preview", "buckets": [
                {"bucketId": "gemini-argon-5h", "window": "5h", "remainingFraction": 1, "resetTime": reset},
                {"bucketId": "gemini-5h", "window": "5h", "remainingFraction": 1, "description": "active", "resetTime": reset},
                {"bucketId": "hide", "disabled": true, "remainingFraction": 0}
            ]}],
            "buckets": [{"bucketId": "3p-weekly", "window": "weekly", "remainingFraction": null}]
        }),
        now(),
    );
    let get = |key| windows.iter().find(|w| w.window_key == key).unwrap();
    assert_eq!(windows.len(), 3);
    assert_eq!(get("gemini-argon-5h").scope_model.as_deref(), Some("Argon preview"));
    assert_eq!(get("gemini-argon-5h").used_percent, Some(0.0));
    assert_eq!(get("gemini-argon-5h").resets_at, None);
    assert_eq!(get("gemini-5h").resets_at, Some(reset));
    assert_eq!(get("3p-weekly").scope_model.as_deref(), Some("Claude & GPT (shared)"));
    assert_eq!(get("3p-weekly").used_percent, None);
}

#[test]
fn antigravity_summary_detail_reports_disabled_buckets_and_reset_only_windows() {
    let at = now();
    let reset = at + TimeDelta::days(4);
    let raw = json!({
        "groups": [{"buckets": [
            {"bucketId":"gemini-5h","window":"5h","disabled":true},
            {"bucketId":"3p-5h","window":"5h","disabled":false,"remainingFraction":0.5}
        ]}],
        "buckets": [
            {"bucketId":"gemini-5h","window":"5h","remainingFraction":0},
            {"bucketId":"gemini-weekly","window":"weekly","resetTime":reset},
            {"bucketId":"gemini-argon-5h","window":"5h","disabled":true}
        ]
    });
    let (windows, disabled) = parse_antigravity_summary_detail(&raw, at);
    assert_eq!(disabled, ["gemini-5h".into(), "gemini-argon-5h".into()].into());
    assert_eq!(
        windows.iter().map(|w| (w.window_key.as_str(), w.used_percent, w.resets_at)).collect::<Vec<_>>(),
        [("3p-5h", Some(50.0), None), ("gemini-weekly", None, Some(reset))]
    );
}

#[test]
fn antigravity_model_fallback_keeps_worst_family_reading_without_guessing_duration() {
    let windows = parse_antigravity_models_fallback(
        &json!({"models": {
            "gpt-a": {"quotaInfo": {"remainingFraction": 0.5}},
            "claude-b": {"quotaInfo": {"remainingFraction": 0.25}, "weeklyQuotaInfo": {"remainingFraction": 0.75}},
            "gpt-c": {"quotaInfo": {"remainingFraction": null}},
            "unknown": {"quotaInfo": {"remainingFraction": 0}}
        }}),
        now(),
    );
    assert_eq!(windows.len(), 2);
    assert_eq!(windows[0].window_key, "3p-quota");
    assert_eq!(windows[1].window_key, "3p-weekly");
    assert!(windows.iter().all(|w| w.scope_model.as_deref() == Some("Claude & GPT (shared)")));
    assert_eq!(windows[0].used_percent, Some(75.0));
    assert_eq!(windows[0].window_duration_mins, None);
    assert_eq!(windows[0].cadence, ResetCadence::Unknown);
    assert_eq!(windows[1].kind, QuotaWindowKind::Weekly);
}

#[test]
fn antigravity_model_fallback_requires_corroboration_for_omitted_zero() {
    let future = now() + TimeDelta::hours(2);
    let mut raw = json!({"models": {
        "gemini-4-neon-high": {"quotaInfo": {"resetTime": future}},
        "gemini-4-neon-low": {"quotaInfo": {"resetTime": future, "remainingFraction": 0.25}},
        "gemini-4-argon-high": {"quotaInfo": {"remainingFraction": 0.995}, "weeklyQuotaInfo": {"resetTime": future}},
        "gemini-4-argon-low": {"quotaInfo": {"resetTime": future, "remainingFraction": null}},
        "gpt-old": {"quotaInfo": {"resetTime": now()}}
    }});
    let windows = parse_antigravity_models_fallback(&raw, now());
    let get = |key| windows.iter().find(|w| w.window_key == key).unwrap();
    let neon = get("gemini-quota");
    assert_eq!(neon.used_percent, Some(100.0));
    assert_eq!(neon.status, QuotaStatus::Rejected);
    assert_eq!(neon.observation_state, QuotaObservationState::Measured);
    assert_eq!(neon.resets_at, Some(future));
    let argon = get("gemini-argon-quota");
    assert_eq!(argon.scope_model.as_deref(), Some("Gemini 4 Argon"));
    assert!((argon.remaining_percent.unwrap() - 99.5).abs() < 1e-9);
    assert_eq!(get("gemini-argon-weekly").status, QuotaStatus::Rejected);
    assert_eq!(get("3p-quota").used_percent, None);

    raw["models"]["gemini-4-neon-low"]["quotaInfo"]["remainingFraction"] = Value::Null;
    raw["models"]["gemini-4-argon-high"]["quotaInfo"]["remainingFraction"] = Value::Null;
    assert!(parse_antigravity_models_fallback(&raw, now()).iter().all(|w| w.used_percent.is_none()));
}

#[test]
fn antigravity_fallback_classifies_explicit_durations() {
    for (minutes, kind) in
        [(300, QuotaWindowKind::Session), (1440, QuotaWindowKind::Daily), (10080, QuotaWindowKind::Weekly), (1234, QuotaWindowKind::Custom)]
    {
        let windows = parse_antigravity_models_fallback(
            &json!({"models":{"gemini-4":{"quotaInfo":{"remainingFraction":0.5,"windowDurationMins":minutes}}}}),
            now(),
        );
        assert_eq!(windows[0].window_duration_mins, Some(minutes));
        assert_eq!(windows[0].kind, kind);
    }
}

#[test]
fn wham_separates_credits_from_reset_grants() {
    let (plan, windows, grant) = parse_chatgpt_wham_usage(
        &json!({
            "plan_type": "pro",
            "rate_limit": {
                "primary_window": {"used_percent": null, "limit_window_seconds": 18000, "reset_at": 1700000000},
                "secondary_window": {"used_percent": 0.75, "limit_window_seconds": 604800}
            },
            "credits": {"balance": 750, "unlimited": false},
            "reset_credits": {"available": 2, "grants": [
                {"id": "next", "available": 1, "applicable": 1, "clears": ["primary_window"], "gives_back_weekly": true}
            ]}
        }),
        now(),
    );
    assert_eq!(plan.as_deref(), Some("pro"));
    assert_eq!(windows[0].used_percent, None);
    assert_eq!(windows[0].resets_at, DateTime::from_timestamp(1700000000, 0));
    assert_eq!(windows[1].used_percent, Some(75.0));
    assert_eq!(windows[2].unit, QuotaUnit::Credits);
    assert_eq!(windows[2].used_amount, None);
    assert_eq!(windows[2].label, "Credits · 7.50 remaining");
    let grant = grant.unwrap();
    assert_eq!(grant.grant_id, "next");
    assert!(grant.applicable && grant.weekly_credit_back);
    assert_eq!(grant.cleared_windows, ["primary_window"]);
    assert!(parse_chatgpt_wham_usage(&json!({"credits": {"unlimited": true}}), now()).2.is_none());
}

#[test]
fn wham_only_preserves_the_last_percent_for_an_explicitly_open_plan() {
    for (allowed, reached, used, left, status) in [
        (Some(true), Some(false), 100.0, 1.0, QuotaStatus::Warning),
        (Some(true), Some(false), 99.0, 1.0, QuotaStatus::Unknown),
        (Some(true), Some(false), 99.75, 0.25, QuotaStatus::Unknown),
        (Some(true), Some(true), 100.0, 0.0, QuotaStatus::Rejected),
        (Some(false), Some(false), 100.0, 0.0, QuotaStatus::Rejected),
        (Some(true), None, 100.0, 0.0, QuotaStatus::Unknown),
        (None, Some(false), 100.0, 0.0, QuotaStatus::Unknown),
    ] {
        let (_, windows, _) = parse_chatgpt_wham_usage(
            &json!({"rate_limit": {
                "allowed": allowed, "limit_reached": reached,
                "primary_window": {"used_percent": used, "limit_window_seconds": 604800}
            }, "credits": {"balance": "0.00"}}),
            now(),
        );
        let weekly = &windows[0];
        assert_eq!(weekly.kind, QuotaWindowKind::Weekly);
        assert_eq!((weekly.used_percent, weekly.remaining_percent, weekly.status), (Some(100.0 - left), Some(left), status));
    }
}

#[test]
fn wham_rejection_preserves_fractional_precision_and_missing_readings() {
    for flag in [json!({"allowed": false}), json!({"limit_reached": true})] {
        for (used, expected) in [(json!(1.0), Some(100.0)), (Value::Null, None)] {
            let mut raw = flag.clone();
            raw["primary_window"] = json!({"used_percent": used});
            raw["secondary_window"] = json!({"used_percent": 0.999});
            let (_, windows, _) = parse_chatgpt_wham_usage(&json!({"rate_limit": raw}), now());
            assert_eq!(windows[0].used_percent, expected);
            assert_eq!(windows[0].status, QuotaStatus::Rejected);
            assert_eq!(windows[0].observation_state, QuotaObservationState::Measured);
            assert!(windows[1].used_percent.unwrap() < 100.0);
            assert_ne!(windows[1].status, QuotaStatus::Rejected);
        }
    }
    let (_, windows, _) = parse_chatgpt_wham_usage(&json!({"rate_limit":{"primary_window":{"used_percent":1.0}}}), now());
    assert_eq!(windows[0].used_percent, Some(1.0));
}

#[test]
fn wham_scales_the_entire_response_and_enforces_denials_with_expired_windows() {
    let (_, windows, _) = parse_chatgpt_wham_usage(
        &json!({"rate_limit":{"primary_window":{"used_percent":1},"secondary_window":{"used_percent":35}}}),
        now(),
    );
    assert_eq!(windows.iter().map(|w| w.used_percent).collect::<Vec<_>>(), [Some(1.0), Some(35.0)]);

    for flag in [json!({"allowed":false}), json!({"limit_reached":true})] {
        for reset in [now(), now() + TimeDelta::hours(1)] {
            let mut raw = flag.clone();
            raw["primary_window"] = json!({"used_percent":100,"reset_at":now() - TimeDelta::seconds(1)});
            raw["secondary_window"] = json!({"used_percent":35,"reset_at":reset});
            let (_, windows, _) = parse_chatgpt_wham_usage(&json!({"rate_limit":raw}), now());
            assert!(windows.iter().any(|w| w.status == QuotaStatus::Rejected && w.resets_at.is_none_or(|t| t > now())));
            if reset > now() {
                assert!(windows.iter().any(|w| w.status == QuotaStatus::Rejected && w.resets_at == Some(reset)));
            }
        }
    }
}

#[test]
fn opencode_go_keeps_available_and_unavailable_usage_separate() {
    let windows = parse_opencode_go_usage(
        &json!({"usage": {
            "rolling": {"percent": 0, "resetsAt": "2026-11-21T17:00:00Z"},
            "weekly": {"percent": null, "resetsAt": "invalid"},
            "monthly": null
        }}),
        now(),
    );
    assert_eq!(windows.len(), 3);
    assert_eq!(windows[0].used_percent, Some(0.0));
    assert_eq!(windows[0].window_duration_mins, Some(300));
    assert_eq!(windows[1].used_percent, None);
    assert_eq!(windows[1].resets_at, None);
    assert_eq!(windows[2].observation_state, QuotaObservationState::Unavailable);
}

fn intent(provider_id: &str) -> ProviderIntent {
    ProviderIntent {
        operation_id: Uuid::new_v4(),
        provider_id: provider_id.into(),
        actor: "test".into(),
        idempotency_key: Uuid::new_v4().to_string(),
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: None,
        expected_revision: None,
        require_rescue_confirmation: false,
    }
}

#[tokio::test]
async fn readonly_and_push_advertise_only_real_capabilities() {
    let readonly = ReadOnlyFixtureModelProvider::new("acme-readonly", "Acme", "acme");
    assert_eq!(readonly.descriptor().id, "acme-readonly");
    assert!(readonly.facets().capabilities().is_empty());
    assert!(readonly.facets().quota.is_none() && readonly.facets().accounts.is_none());
    let batch = readonly.collect().await.unwrap().unwrap();
    assert_eq!(batch.accounts.len(), 1);
    assert_eq!(
        batch.accounts[0].windows.iter().map(|w| w.observation_state).collect::<Vec<_>>(),
        [QuotaObservationState::Measured, QuotaObservationState::NeverObserved, QuotaObservationState::Unavailable]
    );

    let push = PushModelProvider::new(
        "session",
        "Session",
        "custom",
        [ProviderCapability::RefreshQuota].into(),
        [EvidenceKind::QuotaWindows].into(),
    );
    assert!(push.collect().await.unwrap().is_none());
    assert_eq!(push.facets().capabilities(), [ProviderCapability::RefreshQuota].into());
    assert!(push.facets().accounts.is_none());
    let quota = push.facets().quota.unwrap();
    assert!(matches!(
        quota.submit(&intent("session"), &QuotaCommand::RefreshGrants { account_id: None }).await,
        Err(PortError::Unsupported(_))
    ));
    assert_eq!(
        quota.submit(&intent("session"), &QuotaCommand::RefreshQuota { account_id: None }).await.unwrap(),
        ProviderDispatch::Accepted { receipt: Some(json!({"queued_for_collector": true})) }
    );
}

#[tokio::test]
async fn full_fixture_applies_mutations_and_reconciles_without_spending_again() {
    let fixture = FullFixtureModelProvider::new("demo", "Demo", "custom");
    let batch = fixture.collect().await.unwrap().unwrap();
    let initial = &batch.accounts[0];
    let account_id = initial.id.clone();
    let grant_id = initial.reset_grant.as_ref().unwrap().grant_id.clone();
    let ops = fixture.facets();
    let accounts = ops.accounts.unwrap();
    for cmd in [
        AccountCommand::SetPriority { account_id: account_id.clone(), priority: -3 },
        AccountCommand::SetWeight { account_id: account_id.clone(), weight: 4 },
        AccountCommand::SetNote { account_id: account_id.clone(), note: Some("Focused account".into()) },
        AccountCommand::SetEnabled { account_id: account_id.clone(), enabled: false },
    ] {
        accounts.submit(&intent("demo"), &cmd).await.unwrap();
    }
    let op = intent("demo");
    let command = QuotaCommand::ClaimResetGrant { account_id, grant_id };
    let quota = ops.quota.unwrap();
    let receipt = quota.submit(&op, &command).await.unwrap();
    assert_eq!(quota.submit(&op, &command).await.unwrap(), receipt);
    assert!(matches!(quota.reconcile(&op).await.unwrap(), ProviderReconciliation::Applied { .. }));
    let batch = fixture.collect().await.unwrap().unwrap();
    let account = &batch.accounts[0];
    assert_eq!((account.enabled, account.priority, account.weight), (false, -3, 4));
    assert_eq!(account.note.as_deref(), Some("Focused account"));
    assert_eq!(account.reset_grant.as_ref().unwrap().available_count, initial.reset_grant.as_ref().unwrap().available_count - 1);
    let activity = fixture.seed_activity();
    assert!(activity.exchanges.iter().any(|e| e.attempts.iter().any(|a| a.moved_from_account_id.is_some())));
    assert!(activity.exchanges.iter().any(|e| e.parent_session_id.is_some() && e.thinking_tokens > 0));
}

#[tokio::test]
async fn fixture_routes_discovers_and_records_sanitized_probes() {
    let fixture = FullFixtureModelProvider::new("demo", "Demo", "claude");
    let early = fixture.collect().await.unwrap().unwrap();
    let id = early.accounts[1].id.clone();
    let model_id = early.models[0].id.clone();
    let facets = fixture.facets();
    let op = || intent("demo");
    facets
        .accounts
        .unwrap()
        .submit(&op(), &AccountCommand::SelectLocalAccount { account_id: id.clone(), host: Some("demo-host".into()), unix_user: None })
        .await
        .unwrap();
    let routing = facets.routing.unwrap();
    routing
        .submit(
            &op(),
            &RoutingCommand::SetRoutePolicy {
                policy: RoutingPolicy { strategy: RouteStrategy::WeightedRoundRobin, ..RoutingPolicy::default() },
            },
        )
        .await
        .unwrap();
    routing.submit(&op(), &RoutingCommand::SetPoolOverride { account_id: Some(id.clone()), lane: None }).await.unwrap();
    routing.submit(&op(), &RoutingCommand::ControlProxy { action: ProxyAction::Stop }).await.unwrap();
    let group_id = "demo:new".to_string();
    let groups = facets.key_groups.unwrap();
    groups
        .submit(
            &op(),
            &KeyGroupCommand::UpsertGroup {
                group_id: Some(group_id.clone()),
                family: "claude".into(),
                name: "Additional group".into(),
                base_url: None,
                enabled: false,
                request_identity: RequestIdentityMode::Api,
                configured_models: vec!["extra-model".into()],
                aliases: Vec::new(),
            },
        )
        .await
        .unwrap();
    const SECRET: &str = "secret-test-token";
    let key_receipt = groups
        .submit(&op(), &KeyGroupCommand::AddKey { group_id: group_id.clone(), label: "Extra key".into(), key_ref: SECRET.into() })
        .await
        .unwrap();
    assert!(!serde_json::to_string(&key_receipt).unwrap().contains(SECRET));
    facets.models.unwrap().submit(&op(), &ModelCommand::DiscoverModels { group_id: Some(group_id.clone()) }).await.unwrap();
    let probes = facets.probes.unwrap();
    for (probe, field) in [
        (ProbeCommand::RunCanary { model_id: model_id.clone(), effort: None, account_id: Some(id.clone()) }, "prompts_passed"),
        (
            ProbeCommand::RunThinkingTest {
                model_id,
                effort: "high".into(),
                compare_model_id: None,
                compare_effort: Some("low".into()),
                sample_count: 3,
            },
            "mean_thinking_tokens",
        ),
        (
            ProbeCommand::ReplayTextEval {
                case_id: Uuid::new_v4(),
                account_id: Some(id.clone()),
                model_override: None,
                effort_override: None,
            },
            "outcome",
        ),
    ] {
        let op = op();
        let ProviderDispatch::Completed { receipt } = probes.submit(&op, &probe).await.unwrap() else { panic!("expected completed probe") };
        assert_eq!(receipt["fixture"], true);
        assert!(!receipt[field].is_null());
        assert_eq!(probes.reconcile(&op).await.unwrap(), ProviderReconciliation::Applied { receipt });
    }
    let later = fixture.collect().await.unwrap().unwrap();
    assert!(later.accounts[1].is_active && later.accounts[1].is_preferred);
    assert_eq!(later.accounts[1].host.as_deref(), Some("demo-host"));
    assert_eq!(later.accounts[1].success_count, early.accounts[1].success_count + 2);
    let view = later.routing_status.unwrap();
    assert_eq!(view.revision, 3);
    assert_eq!(view.policy.strategy, RouteStrategy::WeightedRoundRobin);
    assert_eq!(view.policy.preferred_account_id, Some(id));
    assert!(!view.runtime.unwrap().running);
    let group = later.key_groups.iter().find(|g| g.id == group_id).unwrap();
    assert!(!group.enabled);
    assert!(group.discovered_models.iter().any(|model| model.id == "extra-model"));
    assert!(!serde_json::to_string(group).unwrap().contains(SECRET));
    assert!(view.recent_logs.iter().any(|entry| entry.message == "Fixture thinking test completed"));
}

async fn serve(responses: impl Fn(&str, Value) -> (u16, String, Value) + Send + Sync + 'static) -> (String, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut first = String::new();
            stream.read_line(&mut first).await.unwrap();
            let mut headers = String::new();
            let content_length = loop {
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                if line == "\r\n" || line.is_empty() {
                    break headers
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or_default();
                }
                headers.push_str(&line);
            };
            let mut body = vec![0; content_length];
            stream.read_exact(&mut body).await.unwrap();
            let body = if body.is_empty() { Value::Null } else { serde_json::from_slice(&body).unwrap() };
            let (status, extra, reply) = responses(&format!("{first}{headers}"), body);
            let reply = reply.to_string();
            let response = format!(
                "HTTP/1.1 {status} Fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n{reply}",
                reply.len()
            );
            stream.get_mut().write_all(response.as_bytes()).await.unwrap();
            stream.get_mut().shutdown().await.unwrap();
        }
    });
    (base, task)
}

#[tokio::test]
async fn proxy_inventory_only_preserves_tier_multipliers() {
    let path = std::env::temp_dir().join(format!("hub-provider-test-{}", Uuid::new_v4()));
    tokio::fs::write(&path, "fake-management-token-for-loopback").await.unwrap();
    let (base, task) = serve(|request, _| match request.lines().next().unwrap() {
        "GET /v0/management/auth-files HTTP/1.1" | "GET /v8/management/credentials HTTP/1.1" => (
            200,
            String::new(),
            json!({
                "files": [
                    {"id": "nested.json", "provider": "claude", "plan": {"multiplier": 20.0}},
                    {"id": "flat.json", "provider": "claude", "plan": {"name": null}, "tier_multiplier": 5.0}
                ]
            }),
        ),
        "GET /v8/management/config/routing/strategy HTTP/1.1" => (200, String::new(), json!("tier_ascending")),
        _ => (404, String::new(), Value::Null),
    })
    .await;
    let mut batches = Vec::new();
    for version in ["v0", "v8"] {
        let provider =
            SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &format!("{base}/{version}/management"), &path)
                .unwrap();
        batches.push(provider.collect().await);
    }
    task.abort();
    tokio::fs::remove_file(path).await.unwrap();
    for batch in batches {
        let batch = batch.unwrap().unwrap();
        assert_eq!(batch.routing_status.as_ref().unwrap().policy.strategy, RouteStrategy::TierAscending);
        assert_eq!(batch.accounts.len(), 2);
        for (id, multiplier) in [("my-proxy:nested.json", 20.0), ("my-proxy:flat.json", 5.0)] {
            let account = batch.accounts.iter().find(|account| account.id == id).unwrap();
            assert_eq!(account.plan, None);
            assert_eq!(account.tier_multiplier, Some(multiplier));
        }
    }
}

#[tokio::test]
async fn spillway_v8_codex_account_only_override_accepts_its_inferred_lane() {
    let path = std::env::temp_dir().join(format!("hub-provider-test-{}", Uuid::new_v4()));
    tokio::fs::write(&path, "fake-management-token-for-loopback").await.unwrap();
    let (base, task) = serve(|request, payload| {
        let body = match request.lines().next().unwrap() {
            "GET /v8/management/usage/windows HTTP/1.1" => {
                json!({"credentials":[{"id":"codex.json","provider":"codex","auth_index":"codex-index"}]})
            }
            "PUT /v8/management/routing/preferred-auth HTTP/1.1" => {
                assert_eq!(payload, json!({"provider":"codex","auth_index":"codex-index"}));
                json!({"preferred":{"codex":"codex-index"}})
            }
            _ => return (404, String::new(), Value::Null),
        };
        (200, String::new(), body)
    })
    .await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "codex", "router-1", &base, &path).unwrap();
    let routing = provider.facets().routing.unwrap();
    for lane in [None, Some("codex".into())] {
        routing
            .submit(&intent("my-proxy"), &RoutingCommand::SetPoolOverride { account_id: Some("my-proxy:codex.json".into()), lane })
            .await
            .unwrap();
    }
    task.abort();
    tokio::fs::remove_file(path).await.unwrap();
}

#[tokio::test]
async fn proxy_uses_first_recognized_route_strategy() {
    let path = std::env::temp_dir().join(format!("hub-provider-test-{}", Uuid::new_v4()));
    tokio::fs::write(&path, "fake-management-token-for-loopback").await.unwrap();
    for (strategy, expected) in [
        (None, RouteStrategy::CapacityBalanced),
        (Some("unknown-future-strategy"), RouteStrategy::CapacityBalanced),
        (Some("weighted_round_robin"), RouteStrategy::WeightedRoundRobin),
    ] {
        let (base, task) = serve(move |request, _| match request.lines().next().unwrap() {
            "GET /v8/management/credentials HTTP/1.1" => (200, String::new(), json!({"files": []})),
            "GET /v8/management/usage/windows HTTP/1.1" => (200, String::new(), json!({"credentials": []})),
            "GET /v8/management/config/routing/strategy HTTP/1.1" if strategy.is_some() => (200, String::new(), json!(strategy)),
            "GET /v8/management/config HTTP/1.1" => (200, String::new(), json!({"routing": {"strategy": "capacity-balanced"}})),
            _ => (404, String::new(), Value::Null),
        })
        .await;
        let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &path).unwrap();
        let batch = provider.collect().await;
        task.abort();
        assert_eq!(batch.unwrap().unwrap().routing_status.unwrap().policy.strategy, expected, "{strategy:?}");
    }
    tokio::fs::remove_file(path).await.unwrap();
}

#[tokio::test]
async fn sol_s7_transient_v8_config_reads_do_not_publish_legacy_defaults() {
    let path = std::env::temp_dir().join(format!("hub-provider-test-{}", Uuid::new_v4()));
    tokio::fs::write(&path, "fake-management-token-for-loopback").await.unwrap();
    for failed in ["/config", "/routing/policy", "/usage/rolling-starter"] {
        let (base, task) = serve(move |request, _| {
            let route = request.lines().next().unwrap().strip_prefix("GET /v8/management").unwrap().strip_suffix(" HTTP/1.1").unwrap();
            if route == failed {
                return (503, String::new(), Value::Null);
            }
            let body = match route {
                "/credentials" => json!({"files":[]}),
                "/usage/windows" => json!({"credentials":[]}),
                "/config" => json!({"routing":{"strategy":"capacity-balanced"}}),
                "/routing/policy" => json!({"failover_cooldown_secs":42}),
                "/usage/rolling-starter" => json!({"config":{"enabled":true}}),
                _ => return (404, String::new(), Value::Null),
            };
            (200, String::new(), body)
        })
        .await;
        let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &path).unwrap();
        let result = provider.collect().await;
        task.abort();
        assert!(matches!(result, Err(PortError::Rejected { status: 503, .. })), "{failed}");
    }
    tokio::fs::remove_file(path).await.unwrap();
}

#[tokio::test]
async fn proxy_collects_typed_observations_and_dispatches_against_auth_index() {
    const MANAGEMENT_TOKEN: &str = "fake-management-token-for-loopback";
    const API_KEY: &str = "fake-private-upstream-api-key-1234";
    let path = std::env::temp_dir().join(format!("hub-provider-test-{}", Uuid::new_v4()));
    tokio::fs::write(&path, MANAGEMENT_TOKEN).await.unwrap();
    let routing = std::sync::Mutex::new((1, "capacity_balanced"));
    let (base, task) = serve(move |request, payload| {
        assert!(request.contains(&format!("authorization: Bearer {MANAGEMENT_TOKEN}")));
        let first = request.lines().next().unwrap();
        let route = first.strip_suffix(" HTTP/1.1").unwrap();
        let body = match route {
            "GET /v8/management/credentials" => json!({"files": [
                {"id": "a.json", "name": "name with space.json", "provider": "claude"},
                {"id": "b.json", "name": "b.json", "provider": "codex"}
            ]}),
            "GET /v8/management/usage/windows" => json!({"credentials": [
                {"id": "a.json", "auth_index": "proxy-index", "provider": "claude", "label": "Work", "preferred": true,
                 "plan": {"multiplier": 20.0},
                 "rolling_starter": {"enabled": true, "scopes": {"default": {
                     "enabled":true, "touch_in_flight":false, "last_started_at":"2026-11-21T11:00:00Z",
                     "resets_at":"2026-11-21T16:00:00Z"
                 }}},
                 "observed_at": "2026-11-21T12:00:00Z", "windows": [
                    {"key": "five_hour", "used_percent": 0, "duration_seconds": 18000, "reset_cadence": "on_use"},
                    {"key": "weekly", "used_percent": null, "duration_seconds": 604800}
                 ],
                 "reset_credits": {"available": 1, "grants": [{"id": "grant-one", "available": 1, "applicable": 1, "clears": ["five_hour"]}]}},
                {"id": "c.json", "auth_index": "persisted-index", "provider": "claude", "preferred": false, "tier_multiplier": 5.0},
            ]}),
            "GET /v8/management/config/routing/strategy" => {
                let (revision, strategy) = *routing.lock().unwrap();
                let body = if revision == 1 { json!(strategy) } else { Value::Null };
                return (200, "X-CPA-Version: v8.2.3\r\n".into(), body);
            }
            "GET /v8/management/routing/policy" => {
                let (_, strategy) = *routing.lock().unwrap();
                json!({"strategy":strategy, "failover_cooldown_secs":42, "switch_on_server_error":false,
                       "near_reset_wait_secs":3, "first_byte_timeout_secs":8, "preferred_account_id":"persisted-index"})
            }
            "GET /v8/management/usage/rolling-starter" => json!({"config": RollingWindowStarterConfig {
                enabled: true,
                mode: RollingTouchMode::LiveOnly,
                ..RollingWindowStarterConfig::default()
            }}),
            "PUT /v8/management/usage/rolling-starter" => {
                assert_eq!(payload["enabled"], true);
                assert_eq!(payload["mode"], "synthetic");
                json!({"config":payload})
            }
            "POST /v8/management/usage/start-window" => {
                assert_eq!(payload, json!({"auth_index":"proxy-index", "model":null, "scope":"default"}));
                json!({"scope":"default"})
            }
            "GET /v8/management/config" => {
                let (revision, strategy) = *routing.lock().unwrap();
                return (200, format!("ETag: \"revision-{revision}\"\r\n"), json!({
                    "routing": {"strategy": strategy, "session-affinity": false, "prefer-auth-kind": "api-key"},
                    "api-keys": {"claude": [{"name": "Work keys", "keys": [{"api-key": API_KEY}], "models": [{"name": "claude-sonnet", "alias": "sonnet"}]}]}
                }));
            }
            "GET /v8/management/observability/logs?limit=100" => json!({"lines": [format!("[2026-11-21 12:00:00] [request] [warn] Authorization: Bearer {API_KEY}")]}),
             "PUT /v8/management/routing/preferred-auth" => {
                 if payload["auth_index"] == "" {
                     assert_eq!(payload, json!({"provider": "claude", "auth_index": ""}));
                     return (200, String::new(), json!({"preferred": {}}));
                 }
                 assert_eq!(payload, json!({"provider": "claude", "auth_index": "proxy-index"}));
                json!({"preferred": {"claude": "proxy-index"}})
            }
            "POST /v8/management/routing/move-session" => {
                assert_eq!(payload, json!({"session_id": "claude:thread/1", "auth_index": "proxy-index"}));
                json!({"bound": 2})
            }
            "POST /v8/management/usage/reset-credit" => {
                assert_eq!(payload, json!({"auth_index": "proxy-index", "grant_id": "grant-one"}));
                json!({"code": "reset", "windows_reset": 1, "refresh_error": API_KEY})
            }
            "PATCH /v8/management/credentials/status" => {
                assert_eq!(payload, json!({"name": "name with space.json", "disabled": true}));
                return (403, String::new(), json!({"error": format!("{MANAGEMENT_TOKEN} {API_KEY}")}));
            }
            "PATCH /v8/management/credentials/fields" => {
                assert_eq!(payload, json!({"name":"name with space.json","plan":"Max","tier_multiplier":20.0}));
                json!({"status": "ok"})
            }
            "PUT /v8/management/routing/policy" => {
                let mut routing = routing.lock().unwrap();
                let expected = match routing.0 {
                    1 => "tier_ascending",
                    2 => "capacity_balanced",
                    revision => panic!("unexpected policy write at revision {revision}"),
                };
                assert_eq!(payload["strategy"], expected);
                assert_eq!(payload["failover_cooldown_secs"], 42);
                assert_eq!(payload["switch_on_server_error"], false);
                assert_eq!(payload["near_reset_wait_secs"], 3);
                assert_eq!(payload["first_byte_timeout_secs"], 8);
                assert_eq!(payload["preferred_account_id"], "persisted-index");
                *routing = (routing.0 + 1, expected);
                payload
            }
            "PUT /v8/management/config/api-keys/claude" => {
                assert!(request.contains("if-match: \"revision-3\""));
                assert_eq!(payload[0]["keys"][0]["api-key"], API_KEY);
                assert_eq!(payload[0]["keys"][0]["disabled"], true);
                json!({"status": "ok"})
            }
            route => panic!("unexpected route {route}"),
        };
        (200, String::new(), body)
    }).await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &path).unwrap();
    for (family, synthetic) in [("claude", true), ("antigravity", true), ("codex", false), ("openai", false)] {
        let adapter = SpillwayProxyProvider::new("my-proxy", "Spillway", family, "router-1", &base, &path).unwrap();
        let capabilities = adapter.descriptor().capabilities;
        assert!(capabilities.contains(&ProviderCapability::ConfigureRollingStarter), "{family}");
        assert_eq!(capabilities.contains(&ProviderCapability::TriggerRollingStart), synthetic, "{family}");
    }
    let result = async {
        let batch = provider.collect().await.unwrap().unwrap();
        assert_eq!(batch.accounts.len(), 2);
        let account = batch.accounts.iter().find(|a| a.id == "my-proxy:a.json").unwrap();
        assert_eq!(account.plan, None);
        assert_eq!(account.tier_multiplier, Some(20.0));
        let fallback = batch.accounts.iter().find(|a| a.id == "my-proxy:c.json").unwrap();
        assert_eq!(fallback.plan, None);
        assert_eq!(fallback.tier_multiplier, Some(5.0));
        assert_eq!(account.windows[0].used_percent, Some(0.0));
        assert_eq!(account.windows[1].used_percent, None);
        assert_eq!(batch.reset_grants[0].1.grant_id, "grant-one");
        let view = batch.routing_status.as_ref().unwrap();
        assert_eq!(view.policy.strategy, RouteStrategy::CapacityBalanced);
        assert_eq!(view.policy.failover_cooldown_secs, 42);
        assert_eq!(view.policy.near_reset_wait_secs, 3);
        assert_eq!(view.policy.first_byte_timeout_secs, 8);
        assert!(!view.policy.switch_on_server_error);
        assert!(view.rolling_starter.enabled);
        assert_eq!(view.rolling_starter.mode, RollingTouchMode::LiveOnly);
        let scope = &account.rolling_starter.as_ref().unwrap().scopes["default"];
        assert!(scope.enabled);
        assert_eq!(scope.last_started_at, Some(now() - TimeDelta::hours(1)));
        assert_eq!(scope.resets_at, Some(now() + TimeDelta::hours(4)));
        assert!(fallback.rolling_starter.is_none());
        assert_eq!(view.policy.preferred_account_id.as_deref(), Some(fallback.id.as_str()));
        assert_eq!(view.policy.applied_preferred_by_lane["claude"], account.id);
        assert_eq!(view.runtime.as_ref().unwrap().build_version.as_deref(), Some("v8.2.3"));
        assert_eq!(view.recent_logs[0].level, "warn");
        let text = serde_json::to_string(&batch).unwrap();
        assert!(!text.contains(API_KEY) && !text.contains(MANAGEMENT_TOKEN));
        let facets = provider.facets();
        let routing = facets.routing.unwrap();
        let op = intent("my-proxy");
        for strategy in [RouteStrategy::TierAscending, RouteStrategy::CapacityBalanced] {
            let policy = RoutingPolicy { strategy, ..view.policy.clone() };
            routing.submit(&op, &RoutingCommand::SetRoutePolicy { policy }).await.unwrap();
            let batch = provider.collect().await.unwrap().unwrap();
            assert_eq!(batch.routing_status.unwrap().policy.strategy, strategy);
        }
        let quota = facets.quota.as_ref().unwrap();
        quota
            .submit(
                &op,
                &QuotaCommand::ConfigureRollingStarter {
                    config: RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::Synthetic, ..Default::default() },
                },
            )
            .await
            .unwrap();
        quota
            .submit(
                &op,
                &QuotaCommand::TriggerRollingStart { account_id: account.id.clone(), model_id: None, scope: Some("default".into()) },
            )
            .await
            .unwrap();
        assert!(account.capabilities.contains(&ProviderCapability::SetCapacity));
        facets
            .accounts
            .as_ref()
            .unwrap()
            .submit(
                &op,
                &AccountCommand::SetCapacity { account_id: account.id.clone(), plan: Some("Max".into()), tier_multiplier: Some(20.0) },
            )
            .await
            .unwrap();
        routing.submit(&op, &RoutingCommand::SetPoolOverride { account_id: Some(account.id.clone()), lane: None }).await.unwrap();
        for command in [
            RoutingCommand::ClearLaneOverride { lane: "codex".into() },
            RoutingCommand::SetPoolOverride { account_id: Some(account.id.clone()), lane: Some("openai".into()) },
            RoutingCommand::SetPoolOverride { account_id: None, lane: Some("claude".into()) },
        ] {
            assert!(matches!(routing.submit(&op, &command).await, Err(PortError::Rejected { status: 400, .. })));
        }
        let cleared = routing.submit(&op, &RoutingCommand::ClearLaneOverride { lane: "anthropic".into() }).await.unwrap();
        assert_eq!(
            cleared,
            ProviderDispatch::Completed {
                receipt: json!({"applied":true,"override_enabled":false,"lane":"claude","applied_account_id":null})
            }
        );
        routing
            .submit(
                &op,
                &RoutingCommand::MoveConversation {
                    session_id: "claude:thread/1".into(),
                    target_account_id: account.id.clone(),
                    include_subagents: true,
                },
            )
            .await
            .unwrap();
        let grant = facets
            .quota
            .unwrap()
            .submit(&op, &QuotaCommand::ClaimResetGrant { account_id: account.id.clone(), grant_id: "grant-one".into() })
            .await
            .unwrap();
        assert_eq!(
            grant,
            ProviderDispatch::Completed { receipt: json!({"reset_applied": true, "windows_reset": 1, "refresh_failed": true}) }
        );
        let group = &batch.key_groups[0];
        facets
            .key_groups
            .unwrap()
            .submit(&op, &KeyGroupCommand::ToggleKey { group_id: group.id.clone(), key_id: group.keys[0].id.clone(), enabled: false })
            .await
            .unwrap();
        facets
            .accounts
            .unwrap()
            .submit(&op, &AccountCommand::SetEnabled { account_id: account.id.clone(), enabled: false })
            .await
            .unwrap_err()
    }
    .await;
    task.abort();
    tokio::fs::remove_file(path).await.unwrap();
    assert!(matches!(&result, PortError::Rejected { status: 403, .. }));
    assert!(!result.to_string().contains(MANAGEMENT_TOKEN) && !result.to_string().contains(API_KEY));
}

#[tokio::test]
async fn meridian_probe_does_not_forward_credentials_on_redirect() {
    let (base, task) = serve(|request, _| {
        assert!(request.starts_with("GET /v1/usage/quota/all "));
        assert!(request.contains("x-api-key: fake-meridian-key"));
        (307, "Location: /unexpected\r\n".into(), json!({"error": "fake-meridian-key"}))
    })
    .await;
    let result = hub_integrations::providers::claude::probe_meridian_quota(&http_client().unwrap(), &base, Some("fake-meridian-key"))
        .await
        .unwrap_err();
    assert!(result.contains("307"));
    assert!(!result.contains("fake-meridian-key"));
    task.abort();
}

#[tokio::test]
async fn sol_s8_spillway_reset_policy_normalizes_preferred_account_id() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-s8-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();
    let written = std::sync::Arc::new(std::sync::Mutex::new(None::<Value>));
    let written_server = written.clone();
    let (base, task) = serve(move |request, payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        let reply = match route.as_str() {
            "DELETE /v8/management/routing/policy" => json!({
                "strategy": "tier_ascending",
                "preferred_account_id": "raw-index"
            }),
            "GET /v8/management/usage/windows" => json!({
                "credentials": [{
                    "id": "c.json",
                    "auth_index": "raw-index",
                    "provider": "claude",
                    "windows": []
                }]
            }),
            "GET /v8/management/credentials" => json!({
                "files": [{"id": "c.json", "name": "c.json", "auth_index": "raw-index", "provider": "claude"}]
            }),
            "PUT /v8/management/routing/policy" => {
                *written_server.lock().unwrap() = Some(payload.clone());
                payload
            }
            other => panic!("unexpected route {other}"),
        };
        (200, String::new(), reply)
    })
    .await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let routing = provider.facets().routing.unwrap();
    let op = intent("my-proxy");
    let ProviderDispatch::Completed { receipt } = routing.submit(&op, &RoutingCommand::ResetRoutePolicy).await.unwrap() else {
        panic!("expected completed reset receipt");
    };
    let mut policy: RoutingPolicy = serde_json::from_value(receipt["policy"].clone()).unwrap();
    assert_eq!(policy.preferred_account_id.as_deref(), Some("my-proxy:c.json"));
    policy.near_reset_wait_secs = 5;
    routing.submit(&op, &RoutingCommand::SetRoutePolicy { policy }).await.unwrap();
    let saved = written.lock().unwrap().clone().expect("PUT /routing/policy called");
    assert_eq!(saved["preferred_account_id"], "raw-index");
    assert_eq!(saved["near_reset_wait_secs"], 5);
    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn sol_s20_spillway_v8_falls_back_to_etag_patch_when_routing_policy_missing() {
    for put_status in [404u16, 501] {
        let dir = std::env::temp_dir().join(format!("hub-spillway-s20-{put_status}-{}", Uuid::new_v4()));
        tokio::fs::create_dir_all(&dir).await.unwrap();
        let token_path = dir.join("token");
        tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();
        let patches = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
        let patches_server = patches.clone();
        let (base, task) = serve(move |request, payload| {
            let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
            match route.as_str() {
                "PUT /v8/management/routing/policy" => (put_status, String::new(), json!({"error": "unsupported"})),
                "GET /v8/management/config" => (200, "ETag: \"rev-1\"\r\n".into(), json!({"routing": {"strategy": "round-robin"}})),
                "PATCH /v8/management/config/routing" => {
                    assert!(request.contains("if-match: \"rev-1\""));
                    patches_server.lock().unwrap().push(payload.clone());
                    (200, String::new(), json!({"status": "ok"}))
                }
                other => panic!("unexpected route {other}"),
            }
        })
        .await;
        let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
        let routing = provider.facets().routing.unwrap();
        let op = intent("my-proxy");
        let supported = RoutingPolicy {
            strategy: RouteStrategy::TierAscending,
            session_affinity_secs: 0,
            api_key_order: ApiKeyOrder::KeysFirst,
            ..RoutingPolicy::default()
        };
        routing.submit(&op, &RoutingCommand::SetRoutePolicy { policy: supported }).await.unwrap();
        assert_eq!(
            patches.lock().unwrap().as_slice(),
            &[json!({"strategy": "tier-ascending", "session-affinity": false, "prefer-auth-kind": "api-key"})],
            "status={put_status}"
        );
        for unsupported in [
            RoutingPolicy { failover_cooldown_secs: 99, ..RoutingPolicy::default() },
            RoutingPolicy { near_reset_wait_secs: 0, ..RoutingPolicy::default() },
        ] {
            assert!(matches!(
                routing.submit(&op, &RoutingCommand::SetRoutePolicy { policy: unsupported }).await,
                Err(PortError::Unsupported(_))
            ));
        }
        assert_eq!(patches.lock().unwrap().len(), 1, "rejected fallback writes must not send PATCH");
        task.abort();
        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}

#[tokio::test]
async fn astra_a16_spillway_translates_instance_id_in_starter_scope() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a16-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();
    let saved = std::sync::Arc::new(std::sync::Mutex::new(None::<Value>));
    let saved_server = saved.clone();
    let (base, task) = serve(move |request, payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "PUT /v8/management/usage/rolling-starter" => {
                *saved_server.lock().unwrap() = Some(payload.clone());
                (200, String::new(), json!({"config": payload}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let quota = provider.facets().quota.unwrap();
    let op = intent("my-proxy");
    quota
        .submit(
            &op,
            &QuotaCommand::ConfigureRollingStarter {
                config: RollingWindowStarterConfig { enabled: true, provider_id: Some("my-proxy".into()), ..Default::default() },
            },
        )
        .await
        .unwrap();
    assert_eq!(saved.lock().unwrap().as_ref().unwrap()["provider_id"], "claude");
    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a39_spillway_carries_routing_revision_and_expected_revision() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a39-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();
    let revision = std::sync::Arc::new(std::sync::Mutex::new(4i64));
    let rev_server = revision.clone();
    let (base, task) = serve(move |request, payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        let expected_hdr = request.lines().find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case("x-expected-revision").then(|| v.trim().parse::<i64>().ok()).flatten()
        });
        let mut rev = rev_server.lock().unwrap();
        match route.as_str() {
            "GET /v8/management/credentials" => (200, String::new(), json!({"files": []})),
            "GET /v8/management/usage/windows" => (200, format!("X-Routing-Revision: {}\r\n", *rev), json!({"credentials": []})),
            "GET /v8/management/config/routing/strategy" => (200, format!("X-Routing-Revision: {}\r\n", *rev), json!("round-robin")),
            "GET /v8/management/config" => (200, format!("ETag: \"{}\"\r\nX-Routing-Revision: {}\r\n", *rev, *rev), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/routing/policy" => (200, format!("X-Routing-Revision: {}\r\n", *rev), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/rolling-starter" => {
                (200, format!("X-Routing-Revision: {}\r\n", *rev), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "PUT /v8/management/routing/policy" => {
                if expected_hdr != Some(*rev) {
                    return (409, String::new(), json!({"error": "stale routing configuration revision"}));
                }
                *rev += 1;
                (200, format!("X-Routing-Revision: {}\r\n", *rev), payload.clone())
            }
            "DELETE /v8/management/routing/policy" => {
                if expected_hdr != Some(*rev) {
                    return (409, String::new(), json!({"error": "stale routing configuration revision"}));
                }
                *rev += 1;
                (200, format!("X-Routing-Revision: {}\r\n", *rev), json!(RoutingPolicy::default()))
            }
            "PUT /v8/management/usage/rolling-starter" => {
                if expected_hdr != Some(*rev) {
                    return (409, String::new(), json!({"error": "stale routing configuration revision"}));
                }
                *rev += 1;
                (200, format!("X-Routing-Revision: {}\r\n", *rev), json!({"config": payload}))
            }
            "DELETE /v8/management/usage/rolling-starter" => {
                if expected_hdr != Some(*rev) {
                    return (409, String::new(), json!({"error": "stale routing configuration revision"}));
                }
                *rev += 1;
                (200, format!("X-Routing-Revision: {}\r\n", *rev), json!({"config": RollingWindowStarterConfig::default()}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let batch = provider.collect().await.unwrap().unwrap();
    assert_eq!(batch.routing_status.as_ref().unwrap().revision, 4, "collect must carry X-Routing-Revision");

    let routing = provider.facets().routing.unwrap();
    let quota = provider.facets().quota.unwrap();
    let mut stale = intent("my-proxy");
    stale.expected_revision = Some(3);
    assert!(matches!(
        routing.submit(&stale, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await,
        Err(PortError::Rejected { status: 409, .. })
    ));

    let mut current = intent("my-proxy");
    current.expected_revision = Some(4);
    let ProviderDispatch::Completed { receipt } =
        routing.submit(&current, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await.unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(receipt["revision"], 5);

    current.expected_revision = Some(5);
    let ProviderDispatch::Completed { receipt } =
        quota.submit(&current, &QuotaCommand::ConfigureRollingStarter { config: RollingWindowStarterConfig::default() }).await.unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(receipt["revision"], 6);

    current.expected_revision = Some(6);
    let ProviderDispatch::Completed { receipt } = quota.submit(&current, &QuotaCommand::ResetRollingStarter).await.unwrap() else {
        panic!("expected Completed");
    };
    assert_eq!(receipt["revision"], 7);

    current.expected_revision = Some(7);
    let ProviderDispatch::Completed { receipt } = routing.submit(&current, &RoutingCommand::ResetRoutePolicy).await.unwrap() else {
        panic!("expected Completed");
    };
    assert_eq!(receipt["revision"], 8);

    let batch = provider.collect().await.unwrap().unwrap();
    assert_eq!(batch.routing_status.as_ref().unwrap().revision, 8);
    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a45_a47_spillway_override_cas_and_headerless_fallback_guard() {
    // A45: Spillway sends X-Expected-Revision on SetPoolOverride / ClearLaneOverride and returns X-Routing-Revision.
    let dir = std::env::temp_dir().join(format!("hub-spillway-a45-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();
    let rev = std::sync::Arc::new(std::sync::Mutex::new(10i64));
    let rev_srv = rev.clone();
    let (base, task) = serve(move |request, _payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        let expected_hdr = request.lines().find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case("x-expected-revision").then(|| v.trim().parse::<i64>().ok()).flatten()
        });
        let mut r = rev_srv.lock().unwrap();
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, format!("X-Routing-Revision: {}\r\n", *r), json!(RoutingPolicy::default())),
            "GET /v8/management/credentials" => (200, String::new(), json!({"files": []})),
            "GET /v8/management/usage/windows" => {
                (200, String::new(), json!({"credentials": [{"id": "a.json", "auth_index": "idx-a", "provider": "claude"}]}))
            }
            "PUT /v8/management/routing/preferred-auth" => {
                if expected_hdr != Some(*r) {
                    return (409, String::new(), json!({"error": "stale routing configuration revision"}));
                }
                *r += 1;
                (200, format!("X-Routing-Revision: {}\r\n", *r), json!({"preferred": {}}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let routing = provider.facets().routing.unwrap();
    let mut stale = intent("my-proxy");
    stale.expected_revision = Some(9);
    assert!(matches!(
        routing
            .submit(&stale, &RoutingCommand::SetPoolOverride { account_id: Some("my-proxy:a.json".into()), lane: Some("claude".into()) })
            .await,
        Err(PortError::Rejected { status: 409, .. })
    ));
    let mut current = intent("my-proxy");
    current.expected_revision = Some(10);
    let ProviderDispatch::Completed { receipt } = routing
        .submit(&current, &RoutingCommand::SetPoolOverride { account_id: Some("my-proxy:a.json".into()), lane: Some("claude".into()) })
        .await
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(receipt["revision"], 11);
    current.expected_revision = Some(11);
    let ProviderDispatch::Completed { receipt } =
        routing.submit(&current, &RoutingCommand::ClearLaneOverride { lane: "claude".into() }).await.unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(receipt["revision"], 12);
    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;

    // A47: headerless fallback (PUT /routing/policy 404, GET /config ETag-only without X-Routing-Revision)
    // refuses guarded writes (expected_revision = Some) without sending PATCH, while retaining ETag-only unguarded writes.
    let dir = std::env::temp_dir().join(format!("hub-spillway-a47-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();
    let patch_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let patch_srv = patch_count.clone();
    let (base, task) = serve(move |request, _payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (404, String::new(), json!({"error": "not found"})),
            "PUT /v8/management/routing/policy" => (404, String::new(), json!({"error": "not found"})),
            "GET /v8/management/config" => (200, "ETag: \"etag-1\"\r\n".into(), json!({"routing": {"strategy": "round-robin"}})),
            "PATCH /v8/management/config/routing" => {
                patch_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, String::new(), json!({"status": "ok"}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let routing = provider.facets().routing.unwrap();
    let mut guarded = intent("my-proxy");
    guarded.expected_revision = Some(1);
    assert!(matches!(
        routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await,
        Err(PortError::Unsupported(_))
    ));
    assert_eq!(patch_count.load(std::sync::atomic::Ordering::SeqCst), 0, "guarded headerless fallback must not send PATCH");
    let unguarded = intent("my-proxy");
    routing.submit(&unguarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await.unwrap();
    assert_eq!(patch_count.load(std::sync::atomic::Ordering::SeqCst), 1, "unguarded fallback keeps ETag-only behavior");
    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a54_a56_headerless_v8_refuses_guarded_writes_and_mixed_revisions_withhold_routing() {
    // A54: headerless v8 endpoint (200 OK without X-Routing-Revision) must reject ALL guarded writes BEFORE sending PUT/DELETE.
    let dir = std::env::temp_dir().join(format!("hub-spillway-a54-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();
    let mutations = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mutations_srv = mutations.clone();
    let (base, task) = serve(move |request, _payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, String::new(), json!(RoutingPolicy::default())),
            _ => {
                mutations_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, String::new(), json!({"ok": true}))
            }
        }
    })
    .await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let routing = provider.facets().routing.unwrap();
    let quota = provider.facets().quota.unwrap();
    let mut guarded = intent("my-proxy");
    guarded.expected_revision = Some(1);
    assert!(matches!(
        routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await,
        Err(PortError::Unsupported(_))
    ));
    assert!(matches!(routing.submit(&guarded, &RoutingCommand::ResetRoutePolicy).await, Err(PortError::Unsupported(_))));
    assert!(matches!(
        quota.submit(&guarded, &QuotaCommand::ConfigureRollingStarter { config: RollingWindowStarterConfig::default() }).await,
        Err(PortError::Unsupported(_))
    ));
    assert!(matches!(quota.submit(&guarded, &QuotaCommand::ResetRollingStarter).await, Err(PortError::Unsupported(_))));
    assert!(matches!(
        routing.submit(&guarded, &RoutingCommand::SetPoolOverride { account_id: None, lane: None }).await,
        Err(PortError::Unsupported(_))
    ));
    assert!(matches!(
        routing.submit(&guarded, &RoutingCommand::ClearLaneOverride { lane: "claude".into() }).await,
        Err(PortError::Unsupported(_))
    ));
    assert_eq!(mutations.load(std::sync::atomic::Ordering::SeqCst), 0, "A54: guarded writes must never reach headerless v8 endpoints");
    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;

    // A56: direct collection withholds routing_status when policy and starter return different X-Routing-Revision headers.
    let dir = std::env::temp_dir().join(format!("hub-spillway-a56-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();
    let starter_rev = std::sync::Arc::new(std::sync::Mutex::new(5i64));
    let starter_rev_srv = starter_rev.clone();
    let (base, task) = serve(move |request, _payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        let srev = *starter_rev_srv.lock().unwrap();
        match route.as_str() {
            "GET /v8/management/credentials" => (200, String::new(), json!({"files": []})),
            "GET /v8/management/usage/windows" => (200, "X-Routing-Revision: 4\r\n".into(), json!({"credentials": []})),
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 4\r\n".into(), json!("round-robin")),
            "GET /v8/management/config" => (200, "ETag: \"4\"\r\nX-Routing-Revision: 4\r\n".into(), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 4\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/rolling-starter" => {
                (200, format!("X-Routing-Revision: {srev}\r\n"), json!({"config": RollingWindowStarterConfig::default()}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let mixed = provider.collect().await.unwrap().unwrap();
    assert!(mixed.routing_status.is_none(), "A56: disagreeing policy/starter revisions must withhold routing_status");
    *starter_rev.lock().unwrap() = 4;
    let consistent = provider.collect().await.unwrap().unwrap();
    assert_eq!(consistent.routing_status.as_ref().unwrap().revision, 4);
    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a61_a62_a63_direct_put_normalization_downgrade_guard_and_usage_revision() {
    // A61: direct PUT /routing/policy preserves and normalizes the returned effective policy.
    let dir = std::env::temp_dir().join(format!("hub-spillway-a61-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();
    let rev = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(4));
    let rev_srv = rev.clone();
    let (base, task) = serve(move |request, _payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        let cur = rev_srv.load(std::sync::atomic::Ordering::SeqCst);
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, format!("X-Routing-Revision: {cur}\r\n"), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/windows" => (
                200,
                format!("X-Routing-Revision: {cur}\r\n"),
                json!({"credentials": [{"id": "c.json", "auth_index": "raw-idx", "provider": "claude"}]}),
            ),
            "GET /v8/management/credentials" => (200, String::new(), json!({"files": []})),
            "PUT /v8/management/routing/policy" => {
                let next = rev_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                (
                    200,
                    format!("X-Routing-Revision: {next}\r\n"),
                    json!(RoutingPolicy {
                        strategy: RouteStrategy::FillFirst,
                        preferred_account_id: Some("raw-idx".into()),
                        near_reset_wait_secs: 22,
                        ..RoutingPolicy::default()
                    }),
                )
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let routing = provider.facets().routing.unwrap();
    let mut op = intent("my-proxy");
    op.expected_revision = Some(4);
    let ProviderDispatch::Completed { receipt } = routing
        .submit(
            &op,
            &RoutingCommand::SetRoutePolicy {
                policy: RoutingPolicy { strategy: RouteStrategy::RoundRobin, near_reset_wait_secs: 5, ..RoutingPolicy::default() },
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(receipt["revision"], 5);
    let applied_policy: RoutingPolicy = serde_json::from_value(receipt["policy"].clone()).expect("PUT must return normalized policy");
    assert_eq!(applied_policy.strategy, RouteStrategy::FillFirst);
    assert_eq!(applied_policy.near_reset_wait_secs, 22);
    assert_eq!(applied_policy.preferred_account_id.as_deref(), Some("my-proxy:c.json"));
    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;

    // A62 + A63: same adapter transitions versioned -> headerless (must refuse guarded write with 0 mutations),
    // and disagreeing /usage/windows revision withholds routing_status.
    let dir = std::env::temp_dir().join(format!("hub-spillway-a62-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();
    let versioned = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let usage_rev = std::sync::Arc::new(std::sync::Mutex::new(4i64));
    let mutations = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let v_srv = versioned.clone();
    let u_srv = usage_rev.clone();
    let m_srv = mutations.clone();
    let (base, task) = serve(move |request, _payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        let is_v = v_srv.load(std::sync::atomic::Ordering::SeqCst);
        let hdr = |r: i64| if is_v { format!("X-Routing-Revision: {r}\r\n") } else { String::new() };
        match route.as_str() {
            "GET /v8/management/credentials" => (200, String::new(), json!({"files": []})),
            "GET /v8/management/usage/windows" => (200, hdr(*u_srv.lock().unwrap()), json!({"credentials": []})),
            "GET /v8/management/config/routing/strategy" => (200, hdr(5), json!("round-robin")),
            "GET /v8/management/config" => (200, format!("ETag: \"5\"\r\n{}", hdr(5)), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/routing/policy" => (200, hdr(5), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/rolling-starter" => (200, hdr(5), json!({"config": RollingWindowStarterConfig::default()})),
            _ => {
                m_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, String::new(), json!({"ok": true}))
            }
        }
    })
    .await;
    let provider = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    // A63: usage at rev 4 while policy/starter at rev 5 must withhold routing_status.
    let mismatch = provider.collect().await.unwrap().unwrap();
    assert!(mismatch.routing_status.is_none(), "A63: usage/windows revision mismatch must withhold routing_status");

    // Versioned consistent collect at rev 5:
    *usage_rev.lock().unwrap() = 5;
    let ok_batch = provider.collect().await.unwrap().unwrap();
    assert_eq!(ok_batch.routing_status.as_ref().unwrap().revision, 5);

    // A62: downgrade upstream to headerless on the SAME adapter instance; collect and attempt guarded write.
    versioned.store(false, std::sync::atomic::Ordering::SeqCst);
    let _ = provider.collect().await.unwrap();
    let routing = provider.facets().routing.unwrap();
    let mut guarded = intent("my-proxy");
    guarded.expected_revision = Some(5);
    assert!(matches!(
        routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await,
        Err(PortError::Unsupported(_))
    ));
    assert_eq!(mutations.load(std::sync::atomic::Ordering::SeqCst), 0, "A62: guarded write after downgrade must send 0 mutations");
    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a65_a66_a67_direct_put_verification_failed_usage_withhold_and_opencode_clear() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a65-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();

    // A65: Direct PUT /routing/policy must accept partial valid policy (e.g. without strategy) and
    // return Ambiguous (never Completed without policy) when response is not a verified policy.
    let put_reply = std::sync::Arc::new(std::sync::Mutex::new(json!({"near_reset_wait_secs": 22})));
    let put_reply_srv = put_reply.clone();
    let usage_ok = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let usage_ok_srv = usage_ok.clone();
    let opencode_mutations = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let opencode_mutations_srv = opencode_mutations.clone();
    let (base, task) = serve(move |request, payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("round-robin")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/credentials" => (
                200,
                String::new(),
                json!({"files": [
                    {"id": "c.json", "name": "c.json", "auth_index": "claude-idx", "provider": "claude", "last_used_at": "2026-12-03T00:00:00Z"},
                    {"id": "codex-1.json", "name": "codex-1.json", "auth_index": "codex-idx", "provider": "codex"},
                    {"id": "go-1.json", "name": "go-1.json", "auth_index": "go-idx", "provider": "opencode-go"},
                ]}),
            ),
            "GET /v8/management/usage/windows" => {
                if !usage_ok_srv.load(std::sync::atomic::Ordering::SeqCst) {
                    return (503, String::new(), json!({"error": "usage temporarily unavailable"}));
                }
                (
                    200,
                    "X-Routing-Revision: 5\r\n".into(),
                    json!({"credentials": [
                        {"id": "c.json", "auth_index": "claude-idx", "provider": "claude", "preferred": true},
                        {"id": "codex-1.json", "auth_index": "codex-idx", "provider": "codex", "preferred": true},
                        {"id": "go-1.json", "auth_index": "go-idx", "provider": "opencode-go", "preferred": true},
                    ]}),
                )
            }
            "PUT /v8/management/routing/policy" => (200, "X-Routing-Revision: 6\r\n".into(), put_reply_srv.lock().unwrap().clone()),
            "PUT /v8/management/routing/preferred-auth" => {
                opencode_mutations_srv.lock().unwrap().push(payload);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"preferred": {}}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let claude = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let claude_routing = claude.facets().routing.unwrap();

    // Partial policy response without explicit `strategy` field preserves returned value (A65).
    let mut guarded = intent("my-proxy");
    guarded.expected_revision = Some(5);
    let ProviderDispatch::Completed { receipt } =
        claude_routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await.unwrap()
    else {
        panic!("expected Completed for partial valid policy");
    };
    assert_eq!(receipt["revision"], 6);
    assert_eq!(receipt["policy"]["near_reset_wait_secs"], 22, "A65: returned policy value must be preserved");

    // Non-policy or malformed bodies MUST return Ambiguous, never Completed without `policy` (A65).
    for invalid in [json!({"status": "ok"}), json!({}), json!({"strategy": 123}), Value::Null] {
        *put_reply.lock().unwrap() = invalid.clone();
        assert!(
            matches!(
                claude_routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await,
                Err(PortError::Ambiguous(_))
            ),
            "A65: PUT returning {invalid} must be Ambiguous"
        );
    }

    // A66: Healthy collect establishes preferred account at rev 5; subsequent /usage/windows 503
    // must withhold routing_status while preserving degraded inventory telemetry.
    let healthy = claude.collect().await.unwrap().unwrap();
    assert_eq!(
        healthy.routing_status.as_ref().unwrap().policy.applied_preferred_by_lane.get("claude").map(String::as_str),
        Some("my-proxy:c.json")
    );
    assert!(healthy.accounts.iter().find(|a| a.id == "my-proxy:c.json").unwrap().is_preferred);

    usage_ok.store(false, std::sync::atomic::Ordering::SeqCst);
    let partial = claude.collect().await.unwrap().unwrap();
    assert!(partial.routing_status.is_none(), "A66: failed /usage/windows must withhold routing_status");
    assert_eq!(partial.health, ProviderHealth::Degraded);
    assert_eq!(partial.accounts.len(), 1);
    assert!(partial.accounts[0].last_used_at.is_some(), "A66: inventory telemetry must still be retained");

    // OpenAI clears only the Codex lane, even when Go shares the same router.
    usage_ok.store(true, std::sync::atomic::Ordering::SeqCst);
    let opencode = SpillwayProxyProvider::new("openai", "Spillway OpenAI", "openai", "router-1", &base, &token_path).unwrap();
    let opencode_routing = opencode.facets().routing.unwrap();
    let mut oc_intent = intent("openai");
    oc_intent.expected_revision = Some(5);
    opencode_routing.submit(&oc_intent, &RoutingCommand::SetPoolOverride { account_id: None, lane: None }).await.unwrap();
    assert_eq!(opencode_mutations.lock().unwrap().last(), Some(&json!({"provider": "codex", "auth_index": ""})));

    // Explicit lane clear targets codex cleanly.
    let ProviderDispatch::Completed { receipt } =
        opencode_routing.submit(&oc_intent, &RoutingCommand::ClearLaneOverride { lane: "codex".into() }).await.unwrap()
    else {
        panic!("expected Completed for explicit codex clear");
    };
    assert_eq!(receipt["lane"], "codex");
    assert_eq!(opencode_mutations.lock().unwrap().last(), Some(&json!({"provider": "codex", "auth_index": ""})));

    // Account-scoped override without explicit lane infers codex from usage row.
    let ProviderDispatch::Completed { receipt } = opencode_routing
        .submit(&oc_intent, &RoutingCommand::SetPoolOverride { account_id: Some("openai:codex-1.json".into()), lane: None })
        .await
        .unwrap()
    else {
        panic!("expected Completed for codex account override");
    };
    assert_eq!(receipt["lane"], "codex");
    assert_eq!(opencode_mutations.lock().unwrap().last(), Some(&json!({"provider": "codex", "auth_index": "codex-idx"})));

    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a68_a69_a70_a71_starter_envelope_name_identity_legacy_404_and_cross_family_lane() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a68-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();

    // A68 + A69 + A71 mock server
    let starter_reply = std::sync::Arc::new(std::sync::Mutex::new(json!({
        "config": RollingWindowStarterConfig { enabled: true, ..RollingWindowStarterConfig::default() },
        "rolling_starter": RollingWindowStarterConfig::default()
    })));
    let starter_reply_srv = starter_reply.clone();
    let policy_reply = std::sync::Arc::new(std::sync::Mutex::new(json!({
        "strategy": "tier_ascending",
        "preferred_account_id": "raw-name-idx"
    })));
    let policy_reply_srv = policy_reply.clone();
    let override_mutations = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let override_mutations_srv = override_mutations.clone();
    let (base, task) = serve(move |request, _payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/credentials" => (
                200,
                String::new(),
                json!({"files": [
                    // A69: row identified only by `name` (no `id` field)
                    {"name": "name-only.json", "auth_index": "raw-name-idx", "provider": "claude"},
                ]}),
            ),
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 6\r\n".into(),
                json!({"credentials": [
                    // A71: row matches opencode family via `provider`, but claims cross-family `lane: "claude"`
                    {"id": "bad.json", "provider": "openai", "lane": "claude", "auth_index": "bad-idx"},
                ]}),
            ),
            "PUT /v8/management/usage/rolling-starter" | "DELETE /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 6\r\n".into(), starter_reply_srv.lock().unwrap().clone())
            }
            "PUT /v8/management/routing/policy" | "DELETE /v8/management/routing/policy" => {
                (200, "X-Routing-Revision: 6\r\n".into(), policy_reply_srv.lock().unwrap().clone())
            }
            "PUT /v8/management/routing/preferred-auth" => {
                override_mutations_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"preferred": {}}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let claude = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let quota = claude.facets().quota.unwrap();
    let routing = claude.facets().routing.unwrap();
    let mut guarded = intent("my-proxy");
    guarded.expected_revision = Some(5);

    // A68: receipt is built strictly from verified typed `config`, stripping conflicting `rolling_starter`.
    let ProviderDispatch::Completed { receipt } =
        quota.submit(&guarded, &QuotaCommand::ConfigureRollingStarter { config: RollingWindowStarterConfig::default() }).await.unwrap()
    else {
        panic!("expected Completed for verified starter config");
    };
    assert_eq!(receipt["config"]["enabled"], true);
    assert!(receipt.get("rolling_starter").is_none(), "A68: conflicting envelope key must not be forwarded");

    // A68: `{"config":{"status":"ok"}}` lacks any recognized starter field and must return Ambiguous.
    *starter_reply.lock().unwrap() = json!({"config": {"status": "ok"}});
    assert!(matches!(
        quota.submit(&guarded, &QuotaCommand::ConfigureRollingStarter { config: RollingWindowStarterConfig::default() }).await,
        Err(PortError::Ambiguous(_))
    ));
    assert!(matches!(quota.submit(&guarded, &QuotaCommand::ResetRollingStarter).await, Err(PortError::Ambiguous(_))));

    // A69: PUT and DELETE resolve `raw-name-idx` via `name` when `id` is absent.
    let ProviderDispatch::Completed { receipt } =
        routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await.unwrap()
    else {
        panic!("expected Completed for name-only preferred account");
    };
    assert_eq!(receipt["policy"]["preferred_account_id"], "my-proxy:name-only.json");
    let ProviderDispatch::Completed { receipt } = routing.submit(&guarded, &RoutingCommand::ResetRoutePolicy).await.unwrap() else {
        panic!("expected Completed for reset with name-only preferred account");
    };
    assert_eq!(receipt["policy"]["preferred_account_id"], "my-proxy:name-only.json");

    // A69: unresolvable `preferred_account_id` must return Ambiguous on both PUT and DELETE.
    *policy_reply.lock().unwrap() = json!({"strategy": "tier_ascending", "preferred_account_id": "ghost-index"});
    assert!(matches!(
        routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await,
        Err(PortError::Ambiguous(_))
    ));
    assert!(matches!(routing.submit(&guarded, &RoutingCommand::ResetRoutePolicy).await, Err(PortError::Ambiguous(_))));

    // A71: inferred cross-family lane on opencode row is rejected BEFORE mutation.
    let opencode = SpillwayProxyProvider::new("openai", "Spillway OpenAI", "openai", "router-1", &base, &token_path).unwrap();
    let opencode_routing = opencode.facets().routing.unwrap();
    let mut oc_intent = intent("openai");
    oc_intent.expected_revision = Some(5);
    assert!(matches!(
        opencode_routing
            .submit(&oc_intent, &RoutingCommand::SetPoolOverride { account_id: Some("openai:bad.json".into()), lane: None })
            .await,
        Err(PortError::Rejected { status: 400, .. })
    ));
    assert_eq!(override_mutations.load(std::sync::atomic::Ordering::SeqCst), 0, "A71: cross-family lane must send 0 mutations");
    task.abort();

    // A70: headerless v8 endpoint transitioning `/usage/windows` 200 -> 404 preserves strategy visibility
    // while marking `preferences_observed = false` so Hub never overwrites rev-0 preferences.
    let usage_404 = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let usage_404_srv = usage_404.clone();
    let (legacy_base, legacy_task) = serve(move |request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/credentials" => {
                (200, String::new(), json!({"files": [{"id": "c.json", "name": "c.json", "provider": "claude"}]}))
            }
            "GET /v8/management/usage/windows" if !usage_404_srv.load(std::sync::atomic::Ordering::SeqCst) => (
                200,
                String::new(),
                json!({"credentials": [{"id": "c.json", "auth_index": "idx", "provider": "claude", "preferred": true}]}),
            ),
            "GET /v8/management/config/routing/strategy" => (
                200,
                String::new(),
                json!(if usage_404_srv.load(std::sync::atomic::Ordering::SeqCst) { "tier_ascending" } else { "round_robin" }),
            ),
            _ => (404, String::new(), Value::Null),
        }
    })
    .await;
    let legacy = SpillwayProxyProvider::new("legacy", "Legacy", "claude", "router-1", &legacy_base, &token_path).unwrap();
    let b1 = legacy.collect().await.unwrap().unwrap();
    let r1 = b1.routing_status.as_ref().unwrap();
    assert!(r1.preferences_observed);
    assert_eq!(r1.policy.applied_preferred_by_lane.get("claude").map(String::as_str), Some("legacy:c.json"));

    usage_404.store(true, std::sync::atomic::Ordering::SeqCst);
    let b2 = legacy.collect().await.unwrap().unwrap();
    let r2 = b2.routing_status.as_ref().unwrap();
    assert_eq!(r2.policy.strategy, RouteStrategy::TierAscending, "A70: legacy strategy visibility preserved");
    assert!(!r2.preferences_observed, "A70: missing /usage/windows must mark preferences_observed = false");

    legacy_task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a72_a73_a74_a76_a77_family_scoped_preferred_v0_unobserved_reverse_lane_malformed_starter_and_roundtrip() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a72-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();

    let policy_reply = std::sync::Arc::new(std::sync::Mutex::new(json!({
        "strategy": "tier_ascending",
        "preferred_account_id": "foreign-opencode-idx"
    })));
    let policy_reply_srv = policy_reply.clone();
    let put_bodies = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let put_bodies_srv = put_bodies.clone();
    let override_puts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let override_puts_srv = override_puts.clone();
    let starter_get = std::sync::Arc::new(std::sync::Mutex::new(json!({"config": {"status": "ok"}})));
    let starter_get_srv = starter_get.clone();

    let (base, task) = serve(move |request, payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), starter_get_srv.lock().unwrap().clone())
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("tier_ascending")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/credentials" => (
                200,
                String::new(),
                json!({"files": [
                    {"name": "name-only.json", "auth_index": "raw-name-idx", "provider": "claude"},
                    {"id": "foreign.json", "auth_index": "foreign-opencode-idx", "provider": "openai"},
                ]}),
            ),
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 6\r\n".into(),
                json!({"credentials": [
                    {"id": "foreign.json", "auth_index": "foreign-opencode-idx", "provider": "openai", "lane": "codex"},
                    // A74: reverse-conflict row: provider=claude with explicit lane=opencode (opencode-go)
                    {"id": "rev.json", "auth_index": "rev-idx", "provider": "claude", "lane": "opencode"},
                ]}),
            ),
            "PUT /v8/management/routing/policy" => {
                put_bodies_srv.lock().unwrap().push(payload);
                (200, "X-Routing-Revision: 6\r\n".into(), policy_reply_srv.lock().unwrap().clone())
            }
            "DELETE /v8/management/routing/policy" => (200, "X-Routing-Revision: 6\r\n".into(), policy_reply_srv.lock().unwrap().clone()),
            "PUT /v8/management/routing/preferred-auth" => {
                override_puts_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"preferred": {}}))
            }
            "GET /v0/management/auth-files" => (200, String::new(), json!({"files": [{"id": "v0.json", "provider": "claude"}]})),
            "GET /v0/management/routing/strategy" => (200, String::new(), json!("tier_ascending")),
            "PUT /v0/management/routing/strategy" => {
                put_bodies_srv.lock().unwrap().push(payload);
                (200, String::new(), Value::Null)
            }
            _ => (404, String::new(), Value::Null),
        }
    })
    .await;

    let claude = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let routing = claude.facets().routing.unwrap();
    let mut guarded = intent("my-proxy");
    guarded.expected_revision = Some(5);

    // A72: foreign-only match (opencode account) must return Ambiguous on both PUT and DELETE for claude.
    assert!(matches!(
        routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await,
        Err(PortError::Ambiguous(_))
    ));
    assert!(matches!(routing.submit(&guarded, &RoutingCommand::ResetRoutePolicy).await, Err(PortError::Ambiguous(_))));

    // A77: resubmitting name-only Hub ID translates back to `raw-name-idx` via inventory fallback in the PUT body.
    *policy_reply.lock().unwrap() = json!({"strategy": "tier_ascending", "preferred_account_id": "raw-name-idx"});
    put_bodies.lock().unwrap().clear();
    let ProviderDispatch::Completed { receipt } = routing
        .submit(
            &guarded,
            &RoutingCommand::SetRoutePolicy {
                policy: RoutingPolicy { preferred_account_id: Some("my-proxy:name-only.json".into()), ..RoutingPolicy::default() },
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected Completed for name-only round-trip");
    };
    assert_eq!(put_bodies.lock().unwrap()[0]["preferred_account_id"], "raw-name-idx", "A77: outbound PUT must send raw-name-idx");
    assert_eq!(receipt["policy"]["preferred_account_id"], "my-proxy:name-only.json");

    // A74: reverse-conflict row (`provider: "claude", lane: "openai"`) is rejected with 400 and 0 PUTs.
    assert!(matches!(
        routing.submit(&guarded, &RoutingCommand::SetPoolOverride { account_id: Some("my-proxy:rev.json".into()), lane: None }).await,
        Err(PortError::Rejected { status: 400, .. })
    ));
    assert_eq!(override_puts.load(std::sync::atomic::Ordering::SeqCst), 0, "A74: reverse-conflict lane must send 0 PUTs");

    // A76: GET /usage/rolling-starter returning `{"config":{"status":"ok"}}` must fail collect() instead of publishing defaults.
    assert!(
        matches!(claude.collect().await, Err(PortError::Unreachable(_))),
        "A76: malformed starter config on GET must not publish default starter"
    );

    // A73: explicit v0 endpoint retains strategy visibility & Healthy status while marking preferences_observed = false.
    let v0 =
        SpillwayProxyProvider::new("legacy-v0", "Legacy v0", "claude", "router-1", &format!("{base}/v0/management"), &token_path).unwrap();
    let v0_batch = v0.collect().await.unwrap().unwrap();
    assert_eq!(v0_batch.health, ProviderHealth::Healthy);
    let v0_routing = v0_batch.routing_status.as_ref().unwrap();
    assert_eq!(v0_routing.policy.strategy, RouteStrategy::TierAscending);
    assert!(!v0_routing.preferences_observed, "A73: explicit v0 collect must mark preferences_observed = false");
    let legacy_intent = intent("legacy-v0");
    let changing = ProviderIntent { require_rescue_confirmation: true, ..legacy_intent.clone() };
    let legacy_routing = v0.facets().routing.unwrap();
    let mut policy = RoutingPolicy { strategy: RouteStrategy::FillFirst, ..Default::default() };
    put_bodies.lock().unwrap().clear();
    assert!(matches!(
        legacy_routing.submit(&changing, &RoutingCommand::SetRoutePolicy { policy: policy.clone() }).await,
        Err(PortError::Unsupported(_))
    ));
    assert!(put_bodies.lock().unwrap().is_empty());
    policy.weekly_forecast_rescue.enabled = true;
    let ProviderDispatch::Completed { receipt } =
        legacy_routing.submit(&legacy_intent, &RoutingCommand::SetRoutePolicy { policy }).await.unwrap()
    else {
        panic!("expected v0 strategy update");
    };
    assert_eq!(put_bodies.lock().unwrap().as_slice(), [json!({"value": "fill-first"})]);
    assert_eq!(receipt["observed_policy_fields"], json!(["strategy"]));

    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a78_a79_a80_a81_a82_a83_prefixed_id_contradiction_v0_rev_malformed_lane_outbound_guard_and_quota_404() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a78-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();

    let policy_reply = std::sync::Arc::new(std::sync::Mutex::new(json!({
        "strategy": "tier_ascending",
        "preferred_account_id": "my-proxy:foreign.json"
    })));
    let policy_reply_srv = policy_reply.clone();
    let policy_puts = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let policy_puts_srv = policy_puts.clone();
    let override_puts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let override_puts_srv = override_puts.clone();
    let quota_404 = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let quota_404_srv = quota_404.clone();
    let v0_debug_rev = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(9));
    let v0_debug_rev_srv = v0_debug_rev.clone();

    let (base, task) = serve(move |request, payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/credentials" => (
                200,
                String::new(),
                json!({"files": [
                    {"name": "name-only.json", "auth_index": "raw-name-idx", "provider": "claude"},
                    {"id": "foreign.json", "auth_index": "foreign-idx", "provider": "openai", "lane": "codex"},
                    {"id": "go-ok.json", "auth_index": "go-idx", "provider": "opencode-go"},
                ]}),
            ),
            "GET /v8/management/usage/windows" => {
                if quota_404_srv.load(std::sync::atomic::Ordering::SeqCst) {
                    return (404, String::new(), Value::Null);
                }
                (
                    200,
                    "X-Routing-Revision: 5\r\n".into(),
                    json!({"credentials": [
                        {"id": "foreign.json", "auth_index": "foreign-idx", "provider": "codex"},
                        {"id": "go-ok.json", "auth_index": "go-idx", "provider": "opencode-go"},
                        // A79: contradictory provider=claude + lane=opencode
                        {"id": "rev.json", "auth_index": "rev-idx", "provider": "claude", "lane": "opencode"},
                        // A81: malformed explicit lane values
                        {"id": "num-lane.json", "auth_index": "num-idx", "provider": "claude", "lane": 17},
                        {"id": "blank-lane.json", "auth_index": "blank-idx", "provider": "claude", "lane": "   "},
                    ]}),
                )
            }
            "PUT /v8/management/routing/policy" => {
                policy_puts_srv.lock().unwrap().push(payload);
                (200, "X-Routing-Revision: 6\r\n".into(), policy_reply_srv.lock().unwrap().clone())
            }
            "DELETE /v8/management/routing/policy" => (200, "X-Routing-Revision: 6\r\n".into(), policy_reply_srv.lock().unwrap().clone()),
            "PUT /v8/management/routing/preferred-auth" => {
                override_puts_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"preferred": {}}))
            }
            "GET /v0/management/auth-files" => (200, String::new(), json!({"files": [{"id": "v0.json", "provider": "claude"}]})),
            "GET /v0/management/debug" => {
                let rev = v0_debug_rev_srv.load(std::sync::atomic::Ordering::SeqCst);
                (200, format!("X-Routing-Revision: {rev}\r\n"), json!({"debug": true}))
            }
            "GET /v0/management/routing/strategy" => (200, "X-Routing-Revision: 9\r\n".into(), json!("fill_first")),
            _ => (404, String::new(), Value::Null),
        }
    })
    .await;

    let claude = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let claude_routing = claude.facets().routing.unwrap();
    let opencode = SpillwayProxyProvider::new("openai", "Spillway OpenAI", "openai", "router-1", &base, &token_path).unwrap();
    let opencode_routing = opencode.facets().routing.unwrap();
    let mut guarded = intent("my-proxy");
    guarded.expected_revision = Some(5);

    // A78: prefixed foreign, empty-suffix, and contradictory-lane receipts MUST return Ambiguous on PUT and DELETE.
    for bad_pref in ["my-proxy:foreign.json", "my-proxy:", "my-proxy:rev.json"] {
        *policy_reply.lock().unwrap() = json!({"strategy": "tier_ascending", "preferred_account_id": bad_pref});
        assert!(
            matches!(
                claude_routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await,
                Err(PortError::Ambiguous(_))
            ),
            "A78: PUT receipt with {bad_pref} must be Ambiguous"
        );
        assert!(
            matches!(claude_routing.submit(&guarded, &RoutingCommand::ResetRoutePolicy).await, Err(PortError::Ambiguous(_))),
            "A78: DELETE receipt with {bad_pref} must be Ambiguous"
        );
    }

    // A82: outbound SetRoutePolicy with unresolved/foreign/empty/contradictory preferred_account_id fails BEFORE PUT.
    policy_puts.lock().unwrap().clear();
    for bad_outbound in ["my-proxy:foreign.json", "my-proxy:missing.json", "my-proxy:", "my-proxy:rev.json"] {
        assert!(
            matches!(
                claude_routing
                    .submit(
                        &guarded,
                        &RoutingCommand::SetRoutePolicy {
                            policy: RoutingPolicy { preferred_account_id: Some(bad_outbound.into()), ..RoutingPolicy::default() },
                        },
                    )
                    .await,
                Err(PortError::NotFound)
            ),
            "A82: outbound PUT with {bad_outbound} must fail with NotFound before mutating"
        );
    }
    assert!(policy_puts.lock().unwrap().is_empty(), "A82: rejected outbound preferences must send 0 PUTs");

    // A79: contradictory `provider: "claude", lane: "openai"` row must send 0 PUTs through BOTH claude AND opencode,
    // while legitimate Codex and Go rows remain admitted for OpenCode.
    let mut oc_guarded = intent("openai");
    oc_guarded.expected_revision = Some(5);
    assert!(matches!(
        claude_routing
            .submit(&guarded, &RoutingCommand::SetPoolOverride { account_id: Some("my-proxy:rev.json".into()), lane: None })
            .await,
        Err(PortError::Rejected { status: 400, .. })
    ));
    assert!(matches!(
        opencode_routing
            .submit(&oc_guarded, &RoutingCommand::SetPoolOverride { account_id: Some("openai:rev.json".into()), lane: None })
            .await,
        Err(PortError::NotFound)
    ));
    // A81: malformed explicit lane values (`17`, `"   "`) return 400 and send 0 PUTs.
    for bad_lane_acct in ["my-proxy:num-lane.json", "my-proxy:blank-lane.json"] {
        assert!(
            matches!(
                claude_routing
                    .submit(&guarded, &RoutingCommand::SetPoolOverride { account_id: Some(bad_lane_acct.into()), lane: None })
                    .await,
                Err(PortError::Rejected { status: 400, .. })
            ),
            "A81: malformed lane on {bad_lane_acct} must return 400"
        );
    }
    assert_eq!(override_puts.load(std::sync::atomic::Ordering::SeqCst), 0, "A79/A81: contradictory/malformed lanes must send 0 PUTs");

    // Codex and Go each switch through their own family on the same router.
    let ProviderDispatch::Completed { receipt } = opencode_routing
        .submit(&oc_guarded, &RoutingCommand::SetPoolOverride { account_id: Some("openai:foreign.json".into()), lane: None })
        .await
        .unwrap()
    else {
        panic!("expected Completed for legitimate codex row");
    };
    assert_eq!(receipt["lane"], "codex");
    let go = SpillwayProxyProvider::new("opencode-go", "OpenCode Go", "opencode-go", "router-1", &base, &token_path).unwrap();
    let mut go_intent = intent("opencode-go");
    go_intent.expected_revision = oc_guarded.expected_revision;
    let ProviderDispatch::Completed { receipt } = go
        .facets()
        .routing
        .unwrap()
        .submit(&go_intent, &RoutingCommand::SetPoolOverride { account_id: Some("opencode-go:go-ok.json".into()), lane: None })
        .await
        .unwrap()
    else {
        panic!("expected Completed for legitimate opencode-go row");
    };
    assert_eq!(receipt["lane"], "opencode-go");

    // A83: when /usage/windows returns 404, inventory fallback still resolves DELETE receipt AND round-trips outbound PUT.
    quota_404.store(true, std::sync::atomic::Ordering::SeqCst);
    *policy_reply.lock().unwrap() = json!({"strategy": "tier_ascending", "preferred_account_id": "raw-name-idx"});
    let ProviderDispatch::Completed { receipt } = claude_routing.submit(&guarded, &RoutingCommand::ResetRoutePolicy).await.unwrap() else {
        panic!("expected Completed on reset with quota 404 + inventory match");
    };
    assert_eq!(receipt["policy"]["preferred_account_id"], "my-proxy:name-only.json");

    policy_puts.lock().unwrap().clear();
    let ProviderDispatch::Completed { receipt } = claude_routing
        .submit(
            &guarded,
            &RoutingCommand::SetRoutePolicy {
                policy: RoutingPolicy { preferred_account_id: Some("my-proxy:name-only.json".into()), ..RoutingPolicy::default() },
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected Completed on PUT round-trip with quota 404 + inventory fallback");
    };
    assert_eq!(policy_puts.lock().unwrap()[0]["preferred_account_id"], "raw-name-idx", "A83: outbound PUT must send raw-name-idx");
    assert_eq!(receipt["policy"]["preferred_account_id"], "my-proxy:name-only.json");

    // A80: versioned v0 proxy returning matching X-Routing-Revision on /debug and /routing/strategy publishes routing_status.
    let v0 =
        SpillwayProxyProvider::new("native-v0", "Native v0", "claude", "router-1", &format!("{base}/v0/management"), &token_path).unwrap();
    let v0_ok = v0.collect().await.unwrap().unwrap();
    let v0_routing =
        v0_ok.routing_status.as_ref().expect("A80: matching v0 /debug and /routing/strategy revisions must emit routing_status");
    assert_eq!(v0_routing.revision, 9);
    assert_eq!(v0_routing.policy.strategy, RouteStrategy::FillFirst);
    assert!(!v0_routing.preferences_observed);

    // Mismatched /debug vs /routing/strategy revision on v0 withholds routing_status.
    v0_debug_rev.store(10, std::sync::atomic::Ordering::SeqCst);
    let v0_split = v0.collect().await.unwrap().unwrap();
    assert!(v0_split.routing_status.is_none(), "A80: mismatched v0 revisions must withhold routing_status");

    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a84_a85_a86_a87_a88_cross_endpoint_contradiction_shared_filename_collect_withhold_v0_debug_and_scope() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a84-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();

    let policy_get = std::sync::Arc::new(std::sync::Mutex::new(json!(RoutingPolicy::default())));
    let policy_get_srv = policy_get.clone();
    let policy_reply = std::sync::Arc::new(std::sync::Mutex::new(json!({
        "strategy": "tier_ascending",
        "preferred_account_id": "my-proxy:a.json"
    })));
    let policy_reply_srv = policy_reply.clone();
    let policy_puts = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let policy_puts_srv = policy_puts.clone();
    let v0_debug_mode = std::sync::Arc::new(std::sync::atomic::AtomicU8::new(0)); // 0=ok rev9, 1=null rev10, 2=badjson rev10
    let v0_debug_mode_srv = v0_debug_mode.clone();

    let usage_rev = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(5));
    let usage_rev_srv = usage_rev.clone();
    let (base, task) = serve(move |request, payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), policy_get_srv.lock().unwrap().clone()),
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("tier_ascending")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/credentials" => (
                200,
                String::new(),
                json!({"files": [
                    // A84: clean inventory row for `a.json`, contradicting usage's `lane: "openai"`
                    {"id": "a.json", "auth_index": "idx-a", "provider": "claude"},
                    // A85: two distinct IDs sharing the same filename `keys.json`
                    {"id": "keys.json#1", "name": "keys.json", "auth_index": "k1", "provider": "claude"},
                    {"id": "keys.json#2", "name": "keys.json", "auth_index": "k2", "provider": "claude"},
                    // A186: overlapping OpenCode/Codex row
                    {"id": "codex-a.json", "auth_index": "cx1", "provider": "codex", "lane": "codex"},
                ]}),
            ),
            "GET /v8/management/usage/windows" => {
                let rev = usage_rev_srv.load(std::sync::atomic::Ordering::SeqCst);
                (
                    200,
                    format!("X-Routing-Revision: {rev}\r\n"),
                    json!({"credentials": [
                        // A84 & A86: contradictory row for `a.json` marked preferred
                        {"id": "a.json", "auth_index": "idx-a", "provider": "claude", "lane": "opencode", "preferred": true},
                        {"id": "keys.json#1", "name": "keys.json", "auth_index": "k1", "provider": "claude"},
                        {"id": "keys.json#2", "name": "keys.json", "auth_index": "k2", "provider": "claude"},
                        {"id": "codex-a.json", "auth_index": "cx1", "provider": "codex", "lane": "codex"},
                    ]}),
                )
            }
            "PUT /v8/management/routing/policy" => {
                policy_puts_srv.lock().unwrap().push(payload);
                usage_rev_srv.store(6, std::sync::atomic::Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), policy_reply_srv.lock().unwrap().clone())
            }
            "DELETE /v8/management/routing/policy" => {
                usage_rev_srv.store(6, std::sync::atomic::Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), policy_reply_srv.lock().unwrap().clone())
            }
            "GET /v0/management/auth-files" => (200, String::new(), json!({"files": [{"id": "v0.json", "provider": "claude"}]})),
            "GET /v0/management/debug" => match v0_debug_mode_srv.load(std::sync::atomic::Ordering::SeqCst) {
                0 => (200, "X-Routing-Revision: 9\r\n".into(), json!({"debug": true})),
                1 => (200, "X-Routing-Revision: 10\r\n".into(), Value::Null),
                _ => (200, "X-Routing-Revision: 10\r\n".into(), json!("")),
            },
            "GET /v0/management/routing/strategy" => (200, "X-Routing-Revision: 9\r\n".into(), json!("fill_first")),
            _ => (404, String::new(), Value::Null),
        }
    })
    .await;

    let claude = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let routing = claude.facets().routing.unwrap();
    let mut guarded = intent("my-proxy");
    guarded.expected_revision = Some(5);

    // A84: conflicting usage row for `a.json` MUST stop outbound PUT even though inventory lists `a.json` cleanly.
    assert!(matches!(
        routing
            .submit(
                &guarded,
                &RoutingCommand::SetRoutePolicy {
                    policy: RoutingPolicy { preferred_account_id: Some("my-proxy:a.json".into()), ..RoutingPolicy::default() },
                },
            )
            .await,
        Err(PortError::NotFound)
    ));
    // A85: shared filename `keys.json` MUST fail outbound PUT before mutating.
    assert!(matches!(
        routing
            .submit(
                &guarded,
                &RoutingCommand::SetRoutePolicy {
                    policy: RoutingPolicy { preferred_account_id: Some("my-proxy:keys.json".into()), ..RoutingPolicy::default() },
                },
            )
            .await,
        Err(PortError::NotFound)
    ));
    assert!(policy_puts.lock().unwrap().is_empty(), "A84/A85: contradictory/ambiguous targets must send 0 PUTs");

    // A84 & A85: receipts naming `a.json` (contradictory) or `keys.json` (shared filename) MUST return Ambiguous.
    for bad in ["my-proxy:a.json", "a.json", "my-proxy:keys.json", "keys.json"] {
        *policy_reply.lock().unwrap() = json!({"strategy": "tier_ascending", "preferred_account_id": bad});
        assert!(
            matches!(
                routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await,
                Err(PortError::Ambiguous(_))
            ),
            "A84/A85: PUT receipt {bad} must be Ambiguous"
        );
        assert!(
            matches!(routing.submit(&guarded, &RoutingCommand::ResetRoutePolicy).await, Err(PortError::Ambiguous(_))),
            "A84/A85: DELETE receipt {bad} must be Ambiguous"
        );
    }

    // A85: unique canonical ID `keys.json#2` round-trips cleanly via `k2`.
    *policy_reply.lock().unwrap() = json!({"strategy": "tier_ascending", "preferred_account_id": "k2"});
    policy_puts.lock().unwrap().clear();
    let ProviderDispatch::Completed { receipt } = routing
        .submit(
            &guarded,
            &RoutingCommand::SetRoutePolicy {
                policy: RoutingPolicy { preferred_account_id: Some("my-proxy:keys.json#2".into()), ..RoutingPolicy::default() },
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected Completed for unique canonical keys.json#2");
    };
    assert_eq!(policy_puts.lock().unwrap()[0]["preferred_account_id"], "k2");
    assert_eq!(receipt["policy"]["preferred_account_id"], "my-proxy:keys.json#2");

    let mut legacy_policy = json!(RoutingPolicy::default());
    legacy_policy.as_object_mut().unwrap().remove("weekly_forecast_rescue");
    *policy_get.lock().unwrap() = legacy_policy.clone();
    usage_rev.store(5, std::sync::atomic::Ordering::SeqCst);
    let view = claude.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert!(!view.policy_verified());
    assert!(view.policy_verified_for(&ObservedPolicyField::LEGACY_WRITABLE));
    legacy_policy["strategy"] = json!("fill_first");
    *policy_reply.lock().unwrap() = legacy_policy;
    let mut policy = view.policy;
    policy.strategy = RouteStrategy::FillFirst;
    let mut enabled = policy.clone();
    enabled.weekly_forecast_rescue.enabled = true;
    let changing = ProviderIntent { require_rescue_confirmation: true, ..guarded.clone() };
    for policy in [enabled.clone(), policy] {
        assert!(matches!(routing.submit(&changing, &RoutingCommand::SetRoutePolicy { policy }).await, Err(PortError::Ambiguous(_))));
    }
    let command = RoutingCommand::SetRoutePolicy { policy: enabled };
    let ProviderDispatch::Completed { receipt } = routing.submit(&guarded, &command).await.unwrap() else {
        panic!("expected completed legacy policy edit");
    };
    assert_eq!(receipt["policy"]["strategy"], json!("fill_first"));
    assert!(receipt["policy"].get("weekly_forecast_rescue").is_none());
    assert_eq!(
        receipt["observed_policy_fields"],
        json!(ObservedPolicyField::LEGACY_WRITABLE.into_iter().collect::<std::collections::BTreeSet<_>>())
    );
    let live_policy = RoutingPolicy {
        strategy: RouteStrategy::FillFirst,
        weekly_forecast_rescue: contracts::providers::WeeklyForecastRescuePolicy { enabled: true, ..Default::default() },
        ..Default::default()
    };
    *policy_reply.lock().unwrap() = json!(live_policy);
    let omitted = RoutingCommand::SetRoutePolicy {
        policy: RoutingPolicy { strategy: RouteStrategy::FillFirst, omit_weekly_forecast_rescue: true, ..Default::default() },
    };
    let ProviderDispatch::Completed { receipt } = routing.submit(&guarded, &omitted).await.unwrap() else {
        panic!("expected completed policy edit with live rescue preserved");
    };
    assert!(policy_puts.lock().unwrap().last().unwrap().get("weekly_forecast_rescue").is_none());
    assert_eq!(receipt["policy"]["weekly_forecast_rescue"], json!(live_policy.weekly_forecast_rescue));
    *policy_reply.lock().unwrap() = json!(RoutingPolicy::default());
    assert!(matches!(routing.submit(&guarded, &command).await, Err(PortError::Ambiguous(_))));

    // A86 + A155 (part 1): collection with complete inventory and unresolvable `preferred_account_id`
    // never fabricates a Hub ID AND emits `unresolvable_policy_fields: {PreferredAccountId}` with
    // `policy_revision: None` so Hub actively invalidates any previously certified same-revision policy.
    usage_rev.store(5, std::sync::atomic::Ordering::SeqCst);
    *policy_get.lock().unwrap() = json!({"strategy": "tier_ascending", "preferred_account_id": "foreign.json"});
    let unverified = claude.collect().await.unwrap().unwrap();
    let unverified_rs = unverified.routing_status.as_ref().expect("A155: confirmed non-resolution emits invalidation evidence");
    assert_eq!(unverified_rs.policy.preferred_account_id, None, "A86: never fabricate Hub ID for foreign preferred_account_id");
    assert_eq!(unverified_rs.policy_revision, None, "A155: unresolvable preferred_account_id must withhold policy_revision");
    assert!(!unverified_rs.policy_verified(), "A155: unresolvable preferred_account_id must not verify policy");
    assert_eq!(
        unverified_rs.unresolvable_policy_fields,
        std::collections::BTreeSet::from([ObservedPolicyField::PreferredAccountId]),
        "A155: must report PreferredAccountId in unresolvable_policy_fields"
    );

    // A165 + A175: a valid, unambiguous preference belonging to a sibling family (`claude`) —
    // whether raw (`k2`) or sibling-provider-ID-qualified (`my-proxy:keys.json#2`) — observed by
    // another family (`opencode`) on the same shared router MUST withhold `PreferredAccountId`
    // locally WITHOUT emitting `unresolvable_policy_fields` (never invalidating Claude), while
    // `claude` itself resolves `my-proxy:keys.json#2` cleanly and an unknown prefix invalidates.
    let opencode = SpillwayProxyProvider::new("my-opencode", "OpenAI", "openai", "router-1", &base, &token_path)
        .unwrap()
        .with_sibling_provider("my-proxy", "claude");
    for shared_pref in ["k2", "my-proxy:keys.json#2"] {
        *policy_get.lock().unwrap() = json!(RoutingPolicy {
            strategy: RouteStrategy::TierAscending,
            preferred_account_id: Some(shared_pref.into()),
            ..RoutingPolicy::default()
        });
        let claude_ok = claude.collect().await.unwrap().unwrap();
        let claude_rs = claude_ok.routing_status.as_ref().unwrap();
        assert_eq!(
            claude_rs.policy.preferred_account_id.as_deref(),
            Some("my-proxy:keys.json#2"),
            "A175: owning collector must resolve {shared_pref}"
        );
        assert_eq!(claude_rs.policy_revision, Some(5));
        let oc_foreign = opencode.collect().await.unwrap().unwrap();
        let oc_rs = oc_foreign.routing_status.as_ref().expect("A165/A175: sibling family emits partial routing_status");
        assert_eq!(oc_rs.policy.preferred_account_id, None, "A165/A175: must not fabricate local ID for foreign {shared_pref}");
        assert_eq!(oc_rs.policy_revision, None, "A165/A175: partial sibling observation does not certify full policy_revision");
        assert!(
            oc_rs.unresolvable_policy_fields.is_empty(),
            "A165/A175: valid foreign preference {shared_pref} must NOT emit unresolvable_policy_fields, got {:?}",
            oc_rs.unresolvable_policy_fields
        );
        assert!(
            !oc_rs.observed_policy_fields.as_ref().unwrap().contains(&ObservedPolicyField::PreferredAccountId),
            "A165/A175: foreign preference {shared_pref} must be excluded from observed_policy_fields"
        );
    }
    *policy_get.lock().unwrap() = json!({"strategy": "tier_ascending", "preferred_account_id": "unknown-proxy:keys.json#2"});
    let oc_unknown = opencode.collect().await.unwrap().unwrap();
    let oc_unknown_rs = oc_unknown.routing_status.as_ref().unwrap();
    assert_eq!(
        oc_unknown_rs.unresolvable_policy_fields,
        std::collections::BTreeSet::from([ObservedPolicyField::PreferredAccountId]),
        "A175: unknown sibling prefix must emit unresolvable_policy_fields"
    );

    // A186 (part 1): configured sibling ID (`my-codex -> codex`) takes precedence over overlapping
    // OpenCode/Codex family membership so `my-codex:codex-a.json` withholds cleanly on OpenCode
    // without invalidating `my-codex`.
    let codex_sib = SpillwayProxyProvider::new("my-codex", "Codex", "codex", "router-1", &base, &token_path).unwrap();
    let oc_with_codex = SpillwayProxyProvider::new("my-opencode", "OpenAI", "openai", "router-1", &base, &token_path)
        .unwrap()
        .with_sibling_provider("my-codex", "codex");
    *policy_get.lock().unwrap() = json!(RoutingPolicy {
        strategy: RouteStrategy::TierAscending,
        preferred_account_id: Some("my-codex:codex-a.json".into()),
        ..RoutingPolicy::default()
    });
    let codex_ok = codex_sib.collect().await.unwrap().unwrap();
    assert_eq!(codex_ok.routing_status.as_ref().unwrap().policy.preferred_account_id.as_deref(), Some("my-codex:codex-a.json"));
    assert_eq!(codex_ok.routing_status.as_ref().unwrap().policy_revision, Some(5));
    let oc_overlap = oc_with_codex.collect().await.unwrap().unwrap();
    let oc_overlap_rs = oc_overlap.routing_status.as_ref().unwrap();
    assert!(
        oc_overlap_rs.unresolvable_policy_fields.is_empty(),
        "A186: configured sibling prefix my-codex must take precedence over overlapping OpenCode family"
    );
    assert_eq!(oc_overlap_rs.policy.preferred_account_id, None);
    // A186 (part 2): with an empty sibling map, an unconfigured `claude:` prefix MUST NOT be
    // inferred as a valid foreign provider ID solely because a row declares family `claude`.
    let oc_empty_sibs = SpillwayProxyProvider::new("my-opencode", "OpenAI", "openai", "router-1", &base, &token_path).unwrap();
    *policy_get.lock().unwrap() = json!(RoutingPolicy {
        strategy: RouteStrategy::TierAscending,
        preferred_account_id: Some("claude:keys.json#2".into()),
        ..RoutingPolicy::default()
    });
    let oc_inferred = oc_empty_sibs.collect().await.unwrap().unwrap();
    assert_eq!(
        oc_inferred.routing_status.as_ref().unwrap().unresolvable_policy_fields,
        std::collections::BTreeSet::from([ObservedPolicyField::PreferredAccountId]),
        "A186: unconfigured prefix with empty sibling map must NOT be inferred from raw family name"
    );

    // A86 (part 2): collection with contradictory `provider: "claude", lane: "openai", preferred: true` row
    // must NOT populate `applied_preferred_by_lane["opencode-go"]` and must mark `preferences_observed = false`.
    *policy_get.lock().unwrap() = json!(RoutingPolicy::default());
    let conflicted = claude.collect().await.unwrap().unwrap();
    let conflicted_routing = conflicted.routing_status.as_ref().unwrap();
    assert!(!conflicted_routing.preferences_observed, "A86: conflicting account lane must mark preferences_observed = false");
    assert!(
        conflicted_routing.policy.applied_preferred_by_lane.is_empty(),
        "A86: contradictory row must not populate applied_preferred_by_lane"
    );

    // A88 (collector side) + A87 (v0 /debug null body revision mismatch):
    let v0 =
        SpillwayProxyProvider::new("native-v0", "Native v0", "claude", "router-1", &format!("{base}/v0/management"), &token_path).unwrap();
    let v0_ok = v0.collect().await.unwrap().unwrap();
    let v0_routing = v0_ok.routing_status.as_ref().unwrap();
    assert_eq!(v0_routing.revision, 9);
    assert_eq!(v0_routing.policy.strategy, RouteStrategy::FillFirst);
    assert_eq!(
        v0_routing.observed_policy_fields,
        Some([ObservedPolicyField::Strategy].into_iter().collect()),
        "A88: v0 only observes strategy"
    );
    assert!(!v0_routing.rolling_starter_observed, "A88: v0 never observes rolling_starter");
    assert!(!v0_routing.preferences_observed);

    // A87: /debug 200 with JSON null at rev 10 vs /routing/strategy at rev 9 must withhold routing_status.
    v0_debug_mode.store(1, std::sync::atomic::Ordering::SeqCst);
    let v0_null = v0.collect().await.unwrap().unwrap();
    assert!(v0_null.routing_status.is_none(), "A87: null /debug body at mismatched revision must withhold routing_status");

    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a89_a90_a91_a93_bidirectional_wire_closure_cross_endpoint_pref_sparse_config_and_grant_admission() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a89-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();

    // A89 + A93 server
    let policy_puts = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let policy_puts_srv = policy_puts.clone();
    let (base, task) = serve(move |request, payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("tier_ascending")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/credentials" => (
                200,
                String::new(),
                json!({"files": [
                    // A89 case 1: two accounts sharing the same wire auth_index `shared-k`
                    {"id": "a.json", "auth_index": "shared-k", "provider": "claude"},
                    {"id": "b.json", "auth_index": "shared-k", "provider": "claude"},
                    // A89 case 2: contradictory lane on `c.json` WITHOUT `k-c`
                    {"id": "c.json", "provider": "claude", "lane": "opencode"},
                    // A93: clean inventory row for `grant-bad.json`
                    {"id": "grant-bad.json", "provider": "claude"},
                ]}),
            ),
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"credentials": [
                    {"id": "a.json", "auth_index": "shared-k", "provider": "claude"},
                    {"id": "b.json", "auth_index": "shared-k", "provider": "claude"},
                    // A89 case 2: usage row with `k-c` looks clean on its own
                    {"id": "c.json", "auth_index": "k-c", "provider": "claude"},
                    // A93: contradictory quota row carrying a reset grant
                    {
                        "id": "grant-bad.json",
                        "auth_index": "gb-k",
                        "provider": "claude",
                        "lane": "opencode",
                        "reset_credits": {"available": 1, "grants": [{"id": "g1", "available": 1, "applicable": 1, "clears": ["five_hour"]}]}
                    }
                ]}),
            ),
            "PUT /v8/management/routing/policy" => {
                policy_puts_srv.lock().unwrap().push(payload);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"strategy": "tier_ascending", "preferred_account_id": "k-c"}))
            }
            "DELETE /v8/management/routing/policy" => {
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"strategy": "tier_ascending", "preferred_account_id": "k-c"}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let claude = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let routing = claude.facets().routing.unwrap();
    let mut guarded = intent("my-proxy");
    guarded.expected_revision = Some(5);

    // A89 (outbound collision): `a.json` translates to `shared-k`, which collides with `b.json` -> MUST send 0 PUTs.
    assert!(matches!(
        routing
            .submit(
                &guarded,
                &RoutingCommand::SetRoutePolicy {
                    policy: RoutingPolicy { preferred_account_id: Some("my-proxy:a.json".into()), ..RoutingPolicy::default() },
                },
            )
            .await,
        Err(PortError::NotFound)
    ));
    assert!(policy_puts.lock().unwrap().is_empty(), "A89: outbound auth_index collision must send 0 PUTs");

    // A89 (receipt closure): receipt naming `k-c` must detect contradictory inventory row for `c.json` even without `k-c`.
    assert!(matches!(
        routing.submit(&guarded, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await,
        Err(PortError::Ambiguous(_))
    ));
    assert!(matches!(routing.submit(&guarded, &RoutingCommand::ResetRoutePolicy).await, Err(PortError::Ambiguous(_))));

    // A93: rejected contradictory quota row must NOT publish reset grants even with clean inventory.
    let batch = claude.collect().await.unwrap().unwrap();
    assert!(batch.reset_grants.is_empty(), "A93: rejected quota row must not publish reset grants");
    task.abort();

    // A90 + A91 server: cross-endpoint foreign row conflict vs unrelated foreign account + sparse /config
    let conflict_inv = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let conflict_inv_srv = conflict_inv.clone();
    let (base2, task2) = serve(move |request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/credentials" => {
                let cross_provider = if conflict_inv_srv.load(std::sync::atomic::Ordering::SeqCst) { "codex" } else { "claude" };
                (
                    200,
                    String::new(),
                    json!({"files": [
                        {"id": "cross.json", "auth_index": "cross-k", "provider": cross_provider},
                        {"id": "unrelated.json", "auth_index": "u-k", "provider": "codex"},
                    ]}),
                )
            }
            "GET /v8/management/usage/windows" => (
                200,
                String::new(),
                json!({"credentials": [
                    {"id": "cross.json", "auth_index": "cross-k", "provider": "claude", "preferred": true},
                    {"id": "unrelated.json", "auth_index": "u-k", "provider": "codex"},
                ]}),
            ),
            // A91: sparse /config with ONLY strategy (no session-affinity, no prefer-auth-kind)
            "GET /v8/management/config" => (200, String::new(), json!({"routing": {"strategy": "round-robin"}})),
            "GET /v8/management/config/routing/strategy" => (200, String::new(), json!("round-robin")),
            _ => (404, String::new(), Value::Null),
        }
    })
    .await;

    let claude2 = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base2, &token_path).unwrap();
    // A90 (conflict): inventory says `cross.json` is codex while usage says claude+preferred -> withhold preference.
    let conflicted = claude2.collect().await.unwrap().unwrap();
    let cr = conflicted.routing_status.as_ref().unwrap();
    assert!(!cr.preferences_observed, "A90: cross-endpoint foreign conflict must suppress preferences_observed");
    assert!(cr.policy.applied_preferred_by_lane.is_empty(), "A90: conflicting account must not populate applied_preferred_by_lane");
    // A91: sparse /config observed ONLY strategy (NOT session_affinity_secs or api_key_order).
    assert_eq!(
        cr.observed_policy_fields,
        Some([ObservedPolicyField::Strategy].into_iter().collect()),
        "A91: sparse /config must record only Strategy as observed"
    );

    // A90 (unrelated foreign account): consistent `cross.json` alongside unrelated `unrelated.json` (codex)
    // MUST still publish `preferences_observed = true` and `applied_preferred_by_lane["claude"]`.
    conflict_inv.store(false, std::sync::atomic::Ordering::SeqCst);
    let clean = claude2.collect().await.unwrap().unwrap();
    let clr = clean.routing_status.as_ref().unwrap();
    assert!(clr.preferences_observed, "A90: unrelated foreign account must not suppress preference observation");
    assert_eq!(clr.policy.applied_preferred_by_lane.get("claude").map(String::as_str), Some("my-proxy:cross.json"));

    task2.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a96_a98_a99_a100_a102_a108_a109_a110_a111_a112_isolated_adapter_guards() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a96-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();

    // A98 + A109 (isolated clean fixture: NO colliding accounts).
    // When `/credentials` returns 503, `SetRoutePolicy` stops before PUT, `ResetRoutePolicy`
    // returns Ambiguous, and `collect()` withholds preferences / clears `account.is_preferred`.
    let inv_503 = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let inv_503_srv = inv_503.clone();
    let policy_pref = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let policy_pref_srv = policy_pref.clone();
    let mutations_a98 = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mutations_a98_srv = mutations_a98.clone();

    let (base_a98, task_a98) = serve(move |request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => {
                let mut pol = RoutingPolicy::default();
                if policy_pref_srv.load(std::sync::atomic::Ordering::SeqCst) {
                    pol.preferred_account_id = Some("solo-k".into());
                }
                (200, "X-Routing-Revision: 5\r\n".into(), json!(pol))
            }
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("tier_ascending")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/credentials" => {
                if inv_503_srv.load(std::sync::atomic::Ordering::SeqCst) {
                    return (503, String::new(), json!({"error": "inventory temporarily unavailable"}));
                }
                (
                    200,
                    String::new(),
                    json!({"files": [
                        {"id": "solo.json", "auth_index": "solo-k", "provider": "claude"},
                        {"name": "name-only.json", "auth_index": "no-k", "provider": "claude"},
                    ]}),
                )
            }
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"credentials": [
                    {"id": "solo.json", "auth_index": "solo-k", "provider": "claude", "preferred": true},
                    {
                        "name": "name-only.json",
                        "auth_index": "no-k",
                        "provider": "claude",
                        "preferred": false,
                        "reset_credits": {
                            "available": 2,
                            "grants": [
                                {"id": "ng1", "available": 1, "applicable": 1, "clears": ["five_hour"]},
                                {"id": "ng2", "available": 1, "applicable": 1, "clears": ["weekly"]}
                            ]
                        }
                    }
                ]}),
            ),
            "DELETE /v8/management/routing/policy" => {
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"strategy": "tier_ascending", "preferred_account_id": "solo-k"}))
            }
            "PUT /v8/management/routing/policy" => {
                mutations_a98_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"status": "ok"}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let claude_a98 = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base_a98, &token_path).unwrap();
    let routing_a98 = claude_a98.facets().routing.unwrap();
    let mut guarded = intent("my-proxy");
    guarded.expected_revision = Some(5);

    // A98: transient 503 on /credentials must STOP outbound SetRoutePolicy BEFORE PUT (0 mutations).
    assert!(matches!(
        routing_a98
            .submit(
                &guarded,
                &RoutingCommand::SetRoutePolicy {
                    policy: RoutingPolicy { preferred_account_id: Some("my-proxy:solo.json".into()), ..RoutingPolicy::default() },
                },
            )
            .await,
        Err(PortError::Rejected { status: 503, .. })
    ));
    assert_eq!(mutations_a98.load(std::sync::atomic::Ordering::SeqCst), 0, "A98: transient inventory 503 must stop PUT");

    // A98: transient 503 on /credentials after DELETE /routing/policy must return Ambiguous.
    assert!(matches!(routing_a98.submit(&guarded, &RoutingCommand::ResetRoutePolicy).await, Err(PortError::Ambiguous(_))));

    // A98 (isolated): transient 503 on /credentials during collect() suppresses preferences_observed
    // AND clears account-level `is_preferred` (A109).
    let degraded = claude_a98.collect().await.unwrap().unwrap();
    let dr = degraded.routing_status.as_ref().unwrap();
    assert!(!dr.preferences_observed, "A98: transient /credentials 503 must suppress preferences_observed");
    assert!(dr.policy.applied_preferred_by_lane.is_empty());
    assert!(degraded.accounts.iter().all(|a| !a.is_preferred), "A109: unobserved preferences must clear account.is_preferred");

    // A109 (withheld routing_status on first ingest): non-null `policy.preferred_account_id` + 503
    // `/credentials` withholds `routing_status` AND MUST clear `account.is_preferred` on all rows.
    policy_pref.store(true, std::sync::atomic::Ordering::SeqCst);
    let withheld = claude_a98.collect().await.unwrap().unwrap();
    assert!(withheld.routing_status.is_none(), "A109: unverifiable policy preference must withhold routing_status");
    assert!(withheld.accounts.iter().all(|a| !a.is_preferred), "A109: withheld routing_status must clear account.is_preferred");

    // A102: when /credentials recovers, clean fixture emits BOTH grants on name-only row and observes preference.
    inv_503.store(false, std::sync::atomic::Ordering::SeqCst);
    let healthy = claude_a98.collect().await.unwrap().unwrap();
    assert!(healthy.routing_status.as_ref().unwrap().preferences_observed);
    assert!(healthy.accounts.iter().any(|a| a.id == "my-proxy:solo.json" && a.is_preferred));
    let name_grants: Vec<&str> =
        healthy.reset_grants.iter().filter(|(acct, _)| acct == "my-proxy:name-only.json").map(|(_, g)| g.grant_id.as_str()).collect();
    assert_eq!(name_grants, vec!["ng1", "ng2"], "A102: both grants on name-only row must survive extraction");
    task_a98.abort();

    // A99 (isolated clean fixture: NO colliding accounts — ONLY an unidentifiable preferred row alongside a clean row).
    let (base_a99, task_a99) = serve(|request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("tier_ascending")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/credentials" => {
                (200, String::new(), json!({"files": [{"id": "solo.json", "auth_index": "solo-k", "provider": "claude"}]}))
            }
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"credentials": [
                    {"id": "solo.json", "auth_index": "solo-k", "provider": "claude"},
                    {"provider": "claude", "preferred": true}
                ]}),
            ),
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let claude_a99 = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base_a99, &token_path).unwrap();
    let anon_batch = claude_a99.collect().await.unwrap().unwrap();
    let ar = anon_batch.routing_status.as_ref().unwrap();
    assert!(!ar.preferences_observed, "A99/A112: unidentifiable preferred row alone must withhold preferences_observed");
    assert!(ar.policy.applied_preferred_by_lane.is_empty());
    task_a99.abort();

    // A100 + A110 (split cross-endpoint collision: `/usage/windows` has ONLY `a.json -> shared-k`,
    // `/credentials` has ONLY `b.json -> shared-k`).
    // SetPoolOverride, ClaimResetGrant, AND unscoped RefreshQuota MUST all reject 409 with 0 mutations!
    let mutations_a100 = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mutations_a100_srv = mutations_a100.clone();
    let (base_a100, task_a100) = serve(move |request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/credentials" => {
                (200, String::new(), json!({"files": [{"id": "b.json", "auth_index": "shared-k", "provider": "claude"}]}))
            }
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"credentials": [{
                    "id": "a.json",
                    "auth_index": "shared-k",
                    "provider": "claude",
                    "reset_credits": {"available": 1, "grants": [{"id": "g1", "available": 1, "applicable": 1, "clears": ["five_hour"]}]}
                }]}),
            ),
            "PUT /v8/management/routing/preferred-auth"
            | "POST /v8/management/usage/reset-credit"
            | "POST /v8/management/usage/refresh" => {
                mutations_a100_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"status": "ok"}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let claude_a100 = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base_a100, &token_path).unwrap();
    let routing_a100 = claude_a100.facets().routing.unwrap();
    let quota_a100 = claude_a100.facets().quota.unwrap();
    assert!(matches!(
        routing_a100.submit(&guarded, &RoutingCommand::SetPoolOverride { account_id: Some("my-proxy:a.json".into()), lane: None }).await,
        Err(PortError::Rejected { status: 409, .. })
    ));
    assert!(matches!(
        quota_a100.submit(&guarded, &QuotaCommand::ClaimResetGrant { account_id: "my-proxy:a.json".into(), grant_id: "g1".into() }).await,
        Err(PortError::Rejected { status: 409, .. })
    ));
    assert!(matches!(
        quota_a100.submit(&guarded, &QuotaCommand::RefreshQuota { account_id: None }).await,
        Err(PortError::Rejected { status: 409, .. })
    ));
    assert_eq!(
        mutations_a100.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "A100/A110/A112: split cross-endpoint collision must send 0 mutations"
    );
    task_a100.abort();

    // A108 + A123: SetRoutePolicy MUST re-verify the echoed `preferred_account_id` against fresh,
    // generation-matched post-write evidence rather than reusing pre-write cached usage/files.
    // Phase 1: during PUT (rev 5 -> 6), `k1` is reassigned from `a.json` to `b.json` at rev 6 -> resolves `my-proxy:b.json`.
    // Phase 2: post-PUT `/usage/windows` lags at rev 5 (mismatched generation!) -> returns `Err(PortError::Ambiguous(_))`.
    // Phase 3: during PUT, `/credentials` flips to 503 -> returns `Err(PortError::Ambiguous(_))`.
    let put_phase = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let put_phase_srv = put_phase.clone();
    let post_put_503 = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let post_put_503_srv = post_put_503.clone();
    let stale_post_rev = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stale_post_rev_srv = stale_post_rev.clone();
    let (base_a108, task_a108) = serve(move |request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        let phase = put_phase_srv.load(std::sync::atomic::Ordering::SeqCst);
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/credentials" => {
                if phase >= 1 && post_put_503_srv.load(std::sync::atomic::Ordering::SeqCst) {
                    return (503, String::new(), json!({"error": "post-put inventory failure"}));
                }
                let id = if phase == 0 { "a.json" } else { "b.json" };
                (200, String::new(), json!({"files": [{"id": id, "auth_index": "k1", "provider": "claude"}]}))
            }
            "GET /v8/management/usage/windows" => {
                let id = if phase == 0 { "a.json" } else { "b.json" };
                let u_rev = if phase == 0 || stale_post_rev_srv.load(std::sync::atomic::Ordering::SeqCst) { 5 } else { 6 };
                (
                    200,
                    format!("X-Routing-Revision: {u_rev}\r\n"),
                    json!({"credentials": [{"id": id, "auth_index": "k1", "provider": "claude"}]}),
                )
            }
            "PUT /v8/management/routing/policy" | "DELETE /v8/management/routing/policy" => {
                put_phase_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"strategy": "tier_ascending", "preferred_account_id": "k1"}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let claude_a108 = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base_a108, &token_path).unwrap();
    let routing_a108 = claude_a108.facets().routing.unwrap();
    let ProviderDispatch::Completed { receipt: a108_receipt } = routing_a108
        .submit(
            &guarded,
            &RoutingCommand::SetRoutePolicy {
                policy: RoutingPolicy { preferred_account_id: Some("my-proxy:a.json".into()), ..RoutingPolicy::default() },
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected Completed when post-PUT reassignment resolves cleanly at matching revision 6");
    };
    assert_eq!(
        a108_receipt["policy"]["preferred_account_id"], "my-proxy:b.json",
        "A108/A123: post-PUT verification at matching rev 6 must resolve fresh mapping `b.json`"
    );
    // A123: lagging post-PUT usage revision (5 != 6) MUST return Ambiguous on BOTH SetRoutePolicy and ResetRoutePolicy!
    put_phase.store(0, std::sync::atomic::Ordering::SeqCst);
    stale_post_rev.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(
        matches!(
            routing_a108
                .submit(
                    &guarded,
                    &RoutingCommand::SetRoutePolicy {
                        policy: RoutingPolicy { preferred_account_id: Some("my-proxy:a.json".into()), ..RoutingPolicy::default() },
                    },
                )
                .await,
            Err(PortError::Ambiguous(_))
        ),
        "A123: mismatched post-PUT usage revision (5 != 6) must return Ambiguous"
    );
    put_phase.store(0, std::sync::atomic::Ordering::SeqCst);
    assert!(
        matches!(routing_a108.submit(&guarded, &RoutingCommand::ResetRoutePolicy).await, Err(PortError::Ambiguous(_))),
        "A123: mismatched post-DELETE usage revision (5 != 6) must return Ambiguous"
    );
    // A124: outbound policy selection MUST reject a raw auth_index (`my-proxy:k1`) disguised as a Hub ID!
    put_phase.store(0, std::sync::atomic::Ordering::SeqCst);
    stale_post_rev.store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(
        matches!(
            routing_a108
                .submit(
                    &guarded,
                    &RoutingCommand::SetRoutePolicy {
                        policy: RoutingPolicy { preferred_account_id: Some("my-proxy:k1".into()), ..RoutingPolicy::default() },
                    },
                )
                .await,
            Err(PortError::NotFound)
        ),
        "A124: outbound SetRoutePolicy must reject raw auth_index `my-proxy:k1`"
    );
    assert_eq!(put_phase.load(std::sync::atomic::Ordering::SeqCst), 0, "A124: rejected auth_index must send 0 PUTs");
    // Reset to phase 0 and enable post-PUT 503 failure.
    put_phase.store(0, std::sync::atomic::Ordering::SeqCst);
    post_put_503.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(
        matches!(
            routing_a108
                .submit(
                    &guarded,
                    &RoutingCommand::SetRoutePolicy {
                        policy: RoutingPolicy { preferred_account_id: Some("my-proxy:a.json".into()), ..RoutingPolicy::default() },
                    },
                )
                .await,
            Err(PortError::Ambiguous(_))
        ),
        "A108: post-PUT /credentials 503 must return Ambiguous instead of reusing pre-PUT cache"
    );
    task_a108.abort();

    // A111: Cross-endpoint lane contradiction on OpenCode (`codex` in `/usage/windows` vs `opencode-go`
    // in `/credentials` for the same account) MUST reject `SetPoolOverride` with 409 (0 PUTs) and
    // suppress `preferences_observed` / `account.is_preferred` in `collect()`.
    let mutations_a111 = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mutations_a111_srv = mutations_a111.clone();
    let (base_a111, task_a111) = serve(move |request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("tier_ascending")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/credentials" => (
                200,
                String::new(),
                json!({"files": [{"id": "oc.json", "auth_index": "oc-k", "provider": "openai", "lane": "opencode-go"}]}),
            ),
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"credentials": [{"id": "oc.json", "auth_index": "oc-k", "provider": "openai", "lane": "codex", "preferred": true}]}),
            ),
            "PUT /v8/management/routing/preferred-auth" => {
                mutations_a111_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"status": "ok"}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let oc_a111 = SpillwayProxyProvider::new("my-proxy", "Spillway", "openai", "router-1", &base_a111, &token_path).unwrap();
    assert!(matches!(
        oc_a111
            .facets()
            .routing
            .unwrap()
            .submit(&guarded, &RoutingCommand::SetPoolOverride { account_id: Some("my-proxy:oc.json".into()), lane: Some("codex".into()) })
            .await,
        Err(PortError::Rejected { status: 409, .. })
    ));
    assert_eq!(mutations_a111.load(std::sync::atomic::Ordering::SeqCst), 0, "A111: cross-endpoint lane contradiction must send 0 PUTs");
    let oc_batch = oc_a111.collect().await.unwrap().unwrap();
    assert!(!oc_batch.routing_status.as_ref().unwrap().preferences_observed, "A111: contradictory lane must suppress preferences_observed");
    assert!(oc_batch.accounts.iter().all(|a| !a.is_preferred), "A111: contradictory lane must not leak is_preferred");
    task_a111.abort();

    // A96: v8 fallback PATCH /config/routing and v0 PUT /routing/strategy report exact `observed_policy_fields`.
    let (patch_base, patch_task) = serve(|request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" | "PUT /v8/management/routing/policy" => (404, String::new(), Value::Null),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({"routing": {}})),
            "PATCH /v8/management/config/routing" => (200, "X-Routing-Revision: 6\r\n".into(), json!({"status": "ok"})),
            "PUT /v0/management/routing/strategy" => (200, String::new(), json!({"status": "ok"})),
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let fallback_v8 = SpillwayProxyProvider::new("fb", "FB", "claude", "router-1", &patch_base, &token_path).unwrap();
    let mut g5 = intent("fb");
    g5.expected_revision = Some(5);
    let ProviderDispatch::Completed { receipt } = fallback_v8
        .facets()
        .routing
        .unwrap()
        .submit(
            &g5,
            &RoutingCommand::SetRoutePolicy {
                policy: RoutingPolicy {
                    strategy: RouteStrategy::FillFirst,
                    session_affinity_secs: 0,
                    api_key_order: ApiKeyOrder::KeysFirst,
                    ..RoutingPolicy::default()
                },
            },
        )
        .await
        .unwrap()
    else {
        panic!("expected Completed for v8 fallback PATCH");
    };
    assert_eq!(receipt["revision"], 6);
    assert_eq!(receipt["observed_policy_fields"], json!(["strategy", "session_affinity_secs", "api_key_order"]));

    let fallback_v0 =
        SpillwayProxyProvider::new("fb0", "FB0", "claude", "router-1", &format!("{patch_base}/v0/management"), &token_path).unwrap();
    let ProviderDispatch::Completed { receipt } = fallback_v0
        .facets()
        .routing
        .unwrap()
        .submit(
            &intent("fb0"),
            &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy { strategy: RouteStrategy::FillFirst, ..RoutingPolicy::default() } },
        )
        .await
        .unwrap()
    else {
        panic!("expected Completed for v0 strategy PUT");
    };
    assert_eq!(receipt["observed_policy_fields"], json!(["strategy"]));

    patch_task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a125_a126_a127_a128_multi_account_file_bulk_refresh_and_duplicate_preference() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a125-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();

    // A125: multi-account credential file `keys.json` (`keys.json#1` and `keys.json#2`).
    let patches = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let patches_srv = patches.clone();
    let deletes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let deletes_srv = deletes.clone();
    let (base_a125, task_a125) = serve(move |request, payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/credentials" | "GET /v0/management/auth-files" => (
                200,
                String::new(),
                json!({"files": [
                    {"id": "keys.json#1", "name": "keys.json", "auth_index": "k1", "provider": "claude"},
                    {"id": "keys.json#2", "name": "keys.json", "auth_index": "k2", "provider": "claude"},
                ]}),
            ),
            "PATCH /v8/management/credentials/fields" | "PATCH /v0/management/auth-files/fields" => {
                patches_srv.lock().unwrap().push(payload);
                (200, String::new(), json!({"status": "ok"}))
            }
            r if r.starts_with("DELETE ") => {
                deletes_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, String::new(), json!({"status": "ok"}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let v8 = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base_a125, &token_path).unwrap();
    let v0 =
        SpillwayProxyProvider::new("my-v0", "Spillway", "claude", "router-1", &format!("{base_a125}/v0/management"), &token_path).unwrap();
    let op = intent("my-proxy");
    v8.facets()
        .accounts
        .unwrap()
        .submit(
            &op,
            &AccountCommand::SetCapacity {
                account_id: "my-proxy:keys.json#2".into(),
                plan: Some("pro".into()),
                tier_multiplier: Some(1.0),
            },
        )
        .await
        .unwrap();
    let sent = patches.lock().unwrap().clone();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["account_id"], "keys.json#2", "A125: shared file mutation must address account_id");
    assert!(sent[0].get("name").is_none(), "A125: shared file mutation must NOT send bare filename");
    assert!(
        matches!(
            v8.facets()
                .credentials
                .unwrap()
                .submit(&op, &CredentialCommand::RemoveLogin { account_id: "my-proxy:keys.json#2".into() })
                .await,
            Err(PortError::Rejected { status: 409, .. })
        ),
        "A125: RemoveLogin on multi-account file must reject 409"
    );
    assert_eq!(deletes.load(std::sync::atomic::Ordering::SeqCst), 0, "A125: multi-account RemoveLogin must send 0 DELETEs");
    assert!(
        matches!(
            v0.facets()
                .accounts
                .unwrap()
                .submit(&intent("my-v0"), &AccountCommand::SetNote { account_id: "my-v0:keys.json#2".into(), note: Some("test".into()) },)
                .await,
            Err(PortError::Rejected { status: 409, .. })
        ),
        "A125: v0 file-only proxy must reject multi-account file edit with 409"
    );
    assert_eq!(patches.lock().unwrap().len(), 1, "A125: rejected v0 edit must send 0 PATCHes");
    task_a125.abort();

    // A126 + A127 + A128: bulk refresh missing-index conflict, partial refresh app-level error, duplicate preferred rows.
    let mode = std::sync::Arc::new(std::sync::atomic::AtomicU8::new(0)); // 0=A126, 1=A127, 2=A128
    let mode_srv = mode.clone();
    let refresh_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let refresh_calls_srv = refresh_calls.clone();
    let (base_a126, task_a126) = serve(move |request, payload| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        let m = mode_srv.load(std::sync::atomic::Ordering::SeqCst);
        match route.as_str() {
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("tier_ascending")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/credentials" => match m {
                0 => (
                    200,
                    String::new(),
                    json!({"files": [
                        {"id": "ok.json", "auth_index": "ok-k", "provider": "claude"},
                        // Conflicting auth_index mapping for `missing.json`!
                        {"id": "missing.json", "auth_index": "m-k1", "provider": "claude"},
                        {"id": "missing.json", "auth_index": "m-k2", "provider": "claude"},
                    ]}),
                ),
                _ => (
                    200,
                    String::new(),
                    json!({"files": [
                        {"id": "a.json", "auth_index": "k1", "provider": "claude"},
                        {"id": "b.json", "auth_index": "k2", "provider": "claude"},
                    ]}),
                ),
            },
            "GET /v8/management/usage/windows" => match m {
                0 => (
                    200,
                    "X-Routing-Revision: 5\r\n".into(),
                    json!({"credentials": [
                        {"id": "ok.json", "auth_index": "ok-k", "provider": "claude"},
                        // Eligible subscription row WITHOUT auth_index — must still be validated!
                        {"id": "missing.json", "provider": "claude"},
                    ]}),
                ),
                1 => (
                    200,
                    "X-Routing-Revision: 5\r\n".into(),
                    json!({"credentials": [
                        {"id": "a.json", "auth_index": "k1", "provider": "claude"},
                        {"id": "b.json", "auth_index": "k2", "provider": "claude"},
                    ]}),
                ),
                _ => (
                    200,
                    "X-Routing-Revision: 5\r\n".into(),
                    json!({"credentials": [
                        {"id": "a.json", "auth_index": "k1", "provider": "claude", "preferred": true},
                        {"id": "b.json", "auth_index": "k2", "provider": "claude", "preferred": true},
                    ]}),
                ),
            },
            "POST /v8/management/usage/refresh" => {
                let n = refresh_calls_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n == 0 && payload["auth_index"] == "k1" {
                    (200, String::new(), json!({"errors": {}}))
                } else {
                    (200, String::new(), json!({"errors": {"k2": "rate limited"}}))
                }
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;
    let claude = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base_a126, &token_path).unwrap();
    let quota = claude.facets().quota.unwrap();
    // A126: eligible row without auth_index whose canonical ID conflicts in inventory -> 409 with 0 POSTs.
    assert!(
        matches!(quota.submit(&op, &QuotaCommand::RefreshQuota { account_id: None }).await, Err(PortError::Rejected { status: 409, .. })),
        "A126: conflicting row without auth_index must reject 409"
    );
    assert_eq!(refresh_calls.load(std::sync::atomic::Ordering::SeqCst), 0, "A126: must send 0 POSTs before rejecting");

    // A127: first refresh succeeds, second returns HTTP 200 with nonempty `errors` map -> Ambiguous (not Rejected 502).
    mode.store(1, std::sync::atomic::Ordering::SeqCst);
    assert!(
        matches!(quota.submit(&op, &QuotaCommand::RefreshQuota { account_id: None }).await, Err(PortError::Ambiguous(_))),
        "A127: app-level error after a partial refresh must return Ambiguous"
    );
    assert_eq!(refresh_calls.load(std::sync::atomic::Ordering::SeqCst), 2);

    // A128: two enabled Claude accounts both marked `preferred=true` -> suppress preferences_observed and clear flags.
    mode.store(2, std::sync::atomic::Ordering::SeqCst);
    let dup_batch = claude.collect().await.unwrap().unwrap();
    let dr = dup_batch.routing_status.as_ref().unwrap();
    assert!(!dr.preferences_observed, "A128: duplicate preferred accounts in same lane must suppress preferences_observed");
    assert!(dr.policy.applied_preferred_by_lane.is_empty());
    assert!(dup_batch.accounts.iter().all(|a| !a.is_preferred), "A128: duplicate preference must clear account.is_preferred");

    task_a126.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a137_a143_a144_sparse_wire_bulk_renew_preflight_delete_precondition_and_missing_preferred() {
    let dir = std::env::temp_dir().join(format!("hub-spillway-a137-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();

    let renew_posts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let renew_posts_srv = renew_posts.clone();
    let delete_query = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let delete_query_srv = delete_query.clone();

    let (base, task) = serve(move |request, _| {
        let first_line = request.lines().next().unwrap_or("");
        let route = first_line.split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/routing/policy" => {
                // A137: sparse policy containing ONLY `strategy` must NOT certify full policy.
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"strategy": "fill_first"}))
            }
            "PUT /v8/management/routing/policy" => {
                // A137: sparse PUT reply must emit `observed_policy_fields: ["strategy"]`.
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"strategy": "fill_first"}))
            }
            "GET /v8/management/usage/rolling-starter" => {
                // A137: sparse starter containing ONLY `enabled` must NOT certify rolling_starter_observed.
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": {"enabled": true}}))
            }
            "PUT /v8/management/usage/rolling-starter" => {
                // A137: sparse starter mutation response must return Ambiguous.
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"config": {"enabled": true}}))
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("fill_first")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "GET /v8/management/credentials" => (
                200,
                String::new(),
                json!({"files": [
                    {"id": "solo.json", "name": "solo.json", "provider": "claude", "auth_index": "solo-k"},
                    {"id": "shared.json#1", "name": "shared.json", "provider": "claude", "auth_index": "s1"},
                    {"id": "shared.json#2", "name": "shared.json", "provider": "codex", "auth_index": "s2"},
                ]}),
            ),
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                // A144: enabled Claude row omits boolean `preferred` -> must withhold preferences_observed.
                json!({"credentials": [
                    {"id": "solo.json", "name": "solo.json", "provider": "claude", "auth_index": "solo-k", "preferred": true},
                    {"id": "shared.json#1", "name": "shared.json", "provider": "claude", "auth_index": "s1"},
                ]}),
            ),
            "POST /v8/management/credentials/renew" => {
                renew_posts_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                (200, String::new(), json!({"renewed": true}))
            }
            r if r.starts_with("DELETE /v8/management/credentials?") => {
                *delete_query_srv.lock().unwrap() = r.to_owned();
                (200, String::new(), json!({"deleted": true}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let claude = SpillwayProxyProvider::new("my-proxy", "Spillway", "claude", "router-1", &base, &token_path).unwrap();
    let batch = claude.collect().await.unwrap().unwrap();
    let rs = batch.routing_status.as_ref().unwrap();
    assert_eq!(
        rs.observed_policy_fields,
        Some(std::collections::BTreeSet::from([ObservedPolicyField::Strategy])),
        "A137: sparse GET /routing/policy must emit partial observed_policy_fields, not full"
    );
    assert!(!rs.rolling_starter_observed, "A137: sparse GET /usage/rolling-starter must NOT set rolling_starter_observed");
    assert!(!rs.preferences_observed, "A144: missing boolean `preferred` on enabled row must withhold preferences_observed");
    assert!(batch.accounts.iter().all(|a| !a.is_preferred), "A144: withheld preferences must clear account.is_preferred");

    let mut op = intent("my-proxy");
    op.expected_revision = Some(5);
    // A137: sparse PUT /routing/policy receipt carries `observed_policy_fields: ["strategy"]`.
    let ProviderDispatch::Completed { receipt } =
        claude.facets().routing.unwrap().submit(&op, &RoutingCommand::SetRoutePolicy { policy: RoutingPolicy::default() }).await.unwrap()
    else {
        panic!("expected Completed for sparse policy reply");
    };
    assert_eq!(receipt["observed_policy_fields"], json!(["strategy"]));
    assert!(receipt["policy"].get("failover_cooldown_secs").is_none(), "A137: sparse receipt must not fabricate defaults");

    // A137: sparse PUT /usage/rolling-starter must return Ambiguous.
    assert!(matches!(
        claude
            .facets()
            .quota
            .unwrap()
            .submit(&op, &QuotaCommand::ConfigureRollingStarter { config: RollingWindowStarterConfig::default() })
            .await,
        Err(PortError::Ambiguous(_))
    ));

    // A143: unscoped RenewLogin preflights ALL filenames before first POST -> 409 with 0 POSTs even though `solo.json` is unshared.
    let creds = claude.facets().credentials.unwrap();
    assert!(
        matches!(
            creds.submit(&op, &CredentialCommand::RenewLogin { account_id: None }).await,
            Err(PortError::Rejected { status: 409, .. })
        ),
        "A143: bulk renew must reject 409 when any family file is shared"
    );
    assert_eq!(renew_posts.load(std::sync::atomic::Ordering::SeqCst), 0, "A143: bulk renew must send 0 POSTs before rejecting");

    // A143: scoped RemoveLogin passes `expected_account_id` precondition query param to receiver.
    creds.submit(&op, &CredentialCommand::RemoveLogin { account_id: "my-proxy:solo.json".into() }).await.unwrap();
    let q = delete_query.lock().unwrap().clone();
    assert!(
        q.contains("name=solo.json") && q.contains("expected_account_id=solo.json"),
        "A143: DELETE must send expected_account_id, got {q}"
    );

    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a149_a158_a159_router_fence_credential_ownership_and_duplicate_pref_conflict() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    let dir = std::env::temp_dir().join(format!("astra-a149-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_file = dir.join("token");
    tokio::fs::write(&token_file, "secret\n").await.unwrap();

    let hits = Arc::new(AtomicUsize::new(0));
    let v0_delete_query = Arc::new(Mutex::new(String::new()));
    let renew_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let dup_order_true_first = Arc::new(std::sync::atomic::AtomicBool::new(true));

    let hits_c = hits.clone();
    let v0_del_c = v0_delete_query.clone();
    let renew_c = renew_bodies.clone();
    let order_c = dup_order_true_first.clone();

    let app = axum::Router::new()
        .route(
            "/v8/management/credentials",
            axum::routing::get({
                let hits = hits_c.clone();
                move || {
                    let hits = hits.clone();
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        axum::Json(json!({
                            "files": [
                                {"id": "solo.json", "name": "solo.json", "provider": "claude", "lane": "claude", "disabled": false}
                            ]
                        }))
                    }
                }
            }),
        )
        .route(
            "/v8/management/credentials/refresh",
            axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                let renew = renew_c.clone();
                async move {
                    renew.lock().unwrap().push(body);
                    axum::Json(json!({"refreshed": 1}))
                }
            }),
        )
        .route(
            "/v8/management/usage/windows",
            axum::routing::get(move || {
                let first_true = order_c.load(Ordering::SeqCst);
                async move {
                    let (p1, p2) = if first_true { (true, false) } else { (false, true) };
                    (
                        [(axum::http::header::HeaderName::from_static("x-routing-revision"), "5")],
                        axum::Json(json!({
                            "credentials": [
                                {"id": "solo.json", "name": "solo.json", "provider": "claude", "lane": "claude", "disabled": false, "preferred": p1},
                                {"id": "solo.json", "name": "solo.json", "provider": "claude", "lane": "claude", "disabled": false, "preferred": p2}
                            ]
                        })),
                    )
                }
            }),
        )
        .route("/v8/management/routing/policy", axum::routing::get(|| async { axum::http::StatusCode::NOT_FOUND }))
        .route("/v8/management/usage/rolling-starter", axum::routing::get(|| async { axum::http::StatusCode::NOT_FOUND }))
        .route(
            "/v8/management/config",
            axum::routing::get(|| async {
                (
                    [
                        (axum::http::header::HeaderName::from_static("x-routing-revision"), "5"),
                        (axum::http::header::ETAG, "\"etag-5\""),
                    ],
                    axum::Json(json!({"routing": {"strategy": "tier-ascending"}})),
                )
            }),
        )
        .route("/v8/management/routing/strategy", axum::routing::get(|| async { axum::http::StatusCode::NOT_FOUND }))
        .route("/v8/management/logs", axum::routing::get(|| async { axum::Json(json!({"lines": []})) }))
        .route(
            "/v0/management/auth-files",
            axum::routing::get(|| async {
                axum::Json(json!({
                    "files": [
                        {"id": "v0solo.json", "name": "v0solo.json", "provider": "claude", "disabled": false}
                    ]
                }))
            })
            .delete(move |axum::extract::RawQuery(q): axum::extract::RawQuery| {
                let v0_del = v0_del_c.clone();
                async move {
                    *v0_del.lock().unwrap() = q.unwrap_or_default();
                    axum::Json(json!({"status": "ok"}))
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let v8 = SpillwayProxyProvider::new("my-proxy", "My Proxy", "claude", "router-a", &format!("http://{addr}"), &token_file).unwrap();
    let v0 =
        SpillwayProxyProvider::new("my-v0", "My V0", "claude", "router-v0", &format!("http://{addr}/v0/management"), &token_file).unwrap();

    // A149: Mismatched `intent.target_router_id` fails with 409 BEFORE making any HTTP request.
    let mut bad_router = intent("my-proxy");
    bad_router.target_router_id = Some("router-b".into());
    assert!(
        matches!(
            v8.facets().credentials.unwrap().submit(&bad_router, &CredentialCommand::RenewLogin { account_id: None }).await,
            Err(PortError::Rejected { status: 409, .. })
        ),
        "A149: mismatched target_router_id must reject 409"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0, "A149: mismatched target_router_id must make 0 HTTP requests");

    // A158 (v8): Both scoped AND unscoped RenewLogin carry `"expected_account_id": "solo.json"` in POST body.
    let mut ok_intent = intent("my-proxy");
    ok_intent.target_router_id = Some("router-a".into());
    v8.facets()
        .credentials
        .unwrap()
        .submit(&ok_intent, &CredentialCommand::RenewLogin { account_id: Some("my-proxy:solo.json".into()) })
        .await
        .unwrap();
    v8.facets().credentials.unwrap().submit(&ok_intent, &CredentialCommand::RenewLogin { account_id: None }).await.unwrap();
    let posts = renew_bodies.lock().unwrap().clone();
    assert_eq!(posts.len(), 2);
    for body in &posts {
        assert_eq!(body["name"], "solo.json");
        assert_eq!(body["expected_account_id"], "solo.json", "A158: renewal POST must bind expected_account_id");
    }

    // A158 (v0): RemoveLogin on v0 route also carries `expected_account_id` query param.
    let v0_intent = intent("my-v0");
    v0.facets()
        .credentials
        .unwrap()
        .submit(&v0_intent, &CredentialCommand::RemoveLogin { account_id: "my-v0:v0solo.json".into() })
        .await
        .unwrap();
    let v0_q = v0_delete_query.lock().unwrap().clone();
    assert!(
        v0_q.contains("name=v0solo.json") && v0_q.contains("expected_account_id=v0solo.json"),
        "A158: v0 DELETE must send expected_account_id, got {v0_q}"
    );

    // A159: Duplicate `/usage/windows` rows with contradictory explicit `preferred` booleans withhold
    // `preferences_observed` and clear `is_preferred` in BOTH `[true, false]` AND `[false, true]` orders.
    for true_first in [true, false] {
        dup_order_true_first.store(true_first, Ordering::SeqCst);
        let batch = v8.collect().await.unwrap().unwrap();
        let rs = batch.routing_status.as_ref().unwrap();
        assert!(
            !rs.preferences_observed,
            "A159 (true_first={true_first}): contradictory duplicate usage rows must withhold preferences_observed"
        );
        assert!(
            batch.accounts.iter().all(|a| !a.is_preferred),
            "A159 (true_first={true_first}): contradictory duplicate usage rows must clear account.is_preferred"
        );
    }

    task.abort();
    let _ = tokio::fs::remove_dir_all(&dir).await;
}

#[tokio::test]
async fn astra_a313_a314_spillway_explicit_null_lane_collect_and_dispatch() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let dir = std::env::temp_dir().join(format!("hub-spillway-a313-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&dir).await.unwrap();
    let token_path = dir.join("token");
    tokio::fs::write(&token_path, "fixture-token\n").await.unwrap();

    let override_puts = Arc::new(AtomicUsize::new(0));
    let puts_srv = override_puts.clone();
    let (base, task) = serve(move |request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/credentials" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"files": [
                    {"id": "c1", "auth_index": "idx-c1", "provider": "codex", "lane": null, "label": "C1"},
                    {"id": "c2", "auth_index": "idx-c2", "provider": "openai", "lane": null, "label": "C2"}
                ]}),
            ),
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"credentials": [
                    {"id": "c1", "auth_index": "idx-c1", "provider": "codex", "lane": null, "windows": []},
                    {"id": "c2", "auth_index": "idx-c2", "provider": "codex", "windows": []}
                ]}),
            ),
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("fill-first")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/routing/policy" => (200, "X-Routing-Revision: 5\r\n".into(), json!(RoutingPolicy::default())),
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            r if r.starts_with("PUT ") => {
                puts_srv.fetch_add(1, Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"status": "ok"}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let provider = SpillwayProxyProvider::new("oc313", "OpenAI", "openai", "router-313", &base, &token_path).unwrap();

    // A313: `collect()` must keep `{"id":"c1","provider":"codex","lane":null}` in OpenCode's
    // collected accounts with `lane == None` and `lane_observed == true` (not drop it!).
    let batch = provider.collect().await.unwrap().unwrap();
    let c1 = batch.accounts.iter().find(|a| a.id == "oc313:c1").expect("A313: explicit-null codex row must survive collect()");
    assert_eq!(c1.lane, None, "A313: collected c1 must have lane=None");
    assert!(c1.lane_observed, "A313: collected c1 must have lane_observed=true");
    let c2 = batch.accounts.iter().find(|a| a.id == "oc313:c2").expect("A314: c2 must survive collect()");
    assert_eq!(c2.lane, None, "A314: inventory lane:null on c2 must survive quota row omitting lane");
    assert!(c2.lane_observed);

    // An explicit-null lane stays unknown in inventory, but OpenAI has only one dispatch lane.
    let mut op = intent("oc313");
    op.expected_revision = Some(5);
    let outcome = provider
        .facets()
        .routing
        .unwrap()
        .submit(&op, &RoutingCommand::SetPoolOverride { account_id: Some("oc313:c2".into()), lane: None })
        .await;
    assert!(matches!(outcome, Ok(ProviderDispatch::Completed { .. })), "OpenAI override did not complete: {outcome:?}");
    assert_eq!(override_puts.load(Ordering::SeqCst), 1);

    task.abort();

    // R43.7 (A313): contradictory OpenCode row `{provider:"codex", lane:"opencode-go", preferred:true}`
    // MUST record a conflict and withhold `preferences_observed` instead of being filtered out into
    // an authoritative empty map!
    // R43.8 (A313/A314): a Claude sibling observing `preferred_account_id: "c2"` (OpenCode inventory
    // `provider:"openai", lane:null` + quota `provider:"codex"`) MUST classify `c2` as ForeignFamily
    // (withholding `PreferredAccountId` locally without emitting `unresolvable_policy_fields`)!
    let (base2, task2) = serve(move |request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/credentials" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"files": [
                    {"id": "c2", "auth_index": "idx-c2", "provider": "openai", "lane": null, "label": "C2"},
                    {"id": "bad", "auth_index": "idx-bad", "provider": "codex", "lane": "opencode-go", "label": "Bad"}
                ]}),
            ),
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"credentials": [
                    {"id": "c2", "auth_index": "idx-c2", "provider": "codex", "preferred": false, "windows": []},
                    {"id": "bad", "auth_index": "idx-bad", "provider": "codex", "lane": "opencode-go", "preferred": true, "windows": []}
                ]}),
            ),
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("fill-first")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/routing/policy" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!(RoutingPolicy { preferred_account_id: Some("c2".into()), ..RoutingPolicy::default() }),
            ),
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let oc2 = SpillwayProxyProvider::new("oc313b", "OpenAI", "openai", "router-313b", &base2, &token_path).unwrap();
    let oc2_batch = oc2.collect().await.unwrap().unwrap();
    let oc2_rs = oc2_batch.routing_status.as_ref().unwrap();
    assert!(
        !oc2_rs.preferences_observed,
        "R43.7: contradictory {{provider:\"codex\", lane:\"opencode-go\", preferred:true}} must withhold preferences_observed"
    );

    let claude_sib = SpillwayProxyProvider::new("cl313b", "Claude", "claude", "router-313b", &base2, &token_path).unwrap();
    let cl_batch = claude_sib.collect().await.unwrap().unwrap();
    let cl_rs = cl_batch.routing_status.as_ref().unwrap();
    assert!(
        cl_rs.unresolvable_policy_fields.is_empty(),
        "R43.8: Claude sibling must classify valid OpenCode c2 as ForeignFamily without emitting router-wide invalidation, got {:?}",
        cl_rs.unresolvable_policy_fields
    );
    assert!(
        cl_rs.observed_policy_fields.as_ref().is_some_and(|f| !f.contains(&ObservedPolicyField::PreferredAccountId)),
        "R43.8: Claude sibling must withhold PreferredAccountId locally"
    );

    task2.abort();

    // R44.9: Configured sibling selector `oc313b:x` where `x` has contradictory child-provider rows
    // (`{provider:"codex", lane:null}` + `{provider:"opencode-go"}`) MUST classify as Unresolvable
    // (emitting `unresolvable_policy_fields`), matching OpenCode's own rejection.
    // R44.10: Unqualified preferred ID `y` backed by a single valid lane-only row `{id:"y", lane:"codex"}`
    // MUST classify as ForeignFamily on a Claude sibling (withholding locally, NOT emitting invalidation).
    let pref_mode = Arc::new(AtomicUsize::new(0));
    let pref_mode_srv = pref_mode.clone();
    let (base3, task3) = serve(move |request, _| {
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/credentials" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"files": [
                    {"id": "x", "auth_index": "idx-x", "provider": "codex", "lane": null, "label": "X"},
                    {"id": "y", "auth_index": "idx-y", "lane": "codex", "label": "Y"}
                ]}),
            ),
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"credentials": [
                    {"id": "x", "auth_index": "idx-x", "provider": "opencode-go", "preferred": false, "windows": []},
                    {"id": "y", "auth_index": "idx-y", "lane": "codex", "preferred": false, "windows": []}
                ]}),
            ),
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("fill-first")),
            "GET /v8/management/config" => (200, "ETag: \"5\"\r\nX-Routing-Revision: 5\r\n".into(), json!({})),
            "GET /v8/management/routing/policy" => {
                let pref = if pref_mode_srv.load(Ordering::SeqCst) == 0 { "oc313c:x" } else { "y" };
                (
                    200,
                    "X-Routing-Revision: 5\r\n".into(),
                    json!(RoutingPolicy { preferred_account_id: Some(pref.into()), ..RoutingPolicy::default() }),
                )
            }
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let claude_sib3 = SpillwayProxyProvider::new("cl313c", "Claude", "claude", "router-313c", &base3, &token_path)
        .unwrap()
        .with_sibling_provider("oc313c", "openai");
    // Mode 0 (R44.9): qualified `oc313c:x` with contradictory child-provider rows must be Unresolvable!
    pref_mode.store(0, Ordering::SeqCst);
    let cl3_r44_9 = claude_sib3.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert!(
        cl3_r44_9.unresolvable_policy_fields.contains(&ObservedPolicyField::PreferredAccountId),
        "R44.9: configured OpenCode sibling with contradictory child-provider rows must be Unresolvable"
    );
    // Mode 1 (R44.10): unqualified `y` backed by lane-only `{id:"y", lane:"codex"}` must be ForeignFamily!
    pref_mode.store(1, Ordering::SeqCst);
    let cl3_r44_10 = claude_sib3.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert!(
        cl3_r44_10.unresolvable_policy_fields.is_empty(),
        "R44.10: valid lane-only foreign row must classify as ForeignFamily without router-wide invalidation, got {:?}",
        cl3_r44_10.unresolvable_policy_fields
    );
    assert!(
        cl3_r44_10.observed_policy_fields.as_ref().is_some_and(|f| !f.contains(&ObservedPolicyField::PreferredAccountId)),
        "R44.10: Claude sibling must withhold PreferredAccountId locally for lane-only foreign row"
    );

    // R45.13: OpenCode and Codex siblings sharing the router with unqualified preference `y` and
    // lane-only inventory `{id:"y", lane:"codex"}` must BOTH resolve `y` cleanly (Codex must NOT
    // emit a router-wide invalidation for the preference OpenCode resolved).
    let oc_sib3 = SpillwayProxyProvider::new("oc313c", "OpenAI", "openai", "router-313c", &base3, &token_path)
        .unwrap()
        .with_sibling_provider("cx313c", "codex");
    let codex_sib3 = SpillwayProxyProvider::new("cx313c", "Codex", "codex", "router-313c", &base3, &token_path)
        .unwrap()
        .with_sibling_provider("oc313c", "openai");
    let oc3_r45_13 = oc_sib3.collect().await.unwrap().unwrap().routing_status.unwrap();
    let cx3_r45_13 = codex_sib3.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert_eq!(oc3_r45_13.policy.preferred_account_id.as_deref(), Some("oc313c:y"), "R45.13: OpenCode must resolve lane-only codex row");
    assert_eq!(
        cx3_r45_13.policy.preferred_account_id.as_deref(),
        Some("cx313c:y"),
        "R45.13: Codex sibling must also resolve lane-only codex row"
    );
    assert!(
        cx3_r45_13.unresolvable_policy_fields.is_empty(),
        "R45.13: Codex sibling must not emit router-wide invalidation for lane-only codex preference, got {:?}",
        cx3_r45_13.unresolvable_policy_fields
    );

    task3.abort();

    // R46.1 + R46.9 + R46.10: Spillway enrollment collision check, lane-only + declared `"openai"`
    // alias pairing on Codex sibling, and consistent umbrella+child `/usage/windows` pair dispatch.
    let r46_puts = Arc::new(AtomicUsize::new(0));
    let r46_puts_srv = r46_puts.clone();
    let (base4, task4) = serve(move |request, _| {
        let r46_puts_srv = r46_puts_srv.clone();
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/credentials" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"files": [
                    {"id": "z", "auth_index": "idx-z", "provider": "openai"},
                    {"id": "pair", "auth_index": "idx-pair", "provider": "codex"},
                    {"id": "col-a", "auth_index": "enr-shared", "provider": "codex"},
                    {"id": "col-b", "auth_index": "idx-col-b", "enrollment": "enr-shared", "provider": "codex"}
                ]}),
            ),
            "GET /v8/management/usage/windows" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"credentials": [
                    {"id": "z", "auth_index": "idx-z", "lane": "codex", "disabled": false, "preferred": false, "windows": []},
                    {"id": "pair", "auth_index": "idx-pair", "provider": "openai", "disabled": false, "preferred": false, "windows": []},
                    {"id": "pair", "auth_index": "idx-pair", "provider": "codex", "disabled": false, "preferred": false, "windows": []},
                    {"id": "col-a", "auth_index": "enr-shared", "provider": "codex", "disabled": false, "preferred": false, "windows": []},
                    {"id": "col-b", "auth_index": "idx-col-b", "enrollment": "enr-shared", "provider": "codex", "disabled": false, "preferred": false, "windows": []}
                ]}),
            ),
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("fill-first")),
            "GET /v8/management/config" => (200, "X-Routing-Revision: 5\r\n".into(), json!({"routing": {"strategy": "fill-first"}})),
            "GET /v8/management/routing/policy" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!(RoutingPolicy { preferred_account_id: Some("z".into()), ..RoutingPolicy::default() }),
            ),
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "PUT /v8/management/routing/preferred-auth" => {
                r46_puts_srv.fetch_add(1, Ordering::SeqCst);
                (200, "X-Routing-Revision: 6\r\n".into(), json!({"ok": true}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let codex_r46 = SpillwayProxyProvider::new("cx46", "Codex", "codex", "router-46", &base4, &token_path)
        .unwrap()
        .with_sibling_provider("oc46", "openai");
    let oc_r46 = SpillwayProxyProvider::new("oc46", "OpenAI", "openai", "router-46", &base4, &token_path)
        .unwrap()
        .with_sibling_provider("cx46", "codex");

    // R46.9: Codex resolves `z` (`lane:"codex"` in usage + `provider:"openai"` in files) cleanly.
    let cx46_routing = codex_r46.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert_eq!(
        cx46_routing.policy.preferred_account_id.as_deref(),
        Some("cx46:z"),
        "R46.9: Codex must accept openai alias paired with lane:codex"
    );
    assert!(cx46_routing.unresolvable_policy_fields.is_empty(), "R46.9: Codex must not invalidate healthy openai/codex alias pair");

    // R46.1: Override targeting `col-a` (whose `auth_index` equals `col-b`'s `enrollment`) must reject with 0 PUTs!
    let mut col_intent = intent("oc46");
    col_intent.target_account_id = Some("oc46:col-a".into());
    col_intent.target_router_id = Some("router-46".into());
    let col_err = oc_r46
        .facets()
        .routing
        .unwrap()
        .submit(&col_intent, &RoutingCommand::SetPoolOverride { account_id: Some("oc46:col-a".into()), lane: Some("codex".into()) })
        .await;
    assert!(col_err.is_err(), "R46.1: Spillway must reject override when auth_index collides with another row's enrollment");
    assert_eq!(r46_puts.load(Ordering::SeqCst), 0, "R46.1: rejected collision must send 0 PUTs");

    // R46.10: Override targeting `pair` (consistent umbrella `"openai"` + child `"codex"` rows in `/usage/windows`) must succeed!
    let mut pair_intent = intent("oc46");
    pair_intent.target_account_id = Some("oc46:pair".into());
    pair_intent.target_router_id = Some("router-46".into());
    let pair_ok = oc_r46
        .facets()
        .routing
        .unwrap()
        .submit(&pair_intent, &RoutingCommand::SetPoolOverride { account_id: Some("oc46:pair".into()), lane: None })
        .await
        .expect("R46.10: consistent umbrella+child pair in /usage/windows must dispatch override cleanly");
    assert!(matches!(pair_ok, ProviderDispatch::Completed { .. }));
    assert_eq!(r46_puts.load(Ordering::SeqCst), 1);

    task4.abort();

    // R46.12: Fixture ResetRoutePolicy must preserve independent lane overrides and keep account flags consistent.
    let fixture = FullFixtureModelProvider::new("fix-r46", "Fixture R46", "claude");
    let fix_initial = fixture.collect().await.unwrap().unwrap();
    let fix_acct = fix_initial.accounts[0].id.clone();
    let fix_rev = fix_initial.routing_status.as_ref().unwrap().revision;
    let mut fix_override_intent = intent("fix-r46");
    fix_override_intent.expected_revision = Some(fix_rev);
    fix_override_intent.target_account_id = Some(fix_acct.clone());
    fix_override_intent.target_router_id = fix_initial.router_id.clone();
    fixture
        .facets()
        .routing
        .unwrap()
        .submit(&fix_override_intent, &RoutingCommand::SetPoolOverride { account_id: Some(fix_acct.clone()), lane: Some("claude".into()) })
        .await
        .unwrap();
    let mut fix_reset_intent = intent("fix-r46");
    fix_reset_intent.expected_revision = Some(fix_rev + 1);
    fix_reset_intent.target_router_id = fix_initial.router_id.clone();
    fixture.facets().routing.unwrap().submit(&fix_reset_intent, &RoutingCommand::ResetRoutePolicy).await.unwrap();
    let fix_after = fixture.collect().await.unwrap().unwrap();
    let fix_after_routing = fix_after.routing_status.unwrap();
    assert_eq!(
        fix_after_routing.policy.applied_preferred_by_lane.get("claude").map(String::as_str),
        Some(fix_acct.as_str()),
        "R46.12: fixture ResetRoutePolicy must preserve independent lane overrides"
    );
    assert_eq!(fix_after_routing.policy.preferred_account_id, None);
    assert!(
        fix_after.accounts.iter().any(|a| a.id == fix_acct && a.is_preferred),
        "R46.12: fixture account flags must match preserved applied_preferred_by_lane"
    );

    // R47.11: clearing the Claude lane after override + reset must clear `A.is_preferred` even
    // when stock fixture account `A` has `lane == None`.
    let mut fix_clear_intent = intent("fix-r46");
    fix_clear_intent.expected_revision = Some(fix_rev + 2);
    fix_clear_intent.target_router_id = fix_initial.router_id.clone();
    fixture
        .facets()
        .routing
        .unwrap()
        .submit(&fix_clear_intent, &RoutingCommand::ClearLaneOverride { lane: "claude".into() })
        .await
        .unwrap();
    let fix_after_clear = fixture.collect().await.unwrap().unwrap();
    assert!(fix_after_clear.routing_status.unwrap().policy.applied_preferred_by_lane.is_empty());
    assert!(
        fix_after_clear.accounts.iter().all(|a| !a.is_preferred),
        "R47.11: ClearLaneOverride on stock fixture account must clear is_preferred"
    );

    // R47.12: fixture ConfigureRollingStarter / ResetRollingStarter must enforce CAS on
    // `expected_revision` and return the new `revision` in the receipt.
    let starter_rev = fix_rev + 3;
    let mut s1 = intent("fix-r46");
    s1.expected_revision = Some(starter_rev);
    s1.target_router_id = fix_initial.router_id.clone();
    let ProviderDispatch::Completed { receipt: s1_receipt } = fixture
        .facets()
        .quota
        .unwrap()
        .submit(&s1, &QuotaCommand::ConfigureRollingStarter { config: RollingWindowStarterConfig { enabled: true, ..Default::default() } })
        .await
        .unwrap()
    else {
        panic!("expected completed starter dispatch");
    };
    assert_eq!(s1_receipt.get("revision").and_then(Value::as_i64), Some(starter_rev + 1), "R47.12: receipt must carry applied revision");
    let mut s2_stale = intent("fix-r46");
    s2_stale.expected_revision = Some(starter_rev);
    s2_stale.target_router_id = fix_initial.router_id.clone();
    assert!(
        fixture.facets().quota.unwrap().submit(&s2_stale, &QuotaCommand::ResetRollingStarter).await.is_err(),
        "R47.12: second distinct starter intent with stale expected_revision must reject 409"
    );

    // R47.5 + R47.6 + R47.7 + R47.8 + R47.9 + R47.10: Spillway regressions.
    let r47_mutations = Arc::new(AtomicUsize::new(0));
    let r47_mut_srv = r47_mutations.clone();
    let r47_mode = Arc::new(AtomicUsize::new(0));
    let r47_mode_srv = r47_mode.clone();
    let (base5, task5) = serve(move |request, _body| {
        let r47_mut_srv = r47_mut_srv.clone();
        let mode = r47_mode_srv.load(Ordering::SeqCst);
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/credentials" => (
                200,
                "X-Routing-Revision: 5\r\n".into(),
                json!({"files": [
                    {"id": "x", "auth_index": "idx-x", "hub_id": "openai:atlas:can:x", "provider": "codex"},
                    {"id": "z", "auth_index": "openai:a", "provider": "codex"},
                    {"id": "a", "auth_index": "idx-a", "provider": "codex"},
                    {"id": "col-a", "auth_index": "enr-shared", "provider": "codex"},
                    {"id": "col-b", "auth_index": "idx-col-b", "enrollment": "enr-shared", "provider": "codex"},
                    {"id": "f-cl", "auth_index": "idx-fcl", "provider": "anthropic"},
                    {"id": "cl-g", "auth_index": "idx-clg", "provider": "claude"}
                ]}),
            ),
            "GET /v8/management/usage/windows" => {
                let creds = vec![
                    json!({"id": "x", "auth_index": "idx-x", "hub_id": "openai:atlas:can:x", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                    json!({"id": "z", "auth_index": "openai:a", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                    json!({"id": "a", "auth_index": "idx-a", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                    json!({"id": "col-a", "auth_index": "enr-shared", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                    json!({"id": "col-b", "auth_index": "idx-col-b", "enrollment": "enr-shared", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                    json!({"id": "f-cl", "auth_index": "idx-fcl", "lane": "claude", "disabled": false, "preferred": false, "windows": []}),
                    json!({
                        "id": "cl-g", "auth_index": "idx-clg", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                        "reset_credits": {"grants": [{"grant_id": "G1", "applicable": true, "available_count": 1}]}
                    }),
                    json!({
                        "id": "cl-g", "auth_index": "idx-clg", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                        "reset_credits": {"grants": [{"grant_id": "G2", "applicable": true, "available_count": 1}]}
                    }),
                ];
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"credentials": creds}))
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 5\r\n".into(), json!("fill-first")),
            "GET /v8/management/config" => (200, "X-Routing-Revision: 5\r\n".into(), json!({"routing": {"strategy": "fill-first"}})),
            "GET /v8/management/routing/policy" => {
                let pref = if mode == 0 { "openai:atlas:can:x" } else { "f-cl" };
                (
                    200,
                    "X-Routing-Revision: 5\r\n".into(),
                    json!(RoutingPolicy { preferred_account_id: Some(pref.into()), ..RoutingPolicy::default() }),
                )
            }
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 5\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/observability/logs?limit=100" => (200, String::new(), json!({"lines": []})),
            "PUT /v8/management/routing/preferred-auth"
            | "PUT /v8/management/routing/policy"
            | "POST /v8/management/usage/refresh"
            | "POST /v8/management/usage/reset-credit" => {
                r47_mut_srv.fetch_add(1, Ordering::SeqCst);
                if route.ends_with("reset-credit") {
                    (200, "X-Routing-Revision: 5\r\n".into(), json!({"code": "reset", "windows_reset": 1, "refresh_error": null}))
                } else {
                    (200, "X-Routing-Revision: 6\r\n".into(), json!({"ok": true}))
                }
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let oc47 = SpillwayProxyProvider::new("openai", "OpenAI", "openai", "router-47", &base5, &token_path).unwrap();
    let cx47 = SpillwayProxyProvider::new("cx47", "Codex", "codex", "router-47", &base5, &token_path).unwrap();
    let cl47 = SpillwayProxyProvider::new("cl47", "Claude", "claude", "router-47", &base5, &token_path).unwrap();

    // R47.5: native host-qualified `openai:atlas:can:x` resolves on OpenCode and classifies ForeignFamily on Claude.
    r47_mode.store(0, Ordering::SeqCst);
    let oc47_batch = oc47.collect().await.unwrap().unwrap();
    let oc47_routing = oc47_batch.routing_status.unwrap();
    assert_eq!(
        oc47_routing.policy.preferred_account_id.as_deref(),
        Some("openai:x"),
        "R47.5: native 4-part hub_id must resolve on OpenCode"
    );
    assert!(oc47_routing.unresolvable_policy_fields.is_empty());
    let cl47_routing = cl47.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert!(
        cl47_routing.unresolvable_policy_fields.is_empty(),
        "R47.5: Claude sibling must classify native 4-part opencode selector as ForeignFamily, got {:?}",
        cl47_routing.unresolvable_policy_fields
    );

    // R47.7: `col-b` (unique ID + unique auth_index) must survive collection and remain switchable even though `col-a.auth_index == col-b.enrollment`!
    assert!(oc47_batch.accounts.iter().any(|a| a.id == "openai:col-b"), "R47.7: safe account col-b must remain in collection");
    assert!(!oc47_batch.accounts.iter().any(|a| a.id == "openai:col-a"), "R47.7: colliding col-a must be omitted");
    let mut b_intent = intent("openai");
    b_intent.target_account_id = Some("openai:col-b".into());
    b_intent.target_router_id = Some("router-47".into());
    oc47.facets()
        .routing
        .unwrap()
        .submit(&b_intent, &RoutingCommand::SetPoolOverride { account_id: Some("openai:col-b".into()), lane: Some("codex".into()) })
        .await
        .expect("R47.7: col-b override via unique auth_index must succeed");
    assert_eq!(r47_mutations.load(Ordering::SeqCst), 1);

    // R47.6: `SetRoutePolicy(preferred = openai:z)` where `z.auth_index = "openai:a"` collides with Codex `id = "a"` must reject with 0 PUTs!
    let mut z_intent = intent("openai");
    z_intent.target_router_id = Some("router-47".into());
    let z_err = oc47
        .facets()
        .routing
        .unwrap()
        .submit(
            &z_intent,
            &RoutingCommand::SetRoutePolicy {
                policy: RoutingPolicy { preferred_account_id: Some("openai:z".into()), ..RoutingPolicy::default() },
            },
        )
        .await;
    assert!(z_err.is_err(), "R47.6: SetRoutePolicy must reject generated-selector collision");
    assert_eq!(r47_mutations.load(Ordering::SeqCst), 1, "R47.6: rejected SetRoutePolicy must send 0 PUTs");

    // R47.8: Codex sibling reading foreign preference `f-cl` (`lane:"claude"` + `provider:"anthropic"`) must classify as ForeignFamily!
    r47_mode.store(1, Ordering::SeqCst);
    let cx47_routing = cx47.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert!(
        cx47_routing.unresolvable_policy_fields.is_empty(),
        "R47.8: Codex must treat foreign lane:claude + provider:anthropic as one healthy Claude family, got {:?}",
        cx47_routing.unresolvable_policy_fields
    );

    // R47.10: `ClaimResetGrant("G2")` from the second compatible Claude usage row must succeed!
    let mut g2_intent = intent("cl47");
    g2_intent.target_account_id = Some("cl47:cl-g".into());
    g2_intent.target_router_id = Some("router-47".into());
    cl47.facets()
        .quota
        .unwrap()
        .submit(&g2_intent, &QuotaCommand::ClaimResetGrant { account_id: "cl47:cl-g".into(), grant_id: "G2".into() })
        .await
        .expect("R47.10: ClaimResetGrant must find applicable grant G2 on second compatible row");
    assert_eq!(r47_mutations.load(Ordering::SeqCst), 2);

    task5.abort();

    // R48.4 + R48.6 + R48.7 + R48.8 + R48.9 + R48.11: Clean Spillway server with NO unrelated
    // enrollment collisions so each regression proves its own exact rejection/acceptance path.
    let r48_mutations = Arc::new(AtomicUsize::new(0));
    let r48_mut_srv = r48_mutations.clone();
    let r48_mode = Arc::new(AtomicUsize::new(0));
    let r48_mode_srv = r48_mode.clone();
    let r48_last_reset_auth = Arc::new(std::sync::Mutex::new(None::<String>));
    let r48_last_reset_auth_srv = r48_last_reset_auth.clone();
    let r48_logs_completed_at = Arc::new(std::sync::Mutex::new(None::<DateTime<Utc>>));
    let r48_logs_completed_at_srv = r48_logs_completed_at.clone();
    let (base6, task6) = serve(move |request, body| {
        let r48_mut_srv = r48_mut_srv.clone();
        let mode = r48_mode_srv.load(Ordering::SeqCst);
        let route = request.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
        match route.as_str() {
            "GET /v8/management/credentials" => {
                let files = match mode {
                    // mode 0/1/2/3: clean inventory (mode 1 adds contradictory dup-dis; mode 2 reverses dup-dis; mode 3 delays logs)
                    0..=3 => vec![
                        json!({"id": "clean-a", "auth_index": "idx-clean-a", "provider": "codex"}),
                        json!({"id": "cl-no-idx", "auth_index": "idx-from-creds", "provider": "claude"}),
                        json!({"id": "cl-grants", "auth_index": "idx-cl-grants", "provider": "claude"}),
                    ],
                    // mode 4: R48.6 — `y.auth_index == "atlas:can:x"` must NOT hijack 4-part `openai:atlas:can:x`
                    4 => vec![
                        json!({"id": "x", "auth_index": "idx-x", "provider": "codex"}),
                        json!({"id": "y", "auth_index": "atlas:can:x", "provider": "codex"}),
                    ],
                    // mode 5: R49.6 — `x` has matching `hub_id == "openai:atlas:can:x"`, so BOTH owner and configured sibling accept `openai:atlas:can:x`
                    5 => vec![json!({"id": "x", "auth_index": "atlas:can:x", "hub_id": "openai:atlas:can:x", "provider": "codex"})],
                    // mode 6/7: R49.7 + R49.9 + R50.8 + R50.9 + R50.10 + R52.9 + R53.1 + R54.1
                    6 | 7 => vec![
                        json!({"id": "om-x", "auth_index": "idx-om", "provider": "codex"}),
                        json!({"id": "cl-meta", "auth_index": "idx-clm", "provider": "claude"}),
                        json!({"id": "cl-leg", "auth_index": "idx-cl-leg", "provider": "claude"}),
                        json!({"id": "cl-nonapp", "auth_index": "idx-cl-na", "provider": "claude"}),
                        json!({"id": "cx-nonapp", "auth_index": "idx-cx-na", "provider": "codex"}),
                        json!({"id": "cx-nocount", "auth_index": "idx-cx-nc", "provider": "codex"}),
                        json!({"id": "cx-padunk", "auth_index": "idx-cx-pu", "provider": "codex"}),
                        json!({"id": "cx-badexp", "auth_index": "idx-cx-be", "provider": "codex"}),
                        json!({"id": "cx-confexp", "auth_index": "idx-cx-ce", "provider": "codex"}),
                    ],
                    // mode 8: R50.7 + R51.7 — Codex row `id=x, auth_index=openai:atlas:can:alias, enrollment=alias`
                    8 => vec![json!({"id": "x", "auth_index": "openai:atlas:can:alias", "enrollment": "alias", "provider": "codex"})],
                    // mode 9: R53.7 — Claude `a` has full `auth_index == openai:atlas:can:x` while Codex has `id == x`
                    9 => vec![
                        json!({"id": "a", "auth_index": "openai:atlas:can:x", "provider": "claude"}),
                        json!({"id": "x", "auth_index": "idx-cx-x", "hub_id": "openai:atlas:can:x", "provider": "codex"}),
                    ],
                    // mode 10: R54.6 — Codex `x` on host `atlas`, while preferred selector names retired host `openai:retired:can:x`
                    10 => vec![json!({"id": "x", "auth_index": "idx-cx-x", "hub_id": "openai:atlas:can:x", "provider": "codex"})],
                    // mode 11: R55.7 + R55.8 + R56.5 + R56.6 — distinct-host & non-alias short auth_index + NBSP/blank-label scope preservation
                    11 => vec![
                        json!({"id": "retired", "auth_index": "openai:retired:can:x", "provider": "codex"}),
                        json!({"id": "cx-short", "auth_index": "codex:x", "provider": "codex"}),
                        json!({"id": "cx-collide", "auth_index": "openai:x", "provider": "codex"}),
                        json!({"id": "x", "auth_index": "idx-cx-x", "hub_id": "openai:atlas:can:x", "provider": "codex"}),
                    ],
                    _ => unreachable!(),
                };
                (200, "X-Routing-Revision: 9\r\n".into(), json!({"files": files}))
            }
            "GET /v8/management/usage/windows" => {
                let creds = match mode {
                    0 | 3 => vec![
                        json!({"id": "clean-a", "auth_index": "idx-clean-a", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                        json!({
                            "id": "cl-no-idx", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"grant_id": "G-CREDS", "applicable": true, "available_count": 1}]}
                        }),
                        json!({
                            "id": "cl-grants", "auth_index": "idx-cl-grants", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [
                                {"grant_id": "G-OK", "applicable": true, "available_count": 2},
                                {"grant_id": "G-ZERO", "applicable": false, "available_count": 0}
                            ]}
                        }),
                    ],
                    1 => vec![
                        json!({"id": "clean-a", "auth_index": "idx-clean-a", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                        json!({
                            "id": "dup-dis", "auth_index": "idx-dd", "provider": "codex", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"grant_id": "G-DD", "applicable": true, "available_count": 1}]}
                        }),
                        json!({"id": "dup-dis", "auth_index": "idx-dd", "provider": "codex", "disabled": true, "preferred": false, "windows": []}),
                        json!({
                            "id": "cl-grants", "auth_index": "idx-cl-grants", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [
                                {"grant_id": "G-ZERO", "applicable": false, "available_count": 0},
                                {"grant_id": "G-OK", "applicable": true, "available_count": 2}
                            ]}
                        }),
                    ],
                    2 => vec![
                        json!({"id": "clean-a", "auth_index": "idx-clean-a", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                        json!({"id": "dup-dis", "auth_index": "idx-dd", "provider": "codex", "disabled": true, "preferred": false, "windows": []}),
                        json!({
                            "id": "dup-dis", "auth_index": "idx-dd", "provider": "codex", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"grant_id": "G-DD", "applicable": true, "available_count": 1}]}
                        }),
                    ],
                    4 => vec![
                        json!({"id": "x", "auth_index": "idx-x", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                        json!({"id": "y", "auth_index": "atlas:can:x", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                    ],
                    5 => vec![json!({"id": "x", "auth_index": "atlas:can:x", "hub_id": "openai:atlas:can:x", "provider": "codex", "disabled": false, "preferred": false, "windows": []})],
                    6 => vec![
                        json!({
                            "id": "om-x", "provider": "openai", "disabled": false, "preferred": false, "tier_multiplier": 5.0,
                            "windows": [
                                {"key": "weekly", "label": "Weekly", "used_percent": 30.0, "duration_seconds": 604800, "status": "allowed"},
                                {"key": "model_cap", "label": "Model A", "used_percent": 10.0, "scoped": true, "scope_model": "model-a"}
                            ]
                        }),
                        json!({
                            "id": "om-x", "auth_index": "idx-om", "provider": "codex", "disabled": false, "preferred": false, "tier_multiplier": 1.0,
                            "windows": [
                                {"key": "weekly", "label": "Weekly", "used_percent": 30.0, "duration_seconds": 604800, "status": "rejected"},
                                {"key": "five_hour", "label": "5h", "used_percent": 15.0, "duration_seconds": 18000},
                                {"key": "model_cap", "label": "Model B", "used_percent": 40.0, "scoped": true, "scope_model": "model-b"}
                            ]
                        }),
                        json!({
                            "id": "cl-meta", "auth_index": "idx-clm", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"id": "G-DUP", "available": 1, "applicable": 1, "scope": "session", "expires_at": "2026-12-03T12:00:00.000000100Z", "clears": ["weekly", "five_hour"]}]}
                        }),
                        json!({
                            "id": "cl-meta", "auth_index": "idx-clm", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [
                                {"id": "G-DUP", "available": 1, "applicable": 1, "scope": "session", "expires_at": "2026-12-03T12:00:00.000000900Z", "clears": ["five_hour", "weekly"]},
                                {"id": "G-Z", "available": 0, "applicable": 0}
                            ]}
                        }),
                        // R50.10 + R51.10: legacy aggregate with higher count (2) FIRST, explicit grants array (1) SECOND
                        json!({
                            "id": "cl-leg", "auth_index": "idx-cl-leg", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"available": 2, "applicable": 2}
                        }),
                        json!({
                            "id": "cl-leg", "auth_index": "idx-cl-leg", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"id": "reset_credits", "available": 1, "applicable": 1}]}
                        }),
                        // R52.9: non-applicable explicit grant with scope vs legacy aggregate with larger count (legacy-first)
                        json!({
                            "id": "cl-nonapp", "auth_index": "idx-cl-na", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"available": 2, "applicable": 2}
                        }),
                        json!({
                            "id": "cl-nonapp", "auth_index": "idx-cl-na", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"id": "reset_credits", "available": 1, "applicable": 0, "scope": "session"}]}
                        }),
                    ],
                    7 => vec![
                        json!({
                            "id": "om-x", "auth_index": "idx-om", "provider": "codex", "disabled": false, "preferred": false, "tier_multiplier": 1.0,
                            "windows": [
                                {"key": "weekly", "label": "Weekly", "used_percent": 30.0, "duration_seconds": 604800, "status": "rejected"},
                                {"key": "five_hour", "label": "5h", "used_percent": 15.0, "duration_seconds": 18000},
                                {"key": "model_cap", "label": "Model B", "used_percent": 40.0, "scoped": true, "scope_model": "model-b"}
                            ]
                        }),
                        json!({
                            "id": "om-x", "provider": "openai", "disabled": false, "preferred": false, "tier_multiplier": 5.0,
                            "windows": [
                                {"key": "weekly", "label": "Weekly", "used_percent": 30.0, "duration_seconds": 604800, "status": "allowed"},
                                {"key": "model_cap", "label": "Model A", "used_percent": 10.0, "scoped": true, "scope_model": "model-a"}
                            ]
                        }),
                        json!({
                            "id": "cl-meta", "auth_index": "idx-clm", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [
                                {"id": "G-Z", "available": 0, "applicable": 0},
                                {"id": "G-DUP", "available": 1, "applicable": 1, "scope": "session", "expires_at": "2026-12-03T12:00:00.000000900Z", "clears": ["five_hour", "weekly"]}
                            ]}
                        }),
                        json!({
                            "id": "cl-meta", "auth_index": "idx-clm", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"id": "G-DUP", "available": 1, "applicable": 1, "scope": "session", "expires_at": "2026-12-03T12:00:00.000000100Z", "clears": ["weekly", "five_hour"]}]}
                        }),
                        // R50.10 + R51.10: explicit grants array (1) FIRST, legacy aggregate (2) SECOND
                        json!({
                            "id": "cl-leg", "auth_index": "idx-cl-leg", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"id": "reset_credits", "available": 1, "applicable": 1}]}
                        }),
                        json!({
                            "id": "cl-leg", "auth_index": "idx-cl-leg", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"available": 2, "applicable": 2}
                        }),
                        // R52.9: explicit non-applicable grant FIRST, legacy aggregate SECOND
                        json!({
                            "id": "cl-nonapp", "auth_index": "idx-cl-na", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"id": "reset_credits", "available": 1, "applicable": 0, "scope": "session"}]}
                        }),
                        json!({
                            "id": "cl-nonapp", "auth_index": "idx-cl-na", "provider": "claude", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"available": 2, "applicable": 2}
                        }),
                        // R53.1: Codex explicit non-applicable reset_credits grant vs compatible legacy row with applicable: 2
                        json!({
                            "id": "cx-nonapp", "auth_index": "idx-cx-na", "provider": "codex", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"id": "reset_credits", "available": 1, "applicable": 0}]}
                        }),
                        json!({
                            "id": "cx-nonapp", "auth_index": "idx-cx-na", "provider": "codex", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"available": 2, "applicable": 2}
                        }),
                        // R54.1: Codex explicit inapplicable grant OMITTING count vs compatible legacy row with applicable: 2
                        json!({
                            "id": "cx-nocount", "auth_index": "idx-cx-nc", "provider": "codex", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"id": "reset_credits", "applicable": false}]}
                        }),
                        json!({
                            "id": "cx-nocount", "auth_index": "idx-cx-nc", "provider": "codex", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"available": 2, "applicable": 2}
                        }),
                        // R55.14: padded `" unknown "` scope must be treated as unknown and rejected!
                        json!({
                            "id": "cx-padunk", "auth_index": "idx-cx-pu", "provider": "codex", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"grants": [{"id": "reset_credits", "available": 1, "applicable": true, "scope": " unknown "}]}
                        }),
                        // R56.12: malformed aggregate `expiries: ["invalid"]` must fail closed and reject!
                        json!({
                            "id": "cx-badexp", "auth_index": "idx-cx-be", "provider": "codex", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"available": 1, "applicable": true, "expiries": ["invalid"]}
                        }),
                        // R57.10: future direct `expires_at` conflicting with past `expiries` must take earlier bound and reject!
                        json!({
                            "id": "cx-confexp", "auth_index": "idx-cx-ce", "provider": "codex", "disabled": false, "preferred": false, "windows": [],
                            "reset_credits": {"available": 1, "applicable": true, "expires_at": "2099-01-01T00:00:00Z", "expiries": ["2020-01-01T00:00:00Z"]}
                        }),
                    ],
                    8 => vec![json!({"id": "x", "auth_index": "openai:atlas:can:alias", "enrollment": "alias", "provider": "codex", "disabled": false, "preferred": false, "windows": []})],
                    9 => vec![
                        // R53.7: Claude row `a` has full auth_index == `openai:atlas:can:x` while Codex row has id == `x`!
                        json!({"id": "a", "auth_index": "openai:atlas:can:x", "provider": "claude", "disabled": false, "preferred": false, "windows": []}),
                        json!({"id": "x", "auth_index": "idx-cx-x", "hub_id": "openai:atlas:can:x", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                    ],
                    10 => vec![json!({"id": "x", "auth_index": "idx-cx-x", "hub_id": "openai:atlas:can:x", "provider": "codex", "disabled": false, "preferred": false, "windows": []})],
                    11 => vec![
                        // R55.7 + R55.8 + R56.5 + R56.6: distinct-host & `codex:x` auth_index + NBSP + blank label on scoped window
                        json!({
                            "id": "retired", "auth_index": "openai:retired:can:x", "provider": "codex",
                            "disabled": false, "preferred": false,
                            "windows": [
                                {"key": "model_cap", "label": "\u{00a0}Model A", "used_percent": 10.0, "scoped": true, "scope_model": "\u{00a0}model-a"},
                                {"key": "model_cap", "label": " Model A ", "used_percent": 20.0, "scoped": true, "scope_model": " model-a "},
                                {"key": "weekly", "label": " \t", "used_percent": 30.0, "scoped": true}
                            ]
                        }),
                        json!({"id": "cx-short", "auth_index": "codex:x", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                        json!({"id": "cx-collide", "auth_index": "openai:x", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                        json!({"id": "x", "auth_index": "idx-cx-x", "hub_id": "openai:atlas:can:x", "provider": "codex", "disabled": false, "preferred": false, "windows": []}),
                    ],
                    _ => unreachable!(),
                };
                (200, "X-Routing-Revision: 9\r\n".into(), json!({"credentials": creds}))
            }
            "GET /v8/management/config/routing/strategy" => (200, "X-Routing-Revision: 9\r\n".into(), json!("fill-first")),
            "GET /v8/management/config" => (200, "X-Routing-Revision: 9\r\n".into(), json!({"routing": {"strategy": "fill-first"}})),
            "GET /v8/management/routing/policy" => {
                let pref = match mode {
                    4 | 5 | 9 => Some("openai:atlas:can:x".to_string()),
                    8 => Some("openai:atlas:can:alias".to_string()),
                    10 => Some("openai:retired:can:x".to_string()),
                    _ => None,
                };
                (
                    200,
                    "X-Routing-Revision: 9\r\n".into(),
                    json!(RoutingPolicy { preferred_account_id: pref, ..RoutingPolicy::default() }),
                )
            }
            "GET /v8/management/usage/rolling-starter" => {
                (200, "X-Routing-Revision: 9\r\n".into(), json!({"config": RollingWindowStarterConfig::default()}))
            }
            "GET /v8/management/observability/logs?limit=100" => {
                if mode == 3 {
                    std::thread::sleep(std::time::Duration::from_millis(80));
                    *r48_logs_completed_at_srv.lock().unwrap() = Some(Utc::now());
                }
                (200, String::new(), json!({"lines": []}))
            }
            "PUT /v8/management/routing/preferred-auth" | "POST /v8/management/usage/refresh" => {
                r48_mut_srv.fetch_add(1, Ordering::SeqCst);
                (200, "X-Routing-Revision: 9\r\n".into(), json!({"ok": true}))
            }
            "POST /v8/management/usage/reset-credit" => {
                r48_mut_srv.fetch_add(1, Ordering::SeqCst);
                *r48_last_reset_auth_srv.lock().unwrap() = body.get("auth_index").and_then(Value::as_str).map(String::from);
                (200, "X-Routing-Revision: 9\r\n".into(), json!({"code": "reset", "windows_reset": 1, "refresh_error": null}))
            }
            other => panic!("unexpected route {other}"),
        }
    })
    .await;

    let oc48 = SpillwayProxyProvider::new("openai", "OpenAI", "openai", "router-48", &base6, &token_path).unwrap();
    let cx48 = SpillwayProxyProvider::new("cx48", "Codex", "codex", "router-48", &base6, &token_path).unwrap();
    let cl48 = SpillwayProxyProvider::new("cl48", "Claude", "claude", "router-48", &base6, &token_path).unwrap();

    // R48.11: Clean inventory FIRST succeeds on bulk RefreshQuota (1 POST), THEN adding
    // contradictory enabled/disabled duplicate `dup-dis` rejects with 0 additional POSTs!
    r48_mode.store(0, Ordering::SeqCst);
    let mut bulk48_intent = intent("cx48");
    bulk48_intent.target_router_id = Some("router-48".into());
    cx48.facets()
        .quota
        .unwrap()
        .submit(&bulk48_intent, &QuotaCommand::RefreshQuota { account_id: None })
        .await
        .expect("R48.11: clean bulk RefreshQuota must succeed");
    assert_eq!(r48_mutations.load(Ordering::SeqCst), 1, "R48.11: clean bulk refresh must issue 1 POST");
    r48_mode.store(1, Ordering::SeqCst);
    let bulk48_err = cx48.facets().quota.unwrap().submit(&bulk48_intent, &QuotaCommand::RefreshQuota { account_id: None }).await;
    assert!(bulk48_err.is_err(), "R48.11: contradictory duplicate enabled/disabled rows must reject bulk RefreshQuota");
    assert_eq!(r48_mutations.load(Ordering::SeqCst), 1, "R48.11: rejected bulk refresh must send 0 additional POSTs");

    // R48.8: collect() with contradictory enabled/disabled rows for `dup-dis` omits `dup-dis` and
    // its grants in BOTH row orders!
    let batch_order1 = cx48.collect().await.unwrap().unwrap();
    assert!(!batch_order1.accounts.iter().any(|a| a.id == "cx48:dup-dis"), "R48.8: enabled-then-disabled dup-dis must be omitted");
    assert!(!batch_order1.reset_grants.iter().any(|(id, _)| id == "cx48:dup-dis"), "R48.8: dup-dis grants must be omitted (order 1)");
    r48_mode.store(2, Ordering::SeqCst);
    let batch_order2 = cx48.collect().await.unwrap().unwrap();
    assert!(!batch_order2.accounts.iter().any(|a| a.id == "cx48:dup-dis"), "R48.8: disabled-then-enabled dup-dis must be omitted");
    assert!(!batch_order2.reset_grants.iter().any(|(id, _)| id == "cx48:dup-dis"), "R48.8: dup-dis grants must be omitted (order 2)");

    // R48.9: collect() with applicable G-OK and exhausted G-ZERO ranks G-OK first in BOTH row orders!
    r48_mode.store(0, Ordering::SeqCst);
    let cl_order1 = cl48.collect().await.unwrap().unwrap();
    let g_ids1: Vec<&str> =
        cl_order1.reset_grants.iter().filter(|(id, _)| id == "cl48:cl-grants").map(|(_, g)| g.grant_id.as_str()).collect();
    assert_eq!(g_ids1, vec!["G-OK", "G-ZERO"], "R48.9: G-OK must rank ahead of G-ZERO when listed first");
    r48_mode.store(1, Ordering::SeqCst);
    let cl_order2 = cl48.collect().await.unwrap().unwrap();
    let g_ids2: Vec<&str> =
        cl_order2.reset_grants.iter().filter(|(id, _)| id == "cl48:cl-grants").map(|(_, g)| g.grant_id.as_str()).collect();
    assert_eq!(g_ids2, vec!["G-OK", "G-ZERO"], "R48.9: G-OK must rank ahead of G-ZERO when listed after G-ZERO");

    // R48.7: ClaimResetGrant succeeds when /usage/windows omits auth_index and /credentials supplies it!
    r48_mode.store(0, Ordering::SeqCst);
    let mut g_creds_intent = intent("cl48");
    g_creds_intent.target_account_id = Some("cl48:cl-no-idx".into());
    g_creds_intent.target_router_id = Some("router-48".into());
    cl48.facets()
        .quota
        .unwrap()
        .submit(&g_creds_intent, &QuotaCommand::ClaimResetGrant { account_id: "cl48:cl-no-idx".into(), grant_id: "G-CREDS".into() })
        .await
        .expect("R48.7: ClaimResetGrant must fall back to /credentials auth_index");
    assert_eq!(
        r48_last_reset_auth.lock().unwrap().as_deref(),
        Some("idx-from-creds"),
        "R48.7: reset-credit POST must carry auth_index resolved from /credentials"
    );

    // R48.4: collected_at is captured BEFORE slow HTTP reads complete (start-of-poll timestamp).
    r48_mode.store(3, Ordering::SeqCst);
    let delayed_batch = cx48.collect().await.unwrap().unwrap();
    let logs_done_at = r48_logs_completed_at.lock().unwrap().expect("logs endpoint completed");
    assert!(
        delayed_batch.collected_at <= logs_done_at - chrono::Duration::milliseconds(40),
        "R48.4: collected_at ({}) must be captured at start of poll before slow logs response ({})",
        delayed_batch.collected_at,
        logs_done_at
    );

    // R48.6: 4-part `openai:atlas:can:x` with `{id:"x"}` + `{id:"y", auth_index:"atlas:can:x"}`
    // MUST NOT certify `openai:y` (must treat as unresolvable).
    r48_mode.store(4, Ordering::SeqCst);
    let oc48_routing = oc48.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert!(
        oc48_routing.unresolvable_policy_fields.contains(&ObservedPolicyField::PreferredAccountId),
        "R48.6: colliding y.auth_index == atlas:can:x must not hijack openai:atlas:can:x, got pref={:?} unresolvable={:?}",
        oc48_routing.policy.preferred_account_id,
        oc48_routing.unresolvable_policy_fields
    );
    assert_eq!(oc48_routing.policy.preferred_account_id, None, "R48.6: must not emit openai:y");

    // R49.6: When `x` genuinely has `auth_index == "atlas:can:x"`, BOTH owner (`opencode`) AND a
    // configured sibling (`cl48_sib`) MUST agree on `openai:atlas:can:x`!
    r48_mode.store(5, Ordering::SeqCst);
    let cl48_sib = SpillwayProxyProvider::new("cl48-sib", "Claude", "claude", "router-48", &base6, &token_path)
        .unwrap()
        .with_sibling_providers([("openai".to_string(), "openai".to_string())].into());
    let oc49_6 = oc48.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert_eq!(oc49_6.policy.preferred_account_id.as_deref(), Some("openai:x"));
    assert!(oc49_6.unresolvable_policy_fields.is_empty());
    let cl49_6 = cl48_sib.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert!(
        cl49_6.unresolvable_policy_fields.is_empty(),
        "R49.6: configured sibling must agree with owner when rest is an alias of wire_id, got {:?}",
        cl49_6.unresolvable_policy_fields
    );

    // R49.7 + R49.9: Compatible usage rows where one omits auth_index and one supplies it MUST
    // succeed in collect() and targeted RefreshQuota; inline account.reset_grant must match the
    // ranked winner across rows and duplicate grant_id metadata must pick the same winner in both orders!
    r48_mode.store(6, Ordering::SeqCst);
    let oc49_7 = oc48.collect().await.unwrap().unwrap();
    assert!(
        oc49_7.accounts.iter().any(|a| a.id == "openai:om-x"),
        "R49.7: omitting auth_index on one compatible row must not drop account"
    );
    let mut om_override = intent("openai");
    om_override.target_account_id = Some("openai:om-x".into());
    om_override.target_router_id = Some("router-48".into());
    oc48.facets()
        .routing
        .unwrap()
        .submit(&om_override, &RoutingCommand::SetPoolOverride { account_id: Some("openai:om-x".into()), lane: Some("codex".into()) })
        .await
        .expect("R49.7: targeted SetPoolOverride must accept one row omitting auth_index");
    let cl49_9_a = cl48.collect().await.unwrap().unwrap();
    let inline_a = cl49_9_a.accounts.iter().find(|a| a.id == "cl48:cl-meta").and_then(|a| a.reset_grant.as_ref()).expect("inline grant A");
    let list_a = cl49_9_a.reset_grants.iter().find(|(id, _)| id == "cl48:cl-meta").map(|(_, g)| g).expect("list grant A");
    assert_eq!(inline_a.grant_id, "G-DUP", "R49.9: inline reset_grant must match ranked winner across usage rows");
    assert_eq!(inline_a, list_a, "R49.9: inline account.reset_grant must equal top ranked batch.reset_grants entry");
    // R50.8 + R51.8 + R51.9: compatible duplicate usage rows merge BOTH quota windows identically
    // in both orders, keep distinct scoped model windows (`model-a` vs `model-b`), deterministically
    // pick the worse status (`Rejected` over `Allowed`) on tied `weekly`, and pick conservative min
    // `tier_multiplier` (1.0 over 5.0) regardless of row order!
    let om_a = oc49_7.accounts.iter().find(|a| a.id == "openai:om-x").unwrap();
    let om_win_keys_a: Vec<(&str, Option<&str>)> = om_a.windows.iter().map(|w| (w.window_key.as_str(), w.scope_model.as_deref())).collect();
    assert_eq!(
        om_win_keys_a,
        vec![("five_hour", None), ("model_cap", Some("model-a")), ("model_cap", Some("model-b")), ("weekly", None)],
        "R50.8 + R51.9: must preserve both distinct scoped model windows and merge all windows (order A)"
    );
    assert_eq!(
        om_a.windows.iter().find(|w| w.window_key == "weekly").unwrap().status,
        QuotaStatus::Rejected,
        "R51.8: tied weekly window must deterministically prefer Rejected over Allowed (order A)"
    );
    assert_eq!(
        om_a.tier_multiplier,
        Some(1.0),
        "R51.8: duplicate rows must deterministically pick conservative min tier_multiplier (order A)"
    );
    // R50.10 + R51.10: Claude explicit grants array beats legacy non-Codex aggregate (even with higher
    // count) in BOTH collect() and ClaimResetGrant!
    let cl_leg_inline_a =
        cl49_9_a.accounts.iter().find(|a| a.id == "cl48:cl-leg").and_then(|a| a.reset_grant.as_ref()).expect("cl-leg inline A");
    assert!(cl_leg_inline_a.applicable, "R51.10: explicit Claude grant must win over legacy non-Codex aggregate (order A)");
    assert_eq!(cl_leg_inline_a.available_count, 1, "R51.10: explicit count 1 must not be shadowed by legacy count 2 (order A)");
    let mut cl_leg_intent = intent("cl48");
    cl_leg_intent.target_account_id = Some("cl48:cl-leg".into());
    cl_leg_intent.target_router_id = Some("router-48".into());
    cl48.facets()
        .quota
        .unwrap()
        .submit(&cl_leg_intent, &QuotaCommand::ClaimResetGrant { account_id: "cl48:cl-leg".into(), grant_id: "reset_credits".into() })
        .await
        .expect("R50.10 + R51.10: ClaimResetGrant must prefer explicit grants row over legacy object (legacy-first)");

    r48_mode.store(7, Ordering::SeqCst);
    let oc50_8_b = oc48.collect().await.unwrap().unwrap();
    let om_b = oc50_8_b.accounts.iter().find(|a| a.id == "openai:om-x").unwrap();
    let om_win_keys_b: Vec<(&str, Option<&str>)> = om_b.windows.iter().map(|w| (w.window_key.as_str(), w.scope_model.as_deref())).collect();
    assert_eq!(om_win_keys_b, om_win_keys_a, "R50.8 + R51.9: merged windows must be order-independent");
    assert_eq!(
        om_b.windows.iter().find(|w| w.window_key == "weekly").unwrap().status,
        QuotaStatus::Rejected,
        "R51.8: tied weekly window must deterministically prefer Rejected over Allowed (order B)"
    );
    assert_eq!(
        om_b.tier_multiplier,
        Some(1.0),
        "R51.8: duplicate rows must deterministically pick conservative min tier_multiplier (order B)"
    );
    let cl49_9_b = cl48.collect().await.unwrap().unwrap();
    let inline_b = cl49_9_b.accounts.iter().find(|a| a.id == "cl48:cl-meta").and_then(|a| a.reset_grant.as_ref()).expect("inline grant B");
    let list_b = cl49_9_b.reset_grants.iter().find(|(id, _)| id == "cl48:cl-meta").map(|(_, g)| g).expect("list grant B");
    assert_eq!(inline_b.grant_id, "G-DUP");
    assert_eq!(inline_b, list_b);
    assert_eq!(inline_b.expires_at, inline_a.expires_at, "R50.9: sub-microsecond expires_at winner must be identical in both row orders");
    assert_eq!(
        inline_b.cleared_windows, inline_a.cleared_windows,
        "R50.9: duplicate grant_id cleared_windows order must resolve identically in both row orders"
    );
    let cl_leg_inline_b =
        cl49_9_b.accounts.iter().find(|a| a.id == "cl48:cl-leg").and_then(|a| a.reset_grant.as_ref()).expect("cl-leg inline B");
    assert_eq!(
        (&cl_leg_inline_b.grant_id, cl_leg_inline_b.available_count, cl_leg_inline_b.applicable, &cl_leg_inline_b.unavailable_reason),
        (&cl_leg_inline_a.grant_id, cl_leg_inline_a.available_count, cl_leg_inline_a.applicable, &cl_leg_inline_a.unavailable_reason),
        "R51.10: Claude explicit grant winner must be identical in both row orders"
    );
    cl48.facets()
        .quota
        .unwrap()
        .submit(&cl_leg_intent, &QuotaCommand::ClaimResetGrant { account_id: "cl48:cl-leg".into(), grant_id: "reset_credits".into() })
        .await
        .expect("R50.10 + R51.10: ClaimResetGrant must also succeed in explicit-first order");

    // R52.9: explicit non-applicable Claude grant with scope beats legacy aggregate (count 2) in BOTH row orders!
    let cl_na_a = cl49_9_a.accounts.iter().find(|a| a.id == "cl48:cl-nonapp").and_then(|a| a.reset_grant.as_ref()).expect("cl-nonapp A");
    let cl_na_b = cl49_9_b.accounts.iter().find(|a| a.id == "cl48:cl-nonapp").and_then(|a| a.reset_grant.as_ref()).expect("cl-nonapp B");
    assert_eq!(cl_na_a.available_count, 1, "R52.9: explicit non-applicable grant must not be shadowed by legacy count 2 (order A)");
    assert_eq!(cl_na_a.scope.as_deref(), Some("session"), "R52.9: explicit grant scope must be preserved (order A)");
    assert_eq!(cl_na_b.available_count, 1, "R52.9: explicit non-applicable grant must not be shadowed by legacy count 2 (order B)");
    assert_eq!(cl_na_b.scope.as_deref(), Some("session"), "R52.9: explicit grant scope must be preserved (order B)");

    // R50.7 + R51.7 + R52.6: Owner ID `opencode`, custom OpenCode + Codex instances, AND Claude
    // (both with AND without configured sibling `opencode`) MUST all agree on
    // `openai:atlas:can:alias` for `{id: "x", auth_index: "openai:atlas:can:alias", enrollment: "alias"}`!
    r48_mode.store(8, Ordering::SeqCst);
    let my_oc = SpillwayProxyProvider::new("my-oc", "My OpenCode", "openai", "router-48", &base6, &token_path).unwrap();
    let my_cx = SpillwayProxyProvider::new("my-cx", "My Codex", "codex", "router-48", &base6, &token_path).unwrap();
    let oc52_6_r = oc48.collect().await.unwrap().unwrap().routing_status.unwrap();
    let cl52_6_sib_r = cl48_sib.collect().await.unwrap().unwrap().routing_status.unwrap();
    let my_oc_r = my_oc.collect().await.unwrap().unwrap().routing_status.unwrap();
    let my_cx_r = my_cx.collect().await.unwrap().unwrap().routing_status.unwrap();
    let cl51_7_r = cl48.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert_eq!(oc52_6_r.policy.preferred_account_id.as_deref(), Some("openai:x"), "R52.6: owner ID opencode must resolve full auth_index");
    assert!(oc52_6_r.unresolvable_policy_fields.is_empty());
    assert!(
        cl52_6_sib_r.unresolvable_policy_fields.is_empty(),
        "R52.6: configured sibling Claude must classify openai:atlas:can:alias as ForeignFamily, got {:?}",
        cl52_6_sib_r.unresolvable_policy_fields
    );
    assert_eq!(my_oc_r.policy.preferred_account_id.as_deref(), Some("my-oc:x"));
    assert!(my_oc_r.unresolvable_policy_fields.is_empty());
    assert_eq!(
        my_cx_r.policy.preferred_account_id.as_deref(),
        Some("my-cx:x"),
        "R50.7: Codex must resolve same canonical account x instead of declaring Unresolvable"
    );
    assert!(my_cx_r.unresolvable_policy_fields.is_empty());
    assert!(
        cl51_7_r.unresolvable_policy_fields.is_empty(),
        "R51.7: third family (Claude) must classify openai:atlas:can:alias as ForeignFamily, got {:?}",
        cl51_7_r.unresolvable_policy_fields
    );

    // R53.1: Codex account with explicit non-applicable `reset_credits` grant + compatible legacy
    // row with `applicable: 2` MUST reject ClaimResetGrant (409) instead of spending legacy credit!
    r48_mode.store(7, Ordering::SeqCst);
    let mut cx_na_intent = intent("cx48");
    cx_na_intent.target_account_id = Some("cx48:cx-nonapp".into());
    cx_na_intent.target_router_id = Some("router-48".into());
    let mut_before_r53_1 = r48_mutations.load(Ordering::SeqCst);
    let cx_na_err = cx48
        .facets()
        .quota
        .unwrap()
        .submit(&cx_na_intent, &QuotaCommand::ClaimResetGrant { account_id: "cx48:cx-nonapp".into(), grant_id: "reset_credits".into() })
        .await;
    assert!(
        cx_na_err.is_err(),
        "R53.1: explicit non-applicable grant must block ClaimResetGrant instead of falling back to legacy aggregate"
    );
    assert_eq!(r48_mutations.load(Ordering::SeqCst), mut_before_r53_1, "R53.1: rejected claim must issue 0 POSTs");

    // R53.7: Cross-family full-selector collision — Claude account `a` has `auth_index = openai:atlas:can:x`
    // while Codex account has `id = x`. Owner `opencode` AND configured sibling `cl48_sib` MUST both
    // report `Unresolvable` (never silently certifying `openai:x` from the suffix!).
    r48_mode.store(9, Ordering::SeqCst);
    let oc53_7 = oc48.collect().await.unwrap().unwrap().routing_status.unwrap();
    let cl53_7_sib = cl48_sib.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert!(
        oc53_7.unresolvable_policy_fields.contains(&ObservedPolicyField::PreferredAccountId),
        "R53.7: owner opencode must report Unresolvable on cross-family full-selector collision, got pref={:?}",
        oc53_7.policy.preferred_account_id
    );
    assert_eq!(oc53_7.policy.preferred_account_id, None);
    assert!(
        cl53_7_sib.unresolvable_policy_fields.contains(&ObservedPolicyField::PreferredAccountId),
        "R53.7: configured sibling Claude must report Unresolvable on cross-family full-selector collision"
    );

    // R54.1: Codex explicit inapplicable grant OMITTING available count must still beat legacy aggregate
    // and reject ClaimResetGrant (0 POSTs)!
    r48_mode.store(7, Ordering::SeqCst);
    let mut cx_nc_intent = intent("cx48");
    cx_nc_intent.target_account_id = Some("cx48:cx-nocount".into());
    cx_nc_intent.target_router_id = Some("router-48".into());
    let mut_before_r54_1 = r48_mutations.load(Ordering::SeqCst);
    let cx_nc_err = cx48
        .facets()
        .quota
        .unwrap()
        .submit(&cx_nc_intent, &QuotaCommand::ClaimResetGrant { account_id: "cx48:cx-nocount".into(), grant_id: "reset_credits".into() })
        .await;
    assert!(cx_nc_err.is_err(), "R54.1: explicit inapplicable grant omitting count must block legacy spend");
    assert_eq!(r48_mutations.load(Ordering::SeqCst), mut_before_r54_1, "R54.1: rejected claim must issue 0 POSTs");

    // R54.6: 4-part selector for a DIFFERENT host (`openai:retired:can:x`) against Codex row `x`
    // with `hub_id = openai:atlas:can:x` MUST return Unresolvable (matching native `Pool::find`),
    // never resolving by suffix!
    r48_mode.store(10, Ordering::SeqCst);
    let oc54_6 = oc48.collect().await.unwrap().unwrap().routing_status.unwrap();
    let cl54_6_sib = cl48_sib.collect().await.unwrap().unwrap().routing_status.unwrap();
    assert!(
        oc54_6.unresolvable_policy_fields.contains(&ObservedPolicyField::PreferredAccountId),
        "R54.6: wrong-host 4-part selector must return Unresolvable on owner opencode, got pref={:?}",
        oc54_6.policy.preferred_account_id
    );
    assert_eq!(oc54_6.policy.preferred_account_id, None);
    assert!(
        cl54_6_sib.unresolvable_policy_fields.contains(&ObservedPolicyField::PreferredAccountId),
        "R54.6: wrong-host 4-part selector must return Unresolvable on configured sibling Claude"
    );

    // R55.14: `"scope": " unknown "` must be normalized once so `applicable` is false and ClaimResetGrant rejects (0 POSTs)!
    r48_mode.store(7, Ordering::SeqCst);
    let mut cx_pu_intent = intent("cx48");
    cx_pu_intent.target_account_id = Some("cx48:cx-padunk".into());
    cx_pu_intent.target_router_id = Some("router-48".into());
    let mut_before_r55_14 = r48_mutations.load(Ordering::SeqCst);
    let cx_pu_err = cx48
        .facets()
        .quota
        .unwrap()
        .submit(&cx_pu_intent, &QuotaCommand::ClaimResetGrant { account_id: "cx48:cx-padunk".into(), grant_id: "reset_credits".into() })
        .await;
    assert!(cx_pu_err.is_err(), "R55.14: whitespace-padded ' unknown ' scope must be rejected on ClaimResetGrant");
    assert_eq!(r48_mutations.load(Ordering::SeqCst), mut_before_r55_14, "R55.14: rejected claim must issue 0 POSTs");

    // R55.7 + R55.8: outbound RefreshQuota for row `retired` (auth_index `openai:retired:can:x`)
    // MUST succeed without false suffix collision against row `x` (`hub_id = openai:atlas:can:x`),
    // and Spillway poll must preserve leading NBSP (`\u{00a0}`) on scope_model and label while
    // trimming ASCII whitespace identically to direct ingestion!
    r48_mode.store(11, Ordering::SeqCst);
    let mut r55_7_intent = intent("cx48");
    r55_7_intent.target_account_id = Some("cx48:retired".into());
    r55_7_intent.target_router_id = Some("router-48".into());
    let mut_before_r55_7 = r48_mutations.load(Ordering::SeqCst);
    cx48.facets()
        .quota
        .unwrap()
        .submit(&r55_7_intent, &QuotaCommand::RefreshQuota { account_id: Some("cx48:retired".into()) })
        .await
        .expect("R55.7: distinct-host 4-part auth_index must not falsely collide with another row's short id");
    assert_eq!(r48_mutations.load(Ordering::SeqCst), mut_before_r55_7 + 1, "R55.7: RefreshQuota must dispatch 1 POST");
    let batch55_8 = cx48.collect().await.unwrap().unwrap();
    let retired_acct = batch55_8.accounts.iter().find(|a| a.source_account_id == "retired").expect("retired account");
    let scopes55_8: Vec<(Option<&str>, &str)> = retired_acct.windows.iter().map(|w| (w.scope_model.as_deref(), w.label.as_str())).collect();
    assert!(
        scopes55_8.contains(&(Some("\u{00a0}model-a"), "\u{00a0}Model A")) && scopes55_8.contains(&(Some("model-a"), "Model A")),
        "R55.8: Spillway poll must preserve NBSP while trimming ASCII spaces, got {:?}",
        scopes55_8
    );
    // R56.6: scoped window with blank label `" \t"` and absent scope_model keeps empty label (`quota_window_scope_key == ""`)!
    let blank_scoped = retired_acct.windows.iter().find(|w| w.window_key == "weekly").expect("blank-label scoped window");
    assert_eq!(blank_scoped.label, "", "R56.6: blank label on scoped window must not fall back to window_key");
    assert_eq!(quota_window_scope_key(blank_scoped), "", "R56.6: blank-label scoped window must keep empty scope key");

    // R56.5: `codex:x` is NOT a native short alias of Codex row `x` (whose native alias is `openai:x`),
    // so `cx-short` succeeds while `cx-collide` (`openai:x`) is rejected with 0 POSTs!
    let mut r56_5_ok = intent("cx48");
    r56_5_ok.target_account_id = Some("cx48:cx-short".into());
    r56_5_ok.target_router_id = Some("router-48".into());
    let mut_before_r56_5 = r48_mutations.load(Ordering::SeqCst);
    cx48.facets()
        .quota
        .unwrap()
        .submit(&r56_5_ok, &QuotaCommand::RefreshQuota { account_id: Some("cx48:cx-short".into()) })
        .await
        .expect("R56.5: codex:x must not falsely collide with Codex row x's openai:x short alias");
    assert_eq!(r48_mutations.load(Ordering::SeqCst), mut_before_r56_5 + 1);
    let mut r56_5_bad = intent("cx48");
    r56_5_bad.target_account_id = Some("cx48:cx-collide".into());
    r56_5_bad.target_router_id = Some("router-48".into());
    let collide_err =
        cx48.facets().quota.unwrap().submit(&r56_5_bad, &QuotaCommand::RefreshQuota { account_id: Some("cx48:cx-collide".into()) }).await;
    assert!(collide_err.is_err(), "R56.5: openai:x MUST collide with Codex row x's native short alias");
    assert_eq!(r48_mutations.load(Ordering::SeqCst), mut_before_r56_5 + 1, "R56.5: collision must send 0 POSTs");

    // R56.12: malformed aggregate `expiries: ["invalid"]` must fail closed on ClaimResetGrant (0 POSTs)!
    r48_mode.store(7, Ordering::SeqCst);
    let mut r56_12_intent = intent("cx48");
    r56_12_intent.target_account_id = Some("cx48:cx-badexp".into());
    r56_12_intent.target_router_id = Some("router-48".into());
    let mut_before_r56_12 = r48_mutations.load(Ordering::SeqCst);
    let badexp_err = cx48
        .facets()
        .quota
        .unwrap()
        .submit(&r56_12_intent, &QuotaCommand::ClaimResetGrant { account_id: "cx48:cx-badexp".into(), grant_id: "reset_credits".into() })
        .await;
    assert!(badexp_err.is_err(), "R56.12: malformed aggregate expiries must reject ClaimResetGrant");
    assert_eq!(r48_mutations.load(Ordering::SeqCst), mut_before_r56_12, "R56.12: rejected claim must send 0 POSTs");

    // R57.10: future direct `expires_at` + past `expiries` list entry must use earlier bound and reject (0 POSTs)!
    let mut r57_10_intent = intent("cx48");
    r57_10_intent.target_account_id = Some("cx48:cx-confexp".into());
    r57_10_intent.target_router_id = Some("router-48".into());
    let confexp_err = cx48
        .facets()
        .quota
        .unwrap()
        .submit(&r57_10_intent, &QuotaCommand::ClaimResetGrant { account_id: "cx48:cx-confexp".into(), grant_id: "reset_credits".into() })
        .await;
    assert!(confexp_err.is_err(), "R57.10: past list expiry must override future direct expires_at and reject");
    assert_eq!(r48_mutations.load(Ordering::SeqCst), mut_before_r56_12, "R57.10: rejected claim must send 0 POSTs");

    task6.abort();

    // R58.13: Spillway `read_window` must preserve explicit `kind: "spend"`, `unit: "currency"`,
    // `used_amount`, `limit_amount`, `currency`, and `Measured` state from proxy quota JSON so
    // Spend/Currency windows are never downgraded into Percent quota pools.
    let app_r58_13 = axum::Router::new()
        .route(
            "/v8/management/credentials",
            axum::routing::get(|| async {
                axum::Json(json!({"files": [{"id": "cl-spend", "auth_index": "idx-cl-spend", "provider": "claude", "disabled": false}]}))
            }),
        )
        .route(
            "/v8/management/usage/windows",
            axum::routing::get(|| async {
                axum::Json(json!({
                    "credentials": [{
                        "id": "cl-spend", "auth_index": "idx-cl-spend", "provider": "claude", "lane": "claude",
                        "windows": [
                            {
                                "key": "extra_usage", "label": "Extra usage", "kind": "spend", "unit": "currency",
                                "used_percent": 25.0, "used_amount": 12.5, "limit_amount": 50.0, "currency": "USD",
                                "scoped": false, "stale": false, "status": "allowed"
                            },
                            {
                                "key": "five_hour", "label": "5h", "kind": "session", "unit": "percent",
                                "used_percent": null, "remaining_percent": 40.0,
                                "scoped": false, "stale": false, "status": "allowed"
                            }
                        ]
                    }]
                }))
            }),
        );
    let listener_r58 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_r58 = listener_r58.local_addr().unwrap();
    let task_r58 = tokio::spawn(async move { axum::serve(listener_r58, app_r58_13).await.unwrap() });
    let cl58 = SpillwayProxyProvider::new("cl58", "cl58", "claude", "router-58", &format!("http://{addr_r58}"), &token_path).unwrap();
    let batch58 = cl58.collect().await.unwrap().unwrap();
    let w58 = batch58.accounts[0].windows.iter().find(|w| w.window_key == "extra_usage").expect("spend window");
    assert_eq!(w58.kind, QuotaWindowKind::Spend, "R58.13: Spillway must preserve QuotaWindowKind::Spend");
    assert_eq!(w58.unit, QuotaUnit::Currency, "R58.13: Spillway must preserve QuotaUnit::Currency");
    assert_eq!(w58.used_amount, Some(12.5));
    assert_eq!(w58.limit_amount, Some(50.0));
    assert_eq!(w58.currency.as_deref(), Some("USD"));
    assert_eq!(w58.observation_state, QuotaObservationState::Measured);
    let w59 = batch58.accounts[0].windows.iter().find(|w| w.window_key == "five_hour").expect("remaining-only window");
    assert_eq!(w59.remaining_percent, Some(40.0), "R59.13: Spillway must preserve remaining-only percent window");
    assert_eq!(w59.observation_state, QuotaObservationState::Measured);
    task_r58.abort();

    let _ = tokio::fs::remove_dir_all(&dir).await;
}
