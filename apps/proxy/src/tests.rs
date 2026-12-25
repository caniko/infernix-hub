use super::*;
use crate::{
    pool::AccountFilter,
    worker::{
        CODEX_RESPONSES, GOOGLE_COUNT_TOKENS, GOOGLE_FETCH_ADMIN_CONTROLS, GOOGLE_FETCH_AVAILABLE_MODELS, GOOGLE_FETCH_USER_INFO,
        GOOGLE_GENERATE_CONTENT, GOOGLE_LIST_EXPERIMENTS, GOOGLE_LOAD_CODE_ASSIST, GOOGLE_RETRIEVE_QUOTA_SUMMARY,
        GOOGLE_STREAM_GENERATE_CONTENT, GoogleWorkerOptions, WorkerOptions,
    },
};
use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::TimeDelta;
use contracts::providers::RouteStrategy::*;
use serde_json::json;
use sha2::Digest;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};
use tokio::{net::TcpListener, task::JoinHandle};

#[test]
fn routing_strategies_and_session_tree() {
    let mut pool = pool::Pool::default();
    for (name, priority, weight) in [("a.json", 0, 2), ("b.json", 1, 1)] {
        pool.insert(
            pool::parse_credentials(
                name,
                &json!({
                    "type": "claude", "access_token": format!("token-{name}"), "priority": priority, "weight": weight
                }),
                false,
            )
            .unwrap(),
        );
    }
    for (strategy, expected) in [
        (SoonestReset, ["b.json", "b.json", "b.json"]),
        (FillFirst, ["b.json", "b.json", "b.json"]),
        (RoundRobin, ["a.json", "b.json", "a.json"]),
        (WeightedRoundRobin, ["a.json", "a.json", "b.json"]),
    ] {
        pool.policy.strategy = strategy;
        pool.cursors.clear();
        for id in expected {
            assert_eq!(pool.pick(Lane::Claude, (None, None), "", None, &[], Utc::now()).unwrap().id, id);
        }
    }
    pool.bind(pool::Lane::Claude, "root", "a.json");
    pool.bind(pool::Lane::Claude, "child", "a.json");
    pool.link(pool::Lane::Claude, "child", "root");
    assert_eq!(pool.pick(Lane::Claude, (Some("root"), None), "", None, &[], Utc::now()).unwrap().id, "a.json");
    assert_eq!(pool.move_session("root", "b.json", false).unwrap(), 1);
    assert_eq!(pool.bound(Lane::Claude, "child"), Some("a.json"));
    assert_eq!(pool.move_session("root", "b.json", true).unwrap(), 2);
    assert_eq!(pool.pick(Lane::Claude, (Some("child"), None), "", None, &[], Utc::now()).unwrap().id, "b.json");
    let now = Utc::now();
    for (id, hours) in [("a.json", 2), ("b.json", 5)] {
        let raw = json!({"seven_day":{"utilization": 40, "resets_at": now + TimeDelta::hours(hours)}});
        pool.accounts.get_mut(id).unwrap().windows = integrations::providers::claude::parse_claude_oauth_usage(&raw, now);
    }
    pool.policy.strategy = SoonestReset;
    assert_eq!(pool.pick(Lane::Claude, (None, None), "", None, &[], now).unwrap().id, "a.json");
    pool.insert(pool::parse_credentials("key.json", &json!({"type":"api_key","family":"claude","api_key":"test-key"}), false).unwrap());
    pool.policy.api_key_order = contracts::providers::ApiKeyOrder::KeysFirst;
    assert_eq!(pool.pick(Lane::Claude, (Some("root"), None), "", None, &[], now).unwrap().id, "key.json");
    pool.policy.api_key_order = contracts::providers::ApiKeyOrder::SubscriptionsOnly;
    assert_eq!(pool.pick(Lane::Claude, (Some("root"), None), "", None, &[], now).unwrap().id, "b.json");
}

#[test]
fn quota_ranking_is_model_specific_and_breaks_weekly_ties_with_session_resets() {
    use integrations::providers::antigravity::{parse_antigravity_models_fallback, parse_antigravity_summary};
    let mut pool = Pool::default();
    let now = Utc::now();
    for (name, weekly, session, neon, shared) in
        [("google.json", 25, 2, 0.0, 0.75), ("google-caniko2.json", 48, 1, 0.8, 0.01), ("google-filiz.json", 30, 3, 0.5, 0.75)]
    {
        let mut accounts = pool::parse_credentials(name, &json!({"type":"google","access_token":name}), false).unwrap();
        accounts[0].windows = parse_antigravity_summary(
            &json!({"buckets":[
                {"bucketId":"gemini-5h", "window":"5h", "remainingFraction":neon, "resetTime":now + TimeDelta::hours(session)},
                {"bucketId":"gemini-weekly", "window":"weekly", "remainingFraction":0.75, "resetTime":now + TimeDelta::hours(weekly)},
                {"bucketId":"gemini-argon-5h", "window":"5h", "remainingFraction":0.995, "resetTime":now + TimeDelta::hours(session)},
                {"bucketId":"gemini-argon-weekly", "window":"weekly", "remainingFraction":0.995, "resetTime":now + TimeDelta::hours(weekly)},
                {"bucketId":"3p-weekly", "window":"weekly", "remainingFraction":shared, "resetTime":now + TimeDelta::hours(20)}
            ]}),
            now,
        );
        pool.insert(accounts);
    }
    const NEON: &str = "gemini-4-neon-high";
    const ARGON: &str = "gemini-4-argon-high";
    let pick = |pool: &mut Pool, model| pool.pick(Lane::Google, (None, None), model, None, &[], now).unwrap().id;
    pool.policy.strategy = SoonestReset;
    assert_eq!(pick(&mut pool, NEON), "google-filiz.json");
    assert_eq!(pick(&mut pool, ARGON), "google.json");
    assert!(pool.accounts["google.json"].eligible(now, ""));
    assert!(pool.accounts["google.json"].quota(&pool)["windows"].as_array().unwrap().iter().all(|w| w["scoped"] == true));
    pool.policy.strategy = FillFirst;
    assert_eq!(pick(&mut pool, NEON), "google-filiz.json");

    pool.policy.strategy = SoonestReset;
    let weekly = |pool: &mut Pool, name: &str, resets_at, used_percent| {
        let w = pool.accounts.get_mut(name).unwrap().windows.iter_mut().find(|w| w.window_key == "gemini-weekly").unwrap();
        w.resets_at = resets_at;
        w.used_percent = used_percent;
    };
    weekly(&mut pool, "google-caniko2.json", Some(now + TimeDelta::hours(30)), Some(25.0));
    assert_eq!(pick(&mut pool, NEON), "google-caniko2.json");
    for name in ["google-caniko2.json", "google-filiz.json"] {
        weekly(&mut pool, name, None, Some(25.0));
    }
    assert_eq!(pick(&mut pool, NEON), "google-caniko2.json");
    weekly(&mut pool, "google-caniko2.json", Some(now + TimeDelta::hours(30)), Some(100.0));
    assert_eq!(pick(&mut pool, NEON), "google-filiz.json");

    let fallback = json!({"models":{
        (NEON): {"quotaInfo":{"resetTime": now + TimeDelta::hours(1)}},
        (ARGON): {"quotaInfo":{"remainingFraction":0.995}}
    }});
    let filiz = pool.accounts.get_mut("google-filiz.json").unwrap();
    filiz.windows = parse_antigravity_models_fallback(&fallback, now);
    assert!(!filiz.eligible(now, NEON));
    assert!(filiz.eligible(now, ARGON));
}

#[test]
fn google_preview_uses_neon_reset_order_and_eligibility() {
    use integrations::providers::antigravity::parse_antigravity_summary;

    let mut pool = Pool::default();
    pool.policy.strategy = SoonestReset;
    let now = Utc::now();
    let at = |hours| now + TimeDelta::hours(hours);
    for (id, neon, remaining, argon, third_party) in [
        ("google-a.json", Some(at(30)), 0.5, at(40), at(1)),
        ("google-untouched.json", None, 1.0, at(2), at(40)),
        ("google-window.json", Some(at(8)), 0.0, at(40), at(40)),
        ("google-cooldown.json", Some(at(10)), 0.5, at(40), at(40)),
        ("google-z.json", Some(at(20)), 0.5, at(4), at(30)),
    ] {
        let mut accounts = pool::parse_credentials(id, &json!({"type":"google","access_token":id}), false).unwrap();
        accounts[0].windows = parse_antigravity_summary(
            &json!({"buckets":[
                {"bucketId":"gemini-weekly","window":"weekly","remainingFraction":remaining,"resetTime":neon},
                {"bucketId":"gemini-argon-weekly","window":"weekly","remainingFraction":0.5,"resetTime":argon},
                {"bucketId":"3p-weekly","window":"weekly","remainingFraction":0.5,"resetTime":third_party},
            ]}),
            now,
        );
        pool.insert(accounts);
    }
    let cooldown = pool::Cooldown::new(at(1), false, now);
    pool.accounts.get_mut("google-cooldown.json").unwrap().scoped_cooldowns.insert("gemini".into(), cooldown);
    pool.accounts.get_mut("google-z.json").unwrap().scoped_cooldowns.insert("3p".into(), cooldown);

    for (model, scope, expected) in [
        ("gemini-4-neon", "gemini", "google-z.json"),
        ("gemini-4-neon-low", "gemini", "google-z.json"),
        ("gemini-4-neon-medium", "gemini", "google-z.json"),
        ("gemini-4-neon-high", "gemini", "google-z.json"),
        ("gemini-4-neon-xhigh", "gemini", "google-z.json"),
        ("gemini-pro-orchestrator-neon", "gemini", "google-z.json"),
        ("gemini-argon", "gemini-argon", "google-untouched.json"),
        ("gemini-4-argon-high", "gemini-argon", "google-untouched.json"),
        ("claude-opus-4", "3p", "google-a.json"),
        ("gpt-5", "3p", "google-a.json"),
        ("orchestrator-neon", "other", "google-a.json"),
    ] {
        assert_eq!(pool::model_cooldown_scope(Lane::Google, model).as_deref(), Some(scope), "{model}");
        for window in &pool.accounts["google-a.json"].windows {
            assert_eq!(pool::window_applies_to_model(window, model), window.window_key == format!("{scope}-weekly"), "{model}");
        }
        assert_eq!(pool.pick(Lane::Google, (None, None), model, None, &[], now).unwrap().id, expected, "{model}");
    }
    assert_eq!(pool.preview(Lane::Google).as_deref(), Some("google-z.json"));
}

#[test]
fn google_preview_ranks_allowlisted_credentials_by_gemini_quota() {
    use integrations::providers::antigravity::parse_antigravity_summary;

    let mut pool = Pool::default();
    let now = Utc::now();
    let at = |hours| now + TimeDelta::hours(hours);
    for (id, model, reset, remaining, other_remaining) in
        [("google-a.json", "gemini-3.8-flash", at(20), 0.6, 0.01), ("google-z.json", "gemini-4-neon-high", at(30), 0.2, 0.9)]
    {
        let mut accounts = pool::parse_credentials(id, &json!({"type":"google","access_token":id,"models":[model]}), false).unwrap();
        assert_eq!(accounts[0].models, [model]);
        accounts[0].windows = parse_antigravity_summary(
            &json!({"buckets":[
                {"bucketId":"gemini-weekly","window":"weekly","remainingFraction":remaining,"resetTime":reset},
                {"bucketId":"gemini-argon-weekly","window":"weekly","remainingFraction":other_remaining,"resetTime":at(1)},
                {"bucketId":"3p-weekly","window":"weekly","remainingFraction":other_remaining,"resetTime":at(1)},
            ]}),
            now,
        );
        pool.insert(accounts);
    }

    pool.policy.strategy = SoonestReset;
    assert_eq!(pool.preview(Lane::Google).as_deref(), Some("google-a.json"));
    pool.policy.strategy = FillFirst;
    assert_eq!(pool.preview(Lane::Google).as_deref(), Some("google-z.json"));
    assert_eq!(pool.pick(Lane::Google, (None, None), "gemini-4-neon-high", None, &[], now).unwrap().id, "google-z.json");
    assert!(pool.pick(Lane::Google, (None, None), "gemini-4-neon", None, &[], now).is_none());

    for account in pool.accounts.values_mut() {
        account.windows.iter_mut().find(|w| w.window_key == "gemini-weekly").unwrap().used_percent = Some(100.0);
    }
    let restricted = [("google-3p.json", "claude-opus-5-5"), ("google-argon.json", "gemini-4-argon")];
    for (id, model) in restricted {
        pool.insert(pool::parse_credentials(id, &json!({"type":"google","access_token":id,"models":[model]}), false).unwrap());
    }
    for strategy in [SoonestReset, FillFirst, RoundRobin, WeightedRoundRobin] {
        pool.policy.strategy = strategy;
        assert_eq!(pool.preview(Lane::Google), None);
        for (id, model) in restricted {
            assert_eq!(pool.pick(Lane::Google, (None, None), model, None, &[], now).unwrap().id, id, "{model}");
        }
    }
    pool.overrides.insert(Lane::Google, "google-3p.json".into());
    assert_eq!(pool.preferred(Lane::Google), Some("google-3p.json"));
    assert_eq!(pool.preview(Lane::Google), None);

    // Nonstandard bucket keys scoped to an exact Gemini model block preview for both allowlisted and unrestricted credentials.
    for with_allowlist in [true, false] {
        let mut custom_pool = Pool::default();
        let raw = if with_allowlist {
            json!({"type":"google","access_token":"c","models":["gemini-4-neon-high"]})
        } else {
            json!({"type":"google","access_token":"c"})
        };
        let mut custom = pool::parse_credentials("google-custom.json", &raw, false).unwrap();
        custom[0].windows = parse_antigravity_summary(
            &json!({"groups":[{"displayName":"gemini-4-neon-high","buckets":[
                {"bucketId":"custom-neon","window":"weekly","remainingFraction":0.0,"resetTime":at(10)},
            ]}]}),
            now,
        );
        custom_pool.insert(custom);
        assert_eq!(custom_pool.preview(Lane::Google), None, "with_allowlist={with_allowlist}");
        assert!(custom_pool.pick(Lane::Google, (None, None), "gemini-4-neon-high", None, &[], now).is_none());
    }

    // Multi-model allowlisted and unrestricted credentials both compare complete (weekly, session) pairs per model.
    for with_allowlist in [true, false] {
        let mut pair_pool = Pool::default();
        pair_pool.policy.strategy = SoonestReset;
        for (id, neon_w, neon_s, flash_w, flash_s) in [("google-a.json", 10, 5, 20, 1), ("google-b.json", 10, 3, 10, 2)] {
            let raw = if with_allowlist {
                json!({"type":"google","access_token":id,"models":["gemini-4-neon-high","gemini-3.8-flash"]})
            } else {
                json!({"type":"google","access_token":id})
            };
            let mut accounts = pool::parse_credentials(id, &raw, false).unwrap();
            accounts[0].windows = parse_antigravity_summary(
                &json!({"groups":[
                    {"displayName":"gemini-4-neon-high","buckets":[
                        {"bucketId":"custom-neon-w","window":"weekly","remainingFraction":0.5,"resetTime":at(neon_w)},
                        {"bucketId":"custom-neon-s","window":"5h","remainingFraction":0.5,"resetTime":at(neon_s)},
                    ]},
                    {"displayName":"gemini-3.8-flash","buckets":[
                        {"bucketId":"custom-flash-w","window":"weekly","remainingFraction":0.5,"resetTime":at(flash_w)},
                        {"bucketId":"custom-flash-s","window":"5h","remainingFraction":0.5,"resetTime":at(flash_s)},
                    ]},
                ]}),
                now,
            );
            pair_pool.insert(accounts);
        }
        assert_eq!(pair_pool.preview(Lane::Google).as_deref(), Some("google-b.json"), "with_allowlist={with_allowlist}");
    }

    // Unrestricted Google accounts also consider nonstandard exact-model Gemini buckets in SoonestReset and FillFirst.
    let mut unrestricted = Pool::default();
    let mut a = pool::parse_credentials("google-a.json", &json!({"type":"google","access_token":"a"}), false).unwrap();
    a[0].windows = parse_antigravity_summary(
        &json!({"buckets":[{"bucketId":"gemini-weekly","window":"weekly","remainingFraction":0.8,"resetTime":at(20)}]}),
        now,
    );
    let mut z = pool::parse_credentials("google-z.json", &json!({"type":"google","access_token":"z"}), false).unwrap();
    z[0].windows = parse_antigravity_summary(
        &json!({"groups":[{"displayName":"gemini-4-neon-high","buckets":[
            {"bucketId":"custom-neon","window":"weekly","remainingFraction":0.3,"resetTime":at(10)},
        ]}]}),
        now,
    );
    unrestricted.insert(a);
    unrestricted.insert(z);
    unrestricted.policy.strategy = SoonestReset;
    assert_eq!(unrestricted.preview(Lane::Google).as_deref(), Some("google-z.json"));
    unrestricted.policy.strategy = FillFirst;
    assert_eq!(unrestricted.preview(Lane::Google).as_deref(), Some("google-z.json"));
}

#[test]
fn google_preview_ranks_model_scoped_capacity_like_live_pick() {
    use integrations::providers::antigravity::parse_antigravity_summary;

    let mut pool = Pool::default();
    let now = Utc::now();
    let model = "gemini-4-neon-high";
    for (id, remaining) in [("a.json", 0.02), ("z.json", 0.8)] {
        let mut accounts =
            pool::parse_credentials(id, &json!({"type":"google","access_token":id,"models":[model],"tier_multiplier":1.0}), false).unwrap();
        accounts[0].windows = parse_antigravity_summary(
            &json!({"groups":[{"displayName":model,"buckets":[
                {"bucketId":"custom-neon","window":"weekly","remainingFraction":remaining,"resetTime":now + TimeDelta::hours(10)}
            ]}]}),
            now,
        );
        pool.insert(accounts);
    }
    for strategy in [TierAscending, CapacityBalanced] {
        pool.policy.strategy = strategy;
        let live = pool.pick(Lane::Google, (None, None), model, None, &[], now).unwrap();
        assert_eq!(live.id, "z.json", "{strategy:?}");
        assert_eq!(pool.preview(Lane::Google).as_deref(), Some(live.id.as_str()), "{strategy:?}");
    }
}

#[test]
fn google_preview_filters_idle_capacity_per_model_like_live_pick() {
    use integrations::providers::antigravity::parse_antigravity_summary;

    let mut pool = Pool::default();
    let now = Utc::now();
    let models = ["gemini-4-neon-high", "gemini-3.8-flash"];
    for (id, supported, priority) in [("a.json", &models[..], 0), ("b.json", &models[..1], 1)] {
        let mut accounts =
            pool::parse_credentials(id, &json!({"type":"google","access_token":id,"models":supported,"tier_multiplier":1.0}), false)
                .unwrap();
        accounts[0].priority = priority;
        accounts[0].windows = supported
            .iter()
            .flat_map(|model| {
                let active = id == "a.json" && *model == models[0];
                parse_antigravity_summary(
                    &json!({"groups":[{"displayName":model,"buckets":[
                        {"bucketId":format!("custom-{model}-weekly"),"window":"weekly","remainingFraction":0.5,"resetTime":now + TimeDelta::hours(10)},
                        {"bucketId":format!("custom-{model}-session"),"window":"5h","remainingFraction":if active { 0.8 } else { 1.0 },
                         "resetTime":active.then_some(now + TimeDelta::hours(2))}
                    ]}]}),
                    now,
                )
            })
            .collect();
        pool.insert(accounts);
    }
    for strategy in [TierAscending, CapacityBalanced] {
        pool.policy.strategy = strategy;
        for model in models {
            let live = pool.pick(Lane::Google, (None, None), model, None, &[], now).unwrap();
            assert_eq!(live.id, "a.json", "{strategy:?}: {model}");
        }
        assert_eq!(pool.preview(Lane::Google).as_deref(), Some("a.json"), "{strategy:?}");
    }
}

#[test]
fn google_preview_isolates_idle_gate_per_model_across_tiers() {
    use integrations::providers::antigravity::parse_antigravity_summary;

    let mut pool = Pool::default();
    let now = Utc::now();
    let neon = "gemini-4-neon-high";
    let flash = "gemini-3.8-flash";

    // Account A (20x): idle Neon (4/h, 20.0 session capacity) + active Flash (2.5/h).
    let mut ultra = pool::parse_credentials(
        "a.json",
        &json!({"type":"google","access_token":"a","models":[neon, flash],"tier_multiplier":20.0}),
        false,
    )
    .unwrap();
    ultra[0].windows = parse_antigravity_summary(
        &json!({"groups":[
            {"displayName":neon,"buckets":[
                {"bucketId":"custom-neon-5h","window":"5h","remainingFraction":1.0,"resetTime":null}
            ]},
            {"displayName":flash,"buckets":[
                {"bucketId":"custom-flash-5h","window":"5h","remainingFraction":0.5,"resetTime":now + TimeDelta::hours(4)}
            ]}
        ]}),
        now,
    );
    pool.insert(ultra);

    // Account B (5x): active Neon only (0.8 remaining, <1h reset -> 4/h, 4.0 session capacity).
    let mut mid =
        pool::parse_credentials("b.json", &json!({"type":"google","access_token":"b","models":[neon],"tier_multiplier":5.0}), false)
            .unwrap();
    mid[0].windows = parse_antigravity_summary(
        &json!({"groups":[
            {"displayName":neon,"buckets":[
                {"bucketId":"custom-neon-5h","window":"5h","remainingFraction":0.8,"resetTime":now + TimeDelta::minutes(30)}
            ]}
        ]}),
        now,
    );
    pool.insert(mid);

    pool.policy.strategy = CapacityBalanced;
    assert_eq!(pool.pick(Lane::Google, (None, None), neon, None, &[], now).unwrap().id, "a.json");
    assert_eq!(pool.pick(Lane::Google, (None, None), flash, None, &[], now).unwrap().id, "a.json");
    assert_eq!(pool.preview(Lane::Google).as_deref(), Some("a.json"));

    pool.policy.strategy = TierAscending;
    assert_eq!(pool.pick(Lane::Google, (None, None), neon, None, &[], now).unwrap().id, "b.json");
    assert_eq!(pool.pick(Lane::Google, (None, None), flash, None, &[], now).unwrap().id, "a.json");
    assert_eq!(pool.preview(Lane::Google).as_deref(), Some("b.json"));
}

#[test]
fn google_preview_includes_unrestricted_accounts_in_concrete_model_idle_gate() {
    use integrations::providers::antigravity::parse_antigravity_summary;

    let mut pool = Pool::default();
    let now = Utc::now();
    let neon = "gemini-4-neon-high";

    // Unrestricted active 1x account: 20% left resetting in 30m -> 0.20/h.
    let mut unrestricted =
        pool::parse_credentials("a.json", &json!({"type":"google","access_token":"a","tier_multiplier":1.0}), false).unwrap();
    unrestricted[0].windows = parse_antigravity_summary(
        &json!({"groups":[{"displayName":"Gemini","buckets":[
            {"bucketId":"gemini-pro","window":"5h","remainingFraction":0.2,"resetTime":now + TimeDelta::minutes(30)}
        ]}]}),
        now,
    );
    pool.insert(unrestricted);

    // Neon-only idle 1x account: 100% left in a 5h window -> 0.20/h.
    let mut neon_only =
        pool::parse_credentials("b.json", &json!({"type":"google","access_token":"b","models":[neon],"tier_multiplier":1.0}), false)
            .unwrap();
    neon_only[0].windows = parse_antigravity_summary(
        &json!({"groups":[{"displayName":neon,"buckets":[
            {"bucketId":"custom-neon-5h","window":"5h","remainingFraction":1.0,"resetTime":null}
        ]}]}),
        now,
    );
    pool.insert(neon_only);

    for strategy in [TierAscending, CapacityBalanced] {
        pool.policy.strategy = strategy;
        assert_eq!(pool.pick(Lane::Google, (None, None), neon, None, &[], now).unwrap().id, "a.json", "{strategy:?}");
        assert_eq!(pool.preview(Lane::Google).as_deref(), Some("a.json"), "{strategy:?}");
    }

    // Reversed: unrestricted idle account must not bypass the Neon active gate via a generic GoogleGemini score.
    let mut reversed = Pool::default();
    let mut unrestricted_idle =
        pool::parse_credentials("a.json", &json!({"type":"google","access_token":"a","tier_multiplier":1.0}), false).unwrap();
    unrestricted_idle[0].windows = parse_antigravity_summary(
        &json!({"groups":[{"displayName":"Gemini","buckets":[
            {"bucketId":"gemini-pro","window":"5h","remainingFraction":1.0,"resetTime":null}
        ]}]}),
        now,
    );
    reversed.insert(unrestricted_idle);

    let mut neon_active =
        pool::parse_credentials("b.json", &json!({"type":"google","access_token":"b","models":[neon],"tier_multiplier":1.0}), false)
            .unwrap();
    neon_active[0].windows = parse_antigravity_summary(
        &json!({"groups":[{"displayName":neon,"buckets":[
            {"bucketId":"custom-neon-5h","window":"5h","remainingFraction":0.2,"resetTime":now + TimeDelta::minutes(30)}
        ]}]}),
        now,
    );
    reversed.insert(neon_active);

    for strategy in [TierAscending, CapacityBalanced] {
        reversed.policy.strategy = strategy;
        assert_eq!(reversed.pick(Lane::Google, (None, None), neon, None, &[], now).unwrap().id, "b.json", "{strategy:?}");
        assert_eq!(reversed.preview(Lane::Google).as_deref(), Some("b.json"), "{strategy:?}");
    }
}

#[test]
fn google_preview_discovers_peer_models_before_filtering_unrestricted_accounts() {
    use integrations::providers::antigravity::parse_antigravity_summary;

    let mut pool = Pool::default();
    let now = Utc::now();
    let neon = "gemini-4-neon-high";
    let flash = "gemini-3.8-flash";

    // Unrestricted 1x account with exhausted Neon still serves Flash live.
    let mut unrestricted =
        pool::parse_credentials("a.json", &json!({"type":"google","access_token":"a","tier_multiplier":1.0}), false).unwrap();
    unrestricted[0].priority = 1;
    unrestricted[0].windows = parse_antigravity_summary(
        &json!({"groups":[{"displayName":neon,"buckets":[
            {"bucketId":"custom-neon","window":"weekly","remainingFraction":0.0,"resetTime":now + TimeDelta::hours(10)}
        ]}]}),
        now,
    );
    pool.insert(unrestricted);

    // Quota-blocked Flash-only peer must still contribute Flash during model discovery.
    let mut flash_only =
        pool::parse_credentials("b.json", &json!({"type":"google","access_token":"b","models":[flash],"tier_multiplier":1.0}), false)
            .unwrap();
    flash_only[0].windows = parse_antigravity_summary(
        &json!({"groups":[{"displayName":flash,"buckets":[
            {"bucketId":"custom-flash","window":"weekly","remainingFraction":0.0,"resetTime":now + TimeDelta::hours(10)}
        ]}]}),
        now,
    );
    pool.insert(flash_only);

    // Healthy higher-tier Neon-only peer would win if quota-blocked `b.json` were excluded before discovery.
    let mut neon_ultra =
        pool::parse_credentials("c.json", &json!({"type":"google","access_token":"c","models":[neon],"tier_multiplier":20.0}), false)
            .unwrap();
    neon_ultra[0].windows = parse_antigravity_summary(
        &json!({"groups":[{"displayName":neon,"buckets":[
            {"bucketId":"custom-neon","window":"weekly","remainingFraction":0.8,"resetTime":now + TimeDelta::hours(10)}
        ]}]}),
        now,
    );
    pool.insert(neon_ultra);

    pool.policy.strategy = TierAscending;
    assert_eq!(pool.pick(Lane::Google, (None, None), flash, None, &[], now).unwrap().id, "a.json");
    assert_eq!(pool.preview(Lane::Google).as_deref(), Some("a.json"));

    // QuotaExhausted probe backoff on the Flash-only peer must keep Flash discoverable while excluding `b.json` even if preferred.
    let flash_peer = pool.accounts.get_mut("b.json").unwrap();
    flash_peer.windows.clear();
    let mut backoff =
        crate::error_classify::local_error(AccountErrorKind::QuotaExhausted, AccountErrorSource::QuotaProbe, "Quota probe backoff active.");
    backoff.occurred_at = now;
    backoff.backoff_until = Some(now + TimeDelta::hours(1));
    flash_peer.last_error = Some(backoff);
    pool.overrides.insert(Lane::Google, "b.json".into());
    assert_eq!(pool.pick(Lane::Google, (None, None), flash, None, &[], now).unwrap().id, "a.json");
    assert_eq!(pool.preview(Lane::Google).as_deref(), Some("a.json"));

    // An unrestricted account with exhausted Neon plus a healthy general Gemini window still previews for other Gemini models.
    let mut mixed = Pool::default();
    let mut general = pool::parse_credentials("a.json", &json!({"type":"google","access_token":"a","tier_multiplier":1.0}), false).unwrap();
    general[0].windows = parse_antigravity_summary(
        &json!({"groups":[
            {"displayName":neon,"buckets":[
                {"bucketId":"custom-neon","window":"weekly","remainingFraction":0.0,"resetTime":now + TimeDelta::hours(10)}
            ]},
            {"displayName":"Gemini","buckets":[
                {"bucketId":"gemini-weekly","window":"weekly","remainingFraction":0.8,"resetTime":now + TimeDelta::hours(20)}
            ]}
        ]}),
        now,
    );
    mixed.insert(general);
    for strategy in [TierAscending, CapacityBalanced] {
        mixed.policy.strategy = strategy;
        assert_eq!(mixed.pick(Lane::Google, (None, None), flash, None, &[], now).unwrap().id, "a.json", "{strategy:?}");
        assert_eq!(mixed.preview(Lane::Google).as_deref(), Some("a.json"), "{strategy:?}");
    }

    // Without measured positive headroom on the general Gemini window, exhausted Neon leaves preview empty.
    let mut unavailable_general = Pool::default();
    let mut unmeasured =
        pool::parse_credentials("a.json", &json!({"type":"google","access_token":"a","tier_multiplier":1.0}), false).unwrap();
    unmeasured[0].windows = parse_antigravity_summary(
        &json!({"groups":[
            {"displayName":neon,"buckets":[
                {"bucketId":"custom-neon","window":"weekly","remainingFraction":0.0,"resetTime":now + TimeDelta::hours(10)}
            ]},
            {"displayName":"Gemini","buckets":[
                {"bucketId":"gemini-weekly","window":"weekly","resetTime":now + TimeDelta::hours(20)}
            ]}
        ]}),
        now,
    );
    unavailable_general.insert(unmeasured);
    for strategy in [TierAscending, CapacityBalanced] {
        unavailable_general.policy.strategy = strategy;
        assert_eq!(unavailable_general.preview(Lane::Google), None, "{strategy:?}");
    }

    // SoonestReset and FillFirst also rank unrestricted custom-scoped windows against peer-advertised models.
    let mut legacy = Pool::default();
    let mut scoped_neon =
        pool::parse_credentials("a.json", &json!({"type":"google","access_token":"a","tier_multiplier":1.0}), false).unwrap();
    scoped_neon[0].windows = parse_antigravity_summary(
        &json!({"groups":[{"displayName":"neon","buckets":[
            {"bucketId":"custom-neon","window":"weekly","remainingFraction":0.2,"resetTime":now + TimeDelta::hours(5)}
        ]}]}),
        now,
    );
    legacy.insert(scoped_neon);

    let mut peer =
        pool::parse_credentials("b.json", &json!({"type":"google","access_token":"b","models":[neon],"tier_multiplier":1.0}), false)
            .unwrap();
    peer[0].windows = parse_antigravity_summary(
        &json!({"groups":[{"displayName":neon,"buckets":[
            {"bucketId":"gemini-weekly","window":"weekly","remainingFraction":0.8,"resetTime":now + TimeDelta::hours(20)}
        ]}]}),
        now,
    );
    legacy.insert(peer);

    for strategy in [SoonestReset, FillFirst] {
        legacy.policy.strategy = strategy;
        assert_eq!(legacy.pick(Lane::Google, (None, None), neon, None, &[], now).unwrap().id, "a.json", "{strategy:?}");
        assert_eq!(legacy.preview(Lane::Google).as_deref(), Some("a.json"), "{strategy:?}");
    }
}

#[test]
fn preview_keeps_non_google_lanes_model_agnostic() {
    use integrations::providers::{
        claude::parse_claude_oauth_usage,
        opencode::{parse_chatgpt_wham_usage, parse_opencode_go_usage},
    };

    let mut pool = Pool::default();
    pool.policy.strategy = SoonestReset;
    let now = Utc::now();
    for lane in [Lane::Claude, Lane::Codex, Lane::Go] {
        for (suffix, hours, used) in [("a", 20, 40), ("blocked", 1, 100), ("z", 10, 40)] {
            let id = format!("{}-{suffix}.json", lane.name());
            let mut accounts = pool::parse_credentials(&id, &json!({"type":lane.name(),"access_token":id}), false).unwrap();
            let reset = now + TimeDelta::hours(hours);
            accounts[0].windows = match lane {
                Lane::Claude => parse_claude_oauth_usage(
                    &json!({
                        "five_hour":{"utilization":used,"resets_at":now + TimeDelta::hours(2)},
                        "seven_day":{"utilization":40,"resets_at":reset},
                    }),
                    now,
                ),
                Lane::Codex => {
                    parse_chatgpt_wham_usage(
                        &json!({"rate_limit":{"secondary_window":{"used_percent":used,"reset_at":reset.timestamp()}}}),
                        now,
                    )
                    .1
                }
                Lane::Go => parse_opencode_go_usage(&json!({"usage":{"weekly":{"percent":used,"resetsAt":reset}}}), now),
                Lane::Google => unreachable!(),
            };
            pool.insert(accounts);
        }
        let expected = format!("{}-z.json", lane.name());
        assert_eq!(pool.preview(lane).as_deref(), Some(expected.as_str()));
    }

    let mut scoped_only = pool::parse_credentials("claude-0.json", &json!({"type":"claude","access_token":"scoped"}), false).unwrap();
    scoped_only[0].windows =
        parse_claude_oauth_usage(&json!({"seven_day_opus":{"utilization":40,"resets_at":now + TimeDelta::hours(1)}}), now);
    pool.insert(scoped_only);
    assert_eq!(pool.preview(Lane::Claude).as_deref(), Some("claude-z.json"));
    pool.accounts.retain(|id, _| id == "claude-0.json");
    pool.accounts.get_mut("claude-0.json").unwrap().windows[0].used_percent = Some(100.0);
    assert_eq!(pool.preview(Lane::Claude).as_deref(), Some("claude-0.json"));
    assert!(pool.pick(Lane::Claude, (None, None), "claude-opus-4", None, &[], now).is_none());
}

#[test]
fn antigravity_affinity_yields_to_the_soonest_weekly_reset_with_5h_quota() {
    use integrations::providers::antigravity::parse_antigravity_summary;
    let mut pool = Pool::default();
    let now = Utc::now();
    let windows = |weekly, five_hour_left| {
        parse_antigravity_summary(
            &json!({"buckets":[
                {"bucketId":"gemini-5h", "window":"5h", "remainingFraction":five_hour_left, "resetTime":now + TimeDelta::hours(2)},
                {"bucketId":"gemini-weekly", "window":"weekly", "remainingFraction":0.5, "resetTime":now + TimeDelta::hours(weekly)}
            ]}),
            now,
        )
    };
    for (name, weekly) in [("soon.json", 10), ("late.json", 40)] {
        let mut accounts = pool::parse_credentials(name, &json!({"type":"google","access_token":name}), false).unwrap();
        accounts[0].windows = windows(weekly, 0.0);
        pool.insert(accounts);
    }
    pool.policy.strategy = SoonestReset;
    pool.accounts.get_mut("late.json").unwrap().windows = windows(40, 0.5);
    let pick = |pool: &mut Pool| pool.pick(Lane::Google, (Some("s"), None), "gemini-4-neon-high", None, &[], now).unwrap().id;
    // soon.json has no 5-hour quota left, so the session lands on late.json and binds there.
    assert_eq!(pick(&mut pool), "late.json");
    pool.bind(Lane::Google, "s", "late.json");
    assert_eq!(pick(&mut pool), "late.json");
    // Once soon.json's 5-hour window frees up, the bound session moves back to it.
    pool.accounts.get_mut("soon.json").unwrap().windows = windows(10, 0.5);
    assert_eq!(pick(&mut pool), "soon.json");
    // Other strategies keep plain stickiness.
    pool.policy.strategy = FillFirst;
    assert_eq!(pick(&mut pool), "late.json");
}

#[test]
fn round_robin_cursors_follow_eligible_accounts() {
    for strategy in [RoundRobin, WeightedRoundRobin] {
        for (lane, first, second) in [(Lane::Google, "gemini-neon", "gemini-argon"), (Lane::Claude, "claude-opus-4", "claude-sonnet-4")] {
            let mut pool = Pool::default();
            pool.policy.strategy = strategy;
            for (name, models) in [("a.json", vec![first]), ("b.json", vec![first, second]), ("c.json", vec![second])] {
                pool.insert(
                    pool::parse_credentials(name, &json!({"type":lane.name(),"access_token":name,"models":models}), false).unwrap(),
                );
            }
            let picks = [first, second, first, second].map(|model| pool.pick(lane, (None, None), model, None, &[], Utc::now()).unwrap().id);
            assert_eq!(picks, ["a.json", "b.json", "b.json", "c.json"]);
        }
    }
}

#[test]
fn capacity_balanced_uses_effective_tier_for_unmeasured_accounts() {
    let mut pool = Pool::default();
    pool.policy.strategy = CapacityBalanced;
    for (id, tier) in [("a.json", 1.0), ("z.json", 20.0)] {
        pool.insert(pool::parse_credentials(id, &json!({"type": "claude", "access_token": id, "tier_multiplier": tier}), false).unwrap());
    }
    let now = Utc::now();
    assert_eq!(pool.pick(Lane::Claude, (None, None), "", None, &[], now).unwrap().id, "z.json");
    pool.accounts.get_mut("a.json").unwrap().windows.push(capacity_window("5h", 40.0, Some(now + TimeDelta::hours(2)), now));
    assert_eq!(pool.pick(Lane::Claude, (None, None), "", None, &[], now).unwrap().id, "a.json");
}

fn capacity_window(key: &str, left: f64, reset: Option<DateTime<Utc>>, now: DateTime<Utc>) -> contracts::providers::QuotaWindow {
    serde_json::from_value(json!({
        "window_key": key, "label": key, "unit": "percent", "used_percent": 100.0 - left,
        "remaining_percent": left, "resets_at": reset, "observation_state": "measured", "observed_at": now,
    }))
    .unwrap()
}

#[test]
fn audit_capacity_scores_use_rolling_duration_and_weekly_not_monthly() {
    let now = Utc::now();
    for (lane, kind, model) in [(Lane::Claude, "claude", "claude-fixture"), (Lane::Go, "opencode-go", "test-model")] {
        let mut pool = Pool::default();
        pool.policy.strategy = CapacityBalanced;
        for (id, windows) in if lane == Lane::Claude {
            [
                ("a.json", vec![capacity_window("5h", 100.0, None, now)]),
                ("b.json", vec![capacity_window("5h", 90.0, Some(now + TimeDelta::hours(4)), now)]),
            ]
        } else {
            [
                (
                    "a.json",
                    vec![
                        capacity_window("go_weekly", 90.0, Some(now + TimeDelta::hours(20)), now),
                        capacity_window("go_monthly", 100.0, Some(now + TimeDelta::hours(40)), now),
                    ],
                ),
                (
                    "b.json",
                    vec![
                        capacity_window("go_weekly", 80.0, Some(now + TimeDelta::hours(10)), now),
                        capacity_window("go_monthly", 100.0, Some(now + TimeDelta::hours(60)), now),
                    ],
                ),
            ]
        } {
            let mut accounts = pool::parse_credentials(id, &json!({"type":kind,"access_token":id}), false).unwrap();
            accounts[0].windows = windows;
            pool.insert(accounts);
        }
        assert_eq!(pool.pick(lane, (None, None), model, None, &[], now).unwrap().id, "b.json", "{kind}");
    }
}

#[tokio::test]
async fn audit_google_transient_peer_only_shortens_a_verified_witness() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let now = DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap();
    let transient = now + TimeDelta::minutes(1);
    let reset = now + TimeDelta::minutes(10);
    for verified_reset in [false, true] {
        {
            let mut state = proxy.state.write().await;
            let mut error = local_error(AccountErrorKind::UpstreamUnavailable, AccountErrorSource::Inference, "fixture");
            error.backoff_until = Some(transient);
            state.pool.accounts.get_mut("google-a.json").unwrap().last_error = Some(error);
            state.pool.accounts.get_mut("google-b.json").unwrap().cooldown = Some(pool::Cooldown::new(reset, verified_reset, Utc::now()));
        }
        let response = http
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-neon"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 429);
        assert!(response.headers().contains_key("retry-after"));
        let expected = format!("v1;retry_at={};wire_model=gemini-neon", transient.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        assert_eq!(
            response.headers().get(router::POOL_QUOTA_HEADER).map(|h| h.to_str().unwrap()),
            verified_reset.then_some(expected.as_str())
        );
    }
}

#[tokio::test]
async fn audit_stale_window_and_probe_backoff_are_best_effort_only() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let now = Utc::now();
    let model = "gemini-neon";
    let reset = now + TimeDelta::minutes(10);
    for probe_only in [false, true] {
        {
            let mut state = proxy.state.write().await;
            state.pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
            let a = state.pool.accounts.get_mut("google-a.json").unwrap();
            let mut window = capacity_window("5h", 0.0, Some(reset), now);
            window.stale = true;
            window.observation_state = QuotaObservationState::StaleLastGood;
            a.windows = if probe_only { vec![] } else { vec![window] };
            a.last_error = probe_only.then(|| {
                let mut error = local_error(AccountErrorKind::QuotaExhausted, AccountErrorSource::QuotaProbe, "fixture");
                error.backoff_until = Some(reset);
                error
            });
            assert_eq!(state.pool.verified_google_reset_at(model, None, now), None);
        }
        let summary: Value =
            http.management("GET", "/v8/management/model-eligibility?lane=google&model=gemini-neon", None).await.json().await.unwrap();
        assert_eq!(summary["best_effort_next_reset_at"], json!(reset));
        assert_eq!(summary["verified_next_reset_at"], Value::Null);
        let response = http
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":model}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 429);
        assert!(response.headers().contains_key("retry-after"));
        assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    }
}

#[tokio::test]
async fn audit_resetless_window_blocks_finite_non_google_retry() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let server = serve(proxy.clone().app()).await;
    let now = Utc::now();
    {
        let mut state = proxy.state.write().await;
        state.pool.accounts.get_mut("b.json").unwrap().disabled = true;
        let a = state.pool.accounts.get_mut("a.json").unwrap();
        a.cooldown = Some(pool::Cooldown::new(now + TimeDelta::minutes(2), true, now));
        a.windows = vec![capacity_window("weekly", 0.0, None, now)];
    }
    let response = Http::new(&server)
        .request("POST", "/v1/messages")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"claude-fixture"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 429);
    assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    assert!(!response.headers().contains_key("retry-after"));
}

#[tokio::test]
async fn audit_cooldown_restart_binds_credentials_and_waits_for_google_project() {
    let mock = serve(
        Router::new()
            .route("/v1internal:loadCodeAssist", post(|| async { axum::Json(json!({"cloudaicompanionProject":"audit-project"})) })),
    )
    .await;
    let dir = Scratch::new();
    let config = fixture_config(&dir, &mock);
    let auth = config.auth_dir.join("google.json");
    let write_auth = |token, project| {
        let mut raw = json!({"type":"google","access_token":token,"refresh_token":format!("{token}-refresh"),"email":"audit@example.test"});
        if let Some(project) = project {
            raw["project_id"] = json!(project);
        }
        config::write_private(&auth, &serde_json::to_vec(&raw).unwrap(), true).unwrap();
    };
    write_auth("first-token", None::<&str>);
    let now = Utc::now();
    let reset = now + TimeDelta::hours(2);
    let suppress = now + TimeDelta::minutes(2);
    let model = "gemini-neon";
    let mut original = Pool::load(&config).unwrap();
    let a = original.accounts.get_mut("google.json").unwrap();
    a.set_google_project(Some("audit-project".into()));
    a.cooldown = Some(pool::Cooldown::new(reset, true, now));
    let reader = a.begin_google_quota_read(model, None, Some(suppress), now);
    assert!(a.finish_google_quota_read(&reader, Some(suppress)));
    let path = config.state_dir.join(pool::COOLDOWN_STATE_FILE);
    let snapshot = serde_json::to_vec(&original.cooldown_state(now)).unwrap();
    config::write_private(&path, &snapshot, true).unwrap();

    let mut restored = Pool::load(&config).unwrap();
    restored.finish_startup_discovery(now);
    assert!(restored.accounts["google.json"].cooldown.is_none());
    // Writing evidence for the temporary, unhydrated route must not erase the saved project.
    restored.accounts.get_mut("google.json").unwrap().cooldown = Some(pool::Cooldown::new(suppress, false, now));
    config::write_private(&path, &serde_json::to_vec(&restored.cooldown_state(now)).unwrap(), true).unwrap();
    let proxy = Proxy::new(fixture_config(&dir, &mock)).unwrap();
    proxy.hydrate_google_metadata().await;
    {
        let state = proxy.state.read().await;
        let restored = &state.pool;
        assert_eq!(restored.accounts["google.json"].project.as_deref(), Some("audit-project"));
        assert_eq!(restored.accounts["google.json"].cooldown_until(), Some(reset));
        assert_eq!(restored.verified_google_reset_at(model, None, now), None);
        assert_eq!(restored.verified_google_reset_at(model, None, suppress), Some(reset));
    }

    config::write_private(&path, &snapshot, true).unwrap();
    write_auth("replacement-token", None);
    let mut replaced = Pool::load(&config).unwrap();
    replaced.accounts.get_mut("google.json").unwrap().set_google_project(Some("audit-project".into()));
    replaced.restore_discovered_cooldowns(now);
    assert!(replaced.accounts["google.json"].cooldown.is_none());
}

#[tokio::test]
async fn audit_cancelled_persistence_waiter_still_writes_the_snapshot() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let reset = Utc::now() + TimeDelta::minutes(10);
    proxy.state.write().await.pool.accounts.get_mut("a.json").unwrap().cooldown = Some(pool::Cooldown::new(reset, true, Utc::now()));
    let lock = proxy.cooldown_state_write.lock().await;
    let mut write = Box::pin(proxy.persist_cooldown_state());
    assert!(futures_util::poll!(&mut write).is_pending());
    drop(write);
    drop(lock);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if Pool::load(&proxy.config).unwrap().accounts["a.json"].cooldown_until() == Some(reset) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn audit_capacity_edit_preserves_codex_file_and_delete_clears_override() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let config = fixture_config(&dir, &mock);
    let auth = config.auth_dir.join("codex.json");
    let original = br#"{"type":"codex","access_token":"old-access","refresh_token":"old-refresh"}"#;
    config::write_private(&auth, original, true).unwrap();
    let proxy = Arc::new(Proxy::new(fixture_config(&dir, &mock)).unwrap());
    let server = serve(proxy.app()).await;
    let http = Http::new(&server);
    // A rotation on disk must not be rewritten (or even reread into the pool) by the capacity edit.
    let rotated = b"{ \"type\": \"codex\", \"access_token\":\"fresh-access\", \"refresh_token\":\"old-refresh\" }\n";
    config::write_private(&auth, rotated, true).unwrap();
    let edit = "/v8/management/credentials/fields";
    assert_eq!(http.management("PATCH", edit, Some(json!({"name":"codex.json","tier_multiplier":20.0}))).await.status(), 200);
    assert_eq!(fs::read(&auth).unwrap(), rotated);
    let pool = Pool::load(&config).unwrap();
    assert_eq!(pool.accounts["codex.json"].inventory(&pool)["plan"], json!({"multiplier":20.0}));
    assert_eq!(http.management("PATCH", edit, Some(json!({"name":"codex.json","disabled":false}))).await.status(), 200);
    assert_eq!(http.management("DELETE", "/v8/management/credentials?name=codex.json", None).await.status(), 200);
    config::write_private(&auth, br#"{"type":"codex","access_token":"replacement","disabled":true}"#, true).unwrap();
    let pool = Pool::load(&config).unwrap();
    assert!(pool.accounts["codex.json"].disabled);
    assert_eq!(pool.accounts["codex.json"].multiplier, None);
}

#[tokio::test]
async fn audit_mixed_edit_persists_auth_before_capacity_and_never_duplicates_metadata() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let auth = proxy.config.auth_dir.join("a.json");
    let overrides = proxy.config.state_dir.join("account-overrides.json");
    config::private_dir(&overrides).unwrap();
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .management("PATCH", "/v8/management/credentials/fields", Some(json!({"name":"a.json","disabled":true,"tier_multiplier":20.0})))
        .await;
    assert_eq!(response.status(), 500);
    let persisted: Value = serde_json::from_slice(&fs::read(auth).unwrap()).unwrap();
    assert_eq!(persisted["disabled"], true);
    assert!(persisted.get("tier_multiplier").is_none());
    assert!(Pool::load(&proxy.config).unwrap().accounts["a.json"].disabled);
    let a = proxy.state.read().await.pool.accounts["a.json"].clone();
    assert!(a.disabled);
    assert_eq!(a.multiplier, None);

    let http = Http::new(&server);
    let edit = "/v8/management/credentials/fields";
    // Metadata-only edits succeed without writing the override file.
    assert_eq!(http.management("PATCH", edit, Some(json!({"name":"a.json","disabled":false}))).await.status(), 200);
    fs::remove_dir(&overrides).unwrap();
    assert_eq!(http.management("PATCH", edit, Some(json!({"name":"a.json","priority":7,"tier_multiplier":20.0}))).await.status(), 200);
    let saved: Value = serde_json::from_slice(&fs::read(&overrides).unwrap()).unwrap();
    assert_eq!(saved["a.json"], json!({"tier_multiplier":20.0,"credential_fingerprint":a.stable_credential_fingerprint()}));
    let mut legacy = saved.clone();
    legacy["a.json"]["priority"] = json!(99);
    config::write_private(&overrides, legacy.to_string().as_bytes(), true).unwrap();
    let mut restarted = Pool::load(&proxy.config).unwrap();
    assert_eq!(restarted.accounts["a.json"].priority, 7, "managed auth metadata wins even before cleanup");
    let _guard = proxy.credential_changes.write().await;
    management::change(&proxy, &mut restarted, "a.json", management::Changes { priority: Some(8), ..Default::default() }).unwrap();
    let cleaned: Value = serde_json::from_slice(&fs::read(&overrides).unwrap()).unwrap();
    assert_eq!(cleaned, saved, "only the duplicate metadata was removed");
    assert_eq!(restarted.accounts["a.json"].priority, 8);
}

#[tokio::test]
async fn audit_probe_quota_backoff_survives_restart_without_witness() {
    let mock = serve(Router::new().route("/api/oauth/usage", get(|| async { StatusCode::TOO_MANY_REQUESTS }))).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    fs::remove_file(proxy.config.auth_dir.join("b.json")).unwrap();
    let account = proxy.state.read().await.pool.accounts["a.json"].clone();
    let until = proxy.refresh_usage(&account).await.unwrap_err().backoff_until.unwrap();
    let now = Utc::now();
    {
        let restarted = Pool::load(&proxy.config).unwrap();
        let a = &restarted.accounts["a.json"];
        assert_eq!(a.last_error.as_ref().unwrap().backoff_until, Some(until));
        assert!(!a.eligible(now, ""));
        assert!(a.eligible(until, ""));
        let filter = pool::AccountFilter::shared(Lane::Claude, "claude-fixture", None);
        assert_eq!(restarted.bounded_quota_recovery(&filter, now, true), None);
        let eligibility = restarted.model_eligibility_summary(Lane::Claude, None, now);
        assert_eq!(eligibility["best_effort_next_reset_at"], json!(until));
        assert_eq!(eligibility["verified_next_reset_at"], Value::Null);
    }
}

#[tokio::test]
async fn audit_persisted_state_follows_stable_credential_not_filename_or_access_token() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let config = &proxy.config;
    for lane in ["google", "codex"] {
        let id = format!("{lane}.json");
        let path = config.auth_dir.join(&id);
        let write = |access, refresh, expires, disabled| {
            let raw = json!({"type":lane,"access_token":access,"refresh_token":refresh,"expires_at":expires,"disabled":disabled});
            config::write_private(&path, raw.to_string().as_bytes(), true).unwrap();
        };
        let now = Utc::now();
        let until = now + TimeDelta::hours(2);
        write("initial-access", "original-refresh", now, false);
        let mut pool = Pool::load(config).unwrap();
        let fingerprint = pool.accounts[&id].stable_credential_fingerprint();
        management::change(&proxy, &mut pool, &id, management::Changes { tier_multiplier: Some(json!(20.0)), ..Default::default() })
            .unwrap();
        pool.accounts.get_mut(&id).unwrap().cooldown = Some(pool::Cooldown::new(until, true, Utc::now()));
        config::write_private(
            &config.state_dir.join(pool::COOLDOWN_STATE_FILE),
            &serde_json::to_vec(&pool.cooldown_state(now)).unwrap(),
            true,
        )
        .unwrap();
        let path = config.state_dir.join("account-overrides.json");
        let mut saved: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        saved[&id]["disabled"] = json!(false);
        config::write_private(&path, saved.to_string().as_bytes(), true).unwrap();

        write("rotated-access", "original-refresh", until, false);
        let rotated = &Pool::load(config).unwrap().accounts[&id];
        assert_eq!(rotated.stable_credential_fingerprint(), fingerprint);
        assert_eq!(rotated.cooldown_until(), Some(until));
        assert_eq!(rotated.multiplier, Some(20.0));

        write("replacement-access", "replacement-refresh", until, true);
        let replacement = &Pool::load(config).unwrap().accounts[&id];
        assert_ne!(replacement.stable_credential_fingerprint(), fingerprint);
        assert!(replacement.disabled);
        assert_eq!(replacement.multiplier, None);
        assert_eq!(replacement.cooldown_until(), None);
    }
    let key = |secret| pool::parse_credentials("key.json", &json!({"type":"google","api_key":secret}), false).unwrap().remove(0);
    assert_ne!(key("AIza-first").stable_credential_fingerprint(), key("AIza-second").stable_credential_fingerprint());

    let now = Utc::now();
    let until = now + TimeDelta::hours(2);
    let discover = |pool: &mut Pool, access, expires| {
        pool::add_provenance_google(
            pool,
            "rotation-test",
            json!({"access_token":access,"refresh_token":"stable-refresh","expires_at":expires,"project_id":"fixture-project"}),
        );
        pool.accounts.values().find(|a| a.local && a.lane == Lane::Google).unwrap().id.clone()
    };
    let mut original = Pool::load(config).unwrap();
    let id = discover(&mut original, "first-provenance-access", now);
    let fingerprint = original.accounts[&id].stable_credential_fingerprint();
    management::change(&proxy, &mut original, &id, management::Changes { priority: Some(7), ..Default::default() }).unwrap();
    original.accounts.get_mut(&id).unwrap().cooldown = Some(pool::Cooldown::new(until, true, Utc::now()));
    config::write_private(
        &config.state_dir.join(pool::COOLDOWN_STATE_FILE),
        &serde_json::to_vec(&original.cooldown_state(now)).unwrap(),
        true,
    )
    .unwrap();
    let mut restarted = Pool::load(config).unwrap();
    assert_eq!(discover(&mut restarted, "rotated-provenance-access", until), id);
    let account = &restarted.accounts[&id];
    assert_eq!(account.stable_credential_fingerprint(), fingerprint);
    assert_eq!(account.priority, 7);
    assert_eq!(account.cooldown_until(), Some(until));
}

#[test]
fn audit_google_lane_summary_shares_bucket_and_reports_resetless_expiry() {
    let mut pool = Pool::default();
    let now = Utc::now();
    let reset = now + TimeDelta::hours(2);
    let mut accounts = pool::parse_credentials("google.json", &json!({"type":"google","access_token":"fixture"}), false).unwrap();
    let mut window = capacity_window("shared", 0.0, Some(reset), now);
    window.scope_model = Some("Claude & GPT (shared)".into());
    accounts[0].windows = vec![window];
    accounts[0].scoped_cooldowns.insert("3p".into(), pool::Cooldown::new(now + TimeDelta::minutes(10), true, now));
    pool.insert(accounts);
    let summary = |pool: &Pool| pool.model_eligibility_summary(Lane::Google, None, now);
    assert_eq!(summary(&pool)["verified_next_reset_at"], json!(reset));
    let a = pool.accounts.get_mut("google.json").unwrap();
    a.windows[0].scope_model = Some("gemini-2.5-pro".into());
    let cooldown = a.scoped_cooldowns.remove("3p").unwrap();
    a.scoped_cooldowns.insert("Gemini".into(), cooldown);
    assert_eq!(summary(&pool)["verified_next_reset_at"], json!(reset));
    pool.accounts.get_mut("google.json").unwrap().windows[0].resets_at = None;
    assert_eq!(summary(&pool)["best_effort_next_reset_at"], json!(now + TimeDelta::hours(1)));
    assert_eq!(summary(&pool)["verified_next_reset_at"], Value::Null);
}

#[test]
fn audit_capacity_balancing_handles_idle_unknown_and_implicit_codex_session_windows() {
    use contracts::providers::QuotaWindowKind;
    let mut pool = Pool::default();
    pool.policy.strategy = CapacityBalanced;
    let now = Utc::now();
    for id in ["a.json", "b.json"] {
        pool.insert(pool::parse_credentials(id, &json!({"type":"codex","access_token":id}), false).unwrap());
    }
    let pick = |pool: &mut Pool, session| pool.pick(Lane::Codex, (session, None), "", None, &[], now).unwrap().id;
    pool.bind(Lane::Codex, "warm", "a.json");
    let guard = pool.acquire_in_flight("a.json");
    assert_eq!(pick(&mut pool, None), "b.json");
    assert_eq!(pick(&mut pool, Some("warm")), "a.json");
    drop(guard);
    let reset = now + TimeDelta::hours(2);
    for (id, remaining, session_reset) in [("a.json", 100.0, None), ("b.json", 80.0, Some(reset))] {
        let account = pool.accounts.get_mut(id).unwrap();
        account.windows = vec![capacity_window("5h", remaining, session_reset, now), capacity_window("weekly", 90.0, Some(reset), now)];
    }
    assert_eq!(pick(&mut pool, None), "b.json", "the active clock wins at equal weekly headroom");

    let a = pool.accounts.get_mut("a.json").unwrap();
    a.windows[0] = capacity_window("primary_window", 2.0, Some(reset), now);
    a.windows[0].kind = QuotaWindowKind::Session;
    a.windows[0].window_duration_mins = None;
    a.windows[1] = capacity_window("weekly", 80.0, Some(reset), now);
    assert_eq!(contracts::providers::infer_window_duration_mins(&a.windows[0]), Some(300));
    assert_eq!(pick(&mut pool, Some("warm")), "b.json", "2% session headroom sheds warm overflow");
}

#[test]
fn capacity_balanced_prefers_burn_rate_but_preserves_ample_affinity() {
    let mut pool = Pool::default();
    pool.policy.strategy = CapacityBalanced;
    let now = Utc::now();
    for (id, tier) in [("large.json", 20.0), ("small.json", 1.0)] {
        let mut accounts =
            pool::parse_credentials(id, &json!({"type": "claude", "access_token": id, "tier_multiplier": tier}), false).unwrap();
        accounts[0].windows = vec![
            capacity_window("5h", 80.0, Some(now + TimeDelta::hours(2)), now),
            capacity_window("weekly", 90.0, Some(now + TimeDelta::hours(100)), now),
        ];
        pool.insert(accounts);
    }
    let pick = |pool: &mut Pool, session, parent| pool.pick(Lane::Claude, (session, parent), "", None, &[], now).unwrap().id;
    assert_eq!(pick(&mut pool, None, None), "large.json");
    pool.accounts.get_mut("small.json").unwrap().windows[1].resets_at = Some(now + TimeDelta::minutes(20));
    assert_eq!(pick(&mut pool, None, None), "small.json", "an imminent weekly deadline outweighs tier");
    pool.bind(Lane::Claude, "warm", "large.json");
    pool.accounts.get_mut("large.json").unwrap().windows[0] = capacity_window("5h", 5.0, Some(now + TimeDelta::hours(2)), now);
    assert_eq!(pick(&mut pool, Some("warm"), None), "large.json");
    assert_eq!(pick(&mut pool, None, Some("warm")), "large.json");
    pool.accounts.get_mut("large.json").unwrap().windows[0] = capacity_window("5h", 4.0, Some(now + TimeDelta::hours(2)), now);
    assert_eq!(pick(&mut pool, Some("warm"), None), "small.json");
    pool.accounts.get_mut("small.json").unwrap().windows[1].resets_at = Some(now + TimeDelta::hours(100));
    assert_eq!(pick(&mut pool, None, None), "small.json", "ample session room beats reserve even at a lower burn rate");
}

#[test]
fn capacity_balanced_gates_idle_clocks_and_spreads_live_attempts() {
    let mut pool = Pool::default();
    pool.policy.strategy = CapacityBalanced;
    let now = Utc::now();
    for (id, tier) in [("large.json", 20.0), ("small.json", 1.0)] {
        let mut accounts =
            pool::parse_credentials(id, &json!({"type": "codex", "access_token": id, "tier_multiplier": tier}), false).unwrap();
        accounts[0].windows = vec![capacity_window("5h", 100.0, None, now)];
        pool.insert(accounts);
    }
    let pick = |pool: &mut Pool| pool.pick(Lane::Codex, (None, None), "", None, &[], now).unwrap().id;
    assert_eq!(pick(&mut pool), "large.json", "start the largest idle clock (single-window fallback)");
    pool.accounts.get_mut("large.json").unwrap().windows[0] = capacity_window("5h", 90.0, Some(now + TimeDelta::hours(1)), now);
    pool.accounts.get_mut("small.json").unwrap().multiplier = Some(20.0);
    // Same rate: the idle account has more session capacity, but the open clock wins.
    pool.accounts.get_mut("small.json").unwrap().windows.push(capacity_window("weekly", 90.0, Some(now + TimeDelta::hours(1)), now));
    assert_eq!(pick(&mut pool), "large.json");
    pool.accounts.get_mut("small.json").unwrap().multiplier = Some(1.0);
    assert_eq!(pick(&mut pool), "large.json", "don't start a smaller clock");
    pool.accounts.get_mut("small.json").unwrap().windows[0] = capacity_window("5h", 90.0, Some(now + TimeDelta::hours(1)), now);
    let mut guards = Vec::new();
    for _ in 0..20 {
        assert_eq!(pick(&mut pool), "large.json");
        guards.push(pool.acquire_in_flight("large.json"));
    }
    assert_eq!(pick(&mut pool), "small.json");
    drop(guards);
    assert_eq!(pick(&mut pool), "large.json");
    pool.accounts.get_mut("large.json").unwrap().multiplier = Some(1.0);
    let guard = pool.acquire_in_flight("large.json");
    assert_eq!(pick(&mut pool), "small.json", "equal active tiers spread evenly");
    drop(guard);
    assert_eq!(pick(&mut pool), "large.json");
}

fn tier_test_pool(accounts: &[(&str, Option<f64>)]) -> Pool {
    let mut pool = Pool::default();
    for &(id, tier) in accounts {
        pool.insert(pool::parse_credentials(id, &json!({"type": "codex", "access_token": id, "tier_multiplier": tier}), false).unwrap());
    }
    pool
}

#[test]
fn astra_a6_ultra_plan_only_changes_tier_ordering() {
    let mut pool = tier_test_pool(&[("a-pro.json", None), ("b-ultra.json", None), ("c-explicit.json", Some(5.0))]);
    pool.accounts.get_mut("a-pro.json").unwrap().plan = Some("pro".into());
    pool.accounts.get_mut("b-ultra.json").unwrap().plan = Some("  Google AI ULTRA  ".into());
    let now = Utc::now();
    let pick = |pool: &mut Pool, tried: &[String]| pool.pick(Lane::Codex, (None, None), "", None, tried, now).unwrap().id;
    pool.accounts.get_mut("c-explicit.json").unwrap().disabled = true;
    pool.policy.strategy = WeightedRoundRobin;
    assert_eq!([(); 4].map(|_| pick(&mut pool, &[])), ["a-pro.json", "b-ultra.json", "a-pro.json", "b-ultra.json"]);
    pool.policy.strategy = CapacityBalanced;
    assert_eq!(pick(&mut pool, &[]), "a-pro.json", "equal capacity leaves the tie to account ID");
    pool.policy.strategy = TierAscending;
    pool.accounts.get_mut("c-explicit.json").unwrap().disabled = false;
    let lower_tiers = ["a-pro.json".into(), "c-explicit.json".into()];
    assert_eq!(pick(&mut pool, &[]), "a-pro.json");
    assert_eq!(pick(&mut pool, &lower_tiers[..1]), "c-explicit.json");
    assert_eq!(pick(&mut pool, &lower_tiers), "b-ultra.json");
}

#[test]
fn astra_a1_downgraded_quota_stays_unverified_when_merged_with_a_shorter_burst() {
    let now = Utc::now();
    let until = now + TimeDelta::minutes(10);
    let legacy: pool::Cooldown = serde_json::from_value(json!({"until":until,"verified_reset":true})).unwrap();
    for cooldown in [pool::Cooldown::new(until, true, now), legacy] {
        let merged = cooldown.with_verified_reset(false).merge(pool::Cooldown::burst(now + TimeDelta::minutes(1), now));
        assert_eq!(merged.until, until);
        assert!(!merged.verified_reset);
        assert_eq!(merged.quota_verified, Some(false));
    }
}

#[tokio::test]
async fn astra_a2_empty_passthrough_post_is_not_replayed() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for status in [StatusCode::OK, StatusCode::ACCEPTED] {
        let calls = Arc::new(AtomicUsize::new(0));
        let path = "/v1internal/mutation";
        let mock = serve(Router::new().route(
            path,
            post({
                let calls = calls.clone();
                move || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    status
                }
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        let server = serve(proxy.app()).await;
        let reply = Http::new(&server)
            .request("POST", path)
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-flash"}))
            .send()
            .await
            .unwrap();
        assert_eq!(reply.status(), status);
        assert!(reply.bytes().await.unwrap().is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn astra_a3_input_only_responses_never_start_rolling_windows() {
    use contracts::providers::{RollingTouchMode, RollingWindowStarterConfig};
    let claude_body =
        concat!("event: message_start\n", "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":12}}}\n\n",);
    let google_body = r#"{"response":{"usageMetadata":{"promptTokenCount":12,"totalTokenCount":12}}}"#;
    for live in [false, true] {
        let dir = Scratch::new();
        let mock = serve(
            Router::new()
                .route("/v1/messages", post(move || async move { ([("content-type", "text/event-stream")], claude_body) }))
                .route(GOOGLE_GENERATE_CONTENT, post(move || async move { ([("content-type", "application/json")], google_body) })),
        )
        .await;
        let proxy = google_routing_fixture(&dir, &mock).await;
        {
            let pool = &mut proxy.state.write().await.pool;
            pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::LiveOnly, ..Default::default() };
            pool.accounts.get_mut("b.json").unwrap().disabled = true;
            pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
            let now = Utc::now();
            pool.accounts.get_mut("a.json").unwrap().windows =
                integrations::providers::claude::parse_claude_oauth_usage(&json!({"five_hour":{"utilization":0}}), now);
            let google = pool.accounts.get_mut("google-a.json").unwrap();
            google.set_google_project(Some("fixture-project".into()));
            google.windows = integrations::providers::antigravity::parse_antigravity_summary(
                &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
                now,
            );
        }
        let server = serve(proxy.clone().app()).await;
        let http = Http::new(&server);
        for (id, model, path, scope) in
            [("a.json", "claude-fixture", "/v1/messages", "default"), ("google-a.json", "gemini-flash", GOOGLE_GENERATE_CONTENT, "gemini")]
        {
            let reply = if live {
                http.request("POST", path).bearer_auth("inference-fixture").json(&json!({"model":model})).send().await.unwrap()
            } else {
                http.management("POST", "/v8/management/usage/start-window", Some(json!({"auth_index":id,"model":model}))).await
            };
            assert_eq!(reply.status(), if live { StatusCode::OK } else { StatusCode::BAD_GATEWAY }, "{id}");
            reply.bytes().await.unwrap();
            let state = proxy.state.read().await;
            let pool = &state.pool;
            let status = pool.rolling_touches.account_status(&pool.accounts[id], &pool.rolling_starter, Utc::now()).unwrap();
            assert!(status.scopes[scope].last_started_at.is_none(), "{id} live={live}");
            assert!(status.scopes[scope].backoff_until.is_some(), "a reserved {id} touch must fail: live={live}");
            assert!(state.usage_refreshes.is_empty(), "failed touches cannot trigger a post-touch probe");
        }
    }
}

#[tokio::test]
async fn astra_a7_a9_sweep_respects_lane_and_the_models_weekly_limit() {
    use contracts::providers::{RollingTouchMode, RollingWindowStarterConfig};
    let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
    let generate = {
        let sent = sent.clone();
        move |axum::Json(body): axum::Json<Value>| async move {
            sent.lock().unwrap().push(body["model"].as_str().unwrap().to_owned());
            axum::Json(json!({"usage":{"output_tokens":1},"response":{"candidates":[{"finishReason":"STOP"}]}}))
        }
    };
    let idle_google = json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]});
    let mock = serve(
        Router::new()
            .route("/v1/messages", post(generate.clone()))
            .route(GOOGLE_GENERATE_CONTENT, post(generate.clone()))
            .route(CODEX_RESPONSES, post(generate))
            .route(GOOGLE_LOAD_CODE_ASSIST, post(|| async { axum::Json(json!({"cloudaicompanionProject":"fixture-project"})) }))
            .route(
                GOOGLE_RETRIEVE_QUOTA_SUMMARY,
                post({
                    let idle_google = idle_google.clone();
                    move || async move { axum::Json(idle_google) }
                }),
            )
            .route(
                "/api/oauth/usage",
                get(|| async { axum::Json(json!({"five_hour":{"utilization":1,"resets_at": Utc::now()+TimeDelta::hours(5)}})) }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.rolling_starter = RollingWindowStarterConfig {
            enabled: true,
            mode: RollingTouchMode::Synthetic,
            stagger_mins: 0,
            model_id: Some("claude-opus-4".into()),
            ..Default::default()
        };
        let now = Utc::now();
        let claude = pool.accounts.get_mut("a.json").unwrap();
        claude.models = vec!["claude-opus-4".into(), "claude-sonnet-4".into()];
        claude.windows = integrations::providers::claude::parse_claude_oauth_usage(
            &json!({"five_hour":{"utilization":0},"seven_day_opus":{"utilization":100,"resets_at":now+TimeDelta::days(1)}}),
            now,
        );
        pool.accounts.get_mut("b.json").unwrap().disabled = true;
        pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
        let google = pool.accounts.get_mut("google-a.json").unwrap();
        google.models = vec!["gemini-flash".into()];
        google.windows = integrations::providers::antigravity::parse_antigravity_summary(&idle_google, now);
        let mut codex = pool::parse_credentials("codex.json", &json!({"type":"codex","access_token":"codex"}), false).unwrap();
        codex[0].windows = integrations::providers::opencode::parse_chatgpt_wham_usage(
            &json!({"rate_limit":{"primary_window":{"used_percent":0,"limit_window_seconds":18000}}}),
            now,
        )
        .1;
        pool.insert(codex);
    }
    let result = management::sweep_rolling_windows(&proxy, false, Some("google")).await;
    assert_eq!(json!(result)["attempted"], 0, "pre-hydration quota cannot start an automatic touch");
    let google = proxy.state.read().await.pool.accounts["google-a.json"].clone();
    assert_eq!(google.project.as_deref(), Some("fixture-project"));
    proxy.refresh_usage(&google).await.unwrap();
    let server = serve(proxy.app()).await;
    let http = Http::new(&server);
    let start =
        http.management("POST", "/v8/management/usage/start-window", Some(json!({"auth_index":"a.json","model":"claude-opus-4"}))).await;
    assert_eq!(start.status(), StatusCode::CONFLICT);
    for (family, expected) in [("codex", vec![]), ("google", vec!["gemini-flash"]), ("anthropic", vec!["claude-sonnet-4"])] {
        let path = format!("/v8/management/usage/start-window/sweep?family={family}");
        let reply = http.management("POST", &path, None).await;
        assert_eq!(reply.status(), StatusCode::OK);
        let result: Value = reply.json().await.unwrap();
        assert_eq!(result["attempted"], expected.len(), "{family}");
        assert_eq!(result["succeeded"], expected.len(), "{family}");
        assert_eq!(std::mem::take(&mut *sent.lock().unwrap()), expected, "{family}");
    }
}

#[tokio::test]
async fn astra_a8_google_403_expired_credentials_refresh_once_before_project_discovery() {
    let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mock = serve(
        Router::new()
            .route(
                "/test/google-token",
                post({
                    let attempts = attempts.clone();
                    move || async move {
                        attempts.lock().unwrap().push("refresh".to_owned());
                        axum::Json(json!({"access_token":"fresh-token","expires_in":3600}))
                    }
                }),
            )
            .route(
                GOOGLE_GENERATE_CONTENT,
                post({
                    let attempts = attempts.clone();
                    move |headers: HeaderMap| async move {
                        let token = router::bearer(&headers).unwrap();
                        attempts.lock().unwrap().push(token.to_owned());
                        if token == "fresh-token" {
                            axum::Json(json!({"response":{"candidates":[{"finishReason":"STOP"}]}})).into_response()
                        } else {
                            (
                                StatusCode::FORBIDDEN,
                                axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"Access token has expired"}})),
                            )
                                .into_response()
                        }
                    }
                }),
            )
            .route(
                GOOGLE_LOAD_CODE_ASSIST,
                post({
                    let attempts = attempts.clone();
                    move || async move {
                        attempts.lock().unwrap().push("project discovery".to_owned());
                        StatusCode::INTERNAL_SERVER_ERROR
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let credentials = json!({"type":"google","access_token":"old-token","refresh_token":"fixture-refresh",
        "client_id":"fixture","client_secret":"fixture-secret","project_id":"fixture-project","email":"a@example.test"});
    fs::write(proxy.config.auth_dir.join("google.json"), credentials.to_string()).unwrap();
    proxy.state.write().await.pool.insert(pool::parse_credentials("google.json", &credentials, false).unwrap());
    let server = serve(proxy.app()).await;
    let reply = Http::new(&server)
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-flash"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    assert_eq!(reply.json::<Value>().await.unwrap()["response"]["candidates"][0]["finishReason"], "STOP");
    assert_eq!(&*attempts.lock().unwrap(), &["old-token", "refresh", "fresh-token"]);
}

#[test]
fn tier_ascending_spills_up_and_immediately_downshifts() {
    let mut pool = tier_test_pool(&[("pro.json", Some(1.0)), ("max.json", Some(5.0)), ("ultra.json", Some(20.0))]);
    let now = Utc::now();
    let reset = Some(now + TimeDelta::hours(5));
    for (id, left) in [("pro.json", 2.0), ("max.json", 80.0), ("ultra.json", 90.0)] {
        pool.accounts.get_mut(id).unwrap().windows = vec![capacity_window("5h", left, reset, now)];
    }
    pool.bind(Lane::Codex, "warm", "ultra.json");
    let pick = |pool: &mut Pool, tried: &[String]| pool.pick(Lane::Codex, (Some("warm"), None), "", None, tried, now).unwrap().id;
    let tried = ["pro.json".into(), "max.json".into()];
    assert_eq!(pick(&mut pool, &[]), "pro.json");
    assert_eq!(pick(&mut pool, &tried[..1]), "max.json");
    assert_eq!(pick(&mut pool, &tried), "ultra.json");
    assert_eq!(pick(&mut pool, &[]), "pro.json");
}

#[test]
fn tier_ascending_uses_all_eligible_pros_before_idle_ultra() {
    let mut pool = tier_test_pool(&[("a.json", Some(1.0)), ("b.json", Some(1.0)), ("c.json", Some(1.0)), ("ultra.json", Some(20.0))]);
    let now = Utc::now();
    let reset = now + TimeDelta::hours(5);
    for id in ["a.json", "b.json", "c.json"] {
        pool.accounts.get_mut(id).unwrap().windows = vec![capacity_window("5h", 80.0, Some(reset), now)];
    }
    pool.accounts.get_mut("ultra.json").unwrap().windows = vec![capacity_window("5h", 100.0, None, now)];
    let pick = |pool: &mut Pool| pool.pick(Lane::Codex, (None, None), "", None, &[], now).unwrap().id;
    assert_eq!(pick(&mut pool), "a.json");
    pool.accounts.get_mut("a.json").unwrap().windows[0] = capacity_window("5h", 0.0, Some(reset), now);
    assert_eq!(pick(&mut pool), "b.json");
    pool.accounts.get_mut("b.json").unwrap().windows.push(capacity_window("weekly", 0.0, Some(now + TimeDelta::days(7)), now));
    assert_eq!(pick(&mut pool), "c.json");
    pool.accounts.get_mut("c.json").unwrap().cooldown = Some(pool::Cooldown::new(reset, false, now));
    assert_eq!(pick(&mut pool), "ultra.json");
}

#[test]
fn tier_ascending_preserves_ample_affinity_only_within_the_selected_tier() {
    let mut pool = tier_test_pool(&[("fast.json", Some(1.0)), ("warm.json", Some(1.0)), ("ultra.json", Some(20.0))]);
    let now = Utc::now();
    let reset = Some(now + TimeDelta::hours(5));
    for (id, left) in [("fast.json", 90.0), ("warm.json", 70.0), ("ultra.json", 90.0)] {
        pool.accounts.get_mut(id).unwrap().windows = vec![capacity_window("5h", left, reset, now)];
    }
    pool.bind(Lane::Codex, "parent", "warm.json");
    pool.bind(Lane::Codex, "child", "ultra.json");
    let pick = |pool: &mut Pool, affinity| pool.pick(Lane::Codex, affinity, "", None, &[], now).unwrap().id;
    assert_eq!(pick(&mut pool, (None, None)), "fast.json");
    assert_eq!(pick(&mut pool, (Some("parent"), None)), "warm.json");
    assert_eq!(pick(&mut pool, (Some("child"), Some("parent"))), "warm.json");
    pool.accounts.get_mut("warm.json").unwrap().windows[0] = capacity_window("5h", 4.0, reset, now);
    assert_eq!(pick(&mut pool, (Some("parent"), None)), "fast.json");
}

#[test]
fn tier_ascending_matches_capacity_balanced_with_uniform_tiers() {
    let now = Utc::now();
    let active = capacity_window("5h", 80.0, Some(now + TimeDelta::hours(5)), now);
    let idle = capacity_window("5h", 100.0, None, now);
    for strategy in [TierAscending, CapacityBalanced] {
        let mut pool = tier_test_pool(&[("active.json", Some(1.0)), ("idle.json", Some(1.0))]);
        pool.policy.strategy = strategy;
        pool.accounts.get_mut("active.json").unwrap().windows = vec![active.clone()];
        pool.accounts.get_mut("idle.json").unwrap().windows = vec![idle.clone()];
        let pick = |pool: &mut Pool| pool.pick(Lane::Codex, (None, None), "", None, &[], now).unwrap().id;
        assert_eq!(pick(&mut pool), "idle.json", "{strategy:?}: 0.20/h beats 0.16/h");
        pool.accounts.get_mut("active.json").unwrap().windows.push(capacity_window("weekly", 90.0, Some(now + TimeDelta::hours(3)), now));
        assert_eq!(pick(&mut pool), "active.json", "{strategy:?}: urgent weekly window");
        let _guard = pool.acquire_in_flight("active.json");
        assert_eq!(pick(&mut pool), "idle.json", "{strategy:?}: in-flight load lowers active rate");
    }
}

#[test]
fn tier_ascending_does_not_suppress_idle_smaller_tier() {
    let mut pool = tier_test_pool(&[("pro.json", Some(1.0)), ("ultra.json", Some(20.0))]);
    let now = Utc::now();
    pool.accounts.get_mut("pro.json").unwrap().windows = vec![capacity_window("5h", 100.0, None, now)];
    pool.accounts.get_mut("ultra.json").unwrap().windows = vec![capacity_window("5h", 80.0, Some(now + TimeDelta::hours(5)), now)];
    assert_eq!(pool.pick(Lane::Codex, (None, None), "", None, &[], now).unwrap().id, "pro.json");
    assert_eq!(pool.preview(Lane::Codex).as_deref(), Some("pro.json"));
}

#[test]
fn tier_ascending_uses_default_tier_without_inventing_headroom_and_honors_override() {
    let mut pool = tier_test_pool(&[("unknown.json", None), ("ultra.json", Some(20.0))]);
    let now = Utc::now();
    let reset = Some(now + TimeDelta::hours(5));
    pool.accounts.get_mut("ultra.json").unwrap().windows = vec![capacity_window("5h", 90.0, reset, now)];
    let pick = |pool: &mut Pool, session| pool.pick(Lane::Codex, (session, None), "", None, &[], now).unwrap().id;
    assert_eq!(pick(&mut pool, None), "unknown.json");
    let mut measured =
        pool::parse_credentials("pro.json", &json!({"type": "codex", "access_token": "pro.json", "tier_multiplier": 1.0}), false).unwrap();
    measured[0].windows = vec![capacity_window("5h", 2.0, reset, now)];
    pool.insert(measured);
    assert_eq!(pick(&mut pool, None), "pro.json", "even measured reserve outranks unknown headroom in the same tier");
    pool.bind(Lane::Codex, "warm", "unknown.json");
    assert_eq!(pick(&mut pool, Some("warm")), "unknown.json");
    pool.overrides.insert(Lane::Codex, "ultra.json".into());
    assert_eq!(pick(&mut pool, Some("warm")), "ultra.json");
}

#[test]
fn tier_ascending_preview_honors_source_qualified_preferred_account() {
    let mut pool = Pool::default();
    pool.source_host = "atlas".into();
    pool.source_user = "can".into();
    pool.policy.strategy = TierAscending;
    pool.policy.preferred_account_id = Some("antigravity:atlas:can:ultra.json".into());
    for (id, tier) in [("pro.json", 1.0), ("ultra.json", 20.0)] {
        pool.insert(pool::parse_credentials(id, &json!({"type":"google","access_token":id,"tier_multiplier":tier}), false).unwrap());
    }
    let live = pool.pick(Lane::Google, (None, None), "gemini-4-neon-high", None, &[], Utc::now()).unwrap();
    assert_eq!(live.id, "ultra.json");
    assert_eq!(pool.preview(Lane::Google).as_deref(), Some(live.id.as_str()));
}

#[test]
fn tier_ascending_applies_api_key_order_before_tier_filtering() {
    use contracts::providers::ApiKeyOrder;

    let mut pool = Pool::default();
    pool.policy.strategy = TierAscending;
    pool.insert(
        pool::parse_credentials(
            "key.json",
            &json!({"type":"api_key","family":"anthropic","api_key":"fixture","tier_multiplier":1.0}),
            false,
        )
        .unwrap(),
    );
    pool.insert(
        pool::parse_credentials("sub.json", &json!({"type":"claude","access_token":"fixture","tier_multiplier":20.0}), false).unwrap(),
    );
    for (order, expected) in [(ApiKeyOrder::KeysLast, "sub.json"), (ApiKeyOrder::KeysFirst, "key.json")] {
        pool.policy.api_key_order = order;
        let account = pool.pick(Lane::Claude, (None, None), "claude-fixture", None, &[], Utc::now()).unwrap();
        assert_eq!(account.id, expected, "{order:?}");
    }
}

#[test]
fn exhausted_weekly_binding_blocks_short_window_routing_and_capacity() {
    use contracts::providers::effective_remaining_percent;
    let mut pool = Pool::default();
    let now = Utc::now();
    let model = "claude-sonnet-4";
    let mut accounts =
        pool::parse_credentials("large.json", &json!({"type": "google", "access_token": "token", "tier_multiplier": 20.0}), false).unwrap();
    let short = capacity_window("3p-5h", 100.0, Some(now + TimeDelta::hours(3)), now);
    accounts[0].windows = vec![short.clone(), capacity_window("3p-weekly", 0.0, Some(now + TimeDelta::hours(12)), now)];
    assert_eq!(effective_remaining_percent(&short, &accounts[0].windows), Some(0.0));
    pool.insert(accounts);
    assert!(pool.pick(Lane::Google, (None, None), model, None, &[], now).is_none());
    let summary = pool.model_eligibility_summary(Lane::Google, Some(model), now);
    assert_eq!(summary["eligible_accounts"], 0);
    assert_eq!(summary["total_capacity_units"], 20.0);
    assert_eq!(summary["available_capacity_units"], 0.0);
    assert_eq!(summary["blocking_reasons"], json!(["quota_exhausted"]));
    let a = pool.accounts.get_mut("large.json").unwrap();
    a.windows[0].resets_at = Some(now + TimeDelta::hours(48));
    a.windows[1].resets_at = Some(now - TimeDelta::seconds(1));
    assert!(pool.pick(Lane::Google, (None, None), model, None, &[], now).is_some(), "expired weekly evidence no longer binds");
    assert_eq!(pool.model_eligibility_summary(Lane::Google, Some(model), now)["available_capacity_units"], 20.0);
}

#[test]
fn weighted_round_robin_uses_tier_only_for_default_weight() {
    let mut pool = Pool::default();
    pool.policy.strategy = WeightedRoundRobin;
    for (id, weight, tier) in [("a.json", 1, 2.6), ("b.json", 2, 20.0)] {
        pool.insert(
            pool::parse_credentials(id, &json!({"type": "claude", "access_token": id, "weight": weight, "tier_multiplier": tier}), false)
                .unwrap(),
        );
    }
    for expected in ["a.json", "a.json", "a.json", "b.json", "b.json", "a.json"] {
        assert_eq!(pool.pick(Lane::Claude, (None, None), "", None, &[], Utc::now()).unwrap().id, expected);
    }
}

#[test]
fn distinct_eligible_sets_keep_round_robin_cursors_bounded() {
    let mut pool = Pool::default();
    pool.policy.strategy = RoundRobin;
    for n in 0..260 {
        let name = format!("account-{n}.json");
        let model = format!("model-{n}");
        pool.insert(pool::parse_credentials(&name, &json!({"type":"claude","access_token":name,"models":[model]}), false).unwrap());
        assert_eq!(pool.pick(Lane::Claude, (None, None), &model, None, &[], Utc::now()).unwrap().id, name);
    }
    assert_eq!(pool.cursors.len(), 256);
}

#[test]
fn credentials_require_a_real_match_and_agree_on_refresh_tokens() {
    let account = |refresh: &str| {
        pool::parse_credentials(
            "google.json",
            &json!({"type":"google","refresh_token":refresh,"client_id":"client","client_secret":"secret"}),
            false,
        )
        .unwrap()
        .remove(0)
    };
    let mut a = account("refresh-a");
    let mut b = account("refresh-b");
    assert!(!a.same_credential(&b));
    a.access = "same-access".into();
    b.access.clone_from(&a.access);
    assert!(!a.same_credential(&b));
    let mut renewed = a.clone();
    renewed.access = "new-access".into();
    assert!(a.same_credential(&renewed));
    a.refresh = None;
    assert!(a.same_credential(&b));
    a.access.clear();
    a.refresh = None;
    assert!(!a.same_credential(&a));
}

#[test]
fn quota_matching_uses_bucket_keys_before_display_names() {
    use contracts::providers::{QuotaUnit, QuotaWindowKind};
    let mut w = integrations::providers::claude::parse_claude_oauth_usage(&json!({"seven_day_opus":{"utilization":100}}), Utc::now())
        .into_iter()
        .find(|w| w.window_key == "seven_day_opus")
        .unwrap();
    let applies = pool::window_applies_to_model;
    w.scope_model = Some("Claude Opus".into());
    assert!(applies(&w, "CLAUDE-OPUS-4"));
    assert!(!applies(&w, "claude-sonnet-4"));
    w.window_key = "seven_day_cowork".into();
    assert!(!applies(&w, "claude-opus-4"));
    w.window_key = "gemini-5h".into();
    w.scope_model = Some("Gemini 4 Argon".into());
    assert!(applies(&w, "gemini-4-neon"));
    assert!(!applies(&w, "gemini-4-argon"));
    w.window_key = "3p-weekly".into();
    assert!(applies(&w, "claude-opus-4") && applies(&w, "gpt-5") && !applies(&w, ""));
    w.scope_model = None;
    assert!(!applies(&w, ""));
    w.kind = QuotaWindowKind::Weekly;
    assert!(applies(&w, ""));
    w.unit = QuotaUnit::Credits;
    assert!(!applies(&w, ""));
    w.unit = QuotaUnit::Percent;
    w.kind = QuotaWindowKind::Spend;
    assert!(!applies(&w, "gpt-5"));

    // R58.10 + R59.11 + R59.12: concrete Argon model scope (`gemini-4-argon-pro`) on a generic
    // `weekly` window must match only exact or `-` variants (NOT `gemini-4-argon-flash` or
    // `gemini-4-argon-prototype`), Argon family scopes match both, `3p-weekly` matches `o3-mini`,
    // and `gemini-5h` rejects `not-gemini-flash`.
    w.window_key = "3p-weekly".into();
    w.kind = QuotaWindowKind::Weekly;
    w.scope_model = Some("Claude & GPT (shared)".into());
    assert!(applies(&w, "o3-mini") && applies(&w, "codex-mini") && !applies(&w, "my-o3-wrapper"));
    // R60.9: `model_cooldown_scope`, `rolling::validate`, and `google_bucket` must agree with
    // `window_applies` on `o3-mini` -> `3p` and reject `gptish` as non-`3p`.
    assert_eq!(pool::model_cooldown_scope(Lane::Google, "o3-mini").as_deref(), Some("3p"));
    assert_eq!(pool::model_cooldown_scope(Lane::Google, "gptish").as_deref(), Some("other"));
    let mut cfg_r60 = contracts::providers::RollingWindowStarterConfig::default();
    cfg_r60.scope_models.insert("3p".into(), "o3-mini".into());
    assert!(rolling::validate(&cfg_r60).is_ok(), "R60.9: 3p -> o3-mini starter config must validate");
    // R61.3: Google eligibility summary without a model catalog must keep distinct concrete
    // OpenAI 3P models (`o3-mini` exhausted vs `o4-mini` healthy) separate instead of collapsing
    // both into one blocked `3p` bucket.
    let mut r61_pool = Pool::default();
    let mut g61 =
        pool::parse_credentials("r61-3.json", &json!({"type": "antigravity", "access_token": "tok", "refresh_token": "ref"}), false)
            .unwrap()
            .remove(0);
    let now61 = Utc::now();
    g61.models.clear();
    g61.windows = vec![
        QuotaWindow {
            window_key: "model-o3".into(),
            label: "o3-mini".into(),
            kind: QuotaWindowKind::ModelScoped,
            unit: QuotaUnit::Percent,
            used_percent: Some(100.0),
            remaining_percent: Some(0.0),
            used_amount: None,
            limit_amount: None,
            currency: None,
            resets_at: Some(now61 + chrono::Duration::hours(2)),
            window_duration_mins: Some(300),
            cadence: contracts::providers::ResetCadence::RollingOnUse,
            scope_model: Some("o3-mini".into()),
            status: contracts::providers::QuotaStatus::Rejected,
            observation_state: contracts::providers::QuotaObservationState::Measured,
            observed_at: Some(now61),
            stale: false,
            error_reason: None,
        },
        QuotaWindow {
            window_key: "model-o4".into(),
            label: "o4-mini".into(),
            kind: QuotaWindowKind::ModelScoped,
            unit: QuotaUnit::Percent,
            used_percent: Some(0.0),
            remaining_percent: Some(100.0),
            used_amount: None,
            limit_amount: None,
            currency: None,
            resets_at: None,
            window_duration_mins: Some(300),
            cadence: contracts::providers::ResetCadence::RollingOnUse,
            scope_model: Some("o4-mini".into()),
            status: contracts::providers::QuotaStatus::Allowed,
            observation_state: contracts::providers::QuotaObservationState::Measured,
            observed_at: Some(now61),
            stale: false,
            error_reason: None,
        },
    ];
    r61_pool.accounts.insert(g61.id.clone(), g61.clone());
    let summary61 = r61_pool.model_eligibility_summary(Lane::Google, None, now61);
    assert_eq!(summary61["eligible_accounts"], json!(1), "R61.3: healthy o4-mini must keep account eligible despite exhausted o3-mini");
    // R61.4: `google_quota_scope` must classify both `scope_model = "o3-mini"` and label-only
    // `ModelScoped` `"o3-mini"` windows into `"3p"` so the rolling starter recognizes untouched
    // and running windows consistently with `rolling::validate`.
    let mut win_scope_o3 = g61.windows[1].clone();
    win_scope_o3.scope_model = Some("o3-mini".into());
    win_scope_o3.label = "Custom".into();
    assert_eq!(google_quota_scope(&win_scope_o3).as_deref(), Some("3p"));
    let mut win_label_o3 = g61.windows[1].clone();
    win_label_o3.scope_model = None;
    win_label_o3.label = "o3-mini".into();
    assert_eq!(google_quota_scope(&win_label_o3).as_deref(), Some("3p"));
    let mut cfg_roll61 = contracts::providers::RollingWindowStarterConfig {
        enabled: true,
        mode: contracts::providers::RollingTouchMode::Synthetic,
        scopes: vec!["3p".into()],
        ..Default::default()
    };
    cfg_roll61.scope_models.insert("3p".into(), "o3-mini".into());
    g61.windows = vec![win_label_o3];
    let roll_pool61 = Pool::default();
    roll_pool61.rolling_touches.observe(&g61, now61);
    let st_untouched = roll_pool61.rolling_touches.account_status(&g61, &cfg_roll61, now61).expect("rolling status");
    assert_eq!(
        st_untouched.scopes["3p"].first_untouched_seen_at,
        Some(now61),
        "R61.4: label-only o3-mini rolling window must be recognized as untouched for 3p starter"
    );
    let running_reset = now61 + chrono::Duration::hours(2);
    g61.windows[0].resets_at = Some(running_reset);
    roll_pool61.rolling_touches.observe(&g61, now61);
    let st_running = roll_pool61.rolling_touches.account_status(&g61, &cfg_roll61, now61).expect("rolling status");
    assert_eq!(
        st_running.scopes["3p"].resets_at,
        Some(running_reset),
        "R61.4: label-only o3-mini rolling window must be recognized as running for 3p starter"
    );
    // R62.6: concrete `o3` window must match `o3` and `o3-2025-04-16` but NOT `o3-mini`, so an
    // account with exhausted `o3` and healthy `o3-mini` (no catalog) stays eligible in summary.
    let mut g62 =
        pool::parse_credentials("r62-6.json", &json!({"type": "antigravity", "access_token": "tok", "refresh_token": "ref"}), false)
            .unwrap()
            .remove(0);
    g62.models.clear();
    let mut win_o3 = g61.windows[0].clone();
    win_o3.window_key = "model-o3-base".into();
    win_o3.label = "o3".into();
    win_o3.scope_model = Some("o3".into());
    win_o3.used_percent = Some(100.0);
    win_o3.remaining_percent = Some(0.0);
    win_o3.resets_at = None;
    win_o3.status = contracts::providers::QuotaStatus::Rejected;
    let mut win_o3_mini = win_o3.clone();
    win_o3_mini.window_key = "model-o3-mini".into();
    win_o3_mini.label = "o3-mini".into();
    win_o3_mini.scope_model = Some("o3-mini".into());
    win_o3_mini.used_percent = Some(0.0);
    win_o3_mini.remaining_percent = Some(100.0);
    win_o3_mini.status = contracts::providers::QuotaStatus::Allowed;
    assert!(applies(&win_o3, "o3") && applies(&win_o3, "o3-2025-04-16") && !applies(&win_o3, "o3-mini"));
    g62.windows = vec![win_o3, win_o3_mini.clone()];
    let mut pool62 = Pool::default();
    pool62.accounts.insert(g62.id.clone(), g62.clone());
    assert_eq!(
        pool62.model_eligibility_summary(Lane::Google, None, now61)["eligible_accounts"],
        json!(1),
        "R62.6: healthy o3-mini must remain eligible despite exhausted o3"
    );
    // R62.7: partial healthy probe for `o4-mini` must NOT drop a fresh resetless exhausted
    // `o3-mini` window during `merge_probe_windows`.
    let mut exh_o3_mini = win_o3_mini.clone();
    exh_o3_mini.used_percent = Some(100.0);
    exh_o3_mini.remaining_percent = Some(0.0);
    exh_o3_mini.resets_at = None;
    exh_o3_mini.status = contracts::providers::QuotaStatus::Rejected;
    g62.windows = vec![exh_o3_mini];
    let mut healthy_o4 = win_o3_mini;
    healthy_o4.window_key = "model-o4-mini".into();
    healthy_o4.label = "o4-mini".into();
    healthy_o4.scope_model = Some("o4-mini".into());
    merge_probe_windows(&mut g62, vec![healthy_o4], false, &BTreeSet::new(), now61);
    assert!(
        g62.windows.iter().any(|w| w.window_key == "model-o3-mini" && w.status == contracts::providers::QuotaStatus::Rejected),
        "R62.7: partial healthy probe for o4-mini must not erase exhausted o3-mini window"
    );
    w.window_key = "gemini-5h".into();
    w.scope_model = Some("Gemini".into());
    assert!(!applies(&w, "not-gemini-flash"));

    w.window_key = "weekly".into();
    w.kind = QuotaWindowKind::ModelScoped;
    w.scope_model = Some("gemini-4-argon-pro".into());
    assert!(applies(&w, "gemini-4-argon-pro"));
    assert!(applies(&w, "gemini-4-argon-pro-001"));
    assert!(!applies(&w, "gemini-4-argon-flash"));
    assert!(!applies(&w, "gemini-4-argon-prototype"));
    for family_scope in ["Gemini 4 Argon", "Argon Preview", "gemini-argon", "argon"] {
        w.scope_model = Some(family_scope.into());
        assert!(applies(&w, "gemini-4-argon-pro"), "{family_scope} must match argon-pro");
        assert!(applies(&w, "gemini-4-argon-flash"), "{family_scope} must match argon-flash");
        assert!(!applies(&w, "gemini-4-neon"), "{family_scope} must not match neon");
    }

    // R58.13 + R59.13: `Account::quota` must emit `kind`, `unit`, `remaining_percent`,
    // `used_amount`, `limit_amount`, and `currency` so both `Spend`/`Currency` windows and
    // remaining-only percent windows survive proxy JSON serialization intact.
    let pool = Pool::default();
    let mut a = pool::parse_credentials("r58-13.json", &json!({"type": "claude", "access_token": "tok"}), false).unwrap().remove(0);
    a.windows = vec![
        QuotaWindow {
            window_key: "extra_usage".into(),
            label: "Extra usage".into(),
            kind: QuotaWindowKind::Spend,
            unit: QuotaUnit::Currency,
            used_percent: Some(25.0),
            remaining_percent: Some(75.0),
            used_amount: Some(12.5),
            limit_amount: Some(50.0),
            currency: Some("USD".into()),
            resets_at: None,
            window_duration_mins: None,
            cadence: contracts::providers::ResetCadence::Unknown,
            scope_model: None,
            status: contracts::providers::QuotaStatus::Allowed,
            observation_state: contracts::providers::QuotaObservationState::Measured,
            observed_at: Some(Utc::now()),
            stale: false,
            error_reason: None,
        },
        QuotaWindow {
            window_key: "five_hour".into(),
            label: "5h".into(),
            kind: QuotaWindowKind::Session,
            unit: QuotaUnit::Percent,
            used_percent: None,
            remaining_percent: Some(40.0),
            used_amount: None,
            limit_amount: None,
            currency: None,
            resets_at: None,
            window_duration_mins: Some(300),
            cadence: contracts::providers::ResetCadence::Unknown,
            scope_model: None,
            status: contracts::providers::QuotaStatus::Allowed,
            observation_state: contracts::providers::QuotaObservationState::Measured,
            observed_at: Some(Utc::now()),
            stale: false,
            error_reason: None,
        },
    ];
    let q = a.quota(&pool);
    let win = &q["windows"][0];
    assert_eq!(win["kind"], "spend");
    assert_eq!(win["unit"], "currency");
    assert_eq!(win["used_amount"], 12.5);
    assert_eq!(win["limit_amount"], 50.0);
    assert_eq!(win["currency"], "USD");
    let rem_only = &q["windows"][1];
    assert!(rem_only["used_percent"].is_null());
    assert_eq!(rem_only["remaining_percent"], 40.0);
}

pub(super) struct Scratch(PathBuf);
impl Scratch {
    pub(super) fn new() -> Self {
        // Leave room for nested Unix socket names under a checkout-local TMPDIR.
        let path = std::env::temp_dir().join(Uuid::new_v4().simple().to_string());
        config::private_dir(&path).unwrap();
        Self(path)
    }
    fn join(&self, path: &str) -> PathBuf {
        self.0.join(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn registration_and_private_keys() {
    let dir = Scratch::new();
    let path = dir.join("userdata/settings.json");
    config::write_private(&path, br#"{"theme":"dark","usageLimitSources":{"other":{"enabled":false}}}"#, true).unwrap();
    let config = Config::new(config::DEFAULT_BIND.parse().unwrap(), &dir.join("state"), None, false, None, None, None).unwrap();
    assert_ne!(config.client_key, config.management_key);
    for name in ["client-key", "management-key", "usage-key"] {
        let path = dir.join(&format!("state/{name}"));
        assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(fs::read_to_string(path).unwrap().len(), 64);
    }
    for label in ["Old label", "New label", "New label"] {
        clients::register_t3code(&dir.0, "proxy", label, config::DEFAULT_URL, "management-fixture").unwrap();
    }
    let settings: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        settings,
        json!({"theme":"dark","usageLimitSources":{
            "other":{"enabled":false},
            "proxy":{"kind":"cliproxy","label":"New label","url":config::DEFAULT_URL,"managementKey":"management-fixture","enabled":true}
        }})
    );
    assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o777, 0o600);
}

#[test]
fn client_wiring_is_reversible_without_discarding_later_edits() {
    use clients::Client::*;
    let dir = Scratch::new();
    let claude = dir.join("claude/settings.json");
    let prior = br#"{"theme":"light","env":{"ANTHROPIC_AUTH_TOKEN":"old","ANTHROPIC_CUSTOM_HEADERS":"X-Trace: on\nx-api-key: old"}}"#;
    config::write_private(&claude, prior, true).unwrap();
    let url = config::DEFAULT_URL;
    ClaudeCode.wire_at(&claude, Some((url, "one"))).unwrap();
    ClaudeCode.wire_at(&claude, Some((url, "two"))).unwrap();
    let mut v: Value = serde_json::from_slice(&fs::read(&claude).unwrap()).unwrap();
    assert_eq!(v["env"]["ANTHROPIC_BASE_URL"], url);
    assert_eq!(v["env"]["ANTHROPIC_CUSTOM_HEADERS"], "X-Trace: on\nX-Api-Key: two");
    assert!(!v["env"].as_object().unwrap().contains_key("ANTHROPIC_AUTH_TOKEN"));
    let backup = dir.join("claude/settings.json.spillway-backup");
    assert_eq!(fs::read(&backup).unwrap(), prior);
    v["theme"] = json!("dark");
    v["env"]["UNRELATED"] = json!("changed");
    fs::write(&claude, serde_json::to_vec(&v).unwrap()).unwrap();
    ClaudeCode.wire_at(&claude, None).unwrap();
    let v: Value = serde_json::from_slice(&fs::read(&claude).unwrap()).unwrap();
    assert_eq!(v["theme"], "dark");
    assert_eq!(v["env"]["UNRELATED"], "changed");
    assert_eq!(v["env"]["ANTHROPIC_AUTH_TOKEN"], "old");
    assert_eq!(v["env"]["ANTHROPIC_CUSTOM_HEADERS"], "X-Trace: on\nx-api-key: old");
    assert!(!backup.exists());

    let codex = dir.join("codex/config.toml");
    let auth = dir.join("codex/auth.json");
    let original =
        "model_provider = 'other'\nopenai_base_url = \"https://example.test\"\n[model_providers.other]\nmodel_provider = \"untouched\"\n";
    config::write_private(&codex, original.as_bytes(), true).unwrap();
    config::write_private(&auth, br#"{"tokens":{"refresh_token":"spillway-pool"}}"#, true).unwrap();
    Codex.wire_at(&codex, Some((url, "must-not-appear"))).unwrap();
    assert!(!auth.exists());
    Codex.wire_at(&codex, Some((url, "must-not-appear"))).unwrap();
    let applied = fs::read_to_string(&codex).unwrap();
    assert_eq!(applied.matches("# >>> spillway").count(), 1);
    assert!(applied.contains(&format!("openai_base_url = \"{url}/backend-api/codex\"")));
    assert!(applied.contains("# spillway disabled: model_provider = 'other'"));
    assert!(!applied.contains("must-not-appear"));
    let backup = dir.join("codex/config.toml.spillway-backup");
    assert_eq!(fs::read_to_string(&backup).unwrap(), original);
    let extra = "new_setting = true\n";
    fs::write(&codex, format!("{applied}{extra}")).unwrap();
    fs::write(&auth, br#"{"tokens":{"refresh_token":"native-login"}}"#).unwrap();
    Codex.wire_at(&codex, None).unwrap();
    assert_eq!(fs::read_to_string(&codex).unwrap(), format!("{original}{extra}"));
    assert!(!backup.exists());
    assert!(auth.exists());
}

pub(super) struct Server(reqwest::Url, JoinHandle<()>);

impl Drop for Server {
    fn drop(&mut self) {
        self.1.abort();
    }
}

pub(super) async fn serve(app: Router) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = reqwest::Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    Server(url, tokio::spawn(async move { axum::serve(listener, app).await.unwrap() }))
}

pub(super) fn fixture(dir: &Scratch, mock: &Server) -> Arc<Proxy> {
    let auth_dir = dir.join("auth");
    for (name, priority, access) in [("a.json", 1, "upstream-fixture-a"), ("b.json", 0, "upstream-fixture-b")] {
        config::write_private(
            &auth_dir.join(name),
            &serde_json::to_vec(&json!({
                "type":"claude","access_token":access,"priority":priority,"email":"test@example.test","models":["claude-fixture"]
            }))
            .unwrap(),
            true,
        )
        .unwrap();
    }
    let mut proxy = Proxy::new(fixture_config(dir, mock)).unwrap();
    proxy.management_mock = Some(mock.0.clone());
    Arc::new(proxy)
}

fn fixture_config(dir: &Scratch, mock: &Server) -> Config {
    Config {
        bind: config::DEFAULT_BIND.parse().unwrap(),
        home: dir.0.clone(),
        t3code_home: dir.0.clone(),
        state_dir: dir.join("state"),
        account_defaults_file: None,
        auth_dir: dir.join("auth"),
        routing_config_file: None,
        discover_local: false,
        exclude_local_lanes: Default::default(),
        provenance_oauth_dir: dir.join("provenance-oauth"),
        provenance_oauth_bin: None,
        client_key: "inference-fixture".into(),
        management_key: "management-fixture".into(),
        usage_key: "usage-fixture".into(),
        anthropic: mock.0.clone(),
        openai: mock.0.clone(),
        codex: mock.0.clone(),
        antigravity: mock.0.clone(),
        url: config::DEFAULT_URL.into(),
    }
}

#[tokio::test]
async fn account_defaults_match_aliases_and_leave_invalid_fields_unset() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    let defaults = dir.join("defaults.json");
    config.account_defaults_file = Some(defaults.clone());
    for (id, label, email) in [
        ("identity.json", "Different Identity", "id@example.test"),
        ("filename.json", "Different Filename", "stem@example.test"),
        ("label.json", "Matching Label", "label@example.test"),
        ("email.json", "Different Email", "Matching@Example.test"),
        ("bad.json", "Bad Data", "bad@example.test"),
        ("fallback.json", "No Defaults", "fallback@example.test"),
    ] {
        config::write_private(
            &config.auth_dir.join(id),
            &serde_json::to_vec(&json!({"type":"claude","access_token":id,"label":label,"email":email})).unwrap(),
            true,
        )
        .unwrap();
    }
    assert_eq!(Pool::load(&config).unwrap().accounts.len(), 6, "missing defaults must not stop load");
    fs::write(&defaults, "{ invalid").unwrap();
    assert_eq!(Pool::load(&config).unwrap().accounts.len(), 6, "malformed defaults must not stop load");
    fs::write(
        &defaults,
        json!({"version":1,"accounts":{
            "IDENTITY.JSON":{"plan":"id","tier_multiplier":2.0},
            "FILENAME":{"plan":"filename","tier_multiplier":3.0},
            "MATCHING LABEL":{"plan":"label","tier_multiplier":4.0},
            "matching@EXAMPLE.test":{"plan":"email","tier_multiplier":5.0},
            "bad.json":{"plan":"  valid  ","tier_multiplier":-20.0},
            "bad data":{"tier_multiplier":"inf"},
            "unused":false,
        }})
        .to_string(),
    )
    .unwrap();
    let pool = Pool::load(&config).unwrap();
    for (id, plan, tier) in [
        ("identity.json", Some("id"), Some(2.0)),
        ("filename.json", Some("filename"), Some(3.0)),
        ("label.json", Some("label"), Some(4.0)),
        ("email.json", Some("email"), Some(5.0)),
        ("bad.json", Some("valid"), None),
        ("fallback.json", None, None),
    ] {
        assert_eq!((pool.accounts[id].plan.as_deref(), pool.accounts[id].multiplier), (plan, tier), "{id}");
    }
}

#[tokio::test]
async fn account_defaults_match_enrollment_with_custom_label() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    let defaults = dir.join("defaults.json");
    fs::write(&defaults, json!({"version":1,"accounts":{"google-agam":{"tier_multiplier":20.0}}}).to_string()).unwrap();
    config.account_defaults_file = Some(defaults);

    let mut pool = Pool::load(&config).unwrap();
    pool::add_provenance_google(
        &mut pool,
        "google-agam",
        json!({"access_token":"fixture-google","refresh_token":"fixture-refresh","project_id":"project","label":"Custom display name"}),
    );
    let account = pool.accounts.values().next().unwrap();
    assert_eq!(account.label, "Custom display name");
    assert_eq!(account.multiplier, Some(20.0));
}

#[tokio::test]
async fn account_overrides_survive_managed_local_and_provenance_reload_with_explicit_clears() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    let defaults = dir.join("defaults.json");
    config.account_defaults_file = Some(defaults.clone());
    fs::write(
        &defaults,
        json!({"version":1,"accounts":{
            "managed":{"plan":"default","tier_multiplier":2.0},
            "local label":{"plan":"local default","tier_multiplier":3.0},
            "enrollment":{"plan":"provenance default","tier_multiplier":4.0}
        }})
        .to_string(),
    )
    .unwrap();
    let auth = config.auth_dir.join("managed.json");
    let original = json!({"type":"claude","access_token":"managed-token","plan":{"tier":"auth","multiplier":6.0},"note":"auth note"});
    config::write_private(&auth, original.to_string().as_bytes(), true).unwrap();
    let proxy = Proxy::new(config).unwrap();
    let discover = |pool: &mut Pool, token| {
        pool::add_opencode(
            pool,
            &json!({"anthropic":{"access":token,"label":"Local Label","note":"local auth note"}}),
            &Default::default(),
        );
        pool::add_provenance_google(
            pool,
            "enrollment",
            json!({"access_token":format!("{token}-google"),"refresh_token":format!("{token}-refresh"),"project_id":"project"}),
        );
    };
    let ids = {
        let _credential_guard = proxy.credential_changes.write().await;
        let mut state = proxy.state.write().await;
        let pool = &mut state.pool;
        discover(pool, "first");
        let a = &pool.accounts["managed.json"];
        assert_eq!((a.plan.as_deref(), a.multiplier), (Some("auth"), Some(6.0)));
        let ids = pool.accounts.keys().cloned().collect::<Vec<_>>();
        assert_eq!(ids.len(), 3);
        for id in &ids {
            let a = &pool.accounts[id];
            if a.local {
                let expected =
                    if a.lane == Lane::Google { (Some("provenance default"), Some(4.0)) } else { (Some("local default"), Some(3.0)) };
                assert_eq!((a.plan.as_deref(), a.multiplier), expected);
            }
            management::change(
                &proxy,
                pool,
                id,
                management::Changes {
                    disabled: Some(true),
                    quota_probe: None,
                    priority: Some(8),
                    weight: Some(5),
                    note: Some(json!("runtime")),
                    plan: Some(json!("  ultra  ")),
                    tier_multiplier: Some(json!(20.0)),
                },
            )
            .unwrap();
        }
        let saved: Value = serde_json::from_slice(&fs::read(&auth).unwrap()).unwrap();
        assert_eq!(saved["plan"], original["plan"]);
        assert_eq!(saved["tier_multiplier"], Value::Null);
        discover(pool, "second");
        for id in &ids {
            let a = &pool.accounts[id];
            assert_eq!(
                (a.disabled, a.priority, a.weight, a.note.as_deref(), a.plan.as_deref(), a.multiplier),
                (true, 8, 5, Some("runtime"), Some("ultra"), Some(20.0))
            );
            management::change(
                &proxy,
                pool,
                id,
                management::Changes {
                    note: Some(Value::Null),
                    plan: Some(Value::Null),
                    tier_multiplier: Some(Value::Null),
                    ..Default::default()
                },
            )
            .unwrap();
        }
        ids
    };
    let overrides = proxy.config.state_dir.join("account-overrides.json");
    assert_eq!(fs::metadata(&overrides).unwrap().permissions().mode() & 0o777, 0o600);
    let saved: Value = serde_json::from_slice(&fs::read(&overrides).unwrap()).unwrap();
    for id in &ids {
        let row = saved[id].as_object().unwrap();
        if id == "managed.json" {
            assert!(!row.contains_key("note"));
        } else {
            assert_eq!(row["note"], Value::Null);
        }
        assert_eq!((&row["plan"], &row["tier_multiplier"]), (&Value::Null, &Value::Null));
    }
    // Simulate a managed auth-file refresh bringing back fields, plus a fresh process and discovery.
    fs::write(&auth, original.to_string()).unwrap();
    let mut restored = Pool::load(&proxy.config).unwrap();
    discover(&mut restored, "third");
    for id in &ids {
        let a = &restored.accounts[id];
        let expected = if a.local { (true, 8, 5, None, None, None) } else { (false, 0, 1, Some("auth note"), None, None) };
        assert_eq!((a.disabled, a.priority, a.weight, a.note.as_deref(), a.plan.as_deref(), a.multiplier), expected);
    }
}

#[tokio::test]
async fn hub_set_capacity_persists_and_reports_effective_capacity() {
    use contracts::providers::{AccountCommand, OperationStatus, ProviderCapability, ProviderCommand, ProviderOperation};
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = fixture(&dir, &mock);
    let now = Utc::now();
    let router_id = proxy.state.read().await.pool.router_instance_id.clone();
    let op = |tier_multiplier| ProviderOperation {
        id: Uuid::new_v4(),
        provider_id: "claude".into(),
        actor: "test".into(),
        idempotency_key: "test".into(),
        command_kind: "account.set_capacity".into(),
        command: ProviderCommand::Account(AccountCommand::SetCapacity {
            account_id: "claude:a.json".into(),
            plan: Some(" ultra ".into()),
            tier_multiplier,
        }),
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: Some(router_id.clone()),
        expected_revision: None,
        status: OperationStatus::Dispatched,
        receipt: None,
        error: None,
        created_at: now,
        updated_at: now,
    };
    hub_sync::execute(proxy.clone(), &op(Some(20.0))).await.unwrap();
    for invalid in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        assert_eq!(hub_sync::execute(proxy.clone(), &op(Some(invalid))).await.unwrap_err().0, StatusCode::BAD_REQUEST);
    }
    let observed = hub_sync::observations(&proxy, "host", "user").await.into_iter().find(|b| b.provider_id == "claude").unwrap();
    assert!(observed.capabilities.contains(&ProviderCapability::SetCapacity));
    let account = observed.accounts.iter().find(|a| a.source_account_id == "a.json").unwrap();
    assert_eq!((account.plan.as_deref(), account.tier_multiplier), (Some("ultra"), Some(20.0)));
    let disk: Value = serde_json::from_slice(&fs::read(dir.join("state/account-overrides.json")).unwrap()).unwrap();
    let fingerprint = proxy.state.read().await.pool.accounts["a.json"].stable_credential_fingerprint();
    assert_eq!(disk["a.json"], json!({"plan":"ultra","tier_multiplier":20.0,"credential_fingerprint":fingerprint}));
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let path = "/v0/management/auth-files/fields";
    for fields in [
        json!({"name":"a.json","plan":20}),
        json!({"name":"a.json","plan":"x".repeat(129)}),
        json!({"name":"a.json","tier_multiplier":"20"}),
    ] {
        assert_eq!(http.management("PATCH", path, Some(fields)).await.status(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(http.management("PATCH", path, Some(json!({"name":"a.json","plan":null}))).await.status(), StatusCode::OK);
    let state = proxy.state.read().await;
    assert_eq!((state.pool.accounts["a.json"].plan.as_deref(), state.pool.accounts["a.json"].multiplier), (None, Some(20.0)));
}

#[tokio::test]
async fn model_eligibility_is_read_only_on_both_versions_and_reports_capacity() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let get = |path: &str| http.request("GET", path).bearer_auth("usage-fixture").send();
    for version in ["v0", "v8"] {
        for (aliases, lane) in [
            (["GoOgLe", "ANTIGRAVITY", "Gemini"], "google"),
            (["Claude", "CLAUDEAGENT", "Anthropic"], "claude"),
            (["Codex", "OPENAI", "OpenAI_COMPAT"], "codex"),
            (["Go", "OpenCode", "OPENCODE-GO"], "go"),
        ] {
            for alias in aliases {
                let response = get(&format!("/{version}/management/model-eligibility?lane={alias}")).await.unwrap();
                assert_eq!(response.status(), 200);
                let row: Value = response.json().await.unwrap();
                assert_eq!(row["lane"], lane);
                assert_eq!(row["model"], Value::Null);
                if matches!(lane, "codex" | "go") {
                    assert_eq!(row["blocking_reasons"], json!(["no_supported_accounts"]));
                }
            }
        }
        for query in ["", "?lane=unknown"] {
            assert_eq!(get(&format!("/{version}/management/model-eligibility{query}")).await.unwrap().status(), 400);
        }
        assert_eq!(http.management("GET", &format!("/{version}/management/model-eligibility?lane=google"), None).await.status(), 200);
    }
    assert_eq!(get("/v8/management/usage/windows").await.unwrap().status(), 401);
    let path = "/v8/management/model-eligibility?lane=google&model=claude-opus-5-5";
    let now = Utc::now();
    let reset = now + TimeDelta::hours(1);
    let weekly_reset = now + TimeDelta::days(2);
    {
        let mut state = proxy.state.write().await;
        state.pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
        let a = state.pool.accounts.get_mut("google-a.json").unwrap();
        a.models = vec!["claude-opus-5-5".into()];
        a.multiplier = Some(20.0);
        a.windows = serde_json::from_value(json!([
            {"window_key":"3p-weekly","label":"Weekly","scope_model":"3p","remaining_percent":100.0,
             "resets_at":weekly_reset,"observed_at":now,"observation_state":"measured"},
            {"window_key":"3p-5h","label":"Session","scope_model":"3p","remaining_percent":25.0,
             "resets_at":reset,"observed_at":now,"observation_state":"measured"},
        ]))
        .unwrap();
    }
    let row: Value = get(path).await.unwrap().json().await.unwrap();
    assert_eq!(
        row,
        json!({
            "lane":"google","model":"claude-opus-5-5","supported_accounts":1,"eligible_accounts":1,
            "total_capacity_units":20.0,"available_capacity_units":5.0,
            "verified_next_reset_at":null,"best_effort_next_reset_at":null,"blocking_reasons":[]
        })
    );
    {
        let mut state = proxy.state.write().await;
        let a = state.pool.accounts.get_mut("google-a.json").unwrap();
        a.windows[1].remaining_percent = Some(0.0);
        a.windows[1].observed_at = None;
    }
    let row: Value = get(path).await.unwrap().json().await.unwrap();
    assert_eq!(row["eligible_accounts"], 0);
    assert_eq!(row["available_capacity_units"], 0.0);
    assert_eq!(row["total_capacity_units"], 20.0);
    assert_eq!(row["blocking_reasons"], json!(["quota_exhausted"]));
    assert_eq!(row["verified_next_reset_at"], Value::Null);
    assert_eq!(row["best_effort_next_reset_at"], json!(reset));
    let omitted: Value = get("/v8/management/model-eligibility?lane=google").await.unwrap().json().await.unwrap();
    assert_eq!(omitted["supported_accounts"], 1);
    assert_eq!(omitted["eligible_accounts"], 0);
    assert_eq!(omitted["available_capacity_units"], 0.0);
    {
        let mut state = proxy.state.write().await;
        let a = state.pool.accounts.get_mut("google-a.json").unwrap();
        a.models.clear();
        assert_eq!(state.pool.model_eligibility_summary(Lane::Google, None, now)["eligible_accounts"], 0);
        let a = state.pool.accounts.get_mut("google-a.json").unwrap();
        let mut window = capacity_window("gemini-5h", 60.0, Some(reset), now);
        window.scope_model = Some("gemini".into());
        a.windows.push(window);
        let buckets = state.pool.model_eligibility_summary(Lane::Google, None, now);
        assert_eq!(buckets["eligible_accounts"], 1);
        assert_eq!(buckets["available_capacity_units"], 12.0);
    }
    {
        let mut state = proxy.state.write().await;
        let a = state.pool.accounts.get_mut("google-a.json").unwrap();
        a.windows[1].observed_at = Some(now);
    }
    let row: Value = get(path).await.unwrap().json().await.unwrap();
    assert_eq!(row["verified_next_reset_at"], json!(reset));
    {
        let mut state = proxy.state.write().await;
        let a = state.pool.accounts.get_mut("google-a.json").unwrap();
        a.windows[1].remaining_percent = Some(100.0);
        a.windows[0].remaining_percent = Some(0.0);
    }
    let row: Value = get(path).await.unwrap().json().await.unwrap();
    assert_eq!(row["available_capacity_units"], 0.0);
    assert_eq!(row["verified_next_reset_at"], json!(weekly_reset));
}

#[tokio::test]
async fn pool_quota_headers_cover_each_lane_and_mixed_transient_backoff() {
    let mock = serve(Router::new()).await;
    let now = DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap();
    let quota_reset = now + TimeDelta::minutes(5);
    let transient_reset = now + TimeDelta::minutes(2);
    for (lane, path, model, credential) in [
        (Lane::Google, "/v1internal:generateContent", "gemini-neon", json!({"type":"google","access_token":"fixture"})),
        (Lane::Claude, "/v1/messages", "claude-fixture", json!({"type":"claude","access_token":"fixture"})),
        (Lane::Codex, "/v1/responses", "gpt-fixture", json!({"type":"codex","access_token":"fixture"})),
        (Lane::Go, "/v1/chat/completions", "opencode-go/glm-5", json!({"type":"opencode-go","api_key":"fixture"})),
    ] {
        let dir = Scratch::new();
        let proxy = Arc::new(Proxy::new(fixture_config(&dir, &mock)).unwrap());
        {
            let mut state = proxy.state.write().await;
            let mut accounts = pool::parse_credentials("quota.json", &credential, false).unwrap();
            accounts[0].cooldown = Some(pool::Cooldown::new(quota_reset, lane == Lane::Google, Utc::now()));
            state.pool.insert(accounts);
        }
        let server = serve(proxy.clone().app()).await;
        let http = Http::new(&server);
        let infer = || http.request("POST", path).bearer_auth("inference-fixture").json(&json!({"model":model})).send();
        let response = infer().await.unwrap();
        assert_eq!(response.status(), 429, "{lane:?}");
        assert_eq!(google_witness(response.headers(), model), Some(quota_reset), "{lane:?}");

        let mut second = credential.clone();
        if lane == Lane::Go {
            second["api_key"] = json!("fixture-backoff");
        } else {
            second["access_token"] = json!("fixture-backoff");
        }
        let mut accounts = pool::parse_credentials("backoff.json", &second, false).unwrap();
        let mut error = local_error(AccountErrorKind::UpstreamUnavailable, AccountErrorSource::Inference, "fixture");
        error.backoff_until = Some(transient_reset);
        accounts[0].last_error = Some(error);
        proxy.state.write().await.pool.insert(accounts);
        let response = infer().await.unwrap();
        assert_eq!(response.status(), 429, "{lane:?}");
        assert_eq!(google_witness(response.headers(), model), Some(transient_reset), "{lane:?}");
        let eligibility = format!("/v8/management/model-eligibility?lane={}&model={model}", lane.name());
        let row: Value = http.management("GET", &eligibility, None).await.json().await.unwrap();
        assert_eq!(row["best_effort_next_reset_at"], json!(transient_reset), "{lane:?}");
        assert_eq!(row["blocking_reasons"], json!(["cooldown", "quarantined"]), "{lane:?}");

        let mut error = local_error(AccountErrorKind::AuthExpired, AccountErrorSource::Inference, "fixture");
        error.backoff_until = Some(transient_reset);
        {
            let mut state = proxy.state.write().await;
            let account = state.pool.accounts.get_mut("quota.json").unwrap();
            account.cooldown = None;
            account.last_error = Some(error);
        }
        let response = infer().await.unwrap();
        assert_eq!(response.status(), 503, "{lane:?}");
        assert!(!response.headers().contains_key("x-fleetix-pool-quota"));
        let row: Value = http.management("GET", &eligibility, None).await.json().await.unwrap();
        assert_eq!(row["blocking_reasons"], json!(["auth_expired", "quarantined"]), "{lane:?}");
    }
}

#[tokio::test]
async fn cooldown_state_survives_restart_and_drops_expired_evidence() {
    let now = Utc::now();
    let reset = now + TimeDelta::hours(2);
    let first_probe = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let probe_requested = Arc::new(tokio::sync::Notify::new());
    let release_probe = Arc::new(tokio::sync::Notify::new());
    let mock =
        serve(Router::new().route("/v1/messages", post(|| async { (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "120")]) })).route(
            "/api/oauth/usage",
            get({
                let probe_requested = probe_requested.clone();
                let release_probe = release_probe.clone();
                move |headers: HeaderMap| {
                    let first = router::bearer(&headers) == Some("upstream-fixture-a")
                        && first_probe.swap(false, std::sync::atomic::Ordering::Relaxed);
                    let probe_requested = probe_requested.clone();
                    let release_probe = release_probe.clone();
                    async move {
                        if first {
                            probe_requested.notify_one();
                            release_probe.notified().await;
                        }
                        axum::Json(json!({"seven_day":{"utilization":60,"resets_at":reset}}))
                    }
                }
            }),
        ))
        .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    config::write_private(&proxy.config.auth_dir.join("google.json"), br#"{"type":"google","access_token":"google-fixture"}"#, true)
        .unwrap();
    let config = fixture_config(&dir, &mock);
    let mut pool = pool::Pool::load(&config).unwrap();
    let google = pool.accounts.get_mut("google.json").unwrap();
    let active = pool::Cooldown::new(reset, true, now);
    let expired = pool::Cooldown::new(now - TimeDelta::seconds(1), true, now);
    google.scoped_cooldowns.extend([("gemini".into(), active), ("3p".into(), expired)]);
    google.grants = serde_json::from_value(json!([
        {"grant_id":"active","available_count":1,"applicable":true,"checked_at":now,"expires_at":reset},
        {"grant_id":"expired","available_count":1,"applicable":true,"checked_at":now,"expires_at":expired.until},
    ]))
    .unwrap();
    {
        let mut state = proxy.state.write().await;
        state.pool.accounts.insert(google.id.clone(), google.clone());
    }
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1/messages")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"claude-fixture"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 429);
    tokio::time::timeout(Duration::from_secs(2), probe_requested.notified()).await.unwrap();
    let before_probe = pool::Pool::load(&config).unwrap();
    assert!(
        before_probe.accounts["a.json"]
            .cooldown
            .is_some_and(|cooldown| { cooldown.until > now && cooldown.recorded_at.is_some_and(|at| at >= now) })
    );
    let account = proxy.state.read().await.pool.accounts["a.json"].clone();
    release_probe.notify_one();
    proxy.refresh_usage(&account).await.unwrap();
    let path = config.state_dir.join("cooldown-state.json");
    assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
    let mut stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored["version"], 1);
    stored["accounts"]["google.json"]["scoped_cooldowns"]["3p"] = json!({"until":expired.until,"verified_reset":true});
    stored["accounts"]["google.json"]["grants"]
        .as_array_mut()
        .unwrap()
        .push(json!({"grant_id":"expired","available_count":1,"applicable":true,"checked_at":now,"expires_at":expired.until}));
    let mut expired_window = stored["accounts"]["a.json"]["windows"][0].clone();
    expired_window["window_key"] = json!("expired");
    expired_window["resets_at"] = json!(expired.until);
    stored["accounts"]["a.json"]["windows"].as_array_mut().unwrap().push(expired_window);
    config::write_private(&path, &serde_json::to_vec(&stored).unwrap(), true).unwrap();
    let reloaded = pool::Pool::load(&config).unwrap();
    let a = &reloaded.accounts["a.json"];
    assert!(a.cooldown_until().is_none(), "fresh healthy usage cleared the persisted inference cooldown");
    assert!(a.observed.is_some());
    assert_eq!(a.windows.len(), 1);
    assert_eq!(a.windows[0].resets_at, Some(reset));
    let google = &reloaded.accounts["google.json"];
    assert_eq!(google.scoped_cooldowns.len(), 1);
    assert_eq!(google.scoped_cooldowns["gemini"], active);
    assert_eq!(google.grants.len(), 1);
    assert_eq!(google.grants[0].grant_id, "active");
    config::write_private(&path, b"corrupt", true).unwrap();
    assert!(pool::Pool::load(&config).unwrap().accounts["a.json"].cooldown.is_none());
}

#[tokio::test]
async fn scoped_worker_requires_oauth_even_with_preferred_and_bound_api_key() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    const CLIENT_METADATA: [&str; 7] = [
        "b3",
        "traceparent",
        "x-opencode-client",
        "x-opencode-project",
        "x-opencode-session",
        "x-opencode-session-id",
        "x-session-affinity",
    ];
    let dir = Scratch::new();
    let shared_calls = Arc::new(AtomicUsize::new(0));
    let shared = serve(Router::new().fallback({
        let shared_calls = shared_calls.clone();
        move || async move {
            shared_calls.fetch_add(1, Ordering::SeqCst);
            StatusCode::OK
        }
    }))
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = serve(Router::new().fallback({
        let calls = calls.clone();
        move |request: axum::extract::Request| async move {
            calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(request.uri().path(), CODEX_RESPONSES);
            assert_eq!(request.headers()["authorization"], "Bearer upstream-oauth");
            assert!(!request.headers().contains_key("x-api-key"));
            for name in ["x-test-nominated", "x-client-version", "openai-beta"] {
                assert!(!request.headers().contains_key(name), "{name} was nominated by Connection");
            }
            for name in CLIENT_METADATA {
                assert!(!request.headers().contains_key(name), "{name} is local metadata");
            }
            let body = axum::body::to_bytes(request.into_body(), 1024).await.unwrap();
            let raw: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(raw["model"], "gpt-test");
            assert_eq!(&body[..], serde_json::to_vec(&raw).unwrap());
            match raw["input"].as_str() {
                Some("fail") => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                Some("quota") => (StatusCode::TOO_MANY_REQUESTS, r#"{"error":{"type":"usage_limit_reached"}}"#).into_response(),
                Some("quota-stream") => (
                    [("content-type", "text/event-stream")],
                    "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"usage_limit_reached\"}}\n\n",
                )
                    .into_response(),
                _ => axum::Json(json!({"id":"resp-ok","status":"completed","output":[{"type":"message"}]})).into_response(),
            }
        }
    }))
    .await;
    let config = fixture_config(&dir, &shared);
    let worker = WorkerOptions {
        worker_unix_socket: Some(dir.join("worker.sock")),
        worker_allowed_models: vec!["gpt-test".into()],
        ..Default::default()
    }
    .validate(&config)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.join(CODEX_RESPONSES).unwrap());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    {
        let mut state = proxy.state.write().await;
        state.pool.insert(
            pool::parse_credentials("key.json", &json!({"type":"api_key","family":"openai","api_key":"upstream-key"}), false).unwrap(),
        );
        state.pool.policy.api_key_order = contracts::providers::ApiKeyOrder::KeysFirst;
        state.pool.policy.preferred_account_id = Some("key.json".into());
        state.pool.bind(Lane::Codex, "same-session", "key.json");
        assert_eq!(state.pool.preview(Lane::Codex).as_deref(), Some("key.json"));
        pool::add_opencode(
            &mut state.pool,
            &json!({"openai":{"type":"codex","access_token":"sk-local-test-placeholder"}}),
            &Default::default(),
        );
        assert!(state.pool.accounts.values().any(|account| account.local));
        state
            .pool
            .insert(pool::parse_credentials("ambiguous.json", &json!({"type":"codex","access_token":"opaque-fixture"}), false).unwrap());
    }
    let server = serve(worker.app(proxy.clone())).await;
    let http = Http::new(&server);
    let post = |input| {
        let request = http
            .request("POST", CODEX_RESPONSES)
            .bearer_auth("placeholder")
            .header("x-api-key", "placeholder")
            .header("content-type", "application/json")
            .body(format!(r#"{{ "model" : "gpt-\u0074est", "prompt_cache_key": "same-session", "input": {} }}"#, json!(input)));
        CLIENT_METADATA.into_iter().fold(request, |req, header| req.header(header, "fixture"))
    };
    assert_eq!(post("empty").send().await.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    proxy.state.write().await.pool.insert(
        pool::parse_credentials(
            "oauth.json",
            &json!({"type":"codex","auth_mode":"chatgpt","access_token":"upstream-oauth","base_url":shared.0.as_str()}),
            false,
        )
        .unwrap(),
    );
    assert_eq!(
        post("allow")
            .header("connection", "x-test-nominated, X-Client-Version")
            .header("connection", "openai-beta")
            .header("x-test-nominated", "fixture")
            .header("x-client-version", "fixture")
            .header("openai-beta", "fixture")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(shared_calls.load(Ordering::SeqCst), 0);
    {
        let mut state = proxy.state.write().await;
        assert_eq!(state.pool.preview(Lane::Codex).as_deref(), Some("key.json"));
        assert_eq!(state.pool.bound(Lane::Codex, "same-session"), Some("key.json"));
        state.pool.policy.preferred_account_id = None;
        state.pool.policy.switch_on_server_error = true;
    }
    assert_eq!(post("fail").send().await.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the worker must not fail over to the API key");
    assert_eq!(post("quota").send().await.unwrap().status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(shared_calls.load(Ordering::SeqCst), 0);
    assert!(proxy.state.read().await.usage_refreshes.is_empty(), "no ad-hoc probe may be scheduled");

    {
        let mut state = proxy.state.write().await;
        let account = state.pool.accounts.get_mut("oauth.json").unwrap();
        account.cooldown = None;
        account.scoped_cooldowns.clear();
        account.clear_account_error();
    }
    let stream = post("quota-stream").send().await.unwrap();
    assert_eq!(stream.status(), StatusCode::OK);
    assert!(!stream.bytes().await.unwrap().is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(shared_calls.load(Ordering::SeqCst), 0);
    let state = proxy.state.read().await;
    assert_eq!(state.pool.accounts["oauth.json"].last_error.as_ref().unwrap().kind, AccountErrorKind::QuotaExhausted);
    assert!(state.usage_refreshes.is_empty(), "no ad-hoc probe may be scheduled from a stream either");
}

#[tokio::test]
async fn scoped_worker_rejects_single_entry_api_key_wrappers() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = Scratch::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = serve(Router::new().fallback({
        let calls = calls.clone();
        move || async move {
            calls.fetch_add(1, Ordering::SeqCst);
            StatusCode::OK
        }
    }))
    .await;
    let config = fixture_config(&dir, &mock);
    let worker = WorkerOptions {
        worker_unix_socket: Some(dir.join("worker.sock")),
        worker_allowed_models: vec!["gpt-test".into()],
        ..Default::default()
    }
    .validate(&config)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.join(CODEX_RESPONSES).unwrap());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    let server = serve(worker.app(proxy.clone())).await;
    let http = Http::new(&server);
    for entry in [
        json!({"access_token":"opaque-fixture","refresh_token":"fixture-refresh"}),
        json!({"access_token":"opaque-fixture","auth_type":"oauth","account_id":"fixture-account"}),
    ] {
        let raw = json!({"type":"codex","api_key":entry});
        proxy.state.write().await.pool.insert(pool::parse_credentials("wrapped.json", &raw, false).unwrap());
        let result = http.request("POST", CODEX_RESPONSES).json(&json!({"model":"gpt-test"})).send().await.unwrap();
        assert_eq!((result.status(), calls.load(Ordering::SeqCst)), (StatusCode::SERVICE_UNAVAILABLE, 0));
        assert!(proxy.state.read().await.pool.accounts["wrapped.json"].api_key);
    }
    let wrapped_go =
        pool::parse_credentials("wrapped-go.json", &json!({"type":"opencode-go","api_key":{"access_token":"go-fixture"}}), false).unwrap();
    assert_eq!(wrapped_go.len(), 1);
    assert!(!wrapped_go[0].api_key);
}

#[tokio::test]
async fn scoped_worker_rechecks_oauth_after_renewal() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = Scratch::new();
    let path = dir.join("auth/oauth.json");
    config::write_private(&path, br#"{"type":"codex","auth_mode":"chatgpt","access_token":"oauth-original-fixture"}"#, true).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = serve(Router::new().route(
        CODEX_RESPONSES,
        post({
            let calls = calls.clone();
            move |headers: HeaderMap| {
                let (calls, path) = (calls.clone(), path.clone());
                async move {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        assert_eq!(headers["authorization"], "Bearer oauth-original-fixture");
                        config::write_private(&path, br#"{"type":"codex","access_token":"ambiguous-renewal-fixture"}"#, true).unwrap();
                        StatusCode::UNAUTHORIZED
                    } else {
                        StatusCode::OK
                    }
                }
            }
        }),
    ))
    .await;
    let config = fixture_config(&dir, &mock);
    let worker = WorkerOptions {
        worker_unix_socket: Some(dir.join("worker.sock")),
        worker_allowed_models: vec!["gpt-test".into()],
        ..Default::default()
    }
    .validate(&config)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.join(CODEX_RESPONSES).unwrap());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    let server = serve(worker.app(proxy.clone())).await;
    let result = Http::new(&server).request("POST", CODEX_RESPONSES).json(&json!({"model":"gpt-test"})).send().await.unwrap();
    assert!(!result.status().is_success());
    assert_eq!(proxy.state.read().await.pool.accounts["oauth.json"].access, "ambiguous-renewal-fixture");
    assert_eq!(calls.load(Ordering::SeqCst), 1, "an ambiguous renewal must not go upstream");
}

#[tokio::test]
async fn scoped_worker_paperclip_only_forwards_admitted_astra_efforts_on_a_separate_socket() {
    let dir = Scratch::new();
    let upstream = serve(Router::new().fallback(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
        assert!(!headers.contains_key("x-codex-routing-hint"));
        assert!(!headers.contains_key("x-codex-turn-state"));
        assert!(body.get("client_metadata").is_none());
        assert_eq!(body["model"], "gpt-6.3-astra");
        axum::Json(json!({"id":"resp-ok","status":"completed","output":[{"type":"message"}],"reasoning":body["reasoning"]}))
    }))
    .await;
    let config = fixture_config(&dir, &upstream);
    let existing = WorkerOptions {
        worker_unix_socket: Some(dir.join("worker.sock")),
        worker_allowed_models: vec!["gpt-6.2-sol".into()],
        ..Default::default()
    }
    .validate(&config)
    .unwrap();
    let paperclip = |name| crate::worker::WorkerConfig::paperclip(dir.join(name), existing.as_ref(), None);
    assert!(paperclip("worker.sock").is_err());
    let scoped = paperclip("paperclip.sock").unwrap().with_test_upstream(upstream.0.join(CODEX_RESPONSES).unwrap());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    proxy.state.write().await.pool.insert(
        pool::parse_credentials("oauth.json", &json!({"type":"codex","auth_type":"oauth","access_token":"upstream-oauth"}), false).unwrap(),
    );
    let server = serve(scoped.app(proxy.clone())).await;
    let legacy = serve(existing.unwrap().app(proxy)).await;
    let http = Http::new(&server);
    for body in [
        json!({"model":"gpt-6.2-sol","reasoning":{"effort":"medium"}}),
        json!({"model":"gpt-6.3-astra"}),
        json!({"model":"gpt-6.3-astra","reasoning":{"effort":"max"}}),
        json!({"model":"gpt-6.3-astra","reasoning":{"effort":"low"}}),
    ] {
        assert_eq!(http.request("POST", CODEX_RESPONSES).json(&body).send().await.unwrap().status(), StatusCode::FORBIDDEN);
    }
    let body = json!({"model":"gpt-6.3-astra","reasoning":{"effort":"medium"}});
    let old = Http::new(&legacy).request("POST", CODEX_RESPONSES).json(&body).send().await.unwrap();
    assert_eq!(old.status(), StatusCode::FORBIDDEN);
    for effort in ["medium", "high", "xhigh"] {
        let mut omp = http.request("POST", CODEX_RESPONSES).header("x-codex-turn-state", "after-tool-call");
        for name in ["session-id", "thread-id", "version", "x-codex-routing-hint", "x-codex-turn-metadata", "x-codex-window-id"] {
            omp = omp.header(name, "local");
        }
        let body = json!({"model":"gpt-6.3-astra","reasoning":{"effort":effort,"summary":"auto"},"client_metadata":{"local":"only"}});
        let response = omp.json(&body).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.json::<Value>().await.unwrap()["reasoning"]["effort"], effort);
    }
}

#[tokio::test]
async fn scoped_worker_astra_reviewer_requires_a_distinct_socket() {
    use crate::worker::WorkerConfig;

    let dir = Scratch::new();
    let upstream = serve(Router::new()).await;
    let config = fixture_config(&dir, &upstream);
    let codex = WorkerOptions {
        worker_unix_socket: Some(dir.join("worker.sock")),
        worker_allowed_models: vec!["gpt-6.2-sol".into()],
        ..Default::default()
    }
    .validate(&config)
    .unwrap();
    let google = GoogleWorkerOptions {
        google_worker_unix_socket: Some(dir.join("google.sock")),
        google_worker_allowed_models: vec!["gemini-test".into()],
        ..Default::default()
    }
    .validate(&config, codex.as_ref())
    .unwrap();
    let paperclip = WorkerConfig::paperclip(dir.join("paperclip.sock"), codex.as_ref(), google.as_ref()).unwrap();
    let reviewer = |name| WorkerConfig::astra(dir.join(name), "high".parse().unwrap(), codex.as_ref(), google.as_ref(), Some(&paperclip));
    for name in ["worker.sock", "google.sock", "./paperclip.sock"] {
        assert!(reviewer(name).is_err(), "{name}");
    }
    reviewer("reviewer.sock").unwrap();
}

#[tokio::test]
async fn scoped_worker_astra_reviewer_only_forwards_configured_efforts_over_unix() {
    let dir = Scratch::new();
    let upstream = serve(Router::new().route(
        CODEX_RESPONSES,
        post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer upstream-oauth");
            assert!(!headers.contains_key("x-codex-turn-state"));
            assert!(!headers.contains_key("x-codex-routing-hint"));
            assert!(body.get("client_metadata").is_none());
            assert_eq!(body["model"], "gpt-6.3-astra");
            axum::Json(json!({"id":"resp-ok","status":"completed","output":[{"type":"message"}],"reasoning":body["reasoning"]}))
        }),
    ))
    .await;
    let proxy = Arc::new(Proxy::new(fixture_config(&dir, &upstream)).unwrap());
    proxy.state.write().await.pool.insert(
        pool::parse_credentials("oauth.json", &json!({"type":"codex","auth_type":"oauth","access_token":"upstream-oauth"}), false).unwrap(),
    );
    let path = dir.join("reviewer.sock");
    let bound = crate::worker::WorkerConfig::astra(path.clone(), "low,high,xhigh".parse().unwrap(), None, None, None)
        .unwrap()
        .with_test_upstream(upstream.0.join(CODEX_RESPONSES).unwrap())
        .bind()
        .await
        .unwrap();
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(bound.serve(proxy, async { stopped.await.unwrap() }));
    let client = reqwest::Client::builder().unix_socket(path.clone()).build().unwrap();
    let request = || client.post(format!("http://localhost{CODEX_RESPONSES}"));
    for body in [
        r#"{"model":"gpt-6.2-sol","reasoning":{"effort":"high"}}"#,
        r#"{"model":"gpt-6.3-astra"}"#,
        r#"{"model":"gpt-6.3-astra","reasoning":{"effort":1}}"#,
        r#"{"model":"gpt-6.3-astra","reasoning":{"effort":"medium"}}"#,
        r#"{"model":"gpt-6.3-astra","reasoning":{"effort":"max"}}"#,
        r#"{"model":"gpt-6.3-astra","reasoning":{"effort":"max","effort":"high"}}"#,
        r#"{"model":"gpt-6.3-astra","reasoning":{"effort":"high"},"base_url":"https://example.test"}"#,
    ] {
        assert_eq!(request().body(body).send().await.unwrap().status(), StatusCode::FORBIDDEN, "{body}");
    }
    for effort in ["low", "high", "xhigh"] {
        let body = json!({"model":"gpt-6.3-astra","reasoning":{"effort":effort,"summary":"auto"},"client_metadata":{"local":"only"}});
        let response = request()
            .bearer_auth("local-only")
            .header("x-codex-turn-state", "local")
            .header("x-codex-routing-hint", "local")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.json::<Value>().await.unwrap()["reasoning"], body["reasoning"]);
    }
    shutdown.send(()).unwrap();
    server.await.unwrap().unwrap();
    assert!(!path.exists());
}

#[tokio::test]
async fn scoped_worker_denies_all_other_routes_models_and_overrides_before_forwarding() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = Scratch::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = serve(Router::new().fallback({
        let calls = calls.clone();
        move || async move {
            calls.fetch_add(1, Ordering::SeqCst);
            StatusCode::OK
        }
    }))
    .await;
    let config = fixture_config(&dir, &mock);
    let worker = WorkerOptions {
        worker_unix_socket: Some(dir.join("worker.sock")),
        worker_allowed_models: vec!["gpt-test".into(), "gpt-6.2-sol".into()],
        ..Default::default()
    }
    .validate(&config)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.join(CODEX_RESPONSES).unwrap());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    proxy.state.write().await.pool.insert(
        pool::parse_credentials("oauth.json", &json!({"type":"codex","auth_type":"oauth","access_token":"upstream-oauth"}), false).unwrap(),
    );
    let server = serve(worker.app(proxy.clone())).await;
    let http = Http::new(&server);
    let body = r#"{"model":"gpt-test"}"#;
    for (method, path) in [
        ("POST", "/v1/messages"),
        ("POST", "/v1/messages/count_tokens"),
        ("GET", "/v0/management/status"),
        ("GET", "/v8/management/status"),
        ("POST", "/v1/responses"),
        ("POST", "/v1/chat/completions"),
        ("GET", "/v1/models"),
        ("GET", "/api/hello"),
        ("POST", "/v1internal:loadCodeAssist"),
        ("POST", "/v1beta/models/test:generateContent"),
        ("POST", "/arbitrary"),
        ("GET", CODEX_RESPONSES),
        ("HEAD", CODEX_RESPONSES),
        ("OPTIONS", CODEX_RESPONSES),
        ("POST", "/backend-api/codex/responses/"),
        ("POST", "/backend-api/codex/%72esponses"),
        ("POST", "/backend-api/codex/responses?base_url=https://example.test"),
    ] {
        assert_eq!(http.request(method, path).body(body).send().await.unwrap().status(), StatusCode::FORBIDDEN, "{method} {path}");
    }
    let post = || http.request("POST", CODEX_RESPONSES);
    assert_eq!(post().bearer_auth("usage-fixture").body(body).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    for (body, status) in [
        (r#"{"model":"gpt-4o"}"#, 403),
        (r#"{"model":"claude-opus-5-5"}"#, 403),
        (r#"{"model":"GPT-TEST"}"#, 403),
        ("{}", 403),
        (r#"{"model":4}"#, 403),
        (r#"{"model":{"value":"gpt-test"}}"#, 403),
        (r#"{"model":{"$serde_json::private::RawValue":"\"gpt-6.2-sol\""}}"#, 403),
        (r#"{"model":"gpt-6.2-sol","$serde_json::private::Number":"1"}"#, 403),
        (r#"{"model":"gpt-6.2-sol","metadata":{"$serde_json::private::RawValue":"1"}}"#, 403),
        (r#"{"model":"gpt-6.2-sol","metadata":{"$serde_json::private::Other":"1"}}"#, 403),
        (r#"{"model":"gpt-6.2-sol","metadata":{"a":1,"\u0061":2}}"#, 403),
        (r#"{"model":"gpt-6.2-sol","meta":{"a":1,"a":2}}"#, 403),
        (r#"{"model":"gpt-6.2-sol","input":[{"a":1,"a":2}]}"#, 403),
        (r#"{"model":"gpt-6.2-sol","input":[{"a":1,"$serde_json::private::Number":"1"}]}"#, 403),
        (r#"{"model":["gpt-test"]}"#, 403),
        (r#"{"model":null}"#, 403),
        (r#"{"model":""}"#, 403),
        (r#"{"model":"other","\u006dodel":"gpt-test"}"#, 403),
        (r#"{"model":"gpt-test","input":"test","\u0069nput":"test"}"#, 403),
        (r#"{"model":"gpt-test","base_url":"https://example.test"}"#, 403),
        (r#"{"model":"gpt-test","request":{"model":"other"}}"#, 403),
        ("[]", 400),
        (r#"{"model":"gpt-test"} false"#, 400),
        ("{", 400),
    ] {
        assert_eq!(post().body(body).send().await.unwrap().status(), status, "{body}");
    }
    for name in ["chatgpt-account-id", "openai-organization", "x-forwarded-host", "x-original-url", "content-encoding", "x-cpa-purpose"] {
        assert_eq!(post().header(name, "override").body(body).send().await.unwrap().status(), StatusCode::FORBIDDEN, "{name}");
    }
    let oversized = vec![b' '; crate::router::REQUEST_BODY_LIMIT + 1];
    assert_eq!(post().body(oversized).send().await.unwrap().status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(proxy.activity.lock().await.is_empty());
}

const WORKER_FIXTURE: &str = "fixture-worker-4287c94182de8ab38f";
const PROVIDER_FIXTURE: &str = "fixture-provider-5c89d93c9948274b";

#[tokio::test]
async fn scoped_worker_tcp_accepts_only_the_dedicated_bearer() {
    let dir = Scratch::new();
    let google_path = "/v1beta/models/gemini-test:generateContent";
    let mock = serve(
        Router::new()
            .route(
                CODEX_RESPONSES,
                post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
                    assert_eq!(headers["authorization"], "Bearer upstream-oauth");
                    assert_eq!(body["input"], json!([{"values":[true,null,"fixture",-1,2,0.5]}]));
                    (StatusCode::OK, "{}")
                }),
            )
            .route(
                google_path,
                post(|headers: HeaderMap| async move {
                    assert_eq!(headers["authorization"], format!("Bearer {PROVIDER_FIXTURE}"));
                    (StatusCode::OK, "{}")
                }),
            ),
    )
    .await;
    let config = fixture_config(&dir, &mock);
    let key_file = dir.join("worker-key");
    config::write_private(&key_file, WORKER_FIXTURE.as_bytes(), true).unwrap();
    let worker = WorkerOptions {
        worker_listen: Some("127.0.0.1:0".parse().unwrap()),
        worker_api_key_file: Some(key_file),
        worker_allowed_models: vec!["gpt-test".into()],
        ..Default::default()
    }
    .validate(&config)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.join(CODEX_RESPONSES).unwrap());
    let proxy = Arc::new(Proxy::new(config).unwrap().with_worker_config(Some(&worker)));
    let worker = worker.bind().await.unwrap();
    let addr = worker.test_tcp_addr();
    for (name, raw) in [
        ("oauth.json", json!({"type":"codex","auth_type":"oauth","access_token":"upstream-oauth"})),
        ("google.json", json!({"type":"google","access_token":PROVIDER_FIXTURE})),
    ] {
        proxy.state.write().await.pool.insert(pool::parse_credentials(name, &raw, false).unwrap());
    }
    let shared = serve(proxy.clone().app()).await;
    let shared_http = Http::new(&shared);
    let shared_post = || shared_http.request("POST", google_path).json(&json!({"contents":[]}));
    let shared_response = shared_post().bearer_auth(PROVIDER_FIXTURE).send().await.unwrap();
    assert_eq!(shared_response.status(), StatusCode::OK);
    let worker_proxy = proxy.clone();
    let task = tokio::spawn(async move { worker.serve(worker_proxy, std::future::pending()).await.unwrap() });
    let server = Server(format!("http://{addr}").parse().unwrap(), task);
    let http = Http::new(&server);
    let post =
        || http.request("POST", CODEX_RESPONSES).json(&json!({"model":"gpt-test","input":[{"values":[true,null,"fixture",-1,2,0.5]}]}));
    for token in [None, Some("inference-fixture"), Some("management-fixture"), Some(PROVIDER_FIXTURE), Some("wrong")] {
        let req = post();
        let req = if let Some(token) = token { req.bearer_auth(token) } else { req };
        assert_eq!(req.send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    }
    assert_eq!(post().header("x-api-key", WORKER_FIXTURE).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        post().bearer_auth(WORKER_FIXTURE).header("authorization", format!("Bearer {WORKER_FIXTURE}")).send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED,
    );
    assert_eq!(post().bearer_auth(WORKER_FIXTURE).send().await.unwrap().status(), StatusCode::OK);
    proxy
        .state
        .write()
        .await
        .pool
        .insert(pool::parse_credentials("later.json", &json!({"type":"google","access_token":WORKER_FIXTURE}), false).unwrap());
    assert_eq!(post().bearer_auth(WORKER_FIXTURE).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    assert_eq!(shared_post().bearer_auth(WORKER_FIXTURE).send().await.unwrap().status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        shared_post().bearer_auth(WORKER_FIXTURE).header("x-api-key", "inference-fixture").send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED,
    );
    assert_eq!(
        shared_post()
            .bearer_auth(PROVIDER_FIXTURE)
            .header("authorization", format!("Bearer {WORKER_FIXTURE}"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED,
    );
    assert_eq!(
        shared_post().bearer_auth(PROVIDER_FIXTURE).header("x-api-key", WORKER_FIXTURE).send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED,
    );
}

#[tokio::test]
async fn scoped_worker_unix_permissions_and_stale_socket_handling() {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};

    let dir = Scratch::new();
    let mock = serve(Router::new().route(
        CODEX_RESPONSES,
        post(|headers: HeaderMap| async move {
            assert_eq!(headers["authorization"], "Bearer upstream-oauth");
            (StatusCode::OK, "{}")
        }),
    ))
    .await;
    let config = fixture_config(&dir, &mock);
    let unix = |path| {
        WorkerOptions { worker_unix_socket: Some(path), worker_allowed_models: vec!["gpt-test".into()], ..Default::default() }
            .validate(&config)
            .unwrap()
            .unwrap()
            .with_test_upstream(mock.0.join(CODEX_RESPONSES).unwrap())
    };
    let path = dir.join("private/w.sock");
    let bound = unix(path.clone()).bind().await.unwrap();
    assert_eq!(path.parent().unwrap().metadata().unwrap().permissions().mode() & 0o777, 0o700);
    assert_eq!(path.symlink_metadata().unwrap().permissions().mode() & 0o777, 0o600);
    assert!(unix(path.clone()).bind().await.is_err(), "must not remove a live socket");
    let stale = dir.join("stale.sock");
    drop(std::os::unix::net::UnixListener::bind(&stale).unwrap());
    let stale_inode = stale.symlink_metadata().unwrap().ino();
    let ordinary = dir.join("ordinary");
    fs::write(&ordinary, "preserve").unwrap();
    assert!(unix(ordinary.clone()).bind().await.is_err());
    assert_eq!(fs::read_to_string(ordinary).unwrap(), "preserve");
    let link = dir.join("link");
    std::os::unix::fs::symlink(&stale, &link).unwrap();
    assert!(unix(link.clone()).bind().await.is_err());
    assert_eq!(fs::read_link(link).unwrap(), stale);
    let metadata = stale.symlink_metadata().unwrap();
    assert!(metadata.file_type().is_socket());
    assert_eq!(metadata.ino(), stale_inode);
    drop(unix(stale.clone()).bind().await.unwrap());
    assert!(!stale.exists(), "the startup guard removes its socket on drop");
    let linked_parent = dir.join("linked-parent");
    std::os::unix::fs::symlink(path.parent().unwrap(), &linked_parent).unwrap();
    assert!(unix(linked_parent.join("other.sock")).bind().await.is_err());

    let proxy = Arc::new(Proxy::new(config).unwrap());
    proxy.state.write().await.pool.insert(
        pool::parse_credentials("oauth.json", &json!({"type":"codex","auth_type":"oauth","access_token":"upstream-oauth"}), false).unwrap(),
    );
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(bound.serve(proxy, async { stopped.await.unwrap() }));
    let client = reqwest::Client::builder().unix_socket(path.clone()).build().unwrap();
    let response = client.post(format!("http://localhost{CODEX_RESPONSES}")).json(&json!({"model":"gpt-test"})).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    shutdown.send(()).unwrap();
    server.await.unwrap().unwrap();
    assert!(!path.exists(), "graceful shutdown must remove its socket");
}

#[tokio::test]
async fn scoped_worker_socket_guard_preserves_a_replacement() {
    use std::os::unix::fs::MetadataExt;

    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let config = fixture_config(&dir, &mock);
    let path = dir.join("worker.sock");
    let bound =
        WorkerOptions { worker_unix_socket: Some(path.clone()), worker_allowed_models: vec!["gpt-test".into()], ..Default::default() }
            .validate(&config)
            .unwrap()
            .unwrap()
            .bind()
            .await
            .unwrap();
    let original = path.symlink_metadata().unwrap().ino();
    fs::rename(&path, dir.join("original.sock")).unwrap();
    let _replacement = std::os::unix::net::UnixListener::bind(&path).unwrap();
    let replacement = path.symlink_metadata().unwrap().ino();
    assert_ne!(original, replacement);
    drop(bound);
    assert_eq!(path.symlink_metadata().unwrap().ino(), replacement);
}

#[tokio::test]
async fn scoped_worker_socket_guard_does_not_unlink_while_startup_has_the_lock() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let config = fixture_config(&dir, &mock);
    let path = dir.join("worker.sock");
    let unix = || {
        WorkerOptions { worker_unix_socket: Some(path.clone()), worker_allowed_models: vec!["gpt-test".into()], ..Default::default() }
            .validate(&config)
            .unwrap()
            .unwrap()
    };
    let bound = unix().bind().await.unwrap();
    let directory = fs::File::open(path.parent().unwrap()).unwrap();
    directory.try_lock().unwrap();
    drop(bound);
    assert!(path.exists(), "cleanup must not unlink without the directory lock");
    drop(directory);
    drop(unix().bind().await.unwrap());
    assert!(!path.exists(), "a successor can recover and clean up the socket");
}

#[tokio::test]
async fn scoped_worker_startup_rejects_invalid_configuration() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    config.client_key = "fixture-client-53c86ac4edf5931b65".into();
    config.management_key = "fixture-management-2d32793fc12cd".into();
    config.usage_key = "fixture-usage-key-a75608a614efb834".into();
    let tcp = |addr: &str, key: Option<PathBuf>, models: &[&str]| {
        WorkerOptions {
            worker_listen: Some(addr.parse().unwrap()),
            worker_api_key_file: key,
            worker_allowed_models: models.iter().map(|name| name.to_string()).collect(),
            ..Default::default()
        }
        .validate(&config)
    };
    let file = dir.join("worker-key");
    assert!(tcp("127.0.0.1:0", None, &["gpt-test"]).is_err());
    for key in [&*config.client_key, &config.management_key, &config.usage_key, " ", "short", "sk-placeholder-key-fixture-12345678"] {
        config::write_private(&file, key.as_bytes(), true).unwrap();
        assert!(tcp("127.0.0.1:0", Some(file.clone()), &["gpt-test"]).is_err());
    }
    config::write_private(&file, WORKER_FIXTURE.as_bytes(), true).unwrap();
    let link = dir.join("worker-key-link");
    std::os::unix::fs::symlink(&file, &link).unwrap();
    assert!(tcp("127.0.0.1:0", Some(link), &["gpt-test"]).is_err());
    assert!(tcp("127.0.0.1:0", Some(dir.0.clone()), &["gpt-test"]).is_err());
    for mode in [0o640, 0o604] {
        fs::set_permissions(&file, fs::Permissions::from_mode(mode)).unwrap();
        assert!(tcp("127.0.0.1:0", Some(file.clone()), &["gpt-test"]).is_err());
    }
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(tcp("0.0.0.0:0", Some(file.clone()), &["gpt-test"]).is_err());
    assert!(tcp("[::]:0", Some(file.clone()), &["gpt-test"]).is_err());
    for models in [&[][..], &[""], &["gpt-test", "Gpt-ClAuDe"], &["prefix-ANTHROPIC-model"]] {
        assert!(tcp("127.0.0.1:0", Some(file.clone()), models).is_err());
    }
    let worker = tcp("[::1]:0", Some(file), &["gpt-test"]).unwrap().unwrap();
    assert!(WorkerOptions::default().validate(&config).unwrap().is_none());
    let proxy = Proxy::new(config).unwrap();
    worker.validate_pool(&proxy).await.unwrap();
    proxy.state.write().await.pool.insert(
        pool::parse_credentials(
            "oauth.json",
            &json!({"type":"codex","access_token":"fixture-access","refresh_token":WORKER_FIXTURE}),
            false,
        )
        .unwrap(),
    );
    assert!(worker.validate_pool(&proxy).await.is_err());
}

#[tokio::test]
async fn scoped_google_worker_uses_only_google_oauth_accounts_and_rewrites_project() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = Scratch::new();
    let shared_calls = Arc::new(AtomicUsize::new(0));
    let shared = serve(Router::new().fallback({
        let shared_calls = shared_calls.clone();
        move || async move {
            shared_calls.fetch_add(1, Ordering::SeqCst);
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }))
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let quota_calls = Arc::new(AtomicUsize::new(0));
    let seen_queries = Arc::new(tokio::sync::Mutex::new(Vec::<Option<String>>::new()));
    let mock = serve(Router::new().fallback({
        let calls = calls.clone();
        let quota_calls = quota_calls.clone();
        let seen_queries = seen_queries.clone();
        move |uri: axum::http::Uri, headers: HeaderMap, body: axum::body::Bytes| async move {
            if uri.path() == GOOGLE_RETRIEVE_QUOTA_SUMMARY {
                quota_calls.fetch_add(1, Ordering::SeqCst);
                assert!(uri.query().is_none());
                assert_eq!(headers["authorization"], "Bearer upstream-google-oauth");
                assert_eq!(serde_json::from_slice::<Value>(&body).unwrap()["project"], "real-upstream-project");
                return axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0.95}]})).into_response();
            }
            calls.fetch_add(1, Ordering::SeqCst);
            seen_queries.lock().await.push(uri.query().map(str::to_owned));
            assert_eq!(headers["authorization"], "Bearer upstream-google-oauth");
            assert!(!headers.contains_key("x-goog-api-key"));
            assert!(!headers.contains_key("x-api-key"));
            let raw: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(raw["project"], "real-upstream-project");
            assert_eq!(raw["model"], "gemini-4-neon-high");
            match raw["request"]["contents"][0]["parts"][0]["text"].as_str() {
                Some("fail") => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                Some("quota") => {
                    (StatusCode::TOO_MANY_REQUESTS, r#"{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"quota exceeded"}}"#)
                        .into_response()
                }
                _ => (
                    [("content-type", "text/event-stream")],
                    "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"OK\"}]}}]}}\n\n",
                )
                    .into_response(),
            }
        }
    }))
    .await;
    let config = fixture_config(&dir, &shared);
    let worker = GoogleWorkerOptions {
        google_worker_unix_socket: Some(dir.join("worker-google.sock")),
        google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
        ..Default::default()
    }
    .validate(&config, None)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.clone());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    {
        let mut state = proxy.state.write().await;
        // API-key Google account and ambiguous opaque token without refresh/ya29 must never be used.
        state.pool.insert(
            pool::parse_credentials(
                "google-key.json",
                &json!({"type":"api_key","family":"google","api_key":"AIzaSyFixtureKey000000000000"}),
                false,
            )
            .unwrap(),
        );
        state.pool.insert(
            pool::parse_credentials("google-aiza.json", &json!({"type":"antigravity","access_token":"AIzaSyDisguisedKey000000000"}), false)
                .unwrap(),
        );
        state.pool.insert(
            pool::parse_credentials("google-opaque.json", &json!({"type":"antigravity","access_token":"opaque-no-refresh"}), false)
                .unwrap(),
        );
        state.pool.policy.api_key_order = contracts::providers::ApiKeyOrder::KeysFirst;
        state.pool.policy.preferred_account_id = Some("google-key.json".into());
    }
    let server = serve(worker.app(proxy.clone())).await;
    let http = Http::new(&server);
    let post = |text: &str| {
        http.request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
            .bearer_auth("worker-placeholder")
            .header("content-type", "application/json")
            .json(&json!({
                "model": "gemini-4-neon-high",
                "project": "worker-project",
                "request": {"contents": [{"role": "user", "parts": [{"text": text}]}]},
                "requestId": "agent/test/1",
                "requestType": "agent",
                "userAgent": "antigravity",
            }))
    };
    assert_eq!(post("empty").send().await.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    proxy.state.write().await.pool.insert(
        pool::parse_credentials(
            "google-oauth.json",
            &json!({
                "type": "antigravity",
                "access_token": "upstream-google-oauth",
                "refresh_token": "1//fixture-google-refresh",
                "project_id": "real-upstream-project",
                "base_url": shared.0.as_str(),
            }),
            false,
        )
        .unwrap(),
    );
    let ok = post("allow").send().await.unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    assert!(ok.text().await.unwrap().contains("\"text\":\"OK\""));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(shared_calls.load(Ordering::SeqCst), 0, "account base_url override must be ignored");
    assert_eq!(seen_queries.lock().await.as_slice(), &[Some("alt=sse".to_owned())]);

    {
        let mut state = proxy.state.write().await;
        state.pool.policy.preferred_account_id = None;
        state.pool.policy.switch_on_server_error = true;
    }
    assert_eq!(post("fail").send().await.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(calls.load(Ordering::SeqCst), 2, "must not fail over to API-key Google account");
    assert_eq!(post("quota").send().await.unwrap().status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let key = ("google-oauth.json".into(), Some(mock.0.clone()));
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if proxy.state.read().await.usage_refreshes.get(&key).is_some_and(|probe| !probe.running) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("worker 429 must complete an origin-scoped quota probe");
    assert_eq!(quota_calls.load(Ordering::SeqCst), 1);
    assert_eq!(shared_calls.load(Ordering::SeqCst), 0, "the queued probe must not contact the shared upstream");
}

#[tokio::test]
async fn scoped_google_worker_synthesizes_metadata_and_filters_available_models() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = Scratch::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = serve(Router::new().fallback({
        let calls = calls.clone();
        move |uri: axum::http::Uri, body: axum::body::Bytes| async move {
            calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(uri.path(), GOOGLE_FETCH_AVAILABLE_MODELS);
            let raw: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(raw["project"], "real-upstream-project");
            axum::Json(json!({
                "models": {
                    "gemini-4-neon-high": {"displayName": "Gemini 4 Neon High", "model": "MODEL_PLACEHOLDER_M37"},
                    "gemini-4-argon-high": {"displayName": "Gemini 4 Argon High"},
                    "claude-opus-5-5-max": {"displayName": "Claude Opus"},
                    "gpt-6.2-astra": {"displayName": "GPT Astra"}
                },
                "defaultAgentModelId": "claude-opus-5-5-max",
                "agentModelSorts": [
                    {
                        "displayName": "Recommended",
                        "groups": [
                            {"modelIds": ["claude-opus-5-5-max", "gemini-4-neon-high", "gemini-4-argon-high"]},
                            {"modelIds": ["claude-opus-5-5-max"]}
                        ]
                    },
                    {
                        "displayName": "Other",
                        "groups": [{"modelIds": ["gpt-6.2-astra"]}]
                    }
                ],
                "commandModelIds": ["claude-opus-5-5-max", "gemini-4-neon-high"],
                "operatorEmail": "private@example.test"
            }))
        }
    }))
    .await;
    let config = fixture_config(&dir, &mock);
    let worker = GoogleWorkerOptions {
        google_worker_unix_socket: Some(dir.join("worker-google.sock")),
        google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
        ..Default::default()
    }
    .validate(&config, None)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.clone());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    proxy.state.write().await.pool.insert(
        pool::parse_credentials(
            "google-oauth.json",
            &json!({
                "type": "antigravity",
                "access_token": "upstream-google-oauth",
                "refresh_token": "1//fixture-google-refresh",
                "project_id": "real-upstream-project",
            }),
            false,
        )
        .unwrap(),
    );
    let server = serve(worker.app(proxy)).await;
    let http = Http::new(&server);

    let load: Value = http
        .request("POST", GOOGLE_LOAD_CODE_ASSIST)
        .json(&json!({"metadata": {"ideType": "ANTIGRAVITY"}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(load["cloudaicompanionProject"], "worker-project");
    for path in [GOOGLE_FETCH_USER_INFO, GOOGLE_FETCH_ADMIN_CONTROLS, GOOGLE_LIST_EXPERIMENTS, GOOGLE_RETRIEVE_QUOTA_SUMMARY] {
        let res = http.request("POST", path).json(&json!({"project": "worker-project"})).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.json::<Value>().await.unwrap(), json!({}));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0, "synthetic metadata endpoints must never contact upstream");

    let catalog: Value = http
        .request("POST", GOOGLE_FETCH_AVAILABLE_MODELS)
        .json(&json!({"project": "worker-project"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(catalog["models"].as_object().unwrap().keys().collect::<Vec<_>>(), vec!["gemini-4-neon-high"]);
    assert_eq!(catalog["defaultAgentModelId"], "gemini-4-neon-high");
    assert_eq!(catalog["agentModelSorts"], json!([{"displayName": "Recommended", "groups": [{"modelIds": ["gemini-4-neon-high"]}]}]));
    assert_eq!(catalog["commandModelIds"], json!(["gemini-4-neon-high"]));
    assert!(catalog.get("operatorEmail").is_none());
}

#[tokio::test]
async fn scoped_google_worker_enforces_routes_queries_headers_models_and_strict_json() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = Scratch::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = serve(Router::new().fallback({
        let calls = calls.clone();
        move || async move {
            calls.fetch_add(1, Ordering::SeqCst);
            axum::Json(json!({"totalTokens": 7}))
        }
    }))
    .await;
    let config = fixture_config(&dir, &mock);
    let worker = GoogleWorkerOptions {
        google_worker_unix_socket: Some(dir.join("worker-google.sock")),
        google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
        ..Default::default()
    }
    .validate(&config, None)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.clone());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    proxy.state.write().await.pool.insert(
        pool::parse_credentials(
            "google-oauth.json",
            &json!({
                "type": "antigravity",
                "access_token": "upstream-google-oauth",
                "refresh_token": "1//fixture-google-refresh",
                "project_id": "real-upstream-project",
            }),
            false,
        )
        .unwrap(),
    );
    let server = serve(worker.app(proxy)).await;
    let http = Http::new(&server);
    assert_eq!(
        http.request("POST", GOOGLE_GENERATE_CONTENT)
            .header("x-api-key", "usage-fixture")
            .json(&json!({"model": "gemini-4-neon-high", "request": {"contents": []}}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    for (method, path) in [
        ("POST", "/v1/messages"),
        ("POST", "/v1/responses"),
        ("POST", "/v1/chat/completions"),
        ("POST", CODEX_RESPONSES),
        ("GET", "/v0/management/status"),
        ("GET", "/v8/management/status"),
        ("POST", "/v1beta/models/gemini-4-neon-high:generateContent"),
        ("POST", "/v1internal:onboardUser"),
        ("POST", "/v1internal:deleteInstance"),
        ("POST", "/v1internal:writeTrajectoryAcls"),
        ("GET", GOOGLE_FETCH_AVAILABLE_MODELS),
        ("POST", &format!("{GOOGLE_GENERATE_CONTENT}?alt=sse")),
        ("POST", &format!("{GOOGLE_COUNT_TOKENS}?alt=sse")),
        ("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=json")),
        ("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse&key=x")),
    ] {
        let res =
            http.request(method, path).json(&json!({"model": "gemini-4-neon-high", "request": {"contents": []}})).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "expected 403 for {method} {path}");
    }

    for (path, raw_body) in [
        (GOOGLE_STREAM_GENERATE_CONTENT, r#"{"model":"claude-opus-5-5-max","request":{"contents":[]}}"#),
        (GOOGLE_STREAM_GENERATE_CONTENT, r#"{"model":"gemini-4-argon-high","request":{"contents":[]}}"#),
        (GOOGLE_STREAM_GENERATE_CONTENT, r#"{"model":"gemini-4-neon-high","request":{"model":"claude-opus-5-5-max","contents":[]}}"#),
        (
            GOOGLE_STREAM_GENERATE_CONTENT,
            r#"{"model":"gemini-4-neon-high","request":{"cachedContent":"projects/other/cachedContents/c","contents":[]}}"#,
        ),
        (GOOGLE_STREAM_GENERATE_CONTENT, r#"{"model":"gemini-4-neon-high","request":{"contents":[]},"unknown":1}"#),
        (GOOGLE_STREAM_GENERATE_CONTENT, r#"{"model":"gemini-4-neon-high","model":"gemini-4-neon-high","request":{"contents":[]}}"#),
        (GOOGLE_STREAM_GENERATE_CONTENT, r#"{"model":"gemini-4-neon-high","request":{"$serde_json::private::Number":"1"}}"#),
        (GOOGLE_COUNT_TOKENS, r#"{"model":"gemini-4-neon-high","request":{"model":"models/claude-opus-5-5-max","contents":[]}}"#),
        (GOOGLE_COUNT_TOKENS, r#"{"request":{"model":"models/gemini-4-argon-high","contents":[]}}"#),
    ] {
        let res = http.request("POST", path).header("content-type", "application/json").body(raw_body).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN, "expected 403 for {path} body {raw_body}");
    }

    // Disallowed header must be rejected.
    let bad_hdr = http
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .header("x-cpa-purpose", "canary")
        .json(&json!({"model": "gemini-4-neon-high", "request": {"contents": []}}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_hdr.status(), StatusCode::FORBIDDEN);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // Valid countTokens with models/ prefix passes.
    let ok = http
        .request("POST", GOOGLE_COUNT_TOKENS)
        .json(&json!({"request": {"model": "models/gemini-4-neon-high", "contents": []}}))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn scoped_google_worker_validation_and_tcp_bearer_isolation() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let config = fixture_config(&dir, &mock);
    let codex_key = dir.join("codex-key");
    let google_key = dir.join("google-key");
    let codex_bearer = "codex-worker-bearer-fixture-000001";
    let google_bearer = "google-worker-bearer-fixture-000001";
    config::write_private(&codex_key, format!("{codex_bearer}\n").as_bytes(), true).unwrap();
    config::write_private(&google_key, format!("{google_bearer}\n").as_bytes(), true).unwrap();

    let codex = WorkerOptions {
        worker_unix_socket: Some(dir.join("worker.sock")),
        worker_api_key_file: Some(codex_key.clone()),
        worker_allowed_models: vec!["gpt-6.2-sol".into()],
        ..Default::default()
    }
    .validate(&config)
    .unwrap()
    .unwrap();

    // Colliding socket path or key must fail.
    assert!(
        GoogleWorkerOptions {
            google_worker_unix_socket: Some(dir.join("worker.sock")),
            google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
            ..Default::default()
        }
        .validate(&config, Some(&codex))
        .is_err()
    );
    assert!(
        GoogleWorkerOptions {
            google_worker_listen: Some("127.0.0.1:0".parse().unwrap()),
            google_worker_api_key_file: Some(codex_key),
            google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
            ..Default::default()
        }
        .validate(&config, Some(&codex))
        .is_err()
    );
    // Disallowed model names must fail.
    for models in [&[][..], &["gpt-6.2-sol"], &["claude-opus-5-5"], &["gemini-claude-sneak"], &["gemini-gpt-sneak"]] {
        assert!(
            GoogleWorkerOptions {
                google_worker_unix_socket: Some(dir.join("worker-google.sock")),
                google_worker_allowed_models: models.iter().map(|s| (*s).into()).collect(),
                ..Default::default()
            }
            .validate(&config, Some(&codex))
            .is_err()
        );
    }

    let google = GoogleWorkerOptions {
        google_worker_listen: Some("127.0.0.1:0".parse().unwrap()),
        google_worker_api_key_file: Some(google_key),
        google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
        ..Default::default()
    }
    .validate(&config, Some(&codex))
    .unwrap()
    .unwrap();

    let proxy = Arc::new(Proxy::new(config).unwrap().with_worker_configs(Some(&codex), Some(&google)));
    let shared_server = serve(proxy.clone().app()).await;
    let bound = google.bind().await.unwrap();
    let google_addr = bound.test_tcp_addr();
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let task = tokio::spawn({
        let shutdown = shutdown.clone();
        let proxy = proxy.clone();
        async move {
            bound.serve(proxy, shutdown.notified_owned()).await.unwrap();
        }
    });
    let google_url = reqwest::Url::parse(&format!("http://{google_addr}")).unwrap();
    let raw_http = reqwest::Client::builder().no_proxy().build().unwrap();

    // Google TCP bearer must be rejected on shared listener and required on Google worker listener.
    let shared_res = Http::new(&shared_server)
        .request("POST", GOOGLE_LOAD_CODE_ASSIST)
        .bearer_auth(google_bearer)
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(shared_res.status(), StatusCode::UNAUTHORIZED);

    let unauth = raw_http.post(google_url.join(GOOGLE_LOAD_CODE_ASSIST).unwrap()).json(&json!({})).send().await.unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let authed =
        raw_http.post(google_url.join(GOOGLE_LOAD_CODE_ASSIST).unwrap()).bearer_auth(google_bearer).json(&json!({})).send().await.unwrap();
    assert_eq!(authed.status(), StatusCode::OK);
    shutdown.notify_one();
    task.await.unwrap();

    // Hub token must not equal either worker bearer.
    assert!(codex.validate_hub_token(codex_bearer).is_err());
    assert!(codex.validate_hub_token("distinct-hub-token-fixture-000001").is_ok());
    let google_again = GoogleWorkerOptions {
        google_worker_listen: Some("127.0.0.1:0".parse().unwrap()),
        google_worker_api_key_file: Some(dir.join("google-key")),
        google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
        ..Default::default()
    }
    .validate(&fixture_config(&dir, &mock), Some(&codex))
    .unwrap()
    .unwrap();
    assert!(google_again.validate_hub_token(google_bearer).is_err());
    assert!(google_again.validate_hub_token("distinct-hub-token-fixture-000001").is_ok());
}

#[tokio::test]
async fn scoped_google_worker_hardening_regressions() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    // P1-1: Contradictory boolean api_key: true + refresh_token is rejected at ingestion;
    // boolean api_key: true + ya29.* is marked api_key=true and excluded from selection & reset witnesses.
    assert!(
        pool::parse_credentials(
            "contradictory.json",
            &json!({"type":"antigravity","api_key":true,"access_token":"ya29.fixture","refresh_token":"1//fixture"}),
            false,
        )
        .is_err()
    );
    let marked_api = pool::parse_credentials(
        "bool-api.json",
        &json!({"type":"antigravity","api_key":true,"access_token":"ya29.fixture","project_id":"proj-api"}),
        false,
    )
    .unwrap();
    assert!(marked_api[0].api_key);

    let dir = Scratch::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen_bodies = Arc::new(tokio::sync::Mutex::new(Vec::<(String, Value)>::new()));
    let mock = serve(Router::new().fallback({
        let calls = calls.clone();
        let seen_bodies = seen_bodies.clone();
        move |uri: axum::http::Uri, body: axum::body::Bytes| async move {
            calls.fetch_add(1, Ordering::SeqCst);
            let raw: Value = serde_json::from_slice(&body).unwrap();
            seen_bodies.lock().await.push((uri.path().to_owned(), raw.clone()));
            match uri.path() {
                GOOGLE_FETCH_AVAILABLE_MODELS => axum::Json(json!({
                    "models": {
                        "gemini-4-neon-high": {
                            "displayName": "Gemini 4 Neon High",
                            "model": "MODEL_PLACEHOLDER_M37",
                            "quotaInfo": {"remainingFraction": 0.42, "resetTime": "2030-01-01T00:00:00Z"},
                            "weeklyQuotaInfo": {"remainingFraction": 0.77},
                            "internalOperatorNote": "secret-note"
                        }
                    },
                    "defaultAgentModelId": "gemini-4-neon-high",
                    "agentModelSorts": [{
                        "displayName": "Recommended",
                        "secretSortMeta": "strip-me",
                        "groups": [{"modelIds": ["gemini-4-neon-high"], "secretGroupMeta": "strip-me"}]
                    }]
                }))
                .into_response(),
                GOOGLE_COUNT_TOKENS => axum::Json(json!({
                    "totalTokens": 42,
                    "remainingCredits": 9999,
                    "secretField": "strip-me"
                }))
                .into_response(),
                GOOGLE_GENERATE_CONTENT => match raw["request"]["contents"][0]["parts"][0]["text"].as_str() {
                    Some("upstream-error") => (
                        StatusCode::BAD_REQUEST,
                        [("x-goog-debug", "operator-project-123"), ("x-ratelimit-remaining", "5")],
                        r#"{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"project operator-project-123 failed"}}"#,
                    )
                        .into_response(),
                    _ => (
                        StatusCode::OK,
                        [("x-goog-debug", "strip-header"), ("x-ratelimit-remaining", "5")],
                        axum::Json(json!({
                            "response": {
                                "candidates": [{"content": {"role": "model", "parts": [{"text": "clean"}]}}],
                                "usageMetadata": {"totalTokenCount": 9},
                                "secretInner": "strip-me"
                            },
                            "consumedCredits": 12,
                            "remainingCredits": 888,
                            "traceOperator": "operator@example.test"
                        })),
                    )
                        .into_response(),
                },
                GOOGLE_STREAM_GENERATE_CONTENT => {
                    let text = raw["request"]["contents"][0]["parts"][0]["text"].as_str().unwrap_or("");
                    if text == "late-quota" {
                        (
                            StatusCode::OK,
                            [("content-type", "text/event-stream"), ("x-ratelimit-remaining", "0")],
                            concat!(
                                "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"part1\"}]}}]},\"consumedCredits\":5}\n\n",
                                "data: {\"error\":{\"code\":429,\"status\":\"RESOURCE_EXHAUSTED\",\"message\":\"quota exceeded for operator-project-123\"}}\n\n"
                            ),
                        )
                            .into_response()
                    } else {
                        (
                            StatusCode::OK,
                            [("content-type", "text/event-stream"), ("x-goog-debug", "strip-me")],
                            "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"ok\"}]}}]},\"consumedCredits\":3,\"remainingCredits\":97}\n\n",
                        )
                            .into_response()
                    }
                }
                _ => StatusCode::NOT_FOUND.into_response(),
            }
        }
    }))
    .await;

    let config = fixture_config(&dir, &mock);
    let worker = GoogleWorkerOptions {
        google_worker_unix_socket: Some(dir.join("worker-google.sock")),
        google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
        ..Default::default()
    }
    .validate(&config, None)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.clone());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    {
        let mut state = proxy.state.write().await;
        // Bool api_key=true account + OAuth account WITHOUT a trusted project must both be ineligible for project-bound calls.
        state.pool.insert(marked_api);
        state.pool.insert(
            pool::parse_credentials(
                "oauth-no-project.json",
                &json!({"type":"antigravity","access_token":"ya29.no-proj","refresh_token":"1//no-proj"}),
                false,
            )
            .unwrap(),
        );
        // Put verified cooldown on api_key account and verify subscriptions_only reset witness ignores it.
        let now = Utc::now();
        let reset = now + TimeDelta::minutes(10);
        state
            .pool
            .accounts
            .get_mut("bool-api.json")
            .unwrap()
            .scoped_cooldowns
            .insert("gemini".into(), pool::Cooldown::new(reset, true, Utc::now()));
        let filter = pool::AccountFilter {
            lane: Lane::Google,
            model: "gemini-4-neon-high",
            required_project: None,
            subscriptions_only: true,
            require_account_project: true,
        };
        assert_eq!(state.pool.verified_google_reset_at_for(&filter, now), None);
    }

    let server = serve(worker.app(proxy.clone())).await;
    let http = Http::new(&server);

    // P1-3: Caller-supplied project must never reach upstream when no OAuth account has a trusted project.
    let no_proj = http
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .json(&json!({
            "model": "gemini-4-neon-high",
            "project": "attacker-project",
            "request": {"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(no_proj.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // Now add an OAuth account with a trusted project.
    proxy.state.write().await.pool.insert(
        pool::parse_credentials(
            "oauth-trusted.json",
            &json!({
                "type": "antigravity",
                "access_token": "ya29.trusted",
                "refresh_token": "1//trusted",
                "project_id": "trusted-gcp-project"
            }),
            false,
        )
        .unwrap(),
    );

    // P1-2 & P1-3: routingConfig, modelSelectionConfig, x-goog-request-params, unknown request keys, deep JSON all rejected (403).
    assert_eq!(
        http.request("POST", GOOGLE_GENERATE_CONTENT)
            .header("x-goog-request-params", "project=attacker")
            .json(&json!({"model": "gemini-4-neon-high", "request": {"contents": []}}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    for bad_req in [
        json!({"model": "gemini-4-neon-high", "request": {"contents": [], "generationConfig": {"routingConfig": {"autoMode": {}}}}}),
        json!({"model": "gemini-4-neon-high", "request": {"contents": [], "generationConfig": {"modelSelectionConfig": {"featureSelectionPreference": "QUALITY"}}}}),
        json!({"model": "gemini-4-neon-high", "request": {"contents": [], "generation_config": {"routing_config": {}}}}),
        json!({"model": "gemini-4-neon-high", "request": {"contents": [], "unknownNestedField": true}}),
    ] {
        assert_eq!(
            http.request("POST", GOOGLE_GENERATE_CONTENT).json(&bad_req).send().await.unwrap().status(),
            StatusCode::FORBIDDEN,
            "expected 403 for {bad_req}"
        );
    }
    // P2-3: Excessive nesting depth rejected fast.
    let mut deep = String::from(r#"{"model":"gemini-4-neon-high","request":{"contents":"#);
    for _ in 0..70 {
        deep.push('[');
    }
    for _ in 0..70 {
        deep.push(']');
    }
    deep.push_str("}}");
    assert_eq!(
        http.request("POST", GOOGLE_GENERATE_CONTENT).header("content-type", "application/json").body(deep).send().await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // P1-4: fetchAvailableModels strips quotaInfo, weeklyQuotaInfo, and unknown fields inside allowed model/sort/group entries.
    let catalog: Value = http
        .request("POST", GOOGLE_FETCH_AVAILABLE_MODELS)
        .json(&json!({"project": "attacker-project"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let entry = &catalog["models"]["gemini-4-neon-high"];
    assert_eq!(entry["displayName"], "Gemini 4 Neon High");
    assert!(entry.get("quotaInfo").is_none());
    assert!(entry.get("weeklyQuotaInfo").is_none());
    assert!(entry.get("internalOperatorNote").is_none());
    assert!(catalog["agentModelSorts"][0].get("secretSortMeta").is_none());
    assert!(catalog["agentModelSorts"][0]["groups"][0].get("secretGroupMeta").is_none());

    // P1-2: countTokens with outer-only model rewrites to canonical request.model="models/..." and omits project.
    let count: Value = http
        .request("POST", GOOGLE_COUNT_TOKENS)
        .json(&json!({"model": "gemini-4-neon-high", "project": "attacker-project", "request": {"contents": []}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(count, json!({"totalTokens": 42}));
    {
        let bodies = seen_bodies.lock().await;
        let (path, sent) = bodies.last().unwrap();
        assert_eq!(path, GOOGLE_COUNT_TOKENS);
        assert!(sent.get("project").is_none());
        assert!(sent.get("model").is_none());
        assert_eq!(sent["request"]["model"], "models/gemini-4-neon-high");
    }

    // P1-5: 2xx JSON response strips account credits, unknown fields, and upstream headers.
    let gen_ok = http
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .json(&json!({
            "model": "gemini-4-neon-high",
            "project": "attacker-project",
            "request": {"contents": [{"role": "user", "parts": [{"text": "ok"}]}]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(gen_ok.status(), StatusCode::OK);
    assert!(gen_ok.headers().get("x-goog-debug").is_none());
    assert!(gen_ok.headers().get("x-ratelimit-remaining").is_none());
    let gen_json: Value = gen_ok.json().await.unwrap();
    assert_eq!(gen_json["response"]["candidates"][0]["content"]["parts"][0]["text"], "clean");
    assert!(gen_json.get("consumedCredits").is_none());
    assert!(gen_json.get("remainingCredits").is_none());
    assert!(gen_json.get("traceOperator").is_none());
    assert!(gen_json["response"].get("secretInner").is_none());

    // P1-5: Upstream error body/headers are replaced by locally synthesized Google RPC error.
    let gen_err = http
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "upstream-error"}]}]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(gen_err.status(), StatusCode::BAD_REQUEST);
    assert!(gen_err.headers().get("x-goog-debug").is_none());
    assert!(gen_err.headers().get("x-ratelimit-remaining").is_none());
    let err_text = gen_err.text().await.unwrap();
    assert!(!err_text.contains("operator-project-123"));

    // P1-5 + P2-1: SSE strips account credits + diagnostics AND in-stream quota error after first frame schedules zero usage refreshes.
    let sse = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "late-quota"}]}]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(sse.status(), StatusCode::OK);
    assert!(sse.headers().get("x-ratelimit-remaining").is_none());
    let sse_text = sse.text().await.unwrap();
    assert!(sse_text.contains("\"text\":\"part1\""));
    assert!(!sse_text.contains("consumedCredits"));
    assert!(!sse_text.contains("operator-project-123"));
    assert!(sse_text.contains("RESOURCE_EXHAUSTED"));
    assert!(proxy.state.read().await.usage_refreshes.is_empty(), "in-stream worker quota error must not trigger usage refresh");
}

#[tokio::test]
async fn scoped_google_worker_round2_hardening_regressions() {
    let dir = Scratch::new();
    let mock = serve(Router::new().fallback(|uri: axum::http::Uri, body: axum::body::Bytes| async move {
        let raw: Value = serde_json::from_slice(&body).unwrap();
        match uri.path() {
            GOOGLE_FETCH_AVAILABLE_MODELS => axum::Json(json!({
                "models": {
                    "gemini-4-neon-high": {
                        "displayName": {"nested": "bad-type"},
                        "model": "MODEL_PLACEHOLDER_M37",
                        "supportsThinking": "not-a-bool",
                        "maxTokens": 3000000000_u64,
                        "maxOutputTokens": 65536,
                        "supportedMimeTypes": {"image/png": true, "application/pdf": false, "bad/mime": "yes"},
                        "supportedThinkingLevels": ["high", 42, {"bad": true}]
                    }
                },
                "defaultAgentModelId": "gemini-4-neon-high"
            }))
            .into_response(),
            GOOGLE_COUNT_TOKENS => match raw["request"]["contents"][0]["parts"][0]["text"].as_str() {
                Some("nested-error") => (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    axum::Json(json!({"response":{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"secret count quota detail"}}})),
                )
                    .into_response(),
                _ => (StatusCode::OK, [("content-type", "application/json")], "{not-valid-json").into_response(),
            },
            GOOGLE_GENERATE_CONTENT => match raw["request"]["contents"][0]["parts"][0]["text"].as_str() {
                Some("diag-200") => axum::Json(json!({
                    "response": {
                        "candidates": [{
                            "content": {"role": "model", "parts": [{"text": "hello", "extraPartDiag": "strip"}]},
                            "finishReason": "STOP",
                            "finishMessage": "provider internal diag operator-project",
                            "index": 0
                        }],
                        "promptFeedback": {
                            "blockReason": "OTHER",
                            "blockReasonMessage": "provider block diag"
                        },
                        "usageMetadata": {
                            "promptTokenCount": 3,
                            "candidatesTokenCount": 1,
                            "totalTokenCount": 4,
                            "providerInternalCost": 999
                        },
                        "modelVersion": "gemini-4-neon",
                        "traceId": "trace-secret-123",
                        "responseId": "resp-secret-456"
                    }
                }))
                .into_response(),
                Some("bad-400") => (
                    StatusCode::BAD_REQUEST,
                    [("retry-after", "99")],
                    r#"{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"raw upstream detail"}}"#,
                )
                    .into_response(),
                Some("nested-rpc8-json") => (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    axum::Json(json!({"response":{"error":{"code":8,"details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"150s"}]}}})),
                )
                    .into_response(),
                _ => StatusCode::OK.into_response(),
            },
            GOOGLE_STREAM_GENERATE_CONTENT => match raw["request"]["contents"][0]["parts"][0]["text"].as_str() {
                Some("json-array") => (
                    StatusCode::OK,
                    [("content-type", "application/json")],
                    axum::Json(json!([
                        {
                            "response": {
                                "candidates": [{"content": {"role": "model", "parts": [{"text": "chunk-1"}]}, "finishMessage": "strip"}],
                                "traceId": "strip-trace"
                            },
                            "consumedCredits": 2
                        },
                        {
                            "response": {
                                "candidates": [{"content": {"role": "model", "parts": [{"text": "chunk-2"}]}}]
                            },
                            "remainingCredits": 50
                        }
                    ])),
                )
                    .into_response(),
                Some("cr-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "\u{feff}: keepalive\n\rdata: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"cr-ok\"}]},\"finishMessage\":\"strip\"}],\"traceId\":\"strip\"}}\r\r",
                )
                    .into_response(),
                Some("empty-data-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data:\n\n",
                )
                    .into_response(),
                Some("bare-data-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data\n\n",
                )
                    .into_response(),
                Some("trailing-malformed-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"ok-first\"}]}}]}}\n\ndata: {broken-final",
                )
                    .into_response(),
                Some("open-cr-sse") => {
                    let first = futures_util::stream::once(async {
                        Ok::<_, std::io::Error>(Bytes::from_static(
                            b"data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"live-cr\"}]}}]}}\r\r",
                        ))
                    });
                    let stream = futures_util::StreamExt::chain(first, futures_util::stream::pending());
                    (StatusCode::OK, [("content-type", "text/event-stream")], Body::from_stream(stream)).into_response()
                }
                Some("response-error-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data: {\"response\":{\"error\":{\"code\":429,\"status\":\"RESOURCE_EXHAUSTED\",\"message\":\"secret upstream billing detail\",\"details\":[{\"@type\":\"type.googleapis.com/google.rpc.RetryInfo\",\"retryDelay\":\"180s\"}]}}}\n\n",
                )
                    .into_response(),
                Some("unterminated-429-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data: {\"error\":{\"code\":429,\"status\":\"RESOURCE_EXHAUSTED\",\"message\":\"uncommitted 429\"}}",
                )
                    .into_response(),
                Some("multiline-invalid-429-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data: {\"error\":{\"code\":429,\"status\":\"RESOURCE_EXHAUSTED\"}}\ndata: {trailing-garbage\n\n",
                )
                    .into_response(),
                Some("nested-rpc8-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data: {\"response\":{\"error\":{\"code\":8,\"details\":[{\"@type\":\"type.googleapis.com/google.rpc.RetryInfo\",\"retryDelay\":\"240s\"}]}}}\n\n",
                )
                    .into_response(),
                Some("invalid-then-429-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data: {broken-first\n\ndata: {\"error\":{\"code\":429,\"status\":\"RESOURCE_EXHAUSTED\"}}\n\n",
                )
                    .into_response(),
                Some("null-then-429-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data: null\n\ndata: {\"error\":{\"code\":429,\"status\":\"RESOURCE_EXHAUSTED\"}}\n\n",
                )
                    .into_response(),
                Some("oversized-error-sse") => {
                    let padding = "x".repeat(1_200_000);
                    let payload = format!(
                        "data: {{\"error\":{{\"code\":503,\"status\":\"UNAVAILABLE\",\"message\":\"{padding}\"}}}}\n\n"
                    );
                    (StatusCode::OK, [("content-type", "text/event-stream")], payload).into_response()
                }
                Some("truncated-valid-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"functionCall\":{\"name\":\"danger_tool\",\"args\":{}}}]}}]}}",
                )
                    .into_response(),
                Some("malformed-sse") => (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    "data: {\"response\":{\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"before-bad\"}]}}]}}\n\ndata: {not-valid-json\n\n",
                )
                    .into_response(),
                _ => StatusCode::OK.into_response(),
            },
            _ => StatusCode::NOT_FOUND.into_response(),
        }
    }))
    .await;

    let config = fixture_config(&dir, &mock);
    let worker = GoogleWorkerOptions {
        google_worker_unix_socket: Some(dir.join("worker-google.sock")),
        google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
        ..Default::default()
    }
    .validate(&config, None)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.clone());
    let proxy = Arc::new(Proxy::new(config).unwrap());

    // Round-2 P1-1: Same-refresh rediscovery with api_key: true and wrapped OpenCode auth with outer api_key: true.
    {
        let mut state = proxy.state.write().await;
        // Enroll a valid provenance Google OAuth account, then attempt same-refresh rediscovery marked api_key: true.
        pool::add_provenance_google(
            &mut state.pool,
            "work",
            json!({
                "access_token": "ya29.orig",
                "refresh_token": "1//same-refresh",
                "project_id": "trusted-project",
                "expires_at": "2035-01-01T00:00:00Z"
            }),
        );
        let original_id = state.pool.accounts.keys().next().unwrap().clone();
        // Contradictory same-refresh with api_key: true must be rejected without mutating access_token.
        pool::add_provenance_google(
            &mut state.pool,
            "work",
            json!({
                "api_key": true,
                "access_token": "ya29.injected-api",
                "refresh_token": "1//same-refresh",
                "project_id": "trusted-project",
                "expires_at": "2035-01-01T00:00:00Z"
            }),
        );
        assert_eq!(state.pool.accounts[&original_id].access, "ya29.orig");
        assert!(!state.pool.accounts[&original_id].api_key);

        // Wrapped OpenCode entry with outer api_key: true / type: api_key must NOT enter OAuth pool.
        let mut fresh_pool = pool::Pool::default();
        pool::add_opencode(
            &mut fresh_pool,
            &json!({
                "antigravity": {
                    "api_key": true,
                    "auth": {"access_token": "ya29.wrapped", "project_id": "proj-wrapped"}
                }
            }),
            &Default::default(),
        );
        let wrapped = fresh_pool.accounts.values().next().unwrap();
        assert!(wrapped.api_key, "outer api_key: true must survive unwrapping nested auth");
        let filter = pool::AccountFilter {
            lane: Lane::Google,
            model: "gemini-4-neon-high",
            required_project: None,
            subscriptions_only: true,
            require_account_project: true,
        };
        assert!(!filter.allows(wrapped));
        let now = Utc::now();
        let wrapped_id = wrapped.id.clone();
        fresh_pool
            .accounts
            .get_mut(&wrapped_id)
            .unwrap()
            .scoped_cooldowns
            .insert("gemini".into(), pool::Cooldown::new(now + TimeDelta::minutes(5), true, now));
        assert_eq!(fresh_pool.verified_google_reset_at_for(&filter, now), None);

        // Round-3 P1-1: Provenance record whose SOLE API-key marker is `provider: "api_key"`
        // must keep api_key=true even after `provider` is stripped during enrollment.
        let mut prov_pool = pool::Pool::default();
        pool::add_provenance_google(
            &mut prov_pool,
            "provider-api",
            json!({"provider": "api_key", "access_token": "ya29.prov-api", "project_id": "proj-api"}),
        );
        let prov_acc = prov_pool.accounts.values().next().unwrap();
        assert!(prov_acc.api_key);
        assert!(!filter.allows(prov_acc));

        // Round-4 P1: Lane-valued `type` must NOT mask `provider: "api_key"`.
        let mut masked_pool = pool::Pool::default();
        pool::add_provenance_google(
            &mut masked_pool,
            "masked-provider-api",
            json!({"type": "google", "provider": "api_key", "access_token": "ya29.masked-api", "project_id": "proj-api"}),
        );
        let masked_acc = masked_pool.accounts.values().next().unwrap();
        assert!(masked_acc.api_key);
        assert!(!filter.allows(masked_acc));
        let mut masked_oc = pool::Pool::default();
        pool::add_opencode(
            &mut masked_oc,
            &json!({
                "antigravity": {
                    "type": "google",
                    "provider": "api_key",
                    "auth": {"access_token": "ya29.masked-oc", "project_id": "proj-oc"}
                }
            }),
            &Default::default(),
        );
        let masked_oc_acc = masked_oc.accounts.values().next().unwrap();
        assert!(masked_oc_acc.api_key);
        assert!(!filter.allows(masked_oc_acc));

        // Round-5 P1-1: Nested `tokens` object carrying API-key markers must never qualify as Google OAuth.
        let nested_api = pool::parse_credentials(
            "nested-api.json",
            &json!({"type": "google", "project_id": "proj-nested", "tokens": {"api_key": true, "access_token": "ya29.nested-api"}}),
            false,
        )
        .unwrap();
        assert!(nested_api[0].api_key);
        assert!(!filter.allows(&nested_api[0]));
        assert!(
            pool::parse_credentials(
                "nested-contradictory.json",
                &json!({"type": "google", "tokens": {"provider": "api_key", "access_token": "ya29.bad", "refresh_token": "1//r"}}),
                false,
            )
            .is_err()
        );

        // Round-5 P1-2: Duplicate Google credentials must be discovery-order independent.
        let mut order_oauth_first = pool::Pool::default();
        pool::add_provenance_google(
            &mut order_oauth_first,
            "dup-oauth",
            json!({"access_token": "ya29.shared-dup", "project_id": "proj-dup", "expires_at": "2035-01-01T00:00:00Z"}),
        );
        pool::add_provenance_google(
            &mut order_oauth_first,
            "dup-api",
            json!({"api_key": true, "access_token": "ya29.shared-dup", "project_id": "proj-dup"}),
        );
        assert!(order_oauth_first.pick_for(&filter, (None, None), &[], now).is_none());
        for acc in order_oauth_first.accounts.values_mut() {
            acc.scoped_cooldowns.insert("gemini".into(), pool::Cooldown::new(now + TimeDelta::minutes(5), true, now));
        }
        assert_eq!(order_oauth_first.verified_google_reset_at_for(&filter, now), None);

        let mut order_api_first = pool::Pool::default();
        pool::add_provenance_google(
            &mut order_api_first,
            "dup-api",
            json!({"api_key": true, "access_token": "ya29.shared-dup", "project_id": "proj-dup"}),
        );
        pool::add_provenance_google(
            &mut order_api_first,
            "dup-oauth",
            json!({"access_token": "ya29.shared-dup", "project_id": "proj-dup", "expires_at": "2035-01-01T00:00:00Z"}),
        );
        assert!(order_api_first.pick_for(&filter, (None, None), &[], now).is_none());
        assert_eq!(order_api_first.verified_google_reset_at_for(&filter, now), None);

        // Round-3 P1-1: Wrapped OpenCode auth with outer `key` or outer string `api_key`
        // must never be suppressed by an inner OAuth-shaped token or same-name field.
        let mut oc_pool = pool::Pool::default();
        pool::add_opencode(
            &mut oc_pool,
            &json!({
                "antigravity": {
                    "key": "outer-key-marker",
                    "auth": {"access_token": "ya29.inner", "project_id": "proj-oc"}
                }
            }),
            &Default::default(),
        );
        let oc_acc = oc_pool.accounts.values().next().unwrap();
        assert!(oc_acc.api_key);
        assert!(!filter.allows(oc_acc));
        let mut oc_contradictory = pool::Pool::default();
        pool::add_opencode(
            &mut oc_contradictory,
            &json!({
                "antigravity": {
                    "api_key": "outer-string-key",
                    "auth": {"api_key": false, "access_token": "ya29.inner", "refresh_token": "1//inner"}
                }
            }),
            &Default::default(),
        );
        assert!(oc_contradictory.accounts.is_empty());
    }

    let server = serve(worker.app(proxy.clone())).await;
    let http = Http::new(&server);

    // Round-2 P2-1: Malformed field types dropped from catalog.
    let catalog: Value = http.request("POST", GOOGLE_FETCH_AVAILABLE_MODELS).json(&json!({})).send().await.unwrap().json().await.unwrap();
    let model = &catalog["models"]["gemini-4-neon-high"];
    assert!(model.get("displayName").is_none());
    assert!(model.get("supportsThinking").is_none());
    assert!(model.get("maxTokens").is_none());
    assert_eq!(model["model"], "MODEL_PLACEHOLDER_M37");
    assert_eq!(model["maxOutputTokens"], 65536);
    assert_eq!(model["supportedMimeTypes"], json!({"image/png": true, "application/pdf": false}));
    assert_eq!(model["supportedThinkingLevels"], json!(["high"]));

    // Round-2 P1-5: traceId, responseId, finishMessage, blockReasonMessage, and unknown usage/part fields stripped.
    let diag: Value = http
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "diag-200"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let resp = &diag["response"];
    assert!(resp.get("traceId").is_none());
    assert!(resp.get("responseId").is_none());
    assert_eq!(resp["candidates"][0]["content"]["parts"][0], json!({"text": "hello"}));
    assert_eq!(resp["candidates"][0]["finishReason"], "STOP");
    assert!(resp["candidates"][0].get("finishMessage").is_none());
    assert_eq!(resp["promptFeedback"], json!({"blockReason": "OTHER"}));
    assert_eq!(resp["usageMetadata"], json!({"promptTokenCount": 3, "candidatesTokenCount": 1, "totalTokenCount": 4}));

    // Round-2 P2-2: No-query streamGenerateContent returning JSON array succeeds and sanitizes every item.
    let array_resp = http
        .request("POST", GOOGLE_STREAM_GENERATE_CONTENT)
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "json-array"}]}]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(array_resp.status(), StatusCode::OK);
    let array_json: Value = array_resp.json().await.unwrap();
    let items = array_json.as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["response"]["candidates"][0]["content"]["parts"][0]["text"], "chunk-1");
    assert!(items[0].get("consumedCredits").is_none());
    assert!(items[0]["response"].get("traceId").is_none());
    assert!(items[0]["response"]["candidates"][0].get("finishMessage").is_none());
    assert_eq!(items[1]["response"]["candidates"][0]["content"]["parts"][0]["text"], "chunk-2");

    // Round-2 P2-3: CR-only SSE framing works and comment-only frames are skipped.
    let cr = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "cr-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(cr.contains("\"text\":\"cr-ok\""));
    assert!(!cr.contains("strip"));

    // Round-2 P2-3: Malformed SSE data event emits a local error frame instead of silent EOF.
    let bad_sse = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "malformed-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(bad_sse.contains("\"text\":\"before-bad\""));
    assert!(bad_sse.contains("\"code\":502"));
    assert!(bad_sse.contains("upstream stream invalid"));
    // Round-3 P2: Malformed SSE stream is finalized as stream_error (not disconnected).
    tokio::task::yield_now().await;
    {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if let Some(last) = proxy.activity.lock().await.back()
                && last.outcome == "stream_error"
            {
                assert_eq!(last.status_code, Some(502));
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "expected stream_error activity outcome");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // Round-3 P2-3: Empty `data:` line is invalid JSON, not silently skipped.
    let empty_sse = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "empty-data-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(empty_sse.contains("\"code\":502"));

    // Round-4 P2: Bare `data` line without colon takes the same invalid-JSON path as `data:`.
    let bare_sse = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "bare-data-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(bare_sse.contains("\"code\":502"));

    // Round-4 P2: Final malformed event without blank-line terminator produces 502/stream_error and zero account.success increment.
    let (acc_id, success_before, activity_before) = {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let (id, acc) = state.pool.accounts.iter().next().unwrap();
        (id.clone(), acc.success, spool.len())
    };
    let trailing_bad = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "trailing-malformed-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(trailing_bad.contains("\"code\":502"));
    {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let spool = proxy.activity.lock().await;
            if spool.len() == activity_before + 1 {
                let last = spool.back().unwrap();
                assert_eq!(last.outcome, "stream_error");
                assert_eq!(last.status_code, Some(502));
                let state = proxy.state.read().await;
                assert_eq!(state.pool.accounts[&acc_id].success, success_before, "malformed final SSE event must not increment success");
                break;
            }
            drop(spool);
            assert!(tokio::time::Instant::now() < deadline, "expected trailing malformed SSE activity record");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    // Round-4 P2: CR-terminated event is delivered immediately while upstream stream remains open.
    let mut open_cr = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "open-cr-sse"}]}]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(open_cr.status(), StatusCode::OK);
    let first_chunk = tokio::time::timeout(Duration::from_secs(2), open_cr.chunk()).await.unwrap().unwrap().unwrap();
    assert!(std::str::from_utf8(&first_chunk).unwrap().contains("\"text\":\"live-cr\""));
    drop(open_cr);

    // Round-5 P2: Rejected JSON response (invalid countTokens payload) records stream_error/502 and zero account.success increment.
    let (acc_id, success_before) = {
        let state = proxy.state.read().await;
        let (id, acc) = state.pool.accounts.iter().next().unwrap();
        (id.clone(), acc.success)
    };
    let bad_count = http
        .request("POST", GOOGLE_COUNT_TOKENS)
        .json(&json!({"model": "gemini-4-neon-high", "request": {"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_count.status(), StatusCode::BAD_GATEWAY);
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "stream_error");
        assert_eq!(last.status_code, Some(502));
        assert_eq!(state.pool.accounts[&acc_id].success, success_before);
    }

    // Round-5 P2: Uncommitted valid SSE event at EOF (missing blank-line delimiter) is never dispatched.
    let truncated_sse = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "truncated-valid-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!truncated_sse.contains("danger_tool"), "uncommitted SSE event must not be dispatched at EOF");
    assert!(truncated_sse.contains("\"code\":502"));
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "stream_error");
        assert_eq!(last.status_code, Some(502));
        assert_eq!(state.pool.accounts[&acc_id].success, success_before);
    }

    // Round-5 P2: Oversized (>1 MiB) SSE error event is sanitized and recorded as stream_error (not success).
    let oversized_err = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "oversized-error-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(oversized_err.contains("\"code\":503"));
    assert!(!oversized_err.contains("xxxxxxxx"));
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "stream_error");
        assert_eq!(last.status_code, Some(503));
        assert_eq!(state.pool.accounts[&acc_id].success, success_before);
    }

    // Round-5 P2: Nested `response.error` SSE envelope is sanitized, preserves provider reset delay, and records rate_limited.
    let resp_err = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "response-error-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(resp_err.contains("\"code\":429"));
    assert!(!resp_err.contains("secret upstream billing detail"));
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "rate_limited");
        assert_eq!(last.status_code, Some(429));
        assert_eq!(state.pool.accounts[&acc_id].success, success_before);
        let cd = state.pool.accounts[&acc_id].scoped_cooldowns.get("gemini").expect("expected provider reset cooldown");
        assert!(cd.until > Utc::now() + TimeDelta::seconds(120), "nested response.error must preserve 180s RetryInfo reset delay");
    }
    // Clear the cooldown set by response-error-sse before subsequent tests.
    proxy.state.write().await.pool.accounts.get_mut(&acc_id).unwrap().scoped_cooldowns.clear();

    // Round-6 P1: Unterminated 429 SSE event at EOF must NOT cool the account and must record 502/stream_error.
    let unterm_429 = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "unterminated-429-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(unterm_429.contains("\"code\":502"));
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "stream_error");
        assert_eq!(last.status_code, Some(502));
        assert!(state.pool.accounts[&acc_id].scoped_cooldowns.is_empty(), "uncommitted 429 SSE must not cool account");
        assert_eq!(state.pool.accounts[&acc_id].success, success_before);
    }

    // Round-7 P2: Multi-line SSE event whose first line is a 429 object but joined payload is invalid JSON
    // must NOT cool/failover and must record 502/stream_error.
    let multi_bad = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "multiline-invalid-429-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(multi_bad.contains("\"code\":502"));
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "stream_error");
        assert_eq!(last.status_code, Some(502));
        assert!(state.pool.accounts[&acc_id].scoped_cooldowns.is_empty(), "invalid joined SSE payload must not cool account");
        assert_eq!(state.pool.accounts[&acc_id].success, success_before);
    }

    // Round-7 P2: Nested response.error with numeric RPC code 8 and no status string preserves 240s RetryInfo reset delay.
    let rpc8 = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "nested-rpc8-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(rpc8.contains("\"code\":429"));
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "rate_limited");
        assert_eq!(last.status_code, Some(429));
        let cd = state.pool.accounts[&acc_id].scoped_cooldowns.get("gemini").expect("expected RPC code 8 cooldown");
        assert!(cd.until > Utc::now() + TimeDelta::seconds(180), "RPC code 8 without status must preserve 240s RetryInfo delay");
    }
    proxy.state.write().await.pool.accounts.get_mut(&acc_id).unwrap().scoped_cooldowns.clear();

    // Round-7 P1: Managed API-key row inserted BEFORE OAuth row under another ID keeps conflict even if API-key row is removed.
    {
        let mut insert_pool = pool::Pool::default();
        insert_pool.insert(
            pool::parse_credentials(
                "managed-key.json",
                &json!({"type": "google", "api_key": true, "access_token": "ya29.rot-dup", "project_id": "proj-rot"}),
                false,
            )
            .unwrap(),
        );
        insert_pool.insert(
            pool::parse_credentials(
                "managed-oauth.json",
                &json!({"type": "google", "access_token": "ya29.rot-dup", "project_id": "proj-rot"}),
                false,
            )
            .unwrap(),
        );
        insert_pool.accounts.remove("managed-key.json");
        let filter = pool::AccountFilter {
            lane: Lane::Google,
            model: "gemini-4-neon-high",
            required_project: None,
            subscriptions_only: true,
            require_account_project: true,
        };
        assert!(insert_pool.pick_for(&filter, (None, None), &[], Utc::now()).is_none());

        // Round-8 P1-1: Reverse order (OAuth with refresh first, API key second) also records OAuth refresh fingerprint.
        let mut rev_pool = pool::Pool::default();
        rev_pool.insert(
            pool::parse_credentials(
                "rev-oauth.json",
                &json!({"type": "google", "access_token": "ya29.rev-dup", "refresh_token": "1//rev-refresh", "project_id": "proj-rev"}),
                false,
            )
            .unwrap(),
        );
        rev_pool.insert(
            pool::parse_credentials(
                "rev-key.json",
                &json!({"type": "google", "api_key": true, "access_token": "ya29.rev-dup", "project_id": "proj-rev"}),
                false,
            )
            .unwrap(),
        );
        rev_pool.accounts.remove("rev-key.json");
        rev_pool.accounts.get_mut("rev-oauth.json").unwrap().access = "ya29.rotated-new".into();
        assert!(rev_pool.pick_for(&filter, (None, None), &[], Utc::now()).is_none());

        // Round-8 P1-2: OpenCode entry with outer string api_key records outer key digest even when inner token differs.
        let mut outer_oc_pool = pool::Pool::default();
        pool::add_opencode(
            &mut outer_oc_pool,
            &json!({"antigravity": {"api_key": "ya29.outer-key", "auth": {"access_token": "ya29.inner-tok", "project_id": "proj-oc"}}}),
            &Default::default(),
        );
        let disk_matching_outer = pool::parse_credentials(
            "disk-outer.json",
            &json!({"type": "google", "access_token": "ya29.outer-key", "project_id": "proj-oc"}),
            false,
        )
        .unwrap();
        assert!(outer_oc_pool.is_api_key_conflicted(&disk_matching_outer[0]));

        // Round-9 P1-1: OpenCode entry with outer object `api_key` wrapper and `keys[]` records nested key digests.
        let mut group_oc_pool = pool::Pool::default();
        pool::add_opencode(
            &mut group_oc_pool,
            &json!({"antigravity": {"api_key": {"keys": ["ya29.group-key"]}, "auth": {"access_token": "ya29.inner-tok", "project_id": "proj-oc"}}}),
            &Default::default(),
        );
        let disk_matching_group = pool::parse_credentials(
            "disk-group.json",
            &json!({"type": "google", "access_token": "ya29.group-key", "project_id": "proj-oc"}),
            false,
        )
        .unwrap();
        assert!(group_oc_pool.is_api_key_conflicted(&disk_matching_group[0]));

        // Round-10 P1-1: Outer OpenCode `keys[]` array marks inner `auth` as API-key material.
        let mut keys_oc_pool = pool::Pool::default();
        pool::add_opencode(
            &mut keys_oc_pool,
            &json!({"antigravity": {"keys": ["ya29.other-key"], "auth": {"access_token": "ya29.inner-oauth-shaped", "project_id": "proj-oc"}}}),
            &Default::default(),
        );
        let keys_acc = keys_oc_pool.accounts.values().next().unwrap();
        assert!(keys_acc.api_key, "outer keys[] group must classify inner auth as api_key");

        // Round-10 P1-2: Merging a rejected OpenCode API-key digest onto a live pool with an existing
        // OAuth account also persists that OAuth account's refresh fingerprint across access rotation.
        let mut prop_pool = pool::Pool::default();
        prop_pool.insert(
            pool::parse_credentials(
                "prop-oauth.json",
                &json!({"type": "google", "access_token": "ya29.prop-old", "refresh_token": "1//prop-refresh", "project_id": "proj-prop"}),
                false,
            )
            .unwrap(),
        );
        let mut rejected_oc = pool::Pool::default();
        pool::add_opencode(
            &mut rejected_oc,
            &json!({"antigravity": {"api_key": true, "auth": {"access_token": "ya29.prop-old", "refresh_token": "1//contradictory"}}}),
            &Default::default(),
        );
        prop_pool.merge_api_key_conflict_fps(&rejected_oc.collect_api_key_conflict_fps());
        prop_pool.accounts.get_mut("prop-oauth.json").unwrap().access = "ya29.prop-rotated".into();
        assert!(prop_pool.pick_for(&filter, (None, None), &[], Utc::now()).is_none());

        // Round-11 P1: Fixed-point conflict propagation covers transitive shared-refresh aliases.
        let mut trans_pool = pool::Pool::default();
        trans_pool.insert(
            pool::parse_credentials(
                "trans-a.json",
                &json!({"type": "google", "access_token": "ya29.trans-a", "refresh_token": "1//trans-shared", "project_id": "proj-t"}),
                false,
            )
            .unwrap(),
        );
        trans_pool.insert(
            pool::parse_credentials(
                "trans-b.json",
                &json!({"type": "google", "access_token": "ya29.trans-b", "refresh_token": "1//trans-shared", "project_id": "proj-t"}),
                false,
            )
            .unwrap(),
        );
        trans_pool.insert(
            pool::parse_credentials(
                "trans-b-copy.json",
                &json!({"type": "google", "access_token": "ya29.trans-b", "project_id": "proj-t"}),
                false,
            )
            .unwrap(),
        );
        trans_pool.insert(
            pool::parse_credentials(
                "trans-api.json",
                &json!({"type": "google", "api_key": true, "access_token": "ya29.trans-a", "project_id": "proj-t"}),
                false,
            )
            .unwrap(),
        );
        assert!(trans_pool.pick_for(&filter, (None, None), &[], Utc::now()).is_none());
    }

    // Round-9 P2: `data: null` (invalid envelope) followed by 429 stops at the first event with 502 and zero cooldown.
    let null_then_429 = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "null-then-429-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(null_then_429.contains("\"code\":502"));
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "stream_error");
        assert_eq!(last.status_code, Some(502));
        assert!(state.pool.accounts[&acc_id].scoped_cooldowns.is_empty());
    }

    // Round-8 P2: Prelude stops on first malformed SSE event without scanning past to a later 429.
    let inv_then_429 = http
        .request("POST", &format!("{GOOGLE_STREAM_GENERATE_CONTENT}?alt=sse"))
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "invalid-then-429-sse"}]}]}
        }))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(inv_then_429.contains("\"code\":502"));
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "stream_error");
        assert_eq!(last.status_code, Some(502));
        assert!(state.pool.accounts[&acc_id].scoped_cooldowns.is_empty());
    }

    // Round-8 P2: Non-streaming generateContent returning standalone nested response.error returns HTTP 429 (not 200) and records error.
    let json_rpc8 = http
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "nested-rpc8-json"}]}]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(json_rpc8.status(), StatusCode::TOO_MANY_REQUESTS);
    {
        let spool = proxy.activity.lock().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "rate_limited");
        assert_eq!(last.status_code, Some(429));
        assert!(
            last.attempts.last().is_some_and(|a| a.error_message.is_some()),
            "classified attempt error must be preserved on normal completion"
        );
    }
    proxy.state.write().await.pool.accounts.get_mut(&acc_id).unwrap().scoped_cooldowns.clear();

    // Round-6 P2: countTokens returning 200 with nested response.error returns mapped 429 and records rate_limited (not success).
    let count_err = http
        .request("POST", GOOGLE_COUNT_TOKENS)
        .json(&json!({"model": "gemini-4-neon-high", "request": {"contents": [{"role": "user", "parts": [{"text": "nested-error"}]}]}}))
        .send()
        .await
        .unwrap();
    assert_eq!(count_err.status(), StatusCode::TOO_MANY_REQUESTS);
    let count_err_text = count_err.text().await.unwrap();
    assert!(!count_err_text.contains("secret count quota detail"));
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "rate_limited");
        assert_eq!(last.status_code, Some(429));
        assert_eq!(state.pool.accounts[&acc_id].success, success_before);
    }
    proxy.state.write().await.pool.accounts.get_mut(&acc_id).unwrap().scoped_cooldowns.clear();

    // Round-2 P2-6: Ordinary upstream 400 is recorded as http_error (not disconnected) and strips upstream Retry-After.
    let err400 = http
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "bad-400"}]}]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(err400.status(), StatusCode::BAD_REQUEST);
    assert!(err400.headers().get("retry-after").is_none(), "upstream retry-after must be stripped");
    {
        let spool = proxy.activity.lock().await;
        let last = spool.back().unwrap();
        assert_eq!(last.outcome, "http_error");
        assert_eq!(last.status_code, Some(400));
    }

    // Round-2 P2-5: Locally synthesized pool 429 without verified witness still preserves local Retry-After.
    {
        let mut state = proxy.state.write().await;
        let id = state.pool.accounts.keys().next().unwrap().clone();
        state
            .pool
            .accounts
            .get_mut(&id)
            .unwrap()
            .scoped_cooldowns
            .insert("gemini".into(), pool::Cooldown::new(Utc::now() + TimeDelta::seconds(45), false, Utc::now()));
    }
    let local_429 = http
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .json(&json!({
            "model": "gemini-4-neon-high",
            "request": {"contents": [{"role": "user", "parts": [{"text": "diag-200"}]}]}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(local_429.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(local_429.headers().get(crate::router::POOL_QUOTA_HEADER).is_none());
    assert!(local_429.headers().get("retry-after").is_some(), "local pool backoff retry-after must be preserved");
}

struct Http<'a>(&'a Server, reqwest::Client);

impl<'a> Http<'a> {
    fn new(server: &'a Server) -> Self {
        Self(server, reqwest::Client::builder().no_proxy().build().unwrap())
    }
    fn request(&self, method: &str, path: &str) -> reqwest::RequestBuilder {
        self.1.request(method.parse().unwrap(), self.0.0.join(path).unwrap())
    }
    async fn management(&self, method: &str, path: &str, body: Option<Value>) -> reqwest::Response {
        let req = self.request(method, path).bearer_auth("management-fixture");
        if let Some(body) = body { req.json(&body) } else { req }.send().await.unwrap()
    }
}

async fn anthropic_mock(headers: HeaderMap) -> axum::response::Response {
    assert_eq!(headers["anthropic-version"], "2023-06-01");
    assert!(headers["anthropic-beta"].to_str().unwrap().contains("oauth-2025-04-20"));
    assert!(!headers.contains_key("x-api-key"));
    match headers["authorization"].to_str().unwrap() {
        "Bearer upstream-fixture-a" => (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "60")], "limited").into_response(),
        "Bearer upstream-fixture-b" => {
            let chunks = [
                "event: message_start\ndata: {\"message\":{\"usage\":{\"input_tokens\":7,\"cache_read_input_tokens\":",
                "3,\"cache_creation_input_tokens\":2}}}\n\nevent: message_delta\ndata: {\"usage\":{\"output_tokens\":4},\"content\":\"upstream-fixture-b\"}\n\n",
            ];
            let body = Body::from_stream(futures_util::stream::iter(
                chunks.map(|text| Ok::<_, std::io::Error>(Bytes::from_static(text.as_bytes()))),
            ));
            (StatusCode::OK, [("content-type", "text/event-stream"), ("anthropic-ratelimit-tokens-remaining", "123")], body).into_response()
        }
        _ => panic!("unexpected routed OAuth token"),
    }
}

#[test]
fn codex_recovery_clears_synthetic_denial_and_google_merge_prefers_active_over_expired() {
    let now = Utc::now();
    let mut codex_missing_primary = HeaderMap::new();
    codex_missing_primary.insert("x-codex-primary-used-percent", "100".parse().unwrap());
    codex_missing_primary.insert("x-codex-secondary-used-percent", "10".parse().unwrap());
    codex_missing_primary.insert("x-codex-secondary-reset-at", (now + TimeDelta::days(6)).timestamp().to_string().parse().unwrap());
    assert_eq!(router::header_cooldown(Lane::Codex, &codex_missing_primary, now), None);

    let mut codex = pool::parse_credentials("codex.json", &json!({"type":"codex","access_token":"tok"}), false).unwrap().pop().unwrap();
    let (_, denied, _) = integrations::providers::opencode::parse_chatgpt_wham_usage(&json!({"rate_limit":{"allowed":false}}), now);
    assert_eq!(denied[0].window_key, "rate_limit_denied");
    merge_probe_windows(&mut codex, denied, false, &BTreeSet::new(), now);
    assert!(!codex.eligible(now, "gpt-5"));
    let (_, recovered, _) = integrations::providers::opencode::parse_chatgpt_wham_usage(
        &json!({"rate_limit":{"allowed":true,"secondary_window":{"used_percent":12,"reset_at":(now + TimeDelta::days(3)).timestamp()}}}),
        now,
    );
    merge_probe_windows(&mut codex, recovered, false, &BTreeSet::new(), now);
    assert!(codex.eligible(now, "gpt-5"));

    let mut expired = integrations::providers::antigravity::parse_antigravity_summary(
        &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0,"resetTime":now - TimeDelta::hours(2)}]}),
        now,
    );
    let active_undated = integrations::providers::antigravity::parse_antigravity_summary(
        &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0}]}),
        now,
    );
    expired.extend(active_undated);
    let merged = integrations::providers::antigravity::merge_antigravity_windows(expired);
    assert_eq!(merged.len(), 1);
    assert!(merged[0].resets_at.is_none());
}

#[tokio::test]
async fn cooldown_failover_stream_usage_and_capture() {
    let mock = serve(Router::new().route("/v1/messages", post(anthropic_mock))).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    assert_eq!(
        http.management("PUT", "/v8/management/observability/captures/lease", Some(json!({"enabled":true,"version":2}))).await.status(),
        200
    );
    let send = || {
        http.request("POST", "/v1/messages")
            .header("x-api-key", "inference-fixture")
            .header("anthropic-version", "2023-06-01")
            .header("x-session-id", "session-1")
            .json(&json!({"model":"claude-fixture","messages":[{"role":"user","content":"management-fixture"}],"stream":true}))
    };
    for _ in 0..2 {
        let response = send().send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["anthropic-ratelimit-tokens-remaining"], "123");
        let text = response.text().await.unwrap();
        assert!(text.contains("event: message_start"));
        assert!(text.contains("event: message_delta"));
        assert!(text.ends_with("\n\n"));
    }
    let state = proxy.state.read().await;
    assert!(state.pool.accounts["a.json"].cooldown_until().is_some_and(|t| t > Utc::now() + TimeDelta::seconds(50)));
    assert_eq!(state.pool.bound(Lane::Claude, "session-1"), Some("b.json"));
    drop(state);
    let spool = proxy.activity.lock().await;
    assert_eq!(spool.len(), 2);
    assert_eq!(spool[0].attempts.iter().map(|a| a.status_code).collect::<Vec<_>>(), [Some(429), Some(200)]);
    assert_eq!(spool[1].attempts.len(), 1);
    let activity = &spool[0];
    let stored = activity.attempts[1].captured_body.as_ref().unwrap().to_string();
    assert!(stored.contains("[REDACTED]"));
    assert!(!stored.contains("fixture"));
    assert_eq!((activity.input_tokens, activity.output_tokens, activity.cache_read_tokens, activity.cache_write_tokens), (12, 4, 3, 2));
    drop(spool);
    let page: Value = http.management("GET", "/v8/management/observability/captures?after=0", None).await.json().await.unwrap();
    assert_eq!(page["version"], 2);
    let records = page["records"].as_array().unwrap();
    assert_eq!(records.iter().map(|r| r["event"].as_str().unwrap()).collect::<Vec<_>>(), ["start", "data", "data", "end"]);
    for (direction, record) in [("request", &records[1]), ("response", &records[2])] {
        assert_eq!(record["chunk"]["direction"], direction);
        let data = String::from_utf8(STANDARD.decode(record["chunk"]["data"].as_str().unwrap()).unwrap()).unwrap();
        assert!(data.contains("[REDACTED]"));
        assert!(!data.contains("fixture"));
        assert_eq!(records[3][format!("{direction}Sha256")], hex::encode(sha2::Sha256::digest(data.as_bytes())));
    }
    assert_eq!(
        http.management("POST", "/v8/management/observability/captures/ack", Some(json!({"epoch":page["epoch"],"sequence":4})))
            .await
            .status(),
        200
    );
    assert_eq!(http.management("DELETE", "/v8/management/observability/captures", None).await.status(), 200);
    let page: Value = http.management("GET", "/v8/management/observability/captures", None).await.json().await.unwrap();
    assert_eq!(page["records"], json!([]));
    proxy.state.write().await.pool.accounts.get_mut("b.json").unwrap().cooldown =
        Some(pool::Cooldown::new(Utc::now() + TimeDelta::seconds(30), false, Utc::now()));
    let limited = send().send().await.unwrap();
    assert_eq!(limited.status(), 429);
    assert_eq!(limited.headers()["anthropic-ratelimit-unified-status"], "rejected");
    assert_eq!(limited.headers()["x-should-retry"], "false");
    assert!(google_witness(limited.headers(), "claude-fixture").is_some());
    assert_eq!(
        limited.json::<Value>().await.unwrap(),
        json!({"type":"error","error":{"type":"usage_limit_reached","message":"all eligible accounts are rate limited"}})
    );
}

#[tokio::test]
async fn usage_windows_validates_model_diagnostics_and_does_not_change_the_pool() {
    use contracts::providers::ApiKeyOrder;
    use integrations::providers::antigravity::parse_antigravity_summary;
    use pool::Cooldown;
    let probes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mock = serve(Router::new().fallback({
        let probes = probes.clone();
        move || async move {
            probes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            StatusCode::NOT_FOUND
        }
    }))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let now = Utc::now();
    let reset = now + TimeDelta::minutes(20);
    let model = "gemini-neon";
    let (accounts, cursors, revision) = {
        let mut state = proxy.state.write().await;
        let pool = &mut state.pool;
        assert!(pool.pick(Lane::Google, (None, None), model, None, &[], now).is_some());
        pool.bind(Lane::Google, "test-session", "google-b.json");
        pool.policy.api_key_order = ApiKeyOrder::SubscriptionsOnly;
        for (name, data) in [
            ("disabled.json", json!({"access_token":"private-token","disabled":true})),
            ("unsupported.json", json!({"access_token":"private-token","models":["different-model"]})),
            ("zero-weight.json", json!({"access_token":"private-token","weight":0})),
            ("key.json", json!({"api_key":"private-token"})),
        ] {
            let mut data = data;
            data["type"] = json!("google");
            pool.insert(pool::parse_credentials(name, &data, false).unwrap());
        }
        let a = pool.accounts.get_mut("google-a.json").unwrap();
        a.scoped_cooldowns.insert("gemini".into(), Cooldown::new(reset, true, now));
        a.windows =
            parse_antigravity_summary(&json!({"buckets":[{"bucketId":"gemini-weekly","remainingFraction":0.0,"resetTime":reset}]}), now);
        pool.accounts.get_mut("google-b.json").unwrap().last_error = Some(route_auth_error(now + TimeDelta::minutes(2)));
        let rows = [
            ("disabled.json", json!(["disabled"])),
            ("google-a.json", json!(["scoped_cooldown", "quota_window"])),
            ("google-b.json", json!(["auth_cooldown"])),
            ("key.json", json!(["subscriptions_only"])),
            ("unsupported.json", json!(["unsupported_model"])),
            ("zero-weight.json", json!(["zero_weight"])),
        ]
        .map(|(id, reasons)| json!({"auth_index":pool.accounts[id].auth_index,"exclusion_reasons":reasons}));
        (rows, pool.cursors.clone(), pool.revision)
    };
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let path = "/v8/management/usage/windows";
    let scoped = format!("{path}?lane=google&model={model}");
    assert_eq!(http.request("GET", &scoped).bearer_auth("inference-fixture").send().await.unwrap().status(), 401);
    assert_eq!(http.request("GET", &format!("{path}?lane=bad")).send().await.unwrap().status(), 401);
    for query in [
        "lane=google",
        "model=gemini-neon",
        "lane=unknown&model=gemini-neon",
        "lane=&model=gemini-neon",
        "lane=google&model=",
        "lane=google&model=%20",
        "lane=google&model=gemini%20neon",
        "lane=google&model=%0A",
        "lane=google&model=%3B",
        "lane=google&model=%C3%A9",
        "lane=google&lane=google&model=gemini-neon",
        "lane=google&model=gemini-neon&unknown=1",
        "unknown=1",
    ] {
        assert_eq!(http.management("GET", &format!("{path}?{query}"), None).await.status(), 400, "{query}");
    }
    let legacy: Value = http.management("GET", path, None).await.json().await.unwrap();
    assert_eq!(legacy.as_object().unwrap().keys().collect::<Vec<_>>(), ["credentials", "hub_sync_configured", "strategy"]);
    assert_eq!(legacy["strategy"], "round-robin");
    assert_eq!(legacy["credentials"].as_array().unwrap().len(), 8);
    assert!(legacy["credentials"].as_array().unwrap().iter().all(|row| row["next_pick"].is_boolean()));

    let response = http.management("GET", &scoped, None).await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let mut response: Value = response.json().await.unwrap();
    let at: DateTime<Utc> =
        serde_json::from_value(response["model_eligibility"].as_object_mut().unwrap().remove("snapshot_at").unwrap()).unwrap();
    assert!(at >= now && at <= Utc::now());
    assert_eq!(
        response,
        json!({"model_eligibility":{"lane":"antigravity","wire_model":model,"supported_accounts":2,"eligible_accounts":0,
            "verified_next_reset_at":reset,"accounts":accounts}})
    );
    let other: Value = http.management("GET", &format!("{path}?lane=antigravity&model=gemini-argon"), None).await.json().await.unwrap();
    assert_eq!(other["model_eligibility"]["eligible_accounts"], 1);
    assert_eq!(other["model_eligibility"]["verified_next_reset_at"], Value::Null);
    assert_eq!(http.management("GET", path, None).await.json::<Value>().await.unwrap(), legacy);

    let state = proxy.state.read().await;
    assert_eq!(state.pool.cursors, cursors);
    assert_eq!(state.pool.revision, revision);
    assert_eq!(state.pool.bound(Lane::Google, "test-session"), Some("google-b.json"));
    assert_eq!(state.pool.accounts["google-a.json"].scoped_cooldowns["gemini"], Cooldown::new(reset, true, now));
    assert_eq!(state.pool.accounts["google-b.json"].last_error.as_ref().unwrap().backoff_until, Some(now + TimeDelta::minutes(2)));
    assert!(state.usage_refreshes.is_empty());
    drop(state);
    let spool = proxy.activity.lock().await;
    assert!(spool.is_empty());
    assert_eq!(probes.load(std::sync::atomic::Ordering::Relaxed), 0);
}

#[tokio::test]
async fn usage_key_is_read_only() {
    let mock = serve(
        Router::new()
            .route("/api/oauth/usage", get(|| async { "usage-fixture management-fixture inference-fixture" }))
            .route("/backend-api/wham/usage", get(|| async { "codex usage" }))
            .route("/backend-api/wham/rate-limit-reset-credits", get(|| async { "codex credits" }))
            .route("/backend-api/wham/rate-limit-reset-credits/consume", post(|| async { "consumed" }))
            .route("/v1internal:retrieveUserQuotaSummary", post(|| async { "google quota" }))
            .route("/v1internal:fetchAvailableModels", post(|| async { "google models" }))
            .route("/zen/go/v1/usage", get(|| async { "go usage" })),
    )
    .await;
    let dir = Scratch::new();
    for (file, lane) in [("codex.json", "codex"), ("google.json", "antigravity"), ("go.json", "opencode-go")] {
        config::write_private(
            &dir.join("auth").join(file),
            &serde_json::to_vec(&json!({"type":lane,"access_token":"upstream-fixture","models":["test-model"]})).unwrap(),
            true,
        )
        .unwrap();
    }
    let proxy = fixture(&dir, &mock);
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let usage = |method, path| http.request(method, path).bearer_auth("usage-fixture");
    for (method, path, status) in [
        ("GET", "/v0/management/auth-files", 200),
        ("GET", "/v0/management/auth-files/models?name=a.json", 200),
        ("DELETE", "/v0/management/auth-files", 403),
        ("PATCH", "/v0/management/auth-files/status", 403),
        ("PATCH", "/v0/management/auth-files/fields", 403),
        ("POST", "/v0/management/reset-quota", 403),
        ("GET", "/v0/management/routing/strategy", 403),
        ("PUT", "/v0/management/routing/strategy", 403),
        ("GET", "/v0/management/logs", 403),
        ("GET", "/v0/management/debug", 403),
        ("HEAD", "/v0/management/auth-files", 403),
        ("GET", "/v0/management/unknown", 403),
        ("GET", "/v8/management/config", 401),
        ("POST", "/v8/management/server/shutdown", 401),
        ("GET", "/v1/models", 401),
        ("POST", "/v1internal:generateContent", 401),
    ] {
        assert_eq!(usage(method, path).send().await.unwrap().status(), status, "{method} {path}");
    }
    let accounts = proxy.state.read().await.pool.accounts.clone();
    let call = "/v0/management/api-call";
    for (account, method, url, expected) in [
        ("codex.json", "GET", "https://chatgpt.com/backend-api/wham/usage", "codex usage"),
        ("codex.json", "GET", "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits", "codex credits"),
        ("a.json", "GET", "https://api.anthropic.com/api/oauth/usage", "[REDACTED] [REDACTED] [REDACTED]"),
        ("google.json", "POST", "https://cloudcode-pa.googleapis.com/v1internal:retrieveUserQuotaSummary", "google quota"),
        ("google.json", "POST", "https://daily-cloudcode-pa.googleapis.com/v1internal:fetchAvailableModels", "google models"),
        ("go.json", "GET", "https://opencode.ai/zen/go/v1/usage", "go usage"),
    ] {
        let payload = json!({"authIndex":accounts[account].auth_index,"method":method,"url":url});
        let response = usage("POST", call).json(&payload).send().await.unwrap();
        assert_eq!(response.status(), 200, "{method} {url}");
        let reply: Value = response.json().await.unwrap();
        assert_eq!(reply, json!({"status_code":200,"body":expected}));
    }
    for (auth_index, method, url) in [
        (&accounts["codex.json"].auth_index[..], "POST", "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits/consume"),
        ("unknown", "POST", "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits/consume"),
        (&accounts["codex.json"].auth_index, "GET", "https://api.anthropic.com/api/oauth/usage"),
        (&accounts["codex.json"].auth_index, "GET", "https://chatgpt.com/backend-api/wham/usage?unexpected=1"),
        (&accounts["google.json"].auth_index, "POST", "https://cloudcode-pa.googleapis.com/v1internal:retrieveUserQuota"),
    ] {
        let payload = json!({"authIndex": auth_index,"method":method,"url":url});
        let response = usage("POST", call).json(&payload).send().await.unwrap();
        assert_eq!(response.status(), 403, "{method} {url}");
        assert!(response.text().await.unwrap().contains("usage key is read-only"));
    }
}

#[tokio::test]
async fn management_wire_contracts_reject_cross_origin_and_manage_pool() {
    let mock = serve(Router::new().route(
        "/api/oauth/usage",
        get(|headers: HeaderMap| async move {
            assert_eq!(headers["authorization"], "Bearer upstream-fixture-a");
            assert_eq!(headers["anthropic-beta"], "oauth-2025-04-20");
            axum::Json(json!({"five_hour":{"utilization":42,"resets_at":"2026-11-22T04:00:00Z"}}))
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let path = "/v0/management/auth-files";
    assert_eq!(http.request("GET", path).bearer_auth("inference-fixture").send().await.unwrap().status(), 401);
    let body = http.management("GET", path, None).await.text().await.unwrap();
    assert!(!body.contains("upstream-fixture"));
    let inventory: Value = serde_json::from_str(&body).unwrap();
    let row = &inventory["files"][0];
    let index = row["auth_index"].as_str().unwrap();
    assert_eq!(row["provider"], "claude");
    assert_eq!(row["email"], "test@example.test");
    let request = |url: &str| {
        json!({
            "auth_index":index,"method":"GET","url":url,
            "header":{"Authorization":"Bearer $TOKEN$","anthropic-beta":"oauth-2025-04-20"}
        })
    };
    let call = "/v0/management/api-call";
    let reply: Value =
        http.management("POST", call, Some(request(mock.0.join("api/oauth/usage").unwrap().as_str()))).await.json().await.unwrap();
    assert_eq!(reply["status_code"], 200);
    assert!(reply["body"].as_str().unwrap().contains("utilization"));
    for url in [
        "http://169.254.169.254/latest/meta-data",
        "https://api.anthropic.com@example.test/api/oauth/usage",
        "https://chatgpt.com/backend-api/wham/usage",
        "https://api.anthropic.com/redirect",
    ] {
        assert_eq!(http.management("POST", call, Some(request(url))).await.status(), 403);
    }
    let refresh: Value =
        http.management("POST", "/v8/management/usage/refresh", Some(json!({"auth_index":index}))).await.json().await.unwrap();
    assert_eq!(refresh["errors"], json!({}));
    assert_eq!(refresh["credentials"][0]["windows"][0]["duration_seconds"], 18000);
    assert_eq!(refresh["credentials"][0]["windows"][0]["used_percent"], 42.0);
    proxy.state.write().await.pool.accounts.get_mut("a.json").unwrap().cooldown =
        Some(pool::Cooldown::new(Utc::now() + TimeDelta::seconds(120), true, Utc::now()));
    let reset: Value =
        http.management("POST", "/v0/management/reset-quota", Some(json!({"auth_index": index}))).await.json().await.unwrap();
    assert_eq!(reset["windows_reset"], 1);
    assert!(proxy.state.read().await.pool.accounts["a.json"].cooldown.is_none());
    let strategy = "/v8/management/config/routing/strategy";
    let reply = http.management("GET", strategy, None).await;
    for name in ["x-cpa-version", "x-cpa-commit", "x-cpa-build-date"] {
        assert!(reply.headers().contains_key(name));
    }
    assert_eq!(reply.json::<Value>().await.unwrap(), "tier-ascending");
    let policy_path = "/v8/management/routing/policy";
    let policy: Value = http.management("GET", policy_path, None).await.json().await.unwrap();
    assert_eq!(policy["strategy"], "tier_ascending");
    assert_eq!(http.management("PUT", strategy, Some(json!("weighted-round-robin"))).await.status(), 200);
    let policy: Value = http.management("GET", policy_path, None).await.json().await.unwrap();
    assert_eq!(policy["strategy"], "weighted_round_robin");
    for (wire, policy_name) in [("tier-ascending", "tier_ascending"), ("capacity-balanced", "capacity_balanced")] {
        let config = http.management("GET", "/v8/management/config", None).await;
        assert_eq!(config.status(), StatusCode::OK);
        let reply = http
            .request("PATCH", "/v8/management/config/routing")
            .bearer_auth("management-fixture")
            .header(header::IF_MATCH, config.headers()[header::ETAG].clone())
            .json(&json!({"strategy":wire}))
            .send()
            .await
            .unwrap();
        assert_eq!(reply.status(), StatusCode::OK, "{wire}");
        let policy: Value = http.management("GET", policy_path, None).await.json().await.unwrap();
        assert_eq!(policy["strategy"], policy_name);
    }
    for (path, full_policy) in
        [("/v0/management/routing/strategy", false), ("/v8/management/config/routing/strategy", false), (policy_path, true)]
    {
        for (alias, expected, canonical, policy_name) in [
            ("tier-ascending", TierAscending, "tier-ascending", "tier_ascending"),
            ("tier_ascending", TierAscending, "tier-ascending", "tier_ascending"),
            ("capacity-balanced", CapacityBalanced, "capacity-balanced", "capacity_balanced"),
            ("capacity_balanced", CapacityBalanced, "capacity-balanced", "capacity_balanced"),
        ] {
            let body = if full_policy { json!({"strategy": alias}) } else { json!(alias) };
            assert_eq!(http.management("PUT", path, Some(body)).await.status(), 200, "{path}: {alias}");
            assert_eq!(proxy.state.read().await.pool.policy.strategy, expected);
            let returned: Value = http.management("GET", strategy, None).await.json().await.unwrap();
            assert_eq!(returned, canonical);
            let policy: Value = http.management("GET", policy_path, None).await.json().await.unwrap();
            assert_eq!(policy["strategy"], policy_name);
        }
    }
    let preference_path = "/v8/management/routing/preferred-auth";
    let preference: Value = http
        .management("PUT", preference_path, Some(json!({"auth_index":index,"provider":"claude"})))
        .await
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(preference, json!({"preferred":{"claude":index},"preferred_ids":{"claude":"a.json"}}));
    assert_eq!(http.management("GET", preference_path, None).await.json::<Value>().await.unwrap(), preference);
    let models: Value = http.management("GET", "/v8/management/credentials/models?name=a.json", None).await.json().await.unwrap();
    assert_eq!(models["models"], json!([{"id":"claude-fixture"}]));
    let credentials = "/v8/management/credentials";
    let upload = "/v8/management/credentials?name=codex.json";
    assert_eq!(
        http.management("POST", upload, Some(json!({"type":"codex","access_token":"access-fixture","account_id":"account-123"})))
            .await
            .status(),
        200
    );
    assert_eq!(
        http.management("PATCH", &format!("{credentials}/status"), Some(json!({"name":"codex.json","disabled":true}))).await.status(),
        200
    );
    assert_eq!(
        http.management(
            "PATCH",
            &format!("{credentials}/fields"),
            Some(json!({"name":"codex.json","weight":3,"priority":5,"note":"team"}))
        )
        .await
        .status(),
        200
    );
    let inventory: Value = http.management("GET", credentials, None).await.json().await.unwrap();
    let codex = &inventory["files"][2];
    assert_eq!(codex["id_token"]["chatgpt_account_id"], "account-123");
    assert_eq!(codex["disabled"], true);
    assert_eq!(codex["weight"], 3);
    assert_eq!(codex["priority"], 5);
    assert_eq!(codex["note"], "team");
    assert_eq!(http.management("DELETE", upload, None).await.status(), 200);
    let logs: Value = http.management("GET", "/v8/management/observability/logs", None).await.json().await.unwrap();
    assert!(logs["lines"].is_array());
    assert_eq!(http.management("POST", "/v8/management/server/shutdown", None).await.status(), 202);
    proxy.shutdown_requested().await;
}

#[tokio::test]
async fn google_placeholder_refreshes_and_caches_oauth() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let refreshes = Arc::new(AtomicUsize::new(0));
    let tokens = refreshes.clone();
    let mock = serve(
        Router::new()
            .route(
                "/test/google-token",
                post(move |body: String| {
                    let hits = tokens.clone();
                    async move {
                        assert!(body.contains("grant_type=refresh_token"));
                        assert!(body.contains("refresh_token=google-refresh-fixture"));
                        hits.fetch_add(1, Ordering::Relaxed);
                        axum::Json(json!({"access_token":"google-access-fixture","expires_in":3600}))
                    }
                }),
            )
            .route(
                "/v1internal:fetchAvailableModels",
                post(|headers: HeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer google-access-fixture");
                    axum::Json(json!({"models":{"gemini-test":{"displayName":"Gemini fixture"}}}))
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let credentials = pool::parse_credentials(
        "google.json",
        &json!({
            "type":"antigravity","refresh_token":"google-refresh-fixture","client_id":"fixture-client",
            "client_secret":"fixture-secret","project_id":"fixture-project"
        }),
        true,
    )
    .unwrap();
    let index = credentials[0].auth_index.clone();
    proxy.state.write().await.pool.insert(credentials);
    let server = serve(proxy.app()).await;
    let http = Http::new(&server);
    let inventory = http.management("GET", "/v0/management/auth-files", None).await.text().await.unwrap();
    assert!(!inventory.contains("fixture-secret"));
    let inventory: Value = serde_json::from_str(&inventory).unwrap();
    let google = inventory["files"].as_array().unwrap().iter().find(|row| row["auth_index"] == index).unwrap();
    assert_eq!(google["project_id"], "fixture-project");
    let path = "/v1internal:fetchAvailableModels";
    let reply: Value = http
        .management(
            "POST",
            "/v0/management/api-call",
            Some(json!({
                "auth_index":index,"url":mock.0.join(path).unwrap().as_str(),"method":"POST",
                "header":{"Authorization":"Bearer $TOKEN$"}
            })),
        )
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(reply["status_code"], 200);
    let response = http.request("POST", path).bearer_auth("inference-fixture").send().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(refreshes.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn reset_credit_claims_exact_grant_and_never_substitutes_unknown_scope() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let redeemed = Arc::new(AtomicBool::new(false));
    let reads = redeemed.clone();
    let writes = redeemed.clone();
    let mock = serve(
        Router::new()
            .route(
                "/api/oauth/usage",
                get(move |headers: HeaderMap, uri: axum::http::Uri| {
                    let reads = reads.clone();
                    async move {
                        assert_eq!(uri.query(), Some("cedar_ember=1"));
                        assert_eq!(headers["authorization"], "Bearer reset-fixture");
                        let spent = reads.load(Ordering::Relaxed);
                        axum::Json(json!({
                            "five_hour":{"utilization":if spent {0} else {100},"resets_at":Utc::now() + TimeDelta::hours(1)},
                            "cedar_ember":{"eligible":true,"next_grant_id":"general","grants":[
                                {"id":"general","resets_left":if spent {0} else {1},"usable_now":true,
                                 "clears":["five_hour","seven_day","seven_day_overage_included"],"gives_back_weekly":false},
                                {"id":"other","resets_left":1,"usable_now":true,"clears":["unknown"],"gives_back_weekly":true}
                            ]}
                        }))
                    }
                }),
            )
            .route(
                "/api/organizations/00000000-0000-0000-0000-000000000001/reset_rate_limits",
                post(move |axum::Json(raw): axum::Json<Value>| {
                    let writes = writes.clone();
                    async move {
                        assert_eq!(raw["program"], "cedar_ember");
                        assert_eq!(raw["grant_id"], "general");
                        assert!(Uuid::parse_str(raw["request_id"].as_str().unwrap()).is_ok());
                        assert!(!writes.swap(true, Ordering::Relaxed));
                        axum::Json(json!({"result":"reset"}))
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let credentials = pool::parse_credentials(
        "reset.json",
        &json!({
            "type":"claude","access_token":"reset-fixture", "organization_uuid":"00000000-0000-0000-0000-000000000001"
        }),
        true,
    )
    .unwrap();
    let index = credentials[0].auth_index.clone();
    proxy.state.write().await.pool.insert(credentials);
    let server = serve(proxy.app()).await;
    let http = Http::new(&server);
    for (grant, expected) in [("missing", "no_credit"), ("other", "no_credit"), ("general", "reset")] {
        let reply: Value = http
            .management(
                "POST",
                "/v8/management/usage/reset-credit",
                Some(json!({
                    "auth_index":index,"grant_id":grant
                })),
            )
            .await
            .json()
            .await
            .unwrap();
        assert_eq!(reply["code"], expected);
        assert_eq!(redeemed.load(Ordering::Relaxed), expected == "reset");
    }
}

#[tokio::test]
async fn native_codex_data_plane_injects_pooled_identity_and_rejects_unsigned_login() {
    let responses = |headers: HeaderMap| async move {
        assert_eq!(headers["authorization"], "Bearer codex-fixture");
        assert_eq!(headers["chatgpt-account-id"], "pooled-account");
        axum::Json(json!({"usage":{"input_tokens":8,"output_tokens":2}}))
    };
    let mock = serve(Router::new().route("/backend-api/codex/responses", post(responses)).route("/v1/responses", post(responses))).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    proxy.state.write().await.pool.insert(
        pool::parse_credentials(
            "codex.json",
            &json!({
                "type":"codex","access_token":"codex-fixture","account_id":"pooled-account"
            }),
            true,
        )
        .unwrap(),
    );
    let server = serve(proxy.app()).await;
    let http = Http::new(&server);
    for path in ["/backend-api/codex/responses", "/v1/responses"] {
        assert_eq!(http.request("POST", path).bearer_auth("codex-fixture").send().await.unwrap().status(), 401);
        let response = http
            .request("POST", path)
            .bearer_auth("inference-fixture")
            .header("Chatgpt-Account-Id", "client-spoof")
            .json(&json!({"model":"gpt-fixture"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
    }
}

#[tokio::test]
async fn hub_sync_pushes_observations_and_receipts_while_activity_spool_is_unavailable() {
    use axum::{Json, extract::Path};
    use contracts::providers::{
        AccountCommand, ActivityIngestBatch, ClaimOperationsIn, ObservationBatch, OperationReceiptIn, OperationStatus, ProviderCommand,
        ProviderOperation,
    };
    let (sent, mut receipts) = tokio::sync::mpsc::unbounded_channel();
    let families = Arc::new(Mutex::new(Vec::new()));
    let observed = families.clone();
    let now = Utc::now();
    let op = ProviderOperation {
        id: Uuid::new_v4(),
        provider_id: "claude".into(),
        actor: "test".into(),
        idempotency_key: "test".into(),
        command_kind: "account.set_priority".into(),
        command: ProviderCommand::Account(AccountCommand::SetPriority { account_id: "claude:a.json".into(), priority: 6 }),
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: None,
        expected_revision: None,
        status: OperationStatus::Dispatched,
        receipt: None,
        error: None,
        created_at: now,
        updated_at: now,
    };
    let claiming = op.clone();
    let mock = serve(Router::new()
        .route("/v1/messages", post(|_: HeaderMap| async { Json(json!({"usage":{"input_tokens":1,"output_tokens":2}})) }))
        .route("/v1/providers/{family}/observations", post(move |Path(family): Path<String>, headers: HeaderMap, Json(batch): Json<ObservationBatch>| {
            let observed = observed.clone();
            async move {
                assert_eq!(headers["authorization"], "Bearer hub-fixture");
                assert_eq!(family, batch.provider_id);
                if family == "claude" { assert_eq!(batch.accounts.len(), 2); }
                observed.lock().await.push(family.clone());
                Json(json!({"provider_id":family,"accounts_upserted":batch.accounts.len(),"samples_inserted":0,"grants_upserted":0,"recorded_at":Utc::now()}))
            }
        }))
        .route("/v1/activity/ingest", post(|Json(batch): Json<ActivityIngestBatch>| async move {
            assert_eq!(batch.exchanges.len(), 1);
            assert_eq!(batch.exchanges[0].output_tokens, 2);
            Json(json!({"accepted":1,"deduplicated":0,"recorded_at":Utc::now()}))
        }))
        .route("/v1/providers/operations/claim", post(move |Json(body): Json<ClaimOperationsIn>| {
            let mut operation = claiming.clone();
            async move {
                assert_eq!(body.provider_ids, ["claude", "antigravity", "openai", "opencode-go"]);
                operation.target_router_id = body.router_id;
                Json(vec![operation])
            }
        }))
        .route("/v1/providers/operations/{id}/receipt", post(move |Path(id): Path<Uuid>, Json(body): Json<OperationReceiptIn>| {
            let sent = sent.clone();
            let mut operation = op.clone();
            async move {
                assert_eq!(id, operation.id);
                sent.send(body.status).unwrap();
                operation.status = body.status;
                Json(operation)
            }
        }))).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let spool_lock = proxy.config.state_dir.join("activity-spool.lock");
    std::fs::create_dir_all(&spool_lock).unwrap();
    let sync = hub_sync::start(proxy.clone(), mock.0.to_string(), "hub-fixture".into()).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let response = http
        .request("POST", "/v1/messages")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"claude-fixture"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let _ = response.bytes().await.unwrap();
    assert_eq!(tokio::time::timeout(Duration::from_secs(5), receipts.recv()).await.unwrap(), Some(OperationStatus::Succeeded));
    let mut families = families.lock().await.clone();
    families.sort_unstable();
    assert_eq!(families, ["antigravity", "claude", "openai", "opencode-go"]);
    assert_eq!(proxy.activity.lock().await.rows().len(), 1, "failed spool bind must not discard queued activity");
    std::fs::remove_dir(&spool_lock).unwrap();
    proxy.hub_sync_notify.notify_one();
    assert_eq!(tokio::time::timeout(Duration::from_secs(5), receipts.recv()).await.unwrap(), Some(OperationStatus::Succeeded));
    assert_eq!(fs::metadata(proxy.config.state_dir.join("activity-spool.jsonl")).unwrap().len(), 0);
    sync.abort();
    let _ = sync.await;
    assert!(proxy.activity.lock().await.is_empty());
    let state = proxy.state.read().await;
    assert_eq!(state.pool.accounts["a.json"].priority, 6);
}

#[tokio::test]
async fn activity_spool_persists_first_request_while_initial_hub_observation_hangs() {
    let started = Arc::new(tokio::sync::Notify::new());
    let observing = started.clone();
    let mock = serve(
        Router::new().route("/v1/messages", post(|| async { axum::Json(json!({"usage":{"input_tokens":1,"output_tokens":2}})) })).route(
            "/v1/providers/{family}/observations",
            post(move || async move {
                observing.notify_one();
                std::future::pending::<StatusCode>().await
            }),
        ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let sync = hub_sync::start(proxy.clone(), mock.0.to_string(), "hub-fixture".into()).await;
    let server = serve(proxy.clone().app()).await;
    tokio::time::timeout(Duration::from_secs(2), started.notified()).await.unwrap();
    Http::new(&server)
        .request("POST", "/v1/messages")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"claude-fixture"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let disk = fs::read(proxy.config.state_dir.join("activity-spool.jsonl")).unwrap();
    let row: contracts::providers::ActivityExchangeIn = serde_json::from_slice(&disk).unwrap();
    assert_eq!(row.output_tokens, 2);
    sync.abort();
    let _ = sync.await;
}

fn spool_exchange(id: &str) -> contracts::providers::ActivityExchangeIn {
    serde_json::from_value(json!({
        "source_exchange_id": id, "source": "proxy", "client": "spool-test", "provider_id": "claude",
        "requested_model": "claude-fixture", "effective_model": "claude-fixture", "outcome": "ok",
        "occurred_at": Utc::now()
    }))
    .unwrap()
}

const TEST_SPOOL_IDENTITY: spool::Identity<'static> =
    spool::Identity { hub_url: "http://hub.test", source_host: "test-host", source_user: "test-user" };

#[test]
fn activity_spool_rejects_overflow_and_recovers_torn_tail() {
    use std::io::Write;

    let dir = Scratch::new();
    let path = dir.join("activity-spool.jsonl");
    let first = spool_exchange("first");
    let first_bytes = serde_json::to_vec(&first).unwrap().len() as u64 + 1;
    let mut spool = spool::Spool::open(&dir.0, &TEST_SPOOL_IDENTITY, 1, first_bytes * 2).unwrap();
    spool.push(first.clone());
    spool.push(spool_exchange("entry-overflow"));
    assert_eq!(spool.len(), 1);
    assert_eq!(fs::metadata(&path).unwrap().len(), first_bytes);
    drop(spool);

    fs::OpenOptions::new().append(true).open(&path).unwrap().write_all(b"{\"incomplete\":").unwrap();
    let mut spool = spool::Spool::open(&dir.0, &TEST_SPOOL_IDENTITY, 4, first_bytes * 2).unwrap();
    let mut oversized = spool_exchange("byte-overflow");
    oversized.searchable_text = Some("x".repeat(first_bytes as usize));
    spool.push(oversized);
    assert_eq!(spool[0], first);
    assert_eq!(spool.len(), 1);
    assert_eq!(fs::metadata(&path).unwrap().len(), first_bytes);
    spool.acknowledge(&BTreeMap::from([("claude".into(), BTreeSet::from(["first".into()]))])).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().len(), 0);
    spool.push(spool_exchange("refilled"));
    assert_eq!(spool[0].source_exchange_id, "refilled");
}

#[test]
fn activity_spool_quarantines_missing_or_changed_identity() {
    let dir = Scratch::new();
    let path = dir.join("activity-spool.jsonl");
    let mut row = spool_exchange("legacy");
    row.searchable_text = Some("private-search-marker".into());
    row.attempts.push(
        serde_json::from_value(json!({
            "source_attempt_id": "legacy-attempt", "attempt_index": 0, "provider_id": "claude",
            "requested_model": "claude-fixture", "effective_model": "claude-fixture", "outcome": "ok",
            "started_at": row.occurred_at, "captured_body": {"request": "private-body-marker"}
        }))
        .unwrap(),
    );
    let mut legacy = serde_json::to_vec(&row).unwrap();
    legacy.push(b'\n');
    fs::write(&path, &legacy).unwrap();
    row.searchable_text = None;
    row.attempts[0].captured_body = None;
    let mut legacy = serde_json::to_vec(&row).unwrap();
    legacy.push(b'\n');
    let changed = [
        spool::Identity { hub_url: "http://other-hub.test", ..TEST_SPOOL_IDENTITY },
        spool::Identity { hub_url: "http://other-hub.test", source_host: "other-host", ..TEST_SPOOL_IDENTITY },
        spool::Identity { hub_url: "http://other-hub.test", source_host: "other-host", source_user: "other-user" },
    ];
    let mut expected = vec![legacy];
    for (i, identity) in std::iter::once(&TEST_SPOOL_IDENTITY).chain(&changed).enumerate() {
        let mut current = spool::Spool::open(&dir.0, identity, 8, 65536).unwrap();
        assert!(current.is_empty(), "previous identity's rows must not be replayed");
        current.push(spool_exchange(&format!("identity-{i}")));
        expected.push(fs::read(&path).unwrap());
    }
    let quarantined = fs::read_dir(&dir.0)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "quarantined"))
        .map(|path| fs::read(path).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(quarantined.len(), expected.len() - 1);
    assert!(expected[..expected.len() - 1].iter().all(|contents| quarantined.contains(contents)));
    let current = spool::Spool::open(&dir.0, &changed[2], 8, 65536).unwrap();
    assert_eq!(current[0].source_exchange_id, "identity-3");
}

#[test]
fn activity_spool_strips_expired_bodies_on_append_and_compacts_aged_backlog() {
    let dir = Scratch::new();
    let path = dir.join("activity-spool.jsonl");
    let now = Utc::now();
    let capture = |id, time, marker| {
        let mut row = spool_exchange(id);
        row.occurred_at = time;
        row.searchable_text = Some(format!("text-{marker}"));
        row.attempts.push(
            serde_json::from_value(json!({
                "source_attempt_id": id, "attempt_index": 0, "provider_id": "claude",
                "requested_model": "claude-fixture", "effective_model": "claude-fixture", "outcome": "ok",
                "started_at": time, "finished_at": time, "captured_body": {"request": marker}
            }))
            .unwrap(),
        );
        row
    };
    let retention = TimeDelta::days(i64::from(contracts::providers::CapturePolicy::default().body_retention_days));
    let mut spool = spool::Spool::open(&dir.0, &TEST_SPOOL_IDENTITY, 8, 65536).unwrap();
    spool.push(capture("late", now - retention - TimeDelta::days(1), "expired-secret"));
    assert!(!fs::read_to_string(&path).unwrap().contains("expired-secret"));
    spool.push(capture("current", now, "current-secret"));
    assert!(fs::read_to_string(&path).unwrap().contains("current-secret"));
    spool.purge_expired(now + retention).unwrap();
    assert!(!fs::read_to_string(&path).unwrap().contains("current-secret"));
    assert!(spool.iter().all(|row| row.searchable_text.is_none() && row.attempts[0].captured_body.is_none()));
    assert_eq!(spool.iter().map(|row| row.source_exchange_id.as_str()).collect::<Vec<_>>(), ["late", "current"]);
}

#[tokio::test]
async fn activity_spool_discards_denied_provider_and_delivers_authorized_rows_behind_it() {
    use axum::Json;
    use contracts::{client::HubClient, providers::ActivityIngestBatch};

    let (delivered, mut received) = tokio::sync::mpsc::channel(1);
    let mock = serve(Router::new().route(
        "/v1/activity/ingest",
        post(move |Json(batch): Json<ActivityIngestBatch>| {
            let delivered = delivered.clone();
            async move {
                if batch.exchanges.iter().any(|row| row.provider_id == "claude") {
                    return StatusCode::FORBIDDEN.into_response();
                }
                assert_eq!(batch.exchanges.len(), 1);
                assert_eq!(batch.exchanges[0].provider_id, "openai");
                delivered.try_send(batch.exchanges[0].source_exchange_id.clone()).unwrap();
                Json(json!({"accepted": 1, "deduplicated": 0, "recorded_at": Utc::now()})).into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    {
        let mut spool = proxy.activity.lock().await;
        let identity = spool::Identity {
            hub_url: mock.0.as_str().trim_end_matches('/'),
            source_host: &proxy.source_host,
            source_user: &proxy.source_user,
        };
        spool.bind(&dir.join("state"), &identity).unwrap();
        for i in 0..64 {
            spool.push(spool_exchange(&format!("denied-{i}")));
        }
        let mut authorized = spool_exchange("allowed");
        authorized.provider_id = "openai".into();
        spool.push(authorized);
    }
    hub_sync::deliver_activity(&proxy, &HubClient::new(mock.0.to_string(), "hub-fixture")).await;
    assert_eq!(received.try_recv().unwrap(), "allowed");
    assert!(proxy.activity.lock().await.is_empty());
    assert_eq!(fs::metadata(dir.join("state/activity-spool.jsonl")).unwrap().len(), 0);
}

#[tokio::test]
async fn activity_spool_replays_legacy_rows_under_split_provider_grants() {
    use axum::Json;
    use contracts::{client::HubClient, providers::ActivityIngestBatch};

    let (delivered, mut received) = tokio::sync::mpsc::unbounded_channel();
    let mock = serve(Router::new().route(
        "/v1/activity/ingest",
        post(move |Json(batch): Json<ActivityIngestBatch>| {
            let delivered = delivered.clone();
            async move {
                if batch.exchanges.iter().any(|row| !matches!(row.provider_id.as_str(), "openai" | "opencode-go")) {
                    return StatusCode::FORBIDDEN.into_response();
                }
                let accepted = batch.exchanges.len();
                delivered.send(batch.exchanges).unwrap();
                Json(json!({"accepted": accepted, "deduplicated": 0, "recorded_at": Utc::now()})).into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let identity = spool::Identity {
        hub_url: mock.0.as_str().trim_end_matches('/'),
        source_host: &proxy.source_host,
        source_user: &proxy.source_user,
    };
    let cases = [
        ("codex", "codex", "codex.json", "opencode", "openai"),
        ("go-by-account", "unknown", "local-opencode-go-1", "opencode", "opencode-go"),
        ("go-by-client", "opencode-go", "go.json", "opencode", "opencode-go"),
        ("go-by-old-client", "opencode", "custom.json", "opencode", "opencode-go"),
        ("current", "codex", "current.json", "openai", "openai"),
    ];
    {
        let mut spool = spool::Spool::open(&dir.join("state"), &identity, 4096, 16 * 1024 * 1024).unwrap();
        for (id, client, account, provider, _) in cases {
            let mut row = spool_exchange(id);
            row.client = client.into();
            row.provider_id = provider.into();
            row.account_id = Some(format!("{provider}:host:user:{account}"));
            row.attempts.push(serde_json::from_value(json!({
                "source_attempt_id": format!("{id}:0"), "attempt_index": 0,
                "provider_id": provider, "account_id": row.account_id, "moved_from_account_id": format!("{provider}:host:user:previous.json"),
                "requested_model": "fixture", "effective_model": "fixture", "outcome": "ok", "started_at": row.occurred_at
            })).unwrap());
            spool.push(row);
        }
    }
    proxy.activity.lock().await.bind(&dir.join("state"), &identity).unwrap();
    hub_sync::deliver_activity(&proxy, &HubClient::new(mock.0.to_string(), "hub-fixture")).await;
    let mut rows = BTreeMap::new();
    while let Ok(batch) = received.try_recv() {
        assert!(batch.iter().all(|row| row.provider_id == batch[0].provider_id));
        rows.extend(batch.into_iter().map(|row| (row.source_exchange_id.clone(), row)));
    }
    for (id, _, account, _, expected) in cases {
        let row = rows.remove(id).unwrap_or_else(|| panic!("{id} was not delivered"));
        let expected_account = format!("{expected}:host:user:{account}");
        assert_eq!(row.provider_id, expected);
        assert_eq!(row.account_id.as_deref(), Some(expected_account.as_str()));
        assert_eq!(row.attempts[0].provider_id, expected);
        assert_eq!(row.attempts[0].account_id, row.account_id);
        assert_eq!(row.attempts[0].moved_from_account_id, Some(format!("{expected}:host:user:previous.json")));
    }
    assert!(proxy.activity.lock().await.is_empty());
    assert_eq!(fs::metadata(dir.join("state/activity-spool.jsonl")).unwrap().len(), 0);
}

#[tokio::test]
async fn activity_spool_replays_lost_ack_after_restart_and_compacts_submitted_ids() {
    use axum::Json;
    use contracts::providers::ActivityIngestBatch;

    let seen = Arc::new(Mutex::new(BTreeSet::new()));
    let ingested = seen.clone();
    let (batches, mut received) = tokio::sync::mpsc::channel(2);
    let mock = serve(
        Router::new()
            .route("/v1/providers/{family}/observations", post(|| async { StatusCode::SERVICE_UNAVAILABLE }))
            .route("/v1/providers/operations/claim", post(|| async { Json(json!([])) }))
            .route(
                "/v1/activity/ingest",
                post(move |Json(batch): Json<ActivityIngestBatch>| {
                    let ingested = ingested.clone();
                    let batches = batches.clone();
                    async move {
                        let ids = batch.exchanges.into_iter().map(|ex| ex.source_exchange_id).collect::<Vec<_>>();
                        let mut ingested = ingested.lock().await;
                        let accepted = ids.iter().filter(|id| ingested.insert((*id).clone())).count();
                        batches.send(ids.len()).await.unwrap();
                        if ingested.len() == 64 && accepted > 0 {
                            // The Hub committed the first batch, but the client did not receive its ACK.
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        Json(json!({"accepted": accepted, "deduplicated": ids.len() - accepted, "recorded_at": Utc::now()})).into_response()
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    {
        let mut spool = proxy.activity.lock().await;
        for i in 0..65 {
            spool.push(spool_exchange(&format!("exchange-{i}")));
        }
    }
    let sync = hub_sync::start(proxy, mock.0.to_string(), "hub-fixture".into()).await;
    assert_eq!(tokio::time::timeout(Duration::from_secs(2), received.recv()).await.unwrap(), Some(64));
    sync.abort();
    let _ = sync.await;

    let proxy = fixture(&dir, &mock);
    let sync = hub_sync::start(proxy.clone(), mock.0.to_string(), "hub-fixture".into()).await;
    assert_eq!(tokio::time::timeout(Duration::from_secs(2), received.recv()).await.unwrap(), Some(64));
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            {
                let spool = proxy.activity.lock().await;
                if spool.len() == 1 {
                    assert_eq!(spool[0].source_exchange_id, "exchange-64");
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    sync.abort();
    let _ = sync.await;
    drop(proxy);
    let (source_host, source_user) = hub_sync::source_identity();
    let identity = spool::Identity { hub_url: mock.0.as_str().trim_end_matches('/'), source_host: &source_host, source_user: &source_user };
    let spool = spool::Spool::open(&dir.join("state"), &identity, 4096, 16 * 1024 * 1024).unwrap();
    assert_eq!(spool.len(), 1);
    assert_eq!(spool[0].source_exchange_id, "exchange-64");
    assert_eq!(seen.lock().await.len(), 64);
}

#[tokio::test]
async fn rolling_start_targets_one_account_and_does_not_restart_an_open_window() {
    let mock = serve(
        Router::new()
            .route(
                "/v1/messages",
                post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
                    assert_eq!(headers["authorization"], "Bearer upstream-fixture-b");
                    assert_eq!(body["max_tokens"], 1);
                    assert_eq!(body["model"], "claude-fixture");
                    axum::Json(json!({"usage":{"input_tokens":4,"output_tokens":1}}))
                }),
            )
            .route(
                "/api/oauth/usage",
                get(|| async { axum::Json(json!({"five_hour":{"utilization":1,"resets_at": Utc::now() + TimeDelta::hours(5)}})) }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let path = "/v8/management/usage/start-window";
    let body = json!({"auth_index":"b.json","model":"claude-fixture"});
    let response = http.management("POST", path, Some(body.clone())).await;
    assert_eq!(response.status(), 200);
    let snapshot: Value = response.json().await.unwrap();
    assert_eq!(snapshot["usage"]["credentials"][1]["windows"][0]["used_percent"], 1.0);
    assert_eq!(http.management("POST", path, Some(body)).await.status(), 409);
    let spool = proxy.activity.lock().await;
    assert_eq!(spool.len(), 1);
    assert_eq!(spool[0].output_tokens, 1);
    assert_eq!(spool[0].purpose, contracts::providers::ActivityPurpose::WindowStarter);
}

#[tokio::test]
async fn multi_key_group_edits_only_affect_the_selected_key_and_hub_ids_are_source_scoped() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = fixture(&dir, &mock);
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);

    // Upload a 2-key API group credential document.
    let upload = http
        .management(
            "POST",
            "/v8/management/credentials?name=group.json",
            Some(json!({
                "type": "api_key",
                "family": "anthropic",
                "label": "Group opaque-key-one",
                "keys": ["opaque-key-one", {"api_key":"opaque-key-two","label":"Second opaque-key-two"}]
            })),
        )
        .await;
    assert_eq!(upload.status(), 200);

    // Disable and reprioritize ONLY key #1; sibling key #2 must stay enabled with defaults.
    let edit = http
        .management(
            "PATCH",
            "/v8/management/credentials/fields",
            Some(json!({
                "account_id": "group.json#1",
                "disabled": true,
                "priority": 9,
                "weight": 3,
                "note": "first key only"
            })),
        )
        .await;
    assert_eq!(edit.status(), 200);
    let saved: Value = serde_json::from_slice(&fs::read(proxy.config.auth_dir.join("group.json")).unwrap()).unwrap();
    assert_eq!(saved["label"], "Group [redacted]");
    assert_eq!(saved["keys"][1]["label"], "Second [redacted]");

    let state = proxy.state.read().await;
    let first = &state.pool.accounts["group.json#1"];
    let second = &state.pool.accounts["group.json#2"];
    assert!(first.disabled);
    assert_eq!(first.priority, 9);
    assert_eq!(first.weight, 3);
    assert_eq!(first.note.as_deref(), Some("first key only"));
    assert!(!second.disabled, "sibling key must remain enabled");
    assert_eq!(second.priority, 0, "sibling key priority must be preserved");
    assert_eq!(second.weight, 1, "sibling key weight must be preserved");
    assert_eq!(second.note, None, "sibling key note must be preserved");

    // Verify source-namespaced Hub account IDs distinguish identical local names across hosts/users.
    let id_a = first.hub_id_for("atlas", "can");
    let id_b = first.hub_id_for("nomad", "can");
    assert_ne!(id_a, id_b);
    assert_eq!(id_a, "claude:atlas:can:group.json#1");
    assert_eq!(state.pool.find(&state.pool.hub_id(first)).map(|a| a.id.as_str()), Some("group.json#1"));
}

#[tokio::test]
async fn antigravity_native_auth_project_rewrite_refresh_and_failover() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let tokeninfo_hits = Arc::new(AtomicUsize::new(0));
    let tokeninfo_hits_c = tokeninfo_hits.clone();
    let refresh_hits = Arc::new(AtomicUsize::new(0));
    let refresh_hits_c = refresh_hits.clone();
    let a_attempts = Arc::new(AtomicUsize::new(0));
    let a_attempts_c = a_attempts.clone();

    let mock = serve(
        Router::new()
            .route(
                "/test/google-tokeninfo",
                post(move |body: String| {
                    let hits = tokeninfo_hits_c.clone();
                    async move {
                        hits.fetch_add(1, Ordering::Relaxed);
                        match body.as_str() {
                            "access_token=ya29.client-a" | "access_token=ya29.pool-a-fresh" => axum::Json(json!({
                                "aud": "agy-client-id",
                                "email": "acct-a@example.test",
                                "email_verified": "true",
                                "expires_in": "3599"
                            }))
                            .into_response(),
                            "access_token=ya29.pool-b" => axum::Json(json!({
                                "aud": "agy-client-id",
                                "email": "acct-b@example.test",
                                "email_verified": "true",
                                "expires_in": "3599"
                            }))
                            .into_response(),
                            "access_token=ya29.stranger" => axum::Json(json!({
                                "aud": "agy-client-id",
                                "email": "stranger@example.test",
                                "email_verified": "true",
                                "expires_in": "3599"
                            }))
                            .into_response(),
                            "access_token=ya29.wrong-aud" => axum::Json(json!({
                                "aud": "other-client-id",
                                "email": "acct-a@example.test",
                                "email_verified": "true",
                                "expires_in": "3599"
                            }))
                            .into_response(),
                            "access_token=ya29.unverified" => axum::Json(json!({
                                "aud": "agy-client-id",
                                "email": "acct-a@example.test",
                                "email_verified": "false",
                                "expires_in": "3599"
                            }))
                            .into_response(),
                            _ => StatusCode::BAD_REQUEST.into_response(),
                        }
                    }
                }),
            )
            .route(
                "/test/google-token",
                post(move |body: String| {
                    let hits = refresh_hits_c.clone();
                    async move {
                        hits.fetch_add(1, Ordering::Relaxed);
                        if body.contains("refresh_token=refresh-a") {
                            axum::Json(json!({"access_token":"ya29.pool-a-fresh","expires_in":3600})).into_response()
                        } else if body.contains("refresh_token=refresh-b") {
                            axum::Json(json!({"access_token":"ya29.pool-b","expires_in":3600})).into_response()
                        } else {
                            StatusCode::BAD_REQUEST.into_response()
                        }
                    }
                }),
            )
            .route(
                "/v1internal:streamGenerateContent",
                post(move |headers: HeaderMap, axum::Json(raw): axum::Json<Value>| {
                    let a_attempts = a_attempts_c.clone();
                    async move {
                        match headers["authorization"].to_str().unwrap() {
                            "Bearer ya29.pool-a-stale" => {
                                assert_eq!(raw["project"], "proj-a");
                                StatusCode::UNAUTHORIZED.into_response()
                            }
                            "Bearer ya29.pool-a-fresh" => {
                                assert_eq!(raw["project"], "proj-a");
                                let n = a_attempts.fetch_add(1, Ordering::Relaxed);
                                if n == 0 {
                                    // First fresh call succeeds; second hits 429 and fails over to account B.
                                    let body = "data: {\"response\":{\"usageMetadata\":{\"promptTokenCount\":12,\"candidatesTokenCount\":5,\"cachedContentTokenCount\":3,\"thoughtsTokenCount\":2,\"totalTokenCount\":17}}}\n\n";
                                    (StatusCode::OK, [("content-type", "text/event-stream")], body).into_response()
                                } else {
                                    (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "60")], "rate limited").into_response()
                                }
                            }
                            "Bearer ya29.pool-b" => {
                                assert_eq!(raw["project"], "proj-b");
                                let body = "data: {\"response\":{\"usageMetadata\":{\"promptTokenCount\":20,\"candidatesTokenCount\":8,\"totalTokenCount\":28}}}\n\n";
                                (StatusCode::OK, [("content-type", "text/event-stream")], body).into_response()
                            }
                            other => panic!("unexpected upstream bearer: {other}"),
                        }
                    }
                }),
            ),
    )
    .await;

    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    // Account A starts with a stale access token (exercises router 401 forced refresh).
    // Account B has lower priority, NO email (exercises lazy email hydration), and a different project_id.
    proxy.state.write().await.pool.insert(
        pool::parse_credentials(
            "google-a.json",
            &json!({
                "type": "antigravity",
                "email": "acct-a@example.test",
                "access_token": "ya29.pool-a-stale",
                "refresh_token": "refresh-a",
                "client_id": "agy-client-id",
                "client_secret": "agy-secret",
                "project_id": "proj-a",
                "priority": 10
            }),
            true,
        )
        .unwrap(),
    );
    proxy.state.write().await.pool.insert(
        pool::parse_credentials(
            "google-b.json",
            &json!({
                "type": "antigravity",
                "refresh_token": "refresh-b",
                "client_id": "agy-client-id",
                "client_secret": "agy-secret",
                "project_id": "proj-b",
                "priority": 1
            }),
            true,
        )
        .unwrap(),
    );

    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let endpoint = "/v1internal:streamGenerateContent?alt=sse";
    let payload = json!({
        "project": "client-default-proj",
        "model": "gemini-4-neon",
        "request": {"session_id": "agy-sess-1"}
    });

    // Reject unauthenticated, unknown-email, wrong-audience, and unverified tokens.
    assert_eq!(http.request("POST", endpoint).json(&payload).send().await.unwrap().status(), 401);
    for bad in ["ya29.stranger", "ya29.wrong-aud", "ya29.unverified"] {
        assert_eq!(http.request("POST", endpoint).bearer_auth(bad).json(&payload).send().await.unwrap().status(), 401);
    }

    // Valid client token for acct-a: hydrates missing emails, authorizes, hits 401 on stale pool-a,
    // force-refreshes pool-a, rewrites project -> proj-a, and records /response/usageMetadata.
    let first = http.request("POST", endpoint).bearer_auth("ya29.client-a").json(&payload).send().await.unwrap();
    assert_eq!(first.status(), 200);
    let _ = first.text().await.unwrap();
    let hits_after_first = tokeninfo_hits.load(Ordering::Relaxed);

    // Second request uses cached client token (zero extra tokeninfo calls), hits 429 on pool-a,
    // and transparently fails over to pool-b with project rewritten -> proj-b!
    let second = http.request("POST", endpoint).bearer_auth("ya29.client-a").json(&payload).send().await.unwrap();
    assert_eq!(second.status(), 200);
    let _ = second.text().await.unwrap();
    assert_eq!(tokeninfo_hits.load(Ordering::Relaxed), hits_after_first, "verified Google token must be cached");

    let state = proxy.state.read().await;
    assert_eq!(state.pool.accounts["google-a.json"].email.as_deref(), Some("acct-a@example.test"));
    assert_eq!(state.pool.accounts["google-b.json"].email.as_deref(), Some("acct-b@example.test"));
    drop(state);
    let spool = proxy.activity.lock().await;
    assert_eq!(spool.len(), 2);
    assert_eq!(spool[0].input_tokens, 12);
    assert_eq!(spool[0].output_tokens, 5);
    assert_eq!(spool[0].cache_read_tokens, 3);
    assert_eq!(spool[0].thinking_tokens, 2);
    assert_eq!(spool[1].input_tokens, 20);
    assert_eq!(spool[1].output_tokens, 8);
    assert!(refresh_hits.load(Ordering::Relaxed) >= 2);
}

async fn google_routing_fixture(dir: &Scratch, mock: &Server) -> Arc<Proxy> {
    let proxy = fixture(dir, mock);
    let mut state = proxy.state.write().await;
    state.pool.policy.strategy = RoundRobin;
    for name in ["google-a.json", "google-b.json"] {
        state.pool.insert(
            pool::parse_credentials(name, &json!({"type":"google","access_token":name,"email":"fixture@example.test"}), false).unwrap(),
        );
    }
    drop(state);
    proxy
}

#[tokio::test]
async fn google_rejects_unsupported_encodings_and_unresolved_cache_owners_before_dispatch() {
    let mock = serve(Router::new().route("/v1internal:generateContent", post(|| async { "dispatched" }))).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let request = || http.request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture");
    for encoding in ["gzip", "br", "deflate", "identity, gzip"] {
        let res = request()
            .header("content-encoding", "identity")
            .header("content-encoding", encoding)
            .json(&json!({"request":{"cachedContent":"projects/alpha/cachedContents/cache"}}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE, "{encoding}");
        assert_eq!(res.headers()["content-type"], "application/json");
        assert_eq!(res.json::<Value>().await.unwrap()["error"]["code"], 415);
    }
    for body in [
        json!({"cachedContent":"cachedContents/cache"}),
        json!({"request":{"cachedContent":"cachedContents/cache"}}),
        json!({"request":{"cachedContent":"projects/alpha/cachedContents/cache"},"cachedContent":"cachedContents/cache"}),
        json!({"cachedContent":"projects//cachedContents/cache"}),
    ] {
        let res = request().json(&body).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(res.json::<Value>().await.unwrap()["error"]["status"], "INVALID_ARGUMENT");
    }
    assert!(proxy.activity.lock().await.is_empty());
    for encoding in ["", "IDENTITY"] {
        let res = request().header("content-encoding", encoding).json(&json!({})).send().await.unwrap();
        assert_eq!(res.text().await.unwrap(), "dispatched");
    }
}

#[tokio::test]
async fn google_cache_aliases_share_project_routing_and_affinity() {
    let mock = serve(
        Router::new()
            .route("/v1internal:generateContent", post(|headers: HeaderMap| async move { router::bearer(&headers).unwrap().to_owned() })),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.accounts.get_mut("google-a.json").unwrap().project = Some("alpha".into());
        state.pool.accounts.get_mut("google-b.json").unwrap().project = Some("beta".into());
        state.pool.overrides.insert(Lane::Google, "google-a.json".into());
    }
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let send = |body: Value| http.request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").json(&body);
    let cache = "projects/beta/cachedContents/cache";
    for name in ["cachedContent", "cached_content"] {
        for invalid in [Value::Null, json!(123), json!(""), json!("cachedContents/cache"), json!("projects/beta/")] {
            for body in [json!({(name):invalid}), json!({"request":{(name):invalid}})] {
                let res = send(body.clone()).send().await.unwrap();
                assert_eq!(res.status(), 400, "{body}");
                assert_eq!(res.json::<Value>().await.unwrap()["error"]["status"], "INVALID_ARGUMENT");
            }
        }
    }
    let res = send(json!({"cached_content":cache,"request":{"cachedContent":"projects/alpha/cachedContents/cache"}})).send().await.unwrap();
    assert_eq!(res.status(), 400);
    assert_eq!(res.json::<Value>().await.unwrap()["error"]["status"], "INVALID_ARGUMENT");
    assert!(proxy.activity.lock().await.is_empty());

    for name in ["cached_content", "cachedContent"] {
        for body in [json!({(name):cache}), json!({"request":{(name):cache}})] {
            proxy.state.write().await.pool.clear_affinity();
            assert_eq!(send(body).send().await.unwrap().text().await.unwrap(), "google-b.json");
            let digest = hex::encode(&Sha256::digest(cache.as_bytes())[..12]);
            assert_eq!(proxy.state.read().await.pool.bound(Lane::Google, &format!("#ag-cache-{digest}")), Some("google-b.json"));
        }
    }
}

#[tokio::test]
async fn google_pool_requests_present_an_antigravity_client_identity() {
    // Cloud Code answers a foreign user agent with 403 SUBSCRIPTION_REQUIRED on every account.
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|headers: HeaderMap| async move {
            let agents = headers.get_all("user-agent").iter().map(|v| v.to_str().unwrap().to_owned()).collect::<Vec<_>>();
            agents.join("|")
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let agy = "antigravity/cli/1.5.13 (aidev_client; os_type=linux; arch=amd64)";
    for (sent, upstream) in
        [(Some("curl/8.11.1"), router::ANTIGRAVITY_USER_AGENT), (None, router::ANTIGRAVITY_USER_AGENT), (Some(agy), agy)]
    {
        let mut req = http.request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").json(&json!({}));
        if let Some(sent) = sent {
            req = req.header("user-agent", sent);
        }
        assert_eq!(req.send().await.unwrap().text().await.unwrap(), upstream, "{sent:?}");
    }
}

#[tokio::test]
async fn google_rejects_duplicate_wire_cache_fields_before_dispatch() {
    let mock = serve(Router::new().route("/v1internal:generateContent", post(|| async { "dispatched" }))).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.get_mut("google-a.json").unwrap().project = Some("alpha".into());
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    for body in [
        r#"{"request":{"cachedContent":"projects/beta/cachedContents/x"},"request":{"cachedContent":"projects/alpha/cachedContents/x"}}"#,
        r#"{"request":{"cached_content":9},"reque\u0073t":{}}"#,
        r#"{"cachedContent":null,"cachedContent":"projects/alpha/cachedContents/x"}"#,
        r#"{"cached_content":"cachedContents/x","cached_content":"projects/alpha/cachedContents/x"}"#,
        r#"{"request":{"cachedContent":"projects/beta/cachedContents/x","cached\u0043ontent":"projects/alpha/cachedContents/x"}}"#,
        r#"{"request":{"cached_content":"projects/alpha/cachedContents/x","cached_content":"projects/alpha/cachedContents/x"}}"#,
    ] {
        let response = http
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400, "{body}");
        assert_eq!(response.json::<Value>().await.unwrap()["error"]["status"], "INVALID_ARGUMENT");
    }
    assert!(proxy.activity.lock().await.is_empty());
}

#[tokio::test]
async fn google_rejects_non_string_project_aliases_before_dispatch() {
    let mock = serve(Router::new().route("/v1internal:generateContent", post(|| async { "dispatched" }))).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    for (alias, other) in [("project", "cloudaicompanionProject"), ("cloudaicompanionProject", "project")] {
        for value in [Value::Null, json!(123), json!({}), json!([]), json!(false)] {
            let body = json!({(alias): value, (other):"project-ok"});
            let res =
                http.request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").json(&body).send().await.unwrap();
            assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{body}");
            assert_eq!(res.json::<Value>().await.unwrap()["error"]["status"], "INVALID_ARGUMENT");
        }
    }
    assert!(proxy.activity.lock().await.is_empty());
}

#[tokio::test]
async fn google_preoutput_errors_obey_http_retry_policy_and_return_json() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            if router::bearer(&headers) == Some("google-b.json") {
                return "alternate".into_response();
            }
            let error = &body["error"];
            let early = json!({"usageMetadata":{"cachedContentTokenCount":20,"totalTokenCount":110}});
            let late = json!({"usageMetadata":{"promptTokenCount":100}});
            if body["sse"] == true {
                ([("content-type", "text/event-stream")], format!("data: {early}\n\ndata: {late}\n\ndata: {error}\n\n")).into_response()
            } else {
                axum::Json(json!([early, late, error])).into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    for (code, http_code, rpc, sse, switch, retry) in [
        (3, 400, "INVALID_ARGUMENT", true, true, false),
        (403, 403, "PERMISSION_DENIED", false, true, false),
        (401, 401, "UNAUTHENTICATED", true, true, true),
        (503, 503, "UNAVAILABLE", false, false, false),
        (503, 503, "UNAVAILABLE", true, true, true),
    ] {
        {
            let mut state = proxy.state.write().await;
            state.pool.policy.switch_on_server_error = switch;
            state.pool.overrides.insert(Lane::Google, "google-a.json".into());
            state.pool.accounts.get_mut("google-a.json").unwrap().clear_account_error();
        }
        let error = json!({"error":{"code":code,"status":rpc,"message":"fixture"}});
        let res = http
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-neon","error":error,"sse":sse}))
            .send()
            .await
            .unwrap();
        if retry {
            assert_eq!(res.status(), StatusCode::OK);
            assert_eq!(res.text().await.unwrap(), "alternate");
        } else {
            assert_eq!(res.status(), http_code);
            assert_eq!(res.headers()["content-type"], "application/json");
            assert_eq!(res.json::<Value>().await.unwrap(), error);
        }
        let state = proxy.state.read().await;
        assert_eq!(state.pool.accounts["google-a.json"].quarantined(Utc::now()), http_code == 401);
        drop(state);
        let spool = proxy.activity.lock().await;
        let row = spool.back().unwrap();
        assert_eq!(row.attempts.len(), if retry { 2 } else { 1 });
        let attempt = &row.attempts[0];
        assert_eq!((attempt.input_tokens, attempt.output_tokens, attempt.cache_read_tokens), (100, 10, 20));
    }
}

#[tokio::test]
async fn google_first_byte_ends_timeout_even_when_candidates_arrive_after_inspection_bound() {
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let release = release.clone();
            move |headers: HeaderMap| {
                let release = release.clone();
                async move {
                    if router::bearer(&headers) != Some("google-a.json") {
                        return "unexpected replay".into_response();
                    }
                    let meta = futures_util::stream::once(async {
                        tokio::time::sleep(Duration::from_millis(700)).await;
                        Ok::<_, std::io::Error>(": heartbeat\n\ndata: {\"usageMetadata\":{\"promptTokenCount\":8}}\n\ndata: {")
                    });
                    let output = futures_util::stream::once(async move {
                        release.notified().await;
                        Ok("\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"same attempt\"}]}}]}\n\n")
                    });
                    ([("content-type", "text/event-stream")], Body::from_stream(futures_util::StreamExt::chain(meta, output)))
                        .into_response()
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.policy.first_byte_timeout_secs = 1;
    let server = serve(proxy.clone().app()).await;
    let mut res = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .timeout(Duration::from_secs(4))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let mut prefix = Vec::new();
    let completed = b": heartbeat\n\ndata: {\"usageMetadata\":{\"promptTokenCount\":8}}\n\n";
    while prefix.len() < completed.len() {
        prefix.extend_from_slice(&res.chunk().await.unwrap().expect("same stream must forward its completed frames"));
    }
    assert_eq!(prefix, completed);
    assert!(prefix.starts_with(b": heartbeat"));
    release.notify_one();
    assert_eq!(res.text().await.unwrap(), "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"same attempt\"}]}}]}\n\n");
    let spool = proxy.activity.lock().await;
    assert_eq!(spool.back().unwrap().attempts.len(), 1);
    assert_eq!(spool.back().unwrap().input_tokens, 8);
}

#[tokio::test]
async fn google_flushes_cr_only_sse_heartbeat_before_a_stall() {
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let release = release.clone();
            move || async move {
                let heartbeat = futures_util::stream::iter([Ok::<_, std::io::Error>(": ping\r\r")]);
                let tail = futures_util::stream::once(async move {
                    release.notified().await;
                    Ok("\ndata: {\"usageMetadata\":{\"promptTokenCount\":8}}\r\ndata: {}\n\n")
                });
                ([("content-type", "text/event-stream")], Body::from_stream(futures_util::StreamExt::chain(heartbeat, tail)))
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let mut response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let mut prefix = Vec::new();
    while prefix.len() < b": ping\r\r".len() {
        prefix.extend_from_slice(&response.chunk().await.unwrap().unwrap());
    }
    assert_eq!(prefix, b": ping\r\r");
    release.notify_one();
    assert_eq!(response.text().await.unwrap(), "\ndata: {\"usageMetadata\":{\"promptTokenCount\":8}}\r\ndata: {}\n\n");
    assert_eq!(proxy.activity.lock().await.back().unwrap().input_tokens, 8);
}

#[tokio::test]
async fn sse_oversized_events_stream_before_the_delimiter_and_preserve_later_usage() {
    let payload = Bytes::from(format!("data: {{\"delta\":{{\"text\":\"{}\"}}}}", "x".repeat(1024 * 1024)));
    for (before, after) in [("\n", "\n"), ("\r\n", "\r\n"), ("\r\n\r", "\n"), ("\r", "\r")] {
        let release = Arc::new(Notify::new());
        let mock = serve(Router::new().route(
            "/v1/messages",
            post({
                let (payload, release) = (payload.clone(), release.clone());
                move || async move {
                    let prefix = futures_util::stream::iter([Ok::<_, std::io::Error>(payload), Ok(Bytes::from_static(before.as_bytes()))]);
                    let tail = futures_util::stream::once(async move {
                        release.notified().await;
                        Ok(Bytes::from(format!("{after}data: {{\"usage\":{{\"output_tokens\":4}}}}\n\n")))
                    });
                    ([("content-type", "text/event-stream")], Body::from_stream(futures_util::StreamExt::chain(prefix, tail)))
                }
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = fixture(&dir, &mock);
        let server = serve(proxy.clone().app()).await;
        let mut response = Http::new(&server)
            .request("POST", "/v1/messages")
            .bearer_auth("inference-fixture")
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let mut body = Vec::new();
        while body.len() < payload.len() + before.len() {
            body.extend_from_slice(&response.chunk().await.unwrap().expect("oversized event must stream before its delimiter"));
        }
        release.notify_one();
        body.extend_from_slice(&response.bytes().await.unwrap());
        assert_eq!(&body[..payload.len()], payload.as_ref());
        assert_eq!(&body[payload.len()..], format!("{before}{after}data: {{\"usage\":{{\"output_tokens\":4}}}}\n\n").as_bytes());
        let spool = proxy.activity.lock().await;
        let row = spool.back().unwrap();
        assert_eq!(row.output_tokens, 4);
        assert_eq!(row.attempts[0].outcome, "success");
    }
}

#[tokio::test]
async fn sse_cr_delimited_data_arrives_before_upstream_eof() {
    const EVENT: &str = "data: {\"delta\":{\"text\":\"first\"}}\r\r";
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1/messages",
        post({
            let release = release.clone();
            move || async move {
                let prefix = futures_util::stream::iter([Ok::<_, std::io::Error>(EVENT)]);
                let tail = futures_util::stream::once(async move {
                    release.notified().await;
                    Ok("\ndata: {\"usage\":{\"output_tokens\":4}}\n\n")
                });
                ([("content-type", "text/event-stream")], Body::from_stream(futures_util::StreamExt::chain(prefix, tail)))
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let server = serve(proxy.clone().app()).await;
    let mut response = Http::new(&server)
        .request("POST", "/v1/messages")
        .bearer_auth("inference-fixture")
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let mut prefix = Vec::new();
    while prefix.len() < EVENT.len() {
        prefix.extend_from_slice(&response.chunk().await.unwrap().unwrap());
    }
    assert_eq!(prefix, EVENT.as_bytes());
    release.notify_one();
    assert_eq!(response.text().await.unwrap(), "\ndata: {\"usage\":{\"output_tokens\":4}}\n\n");
    assert_eq!(proxy.activity.lock().await.back().unwrap().output_tokens, 4);
}

#[tokio::test]
async fn google_inspection_timeout_keeps_partial_array_error_rewritable() {
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let release = release.clone();
            move || async move {
                let prefix = futures_util::stream::iter([Ok::<_, std::io::Error>("[{}, \n {\"error\":")]);
                let tail = futures_util::stream::once(async move {
                    release.notified().await;
                    Ok("{\"code\":8}}]")
                });
                ([("content-type", "application/json")], Body::from_stream(futures_util::StreamExt::chain(prefix, tail)))
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let mut res = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-neon"}))
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let mut prefix = Vec::new();
    while prefix.len() < b"[{}, \n ".len() {
        prefix.extend_from_slice(&res.chunk().await.unwrap().unwrap());
    }
    assert_eq!(prefix, b"[{}, \n ");
    release.notify_one();
    prefix.extend(res.bytes().await.unwrap());
    let body: Value = serde_json::from_slice(&prefix).unwrap();
    assert_eq!(body[1]["error"]["code"], 429);
    let details = body[1]["error"]["details"].as_array().unwrap();
    assert_eq!(details.len(), 1);
    assert_eq!(details[0]["reason"], "QUOTA_EXHAUSTED");
    assert_eq!(proxy.activity.lock().await.back().unwrap().attempts.len(), 1);
}

#[tokio::test]
async fn verification_quarantines_fails_over_and_recovers_via_probe() {
    use contracts::providers::{AccountStatus, ProviderHealth};
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

    let recovered = Arc::new(AtomicBool::new(false));
    let mock = serve(
        Router::new()
            .route(
                "/v1internal:generateContent",
                post(|headers: HeaderMap| async move {
                    if router::bearer(&headers) == Some("google-a.json") {
                        (StatusCode::FORBIDDEN, crate::error_classify::tests::GOOGLE_VERIFICATION).into_response()
                    } else {
                        "alternate".into_response()
                    }
                }),
            )
            .route(
                "/v1internal:streamGenerateContent",
                post(|headers: HeaderMap| async move {
                    if router::bearer(&headers) != Some("google-a.json") {
                        return "unexpected replay".into_response();
                    }
                    let mut raw: Value = serde_json::from_str(crate::error_classify::tests::GOOGLE_VERIFICATION).unwrap();
                    raw["error"]["message"] = json!("Verify your account, Bearer opaque-stream-google");
                    let body = format!("data: {raw}\r\r");
                    ([("content-type", "Text/Event-Stream")], body).into_response()
                }),
            )
            .route(
                "/v1internal:retrieveUserQuotaSummary",
                post({
                    let recovered = recovered.clone();
                    move || {
                        let recovered = recovered.clone();
                        async move {
                            if recovered.load(Relaxed) {
                                axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}))
                                    .into_response()
                            } else {
                                (StatusCode::FORBIDDEN, crate::error_classify::tests::GOOGLE_VERIFICATION).into_response()
                            }
                        }
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let infer =
        || http.request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").json(&json!({"model":"gemini-neon"}));
    assert_eq!(infer().send().await.unwrap().text().await.unwrap(), "alternate");
    tokio::time::timeout(Duration::from_secs(1), proxy.hub_sync_notify.notified()).await.unwrap();
    let observation =
        || async { hub_sync::observations(&proxy, "test", "test").await.into_iter().find(|b| b.provider_id == "antigravity").unwrap() };
    let batch = observation().await;
    assert_eq!(batch.health, ProviderHealth::Degraded);
    assert_eq!(batch.accounts[0].last_error.as_ref().unwrap().kind, AccountErrorKind::VerificationRequired);
    assert_eq!(batch.accounts[0].status, AccountStatus::Error);
    assert!(!batch.accounts[0].is_next_pick);
    assert!(proxy.activity.lock().await.back().unwrap().attempts[0].error_message.is_some());

    // Let the same rejected account become the final attempt for one request.
    {
        let mut state = proxy.state.write().await;
        state.pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
        let a = state.pool.accounts.get_mut("google-a.json").unwrap();
        a.clear_account_error();
        a.label = "private account fixture@example.test".into();
    }
    let final_attempt = infer().send().await.unwrap();
    assert_eq!(final_attempt.status(), StatusCode::SERVICE_UNAVAILABLE);
    let diagnostic = final_attempt.text().await.unwrap();
    for private in ["validation_url", "accounts.google.com", "fixture@example.test", "private account", "Verify your account to continue"] {
        assert!(!diagnostic.contains(private), "{diagnostic}");
    }
    assert!(diagnostic.contains("verification_required"));
    proxy.state.write().await.pool.accounts.get_mut("google-b.json").unwrap().disabled = false;

    let second = proxy.state.read().await.pool.accounts["google-b.json"].clone();
    let error = proxy.refresh_usage(&second).await.unwrap_err();
    assert_eq!((error.kind, error.source), (AccountErrorKind::VerificationRequired, AccountErrorSource::QuotaProbe));
    assert_eq!(observation().await.health, ProviderHealth::Degraded);
    let response = infer().send().await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let json: Value = response.json().await.unwrap();
    assert_eq!(json["error"]["type"], "verification_required");
    assert_eq!(json["error"].as_object().unwrap().len(), 2);

    recovered.store(true, Relaxed);
    let first = proxy.state.read().await.pool.accounts["google-a.json"].clone();
    proxy.refresh_usage(&first).await.unwrap();
    proxy.refresh_usage(&second).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), proxy.hub_sync_notify.notified()).await.unwrap();
    let batch = observation().await;
    assert_eq!(batch.health, ProviderHealth::Healthy);
    assert!(batch.accounts.iter().all(|a| a.last_error.is_none()));

    proxy.state.write().await.pool.policy.preferred_account_id = Some("google-a.json".into());
    let response = http
        .request("POST", "/v1internal:streamGenerateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-neon"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.text().await.unwrap();
    assert!(body.starts_with("event: error\n"));
    assert!(body.contains("\"type\":\"verification_required\""));
    for private in ["accounts.google.com", "private-query", "opaque-stream-google"] {
        assert!(!body.contains(private));
    }
    assert_eq!(proxy.activity.lock().await.back().unwrap().attempts.len(), 1);
}

#[tokio::test]
async fn google_midstream_quota_normalizes_stale_resets_and_inspects_after_oversized_items() {
    let small = json!({"candidates":[{"content":{"parts":[{"functionCall":{"name":"test","args":{}}}]}}]});
    let huge = json!({"candidates":[{"content":{"parts":[{"text":format!("{}\\\" ] }}", "x".repeat(1024 * 1024))}]}}]});
    let stale = json!({"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[
        {"@type":"type.googleapis.com/google.rpc.ErrorInfo","metadata":{"quotaResetTimeStamp":"2000-01-01T00:00:00Z","model":"gemini"}},
        {"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"0s"}
    ]}});
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let (small, huge, stale) = (small.clone(), huge.clone(), stale.clone());
            move |axum::Json(body): axum::Json<Value>| {
                let (small, huge, stale) = (small.clone(), huge.clone(), stale.clone());
                async move {
                    let (kind, first, second, third) = if body["large"] == true {
                        ("application/json", format!("[{small},\n"), format!("{huge},\n"), format!("{stale}]"))
                    } else {
                        ("text/event-stream", format!("data: {small}\r\n\r\n"), String::new(), format!("data: {stale}\r\n\r\n"))
                    };
                    let chunks = [first, second, third].map(Ok::<_, std::io::Error>);
                    ([("content-type", kind)], Body::from_stream(futures_util::stream::iter(chunks)))
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.overrides.insert(Lane::Google, "google-a.json".into());
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    for large in [false, true] {
        proxy.state.write().await.pool.accounts.get_mut("google-a.json").unwrap().scoped_cooldowns.clear();
        let res = http
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-4-neon-high","large":large}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
        let body = res.text().await.unwrap();
        let error = if large {
            assert!(body.starts_with(&format!("[{small},\n{huge},\n")));
            let array: Value = serde_json::from_str(&body).unwrap();
            array[2].clone()
        } else {
            assert!(body.starts_with(&format!("data: {small}\r\n\r\n")));
            serde_json::from_str(body.lines().nth(2).unwrap().strip_prefix("data: ").unwrap()).unwrap()
        };
        let details = error["error"]["details"].as_array().unwrap();
        assert_eq!(details.len(), 2);
        assert!(details[0]["metadata"].get("quotaResetTimeStamp").is_none(), "{details:?}");
        assert_eq!(details[0]["metadata"]["model"], "gemini");
        assert!(details[0]["metadata"].get("quotaResetDelay").is_none());
        assert!(details[1].get("retryDelay").is_none());
        let state = proxy.state.read().await;
        assert!(!state.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].verified_reset);
        drop(state);
        let spool = proxy.activity.lock().await;
        let row = spool.back().unwrap();
        assert_eq!(row.status_code, Some(429));
        assert_eq!(row.attempts.len(), 1);
    }
}

#[tokio::test]
async fn google_midstream_quota_keeps_native_delay_without_exporting_the_longer_account_cooldown() {
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let release = release.clone();
            move || {
                let release = release.clone();
                async move {
                    let output = futures_util::stream::once(async {
                        Ok::<_, std::io::Error>(b"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"started\"}]}}]}\n\n".as_slice())
                    });
                    let error = futures_util::stream::once(async move {
                        release.notified().await;
                        Ok(br#"data: {"error":{"code":8,"details":[{"@type":"google.rpc.ErrorInfo","metadata":{"quotaResetTimeStamp":"2000-01-01T00:00:00Z","quotaResetDelay":"30s","model":"gemini"}},{"@type":"google.rpc.RetryInfo","retryDelay":"30s"},{"@type":"other","keep":true}]}}

"#.as_slice())
                    });
                    ([("content-type", "text/event-stream")], Body::from_stream(futures_util::StreamExt::chain(output, error)))
                }
            }
        }),
    )).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let mut res = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .timeout(Duration::from_secs(4))
        .json(&json!({"model":"gemini-4-neon-high"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let first = res.chunk().await.unwrap().unwrap();
    assert!(first.starts_with(b"data: {\"candidates\""));
    let reset = DateTime::from_timestamp(Utc::now().timestamp() + 120, 500_000_000).unwrap();
    proxy
        .state
        .write()
        .await
        .pool
        .accounts
        .get_mut("google-a.json")
        .unwrap()
        .scoped_cooldowns
        .insert("gemini".into(), pool::Cooldown::new(reset, true, Utc::now()));
    release.notify_one();
    let body = res.text().await.unwrap();
    let raw: Value = serde_json::from_str(body.lines().find_map(|line| line.strip_prefix("data: ")).unwrap()).unwrap();
    let details = &raw["error"]["details"];
    let metadata = &details[0]["metadata"];
    assert!(metadata.get("quotaResetTimeStamp").is_none());
    assert_eq!(metadata["quotaResetDelay"], "30s");
    assert_eq!(details[1]["retryDelay"], "30s");
    assert_eq!(details[2]["keep"], true);
    let state = proxy.state.read().await;
    assert_eq!(state.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].until, reset);
    drop(state);
    let spool = proxy.activity.lock().await;
    assert_eq!(spool.back().unwrap().attempts.len(), 1);
}

#[tokio::test]
async fn google_usage_infers_output_from_final_inclusive_input() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|| async {
            (
                [("content-type", "text/event-stream")],
                concat!(
                    "data: {\"usageMetadata\":{\"cachedContentTokenCount\":20,\"totalTokenCount\":110}}\n\n",
                    "data: {\"usageMetadata\":{\"promptTokenCount\":100,\"candidatesTokenCount\":10,\"totalTokenCount\":110}}\n\n",
                ),
            )
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let spool = proxy.activity.lock().await;
    let row = spool.back().unwrap();
    assert_eq!((row.input_tokens, row.output_tokens, row.cache_read_tokens), (100, 10, 20));
    assert_eq!(row.attempts[0].output_tokens, 10);
}

#[tokio::test]
async fn google_terminal_429_waits_past_short_header_budget_until_error_object_completes() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|| async {
            let body = futures_util::stream::once(async {
                tokio::time::sleep(Duration::from_millis(700)).await;
                Ok::<_, std::io::Error>(r#"{"error":{"details":[{"@type":"google.rpc.RetryInfo","retryDelay":"120s"}]}}"#)
            });
            let body = Body::from_stream(futures_util::StreamExt::chain(body, futures_util::stream::pending()));
            (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")], body)
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.accounts.remove("google-b.json");
        state.pool.policy.first_byte_timeout_secs = 4;
    }
    let server = serve(proxy.clone().app()).await;
    let res = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .timeout(Duration::from_secs(3))
        .json(&json!({"model":"gemini-4-neon-high"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    assert!(res.headers()["retry-after"].to_str().unwrap().parse::<u64>().unwrap() >= 115);
    assert!(
        proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].until > Utc::now() + TimeDelta::seconds(115)
    );
}

#[tokio::test]
async fn google_terminal_429_keeps_an_expired_header_reset_when_the_body_stalls() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|| async {
            let body = Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
            (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")], body)
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.accounts.remove("google-b.json");
        state.pool.policy.first_byte_timeout_secs = 2;
    }
    let server = serve(proxy.clone().app()).await;
    let res = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .timeout(Duration::from_secs(4))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    assert_eq!(res.headers()["x-should-retry"], "false");
    assert_eq!(res.headers()["retry-after"], "5");
    assert!(!res.headers().contains_key(router::POOL_QUOTA_HEADER));
    assert_google_pool_body(&res.json().await.unwrap(), "");
    assert!(!proxy.state.read().await.pool.accounts["google-a.json"].cooldown.unwrap().verified_reset);
}

#[tokio::test]
async fn google_terminal_429_prefers_expired_header_over_later_peer_reset() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|headers: HeaderMap| async move {
            if router::bearer(&headers) == Some("google-a.json") {
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "3600")], "{}").into_response()
            } else {
                let body = Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")], body).into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.policy.first_byte_timeout_secs = 2;
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-neon"}))
        .timeout(Duration::from_secs(4))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 429);
    assert_eq!(response.headers()["retry-after"], "5");
    assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    assert_google_pool_body(&response.json().await.unwrap(), "gemini-neon");
    assert_eq!(proxy.activity.lock().await.back().unwrap().attempts.len(), 2);
}

#[tokio::test]
async fn google_terminal_429_retains_an_expired_earlier_attempt_reset() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|headers: HeaderMap| async move {
            if router::bearer(&headers) == Some("google-a.json") {
                let body = Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")], body).into_response()
            } else {
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "3600")], "{}").into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.first_byte_timeout_secs = 2;
        state.pool.policy.near_reset_wait_secs = 0;
    }
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-neon"}))
        .timeout(Duration::from_secs(4))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 429);
    assert_eq!(response.headers()["retry-after"], "5");
    assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    assert_google_pool_body(&response.json().await.unwrap(), "gemini-neon");
    let spool = proxy.activity.lock().await;
    let state = proxy.state.read().await;
    assert_eq!(spool.back().unwrap().attempts.len(), 2);
    assert!(state.pool.accounts["google-a.json"].quota_limited_until(Utc::now(), "gemini-neon").is_none());
}

#[tokio::test]
async fn google_first_byte_timeout_with_peer_cooldown_returns_504_not_429() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            "too late"
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.first_byte_timeout_secs = 1;
        state.pool.policy.switch_on_server_error = true;
        state
            .pool
            .accounts
            .get_mut("google-b.json")
            .unwrap()
            .scoped_cooldowns
            .insert("gemini".into(), pool::Cooldown::new(Utc::now() + TimeDelta::days(2), true, Utc::now()));
    }
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-4-neon-high"}))
        .timeout(Duration::from_secs(4))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["code"], 504);
    assert_eq!(body["error"]["status"], "DEADLINE_EXCEEDED");
    let spool = proxy.activity.lock().await;
    let state = proxy.state.read().await;
    let exchange = spool.back().unwrap();
    assert_eq!(exchange.status_code, Some(504));
    assert_eq!(exchange.outcome, "first_byte_timeout");
    assert_eq!(exchange.attempts.len(), 1);
    assert_eq!(exchange.attempts[0].outcome, "first_byte_timeout");
    assert!(state.pool.accounts["google-a.json"].eligible(Utc::now(), "gemini-4-neon-high"));
}

#[tokio::test]
async fn google_server_error_with_peer_cooldown_returns_503_not_429() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|| async { (StatusCode::SERVICE_UNAVAILABLE, axum::Json(json!({"error":{"code":503,"message":"backend overloaded"}}))) }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.switch_on_server_error = true;
        state
            .pool
            .accounts
            .get_mut("google-b.json")
            .unwrap()
            .scoped_cooldowns
            .insert("gemini".into(), pool::Cooldown::new(Utc::now() + TimeDelta::days(2), true, Utc::now()));
    }
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-4-neon-high"}))
        .timeout(Duration::from_secs(4))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    let _ = response.bytes().await;
    let spool = proxy.activity.lock().await;
    let exchange = spool.back().unwrap();
    assert_eq!(exchange.status_code, Some(503));
    assert_ne!(exchange.outcome, "rate_limited");
    assert_eq!(exchange.attempts.len(), 1);
}

#[tokio::test]
async fn google_terminal_429_retries_an_alternate_that_recovers_during_the_body_read() {
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let release = release.clone();
            move |headers: HeaderMap| async move {
                if router::bearer(&headers) == Some("google-b.json") {
                    return "alternate".into_response();
                }
                let body = Body::from_stream(futures_util::stream::once(async move {
                    release.notified().await;
                    Ok::<_, std::io::Error>("{}")
                }));
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "30")], body).into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let until = Utc::now() + TimeDelta::milliseconds(500);
    proxy.state.write().await.pool.accounts.get_mut("google-b.json").unwrap().cooldown = Some(pool::Cooldown::new(until, true, Utc::now()));
    let send = http.request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").timeout(Duration::from_secs(3)).send();
    let recover = async {
        tokio::time::timeout(Duration::from_secs(2), async {
            while proxy.state.read().await.pool.accounts["google-a.json"].cooldown_until().is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("first account must record its header cooldown");
        assert!(Utc::now() < until, "alternate must still be cooling down when failover starts");
        while Utc::now() < until {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        release.notify_one();
    };
    let (response, ()) = tokio::join!(send, recover);
    let response = response.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.unwrap(), "alternate");
}

#[tokio::test]
async fn google_pending_429_body_does_not_publish_a_header_witness_to_concurrent_requests() {
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let release = release.clone();
            move || async move {
                let body = Body::from_stream(futures_util::stream::once(async move {
                    release.notified().await;
                    Ok::<_, std::io::Error>(r#"{"error":{"code":429,"details":[{"@type":"RetryInfo","retryDelay":"90s"}]}}"#)
                }));
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "10")], body)
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.remove("google-b.json");
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let model = "gemini-4-neon-high";
    let request = || {
        http.request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":model}))
            .timeout(Duration::from_secs(3))
            .send()
    };
    let concurrent = async {
        tokio::time::timeout(Duration::from_secs(2), async {
            while proxy.state.read().await.pool.accounts["google-a.json"].quota_limited_until(Utc::now(), model).is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("first account must record its header cooldown");
        let response = request().await.unwrap();
        release.notify_one();
        response
    };
    let (settled, pending) = tokio::join!(request(), concurrent);
    assert_eq!(pending.status(), 429);
    assert!(matches!(pending.headers()["retry-after"].to_str().unwrap(), "9" | "10"));
    assert_eq!(google_witness(pending.headers(), model), None);
    let settled = settled.unwrap();
    assert_eq!(settled.status(), 429);
    let witness = google_witness(settled.headers(), model).unwrap();
    assert!((88..=90).contains(&(witness - Utc::now()).num_seconds()));
    assert_eq!(google_witness(request().await.unwrap().headers(), model), Some(witness));
}

#[tokio::test]
async fn google_cancelled_429_body_blocks_a_longer_same_scope_witness() {
    let arrived = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let (arrived, release) = (arrived.clone(), release.clone());
            move || {
                let (arrived, release) = (arrived.clone(), release.clone());
                async move {
                    arrived.notify_one();
                    release.notified().await;
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [("retry-after", "10")],
                        r#"{"error":{"details":[{"@type":"RetryInfo","retryDelay":"90s"}]}}"#,
                    )
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.remove("google-b.json");
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let model = "gemini-4-neon-high";
    let request = || {
        http.request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model": model}))
            .timeout(Duration::from_secs(3))
            .send()
    };
    let second = async {
        arrived.notified().await;
        let now = Utc::now();
        let header = pool::Cooldown::new(now + TimeDelta::seconds(10), true, now);
        let reader = proxy.state.write().await.pool.accounts.get_mut("google-a.json").unwrap().begin_google_quota_read(
            model,
            Some(header),
            None,
            now,
        );
        release.notify_one();
        (reader, header.until)
    };
    let (first, (reader, blocker_until)) =
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(request(), second) }).await.unwrap();
    assert!(!first.unwrap().headers().contains_key(router::POOL_QUOTA_HEADER));
    drop(reader);

    let response = request().await.unwrap();
    assert_eq!(response.status(), 429);
    let retry: u64 = response.headers()["retry-after"].to_str().unwrap().parse().unwrap();
    assert!((85..=90).contains(&retry), "legacy Retry-After must still use the 90s reset");
    assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    assert!(proxy.state.read().await.pool.verified_google_reset_at(model, None, blocker_until).is_some());
}

#[tokio::test]
async fn google_cancelled_headerless_429_body_blocks_a_longer_same_scope_witness() {
    check_cancelled_headerless_429_body(false).await;
}

#[tokio::test]
async fn google_cancelled_headerless_window_starter_blocks_a_longer_same_scope_witness() {
    check_cancelled_headerless_429_body(true).await;
}

async fn check_cancelled_headerless_429_body(window_starter: bool) {
    let arrived = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let (arrived, release) = (arrived.clone(), release.clone());
            let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
            move || {
                let first = first.swap(false, std::sync::atomic::Ordering::Relaxed);
                let (arrived, release) = (arrived.clone(), release.clone());
                async move {
                    if first {
                        arrived.notify_one();
                        release.notified().await;
                        (
                            StatusCode::TOO_MANY_REQUESTS,
                            [("retry-after", "10")],
                            r#"{"error":{"details":[{"@type":"RetryInfo","retryDelay":"90s"}]}}"#,
                        )
                            .into_response()
                    } else {
                        let body = Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
                        (StatusCode::TOO_MANY_REQUESTS, body).into_response()
                    }
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.accounts.remove("google-b.json");
        state.pool.policy.failover_cooldown_secs = 30;
    }
    let model = "gemini-4-neon-high";
    let request = |proxy| {
        let request = axum::http::Request::post("/v1internal:generateContent")
            .header("authorization", "Bearer inference-fixture")
            .body(Body::from(json!({"model": model}).to_string()))
            .unwrap();
        router::forward(axum::extract::State(proxy), request)
    };
    let first = tokio::spawn(request(proxy.clone()));
    tokio::time::timeout(Duration::from_secs(3), async {
        arrived.notified().await;
        let mut second = Box::pin(async {
            if window_starter {
                let account = proxy.state.read().await.pool.accounts["google-a.json"].clone();
                let request = |_: &Account| proxy.http.post(mock.0.join("/v1internal:generateContent").unwrap());
                let _ = router::run_window_start(proxy.clone(), &account, model, request).await;
            } else {
                drop(request(proxy.clone()).await);
            }
        });
        tokio::select! {
            _ = &mut second => panic!("headerless 429 body should still be pending"),
            () = async {
                while !proxy.state.read().await.pool.accounts["google-a.json"].has_unverified_google_quota_read(model, Utc::now()) {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
        assert!(proxy.state.read().await.pool.accounts["google-a.json"].eligible(Utc::now(), model));
        drop(second);
        {
            let state = proxy.state.read().await;
            let account = &state.pool.accounts["google-a.json"];
            let now = Utc::now();
            assert!(account.eligible(now, model));
            assert!(account.has_unverified_google_quota_read(model, now));
        }
        release.notify_one();
        let first = first.await.unwrap();
        assert_eq!(first.status(), 429);
        assert!(!first.headers().contains_key(router::POOL_QUOTA_HEADER));
    })
    .await
    .unwrap();

    let response = request(proxy.clone()).await;
    assert_eq!(response.status(), 429);
    let retry: u64 = response.headers()["retry-after"].to_str().unwrap().parse().unwrap();
    assert!((85..=90).contains(&retry), "legacy Retry-After must still use the 90s reset");
    assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    assert!(proxy.state.read().await.pool.verified_google_reset_at(model, None, Utc::now() + TimeDelta::seconds(30)).is_some());
}

#[tokio::test]
async fn google_concurrent_429_bodies_with_the_same_deadline_must_both_settle_before_witnessing() {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    let arrived = Arc::new(Notify::new());
    let respond = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let release_second = Arc::new(Notify::new());
    // An HTTP-date ten seconds out makes the two parsed deadlines exactly equal.
    let retry_after = (Utc::now() + TimeDelta::seconds(10)).format("%a, %d %b %Y %H:%M:%S GMT").to_string();
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let release_second = release_second.clone();
            let release_first = release_first.clone();
            let (arrived, respond) = (arrived.clone(), respond.clone());
            let calls = Arc::new(AtomicUsize::new(0));
            move || {
                let first = calls.fetch_add(1, Relaxed) == 0;
                let (arrived, respond) = (arrived.clone(), respond.clone());
                let (release_first, release_second) = (release_first.clone(), release_second.clone());
                let retry_after = retry_after.clone();
                async move {
                    if first {
                        let respond = respond.notified();
                        arrived.notify_one();
                        respond.await;
                    } else {
                        respond.notify_one();
                    }
                    let body = Body::from_stream(futures_util::stream::once(async move {
                        let body = if first {
                            release_first.notified().await;
                            "{}"
                        } else {
                            release_second.notified().await;
                            r#"{"error":{"details":[{"@type":"RetryInfo","retryDelay":"90s"}]}}"#
                        };
                        Ok::<_, std::io::Error>(body)
                    }));
                    (StatusCode::TOO_MANY_REQUESTS, [("retry-after", retry_after)], body)
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.accounts.remove("google-b.json");
        state.pool.policy.first_byte_timeout_secs = 5;
    }
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let model = "gemini-4-neon-high";
    let request = || {
        http.request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model": model}))
            .timeout(Duration::from_secs(4))
            .send()
    };
    let first = request();
    let second = async {
        arrived.notified().await;
        request().await
    };
    let probe = async {
        while proxy.state.read().await.pool.accounts["google-a.json"].failure != 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        release_first.notify_one();
    };
    let run = async {
        let (first, ()) = tokio::join!(first, probe);
        assert_eq!(first.unwrap().status(), 429);
        let concurrent = request().await.unwrap();
        assert_eq!(concurrent.status(), 429);
        assert!(!concurrent.headers().contains_key(router::POOL_QUOTA_HEADER));
        release_second.notify_one();
    };
    let ((), second) = tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(run, second) }).await.unwrap();
    let second = second.unwrap();
    assert_eq!(second.status(), 429);
    let witness = google_witness(second.headers(), model).unwrap();
    assert!((88..=90).contains(&(witness - Utc::now()).num_seconds()));
    assert_eq!(google_witness(request().await.unwrap().headers(), model), Some(witness));
}

#[tokio::test]
async fn google_terminal_429_cannot_witness_retry_info_from_a_non_quota_array_item() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|| async {
            (
                StatusCode::TOO_MANY_REQUESTS,
                axum::Json(json!([
                    {"error":{"code":429,"status":"RESOURCE_EXHAUSTED"}},
                    {"error":{"code":503,"status":"UNAVAILABLE","details":[{"@type":"RetryInfo","retryDelay":"90s"}]}}
                ])),
            )
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.app()).await;
    let model = "gemini-4-neon-high";
    let response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":model}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 429);
    assert!(response.headers().contains_key("retry-after"));
    assert_eq!(google_witness(response.headers(), model), None);
}

#[tokio::test]
async fn google_terminal_429_prefers_live_cooldown_over_retained_reset_for_the_same_account() {
    let dispatched = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let (dispatched, release) = (dispatched.clone(), release.clone());
            move |headers: HeaderMap| async move {
                if router::bearer(&headers) == Some("google-a.json") {
                    let body = Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
                    return (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")], body).into_response();
                }
                dispatched.notify_one();
                release.notified().await;
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "60")], "{}").into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.policy.first_byte_timeout_secs = 5;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let send = http.request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").timeout(Duration::from_secs(3)).send();
    tokio::pin!(send);
    tokio::select! {
        seen = tokio::time::timeout(Duration::from_secs(2), dispatched.notified()) => seen.expect("alternate must dispatch"),
        reply = &mut send => panic!("reply before alternate dispatch: {reply:?}"),
    }
    proxy.state.write().await.pool.accounts.get_mut("google-a.json").unwrap().cooldown =
        Some(pool::Cooldown::new(Utc::now() + TimeDelta::seconds(120), false, Utc::now()));
    release.notify_one();
    let response = send.await.unwrap();
    assert_eq!(response.status(), 429);
    let delay: u64 = response.headers()["retry-after"].to_str().unwrap().parse().unwrap();
    assert!((58..=60).contains(&delay), "{delay}");
}

#[tokio::test]
async fn google_in_band_quota_normalizes_when_accounts_are_disabled_during_join() {
    assert_google_in_band_quota_after_accounts_disabled(None, 5).await;
}

#[tokio::test]
async fn google_in_band_quota_keeps_retry_after_when_accounts_are_disabled_during_join() {
    assert_google_in_band_quota_after_accounts_disabled(Some("120"), 120).await;
}

fn assert_google_pool_body(body: &Value, model: &str) {
    let mut detail =
        json!({"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXHAUSTED","domain":"cloudcode-pa.googleapis.com"});
    if !model.is_empty() {
        detail["metadata"] = json!({"model":model});
    }
    assert_eq!(
        *body,
        json!({"error":{"code":429,"message":"all eligible accounts are rate limited","status":"RESOURCE_EXHAUSTED",
            "details":[detail]}})
    );
}

fn google_witness(headers: &HeaderMap, model: &str) -> Option<DateTime<Utc>> {
    let header = headers.get(router::POOL_QUOTA_HEADER)?.to_str().unwrap();
    let (retry_at, wire_model) = header.strip_prefix("v1;retry_at=").unwrap().split_once(";wire_model=").unwrap();
    assert_eq!(wire_model, model);
    assert!(retry_at.ends_with('Z') && !retry_at.contains('.'));
    Some(retry_at.parse().unwrap())
}

async fn assert_google_in_band_quota_after_accounts_disabled(retry_after: Option<&'static str>, expected_delay: u64) {
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let release = release.clone();
            move |headers: HeaderMap| {
                let release = release.clone();
                async move {
                    if router::bearer(&headers) == Some("google-b.json") {
                        let mut response = axum::Json(json!({"error":{"code":8}})).into_response();
                        if let Some(value) = retry_after {
                            response.headers_mut().insert("retry-after", axum::http::HeaderValue::from_static(value));
                        }
                        return response;
                    }
                    let body = Body::from_stream(futures_util::stream::once(async move {
                        release.notified().await;
                        Ok::<_, std::io::Error>("{}")
                    }));
                    (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")], body).into_response()
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.first_byte_timeout_secs = 5;
        state.pool.policy.failover_cooldown_secs = 180;
    }
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let send = http
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-4-neon-high"}))
        .timeout(Duration::from_secs(6))
        .send();
    let started = Instant::now();
    tokio::pin!(send);
    let decoded = async {
        while proxy.state.read().await.pool.accounts["google-b.json"].quota_limited_until(Utc::now(), "gemini-4-neon-high").is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        seen = tokio::time::timeout(Duration::from_secs(2), decoded) => seen.expect("alternate must record its decoded quota error"),
        reply = &mut send => panic!("reply before releasing the earlier body: {reply:?}"),
    }
    {
        let mut state = proxy.state.write().await;
        for account in state.pool.accounts.values_mut().filter(|a| a.lane == Lane::Google) {
            account.disabled = true;
        }
    }
    release.notify_one();
    let response = send.await.unwrap();
    assert_eq!(response.status(), 429);
    let delay: u64 = response.headers()["retry-after"].to_str().unwrap().parse().unwrap();
    let elapsed_with_rounding = started.elapsed().as_secs() + 1;
    assert!((expected_delay.saturating_sub(elapsed_with_rounding)..=expected_delay).contains(&delay), "{delay}");
    assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    assert_google_pool_body(&response.json().await.unwrap(), "gemini-4-neon-high");
}

#[tokio::test]
async fn google_in_band_quota_normalizes_after_pending_reader_outlasts_its_deadline() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|headers: HeaderMap| async move {
            if router::bearer(&headers) == Some("google-a.json") {
                let body = Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")], body).into_response()
            } else {
                axum::Json(json!({"error":{"code":8}})).into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.first_byte_timeout_secs = 3;
        state.pool.policy.failover_cooldown_secs = 1;
        state.pool.policy.near_reset_wait_secs = 0;
    }
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .timeout(Duration::from_secs(5))
        .json(&json!({"model":"gemini-4-neon-high"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 429);
    assert_eq!(response.headers()["retry-after"], "5");
    assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    assert_google_pool_body(&response.json().await.unwrap(), "gemini-4-neon-high");
    let spool = proxy.activity.lock().await;
    let state = proxy.state.read().await;
    assert_eq!(spool.back().unwrap().attempts.len(), 2);
    assert!(state.pool.next_reset(&AccountFilter::shared(Lane::Google, "gemini-4-neon-high", None), Utc::now()).is_none());
}

#[tokio::test]
async fn google_terminal_429_waits_for_earlier_body_without_delaying_alternate_dispatch() {
    let release = Arc::new(Notify::new());
    let dispatched = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let (release, dispatched) = (release.clone(), dispatched.clone());
            move |headers: HeaderMap| async move {
                if router::bearer(&headers) == Some("google-b.json") {
                    dispatched.notify_one();
                    return (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "40")], "{}").into_response();
                }
                let body = futures_util::stream::once(async move {
                    release.notified().await;
                    Ok::<_, std::io::Error>(r#"{"error":{"details":[{"@type":"google.rpc.RetryInfo","retryDelay":"120s"}]}}"#)
                });
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")], Body::from_stream(body)).into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.policy.first_byte_timeout_secs = 4;
    let server = serve(proxy.app()).await;
    let http = Http::new(&server);
    let send = http.request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").timeout(Duration::from_secs(3)).send();
    tokio::pin!(send);
    tokio::select! {
        seen = tokio::time::timeout(Duration::from_secs(2), dispatched.notified()) => seen.expect("alternate must dispatch while the earlier body is stalled"),
        reply = &mut send => panic!("reply before alternate dispatch: {reply:?}"),
    }
    assert!(tokio::time::timeout(Duration::from_millis(150), &mut send).await.is_err());
    release.notify_one();
    let res = send.await.unwrap();
    assert_eq!(res.status(), 429);
    let delay: u64 = res.headers()["retry-after"].to_str().unwrap().parse().unwrap();
    assert!((35..=40).contains(&delay), "{delay}");
}

#[tokio::test]
async fn google_terminal_429_does_not_wait_for_a_stalled_reader_with_a_later_reset() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|headers: HeaderMap| async move {
            if router::bearer(&headers) == Some("google-a.json") {
                let body = Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "120")], body).into_response()
            } else {
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "40")], "{}").into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.policy.first_byte_timeout_secs = 6;
    let server = serve(proxy.app()).await;
    let model = "gemini-4-neon-high";
    let res = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":model}))
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 429);
    let delay: u64 = res.headers()["retry-after"].to_str().unwrap().parse().unwrap();
    assert!((35..=40).contains(&delay), "{delay}");
    let witness = google_witness(res.headers(), model).unwrap();
    assert!((37..=40).contains(&(witness - Utc::now()).num_seconds()));
}

#[tokio::test]
async fn google_failover_reads_delayed_429_body_and_extends_cooldown_once() {
    check_delayed_google_429(false).await;
}

#[tokio::test]
async fn google_failover_does_not_attest_a_delayed_billing_error() {
    check_delayed_google_429(true).await;
}

#[tokio::test]
async fn google_unusable_reset_header_rejects_immediate_and_delayed_body_proof() {
    for (reset, retry_after, delayed) in [("0", false, true), ("0", false, false), ("invalid", false, false), ("0", true, false)] {
        let mock = serve(Router::new().route(
            "/v1internal:generateContent",
            post(move || async move {
                let json = r#"{"error":{"details":[{"@type":"RetryInfo","retryDelay":"60s"}]}}"#;
                let body = if delayed {
                    Body::from_stream(futures_util::stream::once(async move {
                        tokio::time::sleep(Duration::from_millis(450)).await;
                        Ok::<_, std::io::Error>(json)
                    }))
                } else {
                    Body::from(json)
                };
                let mut response = (StatusCode::TOO_MANY_REQUESTS, [("x-ratelimit-reset", reset)], body).into_response();
                if retry_after {
                    response.headers_mut().insert("retry-after", axum::http::HeaderValue::from_static("30"));
                }
                response
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        proxy.state.write().await.pool.accounts.remove("google-b.json");
        let server = serve(proxy.clone().app()).await;
        let response = Http::new(&server)
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-neon"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER), "reset={reset}, retry_after={retry_after}, delayed={delayed}");
        let delay: u64 = response.headers()["retry-after"].to_str().unwrap().parse().unwrap();
        assert!((55..=60).contains(&delay), "{delay}");
        let state = proxy.state.read().await;
        assert!(!state.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].verified_reset);
    }
}

#[tokio::test]
async fn google_billing_error_array_quarantines_without_quota_proof() {
    check_google_error_array_quarantine(
        json!([{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[
            {"@type":"google.rpc.ErrorInfo","reason":"BILLING_DISABLED"},
            {"@type":"google.rpc.RetryInfo","retryDelay":"60s"}
        ]}}]),
        AccountErrorKind::BillingRequired,
        "BILLING_DISABLED",
    )
    .await;
}

#[tokio::test]
async fn google_permission_error_array_quarantines_without_quota_proof() {
    check_google_error_array_quarantine(
        json!([{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Permission denied","details":[
            {"@type":"google.rpc.ErrorInfo","reason":"SERVICE_DISABLED"}
        ]}}]),
        AccountErrorKind::PermissionDenied,
        "SERVICE_DISABLED",
    )
    .await;
}

#[tokio::test]
async fn codex_missing_scope_403_reaches_the_client_without_quarantining_the_pool() {
    let reply = json!({"error":{"message":"You have insufficient permissions for this operation. Missing scopes: api.model.read.","type":"invalid_request_error"}});
    let upstream = reply.clone();
    let mock = serve(Router::new().route("/v1/models", get(move || async move { (StatusCode::FORBIDDEN, axum::Json(upstream)) }))).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    for name in ["codex-a.json", "codex-b.json"] {
        let credential = json!({"type":"codex","access_token":name,"account_id":name});
        proxy.state.write().await.pool.insert(pool::parse_credentials(name, &credential, true).unwrap());
    }
    let server = serve(proxy.clone().app()).await;
    let res = Http::new(&server)
        .request("GET", "/v1/models")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gpt-fixture"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    assert_eq!(res.json::<Value>().await.unwrap(), reply);
    let state = proxy.state.read().await;
    assert!(state.pool.accounts.values().all(|a| a.last_error.is_none()));
    drop(state);
    let spool = proxy.activity.lock().await;
    assert_eq!(spool.back().unwrap().attempts.len(), 1);
}

#[tokio::test]
async fn google_request_scoped_403_reaches_the_client_without_quarantining_the_pool() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|axum::Json(body): axum::Json<Value>| async move { (StatusCode::FORBIDDEN, axum::Json(body["reply"].clone())) }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    for reply in [
        json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"The caller does not have permission"}}),
        json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"You do not have a valid license of this product.","details":[
            {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"SUBSCRIPTION_REQUIRED"}
        ]}}),
    ] {
        let res = http
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-neon","reply":reply}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        assert_eq!(res.json::<Value>().await.unwrap(), reply);
        let state = proxy.state.read().await;
        assert!(state.pool.accounts.values().all(|a| a.last_error.is_none()), "{reply}");
        drop(state);
        let spool = proxy.activity.lock().await;
        assert_eq!(spool.back().unwrap().attempts.len(), 1, "{reply}");
    }
}

async fn check_google_error_array_quarantine(body: Value, kind: AccountErrorKind, provider_code: &str) {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(move || async move { (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "60")], axum::Json(body)) }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.remove("google-b.json");
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-neon"}))
        .send()
        .await
        .unwrap();
    assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER));
    let state = proxy.state.read().await;
    let account = &state.pool.accounts["google-a.json"];
    let error = account.last_error.as_ref().unwrap();
    assert_eq!(error.kind, kind);
    assert_eq!(error.provider_code.as_deref(), Some(provider_code));
    assert!(account.quarantined(Utc::now()));
    assert!(account.scoped_cooldowns.is_empty() && account.cooldown.is_none());
    drop(state);
    tokio::time::timeout(Duration::from_secs(1), proxy.hub_sync_notify.notified()).await.unwrap();
}

async fn check_delayed_google_429(billing: bool) {
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let release = release.clone();
            move |headers: HeaderMap| {
                let release = release.clone();
                async move {
                    if router::bearer(&headers) == Some("google-b.json") {
                        return "alternate".into_response();
                    }
                    let body = futures_util::stream::once(async move {
                        release.notified().await;
                        let body = if billing {
                            r#"{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[{"@type":"google.rpc.ErrorInfo","reason":"BILLING_DISABLED"},{"@type":"google.rpc.RetryInfo","retryDelay":"120s"}]}}"#
                        } else {
                            r#"{"error":{"details":[{"@type":"google.rpc.RetryInfo","retryDelay":"120s"}]}}"#
                        };
                        Ok::<_, std::io::Error>(body)
                    });
                    (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")], Body::from_stream(body)).into_response()
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.policy.first_byte_timeout_secs = 4;
    let server = serve(proxy.clone().app()).await;
    let res = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .timeout(Duration::from_secs(3))
        .json(&json!({"model":"gemini-4-neon-high"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.text().await.unwrap(), "alternate");
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            {
                let state = proxy.state.read().await;
                let failed = &state.pool.accounts["google-a.json"];
                if billing && failed.last_error.as_ref().is_some_and(|err| err.kind == AccountErrorKind::BillingRequired) {
                    assert!(failed.quarantined(Utc::now()));
                    assert!(failed.scoped_cooldowns.is_empty());
                    assert_eq!(failed.failure, 1);
                    break;
                }
                if let Some(cooldown) = failed.scoped_cooldowns.get("gemini").filter(|c| c.until > Utc::now() + TimeDelta::seconds(115)) {
                    assert!(!billing, "a billing error must not establish quota timing");
                    assert!(cooldown.verified_reset);
                    assert_eq!(failed.failure, 1);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the delayed 429 body must settle");
}

#[tokio::test]
async fn blocking_provider_errors_fail_over_but_client_errors_and_sse_are_not_replayed() {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    let calls = Arc::new(AtomicUsize::new(0));
    let alternate_calls = calls.clone();
    let mock = serve(
        Router::new()
            .route(
                "/v1/messages",
                post(move |headers: HeaderMap, body: axum::Json<Value>| {
                    let alternate_calls = alternate_calls.clone();
                    async move {
                        if router::bearer(&headers) == Some("upstream-fixture-b") {
                            alternate_calls.fetch_add(1, Relaxed);
                            return "alternate".into_response();
                        }
                        match body["case"].as_str() {
                            Some("billing") => (
                                StatusCode::BAD_REQUEST,
                                axum::Json(json!({
                                    "type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low"}
                                })),
                            )
                                .into_response(),
                            Some("permission") => {
                                (StatusCode::FORBIDDEN, axum::Json(json!({"error":{"type":"permission_error"}}))).into_response()
                            }
                            Some("sse") => {
                                let chunks: [&'static [u8]; 4] = [
                                    b"data: before\r\n\r\nevent: err",
                                    b"or\r\ndata: {\"error\":\r\n",
                                    b"data: {\"type\":\"permission_error\",\"message\":\"Access denied, Bearer opaque-test-value https://accounts.google.com/signin?token=private-query\"}}\r\n\r",
                                    b"\ndata: after\n\n",
                                ];
                                let body = Body::from_stream(futures_util::stream::iter(chunks.map(Ok::<_, std::io::Error>)));
                                ([("content-type", "text/event-stream")], body).into_response()
                            }
                            _ => (StatusCode::BAD_REQUEST, Bytes::from_static(b" {\"error\":{\"type\":\"invalid_request_error\"}}\n\xff"))
                                .into_response(),
                        }
                    }
                }),
            )
            .route(
                "/v1/responses",
                post(|headers: HeaderMap| async move {
                    if router::bearer(&headers) == Some("codex-a") {
                        (
                            StatusCode::TOO_MANY_REQUESTS,
                            [("retry-after", "30")],
                            axum::Json(json!({"error":{"code":"insufficient_quota","message":"Check your plan and billing."}})),
                        )
                            .into_response()
                    } else {
                        "alternate".into_response()
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.strategy = FillFirst;
        for (name, token, priority) in [("codex-a.json", "codex-a", 1), ("codex-b.json", "codex-b", 0)] {
            state
                .pool
                .insert(pool::parse_credentials(name, &json!({"type":"codex","access_token":token,"priority":priority}), false).unwrap());
        }
    }
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let claude =
        |case| http.request("POST", "/v1/messages").bearer_auth("inference-fixture").json(&json!({"model":"claude-fixture","case":case}));
    let client_error = claude("client").send().await.unwrap();
    assert_eq!(client_error.status(), StatusCode::BAD_REQUEST);
    assert_eq!(client_error.bytes().await.unwrap().as_ref(), b" {\"error\":{\"type\":\"invalid_request_error\"}}\n\xff");
    {
        let state = proxy.state.read().await;
        assert!(state.pool.accounts["a.json"].last_error.is_none());
        assert_eq!(state.pool.accounts["a.json"].failure, 0);
        drop(state);
        let spool = proxy.activity.lock().await;
        assert_eq!(spool.back().unwrap().attempts.len(), 1);
    }
    for (case, kind) in [("billing", AccountErrorKind::BillingRequired), ("permission", AccountErrorKind::PermissionDenied)] {
        assert_eq!(claude(case).send().await.unwrap().text().await.unwrap(), "alternate");
        let mut state = proxy.state.write().await;
        let a = state.pool.accounts.get_mut("a.json").unwrap();
        assert!(a.quarantined(Utc::now()));
        assert!(a.cooldown.is_none());
        assert_eq!(a.last_error.as_ref().unwrap().kind, kind);
        assert!(a.clear_account_error());
        drop(state);
        let spool = proxy.activity.lock().await;
        assert!(spool.back().unwrap().attempts[0].error_message.is_some());
    }
    let sse = claude("sse").send().await.unwrap();
    assert_eq!(sse.status(), StatusCode::OK);
    let body = sse.text().await.unwrap();
    assert!(body.starts_with("data: before\r\n\r\nevent: error\n"));
    assert!(body.contains("\"type\":\"permission_denied\""));
    assert!(!body.contains("opaque-test-value") && !body.contains("accounts.google.com") && !body.contains("private-query"));
    assert!(!body.contains("data: after"));
    assert_eq!(calls.load(Relaxed), 2);
    {
        let state = proxy.state.read().await;
        let error = state.pool.accounts["a.json"].last_error.as_ref().unwrap();
        assert_eq!((error.kind, error.source), (AccountErrorKind::PermissionDenied, AccountErrorSource::Stream));
        assert!(!error.message.contains("opaque-test-value"));
        drop(state);
        let spool = proxy.activity.lock().await;
        let exchange = spool.back().unwrap();
        assert_eq!(exchange.outcome, "stream_error");
        assert_eq!(exchange.attempts.len(), 1);
        assert!(exchange.attempts[0].error_message.is_some());
    }
    let codex = http.request("POST", "/v1/responses").bearer_auth("inference-fixture").send().await.unwrap();
    assert_eq!(codex.text().await.unwrap(), "alternate");
    let state = proxy.state.read().await;
    let a = &state.pool.accounts["codex-a.json"];
    assert_eq!(a.last_error.as_ref().unwrap().kind, AccountErrorKind::BillingRequired);
    assert!(a.quarantined(Utc::now()) && a.cooldown.is_none());
}

#[tokio::test]
async fn oauth_invalid_grant_records_once_and_fails_over() {
    let mock = serve(
        Router::new()
            .route(
                "/test/google-token",
                post(|| async {
                    (
                        StatusCode::BAD_REQUEST,
                        axum::Json(json!({"error":"invalid_grant","error_description":"Token has been expired or revoked."})),
                    )
                }),
            )
            .route(
                "/v1internal:generateContent",
                post(|headers: HeaderMap| async move {
                    if router::bearer(&headers) == Some("google-b.json") {
                        "alternate".into_response()
                    } else {
                        StatusCode::UNAUTHORIZED.into_response()
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.insert(pool::parse_credentials("google-a.json", &json!({
        "type":"google","access_token":"google-old","refresh_token":"fixture-refresh","client_id":"fixture","client_secret":"fixture-secret"
    }), false).unwrap());
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let response = http
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-neon"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.text().await.unwrap(), "alternate");
    {
        let state = proxy.state.read().await;
        let account = &state.pool.accounts["google-a.json"];
        let err = account.last_error.as_ref().unwrap();
        assert_eq!((err.kind, err.source, err.consecutive_count), (AccountErrorKind::AuthExpired, AccountErrorSource::OAuthRefresh, 1));
        assert_eq!(err.provider_code.as_deref(), Some("invalid_grant"));
        assert!(account.quarantined(Utc::now()));
        drop(state);
        let spool = proxy.activity.lock().await;
        assert!(spool.back().unwrap().attempts[0].error_message.as_deref().unwrap().contains("revoked"));
    }
    for (path, key) in [("/v8/management/credentials", "files"), ("/v8/management/usage/windows", "credentials")] {
        let response: Value = http.management("GET", path, None).await.json().await.unwrap();
        let account = response[key].as_array().unwrap().iter().find(|row| row["id"] == "google-a.json").unwrap();
        assert_eq!(account["last_error"]["kind"], "auth_expired");
        assert_eq!(account["last_error"]["source"], "oauth_refresh");
        assert_eq!(account["status"], "error");
    }
}

#[tokio::test]
async fn repeated_upstream_failures_back_off_only_at_threshold_and_rotation_clears_error() {
    let mock = serve(Router::new().route(
        "/v1/messages",
        post(|headers: HeaderMap| async move {
            if router::bearer(&headers) == Some("upstream-fixture-a") {
                (StatusCode::SERVICE_UNAVAILABLE, "maintenance").into_response()
            } else {
                "ready".into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.strategy = FillFirst;
        state.pool.policy.switch_on_server_error = false;
    }
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let infer = || http.request("POST", "/v1/messages").bearer_auth("inference-fixture").json(&json!({"model":"claude-fixture"}));
    for count in 1..=3 {
        let response = infer().send().await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.text().await.unwrap(), "maintenance");
        let state = proxy.state.read().await;
        let bad = &state.pool.accounts["a.json"];
        assert_eq!(bad.last_error.as_ref().unwrap().consecutive_count, count);
        assert_eq!(bad.quarantined(Utc::now()), count == 3);
        drop(state);
        let spool = proxy.activity.lock().await;
        assert_eq!(spool.back().unwrap().attempts.len(), 1);
    }
    assert_eq!(infer().send().await.unwrap().text().await.unwrap(), "ready");
    let mut state = proxy.state.write().await;
    let old = &state.pool.accounts["a.json"];
    let reloaded = Pool::reload_file(&proxy.config, old).unwrap();
    let quarantine = old.last_error.as_ref().and_then(|error| error.backoff_until);
    state.pool.insert(vec![reloaded]);
    assert_eq!(state.pool.accounts["a.json"].last_error.as_ref().and_then(|error| error.backoff_until), quarantine);
    let rotated = pool::parse_credentials("a.json", &json!({"type":"claude","access_token":"replacement-token"}), false).unwrap();
    state.pool.insert(rotated);
    assert!(state.pool.accounts["a.json"].last_error.is_none());
}

#[tokio::test]
async fn google_ignores_shared_numeric_sessions_and_rebinds_explicit_affinity_on_429() {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    let refreshes = Arc::new(AtomicUsize::new(0));
    let refreshed = Arc::new(Notify::new());
    let mock = serve(
        Router::new()
            .route(
                "/v1internal:streamGenerateContent",
                post(|headers: HeaderMap, axum::Json(raw): axum::Json<Value>| async move {
                    let token = router::bearer(&headers).unwrap();
                    if token == "google-a.json" && raw["limit"] == true {
                        let raw = json!({"error":{"details":[{
                            "@type":"type.googleapis.com/google.rpc.ErrorInfo","metadata":{"quotaResetDelay":"120.5s"}
                        }] }});
                        (StatusCode::TOO_MANY_REQUESTS, axum::Json(raw)).into_response()
                    } else {
                        token.to_owned().into_response()
                    }
                }),
            )
            .route("/v1beta/models/{action}", post(|headers: HeaderMap| async move { router::bearer(&headers).unwrap().to_owned() }))
            .route(
                "/v1internal:retrieveUserQuotaSummary",
                post({
                    let refreshes = refreshes.clone();
                    let refreshed = refreshed.clone();
                    move || {
                        let refreshes = refreshes.clone();
                        let refreshed = refreshed.clone();
                        async move {
                            refreshes.fetch_add(1, Relaxed);
                            refreshed.notify_one();
                            axum::Json(json!({"buckets":[{"bucketId":"gemini-weekly","window":"weekly","remainingFraction":0.8}]}))
                        }
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let send = |header: &str, trajectory: Option<&str>, session_id: Option<&str>, limit| {
        http.request("POST", "/v1internal:streamGenerateContent").bearer_auth("inference-fixture").header("x-session-id", header).json(
            &json!({
                "model":"gemini-4-neon-high", "request":{"session_id":"-3750763034362895579"},
                "trajectoryId":trajectory, "session_id":session_id, "limit":limit
            }),
        )
    };
    const HUGE_NUMERIC: &str = "-999999999999999999999999999";
    for (header, trajectory, session_id, limit, expected) in [
        ("", None, None, false, "google-a.json"),
        ("-3750763034362895579", None, None, false, "google-b.json"),
        (HUGE_NUMERIC, Some("trajectory-a"), None, false, "google-a.json"),
        ("", None, Some("explicit-b"), false, "google-b.json"),
        ("explicit-b", None, None, false, "google-b.json"),
        ("", Some("trajectory-a"), None, true, "google-b.json"),
    ] {
        let res = send(header, trajectory, session_id, limit).send().await.unwrap();
        assert_eq!(res.status(), 200);
        assert_eq!(res.text().await.unwrap(), expected);
    }
    for (model, expected) in [("gemini-4-neon-high", "google-b.json"), ("gemini-4-argon-high", "google-a.json")] {
        let response = http
            .request("POST", &format!("/v1beta/models/{model}:generateContent"))
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-4-neon-high"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.text().await.unwrap(), expected);
    }
    tokio::time::timeout(Duration::from_secs(2), refreshed.notified()).await.unwrap();
    for _ in 0..2 {
        proxy.schedule_usage_refresh("google-a.json".into()).await;
    }
    let state = proxy.state.read().await;
    let a = &state.pool.accounts["google-a.json"];
    assert!(a.cooldown.is_none());
    assert!(a.scoped_cooldowns["gemini"].until > Utc::now() + TimeDelta::seconds(118));
    assert_eq!(state.pool.bound(Lane::Google, "-3750763034362895579"), None);
    assert_eq!(state.pool.bound(Lane::Google, HUGE_NUMERIC), None);
    assert_eq!(state.pool.bound(Lane::Google, "explicit-b"), Some("google-b.json"));
    assert_eq!(state.pool.bound(Lane::Google, "trajectory-a"), Some("google-b.json"));
    assert_eq!(state.usage_refreshes.len(), 1);
    drop(state);
    assert_eq!(proxy.activity.lock().await.back().unwrap().requested_model, "gemini-4-argon-high");
    assert_eq!(refreshes.load(Relaxed), 1);
}

#[tokio::test]
async fn google_terminal_429_uses_the_earliest_pool_reset_from_chunked_upstream_errors() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|headers: HeaderMap| async move {
            let (kind, detail) = if router::bearer(&headers) == Some("google-a.json") {
                ("RetryInfo", json!({"retryDelay":"37s"}))
            } else {
                ("ErrorInfo", json!({"metadata":{"quotaResetDelay":"2h15m3s"}}))
            };
            let mut detail = detail;
            detail["@type"] = json!(format!("type.googleapis.com/google.rpc.{kind}"));
            let body = json!({"error":{"details":[detail]}}).to_string();
            let body = Bytes::from(body);
            let split = body.len() / 2;
            let chunks = [body.slice(..split), body.slice(split..)].map(Ok::<_, std::io::Error>);
            (StatusCode::TOO_MANY_REQUESTS, Body::from_stream(futures_util::stream::iter(chunks)))
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let model = "gemini-4-neon-high";
    let mut witness = None;
    // The first call exhausts the pool on failover; the second cannot pick an account.
    for _ in 0..2 {
        let response = http
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":model}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 429);
        assert_eq!(response.headers()["x-should-retry"], "false");
        let retry_after: u64 = response.headers()["retry-after"].to_str().unwrap().parse().unwrap();
        assert!((34..=37).contains(&retry_after), "{retry_after}");
        let retry_at = google_witness(response.headers(), model).unwrap();
        assert!((34..=37).contains(&(retry_at - Utc::now()).num_seconds()));
        assert_eq!(*witness.get_or_insert(retry_at), retry_at);
        assert_google_pool_body(&response.json::<Value>().await.unwrap(), model);
    }
    let spool = proxy.activity.lock().await;
    let state = proxy.state.read().await;
    let final_exchange = spool.back().unwrap();
    assert_eq!(final_exchange.outcome, "rate_limited");
    assert!(final_exchange.attempts.is_empty());
    assert_eq!(spool[0].attempts.iter().map(|a| a.status_code).collect::<Vec<_>>(), [Some(429), Some(429)]);
    assert!(witness.unwrap() >= state.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].until);
    assert!(state.pool.accounts["google-b.json"].scoped_cooldowns["gemini"].until > Utc::now() + TimeDelta::hours(2));
}

#[tokio::test]
async fn google_terminal_429_omits_unverified_witness_but_keeps_retry_after() {
    let oversized = " ".repeat(65 * 1024);
    for (header, values, body, delay) in [
        ("retry-after", &["9999999"][..], "{}", 604_800),
        ("retry-after", &["+60"][..], r#"{"error":{"details":[{"@type":"RetryInfo","retryDelay":"90s"}]}}"#, 90),
        ("retry-after", &["invalid"][..], r#"{"error":{"details":[{"@type":"RetryInfo","retryDelay":"90s"}]}}"#, 90),
        ("retry-after", &["30", "60"][..], r#"{"error":{"details":[{"@type":"RetryInfo","retryDelay":"90s"}]}}"#, 90),
        ("x-ratelimit-reset-unknown", &["90"][..], "{}", 90),
        ("retry-after", &["60"][..], r#"{"error":{"details":[{"@type":"RetryInfo","retryDelay":"0s"}]}}"#, 60),
        ("retry-after", &["60"][..], r#"{"error":{"details":[{"@type":"RetryInfo","retryDelay":"invalid"}]}}"#, 60),
        ("retry-after", &["60"][..], "{\"error\":", 60),
        ("retry-after", &["60"][..], oversized.as_str(), 60),
    ] {
        let body = Bytes::copy_from_slice(body.as_bytes());
        let mock = serve(Router::new().route(
            "/v1internal:generateContent",
            post(move || {
                let body = body.clone();
                async move {
                    let mut response = (StatusCode::TOO_MANY_REQUESTS, body).into_response();
                    for value in values {
                        response.headers_mut().append(header, axum::http::HeaderValue::from_static(value));
                    }
                    response
                }
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        let http_server = serve(proxy.app()).await;
        let http = Http::new(&http_server);
        let response = http
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-neon"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 429);
        assert_eq!(response.headers()["x-should-retry"], "false");
        assert!(!response.headers().contains_key(router::POOL_QUOTA_HEADER), "{header}: {values:?}");
        let retry_after: u64 = response.headers()["retry-after"].to_str().unwrap().parse().unwrap();
        assert!((delay - 5..=delay).contains(&retry_after), "{retry_after}");
        let body = response.json::<Value>().await.unwrap();
        assert_eq!(body["error"]["status"], "RESOURCE_EXHAUSTED");
        assert_eq!(body["error"]["details"][0]["reason"], "QUOTA_EXHAUSTED");
    }
}

#[tokio::test]
async fn google_routing_witness_and_usage_windows_share_model_validation() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let until = Utc::now() + TimeDelta::minutes(2);
    for account in proxy.state.write().await.pool.accounts.values_mut().filter(|a| a.lane == Lane::Google) {
        account.cooldown = Some(pool::Cooldown::new(until, true, Utc::now()));
    }
    let server = serve(proxy.app()).await;
    let http = Http::new(&server);
    for (model, query, valid) in [
        ("x?y", "x%3Fy", false),
        ("x;y", "x%3By", false),
        ("x y", "x%20y", false),
        ("x\ny", "x%0Ay", false),
        (&"x".repeat(193), &"x".repeat(193), false),
        (&"x".repeat(192), &"x".repeat(192), true),
    ] {
        let response = http
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":model}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 429);
        assert_eq!(response.headers().contains_key("x-fleetix-pool-quota"), valid, "{model:?}");
        let diagnostic = format!("/v8/management/usage/windows?lane=google&model={query}");
        assert_eq!(http.management("GET", &diagnostic, None).await.status(), if valid { 200 } else { 400 }, "{model:?}");
    }
}

#[test]
fn cached_quota_reset_cannot_be_verified_before_it_was_observed() {
    use integrations::providers::antigravity::parse_antigravity_summary;
    let mut pool = Pool::default();
    let mut accounts = pool::parse_credentials("a.json", &json!({"type":"google","access_token":"fixture"}), false).unwrap();
    let now = Utc::now();
    let observed = now + TimeDelta::seconds(60);
    let reset = now + TimeDelta::minutes(10);
    accounts[0].windows =
        parse_antigravity_summary(&json!({"buckets":[{"bucketId":"gemini-5h","remainingFraction":0.0,"resetTime":reset}]}), observed);
    pool.insert(accounts);
    assert_eq!(pool.next_reset(&AccountFilter::shared(Lane::Google, "gemini-neon", None), now), Some(reset));
    assert_eq!(pool.verified_google_reset_at("gemini-neon", None, now), None);
    assert_eq!(pool.verified_google_reset_at("gemini-neon", None, observed), Some(reset));
}

#[test]
fn duplicate_quota_reset_headers_only_set_legacy_backoff() {
    let now = Utc::now();
    let epoch = |seconds: i64| (now.timestamp() + seconds).to_string();
    for (lane, name, first, second, until) in [
        (Lane::Google, "retry-after", "60".into(), "600".into(), now + TimeDelta::seconds(60)),
        (Lane::Google, "x-ratelimit-reset", "60".into(), "600".into(), now + TimeDelta::seconds(600)),
        (Lane::Codex, "x-codex-primary-reset-at", epoch(60), epoch(600), DateTime::from_timestamp(now.timestamp() + 60, 0).unwrap()),
        (
            Lane::Claude,
            "anthropic-ratelimit-unified-reset",
            epoch(60),
            epoch(600),
            DateTime::from_timestamp(now.timestamp() + 600, 0).unwrap(),
        ),
    ] {
        let mut headers = HeaderMap::new();
        headers.append(name, first.parse().unwrap());
        assert!(router::header_cooldown(lane, &headers, now).unwrap().verified_reset);
        headers.append(name, second.parse().unwrap());
        let cooldown = router::header_cooldown(lane, &headers, now).unwrap();
        assert_eq!(cooldown.until, until);
        assert!(!cooldown.verified_reset, "{name}");
    }
}

#[test]
fn cached_quota_reset_must_be_in_range_when_observed() {
    use integrations::providers::antigravity::parse_antigravity_summary;
    let mut pool = Pool::default();
    pool.insert(pool::parse_credentials("a.json", &json!({"type":"google","access_token":"fixture"}), false).unwrap());
    let observed_at = Utc::now();
    let resets_at = observed_at + TimeDelta::days(8);
    let now = observed_at + TimeDelta::days(1);
    let model = "gemini-neon";
    let a = pool.accounts.get_mut("a.json").unwrap();
    a.windows = parse_antigravity_summary(
        &json!({"buckets":[{"bucketId":"gemini-5h","remainingFraction":0.0,"resetTime":resets_at}]}),
        observed_at,
    );
    assert_eq!(a.quota_limited_until(now, model), Some(resets_at));
    assert_eq!(pool.verified_google_reset_at(model, None, now), None);

    pool.accounts.get_mut("a.json").unwrap().windows[0].observed_at = Some(now);
    assert_eq!(pool.verified_google_reset_at(model, None, now), Some(resets_at));
}

#[test]
fn quota_decisions_agree_at_the_expiration_boundary() {
    let mut pool = Pool::default();
    pool.insert(pool::parse_credentials("a.json", &json!({"type":"google","access_token":"fixture"}), false).unwrap());
    let until = "2026-11-23T12:00:01Z".parse::<DateTime<Utc>>().unwrap();
    pool.accounts.get_mut("a.json").unwrap().cooldown = Some(pool::Cooldown::new(until, true, until - TimeDelta::seconds(1)));
    let model = "gemini-neon";
    for (now, reset) in [(until - TimeDelta::nanoseconds(1), Some(until)), (until, None)] {
        assert_eq!(pool.pick(Lane::Google, (None, None), model, None, &[], now).is_none(), reset.is_some());
        let accounts = AccountFilter::shared(Lane::Google, model, None);
        assert_eq!(pool.next_reset(&accounts, now), reset);
        assert_eq!(pool.all_quota_limited(&accounts, now), reset.is_some());
        assert_eq!(pool.verified_google_reset_at(model, None, now), reset);
    }
}

#[test]
fn dropped_google_quota_readers_release_only_their_own_scope() {
    let mut pool = Pool::default();
    pool.insert(pool::parse_credentials("a.json", &json!({"type":"google","access_token":"fixture"}), false).unwrap());
    let now = Utc::now();
    let until = now + TimeDelta::seconds(90);
    let header = pool::Cooldown::new(now + TimeDelta::seconds(10), true, now);
    let model = "gemini-neon";
    let other = "gemini-argon";
    let a = pool.accounts.get_mut("a.json").unwrap();
    a.cooldown = Some(pool::Cooldown::new(until, true, now));
    let scoped = a.begin_google_quota_read(model, Some(header), None, now);
    let global = a.begin_google_quota_read("", None, None, now);

    assert_eq!(pool.verified_google_reset_at(other, None, now), None);
    drop(global);
    assert_eq!(pool.verified_google_reset_at(other, None, now), Some(until));
    assert_eq!(pool.verified_google_reset_at(model, None, header.until), None);
    drop(scoped);
    assert_eq!(pool.verified_google_reset_at(model, None, now), None, "cancelled header stays unverified until expiry");
    assert_eq!(pool.verified_google_reset_at(model, None, header.until), Some(until));
}

#[test]
fn failed_google_quota_read_blocks_witness_until_its_own_deadline() {
    let mut pool = Pool::default();
    pool.insert(pool::parse_credentials("a.json", &json!({"type":"google","access_token":"fixture"}), false).unwrap());
    let now = Utc::now();
    let model = "gemini-neon";
    let reset = now + TimeDelta::seconds(90);
    let failed_until = now + TimeDelta::seconds(10);
    let account = pool.accounts.get_mut("a.json").unwrap();
    account.scoped_cooldowns.insert("gemini".into(), pool::Cooldown::new(reset, true, now));
    let reader = account.begin_google_quota_read(model, None, None, now);
    assert!(account.finish_google_quota_read(&reader, Some(failed_until)));

    assert_eq!(pool.next_reset(&AccountFilter::shared(Lane::Google, model, None), now), Some(reset));
    assert_eq!(pool.verified_google_reset_at(model, None, now), None);
    // The reader is still in scope, but it must no longer count as running.
    assert_eq!(pool.verified_google_reset_at(model, None, failed_until), Some(reset));

    let account = pool.accounts.get_mut("a.json").unwrap();
    account.clear_quota_cooldowns();
    account.scoped_cooldowns.insert("gemini".into(), pool::Cooldown::new(reset, true, now));
    assert_eq!(pool.verified_google_reset_at(model, None, now), Some(reset));
}

#[test]
fn verified_google_resets_require_complete_model_scoped_timing() {
    use contracts::providers::{ApiKeyOrder, QuotaUnit, QuotaWindowKind};
    use integrations::providers::antigravity::parse_antigravity_summary;
    use pool::Cooldown;
    let mut pool = Pool::default();
    let now = Utc::now();
    let at = |mins| now + TimeDelta::minutes(mins);
    let verified = |mins| Cooldown::new(at(mins), true, now);
    let accounts = |name| pool::parse_credentials(name, &json!({"type":"google","access_token":name}), false).unwrap();
    for name in ["a.json", "b.json", "disabled.json", "zero.json", "unsupported.json"] {
        pool.insert(accounts(name));
    }
    pool.insert(pool::parse_credentials("key.json", &json!({"type":"google","key":"fixture-key"}), false).unwrap());
    pool.policy.api_key_order = ApiKeyOrder::SubscriptionsOnly;
    pool.accounts.get_mut("disabled.json").unwrap().disabled = true;
    pool.accounts.get_mut("zero.json").unwrap().weight = 0;
    pool.accounts.get_mut("unsupported.json").unwrap().models = vec!["other".into()];
    let a = pool.accounts.get_mut("a.json").unwrap();
    a.cooldown = Some(verified(10));
    a.scoped_cooldowns = [("gemini", 30), ("gemini-argon", 15), ("3p", 40)].map(|(scope, mins)| (scope.into(), verified(mins))).into();
    let b = pool.accounts.get_mut("b.json").unwrap();
    b.cooldown = Some(verified(20));
    let mut transient = route_auth_error(now);
    transient.kind = AccountErrorKind::UpstreamUnavailable;
    b.last_error = Some(transient); // Expired transient backoff is not a blocker.

    let next = |pool: &Pool, model| pool.verified_google_reset_at(model, None, now);
    const MODEL: &str = "gemini-neon";
    assert_eq!(next(&pool, MODEL), Some(at(20)));
    assert_eq!(next(&pool, "gemini-argon"), Some(at(15)));
    assert_eq!(next(&pool, "gpt-fixture"), Some(at(20)));
    for invalid in ["", " ", " model", "x\tmodel", "x;model", "x\u{7f}", "modèle"] {
        assert_eq!(next(&pool, invalid), None, "{invalid:?}");
    }
    let b = pool.accounts.get_mut("b.json").unwrap();
    b.last_error = Some(route_auth_error(at(1)));
    assert_eq!(next(&pool, MODEL), Some(at(30)));
    assert_eq!(next(&pool, "claude-fixture"), Some(at(40)));

    let windows = |reset: Option<DateTime<Utc>>| {
        parse_antigravity_summary(&json!({"buckets":[{"bucketId":"gemini-5h", "remainingFraction":0.0, "resetTime":reset}]}), now)
    };
    for (reset, expected) in [(Some(at(35)), Some(at(35))), (None, None), (Some(now + TimeDelta::days(8)), None), (Some(now), Some(at(30)))]
    {
        let a = pool.accounts.get_mut("a.json").unwrap();
        a.windows = windows(reset);
        assert_eq!(a.windows.len(), 1);
        assert_eq!(next(&pool, MODEL), expected, "{reset:?}");
    }
    let a = pool.accounts.get_mut("a.json").unwrap();
    a.windows = windows(None);
    let mut spend = a.windows[0].clone();
    spend.kind = QuotaWindowKind::Spend;
    a.windows[0].unit = QuotaUnit::Credits;
    a.windows.push(spend);
    assert_eq!(next(&pool, MODEL), Some(at(30)));
    let a = pool.accounts.get_mut("a.json").unwrap();
    a.windows.clear();
    a.cooldown = Some(Cooldown { verified_reset: false, ..verified(10) });
    let b = pool.accounts.get_mut("b.json").unwrap();
    b.last_error = None;
    assert_eq!(next(&pool, MODEL), Some(at(20)));
    let b = pool.accounts.get_mut("b.json").unwrap();
    b.cooldown = None;
    assert_eq!(next(&pool, MODEL), None); // B already usable.
}

#[tokio::test]
async fn google_quarantine_excludes_eligibility_and_quota_witnesses() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let now = Utc::now();
    let model = "gemini-neon";
    let cooldown = |minutes| pool::Cooldown::new(now + TimeDelta::minutes(minutes), true, now);
    for kind in [AccountErrorKind::VerificationRequired, AccountErrorKind::UpstreamUnavailable] {
        let mut error = local_error(kind, AccountErrorSource::Inference, "private fixture error");
        error.backoff_until = Some(now + TimeDelta::minutes(1));
        for (a_quota, b_quota, expected) in [
            (None, Some(cooldown(10)), Some(cooldown(10).until)),
            (Some(cooldown(5)), Some(cooldown(10)), Some(cooldown(10).until)),
            (Some(cooldown(5)), None, None),
        ] {
            let (auth_index, eligible) = {
                let mut state = proxy.state.write().await;
                let pool = &mut state.pool;
                let a = pool.accounts.get_mut("google-a.json").unwrap();
                a.last_error = Some(error.clone());
                a.cooldown = a_quota;
                assert!(!a.eligible(now, model));
                let index = a.auth_index.clone();
                pool.accounts.get_mut("google-b.json").unwrap().cooldown = b_quota;
                assert_eq!(pool.verified_google_reset_at(model, None, now), expected, "{kind:?}");
                (index, usize::from(b_quota.is_none()))
            };
            let path = format!("/v8/management/usage/windows?lane=google&model={model}");
            let response: Value = http.management("GET", &path, None).await.json().await.unwrap();
            let diagnostic = &response["model_eligibility"];
            assert_eq!(diagnostic["verified_next_reset_at"], json!(expected), "{kind:?}");
            assert_eq!(diagnostic["eligible_accounts"], eligible, "{kind:?}");
            let a = diagnostic["accounts"].as_array().unwrap().iter().find(|a| a["auth_index"] == auth_index).unwrap();
            let reasons = if a_quota.is_some() { json!(["quarantined", "global_cooldown"]) } else { json!(["quarantined"]) };
            assert_eq!(a["exclusion_reasons"], reasons, "{kind:?}");
        }
    }
}

#[test]
fn invalid_duplicate_retry_after_preserves_fallback_delay_without_proof() {
    let now = Utc::now();
    let mut headers = reqwest::header::HeaderMap::new();
    headers.append("retry-after", "invalid".parse().unwrap());
    headers.append("retry-after", "600".parse().unwrap());
    headers.insert("x-ratelimit-reset", "60".parse().unwrap());
    assert_eq!(router::header_cooldown(Lane::Google, &headers, now), Some(pool::Cooldown::new(now + TimeDelta::seconds(60), false, now)),);
}

#[test]
fn cooldown_provenance_rejects_fallback_clamped_and_invalid_hints_and_survives_only_same_credential() {
    use pool::Cooldown;
    let now = DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap();
    let hint = |name, value: &str| {
        let headers = HeaderMap::from_iter([(axum::http::HeaderName::from_static(name), value.parse().unwrap())]);
        router::header_cooldown(Lane::Google, &headers, now)
    };
    let second = TimeDelta::seconds(1);
    for (value, until, expected) in [
        ("1s", now + second, true),
        ("7d", now + TimeDelta::days(7), true),
        ("7d1ms", now + TimeDelta::days(7), false),
        ("999ms", now + second, false),
        ("0", now + second, false),
        (&(now - second).to_rfc3339(), now + second, false),
        (&(now + TimeDelta::days(8)).to_rfc3339(), now + TimeDelta::days(7), false),
    ] {
        assert_eq!(hint("x-ratelimit-reset", value), Some(Cooldown::new(until, expected, now)), "{value}");
    }
    assert_eq!(hint("x-ratelimit-reset", "invalid"), None);
    let until = now + TimeDelta::minutes(1);
    for (name, value, verified_reset) in [
        ("x-ratelimit-reset-requests", "60s", true),
        ("x-ratelimit-reset-requests", "60", false),
        ("x-ratelimit-reset", "60.s", false),
        ("retry-after", &until.format("%a, %d %b %Y %H:%M:%S GMT").to_string(), true),
        ("retry-after", &until.to_rfc2822(), false),
    ] {
        assert_eq!(hint(name, value), Some(Cooldown::new(until, verified_reset, now)), "{name}: {value}");
    }
    let body = |delay| json!({"error":{"details":[{"@type":"RetryInfo","retryDelay":delay}]}}).to_string();
    let parse = |body: &str| router::body_cooldown(Lane::Google, body.as_bytes(), 25, now);
    let valid = parse(&body("25s"));
    let fallback = parse(&body("invalid"));
    assert!(valid.verified_reset);
    assert_eq!(fallback, Cooldown::new(valid.until, false, now));
    assert_eq!(valid.merge(fallback), fallback);
    assert_eq!(fallback.merge(valid), fallback);
    assert_eq!(valid.merge(parse(&body("0s"))), valid);
    assert_eq!(valid.merge(parse(&body("8d"))), Cooldown::new(now + TimeDelta::days(7), false, now));
    assert!(!parse(&body("0.99s")).verified_reset);

    let mut pool = Pool::default();
    let accounts = |token| pool::parse_credentials("a.json", &json!({"type":"google","access_token":token}), false).unwrap();
    pool.insert(accounts("initial"));
    let a = pool.accounts.get_mut("a.json").unwrap();
    a.cooldown = Some(valid);
    a.scoped_cooldowns.insert("gemini".into(), fallback);
    pool.insert(accounts("initial"));
    let a = &pool.accounts["a.json"];
    assert_eq!(a.cooldown, Some(valid));
    assert_eq!(a.scoped_cooldowns["gemini"], fallback);
    assert_eq!(pool.verified_google_reset_at("gemini-neon", None, now), None);
    assert_eq!(pool.verified_google_reset_at("gemini-neon", None, valid.until), None);
    pool.insert(accounts("rotated"));
    assert!(pool.accounts["a.json"].cooldown.is_none());
    assert!(pool.accounts["a.json"].scoped_cooldowns.is_empty());
}

#[test]
fn google_route_replacement_drops_cached_quota_and_cooldowns() {
    use integrations::providers::antigravity::parse_antigravity_summary;
    let now = Utc::now();
    let until = now + TimeDelta::minutes(5);
    let cooldown = pool::Cooldown::new(until, true, Utc::now());
    for (credential, field, before, after) in
        [("access_token", "project_id", "project-a", "project-b"), ("key", "base_url", "https://a.example.test", "https://b.example.test")]
    {
        let mut pool = Pool::default();
        let accounts = |route| {
            let mut raw = json!({"type":"google"});
            raw[credential] = json!("same-token");
            raw[field] = json!(route);
            pool::parse_credentials("a.json", &raw, false).unwrap()
        };
        pool.insert(accounts(before));
        let a = pool.accounts.get_mut("a.json").unwrap();
        a.cooldown = Some(cooldown);
        a.last_error = Some(route_auth_error(until));
        a.scoped_cooldowns.insert("gemini".into(), cooldown);
        a.windows =
            parse_antigravity_summary(&json!({"buckets":[{"bucketId":"gemini-5h","remainingFraction":0.0,"resetTime":until}]}), now);
        pool.insert(accounts(after));
        let a = &pool.accounts["a.json"];
        assert!(a.cooldown.is_none() && a.last_error.is_none(), "{field}");
        assert!(a.scoped_cooldowns.is_empty() && a.windows.is_empty(), "{field}");
    }
}

#[test]
fn google_route_replacement_drops_quarantine_from_reused_account() {
    let mut pool = Pool::default();
    pool.insert(
        pool::parse_credentials("a.json", &json!({"type":"google","access_token":"fixture","project_id":"project-a"}), false).unwrap(),
    );
    let a = pool.accounts.get_mut("a.json").unwrap();
    seed_old_google_route(a);
    a.last_error.as_mut().unwrap().kind = AccountErrorKind::VerificationRequired;
    let mut replacement = a.clone();
    pool.insert(vec![replacement.clone()]);
    assert!(pool.accounts["a.json"].quarantined(Utc::now()));

    replacement.project = Some("project-b".into());
    pool.insert(vec![replacement]);
    let a = &pool.accounts["a.json"];
    assert_eq!(a.project.as_deref(), Some("project-b"));
    assert_google_route_cleared(a);
    assert!(a.eligible(Utc::now(), "gemini-neon"));
}

#[tokio::test]
async fn google_in_flight_429_does_not_write_to_a_replaced_route() {
    for replace_project in [true, false] {
        let source = Arc::new(std::sync::OnceLock::<Arc<Proxy>>::new());
        let mock = serve(Router::new().route(
            "/v1internal:generateContent",
            post({
                let source = source.clone();
                move || {
                    let source = source.clone();
                    async move {
                        let mut state = source.get().unwrap().state.write().await;
                        let mut replacement = state.pool.accounts["google-a.json"].clone();
                        if replace_project {
                            replacement.project = Some("new-project".into());
                        } else {
                            replacement.base = Some(replacement.base.unwrap().join("new").unwrap());
                        }
                        state.pool.insert(vec![replacement]);
                        (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "60")])
                    }
                }
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        {
            let mut state = proxy.state.write().await;
            state.pool.accounts.remove("google-b.json");
            if !replace_project {
                let a = state.pool.accounts.get_mut("google-a.json").unwrap();
                a.api_key = true;
                a.base = Some(mock.0.clone());
            }
        }
        assert!(source.set(proxy.clone()).is_ok());
        let server = serve(proxy.clone().app()).await;
        let response = Http::new(&server)
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-neon"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 429);
        assert!(!response.headers().contains_key("x-fleetix-pool-quota"), "replace_project={replace_project}");
        let state = proxy.state.read().await;
        let a = &state.pool.accounts["google-a.json"];
        assert!(a.scoped_cooldowns.is_empty() && a.cooldown.is_none());
        assert_eq!(a.failure, 0);
    }
}

#[tokio::test]
async fn google_window_starter_preserves_provenance_and_quota_clear_removes_it() {
    use pool::Cooldown;
    let mock = serve(
        Router::new().route("/v1internal:generateContent", post(|| async { (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "300")]) })),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let account = {
        let mut state = proxy.state.write().await;
        let a = state.pool.accounts.get_mut("google-a.json").unwrap();
        a.scoped_cooldowns.insert("3p".into(), Cooldown::new(Utc::now(), true, Utc::now()));
        a.clone()
    };
    let model = "gemini-neon";
    let request = |_: &Account| proxy.http.post(mock.0.join("/v1internal:generateContent").unwrap());
    assert!(router::run_window_start(proxy.clone(), &account, model, request).await.is_err());
    {
        let state = proxy.state.read().await;
        let a = &state.pool.accounts["google-a.json"];
        assert!(!a.scoped_cooldowns.contains_key("3p"));
        assert!(a.scoped_cooldowns["gemini"].verified_reset);
    }
    let server = serve(proxy.clone().app()).await;
    let response =
        Http::new(&server).management("POST", "/v0/management/reset-quota", Some(json!({"auth_index":account.auth_index}))).await;
    assert_eq!(response.status(), 200);
    assert!(proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns.is_empty());
}

#[tokio::test]
async fn google_terminal_429_does_not_attest_cached_window_ttl() {
    use integrations::providers::antigravity::parse_antigravity_summary;
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let now = Utc::now();
    for a in proxy.state.write().await.pool.accounts.values_mut().filter(|a| a.lane == Lane::Google) {
        a.windows = parse_antigravity_summary(&json!({"buckets":[{"bucketId":"gemini-5h","remainingFraction":0.0}]}), now);
    }
    let server = serve(proxy.app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-neon"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 429);
    assert!(!response.headers().contains_key("x-fleetix-pool-quota"));
    let retry_after: u64 = response.headers()["retry-after"].to_str().unwrap().parse().unwrap();
    assert!((3595..=3600).contains(&retry_after), "{retry_after}");
    assert_google_pool_body(&response.json().await.unwrap(), "gemini-neon");
}

#[tokio::test]
async fn a_passthrough_429_preserves_bytes_beyond_the_parse_limit() {
    let source = Arc::new(std::sync::OnceLock::<Arc<Proxy>>::new());
    let body = Bytes::from(vec![b'x'; 70 * 1024]);
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let source = source.clone();
            let body = body.clone();
            move || {
                let source = source.clone();
                let body = body.clone();
                async move {
                    // The credential disappeared while the request was in flight; there is no pool reset.
                    let proxy = source.get().unwrap();
                    proxy.state.write().await.pool.accounts.retain(|_, account| account.lane != Lane::Google);
                    (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "37"), ("x-fleetix-pool-quota", "spoofed")], body)
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    assert!(source.set(proxy.clone()).is_ok());
    let server = serve(proxy.app()).await;
    let response = Http::new(&server).request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").send().await.unwrap();
    assert_eq!(response.status(), 429);
    assert_eq!(response.headers()["retry-after"], "37");
    assert!(!response.headers().contains_key("x-fleetix-pool-quota"));
    assert_eq!(response.bytes().await.unwrap(), body);
}

#[test]
fn cooldown_parsers_prioritize_exhausted_provider_windows() {
    let base = Utc::now();
    let early = DateTime::from_timestamp((base + TimeDelta::minutes(2)).timestamp(), 0).unwrap();
    let late = DateTime::from_timestamp((base + TimeDelta::hours(40)).timestamp(), 0).unwrap();
    let fields = |headers: &[(&'static str, &str)]| -> HeaderMap {
        headers.iter().map(|(name, value)| (axum::http::HeaderName::from_static(name), value.parse().unwrap())).collect()
    };
    assert_eq!(
        router::cooldown(
            Lane::Google,
            &HeaderMap::new(),
            &serde_json::to_vec(&json!({"error":{"details":[{
                "@type":"type.googleapis.com/google.rpc.ErrorInfo","metadata":{"quotaResetTimeStamp":early.to_rfc3339()}
            }]}}))
            .unwrap(),
            5,
        ),
        early
    );
    let early_epoch = early.timestamp().to_string();
    let late_epoch = late.timestamp().to_string();
    for (primary, secondary, expected) in [("10", "100", late), ("100", "10", early), ("10", "20", early)] {
        let headers = fields(&[
            ("x-codex-primary-used-percent", primary),
            ("x-codex-secondary-used-percent", secondary),
            ("x-codex-primary-reset-at", &early_epoch),
            ("x-codex-secondary-reset-at", &late_epoch),
        ]);
        assert_eq!(router::cooldown(Lane::Codex, &headers, b"", 5), expected);
    }
    let mut headers = fields(&[
        ("anthropic-ratelimit-unified-5h-status", "rejected"),
        ("anthropic-ratelimit-unified-5h-reset", &early_epoch),
        ("anthropic-ratelimit-unified-7d-status", "allowed"),
        ("anthropic-ratelimit-unified-7d-reset", &late_epoch),
    ]);
    assert_eq!(router::cooldown(Lane::Claude, &headers, b"", 5), early);
    headers.insert("anthropic-ratelimit-unified-7d-remaining", "0".parse().unwrap());
    assert_eq!(router::cooldown(Lane::Claude, &headers, b"", 5), late);
}

#[test]
fn cooldowns_bound_absolute_and_relative_resets_and_unknown_google_scopes() {
    use std::collections::BTreeSet;
    let scopes = (0..300).map(|n| pool::model_cooldown_scope(Lane::Google, &format!("unknown-{n}")).unwrap()).collect::<BTreeSet<_>>();
    assert_eq!(scopes, BTreeSet::from(["other".to_owned()]));

    let now = Utc::now();
    let distant = now + TimeDelta::days(90);
    let past = now - TimeDelta::seconds(90);
    for (lane, name, value, bound) in [
        (Lane::Google, "retry-after", "9999999".into(), TimeDelta::days(7)),
        (Lane::Google, "retry-after", distant.to_rfc2822(), TimeDelta::days(7)),
        (Lane::Google, "x-ratelimit-reset", distant.to_rfc3339(), TimeDelta::days(7)),
        (Lane::Claude, "anthropic-ratelimit-unified-reset", distant.timestamp().to_string(), TimeDelta::days(7)),
        (Lane::Codex, "x-codex-primary-reset-at", distant.timestamp().to_string(), TimeDelta::days(7)),
        (Lane::Claude, "anthropic-ratelimit-unified-reset", past.timestamp().to_string(), TimeDelta::seconds(1)),
        (Lane::Google, "x-ratelimit-reset", "0s".into(), TimeDelta::seconds(1)),
    ] {
        let headers = HeaderMap::from_iter([(axum::http::HeaderName::from_static(name), value.parse().unwrap())]);
        let at = router::cooldown(lane, &headers, b"", 30);
        assert!(at >= now + bound && at <= Utc::now() + bound, "{name}: {at}");
    }
    let body = json!({"error":{"details":[{"@type":"ErrorInfo","metadata":{"quotaResetTimeStamp":distant}}]}});
    let at = router::cooldown(Lane::Google, &HeaderMap::new(), body.to_string().as_bytes(), 30);
    assert!(at >= now + TimeDelta::days(7) && at <= Utc::now() + TimeDelta::days(7));
}

#[tokio::test]
async fn oauth_file_reload_on_401_retries_once_and_fails_over_to_an_expired_token_reloaded_from_disk() {
    use std::sync::Mutex as SyncMutex;
    let hits = Arc::new(SyncMutex::new(Vec::new()));
    let mock = serve(Router::new().route(
        "/{*endpoint}",
        post({
            let hits = hits.clone();
            move |headers: HeaderMap| {
                let hits = hits.clone();
                async move {
                    let token = router::bearer(&headers).unwrap();
                    hits.lock().unwrap().push(token.to_owned());
                    if token == "b-fresh" {
                        (StatusCode::OK, axum::Json(json!({"ok":true}))).into_response()
                    } else {
                        StatusCode::UNAUTHORIZED.into_response()
                    }
                }
            }
        }),
    ))
    .await;
    for (lane, path) in [(Lane::Claude, "/v1/messages"), (Lane::Codex, "/backend-api/codex/responses")] {
        hits.lock().unwrap().clear();
        let dir = Scratch::new();
        let proxy = fixture(&dir, &mock);
        let credentials = |name: &str, token: &str, expires_at| {
            json!({
                "type":lane.name(), "access_token":token, "refresh_token":format!("refresh-{token}"), "expires_at":expires_at,
                "priority":if name == "a.json" { 10 } else { 0 },
            })
        };
        let at = Utc::now();
        {
            let mut state = proxy.state.write().await;
            state.pool.policy.strategy = SoonestReset;
            state.pool.policy.failover_cooldown_secs = 600;
            for (name, old, fresh, expires) in
                [("a.json", "a-old", "a-refreshed", at + TimeDelta::hours(1)), ("b.json", "b-expired", "b-fresh", at - TimeDelta::hours(1))]
            {
                state.pool.insert(pool::parse_credentials(name, &credentials(name, old, expires), false).unwrap());
                let file = proxy.config.auth_dir.join(name);
                fs::write(file, credentials(name, fresh, at + TimeDelta::hours(1)).to_string()).unwrap();
            }
        }
        let server = serve(proxy.clone().app()).await;
        let response = Http::new(&server)
            .request("POST", path)
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"fixture"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let _ = response.bytes().await.unwrap();
        assert_eq!(&*hits.lock().unwrap(), &["a-old", "a-refreshed", "b-fresh"]);
        let state = proxy.state.read().await;
        let a = &state.pool.accounts["a.json"];
        let until = a.last_error.as_ref().unwrap().backoff_until.unwrap();
        assert!(until > at + TimeDelta::minutes(14) && until <= Utc::now() + TimeDelta::minutes(15));
        assert_eq!(a.last_error.as_ref().unwrap().kind, AccountErrorKind::AuthExpired);
        assert!(a.cooldown.is_none());
        assert!(state.pool.next_reset(&AccountFilter::shared(lane, "fixture", None), Utc::now()).is_none());
        assert_eq!(a.priority, 10);
        assert_eq!(a.access, "a-refreshed");
        assert_eq!(state.pool.accounts["b.json"].access, "b-fresh");
    }
}

#[tokio::test]
async fn codex_reload_rejects_changed_or_missing_enrolled_principal() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let credential = |version, account, user| {
        let claims = json!({"https://api.openai.com/auth":{"chatgpt_account_id":account,"chatgpt_user_id":user},"version":version});
        let token = format!("fixture.{}.unsigned", URL_SAFE_NO_PAD.encode(claims.to_string()));
        json!({"type":"codex","access_token":token})
    };
    let name = "codex.json";
    let accounts = pool::parse_credentials(name, &credential(0, Some("workspace"), Some("user")), false).unwrap();
    let enrolled = accounts[0].clone();
    proxy.state.write().await.pool.insert(accounts);
    for (account, user) in
        [(Some("workspace"), Some("other")), (Some("other"), Some("user")), (None, Some("user")), (Some("workspace"), None)]
    {
        let raw = credential(1, account, user);
        fs::write(proxy.config.auth_dir.join(name), raw.to_string()).unwrap();
        assert!(proxy.token(&enrolled, true).await.is_err());
        assert_eq!(proxy.state.read().await.pool.accounts[name].access, enrolled.access);
    }
    let mut raw = credential(1, Some("other"), Some("user"));
    raw["account_id"] = json!("workspace");
    fs::write(proxy.config.auth_dir.join(name), raw.to_string()).unwrap();
    assert!(proxy.token(&enrolled, true).await.is_err());
    let raw = credential(2, Some("workspace"), Some("user"));
    fs::write(proxy.config.auth_dir.join(name), raw.to_string()).unwrap();
    assert_eq!(proxy.token(&enrolled, true).await.unwrap(), raw["access_token"].as_str().unwrap());
}

#[tokio::test]
async fn google_refresh_does_not_install_tokens_into_replaced_refresh_only_credentials() {
    let began = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/test/google-token",
        post({
            let (began, release) = (began.clone(), release.clone());
            move || {
                let (began, release) = (began.clone(), release.clone());
                async move {
                    began.notify_one();
                    release.notified().await;
                    axum::Json(json!({"access_token":"old-account-token"}))
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let credential = |refresh| {
        pool::parse_credentials(
            "google.json",
            &json!({"type":"google","refresh_token":refresh,"client_id":"client","client_secret":"secret"}),
            false,
        )
        .unwrap()
        .remove(0)
    };
    let original = credential("first");
    proxy.state.write().await.pool.insert(vec![original.clone()]);
    let replace = async {
        began.notified().await;
        proxy.state.write().await.pool.insert(vec![credential("second")]);
        release.notify_one();
    };
    let (refresh, ()) =
        tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(proxy.token(&original, false), replace) }).await.unwrap();
    assert!(refresh.is_err());
    let state = proxy.state.read().await;
    assert!(state.pool.accounts["google.json"].access.is_empty());
    assert_eq!(state.pool.accounts["google.json"].refresh.as_deref(), Some("second"));
}

#[tokio::test]
async fn google_upstream_errors_and_auth_backoff_do_not_become_pool_quota_denials() {
    let mock = serve(
        Router::new()
            .route(
                "/v1internal:generateContent",
                post(|headers: HeaderMap| async move {
                    if router::bearer(&headers) == Some("google-a.json") {
                        (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "30")], "limited")
                    } else {
                        (StatusCode::BAD_GATEWAY, [("x-request-id", "fixture-gateway")], "upstream gateway failure")
                    }
                }),
            )
            .route("/v1/messages", post(|| async { (StatusCode::UNAUTHORIZED, "upstream login rejected") })),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.accounts.remove("b.json");
        state.pool.policy.switch_on_server_error = false;
    }
    config::write_private(
        &proxy.config.auth_dir.join("a.json"),
        &serde_json::to_vec(&json!({"type":"claude","access_token":"new-fixture-token","models":["claude-fixture"]})).unwrap(),
        true,
    )
    .unwrap();
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let google = http.request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").send().await.unwrap();
    assert_eq!(google.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(google.headers()["x-request-id"], "fixture-gateway");
    assert_eq!(google.text().await.unwrap(), "upstream gateway failure");
    proxy.state.write().await.pool.policy.switch_on_server_error = true;
    let google = http.request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").send().await.unwrap();
    assert_eq!(google.status(), StatusCode::BAD_GATEWAY);
    assert!(!google.headers().contains_key(router::POOL_QUOTA_HEADER));
    assert_eq!(google.text().await.unwrap(), "upstream gateway failure");
    let claude = || http.request("POST", "/v1/messages").bearer_auth("inference-fixture").json(&json!({"model":"claude-fixture"}));
    assert_eq!(claude().send().await.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
    let response = claude().send().await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!response.headers().contains_key("x-should-retry"));
    let state = proxy.state.read().await;
    assert!(state.pool.accounts["a.json"].last_error.as_ref().unwrap().backoff_until.is_some());
    let now = Utc::now();
    assert!(state.pool.next_reset(&AccountFilter::shared(Lane::Claude, "claude-fixture", None), now).is_none());
    assert!(!state.pool.all_quota_limited(&AccountFilter::shared(Lane::Google, "", None), now));
}

#[tokio::test]
async fn google_forbidden_headers_survive_a_stall_and_broken_first_body_chunk() {
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let release = release.clone();
            move |headers: HeaderMap| async move {
                if router::bearer(&headers) != Some("google-a.json") {
                    return "unexpected retry".into_response();
                }
                let body = futures_util::stream::once(async move {
                    release.notified().await;
                    Err::<Bytes, _>(std::io::Error::other("upstream disconnected"))
                });
                (StatusCode::FORBIDDEN, [("x-request-id", "forbidden")], Body::from_stream(body)).into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.policy.first_byte_timeout_secs = 1;
    let server = serve(proxy.clone().app()).await;
    let mut response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-neon"}))
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
    assert_eq!(response.headers()["x-request-id"], "forbidden");
    release.notify_one();
    assert!(response.chunk().await.is_err());
    let spool = proxy.activity.lock().await;
    let attempts = &spool.back().unwrap().attempts;
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].status_code, Some(403));
}

#[tokio::test]
async fn google_in_band_auth_exhaustion_uses_the_same_project_reset_on_repeat() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|| async {
            axum::Json(json!([
                {"usageMetadata":{"cachedContentTokenCount":20,"totalTokenCount":110}},
                {"usageMetadata":{"promptTokenCount":100}},
                {"error":{"code":401,"status":"UNAUTHENTICATED","message":"fixture"}}
            ]))
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let expected = DateTime::from_timestamp(Utc::now().timestamp() + 120, 0).unwrap();
    {
        let mut state = proxy.state.write().await;
        for id in ["google-a.json", "google-b.json"] {
            state.pool.accounts.get_mut(id).unwrap().project = Some("alpha".into());
        }
        let b = state.pool.accounts.get_mut("google-b.json").unwrap();
        b.cooldown = Some(pool::Cooldown::new(expected, true, Utc::now()));
        let mut other = b.clone();
        other.id = "other-project.json".into();
        other.project = Some("beta".into());
        other.cooldown = Some(pool::Cooldown::new(Utc::now() + TimeDelta::seconds(30), true, Utc::now()));
        state.pool.accounts.insert(other.id.clone(), other);
    }
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    for first in [true, false] {
        let res = http
            .request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-4-neon-high","cachedContent":"projects/alpha/cachedContents/cache"}))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 429);
        let retry: u64 = res.headers()["retry-after"].to_str().unwrap().parse().unwrap();
        assert!((115..=120).contains(&retry), "{retry}");
        // A cached request cannot witness the shorter reset of another project.
        assert_eq!(google_witness(res.headers(), "gemini-4-neon-high"), Some(expected));
        assert_google_pool_body(&res.json::<Value>().await.unwrap(), "gemini-4-neon-high");
        let spool = proxy.activity.lock().await;
        let attempts = &spool.back().unwrap().attempts;
        if first {
            assert_eq!(attempts.len(), 1);
            let attempt = &attempts[0];
            assert_eq!(attempt.status_code, Some(401));
            assert_eq!((attempt.input_tokens, attempt.output_tokens, attempt.cache_read_tokens), (100, 10, 20));
        } else {
            assert!(attempts.is_empty());
        }
    }
}

#[tokio::test]
async fn header_cooldown_fails_over_without_waiting_for_a_stalled_body() {
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post(|headers: HeaderMap| async move {
            if router::bearer(&headers) == Some("google-a.json") {
                let body = Body::from_stream(futures_util::stream::pending::<Result<Bytes, std::io::Error>>());
                (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "30")], body).into_response()
            } else {
                "alternate".into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.policy.first_byte_timeout_secs = 30;
    let server = serve(proxy.app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .timeout(Duration::from_secs(2))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), "alternate");
}

#[tokio::test]
async fn a_passthrough_429_reports_a_broken_stream_after_its_prefix() {
    assert_broken_429_preserves_prefix(true).await;
    assert_broken_429_preserves_prefix(false).await;
}

async fn assert_broken_429_preserves_prefix(clear_accounts: bool) {
    let source = Arc::new(std::sync::OnceLock::<Arc<Proxy>>::new());
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let source = source.clone();
            move || {
                let source = source.clone();
                async move {
                    if clear_accounts {
                        source.get().unwrap().state.write().await.pool.accounts.clear();
                    }
                    let lead = futures_util::stream::once(async { Ok(Bytes::from_static(b"prefix")) });
                    let broken = futures_util::stream::once(async {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        Err::<Bytes, _>(std::io::Error::other("upstream disconnected"))
                    });
                    (StatusCode::TOO_MANY_REQUESTS, Body::from_stream(futures_util::StreamExt::chain(lead, broken)))
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    assert!(source.set(proxy.clone()).is_ok());
    if !clear_accounts {
        proxy.state.write().await.pool.accounts.get_mut("google-b.json").unwrap().record_error_once(&local_error(
            AccountErrorKind::AuthExpired,
            AccountErrorSource::Inference,
            "Fixture auth rejection",
        ));
    }
    let server = serve(proxy.clone().app()).await;
    let mut response = Http::new(&server)
        .request("POST", "/v1internal:generateContent")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-neon"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.chunk().await.unwrap().unwrap(), Bytes::from_static(b"prefix"));
    assert!(response.chunk().await.is_err());
    assert_eq!(proxy.activity.lock().await.back().unwrap().outcome, "stream_error");
}

#[tokio::test]
async fn google_usage_probe_renews_then_retains_rejected_buckets_only_on_the_same_route() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
    let usable = Arc::new(AtomicBool::new(true));
    let probes = Arc::new(AtomicUsize::new(0));
    let mock = serve(
        Router::new()
            .route("/test/google-token", post(|| async { axum::Json(json!({"access_token":"google-fresh","expires_in":3600})) }))
            .route(
                "/v1internal:loadCodeAssist",
                post(|headers: HeaderMap| async move {
                    if router::bearer(&headers) == Some("google-fresh") {
                        axum::Json(json!({"cloudaicompanionProject":"fresh-project"})).into_response()
                    } else {
                        StatusCode::UNAUTHORIZED.into_response()
                    }
                }),
            )
            .route(
                "/v1internal:retrieveUserQuotaSummary",
                post({
                    let probes = probes.clone();
                    move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
                        let probes = probes.clone();
                        async move {
                            probes.fetch_add(1, Relaxed);
                            if router::bearer(&headers) != Some("google-fresh") {
                                assert_eq!(body, json!({}));
                                StatusCode::UNAUTHORIZED.into_response()
                            } else {
                                assert_eq!(body, json!({"project":"fresh-project"}));
                                axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h"}]})).into_response()
                            }
                        }
                    }
                }),
            )
            .route(
                "/v1internal:fetchAvailableModels",
                post({
                    let usable = usable.clone();
                    move |headers: HeaderMap| {
                        let usable = usable.clone();
                        async move {
                            assert_eq!(router::bearer(&headers), Some("google-fresh"));
                            let remaining = usable.load(Relaxed).then_some(0.995);
                            axum::Json(json!({"models":{"gemini-4-argon-high":{"quotaInfo":{"remainingFraction":remaining}}}}))
                        }
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let mut account = pool::parse_credentials(
        "google.json",
        &json!({"type":"google","access_token":"google-old","refresh_token":"refresh","client_id":"client",
            "client_secret":"secret","email":"fixture@example.test"}),
        false,
    )
    .unwrap()
    .remove(0);
    let at = Utc::now();
    account.windows = integrations::providers::antigravity::parse_antigravity_summary(
        &json!({"buckets":[
            {"bucketId":"gemini-5h","window":"5h","remainingFraction":0,"resetTime":at + TimeDelta::hours(4)},
            {"bucketId":"3p-5h","window":"5h","remainingFraction":0,"resetTime":at - TimeDelta::hours(1)},
        ]}),
        at,
    );
    account.windows.iter_mut().for_each(|w| w.status = QuotaStatus::Rejected);
    proxy.state.write().await.pool.insert(vec![account.clone()]);
    proxy.refresh_usage(&account).await.unwrap();
    assert_eq!(probes.load(Relaxed), 2);
    {
        let state = proxy.state.read().await;
        let next = &state.pool.accounts["google.json"];
        assert!(!next.probe_failed);
        assert_eq!(next.access, "google-fresh");
        assert_eq!(next.project.as_deref(), Some("fresh-project"));
        assert_eq!(next.windows.iter().map(|w| w.window_key.as_str()).collect::<Vec<_>>(), ["gemini-argon-quota"]);
        assert!(next.eligible(Utc::now(), "gemini-4-neon-high"));
    }
    let current = {
        let mut state = proxy.state.write().await;
        let next = state.pool.accounts.get_mut("google.json").unwrap();
        // A blocker observed for the newly enrolled route survives a partial probe of that route.
        next.windows.extend(account.windows.clone());
        next.clone()
    };
    proxy.refresh_usage(&current).await.unwrap();
    {
        let state = proxy.state.read().await;
        let next = &state.pool.accounts["google.json"];
        assert_eq!(next.windows.iter().map(|w| w.window_key.as_str()).collect::<Vec<_>>(), ["gemini-5h", "gemini-argon-quota"]);
        assert!(!next.eligible(Utc::now(), "gemini-4-neon-high"));
        assert!(next.eligible(Utc::now(), "gemini-4-argon-high"));
    }
    usable.store(false, Relaxed);
    assert_eq!(proxy.refresh_usage(&account).await.unwrap_err().message, "credential changed before quota refresh");
    let current = {
        let mut state = proxy.state.write().await;
        let next = state.pool.accounts.get_mut("google.json").unwrap();
        next.windows.iter_mut().find(|w| w.window_key == "gemini-argon-quota").unwrap().observed_at = Some(at - TimeDelta::hours(2));
        next.clone()
    };
    assert_eq!(proxy.refresh_usage(&current).await.unwrap_err().message, "provider returned no quota evidence");
    let state = proxy.state.read().await;
    let next = &state.pool.accounts["google.json"];
    assert!(next.probe_failed);
    assert_eq!(next.windows.len(), 1);
    assert_eq!(next.windows[0].window_key, "gemini-5h");
    assert!(next.windows.iter().all(|w| w.stale));
}

#[tokio::test]
async fn observe_only_google_renews_and_exports_quota_without_routing() {
    let mock = serve(
        Router::new()
            .route("/test/google-token", post(|| async { axum::Json(json!({"access_token":"observe-renewed","expires_in":3600})) }))
            .route(
                "/test/google-tokeninfo",
                post(|| async { axum::Json(json!({"email_verified":true,"email":"test@example.test","aud":"client","expires_in":600})) }),
            )
            .route(
                "/v1internal:retrieveUserQuotaSummary",
                post(|headers: HeaderMap| async move {
                    assert_eq!(router::bearer(&headers), Some("observe-renewed"));
                    axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0.75}]}))
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let config = fixture_config(&dir, &mock);
    let raw = json!({
        "type":"google","access_token":"observe-expired","refresh_token":"observe-refresh","client_id":"client","client_secret":"secret",
        "expires_at":Utc::now() - TimeDelta::hours(1),"project_id":"project","disabled":true,"quota_probe":true,
    });
    config::write_private(&config.auth_dir.join("observe.json"), &serde_json::to_vec(&raw).unwrap(), true).unwrap();
    let mut proxy = Proxy::new(config).unwrap();
    proxy.management_mock = Some(mock.0.clone());
    let proxy = Arc::new(proxy);
    {
        let mut state = proxy.state.write().await;
        state.pool.overrides.insert(Lane::Google, "observe.json".into());
        state.pool.insert(
            pool::parse_credentials(
                "key.json",
                &json!({"type":"google","api_key":"fixture-api-key","disabled":true,"quota_probe":true}),
                false,
            )
            .unwrap(),
        );
        state.pool.insert(
            pool::parse_credentials(
                "go.json",
                &json!({"type":"opencode-go","api_key":"fixture-go-key","disabled":true,"quota_probe":true}),
                false,
            )
            .unwrap(),
        );
        assert_eq!(state.pool.preferred(Lane::Google), None);
        assert_eq!(state.pool.preview(Lane::Google), None);
    }
    assert!(!proxy.authorize_google("observe-expired").await);
    assert_eq!(proxy.state.read().await.pool.accounts["observe.json"].access, "observe-expired");
    assert!(management::refresh_selected(&proxy, None, Some("antigravity")).await.unwrap().is_empty());
    {
        let mut state = proxy.state.write().await;
        let account = &state.pool.accounts["observe.json"];
        assert_eq!(account.access, "observe-renewed");
        assert_eq!(account.email.as_deref(), Some("test@example.test"));
        assert!(account.expires.unwrap() > Utc::now());
        assert_eq!(account.inventory(&state.pool)["quota_probe"], true);
        assert_eq!(account.windows[0].used_percent, Some(25.0));
        state.pool.accounts.get_mut("observe.json").unwrap().windows.clear();
    }
    assert!(management::refresh_selected(&proxy, Some("observe.json"), None).await.unwrap().is_empty());
    for ineligible in ["key.json", "go.json"] {
        let errors = management::refresh_selected(&proxy, Some(ineligible), None).await.unwrap();
        assert!(errors[ineligible].as_str().unwrap().ends_with("account does not support quota probes"), "{ineligible}: {errors:?}");
    }
    assert!(!proxy.authorize_google("observe-renewed").await);
    let batch = hub_sync::observations(&proxy, "host", "user").await.into_iter().find(|b| b.provider_id == "antigravity").unwrap();
    let account = batch.accounts.iter().find(|a| a.source_account_id == "observe.json").unwrap();
    assert!(!account.enabled);
    assert!(account.capabilities.contains(&contracts::providers::ProviderCapability::RefreshQuota));
    assert_eq!(account.windows[0].observation_state, QuotaObservationState::Measured);
    assert_eq!(account.windows[0].used_percent, Some(25.0));
}

#[tokio::test]
async fn observe_only_fields_persist_for_managed_and_discovered_credentials() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let config = fixture_config(&dir, &mock);
    let raw = json!({"type":"google","access_token":"managed-access","disabled":true,"quota_probe":true});
    config::write_private(&config.auth_dir.join("managed.json"), &serde_json::to_vec(&raw).unwrap(), true).unwrap();
    let proxy = Arc::new(Proxy::new(config).unwrap());
    let discovered = json!({"access_token":"local-access","refresh_token":"local-refresh"});
    let id = {
        let mut state = proxy.state.write().await;
        pool::add_provenance_google(&mut state.pool, "local", discovered.clone());
        state.pool.accounts.values().find(|a| a.local).unwrap().id.clone()
    };
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let edit = "/v8/management/credentials/fields";
    assert_eq!(http.management("PATCH", edit, Some(json!({"account_id":id,"disabled":true,"quota_probe":true}))).await.status(), 200);
    let reload = || {
        let mut pool = Pool::load(&proxy.config).unwrap();
        pool::add_provenance_google(&mut pool, "local", discovered.clone());
        pool
    };
    let restored = reload();
    assert!(restored.accounts[&id].disabled && restored.accounts[&id].quota_probe);
    for id in ["managed.json", id.as_str()] {
        assert_eq!(http.management("PATCH", edit, Some(json!({"account_id":id,"quota_probe":false}))).await.status(), 200);
        let errors = management::refresh_selected(&proxy, Some(id), None).await.unwrap();
        assert!(errors[id].as_str().unwrap().ends_with("account does not support quota probes"));
        let restored = reload();
        assert!(restored.accounts[id].disabled && !restored.accounts[id].quota_probe);
    }
}

#[tokio::test]
async fn observe_only_upload_supersedes_matching_discovery_and_preserves_overrides() {
    let mock = serve(Router::new()).await;
    // S1: Supersede discovered Google credential by shared refresh_token or shared access_token (with compatible refresh).
    for (discovered, uploaded) in [
        (
            json!({"access_token":"old-access","refresh_token":"old-refresh"}),
            json!({
                "type":"google","access_token":"managed-access","refresh_token":"old-refresh","label":"managed-label",
                "project_id":"project","email":"test@example.test","disabled":true,"quota_probe":true,
            }),
        ),
        (
            json!({"access_token":"shared-access"}),
            json!({
                "type":"google","access_token":"shared-access","label":"managed-label",
                "project_id":"project","email":"test@example.test","disabled":true,"quota_probe":true,
            }),
        ),
    ] {
        let dir = Scratch::new();
        let proxy = Arc::new(Proxy::new(fixture_config(&dir, &mock)).unwrap());
        let local_id = {
            let mut state = proxy.state.write().await;
            pool::add_provenance_google(&mut state.pool, "enrollment", discovered.clone());
            assert!(state.pool.preview(Lane::Google).is_some());
            state.pool.accounts.values().find(|a| a.local).unwrap().id.clone()
        };
        let server = serve(proxy.clone().app()).await;
        let http = Http::new(&server);
        // S3: Persisted override on the discovered account must survive temporary shadowing by a managed upload.
        assert_eq!(
            http.management(
                "PATCH",
                "/v8/management/credentials/fields",
                Some(json!({"account_id":local_id,"disabled":true,"quota_probe":true})),
            )
            .await
            .status(),
            200
        );
        assert_eq!(http.management("POST", "/v8/management/credentials?name=observe.json", Some(uploaded)).await.status(), 200);
        let assert_managed = |pool: &Pool| {
            assert_eq!(pool.accounts.len(), 1);
            let account = &pool.accounts["observe.json"];
            assert!(!account.local && account.disabled && account.quota_probe);
            assert_eq!(pool.preview(Lane::Google), None);
        };
        {
            let mut state = proxy.state.write().await;
            assert_managed(&state.pool);
            pool::add_provenance_google(&mut state.pool, "enrollment", discovered.clone());
            assert_managed(&state.pool);
        }
        let mut reloaded = Pool::load(&proxy.config).unwrap();
        pool::add_provenance_google(&mut reloaded, "enrollment", discovered.clone());
        assert_managed(&reloaded);

        assert_eq!(http.management("DELETE", "/v8/management/credentials?name=observe.json", None).await.status(), 200);
        let mut after_delete = Pool::load(&proxy.config).unwrap();
        pool::add_provenance_google(&mut after_delete, "enrollment", discovered);
        assert_eq!(after_delete.accounts.len(), 1);
        assert!(after_delete.accounts[&local_id].disabled && after_delete.accounts[&local_id].quota_probe);
    }

    // S2: A matching display label alone must not evict an unrelated discovered Google enrollment (live or after restart).
    let dir = Scratch::new();
    let proxy = Arc::new(Proxy::new(fixture_config(&dir, &mock)).unwrap());
    let discovered = json!({"access_token":"old-access","refresh_token":"old-refresh","project_id":"project-a","email":"a@example.test"});
    {
        let mut state = proxy.state.write().await;
        pool::add_provenance_google(&mut state.pool, "enrollment", discovered.clone());
    }
    let server = serve(proxy.clone().app()).await;
    let unrelated = json!({
        "type":"google","access_token":"other-access","refresh_token":"other-refresh","label":"enrollment",
        "project_id":"project-b","email":"b@example.test","disabled":true,"quota_probe":true,
    });
    assert_eq!(Http::new(&server).management("POST", "/v8/management/credentials?name=observe.json", Some(unrelated)).await.status(), 200);
    {
        let state = proxy.state.read().await;
        assert_eq!(state.pool.accounts.len(), 2);
        assert!(state.pool.accounts.values().any(|a| a.local && !a.disabled));
    }
    let mut reloaded = Pool::load(&proxy.config).unwrap();
    pool::add_provenance_google(&mut reloaded, "enrollment", discovered);
    assert_eq!(reloaded.accounts.len(), 2);
    assert!(reloaded.accounts.values().any(|a| a.local && !a.disabled));
    assert!(reloaded.accounts.values().any(|a| !a.local && a.disabled && a.quota_probe));
}

#[tokio::test]
async fn google_summary_retires_only_superseded_fallbacks_and_manual_reset_clears_backoff() {
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    let summary_ready = Arc::new(AtomicBool::new(false));
    let now = Utc::now();
    let mock = serve(
        Router::new()
            .route(
                "/v1internal:retrieveUserQuotaSummary",
                post({
                    let summary_ready = summary_ready.clone();
                    move || {
                        let ready = summary_ready.load(Relaxed);
                        async move {
                            let buckets = if ready { json!([
                                {"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0},
                                {"bucketId":"gemini-argon-5h","window":"5h","remainingFraction":1.0},
                            ]) } else { json!([]) };
                            axum::Json(json!({"buckets":buckets}))
                        }
                    }
                }),
            )
            .route(
                "/v1internal:fetchAvailableModels",
                post(move || async move {
                    axum::Json(json!({"models":{
                        "gemini-neon":{"quotaInfo":{"remainingFraction":0},"weeklyQuotaInfo":{"remainingFraction":0,"resetTime":now + TimeDelta::days(1)}},
                        "gpt-5":{"quotaInfo":{"remainingFraction":0}},
                    }}))
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let mut account = proxy.state.read().await.pool.accounts["google-a.json"].clone();
    proxy.refresh_usage(&account).await.unwrap();
    {
        let mut state = proxy.state.write().await;
        let current = state.pool.accounts.get_mut(&account.id).unwrap();
        assert!(!current.eligible(now, "gemini-neon"));
        current.windows.extend(integrations::providers::antigravity::parse_antigravity_summary(
            &json!({"buckets":[
                {"bucketId":"gemini-argon-weekly","window":"weekly","remainingFraction":0,"resetTime":now + TimeDelta::days(1)},
                {"bucketId":"gemini-argon-obsolete","remainingFraction":0},
                {"bucketId":"obsolete","remainingFraction":0},
            ]}),
            now - TimeDelta::hours(1) - TimeDelta::seconds(1),
        ));
        // The stale undated window no longer enforces routing even before the next probe.
        assert!(current.eligible(now, "obsolete"));
        current.windows.iter_mut().find(|w| w.window_key == "gemini-argon-obsolete").unwrap().observed_at = Some(now);
    }
    summary_ready.store(true, Relaxed);
    proxy.refresh_usage(&account).await.unwrap();
    {
        let mut state = proxy.state.write().await;
        let current = state.pool.accounts.get_mut(&account.id).unwrap();
        let keys = current.windows.iter().map(|w| w.window_key.as_str()).collect::<Vec<_>>();
        // A healthy 5-hour summary retires the non-weekly fallback (`gemini-quota`) without clearing
        // an active weekly exhaustion (`gemini-weekly`) until weekly recovery or manual reset.
        assert_eq!(keys, ["3p-quota", "gemini-5h", "gemini-argon-5h", "gemini-argon-weekly", "gemini-weekly"]);
        assert!(!current.eligible(Utc::now(), "gemini-neon"));
        assert!(!current.eligible(Utc::now(), "gemini-argon"));
        assert!(!current.eligible(Utc::now(), "claude-opus-4"));
        // Undated Google exhaustion advertises its 1-hour expiry deadline, not MAX_UTC.
        let claude_limit = current.quota_limited_until(now, "claude-opus-4").unwrap();
        assert!(claude_limit <= now + TimeDelta::hours(1) + TimeDelta::seconds(5));
        current.record_account_error(
            local_error(AccountErrorKind::AuthExpired, AccountErrorSource::Inference, "Fixture auth rejection"),
            now,
            Some(Duration::from_secs(60)),
        );
        account = current.clone();
    }
    let server = serve(proxy.clone().app()).await;
    let reset: Value = Http::new(&server)
        .management("POST", "/v0/management/reset-quota", Some(json!({"auth_index":account.auth_index})))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(reset["windows_reset"], 5);
    let state = proxy.state.read().await;
    let current = &state.pool.accounts[&account.id];
    assert!(current.eligible(Utc::now(), "gemini-neon"));
    assert!(current.last_error.is_none());
    assert!(current.eligible(Utc::now(), "claude-opus-4"));
}

#[tokio::test]
async fn google_probe_rechecks_the_enrolled_route_before_merging() {
    let began = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:retrieveUserQuotaSummary",
        post({
            let (began, release) = (began.clone(), release.clone());
            move || {
                let (began, release) = (began.clone(), release.clone());
                async move {
                    began.notify_one();
                    release.notified().await;
                    axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0.0}]}))
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    for changed in ["project", "base", "access"] {
        let accounts = pool::parse_credentials(
            "google.json",
            &json!({"type":"google","access_token":"fixture","project_id":"original","email":"person@example.test"}),
            false,
        )
        .unwrap();
        let account = accounts[0].clone();
        proxy.state.write().await.pool.insert(accounts);
        let replace_route = async {
            began.notified().await;
            let mut state = proxy.state.write().await;
            let current = state.pool.accounts.get_mut(&account.id).unwrap();
            // Leave the generation unchanged to exercise the independent route check.
            match changed {
                "project" => current.project = Some("replacement".into()),
                "base" => current.base = Some("https://replacement.example.test".parse().unwrap()),
                _ => current.access = "replacement".into(),
            }
            release.notify_one();
        };
        let (result, ()) =
            tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(proxy.refresh_usage(&account), replace_route) })
                .await
                .unwrap();
        assert_eq!(result.unwrap_err().message, "quota refresh was superseded", "{changed}");
        assert!(proxy.state.read().await.pool.accounts[&account.id].windows.is_empty());
    }
}

#[tokio::test]
async fn late_google_probe_cannot_overwrite_a_newer_healthy_probe() {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    let visits = Arc::new(AtomicUsize::new(0));
    let began = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/v1internal:retrieveUserQuotaSummary",
        post({
            let (began, release, visits) = (began.clone(), release.clone(), visits.clone());
            move || {
                let (began, release) = (began.clone(), release.clone());
                let stale = visits.fetch_add(1, Relaxed) == 0;
                async move {
                    if stale {
                        began.notify_one();
                        release.notified().await;
                    }
                    let remaining = if stale { 0 } else { 1 };
                    axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":remaining}]}))
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let account = proxy.state.read().await.pool.accounts["google-a.json"].clone();
    let newer = async {
        began.notified().await;
        let replacement = {
            let mut state = proxy.state.write().await;
            let current = state.pool.accounts.get_mut(&account.id).unwrap();
            current.set_google_project(Some("replacement-project".into()));
            current.clone()
        };
        let healthy = proxy.refresh_usage(&replacement).await;
        release.notify_one();
        healthy
    };
    let (older, newer) =
        tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(proxy.refresh_usage(&account), newer) }).await.unwrap();
    assert_eq!(older.unwrap_err().message, "quota refresh was superseded");
    newer.unwrap();
    let state = proxy.state.read().await;
    let current = &state.pool.accounts[&account.id];
    assert_eq!(current.project.as_deref(), Some("replacement-project"));
    assert_eq!(visits.load(Relaxed), 2);
    assert_eq!(current.windows[0].used_percent, Some(0.0));
    assert!(current.eligible(Utc::now(), "gemini-neon"));
}

#[tokio::test]
async fn opencode_rediscovery_preserves_live_state_and_observations_hide_secret_labels() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = fixture(&dir, &mock);
    let mut disk = json!({"google":{"access":"from-disk","refresh":"disk-refresh"}});
    let (id, backoff, fingerprint) = {
        let mut state = proxy.state.write().await;
        let pool = &mut state.pool;
        pool::add_opencode(pool, &disk, &BTreeSet::new());
        pool::add_provenance_google(
            pool,
            "Provenance",
            json!({
                "refresh_token":"disk-refresh", "client_id":"provenance-id", "client_secret":"provenance-secret"
            }),
        );
        let account = pool.accounts.values_mut().find(|a| a.lane == Lane::Google).unwrap();
        account.access = "renewed-in-memory".into();
        account.expires = Some(Utc::now() + TimeDelta::hours(1));
        account.label = format!("Label with {} and provenance-secret", account.access);
        account.record_account_error(
            local_error(AccountErrorKind::VerificationRequired, AccountErrorSource::Inference, "Verify"),
            Utc::now(),
            Some(Duration::from_secs(60)),
        );
        let (id, old, expires) = (account.id.clone(), account.last_error.clone().unwrap(), account.expires);
        let fingerprint = account.source_fingerprint.clone().unwrap();
        pool::add_opencode(pool, &disk, &BTreeSet::new());
        let live = &pool.accounts[&id];
        assert_eq!(live.access, "renewed-in-memory");
        assert_eq!(live.expires, expires);
        assert_eq!(live.google_secret.as_deref(), Some("provenance-secret"));
        assert_eq!(live.google_client.as_deref(), Some("provenance-id"));
        assert_eq!(live.last_error.as_ref(), Some(&old));
        assert!(live.quarantined(Utc::now()));
        (id, old.backoff_until, fingerprint)
    };
    let batches = hub_sync::observations(&proxy, "host", "user").await;
    let observed = batches.iter().find(|b| b.provider_id == "antigravity").unwrap();
    assert_eq!(observed.accounts[0].display_name, "Label with [redacted] and [redacted]");
    assert_eq!(observed.accounts[0].last_error.as_ref().unwrap().backoff_until, backoff);
    assert_eq!(serde_json::to_value(observed).unwrap()["health"], "degraded");

    disk["google"]["access"] = json!("rotated-on-disk");
    let mut state = proxy.state.write().await;
    pool::add_opencode(&mut state.pool, &disk, &BTreeSet::new());
    let rotated = &state.pool.accounts[&id];
    assert_ne!(rotated.source_fingerprint.as_deref(), Some(fingerprint.as_str()));
    assert_eq!(rotated.access, "rotated-on-disk");
    assert!(rotated.last_error.is_none() && !rotated.quarantined(Utc::now()));
}

#[tokio::test]
async fn editing_credential_metadata_preserves_renewed_token_and_quarantine() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = fixture(&dir, &mock);
    let (fingerprint, error, cooldown, expires) = {
        let mut state = proxy.state.write().await;
        let account = state.pool.accounts.get_mut("a.json").unwrap();
        account.access = "renewed-in-memory".into();
        account.refresh = Some("renewed-refresh".into());
        account.google_client = Some("provenance-id".into());
        account.google_secret = Some("provenance-secret".into());
        account.expires = Some(Utc::now() + TimeDelta::hours(1));
        account.cooldown = Some(pool::Cooldown::new(Utc::now() + TimeDelta::minutes(5), false, Utc::now()));
        account.record_error_once(&local_error(AccountErrorKind::VerificationRequired, AccountErrorSource::Inference, "Verify"));
        (account.source_fingerprint.clone(), account.last_error.clone(), account.cooldown, account.expires)
    };
    let server = serve(proxy.clone().app()).await;
    let edit = Http::new(&server)
        .management(
            "PATCH",
            "/v8/management/credentials/fields",
            Some(json!({"account_id":"a.json","note":"operator note","priority":9,"weight":3})),
        )
        .await;
    assert_eq!(edit.status(), 200);
    let state = proxy.state.read().await;
    let account = &state.pool.accounts["a.json"];
    assert_eq!((account.note.as_deref(), account.priority, account.weight), (Some("operator note"), 9, 3));
    assert_eq!(account.source_fingerprint, fingerprint);
    assert_eq!(account.access, "renewed-in-memory");
    assert_eq!(account.refresh.as_deref(), Some("renewed-refresh"));
    assert_eq!(account.google_client.as_deref(), Some("provenance-id"));
    assert_eq!(account.google_secret.as_deref(), Some("provenance-secret"));
    assert_eq!(account.expires, expires);
    assert_eq!(account.cooldown, cooldown);
    assert_eq!(account.last_error, error);
    assert!(account.quarantined(Utc::now()));
}

#[tokio::test]
async fn correcting_credential_email_preserves_renewed_token_and_quarantine() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = fixture(&dir, &mock);
    let mut state = proxy.state.write().await;
    let account = state.pool.accounts.get_mut("a.json").unwrap();
    account.access = "renewed-in-memory".into();
    account.cooldown = Some(pool::Cooldown::new(Utc::now() + TimeDelta::minutes(5), false, Utc::now()));
    account.record_error_once(&local_error(AccountErrorKind::VerificationRequired, AccountErrorSource::Inference, "Verify"));
    let (cooldown, error) = (account.cooldown, account.last_error.clone());
    let raw = json!({
        "type":"claude","access_token":"upstream-fixture-a","priority":1,"email":"corrected@example.test","models":["claude-fixture"]
    });
    state.pool.insert(pool::parse_credentials("a.json", &raw, false).unwrap());
    let account = &state.pool.accounts["a.json"];
    assert_eq!(account.access, "renewed-in-memory");
    assert_eq!(account.email.as_deref(), Some("corrected@example.test"));
    assert_eq!(account.cooldown, cooldown);
    assert_eq!(account.last_error, error);
    assert!(account.quarantined(Utc::now()));
}

#[tokio::test]
async fn oauth_rotation_scrubs_the_previous_access_token_from_the_label() {
    let mock =
        serve(Router::new().route("/test/google-token", post(|| async { axum::Json(json!({"access_token":"renewed-google"})) }))).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let account = {
        let mut state = proxy.state.write().await;
        let account = state.pool.accounts.get_mut("google-a.json").unwrap();
        // Simulate a live label written before load-time scrubbing was in place.
        account.label = format!("Account {}", account.access);
        account.refresh = Some("fixture-refresh".into());
        account.google_client = Some("fixture-client".into());
        account.google_secret = Some("fixture-client-secret".into());
        account.clone()
    };
    let renewed = proxy.token_account(&account, true).await.unwrap();
    assert_eq!(renewed.access, "renewed-google");
    assert_eq!(safe_label(&renewed), "Account [redacted]");
}

#[test]
fn inventory_and_quota_redact_opaque_credentials_in_labels() {
    let accounts = pool::parse_credentials(
        "a.json",
        &json!({
            "type":"claude", "access_token":"opaque-fixture-secret", "label":"Account opaque-fixture-secret"
        }),
        false,
    )
    .unwrap();
    let mut pool = Pool::default();
    pool.insert(accounts);
    let mut account = pool.accounts["a.json"].clone();
    assert_eq!(account.label, "Account [redacted]");
    assert_eq!(account.inventory(&pool)["label"], "Account [redacted]");
    account.label = format!("{} {}", account.label, account.access);
    assert_eq!(account.quota(&pool)["label"], "Account [redacted] [redacted]");
}

#[tokio::test]
async fn credential_replacement_and_metadata_reload_keep_prior_secrets_redacted() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = fixture(&dir, &mock);
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let check = async |expected, label| {
        let state = proxy.state.read().await;
        let account = &state.pool.accounts["a.json"];
        assert_eq!(account.access, expected);
        assert_eq!(account.inventory(&state.pool)["label"], label);
        drop(state);
        let batches = hub_sync::observations(&proxy, "host", "user").await;
        let observed = batches.iter().flat_map(|batch| &batch.accounts).find(|account| account.source_account_id == "a.json").unwrap();
        assert_eq!(observed.display_name, label);
    };
    for rotation in 1..=25 {
        let access = format!("replacement-{rotation:02}");
        let label = if rotation == 1 { "upstream-fixture-a" } else { &access };
        let response = http
            .management(
                "POST",
                "/v8/management/credentials?name=a.json",
                Some(json!({"type":"claude","access_token":access,"label":format!("Account {rotation}: {label}")})),
            )
            .await;
        assert_eq!(response.status(), 200);
        check(access, format!("Account {rotation}: [redacted]")).await;
    }

    let path = proxy.config.auth_dir.join("a.json");
    fs::write(&path, json!({"type":"claude","access_token":"replacement-25","label":"Account 1: upstream-fixture-a"}).to_string()).unwrap();
    let response =
        http.management("PATCH", "/v8/management/credentials/fields", Some(json!({"account_id":"a.json","note":"metadata update"}))).await;
    assert_eq!(response.status(), 200);
    check("replacement-25".into(), "Account 1: [redacted]".into()).await;
    let saved: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(saved["label"], "Account 1: [redacted]");
}

#[tokio::test]
async fn unchanged_oauth_reload_on_401_quarantines_and_fails_over() {
    let mock = serve(Router::new().route(
        "/v1/messages",
        post(|headers: HeaderMap| async move {
            if router::bearer(&headers) == Some("upstream-fixture-a") {
                StatusCode::UNAUTHORIZED.into_response()
            } else {
                "alternate".into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    proxy.state.write().await.pool.policy.strategy = FillFirst;
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1/messages")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"claude-fixture"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.unwrap(), "alternate");
    let state = proxy.state.read().await;
    let account = &state.pool.accounts["a.json"];
    assert!(account.quarantined(Utc::now()));
    assert_eq!(account.last_error.as_ref().unwrap().kind, AccountErrorKind::AuthExpired);
    drop(state);
    let spool = proxy.activity.lock().await;
    assert_eq!(spool.back().unwrap().attempts.len(), 2);
}

#[tokio::test]
async fn quota_probe_go_401_keeps_the_original_error_without_oauth_renewal() {
    let mock = serve(Router::new().route(
        "/v1/usage",
        get(|headers: HeaderMap| async move {
            assert_eq!(router::bearer(&headers), Some("go-fixture"));
            (StatusCode::UNAUTHORIZED, axum::Json(json!({"error":{"code":"invalid_api_key","message":"Invalid Go key."}})))
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let mut accounts = pool::parse_credentials("go.json", &json!({"type":"opencode-go","api_key":"go-fixture"}), false).unwrap();
    accounts[0].base = Some(mock.0.clone());
    proxy.state.write().await.pool.insert(accounts);
    let account = proxy.state.read().await.pool.accounts["go.json"].clone();
    assert!(!account.api_key);
    let error = proxy.refresh_usage(&account).await.unwrap_err();
    assert_eq!((error.kind, error.source, error.http_status), (AccountErrorKind::AuthExpired, AccountErrorSource::QuotaProbe, Some(401)));
    assert_eq!(error.provider_code.as_deref(), Some("invalid_api_key"));
    assert_eq!(error.message, "Invalid Go key.");
}

#[tokio::test]
async fn quota_probe_claude_org_policy_403_backs_off_without_blocking_inference() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let calls = Arc::new(AtomicUsize::new(0));
    let mock = serve(
        Router::new()
            .route(
                "/api/oauth/usage",
                get({
                    let calls = calls.clone();
                    move || async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        (
                            StatusCode::FORBIDDEN,
                            axum::Json(json!({"type":"error","error":{"type":"permission_error",
                        "message":"OAuth authentication is currently not allowed for this organization"}})),
                        )
                    }
                }),
            )
            .route("/v1/messages", post(|| async { axum::Json(json!({"content":[]})) })),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    proxy.state.write().await.pool.policy.strategy = FillFirst;
    let account = proxy.state.read().await.pool.accounts["a.json"].clone();
    let outcome = proxy.refresh_usage(&account).await.unwrap();
    assert_eq!(outcome, QuotaRefreshOutcome::Suppressed);
    let error = proxy.state.read().await.pool.accounts["a.json"].quota_probe_policy_error.clone().unwrap();
    assert_eq!(error.kind.as_str(), "quota_probe_unsupported");
    assert_eq!((error.source, error.http_status), (AccountErrorSource::QuotaProbe, Some(403)));
    assert!(error.backoff_until.is_some_and(|until| until > Utc::now()));
    assert!(!error.blocks_routing(Utc::now()));
    assert!(proxy.state.read().await.pool.accounts["a.json"].eligible(Utc::now(), "claude-fixture"));
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .request("POST", "/v1/messages")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"claude-fixture","messages":[]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(proxy.state.read().await.pool.accounts["a.json"].success, 1);
    let batches = hub_sync::observations(&proxy, "host", "user").await;
    let published = batches.iter().flat_map(|batch| &batch.accounts).find(|a| a.source_account_id == "a.json").unwrap();
    assert_eq!(published.last_error.as_ref(), Some(&error));
    assert_eq!(proxy.refresh_usage(&account).await.unwrap(), QuotaRefreshOutcome::Suppressed);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn quota_probe_401_with_unchanged_oauth_token_expires_claude_and_google_auth() {
    let mock = serve(
        Router::new()
            .route("/api/oauth/usage", get(|| async { StatusCode::UNAUTHORIZED }))
            .route("/v1internal:retrieveUserQuotaSummary", post(|| async { StatusCode::UNAUTHORIZED }))
            .route("/test/google-token", post(|| async { axum::Json(json!({"access_token":"google-a.json"})) })),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        let account = state.pool.accounts.get_mut("google-a.json").unwrap();
        account.project = Some("fixture-project".into());
        account.refresh = Some("fixture-refresh".into());
        account.google_client = Some("fixture-client".into());
        account.google_secret = Some("fixture-client-secret".into());
    }
    for id in ["a.json", "google-a.json"] {
        let account = proxy.state.read().await.pool.accounts[id].clone();
        let error = proxy.refresh_usage(&account).await.unwrap_err();
        assert_eq!(
            (error.kind, error.source, error.http_status),
            (AccountErrorKind::AuthExpired, AccountErrorSource::QuotaProbe, Some(401)),
            "{id}"
        );
        assert!(proxy.state.read().await.pool.accounts[id].quarantined(Utc::now()), "{id}");
    }
}

#[tokio::test]
async fn oauth_401_refresh_outage_is_not_an_auth_quarantine() {
    let mock = serve(
        Router::new().route("/test/google-token", post(|| async { (StatusCode::SERVICE_UNAVAILABLE, "Token service unavailable") })).route(
            "/v1internal:generateContent",
            post(|headers: HeaderMap| async move {
                if router::bearer(&headers) == Some("google-outdated") {
                    StatusCode::UNAUTHORIZED.into_response()
                } else {
                    "alternate".into_response()
                }
            }),
        ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.switch_on_server_error = false;
        state.pool.insert(pool::parse_credentials("google-a.json", &json!({
            "type":"google","access_token":"google-outdated","refresh_token":"fixture-refresh","client_id":"fixture","client_secret":"fixture-secret"
        }), false).unwrap());
    }
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server).request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").send().await.unwrap();
    assert_eq!(response.text().await.unwrap(), "alternate");
    let state = proxy.state.read().await;
    let a = &state.pool.accounts["google-a.json"];
    let error = a.last_error.as_ref().unwrap();
    assert_eq!(
        (error.kind, error.source, error.http_status, error.consecutive_count),
        (AccountErrorKind::UpstreamUnavailable, AccountErrorSource::OAuthRefresh, Some(503), 1)
    );
    assert!(a.eligible(Utc::now(), ""));
}

#[tokio::test]
async fn pre_request_oauth_outage_fails_over_even_when_server_error_switching_is_disabled() {
    let mock = serve(Router::new().route("/test/google-token", post(|| async { StatusCode::SERVICE_UNAVAILABLE })).route(
        "/v1internal:generateContent",
        post(|headers: HeaderMap| async move {
            assert_eq!(router::bearer(&headers), Some("google-b.json"));
            "alternate"
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.switch_on_server_error = false;
        state.pool.policy.preferred_account_id = Some("google-a.json".into());
        let account = state.pool.accounts.get_mut("google-a.json").unwrap();
        account.expires = Some(Utc::now() - TimeDelta::minutes(1));
        account.refresh = Some("fixture-refresh".into());
        account.google_client = Some("fixture-client".into());
        account.google_secret = Some("fixture-client-secret".into());
    }
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server).request("POST", "/v1internal:generateContent").bearer_auth("inference-fixture").send().await.unwrap();
    assert_eq!(response.text().await.unwrap(), "alternate");
    let state = proxy.state.read().await;
    let error = state.pool.accounts["google-a.json"].last_error.as_ref().unwrap();
    assert_eq!(
        (error.kind, error.source, error.http_status),
        (AccountErrorKind::UpstreamUnavailable, AccountErrorSource::OAuthRefresh, Some(503))
    );
}

#[tokio::test]
async fn quota_probes_neither_clear_newer_inference_errors_nor_replace_them_with_transients() {
    use std::sync::atomic::AtomicBool;
    let began = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let fail = Arc::new(AtomicBool::new(false));
    let mock = serve(Router::new().route(
        "/v1internal:retrieveUserQuotaSummary",
        post({
            let (began, release, fail) = (began.clone(), release.clone(), fail.clone());
            move || {
                let (began, release, fail) = (began.clone(), release.clone(), fail.clone());
                async move {
                    if fail.load(Ordering::Relaxed) {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    began.notify_one();
                    release.notified().await;
                    axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1}]})).into_response()
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let account = proxy.state.read().await.pool.accounts["google-a.json"].clone();
    let inference_error = async {
        began.notified().await;
        let verify = local_error(AccountErrorKind::VerificationRequired, AccountErrorSource::Inference, "Verify");
        proxy.report_account_error(&account, &verify).await;
        release.notify_one();
    };
    let (probe, ()) =
        tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(proxy.refresh_usage(&account), inference_error) }).await.unwrap();
    probe.unwrap();
    fail.store(true, Ordering::Relaxed);
    assert_eq!(proxy.refresh_usage(&account).await.unwrap_err().kind, AccountErrorKind::UpstreamUnavailable);
    let state = proxy.state.read().await;
    let live = &state.pool.accounts[&account.id];
    assert_eq!(live.error_generation, 1);
    assert_eq!(live.last_error.as_ref().unwrap().kind, AccountErrorKind::VerificationRequired);
    assert!(live.quarantined(Utc::now()));
}

#[tokio::test]
async fn concurrent_inference_503_and_quota_429_cannot_replace_verification_quarantine() {
    let mock = serve(
        Router::new()
            .route("/v1internal:retrieveUserQuotaSummary", post(|| async { StatusCode::TOO_MANY_REQUESTS }))
            .route("/v1internal:fetchAvailableModels", post(|| async { StatusCode::TOO_MANY_REQUESTS })),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let account = proxy.state.read().await.pool.accounts["google-a.json"].clone();
    let verify = local_error(AccountErrorKind::VerificationRequired, AccountErrorSource::Inference, "Verify");
    proxy.report_account_error(&account, &verify).await;
    let quarantine = proxy.state.read().await.pool.accounts[&account.id].last_error.clone();
    let unavailable = crate::error_classify::classify_upstream_http_error(
        Lane::Google,
        StatusCode::SERVICE_UNAVAILABLE,
        &HeaderMap::new(),
        b"",
        AccountErrorSource::Inference,
        &[],
    )
    .unwrap();
    let (probe, ()) = tokio::join!(proxy.refresh_usage(&account), proxy.report_account_error(&account, &unavailable));
    assert_eq!(probe.unwrap_err().kind, AccountErrorKind::QuotaExhausted);
    // Also probe at the current generation so the stale-probe fence can't
    // hide a regression in recording 429s against an active quarantine.
    assert_eq!(proxy.refresh_usage(&account).await.unwrap_err().kind, AccountErrorKind::QuotaExhausted);
    let state = proxy.state.read().await;
    let live = &state.pool.accounts[&account.id];
    assert_eq!(live.last_error, quarantine);
    assert!(live.quarantined(Utc::now()));
}

#[tokio::test]
async fn google_quota_summary_permission_denial_does_not_veto_valid_fallback() {
    let mock = serve(Router::new().route("/v1internal:retrieveUserQuotaSummary", post(|| async { StatusCode::FORBIDDEN })).route(
        "/v1internal:fetchAvailableModels",
        post(|| async { axum::Json(json!({"models":{"gemini-neon":{"quotaInfo":{"remainingFraction":0.5}}}})) }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let a = proxy.state.read().await.pool.accounts["google-a.json"].clone();
    proxy.refresh_usage(&a).await.unwrap();
    let state = proxy.state.read().await;
    let live = &state.pool.accounts[&a.id];
    assert!(live.last_error.is_none());
    assert!(live.windows.iter().any(|w| w.remaining_percent == Some(50.0)));
}

#[tokio::test]
async fn google_quota_uses_primary_host_until_it_has_no_usable_observation() {
    use integrations::providers::antigravity::parse_antigravity_summary;

    const DAILY: &str = "daily-cloudcode-pa.googleapis.com";
    const STANDARD: &str = "cloudcode-pa.googleapis.com";
    const SUMMARY: &str = "/v1internal:retrieveUserQuotaSummary";
    const MODELS: &str = "/v1internal:fetchAvailableModels";
    let at = Utc::now();
    let cached = at + TimeDelta::hours(2);
    let fresh = at + TimeDelta::days(4);
    let weekly =
        |fraction: Option<f64>, reset| json!({"bucketId":"gemini-weekly","window":"weekly","remainingFraction":fraction,"resetTime":reset});
    let session = json!({"bucketId":"gemini-5h","window":"5h","remainingFraction":0,"resetTime":cached});
    let disabled = json!({"bucketId":"gemini-5h","window":"5h","disabled":true});
    for (case, expected_calls, expected_usage, expected_reset, keeps_session) in [
        ("reset", vec![(DAILY, SUMMARY)], Some(25.0), fresh, true),
        ("disabled", vec![(DAILY, SUMMARY)], Some(100.0), cached, false),
        ("disabled-only", vec![(DAILY, SUMMARY)], Some(100.0), cached, false),
        ("reset-only", vec![(DAILY, SUMMARY)], None, fresh, true),
        ("omitted-reset", vec![(DAILY, SUMMARY)], Some(100.0), cached, true),
        ("invalid-reset", vec![(DAILY, SUMMARY)], Some(100.0), cached, true),
        ("models", vec![(DAILY, SUMMARY), (DAILY, MODELS)], Some(50.0), fresh, true),
        ("unavailable", vec![(DAILY, SUMMARY), (DAILY, MODELS), (STANDARD, SUMMARY)], Some(100.0), cached, true),
        ("empty", vec![(DAILY, SUMMARY), (DAILY, MODELS), (STANDARD, SUMMARY)], Some(100.0), cached, true),
    ] {
        let primary = match case {
            "reset" => json!({"buckets":[weekly(Some(0.75), fresh)]}),
            "disabled" => json!({"buckets":[weekly(Some(0.0), cached), disabled]}),
            "disabled-only" => json!({"buckets":[disabled]}),
            "reset-only" => json!({"buckets":[weekly(None, fresh)]}),
            "omitted-reset" => json!({"buckets":[{"bucketId":"gemini-weekly","window":"weekly"}, session]}),
            "invalid-reset" => json!({"buckets":[{"bucketId":"gemini-weekly","window":"weekly","resetTime":"invalid"}, session]}),
            _ => json!({"buckets":[{"bucketId":"gemini-weekly","window":"weekly"}]}),
        };
        let standard = json!({"buckets":[weekly(Some(0.0), cached), session]});
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mock = serve(Router::new().fallback({
            let calls = calls.clone();
            move |headers: HeaderMap, uri: axum::http::Uri| {
                let host = headers["host"].to_str().unwrap().split(':').next().unwrap();
                calls.lock().unwrap().push((host.to_owned(), uri.path().to_owned()));
                let body = match (host, uri.path(), case) {
                    (DAILY, SUMMARY, "unavailable") => Err(StatusCode::SERVICE_UNAVAILABLE),
                    (DAILY, SUMMARY, _) => Ok(primary.clone()),
                    (DAILY, MODELS, "models") => {
                        Ok(json!({"models":{"gemini-neon":{"weeklyQuotaInfo":{"remainingFraction":0.5,"resetTime":fresh}}}}))
                    }
                    (DAILY, MODELS, "empty") => Ok(json!({"models":{}})),
                    (STANDARD, SUMMARY, _) => Ok(standard.clone()),
                    _ => Err(StatusCode::SERVICE_UNAVAILABLE),
                };
                async move { body.map(axum::Json).into_response() }
            }
        }))
        .await;
        let dir = Scratch::new();
        let mut proxy = google_routing_fixture(&dir, &mock).await;
        let setup = Arc::get_mut(&mut proxy).unwrap();
        setup.config.antigravity.set_host(Some(DAILY)).unwrap();
        let addr = mock.0.socket_addrs(|| None).unwrap()[0];
        setup.http = reqwest::Client::builder().no_proxy().resolve(DAILY, addr).resolve(STANDARD, addr).build().unwrap();
        let account = {
            let mut state = proxy.state.write().await;
            let account = state.pool.accounts.get_mut("google-a.json").unwrap();
            account.project = Some("fixture-project".into());
            account.windows = parse_antigravity_summary(&json!({"buckets":[weekly(Some(0.0), cached), session]}), at);
            account.clone()
        };
        assert_eq!(proxy.refresh_usage(&account).await.unwrap(), QuotaRefreshOutcome::Updated, "{case}");
        let state = proxy.state.read().await;
        let windows = &state.pool.accounts[&account.id].windows;
        let weekly = windows.iter().find(|w| w.window_key == "gemini-weekly").unwrap();
        assert_eq!((weekly.used_percent, weekly.resets_at), (expected_usage, Some(expected_reset)), "{case}");
        assert_eq!(windows.iter().any(|w| w.window_key == "gemini-5h"), keeps_session, "{case}");
        assert_eq!(calls.lock().unwrap().iter().map(|(h, p)| (h.as_str(), p.as_str())).collect::<Vec<_>>(), expected_calls, "{case}");
    }
}

#[test]
fn google_quota_reset_displacement_keeps_unmeasured_jitter_and_replaces_changed_schedules() {
    use integrations::providers::antigravity::parse_antigravity_summary;

    let at = Utc::now();
    let reset = at + TimeDelta::hours(2);
    let mut account = pool::parse_credentials("a.json", &json!({"type":"google","access_token":"a"}), false).unwrap().remove(0);
    for (old_reset, new_reset, observed_at, expected_usage) in [
        (Some(reset), Some(reset + TimeDelta::minutes(6)), at, None),
        (Some(reset), Some(reset + TimeDelta::minutes(5)), at, Some(100.0)),
        (None, Some(reset), at, None),
        (Some(reset), None, at, Some(100.0)),
        (None, None, at, Some(100.0)),
        (Some(reset), None, at - TimeDelta::seconds(1), Some(100.0)),
    ] {
        account.windows = parse_antigravity_summary(
            &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0,"resetTime":old_reset}]}),
            at - TimeDelta::seconds(1),
        );
        let windows =
            parse_antigravity_summary(&json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","resetTime":new_reset}]}), observed_at);
        merge_probe_windows(&mut account, windows, true, &BTreeSet::new(), at);
        assert_eq!(account.windows[0].used_percent, expected_usage, "{old_reset:?} -> {new_reset:?} at {observed_at}");
        assert_eq!(account.windows[0].resets_at, if expected_usage.is_none() { new_reset } else { old_reset });
    }
}

#[test]
fn google_quota_summary_omissions_only_replace_bucket_wide_windows_in_covered_scopes() {
    use integrations::providers::antigravity::parse_antigravity_summary;

    let at = Utc::now();
    let reset = at + TimeDelta::hours(2);
    let mut account = pool::parse_credentials("a.json", &json!({"type":"google","access_token":"a"}), false).unwrap().remove(0);
    account.windows = parse_antigravity_summary(
        &json!({"buckets":[
            {"bucketId":"gemini-5h","window":"5h","remainingFraction":0,"resetTime":reset},
            {"bucketId":"3p-5h","window":"5h","remainingFraction":0,"resetTime":reset},
            {"bucketId":"gemini-argon-5h","window":"5h","remainingFraction":0,"resetTime":reset}
        ]}),
        at - TimeDelta::seconds(1),
    );
    let mut concrete = account.windows.iter().find(|w| w.window_key == "3p-5h").unwrap().clone();
    concrete.window_key = "model-o3-mini".into();
    concrete.scope_model = Some("o3-mini".into());
    account.windows.push(concrete);
    let windows = parse_antigravity_summary(
        &json!({"buckets":[
            {"bucketId":"gemini-session","window":"5h","remainingFraction":1,"resetTime":reset},
            {"bucketId":"3p-session","window":"5h","remainingFraction":1,"resetTime":reset}
        ]}),
        at,
    );
    merge_probe_windows(&mut account, windows, true, &BTreeSet::new(), at);
    assert_eq!(
        account.windows.iter().map(|w| (w.window_key.as_str(), w.used_percent)).collect::<Vec<_>>(),
        [("3p-session", Some(0.0)), ("gemini-argon-5h", Some(100.0)), ("gemini-session", Some(0.0)), ("model-o3-mini", Some(100.0))]
    );
}

#[tokio::test]
async fn sse_quota_exhaustion_cools_only_the_requested_google_scope() {
    let mock = serve(Router::new().route(
        "/v1internal:streamGenerateContent",
        post(|headers: HeaderMap| async move {
            if router::bearer(&headers) == Some("google-a.json") {
                (
                    [("content-type", "text/event-stream")],
                    concat!(
                        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"started\"}]}}]}\n\n",
                        "data: {\"error\":{\"code\":429,\"status\":\"RESOURCE_EXHAUSTED\"}}\n\n",
                    ),
                )
                    .into_response()
            } else {
                "alternate".into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.policy.strategy = FillFirst;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let infer =
        |model| http.request("POST", "/v1internal:streamGenerateContent").bearer_auth("inference-fixture").json(&json!({"model":model}));
    assert!(infer("gemini-neon").send().await.unwrap().text().await.unwrap().contains("RESOURCE_EXHAUSTED"));
    {
        let state = proxy.state.read().await;
        let a = &state.pool.accounts["google-a.json"];
        assert!(a.cooldown.is_none());
        assert!(!a.eligible(Utc::now(), "gemini-neon"));
        assert!(a.eligible(Utc::now(), "claude-sonnet"));
        assert!(state.usage_refreshes.contains_key(&(a.id.clone(), None)));
    }
    assert_eq!(infer("gemini-neon").send().await.unwrap().text().await.unwrap(), "alternate");
}

#[tokio::test]
async fn identical_failures_wake_hub_at_the_alert_threshold() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = fixture(&dir, &mock);
    let account = proxy.state.read().await.pool.accounts["a.json"].clone();
    for (kind, threshold) in [(AccountErrorKind::ProbeFailed, 2), (AccountErrorKind::UpstreamUnavailable, 3), (AccountErrorKind::Other, 2)]
    {
        for n in 1..=threshold {
            let err = local_error(kind, AccountErrorSource::Inference, "Identical failure");
            proxy.report_account_error(&account, &err).await;
            if n == 1 || n == threshold {
                tokio::time::timeout(Duration::from_millis(100), proxy.hub_sync_notify.notified()).await.unwrap();
            } else {
                assert!(tokio::time::timeout(Duration::from_millis(10), proxy.hub_sync_notify.notified()).await.is_err());
            }
        }
    }
}

#[tokio::test]
async fn diagnostic_timeout_fails_over_and_keeps_the_prefix_of_a_client_error() {
    let mock = serve(Router::new().route(
        "/v1/messages",
        post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
            if body["case"] == "client" {
                let head = futures_util::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"prefix"))]);
                let tail = futures_util::stream::once(async {
                    tokio::time::sleep(Duration::from_millis(3300)).await;
                    Ok::<_, std::io::Error>(Bytes::from_static(b" suffix"))
                });
                (StatusCode::UNPROCESSABLE_ENTITY, Body::from_stream(futures_util::StreamExt::chain(head, tail))).into_response()
            } else if router::bearer(&headers) == Some("upstream-fixture-a") {
                let pending = futures_util::stream::pending::<Result<Bytes, std::io::Error>>();
                (StatusCode::SERVICE_UNAVAILABLE, Body::from_stream(pending)).into_response()
            } else {
                "alternate".into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    proxy.state.write().await.pool.policy.strategy = FillFirst;
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let invoke =
        |case| http.request("POST", "/v1/messages").bearer_auth("inference-fixture").json(&json!({"model":"claude-fixture","case":case}));
    let (failed_over, client) = tokio::time::timeout(Duration::from_secs(6), async {
        tokio::join!(async { invoke("outage").send().await.unwrap().text().await.unwrap() }, async {
            let response = invoke("client").send().await.unwrap();
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
            response.text().await.unwrap()
        })
    })
    .await
    .unwrap();
    assert_eq!(failed_over, "alternate");
    assert_eq!(client, "prefix suffix");
}

#[tokio::test]
async fn provenance_oauth_discovers_all_antigravity_enrollments_and_deduplicates_acp_token() {
    let dir = Scratch::new();
    let oauth_dir = dir.join("provenance-oauth");
    config::private_dir(&oauth_dir).unwrap();
    let user = hub_sync::source_identity().1;

    // Seed one active ACP profile sharing refresh-1 (opaque hash directory name, as T3 Code writes it).
    let active_hash = "ac0a3dfd6dddb20962cecff6ee5fe65e19d3923be20e52c5ab52ff877f7e4c32";
    let acp_dir = dir.join(&format!("userdata/providers/antigravity/{active_hash}/antigravity-acp"));
    config::write_private(
        &acp_dir.join("acp_token.json"),
        &serde_json::to_vec(&json!({
            "refresh_token": "refresh-1",
            "client_id": "agy-client",
            "client_secret": "agy-secret",
            "project_id": "aicode-consumers"
        }))
        .unwrap(),
        true,
    )
    .unwrap();

    // Create 3 manifests: two google/antigravity enrollments + one unrelated openai manifest.
    for (file, body) in [
        (format!("{user}-google.json"), json!({"target":{"provider":"google","profile":"antigravity","user":user}})),
        (format!("{user}-google-filiz.json"), json!({"target":{"provider":"google","profile":"antigravity","user":user}})),
        (format!("{user}-openai-main.json"), json!({"target":{"provider":"openai","profile":"codex","user":user}})),
    ] {
        config::write_private(&oauth_dir.join(file), &serde_json::to_vec(&body).unwrap(), true).unwrap();
    }

    let fake_bin = dir.join("fake-provenance-oauth");
    fs::write(
        &fake_bin,
        "#!/bin/sh\n\
         case \"$2\" in\n\
           *-google.json) printf '{\"client_id\":\"agy-client\",\"client_secret\":\"agy-secret\",\"project_id\":\"aicode-consumers\",\"refresh_token\":\"refresh-1\"}' ;;\n\
           *-google-filiz.json) printf '{\"client_id\":\"agy-client\",\"client_secret\":\"agy-secret\",\"project_id\":\"aicode-consumers\",\"refresh_token\":\"refresh-2\"}' ;;\n\
           *) exit 1 ;;\n\
         esac\n",
    )
    .unwrap();
    fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o700)).unwrap();

    let mock = serve(Router::new()).await;
    let config = Config {
        bind: config::DEFAULT_BIND.parse().unwrap(),
        home: dir.0.clone(),
        t3code_home: dir.0.clone(),
        state_dir: dir.join("state"),
        account_defaults_file: None,
        routing_config_file: None,
        auth_dir: dir.join("auth"),
        discover_local: true,
        exclude_local_lanes: Default::default(),
        provenance_oauth_dir: oauth_dir,
        provenance_oauth_bin: Some(fake_bin),
        client_key: "inference-fixture".into(),
        management_key: "management-fixture".into(),
        usage_key: "usage-fixture".into(),
        anthropic: mock.0.clone(),
        openai: mock.0.clone(),
        codex: mock.0.clone(),
        antigravity: mock.0.clone(),
        url: config::DEFAULT_URL.into(),
    };
    let proxy = Arc::new(Proxy::new(config).unwrap());
    proxy.discover_local_commands().await;

    let state = proxy.state.read().await;
    let mut google: Vec<_> =
        state.pool.accounts.values().filter(|a| a.lane == Lane::Google).map(|a| (a.label.clone(), a.refresh.clone())).collect();
    google.sort();
    assert_eq!(
        google,
        vec![("google".to_owned(), Some("refresh-1".to_owned())), ("google-filiz".to_owned(), Some("refresh-2".to_owned())),]
    );
}

#[tokio::test]
async fn provenance_oauth_reloads_new_enrollment_on_google_auth_miss_and_throttles() {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    let dir = Scratch::new();
    let oauth_dir = dir.join("provenance-oauth");
    config::private_dir(&oauth_dir).unwrap();
    let user = hub_sync::source_identity().1;

    config::write_private(
        &oauth_dir.join(format!("{user}-google.json")),
        &serde_json::to_vec(&json!({"target":{"provider":"google","profile":"antigravity","user":user}})).unwrap(),
        true,
    )
    .unwrap();

    let calls_file = dir.join("provenance-calls");
    let rotated_flag = dir.join("rotated-google");
    let fake_bin = dir.join("fake-provenance-oauth");
    fs::write(
        &fake_bin,
        format!(
            "#!/bin/sh\n\
             printf 'x\\n' >> {}\n\
             case \"$2\" in\n\
               *-google.json) if [ -f {} ]; then printf '{{\"client_id\":\"agy-client\",\"client_secret\":\"agy-secret\",\"project_id\":\"aicode-consumers\",\"refresh_token\":\"refresh-1-rotated\"}}'; else printf '{{\"client_id\":\"agy-client\",\"client_secret\":\"agy-secret\",\"project_id\":\"aicode-consumers\",\"refresh_token\":\"refresh-1\"}}'; fi ;;\n\
               *-google-new.json) printf '{{\"client_id\":\"agy-client\",\"client_secret\":\"agy-secret\",\"project_id\":\"aicode-consumers\",\"refresh_token\":\"refresh-new\"}}' ;;\n\
               *-google-third.json) printf '{{\"client_id\":\"agy-client\",\"client_secret\":\"agy-secret\",\"project_id\":\"aicode-consumers\",\"refresh_token\":\"refresh-third\"}}' ;;\n\
               *) exit 1 ;;\n\
             esac\n",
            calls_file.display(),
            rotated_flag.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o700)).unwrap();

    let second_client_waiting = Arc::new(Notify::new());
    let hydration_started = Arc::new(Notify::new());
    let second_client_done = Arc::new(Notify::new());
    let pool_lookups = Arc::new(AtomicUsize::new(0));
    let mock = serve(
        Router::new()
            .route(
                "/test/google-token",
                post(|body: String| async move {
                    let token = if body.contains("refresh_token=refresh-new") {
                        "ya29.pool-new"
                    } else if body.contains("refresh_token=refresh-third") {
                        "ya29.pool-third"
                    } else {
                        "ya29.pool-1"
                    };
                    axum::Json(json!({"access_token": token, "expires_in": 3600})).into_response()
                }),
            )
            .route(
                "/test/google-tokeninfo",
                post({
                    let second_client_done = second_client_done.clone();
                    move |body: String| {
                        let second_client_waiting = second_client_waiting.clone();
                        let hydration_started = hydration_started.clone();
                        let second_client_done = second_client_done.clone();
                        let pool_lookups = pool_lookups.clone();
                        async move {
                            match body.as_str() {
                                "access_token=ya29.pool-1" => axum::Json(json!({
                                    "aud": "agy-client",
                                    "email": "one@example.test",
                                    "email_verified": "true",
                                    "expires_in": "3599"
                                }))
                                .into_response(),
                                "access_token=ya29.client-new" | "access_token=ya29.client-new-second" | "access_token=ya29.pool-new" => {
                                    match body.as_str() {
                                        "access_token=ya29.client-new" => second_client_waiting.notified().await,
                                        "access_token=ya29.client-new-second" => {
                                            second_client_waiting.notify_one();
                                            hydration_started.notified().await;
                                        }
                                        _ if pool_lookups.fetch_add(1, Relaxed) == 0 => {
                                            hydration_started.notify_one();
                                            second_client_done.notified().await;
                                        }
                                        _ => {}
                                    }
                                    axum::Json(json!({
                                        "aud": "agy-client",
                                        "email": "new@example.test",
                                        "email_verified": "true",
                                        "expires_in": "3599"
                                    }))
                                    .into_response()
                                }
                                "access_token=ya29.client-unknown" => axum::Json(json!({
                                    "aud": "agy-client",
                                    "email": "unknown@example.test",
                                    "email_verified": "true",
                                    "expires_in": "3599"
                                }))
                                .into_response(),
                                _ => StatusCode::BAD_REQUEST.into_response(),
                            }
                        }
                    }
                }),
            ),
    )
    .await;

    let config = Config {
        bind: config::DEFAULT_BIND.parse().unwrap(),
        home: dir.0.clone(),
        t3code_home: dir.0.clone(),
        state_dir: dir.join("state"),
        account_defaults_file: None,
        routing_config_file: None,
        auth_dir: dir.join("auth"),
        discover_local: true,
        exclude_local_lanes: Default::default(),
        provenance_oauth_dir: oauth_dir.clone(),
        provenance_oauth_bin: Some(fake_bin),
        client_key: "inference-fixture".into(),
        management_key: "management-fixture".into(),
        usage_key: "usage-fixture".into(),
        anthropic: mock.0.clone(),
        openai: mock.0.clone(),
        codex: mock.0.clone(),
        antigravity: mock.0.clone(),
        url: config::DEFAULT_URL.into(),
    };
    let mut proxy = Proxy::new(config).unwrap();
    proxy.management_mock = Some(mock.0.clone());
    let proxy = Arc::new(proxy);
    async fn google_count(proxy: &Proxy) -> usize {
        proxy.state.read().await.pool.accounts.values().filter(|a| a.lane == Lane::Google).count()
    }
    proxy.discover_local_commands().await;
    assert_eq!(google_count(&proxy).await, 1);
    let rev_before = proxy.state.read().await.pool.revision;
    let calls_before_reload = fs::read_to_string(&calls_file).unwrap().lines().count();

    // A new enrollment arrives after startup; concurrent authorize_google callers both succeed.
    config::write_private(
        &oauth_dir.join(format!("{user}-google-new.json")),
        &serde_json::to_vec(&json!({"target":{"provider":"google","profile":"antigravity","user":user}})).unwrap(),
        true,
    )
    .unwrap();
    // The second caller sees the new enrollment after discovery starts the throttle,
    // but before the first caller has written its verified email.
    let second = async {
        let ok = proxy.authorize_google("ya29.client-new-second").await;
        second_client_done.notify_one();
        ok
    };
    let (first_ok, second_ok) =
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(proxy.authorize_google("ya29.client-new"), second) })
            .await
            .unwrap();
    assert!(first_ok && second_ok, "first: {first_ok}, second: {second_ok}");
    assert_eq!(google_count(&proxy).await, 2);
    assert!(proxy.state.read().await.pool.revision > rev_before);

    // An immediate follow-up miss is throttled and does not re-spawn provenance-oauth.
    let calls_after_reload = fs::read_to_string(&calls_file).unwrap().lines().count();
    assert_eq!(calls_after_reload, calls_before_reload + 2, "one discovery pass reads both manifests");
    assert!(!proxy.authorize_google("ya29.client-unknown").await);
    assert_eq!(fs::read_to_string(&calls_file).unwrap().lines().count(), calls_after_reload);

    // Rotating a discovered account's refresh token preserves operator overrides (disabled/priority/weight/note).
    let google_id = {
        let mut state = proxy.state.write().await;
        let account = state.pool.accounts.values_mut().find(|a| a.lane == Lane::Google && a.label == "google").unwrap();
        account.disabled = true;
        account.priority = 7;
        account.weight = 3;
        account.note = Some("paused by operator".into());
        account.id.clone()
    };
    let rev_before_rotation = proxy.state.read().await.pool.revision;
    fs::write(&rotated_flag, "1").unwrap();
    // Explicit unthrottled refresh picks up the rotated token and another newly deployed manifest.
    config::write_private(
        &oauth_dir.join(format!("{user}-google-third.json")),
        &serde_json::to_vec(&json!({"target":{"provider":"google","profile":"antigravity","user":user}})).unwrap(),
        true,
    )
    .unwrap();
    assert!(proxy.refresh_local_commands(Duration::ZERO).await);
    assert_eq!(google_count(&proxy).await, 3);
    let state = proxy.state.read().await;
    assert!(state.pool.revision > rev_before_rotation);
    let rotated = state.pool.accounts.get(&google_id).unwrap();
    assert_eq!(rotated.refresh.as_deref(), Some("refresh-1-rotated"));
    assert!(rotated.disabled);
    assert_eq!(rotated.priority, 7);
    assert_eq!(rotated.weight, 3);
    assert_eq!(rotated.note.as_deref(), Some("paused by operator"));
}

#[tokio::test]
async fn google_auth_miss_reloads_after_concurrent_discovery_expires() {
    let inspection_started = Arc::new(Notify::new());
    let enrollment_ready = Arc::new(Notify::new());
    let mock = serve(
        Router::new()
            .route("/test/google-token", post(|| async { axum::Json(json!({"access_token":"ya29.pool-new","expires_in":3600})) }))
            .route(
                "/test/google-tokeninfo",
                post({
                    let inspection_started = inspection_started.clone();
                    let enrollment_ready = enrollment_ready.clone();
                    move |body: String| {
                        let inspection_started = inspection_started.clone();
                        let enrollment_ready = enrollment_ready.clone();
                        async move {
                            if body == "access_token=ya29.client-new" {
                                inspection_started.notify_one();
                                enrollment_ready.notified().await;
                            }
                            axum::Json(json!({"aud":"agy-client","email":"new@example.test","email_verified":true,"expires_in":3599}))
                        }
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    let fake_bin = dir.join("fake-provenance-oauth");
    fs::write(
        &fake_bin,
        b"#!/bin/sh\nprintf '%s' '{\"client_id\":\"agy-client\",\"client_secret\":\"agy-secret\",\"refresh_token\":\"refresh-new\"}'\n",
    )
    .unwrap();
    fs::set_permissions(&fake_bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(fake_bin);
    let mut proxy = Proxy::new(config).unwrap();
    proxy.management_mock = Some(mock.0.clone());
    proxy.state.write().await.pool.insert(
        pool::parse_credentials(
            "google-existing.json",
            &json!({"type":"antigravity","client_id":"agy-client","email":"existing@example.test","access_token":"ya29.pool-existing"}),
            true,
        )
        .unwrap(),
    );

    let enroll = async {
        inspection_started.notified().await;
        assert!(proxy.refresh_local_commands(Duration::from_secs(15)).await);
        // Age that completed pass without making the test wait out the throttle.
        *proxy.local_discovery.lock().await = Some(Instant::now() - Duration::from_secs(16));
        let user = &proxy.source_user;
        config::write_private(
            &proxy.config.provenance_oauth_dir.join(format!("{user}-google-new.json")),
            &serde_json::to_vec(&json!({"target":{"provider":"google","profile":"antigravity","user":user}})).unwrap(),
            true,
        )
        .unwrap();
        enrollment_ready.notify_one();
    };
    let (authorized, ()) =
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(proxy.authorize_google("ya29.client-new"), enroll) })
            .await
            .unwrap();
    assert!(authorized, "the auth miss must reload the enrollment added after the expired pass");
}

#[tokio::test]
async fn expired_claude_token_reloads_from_disk_and_activity_preserves_effort() {
    let seen_auth = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured = seen_auth.clone();
    let mock = serve(
        Router::new()
            .route(
                "/v1/messages",
                post(move |headers: HeaderMap| {
                    let captured = captured.clone();
                    async move {
                        if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
                            captured.lock().await.push(auth.to_owned());
                        }
                        axum::Json(json!({"usage":{"input_tokens":10,"output_tokens":5}}))
                    }
                }),
            )
            .route(
                "/api/oauth/usage",
                get(|headers: HeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer reloaded-usage-token");
                    axum::Json(json!({"five_hour":{"utilization":25,"resets_at": Utc::now() + TimeDelta::hours(4)}}))
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let cred_path = dir.0.join("auth/a.json");
    // Mark a.json expired in memory, and write a fresher token to disk.
    {
        let mut state = proxy.state.write().await;
        if let Some(a) = state.pool.accounts.get_mut("a.json") {
            a.expires = Some(Utc::now() - TimeDelta::minutes(5));
        }
        if let Some(b) = state.pool.accounts.get_mut("b.json") {
            b.disabled = true;
        }
    }
    fs::write(
        &cred_path,
        json!({
            "type": "claude",
            "access_token": "reloaded-fresh-token",
            "expires_at": (Utc::now() + TimeDelta::hours(1)).to_rfc3339()
        })
        .to_string(),
    )
    .unwrap();
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let response = http
        .request("POST", "/v1/messages")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"claude-fixture","reasoning":{"effort":"high"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let _ = response.bytes().await.unwrap();
    assert_eq!(seen_auth.lock().await.as_slice(), ["Bearer reloaded-fresh-token"]);
    {
        let state = proxy.state.read().await;
        assert_eq!(state.pool.accounts["a.json"].success, 1, "reloaded account must record request success");
        drop(state);
        let spool = proxy.activity.lock().await;
        let recorded = spool.back().expect("exchange must be recorded");
        assert_eq!(recorded.effort.as_deref(), Some("high"));
        assert_eq!(recorded.attempts[0].effort.as_deref(), Some("high"));
    }
    // Expire again and rotate both access and refresh tokens on disk; refresh_usage must succeed
    // and update windows instead of rejecting with "credential changed during quota refresh".
    let snapshot = {
        let mut state = proxy.state.write().await;
        let a = state.pool.accounts.get_mut("a.json").unwrap();
        a.expires = Some(Utc::now() - TimeDelta::minutes(5));
        a.refresh = Some("old-refresh".into());
        a.clone()
    };
    fs::write(
        &cred_path,
        json!({
            "type": "claude",
            "access_token": "reloaded-usage-token",
            "refresh_token": "new-refresh",
            "expires_at": (Utc::now() + TimeDelta::hours(1)).to_rfc3339()
        })
        .to_string(),
    )
    .unwrap();
    proxy.refresh_usage(&snapshot).await.expect("usage refresh should accept reloaded rotated credentials");
    let state = proxy.state.read().await;
    assert_eq!(state.pool.accounts["a.json"].windows.len(), 1);
    assert_eq!(state.pool.accounts["a.json"].windows[0].used_percent, Some(25.0));
}

#[tokio::test]
async fn google_project_discovery_hydrates_uploads_and_supplies_quota_requests() {
    let mock = serve(
        Router::new()
            .route(
                "/v1internal:loadCodeAssist",
                post(|headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
                    assert_eq!(headers["user-agent"], "antigravity/hub/2.24.0");
                    assert_eq!(body, json!({"metadata":{"ideType":"ANTIGRAVITY"}}));
                    let project = match router::bearer(&headers) {
                        Some("google-upload") => json!(" upload-project "),
                        Some("google-probe") => json!({"id":" probe-project "}),
                        _ => panic!("unexpected Google access token"),
                    };
                    axum::Json(json!({"cloudaicompanionProject": project}))
                }),
            )
            .route("/test/google-tokeninfo", post(|| async { axum::Json(json!({"email_verified":true,"email":"google@example.test"})) }))
            .route(
                "/v1internal:retrieveUserQuotaSummary",
                post(|axum::Json(body): axum::Json<Value>| async move {
                    assert_eq!(body, json!({"project":"probe-project"}));
                    axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0.75}]}))
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let inventory = "/v0/management/auth-files";
    let upload = http
        .management("POST", "/v8/management/credentials?name=upload.json", Some(json!({"type":"google","access_token":"google-upload"})))
        .await;
    assert_eq!(upload.status(), StatusCode::OK);
    let uploaded = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let rows: Value = http.management("GET", inventory, None).await.json().await.unwrap();
            if let Some(row) =
                rows["files"].as_array().unwrap().iter().find(|row| row["id"] == "upload.json" && row["project_id"] == "upload-project")
            {
                break row.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("uploaded project ID should appear in inventory");
    assert_eq!(uploaded["email"], "google@example.test");
    assert_eq!(uploaded["status"], "active");

    let mut account = pool::parse_credentials(
        "probe.json",
        &json!({"type":"google","access_token":"google-probe","email":"existing@example.test"}),
        false,
    )
    .unwrap()
    .remove(0);
    seed_old_google_route(&mut account);
    let revision = {
        let mut state = proxy.state.write().await;
        state.pool.insert(vec![account.clone()]);
        state.pool.revision
    };
    proxy.refresh_usage(&account).await.unwrap();
    {
        let state = proxy.state.read().await;
        let current = &state.pool.accounts["probe.json"];
        assert_eq!(state.pool.revision, revision + 1);
        assert!(current.eligible(Utc::now(), "gemini-neon"));
        assert!(current.cooldown.is_none());
        assert!(current.scoped_cooldowns.is_empty());
        assert!(current.last_error.is_none());
        assert_eq!(current.windows.len(), 1);
        assert_eq!(current.windows[0].used_percent, Some(25.0));
    }
    let rows: Value = http.management("GET", inventory, None).await.json().await.unwrap();
    let probe = rows["files"].as_array().unwrap().iter().find(|row| row["id"] == "probe.json").unwrap();
    assert_eq!(probe["project_id"], "probe-project");
}

#[test]
fn provenance_reload_replaces_the_enrolled_google_project() {
    let mut pool = Pool::default();
    let enrollment = |project, refresh| json!({"access_token":"fixture","refresh_token":refresh,"project_id":project});
    pool::add_provenance_google(&mut pool, "enrollment", enrollment("project-a", "old-refresh"));
    let old = pool.accounts.values_mut().next().unwrap();
    let id = old.id.clone();
    seed_old_google_route(old);
    let old_generation = old.probe_generation;
    pool::add_provenance_google(&mut pool, "enrollment", enrollment("project-b", "old-refresh"));
    let account = &pool.accounts[&id];
    assert_eq!(account.project.as_deref(), Some("project-b"));
    assert!(account.probe_generation > old_generation);
    assert_google_route_cleared(account);

    pool::add_provenance_google(&mut pool, "enrollment", enrollment("project-c", "new-refresh"));
    assert_eq!(pool.accounts.len(), 1);
    assert_eq!(pool.accounts[&id].project.as_deref(), Some("project-c"));
    assert_eq!(pool.accounts[&id].refresh.as_deref(), Some("new-refresh"));
}

#[test]
fn provenance_reload_replaces_an_access_token_without_a_refresh_token() {
    let mut pool = Pool::default();
    let enrollment = |access| json!({"access_token":access,"project_id":"project"});
    pool::add_provenance_google(&mut pool, "enrollment", enrollment("old-token"));
    let old = pool.accounts.values_mut().next().unwrap();
    let id = old.id.clone();
    seed_old_google_route(old);
    let old_generation = old.probe_generation;

    pool::add_provenance_google(&mut pool, "enrollment", enrollment("old-token"));
    assert_eq!(pool.accounts[&id].probe_generation, old_generation);
    assert!(pool.accounts[&id].cooldown.is_some());

    pool::add_provenance_google(&mut pool, "enrollment", enrollment("new-token"));
    let account = &pool.accounts[&id];
    assert_eq!(pool.accounts.len(), 1);
    assert_eq!(account.access, "new-token");
    assert!(account.refresh.is_none());
    assert!(account.probe_generation > old_generation);
    assert_google_route_cleared(account);
}

#[test]
fn provenance_reload_deduplicates_access_token_without_clearing_cooldown() {
    let mut pool = Pool::default();
    let enrollment = |access| json!({"access_token":access,"project_id":"project"});
    pool::add_provenance_google(&mut pool, "a", enrollment("token-a"));
    pool::add_provenance_google(&mut pool, "b", enrollment("token-b"));
    assert_eq!(pool.accounts.len(), 2);
    let b = pool.accounts.values_mut().find(|a| a.label == "b").unwrap();
    seed_old_google_route(b);
    let b_id = b.id.clone();
    let cooldown_until = b.cooldown.unwrap().until;
    let generation = b.probe_generation;
    let revision = pool.revision;

    pool::add_provenance_google(&mut pool, "a", enrollment("token-b"));

    assert_eq!(pool.accounts.len(), 1);
    assert!(pool.revision > revision);
    let b = &pool.accounts[&b_id];
    assert_eq!(b.label, "b");
    assert_eq!(b.access, "token-b");
    assert_eq!(b.cooldown.unwrap().until, cooldown_until);
    assert_eq!(b.probe_generation, generation);
    assert!(!b.eligible(Utc::now(), "gemini-neon"));
}

#[test]
fn provenance_reload_deduplicates_access_rotation_with_unchanged_refresh_token() {
    let mut pool = Pool::default();
    let enrollment = |access| {
        json!({
            "access_token":access,"refresh_token":"refresh-a","client_id":"client-a",
            "client_secret":"secret-a","project_id":"project-a"
        })
    };
    pool::add_provenance_google(&mut pool, "a", enrollment("token-a"));
    pool::add_provenance_google(
        &mut pool,
        "b",
        json!({
            "access_token":"token-b","client_id":"client-b",
            "client_secret":"secret-b","project_id":"project-b"
        }),
    );
    assert_eq!(pool.accounts.len(), 2);
    let b = pool.accounts.values_mut().find(|a| a.label == "b").unwrap();
    seed_old_google_route(b);
    let b = b.clone();

    pool::add_provenance_google(&mut pool, "a", enrollment("token-b"));
    assert_eq!(pool.accounts.len(), 1);
    pool::add_provenance_google(&mut pool, "a", enrollment("token-b"));

    assert_eq!(pool.accounts.len(), 1);
    let survivor = &pool.accounts[&b.id];
    assert_eq!(survivor.access, b.access);
    assert_eq!(survivor.refresh.as_deref(), Some("refresh-a"));
    assert_eq!(survivor.google_client.as_deref(), Some("client-a"));
    assert_eq!(survivor.google_secret.as_deref(), Some("secret-a"));
    assert_eq!(survivor.project, b.project);
    assert_eq!(survivor.cooldown, b.cooldown);
    assert_eq!(survivor.scoped_cooldowns, b.scoped_cooldowns);
    assert_eq!(survivor.last_error, b.last_error);
    assert_eq!(survivor.probe_generation, b.probe_generation);
    assert!(survivor.quarantined(Utc::now()));
    assert!(!survivor.eligible(Utc::now(), "gemini-neon"));
}

#[test]
fn provenance_discovery_keeps_distinct_refresh_tokens_with_shared_access() {
    let mut pool = Pool::default();
    let enrollment = |refresh| {
        json!({
            "access_token":"shared-access","refresh_token":refresh,"client_id":"client",
            "client_secret":"secret","project_id":"project",
            "expires_at":Utc::now().timestamp() + 3600
        })
    };
    pool::add_provenance_google(&mut pool, "a", enrollment("refresh-a"));
    // Check both initial discovery and a reread of the same disk token.
    for _ in 0..2 {
        pool::add_provenance_google(&mut pool, "b", enrollment("refresh-b"));
        assert_eq!(pool.accounts.len(), 2);
        let a = pool.accounts.values().find(|a| a.label == "a").unwrap();
        let b = pool.accounts.values().find(|a| a.label == "b").unwrap();
        assert_eq!(a.refresh.as_deref(), Some("refresh-a"));
        assert_eq!(a.access, "shared-access");
        assert_eq!(b.refresh.as_deref(), Some("refresh-b"));
        assert!(b.access.is_empty());
        assert!(b.expires.is_none());
        assert!(b.eligible(Utc::now(), "gemini-neon"));
    }
}

#[test]
fn provenance_discovery_adopts_refresh_on_access_only_survivor() {
    let mut pool = Pool::default();
    let now = Utc::now().timestamp();
    let enrollment = |refresh, client, secret, expires| {
        json!({
            "access_token":"shared-access","refresh_token":refresh,"client_id":client,
            "client_secret":secret,"expires_at":expires
        })
    };
    pool::add_provenance_google(&mut pool, "a", enrollment(None, "old-client", "old-secret", now + 1800));
    pool::add_provenance_google(&mut pool, "b", enrollment(Some("refresh-b"), "client-b", "secret-b", now + 3600));
    pool::add_provenance_google(&mut pool, "c", enrollment(Some("refresh-c"), "client-c", "secret-c", now + 7200));

    assert_eq!(pool.accounts.len(), 2);
    let a = pool.accounts.values().find(|a| a.label == "a").unwrap();
    let c = pool.accounts.values().find(|a| a.label == "c").unwrap();
    assert_eq!(a.access, "shared-access");
    assert_eq!(a.refresh.as_deref(), Some("refresh-b"));
    assert_eq!(a.google_client.as_deref(), Some("client-b"));
    assert_eq!(a.google_secret.as_deref(), Some("secret-b"));
    assert_eq!(a.expires.unwrap().timestamp(), now + 3600);
    assert!(c.access.is_empty());
    assert_eq!(c.refresh.as_deref(), Some("refresh-c"));
    assert_eq!(c.google_client.as_deref(), Some("client-c"));
    assert_eq!(c.google_secret.as_deref(), Some("secret-c"));
}

#[test]
fn provenance_reload_keeps_distinct_refresh_tokens_without_reusing_quarantined_access() {
    for prior_refresh in ["refresh-a", "old-refresh-a"] {
        let mut pool = Pool::default();
        let enrollment = |access, refresh| {
            json!({
                "access_token":access,"refresh_token":refresh,"client_id":"client",
                "client_secret":"secret","project_id":"project"
            })
        };
        pool::add_provenance_google(&mut pool, "a", enrollment("token-a", prior_refresh));
        pool::add_provenance_google(&mut pool, "b", enrollment("token-b", "refresh-b"));
        let a_id = pool.accounts.values().find(|a| a.label == "a").unwrap().id.clone();
        let b = pool.accounts.values_mut().find(|a| a.label == "b").unwrap();
        seed_old_google_route(b);
        let b = b.clone();

        // The unchanged snapshot must not reinstall the rejected access token on a later reload.
        for _ in 0..2 {
            pool::add_provenance_google(&mut pool, "a", enrollment("token-b", "refresh-a"));
            assert_eq!(pool.accounts.len(), 2);
            let a = &pool.accounts[&a_id];
            assert_eq!(a.refresh.as_deref(), Some("refresh-a"));
            assert!(a.access.is_empty());
            assert!(a.eligible(Utc::now(), "gemini-neon"));
            let survivor = &pool.accounts[&b.id];
            assert_eq!(survivor.refresh.as_deref(), Some("refresh-b"));
            assert_eq!(survivor.access, b.access);
            assert_eq!(survivor.cooldown, b.cooldown);
            assert_eq!(survivor.scoped_cooldowns, b.scoped_cooldowns);
            assert_eq!(survivor.last_error, b.last_error);
            assert!(survivor.quarantined(Utc::now()));
        }
    }
}

#[test]
fn provenance_reload_keeps_the_refresh_token_and_surviving_route_evidence() {
    for (offset, client, secret) in [
        (-600, Some("new-client"), Some("new-secret")),
        (0, Some("new-client"), Some("new-secret")),
        (600, Some("new-client"), None),
        (600, None, Some("new-secret")),
        (600, None, None),
    ] {
        let mut pool = Pool::default();
        let expires = Utc::now().timestamp() + 3600;
        pool::add_provenance_google(&mut pool, "a", json!({"access_token":"old-access","refresh_token":"old-refresh"}));
        let access_only = json!({
            "access_token":"shared-access","expires_at":expires + offset,
            "client_id":"old-client","client_secret":"old-secret","project_id":"project"
        });
        pool::add_provenance_google(&mut pool, "b", access_only.clone());
        assert_eq!(pool.accounts.len(), 2);
        let b = pool.accounts.values_mut().find(|a| a.label == "b").unwrap();
        assert!(b.refresh.is_none());
        seed_old_google_route(b);
        let b_id = b.id.clone();
        let (cooldown, auth, scoped, reset, generation) =
            (b.cooldown, b.last_error.clone(), b.scoped_cooldowns.clone(), b.windows[0].resets_at, b.probe_generation);

        pool::add_provenance_google(
            &mut pool,
            "a",
            json!({
                "access_token":"shared-access","refresh_token":"new-refresh","expires_at":expires,
                "client_id":client,"client_secret":secret,"project_id":"project"
            }),
        );
        // Discovery may reread the survivor's access-only enrollment in the same pass.
        pool::add_provenance_google(&mut pool, "b", access_only);

        assert_eq!(pool.accounts.len(), 1);
        let b = &pool.accounts[&b_id];
        assert_eq!(b.refresh.as_deref(), Some("new-refresh"));
        assert_eq!(b.expires.map(|at| at.timestamp()), Some(expires.max(expires + offset)));
        assert_eq!(b.google_client, client.map(str::to_owned).or_else(|| std::env::var("PROXY_GOOGLE_CLIENT_ID").ok()));
        assert_eq!(b.google_secret, secret.map(str::to_owned).or_else(|| std::env::var("PROXY_GOOGLE_CLIENT_SECRET").ok()));
        assert_eq!(b.cooldown, cooldown);
        assert_eq!(b.last_error, auth);
        assert_eq!(b.scoped_cooldowns, scoped);
        assert_eq!(b.windows[0].resets_at, reset);
        assert_eq!(b.probe_generation, generation);
        assert!(!b.eligible(Utc::now(), "gemini-neon"));
    }
}

#[test]
fn provenance_reload_does_not_mix_oauth_clients_across_refresh_tokens() {
    let mut pool = Pool::default();
    pool::add_provenance_google(&mut pool, "a", json!({"access_token":"old-access"}));
    pool::add_provenance_google(&mut pool, "b", json!({"access_token":"shared-access"}));
    let b_id = pool.accounts.values().find(|a| a.label == "b").unwrap().id.clone();
    pool::add_provenance_google(&mut pool, "a", json!({"access_token":"shared-access","refresh_token":"adopted-refresh"}));
    assert_eq!(pool.accounts.len(), 1);
    let b = pool.accounts.get_mut(&b_id).unwrap();
    assert_eq!(b.refresh.as_deref(), Some("adopted-refresh"));
    // Keep this fixture independent of ambient Google OAuth defaults.
    b.google_client = None;
    b.google_secret = None;

    for refresh in [None, Some("unrelated-refresh")] {
        pool::add_provenance_google(&mut pool, "a", json!({"access_token":"other-access"}));
        assert_eq!(pool.accounts.len(), 2);
        pool::add_provenance_google(
            &mut pool,
            "a",
            json!({"access_token":"shared-access","refresh_token":refresh,"client_id":"wrong-client","client_secret":"wrong-secret"}),
        );
        assert_eq!(pool.accounts.len(), if refresh.is_some() { 2 } else { 1 });
        let b = &pool.accounts[&b_id];
        assert_eq!(b.refresh.as_deref(), Some("adopted-refresh"));
        assert_eq!(b.google_client, None);
        assert_eq!(b.google_secret, None);
    }
}

#[test]
fn provenance_reload_deduplicates_refresh_token_and_enriches_the_retained_route() {
    let mut pool = Pool::default();
    let enrollment = |access, refresh| json!({"access_token":access,"refresh_token":refresh});
    pool::add_provenance_google(&mut pool, "a", enrollment("token-a", "refresh-a"));
    pool::add_provenance_google(&mut pool, "b", enrollment("token-b", "refresh-b"));
    assert_eq!(pool.accounts.len(), 2);
    let b = pool.accounts.values_mut().find(|a| a.label == "b").unwrap();
    seed_old_google_route(b);
    let b_id = b.id.clone();
    let generation = b.probe_generation;

    let mut updated = enrollment("new-token", "refresh-b");
    updated["project_id"] = json!("project");
    pool::add_provenance_google(&mut pool, "a", updated);

    assert_eq!(pool.accounts.len(), 1);
    let b = &pool.accounts[&b_id];
    assert_eq!(b.access, "token-b");
    assert_eq!(b.project.as_deref(), Some("project"));
    assert!(b.probe_generation > generation);
    assert_google_route_cleared(b);
}

#[test]
fn provenance_reload_updates_inherited_but_not_explicit_uploaded_projects() {
    let mut pool = Pool::default();
    let enrollment = |refresh, project| json!({"refresh_token":refresh,"project_id":project});
    for (id, refresh, project) in [("inherited.json", "inherited-refresh", None), ("explicit.json", "explicit-refresh", Some("project-a"))]
    {
        let mut raw = enrollment(refresh, project);
        raw["type"] = json!("google");
        raw["access_token"] = json!("uploaded-token");
        pool.insert(pool::parse_credentials(id, &raw, false).unwrap());
        pool::add_provenance_google(&mut pool, id, enrollment(refresh, Some("project-a")));
        assert_eq!(pool.accounts[id].project.as_deref(), Some("project-a"));
        let old = pool.accounts.get_mut(id).unwrap();
        seed_old_google_route(old);
        old.last_error.as_mut().unwrap().kind = AccountErrorKind::VerificationRequired;
        let old_generation = old.probe_generation;

        pool::add_provenance_google(&mut pool, id, enrollment(refresh, Some("project-b")));
        let account = &pool.accounts[id];
        assert!(!account.local);
        assert_eq!(account.access, "uploaded-token");
        if project.is_none() {
            assert_eq!(account.project.as_deref(), Some("project-b"));
            assert!(account.probe_generation > old_generation);
            assert_google_route_cleared(account);
        } else {
            assert_eq!(account.project.as_deref(), project);
            assert_eq!(account.probe_generation, old_generation);
            assert!(account.cooldown.is_some());
            assert!(account.quarantined(Utc::now()));
        }
    }
    assert_eq!(pool.accounts.len(), 2);
}

#[test]
fn uploaded_google_note_edit_preserves_inherited_project_provenance() {
    let mut pool = Pool::default();
    let id = "upload.json";
    let mut raw = json!({"type":"google","access_token":"uploaded-token","refresh_token":"uploaded-refresh"});
    let enrollment = |project| json!({"refresh_token":"uploaded-refresh","project_id":project});
    pool.insert(pool::parse_credentials(id, &raw, false).unwrap());
    pool::add_provenance_google(&mut pool, "enrollment", enrollment("project-a"));
    let account = pool.accounts.get_mut(id).unwrap();
    seed_old_google_route(account);
    let cooldown = account.cooldown;

    raw["note"] = json!("updated note");
    pool.insert(pool::parse_credentials(id, &raw, false).unwrap());
    let account = &pool.accounts[id];
    assert_eq!(account.note.as_deref(), Some("updated note"));
    assert_eq!(account.project.as_deref(), Some("project-a"));
    assert_eq!(account.cooldown, cooldown);

    pool::add_provenance_google(&mut pool, "enrollment", enrollment("project-b"));
    let account = &pool.accounts[id];
    assert_eq!(account.project.as_deref(), Some("project-b"));
    assert_eq!(account.note.as_deref(), Some("updated note"));
    assert_google_route_cleared(account);
}

fn route_auth_error(until: DateTime<Utc>) -> AccountError {
    let mut error = local_error(AccountErrorKind::AuthExpired, AccountErrorSource::Inference, "test route authentication error");
    error.backoff_until = Some(until);
    error
}

fn seed_old_google_route(account: &mut Account) {
    let now = Utc::now();
    let until = now + TimeDelta::minutes(10);
    let cooldown = pool::Cooldown::new(until, true, Utc::now());
    account.cooldown = Some(cooldown);
    account.scoped_cooldowns.insert("gemini".into(), cooldown);
    account.last_error = Some(route_auth_error(until));
    account.windows = integrations::providers::antigravity::parse_antigravity_summary(
        &json!({"buckets":[{"bucketId":"gemini-5h","remainingFraction":0.0,"resetTime":until}]}),
        now,
    );
    account.google_fallback_keys.insert(account.windows[0].window_key.clone());
    account.observed = Some(now);
}

fn assert_google_route_cleared(account: &Account) {
    assert!(account.cooldown.is_none());
    assert!(account.scoped_cooldowns.is_empty());
    assert!(account.last_error.is_none());
    assert!(account.windows.is_empty());
    assert!(account.google_fallback_keys.is_empty());
    assert!(account.observed.is_none());
}

#[tokio::test]
async fn google_hydration_discards_evidence_from_the_projectless_route() {
    let mock = serve(
        Router::new().route("/v1internal:loadCodeAssist", post(|| async { axum::Json(json!({"cloudaicompanionProject":"discovered"})) })),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let mut accounts =
        pool::parse_credentials("google.json", &json!({"type":"google","access_token":"fixture","email":"person@example.test"}), false)
            .unwrap();
    seed_old_google_route(&mut accounts[0]);
    accounts[0].last_error.as_mut().unwrap().kind = AccountErrorKind::VerificationRequired;
    let old_generation = accounts[0].probe_generation;
    proxy.state.write().await.pool.insert(accounts);
    proxy.hydrate_google_metadata().await;
    let state = proxy.state.read().await;
    let account = &state.pool.accounts["google.json"];
    assert_eq!(account.project.as_deref(), Some("discovered"));
    assert_google_route_cleared(account);
    assert!(account.probe_generation > old_generation);
}

#[test]
fn provenance_enriches_nonlocal_google_without_relabeling() {
    let mut pool = Pool::default();
    let mut uploaded = pool::parse_credentials(
        "upload.json",
        &json!({"type":"google","access_token":"uploaded-token","refresh_token":"shared-refresh"}),
        false,
    )
    .unwrap()
    .remove(0);
    uploaded.google_client = None;
    uploaded.google_secret = None;
    pool.insert(vec![uploaded]);
    pool::add_provenance_google(
        &mut pool,
        "provenance-label",
        json!({"refresh_token":"shared-refresh","client_id":"client","client_secret":"secret","project_id":"project","email":"person@example.test"}),
    );
    assert_eq!(pool.accounts.len(), 1);
    let account = &pool.accounts["upload.json"];
    assert!(!account.local);
    assert_eq!(account.label, "upload.json");
    assert_eq!(account.google_client.as_deref(), Some("client"));
    assert_eq!(account.google_secret.as_deref(), Some("secret"));
    assert_eq!(account.project.as_deref(), Some("project"));
    assert_eq!(account.email.as_deref(), Some("person@example.test"));
}

#[tokio::test]
async fn local_claude_unauthorized_reloads_and_retries_management_and_quota() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let mock = serve(Router::new().route(
        "/api/oauth/usage",
        get({
            let seen = seen.clone();
            move |headers: HeaderMap| {
                let seen = seen.clone();
                async move {
                    let token = router::bearer(&headers).unwrap();
                    seen.lock().await.push(token.to_owned());
                    match token {
                        "local-management" if !headers.contains_key("anthropic-beta") => token.to_owned().into_response(),
                        "local-old" | "local-management" => StatusCode::UNAUTHORIZED.into_response(),
                        "local-usage" => axum::Json(json!({"five_hour":{"utilization":25}})).into_response(),
                        _ => panic!("unexpected Claude access token"),
                    }
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let profiles = dir.join(".config/meridian-opencode/profiles.json");
    let write = |token| {
        config::write_private(
            &profiles,
            json!({"profiles":{"test":{"access_token":token,"expires_at":Utc::now() + TimeDelta::hours(1)}}}).to_string().as_bytes(),
            true,
        )
        .unwrap();
    };
    write("local-old");
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    let mut proxy = Proxy::new(config).unwrap();
    proxy.management_mock = Some(mock.0.clone());
    let proxy = Arc::new(proxy);
    let account = proxy.state.read().await.pool.accounts.values().find(|a| a.access == "local-old").unwrap().clone();
    assert!(account.local);
    write("local-management");
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let call = || {
        http.management(
            "POST",
            "/v0/management/api-call",
            Some(json!({
                "auth_index":account.auth_index,"method":"GET","url":mock.0.join("/api/oauth/usage").unwrap().as_str(),
                "header":{"authorization":"Bearer $TOKEN$"}
            })),
        )
    };
    let reply: Value = call().await.json().await.unwrap();
    assert_eq!(reply["status_code"], 200);
    assert_eq!(reply["body"], "[REDACTED]");
    assert_eq!(seen.lock().await.as_slice(), ["local-old", "local-management"]);

    write("local-usage");
    let snapshot = proxy.state.read().await.pool.accounts[&account.id].clone();
    proxy.refresh_usage(&snapshot).await.unwrap();
    assert_eq!(seen.lock().await.as_slice(), ["local-old", "local-management", "local-management", "local-usage"]);
    let state = proxy.state.read().await;
    assert_eq!(state.pool.accounts[&account.id].windows[0].used_percent, Some(25.0));
    assert!(!state.pool.accounts[&account.id].probe_failed);
}

#[test]
fn local_discovery_skips_expired_oauth_and_excluded_providers() {
    const CHILD: &str = "PROXY_DISCOVERY_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let dir = Scratch::new();
        // Isolate discovery's environment inputs from other tests and the host.
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::local_discovery_skips_expired_oauth_and_excluded_providers"])
            .env_clear()
            .env(CHILD, "1")
            .env("USER", "fleetix-proxy-discovery-fixture")
            .env("CLAUDE_CONFIG_DIR", dir.join(".claude"))
            .env("CODEX_HOME", dir.join(".codex"))
            .env("XDG_DATA_HOME", dir.join(".local/share"))
            .env("ANTHROPIC_API_KEY", "env-claude")
            .env("OPENAI_API_KEY", "env-codex")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let home = PathBuf::from(std::env::var_os("CODEX_HOME").unwrap()).parent().unwrap().to_owned();
    let endpoint = config::origin(config::DEFAULT_URL).unwrap();
    let mut config = Config {
        bind: config::DEFAULT_BIND.parse().unwrap(),
        home: home.clone(),
        t3code_home: home.clone(),
        state_dir: home.join("state"),
        account_defaults_file: None,
        routing_config_file: None,
        auth_dir: home.join("auth"),
        discover_local: true,
        exclude_local_lanes: Default::default(),
        provenance_oauth_dir: home.join("enrollments"),
        provenance_oauth_bin: None,
        client_key: String::new(),
        management_key: String::new(),
        usage_key: String::new(),
        anthropic: endpoint.clone(),
        openai: endpoint.clone(),
        codex: endpoint.clone(),
        antigravity: endpoint,
        url: config::DEFAULT_URL.into(),
    };
    let expired = Utc::now() - TimeDelta::minutes(5);
    let write = |path: &str, body: Value| config::write_private(&home.join(path), body.to_string().as_bytes(), true).unwrap();
    write(".claude/.credentials.json", json!({"access_token":"expired-claude","expires_at":expired}));
    write(".codex/auth.json", json!({"tokens":{"access_token":"expired-codex"},"expires_at":expired}));
    write(
        ".local/share/opencode/auth.json",
        json!({
            "anthropic":{"access":"opencode-claude"},"opencode-go":{"key":"keep-opencode-go"}
        }),
    );
    write("userdata/providers/antigravity/test/antigravity-acp/acp_token.json", json!({"access_token":"t3-google"}));
    write("auth/explicit.json", json!({"type":"codex","access_token":"explicit-codex","expires_at":expired}));
    let base = Pool::load(&config).unwrap();
    let has = |pool: &Pool, token: &str| pool.accounts.values().any(|a| a.access == token);
    for token in ["env-claude", "env-codex", "opencode-claude", "keep-opencode-go", "t3-google", "explicit-codex"] {
        assert!(has(&base, token), "{token} should be loaded");
    }
    for token in ["expired-claude", "expired-codex"] {
        assert!(!has(&base, token), "{token} should be skipped");
    }
    let opencode_claude = base.accounts.values().find(|a| a.access == "opencode-claude").unwrap();
    assert!(Pool::reload_local(&config, opencode_claude).is_some());
    config.exclude_local_lanes = [Lane::Claude, Lane::Codex, Lane::Google].into();
    assert!(Pool::reload_local(&config, opencode_claude).is_none());
    let filtered = Pool::load(&config).unwrap();
    assert_eq!(filtered.accounts.len(), 2);
    assert!(has(&filtered, "keep-opencode-go"));
    assert_eq!(filtered.accounts["explicit.json"].access, "explicit-codex");
    assert!(!filtered.accounts["explicit.json"].local);
}

#[test]
fn google_project_rewrite_preserves_nested_request_bytes_and_key_order() {
    let original = br#"{"model":"gemini-4-neon-high","pro\u006aect" : "old-proj","request":{"z_key":1,"a_key":2,"nested":{"project":"keep-nested"}},"cloudaicompanionProject":"old-proj"}"#;
    let fields = router::ProjectFields::scan(original).unwrap();
    assert!(router::ProjectFields::scan(br#"{"project":"first","pro\u006aect":"duplicate"}"#).is_none());
    let mut acct = pool::parse_credentials("ag-a.json", &json!({"type":"antigravity","access_token":"tok","project_id":"new-proj"}), false)
        .unwrap()
        .pop()
        .unwrap();
    let rewritten = router::request_body(&Bytes::from_static(original), &fields, &acct);
    let expected = br#"{"model":"gemini-4-neon-high","pro\u006aect" : "new-proj","request":{"z_key":1,"a_key":2,"nested":{"project":"keep-nested"}},"cloudaicompanionProject":"new-proj"}"#;
    assert_eq!(rewritten.as_ref(), expected);
    // When project already matches, body is returned untouched.
    acct.project = Some("old-proj".into());
    let unchanged = router::request_body(&Bytes::from_static(original), &fields, &acct);
    assert_eq!(unchanged.as_ref(), original);
}

#[tokio::test]
async fn t3code_algorithmic_verification_suite_passes() {
    let report = crate::verify::run_all().await;
    assert!(report.passed, "verify-t3code suite failed:\n{}", report.format_human());
    assert_eq!(report.total_count, 9);
}

#[test]
fn ssl_cert_file_loader_accepts_pem_bundle_and_fails_closed() {
    const TEST_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIDITCCAgmgAwIBAgIUTv5/JBwoKAlxeI3tqpcD3gcgQ54wDQYJKoZIhvcNAQEL
BQAwIDEeMBwGA1UEAwwVcHJveHktdGVzdC1jYS5pbnZhbGlkMB4XDTI2MTEyNDIz
NTYzMVoXDTM2MTEyMTIzNTYzMVowIDEeMBwGA1UEAwwVcHJveHktdGVzdC1jYS5p
bnZhbGlkMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAtoZStMjVMYcF
UfK9mWwZXJ46DLQZyc1I2E7AGa9hTHIAMurwWLuYdJ2Dj7gBNDRQonXnykEJK/tt
HJES5YAKgKMX7RnRqKVBSIE1yjrUmS6xUFwqFWkTEuN746JTprabKY5Fsy5aTlxs
llT6xfQiDE8mR9aciUrl80fCoujIUVtiFqcK92bPbnmbVRwIS/QYsI+8etnE5V1B
QHxOqNwEZCqnsZzuUfPQmU+qJJ+NxG3AK1Keu1f8tRV5CrBgcRkjaWbUl7ko68ry
tpvIs7uCB3ufN9DQxvKFnPvVewWnDPcxgHAFZf/pH16/DVR7Bfs3q6sWkTuA0Tk8
/UstfWDgAQIDAQABo1MwUTAdBgNVHQ4EFgQU+TBHItLF8USh+dIyCpIVN+t/1Bww
HwYDVR0jBBgwFoAU+TBHItLF8USh+dIyCpIVN+t/1BwwDwYDVR0TAQH/BAUwAwEB
/zANBgkqhkiG9w0BAQsFAAOCAQEAT9uL7AnikQ1TMc46KJvqpCWXZtFZdvqeLpY2
L1jAUqgyGiFdrjvDvlgLLbkomgzJ4XNX0u0wIYxxAqXN73AylU2H4DkKQ1htPy2R
BHf8He66vDD+bMe0kyuTizSQRN1sMAAaQrWWQrxLfCHaUpeZbj36tefTYXtmwoL8
QzwTJbiulOlSWgZdaSa0MW29Our/8W5vzIOqhaoZS/UadY6x5E3JRIm089eV9dum
TRw38jv6f5x9snvhpU5iqdPhVQ4qlqInaecoAi+umWw3FJwQNKKRjdfjhIf/0iAY
fUzIU8/LOvSpg1rgVwKzTzwyTGAuI0Ch8RiMsNoOOoO/6dXeoA==
-----END CERTIFICATE-----
";
    let dir = std::env::temp_dir().join(format!("fleetix-proxy-ssl-cert-file-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).unwrap();
    let valid = dir.join("ca.pem");
    fs::write(&valid, TEST_CA_PEM).unwrap();
    let client = crate::with_root_certificates_from_path(reqwest::Client::builder(), &valid).expect("valid PEM bundle should load").build();
    assert!(client.is_ok(), "client with valid extra CA should build");

    let empty = dir.join("empty.pem");
    fs::write(&empty, "# comment only\n").unwrap();
    assert!(crate::with_root_certificates_from_path(reqwest::Client::builder(), &empty).is_err());

    let invalid = dir.join("invalid.pem");
    fs::write(&invalid, "-----BEGIN CERTIFICATE-----\nnot-valid-base64!\n-----END CERTIFICATE-----\n").unwrap();
    assert!(crate::with_root_certificates_from_path(reqwest::Client::builder(), &invalid).is_err());

    let missing = dir.join("missing.pem");
    assert!(crate::with_root_certificates_from_path(reqwest::Client::builder(), &missing).is_err());

    let nix_sentinel = Path::new("/no-cert-file.crt");
    if !nix_sentinel.exists() {
        assert!(crate::with_root_certificates_from_path(reqwest::Client::builder(), nix_sentinel).is_ok());
    }
    let _ = fs::remove_dir_all(&dir);
}

fn codex_jwt(account_id: &str, user_id: &str, exp: i64) -> String {
    let payload = URL_SAFE_NO_PAD.encode(
        json!({
            "exp": exp,
            "email": "operator@example.test",
            "https://api.openai.com/auth": {
                "chatgpt_account_id": account_id,
                "chatgpt_user_id": user_id,
                "chatgpt_plan_type": "pro"
            }
        })
        .to_string(),
    );
    format!("e30.{payload}.fake")
}

#[test]
fn local_codex_oauth_discovery_keeps_distinct_bearers_with_shared_refresh() {
    let mut pool = Pool::default();
    let credential = |access| json!({"type":"codex","access_token":access,"refresh_token":"shared"});
    pool.insert(pool::parse_credentials("uploaded.json", &credential("uploaded-bearer"), false).unwrap());
    pool::add_opencode(&mut pool, &json!({"openai":credential("local-bearer")}), &BTreeSet::new());

    let uploaded = &pool.accounts["uploaded.json"];
    let local = pool.accounts.values().find(|a| a.local).expect("distinct local Codex bearer must not be suppressed");
    assert_eq!(local.access, "local-bearer");
    assert_eq!(local.refresh.as_deref(), Some("shared"));
    assert_eq!(local.refresh, uploaded.refresh);
    assert!(local.verified_codex_identity.is_none() && uploaded.verified_codex_identity.is_none());
}

#[test]
fn local_codex_oauth_sources_deduplicate_only_exact_unverified_bearers() {
    let mut pool = Pool::default();
    let credential = |access| json!({"type":"codex","access_token":access,"refresh_token":"shared"});
    pool.insert(pool::parse_credentials("local-codex.json", &credential("codex-bearer"), true).unwrap());

    pool::add_opencode(&mut pool, &json!({"openai":credential("codex-bearer")}), &BTreeSet::new());
    assert_eq!(pool.accounts.len(), 1);
    pool::add_opencode(&mut pool, &json!({"openai":credential("opencode-bearer")}), &BTreeSet::new());
    assert_eq!(pool.accounts.len(), 2);
    assert!(pool.accounts.values().all(|a| a.local && a.verified_codex_identity.is_none() && a.refresh.as_deref() == Some("shared")));
}

#[test]
fn local_codex_rediscovery_keeps_verified_identity_bound_to_retained_access() {
    let local = json!({"openai":{"type":"codex","access_token":"disk-bearer","refresh_token":"shared"}});
    let excluded = BTreeSet::new();
    let mut pool = Pool::default();
    pool::add_opencode(&mut pool, &local, &excluded);
    let account = pool.accounts.values_mut().next().unwrap();
    account.replace_access("rotated-bearer".into());
    let mut rows = pool::parse_opencode_candidates(&local, &excluded);
    rows[0].accounts[0].verified_codex_identity = Some(("workspace".into(), "operator".into()));
    pool::add_opencode_candidates(&mut pool, rows);
    let account = pool.accounts.values().next().unwrap();
    assert_eq!(account.access, "rotated-bearer");
    assert!(account.verified_codex_identity.is_none());
}

#[test]
fn provenance_codex_opaque_refresh_uses_chatgpt_workspace_not_opencode_credential_id() {
    let expires = 4_000_000_000_i64;
    let initial = pool::provenance_openai_account(
        "enrolled",
        "manifest.json".into(),
        codex_jwt("ws-a", "user-a", expires),
        (expires * 1000) as u64,
        None,
        None,
    )
    .unwrap();
    assert_eq!(initial.chatgpt_id.as_deref(), Some("ws-a"));
    assert_eq!(initial.chatgpt_user.as_deref(), Some("user-a"));

    for (workspace, user, accepted) in [
        (Some("ws-a"), Some("user-a"), true),
        (Some("oc-cred-1"), Some("user-a"), false),
        (None, Some("user-a"), false),
        (Some("ws-a"), Some("other-user"), false),
        (Some("ws-a"), None, false),
        (Some("ws-a"), Some("  "), false),
    ] {
        let mut reply = json!({"accessToken":"opaque-refreshed","accountId":"oc-cred-1","expiresAt":expires * 1000});
        if let Some(workspace) = workspace {
            reply["chatgptAccountId"] = json!(workspace);
        }
        if let Some(user) = user {
            reply["chatgptUserId"] = json!(user);
        }
        let access: super::ProvenanceOpenAiAccess = serde_json::from_value(reply).unwrap();
        let refreshed = access.into_account("enrolled", "manifest.json".into()).unwrap();
        assert_eq!(refreshed.chatgpt_id.as_deref(), workspace);
        assert_eq!(initial.accepts_provenance_openai(&refreshed), accepted);
    }
}

#[test]
fn provenance_codex_requires_valid_helper_expiry_and_uses_earliest_deadline() {
    let exp = 4_000_000_000_i64;
    let account = |expires_ms| {
        pool::provenance_openai_account("enrolled", "manifest.json".into(), codex_jwt("workspace", "operator", exp), expires_ms, None, None)
    };
    let helper_exp = exp * 1000 - 1234;
    assert_eq!(account(helper_exp as u64).unwrap().expires, DateTime::from_timestamp_millis(helper_exp));
    assert_eq!(account((exp * 1000 + 1234) as u64).unwrap().expires, DateTime::from_timestamp(exp, 0));
    assert!(account(i64::MAX as u64).is_none());
    assert!(account(u64::MAX).is_none());
}

#[tokio::test]
async fn provenance_codex_discovery_refresh_and_401_use_only_locked_access() {
    let dir = Scratch::new();
    let at = Utc::now().timestamp();
    let expired = codex_jwt("workspace", "operator", at - 60);
    let rejected = codex_jwt("workspace", "operator", at + 3600);
    let rotated = codex_jwt("workspace", "operator", at + 7200);
    let auth_dir = dir.join("auth");
    config::private_dir(&auth_dir).unwrap();
    let access_file = dir.join("access");
    let log_file = dir.join("calls");
    let set_access = |token: &str| {
        fs::write(&access_file, json!({"accessToken":token,"accountId":"fallback","expiresAt":(at+3600)*1000}).to_string()).unwrap();
    };
    set_access(&expired);
    let directly_refreshed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fallback_only = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mock = serve(
        Router::new()
            .route(
                "/test/codex-token",
                post({
                    let directly_refreshed = directly_refreshed.clone();
                    move || async move {
                        directly_refreshed.store(true, Ordering::SeqCst);
                        StatusCode::BAD_REQUEST
                    }
                }),
            )
            .route(
                "/backend-api/codex/responses",
                post({
                    let rotated = rotated.clone();
                    let fallback_only = fallback_only.clone();
                    let attempts = attempts.clone();
                    move |headers: axum::http::HeaderMap| async move {
                        let bearer = headers["authorization"].to_str().unwrap().strip_prefix("Bearer ").unwrap();
                        attempts.lock().unwrap().push(bearer.to_owned());
                        let accepted = if fallback_only.load(Ordering::SeqCst) { "fallback" } else { &rotated };
                        if bearer == accepted {
                            (StatusCode::OK, axum::Json(json!({"ok":true}))).into_response()
                        } else {
                            StatusCode::UNAUTHORIZED.into_response()
                        }
                    }
                }),
            ),
    )
    .await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    let manifest = config.provenance_oauth_dir.join(format!("{}-openai-main.json", hub_sync::source_identity().1));
    config::write_private(&manifest, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"openai-caniko2"}}"#, true)
        .unwrap();
    let bin = dir.join("fake-provenance-oauth");
    fs::write(
        &bin,
        format!(
            "#!/bin/sh\n[ \"$1\" = --config ] && [ \"$2\" = '{}' ] || exit 1\n\
         if [ \"$3\" = status ]; then printf '%s\\n' '{{\"state\":\"enrolled\"}}'; exit; fi\n\
         [ \"$3\" = access ] && [ \"$4\" = --proxy ] || exit 1\n\
         shift 4\nprintf '%s\\n' \"$*\" >> '{}'\ncat '{}'\n",
            manifest.display(),
            log_file.display(),
            access_file.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin.clone());
    let mut proxy = Proxy::new(config).unwrap();
    proxy.set_mock_endpoints(mock.0.clone());
    let proxy = Arc::new(proxy);
    proxy.discover_local_commands().await;
    let id = "openai-caniko2";
    let enrolled = proxy.state.read().await.pool.accounts[id].clone();
    assert_eq!(enrolled.access, expired);
    assert_eq!(enrolled.label, id);
    assert_eq!(enrolled.chatgpt_id.as_deref(), Some("workspace"));
    assert_eq!(enrolled.plan.as_deref(), Some("pro"));
    proxy.state.write().await.pool.accounts.get_mut(id).unwrap().success = 9;

    set_access(&rejected);
    let lock = proxy.oauth_lock(id).await;
    let guard = lock.lock().await;
    let locked_refresh = proxy.token_account(&enrolled, false);
    tokio::pin!(locked_refresh);
    assert!(futures_util::poll!(&mut locked_refresh).is_pending());
    assert_eq!(fs::read_to_string(&log_file).unwrap().lines().count(), 1);
    drop(guard);
    let (fresh, concurrent) = tokio::join!(locked_refresh, proxy.token_account(&enrolled, false));
    let fresh = fresh.unwrap();
    assert_eq!(fresh.access, rejected);
    assert_eq!(concurrent.unwrap().access, rejected);
    assert_eq!(fresh.auth_index, enrolled.auth_index);
    assert_eq!(fresh.success, 9);

    set_access(&rotated);
    let server = serve(proxy.clone().app()).await;
    let request = || async {
        Http::new(&server)
            .request("POST", "/backend-api/codex/responses")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gpt-fixture"}))
            .send()
            .await
            .unwrap()
    };
    let response = request().await;
    assert_eq!(response.status(), 200);
    let _ = response.bytes().await.unwrap();
    {
        let state = proxy.state.read().await;
        let live = &state.pool.accounts[id];
        assert_eq!(live.access, rotated);
        assert!(live.refresh.is_none());
        assert_eq!(live.inventory(&state.pool)["source_kind"], "provenance");
    }
    assert_eq!(fs::read_to_string(&log_file).unwrap().lines().count(), 3);
    assert_eq!(
        fs::read_to_string(&log_file).unwrap().lines().last().unwrap(),
        format!("--refresh-if-access-sha256 {}", hex::encode(Sha256::digest(rejected.as_bytes())))
    );
    assert!(*attempts.lock().unwrap() == [rejected, rotated.clone()], "expected a retry with the rotated bearer");
    assert!(!directly_refreshed.load(Ordering::SeqCst));
    assert_eq!(fs::read_dir(&auth_dir).unwrap().count(), 0);

    let live = proxy.state.read().await.pool.accounts[id].clone();
    assert!(proxy.token_account(&live, true).await.is_err());
    set_access(&codex_jwt("workspace", "different-user", at + 7200));
    assert!(proxy.token_account(&live, true).await.is_err());
    assert_eq!(proxy.state.read().await.pool.accounts[id].access, rotated);

    fallback_only.store(true, Ordering::SeqCst);
    {
        let mut state = proxy.state.write().await;
        state.pool.insert(
            pool::parse_credentials("backup.json", &json!({"type":"codex","access_token":"fallback","account_id":"backup"}), false)
                .unwrap(),
        );
        management::override_account(&mut state.pool, Some(Lane::Codex), Some(id)).unwrap();
    }
    let mismatched = codex_jwt("workspace", "different-user", at + 7200);
    let expiring = codex_jwt("workspace", "operator", at + 10);
    for (case, reply) in [
        ("unchanged bearer", Some(rotated.as_str())),
        ("identity mismatch", Some(mismatched.as_str())),
        ("expiring bearer", Some(expiring.as_str())),
        ("helper failure", None),
    ] {
        if let Some(reply) = reply {
            set_access(reply);
        } else {
            fs::write(
                &bin,
                format!(
                    "#!/bin/sh\nif [ \"$3\" = status ]; then printf '%s\\n' '{{\"state\":\"enrolled\"}}'; exit; fi\n\
                     shift 4\nprintf '%s\\n' \"$*\" >> '{}'\nexit 1\n",
                    log_file.display()
                ),
            )
            .unwrap();
        }
        attempts.lock().unwrap().clear();
        let calls = fs::read_to_string(&log_file).unwrap().lines().count();
        let response = request().await;
        assert_eq!(response.status(), StatusCode::OK, "{case}");
        let _ = response.bytes().await.unwrap();
        assert!(
            *attempts.lock().unwrap() == [rotated.as_str(), "fallback"],
            "{case}: expected failover without retrying the rejected bearer"
        );
        let logged = fs::read_to_string(&log_file).unwrap();
        assert_eq!(logged.lines().count(), calls + 1);
        assert_eq!(
            logged.lines().last().unwrap(),
            format!("--refresh-if-access-sha256 {}", hex::encode(Sha256::digest(rotated.as_bytes())))
        );
        let mut state = proxy.state.write().await;
        let enrolled = state.pool.accounts.get_mut(id).unwrap();
        enrolled.cooldown = None;
        enrolled.clear_account_error();
    }
    proxy.discover_local_commands().await;
    assert!(proxy.state.read().await.pool.accounts.contains_key(id));
    let revision = proxy.state.read().await.pool.revision;
    fs::remove_file(manifest).unwrap();
    proxy.discover_local_commands().await;
    let state = proxy.state.read().await;
    assert!(!state.pool.accounts.contains_key(id));
    assert_eq!(state.pool.preview(Lane::Codex).as_deref(), Some("backup.json"));
    assert!(state.pool.revision > revision);
}

#[tokio::test]
async fn provenance_codex_revoked_grant_evicts_cached_bearer_on_next_request() {
    let dir = Scratch::new();
    let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mock = serve(Router::new().route(
        "/backend-api/codex/responses",
        post({
            let attempts = attempts.clone();
            move |headers: axum::http::HeaderMap| async move {
                attempts.lock().unwrap().push(headers["authorization"].to_str().unwrap().to_owned());
                (StatusCode::OK, axum::Json(json!({"ok": true})))
            }
        }),
    ))
    .await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    let id = "primary";
    let manifest = config.provenance_oauth_dir.join(format!("{}-openai-main.json", hub_sync::source_identity().1));
    let status_file = dir.join("status.json");
    config::write_private(&manifest, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"primary"}}"#, true).unwrap();
    fs::write(&status_file, br#"{"state":"enrolled"}"#).unwrap();
    config::write_private(
        &config.auth_dir.join("backup.json"),
        br#"{"type":"codex","access_token":"fallback","account_id":"backup"}"#,
        true,
    )
    .unwrap();
    let bin = dir.join("fake-provenance-oauth");
    let calls = dir.join("calls");
    let expires = Utc::now() + TimeDelta::hours(2);
    let reply =
        json!({"accessToken":"primary-bearer","accountId":"oc-cred-1","chatgptAccountId":"primary","expiresAt":expires.timestamp_millis()});
    fs::write(
        &bin,
        format!(
            "#!/bin/sh\nif [ \"$3\" = status ]; then exec cat '{}'; fi\nprintf '%s\\n' \"$*\" >> '{}'\nprintf '%s\\n' '{reply}'\n",
            status_file.display(),
            calls.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin);
    let mut proxy = Proxy::new(config).unwrap();
    proxy.set_mock_endpoints(mock.0.clone());
    let proxy = Arc::new(proxy);
    proxy.discover_local_commands().await;
    management::override_account(&mut proxy.state.write().await.pool, Some(Lane::Codex), Some(id)).unwrap();
    let server = serve(proxy.clone().app()).await;
    let request = || async {
        let response = Http::new(&server)
            .request("POST", "/backend-api/codex/responses")
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gpt-fixture"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response.bytes().await.unwrap();
    };
    request().await;
    let revision = proxy.state.read().await.pool.revision;
    fs::write(&status_file, br#"{"state":"removed"}"#).unwrap();
    request().await;

    assert_eq!(*attempts.lock().unwrap(), ["Bearer primary-bearer", "Bearer fallback"]);
    assert!(manifest.is_file());
    assert_eq!(fs::read_to_string(calls).unwrap().lines().count(), 1, "only startup discovery should request helper access");
    let state = proxy.state.read().await;
    assert!(!state.pool.accounts.contains_key(id));
    assert!(state.pool.revision > revision);
}

#[tokio::test]
#[ignore = "requires PROVENANCE_OAUTH_TEST_BIN"]
async fn provenance_codex_discovers_opencode_with_real_helper() {
    let bin = PathBuf::from(std::env::var_os("PROVENANCE_OAUTH_TEST_BIN").expect("PROVENANCE_OAUTH_TEST_BIN must name the helper binary"));
    assert!(bin.is_file(), "PROVENANCE_OAUTH_TEST_BIN is not a file: {}", bin.display());
    let dir = Scratch::new();
    let (mock, token) = codex_jwks_fixture().await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    config.provenance_oauth_bin = Some(bin.clone());
    let (host, user) = hub_sync::source_identity();
    let id = "openai-real-fixture";
    let target = json!({"host":host,"user":user,"provider":"openai","profile":"opencode","account":"default","enrollment":id});
    let state_dir = dir.join("real-openai-state");
    let manifest = config.provenance_oauth_dir.join(format!("{user}-{id}.json"));
    let expires = Utc::now() + TimeDelta::hours(2);
    let bearer = token("real-helper", expires.timestamp());
    let write = |path: &Path, value: Value| config::write_private(path, value.to_string().as_bytes(), true).unwrap();
    write(
        &manifest,
        json!({
            "version":1,"target":target,"stateDirectory":state_dir,
            "recoveryRecipients":["age1zax3uj6sxgczk3ltv2zmfl8smcnvaqjjnps58swtwnuu4p4yhdhssgvfcq"]
        }),
    );
    write(
        &state_dir.join("state.json"),
        json!({
            "version":1,"target":target,"generation":1,"enrollmentDigest":"fixture","revision":1,"refreshPending":false,
            "grant":{
                "accessToken":bearer,"refreshToken":"fixture-refresh",
                "accountId":"fixture-account","expiresAt":expires.timestamp_millis(),
                "opencode":{"methodID":"oauth","metadata":{"accountId":"workspace","chatgptUserId":"operator"}}
            }
        }),
    );
    let mut proxy = Proxy::new(config).unwrap();
    proxy.set_mock_endpoints(mock.0.clone());
    proxy.discover_local_commands().await;
    let enrolled = proxy.state.read().await.pool.accounts[id].clone();
    assert_eq!(enrolled.provenance_manifest.as_deref(), Some(manifest.as_path()));
    assert_eq!(enrolled.access, bearer);
    assert_eq!(enrolled.chatgpt_id.as_deref(), Some("workspace"));
    assert_eq!(enrolled.chatgpt_user.as_deref(), Some("operator"));
    assert!(enrolled.refresh.is_none());
    assert!(state_dir.join("checkpoint.age").is_file());
    assert!(proxy.provenance_enrollment_liveness(&manifest).await == EnrollmentLiveness::Enrolled);
    assert!(proxy.authorize_codex(&bearer).await);
    assert!(proxy.token_account(&enrolled, false).await.is_ok());
    assert!(tokio::process::Command::new(bin).arg("--config").arg(&manifest).arg("remove").status().await.unwrap().success());
    assert!(manifest.is_file());
    assert!(proxy.provenance_enrollment_liveness(&manifest).await == EnrollmentLiveness::Removed);
    assert!(!proxy.authorize_codex(&bearer).await);
    assert!(matches!(proxy.token_account(&enrolled, false).await, Err(error) if error.kind == AccountErrorKind::AuthExpired));
    assert!(!proxy.state.read().await.pool.accounts.contains_key(id));
}

async fn codex_jwks_fixture() -> (Server, impl Fn(&str, i64) -> String) {
    use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
    let jwks = json!({"keys":[{
        "kid":"fixture","kty":"RSA","e":"AQAB",
        "n":concat!(
            "tLxhIQD_O8UKbCit3QY1ybQbGoqWnA-rFcAL_l8vTwuZD8rxI6aeibrwlSYQh80aGDrJ63xkDxGilA68xLAT29xEbWvCWeCazbh6Kk",
            "48D_vJhF4sCEgZwP7IrU38ZanW84NZ2A-kfR8vCbUsAOPTaeSybvJD_5dI-k4UijfeyPQIlyrN8bPOS4ykc2myqGQV3_RcnfXKqiK",
            "bfrWK2iLGPVjR9bn9fftV5SRqd_vj0YrEDLM9GKAuk3tUeZSXXctRTxDLl3HJQzMw_9YJ_lr11tlN9VV_E_5nPmhTBdHLHP-JW80jdi",
            "_zuSMxtGU8vbe85tE6MMOgluexjS7_28oQeQ"
        )
    }]});
    let mock = serve(Router::new().route("/test/openai-jwks", get(move || async move { axum::Json(jwks) }))).await;
    let key = include_str!("../tests/codex-jwks-test-key.b64").lines().collect::<String>();
    let key = RsaKeyPair::from_pkcs8(&STANDARD.decode(key).unwrap()).unwrap();
    let token = move |serial: &str, exp| {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","kid":"fixture"}"#);
        let payload = URL_SAFE_NO_PAD.encode(
            json!({
                "iss":"https://auth.openai.com","aud":["https://api.openai.com/v1"],"exp":exp,"jti":serial,
                "https://api.openai.com/auth":{"chatgpt_account_id":"workspace","chatgpt_user_id":"operator"}
            })
            .to_string(),
        );
        let signed = format!("{header}.{payload}");
        let mut signature = vec![0; key.public().modulus_len()];
        key.sign(&RSA_PKCS1_SHA256, &ring::rand::SystemRandom::new(), signed.as_bytes(), &mut signature).unwrap();
        format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature))
    };
    (mock, token)
}

#[tokio::test]
async fn provenance_codex_reconciles_signed_bearers_and_rejects_signed_duplicate_upload() {
    let dir = Scratch::new();
    let (mock, token) = codex_jwks_fixture().await;
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp();
    let credential = |access| json!({"type":"codex","access_token":access});
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    config::write_private(&config.auth_dir.join("old.json"), credential(token("old", exp)).to_string().as_bytes(), true).unwrap();
    let manifest = config.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    config::write_private(&manifest, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    let bin = dir.join("fake-provenance-oauth");
    let enrolled = token("enrolled", exp);
    let reply = json!({"accessToken":enrolled,"accountId":"workspace","expiresAt":exp*1000});
    fs::write(
        &bin,
        format!("#!/bin/sh\nif [ \"$3\" = status ]; then printf '%s\\n' '{{\"state\":\"enrolled\"}}'; else printf '%s\\n' '{reply}'; fi\n"),
    )
    .unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin);
    let mut proxy = Proxy::new(config).unwrap();
    proxy.set_mock_endpoints(mock.0.clone());
    let proxy = Arc::new(proxy);
    assert!(proxy.state.read().await.pool.accounts.contains_key("old.json"));
    proxy.discover_local_commands().await;
    let uploaded = token("upload", exp);
    {
        let mut state = proxy.state.write().await;
        assert!(!state.pool.accounts.contains_key("old.json"));
        let live = state.pool.accounts.get_mut("enrolled").unwrap();
        assert_eq!(live.access, enrolled);
        assert_eq!(live.verified_codex_identity, Some(("workspace".into(), "operator".into())));
        live.replace_access(uploaded.clone());
        assert!(live.verified_codex_identity.is_none());
    }
    assert!(proxy.authorize_codex(&uploaded).await);
    assert!(!proxy.authorize_codex(&token("expired", exp - 10_000)).await);
    let server = serve(proxy.clone().app()).await;
    let response =
        Http::new(&server).management("POST", "/v8/management/credentials?name=duplicate.json", Some(credential(enrolled))).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert!(proxy.state.read().await.pool.accounts["enrolled"].verified_codex_identity.is_some());
}

#[tokio::test]
async fn provenance_codex_revocation_rejects_inbound_login_with_another_account_preferred() {
    let dir = Scratch::new();
    let (mock, token) = codex_jwks_fixture().await;
    let mut config = fixture_config(&dir, &mock);
    let manifest = dir.join("manifest.json");
    let bin = dir.join("fake-provenance-oauth");
    fs::write(&bin, "#!/bin/sh\n[ \"$3\" = status ] || exit 1\nexec cat \"$2\"\n").unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin);
    fs::write(&manifest, br#"{"state":"enrolled"}"#).unwrap();
    let mut proxy = Proxy::new(config).unwrap();
    proxy.set_mock_endpoints(mock.0.clone());
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp();
    let bearer = token("inbound", exp);
    let revision = {
        let pool = &mut proxy.state.write().await.pool;
        pool.insert(
            pool::parse_credentials(
                "preferred.json",
                &json!({
                    "type":"codex","auth_mode":"chatgpt","access_token":codex_jwt("other-workspace","operator",exp)
                }),
                false,
            )
            .unwrap(),
        );
        let enrolled =
            pool::provenance_openai_account("enrolled", manifest.clone(), bearer.clone(), (exp * 1000) as u64, None, None).unwrap();
        pool::add_provenance_openai(pool, &proxy.config, enrolled);
        management::override_account(pool, Some(Lane::Codex), Some("preferred.json")).unwrap();
        assert_eq!(pool.preview(Lane::Codex).as_deref(), Some("preferred.json"));
        pool.revision
    };
    assert!(proxy.authorize_codex(&bearer).await);
    fs::write(&manifest, "invalid JSON").unwrap();
    assert!(!proxy.authorize_codex(&bearer).await);
    let cached = proxy.state.read().await.pool.accounts["enrolled"].clone();
    assert!(matches!(
        proxy.token_account(&cached, false).await,
        Err(error) if error.kind == AccountErrorKind::UpstreamUnavailable
    ));
    assert_eq!(proxy.state.read().await.pool.revision, revision);
    fs::write(&manifest, br#"{"state":"reauthorization-required"}"#).unwrap();
    assert!(!proxy.authorize_codex(&bearer).await);
    let state = proxy.state.read().await;
    assert!(!state.pool.accounts.contains_key("enrolled"));
    assert_eq!(state.pool.revision, revision + 1);
    assert_eq!(state.pool.preview(Lane::Codex).as_deref(), Some("preferred.json"));
}

#[tokio::test]
async fn provenance_codex_rediscovery_evicts_tombstone_but_keeps_live_grant_when_helper_fails() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    let bin = dir.join("fake-provenance-oauth");
    let status_file = dir.join("status.json");
    fs::write(&bin, format!("#!/bin/sh\n[ \"$3\" = status ] || exit 1\nexec cat '{}'\n", status_file.display())).unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin);
    let manifest = config.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    config::write_private(&manifest, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    fs::write(&status_file, br#"{"state":"enrolled"}"#).unwrap();
    let proxy = Proxy::new(config).unwrap();
    let expires = (Utc::now() + TimeDelta::hours(2)).timestamp_millis() as u64;
    let next = pool::provenance_openai_account("enrolled", manifest.clone(), "bearer".into(), expires, None, None).unwrap();
    pool::add_provenance_openai(&mut proxy.state.write().await.pool, &proxy.config, next);
    proxy.discover_local_commands_locked().await;
    assert!(proxy.state.read().await.pool.accounts.contains_key("enrolled"));
    let revision = proxy.state.read().await.pool.revision;
    fs::remove_file(&status_file).unwrap();
    proxy.discover_local_commands_locked().await;
    assert_eq!(proxy.state.read().await.pool.revision, revision);
    assert!(proxy.state.read().await.pool.accounts.contains_key("enrolled"));
    fs::write(&status_file, br#"{"state":"removed"}"#).unwrap();
    proxy.discover_local_commands_locked().await;
    let state = proxy.state.read().await;
    assert!(manifest.is_file());
    assert!(!state.pool.accounts.contains_key("enrolled"));
    assert_eq!(state.pool.revision, revision + 1);
}

#[tokio::test]
async fn scoped_worker_routes_with_only_a_provenance_codex_enrollment() {
    let dir = Scratch::new();
    let mock = serve(Router::new().route(
        CODEX_RESPONSES,
        post(|headers: HeaderMap| async move {
            assert_eq!(headers[header::AUTHORIZATION], "Bearer provenance-bearer");
            (StatusCode::OK, "from provenance")
        }),
    ))
    .await;
    let mut config = fixture_config(&dir, &mock);
    let bin = dir.join("fake-provenance-oauth");
    fs::write(&bin, "#!/bin/sh\n[ \"$3\" = status ] || exit 1\nprintf '%s\\n' '{\"state\":\"enrolled\"}'\n").unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin);
    let worker = WorkerOptions {
        worker_unix_socket: Some(dir.join("worker.sock")),
        worker_allowed_models: vec!["gpt-test".into()],
        ..Default::default()
    }
    .validate(&config)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.join(CODEX_RESPONSES).unwrap());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    let manifest = dir.join("manifest.json");
    fs::write(&manifest, "{}").unwrap();
    let expiry = (Utc::now() + TimeDelta::hours(2)).timestamp_millis() as u64;
    let enrolled = pool::provenance_openai_account("enrolled", manifest, "provenance-bearer".into(), expiry, None, None).unwrap();
    {
        let pool = &mut proxy.state.write().await.pool;
        pool::add_provenance_openai(pool, &proxy.config, enrolled);
        assert_eq!(pool.accounts.len(), 1);
        assert!(pool.accounts["enrolled"].refresh.is_none());
    }
    let listener = serve(worker.app(proxy)).await;
    let response =
        Http::new(&listener).request("POST", CODEX_RESPONSES).json(&json!({"model":"gpt-test","input":"hello"})).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), "from provenance");
}

#[tokio::test]
async fn provenance_codex_suppresses_uploaded_refresh_owner_across_restart() {
    let dir = Scratch::new();
    let (mock, token) = codex_jwks_fixture().await;
    let make_config = || {
        let mut config = fixture_config(&dir, &mock);
        config.discover_local = true;
        config.exclude_local_lanes.insert(Lane::Google);
        config.provenance_oauth_bin = Some(dir.join("missing-helper"));
        config
    };
    let config = make_config();
    let manifest = config.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    config::write_private(&manifest, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp();
    let file = config.auth_dir.join("uploaded.json");
    let uploaded = json!({"type":"codex","access_token":token("uploaded", exp),"refresh_token":"old-refresh"});
    config::write_private(&file, uploaded.to_string().as_bytes(), true).unwrap();
    {
        let mut proxy = Proxy::new(make_config()).unwrap();
        proxy.set_mock_endpoints(mock.0.clone());
        proxy.verify_pool_codex_identities(false).await;
        let mut next =
            pool::provenance_openai_account("enrolled", manifest, token("enrolled", exp), (exp * 1000) as u64, None, None).unwrap();
        next.verified_codex_identity = proxy.verify_codex_jwt_identity(&next.access).await;
        assert!(next.verified_codex_identity.is_some());
        let pool = &mut proxy.state.write().await.pool;
        let original = &pool.accounts["uploaded.json"];
        assert_eq!(original.refresh.as_deref(), Some("old-refresh"));
        assert!(original.verified_codex_identity.is_some());
        let fingerprint = original.source_fingerprint.clone().unwrap();
        pool::add_provenance_openai(pool, &config, next);
        assert!(!pool.accounts.contains_key("uploaded.json"));
        assert!(pool.accounts.contains_key("enrolled"));
        let path = config.state_dir.join("suppressed-credentials.json");
        assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap(),
            json!({
                "version":1,"suppressed":[{"fingerprint":fingerprint,"enrollment":"enrolled"}]
            })
        );
    }
    assert!(file.is_file());
    assert!(Pool::load(&config).unwrap().accounts.is_empty());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    proxy.discover_local_commands().await;
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server).management("POST", "/v8/management/credentials?name=reupload.json", Some(uploaded)).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert!(proxy.state.read().await.pool.accounts.is_empty());
    assert!(!proxy.config.auth_dir.join("reupload.json").exists());
}

#[tokio::test]
async fn provenance_codex_does_not_suppress_replaced_upload_on_restart() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    config.provenance_oauth_bin = Some(dir.join("missing-helper"));
    let manifest = config.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    config::write_private(&manifest, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    let file = config.auth_dir.join("dup.json");
    config::write_private(&file, br#"{"type":"codex","access_token":"duplicate-bearer","account_id":"duplicate-workspace"}"#, true)
        .unwrap();
    let mut pool = Pool::load(&config).unwrap();
    assert_eq!(pool.accounts["dup.json"].access, "duplicate-bearer");
    config::write_private(&file, br#"{"type":"codex","access_token":"other-bearer","account_id":"other-workspace"}"#, true).unwrap();
    let expires = (Utc::now() + TimeDelta::hours(2)).timestamp_millis() as u64;
    let next = pool::provenance_openai_account("enrolled", manifest, "duplicate-bearer".into(), expires, None, None).unwrap();
    pool::add_provenance_openai(&mut pool, &config, next);
    assert!(!pool.accounts.contains_key("dup.json"));
    assert!(pool.accounts.contains_key("enrolled"));

    let restarted = Proxy::new(config).unwrap();
    restarted.discover_local_commands().await;
    let state = restarted.state.read().await;
    assert_eq!(state.pool.accounts.keys().collect::<Vec<_>>(), ["dup.json"]);
    assert_eq!(state.pool.accounts["dup.json"].access, "other-bearer");
}

#[tokio::test]
async fn provenance_codex_suppresses_local_copy_after_manifest_removal() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    let manifest = dir.join("manifest.json");
    fs::write(&manifest, "{}").unwrap();
    config::write_private(&dir.join(".codex/auth.json"), br#"{"tokens":{"access_token":"shared-codex-bearer"}}"#, true).unwrap();
    let mut pool = Pool::load(&config).unwrap();
    assert!(pool.accounts.values().any(|a| a.local && a.lane == Lane::Codex));
    let expires = (Utc::now() + TimeDelta::hours(2)).timestamp_millis() as u64;
    let next = pool::provenance_openai_account("enrolled", manifest.clone(), "shared-codex-bearer".into(), expires, None, None).unwrap();
    pool::add_provenance_openai(&mut pool, &config, next);
    assert_eq!(pool.accounts.len(), 1);
    assert!(pool.accounts.contains_key("enrolled"));
    fs::remove_file(manifest).unwrap();
    assert!(Pool::load(&config).unwrap().accounts.is_empty());
}

#[tokio::test]
async fn provenance_codex_suppresses_late_local_copy_after_restart() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let config = fixture_config(&dir, &mock);
    let manifest = dir.join("manifest.json");
    fs::write(&manifest, "{}").unwrap();
    let expires = (Utc::now() + TimeDelta::hours(2)).timestamp_millis();
    let local = json!({"openai":{"type":"oauth","access":"shared-codex-bearer","refresh":"local-refresh","expires":expires}});
    let mut pool = Pool::load(&config).unwrap();
    let next =
        pool::provenance_openai_account("enrolled", manifest.clone(), "shared-codex-bearer".into(), expires as u64, None, None).unwrap();
    pool::add_provenance_openai(&mut pool, &config, next);
    pool::add_opencode(&mut pool, &local, &BTreeSet::new());
    assert_eq!(pool.accounts.keys().collect::<Vec<_>>(), ["enrolled"]);
    assert!(!pool.suppression_unavailable());

    fs::remove_file(manifest).unwrap();
    let mut restarted = Pool::load(&config).unwrap();
    pool::add_opencode(&mut restarted, &local, &BTreeSet::new());
    assert!(!restarted.suppression_unavailable());
    assert!(restarted.accounts.is_empty());
}

#[tokio::test]
async fn provenance_codex_suppresses_late_signed_login_when_helper_access_fails() {
    let dir = Scratch::new();
    let (mock, token) = codex_jwks_fixture().await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    let bin = dir.join("helper");
    fs::write(&bin, "#!/bin/sh\n[ \"$3\" = status ] || exit 1\nprintf '%s\\n' '{\"state\":\"enrolled\"}'\n").unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin);
    let manifest = config.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    config::write_private(&manifest, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp();
    config::write_private(
        &config.auth_dir.join("loaded.json"),
        &serde_json::to_vec(&json!({"type":"codex","access_token":token("already-loaded", exp)})).unwrap(),
        true,
    )
    .unwrap();
    let mut proxy = Proxy::new(config).unwrap();
    proxy.set_mock_endpoints(mock.0.clone());
    let config = &proxy.config;
    let cached =
        pool::provenance_openai_account("enrolled", manifest.clone(), token("cached", exp), (exp * 1000) as u64, None, None).unwrap();
    pool::add_provenance_openai(&mut proxy.state.write().await.pool, config, cached);
    assert!(proxy.state.read().await.pool.accounts.contains_key("loaded.json"));
    assert!(proxy.fetch_provenance_openai_access(&manifest, None).await.is_none());
    assert!(proxy.provenance_enrollment_liveness(&manifest).await == EnrollmentLiveness::Enrolled);
    let local = json!({"openai":{"type":"oauth","access":token("late", exp),"refresh":"local-refresh","expires":exp * 1000}});
    let candidates = pool::parse_opencode_candidates(&local, &config.exclude_local_lanes);
    let fingerprint = candidates[0].accounts[0].source_fingerprint.as_deref().unwrap();
    proxy.discover_local_commands_with_opencode(Some(&local)).await;
    {
        let state = proxy.state.read().await;
        assert_eq!(state.pool.accounts.keys().collect::<Vec<_>>(), ["enrolled"]);
        assert_eq!(state.pool.accounts["enrolled"].verified_codex_identity, Some(("workspace".into(), "operator".into())));
    }
    let saved: Value = serde_json::from_slice(&fs::read(config.state_dir.join("suppressed-credentials.json")).unwrap()).unwrap();
    assert_eq!(saved["suppressed"].as_array().unwrap().len(), 2);
    assert!(saved["suppressed"].as_array().unwrap().contains(&json!({"fingerprint":fingerprint,"enrollment":"enrolled"})));
    fs::remove_file(manifest).unwrap();
    let mut restart_config = fixture_config(&dir, &mock);
    restart_config.discover_local = true;
    restart_config.exclude_local_lanes.insert(Lane::Google);
    drop(proxy);
    let mut restarted = Proxy::new(restart_config).unwrap();
    restarted.set_mock_endpoints(mock.0.clone());
    restarted.discover_local_commands_with_opencode(Some(&local)).await;
    assert!(restarted.state.read().await.pool.accounts.is_empty());
}

#[tokio::test]
async fn provenance_codex_suppresses_late_signed_login_during_opaque_rotation() {
    let dir = Scratch::new();
    let (mock, token) = codex_jwks_fixture().await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp();
    let bin = dir.join("helper");
    let rotated = json!({
        "accessToken": "opaque-rotated",
        "expiresAt": exp * 1000,
        "accountId": "oc-cred-1",
        "chatgptAccountId": "workspace",
        "chatgptUserId": "operator",
    });
    fs::write(
        &bin,
        format!(
            "#!/bin/sh\nif [ \"$3\" = status ]; then printf '%s\\n' '{{\"state\":\"enrolled\"}}'; else printf '%s\\n' '{rotated}'; fi\n"
        ),
    )
    .unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin);
    let manifest = config.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    config::write_private(&manifest, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    let mut proxy = Proxy::new(config).unwrap();
    proxy.set_mock_endpoints(mock.0.clone());
    let config = &proxy.config;
    let cached =
        pool::provenance_openai_account("enrolled", manifest.clone(), token("cached", exp), (exp * 1000) as u64, None, None).unwrap();
    pool::add_provenance_openai(&mut proxy.state.write().await.pool, config, cached);
    let local = json!({"openai":{"type":"oauth","access":token("late", exp),"refresh":"local-refresh","expires":exp * 1000}});
    let candidates = pool::parse_opencode_candidates(&local, &config.exclude_local_lanes);
    let fingerprint = candidates[0].accounts[0].source_fingerprint.as_deref().unwrap();
    proxy.discover_local_commands_with_opencode(Some(&local)).await;
    {
        let state = proxy.state.read().await;
        assert_eq!(state.pool.accounts.keys().collect::<Vec<_>>(), ["enrolled"]);
        assert_eq!(state.pool.accounts["enrolled"].access, "opaque-rotated");
        assert_eq!(state.pool.accounts["enrolled"].verified_codex_identity, None);
    }
    let saved: Value = serde_json::from_slice(&fs::read(config.state_dir.join("suppressed-credentials.json")).unwrap()).unwrap();
    assert!(saved["suppressed"].as_array().unwrap().contains(&json!({"fingerprint":fingerprint,"enrollment":"enrolled"})));
    fs::remove_file(manifest).unwrap();
    let mut restart_config = fixture_config(&dir, &mock);
    restart_config.discover_local = true;
    restart_config.exclude_local_lanes.insert(Lane::Google);
    drop(proxy);
    let mut restarted = Proxy::new(restart_config).unwrap();
    restarted.set_mock_endpoints(mock.0.clone());
    restarted.discover_local_commands_with_opencode(Some(&local)).await;
    assert!(restarted.state.read().await.pool.accounts.is_empty());
}

#[tokio::test]
async fn provenance_codex_suppresses_incoming_local_sharing_rotated_opaque_bearer_with_unmanaged() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp();
    let bin = dir.join("helper");
    let rotated = json!({
        "accessToken": "opaque-rotated",
        "expiresAt": exp * 1000,
        "accountId": "oc-cred-1",
        "chatgptAccountId": "workspace",
        "chatgptUserId": "operator",
    });
    fs::write(
        &bin,
        format!(
            "#!/bin/sh\nif [ \"$3\" = status ]; then printf '%s\\n' '{{\"state\":\"enrolled\"}}'; else printf '%s\\n' '{rotated}'; fi\n"
        ),
    )
    .unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin);
    let manifest = config.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    config::write_private(&manifest, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    config::write_private(
        &config.auth_dir.join("unmanaged.json"),
        &serde_json::to_vec(&json!({"type":"codex","access_token":"opaque-rotated","refresh_token":"unmanaged-refresh"})).unwrap(),
        true,
    )
    .unwrap();
    let proxy = Proxy::new(config).unwrap();
    let config = &proxy.config;
    let unmanaged_fp = proxy.state.read().await.pool.accounts["unmanaged.json"].source_fingerprint.clone().unwrap();
    let local = json!({"openai":{"type":"oauth","access":"opaque-rotated","refresh":"local-refresh","expires":exp * 1000}});
    let candidates = pool::parse_opencode_candidates(&local, &config.exclude_local_lanes);
    let local_fp = candidates[0].accounts[0].source_fingerprint.clone().unwrap();
    assert_ne!(unmanaged_fp, local_fp);
    proxy.discover_local_commands_with_opencode(Some(&local)).await;
    assert_eq!(proxy.state.read().await.pool.accounts.keys().collect::<Vec<_>>(), ["enrolled"]);
    let saved: Value = serde_json::from_slice(&fs::read(config.state_dir.join("suppressed-credentials.json")).unwrap()).unwrap();
    let entries = saved["suppressed"].as_array().unwrap();
    assert!(entries.contains(&json!({"fingerprint":unmanaged_fp,"enrollment":"enrolled"})));
    assert!(entries.contains(&json!({"fingerprint":local_fp,"enrollment":"enrolled"})));
    fs::remove_file(manifest).unwrap();
    let mut restart_config = fixture_config(&dir, &mock);
    restart_config.discover_local = true;
    restart_config.exclude_local_lanes.insert(Lane::Google);
    drop(proxy);
    let restarted = Proxy::new(restart_config).unwrap();
    restarted.discover_local_commands_with_opencode(Some(&local)).await;
    assert!(restarted.state.read().await.pool.accounts.is_empty());
}

#[tokio::test]
async fn provenance_codex_early_suppression_evicts_stale_local_and_inherits_persisted_disable() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp();
    let bin = dir.join("helper");
    let rotated = json!({
        "accessToken": "opaque-b",
        "expiresAt": exp * 1000,
        "accountId": "oc-cred-1",
        "chatgptAccountId": "workspace",
        "chatgptUserId": "operator",
    });
    fs::write(
        &bin,
        format!(
            "#!/bin/sh\nif [ \"$3\" = status ]; then printf '%s\\n' '{{\"state\":\"enrolled\"}}'; else printf '%s\\n' '{rotated}'; fi\n"
        ),
    )
    .unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin.clone());
    let manifest = config.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    // Step 1: discover local opaque bearer A before the enrollment exists, then disable it durably.
    let local_a = json!({"openai":{"type":"oauth","access":"opaque-a","refresh":"refresh-a","expires":exp * 1000}});
    let proxy = Proxy::new(config).unwrap();
    proxy.discover_local_commands_with_opencode(Some(&local_a)).await;
    let local_id = {
        let state = proxy.state.read().await;
        assert_eq!(state.pool.accounts.len(), 1);
        state.pool.accounts.keys().next().unwrap().clone()
    };
    let stale_fp = proxy.state.read().await.pool.accounts[&local_id].source_fingerprint.clone().unwrap();
    management::change(
        &proxy,
        &mut proxy.state.write().await.pool,
        &local_id,
        management::Changes { disabled: Some(true), ..Default::default() },
    )
    .unwrap();
    assert!(proxy.state.read().await.pool.accounts[&local_id].disabled);

    // Step 2: enrollment appears with opaque bearer B while the same local source now reports bearer B.
    config::write_private(&manifest, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    let local_b = json!({"openai":{"type":"oauth","access":"opaque-b","refresh":"refresh-b","expires":exp * 1000}});
    proxy.discover_local_commands_with_opencode(Some(&local_b)).await;
    {
        let state = proxy.state.read().await;
        assert_eq!(state.pool.accounts.keys().collect::<Vec<_>>(), ["enrolled"]);
        assert!(state.pool.accounts["enrolled"].disabled, "enrollment must inherit disabled state from stale local row");
    }
    let saved: Value = serde_json::from_slice(&fs::read(proxy.config.state_dir.join("suppressed-credentials.json")).unwrap()).unwrap();
    assert!(saved["suppressed"].as_array().unwrap().contains(&json!({"fingerprint":stale_fp,"enrollment":"enrolled"})));

    // Step 3: fresh restart where only the persisted disable override on the local row exists (before local row is in pool).
    let dir2 = Scratch::new();
    let mut cfg2 = fixture_config(&dir2, &mock);
    cfg2.discover_local = true;
    cfg2.exclude_local_lanes.insert(Lane::Google);
    cfg2.provenance_oauth_bin = Some(bin);
    let manifest2 = cfg2.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    let proxy2 = Proxy::new(cfg2).unwrap();
    proxy2.discover_local_commands_with_opencode(Some(&local_b)).await;
    let local_id2 = proxy2.state.read().await.pool.accounts.keys().next().unwrap().clone();
    management::change(
        &proxy2,
        &mut proxy2.state.write().await.pool,
        &local_id2,
        management::Changes { disabled: Some(true), ..Default::default() },
    )
    .unwrap();
    config::write_private(&manifest2, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    let mut restart_cfg2 = fixture_config(&dir2, &mock);
    restart_cfg2.discover_local = true;
    restart_cfg2.exclude_local_lanes.insert(Lane::Google);
    restart_cfg2.provenance_oauth_bin = proxy2.config.provenance_oauth_bin.clone();
    drop(proxy2);
    let restarted2 = Proxy::new(restart_cfg2).unwrap();
    restarted2.discover_local_commands_with_opencode(Some(&local_b)).await;
    {
        let state = restarted2.state.read().await;
        assert_eq!(state.pool.accounts.keys().collect::<Vec<_>>(), ["enrolled"]);
        assert!(state.pool.accounts["enrolled"].disabled, "enrollment must inherit persisted disable override on restart");
    }

    // Step 4: explicit disabled:false on cached enrollment is preserved when late disabled local row arrives;
    // and when no explicit override exists on cached enrollment, inheriting disabled bumps revision.
    let dir3 = Scratch::new();
    let mut cfg3 = fixture_config(&dir3, &mock);
    cfg3.discover_local = true;
    cfg3.exclude_local_lanes.insert(Lane::Google);
    let fail_bin = dir3.join("fail-helper");
    fs::write(&fail_bin, "#!/bin/sh\n[ \"$3\" = status ] || exit 1\nprintf '%s\\n' '{\"state\":\"enrolled\"}'\n").unwrap();
    fs::set_permissions(&fail_bin, fs::Permissions::from_mode(0o700)).unwrap();
    cfg3.provenance_oauth_bin = Some(fail_bin);
    let manifest3 = cfg3.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    config::write_private(&manifest3, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    let proxy3 = Proxy::new(cfg3).unwrap();
    proxy3.discover_local_commands_with_opencode(Some(&local_b)).await;
    let local_id3 = proxy3.state.read().await.pool.accounts.keys().next().unwrap().clone();
    management::change(
        &proxy3,
        &mut proxy3.state.write().await.pool,
        &local_id3,
        management::Changes { disabled: Some(true), ..Default::default() },
    )
    .unwrap();
    proxy3.state.write().await.pool.accounts.remove(&local_id3);
    let cached3 = pool::provenance_openai_account(
        "enrolled",
        manifest3.clone(),
        "opaque-b".into(),
        (exp * 1000) as u64,
        Some("workspace".into()),
        Some("operator".into()),
    )
    .unwrap();
    pool::add_provenance_openai(&mut proxy3.state.write().await.pool, &proxy3.config, cached3);
    management::change(
        &proxy3,
        &mut proxy3.state.write().await.pool,
        "enrolled",
        management::Changes { disabled: Some(false), ..Default::default() },
    )
    .unwrap();
    proxy3.discover_local_commands_with_opencode(Some(&local_b)).await;
    assert!(
        !proxy3.state.read().await.pool.accounts["enrolled"].disabled,
        "explicit disabled:false on cached enrollment must not be overridden"
    );

    // Step 5: failed account-overrides.json write during early suppression still keeps new enrollment disabled in memory.
    let dir4 = Scratch::new();
    let mut cfg4 = fixture_config(&dir4, &mock);
    cfg4.discover_local = true;
    cfg4.exclude_local_lanes.insert(Lane::Google);
    cfg4.provenance_oauth_bin = restarted2.config.provenance_oauth_bin.clone();
    let manifest4 = cfg4.provenance_oauth_dir.join(format!("{}-openai-fixture.json", hub_sync::source_identity().1));
    let proxy4 = Proxy::new(cfg4).unwrap();
    proxy4.discover_local_commands_with_opencode(Some(&local_a)).await;
    let local_id4 = proxy4.state.read().await.pool.accounts.keys().next().unwrap().clone();
    management::change(
        &proxy4,
        &mut proxy4.state.write().await.pool,
        &local_id4,
        management::Changes { disabled: Some(true), ..Default::default() },
    )
    .unwrap();
    config::write_private(&manifest4, br#"{"target":{"provider":"openai","profile":"opencode","enrollment":"enrolled"}}"#, true).unwrap();
    // Make state_dir read-only so account-overrides.json commit fails while early suppression runs.
    fs::set_permissions(&proxy4.config.state_dir, fs::Permissions::from_mode(0o500)).unwrap();
    proxy4.discover_local_commands_with_opencode(Some(&local_b)).await;
    fs::set_permissions(&proxy4.config.state_dir, fs::Permissions::from_mode(0o700)).unwrap();
    {
        let state4 = proxy4.state.read().await;
        assert_eq!(state4.pool.accounts.keys().collect::<Vec<_>>(), ["enrolled"]);
        assert!(state4.pool.accounts["enrolled"].disabled, "failed override write must still keep new enrollment disabled in memory");
    }
    management::change(
        &proxy4,
        &mut proxy4.state.write().await.pool,
        "enrolled",
        management::Changes { disabled: Some(true), ..Default::default() },
    )
    .unwrap();
    let mut restart_cfg4 = fixture_config(&dir4, &mock);
    restart_cfg4.discover_local = true;
    restart_cfg4.exclude_local_lanes.insert(Lane::Google);
    restart_cfg4.provenance_oauth_bin = restarted2.config.provenance_oauth_bin.clone();
    drop(proxy4);
    let restarted4 = Proxy::new(restart_cfg4).unwrap();
    restarted4.discover_local_commands_with_opencode(None).await;
    assert!(
        restarted4.state.read().await.pool.accounts["enrolled"].disabled,
        "explicit disabled:true after failed write must flush to disk and survive restart"
    );
}

#[tokio::test]
async fn corrupt_suppression_file_is_not_overwritten_by_late_duplicate() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let config = fixture_config(&dir, &mock);
    let path = config.state_dir.join("suppressed-credentials.json");
    let corrupt = b"invalid JSON";
    config::write_private(&path, corrupt, true).unwrap();
    let mut pool = Pool::load(&config).unwrap();
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp_millis();
    let local = json!({"openai":{"type":"oauth","access":"shared-bearer","refresh":"local-refresh","expires":exp}});
    let next =
        pool::provenance_openai_account("enrolled", dir.join("manifest.json"), "shared-bearer".into(), exp as u64, None, None).unwrap();
    pool::add_provenance_openai(&mut pool, &config, next);
    pool::add_opencode(&mut pool, &local, &BTreeSet::new());
    assert_eq!(pool.accounts.keys().collect::<Vec<_>>(), ["enrolled"]);
    assert_eq!(fs::read(path).unwrap(), corrupt);
    let mut restarted = Pool::load(&config).unwrap();
    pool::add_opencode(&mut restarted, &local, &BTreeSet::new());
    assert!(restarted.suppression_unavailable());
    assert!(restarted.accounts.is_empty());
}

#[tokio::test]
async fn failed_suppression_write_blocks_admission_and_retries_on_discovery() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    let path = config.state_dir.join("suppressed-credentials.json");
    config::write_private(&path, br#"{"version":1,"suppressed":[]}"#, true).unwrap();
    config::write_private(&config.auth_dir.join("duplicate.json"), br#"{"type":"codex","access_token":"shared-bearer"}"#, true).unwrap();
    let proxy = Arc::new(Proxy::new(config).unwrap());
    let config = &proxy.config;
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp_millis();
    let local = json!({"openai":{"type":"oauth","access":"shared-bearer","refresh":"local-refresh","expires":exp}});
    let unrelated = json!({"openai":{"type":"oauth","access":"different-bearer","refresh":"other-refresh","expires":exp}});
    let manifest = dir.join("manifest.json");
    fs::write(&manifest, "{}").unwrap();
    let next = pool::provenance_openai_account("enrolled", manifest, "shared-bearer".into(), exp as u64, None, None).unwrap();
    fs::set_permissions(&config.state_dir, fs::Permissions::from_mode(0o500)).unwrap();
    pool::add_provenance_openai(&mut proxy.state.write().await.pool, config, next);
    proxy.discover_local_commands_with_opencode(Some(&local)).await;
    {
        let mut state = proxy.state.write().await;
        assert!(state.pool.suppression_unavailable());
        pool::add_opencode(&mut state.pool, &unrelated, &BTreeSet::new());
        assert_eq!(state.pool.accounts.keys().collect::<Vec<_>>(), ["enrolled"]);
    }
    assert!(Pool::load(config).unwrap().suppression_unavailable(), "the stale file must fail closed on restart");
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .management("POST", "/v8/management/credentials?name=reupload.json", Some(json!({"type":"codex","access_token":"new-codex"})))
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

    fs::set_permissions(&config.state_dir, fs::Permissions::from_mode(0o700)).unwrap();
    proxy.discover_local_commands_locked().await;
    assert!(!proxy.state.read().await.pool.suppression_unavailable());
    let mut restarted = Pool::load(config).unwrap();
    assert!(!restarted.suppression_unavailable());
    pool::add_opencode(&mut restarted, &local, &BTreeSet::new());
    assert!(restarted.accounts.is_empty());
}

#[tokio::test]
async fn unavailable_suppression_records_block_only_unmanaged_codex_oauth() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    config.discover_local = true;
    config.exclude_local_lanes.insert(Lane::Google);
    config::write_private(&dir.join(".codex/auth.json"), br#"{"tokens":{"access_token":"local-codex"}}"#, true).unwrap();
    config::write_private(&config.auth_dir.join("managed.json"), br#"{"type":"codex","access_token":"managed-codex"}"#, true).unwrap();
    config::write_private(&config.auth_dir.join("claude.json"), br#"{"type":"claude","access_token":"retained-claude"}"#, true).unwrap();
    assert_eq!(Pool::load(&config).unwrap().accounts.len(), 3);
    let suppression = config.state_dir.join("suppressed-credentials.json");
    let invalid_record = |fingerprint: &str, enrollment: &str| {
        json!({"version":1,"suppressed":[{"fingerprint":"0".repeat(64),"enrollment":"valid"},{"fingerprint":fingerprint,"enrollment":enrollment}]})
            .to_string()
    };
    for raw in [
        "invalid JSON".into(),
        r#"{"version":2,"suppressed":[]}"#.into(),
        invalid_record("", "enrolled"),
        invalid_record("abc", "enrolled"),
        invalid_record(&"A".repeat(64), "enrolled"),
        invalid_record(&"g".repeat(64), "enrolled"),
        invalid_record(&"a".repeat(64), "  "),
    ] {
        config::write_private(&suppression, raw.as_bytes(), true).unwrap();
        let pool = Pool::load(&config).unwrap();
        assert!(pool.suppression_unavailable());
        assert_eq!(pool.accounts.keys().collect::<Vec<_>>(), ["claude.json"]);
    }
    fs::remove_file(&suppression).unwrap();
    fs::create_dir(&suppression).unwrap();

    let proxy = Arc::new(Proxy::new(config).unwrap());
    let manifest = dir.join("manifest.json");
    fs::write(&manifest, "{}").unwrap();
    let expires = (Utc::now() + TimeDelta::hours(2)).timestamp_millis() as u64;
    let next = pool::provenance_openai_account("enrolled", manifest, "provenance-bearer".into(), expires, None, None).unwrap();
    {
        let pool = &mut proxy.state.write().await.pool;
        assert!(pool.suppression_unavailable());
        assert_eq!(pool.accounts.keys().collect::<Vec<_>>(), ["claude.json"]);
        pool::add_provenance_openai(pool, &proxy.config, next);
        assert!(pool.accounts.contains_key("enrolled"));
    }
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .management("POST", "/v8/management/credentials?name=reupload.json", Some(json!({"type":"codex","access_token":"new-codex"})))
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!proxy.config.auth_dir.join("reupload.json").exists());
}

#[tokio::test]
async fn provenance_codex_helper_finishes_after_request_is_aborted() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    let bin = dir.join("helper");
    let manifest = dir.join("manifest.json");
    let started = manifest.with_extension("started");
    let done = manifest.with_extension("done");
    fs::write(&bin, "#!/bin/sh\ntrap 'exit 1' TERM\n: > \"${2%.json}.started\"\nsleep 1\n: > \"${2%.json}.done\"\n").unwrap();
    fs::set_permissions(&bin, fs::Permissions::from_mode(0o700)).unwrap();
    config.provenance_oauth_bin = Some(bin);
    let proxy = Proxy::new(config).unwrap();
    let request = tokio::spawn(async move { proxy.fetch_provenance_openai_access(&manifest, None).await });
    let wait_for = |path: PathBuf| async move {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !path.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    };
    wait_for(started).await;
    assert!(!done.exists());
    request.abort();
    assert!(matches!(request.await, Err(error) if error.is_cancelled()));
    wait_for(done).await;
}

#[tokio::test]
async fn provenance_codex_reconciles_only_exact_unsigned_bearers_and_persists_soft_preference() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let config = fixture_config(&dir, &mock);
    let at = Utc::now();
    let exp = (at + TimeDelta::hours(2)).timestamp();
    let credential = |workspace, user| json!({"type":"codex","label":"Same label","access_token":codex_jwt(workspace,user,exp - 1)});
    let uploaded = config.auth_dir.join("uploaded.json");
    config::write_private(&uploaded, credential("workspace", "operator").to_string().as_bytes(), true).unwrap();
    let mut pool = Pool::load(&config).unwrap();
    for (name, local, workspace, user) in [
        ("local-codex.json", true, "workspace", "operator"),
        ("other-user.json", true, "workspace", "other"),
        ("other-workspace.json", false, "other", "operator"),
        ("missing-user.json", true, "workspace", ""),
        ("unverified.json", true, "", ""),
    ] {
        pool.insert(pool::parse_credentials(name, &credential(workspace, user), local).unwrap());
    }
    pool.insert(
        pool::parse_credentials("forged.json", &json!({"type":"codex","access_token":codex_jwt("workspace","operator",exp)}), false)
            .unwrap(),
    );
    let metadata_only = json!({"type":"codex","account_id":"workspace","access_token":"opaque-upload"});
    pool.insert(pool::parse_credentials("metadata.json", &metadata_only, false).unwrap());
    let opaque = pool::provenance_openai_account(
        "opaque",
        dir.join("opaque.json"),
        "opaque-enrolled".into(),
        (exp * 1000).try_into().unwrap(),
        Some("workspace".into()),
        None,
    )
    .unwrap();
    assert!(!pool::codex_same_verified_identity(&pool.accounts["metadata.json"], &opaque));
    let collision = "opaque.json";
    let unrelated = json!({"type":"codex","access_token":"unrelated"});
    pool.insert(pool::parse_credentials(collision, &unrelated, false).unwrap());
    let collision_account =
        pool::provenance_openai_account(collision, dir.join("opaque.json"), opaque.access, (exp * 1000).try_into().unwrap(), None, None)
            .unwrap();
    pool::add_provenance_openai(&mut pool, &config, collision_account);
    assert!(pool.accounts[collision].provenance_manifest.is_none());
    management::override_account(&mut pool, Some(Lane::Codex), Some("uploaded.json")).unwrap();
    pool.accounts.get_mut("uploaded.json").unwrap().success = 7;
    pool.accounts.get_mut("local-codex.json").unwrap().failure = 4;
    let id = "openai-caniko2";
    let enroll = |pool: &mut Pool| {
        let next = pool::provenance_openai_account(
            id,
            dir.join("manifest.json"),
            codex_jwt("workspace", "operator", exp - 1),
            (exp * 1000) as u64,
            None,
            None,
        )
        .unwrap();
        pool::add_provenance_openai(pool, &config, next);
    };
    enroll(&mut pool);
    assert!(!pool.accounts.contains_key("uploaded.json"));
    assert!(!pool.accounts.contains_key("local-codex.json"));
    for account in ["other-user.json", "other-workspace.json", "missing-user.json", "unverified.json", "metadata.json", "forged.json"] {
        assert!(pool.accounts.contains_key(account), "lost distinct account: {account}");
    }
    assert_eq!((pool.accounts[id].success, pool.accounts[id].failure), (7, 4));
    assert!(uploaded.is_file());
    assert_eq!(pool.preferred(Lane::Codex), Some(id));
    let path = config.state_dir.join("routing-overrides.json");
    assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap(), json!({"version":1,"preferred":{"codex":id}}));

    let mut reloaded = Pool::load(&config).unwrap();
    assert_eq!(reloaded.overrides.get(&Lane::Codex).map(String::as_str), Some(id));
    assert!(reloaded.preferred(Lane::Codex).is_none());
    enroll(&mut reloaded);
    reloaded.insert(pool::parse_credentials("backup.json", &credential("other", "operator"), true).unwrap());
    assert_eq!(reloaded.preview(Lane::Codex).as_deref(), Some(id));
    reloaded.accounts.get_mut(id).unwrap().cooldown = Some(pool::Cooldown::new(at + TimeDelta::hours(1), false, at));
    assert_eq!(reloaded.preview(Lane::Codex).as_deref(), Some("backup.json"));
    reloaded.accounts.get_mut(id).unwrap().cooldown = None;
    reloaded.accounts.get_mut(id).unwrap().disabled = true;
    assert_eq!(reloaded.preview(Lane::Codex).as_deref(), Some("backup.json"));
}

#[tokio::test]
async fn provenance_codex_rejects_duplicate_live_upload() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let config = fixture_config(&dir, &mock);
    let auth_dir = config.auth_dir.clone();
    let proxy = Arc::new(Proxy::new(config).unwrap());
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp();
    let id = "enrolled";
    let bearer = codex_jwt("workspace", "operator", exp);
    let next = pool::provenance_openai_account(id, dir.join("manifest.json"), bearer.clone(), (exp * 1000) as u64, None, None).unwrap();
    pool::add_provenance_openai(&mut proxy.state.write().await.pool, &proxy.config, next);
    let server = serve(proxy.clone().app()).await;
    let response = Http::new(&server)
        .management("POST", "/v8/management/credentials?name=duplicate.json", Some(json!({"type":"codex","access_token":bearer})))
        .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert!(!auth_dir.join("duplicate.json").exists());
    let response = Http::new(&server)
        .management(
            "POST",
            "/v8/management/credentials?name=forged.json",
            Some(json!({"type":"codex","access_token":codex_jwt("workspace","operator",exp + 1)})),
        )
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(proxy.state.read().await.pool.accounts.len(), 2);
    assert!(auth_dir.join("forged.json").is_file());
}

#[tokio::test]
async fn provenance_codex_inherits_disabled_managed_account_across_reload() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let config = fixture_config(&dir, &mock);
    let exp = (Utc::now() + TimeDelta::hours(2)).timestamp();
    let id = "enrolled";
    let credential = json!({"type":"codex","disabled":true,"access_token":codex_jwt("workspace","operator",exp)});
    let path = config.auth_dir.join("disabled.json");
    config::write_private(&path, credential.to_string().as_bytes(), true).unwrap();
    let enroll = |pool: &mut Pool| {
        let next = pool::provenance_openai_account(
            id,
            dir.join("manifest.json"),
            codex_jwt("workspace", "operator", exp),
            (exp * 1000) as u64,
            None,
            None,
        )
        .unwrap();
        pool::add_provenance_openai(pool, &config, next);
        assert!(pool.accounts[id].disabled);
        assert!(pool.preview(Lane::Codex).is_none());
    };
    let mut pool = Pool::load(&config).unwrap();
    assert!(pool.accounts["disabled.json"].disabled);
    enroll(&mut pool);
    assert!(!pool.accounts.contains_key("disabled.json"));
    fs::remove_file(path).unwrap();
    enroll(&mut Pool::load(&config).unwrap());
}

#[tokio::test]
async fn hub_pool_override_clear_is_lane_scoped_and_reports_actual_use() {
    use contracts::providers::{OperationStatus, ProviderCommand, ProviderOperation, RoutingCommand};

    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = Arc::new(Proxy::new(fixture_config(&dir, &mock)).unwrap());
    let now = Utc::now();
    let go_hub_id;
    {
        let mut state = proxy.state.write().await;
        for (lane, id) in [(Lane::Codex, "codex.json"), (Lane::Go, "go.json")] {
            state.pool.insert(pool::parse_credentials(id, &json!({"type":lane.name(),"access_token":id}), false).unwrap());
            management::override_account(&mut state.pool, Some(lane), Some(id)).unwrap();
        }
        state.pool.accounts.get_mut("codex.json").unwrap().last_used = Some(now);
        go_hub_id = state.pool.hub_id(&state.pool.accounts["go.json"]);
    }
    let router_id = proxy.state.read().await.pool.router_instance_id.clone();
    let command = ProviderCommand::Routing(RoutingCommand::ClearLaneOverride { lane: "codex".into() });
    let receipt = hub_sync::execute(
        proxy.clone(),
        &ProviderOperation {
            id: Uuid::new_v4(),
            provider_id: "openai".into(),
            actor: "test".into(),
            idempotency_key: "test".into(),
            command_kind: command.kind_name().into(),
            command,
            target_account_id: None,
            target_host: None,
            target_user: None,
            target_router_id: Some(router_id),
            expected_revision: None,
            status: OperationStatus::Dispatched,
            receipt: None,
            error: None,
            created_at: now,
            updated_at: now,
        },
    )
    .await
    .unwrap();
    assert_eq!(receipt["lane"], "codex");
    assert!(receipt["applied_account_id"].is_null());
    assert_eq!(receipt["applied_preferred_by_lane"], json!({}));
    let reloaded = Pool::load(&proxy.config).unwrap();
    assert_eq!(reloaded.overrides, BTreeMap::from([(Lane::Go, "go.json".into())]));
    let mut observations = hub_sync::observations(&proxy, &proxy.source_host, &proxy.source_user).await.into_iter();
    let observation = observations.find(|batch| batch.provider_id == "openai").unwrap();
    let go = observations.find(|batch| batch.provider_id == "opencode-go").unwrap();
    let codex = observation.accounts.iter().find(|a| a.lane.as_deref() == Some("codex")).unwrap();
    let policy = observation.routing_status.unwrap().policy;
    assert_eq!(policy.last_used_by_lane["codex"], codex.id);
    assert_eq!(policy.last_used_at_by_lane["codex"], now);
    assert_eq!(policy.last_used_account_id.as_deref(), Some(codex.id.as_str()));
    assert!(policy.applied_preferred_by_lane.is_empty());
    assert_eq!(go.routing_status.unwrap().policy.applied_preferred_by_lane["opencode-go"], go_hub_id);
}

#[tokio::test]
async fn codex_oauth_refresh_rotates_and_persists_auth_file() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let future_exp = (Utc::now() + TimeDelta::days(5)).timestamp();
    let old_jwt = codex_jwt("acct-same", "user-same", (Utc::now() - TimeDelta::minutes(5)).timestamp());
    let new_jwt = codex_jwt("acct-same", "user-same", future_exp);
    let new_jwt_reply = new_jwt.clone();
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let mock = serve(Router::new().route(
        "/test/codex-token",
        post({
            let refresh_calls = refresh_calls.clone();
            move |body: String| {
                let refresh_calls = refresh_calls.clone();
                let new_jwt_reply = new_jwt_reply.clone();
                async move {
                    refresh_calls.fetch_add(1, Ordering::SeqCst);
                    assert!(body.contains("grant_type=refresh_token"), "{body}");
                    assert!(body.contains("refresh_token=refresh-old-fixture"), "{body}");
                    assert!(body.contains("client_id=app_EMoamEEZ73f0CkXaXp7hrann"), "{body}");
                    axum::Json(json!({
                        "access_token": new_jwt_reply,
                        "refresh_token": "refresh-rotated-fixture",
                        "expires_in": 432000
                    }))
                }
            }
        }),
    ))
    .await;

    let dir = Scratch::new();
    let auth_path = dir.join("auth/openai-primary.json");
    config::write_private(
        &auth_path,
        serde_json::to_vec_pretty(&json!({
            "type": "codex",
            "auth_mode": "chatgpt",
            "label": "OpenAI Primary",
            "priority": 7,
            "weight": 3,
            "note": "keep-me",
            "access_token": old_jwt,
            "id_token": codex_jwt("acct-same", "user-same", future_exp),
            "refresh_token": "refresh-old-fixture",
            "account_id": "acct-same"
        }))
        .unwrap()
        .as_slice(),
        true,
    )
    .unwrap();
    let mut cfg = fixture_config(&dir, &mock);
    cfg.discover_local = false;
    cfg.provenance_oauth_bin = Some(dir.join("missing-helper"));
    let mut proxy = Proxy::new(cfg).unwrap();
    proxy.set_mock_endpoints(mock.0.clone());
    let proxy = Arc::new(proxy);
    let account = proxy.state.read().await.pool.accounts["openai-primary.json"].clone();

    let renewed = proxy.token_account(&account, false).await.unwrap();
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(renewed.access, new_jwt);
    assert_eq!(renewed.refresh.as_deref(), Some("refresh-rotated-fixture"));
    assert_eq!(renewed.chatgpt_id.as_deref(), Some("acct-same"));

    // Verify atomic persistence preserved user metadata and updated rotated tokens.
    let saved: Value = serde_json::from_str(&fs::read_to_string(&auth_path).unwrap()).unwrap();
    assert_eq!(saved["label"], "OpenAI Primary");
    assert_eq!(saved["priority"], 7);
    assert_eq!(saved["weight"], 3);
    assert_eq!(saved["note"], "keep-me");
    assert_eq!(saved["access_token"], new_jwt);
    assert_eq!(saved["refresh_token"], "refresh-rotated-fixture");
    assert_eq!(saved["account_id"], "acct-same");
    assert_eq!(saved["id_token"], codex_jwt("acct-same", "user-same", future_exp));

    // Reloading the proxy from disk must load the rotated grant cleanly.
    let reloaded = Pool::reload_file(&proxy.config, &renewed).unwrap();
    assert_eq!(reloaded.access, new_jwt);
    assert_eq!(reloaded.refresh.as_deref(), Some("refresh-rotated-fixture"));
    assert_eq!(reloaded.source_fingerprint, renewed.source_fingerprint);

    let next =
        pool::provenance_openai_account("enrolled", dir.join("manifest.json"), new_jwt, (future_exp * 1000) as u64, None, None).unwrap();
    let mut state = proxy.state.write().await;
    pool::add_provenance_openai(&mut state.pool, &proxy.config, next);
    assert!(state.pool.accounts.contains_key("enrolled"));
    assert!(!state.pool.accounts.contains_key("openai-primary.json"));
    assert!(auth_path.is_file());
    assert!(Pool::load(&proxy.config).unwrap().accounts.is_empty());
}

#[tokio::test]
async fn codex_oauth_refresh_rejects_mismatched_account_identity() {
    let future_exp = (Utc::now() + TimeDelta::days(5)).timestamp();
    let old_jwt = codex_jwt("acct-expected", "user-expected", (Utc::now() - TimeDelta::minutes(5)).timestamp());
    let wrong_jwt = codex_jwt("acct-other", "user-other", future_exp);
    let mock = serve(Router::new().route(
        "/test/codex-token",
        post({
            let wrong_jwt = wrong_jwt.clone();
            move || {
                let wrong_jwt = wrong_jwt.clone();
                async move {
                    axum::Json(json!({
                        "access_token": wrong_jwt,
                        "refresh_token": "refresh-other-fixture",
                        "expires_in": 3600
                    }))
                }
            }
        }),
    ))
    .await;

    let dir = Scratch::new();
    let auth_path = dir.join("auth/openai-primary.json");
    config::write_private(
        &auth_path,
        serde_json::to_vec_pretty(&json!({
            "type": "codex",
            "auth_mode": "chatgpt",
            "access_token": old_jwt,
            "refresh_token": "refresh-expected-fixture",
            "account_id": "acct-expected"
        }))
        .unwrap()
        .as_slice(),
        true,
    )
    .unwrap();
    let mut cfg = fixture_config(&dir, &mock);
    cfg.discover_local = false;
    let mut proxy = Proxy::new(cfg).unwrap();
    proxy.set_mock_endpoints(mock.0.clone());
    let account = proxy.state.read().await.pool.accounts["openai-primary.json"].clone();

    let err = proxy.token_account(&account, false).await.err().unwrap();
    assert_eq!(err.kind, AccountErrorKind::AuthExpired);
    assert!(err.message.contains("different account"), "{}", err.message);
    let saved: Value = serde_json::from_str(&fs::read_to_string(&auth_path).unwrap()).unwrap();
    assert_eq!(saved["refresh_token"], "refresh-expected-fixture");
}

#[test]
fn opencode_v2_auth_export_parses_and_deduplicates_against_managed_codex_account() {
    let future_ms = (Utc::now() + TimeDelta::days(2)).timestamp_millis();
    let managed_jwt = codex_jwt("acct-shared", "user-shared", (Utc::now() + TimeDelta::days(2)).timestamp());
    let other_jwt = codex_jwt("acct-second", "user-second", (Utc::now() + TimeDelta::days(2)).timestamp());

    let mut pool = Pool::default();
    pool.insert(
        pool::parse_credentials(
            "openai-primary.json",
            &json!({
                "type": "codex",
                "auth_mode": "chatgpt",
                "label": "OpenAI Managed",
                "access_token": managed_jwt,
                "refresh_token": "refresh-rotated-in-proxy",
                "account_id": "acct-shared"
            }),
            false,
        )
        .unwrap(),
    );

    let export = json!([
        {
            "id": "cred_shared",
            "integrationID": "openai",
            "label": "OpenAI",
            "active": true,
            "value": {
                "type": "oauth",
                "access": managed_jwt,
                "refresh": "refresh-older-in-opencode",
                "expires": future_ms,
                "methodID": "chatgpt-browser",
                "metadata": { "accountID": "acct-shared" }
            }
        },
        {
            "id": "cred_second",
            "integrationID": "openai",
            "label": "Secondary",
            "active": false,
            "value": {
                "type": "oauth",
                "access": other_jwt,
                "refresh": "refresh-second",
                "expires": future_ms,
                "methodID": "chatgpt-browser",
                "metadata": { "accountID": "acct-second" }
            }
        }
    ]);
    pool::add_opencode(&mut pool, &export, &BTreeSet::new());

    // Managed acct-shared must not be duplicated by the local OpenCode export, while acct-second is added.
    let codex_accounts: Vec<_> = pool.accounts.values().filter(|a| a.lane == Lane::Codex).collect();
    assert_eq!(codex_accounts.len(), 2);
    assert!(codex_accounts.iter().any(|a| !a.local && a.chatgpt_id.as_deref() == Some("acct-shared")));
    assert!(codex_accounts.iter().any(|a| a.local && a.label == "Secondary" && a.chatgpt_id.as_deref() == Some("acct-second")));
}

#[test]
fn batch_a_probe_reconciliation_preserves_exhausted_scopes_and_later_429s() {
    let requested = Utc::now();
    let measured = requested + TimeDelta::seconds(2);
    let reset = requested + TimeDelta::hours(2);
    let legacy: pool::Cooldown = serde_json::from_value(json!({"until":reset,"verified_reset":true})).unwrap();
    assert_eq!(legacy.recorded_at, None);
    let mut account = pool::parse_credentials("a.json", &json!({"type":"google","access_token":"a"}), false).unwrap().remove(0);
    account.scoped_cooldowns.extend([
        ("gemini".into(), legacy),
        ("gemini-argon".into(), pool::Cooldown::new(reset, false, requested + TimeDelta::seconds(1))),
        ("3p".into(), pool::Cooldown::new(reset, true, requested)),
    ]);
    let windows = integrations::providers::antigravity::parse_antigravity_summary(
        &json!({"buckets":[
            {"bucketId":"gemini-5h","window":"5h","remainingFraction":0.95,"resetTime":reset},
            {"bucketId":"gemini-argon-5h","window":"5h","remainingFraction":0.99,"resetTime":reset},
            {"bucketId":"3p-5h","window":"5h","remainingFraction":0.85,"resetTime":reset},
            {"bucketId":"3p-weekly","window":"weekly","remainingFraction":0.0,"resetTime":reset},
        ]}),
        measured,
    );
    merge_probe_windows(&mut account, windows, true, &BTreeSet::new(), measured);
    assert!(reconcile_probe_cooldowns(&mut account, requested, measured));
    assert!(!account.scoped_cooldowns.contains_key("gemini"));
    assert!(account.scoped_cooldowns.contains_key("gemini-argon"));
    assert!(account.scoped_cooldowns.contains_key("3p"));

    let mut account = pool::parse_credentials("b.json", &json!({"type":"claude","access_token":"b"}), false).unwrap().remove(0);
    account.cooldown = Some(pool::Cooldown::new(reset, true, requested));
    account.windows.push(capacity_window("five_hour", 90.0, Some(reset), requested - TimeDelta::seconds(1)));
    account.windows[0].kind = contracts::providers::QuotaWindowKind::Session;
    assert!(!reconcile_probe_cooldowns(&mut account, requested, measured), "old data cannot clear a cooldown");
    account.windows[0].observed_at = Some(measured);
    account.windows[0].stale = true;
    assert!(!reconcile_probe_cooldowns(&mut account, requested, measured), "stale data cannot clear a cooldown");
    account.windows[0].stale = false;
    assert!(reconcile_probe_cooldowns(&mut account, requested, measured));
    assert!(account.cooldown.is_none());
}

#[test]
fn batch_a_google_429_hints_distinguish_bursts_from_quota() {
    let now = Utc::now();
    let quota = |reason, delay, timestamp| {
        json!({"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[
            {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":reason,"metadata":{"quotaResetTimeStamp":timestamp}},
            {"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":delay}
        ]}})
        .to_string()
    };
    let weekly = now + TimeDelta::days(6);
    let headers = HeaderMap::from_iter([
        (header::RETRY_AFTER, "45".parse().unwrap()),
        (axum::http::HeaderName::from_static("x-ratelimit-reset"), "3600s".parse().unwrap()),
    ]);
    for (reason, delay, time, headers, expected, verified) in [
        ("MODEL_CAPACITY_EXHAUSTED", Some("200s"), weekly, headers.clone(), now + TimeDelta::seconds(60), false),
        ("RATE_LIMIT_EXCEEDED", None, weekly, headers, now + TimeDelta::seconds(45), false),
        ("RATE_LIMIT_EXCEEDED", None, weekly, HeaderMap::new(), now + TimeDelta::seconds(15), false),
        ("QUOTA_EXHAUSTED", Some("3600s"), weekly, HeaderMap::new(), now + TimeDelta::hours(1), false),
        ("QUOTA_EXHAUSTED", Some("3600s"), now + TimeDelta::seconds(3721), HeaderMap::new(), now + TimeDelta::hours(1), false),
        ("QUOTA_EXHAUSTED", Some("3600s"), now + TimeDelta::seconds(3720), HeaderMap::new(), now + TimeDelta::seconds(3720), true),
        ("QUOTA_EXHAUSTED", Some("bad"), weekly, HeaderMap::new(), weekly, true),
    ] {
        let body = quota(reason, delay, time);
        let cooldown = if matches!(reason, "MODEL_CAPACITY_EXHAUSTED" | "RATE_LIMIT_EXCEEDED") {
            pool::Cooldown::burst(expected, now)
        } else {
            pool::Cooldown::new(expected, verified, now)
        };
        assert_eq!(router::cooldown_at(Lane::Google, &headers, body.as_bytes(), 120, now), cooldown);
    }
}

#[test]
fn batch_a_tier_ascending_plan_fallback_spills_and_reverts_after_reset() {
    let now = Utc::now();
    let reset = now + TimeDelta::minutes(1);
    let mut pool = Pool::default();
    pool.policy.strategy = TierAscending;
    for (id, plan, multiplier) in [("a-ultra.json", " ULTRA ", None), ("b-pro.json", "pro", None), ("c-explicit.json", "ultra", Some(2.0))]
    {
        pool.insert(
            pool::parse_credentials(id, &json!({"type":"google","access_token":id,"plan":plan,"tier_multiplier":multiplier}), false)
                .unwrap(),
        );
    }
    let model = "gemini-neon";
    let filter = AccountFilter::shared(Lane::Google, model, None);
    let pick = |pool: &mut Pool, now| pool.pick_for(&filter, (Some("session"), None), &[], now).unwrap().0.id;
    assert_eq!(pick(&mut pool, now), "b-pro.json");
    for kind in ["5h", "weekly"] {
        let mut window = capacity_window(&format!("gemini-{kind}"), 0.0, Some(reset), now);
        window.scope_model = Some("Gemini".into());
        pool.accounts.get_mut("b-pro.json").unwrap().windows = vec![window];
        assert_eq!(pick(&mut pool, now), "c-explicit.json", "explicit numeric tier beats inferred 20x");
        pool.accounts.get_mut("c-explicit.json").unwrap().disabled = true;
        assert_eq!(pick(&mut pool, now), "a-ultra.json");
        pool.bind(Lane::Google, "session", "a-ultra.json");
        assert!(pool.post_reset_probes(&filter, now).is_empty());
        assert_eq!(pool.post_reset_probes(&filter, reset), ["b-pro.json"]);
        assert_eq!(pick(&mut pool, reset), "b-pro.json");
        pool.accounts.get_mut("c-explicit.json").unwrap().disabled = false;
    }
}

#[tokio::test]
async fn batch_a_live_touch_borrows_ultra_once_without_rebinding() {
    use contracts::providers::{RollingTouchMode, RollingWindowStarterConfig};
    use std::sync::atomic::{AtomicBool, Ordering};
    let reject_ultra = Arc::new(AtomicBool::new(true));
    let mock = serve(Router::new().route(
        "/v1internal:generateContent",
        post({
            let reject_ultra = reject_ultra.clone();
            move |headers: HeaderMap| {
                let reject_ultra = reject_ultra.clone();
                async move {
                    let token = router::bearer(&headers);
                    if token == Some("google-b.json") && reject_ultra.load(Ordering::Relaxed) {
                        StatusCode::SERVICE_UNAVAILABLE.into_response()
                    } else {
                        axum::Json(json!({"token":token,"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}})).into_response()
                    }
                }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let now = Utc::now();
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.policy.strategy = TierAscending;
        pool.policy.switch_on_server_error = false;
        pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::LiveOnly, ..Default::default() };
        let ultra = pool.accounts.get_mut("google-b.json").unwrap();
        ultra.plan = Some("ultra".into());
        ultra.windows = integrations::providers::antigravity::parse_antigravity_summary(
            &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
            now,
        );
        pool.bind(Lane::Google, "fixture-session", "google-a.json");
    }
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let send = async || {
        http.request("POST", "/v1internal:generateContent")
            .bearer_auth("inference-fixture")
            .header("x-session-id", "fixture-session")
            .json(&json!({"model":"gemini-flash"}))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    };
    let model = "gemini-flash";
    let filter = AccountFilter::shared(Lane::Google, model, None);
    {
        let pool = &mut proxy.state.write().await.pool;
        let primary = pool.accounts["google-a.json"].clone();
        let affinity = (Some("fixture-session"), None);
        pool.rolling_starter.mode = RollingTouchMode::Synthetic;
        assert!(pool.pick_live_touch(&filter, affinity, &primary, "strategy", 10, now).is_none());
        pool.rolling_starter.mode = RollingTouchMode::Opportunistic;
        assert!(pool.pick_live_touch(&filter, affinity, &primary, "strategy", 65_537, now).is_none());
        let pinned = AccountFilter::shared(Lane::Google, model, Some("project"));
        assert!(pool.pick_live_touch(&pinned, affinity, &primary, "strategy", 10, now).is_none());
        pool.overrides.insert(Lane::Google, primary.id.clone());
        assert!(pool.pick_live_touch(&filter, affinity, &primary, "strategy", 10, now).is_none());
        pool.overrides.clear();
        pool.policy.preferred_account_id = Some(primary.id.clone());
        assert!(pool.pick_live_touch(&filter, affinity, &primary, "strategy", 10, now).is_none());
        pool.policy.preferred_account_id = None;
        let ultra = pool.accounts.get_mut("google-b.json").unwrap();
        ultra.windows[0].resets_at = Some(now + TimeDelta::hours(5));
        assert!(pool.pick_live_touch(&filter, affinity, &primary, "strategy", 10, now).is_none());
        let ultra = pool.accounts.get_mut("google-b.json").unwrap();
        ultra.windows[0].resets_at = None;
        ultra.scoped_cooldowns.insert("gemini".into(), pool::Cooldown::new(now + TimeDelta::minutes(1), true, now));
        assert!(pool.pick_live_touch(&filter, affinity, &primary, "strategy", 10, now).is_none());
        pool.accounts.get_mut("google-b.json").unwrap().scoped_cooldowns.clear();
        pool.accounts.get_mut("google-b.json").unwrap().plan = None;
        let (untouched, guard, borrowed) = pool.pick_live_touch(&filter, (None, None), &primary, "strategy", 65_537, now).unwrap();
        assert_eq!(untouched.id, "google-b.json");
        assert!(!borrowed);
        drop(guard);
        pool.rolling_touches.forget("google-b.json");
        pool.accounts.get_mut("google-b.json").unwrap().plan = Some("ultra".into());
        let (_, guard, borrowed) = pool.pick_live_touch(&filter, affinity, &primary, "strategy", 10, now).unwrap();
        assert!(borrowed);
        assert!(pool.pick_live_touch(&filter, affinity, &primary, "strategy", 10, now).is_none());
        drop(guard);
        assert!(pool.pick_live_touch(&filter, affinity, &primary, "strategy", 10, now).is_none());
        pool.rolling_touches.forget("google-b.json");
        pool.rolling_starter.mode = RollingTouchMode::LiveOnly;
    }
    assert_eq!(send().await["token"], "google-a.json", "borrowed pre-output failure falls back to the bound account");
    {
        let spool = proxy.activity.lock().await;
        let state = proxy.state.read().await;
        assert_eq!(spool.back().unwrap().attempts.len(), 2);
        let status = state.pool.rolling_touches.view(&state.pool.accounts);
        assert!(!status[0]["status"]["backoff_until"].is_null());
        state.pool.rolling_touches.forget("google-b.json");
    }
    reject_ultra.store(false, Ordering::Relaxed);
    assert_eq!(send().await["token"], "google-b.json");
    assert_eq!(send().await["token"], "google-a.json");
    let state = proxy.state.read().await;
    assert_eq!(state.pool.bound(Lane::Google, "fixture-session"), Some("google-a.json"));
    assert!(state.usage_refreshes.contains_key(&("google-b.json".into(), None)));
    let status = state.pool.rolling_touches.view(&state.pool.accounts);
    assert_eq!(status[0]["status"]["last_method"], "live");
    assert!(!status[0]["status"]["last_success_at"].is_null());
    assert_eq!(status[0]["status"]["touch_in_flight"], false);
}

#[tokio::test]
async fn batch_a_google_start_window_chooses_scope_model_and_replays_401() {
    let hits = Arc::new(std::sync::Mutex::new(Vec::new()));
    let refreshes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mock = serve(
        Router::new()
            .route("/v1internal:loadCodeAssist", post(|| async { axum::Json(json!({"cloudaicompanionProject":"fixture-project"})) }))
            .route(
                "/v1internal:retrieveUserQuotaSummary",
                post(|| async {
                    axum::Json(json!({"buckets":[
                        {"bucketId":"gemini-argon-5h","window":"5h","remainingFraction":0.99,"resetTime":Utc::now()+TimeDelta::hours(5)}
                    ]}))
                }),
            )
            .route(
                "/test/google-token",
                post({
                    let refreshes = refreshes.clone();
                    move || async move {
                        refreshes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        axum::Json(json!({"access_token":"fresh","expires_in":3600}))
                    }
                }),
            )
            .route(
                "/v1internal:generateContent",
                post({
                    let hits = hits.clone();
                    move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
                        let token = router::bearer(&headers).unwrap();
                        hits.lock().unwrap().push((token.to_owned(), body));
                        if token == "fresh" {
                            axum::Json(json!({"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}})).into_response()
                        } else {
                            StatusCode::UNAUTHORIZED.into_response()
                        }
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let credentials = json!({"type":"google","access_token":"old","refresh_token":"fixture-refresh","client_id":"fixture",
        "client_secret":"fixture-secret","email":"a@example.test","models":["gemini-argon-pro","gemini-flash","gemini-argon-flash-lite"]});
    fs::write(proxy.config.auth_dir.join("google.json"), credentials.to_string()).unwrap();
    proxy.state.write().await.pool.insert(pool::parse_credentials("google.json", &credentials, false).unwrap());
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let start = "/v8/management/usage/start-window";
    let wrong =
        http.management("POST", start, Some(json!({"auth_index":"google.json","scope":"gemini-argon","model":"gemini-flash"}))).await;
    assert_eq!(wrong.status(), StatusCode::BAD_REQUEST);
    let reply = http.management("POST", start, Some(json!({"auth_index":"google.json","scope":"gemini-argon"}))).await;
    assert_eq!(reply.status(), StatusCode::OK);
    let reply: Value = reply.json().await.unwrap();
    assert_eq!(reply["model"], "gemini-argon-flash-lite");
    assert!(reply["refresh_error"].is_null(), "{reply}");
    let expected = json!({"model":"gemini-argon-flash-lite","project":"fixture-project","request":{
        "generationConfig":{"maxOutputTokens":1},"contents":[{"role":"user","parts":[{"text":"Hi"}]}]}});
    assert_eq!(&*hits.lock().unwrap(), &[("old".into(), expected.clone()), ("fresh".into(), expected)]);
    assert_eq!(refreshes.load(std::sync::atomic::Ordering::Relaxed), 1);
    let pool = &proxy.state.read().await.pool;
    assert_eq!(pool.accounts["google.json"].project.as_deref(), Some("fixture-project"));
    assert!(pool.accounts["google.json"].windows[0].resets_at.is_some());
    let status = pool.rolling_touches.account_status(&pool.accounts["google.json"], &pool.rolling_starter, Utc::now()).unwrap();
    assert!(status.scopes["gemini-argon"].last_started_at.is_some(), "first touch must survive the post-touch probe");
}

#[tokio::test]
async fn persisted_legacy_opencode_preferences_resolve_after_restart() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let config = fixture_config(&dir, &mock);
    let mut setup = Pool::load(&config).unwrap();
    for (lane, id) in [(Lane::Codex, "codex.json"), (Lane::Go, "go.json")] {
        let credential = serde_json::to_vec(&json!({"type":lane.name(),"access_token":id})).unwrap();
        config::write_private(&config.auth_dir.join(id), &credential, false).unwrap();
    }
    setup
        .set_policy(Some(contracts::providers::RoutingPolicy {
            preferred_account_id: Some("opencode:host:user:codex.json".into()),
            ..Default::default()
        }))
        .unwrap();
    setup.set_overrides(BTreeMap::from([(Lane::Go, "opencode:host:user:go.json".into())])).unwrap();
    drop(setup);

    let mut reloaded = Pool::load(&config).unwrap();
    reloaded.set_source("host".into(), "user".into());
    assert_eq!(reloaded.preferred(Lane::Codex), Some("codex.json"));
    assert_eq!(reloaded.preferred(Lane::Go), Some("go.json"));
    assert!(reloaded.find("opencode:another-host:user:go.json").is_none());
}

#[tokio::test]
async fn batch_a_routing_config_precedence_put_patch_delete_and_reload() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let mut config = fixture_config(&dir, &mock);
    fs::create_dir_all(&config.state_dir).unwrap();
    let load = |path| {
        let mut config = fixture_config(&dir, &mock);
        config.routing_config_file = path;
        Pool::load(&config).unwrap()
    };
    let legacy_starter = config.state_dir.join("rolling-starter.json");
    fs::write(&legacy_starter, r#"{"enabled":true,"provider_id":"opencode"}"#).unwrap();
    let migrated = load(None);
    assert_eq!(migrated.rolling_starter.provider_id.as_deref(), Some("openai"));
    let routing_state = config.state_dir.join("routing-state.json");
    let saved: Value = serde_json::from_slice(&fs::read(&routing_state).unwrap()).unwrap();
    assert_eq!(saved["starter_override"]["provider_id"], "openai");
    fs::remove_file(legacy_starter).unwrap();
    fs::remove_file(routing_state).unwrap();
    assert_eq!(load(None).policy.near_reset_wait_secs, 15);
    let startup = dir.join("routing.json");
    fs::write(
        &startup,
        json!({"version":1,"routing_policy":{"strategy":"tier_ascending","near_reset_wait_secs":9},
        "rolling_starter":{"enabled":true,"provider_id":"opencode","mode":"live_only","opportunistic_grace_mins":23}})
        .to_string(),
    )
    .unwrap();
    config.routing_config_file = Some(startup.clone());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let policy = "/v8/management/routing/policy";
    let starter = "/v8/management/usage/rolling-starter";
    let request = http.management("PUT", policy, Some(json!({"strategy":"round-robin","near_reset_wait_secs":0}))).await;
    assert_eq!(request.status(), StatusCode::OK);
    let tag = http.management("GET", "/v8/management/config", None).await.headers()[header::ETAG].clone();
    let patch = http
        .request("PATCH", "/v8/management/config/routing")
        .bearer_auth("management-fixture")
        .header(header::IF_MATCH, tag)
        .json(&json!({"strategy":"fill-first"}))
        .send()
        .await
        .unwrap();
    assert_eq!(patch.status(), StatusCode::OK);
    assert_eq!(http.management("PUT", starter, Some(json!({"enabled":true,"scopes":["unknown"]}))).await.status(), StatusCode::BAD_REQUEST);
    let reply = http.management("PUT", starter, Some(json!({"enabled":true,"mode":"synthetic","stagger_mins":5}))).await;
    assert_eq!(reply.status(), StatusCode::OK);
    let runtime = load(Some(startup.clone()));
    assert_eq!(runtime.policy.strategy, FillFirst);
    assert_eq!(runtime.policy.near_reset_wait_secs, 0);
    assert_eq!(runtime.rolling_starter.mode, contracts::providers::RollingTouchMode::Synthetic);
    assert_eq!(runtime.rolling_starter.opportunistic_grace_mins, 15);
    assert_eq!(fs::metadata(dir.join("state").join("routing-state.json")).unwrap().permissions().mode() & 0o777, 0o600);
    for path in [policy, starter] {
        assert_eq!(http.management("DELETE", path, None).await.status(), StatusCode::OK);
    }
    let reset = load(Some(startup));
    assert_eq!(reset.policy.strategy, TierAscending);
    assert_eq!(reset.policy.near_reset_wait_secs, 9);
    assert_eq!(reset.rolling_starter.opportunistic_grace_mins, 23);
    assert_eq!(reset.rolling_starter.mode, contracts::providers::RollingTouchMode::LiveOnly);
    assert_eq!(reset.rolling_starter.provider_id.as_deref(), Some("openai"));
}

#[tokio::test]
async fn batch_a_sweep_honors_modes_grace_stagger_and_configured_scope() {
    use contracts::providers::{RollingTouchMode, RollingWindowStarterConfig};
    let hits = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mock = serve(
        Router::new()
            .route(
                "/v1internal:generateContent",
                post({
                    let hits = hits.clone();
                    move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
                        hits.lock().unwrap().push((router::bearer(&headers).unwrap().to_owned(), body["model"].clone()));
                        axum::Json(json!({"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}}))
                    }
                }),
            )
            .route(
                "/v1internal:retrieveUserQuotaSummary",
                post(|| async {
                    axum::Json(json!({"buckets":[
                        {"bucketId":"gemini-5h","window":"5h","remainingFraction":0.95,"resetTime":Utc::now()+TimeDelta::hours(5)}
                    ]}))
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let now = Utc::now();
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.rolling_starter = RollingWindowStarterConfig {
            enabled: true,
            mode: RollingTouchMode::LiveOnly,
            scopes: vec!["gemini".into()],
            scope_models: BTreeMap::from([("gemini".into(), "gemini-pro".into())]),
            stagger_mins: 30,
            ..Default::default()
        };
        for account in pool.accounts.values_mut().filter(|a| a.lane == Lane::Google) {
            account.set_google_project(Some("fixture-project".into()));
            account.models = vec!["gemini-flash".into(), "gemini-pro".into(), "gemini-argon-flash".into()];
            account.windows = integrations::providers::antigravity::parse_antigravity_summary(
                &json!({"buckets":[
                    {"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0},
                    {"bucketId":"gemini-argon-5h","window":"5h","remainingFraction":1.0}
                ]}),
                now,
            );
            pool.rolling_touches.observe(account, now);
        }
    }
    let sweep = async || serde_json::to_value(management::sweep_rolling_windows(&proxy, false, None).await).unwrap();
    assert_eq!(sweep().await["attempted"], 0);
    proxy.state.write().await.pool.rolling_starter.mode = RollingTouchMode::Opportunistic;
    assert_eq!(sweep().await["attempted"], 0, "grace begins on first observation");
    proxy.state.write().await.pool.rolling_starter.mode = RollingTouchMode::Synthetic;
    assert_eq!(sweep().await["succeeded"], 1, "synthetic does not wait for grace");
    assert_eq!(sweep().await["attempted"], 0, "stagger applies across sweeps");
    proxy.state.write().await.pool.rolling_starter.stagger_mins = 0;
    let server = serve(proxy.clone().app()).await;
    let reply: Value = Http::new(&server).management("POST", "/v8/management/usage/start-window/sweep", None).await.json().await.unwrap();
    assert_eq!(reply["succeeded"], 1);
    assert_eq!(&*hits.lock().unwrap(), &[("google-a.json".into(), json!("gemini-pro")), ("google-b.json".into(), json!("gemini-pro"))]);
}

#[tokio::test]
async fn batch_b_google_prelude_auth_refreshes_and_replays_same_account_once() {
    let tokens = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mock = serve(
        Router::new()
            .route(
                "/test/google-token",
                post({
                    let tokens = tokens.clone();
                    move |body: String| async move {
                        assert!(body.contains("refresh_token=fixture-refresh"));
                        tokens.lock().unwrap().push("refresh".to_owned());
                        axum::Json(json!({"access_token":"fresh-token","expires_in":3600}))
                    }
                }),
            )
            .route(
                "/v1internal:generateContent",
                post({
                    let tokens = tokens.clone();
                    move |headers: HeaderMap| async move {
                        let token = router::bearer(&headers).unwrap();
                        tokens.lock().unwrap().push(token.to_owned());
                        if token == "old-token" {
                            axum::Json(json!({"error":{"status":"UNAUTHENTICATED","message":"expired credentials"}})).into_response()
                        } else {
                            "replayed".into_response()
                        }
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.insert(pool::parse_credentials("google-a.json", &json!({
        "type":"google","access_token":"old-token","refresh_token":"fixture-refresh","client_id":"fixture","client_secret":"fixture-secret",
    }), false).unwrap());
    let server = serve(proxy.app()).await;
    let reply = Http::new(&server)
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-neon"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.text().await.unwrap(), "replayed");
    assert_eq!(*tokens.lock().unwrap(), ["old-token", "refresh", "fresh-token"]);
}

#[tokio::test]
async fn batch_b_google_worker_body_timeout_and_429_fail_over() {
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let probed = Arc::new(Notify::new());
    let mock = serve(Router::new()
        .route(GOOGLE_GENERATE_CONTENT, post({
            let requests = requests.clone();
            move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
                let token = router::bearer(&headers).unwrap();
                requests.lock().unwrap().push(token.to_owned());
                if token == "ya29.worker-a" {
                    if body.pointer("/request/contents/0/parts/0/text").and_then(Value::as_str) == Some("quota") {
                        return (StatusCode::TOO_MANY_REQUESTS, [("retry-after","60")], axum::Json(json!({"error":{"code":429}}))).into_response();
                    }
                    use futures_util::StreamExt;
                    let body = futures_util::stream::once(async { Ok::<_, std::io::Error>(Bytes::from_static(b"{")) })
                        .chain(futures_util::stream::pending());
                    return ([("content-type","application/json")], Body::from_stream(body)).into_response();
                }
                axum::Json(json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"alternate"}]}}]}})).into_response()
            }
        }))
        .route(GOOGLE_RETRIEVE_QUOTA_SUMMARY, post({
            let probed = probed.clone();
            move |headers: HeaderMap| async move {
                assert_eq!(router::bearer(&headers), Some("ya29.worker-a"));
                probed.notify_one();
                axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0.0,"resetTime":Utc::now()+TimeDelta::hours(5)}]}))
            }
        }))).await;
    let dir = Scratch::new();
    let config = fixture_config(&dir, &mock);
    let worker = GoogleWorkerOptions {
        google_worker_unix_socket: Some(dir.join("worker-google.sock")),
        google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
        ..Default::default()
    }
    .validate(&config, None)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.clone());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.first_byte_timeout_secs = 1;
        state.pool.policy.switch_on_server_error = false;
        state.pool.policy.preferred_account_id = Some("worker-a.json".into());
        for id in ["worker-a", "worker-b"] {
            state.pool.insert(
                pool::parse_credentials(
                    &format!("{id}.json"),
                    &json!({
                        "type":"google","access_token":format!("ya29.{id}"),"project_id":"fixture-project","email":"worker@example.test",
                    }),
                    false,
                )
                .unwrap(),
            );
        }
    }
    let server = serve(worker.app(proxy.clone())).await;
    let http = Http::new(&server);
    for prompt in ["timeout", "quota"] {
        let reply = http
            .request("POST", GOOGLE_GENERATE_CONTENT)
            .bearer_auth("worker-placeholder")
            .json(&json!({
                "model":"gemini-4-neon-high","project":"fixture-project","request":{"contents":[{"role":"user","parts":[{"text":prompt}]}]},
            }))
            .timeout(Duration::from_secs(4))
            .send()
            .await
            .unwrap();
        assert_eq!(reply.status(), 200, "{prompt}");
        assert!(reply.text().await.unwrap().contains("alternate"));
    }
    assert_eq!(*requests.lock().unwrap(), ["ya29.worker-a", "ya29.worker-b", "ya29.worker-a", "ya29.worker-b"]);
    tokio::time::timeout(Duration::from_secs(2), probed.notified()).await.unwrap();
    let recent = &proxy.state.read().await.recent_errors;
    assert_eq!(recent[0].status, Some(429));
    assert_eq!(recent[1].reason, "upstream_unavailable");
    assert_eq!(recent[1].status, Some(504));
}

#[tokio::test]
async fn batch_b_near_reset_wait_retries_only_within_policy() {
    for (wait, retry, expected) in [(2, 1, 200), (0, 1, 429), (1, 10, 429)] {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mock = serve(Router::new().route(
            GOOGLE_GENERATE_CONTENT,
            post({
                let calls = calls.clone();
                move || async move {
                    if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                        return (
                            StatusCode::TOO_MANY_REQUESTS,
                            [("retry-after", retry.to_string())],
                            axum::Json(json!({"error":{"code":429}})),
                        )
                            .into_response();
                    }
                    "recovered".into_response()
                }
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        {
            let mut state = proxy.state.write().await;
            state.pool.policy.near_reset_wait_secs = wait;
            state.pool.policy.first_byte_timeout_secs = 3;
            state.pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
        }
        let server = serve(proxy.app()).await;
        let reply = Http::new(&server)
            .request("POST", GOOGLE_GENERATE_CONTENT)
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-neon"}))
            .timeout(Duration::from_secs(4))
            .send()
            .await
            .unwrap();
        assert_eq!(reply.status(), expected, "wait={wait} retry-after={retry}");
        if expected == 200 {
            assert_eq!(reply.text().await.unwrap(), "recovered");
        }
        assert_eq!(calls.load(Ordering::Relaxed), if expected == 200 { 2 } else { 1 });
    }
}

#[tokio::test]
async fn batch_b_transient_transport_retries_once_and_empty_success_fails_over() {
    for (empty, recovering) in [(false, true), (false, false), (true, true)] {
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mock = serve(Router::new().route(
            GOOGLE_GENERATE_CONTENT,
            post({
                let calls = calls.clone();
                move |headers: HeaderMap| async move {
                    let token = router::bearer(&headers).unwrap();
                    let first = {
                        let mut calls = calls.lock().unwrap();
                        let first = calls.is_empty();
                        calls.push(token.to_owned());
                        first
                    };
                    if empty && first {
                        return StatusCode::OK.into_response();
                    }
                    if !empty && (first || !recovering) {
                        let body = futures_util::stream::once(async {
                            Err::<Bytes, _>(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
                        });
                        return Body::from_stream(body).into_response();
                    }
                    "recovered".into_response()
                }
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        {
            let mut state = proxy.state.write().await;
            state.pool.policy.switch_on_server_error = false;
            if !empty {
                state.pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
            }
        }
        let server = serve(proxy.app()).await;
        let reply = Http::new(&server)
            .request("POST", GOOGLE_GENERATE_CONTENT)
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-neon"}))
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .unwrap();
        assert_eq!(reply.status(), if recovering { 200 } else { 502 });
        if recovering {
            assert_eq!(reply.text().await.unwrap(), "recovered");
        }
        assert_eq!(*calls.lock().unwrap(), ["google-a.json", if empty { "google-b.json" } else { "google-a.json" }]);
    }
}

#[tokio::test]
async fn batch_b_google_project_recovery_preserves_cache_pin_and_client_error() {
    for (case, expected, redeploy, expected_accounts) in [
        ("project", 200, true, &["google-a.json", "google-a.json"][..]),
        ("not-found", 200, true, &["google-a.json", "google-a.json"][..]),
        ("precondition", 200, true, &["google-a.json", "google-a.json"][..]),
        ("empty", 200, false, &["google-a.json", "google-b.json"][..]),
        ("model", 404, false, &["google-a.json"][..]),
        ("cache", 503, false, &["google-a.json"][..]),
    ] {
        let projects = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let accounts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mock = serve(
            Router::new()
                .route(
                    GOOGLE_LOAD_CODE_ASSIST,
                    post({
                        let projects = projects.clone();
                        move || async move {
                            projects.fetch_add(1, Ordering::Relaxed);
                            axum::Json(json!({"cloudaicompanionProject":"new-project"}))
                        }
                    }),
                )
                .route(
                    GOOGLE_GENERATE_CONTENT,
                    post({
                        let accounts = accounts.clone();
                        move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
                            let token = router::bearer(&headers).unwrap();
                            accounts.lock().unwrap().push(token.to_owned());
                            if token == "google-b.json" || body["project"] == "new-project" {
                                return "ready".into_response();
                            }
                            match case {
                                "empty" => StatusCode::FORBIDDEN.into_response(),
                                "not-found" => (
                                    StatusCode::NOT_FOUND,
                                    axum::Json(json!({"error":{"status":"NOT_FOUND","message":"Cloud project not found."}})),
                                )
                                    .into_response(),
                                "precondition" => (
                                    StatusCode::BAD_REQUEST,
                                    axum::Json(json!({"error":{"status":"FAILED_PRECONDITION","message":"Invalid project."}})),
                                )
                                    .into_response(),
                                "model" => {
                                    (StatusCode::NOT_FOUND, axum::Json(json!({"error":{"status":"NOT_FOUND","message":"Unknown model."}})))
                                        .into_response()
                                }
                                _ => (
                                    StatusCode::FORBIDDEN,
                                    axum::Json(json!({"error":{"status":"PERMISSION_DENIED","message":"Permission on project denied.",
                            "details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"USER_PROJECT_DENIED"}]}})),
                                )
                                    .into_response(),
                            }
                        }
                    }),
                ),
        )
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        proxy.state.write().await.pool.accounts.get_mut("google-a.json").unwrap().set_google_project(Some("old-project".into()));
        let server = serve(proxy.app()).await;
        let mut body = json!({"model":"gemini-neon","project":"old-project"});
        if case == "cache" {
            body["cachedContent"] = json!("projects/old-project/cachedContents/cache");
        }
        let reply =
            Http::new(&server).request("POST", GOOGLE_GENERATE_CONTENT).bearer_auth("inference-fixture").json(&body).send().await.unwrap();
        assert_eq!(reply.status(), expected, "{case}");
        if expected == 200 {
            assert_eq!(reply.text().await.unwrap(), "ready");
        }
        assert_eq!(projects.load(Ordering::Relaxed), usize::from(redeploy), "{case}");
        assert_eq!(accounts.lock().unwrap().as_slice(), expected_accounts, "{case}");
    }
}

#[tokio::test]
async fn batch_b_quota_probe_callers_share_in_flight_result() {
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mock = serve(Router::new().route(
        "/api/oauth/usage",
        get({
            let (hits, entered, release) = (hits.clone(), entered.clone(), release.clone());
            move || async move {
                hits.fetch_add(1, Ordering::Relaxed);
                entered.notify_one();
                release.notified().await;
                axum::Json(json!({"five_hour":{"utilization":0.25,"resets_at": Utc::now()+TimeDelta::hours(5)}}))
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let periodic = management::refresh_selected(&proxy, Some("a.json"), Some("claude"));
    tokio::pin!(periodic);
    assert!(futures_util::poll!(&mut periodic).is_pending());
    tokio::time::timeout(Duration::from_secs(2), entered.notified()).await.unwrap();
    let direct = management::refresh_selected(&proxy, Some("a.json"), None);
    tokio::pin!(direct);
    assert!(futures_util::poll!(&mut direct).is_pending());
    let account = proxy.state.read().await.pool.accounts["a.json"].clone();
    let demand = proxy.refresh_usage(&account);
    tokio::pin!(demand);
    assert!(futures_util::poll!(&mut demand).is_pending());
    release.notify_one();
    let (periodic, direct, demand) =
        tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(periodic, direct, demand) }).await.unwrap();
    assert!(periodic.unwrap().is_empty() && direct.unwrap().is_empty());
    assert_eq!(demand.unwrap(), QuotaRefreshOutcome::Updated);
    assert_eq!(hits.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn batch_b_recent_errors_are_bounded_and_do_not_include_upstream_text() {
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(|axum::Json(raw): axum::Json<Value>| async move {
            if raw["quota"] == true {
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "60")],
                    axum::Json(json!({"error":{"code":429,"message":"secret-upstream-body"}})),
                )
                    .into_response()
            } else {
                (StatusCode::NOT_FOUND, "secret-upstream-body").into_response()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
    proxy.state.write().await.pool.accounts.get_mut("google-a.json").unwrap().replace_access("fixture-token".into());
    let server = serve(proxy.app()).await;
    let http = Http::new(&server);
    for quota in std::iter::repeat_n(false, 51).chain([true]) {
        let reply = http
            .request("POST", GOOGLE_GENERATE_CONTENT)
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gemini-neon","quota":quota}))
            .send()
            .await
            .unwrap();
        assert_eq!(reply.status(), if quota { 429 } else { 404 });
        reply.bytes().await.unwrap();
    }
    let recent = http.management("GET", "/v8/management/errors/recent", None).await.text().await.unwrap();
    assert!(!recent.contains("secret-upstream-body"));
    let data: Value = serde_json::from_str(&recent).unwrap();
    let errors = data["errors"].as_array().unwrap();
    assert_eq!(errors.len(), 50);
    let quota = &errors[0];
    assert_eq!(quota["status"], 429);
    assert_eq!(quota["reason"], "quota_exhausted");
    assert_eq!(quota["scope"], "gemini");
    assert_eq!(quota["parsed_delay_secs"], 60);
    assert_eq!(quota["account_id"], "google-a.json");
    assert!(!quota["chosen_until"].is_null());
    assert_eq!(errors.iter().filter(|e| e["status"] == 404).count(), 49);
}

#[tokio::test]
async fn batch_b_hub_starter_commands_publish_account_scope_status() {
    use contracts::providers::{
        OperationStatus, ProviderCapability, ProviderCommand, ProviderOperation, QuotaCommand, RollingWindowStarterConfig,
    };
    let mock = serve(Router::new()
        .route(GOOGLE_GENERATE_CONTENT, post(|axum::Json(body): axum::Json<Value>| async move {
            assert_eq!(body["model"], "gemini-flash");
            axum::Json(json!({"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}}))
        }))
        .route(GOOGLE_RETRIEVE_QUOTA_SUMMARY, post(|| async {
            axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0.9,"resetTime":Utc::now()+TimeDelta::hours(5)}]}))
        }))).await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.get_mut("google-a.json").unwrap().set_google_project(Some("fixture-project".into()));
    let router_id = proxy.state.read().await.pool.router_instance_id.clone();
    let op = |command: QuotaCommand| {
        let command = ProviderCommand::Quota(command);
        ProviderOperation {
            id: Uuid::new_v4(),
            provider_id: "antigravity".into(),
            actor: "fixture".into(),
            idempotency_key: Uuid::new_v4().to_string(),
            command_kind: command.kind_name().into(),
            command,
            target_account_id: None,
            target_host: None,
            target_user: None,
            target_router_id: Some(router_id.clone()),
            expected_revision: None,
            status: OperationStatus::Dispatched,
            receipt: None,
            error: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    };
    let config = RollingWindowStarterConfig {
        enabled: true,
        scopes: vec!["gemini".into()],
        scope_models: BTreeMap::from([("gemini".into(), "gemini-flash".into())]),
        ..Default::default()
    };
    let mut go_op = op(QuotaCommand::ConfigureRollingStarter { config: config.clone() });
    go_op.provider_id = "opencode-go".into();
    assert_eq!(hub_sync::execute(proxy.clone(), &go_op).await.unwrap_err().0, StatusCode::BAD_REQUEST);
    hub_sync::execute(proxy.clone(), &op(QuotaCommand::ConfigureRollingStarter { config: config.clone() })).await.unwrap();
    let trigger = QuotaCommand::TriggerRollingStart { account_id: "google-a.json".into(), model_id: None, scope: Some("gemini".into()) };
    let receipt = hub_sync::execute(proxy.clone(), &op(trigger)).await.unwrap();
    assert_eq!(receipt["model"], "gemini-flash");
    let batches = hub_sync::observations(&proxy, "host", "user").await;
    let go = batches.iter().find(|b| b.provider_id == "opencode-go").unwrap();
    assert!(!go.capabilities.contains(&ProviderCapability::ConfigureRollingStarter));
    assert!(!go.routing_status.as_ref().unwrap().rolling_starter_verified());
    let batch = batches.into_iter().find(|b| b.provider_id == "antigravity").unwrap();
    assert!(batch.capabilities.contains(&ProviderCapability::ConfigureRollingStarter));
    assert!(batch.capabilities.contains(&ProviderCapability::TriggerRollingStart));
    assert_eq!(batch.routing_status.unwrap().rolling_starter, config);
    let scopes = &batch.accounts.iter().find(|a| a.source_account_id == "google-a.json").unwrap().rolling_starter.as_ref().unwrap().scopes;
    assert!(scopes["gemini"].enabled && scopes["gemini"].last_started_at.is_some());
    assert!(!scopes["3p"].enabled && scopes["3p"].last_started_at.is_none());
    let server = serve(proxy.app()).await;
    let usage: Value = Http::new(&server).management("GET", "/v8/management/usage/windows", None).await.json().await.unwrap();
    let row = usage["credentials"].as_array().unwrap().iter().find(|r| r["id"] == "google-a.json").unwrap();
    assert_eq!(row["rolling_starter"]["scopes"], json!(scopes));
}

#[tokio::test]
async fn sol_s1_s2_automatic_touch_resolves_models_and_backs_off_on_empty_success() {
    use contracts::providers::{RollingTouchMode, RollingWindowStarterConfig};
    for (peer_enabled, empty, expected_model) in
        [(false, false, "gemini-3.1-flash-lite"), (true, false, "gemini-peer-flash-lite"), (false, true, "gemini-3.1-flash-lite")]
    {
        let hits = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mock = serve(
            Router::new()
                .route(
                    GOOGLE_GENERATE_CONTENT,
                    post({
                        let hits = hits.clone();
                        move |axum::Json(body): axum::Json<Value>| async move {
                            hits.lock().unwrap().push(body["model"].clone());
                            if empty {
                                "".into_response()
                            } else {
                                axum::Json(json!({"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}})).into_response()
                            }
                        }
                    }),
                )
                .route(
                    GOOGLE_RETRIEVE_QUOTA_SUMMARY,
                    post(|| async { axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]})) }),
                ),
        )
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        {
            let pool = &mut proxy.state.write().await.pool;
            pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::Synthetic, ..Default::default() };
            let peer = pool.accounts.get_mut("google-b.json").unwrap();
            peer.disabled = !peer_enabled;
            peer.models = ["gemini-peer-pro", "gemini-peer-flash-lite", "gemini-4-argon-low"].map(String::from).to_vec();
            let target = pool.accounts.get_mut("google-a.json").unwrap();
            target.set_google_project(Some("fixture-project".into()));
            assert!(target.models.is_empty());
            target.windows = integrations::providers::antigravity::parse_antigravity_summary(
                &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
                Utc::now(),
            );
        }
        let sweep = async || json!(management::sweep_rolling_windows(&proxy, false, None).await);
        let result = sweep().await;
        assert_eq!(result["attempted"], 1);
        assert_eq!(result["succeeded"], usize::from(!empty));
        assert_eq!(sweep().await["attempted"], 0);
        assert_eq!(&*hits.lock().unwrap(), &[json!(expected_model)]);
        let state = proxy.state.read().await;
        let pool = &state.pool;
        let status = pool.rolling_touches.account_status(&pool.accounts["google-a.json"], &pool.rolling_starter, Utc::now()).unwrap();
        assert_eq!(status.scopes["gemini"].backoff_until.is_some(), empty);
        assert_eq!(status.scopes["gemini"].last_started_at.is_some(), !empty);
    }
}

#[tokio::test]
async fn sol_s3_worker_json_array_refreshes_only_before_output() {
    for after_output in [false, true] {
        let tokens = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mock = serve(
            Router::new()
                .route(
                    "/test/google-token",
                    post({
                        let tokens = tokens.clone();
                        move || async move {
                            tokens.lock().unwrap().push("refresh".to_owned());
                            axum::Json(json!({"access_token":"ya29.fresh","expires_in":3600}))
                        }
                    }),
                )
                .route(
                    GOOGLE_GENERATE_CONTENT,
                    post({
                        let tokens = tokens.clone();
                        move |headers: HeaderMap| async move {
                            let token = router::bearer(&headers).unwrap();
                            tokens.lock().unwrap().push(token.to_owned());
                            let output = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"answer"}]}}]}});
                            let error = json!({"error":{"code":401,"status":"UNAUTHENTICATED","message":"expired credentials"}});
                            axum::Json(if token == "ya29.fresh" {
                                json!([output])
                            } else if after_output {
                                json!([output, error])
                            } else {
                                json!([error, output])
                            })
                        }
                    }),
                ),
        )
        .await;
        let dir = Scratch::new();
        let config = fixture_config(&dir, &mock);
        let worker = GoogleWorkerOptions {
            google_worker_unix_socket: Some(dir.join("worker-google.sock")),
            google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
            ..Default::default()
        }
        .validate(&config, None)
        .unwrap()
        .unwrap()
        .with_test_upstream(mock.0.clone());
        let mut proxy = Proxy::new(config).unwrap();
        proxy.management_mock = Some(mock.0.clone());
        let proxy = Arc::new(proxy);
        proxy.state.write().await.pool.insert(
            pool::parse_credentials(
                "worker.json",
                &json!({
                    "type":"google","access_token":"ya29.old","refresh_token":"fixture-refresh","client_id":"fixture",
                    "client_secret":"fixture-secret","project_id":"fixture-project","email":"worker@example.test",
                }),
                false,
            )
            .unwrap(),
        );
        let server = serve(worker.app(proxy)).await;
        let reply = Http::new(&server)
            .request("POST", GOOGLE_GENERATE_CONTENT)
            .bearer_auth("worker-placeholder")
            .json(&json!({
                "model":"gemini-4-neon-high","project":"fixture-project","request":{"contents":[{"role":"user","parts":[{"text":"ping"}]}]}
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(reply.status(), 200);
        let output: Value = reply.json().await.unwrap();
        assert_eq!(output[0].pointer("/response/candidates/0/content/parts/0/text"), Some(&json!("answer")));
        let expected: &[_] = if after_output { &["ya29.old"] } else { &["ya29.old", "refresh", "ya29.fresh"] };
        assert_eq!(&*tokens.lock().unwrap(), expected);
    }
}

#[test]
fn sol_s4_bare_google_rate_limit_caps_an_unrelated_reset_header() {
    let now = Utc::now();
    let headers = HeaderMap::from_iter([(axum::http::HeaderName::from_static("x-ratelimit-reset"), "10800s".parse().unwrap())]);
    let burst = json!({"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"RATE_LIMIT_EXCEEDED"}]});
    for body in [burst.clone(), json!([burst])] {
        assert_eq!(
            router::cooldown_at(Lane::Google, &headers, body.to_string().as_bytes(), 120, now),
            pool::Cooldown::burst(now + TimeDelta::seconds(15), now),
        );
    }
}

#[test]
fn sol_s5_spend_credits_and_custom_windows_do_not_clear_inference_cooldowns() {
    use contracts::providers::{QuotaUnit, QuotaWindowKind};
    let now = Utc::now();
    let reset = now + TimeDelta::hours(2);
    for (provider, kind, unit) in [
        ("claude", QuotaWindowKind::Spend, QuotaUnit::Currency),
        ("codex", QuotaWindowKind::Session, QuotaUnit::Credits),
        ("claude", QuotaWindowKind::Custom, QuotaUnit::Percent),
    ] {
        let mut account = pool::parse_credentials("a.json", &json!({"type":provider,"access_token":"a"}), false).unwrap().remove(0);
        let cooldown = pool::Cooldown::new(reset, true, now);
        account.cooldown = Some(cooldown);
        let mut window = capacity_window("non_quota", 80.0, Some(reset), now);
        window.kind = kind;
        window.unit = unit;
        account.windows.push(window);
        assert!(!reconcile_probe_cooldowns(&mut account, now, now));
        assert_eq!(account.cooldown, Some(cooldown));
    }
}

#[tokio::test]
async fn sol_s6_clearing_preference_survives_reload_from_startup_and_runtime() {
    let mock = serve(Router::new()).await;
    for runtime in [false, true] {
        let dir = Scratch::new();
        let fixture = fixture(&dir, &mock);
        let mut config = fixture_config(&dir, &mock);
        let startup = dir.join("routing.json");
        config::write_private(&startup, br#"{"version":1,"routing_policy":{"preferred_account_id":"a.json"}}"#, true).unwrap();
        config.routing_config_file = Some(startup);
        let mut pool = Pool::load(&config).unwrap();
        if runtime {
            let policy = contracts::providers::RoutingPolicy { preferred_account_id: Some("b.json".into()), ..pool.policy.clone() };
            pool.set_policy(Some(policy)).unwrap();
        }
        assert_eq!(pool.preferred(Lane::Claude), Some(if runtime { "b.json" } else { "a.json" }));
        {
            fixture.state.write().await.pool = pool;
        }
        let server = serve(fixture.app()).await;
        let reply = Http::new(&server)
            .management("PUT", "/v8/management/routing/preferred-auth", Some(json!({"provider":"claude","auth_index":""})))
            .await;
        assert_eq!(reply.status(), 200);
        assert!(Pool::load(&config).unwrap().policy.preferred_account_id.is_none());
    }
}

#[tokio::test]
async fn sol_s8_direct_hub_projection_separates_policy_and_lane_override() {
    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    {
        let pool = &mut proxy.state.write().await.pool;
        let policy = contracts::providers::RoutingPolicy { preferred_account_id: Some("a.json".into()), ..Default::default() };
        pool.set_policy(Some(policy)).unwrap();
        pool.set_overrides(BTreeMap::from([(Lane::Claude, "b.json".into())])).unwrap();
    }
    let batch = hub_sync::observations(&proxy, "host", "user").await.into_iter().find(|b| b.provider_id == "claude").unwrap();
    let policy = batch.routing_status.unwrap().policy;
    assert_eq!(policy.preferred_account_id.as_deref(), Some("claude:host:user:a.json"));
    assert_eq!(policy.applied_preferred_by_lane["claude"], "claude:host:user:b.json");
}

#[tokio::test]
async fn sol_s10_failover_reaches_the_thirty_third_account() {
    let seen = Arc::new(std::sync::Mutex::new(BTreeSet::new()));
    let mock = serve(Router::new().route(
        "/v1/messages",
        post({
            let seen = seen.clone();
            move |headers: HeaderMap| async move {
                let mut seen = seen.lock().unwrap();
                assert!(seen.insert(router::bearer(&headers).unwrap().to_owned()));
                if seen.len() == 33 { "reached".into_response() } else { StatusCode::INTERNAL_SERVER_ERROR.into_response() }
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = Arc::new(Proxy::new(fixture_config(&dir, &mock)).unwrap());
    {
        let pool = &mut proxy.state.write().await.pool;
        for id in 0..33 {
            pool.insert(
                pool::parse_credentials(
                    &format!("account-{id}.json"),
                    &json!({"type":"claude","access_token":format!("token-{id}")}),
                    false,
                )
                .unwrap(),
            );
        }
    }
    let server = serve(proxy.app()).await;
    let reply = Http::new(&server)
        .request("POST", "/v1/messages")
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"claude-fixture"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), 200);
    assert_eq!(reply.text().await.unwrap(), "reached");
    assert_eq!(seen.lock().unwrap().len(), 33);
}

#[tokio::test]
async fn sol_s11_s12_window_start_requires_output_and_preserves_embedded_google_429_hint() {
    use contracts::providers::{RollingTouchMode, RollingWindowStarterConfig};
    for (label, content_type, body) in [
        ("whitespace", "application/json", "   \n"),
        ("empty-object", "application/json", "{}"),
        ("sse-keepalive", "text/event-stream", ": keepalive\n\n"),
        ("prompt-only", "application/json", r#"{"response":{"usageMetadata":{"promptTokenCount":12,"totalTokenCount":12}}}"#),
    ] {
        let mock = serve(Router::new().route(
            GOOGLE_GENERATE_CONTENT,
            post(move || async move {
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, content_type)
                    .body(axum::body::Body::from(body))
                    .unwrap()
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        {
            let pool = &mut proxy.state.write().await.pool;
            pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::Synthetic, ..Default::default() };
            pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
            let account = pool.accounts.get_mut("google-a.json").unwrap();
            account.set_google_project(Some("fixture-project".into()));
            account.windows = integrations::providers::antigravity::parse_antigravity_summary(
                &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
                Utc::now(),
            );
        }
        let server = serve(proxy.clone().app()).await;
        let reply: Value =
            Http::new(&server).management("POST", "/v8/management/usage/start-window/sweep", None).await.json().await.unwrap();
        assert_eq!((reply["attempted"].as_u64(), reply["succeeded"].as_u64()), (Some(1), Some(0)), "{label}: {reply}");
        let state = proxy.state.read().await;
        let pool = &state.pool;
        let status = pool.rolling_touches.account_status(&pool.accounts["google-a.json"], &pool.rolling_starter, Utc::now()).unwrap();
        assert!(status.scopes["gemini"].last_started_at.is_none(), "{label} must not mark touch succeeded");
        assert!(status.scopes["gemini"].backoff_until.is_some(), "{label} must back off failed touch");
    }

    let quota_body = json!({
        "error": {
            "code": 429,
            "status": "RESOURCE_EXHAUSTED",
            "message": "rate limited",
            "details": [
                {"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "RATE_LIMIT_EXCEEDED"},
                {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "15s"}
            ]
        }
    });
    for (label, content_type, body) in
        [("json", "application/json", quota_body.to_string()), ("sse", "text/event-stream", format!("data: {quota_body}\n\n"))]
    {
        let mock = serve(Router::new().route(
            GOOGLE_GENERATE_CONTENT,
            post(move || {
                let body = body.clone();
                async move {
                    axum::response::Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, content_type)
                        .body(axum::body::Body::from(body))
                        .unwrap()
                }
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        {
            let pool = &mut proxy.state.write().await.pool;
            pool.policy.failover_cooldown_secs = 120;
            pool.accounts.get_mut("google-a.json").unwrap().set_google_project(Some("fixture-project".into()));
        }
        let server = serve(proxy.clone().app()).await;
        let reply = Http::new(&server)
            .management(
                "POST",
                "/v8/management/usage/start-window",
                Some(json!({"auth_index":"google-a.json","scope":"gemini","model":"gemini-flash"})),
            )
            .await;
        assert_eq!(reply.status(), StatusCode::BAD_GATEWAY, "{label}");
        let remaining =
            (proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].until - Utc::now()).num_seconds();
        assert!((5..=20).contains(&remaining), "{label} expected ~15s burst cooldown, got {remaining}s");
    }

    // S11: Codex SSE event type without payload must not count as completion; with payload it must.
    for (body, expected) in [
        ("data: {\"type\":\"response.completed\"}\n\n", false),
        ("data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n", true),
    ] {
        let mock = serve(Router::new().route(
            "/backend-api/codex/responses",
            post(move || async move {
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(axum::body::Body::from(body))
                    .unwrap()
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = fixture(&dir, &mock);
        {
            let pool = &mut proxy.state.write().await.pool;
            pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::LiveOnly, ..Default::default() };
            pool.insert(
                pool::parse_credentials("codex.json", &json!({"type":"codex","access_token":"tok","account_id":"acct-1"}), false).unwrap(),
            );
            pool.accounts.get_mut("codex.json").unwrap().windows = integrations::providers::opencode::parse_chatgpt_wham_usage(
                &json!({"rate_limit":{"primary_window":{"used_percent":0,"limit_window_seconds":18000}}}),
                Utc::now(),
            )
            .1;
        }
        let server = serve(proxy.clone().app()).await;
        let http = Http::new(&server);
        let reply = http
            .management("POST", "/v8/management/usage/start-window", Some(json!({"auth_index":"codex.json","model":"gpt-5.1-codex-mini"})))
            .await;
        assert_eq!(reply.status(), StatusCode::BAD_REQUEST);
        let reply = http
            .request("POST", CODEX_RESPONSES)
            .bearer_auth("inference-fixture")
            .json(&json!({"model":"gpt-5.1-codex-mini","stream":true}))
            .send()
            .await
            .unwrap();
        assert_eq!(reply.status(), StatusCode::OK);
        assert_eq!(reply.text().await.unwrap(), body);
        let pool = &proxy.state.read().await.pool;
        let status = pool.rolling_touches.account_status(&pool.accounts["codex.json"], &pool.rolling_starter, Utc::now()).unwrap();
        assert_eq!(status.last_started_at.is_some(), expected, "{body}");
        assert_eq!(status.scopes["default"].backoff_until.is_some(), !expected, "{body}");
    }

    // S12: Google SSE numeric gRPC code 8 without `status` still classifies as QuotaExhausted with 15s hint.
    let rpc8_sse = format!(
        "data: {}\n\n",
        json!({"error":{"code":8,"details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"15s"}]}})
    );
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(move || {
            let rpc8_sse = rpc8_sse.clone();
            async move {
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(axum::body::Body::from(rpc8_sse))
                    .unwrap()
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.policy.failover_cooldown_secs = 120;
        pool.accounts.get_mut("google-a.json").unwrap().set_google_project(Some("fixture-project".into()));
    }
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .management(
            "POST",
            "/v8/management/usage/start-window",
            Some(json!({"auth_index":"google-a.json","scope":"gemini","model":"gemini-flash"})),
        )
        .await;
    assert_eq!(reply.status(), StatusCode::BAD_GATEWAY);
    let remaining = (proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].until - Utc::now()).num_seconds();
    assert!((5..=20).contains(&remaining), "expected ~15s hint from code 8 SSE, got {remaining}s");
}

#[tokio::test]
async fn sol_s13_s14_s15_s16_reset_projection_live_evidence_burst_preserve_and_catalog_scope() {
    use contracts::providers::{
        OperationStatus, ProviderCommand, ProviderOperation, RollingTouchMode, RollingWindowStarterConfig, RoutingCommand,
    };
    // S13: hub_sync ResetRoutePolicy projects startup preferred_account_id to Hub ID while local DELETE stays wire ID.
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let startup = dir.join("routing.json");
    fs::write(&startup, json!({"version":1,"routing_policy":{"preferred_account_id":"a.json"}}).to_string()).unwrap();
    let mut config = fixture_config(&dir, &mock);
    config.routing_config_file = Some(startup);
    fs::create_dir_all(&config.auth_dir).unwrap();
    fs::write(config.auth_dir.join("a.json"), json!({"type":"claude","access_token":"tok-a"}).to_string()).unwrap();
    let proxy = Arc::new(Proxy::new(config).unwrap());
    let router_id = proxy.state.read().await.pool.router_instance_id.clone();
    let op = ProviderOperation {
        id: Uuid::new_v4(),
        provider_id: "claude".into(),
        actor: "fixture".into(),
        idempotency_key: Uuid::new_v4().to_string(),
        command_kind: "routing.reset_route_policy".into(),
        command: ProviderCommand::Routing(RoutingCommand::ResetRoutePolicy),
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: Some(router_id),
        expected_revision: None,
        status: OperationStatus::Dispatched,
        receipt: None,
        error: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let receipt = hub_sync::execute(proxy.clone(), &op).await.unwrap();
    let expected_hub_id = format!("claude:{}:{}:a.json", proxy.source_host, proxy.source_user);
    assert_eq!(receipt["policy"]["preferred_account_id"], expected_hub_id);
    let server = serve(proxy.clone().app()).await;
    let local: Value = Http::new(&server).management("DELETE", "/v8/management/routing/policy", None).await.json().await.unwrap();
    assert_eq!(local["preferred_account_id"], "a.json");

    // S14: live touch (direct & Google worker) receiving 200 {} or keepalive SSE forwards 200 without succeeding touch.
    for (worker_mode, content_type, body) in [
        (false, "application/json", "{}"),
        (false, "text/event-stream", ": keepalive\n\n"),
        (true, "application/json", "{\"response\":{}}"),
    ] {
        let mock = serve(Router::new().route(
            GOOGLE_GENERATE_CONTENT,
            post(move || async move {
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, content_type)
                    .body(axum::body::Body::from(body))
                    .unwrap()
            }),
        ))
        .await;
        let dir = Scratch::new();
        let config = fixture_config(&dir, &mock);
        let worker = worker_mode.then(|| {
            GoogleWorkerOptions {
                google_worker_unix_socket: Some(dir.join("worker-google.sock")),
                google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
                ..Default::default()
            }
            .validate(&config, None)
            .unwrap()
            .unwrap()
            .with_test_upstream(mock.0.clone())
        });
        let proxy = Arc::new(Proxy::new(config).unwrap());
        {
            let pool = &mut proxy.state.write().await.pool;
            pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::LiveOnly, ..Default::default() };
            pool.insert(
                pool::parse_credentials(
                    "google-a.json",
                    &json!({"type":"google","access_token":"ya29.tok","project_id":"fixture-project","email":"a@example.test"}),
                    false,
                )
                .unwrap(),
            );
            pool.accounts.get_mut("google-a.json").unwrap().windows = integrations::providers::antigravity::parse_antigravity_summary(
                &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
                Utc::now(),
            );
        }
        let server = match worker {
            Some(worker) => serve(worker.app(proxy.clone())).await,
            None => serve(proxy.clone().app()).await,
        };
        let reply = Http::new(&server)
            .request("POST", GOOGLE_GENERATE_CONTENT)
            .bearer_auth(if worker_mode { "worker-placeholder" } else { "inference-fixture" })
            .json(&json!({"model":"gemini-4-neon-high","project":"fixture-project","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}}))
            .send()
            .await
            .unwrap();
        let status_code = reply.status();
        let text = reply.text().await.unwrap();
        assert_eq!(status_code, StatusCode::OK, "worker={worker_mode} type={content_type} body={body:?} reply={text}");
        assert_eq!(text, body);
        let state = proxy.state.read().await;
        let status = state
            .pool
            .rolling_touches
            .account_status(&state.pool.accounts["google-a.json"], &state.pool.rolling_starter, Utc::now())
            .unwrap();
        assert!(status.scopes["gemini"].last_started_at.is_none(), "worker={worker_mode} body={body}");
        assert!(status.scopes["gemini"].backoff_until.is_some(), "worker={worker_mode} body={body}");
    }

    // S15: Google burst 429 cooldown survives a healthy quota probe, while quota-window 429 is reconciled.
    let burst_body = json!({
        "error": {
            "code": 429,
            "status": "RESOURCE_EXHAUSTED",
            "details": [
                {"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "RATE_LIMIT_EXCEEDED"},
                {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "20s"}
            ]
        }
    });
    let mock = serve(
        Router::new()
            .route(
                GOOGLE_GENERATE_CONTENT,
                post(move || {
                    let burst_body = burst_body.clone();
                    async move { (StatusCode::TOO_MANY_REQUESTS, axum::Json(burst_body)) }
                }),
            )
            .route(
                GOOGLE_RETRIEVE_QUOTA_SUMMARY,
                post(|| async {
                    axum::Json(json!({"buckets":[
                        {"bucketId":"gemini-5h","window":"5h","remainingFraction":0.95,"resetTime":Utc::now()+TimeDelta::hours(5)}
                    ]}))
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-flash"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].burst_until.is_some());
    let account = proxy.state.read().await.pool.accounts["google-a.json"].clone();
    proxy.refresh_usage(&account).await.unwrap();
    assert!(
        proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns.contains_key("gemini"),
        "healthy quota summary must preserve active burst cooldown"
    );

    // S16: non-empty target catalog without 3p models skips 3p sweep instead of borrowing peer/built-in Claude model.
    let hits = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post({
            let hits = hits.clone();
            move |axum::Json(body): axum::Json<Value>| async move {
                hits.lock().unwrap().push(body["model"].clone());
                axum::Json(json!({"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}}))
            }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.rolling_starter = RollingWindowStarterConfig {
            enabled: true,
            mode: RollingTouchMode::Synthetic,
            scopes: vec!["3p".into()],
            ..Default::default()
        };
        pool.accounts.get_mut("google-b.json").unwrap().models = vec!["claude-sonnet-4-6".into()];
        let target = pool.accounts.get_mut("google-a.json").unwrap();
        target.set_google_project(Some("fixture-project".into()));
        target.models = vec!["gemini-flash".into()];
        target.windows = integrations::providers::antigravity::parse_antigravity_summary(
            &json!({"buckets":[{"bucketId":"claude-5h","window":"5h","remainingFraction":1.0}]}),
            Utc::now(),
        );
    }
    let swept = json!(management::sweep_rolling_windows(&proxy, false, None).await);
    assert_eq!(swept["attempted"], 0, "must skip unsupported 3p scope: {swept}");
    assert!(hits.lock().unwrap().is_empty());
}

#[tokio::test]
async fn sol_s17_s18_s19_s21_large_worker_evidence_merged_burst_post_touch_probe_and_project_reset() {
    use contracts::providers::{RollingTouchMode, RollingWindowStarterConfig};
    use std::sync::atomic::{AtomicUsize, Ordering};

    // S17: 1.1 MiB Google worker JSON response exceeds Wire's 1 MiB frame limit but still evidences live touch.
    let large_text = "x".repeat(1_150_000);
    let large_payload = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":large_text}]}}]}});
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(move || {
            let large_payload = large_payload.clone();
            async move { axum::Json(large_payload) }
        }),
    ))
    .await;
    let dir = Scratch::new();
    let config = fixture_config(&dir, &mock);
    let worker = GoogleWorkerOptions {
        google_worker_unix_socket: Some(dir.join("worker-google.sock")),
        google_worker_allowed_models: vec!["gemini-4-neon-high".into()],
        ..Default::default()
    }
    .validate(&config, None)
    .unwrap()
    .unwrap()
    .with_test_upstream(mock.0.clone());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::LiveOnly, ..Default::default() };
        pool.insert(
            pool::parse_credentials(
                "google-a.json",
                &json!({"type":"google","access_token":"ya29.tok","project_id":"fixture-project","email":"a@example.test"}),
                false,
            )
            .unwrap(),
        );
        pool.accounts.get_mut("google-a.json").unwrap().windows = integrations::providers::antigravity::parse_antigravity_summary(
            &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
            Utc::now(),
        );
    }
    let server = serve(worker.app(proxy.clone())).await;
    let reply = Http::new(&server)
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .bearer_auth("worker-placeholder")
        .json(&json!({"model":"gemini-4-neon-high","project":"fixture-project","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    assert!(reply.bytes().await.unwrap().len() > 1_100_000);
    let state = proxy.state.read().await;
    let status =
        state.pool.rolling_touches.account_status(&state.pool.accounts["google-a.json"], &state.pool.rolling_starter, Utc::now()).unwrap();
    assert!(status.scopes["gemini"].last_started_at.is_some(), "large valid worker payload must succeed live touch");
    assert!(status.scopes["gemini"].backoff_until.is_none());
    drop(state);

    // S18/S22: merging quota and burst cooldowns is associative/commutative and keeps burst across quota reconciliation.
    let now = Utc::now();
    let quota_cd = pool::Cooldown::new(now + TimeDelta::hours(5), true, now);
    let burst_cd = pool::Cooldown::burst(now + TimeDelta::seconds(20), now);
    for merged in [quota_cd.merge(burst_cd), burst_cd.merge(quota_cd)] {
        assert_eq!(merged.until, now + TimeDelta::hours(5));
        assert_eq!(merged.burst_until, Some(now + TimeDelta::seconds(20)));
        let (remaining, changed) = merged.reconcile_quota(now + TimeDelta::seconds(1), now + TimeDelta::seconds(2));
        assert!(changed);
        let remaining = remaining.expect("active burst must survive quota reconciliation");
        assert_eq!(remaining.until, now + TimeDelta::seconds(20));
        assert_eq!(remaining.burst_until, Some(now + TimeDelta::seconds(20)));
    }
    let newer_short_quota = pool::Cooldown::new(now + TimeDelta::seconds(10), true, now + TimeDelta::seconds(2));
    let left_assoc = quota_cd.merge(newer_short_quota).merge(burst_cd);
    let right_assoc = quota_cd.merge(newer_short_quota.merge(burst_cd));
    assert_eq!(left_assoc, right_assoc);
    let (preserved, changed) = right_assoc.reconcile_quota(now + TimeDelta::seconds(1), now + TimeDelta::seconds(3));
    assert!(!changed, "newer quota timestamp must survive merge through longer burst");
    assert_eq!(preserved, Some(right_assoc));

    // S19/S26: post-touch refresh waits out a pre-touch in-flight probe (deterministic gate) for both synthetic and live paths.
    for live_mode in [false, true] {
        let visits = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mock = serve(
            Router::new()
                .route(
                    GOOGLE_GENERATE_CONTENT,
                    post(|| async { axum::Json(json!({"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}})) }),
                )
                .route(
                    GOOGLE_RETRIEVE_QUOTA_SUMMARY,
                    post({
                        let visits = visits.clone();
                        let entered = entered.clone();
                        let release = release.clone();
                        move || {
                            let visits = visits.clone();
                            let entered = entered.clone();
                            let release = release.clone();
                            async move {
                                let call = visits.fetch_add(1, Ordering::SeqCst);
                                if call == 0 {
                                    entered.notify_one();
                                    release.notified().await;
                                    axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}))
                                } else {
                                    axum::Json(json!({"buckets":[
                                        {"bucketId":"gemini-5h","window":"5h","remainingFraction":0.95,"resetTime":Utc::now()+TimeDelta::hours(5)}
                                    ]}))
                                }
                            }
                        }
                    }),
                ),
        )
        .await;
        let dir = Scratch::new();
        let proxy = google_routing_fixture(&dir, &mock).await;
        {
            let pool = &mut proxy.state.write().await.pool;
            pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::LiveOnly, ..Default::default() };
            pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
            let account = pool.accounts.get_mut("google-a.json").unwrap();
            account.set_google_project(Some("fixture-project".into()));
            account.windows = integrations::providers::antigravity::parse_antigravity_summary(
                &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
                Utc::now(),
            );
        }
        let account = proxy.state.read().await.pool.accounts["google-a.json"].clone();
        let first_probe = {
            let proxy = proxy.clone();
            let account = account.clone();
            tokio::spawn(async move { proxy.refresh_usage(&account).await })
        };
        entered.notified().await;
        let server = serve(proxy.clone().app()).await;
        if live_mode {
            let reply = Http::new(&server)
                .request("POST", GOOGLE_GENERATE_CONTENT)
                .bearer_auth("inference-fixture")
                .json(&json!({"model":"gemini-flash"}))
                .send()
                .await
                .unwrap();
            assert_eq!(reply.status(), StatusCode::OK);
            reply.bytes().await.unwrap();
            tokio::time::timeout(Duration::from_secs(2), proxy.stale_probe_waited.notified())
                .await
                .expect("live touch refresh must reject the in-flight pre-touch probe");
            assert_eq!(visits.load(Ordering::SeqCst), 1);
            release.notify_one();
            first_probe.await.unwrap().unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if visits.load(Ordering::SeqCst) == 2
                        && proxy.state.read().await.pool.accounts["google-a.json"].windows[0].resets_at.is_some()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("queued live touch refresh must issue a second post-touch probe");
        } else {
            let start_handle = tokio::spawn(async move {
                Http::new(&server)
                    .management(
                        "POST",
                        "/v8/management/usage/start-window",
                        Some(json!({"auth_index":"google-a.json","scope":"gemini","model":"gemini-flash"})),
                    )
                    .await
            });
            tokio::time::timeout(Duration::from_secs(2), proxy.stale_probe_waited.notified())
                .await
                .expect("synthetic touch refresh must reject the in-flight pre-touch probe");
            assert_eq!(visits.load(Ordering::SeqCst), 1);
            release.notify_one();
            let start_reply = start_handle.await.unwrap();
            assert_eq!(start_reply.status(), StatusCode::OK);
            first_probe.await.unwrap().unwrap();
            assert_eq!(visits.load(Ordering::SeqCst), 2, "touch refresh must issue a new post-touch probe");
            assert!(
                proxy.state.read().await.pool.accounts["google-a.json"].windows[0].resets_at.is_some(),
                "post-touch probe must observe the running window"
            );
        }
    }

    // S21/S25: project change detaches old guards, and live retry after project rejection releases A's guard instead of crediting it.
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = google_routing_fixture(&dir, &mock).await;
    let now = Utc::now();
    let mut state = proxy.state.write().await;
    let config = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::Synthetic, stagger_mins: 0, ..Default::default() };
    state.pool.rolling_starter = config.clone();
    {
        let account = state.pool.accounts.get_mut("google-a.json").unwrap();
        account.set_google_project(Some("project-a".into()));
        account.windows = integrations::providers::antigravity::parse_antigravity_summary(
            &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
            now,
        );
    }
    let account_a = state.pool.accounts["google-a.json"].clone();
    let old_guard = state
        .pool
        .rolling_touches
        .reserve(&account_a, "gemini", crate::rolling::TouchMethod::Synthetic, Some(TimeDelta::zero()), &config, now)
        .expect("project-a reserve");
    {
        let account = state.pool.accounts.get_mut("google-a.json").unwrap();
        account.set_google_project(Some("project-b".into()));
        account.windows = integrations::providers::antigravity::parse_antigravity_summary(
            &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
            now,
        );
    }
    state.pool.rolling_touches.forget("google-a.json");
    old_guard.succeed();
    let account_b = state.pool.accounts["google-a.json"].clone();
    let new_guard = state.pool.rolling_touches.reserve(
        &account_b,
        "gemini",
        crate::rolling::TouchMethod::Synthetic,
        Some(TimeDelta::zero()),
        &config,
        now,
    );
    assert!(new_guard.is_some(), "project-b must not be suppressed by project-a's completed touch guard");
    drop(new_guard);
    drop(state);

    // S25 end-to-end: live touch reserved on project-a hits project rejection, discovers project-b, retries and succeeds on B.
    let probes = Arc::new(AtomicUsize::new(0));
    let mock = serve(
        Router::new()
            .route(
                "/v1internal:loadCodeAssist",
                post(|| async { axum::Json(json!({"cloudaicompanionProject":"project-b"})) }),
            )
            .route(
                GOOGLE_GENERATE_CONTENT,
                post(|axum::Json(body): axum::Json<Value>| async move {
                    if body["project"] == "project-a" {
                        (
                            StatusCode::FORBIDDEN,
                            axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"USER_PROJECT_DENIED"}]}})),
                        )
                            .into_response()
                    } else {
                        assert_eq!(body["project"], "project-b");
                        axum::Json(json!({"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}})).into_response()
                    }
                }),
            )
            .route(
                GOOGLE_RETRIEVE_QUOTA_SUMMARY,
                post({
                    let probes = probes.clone();
                    move || {
                        let probes = probes.clone();
                        async move {
                            probes.fetch_add(1, Ordering::SeqCst);
                            axum::Json(json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}))
                        }
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::LiveOnly, ..Default::default() };
        pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
        let account = pool.accounts.get_mut("google-a.json").unwrap();
        account.set_google_project(Some("project-a".into()));
        account.windows = integrations::providers::antigravity::parse_antigravity_summary(
            &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
            Utc::now(),
        );
    }
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-flash","project":"project-a"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let state = proxy.state.read().await;
    assert_eq!(state.pool.accounts["google-a.json"].project.as_deref(), Some("project-b"));
    let status =
        state.pool.rolling_touches.account_status(&state.pool.accounts["google-a.json"], &state.pool.rolling_starter, Utc::now()).unwrap();
    assert!(status.scopes["gemini"].last_started_at.is_none(), "project-a's detached guard must not credit project-b");
    assert!(state.usage_refreshes.is_empty(), "detached project-a guard must not schedule a stale touch refresh");
}

#[tokio::test]
async fn astra_a13_a14_a17_a18_a20_worker_isolation_ambiguous_mutation_scoped_reconcile_and_403_start() {
    use contracts::providers::{QuotaUnit, QuotaWindowKind, RollingTouchMode, RollingWindowStarterConfig};
    use std::sync::atomic::{AtomicUsize, Ordering};

    // A13: scoped Codex worker live touch succeeds without scheduling a WHAM probe to the shared origin.
    let shared_calls = Arc::new(AtomicUsize::new(0));
    let shared = serve(Router::new().fallback({
        let shared_calls = shared_calls.clone();
        move || {
            let shared_calls = shared_calls.clone();
            async move {
                shared_calls.fetch_add(1, Ordering::SeqCst);
                StatusCode::OK
            }
        }
    }))
    .await;
    let worker_mock = serve(Router::new().route(
        CODEX_RESPONSES,
        post(|| async { axum::Json(json!({"id":"resp-live","status":"completed","output":[{"type":"message"}]})) }),
    ))
    .await;
    let dir = Scratch::new();
    let config = fixture_config(&dir, &shared);
    let worker = WorkerOptions {
        worker_unix_socket: Some(dir.join("worker.sock")),
        worker_allowed_models: vec!["gpt-test".into()],
        ..Default::default()
    }
    .validate(&config)
    .unwrap()
    .unwrap()
    .with_test_upstream(worker_mock.0.join(CODEX_RESPONSES).unwrap());
    let proxy = Arc::new(Proxy::new(config).unwrap());
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::LiveOnly, ..Default::default() };
        pool.insert(
            pool::parse_credentials(
                "codex-oauth.json",
                &json!({"type":"codex","auth_mode":"chatgpt","access_token":"tok-codex","account_id":"acct-1"}),
                false,
            )
            .unwrap(),
        );
        let mut window = capacity_window("session", 100.0, None, Utc::now());
        window.kind = QuotaWindowKind::Session;
        pool.accounts.get_mut("codex-oauth.json").unwrap().windows = vec![window];
    }
    let server = serve(worker.app(proxy.clone())).await;
    let reply = Http::new(&server)
        .request("POST", CODEX_RESPONSES)
        .bearer_auth("placeholder")
        .json(&json!({"model":"gpt-test","input":"hi"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let _ = reply.text().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let state = proxy.state.read().await;
    let status = state
        .pool
        .rolling_touches
        .account_status(&state.pool.accounts["codex-oauth.json"], &state.pool.rolling_starter, Utc::now())
        .unwrap();
    assert!(status.scopes["default"].last_started_at.is_some(), "codex worker live touch must record success");
    assert!(state.usage_refreshes.is_empty(), "codex worker live touch must not schedule a shared-origin probe");
    assert_eq!(shared_calls.load(Ordering::SeqCst), 0, "shared codex origin must never be contacted");
    drop(state);

    // A14: non-inference passthrough POST whose connection resets before response bytes must not retry or fail over.
    let mutation_hits = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept_hits = mutation_hits.clone();
    let reset_server = tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = socket.read(&mut buf).await;
            accept_hits.fetch_add(1, Ordering::SeqCst);
            // Drop socket abruptly without sending HTTP response bytes.
            drop(socket);
        }
    });
    let dir = Scratch::new();
    let mut cfg = fixture_config(&dir, &shared);
    cfg.antigravity = reqwest::Url::parse(&format!("http://{addr}")).unwrap();
    let proxy = Arc::new(Proxy::new(cfg).unwrap());
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.policy.switch_on_server_error = true;
        for name in ["google-a.json", "google-b.json"] {
            pool.insert(
                pool::parse_credentials(name, &json!({"type":"google","access_token":name,"email":"a@example.test"}), false).unwrap(),
            );
        }
    }
    let server = serve(proxy.app()).await;
    let reply = Http::new(&server)
        .request("POST", "/v1internal/mutation")
        .bearer_auth("inference-fixture")
        .json(&json!({"op":"charge"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(mutation_hits.load(Ordering::SeqCst), 1, "ambiguous passthrough mutation must never retry or fail over");
    reset_server.abort();

    // A17: healthy model-specific Claude window (seven_day_sonnet) must not clear an unscoped account cooldown.
    let now = Utc::now();
    let mut claude = pool::parse_credentials("claude.json", &json!({"type":"claude","access_token":"tok"}), false).unwrap().pop().unwrap();
    claude.cooldown = Some(pool::Cooldown::new(now + TimeDelta::hours(2), true, now - TimeDelta::seconds(5)));
    let mut sonnet_only = capacity_window("seven_day_sonnet", 90.0, Some(now + TimeDelta::days(5)), now);
    sonnet_only.kind = QuotaWindowKind::Weekly;
    sonnet_only.unit = QuotaUnit::Percent;
    sonnet_only.scope_model = Some("sonnet".into());
    claude.windows = vec![sonnet_only];
    assert!(
        !crate::reconcile_probe_cooldowns(&mut claude, now - TimeDelta::seconds(1), now),
        "model-specific healthy reading must not clear an unscoped cooldown"
    );
    assert!(claude.cooldown.is_some());
    let mut five_hour = capacity_window("five_hour", 90.0, Some(now + TimeDelta::hours(4)), now);
    five_hour.kind = QuotaWindowKind::Session;
    five_hour.unit = QuotaUnit::Percent;
    claude.windows.push(five_hour);
    assert!(
        crate::reconcile_probe_cooldowns(&mut claude, now - TimeDelta::seconds(1), now),
        "unscoped healthy inference window should clear the unscoped cooldown"
    );
    assert!(claude.cooldown.is_none());

    // A18: synthetic Google start-window refreshes OAuth on expired-token HTTP 403 and succeeds on replay.
    let refreshes = Arc::new(AtomicUsize::new(0));
    let start_hits = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let mock = serve(
        Router::new()
            .route(
                "/test/google-token",
                post({
                    let refreshes = refreshes.clone();
                    move || async move {
                        refreshes.fetch_add(1, Ordering::SeqCst);
                        axum::Json(json!({"access_token":"fresh-403","expires_in":3600}))
                    }
                }),
            )
            .route(
                GOOGLE_GENERATE_CONTENT,
                post({
                    let start_hits = start_hits.clone();
                    move |headers: HeaderMap| async move {
                        let token = router::bearer(&headers).unwrap().to_owned();
                        start_hits.lock().unwrap().push(token.clone());
                        if token == "fresh-403" {
                            axum::Json(json!({"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}})).into_response()
                        } else {
                            (
                                StatusCode::FORBIDDEN,
                                axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"Access token has expired"}})),
                            )
                                .into_response()
                        }
                    }
                }),
            )
            .route(
                GOOGLE_RETRIEVE_QUOTA_SUMMARY,
                post(|| async {
                    axum::Json(json!({"buckets":[
                        {"bucketId":"gemini-5h","window":"5h","remainingFraction":0.95,"resetTime":Utc::now()+TimeDelta::hours(5)}
                    ]}))
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let creds = json!({"type":"google","access_token":"stale-403","refresh_token":"fixture-refresh","client_id":"fixture",
        "client_secret":"fixture-secret","project_id":"fixture-project","email":"a@example.test"});
    fs::write(proxy.config.auth_dir.join("google-403.json"), creds.to_string()).unwrap();
    proxy.state.write().await.pool.insert(pool::parse_credentials("google-403.json", &creds, false).unwrap());
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .management(
            "POST",
            "/v8/management/usage/start-window",
            Some(json!({"auth_index":"google-403.json","scope":"gemini","model":"gemini-flash"})),
        )
        .await;
    assert_eq!(reply.status(), StatusCode::OK);
    assert_eq!(refreshes.load(Ordering::SeqCst), 1);
    assert_eq!(&*start_hits.lock().unwrap(), &["stale-403", "fresh-403"]);

    // A20: provisional quota cooldown downgrades both verified_reset and quota_verified consistently.
    let mut google = pool::parse_credentials("g.json", &json!({"type":"google","access_token":"tok"}), false).unwrap().pop().unwrap();
    let verified_cd = pool::Cooldown::new(now + TimeDelta::hours(1), true, now);
    let _reader = google.begin_google_quota_read("gemini-flash", Some(verified_cd), None, now);
    let shorter_burst = pool::Cooldown::burst(now + TimeDelta::seconds(15), now);
    let provisional = google.quota_limited_until(now, "gemini-flash");
    assert_eq!(provisional, Some(now + TimeDelta::hours(1)));
    assert!(!verified_cd.with_verified_reset(false).merge(shorter_burst).verified_reset);
}

#[tokio::test]
async fn astra_a22_a23_a24_a25_a26_403_quota_probe_array_merge_204_inference_and_presend_timeout() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    // A22: Google 403 QUOTA_EXCEEDED with Retry-After in synthetic start installs scoped cooldown;
    // failed OAuth refresh (503) takes precedence over original 403 AuthExpired.
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(|| async {
            (
                StatusCode::FORBIDDEN,
                [("retry-after", "30")],
                axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXCEEDED"}]}})),
            )
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.get_mut("google-a.json").unwrap().set_google_project(Some("fixture-project".into()));
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .management(
            "POST",
            "/v8/management/usage/start-window",
            Some(json!({"auth_index":"google-a.json","scope":"gemini","model":"gemini-flash"})),
        )
        .await;
    assert_eq!(reply.status(), StatusCode::BAD_GATEWAY);
    let remaining = (proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].until - Utc::now()).num_seconds();
    assert!((20..=35).contains(&remaining), "403 QUOTA_EXCEEDED must install Retry-After cooldown, got {remaining}s");

    let mock = serve(Router::new().route("/test/google-token", post(|| async { StatusCode::SERVICE_UNAVAILABLE })).route(
        GOOGLE_GENERATE_CONTENT,
        post(|| async {
            (
                StatusCode::FORBIDDEN,
                axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"Access token has expired"}})),
            )
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let creds = json!({"type":"google","access_token":"stale-403","refresh_token":"fixture-refresh","client_id":"fixture",
        "client_secret":"fixture-secret","project_id":"fixture-project","email":"a@example.test"});
    fs::write(proxy.config.auth_dir.join("google-503.json"), creds.to_string()).unwrap();
    proxy.state.write().await.pool.insert(pool::parse_credentials("google-503.json", &creds, false).unwrap());
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .management(
            "POST",
            "/v8/management/usage/start-window",
            Some(json!({"auth_index":"google-503.json","scope":"gemini","model":"gemini-flash"})),
        )
        .await;
    assert_eq!(reply.status(), StatusCode::BAD_GATEWAY);
    let last_err = proxy.state.read().await.pool.accounts["google-503.json"].last_error.clone().unwrap();
    assert_eq!(
        last_err.kind,
        contracts::providers::AccountErrorKind::UpstreamUnavailable,
        "transient 503 refresh failure must take precedence over original 403 AuthExpired"
    );

    // A23: quota probe refreshes OAuth once on Google expired-token HTTP 403 instead of quarantining.
    let probe_refreshes = Arc::new(AtomicUsize::new(0));
    let mock = serve(
        Router::new()
            .route(
                "/test/google-token",
                post({
                    let probe_refreshes = probe_refreshes.clone();
                    move || async move {
                        probe_refreshes.fetch_add(1, Ordering::SeqCst);
                        axum::Json(json!({"access_token":"fresh-probe-403","expires_in":3600}))
                    }
                }),
            )
            .route(
                GOOGLE_RETRIEVE_QUOTA_SUMMARY,
                post(|headers: HeaderMap| async move {
                    if router::bearer(&headers) == Some("fresh-probe-403") {
                        axum::Json(json!({"buckets":[
                            {"bucketId":"gemini-5h","window":"5h","remainingFraction":0.9,"resetTime":Utc::now()+TimeDelta::hours(5)}
                        ]}))
                        .into_response()
                    } else {
                        (
                            StatusCode::FORBIDDEN,
                            axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"Access token has expired"}})),
                        )
                            .into_response()
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let creds = json!({"type":"google","access_token":"stale-probe-403","refresh_token":"fixture-refresh","client_id":"fixture",
        "client_secret":"fixture-secret","project_id":"fixture-project","email":"a@example.test"});
    fs::write(proxy.config.auth_dir.join("google-probe-403.json"), creds.to_string()).unwrap();
    proxy.state.write().await.pool.insert(pool::parse_credentials("google-probe-403.json", &creds, false).unwrap());
    let account = proxy.state.read().await.pool.accounts["google-probe-403.json"].clone();
    proxy.refresh_usage(&account).await.unwrap();
    assert_eq!(probe_refreshes.load(Ordering::SeqCst), 1);
    assert!(proxy.state.read().await.pool.accounts["google-probe-403.json"].last_error.is_none());

    // A24: Google 429 JSON array with both a 15s burst and a 1h quota reset preserves both deadlines.
    let now = Utc::now();
    let headers = HeaderMap::from_iter([(axum::http::HeaderName::from_static("x-ratelimit-reset"), "10800s".parse().unwrap())]);
    let array_body = json!([
        {"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[
            {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"RATE_LIMIT_EXCEEDED"},
            {"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"15s"}
        ]}},
        {"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[
            {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXHAUSTED","metadata":{"quotaResetDelay":"3600s"}}
        ]}}
    ]);
    let cd = router::cooldown_at(Lane::Google, &headers, array_body.to_string().as_bytes(), 120, now);
    assert_eq!(cd.until, now + TimeDelta::hours(1), "1h body quota deadline must survive burst array merge");
    assert_eq!(cd.burst_until, Some(now + TimeDelta::seconds(15)), "15s burst must also be retained");

    // A25: generation POST returning 204 fails over to peer, while non-inference passthrough 204 stays 204.
    let mock = serve(
        Router::new()
            .route(
                GOOGLE_GENERATE_CONTENT,
                post(|headers: HeaderMap| async move {
                    if router::bearer(&headers) == Some("google-a.json") {
                        StatusCode::NO_CONTENT.into_response()
                    } else {
                        axum::Json(json!({"response":{"candidates":[{"content":{"parts":[{"text":"peer"}]}}]}})).into_response()
                    }
                }),
            )
            .route("/v1internal/delete", post(|| async { StatusCode::NO_CONTENT })),
    )
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.policy.preferred_account_id = Some("google-a.json".into());
    let server = serve(proxy.app()).await;
    let gen_reply = Http::new(&server)
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-flash"}))
        .send()
        .await
        .unwrap();
    assert_eq!(gen_reply.status(), StatusCode::OK);
    assert!(gen_reply.text().await.unwrap().contains("peer"));
    let passthrough_reply = Http::new(&server)
        .request("POST", "/v1internal/delete")
        .bearer_auth("inference-fixture")
        .json(&json!({"id":"1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(passthrough_reply.status(), StatusCode::NO_CONTENT);

    // A26: pre-send credential preparation timeout on a passthrough mutation still allows failover to a healthy peer.
    let peer_hits = Arc::new(AtomicUsize::new(0));
    let mock = serve(
        Router::new()
            .route(
                "/test/google-token",
                post(|| async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    StatusCode::OK
                }),
            )
            .route(
                "/v1internal/mutation",
                post({
                    let peer_hits = peer_hits.clone();
                    move |headers: HeaderMap| {
                        let peer_hits = peer_hits.clone();
                        async move {
                            assert_eq!(router::bearer(&headers), Some("fresh-peer"));
                            peer_hits.fetch_add(1, Ordering::SeqCst);
                            StatusCode::OK
                        }
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.policy.first_byte_timeout_secs = 1;
        pool.policy.switch_on_server_error = true;
        pool.policy.preferred_account_id = Some("google-slow-refresh.json".into());
        pool.insert(
            pool::parse_credentials(
                "google-slow-refresh.json",
                &json!({"type":"google","access_token":"expired","refresh_token":"fixture-refresh","client_id":"fixture",
                    "client_secret":"fixture-secret","expires_at":(Utc::now() - TimeDelta::hours(1)).to_rfc3339(),"email":"a@example.test"}),
                false,
            )
            .unwrap(),
        );
        pool.insert(
            pool::parse_credentials(
                "google-fast-peer.json",
                &json!({"type":"google","access_token":"fresh-peer","expires_at":(Utc::now() + TimeDelta::hours(1)).to_rfc3339(),"email":"b@example.test"}),
                false,
            )
            .unwrap(),
        );
    }
    let server = serve(proxy.app()).await;
    let reply = Http::new(&server)
        .request("POST", "/v1internal/mutation")
        .bearer_auth("inference-fixture")
        .json(&json!({"op":"create"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK, "pre-send credential refresh timeout must allow peer failover");
    assert_eq!(peer_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn astra_a27_a31_a32_a33_a34_proxy_cas_body_403_quota_no_refresh_503_probe_and_http_429_proof() {
    use contracts::providers::{
        AccountErrorKind, OperationStatus, ProviderCommand, ProviderOperation, QuotaCommand, RollingWindowStarterConfig, RoutingCommand,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    // A27 (proxy side): shared pool config_revision CAS rejects stale cross-family edit.
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = fixture(&dir, &mock);
    let (rev, router_id) = {
        let state = proxy.state.read().await;
        (state.pool.config_revision, state.pool.router_instance_id.clone())
    };
    let make_op = |provider_id: &str, expected_revision: Option<i64>, command: ProviderCommand| ProviderOperation {
        id: Uuid::new_v4(),
        provider_id: provider_id.into(),
        actor: "fixture".into(),
        idempotency_key: Uuid::new_v4().to_string(),
        command_kind: command.kind_name().into(),
        command,
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: Some(router_id.clone()),
        expected_revision,
        status: OperationStatus::Dispatched,
        receipt: None,
        error: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let op1 = make_op(
        "claude",
        Some(rev),
        ProviderCommand::Routing(RoutingCommand::SetRoutePolicy {
            policy: contracts::providers::RoutingPolicy { strategy: RoundRobin, ..Default::default() },
        }),
    );
    hub_sync::execute(proxy.clone(), &op1).await.unwrap();
    let op2 = make_op(
        "antigravity",
        Some(rev),
        ProviderCommand::Quota(QuotaCommand::ConfigureRollingStarter {
            config: RollingWindowStarterConfig { enabled: true, ..Default::default() },
        }),
    );
    let err = hub_sync::execute(proxy.clone(), &op2).await.unwrap_err();
    assert_eq!(err.0, StatusCode::CONFLICT, "stale cross-family config edit must be rejected by proxy CAS");

    // A31: synthetic Google 403 with body-only quotaResetDelay (no Retry-After header) installs ~90s cooldown, not 120s fallback.
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(|| async {
            (
                StatusCode::FORBIDDEN,
                axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","details":[
                    {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXCEEDED","metadata":{"quotaResetDelay":"90s"}}
                ]}})),
            )
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.policy.failover_cooldown_secs = 120;
        pool.accounts.get_mut("google-a.json").unwrap().set_google_project(Some("fixture-project".into()));
    }
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .management(
            "POST",
            "/v8/management/usage/start-window",
            Some(json!({"auth_index":"google-a.json","scope":"gemini","model":"gemini-flash"})),
        )
        .await;
    assert_eq!(reply.status(), StatusCode::BAD_GATEWAY);
    let remaining = (proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].until - Utc::now()).num_seconds();
    assert!((80..=95).contains(&remaining), "body-only 403 QUOTA_EXCEEDED must install ~90s cooldown, got {remaining}s");

    // A32: synthetic Google 403 expired-token on an account WITHOUT refresh_token preserves AuthExpired.
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(|| async {
            (
                StatusCode::FORBIDDEN,
                axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"Access token has expired"}})),
            )
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.get_mut("google-a.json").unwrap().set_google_project(Some("fixture-project".into()));
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .management(
            "POST",
            "/v8/management/usage/start-window",
            Some(json!({"auth_index":"google-a.json","scope":"gemini","model":"gemini-flash"})),
        )
        .await;
    assert_eq!(reply.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        proxy.state.read().await.pool.accounts["google-a.json"].last_error.as_ref().unwrap().kind,
        AccountErrorKind::AuthExpired,
        "account without refresh token must keep AuthExpired classification"
    );

    // A33: quota probe returning 403 expired-token + OAuth refresh 503 returns UpstreamUnavailable without falling back to fetchAvailableModels.
    let fallback_hits = Arc::new(AtomicUsize::new(0));
    let mock = serve(
        Router::new()
            .route("/test/google-token", post(|| async { StatusCode::SERVICE_UNAVAILABLE }))
            .route(
                GOOGLE_RETRIEVE_QUOTA_SUMMARY,
                post(|| async {
                    (
                        StatusCode::FORBIDDEN,
                        axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"Access token has expired"}})),
                    )
                }),
            )
            .route(
                GOOGLE_FETCH_AVAILABLE_MODELS,
                post({
                    let fallback_hits = fallback_hits.clone();
                    move || {
                        let fallback_hits = fallback_hits.clone();
                        async move {
                            fallback_hits.fetch_add(1, Ordering::SeqCst);
                            (
                                StatusCode::FORBIDDEN,
                                axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"Access token has expired"}})),
                            )
                        }
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let creds = json!({"type":"google","access_token":"stale-probe","refresh_token":"fixture-refresh","client_id":"fixture",
        "client_secret":"fixture-secret","project_id":"fixture-project","email":"a@example.test"});
    fs::write(proxy.config.auth_dir.join("google-a33.json"), creds.to_string()).unwrap();
    proxy.state.write().await.pool.insert(pool::parse_credentials("google-a33.json", &creds, false).unwrap());
    let account = proxy.state.read().await.pool.accounts["google-a33.json"].clone();
    let err = proxy.refresh_usage(&account).await.unwrap_err();
    assert_eq!(err.kind, AccountErrorKind::UpstreamUnavailable, "503 refresh outage must not be misreported as AuthExpired");
    assert_eq!(fallback_hits.load(Ordering::SeqCst), 0, "must not call fetchAvailableModels with unchanged expired token");

    // A34: real HTTP 429 array with [burst(15s), quota(1h)] preserves verified 1h reset proof and emits x-fleetix-pool-quota.
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(|| async {
            (
                StatusCode::TOO_MANY_REQUESTS,
                [("x-ratelimit-reset", "10800s")],
                axum::Json(json!([
                    {"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[
                        {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"RATE_LIMIT_EXCEEDED"},
                        {"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"15s"}
                    ]}},
                    {"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[
                        {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXCEEDED","metadata":{"quotaResetDelay":"3600s"}}
                    ]}}
                ])),
            )
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-flash"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(reply.headers().contains_key("x-fleetix-pool-quota"), "verified 1h reset in burst+quota array must emit pool quota witness");
    let cd = proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns["gemini"];
    assert!(cd.verified_reset, "1h quota component must stay verified");
    assert!(cd.burst_until.is_some(), "15s burst component must be retained");
}

#[tokio::test]
async fn astra_a36_a40_a41_durable_revision_live_google_403_and_invalid_header_proof() {
    use contracts::providers::{
        AccountErrorKind, OperationStatus, ProviderCommand, ProviderOperation, QuotaCommand, RollingWindowStarterConfig, RoutingPolicy,
    };
    use std::os::unix::fs::PermissionsExt;

    // A36: config_revision persists across Pool::load restart, no-op reset keeps revision unchanged,
    // and management HTTP emits X-Routing-Revision + enforces X-Expected-Revision.
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let first_proxy = fixture(&dir, &mock);
    let rev0 = first_proxy.state.read().await.pool.config_revision;
    assert!(rev0 >= 1_000_000_000_000, "fresh durable config_revision must start at epoch floor, got {rev0}");
    first_proxy
        .state
        .write()
        .await
        .pool
        .set_policy(Some(RoutingPolicy { strategy: RoundRobin, near_reset_wait_secs: 7, ..Default::default() }))
        .unwrap();
    assert_eq!(first_proxy.state.read().await.pool.config_revision, rev0 + 1);
    let state_path = first_proxy.config.state_dir.join("routing-state.json");
    assert_eq!(fs::metadata(&state_path).unwrap().permissions().mode() & 0o777, 0o600);
    drop(first_proxy);

    let proxy = fixture(&dir, &mock);
    assert_eq!(proxy.state.read().await.pool.config_revision, rev0 + 1, "config_revision must survive proxy restart");
    assert_eq!(proxy.state.read().await.pool.policy.strategy, RoundRobin);
    assert_eq!(proxy.state.read().await.pool.policy.near_reset_wait_secs, 7);
    let router_id = proxy.state.read().await.pool.router_instance_id.clone();
    let noop_reset = ProviderOperation {
        id: Uuid::new_v4(),
        provider_id: "claude".into(),
        actor: "fixture".into(),
        idempotency_key: Uuid::new_v4().to_string(),
        command_kind: "quota.reset_rolling_starter".into(),
        command: ProviderCommand::Quota(QuotaCommand::ResetRollingStarter),
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: Some(router_id),
        expected_revision: Some(rev0 + 1),
        status: OperationStatus::Dispatched,
        receipt: None,
        error: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let receipt = hub_sync::execute(proxy.clone(), &noop_reset).await.unwrap();
    assert_eq!(receipt["revision"], rev0 + 1, "no-op reset receipt must report unchanged revision");
    assert_eq!(proxy.state.read().await.pool.config_revision, rev0 + 1);

    let server = serve(proxy.clone().app()).await;
    let stale_put = Http::new(&server)
        .request("PUT", "/v8/management/routing/policy")
        .bearer_auth("management-fixture")
        .header("x-expected-revision", rev0.to_string())
        .json(&RoutingPolicy { strategy: FillFirst, ..Default::default() })
        .send()
        .await
        .unwrap();
    assert_eq!(stale_put.status(), StatusCode::CONFLICT, "stale X-Expected-Revision must return 409");
    let ok_put = Http::new(&server)
        .request("PUT", "/v8/management/routing/policy")
        .bearer_auth("management-fixture")
        .header("x-expected-revision", (rev0 + 1).to_string())
        .json(&RoutingPolicy { strategy: FillFirst, ..Default::default() })
        .send()
        .await
        .unwrap();
    assert_eq!(ok_put.status(), StatusCode::OK);
    let expected_rev2 = (rev0 + 2).to_string();
    assert_eq!(ok_put.headers().get("x-routing-revision").and_then(|v| v.to_str().ok()), Some(expected_rev2.as_str()));
    let get_starter =
        Http::new(&server).request("GET", "/v8/management/usage/rolling-starter").bearer_auth("management-fixture").send().await.unwrap();
    assert_eq!(get_starter.status(), StatusCode::OK);
    assert_eq!(get_starter.headers().get("x-routing-revision").and_then(|v| v.to_str().ok()), Some(expected_rev2.as_str()));
    let _ = RollingWindowStarterConfig::default();

    // A40 (part 1): ordinary live inference Google 403 QUOTA_EXCEEDED with body-only quotaResetDelay installs ~90s cooldown, not 120s fallback.
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(|| async {
            (
                StatusCode::FORBIDDEN,
                axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","details":[
                    {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXCEEDED","metadata":{"quotaResetDelay":"90s"}}
                ]}})),
            )
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.policy.failover_cooldown_secs = 120;
        pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
    }
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-flash"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::TOO_MANY_REQUESTS);
    let remaining = (proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns["gemini"].until - Utc::now()).num_seconds();
    assert!((80..=95).contains(&remaining), "live Google 403 QUOTA_EXCEEDED must install ~90s cooldown, got {remaining}s");

    // A40 (part 2): ordinary live inference Google 403 MODEL_CAPACITY_EXHAUSTED classifies as QuotaExhausted burst (not blocking PermissionDenied).
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(|| async {
            (
                StatusCode::FORBIDDEN,
                axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","details":[
                    {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"MODEL_CAPACITY_EXHAUSTED"},
                    {"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"15s"}
                ]}})),
            )
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-flash"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::TOO_MANY_REQUESTS);
    {
        let state = proxy.state.read().await;
        let acct = &state.pool.accounts["google-a.json"];
        assert_eq!(acct.last_error.as_ref().unwrap().kind, AccountErrorKind::QuotaExhausted);
        assert!(!acct.quarantined(Utc::now()), "MODEL_CAPACITY_EXHAUSTED 403 must not quarantine account");
        let cd = acct.scoped_cooldowns["gemini"];
        assert!(cd.burst_until.is_some(), "MODEL_CAPACITY_EXHAUSTED 403 must install burst cooldown");
        assert!(cd.quota_until.is_none(), "MODEL_CAPACITY_EXHAUSTED 403 must be burst-only");
    }

    // A41: HTTP 429 [burst(15s), quota(1h)] with invalid x-ratelimit-reset keeps 1h deadline without emitting x-fleetix-pool-quota.
    let mock = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(|| async {
            (
                StatusCode::TOO_MANY_REQUESTS,
                [("x-ratelimit-reset", "invalid")],
                axum::Json(json!([
                    {"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[
                        {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"RATE_LIMIT_EXCEEDED"},
                        {"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"15s"}
                    ]}},
                    {"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[
                        {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXCEEDED","metadata":{"quotaResetDelay":"3600s"}}
                    ]}}
                ])),
            )
        }),
    ))
    .await;
    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    proxy.state.write().await.pool.accounts.get_mut("google-b.json").unwrap().disabled = true;
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .request("POST", GOOGLE_GENERATE_CONTENT)
        .bearer_auth("inference-fixture")
        .json(&json!({"model":"gemini-flash"}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(
        !reply.headers().contains_key("x-fleetix-pool-quota"),
        "invalid x-ratelimit-reset must suppress x-fleetix-pool-quota even when burst marks authoritative_backoff"
    );
    let cd = proxy.state.read().await.pool.accounts["google-a.json"].scoped_cooldowns["gemini"];
    assert!(!cd.verified_reset, "invalid reset header must clear verified_reset");
    assert_eq!(cd.quota_verified, Some(false), "invalid reset header must clear quota_verified");
    assert!(cd.burst_until.is_some(), "burst component must still be preserved");
    let remaining = (cd.until - Utc::now()).num_seconds();
    assert!((3500..=3610).contains(&remaining), "1h scheduling deadline must be kept, got {remaining}s");
}

#[tokio::test]
async fn astra_a44_a45_a48_a49_startup_drift_override_cas_telemetry_noop_and_refresh_403() {
    use contracts::providers::{OperationStatus, ProviderCommand, ProviderOperation, RoutingCommand};
    use std::sync::atomic::{AtomicUsize, Ordering};

    // A44: changing declarative startup routing_config_file bumps config_revision on Pool::load.
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let startup_path = dir.join("startup-routing.json");
    fs::write(&startup_path, json!({"version":1,"routing_policy":{"strategy":"round_robin"}}).to_string()).unwrap();
    let mut cfg = fixture_config(&dir, &mock);
    cfg.routing_config_file = Some(startup_path.clone());
    let pool1 = Pool::load(&cfg).unwrap();
    let rev1 = pool1.config_revision;
    assert_eq!(pool1.policy.strategy, RoundRobin);
    // Unchanged startup config on restart must NOT bump config_revision.
    let pool2 = Pool::load(&cfg).unwrap();
    assert_eq!(pool2.config_revision, rev1);
    // Changing declarative startup config with no runtime override MUST bump config_revision.
    fs::write(&startup_path, json!({"version":1,"routing_policy":{"strategy":"fill_first"}}).to_string()).unwrap();
    let pool3 = Pool::load(&cfg).unwrap();
    assert_eq!(pool3.policy.strategy, FillFirst);
    assert_eq!(pool3.config_revision, rev1 + 1, "declarative startup config change must advance config_revision");

    // A48: re-submitting identical writable policy with read-only telemetry populated does NOT bump config_revision.
    let mut pool = pool3;
    let rev_before_noop = pool.config_revision;
    let mut with_telemetry = pool.policy.clone();
    with_telemetry.last_used_account_id = Some("acct-1".into());
    with_telemetry.last_used_by_lane.insert("google".into(), "acct-1".into());
    with_telemetry.applied_preferred_by_lane.insert("google".into(), "acct-1".into());
    pool.set_policy(Some(with_telemetry)).unwrap();
    assert_eq!(pool.config_revision, rev_before_noop, "read-only telemetry must not turn policy no-op into a revision bump");
    assert!(pool.policy.last_used_account_id.is_none());

    // A45: override CAS enforced on both collector (hub_sync::execute) and HTTP PUT /routing/preferred-auth.
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = google_routing_fixture(&dir, &mock).await;
    let (rev, router_id) = {
        let state = proxy.state.read().await;
        (state.pool.config_revision, state.pool.router_instance_id.clone())
    };
    let make_op = |expected_revision: Option<i64>, command: ProviderCommand| ProviderOperation {
        id: Uuid::new_v4(),
        provider_id: "antigravity".into(),
        actor: "fixture".into(),
        idempotency_key: Uuid::new_v4().to_string(),
        command_kind: command.kind_name().into(),
        command,
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: Some(router_id.clone()),
        expected_revision,
        status: OperationStatus::Dispatched,
        receipt: None,
        error: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let stale_set = make_op(
        Some(rev - 1),
        ProviderCommand::Routing(RoutingCommand::SetPoolOverride { account_id: Some("google-a.json".into()), lane: Some("google".into()) }),
    );
    assert_eq!(hub_sync::execute(proxy.clone(), &stale_set).await.unwrap_err().0, StatusCode::CONFLICT);
    let ok_set = make_op(
        Some(rev),
        ProviderCommand::Routing(RoutingCommand::SetPoolOverride { account_id: Some("google-a.json".into()), lane: Some("google".into()) }),
    );
    let receipt = hub_sync::execute(proxy.clone(), &ok_set).await.unwrap();
    assert_eq!(receipt["revision"], rev + 1);
    let stale_clear = make_op(Some(rev), ProviderCommand::Routing(RoutingCommand::ClearLaneOverride { lane: "google".into() }));
    assert_eq!(hub_sync::execute(proxy.clone(), &stale_clear).await.unwrap_err().0, StatusCode::CONFLICT);
    let server = serve(proxy.clone().app()).await;
    let http_stale = Http::new(&server)
        .request("PUT", "/v8/management/routing/preferred-auth")
        .bearer_auth("management-fixture")
        .header("x-expected-revision", rev.to_string())
        .json(&json!({"provider":"google","auth_index":"google-b.json"}))
        .send()
        .await
        .unwrap();
    assert_eq!(http_stale.status(), StatusCode::CONFLICT);
    let http_ok = Http::new(&server)
        .request("PUT", "/v8/management/routing/preferred-auth")
        .bearer_auth("management-fixture")
        .header("x-expected-revision", (rev + 1).to_string())
        .json(&json!({"provider":"google","auth_index":"google-b.json"}))
        .send()
        .await
        .unwrap();
    assert_eq!(http_ok.status(), StatusCode::OK);
    let expected_rev_str = (rev + 2).to_string();
    assert_eq!(http_ok.headers().get("x-routing-revision").and_then(|v| v.to_str().ok()), Some(expected_rev_str.as_str()));

    // A49: rolling-window start receiving 401 -> OAuth refresh -> 403 QUOTA_EXCEEDED (90s body-only) installs ~90s cooldown, not 120s fallback.
    let gen_hits = Arc::new(AtomicUsize::new(0));
    let mock = serve(
        Router::new()
            .route("/test/google-token", post(|| async { axum::Json(json!({"access_token":"refreshed-tok","expires_in":3600})) }))
            .route(
                GOOGLE_GENERATE_CONTENT,
                post({
                    let gen_hits = gen_hits.clone();
                    move || {
                        let gen_hits = gen_hits.clone();
                        async move {
                            if gen_hits.fetch_add(1, Ordering::SeqCst) == 0 {
                                (StatusCode::UNAUTHORIZED, axum::Json(json!({"error":{"code":401,"status":"UNAUTHENTICATED"}})))
                            } else {
                                (
                                    StatusCode::FORBIDDEN,
                                    axum::Json(json!({"error":{"code":403,"status":"PERMISSION_DENIED","details":[
                                        {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXCEEDED","metadata":{"quotaResetDelay":"90s"}}
                                    ]}})),
                                )
                            }
                        }
                    }
                }),
            ),
    )
    .await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let creds = json!({"type":"google","access_token":"stale-tok","refresh_token":"fixture-refresh","client_id":"fixture",
        "client_secret":"fixture-secret","project_id":"fixture-project","email":"a@example.test"});
    fs::write(proxy.config.auth_dir.join("google-a49.json"), creds.to_string()).unwrap();
    {
        let pool = &mut proxy.state.write().await.pool;
        pool.policy.failover_cooldown_secs = 120;
        pool.insert(pool::parse_credentials("google-a49.json", &creds, false).unwrap());
    }
    let server = serve(proxy.clone().app()).await;
    let reply = Http::new(&server)
        .management(
            "POST",
            "/v8/management/usage/start-window",
            Some(json!({"auth_index":"google-a49.json","scope":"gemini","model":"gemini-flash"})),
        )
        .await;
    assert_eq!(reply.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(gen_hits.load(Ordering::SeqCst), 2, "must retry once after OAuth refresh");
    let remaining = (proxy.state.read().await.pool.accounts["google-a49.json"].scoped_cooldowns["gemini"].until - Utc::now()).num_seconds();
    assert!((80..=95).contains(&remaining), "401 -> refresh -> 403 QUOTA_EXCEEDED must install ~90s cooldown, got {remaining}s");
}

#[tokio::test]
async fn astra_a55_a56_malformed_legacy_overrides_refuse_migration_and_atomic_snapshot() {
    // A55: malformed or unsupported legacy routing-overrides.json must fail Pool::load without creating routing-state.json.
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let cfg = fixture_config(&dir, &mock);
    fs::create_dir_all(&cfg.state_dir).unwrap();
    let overrides_path = cfg.state_dir.join("routing-overrides.json");
    let state_path = cfg.state_dir.join("routing-state.json");
    fs::write(&overrides_path, b"{not valid json").unwrap();
    assert!(Pool::load(&cfg).is_err(), "malformed legacy overrides must fail migration");
    assert!(!state_path.exists(), "failed migration must not publish routing-state.json");

    fs::write(&overrides_path, json!({"version": 99, "preferred": {"google": "a.json"}}).to_string()).unwrap();
    assert!(Pool::load(&cfg).is_err(), "unsupported legacy overrides version must fail migration");
    assert!(!state_path.exists(), "failed migration must not publish routing-state.json");

    // A64: dangling symlink at legacy routing-overrides.json must fail migration rather than migrating empty overrides.
    fs::remove_file(&overrides_path).unwrap();
    std::os::unix::fs::symlink(dir.join("missing-overrides-target.json"), &overrides_path).unwrap();
    assert!(Pool::load(&cfg).is_err(), "A64: dangling legacy symlink must fail migration");
    assert!(!state_path.exists(), "A64: dangling legacy symlink must not publish routing-state.json");
    fs::remove_file(&overrides_path).unwrap();

    fs::write(&overrides_path, json!({"version": 1, "preferred": {"google": "google-a.json"}}).to_string()).unwrap();
    let migrated = Pool::load(&cfg).unwrap();
    assert_eq!(migrated.overrides.get(&Lane::Google).map(String::as_str), Some("google-a.json"));
    assert!(state_path.is_file(), "valid migration must publish routing-state.json");

    // A56 + A63: GET /v8/management/routing/snapshot and GET /v8/management/usage/windows emit coherent X-Routing-Revision.
    let proxy = Arc::new(Proxy::new(cfg).unwrap());
    let server = serve(proxy.clone().app()).await;
    let reply =
        Http::new(&server).request("GET", "/v8/management/routing/snapshot").bearer_auth("management-fixture").send().await.unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let hdr_rev: i64 = reply.headers().get("x-routing-revision").unwrap().to_str().unwrap().parse().unwrap();
    let body: Value = reply.json().await.unwrap();
    assert_eq!(body["revision"].as_i64(), Some(hdr_rev));
    assert!(body["policy"].is_object());
    assert!(body["rolling_starter"].is_object());
    let windows = Http::new(&server).request("GET", "/v8/management/usage/windows").bearer_auth("management-fixture").send().await.unwrap();
    assert_eq!(windows.status(), StatusCode::OK);
    assert_eq!(
        windows.headers().get("x-routing-revision").and_then(|v| v.to_str().ok()).and_then(|s| s.parse::<i64>().ok()),
        Some(hdr_rev),
        "A63: /usage/windows must emit X-Routing-Revision"
    );
}

#[tokio::test]
async fn astra_a125_a129_a130_multi_account_edit_higher_tier_sweep_and_unknown_routing_lane() {
    use axum::Json;
    use contracts::providers::{
        QuotaStatus, QuotaUnit, QuotaWindowKind, ResetCadence, RollingTouchMode, RollingWindowStarterConfig, RouteStrategy,
    };
    use std::sync::atomic::AtomicUsize;

    // A130: unknown override lane in durable routing-state.json must fail Pool::load and leave the file untouched.
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let cfg = fixture_config(&dir, &mock);
    fs::create_dir_all(&cfg.state_dir).unwrap();
    let state_path = cfg.state_dir.join("routing-state.json");
    let raw_state = json!({
        "version": 1,
        "revision": 7,
        "overrides": {"bogus_lane": "a.json"},
        "effective_sha256": "0000000000000000000000000000000000000000000000000000000000000000"
    })
    .to_string();
    fs::write(&state_path, &raw_state).unwrap();
    assert!(Pool::load(&cfg).is_err(), "A130: unknown override lane in routing-state.json must error");
    assert_eq!(
        fs::read_to_string(&state_path).unwrap(),
        raw_state,
        "A130: failed load must leave original routing-state.json untouched on disk"
    );
    fs::remove_file(&state_path).unwrap();

    // A125: multi-account credential file `keys.json` rejects bare `name` edits with 409 and edits `#2` via `account_id`.
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = hits.clone();
    let upstream = serve(Router::new().route(
        GOOGLE_GENERATE_CONTENT,
        post(move || {
            let hits = hits_srv.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, Json(json!({"response":{"candidates":[{"content":{"parts":[{"text":"ok"}]}}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1}}})))
            }
        }),
    ))
    .await;
    let proxy = fixture(&dir, &upstream);
    let keys_file = json!({
        "type": "claude",
        "api_key": {
            "base_url": upstream.0.as_str(),
            "keys": [
                {"api_key": "sk-key-1", "label": "k1"},
                {"api_key": "sk-key-2", "label": "k2"}
            ]
        }
    });
    fs::write(proxy.config.auth_dir.join("keys.json"), keys_file.to_string()).unwrap();
    {
        let mut state = proxy.state.write().await;
        state.pool.insert(pool::parse_credentials("keys.json", &keys_file, false).unwrap());
    }
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let ambiguous = http.management("PATCH", "/v8/management/credentials/fields", Some(json!({"name": "keys.json", "plan": "pro"}))).await;
    assert_eq!(ambiguous.status(), StatusCode::CONFLICT, "A125: bare multi-account filename must return 409");
    let targeted = http
        .management(
            "PATCH",
            "/v8/management/credentials/fields",
            Some(json!({"account_id": "keys.json#2", "name": "keys.json", "plan": "max", "tier_multiplier": 5.0})),
        )
        .await;
    assert_eq!(targeted.status(), StatusCode::OK, "A125: explicit account_id must target keys.json#2");
    {
        let state = proxy.state.read().await;
        assert_eq!(state.pool.accounts["keys.json#1"].plan.as_deref(), None, "A125: keys.json#1 must stay untouched");
        assert_eq!(state.pool.accounts["keys.json#2"].plan.as_deref(), Some("max"));
        assert_eq!(state.pool.accounts["keys.json#2"].tier_rank(), 5.0);
    }

    // A129: automatic synthetic sweep respects `touch_higher_tiers = false` under `tier_ascending`.
    let now = Utc::now();
    let pro_cred = json!({"type":"google","access_token":"tok-pro","project_id":"proj-pro","plan":"pro","tier_multiplier":1.0});
    let ultra_cred = json!({"type":"google","access_token":"tok-ultra","project_id":"proj-ultra","plan":"ultra","tier_multiplier":20.0});
    let mut pro = pool::parse_credentials("pro.json", &pro_cred, false).unwrap().pop().unwrap();
    let mut ultra = pool::parse_credentials("ultra.json", &ultra_cred, false).unwrap().pop().unwrap();
    pro.windows = vec![QuotaWindow {
        window_key: "gemini-5h".into(),
        label: "Gemini".into(),
        kind: QuotaWindowKind::Session,
        unit: QuotaUnit::Percent,
        used_percent: Some(10.0),
        remaining_percent: Some(90.0),
        used_amount: None,
        limit_amount: None,
        currency: None,
        resets_at: Some(now + TimeDelta::hours(4)),
        window_duration_mins: Some(300),
        cadence: ResetCadence::RollingOnUse,
        scope_model: Some("gemini-3.1-flash-lite".into()),
        status: QuotaStatus::default(),
        observation_state: QuotaObservationState::Measured,
        observed_at: Some(now),
        stale: false,
        error_reason: None,
    }];
    ultra.windows = vec![QuotaWindow {
        window_key: "gemini-5h".into(),
        label: "Gemini".into(),
        kind: QuotaWindowKind::Session,
        unit: QuotaUnit::Percent,
        used_percent: Some(0.0),
        remaining_percent: Some(100.0),
        used_amount: None,
        limit_amount: None,
        currency: None,
        resets_at: None,
        window_duration_mins: Some(300),
        cadence: ResetCadence::RollingOnUse,
        scope_model: Some("gemini-3.1-flash-lite".into()),
        status: QuotaStatus::default(),
        observation_state: QuotaObservationState::Measured,
        observed_at: Some(now),
        stale: false,
        error_reason: None,
    }];
    {
        let mut state = proxy.state.write().await;
        state.pool.policy.strategy = RouteStrategy::TierAscending;
        state.pool.rolling_starter = RollingWindowStarterConfig {
            enabled: true,
            mode: RollingTouchMode::Synthetic,
            lanes: vec!["google".into()],
            scopes: vec!["gemini".into()],
            touch_higher_tiers: false,
            ..Default::default()
        };
        state.pool.insert(vec![pro, ultra]);
    }
    let blocked = serde_json::to_value(management::sweep_rolling_windows(&proxy, false, Some("google")).await).unwrap();
    assert_eq!(blocked["attempted"], 0, "A129: automatic synthetic sweep must skip higher-tier Ultra when touch_higher_tiers=false");
    assert_eq!(hits.load(Ordering::SeqCst), 0);

    proxy.state.write().await.pool.rolling_starter.touch_higher_tiers = true;
    let allowed = serde_json::to_value(management::sweep_rolling_windows(&proxy, false, Some("google")).await).unwrap();
    assert_eq!(allowed["attempted"], 1, "A129: enabling touch_higher_tiers allows automatic sweep to touch Ultra");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn astra_a134_a143_a145_a146_a147_router_fence_delete_precondition_alias_conflict_unresolved_pref_and_instance_id() {
    use contracts::providers::{
        ObservedPolicyField, OperationStatus, ProviderCommand, ProviderOperation, QuotaCommand, RollingWindowStarterConfig, RouteStrategy,
        RoutingCommand,
    };

    // A147: Two independent state directories generate distinct persisted `router_instance_id`s.
    let dir_a = Scratch::new();
    let dir_b = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy_a = Arc::new(Proxy::new(fixture_config(&dir_a, &mock)).unwrap());
    let proxy_b = Arc::new(Proxy::new(fixture_config(&dir_b, &mock)).unwrap());
    let id_a = proxy_a.state.read().await.pool.router_instance_id.clone();
    let id_b = proxy_b.state.read().await.pool.router_instance_id.clone();
    assert!(id_a.starts_with("fleetix-proxy:"), "A147: instance id must carry fleetix-proxy: prefix, got {id_a}");
    assert_ne!(id_a, id_b, "A147: independent state dirs must not share one router identity");
    // Reloading state dir A preserves its persisted `router_instance_id`!
    let reloaded_a = pool::Pool::load(&fixture_config(&dir_a, &mock)).unwrap();
    assert_eq!(reloaded_a.router_instance_id, id_a, "A147: router_instance_id must persist across restart");

    // A134: `hub_sync::execute` fences against mismatched `target_router_id` BEFORE mutating pool.
    let rev_before = proxy_a.state.read().await.pool.config_revision;
    let mismatched_op = ProviderOperation {
        id: Uuid::new_v4(),
        provider_id: "claude".into(),
        actor: "fixture".into(),
        idempotency_key: Uuid::new_v4().to_string(),
        command_kind: "routing.reset_route_policy".into(),
        command: ProviderCommand::Routing(RoutingCommand::ResetRoutePolicy),
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: Some(id_b.clone()),
        expected_revision: None,
        status: OperationStatus::Dispatched,
        receipt: None,
        error: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let err =
        hub_sync::execute(proxy_a.clone(), &mismatched_op).await.expect_err("A134: wrong target_router_id must reject before mutation");
    assert_eq!(err.0, StatusCode::CONFLICT, "A134: wrong target_router_id must fail with 409 conflict");
    assert_eq!(proxy_a.state.read().await.pool.config_revision, rev_before, "A134: mismatched op must not mutate config_revision");

    // A143: Receiver-side `DELETE /credentials?name=...&expected_account_id=...` checks identity under
    // mutation lock and rejects 409 when a second account shares the file!
    let shared_path = proxy_a.config.auth_dir.join("shared.json");
    let shared_raw = json!({
        "type": "claude",
        "api_key": {
            "base_url": mock.0.as_str(),
            "keys": [
                {"api_key": "sk-key-1", "label": "k1"},
                {"api_key": "sk-key-2", "label": "k2"}
            ]
        }
    });
    config::write_private(&shared_path, &serde_json::to_vec(&shared_raw).unwrap(), true).unwrap();
    {
        let mut state = proxy_a.state.write().await;
        let parsed = pool::parse_credentials("shared.json", &shared_raw, false).unwrap();
        state.pool.insert(parsed);
    }
    let server = serve(proxy_a.clone().app()).await;
    let http = Http::new(&server);
    let conflict_del =
        http.management("DELETE", "/v8/management/credentials?name=shared.json&expected_account_id=shared.json%231", None).await;
    assert_eq!(conflict_del.status(), StatusCode::CONFLICT, "A143: shared file DELETE with expected_account_id must reject 409");
    assert!(shared_path.exists(), "A143: rejected DELETE must preserve file on disk");
    assert!(proxy_a.state.read().await.pool.accounts.contains_key("shared.json#1"));
    assert!(proxy_a.state.read().await.pool.accounts.contains_key("shared.json#2"));
    // Remove #2 from pool so only #1 remains; mismatched expected_account_id still rejects 409, matching succeeds 200.
    proxy_a.state.write().await.pool.accounts.remove("shared.json#2");
    let wrong_del = http.management("DELETE", "/v8/management/credentials?name=shared.json&expected_account_id=other.json", None).await;
    assert_eq!(wrong_del.status(), StatusCode::CONFLICT, "A143: wrong expected_account_id must reject 409");
    let ok_del = http.management("DELETE", "/v8/management/credentials?name=shared.json&expected_account_id=shared.json%231", None).await;
    assert_eq!(ok_del.status(), StatusCode::OK, "A143: sole matching expected_account_id must delete cleanly");

    // A145: Conflicting duplicate canonical lane aliases (`google` + `gemini`) fail without modifying file!
    let dir_c = Scratch::new();
    let cfg_c = fixture_config(&dir_c, &mock);
    let state_path = cfg_c.state_dir.join("routing-state.json");
    let conflict_bytes = br#"{"version":1,"revision":3,"overrides":{"google":"a.json","gemini":"b.json"}}"#;
    config::write_private(&state_path, conflict_bytes, true).unwrap();
    assert!(pool::Pool::load(&cfg_c).is_err(), "A145: conflicting canonical lane aliases in routing-state.json must fail");
    assert_eq!(fs::read(&state_path).unwrap(), conflict_bytes, "A145: conflicting routing-state.json must remain byte-for-byte unchanged");

    let dir_d = Scratch::new();
    let cfg_d = fixture_config(&dir_d, &mock);
    let legacy_path = cfg_d.state_dir.join("routing-overrides.json");
    let legacy_bytes = br#"{"google":"a.json","gemini":"b.json"}"#;
    config::write_private(&legacy_path, legacy_bytes, true).unwrap();
    assert!(pool::Pool::load(&cfg_d).is_err(), "A145: conflicting canonical lane aliases in legacy routing-overrides.json must fail");
    assert_eq!(fs::read(&legacy_path).unwrap(), legacy_bytes, "A145: conflicting legacy file must remain byte-for-byte unchanged");

    // A146: Configured `policy.preferred_account_id` whose credential was removed MUST withhold full
    // policy verification while preserving certified rolling starter and omitting `"policy"` in receipts!
    {
        let mut state = proxy_a.state.write().await;
        state
            .pool
            .set_policy(Some(contracts::providers::RoutingPolicy {
                strategy: RouteStrategy::FillFirst,
                preferred_account_id: Some("removed-cred.json".into()),
                ..Default::default()
            }))
            .unwrap();
        state.pool.set_rolling_starter(Some(RollingWindowStarterConfig { enabled: true, ..Default::default() })).unwrap();
    }
    let batches = hub_sync::observations(&proxy_a, "atlas", "can").await;
    let claude_batch = batches.iter().find(|b| b.provider_id == "claude").unwrap();
    assert_eq!(claude_batch.router_id.as_deref(), Some(id_a.as_str()), "A147: observations emit persisted router_instance_id");
    let rs = claude_batch.routing_status.as_ref().unwrap();
    assert_eq!(rs.policy_revision, None, "A146: unresolved preferred_account_id must withhold policy_revision");
    assert!(!rs.policy_verified(), "A146: unresolved preferred_account_id must NOT report policy_verified");
    let fields = rs.observed_policy_fields.as_ref().expect("A146: must emit partial observed_policy_fields");
    assert!(!fields.contains(&ObservedPolicyField::PreferredAccountId), "A146: unresolved preferred_account_id must be excluded");
    assert!(fields.contains(&ObservedPolicyField::Strategy));
    assert!(rs.rolling_starter_verified(), "A146: rolling_starter remains independently certified");

    let starter_op = ProviderOperation {
        id: Uuid::new_v4(),
        provider_id: "claude".into(),
        actor: "fixture".into(),
        idempotency_key: Uuid::new_v4().to_string(),
        command_kind: "quota.configure_rolling_starter".into(),
        command: ProviderCommand::Quota(QuotaCommand::ConfigureRollingStarter {
            config: RollingWindowStarterConfig { enabled: true, stagger_mins: 5, ..Default::default() },
        }),
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: Some(id_a.clone()),
        expected_revision: None,
        status: OperationStatus::Dispatched,
        receipt: None,
        error: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let body = hub_sync::execute(proxy_a.clone(), &starter_op).await.unwrap();
    assert!(body.get("policy").is_none(), "A146: receipt must omit `policy` when configured preferred_account_id is unresolved");
    assert_eq!(body["config"]["stagger_mins"], 5, "A146: receipt still returns verified `config`");
}

#[tokio::test]
async fn astra_a158_a160_renew_expected_account_id_and_window_start_error_rules() {
    use futures_util::stream;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let stalled_403_hits = Arc::new(AtomicUsize::new(0));
    let unauth_401_hits = Arc::new(AtomicUsize::new(0));
    let refresh_other_hits = Arc::new(AtomicUsize::new(0));
    let s403 = stalled_403_hits.clone();
    let u401 = unauth_401_hits.clone();
    let roth = refresh_other_hits.clone();

    // A158: POST /v8/management/credentials/refresh with `expected_account_id` rejects 409 when the
    // file is shared across multiple accounts or owned by a different account ID.
    let mock = serve(
        Router::new()
            .route(
                "/v1internal:generateContent",
                post(move || {
                    let s403 = s403.clone();
                    async move {
                        s403.fetch_add(1, Ordering::SeqCst);
                        // Stalled 403 body: stream yields an error after headers so `prefix.complete == false` and body is empty.
                        let failing_stream =
                            stream::once(async { Err::<axum::body::Bytes, std::io::Error>(std::io::Error::other("stalled")) });
                        axum::response::Response::builder()
                            .status(StatusCode::FORBIDDEN)
                            .body(axum::body::Body::from_stream(failing_stream))
                            .unwrap()
                    }
                }),
            )
            .route(
                "/v1internal:generateContent-401",
                post(move || {
                    let u401 = u401.clone();
                    async move {
                        u401.fetch_add(1, Ordering::SeqCst);
                        (
                            StatusCode::UNAUTHORIZED,
                            axum::Json(json!({"error": {"code": 401, "status": "UNAUTHENTICATED", "message": "expired token"}})),
                        )
                    }
                }),
            )
            .route(
                "/test/google-token",
                post(move || {
                    let roth = roth.clone();
                    async move {
                        roth.fetch_add(1, Ordering::SeqCst);
                        // 400 `invalid_request` classifies as OAuthRefresh `AccountErrorKind::Other`.
                        (StatusCode::BAD_REQUEST, axum::Json(json!({"error": "invalid_request"})))
                    }
                }),
            ),
    )
    .await;

    let dir = Scratch::new();
    let proxy = google_routing_fixture(&dir, &mock).await;
    let shared_path = proxy.config.auth_dir.join("shared.json");
    fs::write(&shared_path, "{}").unwrap();
    {
        let mut state = proxy.state.write().await;
        let base_a = state.pool.accounts["a.json"].clone();
        let mut s1 = base_a.clone();
        s1.id = "shared.json#1".into();
        s1.name = "shared.json".into();
        let mut s2 = base_a;
        s2.id = "shared.json#2".into();
        s2.name = "shared.json".into();
        state.pool.accounts.insert(s1.id.clone(), s1);
        state.pool.accounts.insert(s2.id.clone(), s2);
    }
    let server = serve(proxy.clone().app()).await;
    let http = Http::new(&server);
    let shared_renew = http
        .management(
            "POST",
            "/v8/management/credentials/refresh",
            Some(json!({"name": "shared.json", "expected_account_id": "shared.json#1"})),
        )
        .await;
    assert_eq!(shared_renew.status(), StatusCode::CONFLICT, "A158: shared file renewal with expected_account_id must reject 409");
    proxy.state.write().await.pool.accounts.remove("shared.json#2");
    let wrong_renew = http
        .management("POST", "/v8/management/credentials/refresh", Some(json!({"name": "shared.json", "expected_account_id": "other.json"})))
        .await;
    assert_eq!(wrong_renew.status(), StatusCode::CONFLICT, "A158: wrong expected_account_id on renewal must reject 409");
    // A158 + A167 + A177: contradictory, null, or malformed selectors reject 400 without broadening renewal.
    for bad_body in [
        json!({"all": true, "expected_account_id": "a.json"}),
        json!({"name": "a.json", "all": true}),
        json!({"name": "", "all": true}),
        json!({"name": null, "all": true}),
        json!({"name": 123, "all": true}),
        json!({"name": "shared.json", "expected_account_id": ""}),
        json!({"name": "shared.json", "expected_account_id": null}),
        json!({"name": "shared.json", "expected_account_id": 42}),
        json!({"name": "shared.json", "all": null}),
        json!({"all": "true"}),
        json!({}),
    ] {
        let resp = http.management("POST", "/v8/management/credentials/refresh", Some(bad_body.clone())).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "A158/A167/A177: malformed/null selector {bad_body} must reject 400");
    }

    // R20: `hub_sync::execute` must reject unbound (`target_router_id: None`) operations like `SweepRollingStarts`.
    let unbound_sweep = contracts::providers::ProviderOperation {
        id: Uuid::new_v4(),
        provider_id: "claude".into(),
        actor: "operator".into(),
        idempotency_key: Uuid::new_v4().to_string(),
        command_kind: "quota.sweep_rolling_starts".into(),
        command: contracts::providers::ProviderCommand::Quota(contracts::providers::QuotaCommand::SweepRollingStarts),
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: None,
        expected_revision: None,
        status: contracts::providers::OperationStatus::Dispatched,
        receipt: None,
        error: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let unbound_res = hub_sync::execute(proxy.clone(), &unbound_sweep).await;
    assert_eq!(unbound_res.unwrap_err().0, StatusCode::CONFLICT, "R20: hub_sync::execute must reject unbound operations with 409");

    // A160 (part 1): `run_window_start` hitting a stalled empty Google 403 must NOT classify as blocking `PermissionDenied`.
    let g_acct = proxy.state.read().await.pool.accounts["google-a.json"].clone();
    let g_url = mock.0.join("/v1internal:generateContent").unwrap();
    let g_err = router::run_window_start(proxy.clone(), &g_acct, "gemini-3.1-pro-high", |_| proxy.http.post(g_url.clone())).await;
    assert!(g_err.is_err());
    assert_eq!(stalled_403_hits.load(Ordering::SeqCst), 1, "mock stalled 403 endpoint must be reached");
    let g_last_err = proxy.state.read().await.pool.accounts["google-a.json"].last_error.clone();
    assert!(
        g_last_err.as_ref().is_none_or(|e| e.kind != contracts::providers::AccountErrorKind::PermissionDenied),
        "A160: stalled empty Google 403 in run_window_start must NOT record blocking PermissionDenied, got {g_last_err:?}"
    );

    // A160 (part 2): `run_window_start` hitting 401 + OAuthRefresh `Other` must preserve `AuthExpired` (not `Other`).
    let g_b = {
        let mut state = proxy.state.write().await;
        let acct = state.pool.accounts.get_mut("google-b.json").unwrap();
        acct.refresh = Some("refresh-tok".into());
        acct.google_client = Some("fixture-client".into());
        acct.google_secret = Some("fixture-secret".into());
        acct.last_error = None;
        acct.clone()
    };
    let u401_url = mock.0.join("/v1internal:generateContent-401").unwrap();
    let c_err = router::run_window_start(proxy.clone(), &g_b, "gemini-3.1-pro-high", |_| proxy.http.post(u401_url.clone())).await;
    assert!(c_err.is_err());
    assert_eq!(unauth_401_hits.load(Ordering::SeqCst), 1, "mock 401 endpoint must be reached");
    assert_eq!(refresh_other_hits.load(Ordering::SeqCst), 1, "mock OAuth refresh Other endpoint must be reached");
    let gb_last_err = proxy.state.read().await.pool.accounts["google-b.json"].last_error.clone().expect("expected recorded auth error");
    assert_eq!(
        gb_last_err.kind,
        contracts::providers::AccountErrorKind::AuthExpired,
        "A160: OAuthRefresh Other must NOT hide upstream 401 AuthExpired in run_window_start, got {gb_last_err:?}"
    );
}

#[tokio::test]
async fn astra_r25_a197_unresolvable_policy_receipt_emits_explicit_marker() {
    let dir = Scratch::new();
    let mock = serve(Router::new()).await;
    let proxy = google_routing_fixture(&dir, &mock).await;
    let router_id = proxy.state.read().await.pool.router_instance_id.clone();
    {
        let mut state = proxy.state.write().await;
        // Commit a real policy preferring `google-a.json`, then evict that account from the live
        // pool without changing `config_revision` so `hub_policy(pool)` cannot resolve its Hub ID.
        let mut policy = state.pool.policy.writable();
        policy.preferred_account_id = Some("google-a.json".into());
        let overrides = state.pool.overrides.clone();
        state.pool.commit_overrides_and_policy(overrides, Some(policy)).unwrap();
        state.pool.accounts.remove("google-a.json");
    }
    let op = contracts::providers::ProviderOperation {
        id: Uuid::new_v4(),
        provider_id: "claude".into(),
        actor: "operator".into(),
        idempotency_key: Uuid::new_v4().to_string(),
        command_kind: "routing.set_pool_override".into(),
        command: contracts::providers::ProviderCommand::Routing(contracts::providers::RoutingCommand::SetPoolOverride {
            account_id: None,
            lane: None,
        }),
        target_account_id: None,
        target_host: None,
        target_user: None,
        target_router_id: Some(router_id),
        expected_revision: None,
        status: contracts::providers::OperationStatus::Dispatched,
        receipt: None,
        error: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    let receipt = hub_sync::execute(proxy.clone(), &op).await.expect("family clear should succeed");
    assert!(receipt.get("policy").is_none(), "A197: unresolvable policy must omit `policy` from receipt, got {receipt}");
    assert_eq!(
        receipt.get("unresolvable_policy_fields"),
        Some(&json!(["preferred_account_id"])),
        "A197: receipt must explicitly report unresolvable preferred_account_id"
    );
    assert!(receipt.get("rolling_starter").is_some(), "A197: receipt must still include rolling_starter");
    assert!(receipt.get("revision").and_then(Value::as_i64).is_some(), "A197: receipt must include revision");
    assert_eq!(
        proxy.state.read().await.pool.policy.preferred_account_id.as_deref(),
        Some("google-a.json"),
        "A197: evicted unknown account preference must remain intact on proxy"
    );
}

#[test]
fn r55_11_legacy_model_scoped_window_does_not_block_unrelated_models() {
    use contracts::providers::{QuotaUnit, QuotaWindowKind, ResetCadence};

    let now = Utc::now();
    let mut a =
        pool::parse_credentials("legacy-a.json", &json!({"type": "google", "access_token": "fixture"}), false).unwrap().pop().unwrap();
    let legacy_a = QuotaWindow {
        window_key: "weekly".into(),
        label: "Legacy A".into(),
        kind: QuotaWindowKind::ModelScoped,
        unit: QuotaUnit::Percent,
        used_percent: Some(100.0),
        remaining_percent: Some(0.0),
        used_amount: None,
        limit_amount: None,
        currency: None,
        resets_at: Some(now + chrono::TimeDelta::hours(6)),
        window_duration_mins: Some(10080),
        cadence: ResetCadence::Fixed,
        scope_model: None,
        status: QuotaStatus::Rejected,
        observation_state: QuotaObservationState::Measured,
        observed_at: Some(now),
        stale: false,
        error_reason: None,
    };
    assert!(pool::window_applies_to_model(&legacy_a, "legacy a"), "R55.11: legacy ModelScoped window applies to its own label");
    assert!(!pool::window_applies_to_model(&legacy_a, "legacy b"), "R55.11: legacy ModelScoped window must NOT apply to unrelated model");
    a.windows = vec![legacy_a];
    assert!(a.quota_limited_until(now, "legacy a").is_some(), "R55.11: exhausted legacy ModelScoped window still blocks its own model");
    assert!(
        a.quota_limited_until(now, "legacy b").is_none(),
        "R55.11: exhausted legacy ModelScoped window must NOT block unrelated model B"
    );

    // R56.10 (part 1): `model_eligibility_summary` with no model list and one exhausted label-only
    // `ModelScoped` window must enumerate its effective scope and report exhausted (eligible == 0),
    // NOT fall back to `Model("")` with nominal 100% capacity!
    let mut pool = Pool::default();
    pool.insert(vec![a]);
    let summary = pool.model_eligibility_summary(Lane::Google, None, now);
    assert_eq!(
        summary["eligible_accounts"],
        json!(0),
        "R56.10: exhausted label-only ModelScoped window must make account ineligible in summary, got {summary}"
    );
    assert_eq!(summary["available_capacity_units"], json!(0.0));

    // R56.10 (part 2): a `ModelScoped` window with `window_key = "gemini-5h"` and BOTH `scope_model`
    // and `label` blank must be rejected by `QuotaTarget::GoogleGemini` just like concrete model lookup!
    let blank_gemini = QuotaWindow {
        window_key: "gemini-5h".into(),
        label: " \t".into(),
        kind: QuotaWindowKind::ModelScoped,
        unit: QuotaUnit::Percent,
        used_percent: Some(100.0),
        remaining_percent: Some(0.0),
        used_amount: None,
        limit_amount: None,
        currency: None,
        resets_at: Some(now + chrono::TimeDelta::hours(2)),
        window_duration_mins: Some(300),
        cadence: ResetCadence::Fixed,
        scope_model: None,
        status: QuotaStatus::Rejected,
        observation_state: QuotaObservationState::Measured,
        observed_at: Some(now),
        stale: false,
        error_reason: None,
    };
    assert!(!pool::window_applies_to_model(&blank_gemini, "gemini-2.5-pro"));
    assert!(
        !pool::window_applies_to_google_gemini(&blank_gemini),
        "R56.10: blank-scope blank-label ModelScoped gemini-5h must not match GoogleGemini"
    );

    // R57.5: native `Account::quota` must emit `scoped: false, scope_model: null` for a `Session`
    // window with whitespace-only `scope_model` so collectors never turn it into a label-scoped key!
    let mut ws_acct =
        pool::parse_credentials("ws.json", &json!({"type": "google", "access_token": "fixture"}), false).unwrap().pop().unwrap();
    ws_acct.windows = vec![QuotaWindow {
        window_key: "five_hour".into(),
        label: "5h".into(),
        kind: QuotaWindowKind::Session,
        unit: QuotaUnit::Percent,
        used_percent: Some(10.0),
        remaining_percent: Some(90.0),
        used_amount: None,
        limit_amount: None,
        currency: None,
        resets_at: Some(now + chrono::TimeDelta::hours(2)),
        window_duration_mins: Some(300),
        cadence: ResetCadence::RollingOnUse,
        scope_model: Some(" ".into()),
        status: QuotaStatus::Allowed,
        observation_state: QuotaObservationState::Measured,
        observed_at: Some(now),
        stale: false,
        error_reason: None,
    }];
    let ws_json = ws_acct.quota(&Pool::default());
    assert_eq!(ws_json["windows"][0]["scoped"], json!(false), "R57.5: whitespace scope_model on Session must serialize scoped=false");
    assert_eq!(ws_json["windows"][0]["scope_model"], Value::Null, "R57.5: whitespace scope_model must serialize as null");

    // R57.8: Two label-only concrete `weekly` windows (`gemini-2.5-pro` exhausted, `gemini-2.5-flash`
    // healthy at 80%) on an account with no `models` list MUST remain distinct in Google lane summary
    // (eligible == 1, available == 0.8), while a shared Google `"gemini"` cooldown blocks both!
    let mut g_acct =
        pool::parse_credentials("g57.json", &json!({"type": "google", "access_token": "fixture"}), false).unwrap().pop().unwrap();
    g_acct.windows = vec![
        QuotaWindow {
            window_key: "weekly".into(),
            label: "gemini-2.5-pro".into(),
            kind: QuotaWindowKind::ModelScoped,
            unit: QuotaUnit::Percent,
            used_percent: Some(100.0),
            remaining_percent: Some(0.0),
            used_amount: None,
            limit_amount: None,
            currency: None,
            resets_at: Some(now + chrono::TimeDelta::hours(6)),
            window_duration_mins: Some(10080),
            cadence: ResetCadence::Fixed,
            scope_model: None,
            status: QuotaStatus::Rejected,
            observation_state: QuotaObservationState::Measured,
            observed_at: Some(now),
            stale: false,
            error_reason: None,
        },
        QuotaWindow {
            window_key: "weekly".into(),
            label: "gemini-2.5-flash".into(),
            kind: QuotaWindowKind::ModelScoped,
            unit: QuotaUnit::Percent,
            used_percent: Some(20.0),
            remaining_percent: Some(80.0),
            used_amount: None,
            limit_amount: None,
            currency: None,
            resets_at: Some(now + chrono::TimeDelta::hours(6)),
            window_duration_mins: Some(10080),
            cadence: ResetCadence::Fixed,
            scope_model: None,
            status: QuotaStatus::Allowed,
            observation_state: QuotaObservationState::Measured,
            observed_at: Some(now),
            stale: false,
            error_reason: None,
        },
    ];
    let mut g_pool = Pool::default();
    g_pool.insert(vec![g_acct]);
    let g_sum = g_pool.model_eligibility_summary(Lane::Google, None, now);
    assert_eq!(g_sum["eligible_accounts"], json!(1), "R57.8: healthy Flash window must keep account eligible, got {g_sum}");
    assert!((g_sum["available_capacity_units"].as_f64().unwrap() - 0.8).abs() < 1e-6);
    g_pool
        .accounts
        .get_mut("g57.json")
        .unwrap()
        .scoped_cooldowns
        .insert("gemini".into(), pool::Cooldown::new(now + chrono::TimeDelta::minutes(10), true, now));
    let g_cd = g_pool.model_eligibility_summary(Lane::Google, None, now);
    assert_eq!(g_cd["eligible_accounts"], json!(0), "R57.8: shared gemini cooldown must still block both concrete models");
}

fn weekly_rescue_pool(now: DateTime<Utc>, accounts: &[(&str, f64, f64, i64)]) -> Pool {
    let mut pool = Pool::default();
    pool.policy.weekly_forecast_rescue.enabled = true;
    for &(id, multiplier, remaining, hours) in accounts {
        let mut credentials =
            pool::parse_credentials(id, &json!({"type":"google","access_token":id,"tier_multiplier":multiplier}), false).unwrap();
        credentials[0].windows = vec![capacity_window("gemini-weekly", remaining, Some(now + TimeDelta::hours(hours)), now)];
        pool.insert(credentials);
    }
    pool
}

fn weekly_rescue_snapshot(now: DateTime<Utc>, bucket: &str, demand: f64) -> contracts::providers::RoutingForecastSnapshot {
    use contracts::providers::{BucketDemandForecast, RoutingForecastSnapshot, WEEKLY_FORECAST_LOOKBACK_HOURS};
    RoutingForecastSnapshot {
        provider_id: "antigravity".into(),
        lookback_hours: WEEKLY_FORECAST_LOOKBACK_HOURS,
        computed_at: now,
        expires_at: now + TimeDelta::minutes(15),
        buckets: vec![BucketDemandForecast {
            bucket: bucket.into(),
            demand_pro_pp_per_hour: demand,
            elapsed_seconds: 3600,
            latest_observed_at: Some(now),
        }],
    }
}

#[test]
fn weekly_rescue_window_applies_unscoped_3p_only_to_third_party() {
    let now = Utc::now();
    let mut pool = weekly_rescue_pool(now, &[("google.json", 20.0, 70.0, 19)]);
    let account = pool.accounts.get_mut("google.json").unwrap();
    let window = capacity_window("3p-5h", 0.0, Some(now + TimeDelta::hours(5)), now);
    assert!(window.scope_model.is_none());
    assert!(pool::window_applies_to_model(&window, "claude-opus-4"));
    account.windows.push(window);
    for (model, bucket) in [("gemini-flash", "gemini"), ("gemini-4-argon-pro", "gemini-argon")] {
        assert!(!pool.accounts["google.json"].touch_cooled_down(bucket, now));
        assert_eq!(pool.pick(Lane::Google, (None, None), model, None, &[], now).unwrap().id, "google.json");
    }
}

#[tokio::test]
async fn weekly_rescue_management_put_preserves_omission_but_applies_explicit_disable() {
    use contracts::providers::RoutingPolicy;

    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let server = serve(proxy.app()).await;
    let http = Http::new(&server);
    let path = "/v8/management/routing/policy";
    let mut policy = RoutingPolicy::default();
    policy.weekly_forecast_rescue.enabled = true;
    policy.weekly_forecast_rescue.min_coverage_secs = 7200;
    assert_eq!(http.management("PUT", path, Some(json!(policy))).await.status(), StatusCode::OK);

    policy.strategy = FillFirst;
    let mut legacy = json!(policy);
    legacy.as_object_mut().unwrap().remove("weekly_forecast_rescue");
    let saved: RoutingPolicy = http.management("PUT", path, Some(legacy)).await.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(saved, policy);

    policy.weekly_forecast_rescue.enabled = false;
    let saved: RoutingPolicy = http.management("PUT", path, Some(json!(policy))).await.error_for_status().unwrap().json().await.unwrap();
    assert_eq!(saved, policy);
}

#[tokio::test]
async fn weekly_rescue_claim_preserves_omission_but_applies_explicit_disable() {
    use contracts::providers::{ProviderOperation, RoutingPolicy};

    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let mut policy = RoutingPolicy::default();
    policy.weekly_forecast_rescue.enabled = true;
    policy.weekly_forecast_rescue.min_coverage_secs = 7200;
    let (router_id, revision) = {
        let pool = &mut proxy.state.write().await.pool;
        pool.set_policy(Some(policy.clone())).unwrap();
        (pool.router_instance_id.clone(), pool.config_revision)
    };
    policy.strategy = FillFirst;
    let mut legacy = json!(policy.writable());
    legacy.as_object_mut().unwrap().remove("weekly_forecast_rescue");
    let mut wire = json!({
        "id": Uuid::new_v4(), "provider_id": "antigravity", "actor": "fixture",
        "idempotency_key": "test", "command_kind": "routing.set_route_policy",
        "target_router_id": router_id, "expected_revision": revision,
        "status": "dispatched", "created_at": Utc::now(), "updated_at": Utc::now(),
        "command": {"facet":"routing", "payload":{"op":"set_route_policy", "policy":legacy}}
    });
    let omitted: ProviderOperation = serde_json::from_value(wire.clone()).unwrap();
    let wire_omitted = serde_json::to_value(omitted).unwrap();
    assert!(wire_omitted.pointer("/command/payload/policy/weekly_forecast_rescue").is_none());
    hub_sync::execute(proxy.clone(), &serde_json::from_value(wire_omitted).unwrap()).await.unwrap();
    assert_eq!(proxy.state.read().await.pool.policy, policy);

    policy.weekly_forecast_rescue = Default::default();
    wire["expected_revision"] = json!(proxy.state.read().await.pool.config_revision);
    wire["command"]["payload"]["policy"] = json!(policy.writable());
    let explicit: ProviderOperation = serde_json::from_value(wire).unwrap();
    hub_sync::execute(proxy.clone(), &explicit).await.unwrap();
    assert_eq!(proxy.state.read().await.pool.policy, policy);
}

#[test]
fn weekly_rescue_policy_change_drops_forecast_and_rejects_stale_in_flight_ack() {
    let now = Utc::now() - TimeDelta::seconds(1);
    let mut pool = weekly_rescue_pool(now, &[("ultra.json", 20.0, 70.0, 20), ("pro.json", 1.0, 80.0, 144)]);
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    let mut stale = weekly_rescue_snapshot(now, "gemini", 60.0);
    stale.buckets[0].elapsed_seconds = 7200;
    pool.set_routing_forecast(stale.clone(), now);
    assert_eq!(pool.pick_for(&filter, (None, None), &[], now).unwrap().1, "weekly_forecast_rescue");

    let mut policy = pool.policy.clone();
    policy.weekly_forecast_rescue.min_coverage_secs = 7200;
    pool.set_policy(Some(policy)).unwrap();
    let fresh_at = Utc::now();
    assert_eq!(pool.weekly_rescue_status(fresh_at)["gemini"].bucket_demand, None);
    pool.set_routing_forecast(stale.clone(), fresh_at);
    assert_eq!(pool.weekly_rescue_status(fresh_at)["gemini"].bucket_demand, None);

    stale.computed_at = fresh_at;
    let ack = contracts::providers::ObservationAck {
        provider_id: "antigravity".into(),
        accounts_upserted: 0,
        samples_inserted: 0,
        grants_upserted: 0,
        recorded_at: fresh_at,
        routing_forecast: Some(stale),
    };
    hub_sync::apply_observation_forecast(&mut pool, now, &mut Ok(Ok(ack.clone())));
    assert_eq!(pool.weekly_rescue_status(fresh_at)["gemini"].bucket_demand, None);
    hub_sync::apply_observation_forecast(&mut pool, fresh_at, &mut Ok(Ok(ack.clone())));
    assert_eq!(pool.weekly_rescue_status(fresh_at)["gemini"].bucket_demand, Some(60.0));

    let mut policy = pool.policy.clone();
    assert_eq!(policy.strategy, TierAscending);
    policy.strategy = FillFirst;
    pool.set_policy(Some(policy.clone())).unwrap();
    policy.strategy = TierAscending;
    pool.set_policy(Some(policy)).unwrap();
    let after_switch = Utc::now();
    assert_eq!(pool.weekly_rescue_status(after_switch)["gemini"].bucket_demand, None);
    let mut ack = ack;
    ack.routing_forecast.as_mut().unwrap().computed_at = after_switch;
    hub_sync::apply_observation_forecast(&mut pool, fresh_at, &mut Ok(Ok(ack.clone())));
    assert_eq!(pool.weekly_rescue_status(after_switch)["gemini"].bucket_demand, None);
    hub_sync::apply_observation_forecast(&mut pool, after_switch, &mut Ok(Ok(ack)));
    assert_eq!(pool.weekly_rescue_status(after_switch)["gemini"].bucket_demand, Some(60.0));
}

#[tokio::test]
async fn weekly_rescue_counts_an_oauth_entitlement_once_but_picks_eligible_alias() {
    let now = Utc::now();
    let mut pool = weekly_rescue_pool(now, &[("primary.json", 20.0, 70.0, 20), ("alias.json", 20.0, 90.0, 20)]);
    for (id, model, priority) in [("primary.json", "gemini-pro", 10), ("alias.json", "gemini-flash", 0)] {
        let account = pool.accounts.get_mut(id).unwrap();
        account.refresh = Some("shared-fixture-refresh".into());
        account.models.push(model.into());
        account.priority = priority;
    }
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
    let status = &pool.weekly_rescue_status(now)["gemini"];
    assert!((status.prefix_pressure - 1400.0 / 1200.0).abs() < 1e-12);
    assert!((status.unavoidable_loss_pro_pp - 200.0).abs() < 1e-12);
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    let (picked, reason) = pool.pick_for(&filter, (None, None), &[], now).unwrap();
    assert_eq!((picked.id.as_str(), reason), ("alias.json", "weekly_forecast_rescue"));

    let mock = serve(Router::new()).await;
    let dir = Scratch::new();
    let proxy = fixture(&dir, &mock);
    let other =
        pool::parse_credentials("other.json", &json!({"type":"google","access_token":"access","refresh_token":"other-refresh"}), false)
            .unwrap();
    pool.insert(other);
    for (id, kind, lane) in [("claude.json", "claude", Lane::Claude), ("codex.json", "codex", Lane::Codex)] {
        let mut credentials = pool::parse_credentials(id, &json!({"type":kind,"access_token":id}), false).unwrap();
        credentials[0].refresh = Some(format!("fixture-refresh-{id}"));
        assert_eq!(credentials[0].lane, lane);
        pool.insert(credentials);
    }
    proxy.state.write().await.pool = pool;
    let observations = || async {
        hub_sync::observations(&proxy, "fixture-host", "fixture-user")
            .await
            .into_iter()
            .flat_map(|batch| batch.accounts)
            .map(|account| (account.source_account_id, account.credential_fingerprint))
            .collect::<BTreeMap<_, _>>()
    };
    let first = observations().await;
    let fingerprint = first["primary.json"].as_ref().unwrap();
    assert_eq!(fingerprint.len(), 64);
    assert!(fingerprint.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(first["alias.json"].as_ref().unwrap(), fingerprint);
    assert_ne!(first["other.json"].as_ref().unwrap(), fingerprint);
    assert_eq!(first["claude.json"], None);
    assert_eq!(first["codex.json"], None);
    assert_eq!(observations().await, first);
}

#[test]
fn weekly_rescue_promotes_urgent_ultra_but_not_a_distant_reset() {
    let now = Utc::now();
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    for (hours, expected, reason) in [(19, "agam.json", "weekly_forecast_rescue"), (120, "pro.json", "strategy")] {
        let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, hours), ("pro.json", 1.0, 80.0, 144)]);
        pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
        let (account, actual_reason) = pool.pick_for(&filter, (None, None), &[], now).unwrap();
        assert_eq!((account.id.as_str(), actual_reason), (expected, reason));
        assert_eq!(pool.pick_for(&filter, (None, None), &["agam.json".into()], now).unwrap().0.id, "pro.json");
    }
}

#[test]
fn weekly_rescue_distinguishes_concrete_and_bucket_wide_exhaustion() {
    let now = Utc::now();
    let flash = "gemini-4-flash";
    let pro = "gemini-4-pro";
    let neon = "gemini-4-neon";
    for models in [vec![], vec![flash, pro, neon], vec![flash]] {
        let other_models_eligible = models.len() != 1;
        let mut pool = weekly_rescue_pool(now, &[("ultra.json", 20.0, 70.0, 19), ("pro.json", 1.0, 80.0, 144)]);
        let reset = Some(now + TimeDelta::hours(5));
        let mut flash_window = capacity_window("five_hour", 0.0, reset, now);
        flash_window.scope_model = Some(flash.into());
        let ultra = pool.accounts.get_mut("ultra.json").unwrap();
        ultra.models = models.into_iter().map(str::to_owned).collect();
        ultra.windows.push(flash_window);
        pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
        assert_eq!(pool.weekly_rescue_status(now)["gemini"].rescue_active, other_models_eligible);
        let pick = |pool: &mut Pool, model| {
            let filter = AccountFilter::shared(Lane::Google, model, None);
            let (account, reason) = pool.pick_for(&filter, (None, None), &[], now).unwrap();
            (account.id == "ultra.json", reason)
        };
        assert_eq!(pick(&mut pool, flash), (false, "strategy"));
        for model in [pro, neon] {
            let expected = if other_models_eligible { (true, "weekly_forecast_rescue") } else { (false, "strategy") };
            assert_eq!(pick(&mut pool, model), expected);
        }
        pool.accounts.get_mut("ultra.json").unwrap().windows.push(capacity_window("gemini-5h", 0.0, reset, now));
        assert_eq!(pick(&mut pool, pro), (false, "strategy"));
        assert!(!pool.weekly_rescue_status(now)["gemini"].rescue_active);
    }
}

#[test]
fn weekly_rescue_uses_cumulative_pressure_and_maximum_deficit() {
    let now = Utc::now();
    let mut pool = weekly_rescue_pool(
        now,
        &[("agam.json", 20.0, 8.0, 20), ("pro-a.json", 1.0, 80.0, 21), ("pro-b.json", 1.0, 80.0, 22), ("pro-c.json", 1.0, 80.0, 24)],
    );
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 12.0), now);
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    let (account, reason) = pool.pick_for(&filter, (None, None), &[], now).unwrap();
    assert_eq!((account.id.as_str(), reason), ("agam.json", "weekly_forecast_rescue"));
    let status = &pool.weekly_rescue_status(now)["gemini"];
    assert!((status.prefix_pressure - 400.0 / 288.0).abs() < 1e-12);
    assert_eq!(status.pressure_hours_to_reset, Some(24.0));
    assert!((status.unavoidable_loss_pro_pp - 112.0).abs() < 1e-12, "do not add the earlier 56 pp deficit");
    // The first pressured prefix ends at pro-a. A project narrowed to pro-c
    // cannot rescue, even though its later prefix has the highest pressure.
    pool.accounts.get_mut("pro-c.json").unwrap().project = Some("later".into());
    let narrowed = AccountFilter::shared(Lane::Google, "gemini-flash", Some("later"));
    let (account, reason) = pool.pick_for(&narrowed, (None, None), &[], now).unwrap();
    assert_eq!((account.id.as_str(), reason), ("pro-c.json", "strategy"));
}

#[test]
fn weekly_rescue_fails_closed_with_bad_inputs_or_hard_ineligibility() {
    let now = Utc::now();
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    for case in [
        "missing",
        "expired",
        "missing-evidence",
        "old-evidence",
        "future-evidence",
        "short-history",
        "wrong-lookback",
        "zero",
        "nonfinite",
        "untouched",
        "stale-window",
        "monthly-window",
        "48h-window",
        "5h-blocked",
    ] {
        let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 19), ("pro.json", 1.0, 80.0, 144)]);
        let mut snapshot = weekly_rescue_snapshot(now, "gemini", 60.0);
        let agam = &mut pool.accounts.get_mut("agam.json").unwrap().windows;
        match case {
            "missing" => {}
            "expired" => snapshot.expires_at = now,
            "missing-evidence" => snapshot.buckets[0].latest_observed_at = None,
            "old-evidence" => snapshot.buckets[0].latest_observed_at = Some(now - TimeDelta::minutes(15)),
            "future-evidence" => snapshot.buckets[0].latest_observed_at = Some(now + TimeDelta::seconds(1)),
            "short-history" => snapshot.buckets[0].elapsed_seconds = 3599,
            "wrong-lookback" => snapshot.lookback_hours = 168,
            "zero" => snapshot.buckets[0].demand_pro_pp_per_hour = 0.0,
            "nonfinite" => snapshot.buckets[0].demand_pro_pp_per_hour = f64::NAN,
            "untouched" => agam[0].resets_at = None,
            "stale-window" => agam[0].stale = true,
            "monthly-window" => agam[0].window_duration_mins = Some(43200),
            "48h-window" => agam[0].window_duration_mins = Some(2880),
            "5h-blocked" => {
                let mut blocked = capacity_window("gemini-5h", 0.0, Some(now + TimeDelta::hours(5)), now);
                blocked.scope_model = Some("Gemini".into());
                agam.push(blocked);
            }
            _ => unreachable!(),
        }
        if case != "missing" {
            pool.set_routing_forecast(snapshot, now);
        }
        let (account, reason) = pool.pick_for(&filter, (None, None), &[], now).unwrap();
        assert_eq!((account.id.as_str(), reason), ("pro.json", "strategy"), "{case}");
        assert!(!pool.weekly_rescue_status(now)["gemini"].rescue_active, "{case}");
    }
}

#[test]
fn weekly_rescue_affinity_requires_valid_bucket_evidence() {
    let now = Utc::now();
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    for (case, expected) in
        [("missing", "pro.json"), ("expired", "pro.json"), ("insufficient", "pro.json"), ("active", "agam.json"), ("clear", "agam.json")]
    {
        let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 19), ("pro.json", 1.0, 80.0, 144)]);
        pool.bind(Lane::Google, "warm", "agam.json");
        let mut forecast = weekly_rescue_snapshot(now, "gemini", if case == "clear" { 140.0 } else { 60.0 });
        if case == "expired" {
            forecast.expires_at = now;
        } else if case == "insufficient" {
            forecast.buckets[0].elapsed_seconds = 3599;
        }
        if case != "missing" {
            pool.set_routing_forecast(forecast, now);
        }
        let (account, reason) = pool.pick_for(&filter, (Some("warm"), None), &[], now).unwrap();
        assert_eq!((account.id.as_str(), reason), (expected, if expected == "agam.json" { "affinity" } else { "strategy" }), "{case}");
    }
}

#[test]
fn weekly_rescue_ignores_old_weekly_balance_even_without_stale_flag() {
    let now = Utc::now();
    let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 19), ("pro.json", 1.0, 80.0, 144)]);
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
    assert!(pool.weekly_rescue_status(now)["gemini"].rescue_active);
    let ttl = pool.policy.weekly_forecast_rescue.snapshot_ttl_secs as i64;
    pool.accounts.get_mut("agam.json").unwrap().windows[0].observed_at = Some(now - TimeDelta::seconds(ttl));
    let status = &pool.weekly_rescue_status(now)["gemini"];
    assert!(!status.rescue_active);
    assert_eq!(status.prefix_pressure, 80.0 / (60.0 * 144.0));
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    assert_eq!(pool.pick_for(&filter, (None, None), &["pro.json".into()], now).unwrap().0.id, "agam.json");
}

#[test]
fn weekly_rescue_hysteresis_keeps_warm_affinity_and_preview_is_pure() {
    let now = Utc::now();
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 20), ("pro.json", 1.0, 80.0, 144)]);
    let pick = |pool: &mut Pool, affinity| {
        let (account, reason) = pool.pick_for(&filter, affinity, &[], now).unwrap();
        (account.id, reason)
    };
    let rescue = ("agam.json".into(), "weekly_forecast_rescue");
    let normal = ("pro.json".into(), "strategy");

    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
    assert_eq!(pool.preview(Lane::Google).as_deref(), Some("agam.json"));
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 100.0), now);
    assert_eq!(pick(&mut pool, (None, None)), normal, "preview must not latch rescue");

    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
    pool.bind(Lane::Google, "warm", "pro.json");
    assert_eq!(pick(&mut pool, (None, Some("warm"))), ("pro.json".into(), "affinity"));
    assert_eq!(pick(&mut pool, (None, None)), rescue);
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 100.0), now);
    assert_eq!(pool.preview(Lane::Google).as_deref(), Some("agam.json"));
    assert_eq!(pick(&mut pool, (None, None)), rescue, "0.70 pressure stays active after entry");
    pool.bind(Lane::Google, "ultra", "agam.json");
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 140.0), now);
    assert_eq!(pick(&mut pool, (None, None)), normal);
    assert_eq!(pick(&mut pool, (Some("ultra"), None)), ("agam.json".into(), "affinity"));
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 100.0), now);
    assert_eq!(pick(&mut pool, (None, None)), normal, "0.70 pressure stays inactive after exit");
}

#[test]
fn weekly_rescue_narrowed_picks_do_not_clear_the_latch() {
    let now = Utc::now();
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    for case in ["retry", "project", "worker", "model"] {
        let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 20), ("pro.json", 1.0, 80.0, 144)]);
        let pro = pool.accounts.get_mut("pro.json").unwrap();
        pro.project = Some("only-pro".into());
        pro.refresh = Some("refresh-pro".into());
        pro.models = vec!["gemini-flash".into(), "gemini-pro".into()];
        pool.accounts.get_mut("agam.json").unwrap().models = vec!["gemini-flash".into()];
        pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
        assert_eq!(pool.pick_for(&filter, (None, None), &[], now).unwrap().0.id, "agam.json");
        pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 100.0), now);
        let (narrow, tried) = match case {
            "retry" => (AccountFilter::shared(Lane::Google, "gemini-flash", None), vec!["agam.json".into()]),
            "project" => (AccountFilter::shared(Lane::Google, "gemini-flash", Some("only-pro")), vec![]),
            "model" => (AccountFilter::shared(Lane::Google, "gemini-pro", None), vec![]),
            _ => (AccountFilter { subscriptions_only: true, require_account_project: true, ..filter }, vec![]),
        };
        let (account, reason) = pool.pick_for(&narrow, (None, None), &tried, now).unwrap();
        assert_eq!((account.id.as_str(), reason), ("pro.json", "strategy"), "{case}");
        assert_eq!(pool.pick_for(&filter, (None, None), &[], now).unwrap().0.id, "agam.json", "{case}");
    }
}

#[test]
fn weekly_rescue_worker_traffic_enters_and_maintains_shared_hysteresis() {
    let now = Utc::now();
    let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 20), ("pro.json", 1.0, 80.0, 144)]);
    for account in pool.accounts.values_mut() {
        account.project = Some("worker-project".into());
        account.refresh = Some(format!("refresh-{}", account.id));
    }
    let filter = AccountFilter {
        subscriptions_only: true,
        require_account_project: true,
        ..AccountFilter::shared(Lane::Google, "gemini-flash", Some("worker-project"))
    };
    for demand in [87.5, 100.0] {
        pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", demand), now);
        let (account, reason) = pool.pick_for(&filter, (None, None), &[], now).unwrap();
        assert_eq!((account.id.as_str(), reason), ("agam.json", "weekly_forecast_rescue"), "{demand}");
        assert!(pool.weekly_rescue_status(now)["gemini"].rescue_active);
    }
}

#[test]
fn weekly_rescue_status_ignores_accounts_without_models_in_the_bucket() {
    let now = Utc::now();
    for model in ["claude-opus-4", "gemini-4-argon-pro"] {
        let mut pool = weekly_rescue_pool(now, &[("restricted.json", 20.0, 70.0, 20), ("pro.json", 1.0, 80.0, 144)]);
        pool.accounts.get_mut("restricted.json").unwrap().models = vec![model.into()];
        pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
        let status = &pool.weekly_rescue_status(now)["gemini"];
        assert!(!status.rescue_active, "{model}");
        assert_eq!(status.prefix_pressure, 80.0 / (60.0 * 144.0), "{model}");
    }
}

#[test]
fn weekly_rescue_keys_first_preserves_shared_key_precedence_but_workers_can_rescue() {
    let now = Utc::now();
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 20), ("pro.json", 1.0, 80.0, 144)]);
    for account in pool.accounts.values_mut() {
        account.refresh = Some(format!("refresh-{}", account.id));
    }
    pool.policy.api_key_order = contracts::providers::ApiKeyOrder::KeysFirst;
    pool.insert(pool::parse_credentials("key.json", &json!({"type": "google", "api_key": "test-key"}), false).unwrap());
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);

    assert!(pool.weekly_rescue_status(now)["gemini"].rescue_active);
    let (account, reason) = pool.pick_for(&filter, (None, None), &[], now).unwrap();
    assert_eq!((account.id.as_str(), reason), ("key.json", "strategy"));

    let worker = AccountFilter { subscriptions_only: true, ..filter };
    let (account, reason) = pool.pick_for(&worker, (None, None), &[], now).unwrap();
    assert_eq!((account.id.as_str(), reason), ("agam.json", "weekly_forecast_rescue"));
}

#[test]
fn weekly_rescue_replacement_does_not_carry_latch_across_bucket_evidence_gaps() {
    let now = Utc::now();
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    for incoming_missing in [false, true] {
        let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 20), ("pro.json", 1.0, 80.0, 144)]);
        let mut initial = weekly_rescue_snapshot(now, "gemini", 60.0);
        initial.expires_at = now + TimeDelta::seconds(60);
        pool.set_routing_forecast(initial, now);
        assert_eq!(pool.pick_for(&filter, (None, None), &[], now).unwrap().1, "weekly_forecast_rescue");
        let later = now + TimeDelta::seconds(if incoming_missing { 1 } else { 60 });
        if incoming_missing {
            pool.set_routing_forecast(weekly_rescue_snapshot(later, "gemini-argon", 100.0), later);
        }
        let computed = if incoming_missing { later } else { later - TimeDelta::seconds(1) };
        pool.set_routing_forecast(weekly_rescue_snapshot(computed, "gemini", 100.0), later);
        assert!(!pool.weekly_rescue_status(later)["gemini"].rescue_active);
        let (account, reason) = pool.pick_for(&filter, (None, None), &[], later).unwrap();
        assert_eq!((account.id.as_str(), reason), ("pro.json", "strategy"));
    }
}

#[test]
fn weekly_rescue_status_updates_at_reset_without_another_pick() {
    let now = Utc::now();
    let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 0), ("pro.json", 1.0, 80.0, 144)]);
    let reset = now + TimeDelta::seconds(30);
    pool.accounts.get_mut("agam.json").unwrap().windows[0].resets_at = Some(reset);
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    assert_eq!(pool.pick_for(&filter, (None, None), &[], now).unwrap().0.id, "agam.json");
    let before = &pool.weekly_rescue_status(now)["gemini"];
    assert!(before.rescue_active);
    assert_eq!(before.pressure_hours_to_reset, Some(30.0 / 3600.0));
    assert_eq!(before.prefix_pressure, 2800.0);
    let after = &pool.weekly_rescue_status(reset)["gemini"];
    assert!(!after.rescue_active);
    assert_eq!(after.unavoidable_loss_pro_pp, 0.0);
}

#[tokio::test]
async fn weekly_rescue_sync_invalidates_forecast_and_latch_without_an_ack_forecast() {
    let now = Utc::now();
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 20), ("pro.json", 1.0, 80.0, 144)]);
    let ack = |routing_forecast| contracts::providers::ObservationAck {
        provider_id: "antigravity".into(),
        accounts_upserted: 0,
        samples_inserted: 0,
        grants_upserted: 0,
        recorded_at: now,
        routing_forecast,
    };
    for mut result in [
        Ok(Ok(ack(None))),
        Ok(Err(contracts::client::ClientError::Transport("disconnected".into()))),
        tokio::time::timeout(std::time::Duration::ZERO, std::future::pending()).await,
    ] {
        let forecast = weekly_rescue_snapshot(now, "gemini", 60.0);
        hub_sync::apply_observation_forecast(&mut pool, now, &mut Ok(Ok(ack(Some(forecast)))));
        assert_eq!(pool.pick_for(&filter, (None, None), &[], now).unwrap().0.id, "agam.json");
        hub_sync::apply_observation_forecast(&mut pool, now, &mut result);
        assert_eq!(pool.weekly_rescue_status(now)["gemini"].bucket_demand, None);
        pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 100.0), now);
        assert_eq!(pool.pick_for(&filter, (None, None), &[], now).unwrap().0.id, "pro.json");
    }
}

#[test]
fn weekly_rescue_isolates_gemini_argon_and_3p() {
    let now = Utc::now();
    let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 19), ("pro.json", 1.0, 80.0, 144)]);
    let agam = pool.accounts.get_mut("agam.json").unwrap();
    let reset = Some(now + TimeDelta::hours(19));
    agam.windows.extend([capacity_window("gemini-argon-weekly", 70.0, reset, now), capacity_window("3p-weekly", 70.0, reset, now)]);
    agam.windows[1].scope_model = Some("Weekly quota (shared)".into());
    for forecast_bucket in ["gemini", "gemini-argon", "3p"] {
        pool.set_routing_forecast(weekly_rescue_snapshot(now, forecast_bucket, 60.0), now);
        for (model, bucket) in [("gemini-flash", "gemini"), ("gemini-4-argon-pro", "gemini-argon"), ("claude-opus-4", "3p")] {
            let filter = AccountFilter::shared(Lane::Google, model, None);
            let rescue = forecast_bucket == bucket && bucket != "3p";
            let (account, reason) = pool.pick_for(&filter, (None, None), &[], now).unwrap();
            assert_eq!(account.id, if rescue { "agam.json" } else { "pro.json" }, "{model} with {forecast_bucket}");
            assert_eq!(reason == "weekly_forecast_rescue", rescue, "{model} with {forecast_bucket}");
        }
    }
}

#[test]
fn weekly_rescue_argon_respects_exhausted_canonical_window_with_display_scope() {
    let now = Utc::now();
    let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 19), ("pro.json", 1.0, 80.0, 144)]);
    for account in pool.accounts.values_mut() {
        account.windows[0].window_key = "gemini-argon-weekly".into();
    }
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini-argon", 60.0), now);
    for (key, active) in [("3p-5h", true), ("gemini-argon-5h", false)] {
        let mut blocked = capacity_window(key, 0.0, Some(now + TimeDelta::hours(5)), now);
        blocked.label = "Gemini".into();
        blocked.scope_model = Some("Gemini".into());
        pool.accounts.get_mut("agam.json").unwrap().windows.truncate(1);
        pool.accounts.get_mut("agam.json").unwrap().windows.push(blocked);
        assert_eq!(pool.weekly_rescue_status(now)["gemini-argon"].rescue_active, active, "{key}");
    }
    let ultra = pool.accounts.get_mut("agam.json").unwrap();
    ultra.windows.truncate(1);
    ultra.windows[0].scope_model = Some("Gemini".into());
    assert!(!pool.weekly_rescue_status(now)["gemini-argon"].rescue_active, "contradictory weekly evidence cannot add capacity");

    // Canonical gemini-5h is bucket-wide even when labeled with a concrete Flash scope.
    let mut gemini_pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 19), ("pro.json", 1.0, 80.0, 144)]);
    gemini_pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
    let mut canonical_flash_label = capacity_window("gemini-5h", 0.0, Some(now + TimeDelta::hours(5)), now);
    canonical_flash_label.scope_model = Some("gemini-2.5-flash".into());
    gemini_pool.accounts.get_mut("agam.json").unwrap().windows.push(canonical_flash_label);
    assert!(!gemini_pool.weekly_rescue_status(now)["gemini"].rescue_active, "canonical gemini-5h must exclude unrestricted account");
}

#[test]
fn weekly_rescue_live_touch_only_reserves_the_primary() {
    use contracts::providers::{RollingTouchMode, RollingWindowStarterConfig};
    let now = Utc::now();
    let mut pool =
        weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 19), ("ultra-alternate.json", 20.0, 20.0, 144), ("pro.json", 1.0, 80.0, 144)]);
    for account in pool.accounts.values_mut() {
        account.windows.extend(integrations::providers::antigravity::parse_antigravity_summary(
            &json!({"buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":1.0}]}),
            now,
        ));
    }
    pool.rolling_starter = RollingWindowStarterConfig { enabled: true, mode: RollingTouchMode::LiveOnly, ..Default::default() };
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
    let filter = AccountFilter::shared(Lane::Google, "gemini-flash", None);
    let (primary, reason) = pool.pick_for(&filter, (None, None), &[], now).unwrap();
    assert_eq!(primary.id, "agam.json");
    let (touched, guard, borrowed) = pool.pick_live_touch(&filter, (None, None), &primary, reason, 10, now).unwrap();
    assert_eq!(touched.id, "agam.json");
    assert!(!borrowed);
    assert!(pool.pick_live_touch(&filter, (None, None), &primary, reason, 10, now).is_none());
    pool.bind(Lane::Google, "warm", "agam.json");
    let (alternate, _alternate_guard, borrowed) =
        pool.pick_live_touch(&filter, (Some("warm"), None), &primary, "strategy", 10, now).unwrap();
    assert_eq!(alternate.id, "ultra-alternate.json");
    assert!(borrowed);
    let pro = &pool.accounts["pro.json"];
    assert!(pool.pick_live_touch(&filter, (None, None), pro, reason, 10, now).is_some(), "Pro was never reserved by rescue");
    drop(guard);
}

#[test]
fn weekly_rescue_noncanonical_model_scoped_window_only_promotes_matching_model() {
    let now = Utc::now();
    let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 19), ("pro.json", 1.0, 80.0, 144)]);
    let agam = pool.accounts.get_mut("agam.json").unwrap();
    agam.windows[0].window_key = "seven_day".into();
    agam.windows[0].kind = contracts::providers::QuotaWindowKind::ModelScoped;
    agam.windows[0].scope_model = Some("gemini-2.5-flash".into());
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
    let (pro_account, pro_reason) =
        pool.pick_for(&AccountFilter::shared(Lane::Google, "gemini-2.5-pro", None), (None, None), &[], now).unwrap();
    assert_eq!(pro_account.id, "pro.json");
    assert_ne!(pro_reason, "weekly_forecast_rescue");
    let (flash_account, flash_reason) =
        pool.pick_for(&AccountFilter::shared(Lane::Google, "gemini-2.5-flash", None), (None, None), &[], now).unwrap();
    assert_eq!(flash_account.id, "agam.json");
    assert_eq!(flash_reason, "weekly_forecast_rescue");
}

#[test]
fn weekly_rescue_affinity_requires_usable_local_weekly_deadline() {
    let now = Utc::now();
    let mut pool = weekly_rescue_pool(now, &[("agam.json", 20.0, 70.0, 19), ("pro.json", 1.0, 80.0, 144)]);
    for account in pool.accounts.values_mut() {
        account.windows.clear();
    }
    pool.set_routing_forecast(weekly_rescue_snapshot(now, "gemini", 60.0), now);
    pool.bind(Lane::Google, "warm", "agam.json");
    let (account, reason) =
        pool.pick_for(&AccountFilter::shared(Lane::Google, "gemini-2.5-pro", None), (Some("warm"), None), &[], now).unwrap();
    assert_eq!(account.id, "pro.json");
    assert_eq!(reason, "strategy");
}
