use std::panic::{AssertUnwindSafe, resume_unwind};

use futures_util::FutureExt;
use hub_domain::MIGRATOR;
use sqlx::{PgPool, migrate::Migrate, postgres::PgConnectOptions};
use uuid::Uuid;

#[tokio::test]
async fn legacy_provider_split_preserves_account_history_and_grants() {
    let Ok(url) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return;
    };
    let options: PgConnectOptions = url.parse().unwrap();
    let admin = PgPool::connect_with(options.clone()).await.unwrap();
    let name = format!("hub_test_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let db = PgPool::connect_with(options.database(&name)).await.unwrap();
    let result = AssertUnwindSafe(check_split(db.clone())).catch_unwind().await;
    db.close().await;
    sqlx::query(&format!("drop database {name}")).execute(&admin).await.unwrap();
    if let Err(panic) = result {
        resume_unwind(panic);
    }
}

async fn check_split(db: PgPool) {
    let mut conn = db.acquire().await.unwrap();
    conn.ensure_migrations_table().await.unwrap();
    for migration in MIGRATOR.iter().take_while(|m| m.version < 35) {
        conn.apply(migration).await.unwrap();
    }
    drop(conn);
    let split = MIGRATOR.iter().find(|m| m.version == 35).unwrap();
    let mut before_observation = db.begin().await.unwrap();
    sqlx::query(
        "insert into model_source_grants (id, principal_name, host, unix_user, provider_ids)
                 values ('b7186dbe-e3a9-4ad3-ba09-f2a76bde9a36', 'early-collector', 'atlas', 'can', '[\"opencode\"]')",
    )
    .execute(&mut *before_observation)
    .await
    .unwrap();
    sqlx::raw_sql(&split.sql).execute(&mut *before_observation).await.unwrap();
    let early_grant: serde_json::Value =
        sqlx::query_scalar("select provider_ids from model_source_grants where principal_name = 'early-collector'")
            .fetch_one(&mut *before_observation)
            .await
            .unwrap();
    assert_eq!(early_grant, serde_json::json!(["openai", "opencode-go"]));
    before_observation.commit().await.unwrap();

    let mut conn = db.acquire().await.unwrap();
    sqlx::raw_sql(
        r#"insert into model_provider_instances (id, label, family, router_id) values
            ('opencode', 'OpenCode', 'opencode', 'router-a'), ('openai', 'OpenAI', 'openai', 'router-a'),
            ('claude', 'Claude', 'claude', 'router-a'), ('antigravity', 'Antigravity', 'antigravity', 'router-a');
        insert into model_accounts (provider_id, id, source_account_id, display_name, lane, updated_at) values
            ('opencode', 'opencode:atlas:can:codex', 'atlas:can:codex', 'Legacy Codex', 'codex', '2026-01-03'),
            ('openai', 'openai:atlas:can:codex', 'atlas:can:codex', 'Current Codex', 'codex', '2026-01-01'),
            ('opencode', 'opencode:atlas:can:go-key', 'go-key', 'Go', 'opencode-go', '2026-01-01'),
            ('opencode', 'opencode:atlas:can:fallback', 'local-opencode-go-fallback', 'Go fallback', null, '2026-01-01');
        insert into model_quota_samples (provider_id, account_id, window_key, label, observed_at) values
            ('opencode', 'opencode:atlas:can:codex', 'weekly', 'legacy older', '2026-01-01'),
            ('opencode', 'opencode:atlas:can:codex', 'weekly', 'legacy newest', '2026-01-03'),
            ('openai', 'openai:atlas:can:codex', 'weekly', 'already migrated', '2026-01-02'),
            ('opencode', 'opencode:atlas:can:go-key', 'weekly', 'go history', '2026-01-01');
        insert into model_quota_latest (sample_id, provider_id, account_id, window_key, label, observed_at)
            select id, provider_id, account_id, window_key, label, observed_at from model_quota_samples where label <> 'legacy older';
        insert into model_reset_grants (provider_id, account_id, grant_id, available_count, checked_at) values
            ('opencode', 'opencode:atlas:can:codex', 'codex-credit', 2, '2026-01-02'),
            ('openai', 'openai:atlas:can:codex', 'outdated-credit', 1, '2026-01-01'),
            ('opencode', 'opencode:atlas:can:go-key', 'go-credit', 3, '2026-01-01');
        insert into provider_routing_state (provider_id, router_id, policy, routed_account_ids, rolling_starter,
            lane_preference_revisions, lane_transition_cleared_at, updated_at) values
            ('opencode', 'router-a', '{"preferred_account_id":"opencode:atlas:can:go-key",
                "last_used_account_id":"opencode:atlas:can:go-key", "last_used_at":"2026-01-01T00:00:00Z",
                "applied_preferred_by_lane":{"openai":"opencode:atlas:can:codex","go":"opencode:atlas:can:go-key"}}',
                array['opencode:atlas:can:codex','opencode:atlas:can:go-key'], '{"provider_id":"opencode","enabled":true}',
                '{"__unscoped__":13,"openai":2,"go":4}', '{"__unscoped__":20,"openai":3,"go":5}', '2026-01-03'),
            ('openai', 'router-a', '{"preferred_account_id":"openai:outdated"}', array['openai:outdated'], '{}',
                '{"__unscoped__":12,"codex":8}', '{"__unscoped__":8}', '2026-01-01'),
            ('claude', 'router-a', '{"preferred_account_id":"opencode:atlas:can:go-key"}', null, '{}', '{}', '{}', '2026-01-01'),
            ('antigravity', 'router-a', '{"preferred_account_id":"opencode:atlas:can:go-key"}', null, '{}', '{}', '{}', '2026-01-01');
        insert into model_provider_publishers values
            ('opencode','atlas','can','fleetix-agent-proxy','2026-01-03'),
            ('openai','atlas','can','fleetix-agent-proxy','2026-01-01'),
            ('opencode','atlas','bob','fleetix-agent-proxy','2026-01-01'),
            ('openai','atlas','bob','fleetix-agent-proxy','2026-01-03');
        insert into provider_account_lane_clearances (provider_id, account_id, lane, cleared_at_us) values
            ('opencode', 'opencode:atlas:can:go-key', 'go', 10),
            ('opencode', 'opencode:atlas:can:go-key', 'opencode-go', 20),
            ('opencode', 'opencode:atlas:can:codex', 'go', 30);
        insert into model_source_grants (id, principal_name, host, unix_user, provider_ids) values
            ('b7186dbe-e3a9-4ad3-ba09-f2a76bde9a35','collector','atlas','can','["openai","opencode","claude"]');
        insert into activity_exchanges (id, source_host, source_user, source_exchange_id, client, provider_id, account_id,
            requested_model, effective_model, outcome, occurred_at) values
            ('00c9c151-8aa1-40f7-8fd1-1f30ed01532d','atlas','can','codex-via-opencode','opencode','opencode',
             'opencode:atlas:can:codex','gpt','gpt','ok','2026-01-02'),
            ('5856d230-7bcb-4131-ad65-3f075b32d582','atlas','can','go-via-opencode','opencode','opencode',
             'opencode:atlas:can:go-key','kimi','kimi','ok','2026-01-02'),
            ('5856d230-7bcb-4131-ad65-3f075b32d583','atlas','can','go-unavailable','opencode','opencode',
             null,'kimi','kimi','unavailable','2026-01-02');
        insert into activity_totals (hour_bucket, source, provider_id, account_id, client, effective_model, requests, failures) values
            ('2026-01-02','proxy','opencode','','opencode','kimi',2,2),
            ('2026-01-02','local','opencode','','opencode','kimi',1,0),
            ('2026-01-02','proxy','opencode-go','','opencode','kimi',3,1);
        insert into model_operations (id, provider_id, actor, idempotency_key, request_sha256, command_kind, command, receipt) values
            ('5856d230-7bcb-4131-ad65-3f075b32d584','opencode','test','note','original-hash','account.set_note',
             '{"facet":"account","payload":{"op":"set_note","account_id":"opencode:atlas:can:go-key","note":"opencode:keep this"}}',
             '{"account_id":"opencode:atlas:can:go-key","note":"opencode:keep this too"}'),
            ('5856d230-7bcb-4131-ad65-3f075b32d585','opencode','test','canary','original-hash','probe.run_canary',
             '{"facet":"probe","payload":{"op":"run_canary","account_id":"opencode:atlas:can:go-key","model_id":"kimi"}}',null);
        insert into model_probe_runs (id, kind, provider_id, payload) values
            ('5856d230-7bcb-4131-ad65-3f075b32d585','canary','opencode','{"provider_id":"opencode","model_id":"kimi"}');
        update settings set value =
            '{"tray_slots":[{"id":"go","provider_id":"opencode","account_id":"opencode:atlas:can:go-key"},
                            {"id":"codex","provider_id":"opencode","account_id":"opencode:atlas:can:codex"}]}'
        where key = 'provider_panel_settings';"#,
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    drop(conn);

    MIGRATOR.run(&db).await.unwrap();
    let mut rerun = db.begin().await.unwrap();
    sqlx::raw_sql(&split.sql).execute(&mut *rerun).await.unwrap();
    rerun.commit().await.unwrap();

    let providers: Vec<String> =
        sqlx::query_scalar("select id || ':' || label from model_provider_instances order by id").fetch_all(&db).await.unwrap();
    assert_eq!(providers, ["antigravity:Antigravity", "claude:Claude", "openai:OpenAI", "opencode-go:OpenCode Go"]);
    let accounts: Vec<String> =
        sqlx::query_scalar("select id || ':' || display_name from model_accounts order by id").fetch_all(&db).await.unwrap();
    assert_eq!(
        accounts,
        ["openai:atlas:can:codex:Legacy Codex", "opencode-go:atlas:can:fallback:Go fallback", "opencode-go:atlas:can:go-key:Go"]
    );
    let samples: Vec<String> =
        sqlx::query_scalar("select account_id || ':' || label from model_quota_samples order by id").fetch_all(&db).await.unwrap();
    assert_eq!(
        samples,
        [
            "openai:atlas:can:codex:legacy older",
            "openai:atlas:can:codex:legacy newest",
            "openai:atlas:can:codex:already migrated",
            "opencode-go:atlas:can:go-key:go history"
        ]
    );
    let latest: Vec<String> = sqlx::query_scalar(
        "select w.provider_id || ':' || w.label from model_quota_latest w join model_quota_samples s
         on (w.sample_id, w.account_id, w.provider_id) = (s.id, s.account_id, s.provider_id) order by w.provider_id",
    )
    .fetch_all(&db)
    .await
    .unwrap();
    assert_eq!(latest, ["openai:legacy newest", "opencode-go:go history"]);
    let grants: Vec<String> = sqlx::query_scalar("select account_id || ':' || grant_id from model_reset_grants order by account_id")
        .fetch_all(&db)
        .await
        .unwrap();
    assert_eq!(grants, ["openai:atlas:can:codex:codex-credit", "opencode-go:atlas:can:go-key:go-credit"]);
    let collector: serde_json::Value =
        sqlx::query_scalar("select provider_ids from model_source_grants where principal_name = 'collector'").fetch_one(&db).await.unwrap();
    assert_eq!(collector, serde_json::json!(["claude", "openai", "opencode-go"]));
    let publishers: Vec<String> = sqlx::query_scalar(
        "select provider_id || ':' || source_user || ':' || extract(day from last_observed_at at time zone 'UTC')::int
         from model_provider_publishers order by provider_id, source_user",
    )
    .fetch_all(&db)
    .await
    .unwrap();
    assert_eq!(publishers, ["openai:bob:3", "openai:can:3", "opencode-go:bob:1", "opencode-go:can:3"]);
    type RoutingRow = (Option<Vec<String>>, serde_json::Value, serde_json::Value, serde_json::Value, Option<String>);
    let routing: Vec<RoutingRow> = sqlx::query_as(
        "select routed_account_ids, policy, lane_preference_revisions, lane_transition_cleared_at, rolling_starter ->> 'provider_id'
         from provider_routing_state order by provider_id",
    )
    .fetch_all(&db)
    .await
    .unwrap();
    let [antigravity, claude, codex, go] = routing.as_slice() else { panic!("expected four routes") };
    for route in [antigravity, claude, codex, go] {
        assert_eq!(route.1["preferred_account_id"], "opencode-go:atlas:can:go-key");
    }
    assert_eq!(codex.0.as_deref().unwrap(), ["openai:atlas:can:codex"]);
    assert_eq!(go.0.as_deref().unwrap(), ["opencode-go:atlas:can:go-key"]);
    assert_eq!(codex.1["applied_preferred_by_lane"], serde_json::json!({"codex":"openai:atlas:can:codex"}));
    assert_eq!(go.1["applied_preferred_by_lane"], serde_json::json!({"opencode-go":"opencode-go:atlas:can:go-key"}));
    assert!(codex.1.get("last_used_account_id").is_none());
    assert_eq!(go.1["last_used_account_id"], "opencode-go:atlas:can:go-key");
    assert_eq!(go.1["last_used_at"], "2026-01-01T00:00:00Z");
    assert_eq!(codex.2, serde_json::json!({"__unscoped__":13,"codex":8}));
    assert_eq!(go.2, serde_json::json!({"__unscoped__":13,"opencode-go":4}));
    assert_eq!(codex.3, serde_json::json!({"__unscoped__":20,"codex":3}));
    assert_eq!(go.3, serde_json::json!({"__unscoped__":20,"opencode-go":5}));
    assert_eq!(codex.4.as_deref(), Some("openai"));
    assert_eq!(go.4.as_deref(), Some("openai"));
    let activity: Vec<(String, Option<String>, String)> =
        sqlx::query_as("select provider_id, account_id, client from activity_exchanges order by provider_id, account_id")
            .fetch_all(&db)
            .await
            .unwrap();
    assert_eq!(
        activity,
        [
            ("openai".into(), Some("openai:atlas:can:codex".into()), "opencode".into()),
            ("opencode-go".into(), Some("opencode-go:atlas:can:go-key".into()), "opencode".into()),
            ("opencode-go".into(), None, "opencode".into()),
        ]
    );
    let totals: Vec<(String, String, i64, i64)> =
        sqlx::query_as("select source, provider_id, requests, failures from activity_totals order by source").fetch_all(&db).await.unwrap();
    assert_eq!(totals, [("local".into(), "openai".into(), 1, 0), ("proxy".into(), "opencode-go".into(), 5, 3)]);
    let clearances: Vec<(String, String, String, i64)> =
        sqlx::query_as("select provider_id, account_id, lane, cleared_at_us from provider_account_lane_clearances order by cleared_at_us")
            .fetch_all(&db)
            .await
            .unwrap();
    assert_eq!(
        clearances,
        [
            ("opencode-go".into(), "opencode-go:atlas:can:go-key".into(), "opencode-go".into(), 20),
            ("opencode-go".into(), "opencode-go:atlas:can:codex".into(), "opencode-go".into(), 30),
        ]
    );
    let (provider, payload): (String, serde_json::Value) =
        sqlx::query_as("select provider_id, payload from model_probe_runs").fetch_one(&db).await.unwrap();
    assert_eq!(provider, "opencode-go");
    assert_eq!(payload, serde_json::json!({"provider_id":"opencode-go","model_id":"kimi"}));
    let slots: serde_json::Value = sqlx::query_scalar("select value -> 'tray_slots' from settings where key = 'provider_panel_settings'")
        .fetch_one(&db)
        .await
        .unwrap();
    assert_eq!(
        slots,
        serde_json::json!([
            {"id":"go","provider_id":"opencode-go","account_id":"opencode-go:atlas:can:go-key"},
            {"id":"codex","provider_id":"openai","account_id":"openai:atlas:can:codex"}
        ])
    );
    let (command, receipt, hash): (serde_json::Value, serde_json::Value, String) =
        sqlx::query_as("select command, receipt, request_sha256 from model_operations where idempotency_key = 'note'")
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(command["payload"]["account_id"], "opencode-go:atlas:can:go-key");
    assert_eq!(command["payload"]["note"], "opencode:keep this");
    assert_eq!(receipt["account_id"], "opencode-go:atlas:can:go-key");
    assert_eq!(receipt["note"], "opencode:keep this too");
    assert_eq!(hash, "original-hash");
}
