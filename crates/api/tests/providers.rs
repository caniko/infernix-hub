use contracts::providers::{ActivityIngestBatch, ActivityScope, ProviderCapability, ProviderSummary, RequestPage};
use fleetix_hubd::bootstrap::{self, Settings};
use serde_json::{Value, json};
use uuid::Uuid;

#[tokio::test]
async fn provider_account_errors_survive_migration_and_resolve_independently_over_http() {
    use chrono::{Duration, Utc};
    use contracts::providers::*;
    use contracts::{NotificationPage, Severity};
    use domain::{MIGRATOR, ports::ModelProvider, sqlx};

    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return;
    };
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    let name = format!("t_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{name}"));
    let db = sqlx::PgPool::connect(url.as_str()).await.unwrap();
    let before_17 = sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Borrowed(&MIGRATOR.migrations[..MIGRATOR.migrations.partition_point(|m| m.version < 17)]),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    before_17.run(&db).await.unwrap();
    sqlx::query(
        "insert into model_provider_instances (id, label, family, mode, verification, health)
         values ('test-proxy', 'Test Proxy', 'test', 'fixture', 'fixture_tested', 'degraded')",
    )
    .execute(&db)
    .await
    .unwrap();
    sqlx::query("insert into model_accounts (provider_id, id, source_account_id, display_name) values ('test-proxy', 'primary', 'primary', 'Primary')")
        .execute(&db)
        .await
        .unwrap();
    MIGRATOR.run(&db).await.unwrap();
    let fields: (Option<String>, i32, Option<chrono::DateTime<Utc>>) =
        sqlx::query_as("select error_kind, error_consecutive_count, error_backoff_until from model_accounts").fetch_one(&db).await.unwrap();
    assert_eq!(fields, (None, 0, None));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = Settings::fixture(url.as_str(), &addr.to_string());
    settings.asset_dir = std::env::temp_dir().join(&name);
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    let (state, _) = bootstrap::build(&settings).await.unwrap();
    let token = Uuid::new_v4().to_string();
    domain::system::issue_token(&state.hub.db, "operator", contracts::Role::Operator, Some(token.clone())).await.unwrap();
    let hub = state.hub.clone();
    let server = tokio::spawn(async move { axum::serve(listener, fleetix_hubd::router(state)).await.unwrap() });
    let http = reqwest::Client::new();
    let get = |path: &str| http.get(format!("http://{addr}/v1/{path}")).bearer_auth(&token);
    let post_batch = |batch: &ObservationBatch| {
        http.post(format!("http://{addr}/v1/providers/test-proxy/observations")).bearer_auth(&token).json(batch).send()
    };
    let set_mask = |mask_emails| {
        http.put(format!("http://{addr}/v1/providers/settings"))
            .bearer_auth(&token)
            .json(&ProviderPanelSettings { mask_emails, ..Default::default() })
            .send()
    };
    let alerts = || async {
        get("notifications?state=all").send().await.unwrap().error_for_status().unwrap().json::<NotificationPage>().await.unwrap().items
    };
    let get_accounts = || async {
        get("providers/test-proxy/accounts").send().await.unwrap().error_for_status().unwrap().json::<Vec<ModelAccount>>().await.unwrap()
    };
    let mut batch =
        integrations::providers::FullFixtureModelProvider::new("test-proxy", "Test Proxy", "test").collect().await.unwrap().unwrap();
    batch.accounts.truncate(2);
    batch.accounts[0].id = "primary".into(); // exercises the pre-0017 row's conflict update
    let email = "verification-person@example.test";
    batch.accounts[0].email = Some(email.into());
    batch.accounts[0].masked_email = None;
    batch.accounts[0].enabled = true;
    batch.accounts[0].is_next_pick = true;
    batch.accounts[0].cooldown_until = None;
    batch.accounts[0].enrollment_state = EnrollmentState::Verified;
    batch.accounts[1].id = "backup".into();
    batch.accounts[1].enabled = true;
    let at = chrono::DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap();
    batch.collected_at = at;
    batch.accounts[1].cooldown_until = Some(at + Duration::minutes(5));
    batch.reset_grants.clear();
    batch.health = ProviderHealth::Degraded;
    for account in &mut batch.accounts {
        account.last_error_observed = true;
    }
    batch.account_inventory_complete = true;
    batch.source_publisher = Some("fleetix-agent-proxy".into());
    let error = AccountError {
        kind: AccountErrorKind::VerificationRequired,
        source: AccountErrorSource::OAuthRefresh,
        http_status: Some(403),
        provider_code: Some("VALIDATION_REQUIRED".into()),
        message: "Verify your account".into(),
        action_hint: Some(format!("Sign in again as {email}")),
        action_url: Some("https://example.com".into()),
        occurred_at: at,
        consecutive_count: 1,
        backoff_until: Some(at + Duration::minutes(15)),
    };
    batch.accounts[0].last_error = Some(error.clone());
    batch.accounts[1].last_error = Some(AccountError { kind: AccountErrorKind::QuotaExhausted, backoff_until: None, ..error.clone() });
    set_mask(false).await.unwrap().error_for_status().unwrap();
    post_batch(&batch).await.unwrap().error_for_status().unwrap();
    let persisted: (String, String) =
        sqlx::query_as("select mode, verification from model_provider_instances where id = 'test-proxy'").fetch_one(&db).await.unwrap();
    assert_eq!(persisted, (contracts::AdapterMode::Live.as_str().into(), contracts::Verification::LiveVerified.as_str().into()));
    let newer_fixture_at = at + Duration::seconds(1);
    sqlx::query(
        "insert into model_provider_instances (id, label, family, mode, verification, health, last_observed_at)
         values ('newer-fixture', 'Newer Fixture', 'test', 'fixture', 'fixture_tested', 'healthy', $1)",
    )
    .bind(newer_fixture_at)
    .execute(&db)
    .await
    .unwrap();
    let older_live: ObservationBatch = serde_json::from_value(json!({
        "provider_id":"newer-fixture", "provider_label":"Older Live", "provider_family":"test",
        "source_host":"test", "source_user":"test", "collected_at":at, "health":"offline"
    }))
    .unwrap();
    let operator = domain::providers::internal_operator("test");
    domain::providers::ingest_observations(&hub, &operator, "newer-fixture", older_live).await.unwrap();
    let persisted: (String, String, String, chrono::DateTime<Utc>) =
        sqlx::query_as("select mode, verification, health, last_observed_at from model_provider_instances where id = 'newer-fixture'")
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(persisted, ("live".into(), "live_verified".into(), "healthy".into(), newer_fixture_at));
    let loaded = get_accounts().await;
    let primary = loaded.iter().find(|a| a.id == "primary").unwrap();
    assert_eq!(primary.last_error.as_ref(), Some(&error));
    assert_eq!(primary.status, AccountStatus::Error);
    assert_eq!(loaded.iter().find(|a| a.id == "backup").unwrap().last_error.as_ref().unwrap().kind, AccountErrorKind::QuotaExhausted);
    let assert_pool_only = |items: &[contracts::Notification]| {
        assert!(
            items
                .iter()
                .filter(|n| n.source == "providers-health:test-proxy" && n.resolved_at.is_none())
                .all(|n| n.dedupe_key == "provider:test-proxy:pool:unavailable")
        );
        assert!(!items.iter().any(|n| n.source == "providers:test-proxy" && n.dedupe_key.ends_with(":cooldown")));
    };
    let pool_key = "provider:test-proxy:pool:unavailable";
    let items = alerts().await;
    let find = |items: &[contracts::Notification], key: &str| items.iter().find(|n| n.dedupe_key == key).unwrap().clone();
    assert_pool_only(&items);
    let first_pool_alert = find(&items, pool_key);
    assert!(first_pool_alert.resolved_at.is_none());
    assert_eq!(first_pool_alert.severity, Severity::Critical);
    assert!(!first_pool_alert.title.contains(email) && !first_pool_alert.body.contains(email));

    let post = |path: &str| http.post(format!("http://{addr}/v1/{path}")).bearer_auth(&token);
    post("notifications/ack").json(&json!({"ids":[first_pool_alert.id]})).send().await.unwrap().error_for_status().unwrap();
    let items = alerts().await;
    let pool_ack = find(&items, pool_key);
    assert!(pool_ack.read_at.is_some());
    set_mask(true).await.unwrap().error_for_status().unwrap();
    let items = alerts().await;
    assert_pool_only(&items);
    let masked_pool = find(&items, pool_key);
    assert_eq!(masked_pool.body, pool_ack.body);
    assert!(!masked_pool.title.contains(email) && !masked_pool.body.contains(email));
    assert_eq!(masked_pool.title, pool_ack.title);
    assert_eq!(masked_pool.resolved_at, None);
    assert_eq!((masked_pool.read_at, masked_pool.seq), (pool_ack.read_at, pool_ack.seq));
    batch.accounts[0].last_error.as_mut().unwrap().message = "Please verify. Request ID: unique-2".into();
    batch.accounts[0].last_error.as_mut().unwrap().consecutive_count = 2;
    batch.accounts[0].status_message = None;
    post_batch(&batch).await.unwrap().error_for_status().unwrap();
    let acknowledged = find(&alerts().await, pool_key);
    assert_eq!((acknowledged.read_at, acknowledged.seq), (pool_ack.read_at, pool_ack.seq));
    assert!(get_accounts().await.iter().find(|a| a.id == "primary").unwrap().status_message.as_ref().unwrap().contains("unique-2"));
    batch.accounts[0].last_error.as_mut().unwrap().provider_code = Some("NEW_DIAGNOSTIC_CODE".into());
    post_batch(&batch).await.unwrap().error_for_status().unwrap();
    let updated = find(&alerts().await, pool_key);
    assert!(!updated.body.contains("NEW_DIAGNOSTIC_CODE"));
    assert_eq!(updated.seq, pool_ack.seq);

    let mut legacy = batch.clone();
    legacy.accounts[0].last_error_observed = false;
    legacy.account_inventory_complete = false;
    legacy.accounts[0].last_error = None;
    legacy.accounts[0].status_message = Some("legacy diagnostic".into());
    legacy.accounts.truncate(1);
    post_batch(&legacy).await.unwrap().error_for_status().unwrap();
    assert_eq!(get_accounts().await.len(), 2, "omission from a partial inventory is not removal");
    assert_eq!(get_accounts().await.iter().find(|a| a.id == "primary").unwrap().last_error.as_ref().unwrap().consecutive_count, 2);

    batch.health = ProviderHealth::Degraded;
    batch.accounts[0].last_error = Some(AccountError {
        kind: AccountErrorKind::PermissionDenied,
        provider_code: None,
        action_hint: None,
        action_url: None,
        consecutive_count: 2,
        ..error.clone()
    });
    post_batch(&batch).await.unwrap().error_for_status().unwrap();
    let items = alerts().await;
    assert_pool_only(&items);
    let updated = find(&items, pool_key);
    assert_eq!(updated.id, first_pool_alert.id);
    assert_eq!((updated.read_at, updated.seq), (pool_ack.read_at, pool_ack.seq));

    batch.health = ProviderHealth::Healthy;
    batch.accounts[0].last_error = None;
    let mut delayed = batch.clone();
    delayed.collected_at -= Duration::minutes(1);
    post_batch(&delayed).await.unwrap().error_for_status().unwrap();
    assert!(get_accounts().await.iter().find(|a| a.id == "primary").unwrap().last_error.is_some());
    let previous_observed = batch.accounts[0].last_observed_at.unwrap_or(batch.collected_at);
    batch.accounts[0].last_observed_at = Some(previous_observed - Duration::minutes(1));
    post_batch(&batch).await.unwrap().error_for_status().unwrap();
    assert!(get_accounts().await.iter().find(|a| a.id == "primary").unwrap().last_error.is_some());
    batch.accounts[0].last_observed_at = Some(previous_observed);
    post_batch(&batch).await.unwrap().error_for_status().unwrap();
    let loaded = get_accounts().await;
    let primary = loaded.iter().find(|a| a.id == "primary").unwrap();
    assert!(primary.last_error.is_none());
    assert_eq!(primary.status, AccountStatus::NextPick);
    let cleared: bool = sqlx::query_scalar(
        "select num_nonnulls(error_kind, error_source, error_http_status, error_code, error_message, error_action_hint, error_action_url, error_at, error_backoff_until) = 0
            and error_consecutive_count = 0 from model_accounts where provider_id = 'test-proxy' and id = 'primary'",
    ).fetch_one(&db).await.unwrap();
    assert!(cleared);
    let items = alerts().await;
    assert_pool_only(&items);
    assert!(find(&items, pool_key).resolved_at.is_some());

    // Publisher freshness remains diagnostic, even if an old alert must be cleared on upgrade.
    let mut other = batch.clone();
    other.source_host = "other-live-host".into();
    other.collected_at = at - Duration::minutes(11);
    other.accounts.clear();
    other.status_message = Some("Cookie: session=opaque-header; other=opaque-cookie".into());
    post_batch(&other).await.unwrap().error_for_status().unwrap();
    let stale_key = "provider:test-proxy:collector:legacy:stale";
    domain::sqlx::query(
        "insert into notifications (id, company_id, source, dedupe_key, severity, title)
         values ($1, $2, 'providers-health:test-proxy', $3, 'warning', 'Old publisher alert')",
    )
    .bind(Uuid::new_v4())
    .bind(&hub.config.company_id)
    .bind(stale_key)
    .execute(&db)
    .await
    .unwrap();
    domain::providers::reconcile_provider_health_notifications(&hub).await.unwrap();
    assert!(find(&alerts().await, stale_key).resolved_at.is_some());
    other.collected_at = at;
    post_batch(&other).await.unwrap().error_for_status().unwrap();
    other.collected_at = at - Duration::minutes(12);
    post_batch(&other).await.unwrap().error_for_status().unwrap();
    assert!(find(&alerts().await, stale_key).resolved_at.is_some());
    assert_pool_only(&alerts().await);
    let freshest: chrono::DateTime<Utc> = sqlx::query_scalar(
        "select last_observed_at from model_provider_publishers where provider_id = 'test-proxy' and source_host = 'other-live-host'",
    )
    .fetch_one(&db)
    .await
    .unwrap();
    assert_eq!(freshest, at);

    // A complete inventory owns only its publisher's rows and resolves removals.
    other.collected_at = at + Duration::seconds(1);
    let mut foreign_account = batch.accounts[1].clone();
    foreign_account.id = "other-account".into();
    foreign_account.enabled = false;
    other.accounts.push(foreign_account);
    post_batch(&other).await.unwrap().error_for_status().unwrap();
    batch.accounts[0].last_error = Some(error.clone());
    post_batch(&batch).await.unwrap().error_for_status().unwrap();
    let reopened = find(&alerts().await, pool_key);
    assert!(reopened.resolved_at.is_none() && reopened.read_at.is_none());
    assert!(reopened.seq > pool_ack.seq);
    batch.accounts.remove(0);
    batch.status_message = Some("Cookie: a=opaque-header; b=opaque-cookie".into());
    batch.accounts[0].status_message = Some("clientSecret=opaque-legacy".into());
    batch.accounts[0].last_error = None;
    batch.accounts[0].windows[0].error_reason = Some("refreshToken=opaque-quota".into());
    batch.accounts[0].windows[0].observed_at = Some(at + Duration::seconds(1));
    batch.collected_at = at + Duration::seconds(1);
    let mut cli = batch.clone();
    cli.collected_at = at + Duration::seconds(2);
    cli.account_inventory_complete = false;
    cli.accounts[0].id = "cli-only-account".into();
    cli.accounts[0].enabled = false;
    cli.source_publisher = Some("fleetix-cli-collector".into());
    post_batch(&cli).await.unwrap().error_for_status().unwrap();
    let mut legacy_complete = batch.clone();
    legacy_complete.source_publisher = None;
    post_batch(&legacy_complete).await.unwrap().error_for_status().unwrap();
    assert!(get_accounts().await.iter().any(|a| a.id == "primary"), "legacy snapshots cannot remove accounts");
    post_batch(&batch).await.unwrap().error_for_status().unwrap();
    let loaded = get_accounts().await;
    assert_eq!(loaded.len(), 3);
    assert!(loaded.iter().any(|a| a.id == "other-account"));
    assert!(loaded.iter().any(|a| a.id == "cli-only-account"));
    assert!(!loaded.iter().any(|a| a.id == "primary"));
    let backup = loaded.iter().find(|a| a.id == "backup").unwrap();
    assert!(find(&alerts().await, pool_key).resolved_at.is_some());
    assert!(!backup.status_message.as_ref().unwrap().contains("opaque-legacy"));
    assert!(backup.windows.iter().any(|w| w.error_reason.as_deref() == Some("[redacted]")));
    let saved: Option<String> =
        sqlx::query_scalar("select status_message from model_provider_instances where id = 'test-proxy'").fetch_one(&db).await.unwrap();
    assert_eq!(saved.as_deref(), Some("[redacted]"));

    // One transient diagnostic isn't an outage; a persisted active backoff is.
    batch.accounts[0].cooldown_until = None;
    batch.accounts[0].enrollment_state = EnrollmentState::Verified;
    batch.accounts[0].last_error = Some(AccountError {
        kind: AccountErrorKind::UpstreamUnavailable,
        source: AccountErrorSource::Inference,
        consecutive_count: 1,
        backoff_until: None,
        ..error.clone()
    });
    post_batch(&batch).await.unwrap().error_for_status().unwrap();
    assert_ne!(get_accounts().await.iter().find(|a| a.id == "backup").unwrap().status, AccountStatus::Error);
    assert!(find(&alerts().await, pool_key).resolved_at.is_some());
    let diagnostic = batch.accounts[0].last_error.as_mut().unwrap();
    diagnostic.consecutive_count = 3;
    diagnostic.backoff_until = Some(at + Duration::minutes(2));
    post_batch(&batch).await.unwrap().error_for_status().unwrap();
    assert_eq!(get_accounts().await.iter().find(|a| a.id == "backup").unwrap().status, AccountStatus::Error);
    assert!(find(&alerts().await, pool_key).resolved_at.is_none());

    // Retained inventory can include healthy accounts not admitted by the router.
    sqlx::query(
        "update model_accounts set enabled = true, cooldown_until = null, enrollment_state = 'verified', error_kind = null
                 where provider_id = 'test-proxy' and id = 'other-account'",
    )
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "update model_quota_latest set used_percent = case when account_id = 'backup' then 100 else 0 end,
                    remaining_percent = case when account_id = 'backup' then 0 else 100 end,
                    observation_state = 'measured', stale = false, observed_at = now(), resets_at = now() + interval '1 hour'
                 where provider_id = 'test-proxy'",
    )
    .execute(&db)
    .await
    .unwrap();
    for (members, expected) in [(vec!["backup", "other-account"], false), (vec!["backup"], true), (vec![], false)] {
        sqlx::query(
            "insert into provider_routing_state (provider_id, routed_account_ids) values ('test-proxy', $1)
                     on conflict (provider_id) do update set routed_account_ids = excluded.routed_account_ids",
        )
        .bind(members)
        .execute(&db)
        .await
        .unwrap();
        domain::providers::sync_quota_notifications(&hub, "test-proxy").await.unwrap();
        domain::providers::sync_provider_health_notifications(&hub, "test-proxy").await.unwrap();
        let items = alerts().await;
        assert_eq!(find(&items, pool_key).resolved_at.is_none(), expected);
        assert_eq!(items.iter().any(|n| n.source == "providers:test-proxy" && n.resolved_at.is_none()), expected);
    }

    let entry = |source: &str, key: &str| {
        json!({
            "source":source, "dedupe_key":key, "severity":"warning", "title":"Fixture", "body":"Fixture body"
        })
    };
    for (name, role) in [("fixture-agent", contracts::Role::Agent), ("fixture-procedure", contracts::Role::Procedure)] {
        let writer = Uuid::new_v4().to_string();
        domain::system::issue_token(&db, name, role, Some(writer.clone())).await.unwrap();
        let send = |path: &str, body: Value| http.post(format!("http://{addr}/v1/{path}")).bearer_auth(&writer).json(&body).send();
        for prefix in ["providers:", "providers-health:", "providers-poller:"] {
            let source = format!("{prefix}test-proxy");
            assert_eq!(send("notifications", entry(&source, "allowed-key")).await.unwrap().status(), 422);
            assert_eq!(send("notifications/sync", json!({"source":source, "items":[]})).await.unwrap().status(), 422);
            assert_eq!(
                send("notifications/sync", json!({"source":source, "items":[entry(&source, "allowed-key")]})).await.unwrap().status(),
                422
            );
        }
        assert_eq!(send("notifications", entry(name, pool_key)).await.unwrap().status(), 422);
        assert_eq!(send("notifications/sync", json!({"source":name,"items":[entry(name, pool_key)]})).await.unwrap().status(), 422);
    }
    post("notifications").json(&entry("owner-a", "shared-fixture-key")).send().await.unwrap().error_for_status().unwrap();
    assert_eq!(post("notifications").json(&entry("owner-b", "shared-fixture-key")).send().await.unwrap().status(), 422);
    assert_eq!(
        post("notifications/sync")
            .json(&json!({"source":"owner-b", "items":[entry("owner-b","shared-fixture-key")]}))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    post("notifications/sync").json(&json!({"source":"owner-b", "items":[]})).send().await.unwrap().error_for_status().unwrap();
    assert!(find(&alerts().await, "shared-fixture-key").resolved_at.is_none());
    let conflict = domain::notifications::Raise {
        source: "owner-b".into(),
        dedupe_key: "shared-fixture-key".into(),
        severity: Severity::Critical,
        title: "Conflicting writer".into(),
        body: String::new(),
        subject_type: None,
        subject_id: None,
        url: None,
    };
    assert!(domain::notifications::raise(&hub, &conflict).await.is_err());
    println!("migration 0017 upgrade and provider health alert round-trip verified against PostgreSQL");

    server.abort();
    let _ = server.await;
    hub.db.close().await;
    db.close().await;
    sqlx::query(&format!("drop database {name} with (force)")).execute(&admin).await.unwrap();
    let _ = std::fs::remove_dir_all(settings.asset_dir);
}

#[tokio::test]
async fn fixture_providers_and_activity_over_http() {
    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return;
    };
    let admin = domain::sqlx::PgPool::connect(&base).await.unwrap();
    let name = format!("t_{}", Uuid::new_v4().simple());
    domain::sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{name}"));
    let assets = std::env::temp_dir().join(&name);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = Settings::fixture(url.as_str(), &addr.to_string());
    settings.asset_dir = assets.clone();
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    let (state, _) = bootstrap::build(&settings).await.unwrap();
    for table in ["model_quota_samples", "activity_exchanges"] {
        let sql = format!("select count(*) from {table}");
        let before: i64 = domain::sqlx::query_scalar(&sql).fetch_one(&state.hub.db).await.unwrap();
        assert!(before > 0, "{table} must be seeded");
        let (restarted, _) = bootstrap::build(&settings).await.unwrap();
        let after: i64 = domain::sqlx::query_scalar(&sql).fetch_one(&restarted.hub.db).await.unwrap();
        assert_eq!(before, after, "{table} was reseeded");
        restarted.hub.db.close().await;
    }
    let token = Uuid::new_v4().to_string();
    domain::system::issue_token(&state.hub.db, "operator", contracts::Role::Operator, Some(token.clone())).await.unwrap();
    let db = state.hub.db.clone();
    let hub = state.hub.clone();
    let server = tokio::spawn(async move { axum::serve(listener, fleetix_hubd::router(state)).await.unwrap() });
    let http = reqwest::Client::new();
    let get = |path: &str| http.get(format!("http://{addr}/v1/{path}")).bearer_auth(&token);
    let post = |path: &str| http.post(format!("http://{addr}/v1/{path}")).bearer_auth(&token);

    let list: Vec<ProviderSummary> = get("providers").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(list.len(), 5);
    for (id, label) in [("openai", "OpenAI"), ("opencode-go", "OpenCode Go")] {
        let provider = list.iter().find(|p| p.descriptor.id == id).unwrap();
        assert_eq!(provider.descriptor.label, label);
        assert_eq!(provider.descriptor.family, id);
    }
    let claude = list.iter().find(|p| p.descriptor.id == "claude").unwrap();
    assert!(claude.descriptor.capabilities.contains(&ProviderCapability::SelectLocalAccount));
    let readonly = list.iter().find(|p| p.descriptor.id == "acme-readonly").unwrap();
    assert!(readonly.descriptor.capabilities.is_empty());

    let operation = |account: &str| json!({"idempotency_key":"test-select", "command":{"facet":"account", "payload":{"op":"select_local_account", "account_id":account}}});
    let second = "claude:subscription-2";
    let response = post("providers/acme-readonly/operations").json(&operation(second)).send().await.unwrap();
    assert_eq!(response.status(), 422);
    assert_eq!(response.json::<Value>().await.unwrap()["code"], "capability_unsupported");
    let select = || post("providers/claude/operations").json(&operation(second));
    let first: Value = select().send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let replay: Value = select().send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(first["status"], "succeeded");
    assert_eq!(first["id"], replay["id"]);
    let response = post("providers/claude/operations").json(&operation("claude:subscription-3")).send().await.unwrap();
    assert_eq!(response.status(), 409);
    assert_eq!(response.json::<Value>().await.unwrap()["code"], "idempotency_conflict");
    let changed: ProviderSummary = get("providers/claude").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(changed.active_account_id.as_deref(), Some(second));

    assert_quota_plot_history(&db, get("providers/claude/quota")).await;

    for path in ["overview", "compare", "requests", "traces", "drift", "totals", "thinking", "evals"] {
        let response = get(&format!("activity/{path}")).send().await.unwrap();
        assert_eq!(response.status(), 200, "{path}: {response:?}");
        let body: Value = response.json().await.unwrap();
        assert!(body.is_object() || body.is_array(), "{path}: {body}");
    }

    let fixture = integrations::providers::FullFixtureModelProvider::new("claude", "Claude", "claude");
    let mut batch = fixture.seed_activity();
    let mut event = batch.exchanges.pop().unwrap();
    let secret = "sk-ant-test-super-secret-fixture";
    event.source_exchange_id = name.clone();
    event.session_id = Some(name.clone());
    event.occurred_at = chrono::Utc::now();
    event.error_message = Some(format!("Authorization: Bearer {secret}"));
    let batch = ActivityIngestBatch { exchanges: vec![event], ..batch };
    post("activity/ingest").json(&batch).send().await.unwrap().error_for_status().unwrap();
    let page: RequestPage = get("activity/requests")
        .query(&ActivityScope { limit: Some(1), ..Default::default() })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let exchange = page.items.first().unwrap();
    assert_eq!(exchange.session_id.as_deref(), Some(name.as_str()));
    // Exercise the export redactor independently of the ingest redactor.
    domain::sqlx::query(
        "insert into activity_captures (id, exchange_id, representation, payload, size_bytes) values ($1, $2, 'transformed', $3, $4)",
    )
    .bind(Uuid::new_v4())
    .bind(exchange.id)
    .bind(json!({"authorization":secret,"model":"fixture-model"}))
    .bind(100_i64)
    .execute(&db)
    .await
    .unwrap();
    let preview: Value = post("activity/exports/diagnostic-preview")
        .json(&json!({"exchange_ids":[exchange.id],"include_error_messages":true,"include_transformed_bodies":true}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(preview["exchange_count"], 1);
    assert_eq!(preview["snapshot"]["schema_version"], 1);
    assert!(!preview.to_string().contains(secret));
    assert!(preview.to_string().contains("fixture-model"));
    let archive: Value = post("activity/exports/portable-archive")
        .json(&json!({"session_id":name}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(archive["manifest"]["exchange_count"], 1);
    assert_eq!(archive["manifest"]["capture_count"], 1);
    let jsonl = archive["jsonl"].as_str().unwrap();
    assert!(!jsonl.contains(secret));
    assert!(jsonl.contains("fixture-model"));
    let mut lines = jsonl.lines().map(|line| serde_json::from_str::<Value>(line).unwrap());
    assert_eq!(lines.next().unwrap()["data"], archive["manifest"]);
    assert!(lines.any(|line| line["type"] == "exchange"));

    // Verify "success" outcome (from agent proxy) counts as non-failure and keyset cursor paginates ties.
    let tie_ts = chrono::Utc::now() - chrono::Duration::seconds(5);
    let mut tie_events = Vec::new();
    for idx in 0..3 {
        let mut ev = fixture.seed_activity().exchanges.pop().unwrap();
        ev.source_exchange_id = format!("{name}-tie-{idx}");
        ev.session_id = Some(format!("{name}-tie-session"));
        ev.occurred_at = tie_ts;
        ev.outcome = "success".into();
        ev.error_message = None;
        tie_events.push(ev);
    }
    post("activity/ingest")
        .json(&ActivityIngestBatch { source_host: "test-host".into(), source_user: "test-user".into(), exchanges: tie_events })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let p1: RequestPage = get("activity/requests")
        .query(&ActivityScope { search: Some(format!("{name}-tie-session")), limit: Some(2), ..Default::default() })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p1.items.len(), 2);
    let cursor = p1.next_cursor.clone().expect("first page must emit next_cursor");
    let p2: RequestPage = get("activity/requests")
        .query(&ActivityScope { search: Some(format!("{name}-tie-session")), limit: Some(2), cursor: Some(cursor), ..Default::default() })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p2.items.len(), 1);
    assert!(p2.next_cursor.is_none());
    assert!(!p1.items.iter().any(|r| r.id == p2.items[0].id));

    let failed_ties: RequestPage = get("activity/requests")
        .query(&ActivityScope { search: Some(format!("{name}-tie-session")), outcome: Some("failed".into()), ..Default::default() })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(failed_ties.items.is_empty(), "'success' outcome must not match outcome=failed");

    let tie_overview: Value = get("activity/overview")
        .query(&ActivityScope { search: Some(format!("{name}-tie-session")), ..Default::default() })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(tie_overview["requests"], 3);
    assert_eq!(tie_overview["failures"], 0);

    // Verify totals() grand_total is uncapped even when hourly buckets exceed LIMIT 366.
    let base_hour = chrono::Utc::now() - chrono::Duration::days(30);
    for h in 0..370i64 {
        let bucket = base_hour + chrono::Duration::hours(h);
        domain::sqlx::query(
            "insert into activity_totals
                (hour_bucket, source, provider_id, account_id, client, effective_model, effort,
                 requests, failures, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
                 thinking_tokens, api_equivalent_cost_usd, unpriced_requests)
             values ($1, 'proxy', 'claude', 'acct-totals', 't3code', 'totals-cap-model', '',
                     1, 0, 10, 5, 0, 0, 0, 0.01, 0)
             on conflict do nothing",
        )
        .bind(bucket)
        .execute(&db)
        .await
        .unwrap();
    }
    let totals_resp: Value = get("activity/totals")
        .query(&[("granularity", "hour"), ("model", "totals-cap-model")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(totals_resp["buckets"].as_array().unwrap().len(), 366);
    assert_eq!(totals_resp["grand_total"]["requests"], 370);

    // Verify collector claim scope grants, active 5-min lease, and receipt ownership.
    let collector_a = Uuid::new_v4().to_string();
    let collector_b = Uuid::new_v4().to_string();
    domain::system::issue_token(&db, "collector-a", contracts::Role::Collector, Some(collector_a.clone())).await.unwrap();
    domain::system::issue_token(&db, "collector-b", contracts::Role::Collector, Some(collector_b.clone())).await.unwrap();
    domain::sqlx::query(
        "insert into model_source_grants (id, principal_name, host, unix_user, provider_ids, can_claim_operations)
         values ($1, 'collector-a', 'host-a', 'alice', '[\"claude\"]'::jsonb, true),
                ($2, 'collector-b', 'host-b', 'bob', '[\"claude\"]'::jsonb, true)",
    )
    .bind(Uuid::new_v4())
    .bind(Uuid::new_v4())
    .execute(&db)
    .await
    .unwrap();
    let lease_router_id: Option<String> = domain::sqlx::query_scalar(
        "select coalesce((select router_id from provider_routing_state where provider_id = 'claude'), (select router_id from model_provider_instances where id = 'claude'))",
    )
    .fetch_one(&db)
    .await
    .unwrap();
    let op_id = Uuid::new_v4();
    domain::sqlx::query(
        "insert into model_operations
            (id, provider_id, actor, idempotency_key, request_sha256, command_kind, command, status, target_host, target_user, router_id)
         values ($1, 'claude', 'operator', 'lease-test-op', 'sha-test', 'quota.refresh',
                 '{\"facet\":\"quota\",\"payload\":{\"op\":\"refresh_quota\",\"account_id\":null}}'::jsonb, 'pending', 'host-a', 'alice', $2)",
    )
    .bind(op_id)
    .bind(&lease_router_id)
    .execute(&db)
    .await
    .unwrap();
    // collector-b cannot claim host-a/alice operations.
    let forbidden_claim = http
        .post(format!("http://{addr}/v1/providers/operations/claim"))
        .bearer_auth(&collector_b)
        .json(&json!({"host":"host-a","unix_user":"alice","provider_ids":["claude"],"router_id":lease_router_id,"limit":5}))
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden_claim.status(), 403);
    // collector-a claims the pending operation once; immediate re-claim returns empty while leased.
    let claimed_1: Vec<Value> = http
        .post(format!("http://{addr}/v1/providers/operations/claim"))
        .bearer_auth(&collector_a)
        .json(&json!({"host":"host-a","unix_user":"alice","provider_ids":["claude"],"router_id":lease_router_id,"limit":5}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(claimed_1.len(), 1);
    assert_eq!(claimed_1[0]["id"], op_id.to_string());
    let claimed_2: Vec<Value> = http
        .post(format!("http://{addr}/v1/providers/operations/claim"))
        .bearer_auth(&collector_a)
        .json(&json!({"host":"host-a","unix_user":"alice","provider_ids":["claude"],"router_id":lease_router_id,"limit":5}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(claimed_2.is_empty(), "actively leased operation must not be re-claimed");
    // collector-b cannot report a receipt for collector-a's claimed operation.
    let bad_receipt = http
        .post(format!("http://{addr}/v1/providers/operations/{op_id}/receipt"))
        .bearer_auth(&collector_b)
        .json(&json!({"status":"succeeded","receipt":{"ok":true}}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_receipt.status(), 403);

    // collector-b cannot ingest activity for host-a/alice or for an ungranted provider.
    let mut foreign_ev = fixture.seed_activity().exchanges.pop().unwrap();
    foreign_ev.source_exchange_id = format!("{name}-forged-1");
    foreign_ev.occurred_at = chrono::Utc::now() - chrono::Duration::seconds(3);
    let bad_ingest_source = http
        .post(format!("http://{addr}/v1/activity/ingest"))
        .bearer_auth(&collector_b)
        .json(&ActivityIngestBatch { source_host: "host-a".into(), source_user: "alice".into(), exchanges: vec![foreign_ev.clone()] })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_ingest_source.status(), 403);
    foreign_ev.source_exchange_id = format!("{name}-forged-2");
    foreign_ev.provider_id = "openai".into();
    let bad_ingest_provider = http
        .post(format!("http://{addr}/v1/activity/ingest"))
        .bearer_auth(&collector_b)
        .json(&ActivityIngestBatch { source_host: "host-b".into(), source_user: "bob".into(), exchanges: vec![foreign_ev] })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_ingest_provider.status(), 403);

    // Verify trace_detail computes known_subtotal_cost_usd over reachable descendants.
    let root_sid = format!("{name}-root");
    let child_sid = format!("{name}-child");
    let mut root_ev = fixture.seed_activity().exchanges.pop().unwrap();
    root_ev.source_exchange_id = format!("{name}-trace-root");
    root_ev.session_id = Some(root_sid.clone());
    root_ev.parent_session_id = None;
    root_ev.effective_model = "claude-sonnet-4-6".into();
    root_ev.input_tokens = 1_000_000;
    root_ev.output_tokens = 0;
    root_ev.cache_read_tokens = 0;
    root_ev.cache_write_tokens = 0;
    root_ev.thinking_tokens = 0;
    root_ev.occurred_at = chrono::Utc::now() - chrono::Duration::seconds(4);
    let mut child_ev = root_ev.clone();
    child_ev.source_exchange_id = format!("{name}-trace-child");
    child_ev.session_id = Some(child_sid.clone());
    child_ev.parent_session_id = Some(root_sid.clone());
    child_ev.input_tokens = 2_000_000;
    child_ev.occurred_at = chrono::Utc::now() - chrono::Duration::seconds(3);
    post("activity/ingest")
        .json(&ActivityIngestBatch { source_host: "test-host".into(), source_user: "test-user".into(), exchanges: vec![root_ev, child_ev] })
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let trace: Value = get(&format!("activity/traces/{root_sid}")).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let nodes = trace["nodes"].as_array().unwrap();
    let root_node = nodes.iter().find(|n| n["session_id"] == root_sid).unwrap();
    let child_node = nodes.iter().find(|n| n["session_id"] == child_sid).unwrap();
    let root_own = root_node["own_cost_usd"].as_f64().unwrap();
    let child_own = child_node["own_cost_usd"].as_f64().unwrap();
    let root_sub = root_node["known_subtotal_cost_usd"].as_f64().unwrap();
    assert!(root_own > 0.0 && child_own > 0.0);
    assert!((root_sub - (root_own + child_own)).abs() < 1e-6, "root subtotal {root_sub} must equal own {root_own} + child {child_own}");

    // Verify DeleteGroup side effect removes the key group from the database.
    let groups: Vec<Value> = get("providers/claude/key-groups").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let group_id = groups[0]["id"].as_str().expect("fixture provider must have a seeded key group").to_string();
    let del_op: Value = post("providers/claude/operations")
        .json(&json!({
            "idempotency_key": "delete-temp-group",
            "command": {"facet": "key_group", "payload": {"op": "delete_group", "group_id": group_id}}
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del_op["status"], "succeeded");
    let group_still_exists: bool = domain::sqlx::query_scalar("select exists(select 1 from model_key_groups where id = $1)")
        .bind(&group_id)
        .fetch_one(&db)
        .await
        .unwrap();
    assert!(!group_still_exists, "delete_group operation must remove model_key_groups row");

    // Verify RunCanary persists into model_probe_runs and surfaces in activity/drift.
    let canary_op: Value = post("providers/claude/operations")
        .json(&json!({
            "idempotency_key": "canary-persist-test",
            "command": {"facet": "probe", "payload": {"op": "run_canary", "model_id": "claude-sonnet-4-6", "effort": "medium", "account_id": null}}
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(canary_op["status"], "succeeded");
    let drift: Value = get("activity/drift").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert!(
        drift["recent_canaries"].as_array().unwrap().iter().any(|c| c["id"] == canary_op["id"]),
        "completed canary must appear in drift.recent_canaries"
    );

    // Verify duplicate receipt retries are idempotent and do not re-apply routing revision bumps.
    let (rev_before, claude_router_id): (i64, Option<String>) =
        domain::sqlx::query_as("select revision, router_id from provider_routing_state where provider_id = 'claude'")
            .fetch_one(&db)
            .await
            .unwrap();
    let route_op_id = Uuid::new_v4();
    domain::sqlx::query(
        "insert into model_operations
            (id, provider_id, actor, idempotency_key, request_sha256, command_kind, command, status, target_host, target_user, expected_revision, router_id)
         values ($1, 'claude', 'operator', 'idemp-receipt-op', 'sha-idemp', 'routing.set_pool_override',
                 '{\"facet\":\"routing\",\"payload\":{\"op\":\"set_pool_override\",\"account_id\":null}}'::jsonb,
                 'pending', 'host-a', 'alice', $2, $3)",
    )
    .bind(route_op_id)
    .bind(rev_before)
    .bind(&claude_router_id)
    .execute(&db)
    .await
    .unwrap();
    let claimed_route: Vec<Value> = http
        .post(format!("http://{addr}/v1/providers/operations/claim"))
        .bearer_auth(&collector_a)
        .json(&json!({"host":"host-a","unix_user":"alice","provider_ids":["claude"],"router_id":claude_router_id,"limit":5}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(claimed_route.len(), 1);
    assert_eq!(claimed_route[0]["id"], route_op_id.to_string());
    for _ in 0..2 {
        http.post(format!("http://{addr}/v1/providers/operations/{route_op_id}/receipt"))
            .bearer_auth(&collector_a)
            .json(&json!({"status":"succeeded","receipt":{"applied":true,"revision":rev_before + 1}}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    let rev_after: i64 = domain::sqlx::query_scalar("select revision from provider_routing_state where provider_id = 'claude'")
        .fetch_one(&db)
        .await
        .unwrap();
    assert_eq!(rev_after, rev_before + 1, "duplicate receipt retry must not re-apply side effects");

    // Verify export_evals?include_bodies=false omits replay response_preview as well as prompt_text.
    let eval_created: Value = post("activity/evals")
        .json(&json!({
            "name": "body-redaction-eval",
            "provider_id": "claude",
            "model_id": "claude-sonnet-4-6",
            "prompt_text": "SECRET_PROMPT_BODY",
            "expected_outcome": "ok",
            "predicates": []
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let eval_id = Uuid::parse_str(eval_created["id"].as_str().unwrap()).unwrap();
    domain::sqlx::query(
        "insert into model_eval_replays (id, case_id, model_id, actual_outcome, response_preview, passed)
         values ($1, $2, 'claude-sonnet-4-6', 'ok', 'SECRET_REPLAY_RESPONSE', true)",
    )
    .bind(Uuid::new_v4())
    .bind(eval_id)
    .execute(&db)
    .await
    .unwrap();
    let exported: Value = get("activity/evals/export")
        .query(&[("include_bodies", "false")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!exported.to_string().contains("SECRET_PROMPT_BODY"));
    assert!(!exported.to_string().contains("SECRET_REPLAY_RESPONSE"));

    let provider_path = "providers/antigravity";
    let seeded: ProviderSummary = get(provider_path).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let accounts: Vec<_> = (0..4)
        .map(|i| {
            let id = format!("antigravity:atlas:tester:live-{i}");
            let mut account = seeded.accounts[0].clone();
            account.id = id;
            account.enabled = true;
            account.credential_fingerprint = None;
            account
        })
        .collect();
    let mut routing: Value = get("providers/antigravity/routing").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    routing["router_id"] = json!("fleetix-proxy");
    routing["runtime"]["router_id"] = json!("fleetix-proxy");
    let reported_at = chrono::Utc::now();
    let mut batch = json!({
        "provider_id": "antigravity", "provider_label": "Antigravity", "provider_family": "antigravity",
        "source_host": "atlas", "source_user": "tester", "collected_at": reported_at,
        "source_publisher": "fleetix-agent-proxy", "account_inventory_complete": true,
        "router_id": "fleetix-proxy", "routing_status": routing, "accounts": accounts,
    });
    let observe = |batch: &Value| post("providers/antigravity/observations").json(batch);
    observe(&batch).send().await.unwrap().error_for_status().unwrap();
    let current: ProviderSummary = get(provider_path).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(current.account_count, 4);
    assert_eq!(current.enabled_accounts, 4);
    assert_eq!(current.pools[0].eligible_accounts, 4);
    assert_eq!(current.accounts.len(), seeded.accounts.len() + 4);
    assert!(current.routed_account_ids.unwrap().iter().all(|id| id.starts_with("antigravity:atlas:tester:")));
    let quota: contracts::providers::ProviderQuotaReport =
        get("providers/antigravity/quota").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(quota.accounts.len(), 4);
    assert!(!quota.samples.is_empty());
    assert!(quota.samples.iter().all(|s| s.account_id.starts_with("antigravity:atlas:tester:")));

    let mut delayed = batch.clone();
    delayed["source_host"] = json!("other-host");
    delayed["collected_at"] = json!(reported_at - chrono::Duration::seconds(1));
    delayed["accounts"] = json!([]);
    observe(&delayed).send().await.unwrap().error_for_status().unwrap();
    let current: ProviderSummary = get(provider_path).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(current.account_count, 4, "an older complete report cannot replace membership");

    batch["accounts"] = json!([]);
    batch["account_inventory_complete"] = json!(false);
    observe(&batch).send().await.unwrap().error_for_status().unwrap();
    let current: ProviderSummary = get(provider_path).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(current.account_count, 4, "partial reports cannot set membership");

    batch["account_inventory_complete"] = json!(true);
    batch["collected_at"] = json!(reported_at + chrono::Duration::seconds(1));
    observe(&batch).send().await.unwrap().error_for_status().unwrap();
    batch["router_id"] = json!("other-router");
    batch["routing_status"]["router_id"] = json!("other-router");
    batch["accounts"] = json!([accounts[0]]);
    observe(&batch).send().await.unwrap().error_for_status().unwrap();
    let current: ProviderSummary = get(provider_path).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(current.account_count, 0);
    assert!(current.routed_account_ids.unwrap().is_empty());
    assert_eq!(current.accounts.len(), seeded.accounts.len() + 4, "an empty pool does not imply empty inventory");
    let quota: contracts::providers::ProviderQuotaReport =
        get("providers/antigravity/quota").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert!(quota.accounts.is_empty() && quota.pools.is_empty() && quota.samples.is_empty());
    let inventory: Vec<contracts::providers::ModelAccount> =
        get("providers/antigravity/accounts").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(inventory.len(), current.accounts.len(), "inventory remains accessible independently of the pool");
    let historical: contracts::providers::ProviderQuotaReport = get("providers/antigravity/quota")
        .query(&[("account_id", &seeded.accounts[0].id)])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!historical.samples.is_empty());
    assert!(historical.samples.iter().all(|s| s.account_id == seeded.accounts[0].id));

    let other_path = "providers/openai";
    let before: ProviderSummary = get(other_path).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert!(before.account_count > 0 && !before.pools.is_empty());
    let mut routing: Value = get("providers/openai/routing").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    routing["router_id"] = json!("fleetix-proxy");
    batch["provider_id"] = json!("openai");
    batch["provider_label"] = json!("OpenAI");
    batch["provider_family"] = json!("openai");
    batch["router_id"] = json!("fleetix-proxy");
    batch["accounts"] = json!([]);
    batch["routing_status"] = routing;
    post("providers/openai/observations").json(&batch).send().await.unwrap().error_for_status().unwrap();
    let after: ProviderSummary = get(other_path).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(after.account_count, before.account_count, "providers outside Antigravity keep existing quota sources");
    assert!(after.routed_account_ids.is_none());
    let quota: contracts::providers::ProviderQuotaReport =
        get("providers/openai/quota").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(quota.accounts.len(), before.account_count);
    assert!(!quota.samples.is_empty());

    assert_capacity_over_http(&db, &get, &post).await;
    assert_sql_forecast_parity(&db, &get).await;
    assert_collector_operation_lookup(&db, &http, addr, &token).await;
    assert_activity_capture_retention(&hub, &post).await;
    assert_activity_ingest_replay_and_clear(&db, &post).await;
    assert_proxy_inventory_reconciles_collectors(&hub).await;
    assert_proxy_quota_reconciles_disabled_windows(&hub).await;
    assert_split_operation_replay(&hub).await;

    server.abort();
    let _ = server.await;
    db.close().await;
    domain::sqlx::query(&format!("drop database {name} with (force)")).execute(&admin).await.unwrap();
    let _ = std::fs::remove_dir_all(assets);
}

#[tokio::test]
async fn omp_partial_observations_preserve_weekly_quota_and_opencode_routing() {
    use contracts::providers::{ModelAccount, ObservationAck, RoutingView};
    use domain::sqlx;

    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed API test");
        return;
    };
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    let name = format!("t_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{name}"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = Settings::fixture(url.as_str(), &addr.to_string());
    settings.asset_dir = std::env::temp_dir().join(&name);
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    let (state, _) = bootstrap::build(&settings).await.unwrap();
    let db = state.hub.db.clone();
    let operator = Uuid::new_v4().to_string();
    let collector = Uuid::new_v4().to_string();
    domain::system::issue_token(&db, "operator", contracts::Role::Operator, Some(operator.clone())).await.unwrap();
    domain::system::issue_token(&db, "omp-collector", contracts::Role::Collector, Some(collector.clone())).await.unwrap();
    sqlx::query(
        "insert into model_source_grants (id, principal_name, host, unix_user, provider_ids, evidence_kinds, can_claim_operations)
         values ($1, 'omp-collector', 'atlas', 'can', '[\"omp\"]', '[\"account_inventory\",\"quota_windows\"]', false)",
    )
    .bind(Uuid::new_v4())
    .execute(&db)
    .await
    .unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, fleetix_hubd::router(state)).await.unwrap() });
    let http = reqwest::Client::new();
    let get = |path: &str| http.get(format!("http://{addr}/v1/{path}")).bearer_auth(&operator);
    let post = |path: &str, token: &str| http.post(format!("http://{addr}/v1/{path}")).bearer_auth(token);
    let at = chrono::Utc::now();

    post("providers/openai/observations", &operator)
        .json(&json!({
            "provider_id": "openai", "provider_label": "OpenAI", "provider_family": "openai",
            "source_host": "atlas", "source_user": "can", "source_publisher": "fleetix-agent-proxy",
            "collected_at": at, "router_id": "fleetix-proxy", "capabilities": ["set_pool_override"],
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let opencode_routing =
        || async { get("providers/openai/routing").send().await.unwrap().error_for_status().unwrap().json::<RoutingView>().await.unwrap() };
    let before = opencode_routing().await;
    assert_eq!(before.router_id.as_deref(), Some("fleetix-proxy"));

    let id = "omp:atlas:can:0123456789abcdef";
    let batch = |at, limits: &[(&str, &str, &str, f64)]| {
        let samples: Vec<_> = limits
            .iter()
            .map(|(key, label, kind, remaining)| {
                json!({
                    "account_id": id, "observed_at": at,
                    "window": {
                        "window_key": key, "label": label, "kind": kind, "unit": "percent",
                        "remaining_percent": remaining, "observed_at": at, "observation_state": "measured",
                    },
                })
            })
            .collect();
        post("providers/omp/observations", &collector).json(&json!({
            "provider_id": "omp", "provider_label": "OpenAI Codex (OMP)", "provider_family": "openai",
            "source_host": "atlas", "source_user": "can", "source_publisher": "omp-usage-tracker:0123456789abcdef",
            "collected_at": at, "health": "healthy", "evidence_kinds": ["account_inventory", "quota_windows"],
            "accounts": [{
                "provider_id": "omp", "id": id, "source_account_id": "0123456789abcdef",
                "display_name": "OMP Codex account", "lane": "codex", "lane_observed": true,
                "status": "ready", "enrollment_state": "verified", "last_observed_at": at,
                "windows": [],
            }],
            "quota_samples": samples,
        }))
    };
    let ack: ObservationAck = batch(at, &[("primary_window", "Weekly", "weekly", 60.0), ("session_window", "5-hour", "session", 80.0)])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ack.accounts_upserted, 1);
    assert_eq!(ack.samples_inserted, 2);

    // Replaying an identical observation at the same timestamp must not append duplicate history.
    let replay: ObservationAck = batch(at, &[("primary_window", "Weekly", "weekly", 60.0), ("session_window", "5-hour", "session", 80.0)])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replay.samples_inserted, 0);
    let sample_count: i64 =
        sqlx::query_scalar("select count(*) from model_quota_samples where provider_id = 'omp'").fetch_one(&db).await.unwrap();
    assert_eq!(sample_count, 2);

    // Scoped omp-collector must be denied other providers, ungranted evidence kinds, routing claims, and activity ingest.
    let forbidden_opencode = post("providers/openai/observations", &collector)
        .json(&json!({
            "provider_id": "openai", "provider_label": "OpenAI", "provider_family": "openai",
            "source_host": "atlas", "source_user": "can", "collected_at": at,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden_opencode.status(), 403);
    let forbidden_evidence = post("providers/omp/observations", &collector)
        .json(&json!({
            "provider_id": "omp", "provider_label": "OpenAI Codex (OMP)", "provider_family": "openai",
            "source_host": "atlas", "source_user": "can", "collected_at": at,
            "evidence_kinds": ["account_inventory", "request_metadata"],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden_evidence.status(), 403);
    let forbidden_router = post("providers/omp/observations", &collector)
        .json(&json!({
            "provider_id": "omp", "provider_label": "OpenAI Codex (OMP)", "provider_family": "openai",
            "source_host": "atlas", "source_user": "can", "collected_at": at,
            "router_id": "rogue-router",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden_router.status(), 403);
    let forbidden_activity = post("activity/ingest", &collector)
        .json(&json!({
            "source_host": "atlas", "source_user": "can", "exchanges": [],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden_activity.status(), 403);

    // S4: account-level preference / next-pick claims are denied for restricted collectors.
    for extra in [json!({"is_preferred": true}), json!({"is_preferred_observed": true}), json!({"is_next_pick": true})] {
        let mut account = json!({
            "provider_id": "omp", "id": id, "source_account_id": "0123456789abcdef",
            "display_name": "OMP Codex account", "lane": "codex", "lane_observed": true,
            "status": "ready", "enrollment_state": "verified", "last_observed_at": at, "windows": [],
        });
        account.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        let resp = post("providers/omp/observations", &collector)
            .json(&json!({
                "provider_id": "omp", "provider_label": "OpenAI Codex (OMP)", "provider_family": "openai",
                "source_host": "atlas", "source_user": "can", "collected_at": at,
                "accounts": [account],
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 403);
    }

    // S1, S2, S3, S5, S6: mixed wildcard, empty complete inventory, routing recent_logs, and attempt-level activity checks.
    let meta_collector = Uuid::new_v4().to_string();
    domain::system::issue_token(&db, "meta-collector", contracts::Role::Collector, Some(meta_collector.clone())).await.unwrap();
    sqlx::query(
        "insert into model_source_grants (id, principal_name, host, unix_user, provider_ids, evidence_kinds, can_claim_operations)
         values ($1, 'meta-collector', 'atlas', 'can', '[\"omp\",\"*\"]', '[\"quota_windows\",\"request_metadata\"]', true)",
    )
    .bind(Uuid::new_v4())
    .execute(&db)
    .await
    .unwrap();
    // S2: mixed ["omp", "*"] must not act as an unrestricted wildcard for opencode.
    assert_eq!(
        post("providers/openai/observations", &meta_collector)
            .json(&json!({
                "provider_id": "openai", "provider_label": "OpenAI", "provider_family": "openai",
                "source_host": "atlas", "source_user": "can", "collected_at": at,
            }))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    // S3: empty account_inventory_complete=true requires AccountInventory.
    assert_eq!(
        post("providers/omp/observations", &meta_collector)
            .json(&json!({
                "provider_id": "omp", "provider_label": "OpenAI Codex (OMP)", "provider_family": "openai",
                "source_host": "atlas", "source_user": "can", "collected_at": at,
                "account_inventory_complete": true, "accounts": [],
            }))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    // S5: routing_status.recent_logs requires RequestMetadata even when can_claim_operations=true.
    let routing_only = Uuid::new_v4().to_string();
    domain::system::issue_token(&db, "routing-only", contracts::Role::Collector, Some(routing_only.clone())).await.unwrap();
    sqlx::query(
        "insert into model_source_grants (id, principal_name, host, unix_user, provider_ids, evidence_kinds, can_claim_operations)
         values ($1, 'routing-only', 'atlas', 'can', '[\"omp\"]', '[\"account_inventory\"]', true)",
    )
    .bind(Uuid::new_v4())
    .execute(&db)
    .await
    .unwrap();
    assert_eq!(
        post("providers/omp/observations", &routing_only)
            .json(&json!({
                "provider_id": "omp", "provider_label": "OpenAI Codex (OMP)", "provider_family": "openai",
                "source_host": "atlas", "source_user": "can", "collected_at": at,
                "routing_status": {
                    "provider_id": "omp", "revision": 1, "policy": {}, "clients": [], "lockouts": [], "rolling_starter": {},
                    "recent_logs": [{
                        "at": at, "stream": "proxy", "level": "info", "message": "routed request",
                    }],
                },
            }))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    // S1 & S6: attempt-level body capture, ambiguous capture representation, and cross-provider attempts.
    let activity_payload = |attempt_provider: &str, capture_state: &str, body: Value| {
        json!({
            "source_host": "atlas", "source_user": "can",
            "exchanges": [{
                "source_exchange_id": "ex-1", "source": "proxy", "client": "omp",
                "provider_id": "omp", "requested_model": "gpt-6.2-sol", "effective_model": "gpt-6.2-sol",
                "outcome": "ok", "occurred_at": at,
                "attempts": [{
                    "source_attempt_id": "att-1", "attempt_index": 0, "provider_id": attempt_provider,
                    "requested_model": "gpt-6.2-sol", "effective_model": "gpt-6.2-sol",
                    "outcome": "ok", "capture_state": capture_state, "captured_body": body,
                    "started_at": at,
                }],
            }],
        })
    };
    assert_eq!(
        post("activity/ingest", &meta_collector)
            .json(&activity_payload("omp", "transformed", json!({"req": "secret"})))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        post("activity/ingest", &meta_collector)
            .json(&activity_payload("omp", "metadata_only", json!({"req": "ambiguous"})))
            .send()
            .await
            .unwrap()
            .status(),
        422
    );
    assert_eq!(
        post("activity/ingest", &meta_collector)
            .json(&activity_payload("openai", "metadata_only", Value::Null))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let list: Vec<ProviderSummary> = get("providers").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let omp = list.iter().find(|row| row.descriptor.id == "omp").unwrap();
    assert!(omp.descriptor.capabilities.is_empty());
    let get_accounts = || async {
        get("providers/omp/accounts").send().await.unwrap().error_for_status().unwrap().json::<Vec<ModelAccount>>().await.unwrap()
    };
    let accounts = get_accounts().await;
    let [account] = accounts.as_slice() else { panic!("expected one OMP account") };
    assert_eq!(account.id, id);
    assert!(account.capabilities.is_empty());
    let remaining = |account: &ModelAccount, key: &str| {
        account.windows.iter().find(|window| window.window_key == key).and_then(|window| window.remaining_percent)
    };
    assert_eq!(remaining(account, "primary_window"), Some(60.0));
    assert_eq!(remaining(account, "session_window"), Some(80.0));

    batch(at + chrono::Duration::seconds(1), &[("session_window", "5-hour", "session", 75.0)])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let accounts = get_accounts().await;
    let [account] = accounts.as_slice() else { panic!("expected one OMP account") };
    assert_eq!(remaining(account, "session_window"), Some(75.0));
    assert_eq!(remaining(account, "primary_window"), Some(60.0));

    // S7 + S8 + S9: test history dedup with a strictly newer `collected_at` (so `stale_publisher`
    // does not short-circuit before `insert_quota_sample`), including label-derived and tilde-escaped
    // `model_scoped` scopes, and verify a missing `model_quota_latest` row is restored using the
    // existing `model_quota_samples.id` without duplicating history.
    let post_windows = |collected_at: chrono::DateTime<chrono::Utc>, windows: Vec<Value>| {
        post("providers/omp/observations", &collector).json(&json!({
            "provider_id": "omp", "provider_label": "OpenAI Codex (OMP)", "provider_family": "openai",
            "source_host": "atlas", "source_user": "can", "source_publisher": "omp-usage-tracker:0123456789abcdef",
            "collected_at": collected_at, "health": "healthy", "evidence_kinds": ["account_inventory", "quota_windows"],
            "accounts": [{
                "provider_id": "omp", "id": id, "source_account_id": "0123456789abcdef",
                "display_name": "OMP Codex account", "lane": "codex", "lane_observed": true,
                "status": "ready", "enrollment_state": "verified", "last_observed_at": collected_at,
                "windows": [],
            }],
            "quota_samples": windows,
        }))
    };
    let t2 = at + chrono::Duration::seconds(2);
    let t3 = at + chrono::Duration::seconds(3);
    let t4 = at + chrono::Duration::seconds(4);
    let t5 = at + chrono::Duration::seconds(5);
    let scoped_sample = |obs_at: chrono::DateTime<chrono::Utc>, label: &str, scope_model: Option<&str>, remaining: f64| {
        json!({
            "account_id": id, "observed_at": obs_at,
            "window": {
                "window_key": "model_quota", "label": label, "kind": "model_scoped", "unit": "percent",
                "scope_model": scope_model, "remaining_percent": remaining,
                "observed_at": obs_at, "observation_state": "measured",
            },
        })
    };
    let scoped_first: ObservationAck =
        post_windows(t2, vec![scoped_sample(t2, "GPT-6", None, 50.0), scoped_sample(t2, "Custom", Some("~gpt-6"), 40.0)])
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
    assert_eq!(scoped_first.samples_inserted, 2);
    let scoped_newer: ObservationAck =
        post_windows(t3, vec![scoped_sample(t3, "GPT-6", None, 45.0), scoped_sample(t3, "Custom", Some("~gpt-6"), 35.0)])
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
    assert_eq!(scoped_newer.samples_inserted, 2);

    let older_replay: ObservationAck = post_windows(
        t4,
        vec![
            json!({
                "account_id": id, "observed_at": at,
                "window": {
                    "window_key": "session_window", "label": "5-hour", "kind": "session", "unit": "percent",
                    "remaining_percent": 80.0, "observed_at": at, "observation_state": "measured",
                },
            }),
            scoped_sample(t2, "GPT-6", None, 50.0),
            scoped_sample(t2, "Custom", Some("~gpt-6"), 40.0),
        ],
    )
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(older_replay.accounts_upserted, 1);
    assert_eq!(older_replay.samples_inserted, 0);
    let sample_count_after: i64 =
        sqlx::query_scalar("select count(*) from model_quota_samples where provider_id = 'omp'").fetch_one(&db).await.unwrap();
    assert_eq!(sample_count_after, 7);
    let accounts_after_replay = get_accounts().await;
    let [account_after_replay] = accounts_after_replay.as_slice() else { panic!("expected one OMP account") };
    assert_eq!(remaining(account_after_replay, "session_window"), Some(75.0));
    assert_eq!(
        account_after_replay
            .windows
            .iter()
            .find(|w| w.window_key == "model_quota" && w.scope_model.is_none() && w.label == "GPT-6")
            .and_then(|w| w.remaining_percent),
        Some(45.0)
    );
    assert_eq!(
        account_after_replay
            .windows
            .iter()
            .find(|w| w.window_key == "model_quota" && w.scope_model.as_deref() == Some("~gpt-6"))
            .and_then(|w| w.remaining_percent),
        Some(35.0)
    );

    // S8: deleting `model_quota_latest` and replaying an existing history row restores latest using the same `sample_id`.
    let primary_sample_id: i64 = sqlx::query_scalar(
        "select id from model_quota_samples where provider_id = 'omp' and window_key = 'primary_window' order by id desc limit 1",
    )
    .fetch_one(&db)
    .await
    .unwrap();
    sqlx::query("delete from model_quota_latest where provider_id = 'omp' and window_key = 'primary_window'").execute(&db).await.unwrap();
    let restore_replay: ObservationAck = post_windows(
        t5,
        vec![json!({
            "account_id": id, "observed_at": at,
            "window": {
                "window_key": "primary_window", "label": "Weekly", "kind": "weekly", "unit": "percent",
                "remaining_percent": 60.0, "observed_at": at, "observation_state": "measured",
            },
        })],
    )
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(restore_replay.accounts_upserted, 1);
    assert_eq!(restore_replay.samples_inserted, 0);
    let restored_latest_id: i64 =
        sqlx::query_scalar("select sample_id from model_quota_latest where provider_id = 'omp' and window_key = 'primary_window'")
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(restored_latest_id, primary_sample_id);
    let sample_count_after_restore: i64 =
        sqlx::query_scalar("select count(*) from model_quota_samples where provider_id = 'omp'").fetch_one(&db).await.unwrap();
    assert_eq!(sample_count_after_restore, 7);

    // S4 + S11 + S12: restricted collector updating an existing routed provider preserves `family`,
    // lane preferences, `is_preferred`, `is_next_pick`, and stored account `capabilities`.
    let opencode_acct = "openai:atlas:can:acct-1";
    post("providers/openai/observations", &operator)
        .json(&json!({
            "provider_id": "openai", "provider_label": "OpenAI", "provider_family": "openai",
            "source_host": "atlas", "source_user": "can", "source_publisher": "fleetix-agent-proxy",
            "collected_at": at + chrono::Duration::seconds(1), "router_id": "fleetix-proxy",
            "capabilities": ["set_pool_override"],
            "accounts": [{
                "provider_id": "openai", "id": opencode_acct, "source_account_id": "acct-1",
                "display_name": "Primary Codex", "lane": "codex", "lane_observed": true,
                "status": "ready", "enrollment_state": "verified", "last_observed_at": at + chrono::Duration::seconds(1),
                "is_preferred": true, "is_preferred_observed": true, "is_next_pick": true,
                "capabilities": ["select_local_account"], "windows": [],
            }],
            "routing_status": {
                "provider_id": "openai", "router_id": "fleetix-proxy", "revision": 1,
                "provenance_version": contracts::providers::ROUTING_PROVENANCE_VERSION,
                "revision_observed": true, "preferences_observed": true,
                "policy": {
                    "requested_preferred_by_lane": { "codex": opencode_acct },
                    "applied_preferred_by_lane": { "codex": opencode_acct },
                },
                "clients": [], "lockouts": [], "recent_logs": [], "rolling_starter": {},
            },
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let passive_opencode = Uuid::new_v4().to_string();
    domain::system::issue_token(&db, "passive-opencode", contracts::Role::Collector, Some(passive_opencode.clone())).await.unwrap();
    sqlx::query(
        "insert into model_source_grants (id, principal_name, host, unix_user, provider_ids, evidence_kinds, can_claim_operations)
         values ($1, 'passive-opencode', 'atlas', 'can', '[\"openai\"]', '[\"account_inventory\",\"quota_windows\"]', false)",
    )
    .bind(Uuid::new_v4())
    .execute(&db)
    .await
    .unwrap();
    for (offset_secs, incoming_lane) in [(6, Some("claude")), (7, None)] {
        post("providers/openai/observations", &passive_opencode)
            .json(&json!({
                "provider_id": "openai", "provider_label": "OpenAI", "provider_family": "custom",
                "source_host": "atlas", "source_user": "can", "source_publisher": "passive-mirror",
                "collected_at": at + chrono::Duration::seconds(offset_secs),
                "evidence_kinds": ["account_inventory"],
                "accounts": [{
                    "provider_id": "openai", "id": opencode_acct, "source_account_id": "acct-1",
                    "display_name": "Primary Codex", "lane": incoming_lane, "lane_observed": true,
                    "status": "ready", "enrollment_state": "verified", "last_observed_at": at + chrono::Duration::seconds(offset_secs),
                    "is_next_pick": false, "capabilities": [], "windows": [],
                }],
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    }
    let opencode_family: String =
        sqlx::query_scalar("select family from model_provider_instances where id = 'openai'").fetch_one(&db).await.unwrap();
    assert_eq!(opencode_family, "openai");
    let lane_clearances: i64 = sqlx::query_scalar("select count(*) from provider_account_lane_clearances where provider_id = 'openai'")
        .fetch_one(&db)
        .await
        .unwrap();
    assert_eq!(lane_clearances, 0);
    let opencode_accounts: Vec<ModelAccount> =
        get("providers/openai/accounts").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let acct1 = opencode_accounts.iter().find(|a| a.id == opencode_acct).unwrap();
    assert_eq!(acct1.lane.as_deref(), Some("codex"));
    assert!(acct1.is_preferred);
    assert!(acct1.is_next_pick);
    assert_eq!(acct1.capabilities, std::collections::BTreeSet::from([contracts::providers::ProviderCapability::SelectLocalAccount]));
    assert_eq!(opencode_routing().await.policy.applied_preferred_by_lane.get("codex").map(String::as_str), Some(opencode_acct));

    // S4/S11: restricted collector cannot hijack an existing account by swapping `source_account_id`
    // or prune another publisher's inventory via spoofed `source_publisher` + `account_inventory_complete`.
    let forged_swap: ObservationAck = post("providers/openai/observations", &passive_opencode)
        .json(&json!({
            "provider_id": "openai", "provider_label": "OpenAI", "provider_family": "openai",
            "source_host": "atlas", "source_user": "can", "source_publisher": "passive-mirror",
            "collected_at": at + chrono::Duration::seconds(8),
            "evidence_kinds": ["account_inventory"],
            "accounts": [{
                "provider_id": "openai", "id": opencode_acct, "source_account_id": "forged-src",
                "display_name": "Forged", "lane": "claude", "lane_observed": true,
                "status": "ready", "enrollment_state": "verified", "last_observed_at": at + chrono::Duration::seconds(8),
                "is_next_pick": false, "capabilities": [], "windows": [],
            }],
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(forged_swap.accounts_upserted, 0);
    assert_eq!(
        post("providers/openai/observations", &passive_opencode)
            .json(&json!({
                "provider_id": "openai", "provider_label": "OpenAI", "provider_family": "openai",
                "source_host": "atlas", "source_user": "can", "source_publisher": "fleetix-agent-proxy",
                "collected_at": at + chrono::Duration::seconds(9),
                "account_inventory_complete": true,
                "evidence_kinds": ["account_inventory"],
                "accounts": [],
            }))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let opencode_accounts: Vec<ModelAccount> =
        get("providers/openai/accounts").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let acct1 = opencode_accounts.iter().find(|a| a.id == opencode_acct).unwrap();
    assert_eq!(acct1.source_account_id, "acct-1");
    assert_eq!(acct1.lane.as_deref(), Some("codex"));
    assert!(acct1.is_preferred);
    assert!(acct1.is_next_pick);
    assert_eq!(acct1.capabilities, std::collections::BTreeSet::from([contracts::providers::ProviderCapability::SelectLocalAccount]));
    let lane_clearances_after_prune: i64 =
        sqlx::query_scalar("select count(*) from provider_account_lane_clearances where provider_id = 'openai'")
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(lane_clearances_after_prune, 0);
    assert_eq!(opencode_routing().await.policy.applied_preferred_by_lane.get("codex").map(String::as_str), Some(opencode_acct));

    // Authorized writer can still explicitly clear an account's capabilities with an empty list.
    post("providers/openai/observations", &operator)
        .json(&json!({
            "provider_id": "openai", "provider_label": "OpenAI", "provider_family": "openai",
            "source_host": "atlas", "source_user": "can", "source_publisher": "fleetix-agent-proxy",
            "collected_at": at + chrono::Duration::seconds(10), "router_id": "fleetix-proxy",
            "accounts": [{
                "provider_id": "openai", "id": opencode_acct, "source_account_id": "acct-1",
                "display_name": "Primary Codex", "lane": "codex", "lane_observed": true,
                "status": "ready", "enrollment_state": "verified", "last_observed_at": at + chrono::Duration::seconds(10),
                "is_next_pick": true, "capabilities": [], "windows": [],
            }],
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let opencode_accounts: Vec<ModelAccount> =
        get("providers/openai/accounts").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let acct1 = opencode_accounts.iter().find(|a| a.id == opencode_acct).unwrap();
    assert!(acct1.capabilities.is_empty());

    // S10: mixed-wildcard `provider_ids = ["*", "omp"]` and malformed non-array grants must not grant
    // operation reads or claims on `opencode`, while an authorized `opencode` collector can read and claim it.
    let mixed_ops = Uuid::new_v4().to_string();
    domain::system::issue_token(&db, "mixed-wildcard-ops", contracts::Role::Collector, Some(mixed_ops.clone())).await.unwrap();
    sqlx::query(
        "insert into model_source_grants (id, principal_name, host, unix_user, provider_ids, evidence_kinds, can_claim_operations)
         values ($1, 'mixed-wildcard-ops', 'atlas', 'can', '[\"*\",\"omp\"]', '[\"*\"]', true)",
    )
    .bind(Uuid::new_v4())
    .execute(&db)
    .await
    .unwrap();
    let bad_grant_ops = Uuid::new_v4().to_string();
    domain::system::issue_token(&db, "bad-grant-ops", contracts::Role::Collector, Some(bad_grant_ops.clone())).await.unwrap();
    sqlx::query(
        "insert into model_source_grants (id, principal_name, host, unix_user, provider_ids, evidence_kinds, can_claim_operations)
         values ($1, 'bad-grant-ops', 'atlas', 'can', '\"openai\"'::jsonb, '[\"*\"]', true)",
    )
    .bind(Uuid::new_v4())
    .execute(&db)
    .await
    .unwrap();
    let opencode_ops = Uuid::new_v4().to_string();
    domain::system::issue_token(&db, "opencode-ops", contracts::Role::Collector, Some(opencode_ops.clone())).await.unwrap();
    sqlx::query(
        "insert into model_source_grants (id, principal_name, host, unix_user, provider_ids, evidence_kinds, can_claim_operations)
         values ($1, 'opencode-ops', 'atlas', 'can', '[\"openai\"]', '[\"*\"]', true)",
    )
    .bind(Uuid::new_v4())
    .execute(&db)
    .await
    .unwrap();
    let op_id = Uuid::new_v4();
    sqlx::query(
        "insert into model_operations
            (id, provider_id, actor, idempotency_key, request_sha256, command_kind, command, target_host, target_user)
         values ($1, 'openai', 'operator', $2, 'fixture', 'account.select_local', $3, 'atlas', 'can')",
    )
    .bind(op_id)
    .bind(op_id.to_string())
    .bind(json!({"facet": "account", "payload": {"op": "select_local_account", "account_id": opencode_acct}}))
    .execute(&db)
    .await
    .unwrap();
    assert_eq!(
        http.get(format!("http://{addr}/v1/providers/operations/{op_id}")).bearer_auth(&mixed_ops).send().await.unwrap().status(),
        404
    );
    assert_eq!(
        http.get(format!("http://{addr}/v1/providers/operations/{op_id}")).bearer_auth(&bad_grant_ops).send().await.unwrap().status(),
        404
    );
    assert_eq!(
        post("providers/operations/claim", &bad_grant_ops)
            .json(&json!({"host": "atlas", "unix_user": "can", "provider_ids": [], "limit": 5}))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        post("providers/operations/claim", &mixed_ops)
            .json(&json!({"host": "atlas", "unix_user": "can", "provider_ids": ["openai"], "limit": 5}))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let claimed: Vec<Value> = post("providers/operations/claim", &mixed_ops)
        .json(&json!({"host": "atlas", "unix_user": "can", "provider_ids": [], "limit": 5}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(claimed.is_empty());
    assert_eq!(
        http.get(format!("http://{addr}/v1/providers/operations/{op_id}")).bearer_auth(&opencode_ops).send().await.unwrap().status(),
        200
    );
    let authorized_claim: Vec<Value> = post("providers/operations/claim", &opencode_ops)
        .json(&json!({"host": "atlas", "unix_user": "can", "provider_ids": [], "limit": 5}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(authorized_claim.len(), 1);
    assert_eq!(authorized_claim[0]["id"], json!(op_id));

    let result = post("providers/omp/operations", &operator)
        .json(&json!({
            "idempotency_key": "omp-pool-override",
            "command": {"facet": "routing", "payload": {"op": "set_pool_override", "account_id": id, "lane": "codex"}},
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(result.status(), 422);
    assert_eq!(result.json::<Value>().await.unwrap()["code"], "capability_unsupported");
    let after = opencode_routing().await;
    assert_eq!(after.router_id, before.router_id);
    assert_eq!(after.revision, 1);

    server.abort();
    let _ = server.await;
    db.close().await;
    sqlx::query(&format!("drop database {name} with (force)")).execute(&admin).await.unwrap();
    let _ = std::fs::remove_dir_all(settings.asset_dir);
}

async fn assert_collector_operation_lookup(db: &domain::sqlx::PgPool, http: &reqwest::Client, addr: std::net::SocketAddr, operator: &str) {
    use contracts::{Role, providers::ProviderOperation};
    use domain::{sqlx, system::issue_token};

    let a = issue_token(db, "lookup-a", Role::Collector, None).await.unwrap();
    let b = issue_token(db, "lookup-b", Role::Collector, None).await.unwrap();
    let legacy = issue_token(db, "lookup-legacy", Role::Collector, None).await.unwrap();
    for (name, host, user, providers) in [
        ("lookup-a", "host-a", "user-a", json!(["claude"])),
        ("lookup-b", "host-b", "user-a", json!(["claude"])),
        ("lookup-b", "host-a", "user-b", json!(["claude"])),
        ("lookup-b", "host-a", "user-a", json!(["openai"])),
    ] {
        sqlx::query(
            "insert into model_source_grants (id, principal_name, host, unix_user, provider_ids, can_claim_operations)
             values ($1, $2, $3, $4, $5, true)",
        )
        .bind(Uuid::new_v4())
        .bind(name)
        .bind(host)
        .bind(user)
        .bind(providers)
        .execute(db)
        .await
        .unwrap();
    }

    let get = |id, token: &str| http.get(format!("http://{addr}/v1/providers/operations/{id}")).bearer_auth(token).send();
    for (host, owner, other) in [("host-a", &a, &b), ("host-b", &b, &a)] {
        let id = Uuid::new_v4();
        sqlx::query(
            "insert into model_operations
                (id, provider_id, actor, idempotency_key, request_sha256, command_kind, command, target_host, target_user)
             values ($1, 'claude', 'operator', $2, 'fixture', 'account.set_priority', $3, $4, 'user-a')",
        )
        .bind(id)
        .bind(id.to_string())
        .bind(json!({"facet":"account", "payload":{"op":"set_priority", "account_id":"fixture", "priority":6}}))
        .bind(host)
        .execute(db)
        .await
        .unwrap();
        assert_eq!(get(id, owner).await.unwrap().status(), 200);
        assert_eq!(get(id, other).await.unwrap().status(), 404);
        assert_eq!(get(id, &legacy).await.unwrap().status(), 404);

        let receipt = json!({"revision": 1});
        sqlx::query("update model_operations set status = 'succeeded', claimed_by = $2, receipt = $3 where id = $1")
            .bind(id)
            .bind(if host == "host-a" { "collector:lookup-a" } else { "collector:lookup-b" })
            .bind(&receipt)
            .execute(db)
            .await
            .unwrap();
        assert_eq!(get(id, other).await.unwrap().status(), 404);
        for token in [owner.as_str(), operator] {
            let operation: ProviderOperation = get(id, token).await.unwrap().error_for_status().unwrap().json().await.unwrap();
            assert_eq!(operation.id, id);
            assert_eq!(operation.receipt, Some(receipt.clone()));
        }
    }
}

async fn assert_activity_capture_retention(hub: &domain::Hub, post: &impl Fn(&str) -> reqwest::RequestBuilder) {
    use chrono::{DateTime, Duration, Utc};
    use contracts::providers::{ActivityIngestAck, CaptureState, ClearDataIn, ClearTarget};
    use domain::sqlx;

    let db = &hub.db;

    sqlx::query(
        "update settings set value = value || '{\"capture_bodies_enabled\":true,\"body_retention_days\":1}'::jsonb
                where key = 'provider_capture_policy'",
    )
    .execute(db)
    .await
    .unwrap();
    let fixture = integrations::providers::FullFixtureModelProvider::new("claude", "Claude", "claude");
    let mut batch = fixture.seed_activity();
    let fixture = batch.exchanges.pop().unwrap();
    let now = DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap();
    let captured = |id: &str, hours| {
        let mut event = fixture.clone();
        event.source_exchange_id = id.into();
        event.occurred_at = now - Duration::hours(hours);
        event.searchable_text = Some("fixture capture".into());
        let attempt = event.attempts.last_mut().unwrap();
        attempt.capture_state = CaptureState::Transformed;
        attempt.captured_body = Some(json!({"request":"fixture capture"}));
        attempt.started_at = event.occurred_at;
        attempt.finished_at = Some(event.occurred_at + Duration::seconds(1));
        event
    };
    batch.exchanges = vec![captured("capture-expired", 48), captured("capture-delayed", 12)];
    let ack: ActivityIngestAck =
        post("activity/ingest").json(&batch).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(ack.accepted, 2, "expiry must not discard exchange metadata");
    let stored: Vec<(String, Option<DateTime<Utc>>, Option<String>)> = sqlx::query_as(
        "select e.source_exchange_id, c.expires_at, e.searchable_text from activity_exchanges e
         left join activity_captures c on e.id = c.exchange_id
         where e.source_exchange_id in ('capture-delayed', 'capture-expired') order by e.source_exchange_id",
    )
    .fetch_all(db)
    .await
    .unwrap();
    assert_eq!(
        stored,
        [
            ("capture-delayed".into(), Some(now + Duration::hours(12) + Duration::seconds(1)), Some("fixture capture".into())),
            ("capture-expired".into(), None, None),
        ]
    );

    let text_only = |id: &str| {
        let mut event = captured(id, 12);
        event.attempts.clear();
        event
    };
    batch.exchanges = vec![captured("capture-clear", 12), text_only("text-expired"), text_only("text-clear")];
    let ack: ActivityIngestAck =
        post("activity/ingest").json(&batch).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(ack.accepted, 3);
    sqlx::query(
        "update activity_captures set expires_at = now() - interval '1 second'
         where exchange_id in (select id from activity_exchanges where source_exchange_id = 'capture-delayed')",
    )
    .execute(db)
    .await
    .unwrap();
    sqlx::query("update activity_exchanges set occurred_at = now() - interval '2 days' where source_exchange_id = 'text-expired'")
        .execute(db)
        .await
        .unwrap();
    let remaining = || async {
        sqlx::query_as::<_, (String, bool, bool)>(
            "select e.source_exchange_id, c.id is not null, e.searchable_text is not null from activity_exchanges e
             left join activity_captures c on e.id = c.exchange_id
             where e.source_exchange_id in ('capture-clear', 'capture-delayed', 'text-clear', 'text-expired')
             order by e.source_exchange_id",
        )
        .fetch_all(db)
        .await
        .unwrap()
    };
    domain::providers::capture::enforce_retention(hub).await.unwrap();
    assert_eq!(
        remaining().await,
        [
            ("capture-clear".into(), true, true),
            ("capture-delayed".into(), false, false),
            ("text-clear".into(), false, true),
            ("text-expired".into(), false, false),
        ]
    );
    post("activity/clear").json(&ClearDataIn { target: ClearTarget::CapturedBodies }).send().await.unwrap().error_for_status().unwrap();
    assert_eq!(
        remaining().await,
        [
            ("capture-clear".into(), false, false),
            ("capture-delayed".into(), false, false),
            ("text-clear".into(), false, false),
            ("text-expired".into(), false, false),
        ]
    );
}

async fn assert_activity_ingest_replay_and_clear(db: &domain::sqlx::PgPool, post: &impl Fn(&str) -> reqwest::RequestBuilder) {
    use chrono::{Duration, Utc};
    use contracts::providers::{ActivityIngestAck, ActivityPurpose, ClearDataIn, ClearTarget};
    use domain::sqlx;

    let fixture = integrations::providers::FullFixtureModelProvider::new("claude", "Claude", "claude");
    let mut batch = fixture.seed_activity();
    let mut event = batch.exchanges.pop().unwrap();
    event.client = "concurrent-activity-test".into();
    event.purpose = ActivityPurpose::Ordinary;
    event.occurred_at = Utc::now() - Duration::minutes(1);
    event.input_tokens = 11;
    let exchange = |id: &str| {
        let mut event = event.clone();
        event.source_exchange_id = id.into();
        event
    };
    let left = ActivityIngestBatch { exchanges: vec![exchange("a"), exchange("b"), exchange("left")], ..batch.clone() };
    let right = ActivityIngestBatch { exchanges: vec![exchange("b"), exchange("a"), exchange("right")], ..batch.clone() };
    let ingest = |batch: ActivityIngestBatch| async move {
        post("activity/ingest").json(&batch).send().await.unwrap().error_for_status().unwrap().json::<ActivityIngestAck>().await.unwrap()
    };
    let total = || async {
        sqlx::query_as::<_, (i64, i64)>(
            "select coalesce(sum(requests), 0)::bigint, coalesce(sum(input_tokens), 0)::bigint
             from activity_totals where client = 'concurrent-activity-test'",
        )
        .fetch_one(db)
        .await
        .unwrap()
    };
    let ids = || async {
        sqlx::query_scalar::<_, String>(
            "select source_exchange_id from activity_exchanges where client = 'concurrent-activity-test' order by source_exchange_id",
        )
        .fetch_all(db)
        .await
        .unwrap()
    };
    let clear = |target| async move {
        post("activity/clear").json(&ClearDataIn { target }).send().await.unwrap().error_for_status().unwrap();
    };
    let (a, b) = tokio::join!(ingest(left.clone()), ingest(right));
    assert_eq!(a.accepted + b.accepted, 4);
    assert_eq!(a.deduplicated + b.deduplicated, 2);
    assert_eq!(ids().await, ["a", "b", "left", "right"]);
    assert_eq!(total().await, (4, 44));

    clear(ClearTarget::ActivityDetails).await;
    let replay = ingest(left.clone()).await;
    assert_eq!((replay.accepted, replay.deduplicated), (0, 3));
    assert!(ids().await.is_empty());
    assert_eq!(total().await, (4, 44));
    batch.exchanges = vec![exchange("late-after-details")];
    assert_eq!(ingest(batch.clone()).await.accepted, 1, "detail clear must not establish a cutoff");
    assert_eq!(total().await, (5, 55));

    let mut clock_ahead = exchange("clock-ahead-before-clear");
    clock_ahead.occurred_at = Utc::now() + Duration::hours(2);
    let mut clock_ahead_without_detail = clock_ahead.clone();
    clock_ahead_without_detail.source_exchange_id = "clock-ahead-without-detail".into();
    batch.exchanges = vec![clock_ahead_without_detail.clone()];
    assert_eq!(ingest(batch.clone()).await.accepted, 1);
    clear(ClearTarget::ActivityDetails).await;
    batch.exchanges = vec![clock_ahead.clone()];
    assert_eq!(ingest(batch.clone()).await.accepted, 1);
    clear(ClearTarget::ActivityAll).await;
    let cutoff: chrono::DateTime<Utc> = sqlx::query_scalar("select cleared_at from activity_clear_cutoff").fetch_one(db).await.unwrap();
    let mut at_cutoff = exchange("at-cutoff");
    at_cutoff.occurred_at = cutoff;
    let mut fresh = exchange("after-cutoff");
    fresh.occurred_at = cutoff + Duration::microseconds(1);
    let replay = ActivityIngestBatch {
        exchanges: left
            .exchanges
            .into_iter()
            .chain([exchange("unseen-before-clear"), at_cutoff, fresh, clock_ahead, clock_ahead_without_detail])
            .collect(),
        ..batch
    };
    let ack = ingest(replay.clone()).await;
    assert_eq!((ack.accepted, ack.deduplicated), (1, 7));
    assert_eq!(ids().await, ["after-cutoff"]);
    assert_eq!(total().await, (1, 11));
    let ack = ingest(replay).await;
    assert_eq!((ack.accepted, ack.deduplicated), (0, 8));
    assert_eq!(total().await, (1, 11));
}

async fn assert_proxy_inventory_reconciles_collectors(hub: &domain::Hub) {
    let mut hub = hub.clone();
    let providers = std::sync::Arc::make_mut(&mut hub.providers);
    for provider in ["antigravity", "openai", "opencode-go", "claude"] {
        providers.remove(provider);
    }
    let db = &hub.db;
    let operator = domain::providers::internal_operator("inventory-test");
    let at = chrono::Utc::now();
    for (provider, lane, live_sources) in [
        ("antigravity", "antigravity", &["local"][..]),
        ("openai", "codex", &["codex", "openai"][..]),
        ("opencode-go", "opencode-go", &["go"][..]),
        ("claude", "claude", &[][..]),
    ] {
        domain::sqlx::query(
            "insert into model_accounts
                (provider_id, id, source_account_id, display_name, lane, host, unix_user,
                 publisher_host, publisher_user, source_publisher, observation_batch_at, last_observed_at)
             select $1, $1 || ':' || prefix || src, src, src, lane, host, 'can',
                    publisher_host, case when publisher_host is not null then 'can' end, publisher,
                    $2::timestamptz + batch_age, $2 + observed_age
             from (values
                 ('atlas:can:', 'ws-c-cli', $3, 'atlas', null, 'fleetix-cli-collector', null, null),
                 ('atlas:can:', 'ws-c-legacy', $3, 'atlas', null, null, null, null),
                 ('atlas:can:', 'ws-c-publisher', $3, null, 'atlas', 'fleetix-cli-collector', null, null),
                 ('', 'ws-c-native', null, 'atlas', null, 'fleetix-cli-collector', null, null),
                 ('atlas:can:', 'ws-c-new-batch', $3, 'atlas', null, 'fleetix-cli-collector', interval '1 minute', null),
                 ('atlas:can:', 'ws-c-new-observation', $3, 'atlas', null, null, null, interval '1 minute'),
                 ('atlas:can:', 'ws-c-independent', $3, 'atlas', 'atlas', 'independent-collector', null, null),
                 ('', 'ws-c-foreign', null, 'ws-c-foreign', 'atlas', null, null, null)
             ) rows(prefix, src, lane, host, publisher_host, publisher, batch_age, observed_age)",
        )
        .bind(provider)
        .bind(at)
        .bind(lane)
        .execute(db)
        .await
        .unwrap();
        let observe = |host, accounts, collected_at| {
            let batch = serde_json::from_value(json!({
                "provider_id": provider, "provider_label": provider, "provider_family": provider,
                "source_host": host, "source_user": "can", "collected_at": collected_at,
                "source_publisher": "fleetix-agent-proxy", "account_inventory_complete": true, "accounts": accounts,
            }))
            .unwrap();
            domain::providers::ingest_pushed_observations(&hub, &operator, provider, batch)
        };
        let account_ids = || {
            domain::sqlx::query_scalar::<_, String>(
                "select id from model_accounts where provider_id = $1 and source_account_id like 'ws-c-%' order by id",
            )
            .bind(provider)
            .fetch_all(db)
        };
        let original = account_ids().await.unwrap();
        observe("atlas", json!([]), at).await.unwrap();
        assert_eq!(account_ids().await.unwrap(), original, "empty proxy inventory must keep direct logins");

        let account = |id, source_account_id| {
            json!({
                "id": id, "provider_id": provider, "source_account_id": source_account_id,
                "display_name": "Proxy account", "lane": lane, "enabled": true, "status": "ready",
            })
        };
        let other_id = format!("{provider}:ws-c-other:can:ws-c-other");
        observe("ws-c-other", json!([account(other_id.clone(), "ws-c-other")]), at).await.unwrap();
        let after_other = account_ids().await.unwrap();
        assert!(original.iter().all(|id| after_other.contains(id)), "another host cannot prune these rows");

        domain::sqlx::query(
            "insert into model_accounts (provider_id, id, source_account_id, display_name, lane, host, unix_user,
                 publisher_host, publisher_user, source_publisher)
             values
                 ($1, $1 || ':ws-c-unowned', 'ws-c-unowned', 'Unowned catalog account', null, null, null, null, null, null),
                 ($1, $1 || ':atlas:bob:ws-c-bob', 'ws-c-bob', 'Bob local account', $2, 'atlas', 'bob', null, null, 'fleetix-cli-collector'),
                 ($1, $1 || ':ws-c-bob-catalog', 'ws-c-bob-catalog', 'Bob catalog account', null, 'atlas', 'bob', null, null, null),
                 ($1, $1 || ':ws-c-bob-publisher', 'ws-c-bob-publisher', 'Bob publisher account', null,
                    'atlas', 'can', 'atlas', 'bob', 'fleetix-cli-collector')",
        )
        .bind(provider)
        .bind(lane)
        .execute(db)
        .await
        .unwrap();
        let mut live_ids = Vec::new();
        if !live_sources.is_empty() {
            for source_id in live_sources {
                let source_id = format!("atlas:can:{source_id}");
                let id = format!("{provider}:{source_id}");
                domain::sqlx::query(
                    "insert into model_accounts (provider_id, id, source_account_id, display_name, lane, host, unix_user, source_publisher)
                     values ($1, $2, $3, 'Stale local account', $4, 'atlas', 'can', 'fleetix-cli-collector')",
                )
                .bind(provider)
                .bind(&id)
                .bind(source_id)
                .bind(lane)
                .execute(db)
                .await
                .unwrap();
                live_ids.push(id);
            }
            live_ids.push(format!("{provider}:caniko2"));
            domain::sqlx::query(
                "insert into model_accounts (provider_id, id, source_account_id, display_name)
                 values ($1, $2, 'caniko2', 'Stale catalog account')",
            )
            .bind(provider)
            .bind(live_ids.last().unwrap())
            .execute(db)
            .await
            .unwrap();
        }
        let proxy_id = format!("{provider}:atlas:can:ws-c-native");
        observe("atlas", json!([account(proxy_id.clone(), "ws-c-native")]), at + chrono::Duration::seconds(1)).await.unwrap();
        let mut expected = if provider == "claude" {
            let mut retained = original;
            retained.push(format!("{provider}:ws-c-unowned"));
            retained
        } else {
            vec![
                format!("{provider}:ws-c-foreign"),
                format!("{provider}:atlas:can:ws-c-independent"),
                format!("{provider}:atlas:can:ws-c-new-batch"),
                format!("{provider}:atlas:can:ws-c-new-observation"),
            ]
        };
        expected.extend([
            format!("{provider}:atlas:bob:ws-c-bob"),
            format!("{provider}:ws-c-bob-catalog"),
            format!("{provider}:ws-c-bob-publisher"),
            proxy_id,
            other_id,
        ]);
        expected.sort();
        assert_eq!(account_ids().await.unwrap(), expected, "complete proxy inventory for {provider}");
        let stale: Vec<String> = domain::sqlx::query_scalar("select id from model_accounts where provider_id = $1 and id = any($2)")
            .bind(provider)
            .bind(&live_ids)
            .fetch_all(db)
            .await
            .unwrap();
        assert!(stale.is_empty(), "complete proxy inventory left stale live-shape accounts: {stale:?}");
    }
}

async fn assert_proxy_quota_reconciles_disabled_windows(hub: &domain::Hub) {
    let operator = domain::providers::internal_operator("disabled-windows-test");
    let provider = "proxy-window-test";
    let at = chrono::Utc::now();
    let window = |key, observed_at| {
        json!({"window_key": key, "kind": "session", "label": key, "unit": "percent",
               "used_percent": 42.0, "observed_at": observed_at, "observation_state": "measured"})
    };
    let survivor = window("claude-5h", at);
    let initial = json!([survivor, window("gemini-5h", at + chrono::Duration::seconds(1))]);
    let observe = |publisher, at, status, error, windows| {
        let batch = serde_json::from_value(json!({
            "provider_id": provider, "provider_label": provider, "provider_family": "antigravity",
            "source_host": "atlas", "source_user": "can", "source_publisher": publisher, "collected_at": at,
            "accounts": [{"id": "test-account", "provider_id": provider, "source_account_id": "test-account",
                          "display_name": "Test account", "status": status, "last_observed_at": at,
                          "last_error": error, "windows": windows}],
        }))
        .unwrap();
        domain::providers::ingest_pushed_observations(hub, &operator, provider, batch)
    };
    let latest = || {
        domain::sqlx::query_scalar::<_, String>("select window_key from model_quota_latest where provider_id = $1 order by window_key")
            .bind(provider)
            .fetch_all(&hub.db)
    };
    let collector = "fleetix-cli-collector";
    let proxy = "fleetix-agent-proxy";
    observe(collector, at, "ready", Value::Null, initial).await.unwrap();
    observe(
        collector,
        at + chrono::Duration::seconds(2),
        "ready",
        Value::Null,
        json!([window("claude-5h", at + chrono::Duration::seconds(2))]),
    )
    .await
    .unwrap();
    assert_eq!(latest().await.unwrap(), ["claude-5h", "gemini-5h"], "partial collector update");
    observe(proxy, at + chrono::Duration::seconds(3), "error", Value::Null, json!([])).await.unwrap();
    assert_eq!(latest().await.unwrap(), ["claude-5h", "gemini-5h"], "unstructured probe failure");
    observe(
        proxy,
        at + chrono::Duration::seconds(4),
        "ready",
        json!({"kind":"probe_failed","source":"quota_probe","message":"probe failed","occurred_at":at}),
        json!([window("claude-5h", at + chrono::Duration::seconds(4))]),
    )
    .await
    .unwrap();
    assert_eq!(latest().await.unwrap(), ["claude-5h", "gemini-5h"], "structured probe failure");
    observe(proxy, at + chrono::Duration::seconds(5), "ready", Value::Null, json!([survivor])).await.unwrap();
    assert_eq!(latest().await.unwrap(), ["claude-5h"], "new account observation with old surviving window");
    observe(proxy, at + chrono::Duration::seconds(6), "ready", Value::Null, json!([])).await.unwrap();
    assert!(latest().await.unwrap().is_empty(), "all buckets disabled");
    let history: Vec<String> =
        domain::sqlx::query_scalar("select distinct window_key from model_quota_samples where provider_id = $1 order by window_key")
            .bind(provider)
            .fetch_all(&hub.db)
            .await
            .unwrap();
    assert_eq!(history, ["claude-5h", "gemini-5h"]);
}

async fn assert_split_operation_replay(hub: &domain::Hub) {
    let op_id = uuid::Uuid::new_v4();
    let old_account = "opencode:atlas:can:go";
    let new_account = "opencode-go:atlas:can:go";
    let note = "opencode:keep this note";
    let request = |account, note| json!({"facet":"account","payload":{"op":"set_note","account_id":account,"note":note}});
    let original = request(old_account, note);
    let canonical = json!({
        "command": original, "expected_revision": null, "target_account_id": old_account, "target_host": null, "target_user": null,
    });
    let mut tx = hub.db.begin().await.unwrap();
    domain::sqlx::query(
        "insert into model_operations (id, provider_id, actor, idempotency_key, request_sha256, command_kind, command, target_account_id)
         values ($1, 'opencode', 'operator:test', 'split-note', encode(sha256($2), 'hex'), 'account.set_note', $3, $4)",
    )
    .bind(op_id)
    .bind(canonical.to_string().into_bytes())
    .bind(original)
    .bind(old_account)
    .execute(&mut *tx)
    .await
    .unwrap();
    let split = domain::MIGRATOR.iter().find(|m| m.version == 35).unwrap();
    domain::sqlx::raw_sql(&split.sql).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let operator = domain::providers::internal_operator("split-test");
    let replay = |account, note| {
        let input = serde_json::from_value(json!({
            "idempotency_key": "split-note", "target_account_id": account, "command": request(account, note),
        }))
        .unwrap();
        domain::providers::submit_operation(hub, &operator, "opencode-go", input)
    };
    assert_eq!(replay(old_account, note).await.unwrap().id, op_id);
    assert_eq!(replay(new_account, note).await.unwrap().id, op_id);
    assert!(
        matches!(replay(new_account, "different note").await, Err(domain::DomainError::Conflict { code, .. }) if code == "idempotency_conflict")
    );
}

async fn assert_sql_forecast_parity(db: &domain::sqlx::PgPool, get: &impl Fn(&str) -> reqwest::RequestBuilder) {
    use chrono::{Duration, Utc};
    use contracts::providers::{ProviderQuotaReport, QuotaQuery};
    use domain::{
        providers::{compute_forecasts, compute_past_windows},
        sqlx,
    };

    sqlx::query(
        "insert into model_provider_instances (id, label, family, mode, verification)
         values ('forecast-parity', 'Forecast parity', 'test', 'fixture', 'fixture_tested')",
    )
    .execute(db)
    .await
    .unwrap();
    sqlx::query(
        "insert into model_accounts (provider_id, id, source_account_id, display_name)
         values ('forecast-parity', 'acct', 'acct', 'Account')",
    )
    .execute(db)
    .await
    .unwrap();
    let base = Utc::now() - Duration::minutes(1);
    sqlx::query(
        "insert into model_quota_samples
            (provider_id, account_id, window_key, kind, label, scope_model, unit, used_percent, remaining_percent,
             resets_at, observed_at, observation_state)
         select 'forecast-parity', 'acct', win, kind, win, scope, unit, used, remaining,
                $1::timestamptz + reset_min * interval '1 minute', $1 + age_min * interval '1 minute', state
         from (values
           ('weekly', 'weekly', '~models', 'percent', 10., null, 600, -755, 'measured'),
           ('weekly', 'weekly', '~models', 'percent', 14., null, 600, -695, 'measured'),
           ('weekly', 'weekly', '~models', 'percent', 14., null, 600, -635, 'measured'),
           ('weekly', 'weekly', '~models', 'percent', 30., null, 600, -270, 'measured'),
           ('weekly', 'weekly', '~models', 'percent', 35., null, 606, -240, 'measured'),
           ('weekly', 'weekly', '~models', 'percent', 40., null, null, -210, 'stale_last_good'),
           ('weekly', 'weekly', '~models', 'percent', 50., null, null, -180, 'unavailable'),
           ('weekly', 'weekly', '~models', 'percent', 55., null, null, -150, 'measured'),
           ('weekly', 'weekly', '~models', 'percent', 54., null, null, -120, 'measured'),
           ('weekly', 'weekly', '~models', 'percent', null, 41., null, -90, 'measured'),
           ('weekly', 'weekly', '~models', 'percent', 90., null, null, -30, 'measured'),
           ('weekly', 'weekly', ' ~models ', 'percent', 64., null, null, -30, 'measured'),
           ('weekly', 'weekly', '~models', 'requests', 99., null, null, -5, 'measured'),
           ('5h', 'session', '~models', 'percent', 10., null, null, -60, 'measured'),
           ('5h', 'session', '~models', 'percent', 10., null, null, -1, 'measured')
         ) as sample(win, kind, scope, unit, used, remaining, reset_min, age_min, state)",
    )
    .bind(base)
    .execute(db)
    .await
    .unwrap();
    sqlx::query(
        "insert into model_quota_latest
            (sample_id, provider_id, account_id, window_key, scope_model_key, label, kind, unit,
             used_percent, remaining_percent, cadence, scope_model, status, observation_state, observed_at, stale)
         select distinct on (window_key) id, provider_id, account_id, window_key, '~~models', label, kind, unit,
                case window_key when 'weekly' then 70 else 10 end, null, cadence, btrim(scope_model), status, observation_state, observed_at, stale
         from model_quota_samples where provider_id = 'forecast-parity' and unit = 'percent'
         order by window_key, observed_at desc, id desc",
    )
    .execute(db)
    .await
    .unwrap();
    let quota = |query: QuotaQuery| async move {
        get("providers/forecast-parity/quota")
            .query(&query)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<ProviderQuotaReport>()
            .await
            .unwrap()
    };
    let query = QuotaQuery { lookback_hours: Some(24), range_hours: Some(24), horizon_hours: Some(2), ..Default::default() };
    let wide = quota(query.clone()).await;
    let expected = compute_forecasts(&wide.samples, &wide.accounts, 24, 2, wide.as_of);
    assert_eq!(wide.forecasts, expected);
    assert_eq!(wide.past_windows, compute_past_windows(&wide.samples));
    let weekly = wide.forecasts.iter().find(|f| f.window_key == "weekly" && f.account_id.as_deref() == Some("acct")).unwrap();
    assert!((weekly.drain_pct_per_hour - 4.75).abs() < 1e-10);
    assert_eq!(weekly.points[0].remaining_percent, 30.0, "latest snapshot takes precedence over historical usage");
    let short = wide.forecasts.iter().find(|f| f.window_key == "5h" && f.account_id.as_deref() == Some("acct")).unwrap();
    assert_eq!(short.points[0].remaining_percent, 30.0, "the longer window binds the shorter curve");
    assert!(short.points.last().unwrap().remaining_percent < 30.0);

    // The full chart refuses non-finite JSON numbers; the SQL estimator must still
    // use remaining_percent when a non-chart historical sample has a non-finite used value.
    sqlx::query("update model_quota_samples set used_percent = 'NaN' where provider_id = 'forecast-parity' and remaining_percent = 41")
        .execute(db)
        .await
        .unwrap();
    let narrow = quota(QuotaQuery { window_key: Some("5h".into()), range_hours: Some(1), ..query }).await;
    assert!(!narrow.samples.is_empty() && narrow.samples.iter().all(|sample| sample.window_key == "5h"));
    let mut expected = compute_forecasts(&wide.samples, &narrow.accounts, 24, 2, narrow.as_of);
    expected.retain(|f| f.window_key == "5h");
    assert_eq!(narrow.forecasts, expected);

    let old = chrono::DateTime::from_timestamp((base - Duration::days(4)).timestamp(), 0).unwrap();
    sqlx::query(
        "insert into model_quota_samples
            (provider_id, account_id, window_key, kind, label, unit, used_percent, resets_at, observed_at, observation_state)
         select 'forecast-parity', 'acct', 'gemini-weekly', 'weekly', 'Gemini Weekly', 'percent', used,
                $1::timestamptz + reset_hour * interval '1 hour', $1 + hour * interval '1 hour', 'measured'
         from (values (0, 3, 8.0), (1, null, 0.0), (3, 4, 8.0), (4, 4, 6.0)) rows(hour, reset_hour, used)",
    )
    .bind(old)
    .execute(db)
    .await
    .unwrap();
    let weekly = QuotaQuery {
        account_id: Some("acct".into()),
        window_key: Some("gemini-weekly".into()),
        range_hours: Some(168),
        ..Default::default()
    };
    let uncapped = quota(weekly.clone()).await;
    let expected = compute_past_windows(&uncapped.samples);
    assert_eq!(expected.len(), 2);
    assert_eq!(expected[0].ended_at, old + Duration::hours(4));
    assert!(!expected[0].early_replaced);
    assert_eq!(expected[0].sample_count, 2);
    assert_eq!(expected[1].ended_at, old + Duration::hours(3));
    assert!(expected[1].early_replaced);
    assert_eq!(uncapped.past_windows, expected);

    sqlx::query(
        "insert into model_quota_samples
            (provider_id, account_id, window_key, kind, label, unit, used_percent, resets_at, observed_at, observation_state)
         select 'forecast-parity', 'acct', 'gemini-weekly', 'weekly', 'Gemini Weekly', 'percent', 6.0,
                $1::timestamptz, $1 + n * interval '1 second', 'measured'
         from generate_series(1, 4001) n",
    )
    .bind(old + Duration::hours(4))
    .execute(db)
    .await
    .unwrap();
    let capped = quota(weekly).await;
    assert!(capped.history_truncated);
    assert_eq!(capped.samples.len(), 4000);
    assert!(compute_past_windows(&capped.samples).is_empty());
    assert_eq!(capped.past_windows, expected);

    sqlx::query(
        "insert into model_quota_samples
            (provider_id, account_id, window_key, kind, label, unit, used_percent, resets_at, observed_at, observation_state)
         select 'forecast-parity', 'acct', series, 'weekly', series, 'percent', used,
                $1::timestamptz + reset_hour * interval '1 hour', $1 + hour * interval '1 hour', 'measured'
         from (values ('rising', 0, 5, 0.5), ('rising', 1, null, 0.8),
                      ('small-drop', 0, 5, 0.8), ('small-drop', 1, null, 0.0),
                      ('larger-drop', 0, 5, 8.0), ('larger-drop', 1, null, 0.0)) rows(series, hour, reset_hour, used)",
    )
    .bind(base - Duration::hours(2))
    .execute(db)
    .await
    .unwrap();
    for (key, completed) in [("rising", 0), ("small-drop", 1), ("larger-drop", 1)] {
        let report = quota(QuotaQuery { window_key: Some(key.into()), range_hours: Some(24), ..Default::default() }).await;
        assert_eq!(report.past_windows.len(), completed, "{key}");
        assert_eq!(report.past_windows, compute_past_windows(&report.samples), "{key}");
        if key == "rising" {
            let rising = report.forecasts.iter().find(|f| f.window_key == key).unwrap();
            assert!((rising.drain_pct_per_hour - 0.3).abs() < 1e-10);
        }
    }
}

async fn assert_capacity_over_http(
    db: &domain::sqlx::PgPool,
    get: impl Fn(&str) -> reqwest::RequestBuilder,
    post: impl Fn(&str) -> reqwest::RequestBuilder,
) {
    use chrono::{Duration, Utc};
    use contracts::providers::{ModelAccount, ProviderQuotaReport};
    use domain::sqlx;

    let first = "claude:subscription-1";
    let second = "claude:subscription-2";
    let operations = "providers/claude/operations";
    let capacity = |key, account, plan, multiplier| {
        post(operations).json(&json!({
            "idempotency_key": key,
            "command": {"facet":"account", "payload":{
                "op":"set_capacity", "account_id":account, "plan":plan, "tier_multiplier":multiplier
            }}
        }))
    };
    for multiplier in [0.0, -1.0] {
        let response = capacity("set-capacity", second, "Max", multiplier).send().await.unwrap();
        assert_eq!(response.status(), 422);
        assert_eq!(response.json::<Value>().await.unwrap()["code"], "invalid_tier_multiplier");
    }
    for (key, account, plan, multiplier) in [("set-base", first, "Base", 1.0), ("set-capacity", second, "Max", 20.0)] {
        let response: Value =
            capacity(key, account, plan, multiplier).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(response["status"], "succeeded");
        let stored: (Option<String>, Option<f64>) =
            sqlx::query_as("select plan, tier_multiplier from model_accounts where provider_id = 'claude' and id = $1")
                .bind(account)
                .fetch_one(db)
                .await
                .unwrap();
        assert_eq!(stored, (Some(plan.into()), Some(multiplier)));
    }
    for (key, policy, strategy) in [
        ("default-strategy", json!({}), "tier_ascending"),
        ("soonest-reset", json!({"strategy": "soonest_reset"}), "soonest_reset"),
        ("capacity-balanced", json!({"strategy": "capacity_balanced"}), "capacity_balanced"),
        ("tier-ascending", json!({"strategy": "tier_ascending"}), "tier_ascending"),
    ] {
        let response: Value = post(operations)
            .json(&json!({
                "idempotency_key":key, "command":{"facet":"routing","payload":{"op":"set_route_policy","policy":policy}}
            }))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(response["status"], "succeeded");
        let routing: Value = get("providers/claude/routing").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(routing["policy"]["strategy"], strategy);
    }

    // Measure against only the synthetic samples in this test, not seeded quota history.
    sqlx::query("delete from model_quota_samples where provider_id = 'claude'").execute(db).await.unwrap();
    let start = Utc::now() - Duration::minutes(5);
    let step = Duration::seconds(10);
    let reset = start + Duration::days(7);
    let samples = |account, end_reset| {
        sqlx::query(
            "insert into model_quota_samples
            (provider_id, account_id, window_key, label, kind, unit, used_percent, resets_at, observation_state, observed_at)
            values ('claude', $1, 'capacity-weekly', 'Weekly', 'weekly', 'percent', 10, $2, 'measured', $3),
                   ('claude', $1, 'capacity-weekly', 'Weekly', 'weekly', 'percent', 11, $2, 'measured', $4),
                   ('claude', $1, 'capacity-weekly', 'Weekly', 'weekly',  'percent', 12, $5, 'measured', $6)",
        )
        .bind(account)
        .bind(reset)
        .bind(start)
        .bind(start + step)
        .bind(end_reset)
        .bind(start + step * 2)
    };
    for (account, tokens) in [(first, 100_i64), (second, 2000)] {
        sqlx::query(
            "insert into activity_exchanges
            (id, source_host, source_user, source_exchange_id, client, provider_id, account_id, requested_model, effective_model,
             outcome, input_tokens, cache_read_tokens, occurred_at)
             values ($1, 'capacity-test', 'test', $2, 'test', 'claude', $2, 'test', 'test', 'ok', $3, $3, $4)",
        )
        .bind(Uuid::new_v4())
        .bind(account)
        .bind(tokens)
        .bind(start + step)
        .execute(db)
        .await
        .unwrap();
    }
    samples(first, reset).execute(db).await.unwrap();
    samples(second, reset + Duration::days(7)).execute(db).await.unwrap();
    let accounts = || async {
        get("providers/claude/accounts").send().await.unwrap().error_for_status().unwrap().json::<Vec<ModelAccount>>().await.unwrap()
    };
    assert!(accounts().await.iter().all(|account| account.observed_capacity_ratio.is_none()));
    sqlx::query("update model_quota_samples set resets_at = $1 where provider_id = 'claude' and account_id = $2")
        .bind(reset)
        .bind(second)
        .execute(db)
        .await
        .unwrap();
    let listed = accounts().await;
    let base = listed.iter().find(|account| account.id == first).unwrap();
    let max = listed.iter().find(|account| account.id == second).unwrap();
    assert_eq!(base.observed_capacity_ratio, Some(1.0));
    assert_eq!(max.observed_capacity_ratio, Some(20.0));
    assert_eq!(max.plan.as_deref(), Some("Max"));
    assert_eq!(max.tier_multiplier, Some(20.0));

    // Equal inclusive totals and equal burn imply equal capacity, regardless of token subsets.
    sqlx::query(
        "update activity_exchanges set input_tokens = 100, output_tokens = 100,
                cache_read_tokens = 100, thinking_tokens = 100
         where source_host = 'capacity-test' and account_id = $1",
    )
    .bind(second)
    .execute(db)
    .await
    .unwrap();
    sqlx::query(
        "update activity_exchanges set output_tokens = 100, cache_read_tokens = 0 where source_host = 'capacity-test' and account_id = $1",
    )
    .bind(first)
    .execute(db)
    .await
    .unwrap();
    let second_ratio = || async { accounts().await.into_iter().find(|a| a.id == second).unwrap().observed_capacity_ratio };
    assert!((second_ratio().await.unwrap() - 1.0).abs() < 1e-9);

    sqlx::query(
        "update model_quota_samples set window_key = 'capacity-5h', kind = 'session'
         where provider_id = 'claude' and account_id = $1",
    )
    .bind(second)
    .execute(db)
    .await
    .unwrap();
    assert!(accounts().await.iter().all(|a| a.observed_capacity_ratio.is_none()));

    sqlx::query(
        "update model_quota_samples set window_key = 'capacity-weekly', kind = 'weekly',
            scope_model = case when account_id = $1 then 'TeSt' else 'test' end
         where provider_id = 'claude'",
    )
    .bind(first)
    .execute(db)
    .await
    .unwrap();
    sqlx::query(
        "insert into activity_exchanges
         (id, source_host, source_user, source_exchange_id, client, provider_id, account_id, requested_model, effective_model,
          outcome, input_tokens, occurred_at)
         values ($1, 'capacity-test', 'test', 'other-model', 'test', 'claude', $2, 'TeSt', 'other', 'ok', 10000, $3)",
    )
    .bind(Uuid::new_v4())
    .bind(second)
    .bind(start + step)
    .execute(db)
    .await
    .unwrap();
    assert!((second_ratio().await.unwrap() - 1.0).abs() < 1e-9);

    sqlx::query(
        "with inserted as (
             insert into model_quota_samples
                 (provider_id, account_id, window_key, label, used_percent, observation_state, observed_at)
              values ('claude', $1, '3p-weekly', 'Weekly', 50, 'measured', $3),
                     ('claude', $1, '3p-5h', 'Session', 50, 'measured', $3),
                     ('claude', $2, '3p-weekly', 'Weekly', 100, 'measured', $3),
                     ('claude', $2, '3p-5h', 'Session', 0, 'measured', $3)
              returning *
         )
         insert into model_quota_latest
             (sample_id, provider_id, account_id, window_key, scope_model_key, label, kind, unit,
              used_percent, remaining_percent, cadence, scope_model, status, observation_state, observed_at, stale)
         select id, provider_id, account_id, window_key, '', label, kind, unit,
                used_percent, 100.0 - used_percent, cadence, scope_model, status, observation_state, observed_at, stale
         from inserted
         on conflict (provider_id, account_id, window_key, scope_model_key) do update set
             sample_id = excluded.sample_id, used_percent = excluded.used_percent,
             remaining_percent = excluded.remaining_percent, observed_at = excluded.observed_at",
    )
    .bind(first)
    .bind(second)
    .bind(start)
    .execute(db)
    .await
    .unwrap();
    let report: ProviderQuotaReport = get("providers/claude/quota").send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let session = report.pools.iter().find(|pool| pool.window_key == "3p-5h").unwrap();
    let remaining = 0.5 / 21.0 * 100.0;
    assert_eq!(session.remaining_capacity_units, Some(0.5));
    assert_eq!(session.total_capacity_units, Some(21.0));
    assert_eq!(session.weighted_remaining_percent, Some(remaining));
    assert_eq!(session.weighted_used_percent, Some(100.0 - remaining));
    let session_fc = session.forecast.as_ref().expect("R57.6: 3p-5h pool forecast");
    assert!(
        (session_fc.points[0].remaining_percent - remaining).abs() < 1e-6,
        "R57.6: session pool forecast start ({:.4}%) must match effective pool snapshot ({remaining:.4}%)",
        session_fc.points[0].remaining_percent
    );
}

async fn assert_quota_plot_history(db: &domain::sqlx::PgPool, request: reqwest::RequestBuilder) {
    use chrono::{DateTime, Duration, Utc};

    let latest = DateTime::from_timestamp((Utc::now() - Duration::minutes(1)).timestamp(), 0).unwrap();
    domain::sqlx::query(
        "insert into model_quota_samples
             (provider_id, account_id, window_key, label, scope_model, used_percent, observed_at, observation_state)
         select 'claude', 'claude:subscription-2', 'plot-test', 'Plot test', scope_model, used,
                $1::timestamptz + offset_s * interval '1 second', 'measured'
         from (
             select 'pro' as scope_model, 1.0 as used, -7200 - n as offset_s from generate_series(1, 4001) as n
             union all values ('pro', 80.0, -1800), ('flash', 10.0, -1800), ('pro', 99.0, 0), ('flash', 11.0, 0),
                              ('pro', 100.0, 3600), (null, 10.0, -60)
         ) samples",
    )
    .bind(latest)
    .execute(db)
    .await
    .unwrap();
    domain::sqlx::query(
        "insert into model_quota_samples
             (provider_id, account_id, window_key, label, scope_model, used_percent, observed_at, observation_state)
         values ('claude', 'claude:subscription-2', 'plot-test', 'Plot test', '', 12, $1, 'measured')",
    )
    .bind(latest - Duration::minutes(1))
    .execute(db)
    .await
    .unwrap();
    let corrected_id: i64 = domain::sqlx::query_scalar(
        "insert into model_quota_samples
             (provider_id, account_id, window_key, label, scope_model, used_percent, observed_at, observation_state)
         values ('claude', 'claude:subscription-2', 'plot-test', 'Plot test', 'pro', 82, $1, 'measured')
         returning id",
    )
    .bind(latest)
    .fetch_one(db)
    .await
    .unwrap();
    // Mirror `insert_quota_sample` into `model_quota_latest` (including the future +3600s `pro`
    // sample) so `quota_report` exercises reading `model_quota_latest` AND excluding future rows.
    domain::sqlx::query(
        "insert into model_quota_latest
             (sample_id, provider_id, account_id, window_key, scope_model_key, label, kind, unit,
              used_percent, remaining_percent, cadence, scope_model, status, observation_state, observed_at, stale)
         select distinct on (provider_id, account_id, window_key, coalesce(nullif(scope_model, ''), ''))
                id, provider_id, account_id, window_key, coalesce(nullif(scope_model, ''), ''), label, kind, unit,
                used_percent, 100.0 - used_percent, cadence, nullif(scope_model, ''), status, observation_state, observed_at, stale
         from model_quota_samples
         where provider_id = 'claude' and account_id = 'claude:subscription-2' and window_key = 'plot-test'
         order by provider_id, account_id, window_key, coalesce(nullif(scope_model, ''), ''), observed_at desc, id desc
         on conflict (provider_id, account_id, window_key, scope_model_key) do update set
             sample_id = excluded.sample_id, used_percent = excluded.used_percent,
             remaining_percent = excluded.remaining_percent, observed_at = excluded.observed_at",
    )
    .execute(db)
    .await
    .unwrap();
    let report =
        |hours| request.try_clone().unwrap().query(&[("range_hours", hours), ("lookback_hours", "1"), ("window_key", "plot-test")]).send();
    let wide: Value = report("24").await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(wide["history_truncated"], true);
    assert_eq!(wide["samples"].as_array().unwrap().len(), 4000);
    assert_eq!(wide["samples"][3999]["id"], corrected_id);

    let narrow: Value = report("1").await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(narrow["history_truncated"], false);
    let samples = narrow["samples"].as_array().unwrap();
    assert_eq!(samples.len(), 5);
    assert_eq!(samples[4]["id"], corrected_id);
    assert_eq!(samples[4]["scope_model"], "pro");
    assert_eq!(samples[3]["scope_model"], "flash");
    assert_eq!(samples[2]["scope_model"], Value::Null);
    assert_eq!(samples[2]["used_percent"], 12.0);
    let account = narrow["accounts"].as_array().unwrap().iter().find(|a| a["id"] == "claude:subscription-2").unwrap();
    let pro = account["windows"].as_array().unwrap().iter().find(|w| w["window_key"] == "plot-test" && w["scope_model"] == "pro").unwrap();
    assert_eq!(pro["used_percent"], 82.0, "the report snapshot must also exclude future samples");
    assert_eq!(narrow["past_windows"], json!([]));
    for (model, rate) in [("pro", 4.0), ("flash", 2.0)] {
        for report in [&wide, &narrow] {
            let forecast = report["forecasts"]
                .as_array()
                .unwrap()
                .iter()
                .find(|f| f["scope_model"] == model && f["account_id"] == "claude:subscription-2")
                .unwrap();
            assert_eq!(forecast["drain_pct_per_hour"], rate, "a capped history must not starve recent forecasts");
        }
    }
}

#[tokio::test]
async fn quota_latest_reconciliation_fixture_purge_and_retention() {
    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return;
    };
    let admin = domain::sqlx::PgPool::connect(&base).await.unwrap();
    let name = format!("t_{}", Uuid::new_v4().simple());
    domain::sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{name}"));
    let assets = std::env::temp_dir().join(&name);
    let mut settings = Settings::fixture(url.as_str(), "127.0.0.1:0");
    settings.asset_dir = assets.clone();
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    let (state, _) = bootstrap::build(&settings).await.unwrap();
    let hub = &state.hub;
    let operator = domain::providers::internal_operator("test-operator");

    // 1. Seeded fixture data populated `model_quota_latest`.
    let latest_count: i64 = domain::sqlx::query_scalar("select count(*) from model_quota_latest").fetch_one(&hub.db).await.unwrap();
    assert!(latest_count > 0, "fixture seed should populate model_quota_latest");

    // 2. Live ingestion purges fixture leaks and reconciles quota windows without
    //    treating a noncanonical provider as proxy-owned collector inventory.
    let now = chrono::Utc::now();
    domain::sqlx::query(
        "insert into model_provider_instances (id, label, family, mode, verification)
         values ('live-ag', 'Live AG', 'antigravity', 'live', 'live_verified')",
    )
    .execute(&hub.db)
    .await
    .unwrap();
    // Seed a leaked fixture-host account and a legacy pre-0017 proxy account under the live provider.
    domain::sqlx::query(
        "insert into model_accounts (id, provider_id, source_account_id, display_name, host, unix_user, last_observed_at)
         values
           ('live-ag:fixture-leak', 'live-ag', 'fixture-leak', 'Fixture Leak', 'fixture-host', 'can', $1),
           ('live-ag:legacy-proxy', 'live-ag', 'proxy:old', 'Legacy Proxy', 'atlas', 'can', $1)",
    )
    .bind(now - chrono::Duration::hours(2))
    .execute(&hub.db)
    .await
    .unwrap();
    domain::sqlx::query(
        "insert into model_quota_latest (sample_id, provider_id, account_id, window_key, scope_model_key, label, observed_at)
         values
           (1, 'live-ag', 'live-ag:fixture-leak', '5h', '', '5h', $1),
           (2, 'live-ag', 'live-ag:legacy-proxy', '5h', '', '5h', $1),
           (3, 'live-ag', 'live-ag:real', 'legacy-quota', '', 'Legacy', $1),
           (4, 'live-ag', 'live-ag:real', '3p-5h', '', '3P Unscoped', $1)",
    )
    .bind(now - chrono::Duration::minutes(10))
    .execute(&hub.db)
    .await
    .unwrap();

    // Defensive read-path filter hides fixture-host on live providers even before ingestion.
    let pre_accounts = domain::providers::list_accounts(hub, &operator, "live-ag").await.unwrap();
    assert!(
        !pre_accounts.iter().any(|a| a.id == "live-ag:fixture-leak"),
        "live provider read must filter out fixture-host accounts defensively"
    );

    let batch = contracts::providers::ObservationBatch {
        provider_id: "live-ag".into(),
        provider_label: "Live AG".into(),
        provider_family: "antigravity".into(),
        router_id: Some("fleetix-proxy".into()),
        replace_router_owner: false,
        source_host: "atlas".into(),
        source_user: "can".into(),
        source_publisher: Some("fleetix-agent-proxy".into()),
        account_inventory_complete: true,
        collected_at: now,
        health: contracts::providers::ProviderHealth::Healthy,
        status_message: None,
        capabilities: Default::default(),
        evidence_kinds: Default::default(),
        accounts: vec![contracts::providers::ModelAccount {
            id: "live-ag:real".into(),
            provider_id: "live-ag".into(),
            source_account_id: "real".into(),
            lane: None,
            lane_observed: false,
            display_name: "Real".into(),
            email: None,
            masked_email: None,
            note: None,
            plan: None,
            tier_multiplier: None,
            observed_capacity_ratio: None,
            status: contracts::providers::AccountStatus::Ready,
            enabled: true,
            priority: 0,
            weight: 1,
            cooldown_until: None,
            status_message: None,
            last_error: None,
            last_error_observed: false,
            is_active: true,
            is_preferred: false,
            is_preferred_observed: false,
            is_next_pick: false,
            enrollment_state: contracts::providers::EnrollmentState::Verified,
            host: Some("atlas".into()),
            unix_user: Some("can".into()),
            credential_fingerprint: None,
            last_used_at: None,
            last_observed_at: Some(now),
            capabilities: Default::default(),
            success_count: 0,
            failure_count: 0,
            windows: vec![contracts::providers::QuotaWindow {
                window_key: "3p-5h".into(),
                label: "3P 5h".into(),
                kind: contracts::providers::QuotaWindowKind::Session,
                unit: contracts::providers::QuotaUnit::Percent,
                used_percent: Some(25.0),
                remaining_percent: Some(75.0),
                used_amount: None,
                limit_amount: None,
                currency: None,
                resets_at: Some(now + chrono::Duration::hours(4)),
                window_duration_mins: Some(300),
                cadence: contracts::providers::ResetCadence::RollingOnUse,
                scope_model: Some("claude".into()),
                status: contracts::providers::QuotaStatus::Allowed,
                observation_state: contracts::providers::QuotaObservationState::Measured,
                observed_at: Some(now),
                stale: false,
                error_reason: None,
            }],
            reset_grant: None,
            rolling_starter: None,
        }],
        quota_samples: vec![],
        reset_grants: Default::default(),
        key_groups: vec![],
        models: vec![],
        routing_status: None,
        proxy_logs: vec![],
    };
    domain::providers::ingest_pushed_observations(hub, &operator, "live-ag", batch).await.unwrap();

    let post_accounts = domain::providers::list_accounts(hub, &operator, "live-ag").await.unwrap();
    assert_eq!(post_accounts.len(), 2, "the legacy account on a noncanonical provider must survive, unlike the fixture leak");
    assert!(post_accounts.iter().any(|a| a.id == "live-ag:legacy-proxy"));
    let real = post_accounts.iter().find(|a| a.id == "live-ag:real").unwrap();
    assert_eq!(real.windows.len(), 1, "stale legacy-quota and superseded unscoped 3p-5h must be pruned");
    assert_eq!(real.windows[0].window_key, "3p-5h");
    assert_eq!(real.windows[0].scope_model.as_deref(), Some("claude"));

    // 3. `purge_fixture_data` deletes fixture providers and fixture-host accounts.
    domain::providers::purge_fixture_data(hub).await.unwrap();
    let fixture_providers_left: i64 = domain::sqlx::query_scalar("select count(*) from model_provider_instances where mode = 'fixture'")
        .fetch_one(&hub.db)
        .await
        .unwrap();
    assert_eq!(fixture_providers_left, 0);
    let live_providers_left: i64 =
        domain::sqlx::query_scalar("select count(*) from model_provider_instances where id = 'live-ag'").fetch_one(&hub.db).await.unwrap();
    assert_eq!(live_providers_left, 1);

    // 4. `enforce_retention` prunes old `model_quota_samples` beyond `detail_retention_days`.
    domain::sqlx::query(
        "insert into model_quota_samples (provider_id, account_id, window_key, label, observed_at)
         values ('live-ag', 'live-ag:real', '3p-5h', 'Old', $1)",
    )
    .bind(now - chrono::Duration::days(60))
    .execute(&hub.db)
    .await
    .unwrap();
    let evicted = domain::providers::capture::enforce_retention(hub).await.unwrap();
    assert!(evicted >= 1, "enforce_retention should prune expired model_quota_samples");
    let old_samples_left: i64 =
        domain::sqlx::query_scalar("select count(*) from model_quota_samples where provider_id = 'live-ag' and observed_at < $1")
            .bind(now - chrono::Duration::days(40))
            .fetch_one(&hub.db)
            .await
            .unwrap();
    assert_eq!(old_samples_left, 0);

    // 5. `ClearTarget::QuotaHistory` clears both `model_quota_samples` and `model_quota_latest`.
    domain::providers::capture::clear_data(
        hub,
        &operator,
        contracts::providers::ClearDataIn { target: contracts::providers::ClearTarget::QuotaHistory },
    )
    .await
    .unwrap();
    let latest_after_clear: i64 = domain::sqlx::query_scalar("select count(*) from model_quota_latest").fetch_one(&hub.db).await.unwrap();
    assert_eq!(latest_after_clear, 0);

    hub.db.close().await;
    domain::sqlx::query(&format!("drop database {name} with (force)")).execute(&admin).await.unwrap();
    let _ = std::fs::remove_dir_all(assets);
}

#[tokio::test]
async fn astra_a154_pushed_sparse_observation_never_certifies_defaults() {
    use chrono::Utc;
    use contracts::providers::{ObservedPolicyField, RoutingView};
    use domain::sqlx;

    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return;
    };
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    let name = format!("t_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{name}"));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = Settings::fixture(url.as_str(), &addr.to_string());
    let assets = std::env::temp_dir().join(&name);
    settings.asset_dir = assets.clone();
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    let (state, _) = bootstrap::build(&settings).await.unwrap();
    let token = Uuid::new_v4().to_string();
    domain::system::issue_token(&state.hub.db, "operator", contracts::Role::Operator, Some(token.clone())).await.unwrap();
    let hub = state.hub.clone();
    let server = tokio::spawn(async move { axum::serve(listener, fleetix_hubd::router(state)).await.unwrap() });
    let http = reqwest::Client::new();

    // A154: push raw sparse HTTP JSON omitting most policy & rolling_starter keys while setting
    // provenance_version=1, revision_observed=true, rolling_starter_observed=true.
    let raw_batch = json!({
        "provider_id": "sparse-prov",
        "provider_label": "Sparse Provider",
        "provider_family": "claude",
        "source_host": "atlas",
        "source_user": "can",
        "source_publisher": "fleetix-agent-proxy",
        "collected_at": Utc::now(),
        "router_id": "router-sparse",
        "capabilities": ["set_route_policy", "configure_rolling_starter"],
        "accounts": [],
        "routing_status": {
            "provider_id": "sparse-prov",
            "router_id": "router-sparse",
            "revision": 7,
            "provenance_version": 1,
            "revision_observed": true,
            "rolling_starter_observed": true,
            "preferences_observed": false,
            "clients": [],
            "lockouts": [],
            "recent_logs": [],
            "policy": { "strategy": "fill_first" },
            "rolling_starter": { "enabled": true }
        }
    });
    let resp = http
        .post(format!("http://{addr}/v1/providers/sparse-prov/observations"))
        .bearer_auth(&token)
        .json(&raw_batch)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let view: RoutingView = http
        .get(format!("http://{addr}/v1/providers/sparse-prov/routing"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(view.revision, 7);
    assert_eq!(view.policy_revision, None, "A154: sparse pushed policy must NOT certify policy_revision");
    assert_eq!(view.rolling_starter_revision, None, "A154: sparse pushed starter must NOT certify rolling_starter_revision");
    assert!(!view.policy_verified(), "A154: sparse pushed policy must NOT be policy_verified");
    assert!(!view.rolling_starter_verified(), "A154: sparse pushed starter must NOT be rolling_starter_verified");
    assert_eq!(
        view.observed_policy_fields,
        Some(std::collections::BTreeSet::from([ObservedPolicyField::Strategy])),
        "A154: only wire-present strategy field may be marked observed"
    );

    server.abort();
    hub.db.close().await;
    domain::sqlx::query(&format!("drop database {name} with (force)")).execute(&admin).await.unwrap();
    let _ = std::fs::remove_dir_all(assets);
}

#[tokio::test]
async fn astra_a260_http_receipt_distinguishes_explicit_null_and_omission() {
    use chrono::Utc;
    use contracts::providers::{OperationStatus, ProviderOperation, RoutingView};
    use domain::sqlx;

    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed API test");
        return;
    };
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    let name = format!("t_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{name}"));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = Settings::fixture(url.as_str(), &addr.to_string());
    let assets = std::env::temp_dir().join(&name);
    settings.asset_dir = assets.clone();
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    let (state, _) = bootstrap::build(&settings).await.unwrap();
    let token = Uuid::new_v4().to_string();
    domain::system::issue_token(&state.hub.db, "operator", contracts::Role::Operator, Some(token.clone())).await.unwrap();
    let hub = state.hub.clone();
    let server = tokio::spawn(async move { axum::serve(listener, fleetix_hubd::router(state)).await.unwrap() });
    let http = reqwest::Client::new();

    // Seed an untracked headerless provider so an omitted receipt applies the command fallback
    // and advances local CAS, while an explicit `"receipt": null` must be rejected with 400.
    let seed = json!({
        "provider_id": "hdr-prov",
        "provider_label": "Headerless Provider",
        "provider_family": "claude",
        "source_host": "atlas",
        "source_user": "can",
        "source_publisher": "fleetix-agent-proxy",
        "collected_at": Utc::now(),
        "router_id": "router-hdr-a260",
        "capabilities": ["set_pool_override"],
        "accounts": [{
            "provider_id": "hdr-prov", "id": "hdr-prov:a", "source_account_id": "a",
            "display_name": "a", "lane": "claude", "enabled": true, "is_preferred": false
        }],
        "routing_status": {
            "provider_id": "hdr-prov",
            "router_id": "router-hdr-a260",
            "revision": 0,
            "provenance_version": 1,
            "revision_observed": false,
            "rolling_starter_observed": true,
            "preferences_observed": true,
            "clients": [],
            "lockouts": [],
            "recent_logs": [],
            "policy": { "strategy": "fill_first", "preferred_account_id": null, "applied_preferred_by_lane": {} },
            "rolling_starter": {}
        }
    });
    assert_eq!(
        http.post(format!("http://{addr}/v1/providers/hdr-prov/observations"))
            .bearer_auth(&token)
            .json(&seed)
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );

    let op: ProviderOperation = http
        .post(format!("http://{addr}/v1/providers/hdr-prov/operations"))
        .bearer_auth(&token)
        .json(&json!({
            "idempotency_key": Uuid::new_v4().to_string(),
            "target_router_id": "router-hdr-a260",
            "command": { "facet": "routing", "payload": { "op": "set_pool_override", "account_id": "hdr-prov:a", "lane": "claude" } }
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(op.status, OperationStatus::Pending);

    // 1. Explicit `"receipt": null` MUST be rejected with 422 (`invalid_receipt`) and leave local CAS & override unchanged.
    let null_resp = http
        .post(format!("http://{addr}/v1/providers/operations/{}/receipt", op.id))
        .bearer_auth(&token)
        .json(&json!({ "status": "succeeded", "receipt": null }))
        .send()
        .await
        .unwrap();
    assert_eq!(null_resp.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY, "A260: explicit receipt:null must return 422");
    let null_body: Value = null_resp.json().await.unwrap();
    assert_eq!(null_body["code"], "invalid_receipt");
    let view_after_null: RoutingView = http
        .get(format!("http://{addr}/v1/providers/hdr-prov/routing"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(view_after_null.revision, 0, "A260: rejected explicit receipt:null must not advance local CAS");
    assert!(view_after_null.policy.applied_preferred_by_lane.is_empty());

    // 2. Omitted `"receipt"` key MUST succeed and apply the command fallback & advance local CAS.
    let omitted_op: ProviderOperation = http
        .post(format!("http://{addr}/v1/providers/operations/{}/receipt", op.id))
        .bearer_auth(&token)
        .json(&json!({ "status": "succeeded" }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(omitted_op.status, OperationStatus::Succeeded);
    let view_after_omitted: RoutingView = http
        .get(format!("http://{addr}/v1/providers/hdr-prov/routing"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(view_after_omitted.revision, 1, "A260: omitted receipt on headerless router must advance local CAS");
    assert_eq!(view_after_omitted.policy.applied_preferred_by_lane.get("claude").map(String::as_str), Some("hdr-prov:a"));

    server.abort();
    hub.db.close().await;
    domain::sqlx::query(&format!("drop database {name} with (force)")).execute(&admin).await.unwrap();
    let _ = std::fs::remove_dir_all(assets);
}

#[tokio::test]
async fn weekly_rescue_policy_http_preserves_omission_but_applies_explicit_disable() {
    use contracts::providers::{ObservedPolicyField, OperationStatus, ProviderOperation, RouteStrategy, RoutingPolicy, RoutingView};
    use domain::sqlx;

    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed API test");
        return;
    };
    let admin = sqlx::PgPool::connect(&base).await.unwrap();
    let name = format!("t_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let mut url = reqwest::Url::parse(&base).unwrap();
    url.set_path(&format!("/{name}"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = Settings::fixture(url.as_str(), &addr.to_string());
    settings.asset_dir = std::env::temp_dir().join(&name);
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    let (state, _) = bootstrap::build(&settings).await.unwrap();
    let token = Uuid::new_v4().to_string();
    domain::system::issue_token(&state.hub.db, "operator", contracts::Role::Operator, Some(token.clone())).await.unwrap();
    let hub = state.hub.clone();
    let server = tokio::spawn(async move { axum::serve(listener, fleetix_hubd::router(state)).await.unwrap() });
    let http = reqwest::Client::new();
    let post = |path| http.post(format!("http://{addr}/v1/providers/{path}")).bearer_auth(&token);
    let mut policy = RoutingPolicy::default();
    let observe = |revision, policy: Value, fields: Value| {
        post("rescue-test/observations").json(&json!({
            "provider_id": "rescue-test", "provider_label": "Rescue Test", "provider_family": "claude",
            "source_host": "atlas", "source_user": "can", "source_publisher": "fleetix-agent-proxy",
            "collected_at": chrono::Utc::now(), "router_id": "rescue-router", "capabilities": ["set_route_policy"], "accounts": [],
            "routing_status": {
                "provider_id": "rescue-test", "router_id": "rescue-router", "revision": revision,
                "revision_observed": true, "provenance_version": 1, "policy_revision": revision,
                "clients": [], "lockouts": [], "recent_logs": [], "policy": policy, "rolling_starter": {},
                "observed_policy_fields": fields,
            }
        }))
    };
    observe(7, json!(policy), Value::Null).send().await.unwrap().error_for_status().unwrap();
    let mut revision_8 = json!(policy);
    revision_8.as_object_mut().unwrap().remove("weekly_forecast_rescue");
    observe(8, revision_8, json!(ObservedPolicyField::LEGACY_WRITABLE)).send().await.unwrap().error_for_status().unwrap();
    // The proxy enabled rescue at revision 8, but Hub only received the eight legacy fields.
    policy.weekly_forecast_rescue.enabled = true;
    policy.weekly_forecast_rescue.snapshot_ttl_secs = 180;
    policy.strategy = RouteStrategy::FillFirst;
    let mut legacy_policy = json!(policy);
    legacy_policy.as_object_mut().unwrap().remove("weekly_forecast_rescue");
    let request = |key, revision, policy| {
        json!({
            "idempotency_key": key, "expected_revision": revision, "target_router_id": "rescue-router",
            "command": {"facet": "routing", "payload": {"op": "set_route_policy", "policy": policy}},
        })
    };
    let legacy = request("legacy", 8, legacy_policy.clone());
    let submit = |body: Value| async move {
        post("rescue-test/operations")
            .json(&body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<ProviderOperation>()
            .await
            .unwrap()
    };
    let collector = Uuid::new_v4().to_string();
    domain::system::issue_token(&hub.db, "legacy-collector", contracts::Role::Collector, Some(collector.clone())).await.unwrap();
    let claim = || async {
        http.post(format!("http://{addr}/v1/providers/operations/claim"))
            .bearer_auth(&collector)
            .json(&json!({"host":"atlas", "unix_user":"can", "router_id":"rescue-router", "provider_ids":["rescue-test"]}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Vec<ProviderOperation>>()
            .await
            .unwrap()
    };
    let report = |id, receipt, bearer: &str| {
        http.post(format!("http://{addr}/v1/providers/operations/{id}/receipt"))
            .bearer_auth(bearer)
            .json(&json!({"status": "succeeded", "receipt": receipt}))
    };
    let receipt = |id, revision, policy| report(id, json!({"applied": true, "revision": revision, "policy": policy}), &collector);
    let preserved = submit(legacy.clone()).await;
    let stored: Value =
        sqlx::query_scalar("select command from model_operations where id = $1").bind(preserved.id).fetch_one(&hub.db).await.unwrap();
    assert_eq!(stored["payload"]["policy"], legacy_policy);
    assert_eq!(stored["_require_rescue_confirmation"], false);
    let claimed = claim().await;
    assert_eq!(claimed[0].id, preserved.id);
    assert_eq!(json!(claimed[0].command)["payload"]["policy"], legacy_policy);
    let mut explicit = policy.clone();
    explicit.weekly_forecast_rescue = Default::default();
    let conflict = post("rescue-test/operations").json(&request("legacy", 8, json!(explicit))).send().await.unwrap();
    assert_eq!(conflict.status(), reqwest::StatusCode::CONFLICT);
    receipt(preserved.id, 9, json!(policy)).send().await.unwrap().error_for_status().unwrap();

    policy.weekly_forecast_rescue = Default::default();
    let disabled = submit(request("disable", 9, json!(policy))).await;
    assert_eq!(json!(disabled.command)["payload"]["policy"], json!(policy));
    assert_eq!(claim().await[0].id, disabled.id);
    let mut wrong_policy = policy.clone();
    wrong_policy.weekly_forecast_rescue.enabled = true;
    let mut unresolvable = json!({"applied": true, "revision": 10, "policy": policy, "observed_policy_fields": ObservedPolicyField::ALL});
    unresolvable["unresolvable_policy_fields"] = json!([ObservedPolicyField::WeeklyForecastRescue]);
    let routing = || async {
        http.get(format!("http://{addr}/v1/providers/rescue-test/routing"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<RoutingView>()
            .await
            .unwrap()
    };
    for unconfirmed in [
        json!({"applied": true, "revision": 10, "policy": legacy_policy, "observed_policy_fields": ObservedPolicyField::LEGACY_WRITABLE}),
        json!({"applied": true, "revision": 10, "policy": wrong_policy}),
        unresolvable,
    ] {
        let response = report(disabled.id, unconfirmed, &collector).send().await.unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        let stored: ProviderOperation = response.json().await.unwrap();
        assert_eq!(stored.status, OperationStatus::Ambiguous);
        assert!(stored.error.unwrap().contains("did not confirm the requested weekly forecast rescue policy"));
        let saved = routing().await;
        assert_eq!(saved.revision, 9);
        assert!(saved.policy.weekly_forecast_rescue.enabled);
    }
    receipt(disabled.id, 10, json!(policy)).send().await.unwrap().error_for_status().unwrap();
    assert!(!routing().await.policy.weekly_forecast_rescue.enabled);
    assert_eq!(submit(legacy).await.id, preserved.id, "omitted-field retries retain the original intent");

    let fields = ObservedPolicyField::LEGACY_WRITABLE;
    post("legacy-test/observations")
        .json(&json!({
            "provider_id": "legacy-test", "provider_label": "Legacy Test", "provider_family": "claude",
            "source_host": "atlas", "source_user": "can", "source_publisher": "fleetix-agent-proxy",
            "collected_at": chrono::Utc::now(), "router_id": "legacy-router", "capabilities": ["set_route_policy"], "accounts": [],
            "routing_status": {
                "provider_id": "legacy-test", "router_id": "legacy-router", "revision": 1,
                "revision_observed": true, "provenance_version": 1, "observed_policy_fields": fields,
                "clients": [], "lockouts": [], "recent_logs": [], "policy": legacy_policy, "rolling_starter": {},
            }
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let mut changed = legacy_policy;
    changed["strategy"] = json!("round_robin");
    let mut request = request("first-save", 1, changed.clone());
    request["target_router_id"] = json!("legacy-router");
    let queued: ProviderOperation =
        post("legacy-test/operations").json(&request).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    assert_eq!(json!(queued.command)["payload"]["policy"], changed);
    let settled: ProviderOperation = report(queued.id, json!({"applied": true, "revision": 2, "policy": changed}), &token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(settled.status, OperationStatus::Succeeded);
    let saved: RoutingView = http
        .get(format!("http://{addr}/v1/providers/legacy-test/routing"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(saved.policy.strategy, RouteStrategy::RoundRobin);
    assert_eq!(saved.observed_policy_fields, Some(fields.into_iter().collect()));
    assert!(saved.policy_verified_for(&fields));

    server.abort();
    hub.db.close().await;
    sqlx::query(&format!("drop database {name} with (force)")).execute(&admin).await.unwrap();
    let _ = std::fs::remove_dir_all(settings.asset_dir);
}
