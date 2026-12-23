//! End-to-end behaviour over HTTP with fixture adapters and a real
//! PostgreSQL. Skips (passes trivially, with a note) when
//! `HUB_TEST_DATABASE_URL` is unset — see `scripts/dev-db.sh`.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use contracts::client::{ClientError, HubClient};
use contracts::*;
use fleetix_hubd::bootstrap::{self, Fixtures, Settings};
use integrations::fixture::{FixturePublisher, PublishMode};
use serde_json::json;
use uuid::Uuid;

struct H {
    op: HubClient,
    agent: HubClient,
    procedure: HubClient,
    ingest: HubClient,
    fx: Fixtures,
    hub: domain::Hub,
    db_url: String,
    assets: std::path::PathBuf,
    url: String,
    server: tokio::task::JoinHandle<()>,
}

async fn fresh_db() -> Option<String> {
    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return None;
    };
    let admin = domain::sqlx::PgPool::connect(&base).await.expect("connect admin db");
    let name = format!("t_{}", Uuid::new_v4().simple());
    domain::sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    // `.../hub?host=..` → `.../t_xxx?host=..`
    let (head, query) = base.split_once('?').map(|(h, q)| (h.to_string(), format!("?{q}"))).unwrap_or((base.clone(), String::new()));
    let head = head.rsplit_once('/').map(|(h, _)| h.to_string()).unwrap();
    Some(format!("{head}/{name}{query}"))
}

async fn start(db_url: &str, assets: &std::path::Path) -> H {
    start_with(db_url, assets, |_| {}).await
}

async fn start_with(db_url: &str, assets: &std::path::Path, configure: impl FnOnce(&mut Settings)) -> H {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut s = Settings::fixture(db_url, &addr);
    s.summary_stale_hours = Some(26);
    s.asset_dir = assets.to_path_buf();
    s.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    s.seed_file = Some(concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry/hub.fixture.json").into());
    configure(&mut s);
    let (state, fx) = bootstrap::build(&s).await.unwrap();
    for (name, role, token) in
        [("operator", Role::Operator, "op"), ("agent", Role::Agent, "ag"), ("windmill", Role::Procedure, "pr"), ("n8n", Role::Ingest, "in")]
    {
        domain::system::issue_token(&state.hub.db, name, role, Some(token.into())).await.unwrap();
    }
    let w = fx.windmill.clone().unwrap();
    w.connect(&s.public_url, "pr");
    w.manual_timers.store(true, std::sync::atomic::Ordering::SeqCst);
    let hub = state.hub.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, fleetix_hubd::router(state)).await.unwrap();
    });
    let url = s.public_url.clone();
    H {
        op: HubClient::new(&url, "op"),
        agent: HubClient::new(&url, "ag"),
        procedure: HubClient::new(&url, "pr"),
        ingest: HubClient::new(&url, "in"),
        fx,
        hub,
        db_url: db_url.into(),
        assets: assets.into(),
        url,
        server,
    }
}

async fn harness() -> Option<H> {
    let db = fresh_db().await?;
    let assets = std::env::temp_dir().join(format!("ihub-test-{}", Uuid::new_v4()));
    Some(start(&db, &assets).await)
}

fn code(e: ClientError) -> String {
    match e {
        ClientError::Api { error, .. } => error.code,
        other => panic!("expected API error, got {other}"),
    }
}

const LOOK_PNG: &[u8] = b"\x89PNG\r\n\x1a\nfixture";

fn look_input(source: Option<Uuid>, variants: i32) -> LookPassIn {
    LookPassIn {
        source_asset_id: source,
        prompt: "an individual".into(),
        strength: source.map(|_| 0.5),
        variants,
        size: LookSize::Test,
        reuse_seeds_from: None,
    }
}

impl H {
    async fn look_upload(&self, persona: Uuid) -> Asset {
        self.op.upload_look_image(persona, "image/png", true, LOOK_PNG.to_vec()).await.unwrap()
    }

    async fn finish_look(&self, persona: Uuid, pass: Uuid, variants: usize) -> LookPass {
        self.tick().await;
        self.wait_queued(pass, variants).await;
        let comfy = self.fx.comfy.as_ref().unwrap();
        for _ in 0..variants as u64 * (comfy.steps + 1) {
            comfy.tick();
        }
        self.tick().await;
        let pass = self.op.individual_look(persona).await.unwrap().passes.into_iter().find(|p| p.generation.id == pass).unwrap();
        assert_eq!(pass.generation.state, GenerationState::Succeeded, "{pass:?}");
        pass
    }

    async fn release_look_outbox(&self) {
        domain::sqlx::query("update outbox set next_attempt_at = now() where state = 'pending'").execute(&self.hub.db).await.unwrap();
    }
}

#[tokio::test]
async fn calendar_startup_only_revokes_sources_for_the_authoritative_config() {
    let Some(db) = fresh_db().await else { return };
    let mut settings = Settings::fixture(&db, "127.0.0.1:0");
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    let config_file = std::env::temp_dir().join(format!("ihub-calendar-{}.json", Uuid::new_v4()));
    tokio::fs::write(&config_file, r#"{"sources":[{"owner":"member","provider":"ics_url","label":"work"}]}"#).await.unwrap();
    settings.calendar_config = Some(config_file.clone());
    let (api, _) = bootstrap::build(&settings).await.unwrap();
    let actor = domain::Actor::system();
    assert!(api.hub.calendar_source_system(&actor, "member", "work").await.unwrap().enabled);
    tokio::fs::remove_file(config_file).await.unwrap();
    settings.calendar_config = None;
    let (worker, _) = bootstrap::build_worker(&settings).await.unwrap();
    assert!(worker.hub.calendar_source_system(&actor, "member", "work").await.unwrap().enabled);
    let (api, _) = bootstrap::build(&settings).await.unwrap();
    let source = api.hub.calendar_source_system(&actor, "member", "work").await.unwrap();
    assert!(!source.enabled);
    assert_eq!(source.status, "disabled");
}

#[tokio::test]
async fn outbox_leases_commit_before_delivery_fence_expired_owners_and_budget_the_tick() {
    use domain::{outbox, sqlx};
    let Some(h) = harness().await else { return };
    let db = &h.hub.db;
    sqlx::query("insert into outbox (id, topic, idempotency_key, payload) values ($1, 'test', 'lease', '{}')")
        .bind(Uuid::new_v4())
        .execute(db)
        .await
        .unwrap();
    let first = outbox::claim_due(db).await.unwrap().unwrap();
    assert!(outbox::claim_due(db).await.unwrap().is_none());
    let mut tx = db.begin().await.unwrap();
    sqlx::query("select id from outbox where id = $1 for update nowait").bind(first.id).execute(&mut *tx).await.unwrap();
    sqlx::query("update outbox set leased_until = now() where id = $1").bind(first.id).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let second = outbox::claim_due(db).await.unwrap().unwrap();
    assert_ne!(first.lease_token, second.lease_token);
    let mut conn = db.acquire().await.unwrap();
    assert_eq!(outbox::fail(&mut conn, &first, "stale", true).await.unwrap(), None);
    assert!(!outbox::defer(&mut conn, &first, 30, "stale").await.unwrap());
    outbox::mark_delivered(&mut conn, &first).await.unwrap();
    let owner: Uuid = sqlx::query_scalar("select lease_token from outbox where id = $1 and state = 'pending'")
        .bind(second.id)
        .fetch_one(db)
        .await
        .unwrap();
    assert_eq!(owner, second.lease_token);
    outbox::mark_delivered(&mut conn, &second).await.unwrap();
    drop(conn);
    sqlx::query(
        "insert into outbox (id, topic, idempotency_key, payload)
                 select gen_random_uuid(), 'test', 'budget:' || i, '{}' from generate_series(1, 33) i",
    )
    .execute(db)
    .await
    .unwrap();
    assert_eq!(worker::drain_outbox(&h.hub).await.unwrap(), 32);
    assert_eq!(worker::drain_outbox(&h.hub).await.unwrap(), 1);
    h.server.abort();
}

#[tokio::test]
async fn a_look_pass_uploads_its_source_before_the_procedure_runs() {
    let Some(h) = harness().await else { return };
    let persona = h.persona().await.id;
    let source = h.look_upload(persona).await;
    let pass = h.op.request_look_pass(persona, &look_input(Some(source.id), 1)).await.unwrap();
    let pass = h.finish_look(persona, pass.generation.id, 1).await;
    assert!(h.fx.comfy.as_ref().unwrap().uploads().contains(&(format!("hub-{}.png", source.sha256), LOOK_PNG.len())));
    assert!(!pass.assets.is_empty());
    assert!(pass.assets.iter().all(|a| a.persona_id == Some(persona)));
}

#[tokio::test]
async fn a_source_upload_outage_retries_without_starting_the_procedure() {
    let Some(h) = harness().await else { return };
    let persona = h.persona().await.id;
    let source = h.look_upload(persona).await;
    let comfy = h.fx.comfy.as_ref().unwrap();
    comfy.fail_uploads.store(true, std::sync::atomic::Ordering::SeqCst);
    let pass = h.op.request_look_pass(persona, &look_input(Some(source.id), 1)).await.unwrap();
    h.tick().await;
    let state: String = domain::sqlx::query_scalar("select state from outbox where idempotency_key=$1")
        .bind(format!("generation:{}", pass.generation.id))
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    assert_eq!(state, "pending");
    let roots: i64 =
        domain::sqlx::query_scalar("select count(*) from execution_attempts where generation_request_id=$1 and kind='windmill_root'")
            .bind(pass.generation.id)
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
    assert_eq!(roots, 0);
    assert!(comfy.queued().is_empty());
    comfy.fail_uploads.store(false, std::sync::atomic::Ordering::SeqCst);
    h.release_look_outbox().await;
    h.finish_look(persona, pass.generation.id, 1).await;
}

#[tokio::test]
async fn look_passes_form_a_tree_by_source_asset() {
    let Some(h) = harness().await else { return };
    let persona = h.persona().await.id;
    let source = h.look_upload(persona).await;
    let p1 = h.op.request_look_pass(persona, &look_input(Some(source.id), 1)).await.unwrap();
    let p1 = h.finish_look(persona, p1.generation.id, 1).await;
    let child = p1.assets[0].id;
    let p2 = h.op.request_look_pass(persona, &look_input(Some(child), 1)).await.unwrap();
    let p3 = h.op.request_look_pass(persona, &look_input(Some(source.id), 1)).await.unwrap();
    let look = h.op.individual_look(persona).await.unwrap();
    for (id, source) in [(p1.generation.id, source.id), (p2.generation.id, child), (p3.generation.id, source.id)] {
        assert_eq!(look.passes.iter().find(|p| p.generation.id == id).unwrap().generation.source_asset_id, Some(source));
    }
}

#[tokio::test]
async fn a_second_look_pass_waits_for_the_gpu_gate() {
    let Some(h) = harness().await else { return };
    domain::production::register_engine(&h.hub, "comfy-atlas", "fixture://comfyui", json!({"admission":{"max_in_flight":1}}))
        .await
        .unwrap();
    let persona = h.persona().await.id;
    let p1 = h.op.request_look_pass(persona, &look_input(None, 1)).await.unwrap();
    h.tick().await;
    h.wait_queued(p1.generation.id, 1).await;
    let p2 = h.op.request_look_pass(persona, &look_input(None, 1)).await.unwrap();
    h.tick().await;
    let look = h.op.individual_look(persona).await.unwrap();
    assert_eq!(look.passes.iter().find(|p| p.generation.id == p2.generation.id).unwrap().generation.state, GenerationState::Requested);
    let comfy = h.fx.comfy.as_ref().unwrap();
    for _ in 0..=comfy.steps {
        comfy.tick();
    }
    h.tick().await;
    assert_eq!(
        h.op.individual_look(persona).await.unwrap().passes.iter().find(|p| p.generation.id == p1.generation.id).unwrap().generation.state,
        GenerationState::Succeeded
    );
    h.release_look_outbox().await;
    h.finish_look(persona, p2.generation.id, 1).await;
}

#[tokio::test]
async fn cancelling_a_queued_look_pass_never_submits_it() {
    let Some(h) = harness().await else { return };
    domain::production::register_engine(
        &h.hub,
        "comfy-atlas",
        "fixture://comfyui",
        json!({"admission":{"defer_while_llm_loaded":true,"llm_running_url":"http://llama-swap/running"}}),
    )
    .await
    .unwrap();
    let peer = h.fx.gpu_peer.as_ref().unwrap();
    peer.loaded.store(true, std::sync::atomic::Ordering::SeqCst);
    let persona = h.persona().await.id;
    let pass = h.op.request_look_pass(persona, &look_input(None, 1)).await.unwrap();
    h.tick().await;
    assert_eq!(h.op.individual_look(persona).await.unwrap().passes[0].generation.state, GenerationState::Requested);
    h.op.cancel_generation(pass.generation.id).await.unwrap();
    peer.loaded.store(false, std::sync::atomic::Ordering::SeqCst);
    h.release_look_outbox().await;
    h.tick().await;
    let comfy = h.fx.comfy.as_ref().unwrap();
    assert!(comfy.queued().is_empty() && comfy.running().is_none());
    let state: String = domain::sqlx::query_scalar("select state from outbox where idempotency_key=$1")
        .bind(format!("generation:{}", pass.generation.id))
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    assert_eq!(state, "dead");
}

#[tokio::test]
async fn reused_seeds_match_the_earlier_pass() {
    let Some(h) = harness().await else { return };
    let persona = h.persona().await.id;
    let p1 = h.op.request_look_pass(persona, &look_input(None, 2)).await.unwrap();
    h.finish_look(persona, p1.generation.id, 2).await;
    let mut input = look_input(None, 2);
    input.reuse_seeds_from = Some(p1.generation.id);
    let p2 = h.op.request_look_pass(persona, &input).await.unwrap();
    h.finish_look(persona, p2.generation.id, 2).await;
    input.reuse_seeds_from = Some(p2.generation.id);
    let p3 = h.op.request_look_pass(persona, &input).await.unwrap();
    h.finish_look(persona, p3.generation.id, 2).await;
    let mut seeds = Vec::new();
    for id in [p1.generation.id, p2.generation.id, p3.generation.id] {
        let job: serde_json::Value = domain::sqlx::query_scalar("select payload from outbox where idempotency_key=$1")
            .bind(format!("generation:{id}"))
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
        seeds.push(job["prompts"].as_array().unwrap().iter().map(|p| p["8"]["inputs"]["seed"].as_u64().unwrap()).collect::<Vec<_>>());
    }
    assert_eq!(seeds[0].len(), 2);
    assert_eq!(seeds[0], seeds[1]);
    assert_eq!(seeds[1], seeds[2], "a chain of reuse keeps the first pass's seeds");
}

#[tokio::test]
async fn a_finished_look_pass_notifies_once() {
    let Some(h) = harness().await else { return };
    let persona = h.persona().await.id;
    let pass = h.op.request_look_pass(persona, &look_input(None, 1)).await.unwrap();
    h.finish_look(persona, pass.generation.id, 1).await;
    domain::look::notify_finished(&h.hub).await.unwrap();
    let key = format!("look:pass:{}", pass.generation.id);
    let items = h.op.notifications(None, 0, true).await.unwrap().items;
    let matching: Vec<_> = items.iter().filter(|n| n.dedupe_key == key).collect();
    assert_eq!(matching.len(), 1);
    let id = matching[0].id;
    h.op.ack_notifications(&AckNotificationsIn { ids: vec![id], all: false }).await.unwrap();
    domain::look::notify_finished(&h.hub).await.unwrap();
    let items = h.op.notifications(None, 0, true).await.unwrap().items;
    let matching: Vec<_> = items.iter().filter(|n| n.dedupe_key == key).collect();
    assert_eq!(matching.len(), 1);
    assert!(matching[0].read_at.is_some());
}

#[tokio::test]
async fn an_upload_that_is_not_an_image_is_refused() {
    let Some(h) = harness().await else { return };
    assert_eq!(
        code(h.op.upload_look_image(h.persona().await.id, "image/png", true, b"not an image".to_vec()).await.unwrap_err()),
        "not_an_image"
    );
}

#[tokio::test]
async fn an_upload_without_the_real_person_attestation_is_refused() {
    let Some(h) = harness().await else { return };
    assert_eq!(
        code(h.op.upload_look_image(h.persona().await.id, "image/png", false, LOOK_PNG.to_vec()).await.unwrap_err()),
        "attestation_required"
    );
}

#[tokio::test]
async fn a_generation_has_exactly_one_owner() {
    let Some(h) = harness().await else { return };
    let content = h.brief(None).await;
    let persona = h.persona().await;
    let workflow = h.workflow("poster-txt2img").await;
    for (content_id, persona_id) in [(None, None), (Some(content.id), Some(persona.id))] {
        let error = domain::sqlx::query(
            "insert into generation_requests (id, content_item_id, persona_id, workflow_id, request_version, inputs, variants, prompt_ids, state, created_by)
             values ($1, $2, $3, $4, 1, '{}', 1, '[]', 'requested', 'test')",
        )
        .bind(Uuid::new_v4()).bind(content_id).bind(persona_id).bind(workflow.id)
        .execute(&h.hub.db).await.unwrap_err();
        assert_eq!(error.as_database_error().and_then(|e| e.constraint()), Some("generation_requests_one_owner"));
    }
}

#[tokio::test]
async fn keeping_a_look_image_needs_the_three_required_attestations() {
    let Some(h) = harness().await else { return };
    let persona = h.persona().await;
    let id = Uuid::new_v4();
    domain::sqlx::query(
        "insert into assets (id, persona_id, sha256, storage_key, mime, bytes, state, provenance, source_key)
         values ($1, $2, 'sha', 'key', 'image/png', 0, 'ready', '{}', $3)",
    )
    .bind(id)
    .bind(persona.id)
    .bind(id.to_string())
    .execute(&h.hub.db)
    .await
    .unwrap();
    assert_eq!(
        code(
            h.op.select_asset(
                id,
                &SelectAssetIn { selected: true, attest: vec!["adult_or_non_human".into(), "not_sexualised".into()], ..Default::default() }
            )
            .await
            .unwrap_err()
        ),
        "required_checks_missing"
    );
    let selected: bool =
        domain::sqlx::query_scalar("select selected from assets where id = $1").bind(id).fetch_one(&h.hub.db).await.unwrap();
    assert!(!selected);
    let count: i64 =
        domain::sqlx::query_scalar("select count(*) from image_checks where asset_id=$1").bind(id).fetch_one(&h.hub.db).await.unwrap();
    assert_eq!(count, 0);
    let kept =
        h.op.select_asset(
            id,
            &SelectAssetIn {
                selected: true,
                attest: vec!["adult_or_non_human".into(), "not_sexualised".into(), "not_real_person".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(kept.selected);
    assert_eq!(kept.checks.len(), 3);
    assert!(kept.checks.iter().all(|c| c.checker == "operator:operator" && c.verdict == "pass"));
    assert_eq!(
        code(
            h.op.select_asset(id, &SelectAssetIn { selected: true, attest: vec!["bogus".into()], ..Default::default() }).await.unwrap_err()
        ),
        "unknown_check"
    );
}

#[tokio::test]
async fn an_uploaded_image_already_carries_the_real_person_attestation() {
    let Some(h) = harness().await else { return };
    let asset = h.look_upload(h.persona().await.id).await;
    assert!(asset.checks.iter().any(|c| c.check_key == "not_real_person" && c.verdict == "pass" && c.checker == "operator:operator"));
    let kept =
        h.op.select_asset(
            asset.id,
            &SelectAssetIn { selected: true, attest: vec!["adult_or_non_human".into(), "not_sexualised".into()], ..Default::default() },
        )
        .await
        .unwrap();
    assert!(kept.selected);
    assert_eq!(kept.checks.len(), 3);
}

#[tokio::test]
async fn advice_checks_never_block_keeping() {
    let Some(h) = harness().await else { return };
    let asset = h.look_upload(h.persona().await.id).await;
    let kept =
        h.op.select_asset(
            asset.id,
            &SelectAssetIn {
                selected: true,
                attest: vec!["adult_or_non_human".into(), "not_sexualised".into()],
                advice: [("stylized".into(), false)].into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(kept.selected);
    assert!(kept.checks.iter().any(|c| c.check_key == "stylized" && c.verdict == "fail"));
}

#[tokio::test]
async fn an_agent_cannot_keep_a_look_image() {
    let Some(h) = harness().await else { return };
    let asset = h.look_upload(h.persona().await.id).await;
    assert_eq!(
        code(h.agent.select_asset(asset.id, &SelectAssetIn { selected: true, ..Default::default() }).await.unwrap_err()),
        "forbidden"
    );
    let content = h.brief(None).await;
    let id = Uuid::new_v4();
    domain::sqlx::query("insert into assets (id, content_item_id, sha256, storage_key, mime, bytes, state, provenance, source_key) values ($1,$2,'sha','key','image/png',0,'ready','{}',$3)")
        .bind(id).bind(content.id).bind(id.to_string()).execute(&h.hub.db).await.unwrap();
    assert!(h.agent.select_asset(id, &SelectAssetIn { selected: true, ..Default::default() }).await.unwrap().selected);
}

#[tokio::test]
async fn pin_requires_a_kept_image_of_this_individual() {
    let Some(h) = harness().await else { return };
    let p = h.persona().await.id;
    let a = h.look_upload(p).await;
    let path = format!("/personas/{p}/look/reference");
    let result: Result<serde_json::Value, _> = h.op.post(&path, &json!({"asset_id": a.id})).await;
    assert_eq!(code(result.unwrap_err()), "pin_needs_a_kept_image");
    let other: Persona = h.op.post("/personas", &json!({"name":"Other"})).await.unwrap();
    h.op.select_asset(
        a.id,
        &SelectAssetIn { selected: true, attest: vec!["adult_or_non_human".into(), "not_sexualised".into()], ..Default::default() },
    )
    .await
    .unwrap();
    let result: Result<serde_json::Value, _> =
        h.op.post(&format!("/personas/{}/look/reference", other.id), &json!({"asset_id":a.id})).await;
    assert_eq!(code(result.unwrap_err()), "pin_needs_a_kept_image");
}

#[tokio::test]
async fn repinning_asks_first_then_keeps_history_and_names_the_projects() {
    let Some(h) = harness().await else { return };
    let p = h.persona().await.id;
    for name in ["Alpha", "Beta"] {
        let i: Project = h.op.post("/projects", &json!({"name":name,"kind":"group"})).await.unwrap();
        let _: Project = h.op.put(&format!("/projects/{}/members/{p}", i.id), &json!({})).await.unwrap();
    }
    let a = h.look_upload(p).await;
    let b = h.op.upload_look_image(p, "image/png", true, b"\x89PNG\r\n\x1a\nsecond".to_vec()).await.unwrap();
    for id in [a.id, b.id] {
        h.op.select_asset(
            id,
            &SelectAssetIn { selected: true, attest: vec!["adult_or_non_human".into(), "not_sexualised".into()], ..Default::default() },
        )
        .await
        .unwrap();
    }
    let path = format!("/personas/{p}/look/reference");
    let _: serde_json::Value = h.op.post(&path, &json!({"asset_id":a.id})).await.unwrap();
    let result: Result<serde_json::Value, _> = h.op.post(&path, &json!({"asset_id":b.id})).await;
    match result.unwrap_err() {
        ClientError::Api { error, .. } => {
            assert_eq!(error.code, "repin_needs_confirmation");
            assert!(error.message.contains("Alpha") && error.message.contains("Beta"));
        }
        e => panic!("{e}"),
    }
    let result: serde_json::Value = h.op.post(&path, &json!({"asset_id":b.id,"confirm_repin":true})).await.unwrap();
    assert_eq!(result["affected_projects"], json!(["Alpha", "Beta"]));
    assert_eq!(result["stale_stages"], json!(["3d", "rig"]));
    let look: serde_json::Value = h.op.get(&format!("/personas/{p}/look")).await.unwrap();
    assert_eq!(look["reference_history"].as_array().unwrap().len(), 2);
    assert_eq!(look["reference"]["asset_id"], json!(b.id));
    assert_eq!(look["reference_history"][1]["asset_id"], json!(a.id));
    let same = h.op.pin_look_reference(p, &PinIn { asset_id: b.id, confirm_repin: false }).await.unwrap();
    assert_eq!(same.reference.asset_id, b.id);
    assert_eq!(h.op.individual_look(p).await.unwrap().reference_history.len(), 2);
    assert_eq!(h.op.personas().await.unwrap().into_iter().find(|v| v.id == p).unwrap().reference_asset_id, Some(b.id));
    for i in h.op.projects().await.unwrap() {
        assert_eq!(i.members[0].reference_asset_id, Some(b.id));
    }
}

#[tokio::test]
async fn a_pinned_image_cannot_be_unkept() {
    let Some(h) = harness().await else { return };
    let p = h.persona().await.id;
    let a = h.look_upload(p).await;
    h.op.select_asset(
        a.id,
        &SelectAssetIn { selected: true, attest: vec!["adult_or_non_human".into(), "not_sexualised".into()], ..Default::default() },
    )
    .await
    .unwrap();
    let _: serde_json::Value = h.op.post(&format!("/personas/{p}/look/reference"), &json!({"asset_id":a.id})).await.unwrap();
    assert_eq!(
        code(h.op.select_asset(a.id, &SelectAssetIn { selected: false, ..Default::default() }).await.unwrap_err()),
        "asset_is_pinned"
    );
}

async fn canon_test_proposal(h: &H) -> CanonRevision {
    let p: Persona = h.op.post("/personas", &json!({"name": "Review individual"})).await.unwrap();
    h.op.propose_canon(
        p.id,
        &CanonProposalIn {
            base_revision: None,
            body: CanonBody { voice: "distinctive voice".into(), ..Default::default() },
            source: CanonSource::Operator,
            rationale: None,
        },
    )
    .await
    .unwrap()
}

async fn configure_ceo(h: &H) {
    domain::sqlx::query(
        "insert into settings (key, value) values ('paperclip_studio', $1) on conflict (key) do update set value = excluded.value",
    )
    .bind(json!({"project_id":"project_studio_content", "ceo_agent_id":"agent_ceo"}))
    .execute(&h.hub.db)
    .await
    .unwrap();
}

#[tokio::test]
async fn canon_r1_goes_to_the_ceo_for_comments_then_the_operator_accepts() {
    let Some(h) = harness().await else { return };
    configure_ceo(&h).await;
    let p = canon_test_proposal(&h).await;
    h.op.request_canon_comments(p.id).await.unwrap();
    assert!(h.agent.canon_reviews().await.unwrap().iter().any(|r| r.id == p.id));
    h.tick().await;
    let requests = h.fx.paperclip.as_ref().unwrap().issue_requests();
    let issue = requests.last().unwrap();
    assert_eq!(issue.assignee_agent_id.as_deref(), Some("agent_ceo"));
    assert!(issue.description.contains("distinctive voice"));
    h.agent.comment_canon(p.id, &CanonCommentIn { body: "Looks good".into() }).await.unwrap();
    assert!(h.op.notifications(None, 0, true).await.unwrap().items.iter().any(|n| n.dedupe_key == format!("canon:comment:{}", p.id)));
    h.op.decide_canon(p.id, &CanonDecisionIn::Accept).await.unwrap();
    assert_eq!(h.op.personas().await.unwrap().into_iter().find(|x| x.id == p.persona_id).unwrap().canon.unwrap().id, p.id);
}

#[tokio::test]
async fn requesting_comments_twice_files_one_issue() {
    let Some(h) = harness().await else { return };
    configure_ceo(&h).await;
    let p = canon_test_proposal(&h).await;
    let first = h.op.request_canon_comments(p.id).await.unwrap();
    assert_eq!(first, h.op.request_canon_comments(p.id).await.unwrap());
    h.tick().await;
    assert_eq!(h.fx.paperclip.as_ref().unwrap().issue_requests().len(), 1);
}

#[tokio::test]
async fn request_comments_without_a_configured_ceo_fails_closed() {
    let Some(h) = harness().await else { return };
    let p = canon_test_proposal(&h).await;
    assert_eq!(code(h.op.request_canon_comments(p.id).await.unwrap_err()), "ceo_not_configured");
    let count: i64 = domain::sqlx::query_scalar("select count(*) from outbox where idempotency_key = $1")
        .bind(format!("issue:canon:{}", p.id))
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn agents_comment_but_cannot_decide_canon() {
    let Some(h) = harness().await else { return };
    let p = canon_test_proposal(&h).await;
    assert_eq!(h.agent.comment_canon(p.id, &CanonCommentIn { body: "Advice".into() }).await.unwrap().comments.len(), 1);
    assert_eq!(code(h.agent.decide_canon(p.id, &CanonDecisionIn::Accept).await.unwrap_err()), "forbidden");
}

#[tokio::test]
async fn a_later_agent_comment_notifies_again_after_acknowledgement() {
    let Some(h) = harness().await else { return };
    let p = canon_test_proposal(&h).await;
    let key = format!("canon:comment:{}", p.id);
    let open = |items: Vec<contracts::Notification>| items.into_iter().find(|n| n.dedupe_key == key && n.read_at.is_none());
    h.agent.comment_canon(p.id, &CanonCommentIn { body: "First".into() }).await.unwrap();
    let first = open(h.op.notifications(None, 0, true).await.unwrap().items).unwrap();
    h.op.ack_notifications(&AckNotificationsIn { ids: vec![first.id], all: false }).await.unwrap();
    assert!(open(h.op.notifications(None, 0, true).await.unwrap().items).is_none());
    h.agent.comment_canon(p.id, &CanonCommentIn { body: "Second".into() }).await.unwrap();
    assert!(open(h.op.notifications(None, 0, true).await.unwrap().items).unwrap().body.contains("Second"));
}

#[tokio::test]
async fn comments_on_a_decided_revision_are_refused() {
    let Some(h) = harness().await else { return };
    let p = canon_test_proposal(&h).await;
    h.op.decide_canon(p.id, &CanonDecisionIn::Accept).await.unwrap();
    assert_eq!(code(h.agent.comment_canon(p.id, &CanonCommentIn { body: "Late".into() }).await.unwrap_err()), "canon_already_decided");
}

#[tokio::test]
async fn agents_read_only_accepted_canon_while_a_proposal_awaits_comments() {
    let Some(h) = harness().await else { return };
    configure_ceo(&h).await;
    let p = canon_test_proposal(&h).await;
    h.op.decide_canon(p.id, &CanonDecisionIn::Accept).await.unwrap();
    let next =
        h.op.propose_canon(
            p.persona_id,
            &CanonProposalIn {
                base_revision: Some(1),
                body: CanonBody { voice: "new".into(), ..Default::default() },
                source: CanonSource::Operator,
                rationale: None,
            },
        )
        .await
        .unwrap();
    h.op.request_canon_comments(next.id).await.unwrap();
    assert_eq!(h.agent.personas().await.unwrap().into_iter().find(|x| x.id == p.persona_id).unwrap().canon.unwrap().id, p.id);
}

#[tokio::test]
async fn draft_canon_from_bio_persists_nothing() {
    let Some(h) = harness().await else { return };
    let p: Persona = h.op.post("/personas", &json!({"name":"Draft"})).await.unwrap();
    let draft = h.op.draft_canon(p.id, &CanonDraftIn { bio: "rule: always be kind".into() }).await.unwrap();
    assert!(draft.rules.iter().any(|r| r.contains("kind")));
    assert!(h.op.canon(p.id).await.unwrap().is_empty());
}

#[tokio::test]
async fn the_profile_keeps_the_pasted_bio_verbatim() {
    let Some(h) = harness().await else { return };
    let p = h.persona().await;
    let bio = "  Café  \n\n最後  \n";
    let profile = IndividualProfile { bio: bio.into(), ..Default::default() };
    assert_eq!(h.op.set_profile(p.id, &profile).await.unwrap().profile.bio, bio);
    assert_eq!(h.op.personas().await.unwrap().into_iter().find(|x| x.id == p.id).unwrap().profile.bio, bio);
}

#[tokio::test]
async fn a_solo_project_refuses_a_second_member() {
    let Some(h) = harness().await else { return };
    let project: serde_json::Value = h.op.post("/projects", &json!({"name":"Solo", "kind":"solo"})).await.unwrap();
    let id = project["id"].as_str().unwrap();
    let first = h.persona().await;
    let second: serde_json::Value = h.op.post("/personas", &json!({"name":"Second"})).await.unwrap();
    let _: serde_json::Value = h.op.put(&format!("/projects/{id}/members/{}", first.id), &json!({})).await.unwrap();
    let result: Result<serde_json::Value, _> =
        h.op.put(&format!("/projects/{id}/members/{}", second["id"].as_str().unwrap()), &json!({})).await;
    assert_eq!(code(result.unwrap_err()), "solo_has_one_member");
    let group = h.op.create_project(&project_input("Group", ProjectKind::Group)).await.unwrap();
    h.op.put_project_member(group.id, first.id, &ProjectMemberIn { role: "".into() }).await.unwrap();
    h.op.put_project_member(group.id, Uuid::parse_str(second["id"].as_str().unwrap()).unwrap(), &ProjectMemberIn { role: "".into() })
        .await
        .unwrap();
    assert_eq!(code(h.op.update_project(group.id, &project_input("Group", ProjectKind::Solo)).await.unwrap_err()), "solo_has_one_member");
    let race = h.op.create_project(&project_input("Race", ProjectKind::Solo)).await.unwrap();
    let second_id = Uuid::parse_str(second["id"].as_str().unwrap()).unwrap();
    let member = ProjectMemberIn { role: "".into() };
    let (a, b) = tokio::join!(h.op.put_project_member(race.id, first.id, &member), h.op.put_project_member(race.id, second_id, &member));
    assert_ne!(a.is_ok(), b.is_ok());
    assert_eq!(h.op.project(race.id).await.unwrap().members.len(), 1);
}

fn project_input(name: &str, kind: ProjectKind) -> ProjectIn {
    ProjectIn { name: name.into(), kind, premise: "".into(), dynamics: "".into(), models: None }
}

#[tokio::test]
async fn a_new_project_defaults_to_sol_xhigh_as_its_checker() {
    let Some(h) = harness().await else { return };
    let p = h.op.create_project(&project_input("Default", ProjectKind::Solo)).await.unwrap();
    assert_eq!(p.models, ProjectModels::default());
}

#[tokio::test]
async fn a_project_model_outside_the_catalog_is_refused() {
    let Some(h) = harness().await else { return };
    let mut input = project_input("Invalid", ProjectKind::Solo);
    let mut models = ProjectModels::default();
    models.checker.id = "unknown".into();
    input.models = Some(models.clone());
    assert_eq!(code(h.op.create_project(&input).await.unwrap_err()), "unknown_model");
    models.checker.id = ProjectModels::default().checker.id;
    models.checker.effort = Some("max".into());
    input.models = Some(models);
    assert_eq!(code(h.op.create_project(&input).await.unwrap_err()), "unknown_effort");
    assert!(!h.op.projects().await.unwrap().iter().any(|p| p.name == "Invalid"));
}

#[tokio::test]
async fn saving_premise_keeps_the_project_models() {
    let Some(h) = harness().await else { return };
    let mut input = project_input("Preserve", ProjectKind::Solo);
    let p = h.op.create_project(&input).await.unwrap();
    let mut models = p.models;
    models.checker.effort = Some("high".into());
    input.models = Some(models.clone());
    h.op.update_project(p.id, &input).await.unwrap();
    input.models = None;
    input.premise = "new premise".into();
    assert_eq!(h.op.update_project(p.id, &input).await.unwrap().models, models);
}

#[tokio::test]
async fn projects_stored_before_models_decode_with_defaults() {
    let Some(h) = harness().await else { return };
    let p = h.op.create_project(&project_input("Legacy", ProjectKind::Solo)).await.unwrap();
    for (raw, effort) in [(json!({}), Some("xhigh")), (json!({"checker":{"id":"openai/gpt-6.1-sol"}}), None)] {
        domain::sqlx::query("update projects set models=$2 where id=$1").bind(p.id).bind(raw).execute(&h.hub.db).await.unwrap();
        let models = h.op.project(p.id).await.unwrap().models;
        assert_eq!(models.checker.effort.as_deref(), effort);
        assert_eq!(models.image, "moss-look");
    }
}

#[tokio::test]
async fn only_the_operator_changes_project_models() {
    let Some(h) = harness().await else { return };
    let mut input = project_input("Access", ProjectKind::Solo);
    let p = h.op.create_project(&input).await.unwrap();
    input.models = Some(ProjectModels::default());
    assert_eq!(code(h.agent.update_project(p.id, &input).await.unwrap_err()), "forbidden");
    assert_eq!(h.agent.project(p.id).await.unwrap().models, p.models);
}

#[tokio::test]
async fn a_look_pass_uses_the_projects_image_workflow_set() {
    let Some(h) = harness().await else { return };
    let persona = h.persona().await.id;
    let p = h.op.create_project(&project_input("Set", ProjectKind::Solo)).await.unwrap();
    h.op.put_project_member(p.id, persona, &ProjectMemberIn { role: "".into() }).await.unwrap();
    domain::sqlx::query("update projects set models=jsonb_set(models, '{image}', '\"other-look\"') where id=$1")
        .bind(p.id)
        .execute(&h.hub.db)
        .await
        .unwrap();
    let id = Uuid::new_v4();
    domain::sqlx::query("insert into workflows (id,name,version,engine_instance_id,api_graph,graph_sha256,bindings,windmill_path) select $1,'other-look-txt2img',version,engine_instance_id,api_graph,graph_sha256,bindings,windmill_path from workflows where name='moss-look-txt2img' order by version desc limit 1").bind(id).execute(&h.hub.db).await.unwrap();
    assert_eq!(h.op.request_look_pass(persona, &look_input(None, 1)).await.unwrap().generation.workflow_id, id);
}

#[tokio::test]
async fn projects_that_disagree_on_the_image_model_refuse_a_pass() {
    let Some(h) = harness().await else { return };
    let persona = h.persona().await.id;
    for name in ["First", "Second"] {
        let p = h.op.create_project(&project_input(name, ProjectKind::Solo)).await.unwrap();
        h.op.put_project_member(p.id, persona, &ProjectMemberIn { role: "".into() }).await.unwrap();
        if name == "Second" {
            domain::sqlx::query("update projects set models=jsonb_set(models, '{image}', '\"other-look\"') where id=$1")
                .bind(p.id)
                .execute(&h.hub.db)
                .await
                .unwrap();
        }
    }
    assert_eq!(code(h.op.request_look_pass(persona, &look_input(None, 1)).await.unwrap_err()), "projects_disagree_on_image_model");
}

#[tokio::test]
async fn a_individual_performs_in_a_solo_and_a_group_project() {
    let Some(h) = harness().await else { return };
    let persona = h.persona().await;
    let solo = h.op.create_project(&project_input("Solo", ProjectKind::Solo)).await.unwrap();
    let group = h.op.create_project(&project_input("Group", ProjectKind::Group)).await.unwrap();
    for id in [solo.id, group.id] {
        let result = h.op.put_project_member(id, persona.id, &ProjectMemberIn { role: "lead".into() }).await.unwrap();
        assert_eq!(result.members[0].persona_id, persona.id);
        assert_eq!(result.members[0].has_accepted_canon, persona.canon.is_some());
    }
    let other: Persona = h.op.post("/personas", &json!({"name": "No canon"})).await.unwrap();
    let result = h.op.put_project_member(group.id, other.id, &ProjectMemberIn { role: "".into() }).await.unwrap();
    assert!(!result.members.iter().find(|m| m.persona_id == other.id).unwrap().has_accepted_canon);
    assert_eq!(h.op.projects().await.unwrap().len(), 2);
}

#[tokio::test]
async fn an_project_member_must_share_its_company() {
    let Some(h) = harness().await else { return };
    let id = Uuid::new_v4();
    domain::sqlx::query("insert into personas (id, company_id, name) values ($1, 'other', 'Other')")
        .bind(id)
        .execute(&h.hub.db)
        .await
        .unwrap();
    let group = h.op.create_project(&project_input("Group", ProjectKind::Group)).await.unwrap();
    assert_eq!(code(h.op.put_project_member(group.id, id, &ProjectMemberIn { role: "".into() }).await.unwrap_err()), "other_company");
    assert!(h.op.project(group.id).await.unwrap().members.is_empty());
}

#[tokio::test]
async fn an_account_belongs_to_the_last_project_that_claimed_it() {
    let Some(h) = harness().await else { return };
    let a = h.op.create_project(&project_input("A", ProjectKind::Solo)).await.unwrap();
    let b = h.op.create_project(&project_input("B", ProjectKind::Solo)).await.unwrap();
    let accounts = ProjectAccountsIn { account_ids: vec!["fixture-mastodon".into()] };
    h.op.set_project_accounts(a.id, &accounts).await.unwrap();
    h.op.set_project_accounts(b.id, &accounts).await.unwrap();
    assert!(h.op.project(a.id).await.unwrap().account_ids.is_empty());
    assert_eq!(h.op.project(b.id).await.unwrap().account_ids, accounts.account_ids);
    assert_eq!(
        code(h.op.set_project_accounts(b.id, &ProjectAccountsIn { account_ids: vec!["missing".into()] }).await.unwrap_err()),
        "not_found"
    );
    assert_eq!(h.op.project(b.id).await.unwrap().account_ids, accounts.account_ids);
}

#[tokio::test]
async fn only_the_operator_changes_projects() {
    let Some(h) = harness().await else { return };
    let input = project_input("Group", ProjectKind::Group);
    let group = h.op.create_project(&input).await.unwrap();
    let persona = h.persona().await;
    let before: i64 = domain::sqlx::query_scalar("select count(*) from audit_log").fetch_one(&h.hub.db).await.unwrap();
    assert_eq!(code(h.agent.create_project(&input).await.unwrap_err()), "forbidden");
    assert_eq!(code(h.agent.update_project(group.id, &input).await.unwrap_err()), "forbidden");
    assert_eq!(
        code(h.agent.put_project_member(group.id, persona.id, &ProjectMemberIn { role: "".into() }).await.unwrap_err()),
        "forbidden"
    );
    assert_eq!(code(h.agent.remove_project_member(group.id, persona.id).await.unwrap_err()), "forbidden");
    assert_eq!(code(h.agent.set_project_accounts(group.id, &ProjectAccountsIn { account_ids: vec![] }).await.unwrap_err()), "forbidden");
    assert_eq!(h.agent.project(group.id).await.unwrap().id, group.id);
    assert_eq!(h.agent.projects().await.unwrap().len(), 1);
    let after: i64 = domain::sqlx::query_scalar("select count(*) from audit_log").fetch_one(&h.hub.db).await.unwrap();
    assert_eq!(before, after);
}

#[tokio::test]
async fn a_delegated_brief_carries_the_project_dynamics() {
    let Some(h) = harness().await else { return };
    domain::sqlx::query(
        "insert into settings (key, value) values ('paperclip_studio', $1) on conflict (key) do update set value = excluded.value",
    )
    .bind(json!({"project_id":"project_studio_content", "assignee_agent_id":"agent_studio_showrunner"}))
    .execute(&h.hub.db)
    .await
    .unwrap();
    let mut input = project_input("Group", ProjectKind::Group);
    input.dynamics = "They finish each other's sentences".into();
    let group = h.op.create_project(&input).await.unwrap();
    h.op.put_project_member(group.id, h.persona().await.id, &ProjectMemberIn { role: "lead".into() }).await.unwrap();
    h.brief(None).await;
    h.tick().await;
    assert!(h.fx.paperclip.as_ref().unwrap().issue_requests().last().unwrap().description.contains(&input.dynamics));
}

impl H {
    async fn tick(&self) {
        worker::tick(&self.hub).await.unwrap();
    }

    async fn persona(&self) -> Persona {
        self.op.personas().await.unwrap().remove(0)
    }

    async fn news(&self, id: &str, url: &str) -> IngestReceipt {
        let ev = NewsEventIn {
            source: "n8n:test".into(),
            external_id: id.into(),
            url: url.into(),
            title: format!("Story {id}"),
            summary: "Something happened".into(),
            published_at: None,
            evidence: vec![Evidence { url: url.into(), quote: "a quote".into() }],
            raw: json!({}),
        };
        self.ingest.post("/ingest/news", &ev).await.unwrap()
    }

    async fn brief(&self, news: Option<Uuid>) -> ContentItem {
        self.brief_with(news, Producer::Delegated).await
    }

    async fn brief_with(&self, news: Option<Uuid>, producer: Producer) -> ContentItem {
        self.brief_for(self.persona().await.id, news, producer).await
    }

    async fn brief_for(&self, persona_id: Uuid, news: Option<Uuid>, producer: Producer) -> ContentItem {
        self.op
            .create_brief(&CreateBriefIn {
                persona_id,
                news_item_id: news,
                title: "Kiln story".into(),
                brief: Brief {
                    angle: "craft".into(),
                    audience: "locals".into(),
                    copy_direction: "warm".into(),
                    visual_direction: "ember glow".into(),
                    producer,
                },
            })
            .await
            .unwrap()
    }

    async fn workflow(&self, name: &str) -> Workflow {
        self.op.workflows().await.unwrap().into_iter().find(|w| w.name == name).unwrap()
    }

    /// Generate, let the fixture procedure submit, run the engine, import.
    async fn produce(&self, content: Uuid, variants: i32) -> GenerationRequest {
        let wf = self.workflow("poster-txt2img").await;
        let g = self
            .op
            .generate(content, &GenerateIn { workflow_id: wf.id, inputs: json!({ "prompt": "a kiln at dusk" }), variants })
            .await
            .unwrap();
        self.tick().await; // outbox → fixture Windmill procedure
        self.wait_queued(g.id, variants as usize).await;
        let comfy = self.fx.comfy.as_ref().unwrap();
        for _ in 0..(variants as u64 * (comfy.steps + 1)) {
            comfy.tick();
        }
        self.tick().await; // reconcile history + import
        self.generation(content, g.id).await
    }

    async fn wait_queued(&self, generation: Uuid, n: usize) {
        // The fixture enqueues each prompt before posting its receipt. Wait for
        // the procedure to finish so reconciliation cannot skip a locked row.
        let root = domain::production::get_generation(&self.hub, generation)
            .await
            .unwrap()
            .attempts
            .into_iter()
            .find(|a| a.kind == AttemptKind::WindmillRoot)
            .expect("generation procedure submitted");
        let comfy = self.fx.comfy.as_ref().unwrap();
        for _ in 0..100 {
            if self.hub.windmill.job(&root.external_id).await.unwrap().status == domain::ports::JobStatus::Succeeded {
                assert!(comfy.queued().len() + usize::from(comfy.running().is_some()) >= n);
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("generation procedure {} did not finish submitting {n} prompts", root.external_id);
    }

    async fn generation(&self, content: Uuid, id: Uuid) -> GenerationRequest {
        self.op.content_detail(content).await.unwrap().generations.into_iter().find(|g| g.id == id).unwrap()
    }

    /// Select all ready assets with alt text.
    async fn select_all(&self, content: Uuid) {
        for a in self.op.content_detail(content).await.unwrap().assets {
            self.op
                .select_asset(
                    a.id,
                    &SelectAssetIn { selected: true, alt_text: Some("A kiln glowing at dusk".into()), ..Default::default() },
                )
                .await
                .unwrap();
        }
    }

    async fn freeze(&self, content: Uuid, accounts: &[&str], text: &str) -> ReleaseRevision {
        let now = Utc::now();
        self.op
            .freeze_release(
                content,
                &FreezeReleaseIn {
                    account_ids: accounts.iter().map(|s| s.to_string()).collect(),
                    text: text.into(),
                    platform_settings: json!({}),
                    reply_to: None,
                    timing: TimingScope { not_before: now - chrono::Duration::hours(1), not_after: now + chrono::Duration::hours(6) },
                },
            )
            .await
            .unwrap()
    }

    async fn approve(&self, release: &ReleaseRevision) -> ReleaseRevision {
        self.op.request_review(release.id).await.unwrap();
        self.tick().await; // create native approval
        let rel = self.release(release.content_item_id, release.id).await;
        let approval = rel.paperclip_approval_id.clone().expect("approval created");
        let _: serde_json::Value =
            self.op.post(&format!("/fixtures/paperclip/approvals/{approval}/decide"), &json!({ "approve": true })).await.unwrap();
        self.tick().await; // authoritative read
        self.release(release.content_item_id, release.id).await
    }

    async fn release(&self, content: Uuid, id: Uuid) -> ReleaseRevision {
        self.op.content_detail(content).await.unwrap().releases.into_iter().find(|r| r.id == id).unwrap()
    }

    async fn ready_release(&self, accounts: &[&str]) -> (ContentItem, ReleaseRevision) {
        let item = self.brief(None).await;
        self.produce(item.id, 1).await;
        self.select_all(item.id).await;
        let rel = self.freeze(item.id, accounts, "The kiln is lit.").await;
        let rel = self.approve(&rel).await;
        assert_eq!(rel.state, ReleaseState::Approved);
        assert_eq!(self.op.content_detail(item.id).await.unwrap().item.state, ContentState::Approved);
        (item, rel)
    }

    async fn armed(&self) -> Vec<domain::ports::PublicationTimer> {
        self.tick().await;
        self.fx.windmill.as_ref().unwrap().armed_timers()
    }

    async fn fire(&self, t: &domain::ports::PublicationTimer) -> Result<DispatchOut, ClientError> {
        self.fx.windmill.as_ref().unwrap().fire(t).await
    }
}

#[tokio::test]
async fn complete_fixture_journey() {
    let Some(h) = harness().await else { return };
    // News arrives twice (sender retry) and from a second feed.
    let a = h.news("n1", "https://www.example.com/kiln?utm_source=x").await;
    let b = h.news("n1", "https://www.example.com/kiln?utm_source=x").await;
    assert!(a.created && !b.created && a.id == b.id);
    let n = h.op.news().await.unwrap().remove(0);
    assert_eq!(n.coverage, 2);
    assert_eq!(n.evidence.len(), 1);

    // Brief → Paperclip issue (fixture) linked.
    let item = h.brief(Some(n.id)).await;
    h.tick().await;
    let detail = h.op.content_detail(item.id).await.unwrap();
    assert!(detail.item.paperclip_issue_id.is_some(), "issue linked");

    // Generation → Windmill procedure → ComfyUI → receipts → import.
    let g = h.produce(item.id, 2).await;
    assert_eq!(g.state, GenerationState::Succeeded, "{g:?}");
    let detail = h.op.content_detail(item.id).await.unwrap();
    assert_eq!(detail.assets.iter().filter(|a| a.state == AssetState::Ready).count(), 2);
    let root = g.attempts.iter().find(|a| a.kind == AttemptKind::WindmillRoot).expect("root execution tracked");
    assert_eq!(root.state, AttemptState::Succeeded, "procedure followed to its end state");
    assert!(
        g.attempts.iter().filter(|a| a.kind == AttemptKind::ComfyPrompt).all(|a| a.parent_id == Some(root.id)),
        "prompt receipts linked to the root job"
    );
    let asset = &detail.assets[0];
    assert!(asset.provenance["prompt_id"].is_string() && asset.provenance["workflow"]["graph_sha256"].is_string());
    let (_, bytes) = h.op.get_bytes(&format!("/assets/{}/content", asset.id)).await.unwrap();
    assert!(String::from_utf8_lossy(&bytes).contains("FIXTURE"));

    // Freeze without alt text is refused; then select, freeze, approve.
    h.op.select_asset(asset.id, &SelectAssetIn { selected: true, ..Default::default() }).await.unwrap();
    let err =
        h.op.freeze_release(
            item.id,
            &FreezeReleaseIn {
                account_ids: vec!["fixture-mastodon".into()],
                text: "x".into(),
                platform_settings: json!({}),
                reply_to: None,
                timing: TimingScope { not_before: Utc::now(), not_after: Utc::now() + chrono::Duration::hours(1) },
            },
        )
        .await
        .unwrap_err();
    assert_eq!(code(err), "missing_alt_text");
    h.select_all(item.id).await;
    let rel = h.freeze(item.id, &["fixture-mastodon"], "The kiln is lit.").await;
    assert!(rel.payload_hash.starts_with("hub-release-v1:"));
    // Agents cannot approve or schedule.
    assert_eq!(code(h.agent.request_review(rel.id).await.unwrap_err()), "forbidden");
    let rel = h.approve(&rel).await;
    assert_eq!(rel.state, ReleaseState::Approved);
    assert!(rel.approved_by.as_deref().unwrap().starts_with("paperclip:fixture-board:"), "human attribution from Paperclip");

    // Windmill timer → guarded dispatch → published; duplicate timer converges.
    h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    let timers = h.armed().await;
    assert_eq!(timers.len(), 1);
    let out = h.fire(&timers[0]).await.unwrap();
    assert!(out.submitted);
    assert_eq!(out.intent.state, IntentState::Published);
    let again = h.fire(&timers[0]).await.unwrap();
    assert!(!again.submitted);
    assert_eq!(h.fx.publisher.as_ref().unwrap().submissions().len(), 1);
    assert_eq!(h.op.content_detail(item.id).await.unwrap().item.state, ContentState::Published);

    // Engagement: inbound (delivered twice) → agent draft → review → reply.
    let ev = InteractionIn {
        account_id: "fixture-mastodon".into(),
        external_thread_id: "t1".into(),
        external_id: "m1".into(),
        direction: Direction::Inbound,
        author: "@fan".into(),
        body: "Open this weekend?".into(),
        occurred_at: Utc::now(),
        permalink: Some("https://fixture.social/@fan/1".into()),
        raw: json!({}),
    };
    let r1: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    let r2: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    assert!(r1.created && !r2.created);
    let d = h.op.relationship(r1.id).await.unwrap();
    assert_eq!(d.interactions.len(), 1);
    let draft = h
        .agent
        .draft_reply(
            r1.id,
            &DraftReplyIn {
                in_reply_to: Some(d.interactions[0].id),
                body: "Yes, Saturday 10–4!".into(),
                owner_epoch: d.relationship.owner_epoch,
            },
        )
        .await
        .unwrap();
    assert_eq!(code(h.agent.decide_draft(draft.id, &DraftDecisionIn::Approve).await.unwrap_err()), "forbidden");
    h.op.decide_draft(draft.id, &DraftDecisionIn::Approve).await.unwrap();
    h.tick().await;
    let d = h.op.relationship(r1.id).await.unwrap();
    assert_eq!(d.drafts[0].state, DraftState::Sent);
    assert!(d.interactions.iter().any(|i| i.direction == Direction::Outbound));
    // Handoff to the native platform.
    let ho = h.op.handoff(r1.id).await.unwrap();
    assert_eq!(ho.url, "https://fixture.social/@fan/1");

    // History carries correlation ids.
    let hist = h.op.content_detail(item.id).await.unwrap().history;
    assert!(hist.iter().any(|e| e.action == "release.approved"));
    assert!(hist.iter().filter(|e| e.actor.starts_with("operator")).all(|e| e.correlation_id.is_some()));
    h.server.abort();
}

#[tokio::test]
async fn changed_content_cannot_reuse_old_approval() {
    let Some(h) = harness().await else { return };
    let (item, r1) = h.ready_release(&["fixture-mastodon"]).await;
    let r2 = h.freeze(item.id, &["fixture-mastodon"], "The kiln is lit! (edited)").await;
    assert_ne!(r1.payload_hash, r2.payload_hash);
    assert_eq!(h.release(item.id, r1.id).await.state, ReleaseState::Superseded);
    let err =
        h.op.post::<_, ReleaseRevision>(
            &format!("/releases/{}/link-approval", r2.id),
            &LinkApprovalIn { approval_id: r1.paperclip_approval_id.clone().unwrap() },
        )
        .await
        .unwrap_err();
    assert_eq!(code(err), "approval_payload_mismatch");
    assert_eq!(code(h.op.schedule(r1.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap_err()), "release_not_approved");
    assert_eq!(code(h.op.schedule(r2.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap_err()), "release_not_approved");
}

#[tokio::test]
async fn stale_and_duplicate_timers_and_timing_scope() {
    let Some(h) = harness().await else { return };
    let (_, rel) = h.ready_release(&["fixture-mastodon"]).await;
    h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() + chrono::Duration::minutes(30) }).await.unwrap();
    // Reschedule within the approved scope: new schedule revision, no review.
    let now = Utc::now();
    let intents = h.op.schedule(rel.id, &ScheduleIn { due_at: now }).await.unwrap();
    assert_eq!(intents[0].schedule_revision, 2);
    let timers = h.armed().await;
    assert_eq!(timers.len(), 2);
    assert_eq!(code(h.fire(&timers[0]).await.unwrap_err()), "stale_schedule_revision");
    // Outside the window that was approved: needs a new revision.
    assert_eq!(
        code(h.op.schedule(rel.id, &ScheduleIn { due_at: now + chrono::Duration::days(3) }).await.unwrap_err()),
        "outside_timing_scope"
    );
    // Two current timers race; exactly one submits.
    let (a, b) = tokio::join!(h.fire(&timers[1]), h.fire(&timers[1]));
    let submitted = [a.unwrap().submitted, b.unwrap().submitted];
    assert_eq!(submitted.iter().filter(|s| **s).count(), 1, "{submitted:?}");
    assert_eq!(h.fx.publisher.as_ref().unwrap().submissions().len(), 1);
}

#[tokio::test]
async fn early_timer_pause_and_unverifiable_approval_fail_closed() {
    let Some(h) = harness().await else { return };
    let (_, rel) = h.ready_release(&["fixture-mastodon"]).await;
    h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() + chrono::Duration::hours(2) }).await.unwrap();
    let t = h.armed().await.remove(0);
    assert_eq!(code(h.fire(&t).await.unwrap_err()), "outside_dispatch_window");
    let t2 = h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    let t2 = h.armed().await.into_iter().find(|t| t.schedule_revision == t2[0].schedule_revision).unwrap();
    h.op.set_pause(&PauseIn { paused: true, reason: Some("test".into()) }).await.unwrap();
    assert_eq!(code(h.fire(&t2).await.unwrap_err()), "production_paused");
    h.op.set_pause(&PauseIn { paused: false, reason: None }).await.unwrap();
    h.fx.paperclip.as_ref().unwrap().unreachable.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(code(h.fire(&t2).await.unwrap_err()), "approval_unverifiable");
    assert!(h.fx.publisher.as_ref().unwrap().submissions().is_empty());
    h.fx.paperclip.as_ref().unwrap().unreachable.store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(h.fire(&t2).await.unwrap().submitted, "intent stayed scheduled after refusals");
    // Only the procedure role may dispatch.
    let err =
        h.op.post::<_, DispatchOut>(
            &format!("/intents/{}/dispatch", t2.intent_id),
            &DispatchIn { schedule_revision: t2.schedule_revision, trigger_id: "x".into() },
        )
        .await
        .unwrap_err();
    assert_eq!(code(err), "forbidden");
}

#[tokio::test]
async fn partial_multi_account_failure() {
    let Some(h) = harness().await else { return };
    h.fx.publisher.as_ref().unwrap().set_mode("fixture-bluesky", PublishMode::Reject);
    let (item, rel) = h.ready_release(&["fixture-mastodon", "fixture-bluesky"]).await;
    let intents = h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    assert_eq!(intents.len(), 2, "one intent per destination account");
    for t in h.armed().await {
        h.fire(&t).await.unwrap();
    }
    let detail = h.op.content_detail(item.id).await.unwrap();
    let state = |acct: &str| detail.intents.iter().find(|i| i.account_id == acct).unwrap().state;
    assert_eq!(state("fixture-mastodon"), IntentState::Published);
    assert_eq!(state("fixture-bluesky"), IntentState::Failed);
    assert_ne!(detail.item.state, ContentState::Published);
    assert!(h.op.today().await.unwrap().failed_operations.iter().any(|t| t.status == "failed"));
}

#[tokio::test]
async fn lost_publish_response_is_reconciled_not_resubmitted() {
    let Some(h) = harness().await else { return };
    h.fx.publisher.as_ref().unwrap().set_mode("fixture-mastodon", PublishMode::TimeoutAfterSend);
    let (_, rel) = h.ready_release(&["fixture-mastodon"]).await;
    h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    let t = h.armed().await.remove(0);
    let out = h.fire(&t).await.unwrap();
    assert_eq!(out.intent.state, IntentState::OutcomeUnknown);
    // Windmill retry of the same timer must not resubmit.
    assert!(!h.fire(&t).await.unwrap().submitted);
    assert_eq!(code(h.op.cancel_intent(out.intent.id).await.unwrap_err()), "submission_started");
    h.tick().await;
    let intent = h.op.intents().await.unwrap().into_iter().find(|i| i.id == out.intent.id).unwrap();
    assert_eq!(intent.state, IntentState::Published);
    assert_eq!(h.fx.publisher.as_ref().unwrap().submissions().len(), 1);
}

#[tokio::test]
async fn accepted_is_tracked_until_confirmed_and_unclaimed_cancel_prevents_dispatch() {
    let Some(h) = harness().await else { return };
    h.fx.publisher.as_ref().unwrap().set_mode("fixture-mastodon", PublishMode::AcceptThenPublish);
    let (_, rel) = h.ready_release(&["fixture-mastodon", "fixture-bluesky"]).await;
    h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    let timers = h.armed().await;
    let intents = h.op.intents().await.unwrap();
    let blue = intents.iter().find(|i| i.account_id == "fixture-bluesky").unwrap();
    h.op.cancel_intent(blue.id).await.unwrap();
    for t in &timers {
        let r = h.fire(t).await;
        if t.intent_id == blue.id.to_string() {
            assert_eq!(code(r.unwrap_err()), "intent_cancelled");
        } else {
            assert_eq!(r.unwrap().intent.state, IntentState::Accepted);
        }
    }
    h.tick().await;
    let masto = h.op.intents().await.unwrap().into_iter().find(|i| i.account_id == "fixture-mastodon").unwrap();
    assert_eq!(masto.state, IntentState::Published);
    assert_eq!(h.fx.publisher.as_ref().unwrap().submissions().len(), 1);
}

#[tokio::test]
async fn intent_date_bounds_include_near_term_intents_beyond_the_default_limit() {
    let Some(h) = harness().await else { return };
    let account = "fixture-bluesky";
    let (_, release) = h.ready_release(&[account]).await;
    let near = chrono::DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap();
    let intent = h.op.schedule(release.id, &ScheduleIn { due_at: near }).await.unwrap().remove(0);
    domain::sqlx::query(
        "with future as (
            insert into release_revisions (id, content_item_id, revision, actions, payload_hash, state, created_by)
            select gen_random_uuid(), r.content_item_id, n, r.actions, r.payload_hash, 'approved', r.created_by
            from release_revisions r cross join generate_series(2, 502) n where r.id = $1
            returning id, revision
         )
         insert into publication_intents (id, release_revision_id, account_id, due_at, state)
         select gen_random_uuid(), id, $2, $3::timestamptz + interval '1 minute' * (revision - 1), 'scheduled' from future",
    )
    .bind(release.id)
    .bind(account)
    .bind(near)
    .execute(&h.hub.db)
    .await
    .unwrap();

    for client in [&h.agent, &h.procedure] {
        assert!(matches!(client.intents().await.unwrap_err(), ClientError::Api { status: 403, .. }));
    }
    let default = h.op.intents().await.unwrap();
    assert_eq!(default.len(), 500);
    assert!(!default.iter().any(|i| i.id == intent.id));
    assert!(default.windows(2).all(|pair| pair[0].due_at > pair[1].due_at));

    let next = near + chrono::Duration::minutes(1);
    let bounded = PublicationIntentsQuery { start_date: Some(near), end_date: Some(next) };
    let rows = h.op.intents_with_query(&bounded).await.unwrap();
    assert_eq!(rows.iter().map(|i| i.due_at).collect::<Vec<_>>(), [near, next]);
    assert_eq!(rows[0].id, intent.id);

    let since = PublicationIntentsQuery { end_date: None, ..bounded };
    let rows = h.op.intents_with_query(&since).await.unwrap();
    assert_eq!(rows.len(), 502, "date queries are not capped at 500");
    assert_eq!(rows[0].id, intent.id);
    let until = PublicationIntentsQuery { start_date: None, end_date: Some(near) };
    let rows = h.op.intents_with_query(&until).await.unwrap();
    assert_eq!(rows.iter().map(|i| i.id).collect::<Vec<_>>(), [intent.id]);

    let reversed = PublicationIntentsQuery { start_date: Some(next), end_date: Some(near) };
    assert!(matches!(h.op.intents_with_query(&reversed).await.unwrap_err(), ClientError::Api { status: 400, .. }));
}

#[tokio::test]
async fn account_owner_scopes_personas_briefs_and_approvals() {
    let Some(h) = harness().await else { return };
    let default_persona = h.persona().await;
    let mut seed: bootstrap::Seed = serde_json::from_value(json!({
        "personas": [{"company_id":"sorrel","name":default_persona.name,"voice":"Technical"}],
        "accounts": [{"company_id":"sorrel","id":"reviewed","platform":"mastodon","handle":"sorrel","transport":"fixture",
            "persona":default_persona.name,"capabilities":{"publish":true,"comments":false,"mentions":false,
            "replies":false,"dms":false,"analytics":false}}]
    }))
    .unwrap();
    for _ in 0..2 {
        bootstrap::apply_seed(&h.hub, &seed, "fixture-company").await.unwrap();
    }
    let account = h.op.accounts().await.unwrap().into_iter().find(|a| a.id == "reviewed").unwrap();
    assert_eq!(account.company_id, "sorrel");
    let persona = account.persona_id.unwrap();
    assert_ne!(persona, default_persona.id);
    let item = h.brief_for(persona, None, Producer::Delegated).await;
    let release = h.freeze(item.id, &["reviewed"], "Reviewed").await;
    assert_eq!(release.actions[0].company_id, "sorrel");
    let mixed = FreezeReleaseIn {
        account_ids: vec!["reviewed".into(), "fixture-mastodon".into()],
        timing: release.actions[0].timing.clone(),
        platform_settings: json!({}),
        text: "Mixed".into(),
        reply_to: None,
    };
    assert_eq!(code(h.op.freeze_release(item.id, &mixed).await.unwrap_err()), "account_owner_mismatch");
    h.op.request_review(release.id).await.unwrap();
    for key in [format!("issue:content:{}", item.id), format!("approval:{}", release.id)] {
        let payload: serde_json::Value =
            domain::sqlx::query_scalar("select payload from outbox where idempotency_key=$1").bind(key).fetch_one(&h.hub.db).await.unwrap();
        assert_eq!(payload["company_id"], "sorrel");
    }
    seed.accounts[0].company_id = None;
    seed.accounts[0].handle = "changed".into();
    assert!(bootstrap::apply_seed(&h.hub, &seed, "fixture-company").await.unwrap_err().to_string().contains("another company"));
    assert_eq!(h.op.accounts().await.unwrap().into_iter().find(|a| a.id == "reviewed").unwrap(), account);
    seed.accounts[0].company_id = Some("unrelated".into());
    assert!(bootstrap::apply_seed(&h.hub, &seed, "fixture-company").await.unwrap_err().to_string().contains("exactly one persona"));
}

#[tokio::test]
async fn a_cross_company_agent_cannot_read_publication_details_or_social_accounts() {
    let Some(h) = harness().await else { return };
    // Agent principals are not company-scoped; the role must not expose another company's data.
    let token = "phemus-agent-token";
    domain::system::issue_token(&h.hub.db, "phemus-agent", Role::Agent, Some(token.into())).await.unwrap();
    let agent = HubClient::new(&h.url, token);
    let account_id = "fixture-mastodon";
    let (item, release) = h.ready_release(&[account_id]).await;
    h.op.schedule(release.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    let published = h.fire(&h.armed().await[0]).await.unwrap().intent;
    assert_eq!(published.state, IntentState::Published);
    assert_eq!(published.account_id, account_id);
    assert!(published.provider_post_id.is_some() && published.provider_url.is_some() && !published.attempts.is_empty());

    let detail = h.op.content_detail(item.id).await.unwrap();
    assert_eq!(detail.releases, [release]);
    assert_eq!(detail.intents.as_slice(), std::slice::from_ref(&published));
    assert!(detail.history.iter().any(|entry| entry.action == "release.scheduled"));

    let detail = agent.content_detail(item.id).await.unwrap();
    assert_eq!(detail.item.id, item.id);
    assert!(!detail.assets.is_empty());
    assert!(detail.releases.is_empty() && detail.intents.is_empty());
    assert!(!detail.history.is_empty() && detail.history.iter().all(|entry| !entry.action.starts_with("release.")));
    let history: Vec<HistoryEntry> = agent.get(&format!("/history/content/{}", item.id)).await.unwrap();
    assert_eq!(history, detail.history);
    let intent_history = format!("/history/intent/{}", published.id);
    assert!(!h.op.get::<Vec<HistoryEntry>>(&intent_history).await.unwrap().is_empty());
    assert!(matches!(agent.get::<Vec<HistoryEntry>>(&intent_history).await, Err(ClientError::Api { status: 403, .. })));

    let account = h.op.accounts().await.unwrap().into_iter().find(|account| account.id == account_id).unwrap();
    assert_eq!(account.company_id, "fixture-company");
    assert_eq!(account.handle, "@juniper@fixture.social");
    assert!(matches!(agent.accounts().await, Err(ClientError::Api { status: 403, .. })));
}

#[tokio::test]
async fn postiz_sync_filters_links_and_avoids_collisions() {
    use chrono::Duration;
    use domain::ports::RemotePostizPost;

    let Some(h) = harness().await else { return };
    let account = "fixture-bluesky";
    let fixture = h.fx.publisher.as_ref().unwrap();
    let integrations = h.op.postiz_integrations().await.unwrap();
    assert!(integrations.iter().any(|i| i.id == account), "the initial read fills the cache");
    let (_, release) = h.ready_release(&[account]).await;
    let at = chrono::DateTime::from_timestamp_millis(Utc::now().timestamp_millis()).unwrap();
    let due = h.op.schedule(release.id, &ScheduleIn { due_at: at }).await.unwrap().remove(0);
    fixture.set_postiz_slot(account, at);
    let queued = RemotePostizPost {
        post_id: "queued".into(),
        integration_id: account.into(),
        state: "QUEUE".into(),
        publish_date: at + Duration::minutes(45),
        release_url: None,
        content_preview: "planned".into(),
        raw: json!({"fixture":true}),
    };
    let unrelated = RemotePostizPost { post_id: "unrelated".into(), integration_id: "channel + %".into(), ..queued.clone() };
    let failed =
        RemotePostizPost { post_id: "failed".into(), publish_date: at + Duration::hours(1), state: "ERROR".into(), ..queued.clone() };
    let recurring = RemotePostizPost { publish_date: at + Duration::minutes(70), ..queued.clone() };
    fixture.set_postiz_posts(vec![queued.clone(), recurring.clone(), unrelated.clone(), failed]);
    let sync_url = format!("{}/v1/publisher/postiz/sync", h.url);
    let response = reqwest::Client::new().post(&sync_url).bearer_auth("op").send().await.unwrap();
    let synced: PostizSyncOut = response.error_for_status().unwrap().json().await.unwrap();
    assert_eq!((synced.integrations_synced, synced.posts_synced), (2, 4));
    let audit_count =
        || domain::sqlx::query_scalar::<_, i64>("select count(*) from audit_log where action='postiz.synced'").fetch_one(&h.hub.db);
    assert_eq!(audit_count().await.unwrap(), 1);
    let refreshed = domain::postiz::sync_if_configured(&h.hub).await.unwrap().unwrap();
    assert!(refreshed.synced_at > synced.synced_at);
    assert_eq!(audit_count().await.unwrap(), 1, "unchanged periodic sync is not audited");
    let posts = h.op.postiz_posts(&PostizPostsQuery::default()).await.unwrap();
    assert!(posts.iter().all(|p| p.synced_at > synced.synced_at));
    reqwest::Client::new().post(&sync_url).bearer_auth("op").send().await.unwrap().error_for_status().unwrap();
    assert_eq!(audit_count().await.unwrap(), 2, "unchanged manual sync stays audited");
    let slot = h.op.postiz_find_slot(account).await.unwrap();
    assert_eq!(slot.postiz_suggested_at, at);
    assert_eq!(slot.suggested_at, at + Duration::minutes(100));
    assert!(slot.adjusted_for_collision);
    assert_eq!(slot.collisions.len(), 3);
    assert_eq!((slot.collisions[0].source.as_str(), slot.collisions[0].id.as_str()), ("hub_intent", due.id.to_string().as_str()));
    for (collision, occurrence) in slot.collisions[1..].iter().zip([queued, recurring.clone()]) {
        assert_eq!((collision.source.as_str(), collision.id.as_str()), ("postiz_post", "queued"));
        assert_eq!(collision.scheduled_at, occurrence.publish_date);
    }
    fixture.set_postiz_slot("channel + %", at);
    assert_eq!(h.op.postiz_find_slot("channel + %").await.unwrap().suggested_at, at, "client encodes the path segment");

    let timer = h.armed().await.remove(0);
    let dispatched = h.fire(&timer).await.unwrap().intent;
    fixture.set_postiz_posts(vec![recurring.clone(), unrelated]);
    let narrow_window = PostizSyncIn { start_date: Some(at - Duration::hours(1)), end_date: Some(at + Duration::minutes(15)) };
    assert_eq!(h.op.postiz_sync(&narrow_window).await.unwrap().posts_synced, 1);
    assert_eq!(h.op.postiz_posts(&PostizPostsQuery::default()).await.unwrap().len(), 5, "sync keeps rows outside its window");
    let _: PostizSyncOut = h.op.post("/publisher/postiz/sync", &json!({})).await.unwrap();
    let all = h.op.postiz_posts(&PostizPostsQuery::default()).await.unwrap();
    assert_eq!(all.len(), 3, "the failed post and only the removed occurrence are deleted");
    assert_eq!(all.iter().filter(|p| p.post_id == "queued").map(|p| p.publish_date).collect::<Vec<_>>(), [recurring.publish_date]);
    let query =
        PostizPostsQuery { start_date: narrow_window.start_date, end_date: narrow_window.end_date, integration_id: Some(account.into()) };
    let posts = h.op.postiz_posts(&query).await.unwrap();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0].intent_id, Some(due.id));
    assert_eq!(Some(&posts[0].post_id), dispatched.provider_post_id.as_ref());
    assert_eq!(posts[0].state, "PUBLISHED");
    assert_eq!(posts[0].release_url, dispatched.provider_url);
    for client in [&h.agent, &h.procedure, &h.ingest] {
        for error in [
            client.postiz_integrations().await.unwrap_err(),
            client.get::<Vec<PostizIntegration>>("/publisher/postiz/integrations?refresh=true").await.unwrap_err(),
            client.postiz_posts(&query).await.unwrap_err(),
            client.postiz_find_slot(account).await.unwrap_err(),
            client.postiz_sync(&PostizSyncIn::default()).await.unwrap_err(),
        ] {
            assert!(matches!(error, ClientError::Api { status: 403, .. }));
        }
    }
    let query = PostizPostsQuery { integration_id: Some("channel + %".into()), ..Default::default() };
    assert_eq!(h.op.postiz_posts(&query).await.unwrap()[0].post_id, "unrelated");
    let slot = h.op.postiz_find_slot(account).await.unwrap();
    assert_eq!(slot.collisions.len(), 1, "only the fixture dispatch occupies this slot");
    assert_eq!(slot.collisions[0].id, posts[0].post_id);
    fixture.set_postiz_integrations(vec![]);
    let integrations: Vec<PostizIntegration> = h.op.get("/publisher/postiz/integrations?refresh=true").await.unwrap();
    assert!(integrations.is_empty(), "refresh removes stale channels");
    let audits: i64 =
        domain::sqlx::query_scalar("select count(*) from audit_log where action = 'postiz.synced'").fetch_one(&h.hub.db).await.unwrap();
    assert_eq!(audits, 4);

    let long = PostizSyncIn { start_date: Some(at), end_date: Some(at + Duration::days(181)) };
    let backwards = PostizPostsQuery { start_date: Some(at), end_date: Some(at - Duration::seconds(1)), integration_id: None };
    for error in [h.op.postiz_sync(&long).await.unwrap_err(), h.op.postiz_posts(&backwards).await.unwrap_err()] {
        assert!(matches!(error, ClientError::Api { status: 422, .. }));
    }
    h.op.postiz_sync(&PostizSyncIn::default()).await.unwrap();
    let state_rows: i64 = domain::sqlx::query_scalar("select count(*) from postiz_sync_state").fetch_one(&h.hub.db).await.unwrap();
    assert_eq!(state_rows, 1, "sync freshness stays a single generation row");
}

#[tokio::test]
async fn postiz_worker_reconciles_real_adapter_receipts_without_another_submit() {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::response::IntoResponse;

    let Some(h) = harness().await else { return };
    let accounts = ["fixture-mastodon", "fixture-bluesky", "fixture-postiz-queue"];
    h.add_account(accounts[2], "fixture").await;
    let (_, release) = h.ready_release(&accounts).await;
    h.op.schedule(release.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    let timers = h.armed().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let remote = Arc::new(Mutex::new(Vec::new()));
    let reads = remote.clone();
    let writes = remote.clone();
    let get_count = Arc::new(AtomicUsize::new(0));
    let gets = get_count.clone();
    let url = "https://example.test/confirmed";
    let server = tokio::spawn(async move {
        let posts = axum::routing::get(move || {
            gets.fetch_add(1, Ordering::SeqCst);
            let rows = reads.lock().unwrap().clone();
            async move { axum::Json(json!({"posts":rows})) }
        })
        .post(move |axum::Json(body): axum::Json<serde_json::Value>| {
            let writes = writes.clone();
            async move {
                assert_eq!(body["type"], "now");
                let id = body["posts"][0]["integration"]["id"].as_str().unwrap();
                let (state, release_url) = match id {
                    "fixture-mastodon" => ("PUBLISHED", Some(url)),
                    "fixture-bluesky" | "postiz-retry" => ("ERROR", None),
                    "fixture-postiz-queue" => ("QUEUE", None),
                    _ => panic!("expected the Postiz integration ID (Hub account ID), got {id}"),
                };
                let post_id = format!("postiz-{id}");
                let mut writes = writes.lock().unwrap();
                if id == "postiz-retry" && writes.iter().any(|row: &serde_json::Value| row["id"] == post_id) {
                    return axum::http::StatusCode::BAD_GATEWAY.into_response();
                }
                writes.push(json!({
                    "id":post_id, "integrationId":id, "state":state, "publishDate":Utc::now(), "releaseURL":release_url,
                }));
                axum::Json(json!([{"postId":post_id}])).into_response()
            }
        });
        let router = axum::Router::new()
            .route("/posts", posts)
            .route("/upload", axum::routing::post(|| async { axum::Json(json!({"id":"media","path":"/test-media.png"})) }));
        axum::serve(listener, router).await.unwrap();
    });
    let publisher =
        Arc::new(integrations::live::PostizClient::new(reqwest::Client::new(), integrations::live::PostizConfig::new(base, "test")));
    // Only the test's hub clone sends to the loopback mock; boot-time approval policy is unchanged.
    let mut channels = (*h.hub.channels).clone();
    channels.insert("fixture".into(), publisher);
    let hub = domain::Hub { channels: Arc::new(channels), ..h.hub.clone() };
    for timer in timers {
        let out = domain::release::dispatch(
            &hub,
            &timer_trigger(),
            timer.intent_id.parse().unwrap(),
            DispatchIn { schedule_revision: timer.schedule_revision, trigger_id: "postiz-test".into() },
        )
        .await
        .unwrap();
        assert_eq!(out.intent.state, IntentState::Accepted);
        assert_eq!(out.intent.provider_post_id, Some(format!("postiz-{}", out.intent.account_id)));
    }
    assert_eq!(remote.lock().unwrap().len(), 3);
    worker::reconcile(&hub).await.unwrap();
    assert_eq!(get_count.load(Ordering::SeqCst), 1, "all three accepted intents share one listing");
    let intents = h.op.intents().await.unwrap();
    for (account, state, expected_url) in [
        (accounts[0], IntentState::Published, Some(url)),
        (accounts[1], IntentState::OutcomeUnknown, None),
        (accounts[2], IntentState::Accepted, None),
    ] {
        let intent = intents.iter().find(|i| i.account_id == account).unwrap();
        assert_eq!((intent.state, intent.provider_url.as_deref()), (state, expected_url));
    }
    assert_eq!(remote.lock().unwrap().len(), 3);
    {
        let mut rows = remote.lock().unwrap();
        let row = rows.iter_mut().find(|row| row["integrationId"] == accounts[1]).unwrap();
        row["state"] = json!("PUBLISHED");
        row["releaseURL"] = json!(url);
    }
    worker::reconcile(&hub).await.unwrap();
    let intent = h.op.intents().await.unwrap().into_iter().find(|i| i.account_id == accounts[1]).unwrap();
    assert_eq!((intent.state, intent.provider_url.as_deref()), (IntentState::Published, Some(url)));

    h.add_account("postiz-retry", "fixture").await;
    let (_, retry) = h.ready_release(&["postiz-retry"]).await;
    for revision in [1, 2] {
        let intent = h.op.schedule(retry.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap().remove(0);
        assert_eq!(intent.schedule_revision, revision);
        domain::release::dispatch(
            &hub,
            &timer_trigger(),
            intent.id,
            DispatchIn { schedule_revision: revision, trigger_id: format!("retry-{revision}") },
        )
        .await
        .unwrap();
        worker::reconcile(&hub).await.unwrap();
        let intent = h.op.intents().await.unwrap().into_iter().find(|i| i.id == intent.id).unwrap();
        assert_eq!(intent.state, IntentState::OutcomeUnknown);
        assert_eq!(intent.provider_post_id.is_some(), revision == 1, "an ambiguous retry must not inherit the failed receipt");
        if revision == 1 {
            let err = h.op.schedule(retry.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap_err();
            assert!(matches!(err, ClientError::Api { status: 409, error } if error.code == "intent_not_reschedulable"));
            let resolved: PublicationIntent =
                h.op.post(
                    &format!("/intents/{}/resolve", intent.id),
                    &ResolveIntentIn { published: false, provider_post_id: None, provider_url: None },
                )
                .await
                .unwrap();
            assert_eq!(resolved.state, IntentState::Failed);
        }
    }
    server.abort();
}

#[tokio::test]
async fn live_postiz_sync_runs_without_a_live_publisher() {
    let Some(db) = fresh_db().await else { return };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let routes = axum::Router::new()
        .route(
            "/integrations",
            axum::routing::get(|| async { axum::Json(json!([{"id":"live-account","name":"Live account","identifier":"mastodon"}])) }),
        )
        .route("/posts", axum::routing::get(|| async { axum::Json(json!([])) }));
    let postiz = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    let assets = std::env::temp_dir().join(format!("ihub-postiz-{}", Uuid::new_v4()));
    tokio::fs::create_dir(&assets).await.unwrap();
    let token_file = assets.join("token");
    tokio::fs::write(&token_file, "stub-token").await.unwrap();
    let h = start_with(&db, &assets, |s| {
        s.publisher = AdapterMode::Disabled;
        s.postiz_url = Some(url);
        s.postiz_token_file = Some(token_file);
    })
    .await;
    assert!(!h.hub.channels.contains_key("postiz"));
    let hub = h.hub.clone();
    let worker = tokio::spawn(async move { worker::run(hub, Duration::from_secs(5)).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let count: i64 = domain::sqlx::query_scalar("select count(*) from postiz_integrations where id = 'live-account'")
                .fetch_one(&h.hub.db)
                .await
                .unwrap();
            if count == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("periodic sync populates live data without publishing");
    assert_eq!(h.op.postiz_integrations().await.unwrap()[0].id, "live-account");
    worker.abort();
    postiz.abort();
    h.server.abort();
    tokio::fs::remove_dir_all(assets).await.unwrap();
}

#[tokio::test]
async fn postiz_disabled_mode_has_no_source_or_periodic_sync() {
    let Some(db) = fresh_db().await else { return };
    let assets = std::env::temp_dir().join(format!("ihub-test-{}", Uuid::new_v4()));
    let h = start_with(&db, &assets, |s| s.publisher = AdapterMode::Disabled).await;
    assert!(h.hub.postiz_data.is_none());
    assert!(!h.hub.config.postiz_periodic_sync);
    assert!(domain::postiz::sync_if_configured(&h.hub).await.unwrap().is_none());
    assert!(h.op.postiz_integrations().await.unwrap().is_empty());
    for error in
        [h.op.postiz_sync(&PostizSyncIn::default()).await.unwrap_err(), h.op.postiz_find_slot("fixture-bluesky").await.unwrap_err()]
    {
        assert!(matches!(error, ClientError::Api { status: 503, .. }));
        assert_eq!(code(error), "postiz_disabled");
    }
}

#[tokio::test]
async fn lost_generation_receipt_is_reconciled_by_known_prompt_id() {
    let Some(h) = harness().await else { return };
    h.fx.windmill.as_ref().unwrap().drop_receipts.store(true, std::sync::atomic::Ordering::SeqCst);
    let item = h.brief(None).await;
    let g = h.produce(item.id, 2).await;
    assert_eq!(g.state, GenerationState::Succeeded, "{g:?}");
    assert_eq!(h.op.content_detail(item.id).await.unwrap().assets.len(), 2);
}

#[tokio::test]
async fn slow_comfy_output_stays_downloadable_after_an_overlapping_import_fails() {
    let Some(mut h) = harness().await else { return };
    use axum::{Json, Router, extract::Path, http::StatusCode, routing::get};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let first_fetch = Arc::new(tokio::sync::Notify::new());
    let fail_first = Arc::new(tokio::sync::Notify::new());
    let routes = Router::new()
        .route(
            "/history/{id}",
            get(|Path(id): Path<String>| async move {
                Json(json!({ id: { "status": { "status_str": "success" },
                               "outputs": { "1": { "images": [{ "filename": "slow.png" }] } } } }))
            }),
        )
        .route(
            "/view",
            get({
                let first_fetch = first_fetch.clone();
                let fail_first = fail_first.clone();
                let calls = Arc::new(AtomicUsize::new(0));
                move || async move {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        first_fetch.notify_one();
                        fail_first.notified().await;
                        (StatusCode::NOT_FOUND, "output temporarily unavailable")
                    } else {
                        // This exceeds the status budget, but not the import budget.
                        tokio::time::sleep(Duration::from_millis(10_250)).await;
                        (StatusCode::OK, "slow output")
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    h.hub.comfy = Arc::new(integrations::live::ComfyClient::new(reqwest::Client::new()));
    domain::production::register_engine(&h.hub, "comfy-atlas", &url, json!({})).await.unwrap();
    let item = h.brief(None).await;
    let workflow = h.workflow("poster-txt2img").await;
    let generation =
        h.op.generate(item.id, &GenerateIn { workflow_id: workflow.id, inputs: json!({"prompt":"slow"}), variants: 1 }).await.unwrap();
    let first = tokio::spawn({
        let hub = h.hub.clone();
        async move { worker::reconcile(&hub).await.unwrap() }
    });
    tokio::time::timeout(Duration::from_secs(5), first_fetch.notified()).await.expect("first import reached ComfyUI");
    tokio::time::timeout(Duration::from_secs(20), worker::reconcile(&h.hub)).await.unwrap().unwrap();
    assert_eq!(h.generation(item.id, generation.id).await.state, GenerationState::Succeeded);
    fail_first.notify_one();
    tokio::time::timeout(Duration::from_secs(5), first).await.unwrap().unwrap();
    let asset = h.op.content_detail(item.id).await.unwrap().assets.remove(0);
    let (mime, bytes) = h.procedure.get_bytes(&format!("/assets/{}/content", asset.id)).await.unwrap();
    assert_eq!(mime, "image/png");
    assert_eq!(bytes, b"slow output");
    server.abort();
}

#[tokio::test]
async fn targeted_cancel_leaves_unrelated_work_running() {
    let Some(h) = harness().await else { return };
    let comfy = h.fx.comfy.clone().unwrap();
    comfy.submit("unrelated-job", "someone-else", json!({}));
    comfy.tick();
    assert_eq!(comfy.running().as_deref(), Some("unrelated-job"));
    let item = h.brief(None).await;
    let wf = h.workflow("poster-txt2img").await;
    let g = h.op.generate(item.id, &GenerateIn { workflow_id: wf.id, inputs: json!({ "prompt": "x" }), variants: 2 }).await.unwrap();
    h.tick().await;
    h.wait_queued(g.id, 3).await;
    let out = h.op.cancel_generation(g.id).await.unwrap();
    assert_eq!(out.state, GenerationState::Cancelled, "{out:?}");
    assert_eq!(comfy.running().as_deref(), Some("unrelated-job"), "unrelated job still running");
    assert!(comfy.queued().is_empty());
}

#[tokio::test]
async fn human_takeover_beats_queued_agent_reply() {
    let Some(h) = harness().await else { return };
    let ev = InteractionIn {
        account_id: "fixture-mastodon".into(),
        external_thread_id: "t9".into(),
        external_id: "m9".into(),
        direction: Direction::Inbound,
        author: "@critic".into(),
        body: "This is wrong.".into(),
        occurred_at: Utc::now(),
        permalink: None,
        raw: json!({}),
    };
    let r: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    let draft = h.agent.draft_reply(r.id, &DraftReplyIn { in_reply_to: None, body: "Thanks!".into(), owner_epoch: 1 }).await.unwrap();
    h.op.decide_draft(draft.id, &DraftDecisionIn::Approve).await.unwrap(); // queued in the outbox
    let rel = h.op.takeover(r.id).await.unwrap(); // races the worker
    assert_eq!(rel.owner, Owner::Human);
    h.tick().await;
    assert!(h.fx.publisher.as_ref().unwrap().reply_submissions().is_empty(), "agent reply must not be sent");
    let d = h.op.relationship(r.id).await.unwrap();
    assert_eq!(d.drafts[0].state, DraftState::Invalidated);
    // The agent can no longer draft; a stale epoch is refused even for humans.
    assert_eq!(
        code(
            h.agent
                .draft_reply(r.id, &DraftReplyIn { in_reply_to: None, body: "x".into(), owner_epoch: rel.owner_epoch })
                .await
                .unwrap_err()
        ),
        "human_owns_conversation"
    );
    assert_eq!(
        code(h.op.draft_reply(r.id, &DraftReplyIn { in_reply_to: None, body: "x".into(), owner_epoch: 1 }).await.unwrap_err()),
        "stale_owner_epoch"
    );
}

#[tokio::test]
async fn assets_survive_engine_history_cleanup_and_restart() {
    let Some(h) = harness().await else { return };
    let item = h.brief(None).await;
    let wf = h.workflow("poster-txt2img").await;
    let g = h.op.generate(item.id, &GenerateIn { workflow_id: wf.id, inputs: json!({ "prompt": "y" }), variants: 1 }).await.unwrap();
    h.tick().await;
    h.wait_queued(g.id, 1).await;
    // Hub "restarts" mid-production with no progress socket: state is durable.
    let comfy = h.fx.comfy.clone().unwrap();
    for _ in 0..(comfy.steps + 1) {
        comfy.tick();
    }
    h.server.abort();
    let restarted = start(&h.db_url, &h.assets).await;
    // Same engine state (the GPU kept running while the hub was down).
    let hub = domain::Hub { comfy: comfy.clone(), ..restarted.hub.clone() };
    worker::tick(&hub).await.unwrap();
    let detail = restarted.op.content_detail(item.id).await.unwrap();
    assert_eq!(detail.generations.iter().find(|x| x.id == g.id).unwrap().state, GenerationState::Succeeded);
    let asset = detail.assets[0].clone();
    comfy.clear_history();
    worker::tick(&hub).await.unwrap();
    let (_, bytes) = restarted.op.get_bytes(&format!("/assets/{}/content", asset.id)).await.unwrap();
    assert_eq!(domain::hash::sha256_hex(&bytes), asset.sha256);
    assert_eq!(restarted.op.content_detail(item.id).await.unwrap().assets[0].provenance["prompt_id"], asset.provenance["prompt_id"]);
}

#[tokio::test]
async fn chat_suggestions_are_proposals_not_canon() {
    let Some(h) = harness().await else { return };
    let p = h.persona().await;
    let before = p.canon.clone().unwrap();
    let msgs = h.op.send_chat("persona", p.id, &ChatMessageIn { body: "rule: never post before 9am".into() }).await.unwrap();
    let proposal = msgs.iter().find_map(|m| m.proposal_id).expect("proposal attached");
    let p2 = h.persona().await;
    assert_eq!(p2.canon.unwrap().id, before.id, "accepted canon unchanged");
    assert_eq!(p2.pending_proposals, 1);
    assert_eq!(code(h.agent.decide_canon(proposal, &CanonDecisionIn::Accept).await.unwrap_err()), "forbidden");
    let accepted = h.op.decide_canon(proposal, &CanonDecisionIn::Accept).await.unwrap();
    assert!(accepted.body.rules.iter().any(|r| r.contains("9am")));
    // A second proposal written against the old base is stale.
    let stale = h
        .agent
        .propose_canon(
            p.id,
            &CanonProposalIn {
                base_revision: Some(before.revision),
                body: before.body.clone(),
                source: CanonSource::Operator,
                rationale: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(stale.source, CanonSource::Agent, "agents cannot claim operator authorship");
    assert_eq!(code(h.op.decide_canon(stale.id, &CanonDecisionIn::Accept).await.unwrap_err()), "stale_canon_base");
    // Procedure tokens cannot read product data.
    assert_eq!(code(h.procedure.news().await.unwrap_err()), "forbidden");
}

#[tokio::test]
async fn paperclip_activity_is_operator_only_even_when_the_directory_is_empty() {
    let Some(h) = harness().await else { return };
    domain::system::issue_token(&h.hub.db, "personal", Role::Member, Some("personal".into())).await.unwrap();
    let member = HubClient::new(&h.url, "personal");
    assert!(!member.status().await.unwrap().capabilities.unwrap().paperclip_activity_read);
    assert_eq!(code(member.paperclip_activity().await.unwrap_err()), "forbidden");
    assert_eq!(code(h.agent.paperclip_activity().await.unwrap_err()), "forbidden");
    assert_eq!(code(h.procedure.paperclip_activity().await.unwrap_err()), "forbidden");
    let data = h.op.paperclip_activity().await.unwrap();
    assert!(data.organizations.is_empty() && data.unavailable.is_empty() && !data.offline);
}

#[tokio::test]
async fn paperclip_activity_only_grants_the_named_member_read_access() {
    let Some(db) = fresh_db().await else { return };
    let assets = std::env::temp_dir().join(format!("ihub-test-{}", Uuid::new_v4()));
    let h = start_with(&db, &assets, |s| s.paperclip_activity_member = Some("personal".into())).await;
    for name in ["personal", "personal-other"] {
        domain::system::issue_token(&h.hub.db, name, Role::Member, Some(name.into())).await.unwrap();
    }
    let member = HubClient::new(&h.url, "personal");
    assert!(member.status().await.unwrap().capabilities.unwrap().paperclip_activity_read);
    assert_eq!(member.paperclip_activity().await.unwrap(), h.op.paperclip_activity().await.unwrap());
    assert_eq!(code(member.set_pause(&PauseIn { paused: true, reason: None }).await.unwrap_err()), "forbidden");
    assert_eq!(code(member.fleet_status().await.unwrap_err()), "forbidden");
    let other = HubClient::new(&h.url, "personal-other");
    assert!(!other.status().await.unwrap().capabilities.unwrap().paperclip_activity_read);
    assert_eq!(code(other.paperclip_activity().await.unwrap_err()), "forbidden");
    domain::system::issue_token(&h.hub.db, "personal", Role::Agent, Some("personal".into())).await.unwrap();
    assert!(!member.status().await.unwrap().capabilities.unwrap().paperclip_activity_read);
    assert_eq!(code(member.paperclip_activity().await.unwrap_err()), "forbidden");
}

#[tokio::test]
async fn paperclip_activity_keeps_company_histories_separate_and_gaps_unknown() {
    let Some(h) = harness().await else { return };
    let now = Utc::now().timestamp_millis();
    let board = h.fx.paperclip.as_ref().unwrap();
    for (name, state) in [("Beta", "paused"), ("Alpha", "idle")] {
        let id = Uuid::new_v4();
        let row = serde_json::from_value(json!({
            "id":id, "name":name, "prefix":"ORG", "sampledAt":now, "state":state, "partial":false,
            "ready":0, "queued":0, "blocked":0, "review":0, "completed":0, "held":0,
            "agents":[], "reasons":{}, "pending":[], "executions":[], "days":[]
        }))
        .unwrap();
        board.activity.lock().unwrap().insert(id, row);
        domain::sqlx::query("insert into paperclip_activity_samples (company_id,sampled_at,state) values ($1,$2,$3)")
            .bind(id)
            .bind(now - 30_000)
            .bind(json!(state))
            .execute(&h.hub.db)
            .await
            .unwrap();
    }
    let data = h.op.paperclip_activity().await.unwrap();
    assert!(!data.offline && data.unavailable.is_empty());
    let [alpha, beta] = data.organizations.as_slice() else { panic!("expected both organizations") };
    assert_eq!(alpha.current.name, "Alpha");
    assert_eq!(alpha.timeline[0].state, paperclip::State::Unknown);
    assert_eq!(alpha.timeline[1], paperclip::Period { start: now - 30_000, end: now, state: paperclip::State::Idle });
    assert_eq!(beta.timeline[1].state, paperclip::State::Paused);
    assert!(!alpha.current.partial && !beta.current.partial);
}

#[test]
fn openapi_lists_every_route() {
    use std::collections::BTreeSet;

    const METHODS: &[&str] = &["get", "post", "put", "patch", "delete", "head", "options", "trace", "connect"];
    let doc: serde_json::Value = serde_json::from_str(fleetix_hubd::OPENAPI).unwrap();
    let mut registered = BTreeSet::new();
    let root = include_str!("../src/lib.rs").split("#[cfg(test)]").next().unwrap();
    let (versioned, unversioned) = root.split_once(".nest(\"/v1\", v1)").expect("update the route scanner when the core mount changes");
    let (versioned, packs) =
        versioned.split_once("for (id, routes) in pack_routes").expect("update the route scanner when the pack mount changes");
    assert_eq!(packs.matches(".nest(").count(), 1, "review any new router mounts");
    assert!(packs.contains(".nest(&format!(\"/p/{id}\"), routes)"), "review changes to the pack mount");
    assert!(!packs.contains(".route("), "scan routes added in the pack registration block");
    let modules = [
        ("inference::routes()", include_str!("../src/inference.rs")),
        ("providers::routes()", include_str!("../src/providers.rs")),
        ("mail_calendar::routes()", include_str!("../src/mail_calendar.rs")),
        ("postiz::routes()", include_str!("../src/postiz.rs")),
    ];
    let mounts: Vec<_> = root
        .split(".merge")
        .skip(1)
        .filter_map(|tail| tail.trim_start().strip_prefix('('))
        .map(|tail| tail.split_once("()").expect("scan this merged router").0.trim())
        .collect();
    assert_eq!(
        mounts,
        modules.map(|(mount, _)| mount.strip_suffix("()").unwrap()),
        "update the scanned router modules to match all core merges"
    );
    assert_eq!(versioned.matches(".merge(").count(), modules.len(), "merged routers must be under /v1");
    for (prefix, source) in [("", unversioned), ("/v1", versioned)].into_iter().chain(modules.map(|(_, source)| ("/v1", source))) {
        assert!(!source.contains(".nest("), "scan any additional nested core routers");
        let production = source.split("#[cfg(test)]").next().unwrap();
        for tail in production.split(".route").skip(1) {
            let Some(tail) = tail.trim_start().strip_prefix('(') else { continue };
            let (path, router) = tail.trim_start().strip_prefix('"').expect("route path must be a string literal").split_once('"').unwrap();
            let router = router.trim_start().strip_prefix(',').unwrap().trim_start();
            let path = format!("{prefix}{path}");
            let router = if let Some(tail) = router.strip_prefix("intel::signals()") {
                assert!(tail.trim_start().starts_with([')', ',']), "parse the complete method chain for {path}");
                include_str!("../src/intel.rs")
                    .split_once("fn signals()")
                    .unwrap()
                    .1
                    .split_once('{')
                    .unwrap()
                    .1
                    .split_once('}')
                    .unwrap()
                    .0
                    .trim()
            } else {
                router
            };
            // Only top-level calls build the MethodRouter. Ignore calls
            // inside a handler or layer, and tolerate multiline formatting.
            let mut depth = 0;
            let mut start = 0;
            let mut count = 0;
            for (i, ch) in router.char_indices() {
                match ch {
                    '(' => {
                        if depth == 0 {
                            let name = router[start..i].trim().trim_start_matches('.').trim().rsplit("::").next().unwrap();
                            if METHODS.contains(&name) {
                                assert!(registered.insert((path.clone(), name.to_string())), "duplicate {name} {path}");
                                count += 1;
                            } else {
                                assert!(
                                    matches!(name, "layer" | "route_layer" | "with_state"),
                                    "unrecognized route method {name} on {path}"
                                );
                            }
                        }
                        depth += 1;
                    }
                    ')' if depth == 0 => break,
                    ')' => {
                        depth -= 1;
                        if depth == 0 {
                            start = i + 1;
                        }
                    }
                    ',' if depth == 0 => break,
                    _ => {}
                }
            }
            assert_ne!(count, 0, "no registered HTTP methods found for {path}");
        }
    }

    let documented: BTreeSet<_> = doc["paths"]
        .as_object()
        .unwrap()
        .iter()
        .flat_map(|(path, entry)| {
            entry
                .as_object()
                .unwrap()
                .keys()
                .filter(|method| METHODS.contains(&method.as_str()))
                .map(|method| (path.clone(), method.clone()))
        })
        .collect();
    let missing: Vec<_> = registered.difference(&documented).collect();
    let stale: Vec<_> = documented.difference(&registered).collect();
    assert!(missing.is_empty() && stale.is_empty(), "missing OpenAPI operations: {missing:?}; unregistered OpenAPI operations: {stale:?}");
}

#[tokio::test]
async fn content_keyset_preserves_timestamp_ties_and_the_legacy_bound() {
    let Some(h) = harness().await else { return };
    let persona = h.op.personas().await.unwrap()[0].id;
    let ids: Vec<_> = (1..=205).map(Uuid::from_u128).collect();
    domain::sqlx::query(
        "insert into content_items (id, persona_id, title, brief, state, updated_at)
         select id, $2, 'Paged brief', $3, 'brief',
                case when n = 1 then '2026-01-02'::timestamptz else '2026-01-01'::timestamptz end
         from unnest($1::uuid[]) with ordinality as i(id, n)",
    )
    .bind(&ids)
    .bind(persona)
    .bind(serde_json::to_value(Brief::default()).unwrap())
    .execute(&h.hub.db)
    .await
    .unwrap();

    let expected: Vec<_> = std::iter::once(ids[0]).chain(ids[1..].iter().rev().copied()).collect();
    let legacy = h.op.content().await.unwrap();
    assert_eq!(legacy.iter().map(|item| item.id).collect::<Vec<_>>(), expected[..200]);
    let first = h.op.content_page(&ListPageQuery { limit: Some(999), cursor: None }).await.unwrap();
    assert_eq!(first.items, legacy);
    let second = h.op.content_page(&ListPageQuery { limit: Some(5), cursor: first.next_cursor }).await.unwrap();
    assert_eq!(second.items.iter().map(|item| item.id).collect::<Vec<_>>(), expected[200..]);
    assert!(second.next_cursor.is_none(), "exact final page must not advertise a continuation");

    let single = h.op.content_page(&ListPageQuery { limit: Some(0), cursor: None }).await.unwrap();
    assert_eq!(single.items.iter().map(|item| item.id).collect::<Vec<_>>(), [ids[0]]);
    let crossed = h.op.relationships_page(&ListPageQuery { limit: None, cursor: single.next_cursor }).await.unwrap_err();
    assert_eq!(code(crossed), "invalid_cursor");
    assert_mcp_pages(&h, "hub_content", serde_json::to_value(&legacy).unwrap()).await;
}

#[tokio::test]
async fn relationships_keyset_preserves_ties_and_crosses_into_the_null_tail() {
    let Some(h) = harness().await else { return };
    let ids: Vec<_> = (1..=7).map(Uuid::from_u128).collect();
    domain::sqlx::query(
        "insert into relationships (id, account_id, external_thread_id, counterpart, owner, last_inbound_at)
         select id, 'fixture-mastodon', id::text, 'Contact', 'agent',
                case when n in (5, 6) then '2026-01-02'::timestamptz when n = 7 then '2026-01-01'::timestamptz end
         from unnest($1::uuid[]) with ordinality as i(id, n)",
    )
    .bind(&ids)
    .execute(&h.hub.db)
    .await
    .unwrap();

    for (limit, expected_pages) in [(1, vec![1; 7]), (2, vec![2, 2, 2, 1])] {
        let mut query = ListPageQuery { limit: Some(limit), cursor: None };
        let mut seen = Vec::new();
        for (index, size) in expected_pages.iter().enumerate() {
            let page = h.op.relationships_page(&query).await.unwrap();
            assert_eq!(page.items.len(), *size);
            assert_eq!(page.next_cursor.is_some(), index + 1 < expected_pages.len());
            seen.extend(page.items.into_iter().map(|item| (item.id, item.last_inbound_at.is_none())));
            query.cursor = page.next_cursor;
        }
        assert_eq!(
            seen,
            [(ids[5], false), (ids[4], false), (ids[6], false), (ids[3], true), (ids[2], true), (ids[1], true), (ids[0], true)]
        );
        assert_eq!(
            h.op.relationships().await.unwrap().into_iter().map(|r| r.id).collect::<Vec<_>>(),
            seen.iter().map(|(id, _)| *id).collect::<Vec<_>>()
        );
    }
    assert_mcp_pages(&h, "hub_relationships", serde_json::to_value(h.op.relationships().await.unwrap()).unwrap()).await;
}

async fn assert_mcp_pages(h: &H, tool: &'static str, legacy: serde_json::Value) {
    let read = |result: serde_json::Value| {
        assert_ne!(result["isError"], true, "{result}");
        serde_json::from_str::<serde_json::Value>(result["content"][0]["text"].as_str().unwrap()).unwrap()
    };
    assert_eq!(read(call_mcp(h, "op", tool, json!({})).await.unwrap()), legacy);
    let first = read(call_mcp(h, "op", tool, json!({"limit":1})).await.unwrap());
    assert_eq!(first["items"], json!([legacy[0]]));
    let cursor = first["next_cursor"].as_str().expect("next page cursor");
    let second = read(call_mcp(h, "op", tool, json!({"limit":1,"cursor":cursor})).await.unwrap());
    assert_eq!(second["items"], json!([legacy[1]]));
}

#[tokio::test]
async fn mcp_provider_operation_uses_http_authorization_and_response() {
    let Some(h) = harness().await else { return };
    let op_id = Uuid::new_v4();
    domain::sqlx::query(
        "insert into model_operations (id, provider_id, actor, idempotency_key, request_sha256, command_kind, command, status, receipt)
         values ($1, 'fixture-provider', 'operator', 'mcp-lookup', 'fixture', 'probe.run_canary', $2, 'succeeded', '{\"ok\":true}')",
    )
    .bind(op_id)
    .bind(json!({"facet": "probe", "payload": {"op": "run_canary", "model_id": "test"}}))
    .execute(&h.hub.db)
    .await
    .unwrap();
    let expected = serde_json::to_value(h.op.provider_operation(op_id).await.unwrap()).unwrap();

    let call = |token, id| call_mcp(&h, token, "hub_provider_operation", json!({"op_id":id}));
    let ok = call("op", op_id.to_string()).await.unwrap();
    assert_ne!(ok["isError"], true);
    assert_eq!(serde_json::from_str::<serde_json::Value>(ok["content"][0]["text"].as_str().unwrap()).unwrap(), expected);
    for (token, id, status) in [("ag", op_id, "(403)"), ("op", Uuid::new_v4(), "(404)")] {
        let error = call(token, id.to_string()).await.unwrap();
        assert_eq!(error["isError"], true);
        assert!(error["content"][0]["text"].as_str().unwrap().contains(status), "{error}");
    }
    let invalid = call("op", "../status".into()).await.unwrap();
    assert_eq!(invalid["isError"], true);
    assert_eq!(invalid["content"][0]["text"], "op_id must be a UUID");
}

fn call_mcp(h: &H, token: &'static str, tool: &'static str, arguments: serde_json::Value) -> tokio::task::JoinHandle<serde_json::Value> {
    use std::io::{BufRead, BufReader, Write};
    use std::process::{Command, Stdio};

    let url = h.url.clone();
    tokio::task::spawn_blocking(move || {
        let mut child = Command::new(env!("CARGO_BIN_EXE_fleetix-hub-mcp"))
            .env("HUB_URL", url)
            .env("HUB_TOKEN", token)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        let mut receive = || {
            let mut line = String::new();
            output.read_line(&mut line).unwrap();
            serde_json::from_str::<serde_json::Value>(&line).unwrap()
        };
        writeln!(
            input,
            "{}",
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
                "protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"journey","version":"1"}
            }})
        )
        .unwrap();
        assert_eq!(receive()["id"], 1);
        writeln!(input, "{}", json!({"jsonrpc":"2.0","method":"notifications/initialized"})).unwrap();
        writeln!(
            input,
            "{}",
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{
                "name":tool,"arguments":arguments
            }})
        )
        .unwrap();
        let response = receive();
        drop(input);
        assert!(child.wait().unwrap().success());
        assert_eq!(response["id"], 2);
        response["result"].clone()
    })
}

#[tokio::test]
async fn health_and_readiness_check_database_worker_and_sync_failures() {
    let Some(h) = harness().await else { return };
    let http = reqwest::Client::new();
    let health = || http.get(format!("{}/healthz", h.url)).send();
    let ready = || http.get(format!("{}/readyz", h.url)).send();
    let response = health().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.unwrap(), "ok");
    let response = ready().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<serde_json::Value>().await.unwrap(),
        json!({
            "status": "ok", "database": "ok", "worker": "disabled", "syncFailures": []
        })
    );

    h.hub.worker_enabled.store(true, std::sync::atomic::Ordering::Release);
    h.hub.mark_worker_started();
    assert_eq!(ready().await.unwrap().json::<serde_json::Value>().await.unwrap()["worker"], "ok");
    *h.hub.worker_started_at.write().unwrap() = Some(Utc::now() - chrono::Duration::seconds(61));
    assert_eq!(health().await.unwrap().status(), 200);
    assert_eq!(ready().await.unwrap().status(), 200);
    *h.hub.worker_started_at.write().unwrap() = Some(Utc::now() - chrono::Duration::seconds(181));
    let response = health().await.unwrap();
    assert_eq!(response.status(), 503);
    assert!(response.text().await.unwrap().contains("worker stalled"));
    assert_eq!(ready().await.unwrap().status(), 503);
    h.hub.record_sync_ok("postiz");
    h.hub.record_worker_tick(&Err(domain::DomainError::Internal("reconcile failed".into())));
    assert_eq!(health().await.unwrap().status(), 503, "failed ticks and successful Postiz sync do not recover worker health");
    h.tick().await;
    assert_eq!(ready().await.unwrap().status(), 200);

    // Break the producers without breaking the database health query or the status API.
    domain::sqlx::query("alter table notifications rename to broken_notifications").execute(&h.hub.db).await.unwrap();
    for expected in 1..=3 {
        fleetix_hubd::notify_pass(&h.hub, None, None, None).await;
        let response = ready().await.unwrap();
        assert_eq!(response.status(), if expected < 3 { 200 } else { 503 });
        let body = response.json::<serde_json::Value>().await.unwrap();
        let failures = body["syncFailures"].as_array().unwrap();
        let failure = failures.iter().find(|f| f["source"] == "today").unwrap();
        assert_eq!(failure["consecutiveFailures"], expected);
        assert_eq!(failure["lastError"], "sync failed", "unauthenticated readiness must not expose errors");
        let status: serde_json::Value = h.op.get("/status").await.unwrap();
        let today = status["syncFailures"].as_array().unwrap().iter().find(|f| f["source"] == "today").unwrap();
        assert_eq!(today["consecutiveFailures"], expected);
        assert!(today["lastError"].as_str().unwrap().contains("notifications"));
        assert!(today["lastErrorAt"].is_string());
        for field in ["lastErrorAt", "lastOkAt"] {
            assert_eq!(failure.get(field), today.get(field));
            assert!(today.get(field).is_some());
        }
        for source in ["snooze-expiry", "notification-prune"] {
            let maintenance = failures.iter().find(|f| f["source"] == source).unwrap();
            assert_eq!(maintenance["consecutiveFailures"], expected, "{source}");
        }
    }
    assert_eq!(health().await.unwrap().status(), 200);
    domain::sqlx::query("alter table broken_notifications rename to notifications").execute(&h.hub.db).await.unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, None, None).await;
    let response = ready().await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.json::<serde_json::Value>().await.unwrap()["syncFailures"], json!([]));
    assert!(h.op.get::<SystemStatus>("/status").await.unwrap().sync_failures.is_empty());

    h.hub.db.close().await;
    let response = health().await.unwrap();
    assert_eq!(response.status(), 503);
    assert!(response.text().await.unwrap().contains("database"));
    let response = ready().await.unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(response.json::<serde_json::Value>().await.unwrap()["database"], "unavailable");
}

#[tokio::test]
async fn future_migration_refuses_serve_and_migrate_check() {
    let Some(h) = harness().await else { return };
    let run = |args: &[&str], migrate_on_start: &str| {
        std::process::Command::new(env!("CARGO_BIN_EXE_fleetix-hubd"))
            .args(args)
            .env("DATABASE_URL", &h.db_url)
            .env("HUB_MIGRATE_ON_START", migrate_on_start)
            .output()
            .unwrap()
    };
    assert!(run(&["migrate", "--check"], "0").status.success());
    let applied: i64 = domain::sqlx::query_scalar("select max(version) from _sqlx_migrations").fetch_one(&h.hub.db).await.unwrap();
    let ahead = applied + 1;
    domain::sqlx::query(
        "insert into _sqlx_migrations (version, description, success, checksum, execution_time)
         values ($1, 'future migration', true, ''::bytea, 0)",
    )
    .bind(ahead)
    .execute(&h.hub.db)
    .await
    .unwrap();
    assert_eq!(domain::migration_status(&h.hub.db).await.unwrap().ahead, vec![ahead]);
    for (args, code, migrate) in [(&["serve"][..], 78, "0"), (&["serve"][..], 78, "1"), (&["migrate", "--check"][..], 1, "0")] {
        let output = run(args, migrate);
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(error.contains("ahead of this binary") && error.contains(&format!("[{ahead}]")), "{error}");
    }
}

#[tokio::test]
async fn gpu_admission_treats_unknown_jobs_and_loaded_llm_as_busy() {
    let Some(h) = harness().await else { return };
    domain::production::register_engine(
        &h.hub,
        "comfy-atlas",
        "fixture://comfyui",
        json!({ "admission": { "max_in_flight": 1, "defer_on_unknown_work": true, "defer_while_llm_loaded": true, "llm_running_url": "http://llama-swap/running" } }),
    )
    .await
    .unwrap();
    let comfy = h.fx.comfy.clone().unwrap();
    let peer = h.fx.gpu_peer.clone().unwrap();
    let release_outbox = || async {
        domain::sqlx::query("update outbox set next_attempt_at = now() where state = 'pending'").execute(&h.hub.db).await.unwrap();
    };
    comfy.submit("someone-elses-job", "other-client", json!({}));
    let item = h.brief(None).await;
    let wf = h.workflow("poster-txt2img").await;
    let g = h.op.generate(item.id, &GenerateIn { workflow_id: wf.id, inputs: json!({ "prompt": "z" }), variants: 1 }).await.unwrap();
    // The live ID belongs to an earlier attempt on another engine, not to
    // this engine. A global check would mistakenly let the new job through.
    domain::production::register_engine(&h.hub, "other", "fixture://other", json!({})).await.unwrap();
    domain::sqlx::query(
        "insert into execution_attempts (id, generation_request_id, kind, external_id, engine_instance_id, state)
         values ($1, $2, 'comfy_prompt', 'someone-elses-job', 'other', 'succeeded')",
    )
    .bind(Uuid::new_v4())
    .bind(g.id)
    .execute(&h.hub.db)
    .await
    .unwrap();
    let prompts = domain::production::open_prompt_ids(&h.hub, "comfy-atlas").await.unwrap();
    assert_eq!(prompts.len(), 1);
    let prompt = domain::production::open_prompt(&h.hub, prompts.first().unwrap()).await.unwrap().unwrap();
    assert_eq!(prompt.generation_id, g.id);
    assert!(domain::production::open_prompt_ids(&h.hub, "other").await.unwrap().is_empty());
    assert!(domain::production::open_prompt(&h.hub, "someone-elses-job").await.unwrap().is_none());
    worker::drain_outbox(&h.hub).await.unwrap();
    assert_eq!(comfy.queued(), vec!["someone-elses-job".to_string()], "another engine's receipt does not admit a live job");
    // Drop the synthetic historical receipt before reconciling this generation.
    domain::sqlx::query("delete from execution_attempts where kind = 'comfy_prompt' and external_id = 'someone-elses-job'")
        .execute(&h.hub.db)
        .await
        .unwrap();
    h.tick().await;
    assert_eq!(comfy.queued(), vec!["someone-elses-job".to_string()], "not submitted while unknown work is queued");
    assert_eq!(h.generation(item.id, g.id).await.state, GenerationState::Requested);
    let hist = h.op.get::<Vec<HistoryEntry>>(&format!("/history/generation/{}", g.id)).await.unwrap();
    assert!(hist.iter().any(|e| e.action == "generation.awaiting_admission"));
    // Unknown job finishes, but an LLM now holds the shared GPU.
    for _ in 0..(comfy.steps + 1) {
        comfy.tick();
    }
    peer.loaded.store(true, std::sync::atomic::Ordering::SeqCst);
    release_outbox().await;
    // A long deferral is not a lost submission: prompts stay open.
    domain::sqlx::query("update execution_attempts set created_at = now() - interval '1 hour' where generation_request_id = $1")
        .bind(g.id)
        .execute(&h.hub.db)
        .await
        .unwrap();
    h.tick().await;
    let deferred = h.generation(item.id, g.id).await;
    assert_eq!(deferred.state, GenerationState::Requested);
    assert!(deferred.attempts.iter().all(|a| a.state == AttemptState::Submitted), "{:?}", deferred.attempts);
    // Device free: admitted and dispatched; a deferral never spent a retry.
    peer.loaded.store(false, std::sync::atomic::Ordering::SeqCst);
    release_outbox().await;
    h.tick().await;
    let state = h.generation(item.id, g.id).await.state;
    assert!(matches!(state, GenerationState::Dispatched | GenerationState::Running), "{state:?}");
    let attempts: i32 = domain::sqlx::query_scalar("select attempts from outbox where topic = 'windmill.run_generation'")
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    assert_eq!(attempts, 1);
}

#[tokio::test]
async fn gpu_admission_reserves_capacity_before_windmill_returns_a_handle() {
    let Some(h) = harness().await else { return };
    use domain::{
        outbox,
        production::{self, WindmillDispatch},
    };
    production::register_engine(&h.hub, "comfy-atlas", "fixture://comfyui", json!({"admission":{"max_in_flight":1}})).await.unwrap();
    let persona = h.persona().await.id;
    for _ in 0..2 {
        h.op.request_look_pass(persona, &look_input(None, 1)).await.unwrap();
    }
    let first = outbox::claim_due(&h.hub.db).await.unwrap().unwrap();
    let second = outbox::claim_due(&h.hub.db).await.unwrap().unwrap();
    let id = |row: &outbox::OutboxRow| Uuid::parse_str(row.payload["generation_request_id"].as_str().unwrap()).unwrap();
    let (a, b) = tokio::join!(
        production::begin_windmill_dispatch(&h.hub, id(&first), &first),
        production::begin_windmill_dispatch(&h.hub, id(&second), &second),
    );
    let (reserved, deferred) = match (a.unwrap(), b.unwrap()) {
        (WindmillDispatch::Started, WindmillDispatch::Deferred) => (&first, &second),
        (WindmillDispatch::Deferred, WindmillDispatch::Started) => (&second, &first),
        _ => panic!("exactly one worker may reserve the engine before either records a handle"),
    };
    production::clear_windmill_dispatch(&h.hub, id(reserved), reserved).await.unwrap();
    assert!(matches!(production::begin_windmill_dispatch(&h.hub, id(deferred), deferred).await.unwrap(), WindmillDispatch::Started));
}

#[tokio::test]
async fn rate_limited_windmill_dispatch_retries_and_its_known_root_is_stopped_durably() {
    let Some(mut h) = harness().await else { return };
    use axum::{Router, http::StatusCode, routing::post};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let starts = Arc::new(AtomicUsize::new(0));
    let stops = Arc::new(AtomicUsize::new(0));
    let routes = Router::new()
        .route(
            "/api/w/test/jobs/run/{mode}/{*path}",
            post({
                let starts = starts.clone();
                move || async move {
                    if starts.fetch_add(1, Ordering::SeqCst) == 0 {
                        (StatusCode::TOO_MANY_REQUESTS, "try later")
                    } else {
                        (StatusCode::OK, "rate-limited-root")
                    }
                }
            }),
        )
        .route(
            "/api/w/test/jobs_u/queue/cancel/rate-limited-root",
            post({
                let stops = stops.clone();
                move || async move {
                    stops.fetch_add(1, Ordering::SeqCst);
                    StatusCode::NO_CONTENT
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    h.hub.windmill = Arc::new(integrations::live::WindmillClient::new(
        reqwest::Client::new(),
        integrations::live::WindmillConfig::new(url, "test", "token"),
    ));
    let persona = h.persona().await.id;
    let generation = h.op.request_look_pass(persona, &look_input(None, 1)).await.unwrap().generation;
    let key = format!("generation:{}", generation.id);
    worker::drain_outbox(&h.hub).await.unwrap();
    let (state, backed_off): (String, bool) =
        domain::sqlx::query_as("select state, next_attempt_at > now() and last_error like '%429%' from outbox where idempotency_key = $1")
            .bind(&key)
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
    assert_eq!((state.as_str(), backed_off), ("pending", true));
    domain::sqlx::query("update outbox set next_attempt_at = now() where idempotency_key = $1")
        .bind(&key)
        .execute(&h.hub.db)
        .await
        .unwrap();
    worker::drain_outbox(&h.hub).await.unwrap();
    assert_eq!(starts.load(Ordering::SeqCst), 2);
    let actor = actor(Role::Operator, "operator");
    domain::production::cancel(&h.hub, &actor, generation.id).await.unwrap();
    assert_eq!(stops.load(Ordering::SeqCst), 0);
    worker::drain_outbox(&h.hub).await.unwrap();
    assert_eq!(stops.load(Ordering::SeqCst), 1);
    let generation = domain::production::get_generation(&h.hub, generation.id).await.unwrap();
    assert!(generation.attempts.iter().any(|a| a.kind == AttemptKind::WindmillRoot && a.state == AttemptState::Cancelled));
    server.abort();
}

#[tokio::test]
async fn generation_cancelled_while_awaiting_admission_is_never_submitted() {
    let Some(h) = harness().await else { return };
    domain::production::register_engine(
        &h.hub,
        "comfy-atlas",
        "fixture://comfyui",
        json!({ "admission": { "defer_while_llm_loaded": true, "llm_running_url": "http://llama-swap/running" } }),
    )
    .await
    .unwrap();
    let comfy = h.fx.comfy.clone().unwrap();
    let peer = h.fx.gpu_peer.clone().unwrap();
    peer.loaded.store(true, std::sync::atomic::Ordering::SeqCst);
    let item = h.brief(None).await;
    let wf = h.workflow("poster-txt2img").await;
    let g = h.op.generate(item.id, &GenerateIn { workflow_id: wf.id, inputs: json!({ "prompt": "z" }), variants: 1 }).await.unwrap();
    h.tick().await;
    h.op.cancel_generation(g.id).await.unwrap();
    peer.loaded.store(false, std::sync::atomic::Ordering::SeqCst);
    domain::sqlx::query("update outbox set next_attempt_at = now() where state = 'pending'").execute(&h.hub.db).await.unwrap();
    h.tick().await;
    assert!(comfy.queued().is_empty() && comfy.running().is_none(), "cancelled work reached the engine");
    let state: String =
        domain::sqlx::query_scalar("select state from outbox where topic = 'windmill.run_generation'").fetch_one(&h.hub.db).await.unwrap();
    assert_eq!(state, "dead");
}

#[tokio::test]
async fn unreachable_publisher_arms_a_retry_timer_for_the_same_revision() {
    let Some(h) = harness().await else { return };
    let publisher = h.fx.publisher.clone().unwrap();
    publisher.set_mode("fixture-mastodon", PublishMode::Unreachable);
    let (_, rel) = h.ready_release(&["fixture-mastodon"]).await;
    h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    let first = h.armed().await.remove(0);
    assert_eq!(h.fire(&first).await.unwrap().intent.state, IntentState::Scheduled);
    let timers = h.armed().await;
    assert_eq!(timers.len(), 2, "a retry timer was armed");
    let retry = timers.last().unwrap().clone();
    assert_eq!((retry.intent_id.as_str(), retry.schedule_revision), (first.intent_id.as_str(), first.schedule_revision));
    publisher.set_mode("fixture-mastodon", PublishMode::Publish);
    assert_eq!(h.fire(&retry).await.unwrap().intent.state, IntentState::Published);
}

fn actor(role: Role, name: &str) -> domain::Actor {
    domain::Actor { principal: Principal { id: Uuid::new_v4(), name: name.into(), role }, correlation_id: None }
}

fn timer_trigger() -> domain::Actor {
    actor(Role::Procedure, "timer:test")
}

/// A publishing transport whose reconciliation read always reports a pending
/// claim with no platform result, as n8n contract v1 does: the provider took
/// the request, the hub never saw the response.
struct PendingLookup;

#[async_trait::async_trait]
impl domain::ports::Publisher for PendingLookup {
    async fn submit(&self, _: &domain::ports::PublishRequest) -> domain::ports::PortResult<domain::ports::ProviderPost> {
        panic!("a crashed submission must never be resubmitted");
    }
    async fn lookup(&self, _: &str, key: &str) -> domain::ports::PortResult<Option<domain::ports::ProviderPost>> {
        Err(domain::ports::PortError::Ambiguous(format!("claim {key} is pending")))
    }
    async fn reply(&self, _: &domain::ports::ReplyRequest) -> domain::ports::PortResult<domain::ports::ProviderPost> {
        panic!("no reply is expected in this test");
    }
    async fn lookup_reply(&self, _: &str, _: &str) -> domain::ports::PortResult<Option<domain::ports::ProviderPost>> {
        Ok(None)
    }
}

impl H {
    async fn add_account(&self, id: &str, transport: &str) {
        domain::system::upsert_account(
            &self.hub,
            &Account {
                id: id.into(),
                company_id: "fixture-company".into(),
                platform: "plinth".into(),
                handle: format!("@{id}"),
                transport: transport.into(),
                persona_id: None,
                capabilities: AccountCapabilities { publish: true, replies: true, ..Default::default() },
            },
        )
        .await
        .unwrap();
    }

    /// Freeze → approve → schedule, returning the single armed timer.
    async fn armed_release(&self, content: Uuid, account: &str) -> domain::ports::PublicationTimer {
        let rel = self.freeze(content, &[account], "The kiln is lit.").await;
        let rel = self.approve(&rel).await;
        self.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
        self.armed().await.remove(0)
    }
}

#[tokio::test]
async fn dispatch_uses_the_frozen_transport_channel() {
    let Some(h) = harness().await else { return };
    h.add_account("test-blog", "plinth").await;
    let item = h.brief(None).await;
    h.produce(item.id, 1).await;
    h.select_all(item.id).await;
    let rel = h.freeze(item.id, &["test-blog"], "On the blog.").await;
    assert_eq!(rel.actions[0].transport.as_deref(), Some("plinth"), "the account's transport is frozen into the payload");
    let rel = h.approve(&rel).await;
    h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    let timer = h.armed().await.remove(0);
    // Only this test's hub knows the `plinth` channel; the server keeps the
    // built-in one.
    let plinth = Arc::new(FixturePublisher::default());
    let mut channels = (*h.hub.channels).clone();
    channels.insert("plinth".into(), plinth.clone() as Arc<dyn domain::ports::Publisher>);
    let hub = domain::Hub { channels: Arc::new(channels), ..h.hub.clone() };
    let out = domain::release::dispatch(
        &hub,
        &timer_trigger(),
        Uuid::parse_str(&timer.intent_id).unwrap(),
        DispatchIn { schedule_revision: timer.schedule_revision, trigger_id: "t".into() },
    )
    .await
    .unwrap();
    assert_eq!(out.intent.state, IntentState::Published);
    assert_eq!(plinth.submissions().len(), 1, "the frozen transport carried the post");
    assert_eq!(plinth.submissions()[0].account_id, "test-blog");
    assert!(h.fx.publisher.as_ref().unwrap().submissions().is_empty(), "the built-in channel was not used");
}

#[tokio::test]
async fn a_missing_frozen_channel_fails_closed_without_fallback() {
    let Some(h) = harness().await else { return };
    h.add_account("test-orphan", "nowhere").await;
    let item = h.brief(None).await;
    h.produce(item.id, 1).await;
    h.select_all(item.id).await;
    let timer = h.armed_release(item.id, "test-orphan").await;
    let out = domain::release::dispatch(
        &h.hub,
        &timer_trigger(),
        Uuid::parse_str(&timer.intent_id).unwrap(),
        DispatchIn { schedule_revision: timer.schedule_revision, trigger_id: "t".into() },
    )
    .await
    .unwrap();
    assert!(!out.submitted);
    assert_eq!(out.intent.state, IntentState::Failed, "a missing channel needs an operator, never a fallback");
    assert!(h.fx.publisher.as_ref().unwrap().submissions().is_empty());
    let hist: Vec<HistoryEntry> = h.op.get(&format!("/history/intent/{}", out.intent.id)).await.unwrap();
    assert!(hist.iter().any(|e| e.action == "intent.delivery" && e.detail["detail"]["code"] == "transport_unavailable"), "{hist:?}");
}

#[tokio::test]
async fn a_crash_after_the_claim_is_never_double_published() {
    let Some(h) = harness().await else { return };
    let (_, rel) = h.ready_release(&["fixture-mastodon"]).await;
    h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    let timer = h.armed().await.remove(0);
    let intent = Uuid::parse_str(&timer.intent_id).unwrap();
    let key = format!("ihub-{intent}-1");
    // The hub dies after the claim commit and before the submit call: the
    // attempt row and the claimed intent are durable, nothing was sent.
    domain::sqlx::query(
        "insert into delivery_attempts (id, intent_id, attempt, idempotency_key, trigger_id, state) values ($1, $2, 1, $3, 'crashed', 'submitting')",
    )
    .bind(Uuid::new_v4())
    .bind(intent)
    .bind(&key)
    .execute(&h.hub.db)
    .await
    .unwrap();
    domain::sqlx::query("update publication_intents set state = 'submitting', claimed_by = 'crashed', claimed_at = now() - interval '5 minutes' where id = $1")
        .bind(intent)
        .execute(&h.hub.db)
        .await
        .unwrap();
    // A duplicate timer converges on the claim instead of submitting again.
    assert!(!h.fire(&timer).await.unwrap().submitted);
    assert!(h.fx.publisher.as_ref().unwrap().submissions().is_empty());
    // Reconciliation finds a pending provider record for exactly this attempt:
    // whether the post exists is unknown, so the intent stops for an operator.
    // Reconciliation reads through the frozen transport's channel.
    let pending: Arc<dyn domain::ports::Publisher> = Arc::new(PendingLookup);
    let channels = h.hub.channels.keys().map(|k| (k.clone(), pending.clone())).collect();
    let hub = domain::Hub { publisher: pending, channels: Arc::new(channels), ..h.hub.clone() };
    worker::reconcile(&hub).await.unwrap();
    let crashed = h.op.intents().await.unwrap().into_iter().find(|i| i.id == intent).unwrap();
    assert_eq!(crashed.state, IntentState::OutcomeUnknown);
    assert_eq!(crashed.attempts.last().unwrap().idempotency_key, key);
    // The operator confirms nothing was posted and reschedules: one attempt,
    // one post, no duplicate.
    h.op.post::<_, PublicationIntent>(
        &format!("/intents/{intent}/resolve"),
        &ResolveIntentIn { published: false, provider_post_id: None, provider_url: None },
    )
    .await
    .unwrap();
    h.op.schedule(rel.id, &ScheduleIn { due_at: Utc::now() }).await.unwrap();
    let retry = h.armed().await.into_iter().find(|t| t.schedule_revision > timer.schedule_revision).unwrap();
    assert_eq!(h.fire(&retry).await.unwrap().intent.state, IntentState::Published);
    assert_eq!(h.fx.publisher.as_ref().unwrap().submissions().len(), 1);
}

#[tokio::test]
async fn producer_decides_who_starts_the_work_and_the_hub_always_publishes() {
    let Some(h) = harness().await else { return };
    domain::sqlx::query(
        "insert into settings (key, value) values ('paperclip_studio', $1) on conflict (key) do update set value = excluded.value",
    )
    .bind(json!({ "project_id": "project_studio_content", "assignee_agent_id": "agent_studio_showrunner" }))
    .execute(&h.hub.db)
    .await
    .unwrap();
    // Delegated: the studio org gets the issue, with the project and the
    // assignee that make the task bridge start work.
    let delegated = h.brief_with(None, Producer::Delegated).await;
    h.tick().await;
    assert!(h.op.content_detail(delegated.id).await.unwrap().item.paperclip_issue_id.is_some(), "issue linked");
    let req =
        h.fx.paperclip
            .as_ref()
            .unwrap()
            .issue_requests()
            .into_iter()
            .find(|r| r.origin_key == format!("fleetix-hub:content:{}", delegated.id))
            .unwrap();
    assert_eq!(req.project_id.as_deref(), Some("project_studio_content"));
    assert_eq!(req.assignee_agent_id.as_deref(), Some("agent_studio_showrunner"));
    // Direct: the hub runs the pipeline; no issue is filed.
    let direct = h.brief_with(None, Producer::Direct).await;
    h.tick().await;
    let detail = h.op.content_detail(direct.id).await.unwrap();
    assert!(detail.item.paperclip_issue_id.is_none());
    assert_eq!(detail.item.brief.producer, Producer::Direct);
    assert!(
        h.fx.paperclip.as_ref().unwrap().issue_requests().iter().all(|r| r.origin_key != format!("fleetix-hub:content:{}", direct.id)),
        "a direct brief must not file a Paperclip issue"
    );
    // The hub still owns publication for a direct brief.
    let g = h.produce(direct.id, 1).await;
    assert_eq!(g.state, GenerationState::Succeeded);
    h.select_all(direct.id).await;
    let timer = h.armed_release(direct.id, "fixture-mastodon").await;
    assert_eq!(h.fire(&timer).await.unwrap().intent.state, IntentState::Published);
}

#[tokio::test]
async fn operator_asks_the_assistant_for_a_reply_draft() {
    let Some(h) = harness().await else { return };
    let ev = InteractionIn {
        account_id: "fixture-mastodon".into(),
        external_thread_id: "t-reply".into(),
        external_id: "m-reply".into(),
        direction: Direction::Inbound,
        author: "@fan".into(),
        body: "Open this weekend?".into(),
        occurred_at: Utc::now(),
        permalink: Some("https://fixture.social/@fan/9".into()),
        raw: json!({}),
    };
    let r: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    let d = h.op.relationship(r.id).await.unwrap();
    // Only the operator drives assistant drafting; the public has no chat.
    let err = domain::engagement::draft_assistant_reply(&h.hub, &actor(Role::Agent, "agent:test"), r.id).await.unwrap_err();
    assert_eq!(err.code(), "forbidden");
    let draft = domain::engagement::draft_assistant_reply(&h.hub, &actor(Role::Operator, "operator:test"), r.id).await.unwrap();
    assert_eq!(draft.state, DraftState::InReview);
    assert_eq!(draft.author_kind, Owner::Agent);
    assert!(draft.author.starts_with("assistant:"), "{}", draft.author);
    assert_eq!(draft.owner_epoch, d.relationship.owner_epoch);
    assert_eq!(draft.in_reply_to, Some(d.interactions[0].id));
    assert!(!draft.body.trim().is_empty());
    // The operator approves; the channel sends the approved text.
    h.op.decide_draft(draft.id, &DraftDecisionIn::Approve).await.unwrap();
    h.tick().await;
    let sent = h.op.relationship(r.id).await.unwrap();
    assert_eq!(sent.drafts[0].state, DraftState::Sent);
    let replies = h.fx.publisher.as_ref().unwrap().reply_submissions();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].text, draft.body);
    // A human takeover stops assistant drafting.
    h.op.takeover(r.id).await.unwrap();
    let err = domain::engagement::draft_assistant_reply(&h.hub, &actor(Role::Operator, "operator:test"), r.id).await.unwrap_err();
    assert_eq!(err.code(), "human_owns_conversation");
}

#[tokio::test]
async fn humanize_preview_is_role_scoped_and_separate_from_auto_apply() {
    let Some(h) = harness().await else { return };
    let request = HumanizeInput {
        text: "  Thanks @fan! #Update https://example.org/  \n".into(),
        locked_facts: vec!["Thanks".into()],
        ..Default::default()
    };
    assert_eq!(code(h.procedure.post::<_, HumanizePreview>("/humanize", &request).await.unwrap_err()), "forbidden");
    let preview: HumanizePreview = h.agent.post("/humanize", &request).await.unwrap();
    assert!(preview.applied && preview.judge_verified);
    assert_eq!(preview.source_text, request.text);
    assert_ne!(preview.humanized_text, preview.source_text);
    assert_eq!(code(HubClient::new(&h.url, "invalid").post::<_, HumanizePreview>("/humanize", &request).await.unwrap_err()), "forbidden");
    let status: SystemStatus = h.op.get("/status").await.unwrap();
    assert!(status.integrations.iter().any(|i| i.name == "humanizer" && i.mode == AdapterMode::Fixture));
    assert!(!h.hub.config.humanizer_auto_apply);
}

struct TestHumanizer {
    result: domain::ports::PortResult<HumanizeOutput>,
}

#[async_trait::async_trait]
impl domain::ports::Humanizer for TestHumanizer {
    async fn humanize(&self, _: HumanizeInput) -> domain::ports::PortResult<HumanizeOutput> {
        self.result.clone()
    }
}

#[tokio::test]
async fn humanize_rejections_return_exact_original() {
    let Some(h) = harness().await else { return };
    let request = HumanizeInput { text: " \r\noriginal ✨ @fan\t".into(), max_chars: Some(15), ..Default::default() };
    let verified = HumanizeOutput {
        humanized_text: "😀 @fan".into(),
        paragraphs_processed: 1,
        retries_used: 0,
        fallback_paragraphs: vec![],
        judge_verified: true,
        paragraphs: None,
    };
    for (result, reason) in [
        (Ok(HumanizeOutput { judge_verified: false, ..verified.clone() }), "judge"),
        (Ok(HumanizeOutput { humanized_text: "😀".repeat(16), ..verified.clone() }), "max_chars"),
        (Ok(HumanizeOutput { fallback_paragraphs: vec![0], ..verified.clone() }), "fallback"),
        (Ok(HumanizeOutput { humanized_text: "Missing handle".into(), ..verified.clone() }), "locked fact"),
        (Err(domain::ports::PortError::Unreachable("internal backend details".into())), "unavailable"),
    ] {
        let hub = domain::Hub { humanizer: Arc::new(TestHumanizer { result }), ..h.hub.clone() };
        let preview = hub.humanize_draft(request.clone()).await;
        assert!(!preview.applied);
        assert_eq!(preview.source_text, request.text);
        assert_eq!(preview.humanized_text, request.text);
        assert!(preview.reason.unwrap().contains(reason));
    }
    let hub = domain::Hub { humanizer: Arc::new(TestHumanizer { result: Ok(verified) }), ..h.hub.clone() };
    let preview = hub.humanize_draft(HumanizeInput { max_chars: Some(6), ..request }).await;
    assert!(preview.applied, "the limit counts Unicode characters, not bytes");
}

#[tokio::test]
async fn humanize_assistant_only_changes_verified_opt_in_drafts() {
    let Some(h) = harness().await else { return };
    h.add_account("test-humanize", "fixture").await;
    let ev = InteractionIn {
        account_id: "test-humanize".into(),
        external_thread_id: "t-humanize".into(),
        external_id: "m-humanize".into(),
        direction: Direction::Inbound,
        author: "@fan".into(),
        body: "Still there?".into(),
        occurred_at: Utc::now(),
        permalink: None,
        raw: json!({}),
    };
    let r: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    let operator = actor(Role::Operator, "operator:test");
    let original = domain::engagement::draft_assistant_reply(&h.hub, &operator, r.id).await.unwrap();
    let config = Arc::new(domain::HubConfig { humanizer_auto_apply: true, ..(*h.hub.config).clone() });
    let hub = domain::Hub { config, ..h.hub.clone() };
    let rewritten = domain::engagement::draft_assistant_reply(&hub, &operator, r.id).await.unwrap();
    assert_eq!(rewritten.body, format!("Fixture rewrite: {}", original.body));
    assert_eq!(rewritten.state, DraftState::InReview);
    assert_eq!(rewritten.owner_epoch, original.owner_epoch);
    let unavailable = domain::Hub {
        humanizer: Arc::new(TestHumanizer { result: Err(domain::ports::PortError::Unreachable("offline".into())) }),
        ..hub.clone()
    };
    let unchanged = domain::engagement::draft_assistant_reply(&unavailable, &operator, r.id).await.unwrap();
    assert_eq!(unchanged.body, original.body);

    // The same epoch guard applies if ownership changes during the rewrite.
    struct GatedHumanizer(Arc<tokio::sync::Barrier>);
    #[async_trait::async_trait]
    impl domain::ports::Humanizer for GatedHumanizer {
        async fn humanize(&self, req: HumanizeInput) -> domain::ports::PortResult<HumanizeOutput> {
            self.0.wait().await;
            self.0.wait().await;
            domain::ports::Humanizer::humanize(&integrations::fixture::FixtureHumanizer, req).await
        }
    }
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let hub = domain::Hub { humanizer: Arc::new(GatedHumanizer(gate.clone())), ..hub };
    let drafting = tokio::spawn(async move { domain::engagement::draft_assistant_reply(&hub, &operator, r.id).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), gate.wait()).await.expect("the humanizer is rewriting");
    h.op.takeover(r.id).await.unwrap();
    h.op.release_to_agent(r.id).await.unwrap();
    gate.wait().await;
    assert_eq!(drafting.await.unwrap().unwrap_err().code(), "owner_changed");
    assert_eq!(h.op.relationship(r.id).await.unwrap().drafts.len(), 3);
}

#[tokio::test]
async fn soul_routes_recall_scoped_truth_and_check_aired_novelty() {
    let Some(h) = harness().await else { return };
    let op = actor(Role::Operator, "operator:test");
    let a = domain::canon::create_persona(&h.hub, &op, "Host A").await.unwrap().id;
    let b = domain::canon::create_persona(&h.hub, &op, "Host B").await.unwrap().id;
    let applied = domain::applied_migrations(&h.hub.db).await.unwrap();
    assert_eq!(&applied[..19], (1..=19).collect::<Vec<_>>());
    let memories = format!("/personas/{a}/memories");
    let pair: SoulMemory =
        h.op.post(&memories, &json!({"subjects":[b], "tier":"canon", "body":"The pact.", "keywords":["[Rain]"], "salience":0}))
            .await
            .unwrap();
    assert!(pair.subjects.contains(&a) && pair.subjects.contains(&b));
    let aired: SoulMemory =
        h.op.post(&memories, &json!({"tier":"aired", "body":"Aired rain hook", "embedding":[1,0], "salience":1})).await.unwrap();
    let sandbox: SoulMemory =
        h.op.post(&memories, &json!({"tier":"sandbox", "body":"Secret rain hook", "keywords":["rain"]})).await.unwrap();
    assert_eq!(
        code(h.agent.post::<_, SoulMemory>(&memories, &json!({"tier":"canon","body":"unauthorized"})).await.unwrap_err()),
        "forbidden"
    );
    let listed: Vec<SoulMemory> = h.op.get(&memories).await.unwrap();
    assert!(listed.iter().any(|m| m.id == pair.id));
    assert!(listed.iter().all(|m| m.id != sandbox.id));
    for id in [a, b] {
        let context: SoulContextOut =
            h.op.post(&format!("/personas/{id}/memories/retrieve"), &json!({"query":"Aired [RAIN] HOOK", "embedding":[1,0]}))
                .await
                .unwrap();
        assert_eq!(context.memories[0].memory.id, pair.id);
        assert!(context.memories[0].keyword_match);
        assert_eq!(context.memories.iter().any(|hit| hit.memory.id == aired.id), id == a);
        assert!(context.memories.iter().all(|hit| hit.memory.id != sandbox.id));
    }
    // Fan/thread memory is visible only when that relationship is supplied.
    let ev = InteractionIn {
        account_id: "fixture-mastodon".into(),
        external_thread_id: "t-soul-scope".into(),
        external_id: "m-soul-scope".into(),
        direction: Direction::Inbound,
        author: "@fan".into(),
        body: "Hello".into(),
        occurred_at: Utc::now(),
        permalink: None,
        raw: json!({}),
    };
    let rel: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    let host: Uuid =
        domain::sqlx::query_scalar("select persona_id from accounts where id = 'fixture-mastodon'").fetch_one(&h.hub.db).await.unwrap();
    let private: SoulMemory =
        h.op.post(
            &memories,
            &json!({
                "subjects":[host], "tier":"canon", "body":"Private rain memory", "relationship_id":rel.id
            }),
        )
        .await
        .unwrap();
    let url = format!("/personas/{a}/memories/retrieve");
    let context: SoulContextOut = h.op.post(&url, &json!({"query":"rain", "include_sandbox":true})).await.unwrap();
    assert!(context.memories.iter().any(|hit| hit.memory.id == sandbox.id));
    assert!(context.memories.iter().all(|hit| hit.memory.id != private.id));
    let context: SoulContextOut = h.op.post(&url, &json!({"query":"rain", "relationship_id":rel.id})).await.unwrap();
    assert!(context.memories.iter().any(|hit| hit.memory.id == private.id));

    let url = format!("/personas/{a}/novelty-check");
    let duplicate: NoveltyCheckOut = h.op.post(&url, &json!({"text":"New wording", "embedding":[2,0]})).await.unwrap();
    assert!(!duplicate.is_novel);
    assert_eq!(duplicate.closest_memory_id, Some(aired.id));
    let duplicate: NoveltyCheckOut = h.op.post(&url, &json!({"text":"Aired rain hook!", "embedding":[1,0,0]})).await.unwrap();
    assert_eq!(duplicate.max_similarity, 1.0);
    assert!(!duplicate.is_novel);
    let novel: NoveltyCheckOut = h.op.post(&url, &json!({"text":"The pact"})).await.unwrap();
    assert!(novel.is_novel);
    let global = domain::soul::check_hook_novelty(
        &h.hub,
        &op,
        None,
        NoveltyCheckIn { text: "Aired rain hook".into(), embedding: None, threshold: None },
    )
    .await
    .unwrap();
    assert_eq!(global.closest_memory_id, Some(aired.id));
}

#[derive(Default)]
struct SoulAssistant(std::sync::Mutex<Option<serde_json::Value>>);

#[async_trait::async_trait]
impl domain::ports::Assistant for SoulAssistant {
    async fn reply(
        &self,
        context: &serde_json::Value,
        _: &[domain::ports::AssistantTurn],
    ) -> domain::ports::PortResult<domain::ports::AssistantReply> {
        *self.0.lock().unwrap() = Some(context.clone());
        Ok(domain::ports::AssistantReply {
            body: "Original reply from Juniper Vale to @fan.".into(),
            canon_suggestion: None,
            model: "soul-test".into(),
        })
    }
}

struct SoulHumanizer {
    entered: tokio::sync::mpsc::UnboundedSender<domain::ports::HumanizeRequest>,
    gate: Option<Arc<tokio::sync::Notify>>,
}

#[async_trait::async_trait]
impl domain::ports::Humanizer for SoulHumanizer {
    async fn humanize(&self, _: HumanizeInput) -> domain::ports::PortResult<HumanizeOutput> {
        panic!("persona drafts must use the voiced path")
    }

    async fn humanize_with_voice(
        &self,
        request: &domain::ports::HumanizeRequest,
    ) -> domain::ports::PortResult<domain::ports::HumanizeResult> {
        self.entered.send(request.clone()).unwrap();
        if let Some(gate) = &self.gate {
            gate.notified().await;
        }
        Ok(HumanizeOutput {
            humanized_text: "Juniper Vale here. Good to hear from you, @fan.".into(),
            paragraphs_processed: 1,
            retries_used: 0,
            fallback_paragraphs: Vec::new(),
            judge_verified: true,
            paragraphs: None,
        })
    }
}

#[tokio::test]
async fn soul_reply_uses_written_voice_and_rechecks_the_epoch_after_humanizing() {
    let Some(h) = harness().await else { return };
    let ev = InteractionIn {
        account_id: "fixture-mastodon".into(),
        external_thread_id: "t-soul-voice".into(),
        external_id: "m-soul-voice".into(),
        direction: Direction::Inbound,
        author: "@fan".into(),
        body: "Is the Old Gate open?".into(),
        occurred_at: Utc::now(),
        permalink: None,
        raw: json!({}),
    };
    let rel: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    let persona_id: Uuid =
        domain::sqlx::query_scalar("select persona_id from accounts where id = 'fixture-mastodon'").fetch_one(&h.hub.db).await.unwrap();
    let memories = format!("/personas/{persona_id}/memories");
    let first: SoulMemory =
        h.op.post(
            &memories,
            &json!({
                "tier":"canon", "keywords":["old gate"], "body":"The gate opens at five.", "relationship_id":rel.id, "embedding":[1]
            }),
        )
        .await
        .unwrap();
    let _: SoulMemory =
        h.op.post(
            &memories,
            &json!({
                "tier":"sandbox", "keywords":["old gate"], "body":"The Secret Sandbox Gate.", "relationship_id":rel.id
            }),
        )
        .await
        .unwrap();
    let state_url = format!("/personas/{persona_id}/state");
    assert!(h.op.get::<Option<PersonaState>>(&state_url).await.unwrap().is_none());
    let state: PersonaState = h.op.put(&state_url, &json!({"state_day":"2026-11-24", "mood":"focused"})).await.unwrap();
    let latest: PersonaState =
        h.op.put(&state_url, &json!({"state_day":"2026-11-24", "mood":"wry", "obsessions":["hills"], "extra":{"shift":2}})).await.unwrap();
    assert_eq!(latest.id, state.id);
    let _: PersonaState = h.op.put(&state_url, &json!({"state_day":"2026-11-23", "mood":"resting"})).await.unwrap();
    assert_eq!(h.op.get::<Option<PersonaState>>(&state_url).await.unwrap(), Some(latest));

    let exemplars = format!("/personas/{persona_id}/exemplars");
    for line in [
        json!({"mode":"written", "draft":"Good afternoon", "rewrite":"Still windy, I see."}),
        json!({"mode":"written", "rewrite":"The kettle is on."}),
        json!({"mode":"spoken", "rewrite":"Mind the microphone."}),
    ] {
        let exemplar: VoiceExemplar = h.op.post(&exemplars, &line).await.unwrap();
        assert_eq!(exemplar.approved_by, "operator:operator");
    }
    let written: Vec<VoiceExemplar> = h.op.get(&format!("{exemplars}?mode=written")).await.unwrap();
    assert_eq!(written.len(), 2);
    assert!(written.iter().all(|e| e.mode == VoiceMode::Written));

    let config = Arc::new(domain::HubConfig { humanizer_auto_apply: true, ..(*h.hub.config).clone() });
    let assistant = Arc::new(SoulAssistant::default());
    let (entered, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let hub = domain::Hub {
        config,
        assistant: assistant.clone(),
        humanizer: Arc::new(SoulHumanizer { entered: entered.clone(), gate: None }),
        ..h.hub.clone()
    };
    let operator = actor(Role::Operator, "operator:test");
    let draft = domain::engagement::draft_assistant_reply(&hub, &operator, rel.id).await.unwrap();
    assert_eq!(draft.body, "Juniper Vale here. Good to hear from you, @fan.");
    let persisted = h.op.relationship(rel.id).await.unwrap();
    assert_eq!(persisted.drafts[0].body, draft.body);
    assert_eq!(draft.owner_epoch, persisted.relationship.owner_epoch);

    let context = assistant.0.lock().unwrap().take().unwrap();
    for key in ["task", "persona", "relationship", "thread"] {
        assert!(context.get(key).is_some());
    }
    assert_eq!(context["soul"]["state"]["mood"], "wry");
    assert_eq!(context["soul"]["memories"][0]["id"], json!(first.id));
    assert!(!context.to_string().contains("Secret Sandbox Gate"));
    assert!(!context.to_string().contains("Mind the microphone"));
    assert!(context["soul"]["memories"][0].get("embedding").is_none());
    let request = rx.try_recv().unwrap();
    assert_eq!(request.text, "Original reply from Juniper Vale to @fan.");
    assert_eq!(request.locked_facts, ["@fan", "Juniper Vale"]);
    let voice = request.voice.unwrap();
    assert_eq!(voice.mode, VoiceMode::Written);
    assert_eq!(voice.avoid, ["Hype words", "Unverified claims"]);
    assert_eq!(voice.exemplars.len(), 1);
    assert_eq!(voice.exemplars[0].draft, "Good afternoon");
    assert_eq!(voice.exemplars[0].rewrite, "Still windy, I see.");
    assert!(voice.reference_lines.contains(&"The kettle is on.".into()));

    let gate = Arc::new(tokio::sync::Notify::new());
    let hub = domain::Hub { humanizer: Arc::new(SoulHumanizer { entered, gate: Some(gate.clone()) }), ..hub };
    let drafting = tokio::spawn(async move { domain::engagement::draft_assistant_reply(&hub, &operator, rel.id).await });
    tokio::time::timeout(Duration::from_secs(5), rx.recv()).await.unwrap().expect("humanizer entered");
    h.op.takeover(rel.id).await.unwrap();
    h.op.release_to_agent(rel.id).await.unwrap();
    gate.notify_one();
    assert_eq!(drafting.await.unwrap().unwrap_err().code(), "owner_changed");
    assert_eq!(h.op.relationship(rel.id).await.unwrap().drafts.len(), 1);
}

/// An assistant that only answers once the test releases it, so ownership can
/// move while a draft is being written.
struct GatedAssistant {
    entered: tokio::sync::mpsc::UnboundedSender<()>,
    gate: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl domain::ports::Assistant for GatedAssistant {
    async fn reply(
        &self,
        _: &serde_json::Value,
        _: &[domain::ports::AssistantTurn],
    ) -> domain::ports::PortResult<domain::ports::AssistantReply> {
        let _ = self.entered.send(());
        self.gate.notified().await;
        Ok(domain::ports::AssistantReply { body: "A draft from the old epoch".into(), canon_suggestion: None, model: "gated".into() })
    }
}

#[tokio::test]
async fn takeover_and_release_during_assistant_drafting_fails_with_owner_changed() {
    let Some(h) = harness().await else { return };
    let ev = InteractionIn {
        account_id: "fixture-mastodon".into(),
        external_thread_id: "t-churn".into(),
        external_id: "m-churn".into(),
        direction: Direction::Inbound,
        author: "@fan".into(),
        body: "Still there?".into(),
        occurred_at: Utc::now(),
        permalink: None,
        raw: json!({}),
    };
    let r: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    let (entered, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
    let gate = Arc::new(tokio::sync::Notify::new());
    let hub = domain::Hub { assistant: Arc::new(GatedAssistant { entered, gate: gate.clone() }), ..h.hub.clone() };
    let operator = actor(Role::Operator, "operator:test");
    let rel_id = r.id;
    let drafting = tokio::spawn(async move { domain::engagement::draft_assistant_reply(&hub, &operator, rel_id).await });
    entered_rx.recv().await.expect("the assistant is writing");
    // Epoch 1 → 2 → 3: the agent owns the conversation again, but not the
    // epoch the draft started under.
    h.op.takeover(r.id).await.unwrap();
    h.op.release_to_agent(r.id).await.unwrap();
    gate.notify_one();
    let err = drafting.await.unwrap().unwrap_err();
    assert_eq!(err.code(), "owner_changed");
    assert!(h.op.relationship(r.id).await.unwrap().drafts.is_empty(), "no draft is stamped with the new epoch");
}

#[tokio::test]
async fn a_reply_goes_through_the_accounts_registered_channel() {
    let Some(h) = harness().await else { return };
    h.add_account("test-reply", "plinth").await;
    let ev = InteractionIn {
        account_id: "test-reply".into(),
        external_thread_id: "t-channel".into(),
        external_id: "m-channel".into(),
        direction: Direction::Inbound,
        author: "@fan".into(),
        body: "Any news?".into(),
        occurred_at: Utc::now(),
        permalink: None,
        raw: json!({}),
    };
    let r: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    let d = h.op.relationship(r.id).await.unwrap();
    let draft = h
        .agent
        .draft_reply(
            r.id,
            &DraftReplyIn { in_reply_to: Some(d.interactions[0].id), body: "Soon!".into(), owner_epoch: d.relationship.owner_epoch },
        )
        .await
        .unwrap();
    h.op.decide_draft(draft.id, &DraftDecisionIn::Approve).await.unwrap();
    // Only this test's hub knows the `plinth` channel; the server keeps the
    // built-in one.
    let channel = Arc::new(FixturePublisher::default());
    let mut channels = (*h.hub.channels).clone();
    channels.insert("plinth".into(), channel.clone() as Arc<dyn domain::ports::Publisher>);
    let hub = domain::Hub { channels: Arc::new(channels), ..h.hub.clone() };
    let out = domain::engagement::deliver_reply(&hub, draft.id).await.unwrap();
    assert_eq!(out, domain::engagement::ReplyDelivery::Sent);
    let replies = channel.reply_submissions();
    assert_eq!(replies.len(), 1, "the account's registered channel carried the reply");
    assert_eq!(replies[0].idempotency_key, format!("ihub-reply-{}", draft.id));
    assert_eq!(replies[0].account_id, "test-reply");
    assert_eq!(replies[0].in_reply_to.as_deref(), Some("m-channel"));
    assert!(h.fx.publisher.as_ref().unwrap().reply_submissions().is_empty(), "the built-in publisher was not used");
}

#[tokio::test]
async fn a_reply_on_an_unregistered_transport_fails_closed() {
    let Some(h) = harness().await else { return };
    h.add_account("test-orphan-reply", "nowhere").await;
    let ev = InteractionIn {
        account_id: "test-orphan-reply".into(),
        external_thread_id: "t-orphan".into(),
        external_id: "m-orphan".into(),
        direction: Direction::Inbound,
        author: "@fan".into(),
        body: "Hello?".into(),
        occurred_at: Utc::now(),
        permalink: None,
        raw: json!({}),
    };
    let r: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    let draft = h.agent.draft_reply(r.id, &DraftReplyIn { in_reply_to: None, body: "Hello!".into(), owner_epoch: 1 }).await.unwrap();
    h.op.decide_draft(draft.id, &DraftDecisionIn::Approve).await.unwrap();
    match domain::engagement::deliver_reply(&h.hub, draft.id).await.unwrap() {
        domain::engagement::ReplyDelivery::Failed(message) => {
            assert!(message.contains("transport_unavailable"), "{message}")
        }
        other => panic!("a missing channel must fail the reply, got {other:?}"),
    }
    let d = h.op.relationship(r.id).await.unwrap();
    assert_eq!(d.drafts.iter().find(|x| x.id == draft.id).unwrap().state, DraftState::Rejected);
    assert!(h.fx.publisher.as_ref().unwrap().reply_submissions().is_empty(), "there is no fallback to the built-in publisher");
}

#[tokio::test]
async fn pipeline_generation_succeeds_only_when_every_manifest_artifact_is_uploaded() {
    let Some(h) = harness().await else { return };
    let item = h.brief(None).await;
    let wf = h.workflow("pipeline-svg").await;
    let g =
        h.op.generate(item.id, &GenerateIn { workflow_id: wf.id, inputs: json!({ "prompt": "a kiln at dusk" }), variants: 1 })
            .await
            .unwrap();
    assert_eq!(g.state, GenerationState::Requested);
    assert!(
        g.attempts.iter().any(|a| a.kind == AttemptKind::PipelineRun),
        "the pipeline attempt is recorded before submission: {:?}",
        g.attempts
    );
    h.tick().await; // admission (no target engine) → submit through the fixture pipeline
    let mut state = g.state;
    for _ in 0..200 {
        state = h.generation(item.id, g.id).await.state;
        if state == GenerationState::Succeeded {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(state, GenerationState::Succeeded);
    let detail = h.op.content_detail(item.id).await.unwrap();
    assert_eq!(detail.item.state, ContentState::Selecting);
    assert_eq!(detail.assets.iter().filter(|a| a.state == AssetState::Ready).count(), 2, "both manifest artifacts are durable");
    let missing: i64 =
        domain::sqlx::query_scalar("select count(*) from generation_artifacts where generation_request_id = $1 and asset_id is null")
            .bind(g.id)
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
    assert_eq!(missing, 0, "every manifest row is linked to its uploaded asset");

    // The recorded hash is authoritative: bytes that do not match are refused.
    let upload = |source: &str, sha: String, body: &'static str| {
        let url = format!("{}/v1/generations/{}/artifacts", h.url, g.id);
        reqwest::Client::new()
            .post(url)
            .bearer_auth("pr")
            .header("x-artifact-source", source)
            .header("content-type", "text/plain")
            .header("x-sha256", sha)
            .body(body)
    };
    let resp = upload("render", "0".repeat(64), "not the recorded bytes").send().await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY, "a hash mismatch is rejected");
    assert_eq!(resp.json::<ApiError>().await.unwrap().code, "artifact_hash_mismatch");
    // Bytes that hash correctly but contradict the recorded artifact are a
    // state conflict.
    let other = domain::hash::sha256_hex(b"a different render");
    let resp = upload("render", other, "a different render").send().await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);
    assert_eq!(resp.json::<ApiError>().await.unwrap().code, "artifact_hash_mismatch");
    // A source outside the recorded manifest cannot be added after completion.
    let sha = domain::hash::sha256_hex(b"late extra output");
    let resp = upload("extra", sha, "late extra output").send().await.unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);
    assert_eq!(resp.json::<ApiError>().await.unwrap().code, "artifact_not_in_manifest");

    // The route takes bodies well past the router's 2 MiB JSON limit: the
    // bytes reach the handler (422 here), not a 413 from the extractor.
    let big = "x".repeat(3 * 1024 * 1024);
    let resp = reqwest::Client::new()
        .post(format!("{}/v1/generations/{}/artifacts", h.url, g.id))
        .bearer_auth("pr")
        .header("x-artifact-source", "render")
        .header("x-sha256", "0".repeat(64))
        .body(big)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY, "the artifact route raises the body limit");

    // A queued pipeline generation cancels without ever starting the pipeline.
    let pending =
        h.op.generate(item.id, &GenerateIn { workflow_id: wf.id, inputs: json!({ "prompt": "second take" }), variants: 1 }).await.unwrap();
    let out = h.op.cancel_generation(pending.id).await.unwrap();
    assert_eq!(out.state, GenerationState::Cancelled);
    assert!(out.actions.iter().any(|a| a.contains("never submitted")), "{:?}", out.actions);
    h.tick().await;
    assert_eq!(h.generation(item.id, pending.id).await.state, GenerationState::Cancelled, "the dropped command never starts");
    h.server.abort();
}

// ── Pipeline terminal semantics ──────────────────────────────────────────────
//
// A generation succeeds only when a terminal manifest is recorded *and* every
// manifest artifact is uploaded with a matching digest. These tests drive the
// receipt/upload protocol by hand (`manual_pipeline`), so each half of the
// rule is exercised on its own.

impl H {
    /// Record the submission and nothing else: no uploads, no receipt.
    fn manual_pipeline(&self) {
        self.fx.windmill.as_ref().unwrap().manual_pipeline.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    async fn pipeline(&self, item: Uuid) -> GenerationRequest {
        let wf = self.workflow("pipeline-svg").await;
        self.op
            .generate(item, &GenerateIn { workflow_id: wf.id, inputs: json!({ "prompt": "a kiln at dusk" }), variants: 1 })
            .await
            .unwrap()
    }

    async fn pipeline_receipt(&self, id: Uuid, status: JobStatus, artifacts: Vec<ArtifactRef>) -> Result<GenerationRequest, ClientError> {
        self.procedure
            .post(
                &format!("/generations/{id}/receipts"),
                &ReceiptIn {
                    kind: AttemptKind::PipelineRun,
                    external_id: "fixture-run".into(),
                    parent_external_id: None,
                    engine_instance_id: None,
                    status: Some(status),
                    artifacts,
                    raw: json!({ "test": true }),
                },
            )
            .await
    }

    /// Raw body upload with the procedure token, as the pipeline posts it.
    async fn upload(&self, id: Uuid, source: &str, mime: &str, sha256: &str, bytes: &[u8]) -> reqwest::Response {
        reqwest::Client::new()
            .post(format!("{}/v1/generations/{id}/artifacts", self.url))
            .bearer_auth("pr")
            .header("x-artifact-source", source)
            .header("content-type", mime)
            .header("x-sha256", sha256)
            .body(bytes.to_vec())
            .send()
            .await
            .unwrap()
    }

    async fn attempt(&self, content: Uuid, id: Uuid) -> ExecutionAttempt {
        self.generation(content, id).await.attempts.into_iter().find(|a| a.kind == AttemptKind::PipelineRun).unwrap()
    }

    async fn attempt_raw(&self, id: Uuid) -> serde_json::Value {
        domain::sqlx::query_scalar("select raw from execution_attempts where generation_request_id = $1 and kind = 'pipeline_run'")
            .bind(id)
            .fetch_one(&self.hub.db)
            .await
            .unwrap()
    }

    async fn unlinked(&self, id: Uuid) -> i64 {
        domain::sqlx::query_scalar("select count(*) from generation_artifacts where generation_request_id = $1 and asset_id is null")
            .bind(id)
            .fetch_one(&self.hub.db)
            .await
            .unwrap()
    }
}

/// A manifest with no upload can no longer complete by marking the run
/// terminal; it fails at the deadline and names what never arrived.
#[tokio::test]
async fn a_manifest_without_uploads_fails_the_generation_at_the_deadline() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    h.tick().await; // submission only
    let render = b"a render that never arrives";
    let caption = b"a caption that never arrives";
    let manifest = vec![
        ArtifactRef {
            source: "render".into(),
            sha256: domain::hash::sha256_hex(render),
            mime: "image/svg+xml".into(),
            size: render.len() as u64,
        },
        ArtifactRef {
            source: "caption".into(),
            sha256: domain::hash::sha256_hex(caption),
            mime: "text/plain".into(),
            size: caption.len() as u64,
        },
    ];
    let recorded = h.pipeline_receipt(g.id, JobStatus::Succeeded, manifest).await.unwrap();
    assert_eq!(recorded.state, GenerationState::Running, "a manifest alone does not complete the generation");
    assert_eq!(h.attempt(item.id, g.id).await.state, AttemptState::Running, "the attempt stays open for its uploads");

    // Age the recorded manifest past the upload deadline.
    domain::sqlx::query(
        "update execution_attempts set raw = raw || '{\"manifest_at\": 0}'::jsonb
          where generation_request_id = $1 and kind = 'pipeline_run'",
    )
    .bind(g.id)
    .execute(&h.hub.db)
    .await
    .unwrap();
    h.tick().await;
    let overdue = h.generation(item.id, g.id).await;
    assert_eq!(overdue.state, GenerationState::Failed, "missing uploads fail the generation");
    let attempt = h.attempt(item.id, g.id).await;
    assert_eq!(attempt.state, AttemptState::Failed);
    assert_eq!(attempt.progress["missing"], json!(["caption", "render"]), "the failure names the missing sources");
    h.server.abort();
}

/// Cancelling while an upload is missing must end the request now, not wait for
/// the deadline or succeed because the run is marked terminal.
#[tokio::test]
async fn cancelling_while_an_upload_is_missing_ends_the_generation() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    h.tick().await;
    let bytes = b"cancelled before upload";
    let manifest = vec![ArtifactRef {
        source: "render".into(),
        sha256: domain::hash::sha256_hex(bytes),
        mime: "image/svg+xml".into(),
        size: bytes.len() as u64,
    }];
    h.pipeline_receipt(g.id, JobStatus::Succeeded, manifest).await.unwrap();
    assert_eq!(h.generation(item.id, g.id).await.state, GenerationState::Running);

    let out = h.op.cancel_generation(g.id).await.unwrap();
    assert_eq!(out.state, GenerationState::Cancelled, "{:?}", out.actions);
    h.tick().await;
    let cancelled = h.generation(item.id, g.id).await;
    assert_eq!(cancelled.state, GenerationState::Cancelled, "the deadline must not revive a cancelled request");
    assert_eq!(h.attempt(item.id, g.id).await.state, AttemptState::Cancelled);
    h.server.abort();
}

/// `ReceiptIn::artifacts` defaults to empty, so a succeeded receipt without a
/// manifest would otherwise complete an empty generation.
#[tokio::test]
async fn a_succeeded_receipt_without_a_manifest_is_rejected() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    h.tick().await;
    let err = h.pipeline_receipt(g.id, JobStatus::Succeeded, Vec::new()).await.unwrap_err();
    assert_eq!(code(err), "manifest_required");
    let after = h.generation(item.id, g.id).await;
    assert_ne!(after.state, GenerationState::Succeeded, "an empty generation is not a success");
    assert_ne!(h.attempt(item.id, g.id).await.state, AttemptState::Succeeded);
    h.server.abort();
}

/// A digest is normalized before storage, so the upload that names the same
/// bytes in lowercase links instead of silently matching no row.
#[tokio::test]
async fn an_uppercase_manifest_digest_is_normalized_and_the_upload_links() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    h.tick().await;
    let bytes = b"render bytes with an uppercase manifest digest";
    let lower = domain::hash::sha256_hex(bytes);
    let manifest =
        vec![ArtifactRef { source: "render".into(), sha256: lower.to_uppercase(), mime: "image/svg+xml".into(), size: bytes.len() as u64 }];
    assert_eq!(h.pipeline_receipt(g.id, JobStatus::Succeeded, manifest).await.unwrap().state, GenerationState::Running);
    let stored: String =
        domain::sqlx::query_scalar("select sha256 from generation_artifacts where generation_request_id = $1 and source = 'render'")
            .bind(g.id)
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
    assert_eq!(stored, lower, "a digest is stored canonical");

    let resp = h.upload(g.id, "render", "image/svg+xml", &lower, bytes).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "{}", resp.text().await.unwrap_or_default());
    assert_eq!(h.unlinked(g.id).await, 0, "the upload links to its manifest row");
    assert_eq!(h.generation(item.id, g.id).await.state, GenerationState::Succeeded);
    let resp = h.upload(g.id, "render", "text/plain", &lower, bytes).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "{}", resp.text().await.unwrap_or_default());
    let asset = h.op.content_detail(item.id).await.unwrap().assets.remove(0);
    let (mime, downloaded) = h.procedure.get_bytes(&format!("/assets/{}/content", asset.id)).await.unwrap();
    assert_eq!(mime, "image/svg+xml");
    assert_eq!(downloaded, bytes);
    h.server.abort();
}

/// A failed run ends the request immediately; the generation state is derived
/// from the attempt, not left at its pre-receipt value.
#[tokio::test]
async fn a_failed_receipt_fails_the_generation_immediately() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    h.tick().await;
    let failed = h.pipeline_receipt(g.id, JobStatus::Failed, Vec::new()).await.unwrap();
    assert_eq!(failed.state, GenerationState::Failed, "a failed run ends the request");
    assert_eq!(h.attempt(item.id, g.id).await.state, AttemptState::Failed);
    h.server.abort();
}

/// A deferral is a succeeded job that did no work. The run is not replaced:
/// the attempt fails with the reason, the generation fails, and the operator
/// re-requests.
#[tokio::test]
async fn a_deferred_run_fails_the_generation() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline(); // no uploads or receipt: the status read decides
    h.fx.windmill.as_ref().unwrap().defer_next_status.store(true, std::sync::atomic::Ordering::SeqCst);
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    h.tick().await; // submit, then the first status read reports the deferral

    let failed = h.generation(item.id, g.id).await;
    assert_eq!(failed.state, GenerationState::Failed, "a deferred run ends the request");
    let attempt = h.attempt(item.id, g.id).await;
    assert_eq!(attempt.state, AttemptState::Failed);
    assert!(
        attempt.progress["error"].as_str().unwrap_or_default().contains("deferred"),
        "the failure names the deferral: {:?}",
        attempt.progress
    );
    let raw = h.attempt_raw(g.id).await;
    assert_eq!(raw["deferred"], json!("GPU busy (fixture)"), "the reason is kept on the attempt");
    let deferrals: i64 =
        domain::sqlx::query_scalar("select count(*) from audit_log where action = 'generation.pipeline_deferred' and subject_id = $1")
            .bind(g.id.to_string())
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
    assert_eq!(deferrals, 1, "the deferral is audited once");
    // Nothing resubmits: one attempt, one delivered outbox row.
    let attempts: i64 =
        domain::sqlx::query_scalar("select count(*) from execution_attempts where generation_request_id = $1 and kind = 'pipeline_run'")
            .bind(g.id)
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
    assert_eq!(attempts, 1, "a deferral never queues a replacement run");
    let rows: i64 =
        domain::sqlx::query_scalar("select count(*) from outbox where topic = 'pipeline_run'").fetch_one(&h.hub.db).await.unwrap();
    assert_eq!(rows, 1, "no successor submission row exists");
    h.server.abort();
}

/// A claimed submission whose run handle never arrived must never be submitted
/// again: the process may have died after the backend accepted the first one.
#[tokio::test]
async fn a_claimed_submission_without_a_run_is_not_resubmitted() {
    let Some(h) = harness().await else { return };
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    // Simulate a crash between the committed claim and the recorded handle.
    domain::sqlx::query(
        "update execution_attempts set raw = raw || jsonb_build_object('submit_started_at', now())
          where generation_request_id = $1 and kind = 'pipeline_run'",
    )
    .bind(g.id)
    .execute(&h.hub.db)
    .await
    .unwrap();
    h.tick().await;

    let after = h.generation(item.id, g.id).await;
    assert_eq!(after.state, GenerationState::Failed, "an unknown submission ends the request");
    let attempt = h.attempt(item.id, g.id).await;
    assert_eq!(attempt.state, AttemptState::Failed);
    assert!(attempt.progress["error"].as_str().unwrap_or_default().contains("submission outcome unknown"), "{:?}", attempt.progress);
    let raw = h.attempt_raw(g.id).await;
    assert!(raw.get("run").is_none(), "no second run was adopted: {raw}");
    let (state, attempts): (String, i32) = domain::sqlx::query_as("select state, attempts from outbox where idempotency_key = $1")
        .bind(format!("generation:{}", g.id))
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    assert_eq!(state, "dead", "the submission row is dead-lettered, not retried");
    assert_eq!(attempts, 1, "one delivery observed the claim and stopped");
    h.server.abort();
}

/// The crash window is recoverable: the claim is committed, the handle is not,
/// and the backend still knows the run. The delivery adopts it and never
/// submits the work a second time.
#[tokio::test]
async fn a_claimed_submission_adopts_the_run_the_backend_knows() {
    let Some(h) = harness().await else { return };
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    // A crash between the committed claim and the record, with the run started.
    domain::sqlx::query(
        "update execution_attempts set raw = raw || jsonb_build_object('submit_started_at', now())
          where generation_request_id = $1 and kind = 'pipeline_run'",
    )
    .bind(g.id)
    .execute(&h.hub.db)
    .await
    .unwrap();
    h.fx.windmill.as_ref().unwrap().adopt_on_find.store(true, std::sync::atomic::Ordering::SeqCst);
    h.tick().await;

    let raw = h.attempt_raw(g.id).await;
    let adopted = raw["run"]["external_id"].as_str().unwrap_or_default();
    assert_eq!(adopted, format!("adopted-generation:{}:pipeline", g.id), "the found run is adopted: {raw}");
    assert!(matches!(h.generation(item.id, g.id).await.state, GenerationState::Dispatched | GenerationState::Running));
    assert_eq!(h.attempt(item.id, g.id).await.state, AttemptState::Queued, "the adopted run is followed");
    assert_eq!(h.fx.windmill.as_ref().unwrap().submits.load(std::sync::atomic::Ordering::SeqCst), 0, "never submitted again");
    h.server.abort();
}

/// A lookup that fails proves nothing either way: the claim and the run both
/// survive, and a later delivery adopts instead of resubmitting.
#[tokio::test]
async fn a_claim_lookup_outage_keeps_the_claim_and_adopts_later() {
    let Some(h) = harness().await else { return };
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    domain::sqlx::query(
        "update execution_attempts set raw = raw || jsonb_build_object('submit_started_at', now())
          where generation_request_id = $1 and kind = 'pipeline_run'",
    )
    .bind(g.id)
    .execute(&h.hub.db)
    .await
    .unwrap();
    let windmill = h.fx.windmill.as_ref().unwrap();
    // An outage longer than the whole delivery budget (12 attempts) must not
    // dead-letter the claim: lookups defer, they do not spend retries.
    let outages: usize = 15;
    windmill.find_outages.store(outages, std::sync::atomic::Ordering::SeqCst);
    windmill.adopt_on_find.store(true, std::sync::atomic::Ordering::SeqCst);
    for _ in 0..outages {
        domain::sqlx::query("update outbox set next_attempt_at = now() where idempotency_key = $1")
            .bind(format!("generation:{}", g.id))
            .execute(&h.hub.db)
            .await
            .unwrap();
        h.tick().await;
    }

    let raw = h.attempt_raw(g.id).await;
    assert!(raw.get("run").is_none(), "an outage invents no handle: {raw}");
    assert!(raw.get("submit_started_at").is_some(), "the claim stays: {raw}");
    assert_ne!(h.attempt(item.id, g.id).await.state, AttemptState::Failed, "an outage is not a submission outcome");
    let (state, attempts): (String, i32) = domain::sqlx::query_as("select state, attempts from outbox where idempotency_key = $1")
        .bind(format!("generation:{}", g.id))
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    assert_eq!((state.as_str(), attempts), ("pending", 0), "a deferred lookup spends no delivery attempt");

    // The next delivery reaches the backend: the run is adopted, not resubmitted.
    domain::sqlx::query("update outbox set next_attempt_at = now() where idempotency_key = $1")
        .bind(format!("generation:{}", g.id))
        .execute(&h.hub.db)
        .await
        .unwrap();
    h.tick().await;
    let raw = h.attempt_raw(g.id).await;
    let adopted = format!("adopted-generation:{}:pipeline", g.id);
    assert_eq!(raw["run"]["external_id"].as_str(), Some(adopted.as_str()), "{raw}");
    assert_eq!(h.fx.windmill.as_ref().unwrap().submits.load(std::sync::atomic::Ordering::SeqCst), 0, "never submitted again");
    h.server.abort();
}

/// A worker downloads its stage inputs by asset id: the `procedure` role may
/// read asset bytes, and no other read widens.
#[tokio::test]
async fn a_procedure_may_download_asset_bytes_and_nothing_else() {
    let Some(h) = harness().await else { return };
    let item = h.brief(None).await;
    let g = h.produce(item.id, 1).await;
    assert_eq!(g.state, GenerationState::Succeeded);
    let asset = h.op.content_detail(item.id).await.unwrap().assets.remove(0);

    let (mime, bytes) = h.procedure.get_bytes(&format!("/assets/{}/content", asset.id)).await.unwrap();
    assert_eq!(mime, asset.mime);
    assert_eq!(domain::hash::sha256_hex(&bytes), asset.sha256, "the worker can verify what it downloaded");
    tokio::fs::write(h.assets.join(format!("sha256/{}/{}", &asset.sha256[..2], asset.sha256)), b"corrupt").await.unwrap();
    let response = reqwest::Client::new().get(format!("{}/v1/assets/{}/content", h.url, asset.id)).bearer_auth("pr").send().await.unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(response.json::<ApiError>().await.unwrap().code, "internal");

    let denied = h.procedure.get::<Vec<ContentItem>>("/content").await.unwrap_err();
    assert!(matches!(denied, ClientError::Api { status: 403, .. }), "a procedure still cannot read content: {denied}");
    let denied = h.procedure.assets().await.unwrap_err();
    assert!(matches!(denied, ClientError::Api { status: 403, .. }), "asset listings are not widened either: {denied}");
    h.server.abort();
}

/// Cancelling while the backend has accepted a run but the hub has not
/// recorded its handle must stop that run, never adopt it as live.
#[tokio::test]
async fn cancelling_while_a_submission_is_in_flight_stops_the_run() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline(); // the fixture run stays pending until cancelled
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    let payload: serde_json::Value = domain::sqlx::query_scalar("select payload from outbox where idempotency_key = $1")
        .bind(format!("generation:{}", g.id))
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    let job: domain::production::PipelineJob = serde_json::from_value(payload).unwrap();

    let windmill = h.fx.windmill.as_ref().unwrap().clone();
    windmill.pause_submit.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = windmill.submit_started.notified();
    let hub = h.hub.clone();
    let delivery = tokio::spawn(async move { domain::production::deliver_pipeline(&hub, &job).await });
    tokio::time::timeout(Duration::from_secs(5), started).await.expect("the submission reached the backend");

    let out = h.op.cancel_generation(g.id).await.unwrap();
    assert_eq!(out.state, GenerationState::Cancelled);
    windmill.submit_release.notify_one();
    delivery.await.unwrap().unwrap();

    let attempt = h.attempt(item.id, g.id).await;
    assert_eq!(attempt.state, AttemptState::Cancelled);
    let raw = h.attempt_raw(g.id).await;
    assert!(raw.get("run").is_none(), "a cancelled attempt never adopts the run as live: {raw}");
    let run_id = raw["cancelled_run"]["external_id"].as_str().expect("the stopped handle is recorded");
    let run = domain::ports::PipelineRun { external_id: run_id.into(), raw: json!({}) };
    let status = h.hub.pipelines.get("fixture.svg").unwrap().status(&run).await.unwrap();
    assert_eq!(status, domain::ports::PipelineStatus::Cancelled, "the backend run was stopped");
    assert_eq!(h.generation(item.id, g.id).await.state, GenerationState::Cancelled);
    h.server.abort();
}

/// The terminal manifest is the generation's exact source set: a pre-upload it
/// omits and a replay that is a subset or superset are all conflicts.
#[tokio::test]
async fn a_manifest_must_match_the_uploaded_source_set() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;

    // A pre-upload the manifest does not name contradicts the run.
    let g = h.pipeline(item.id).await;
    h.tick().await;
    let extra = b"an output the manifest forgot";
    let resp = h.upload(g.id, "extra", "text/plain", &domain::hash::sha256_hex(extra), extra).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK, "{}", resp.text().await.unwrap_or_default());
    let render = b"the only recorded render";
    let manifest = vec![ArtifactRef {
        source: "render".into(),
        sha256: domain::hash::sha256_hex(render),
        mime: "image/svg+xml".into(),
        size: render.len() as u64,
    }];
    let err = h.pipeline_receipt(g.id, JobStatus::Succeeded, manifest).await.unwrap_err();
    assert_eq!(code(err), "manifest_conflict");
    assert_eq!(h.generation(item.id, g.id).await.state, GenerationState::Failed, "the contradiction ends the run");

    // A recorded manifest only accepts an exact replay.
    let g2 = h.pipeline(item.id).await;
    h.tick().await;
    let caption = b"a caption";
    let full = vec![
        ArtifactRef {
            source: "render".into(),
            sha256: domain::hash::sha256_hex(render),
            mime: "image/svg+xml".into(),
            size: render.len() as u64,
        },
        ArtifactRef {
            source: "caption".into(),
            sha256: domain::hash::sha256_hex(caption),
            mime: "text/plain".into(),
            size: caption.len() as u64,
        },
    ];
    assert_eq!(h.pipeline_receipt(g2.id, JobStatus::Succeeded, full.clone()).await.unwrap().state, GenerationState::Running);
    let err = h.pipeline_receipt(g2.id, JobStatus::Succeeded, vec![full[0].clone()]).await.unwrap_err();
    assert_eq!(code(err), "manifest_conflict", "a subset replay is a conflict");
    let mut superset = full.clone();
    superset.push(ArtifactRef { source: "late".into(), sha256: domain::hash::sha256_hex(b"late"), mime: "text/plain".into(), size: 4 });
    let err = h.pipeline_receipt(g2.id, JobStatus::Succeeded, superset).await.unwrap_err();
    assert_eq!(code(err), "manifest_conflict", "a superset replay is a conflict");
    assert_eq!(h.generation(item.id, g2.id).await.state, GenerationState::Running, "the recorded manifest stands");
    h.server.abort();
}

/// Wait until one query is blocked on the `generation_requests` row, so a test
/// can interleave a cancel and a refresh deterministically.
async fn wait_for_generation_row_wait(hub: &domain::Hub) {
    for _ in 0..400 {
        let blocked: i64 = domain::sqlx::query_scalar(
            "select count(*) from pg_stat_activity
              where state = 'active' and wait_event_type = 'Lock' and query like '%generation_requests%'",
        )
        .fetch_one(&hub.db)
        .await
        .unwrap();
        if blocked > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the refresh never waited for the generation row lock");
}

/// A refresh that read an open attempt must not revive a request a cancel just
/// ended: the attempts and the current state are read under the generation row
/// lock, and a terminal generation is final.
#[tokio::test]
async fn a_stale_refresh_cannot_revive_a_cancelled_generation() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    // Deliver the submission only: the request is `dispatched` with a queued
    // attempt, before any status read moved it to `running`.
    let payload: serde_json::Value = domain::sqlx::query_scalar("select payload from outbox where idempotency_key = $1")
        .bind(format!("generation:{}", g.id))
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    let job: domain::production::PipelineJob = serde_json::from_value(payload).unwrap();
    assert_eq!(domain::production::deliver_pipeline(&h.hub, &job).await.unwrap(), domain::production::PipelineDelivery::Done);
    assert_eq!(h.generation(item.id, g.id).await.state, GenerationState::Dispatched);
    assert_eq!(h.attempt(item.id, g.id).await.state, AttemptState::Queued);

    // The cancel writes its attempt and request while the request row is still
    // locked; a refresh that read the attempt before this point derives
    // `running` and (pre-fix) overwrote the cancelled request.
    let mut cancel = h.hub.db.begin().await.unwrap();
    domain::sqlx::query("update generation_requests set state = 'cancelled' where id = $1").bind(g.id).execute(&mut *cancel).await.unwrap();
    domain::sqlx::query("update execution_attempts set state = 'cancelled' where generation_request_id = $1 and kind = 'pipeline_run'")
        .bind(g.id)
        .execute(&mut *cancel)
        .await
        .unwrap();
    let hub = h.hub.clone();
    let refresh = tokio::spawn(async move { domain::production::refresh_generation_state(&hub, g.id).await });
    tokio::time::timeout(Duration::from_secs(10), wait_for_generation_row_wait(&h.hub))
        .await
        .expect("the refresh reaches the generation lock");
    cancel.commit().await.unwrap();
    refresh.await.unwrap().unwrap();

    assert_eq!(
        h.generation(item.id, g.id).await.state,
        GenerationState::Cancelled,
        "a refresh must not derive a state from attempts read before the cancel committed"
    );
    assert_eq!(h.attempt(item.id, g.id).await.state, AttemptState::Cancelled);
    h.server.abort();
}

/// The attempt write and the derived request state share a transaction, but a
/// crash between any two writes is still possible: the reconcile pass re-derives
/// every pipeline generation whose attempts all ended.
#[tokio::test]
async fn a_terminal_pipeline_attempt_without_a_refresh_is_recovered_by_reconcile() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    h.tick().await; // submit and one status read: the attempt is queued
    assert_eq!(h.attempt(item.id, g.id).await.state, AttemptState::Queued);
    // The crash window: a terminal attempt committed, its request never re-derived.
    domain::sqlx::query("update execution_attempts set state = 'failed' where generation_request_id = $1 and kind = 'pipeline_run'")
        .bind(g.id)
        .execute(&h.hub.db)
        .await
        .unwrap();
    assert_eq!(h.generation(item.id, g.id).await.state, GenerationState::Running, "the request is stranded: its attempt already ended");

    h.tick().await; // the recovery sweep
    assert_eq!(
        h.generation(item.id, g.id).await.state,
        GenerationState::Failed,
        "reconciliation derives the state the missed refresh left behind"
    );
    h.server.abort();
}

/// A submission row that exhausts its retries can never be delivered again: its
/// attempt must end, or the generation waits for a run nothing will follow.
#[tokio::test]
async fn a_pipeline_submission_that_exhausts_its_retries_fails_the_generation() {
    let Some(h) = harness().await else { return };
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    // Every delivery fails as unreachable: the claim is released, no run starts.
    h.fx.windmill.as_ref().unwrap().fail_submit.store(12, std::sync::atomic::Ordering::SeqCst);
    for _ in 0..12 {
        h.tick().await;
        // Skip the outbox backoff; the delivery itself still fails.
        domain::sqlx::query("update outbox set next_attempt_at = now() where idempotency_key = $1")
            .bind(format!("generation:{}", g.id))
            .execute(&h.hub.db)
            .await
            .unwrap();
    }
    let (state, attempts): (String, i32) = domain::sqlx::query_as("select state, attempts from outbox where idempotency_key = $1")
        .bind(format!("generation:{}", g.id))
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    assert_eq!((state.as_str(), attempts), ("dead", 12), "twelve deliveries spend every retry");
    let after = h.generation(item.id, g.id).await;
    assert_eq!(after.state, GenerationState::Failed, "a submission that can never be delivered ends its request");
    let attempt = h.attempt(item.id, g.id).await;
    assert_eq!(attempt.state, AttemptState::Failed);
    assert!(attempt.progress["error"].as_str().unwrap_or_default().contains("fixture pipeline is down"), "{:?}", attempt.progress);
    assert!(h.attempt_raw(g.id).await.get("run").is_none(), "nothing was submitted");
    h.server.abort();
}

/// A run the backend started but the hub could not record is dead-lettered. The
/// attempt must end with its submission claim kept, so the work is never
/// submitted a second time.
#[tokio::test]
async fn a_pipeline_run_started_but_not_recorded_is_failed_when_the_row_dies() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    // The record fails after the backend accepted the run: no write of a run
    // handle reaches the attempt, exactly like a lost record.
    domain::sqlx::query(
        "create function deny_run_handle() returns trigger language plpgsql as $$
         begin
           if new.raw ? 'run' then raise exception 'recording the run handle failed (test)'; end if;
           return new;
         end $$",
    )
    .execute(&h.hub.db)
    .await
    .unwrap();
    domain::sqlx::query(
        "create trigger deny_run_handle before update on execution_attempts for each row execute function deny_run_handle()",
    )
    .execute(&h.hub.db)
    .await
    .unwrap();
    h.tick().await;

    let after = h.generation(item.id, g.id).await;
    assert_eq!(after.state, GenerationState::Failed, "a started run the hub cannot record ends the request");
    let attempt = h.attempt(item.id, g.id).await;
    assert_eq!(attempt.state, AttemptState::Failed);
    assert!(attempt.progress["error"].as_str().unwrap_or_default().contains("started but not recorded"), "{:?}", attempt.progress);
    let raw = h.attempt_raw(g.id).await;
    assert!(raw.get("run").is_none(), "the handle was never adopted: {raw}");
    assert!(raw.get("submit_started_at").is_some(), "the submission claim stays, so nothing resubmits: {raw}");
    let (state, attempts): (String, i32) = domain::sqlx::query_as("select state, attempts from outbox where idempotency_key = $1")
        .bind(format!("generation:{}", g.id))
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    assert_eq!((state.as_str(), attempts), ("dead", 1), "the row is dead, not retried");
    h.server.abort();
}

/// A finished run whose manifest the hub cannot accept is a failed run, not a
/// transient read: it is ended through the run fence instead of being retried
/// on every tick.
#[tokio::test]
async fn a_completed_run_with_an_unusable_manifest_fails_the_generation() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline(); // no receipt or uploads: the status read decides
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    h.fx.windmill.as_ref().unwrap().bad_manifest.store(true, std::sync::atomic::Ordering::SeqCst);
    h.tick().await;

    let after = h.generation(item.id, g.id).await;
    assert_eq!(after.state, GenerationState::Failed, "an invalid terminal manifest is a failed run");
    let attempt = h.attempt(item.id, g.id).await;
    assert_eq!(attempt.state, AttemptState::Failed);
    let error = attempt.progress["error"].as_str().unwrap_or_default();
    assert!(error.contains("sha256"), "the failure names the invalid digest: {error}");
    // Nothing is left to retry: the run is out of the open set, never resubmitted.
    h.tick().await;
    assert_eq!(h.generation(item.id, g.id).await.state, GenerationState::Failed);
    let attempts: i64 =
        domain::sqlx::query_scalar("select count(*) from execution_attempts where generation_request_id = $1 and kind = 'pipeline_run'")
            .bind(g.id)
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
    assert_eq!(attempts, 1, "the failed run is never replaced");
    h.server.abort();
}

/// A status read that never answers must not hold up the local repair passes:
/// they run first, and each remote read is bounded on its own.
#[tokio::test]
async fn a_slow_status_read_does_not_delay_the_upload_deadline() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    // The run whose status read will park.
    let open = h.pipeline(item.id).await;
    // The run whose uploads never arrive.
    let overdue = h.pipeline(item.id).await;
    h.tick().await;
    let bytes = b"an upload that never arrives";
    let manifest = vec![ArtifactRef {
        source: "render".into(),
        sha256: domain::hash::sha256_hex(bytes),
        mime: "image/svg+xml".into(),
        size: bytes.len() as u64,
    }];
    h.pipeline_receipt(overdue.id, JobStatus::Succeeded, manifest).await.unwrap();
    domain::sqlx::query(
        "update execution_attempts set raw = raw || '{\"manifest_at\": 0}'::jsonb
          where generation_request_id = $1 and kind = 'pipeline_run'",
    )
    .bind(overdue.id)
    .execute(&h.hub.db)
    .await
    .unwrap();

    let windmill = h.fx.windmill.as_ref().unwrap().clone();
    windmill.slow_status.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = windmill.status_started.notified();
    let hub = h.hub.clone();
    let pass = tokio::spawn(async move { worker::reconcile(&hub).await });
    tokio::time::timeout(Duration::from_secs(10), started).await.expect("the status read reached the slow backend");
    // The deadline has already fired, while the status read is still parked.
    assert_eq!(
        h.generation(item.id, overdue.id).await.state,
        GenerationState::Failed,
        "the deadline pass runs before the remote status reads"
    );
    // The parked read is bounded on its own: the pass ends instead of waiting
    // for a backend that never answers.
    tokio::time::timeout(Duration::from_secs(15), pass).await.expect("one slow status read does not hold the pass").unwrap().unwrap();
    assert_ne!(h.generation(item.id, open.id).await.state, GenerationState::Failed);
    h.server.abort();
}

/// A channel whose reply read-back reports a definite provider failure.
struct FailedReplyLookup;

#[async_trait::async_trait]
impl domain::ports::Publisher for FailedReplyLookup {
    async fn submit(&self, _: &domain::ports::PublishRequest) -> domain::ports::PortResult<domain::ports::ProviderPost> {
        panic!("no publication is expected in this test");
    }
    async fn lookup(&self, _: &str, _: &str) -> domain::ports::PortResult<Option<domain::ports::ProviderPost>> {
        Ok(None)
    }
    async fn reply(&self, _: &domain::ports::ReplyRequest) -> domain::ports::PortResult<domain::ports::ProviderPost> {
        panic!("an unknown reply must never be resent");
    }
    async fn lookup_reply(&self, _: &str, _: &str) -> domain::ports::PortResult<Option<domain::ports::ProviderPost>> {
        Ok(Some(domain::ports::ProviderPost {
            provider_id: String::new(),
            state: domain::ports::ProviderState::Failed,
            url: None,
            raw: json!({ "state": "failed" }),
        }))
    }
}

#[tokio::test]
async fn a_reply_the_provider_reports_failed_reconciles_as_rejected_not_sent() {
    let Some(h) = harness().await else { return };
    h.add_account("test-failed-reply", "plinth").await;
    let ev = InteractionIn {
        account_id: "test-failed-reply".into(),
        external_thread_id: "t-failed".into(),
        external_id: "m-failed".into(),
        direction: Direction::Inbound,
        author: "@fan".into(),
        body: "Still there?".into(),
        occurred_at: Utc::now(),
        permalink: None,
        raw: json!({}),
    };
    let r: IngestReceipt = h.ingest.post("/ingest/interactions", &ev).await.unwrap();
    let draft = h.agent.draft_reply(r.id, &DraftReplyIn { in_reply_to: None, body: "Yes!".into(), owner_epoch: 1 }).await.unwrap();
    h.op.decide_draft(draft.id, &DraftDecisionIn::Approve).await.unwrap();
    // The response was lost: the hub only knows the outcome is unknown.
    domain::sqlx::query("update reply_drafts set state = 'outcome_unknown' where id = $1").bind(draft.id).execute(&h.hub.db).await.unwrap();
    let mut channels = (*h.hub.channels).clone();
    channels.insert("plinth".into(), Arc::new(FailedReplyLookup) as Arc<dyn domain::ports::Publisher>);
    let hub = domain::Hub { channels: Arc::new(channels), ..h.hub.clone() };
    domain::engagement::reconcile_replies(&hub).await.unwrap();
    let state: String =
        domain::sqlx::query_scalar("select state from reply_drafts where id = $1").bind(draft.id).fetch_one(&h.hub.db).await.unwrap();
    assert_eq!(state, "rejected", "a failed provider record is not a sent reply");
}

#[tokio::test]
async fn open_procedures_are_polled_least_recently_first_so_none_starves() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    let generation = h.pipeline(item.id).await;
    // More open root jobs than one poll batch (20) holds.
    for i in 0..25 {
        domain::sqlx::query(
            "insert into execution_attempts (id, generation_request_id, kind, external_id, state)
             values ($1, $2, 'windmill_root', $3, 'running')",
        )
        .bind(Uuid::new_v4())
        .bind(generation.id)
        .bind(format!("stalled-root-{i}"))
        .execute(&h.hub.db)
        .await
        .unwrap();
    }
    let unpolled = || async {
        domain::sqlx::query_scalar::<_, i64>(
            "select count(*) from execution_attempts where kind = 'windmill_root' and external_id like 'stalled-root-%' and not raw ? 'polled_at'",
        )
        .fetch_one(&h.hub.db)
        .await
        .unwrap()
    };
    domain::production::reconcile_procedures(&h.hub).await.unwrap();
    assert_eq!(unpolled().await, 5, "one pass polls one batch");
    domain::production::reconcile_procedures(&h.hub).await.unwrap();
    assert_eq!(unpolled().await, 0, "the next pass takes the ones never polled before any repeat");
}

// ── Opportunities (stream H1) ───────────────────────────────────────────────

fn opportunity_in(external_id: &str, deadline: Option<chrono::DateTime<Utc>>) -> OpportunityIn {
    OpportunityIn {
        company_id: None,
        persona_id: None,
        source: "n8n:funder-feed".into(),
        external_id: external_id.into(),
        kind: OpportunityKind::Grant,
        title: format!("Call {external_id}"),
        funder: "Example Fund".into(),
        url: format!("https://fund.example/{external_id}"),
        deadline,
        amount: Some("10k".into()),
        eligibility: "early career".into(),
        fit: "spike sorting".into(),
        evidence: vec![Evidence { url: format!("https://fund.example/{external_id}"), quote: "a call".into() }],
    }
}

async fn decide(h: &H, id: Uuid, state: OpportunityState) -> Opportunity {
    h.op.decide_opportunity(id, &OpportunityDecisionIn { state, note: None, paperclip_issue_id: None }).await.unwrap()
}

#[tokio::test]
async fn opportunity_ingest_replay_keeps_state_and_updates_facts() {
    let Some(h) = harness().await else { return };
    let first = h.ingest.ingest_opportunity(&opportunity_in("call-1", Some(Utc::now() + chrono::Duration::days(3)))).await.unwrap();
    h.op.decide_opportunity(
        first.id,
        &OpportunityDecisionIn { state: OpportunityState::Shortlisted, note: Some("apply".into()), paperclip_issue_id: None },
    )
    .await
    .unwrap();

    let mut replay = opportunity_in("call-1", Some(Utc::now() + chrono::Duration::days(9)));
    replay.title = "Call 1, extended".into();
    replay.amount = Some("20k".into());
    replay.fit = "a better fit".into();
    let again = h.ingest.ingest_opportunity(&replay).await.unwrap();
    assert_eq!(again.id, first.id, "a replay converges on one row");
    assert_eq!(again.title, "Call 1, extended");
    assert_eq!(again.amount.as_deref(), Some("20k"));
    assert_eq!(again.fit, "a better fit");
    assert_eq!(again.state, OpportunityState::Shortlisted, "ingest never overwrites the decision");
    assert_eq!(again.note.as_deref(), Some("apply"));
    assert_eq!(h.op.opportunities(None, None).await.unwrap().len(), 1);
    let history = h.op.get::<Vec<HistoryEntry>>(&format!("/history/opportunity/{}", first.id)).await.unwrap();
    assert!(history.iter().any(|entry| entry.action == "opportunity.decided"));
    assert!(history.iter().any(|entry| entry.action == "opportunity.reingested"));
}

#[tokio::test]
async fn opportunity_expired_is_derived_while_the_call_is_open() {
    let Some(h) = harness().await else { return };
    let past = h.ingest.ingest_opportunity(&opportunity_in("past", Some(Utc::now() - chrono::Duration::days(1)))).await.unwrap();
    assert!(past.expired);
    assert!(decide(&h, past.id, OpportunityState::Drafting).await.expired, "drafting is still open");
    assert!(!decide(&h, past.id, OpportunityState::Submitted).await.expired, "a submitted call is never expired");
    let rolling = h.ingest.ingest_opportunity(&opportunity_in("rolling", None)).await.unwrap();
    assert!(!rolling.expired, "a null deadline is rolling, not expired");
}

#[tokio::test]
async fn an_agent_may_file_opportunities_but_never_decide_them() {
    let Some(h) = harness().await else { return };
    let filed = h.agent.ingest_opportunity(&opportunity_in("agent-call", None)).await.unwrap();
    let refused = h
        .agent
        .decide_opportunity(filed.id, &OpportunityDecisionIn { state: OpportunityState::Shortlisted, note: None, paperclip_issue_id: None })
        .await
        .unwrap_err();
    assert_eq!(code(refused), "forbidden");
    assert_eq!(h.op.opportunity(filed.id).await.unwrap().state, OpportunityState::New);
}

#[tokio::test]
async fn today_failure_details_use_latest_attempt_and_are_stable() {
    let Some(h) = harness().await else { return };
    let content = h.brief(None).await;
    let generation = Uuid::new_v4();
    domain::sqlx::query("insert into generation_requests (id, content_item_id, workflow_id, request_version, inputs, variants, prompt_ids, state, created_by, updated_at) select $1, $2, id, 1, '{}', 1, '[]', 'failed', 'test', '2026-11-15 12:39:40+00' from workflows limit 1")
        .bind(generation).bind(content.id).execute(&h.hub.db).await.unwrap();
    for (n, error) in [(1, "old error"), (2, "latest error")] {
        domain::sqlx::query("insert into execution_attempts (id, generation_request_id, kind, external_id, state, progress, updated_at) values ($1, $2, 'windmill_root', $3, 'failed', $4, '2026-11-15 12:00:00+00'::timestamptz + $5 * interval '1 minute')")
            .bind(Uuid::new_v4()).bind(generation).bind(format!("attempt-{n}")).bind(json!({"error": error})).bind(n).execute(&h.hub.db).await.unwrap();
    }
    let outbox = Uuid::new_v4();
    domain::sqlx::query("insert into outbox (id, topic, idempotency_key, payload, state, last_error, created_at) values ($1, 'test', $2, '{}', 'dead', 'outbox error', '2026-11-15 08:00:00+00')")
        .bind(outbox).bind(outbox.to_string()).execute(&h.hub.db).await.unwrap();
    let first = h.op.today().await.unwrap();
    let rows: Vec<_> = first.failed_operations.iter().filter(|row| row.subject_id == content.id).collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].detail.as_deref(),
        Some(format!("{} failed at 2026-11-15 12:39:40.000000 UTC: latest error", &generation.to_string()[..8]).as_str())
    );
    let row = first.failed_operations.iter().find(|row| row.subject_id == outbox).unwrap();
    assert_eq!(
        row.detail.as_deref(),
        Some(format!("{} at 2026-11-15 08:00:00.000000 UTC: outbox error", &outbox.to_string()[..8]).as_str())
    );
    assert_eq!(first.failed_operations, h.op.today().await.unwrap().failed_operations);
}

#[tokio::test]
async fn today_outbox_alerts_group_dead_jobs_without_hiding_retry_diagnostics() {
    let Some(h) = harness().await else { return };
    let mut jobs = Vec::new();
    for (topic, state, detail, age) in [
        ("paperclip.create_issue", "dead", "older error", "5 minutes"),
        ("paperclip.comment_issue", "dead", "latest error", "3 minutes"),
        ("paperclip.create_issue", "pending", "retrying", "1 minute"),
        ("windmill.run_generation", "dead", "windmill error", "10 minutes"),
    ] {
        let id = Uuid::new_v4();
        domain::sqlx::query(
            "insert into outbox (id, topic, idempotency_key, payload, state, last_error, attempts, created_at)
                            values ($1, $2, $3, '{}', $4, $5, 3, now() - $6::interval)",
        )
        .bind(id)
        .bind(topic)
        .bind(id.to_string())
        .bind(state)
        .bind(detail)
        .bind(age)
        .execute(&h.hub.db)
        .await
        .unwrap();
        jobs.push(id);
    }

    let today = h.op.today().await.unwrap();
    assert!(jobs.iter().all(|id| today.failed_operations.iter().any(|item| item.subject_id == *id)));
    let pass = || fleetix_hubd::notify_pass(&h.hub, None, None, None);
    pass().await;
    let key = "today:failed:outbox:paperclip";
    let page = h.op.notifications(None, 0, true).await.unwrap();
    let outbox_notes: Vec<_> = page.items.iter().filter(|n| n.dedupe_key.starts_with("today:failed:outbox:")).collect();
    assert_eq!(outbox_notes.len(), 2);
    let paperclip = h.notification(key).await;
    assert_eq!(paperclip.severity, Severity::Critical);
    assert_eq!(paperclip.title, "Paperclip delivery failed (2 dead jobs)");
    assert_eq!(paperclip.body, "Topics: paperclip.comment_issue, paperclip.create_issue\nLatest error: latest error");
    domain::sqlx::query(
        "insert into outbox (id, topic, idempotency_key, payload, state, attempts)
         select gen_random_uuid(), 'paperclip.create_issue', 'retry:' || n, '{}', 'pending', 3
         from generate_series(1, 50) n",
    )
    .execute(&h.hub.db)
    .await
    .unwrap();
    let capped = h.op.today().await.unwrap();
    assert_eq!(capped.failed_operations.len(), 50);
    assert!(capped.failed_operations.iter().all(|item| item.status == "pending"));
    pass().await;
    assert_eq!(h.notification(key).await.seq, paperclip.seq, "newer retries do not hide the older dead jobs");
    h.op.ack_notifications(&AckNotificationsIn { ids: vec![paperclip.id], all: false }).await.unwrap();
    let acked = h.notification(key).await;
    domain::sqlx::query("update outbox set state = 'dead' where id = $1").bind(jobs[2]).execute(&h.hub.db).await.unwrap();
    pass().await;
    let changed = h.notification(key).await;
    assert_eq!(changed.title, "Paperclip delivery failed (3 dead jobs)");
    assert_eq!((changed.read_at, changed.seq), (acked.read_at, acked.seq));
    domain::sqlx::query("update outbox set state = 'delivered' where topic like 'paperclip.%'").execute(&h.hub.db).await.unwrap();
    pass().await;
    assert!(h.notification(key).await.resolved_at.is_some());
    assert!(h.notification("today:failed:outbox:windmill").await.open);

    let episode = Uuid::new_v4();
    for generation in 0..=1 {
        domain::sqlx::query(
            "insert into outbox (id, topic, idempotency_key, payload, state, last_error, attempts, created_at)
             values ($1, 'paperclip.create_issue', $2, $3, 'dead', $4, 3, '2026-11-15 08:00:00+00')",
        )
        .bind(Uuid::from_u128(2 - generation))
        .bind(format!("fleetix-hub:fleet:ep:{episode}:create:g{generation}"))
        .bind(json!({"episode_id": episode}))
        .bind(format!("generation {generation} failed"))
        .execute(&h.hub.db)
        .await
        .unwrap();
    }
    pass().await;
    let latest = h.notification(key).await;
    assert_eq!(latest.title, "Paperclip delivery failed (1 dead job)");
    assert!(latest.body.ends_with("Latest error: generation 1 failed"));
    domain::sqlx::query("update outbox set state = 'pending' where id = $1").bind(Uuid::from_u128(1)).execute(&h.hub.db).await.unwrap();
    pass().await;
    assert!(h.notification(key).await.resolved_at.is_some(), "pending g1 supersedes dead g0 even with a lower UUID");
}

#[tokio::test]
async fn today_cancelled_generation_keeps_diagnostics_without_a_delivery_alert() {
    let Some(h) = harness().await else { return };
    let item = h.brief(None).await;
    let generation = h.pipeline(item.id).await;
    assert_eq!(h.op.cancel_generation(generation.id).await.unwrap().state, GenerationState::Cancelled);
    let (id, topic, state): (Uuid, String, String) =
        domain::sqlx::query_as("select id, topic, state from outbox where idempotency_key = $1")
            .bind(format!("generation:{}", generation.id))
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
    assert_eq!(state, "dead");
    let today = h.op.today().await.unwrap();
    assert!(today.failed_operations.iter().any(|row| row.subject_id == id));
    fleetix_hubd::notify_pass(&h.hub, None, None, None).await;
    let service = topic.split('.').next().unwrap();
    assert!(!h.has_notification(&format!("today:failed:outbox:{service}")).await);
}

#[tokio::test]
async fn operator_regression_today_hides_superseded_generation_failures() {
    let Some(h) = harness().await else { return };
    let item = h.brief(None).await;
    let other_item = h.brief(None).await;
    let older = h.pipeline(item.id).await;
    let failed = h.pipeline(item.id).await;
    let unrelated = h.pipeline(other_item.id).await;
    let windmill =
        GenerateIn { workflow_id: h.workflow("poster-txt2img").await.id, inputs: json!({ "prompt": "a kiln at dusk" }), variants: 1 };
    let other_workflow = h.op.generate(item.id, &windmill).await.unwrap();

    domain::sqlx::query("update generation_requests set state = 'succeeded' where id = $1")
        .bind(older.id)
        .execute(&h.hub.db)
        .await
        .unwrap();
    let mut outboxes = Vec::new();
    for (generation, state, outbox_state) in [(&failed, "failed", "dead"), (&unrelated, "outcome_unknown", "pending")] {
        domain::sqlx::query("update generation_requests set state = $2 where id = $1")
            .bind(generation.id)
            .bind(state)
            .execute(&h.hub.db)
            .await
            .unwrap();
        let outbox: Uuid = domain::sqlx::query_scalar(
            "update outbox set state = $2, attempts = 3
             where topic = 'pipeline_run' and payload #>> '{request,generation_request_id}' = $1 returning id",
        )
        .bind(generation.id.to_string())
        .bind(outbox_state)
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
        outboxes.push(outbox);
    }
    domain::sqlx::query("update generation_requests set state = 'outcome_unknown' where id = $1")
        .bind(other_workflow.id)
        .execute(&h.hub.db)
        .await
        .unwrap();
    let windmill_outbox: Uuid = domain::sqlx::query_scalar(
        "update outbox set attempts = 3
         where topic = 'windmill.run_generation' and payload ->> 'generation_request_id' = $1 returning id",
    )
    .bind(other_workflow.id.to_string())
    .fetch_one(&h.hub.db)
    .await
    .unwrap();

    let before = h.op.today().await.unwrap().failed_operations;
    assert!(before.iter().any(|row| row.subject_id == item.id && row.status == "failed"));
    for id in [other_item.id, outboxes[0], outboxes[1], windmill_outbox] {
        assert!(before.iter().any(|row| row.subject_id == id), "missing failure for {id}");
    }

    let replacement = h.pipeline(item.id).await;
    domain::sqlx::query("update generation_requests set state = 'succeeded' where id = $1")
        .bind(replacement.id)
        .execute(&h.hub.db)
        .await
        .unwrap();

    let after = h.op.today().await.unwrap().failed_operations;
    assert!(!after.iter().any(|row| row.subject_id == item.id && row.status == "failed"));
    assert!(!after.iter().any(|row| row.subject_id == outboxes[0]));
    assert!(after.iter().any(|row| row.subject_id == item.id && row.status == "outcome_unknown"));
    for id in [other_item.id, outboxes[1], windmill_outbox] {
        assert!(after.iter().any(|row| row.subject_id == id), "unrelated failure hidden for {id}");
    }

    let replacement = h.op.generate(item.id, &windmill).await.unwrap();
    domain::sqlx::query("update generation_requests set state = 'succeeded' where id = $1")
        .bind(replacement.id)
        .execute(&h.hub.db)
        .await
        .unwrap();
    let after = h.op.today().await.unwrap().failed_operations;
    assert!(!after.iter().any(|row| [item.id, windmill_outbox].contains(&row.subject_id)));
    for id in [other_item.id, outboxes[1]] {
        assert!(after.iter().any(|row| row.subject_id == id), "unrelated failure hidden for {id}");
    }
}

#[tokio::test]
async fn today_lists_open_calls_due_within_two_weeks() {
    let Some(h) = harness().await else { return };
    let soon = h.ingest.ingest_opportunity(&opportunity_in("soon", Some(Utc::now() + chrono::Duration::days(3)))).await.unwrap();
    let soon = decide(&h, soon.id, OpportunityState::Shortlisted).await;
    let drafting = h.ingest.ingest_opportunity(&opportunity_in("drafting", Some(Utc::now() + chrono::Duration::days(10)))).await.unwrap();
    let drafting = decide(&h, drafting.id, OpportunityState::Drafting).await;
    let later = h.ingest.ingest_opportunity(&opportunity_in("later", Some(Utc::now() + chrono::Duration::days(30)))).await.unwrap();
    let later = decide(&h, later.id, OpportunityState::Shortlisted).await;
    let undecided = h.ingest.ingest_opportunity(&opportunity_in("undecided", Some(Utc::now() + chrono::Duration::days(2)))).await.unwrap();
    let missed = h.ingest.ingest_opportunity(&opportunity_in("missed", Some(Utc::now() - chrono::Duration::days(1)))).await.unwrap();
    let missed = decide(&h, missed.id, OpportunityState::Drafting).await;

    let today = h.op.today().await.unwrap();
    let ids: Vec<Uuid> = today.opportunities.iter().map(|item| item.subject_id).collect();
    assert!(ids.contains(&soon.id), "shortlisted and due in three days");
    assert!(ids.contains(&drafting.id), "drafting and due in ten days");
    let status = |id: Uuid| today.opportunities.iter().find(|item| item.subject_id == id).map(|item| item.status.clone());
    assert_eq!(status(missed.id).as_deref(), Some("expired"), "a passed deadline shows as expired");
    assert_eq!(status(drafting.id).as_deref(), Some("drafting"));
    assert_eq!(h.op.opportunity(missed.id).await.unwrap().state, OpportunityState::Drafting, "the stored state is kept");
    assert!(!ids.contains(&later.id), "thirty days is outside the window");
    assert!(!ids.contains(&undecided.id), "a new call is not on the decision queue");
    assert!(today.opportunities.iter().all(|item| item.subject_type == "opportunity"));

    let due = h.op.opportunities(None, Some(7)).await.unwrap();
    let ids: Vec<Uuid> = due.iter().map(|item| item.id).collect();
    assert!(ids.contains(&soon.id) && ids.contains(&undecided.id));
    assert!(!ids.contains(&drafting.id) && !ids.contains(&later.id));
}

// ── Renewals (stream H3) ────────────────────────────────────────────────────

/// Apply only renewals through the real seed path, as a restart would.
async fn seed_renewals(h: &H, renewals: serde_json::Value) {
    let seed: bootstrap::Seed = serde_json::from_value(json!({ "renewals": renewals })).unwrap();
    bootstrap::apply_seed(&h.hub, &seed, "fixture-company").await.unwrap();
}

fn renewal_seed(key: &str, cadence_days: Option<i32>, due_at: Option<chrono::DateTime<Utc>>) -> serde_json::Value {
    json!({
        "key": key,
        "title": format!("Token {key}"),
        "procedure": "Re-authorize and update the credential.",
        "cadence_days": cadence_days,
        "due_at": due_at,
    })
}

/// PostgreSQL keeps microseconds and the request takes a moment, so compare
/// clock assertions to the second.
fn within(actual: chrono::DateTime<Utc>, expected: chrono::DateTime<Utc>) -> bool {
    (actual - expected).num_seconds().abs() <= 2
}

async fn renewal(h: &H, key: &str) -> Renewal {
    h.op.renewals().await.unwrap().into_iter().find(|row| row.key == key).unwrap()
}

#[tokio::test]
async fn re_seeding_refreshes_facts_but_never_moves_the_clock() {
    let Some(h) = harness().await else { return };
    let seeded_due = Utc::now() + chrono::Duration::days(5);
    let mut seeded = renewal_seed("seed-a", Some(60), Some(seeded_due));
    seeded["urls"] = json!(["https://mastodon.social/oauth/authorized_applications"]);
    seed_renewals(&h, json!([seeded])).await;
    let row = renewal(&h, "seed-a").await;
    assert_eq!(row.cadence_days, Some(60));
    assert_eq!(row.warn_days, 14, "the seed default");
    assert_eq!(row.urls, ["https://mastodon.social/oauth/authorized_applications"], "guide URLs round-trip");
    assert!(within(row.due_at.unwrap(), seeded_due));
    assert!(row.renewed_at.is_none());

    // The operator renews, then a restart re-seeds the same key.
    let renewed_due = Utc::now() + chrono::Duration::days(9);
    let renewed = h.op.renewal_renewed("seed-a", &RenewalRenewedIn { due_at: Some(renewed_due) }).await.unwrap();
    assert!(renewed.renewed_at.is_some());
    let history = h.op.get::<Vec<HistoryEntry>>(&format!("/history/renewal/{}", renewed.id)).await.unwrap();
    assert!(history.iter().any(|entry| entry.action == "renewal.renewed"));

    let mut again = renewal_seed("seed-a", Some(30), Some(Utc::now() + chrono::Duration::days(90)));
    again["title"] = json!("Token seed-a, rotated");
    again["procedure"] = json!("Rotate in the provider console.");
    again["warn_days"] = json!(21);
    again["urls"] = json!(["https://example.org/tokens", "https://example.org/docs"]);
    seed_renewals(&h, json!([again])).await;
    let after = renewal(&h, "seed-a").await;
    assert_eq!(after.title, "Token seed-a, rotated");
    assert_eq!(after.procedure, "Rotate in the provider console.");
    assert_eq!(after.urls, ["https://example.org/tokens", "https://example.org/docs"], "a re-seed refreshes the URLs");
    assert_eq!(after.cadence_days, Some(30));
    assert_eq!(after.warn_days, 21);
    assert!(within(after.due_at.unwrap(), renewed_due), "the seed never moves a renewed due date");
    assert_eq!(after.renewed_at, renewed.renewed_at, "the seed never clears renewed_at");

    // A key seen for the first time takes the seed's due date.
    let fresh_due = Utc::now() + chrono::Duration::days(4);
    seed_renewals(&h, json!([renewal_seed("seed-b", Some(7), Some(fresh_due))])).await;
    let fresh = renewal(&h, "seed-b").await;
    assert!(within(fresh.due_at.unwrap(), fresh_due));
    assert!(fresh.renewed_at.is_none());
}

#[tokio::test]
async fn a_seeded_renewal_url_must_be_https() {
    let Some(h) = harness().await else { return };
    let mut insecure = renewal_seed("insecure", Some(30), None);
    insecure["urls"] = json!(["http://example.org/token"]);
    let seed: bootstrap::Seed = serde_json::from_value(json!({ "renewals": [insecure] })).unwrap();

    let err = format!("{:#}", bootstrap::apply_seed(&h.hub, &seed, "fixture-company").await.unwrap_err());
    assert!(err.contains("insecure") && err.contains("https://"), "the error names the key and the rule: {err}");
    assert!(h.op.renewals().await.unwrap().iter().all(|row| row.key != "insecure"), "a refused seed writes nothing");
}

#[tokio::test]
async fn renewing_advances_by_cadence_unless_an_explicit_due_wins() {
    let Some(h) = harness().await else { return };
    seed_renewals(&h, json!([renewal_seed("cadence", Some(60), None)])).await;
    assert!(renewal(&h, "cadence").await.due_at.is_none(), "unknown until the first renewal");

    let renewed = h.op.renewal_renewed("cadence", &RenewalRenewedIn { due_at: None }).await.unwrap();
    assert!(renewed.renewed_at.is_some());
    assert!(within(renewed.due_at.unwrap(), Utc::now() + chrono::Duration::days(60)), "the cadence starts the clock");

    let explicit = Utc::now() + chrono::Duration::days(3);
    let again = h.op.renewal_renewed("cadence", &RenewalRenewedIn { due_at: Some(explicit) }).await.unwrap();
    assert!(within(again.due_at.unwrap(), explicit), "an explicit due date wins over the cadence");
}

#[tokio::test]
async fn a_renewal_without_cadence_needs_an_explicit_due_date() {
    let Some(h) = harness().await else { return };
    seed_renewals(&h, json!([renewal_seed("no-cadence", None, None)])).await;

    let refused = h.op.renewal_renewed("no-cadence", &RenewalRenewedIn { due_at: None }).await.unwrap_err();
    assert_eq!(code(refused), "due_required");
    let row = renewal(&h, "no-cadence").await;
    assert!(row.due_at.is_none() && row.renewed_at.is_none(), "a refused renewal changes nothing");

    let due = Utc::now() + chrono::Duration::days(11);
    let renewed = h.op.renewal_renewed("no-cadence", &RenewalRenewedIn { due_at: Some(due) }).await.unwrap();
    assert!(within(renewed.due_at.unwrap(), due));

    let missing = h.op.renewal_renewed("nope", &RenewalRenewedIn { due_at: None }).await.unwrap_err();
    assert_eq!(code(missing), "not_found");
}

#[tokio::test]
async fn agents_can_read_renewals_but_never_mark_them() {
    let Some(h) = harness().await else { return };
    seed_renewals(&h, json!([renewal_seed("operator-only", Some(30), None)])).await;
    assert!(h.agent.renewals().await.unwrap().iter().any(|row| row.key == "operator-only"));
    let refused = h.agent.renewal_renewed("operator-only", &RenewalRenewedIn { due_at: None }).await.unwrap_err();
    assert_eq!(code(refused), "forbidden");
    assert!(renewal(&h, "operator-only").await.renewed_at.is_none());
}

#[tokio::test]
async fn today_lists_unknown_overdue_and_near_renewals_only() {
    let Some(h) = harness().await else { return };
    seed_renewals(
        &h,
        json!([
            renewal_seed("overdue", Some(60), Some(Utc::now() - chrono::Duration::days(2))),
            renewal_seed("unknown", Some(60), None),
            renewal_seed("within", Some(60), Some(Utc::now() + chrono::Duration::days(3))),
            renewal_seed("beyond", Some(60), Some(Utc::now() + chrono::Duration::days(30))),
        ]),
    )
    .await;

    let rows = h.op.renewals().await.unwrap();
    let id = |key: &str| rows.iter().find(|row| row.key == key).unwrap().id;
    let today = h.op.today().await.unwrap();
    let ids: Vec<Uuid> = today.renewals.iter().map(|item| item.subject_id).collect();
    assert!(ids.contains(&id("overdue")) && ids.contains(&id("unknown")) && ids.contains(&id("within")));
    assert!(!ids.contains(&id("beyond")), "thirty days is outside the warn window");
    let status = |key: &str| today.renewals.iter().find(|item| item.subject_id == id(key)).map(|item| item.status.clone());
    assert_eq!(status("overdue").as_deref(), Some("overdue"));
    assert_eq!(status("unknown").as_deref(), Some("unknown"));
    assert_eq!(status("within").as_deref(), Some("due"));
    let item = today.renewals.iter().find(|item| item.subject_id == id("within")).unwrap();
    assert_eq!(item.kind, "renewal");
    assert_eq!(item.subject_type, "renewal");
    assert!(within(item.at.unwrap(), rows.iter().find(|row| row.key == "within").unwrap().due_at.unwrap()));
}

#[tokio::test]
async fn provider_observations_judge_expiry_without_moving_the_renewal_clock() {
    let Some(h) = harness().await else { return };
    let mut provider = renewal_seed("provider-token", None, None);
    provider["expiry_kind"] = json!("provider");
    let mut never = renewal_seed("never-token", None, None);
    never["expiry_kind"] = json!("never");
    let cadence_due = Utc::now() + chrono::Duration::days(3);
    let cadence = renewal_seed("cadence-token", Some(60), Some(cadence_due));
    seed_renewals(&h, json!([provider, never, cadence])).await;

    // An unobserved provider renewal is unverifiable, never healthy and never
    // promoted to `never`; a `never` kind is its own state.
    let row = renewal(&h, "provider-token").await;
    assert_eq!(row.expiry_kind, ExpiryKind::Provider);
    assert_eq!(row.status, "unverifiable");
    assert!(row.observation.is_none() && row.observed_at.is_none() && row.last_good_at.is_none());
    let never_row = renewal(&h, "never-token").await;
    assert_eq!(never_row.expiry_kind, ExpiryKind::Never);
    assert_eq!(never_row.status, "never");
    assert_eq!(renewal(&h, "cadence-token").await.status, "due");

    // A procedure collector records a date. The operator clock does not move.
    let expires = Utc::now() + chrono::Duration::days(2);
    let observed = h
        .procedure
        .observe_renewal(
            "provider-token",
            &ObserveRenewalIn { outcome: Observation::Date, expires_at: Some(expires), observed_at: Utc::now() },
        )
        .await
        .unwrap();
    assert_eq!(observed.observation, Some(Observation::Date));
    assert!(observed.observed_at.is_some() && observed.last_good_at.is_some());
    assert!(within(observed.last_good_expires_at.unwrap(), expires));
    assert_eq!(observed.status, "due", "two days is inside the 14-day warn window");
    assert!(observed.due_at.is_none() && observed.renewed_at.is_none(), "an observation is not a rotation");

    // Today carries the judgement and never the `never` row.
    let today = h.op.today().await.unwrap();
    let provider_id = observed.id;
    let item = today.renewals.iter().find(|item| item.subject_id == provider_id).unwrap();
    assert_eq!(item.status, "due");
    assert!(within(item.at.unwrap(), expires), "the reported date is the deadline");
    assert!(!today.renewals.iter().any(|item| item.subject_id == never_row.id), "a never-expiring renewal is not a to-do");

    // A provider-confirmed inactive credential is invalid, and keeps the last
    // good deadline only as context.
    let inactive = h
        .procedure
        .observe_renewal("provider-token", &ObserveRenewalIn { outcome: Observation::Inactive, expires_at: None, observed_at: Utc::now() })
        .await
        .unwrap();
    assert_eq!(inactive.status, "invalid");
    assert_eq!(inactive.observation, Some(Observation::Inactive));
    assert_eq!(inactive.last_good_expires_at, observed.last_good_expires_at);
    let today = h.op.today().await.unwrap();
    assert_eq!(today.renewals.iter().find(|item| item.subject_id == provider_id).unwrap().status, "invalid");

    // Refusals: a future clock, a missing or unexpected `expires_at`, and a
    // renewal whose kind no collector may observe.
    let future = h
        .procedure
        .observe_renewal(
            "provider-token",
            &ObserveRenewalIn { outcome: Observation::Never, expires_at: None, observed_at: Utc::now() + chrono::Duration::seconds(61) },
        )
        .await
        .unwrap_err();
    assert_eq!(code(future), "observed_in_future");
    let missing = h
        .procedure
        .observe_renewal("provider-token", &ObserveRenewalIn { outcome: Observation::Date, expires_at: None, observed_at: Utc::now() })
        .await
        .unwrap_err();
    assert_eq!(code(missing), "expires_at_required");
    let unexpected = h
        .procedure
        .observe_renewal(
            "provider-token",
            &ObserveRenewalIn { outcome: Observation::Never, expires_at: Some(expires), observed_at: Utc::now() },
        )
        .await
        .unwrap_err();
    assert_eq!(code(unexpected), "expires_at_unexpected");
    let wrong_kind = h
        .procedure
        .observe_renewal(
            "cadence-token",
            &ObserveRenewalIn { outcome: Observation::Date, expires_at: Some(expires), observed_at: Utc::now() },
        )
        .await
        .unwrap_err();
    assert_eq!(code(wrong_kind), "not_provider");
    let forbidden = h
        .agent
        .observe_renewal("provider-token", &ObserveRenewalIn { outcome: Observation::Never, expires_at: None, observed_at: Utc::now() })
        .await
        .unwrap_err();
    assert_eq!(code(forbidden), "forbidden");
    assert_eq!(renewal(&h, "provider-token").await.observation, Some(Observation::Inactive), "a refused observation changes nothing");

    // A re-seed refreshes facts but never the observation columns.
    let mut reseeded = renewal_seed("provider-token", None, None);
    reseeded["expiry_kind"] = json!("provider");
    reseeded["title"] = json!("Renamed provider token");
    seed_renewals(&h, json!([reseeded])).await;
    let after = renewal(&h, "provider-token").await;
    assert_eq!(after.title, "Renamed provider token");
    assert_eq!(after.observation, Some(Observation::Inactive));
    assert_eq!(after.observed_at, inactive.observed_at);
    assert_eq!(after.last_good_at, inactive.last_good_at);
    assert_eq!(after.last_good_expires_at, inactive.last_good_expires_at);
}

#[tokio::test]
async fn renewals_stay_inside_the_hubs_company_and_keys_are_slugs() {
    let Some(h) = harness().await else { return };
    let seed = |renewals| serde_json::from_value::<bootstrap::Seed>(json!({ "renewals": renewals })).unwrap();
    let elsewhere = seed(json!([renewal_seed("other-company-token", Some(60), None)]));
    bootstrap::apply_seed(&h.hub, &elsewhere, "other-company").await.unwrap();
    seed_renewals(&h, json!([renewal_seed("own-token", Some(60), None)])).await;

    let keys: Vec<String> = h.op.renewals().await.unwrap().into_iter().map(|row| row.key).collect();
    assert!(keys.contains(&"own-token".to_string()));
    assert!(!keys.contains(&"other-company-token".to_string()), "another company's renewal leaked: {keys:?}");
    let titles: Vec<String> = h.op.today().await.unwrap().renewals.into_iter().map(|item| item.title).collect();
    assert!(!titles.contains(&"Token other-company-token".to_string()), "another company's renewal in Today");
    let missing = h.op.renewal_renewed("other-company-token", &RenewalRenewedIn { due_at: None }).await.unwrap_err();
    assert_eq!(code(missing), "not_found");

    for bad in ["linkedin/personal", "linkedin#personal", "Upper", ""] {
        let refused = bootstrap::apply_seed(&h.hub, &seed(json!([renewal_seed(bad, Some(60), None)])), "fixture-company").await;
        assert!(refused.is_err(), "{bad:?} must not be a renewal key");
    }
}

fn notification_in(key: &str, body: &str) -> RaiseNotificationIn {
    RaiseNotificationIn {
        source: None,
        dedupe_key: key.into(),
        severity: Severity::Warning,
        title: "Nightly failed".into(),
        body: body.into(),
        subject_type: Some("host".into()),
        subject_id: Some("atlas".into()),
        url: None,
    }
}

fn notification_raise(source: &str, key: &str) -> domain::notifications::Raise {
    domain::notifications::Raise {
        source: source.into(),
        dedupe_key: key.into(),
        severity: Severity::Warning,
        title: "Renewal due".into(),
        body: String::new(),
        subject_type: Some("renewal".into()),
        subject_id: Some("abc".into()),
        url: None,
    }
}

#[tokio::test]
async fn member_notifications_are_isolated() {
    let Some(h) = harness().await else { return };
    domain::system::issue_token(&h.hub.db, "dejana", Role::Member, Some("member".into())).await.unwrap();
    domain::system::issue_token(&h.hub.db, "other", Role::Member, Some("other".into())).await.unwrap();
    let member = HubClient::new(&h.url, "member");
    let other = HubClient::new(&h.url, "other");
    assert_eq!(member.today().await.unwrap(), Today::default());
    assert!(member.status().await.unwrap().integrations.is_empty());
    assert_eq!(code(member.get::<serde_json::Value>("/fleet/status").await.unwrap_err()), "forbidden");
    assert_eq!(code(member.secrets().await.unwrap_err()), "forbidden");
    assert_eq!(code(h.op.secrets().await.unwrap_err()), "secret_inventory_unconfigured");
    let op = h.op.raise_notification(&notification_in("same", "operator")).await.unwrap();
    let own = member
        .raise_notification(&RaiseNotificationIn { severity: Severity::Critical, ..notification_in("same", "member") })
        .await
        .unwrap();
    let theirs = other.raise_notification(&notification_in("same", "other")).await.unwrap();
    assert_eq!(own.dedupe_key, "member:dejana:same");
    assert_eq!(own.source, "member:dejana:agent");
    assert_eq!(
        (member.notifications(None, 0, true).await.unwrap().open, member.notifications(None, 0, true).await.unwrap().critical),
        (1, 1)
    );
    assert_eq!(h.op.notifications(None, 0, true).await.unwrap().items[0].id, op.id);
    assert_eq!(other.notifications(None, 0, true).await.unwrap().items[0].id, theirs.id);
    assert!(member.notifications(Some(0), 0, true).await.unwrap().items.iter().all(|row| row.id == own.id));
    assert!(h.op.notifications(Some(0), 0, true).await.unwrap().items.iter().all(|row| row.id == op.id));
    assert_eq!(code(h.op.get::<NotificationPage>("/notifications?owner=dejana&state=all").await.unwrap_err()), "forbidden");
    assert_eq!(code(member.get::<NotificationPage>("/notifications?owner=other").await.unwrap_err()), "forbidden");
    assert_eq!(code(h.agent.get::<NotificationPage>("/notifications?owner=dejana").await.unwrap_err()), "forbidden");
    let ack = |id| AckNotificationsIn { ids: vec![id], all: false };
    assert_eq!(code(member.ack_notifications(&ack(op.id)).await.unwrap_err()), "not_found");
    assert_eq!(code(h.op.ack_notifications(&ack(own.id)).await.unwrap_err()), "not_found");
    let until = SnoozeNotificationIn { until: Utc::now() + chrono::Duration::hours(1) };
    assert_eq!(code(member.snooze_notification(op.id, &until).await.unwrap_err()), "not_found");
    assert_eq!(code(h.op.snooze_notification(own.id, &until).await.unwrap_err()), "not_found");
    member.snooze_notification(own.id, &until).await.unwrap();
    assert_eq!(member.notifications(None, 0, true).await.unwrap().open, 0);
    assert_eq!(
        code(h.op.post::<_, Notification>(&format!("/notifications/{}/snooze?owner=dejana", own.id), &until).await.unwrap_err()),
        "forbidden"
    );
    let all = AckNotificationsIn { ids: vec![], all: true };
    h.op.ack_notifications(&all).await.unwrap();
    assert!(other.notifications(None, 0, true).await.unwrap().items[0].read_at.is_none());
    assert_eq!(code(h.op.post::<_, NotificationPage>("/notifications/ack?owner=other", &all).await.unwrap_err()), "forbidden");
    assert!(other.notifications(None, 0, true).await.unwrap().items[0].read_at.is_none());
    member.ack_notifications(&ack(own.id)).await.unwrap();
    assert!(member.notifications(None, 0, true).await.unwrap().items[0].read_at.is_some());
    let history = format!("/history/notification/{}", own.id);
    assert_eq!(code(h.agent.get::<Vec<HistoryEntry>>(&history).await.unwrap_err()), "forbidden");
    assert!(h.op.get::<Vec<HistoryEntry>>(&history).await.unwrap().is_empty());
    let long_source = RaiseNotificationIn { source: Some("s".repeat(65)), ..notification_in("long", "") };
    assert_eq!(code(member.raise_notification(&long_source).await.unwrap_err()), "invalid_source");
    for client in [&h.op, &h.agent, &h.procedure] {
        assert_eq!(code(client.raise_notification(&notification_in("member:dejana:x", "")).await.unwrap_err()), "reserved_key");
        assert_eq!(
            code(
                client
                    .raise_notification(&RaiseNotificationIn { source: Some("member:dejana:units".into()), ..notification_in("x", "") })
                    .await
                    .unwrap_err()
            ),
            "reserved_key"
        );
    }
    assert_eq!(code(member.raise_notification(&notification_in(&"a".repeat(115), "")).await.unwrap_err()), "invalid_dedupe_key");
    let item = SyncNotificationItem {
        dedupe_key: "unit:a".into(),
        severity: Severity::Warning,
        title: "failed".into(),
        body: String::new(),
        subject_type: None,
        subject_id: None,
        url: None,
    };
    let pass = SyncNotificationsIn { source: "units".into(), items: vec![item] };
    assert_eq!(member.sync_notifications(&pass).await.unwrap().changed, 1);
    assert_eq!(other.sync_notifications(&pass).await.unwrap().changed, 1);
    assert_eq!(h.op.sync_notifications(&pass).await.unwrap().changed, 1);
    member.ack_notifications(&all).await.unwrap();
    assert!(
        other
            .notifications(None, 0, true)
            .await
            .unwrap()
            .items
            .iter()
            .find(|n| n.dedupe_key.ends_with("unit:a"))
            .unwrap()
            .read_at
            .is_none()
    );
    assert!(h.op.notifications(None, 0, true).await.unwrap().items.iter().find(|n| n.dedupe_key == "unit:a").unwrap().read_at.is_none());
    let empty = SyncNotificationsIn { source: "units".into(), items: vec![] };
    assert_eq!(member.sync_notifications(&empty).await.unwrap().changed, 1);
    assert!(
        member
            .notifications(None, 0, true)
            .await
            .unwrap()
            .items
            .iter()
            .find(|n| n.dedupe_key.ends_with("unit:a"))
            .unwrap()
            .resolved_at
            .is_some()
    );
    assert!(
        other
            .notifications(None, 0, true)
            .await
            .unwrap()
            .items
            .iter()
            .find(|n| n.dedupe_key.ends_with("unit:a"))
            .unwrap()
            .resolved_at
            .is_none()
    );
    assert!(
        h.op.notifications(None, 0, true).await.unwrap().items.iter().find(|n| n.dedupe_key == "unit:a").unwrap().resolved_at.is_none()
    );
    assert_eq!(h.op.sync_notifications(&empty).await.unwrap().changed, 1);
    assert!(
        other
            .notifications(None, 0, true)
            .await
            .unwrap()
            .items
            .iter()
            .find(|n| n.dedupe_key.ends_with("unit:a"))
            .unwrap()
            .resolved_at
            .is_none()
    );
    assert_eq!(code(h.ingest.sync_notifications(&empty).await.unwrap_err()), "forbidden");
    // Rows written before the namespace became reserved must never be overwritten.
    domain::notifications::raise(&h.hub, &notification_raise("legacy", "member:dejana:legacy")).await.unwrap();
    assert_eq!(code(member.raise_notification(&notification_in("legacy", "new")).await.unwrap_err()), "not_found");
    let legacy = SyncNotificationsIn {
        source: "units".into(),
        items: vec![SyncNotificationItem { dedupe_key: "legacy".into(), ..pass.items[0].clone() }],
    };
    assert_eq!(code(member.sync_notifications(&legacy).await.unwrap_err()), "invalid_dedupe_key");
    assert!(
        h.op.notifications(None, 0, true)
            .await
            .unwrap()
            .items
            .iter()
            .any(|n| n.dedupe_key == "member:dejana:legacy" && n.source == "legacy")
    );
}

#[tokio::test]
async fn notifications_dedupe_ack_resolve_and_wake() {
    let Some(h) = harness().await else { return };

    // Raising the same condition twice is one row and one seq.
    let first = h.op.raise_notification(&notification_in("agent:nightly", "step failed")).await.unwrap();
    let again = h.op.raise_notification(&notification_in("agent:nightly", "step failed")).await.unwrap();
    assert_eq!(again.id, first.id);
    assert_eq!(again.seq, first.seq, "an unchanged condition touches nothing");
    assert_eq!(first.source, "agent", "source defaults to agent");
    let page = h.op.notifications(None, 0, true).await.unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!((page.open, page.warning, page.critical), (1, 1, 0));
    assert_eq!(page.cursor, first.seq);
    assert!(page.items[0].open);
    assert_eq!(h.op.notifications(None, 0, false).await.unwrap().items.len(), 1, "open is the default state");

    // Acknowledging closes the row, moves the cursor and audits once.
    let after_ack = h.op.ack_notifications(&AckNotificationsIn { ids: vec![first.id], all: false }).await.unwrap();
    assert_eq!((after_ack.open, after_ack.warning), (0, 0));
    assert!(after_ack.items.is_empty(), "an acknowledged row is not open");
    let acked = h.op.notifications(None, 0, true).await.unwrap().items.remove(0);
    assert!(acked.read_at.is_some() && !acked.open);
    assert!(acked.seq > first.seq, "the ack moves the cursor");
    let history = h.op.get::<Vec<HistoryEntry>>(&format!("/history/notification/{}", first.id)).await.unwrap();
    assert_eq!(history.iter().filter(|e| e.action == "notification.acked").count(), 1);
    assert_eq!(
        code(h.agent.ack_notifications(&AckNotificationsIn { ids: vec![], all: true }).await.unwrap_err()),
        "forbidden",
        "ack stays with the operator"
    );

    // A producer pass resolves what it no longer reports, and only its source.
    domain::notifications::raise(&h.hub, &notification_raise("today", "today:renewal:abc:due")).await.unwrap();
    assert_eq!(h.op.notifications(None, 0, false).await.unwrap().open, 1);
    assert_eq!(domain::notifications::sync(&h.hub, "today", vec![]).await.unwrap(), 1);
    let rows = h.op.notifications(None, 0, true).await.unwrap();
    let today = rows.items.iter().find(|n| n.dedupe_key == "today:renewal:abc:due").unwrap();
    assert!(today.resolved_at.is_some() && !today.open);
    let kept = rows.items.iter().find(|n| n.id == first.id).unwrap();
    assert!(kept.read_at.is_some() && kept.resolved_at.is_none(), "sync leaves other sources alone");

    // A changed condition reopens unread.
    let reopened = h.op.raise_notification(&notification_in("agent:nightly", "step failed again")).await.unwrap();
    assert_eq!(reopened.id, first.id);
    assert!(reopened.read_at.is_none() && reopened.resolved_at.is_none() && reopened.open);
    assert!(reopened.seq > kept.seq);

    // Snooze hides it from the open page, and only into the future.
    let snoozed =
        h.op.snooze_notification(reopened.id, &SnoozeNotificationIn { until: Utc::now() + chrono::Duration::hours(1) }).await.unwrap();
    assert!(snoozed.snoozed_until.is_some() && !snoozed.open);
    assert!(h.op.notifications(None, 0, false).await.unwrap().items.is_empty());
    let past =
        h.op.snooze_notification(reopened.id, &SnoozeNotificationIn { until: Utc::now() - chrono::Duration::hours(1) }).await.unwrap_err();
    assert_eq!(code(past), "past_until");
    let history = h.op.get::<Vec<HistoryEntry>>(&format!("/history/notification/{}", reopened.id)).await.unwrap();
    assert!(history.iter().any(|e| e.action == "notification.snoozed"));

    // The long poll: a request started first returns at once when a raise lands.
    let after = h.op.notifications(None, 0, true).await.unwrap().cursor;
    let wake = h.op.clone();
    let started = std::time::Instant::now();
    let waiter = tokio::spawn(async move { wake.notifications(Some(after), 5, true).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    h.op.raise_notification(&notification_in("agent:wake", "woke")).await.unwrap();
    let woke = waiter.await.unwrap().unwrap();
    assert!(started.elapsed() < Duration::from_secs(2), "the long poll woke in {:?}", started.elapsed());
    assert!(woke.items.iter().any(|n| n.dedupe_key == "agent:wake"));
    assert!(woke.cursor > after);

    // Reserved keys and size limits are refusals, not 500s.
    for key in ["today:renewal:abc:due", "fleet:host:atlas", "hub:summary-stale"] {
        assert_eq!(code(h.op.raise_notification(&notification_in(key, "")).await.unwrap_err()), "reserved_key", "{key}");
    }
    let reserved_source = RaiseNotificationIn { source: Some("fleet".into()), ..notification_in("agent:x", "") };
    assert_eq!(code(h.op.raise_notification(&reserved_source).await.unwrap_err()), "reserved_key");
    let long_title = RaiseNotificationIn { title: "x".repeat(201), ..notification_in("agent:long", "") };
    assert_eq!(code(h.op.raise_notification(&long_title).await.unwrap_err()), "invalid_title");
    let big_body = RaiseNotificationIn { body: "x".repeat(16 * 1024 + 1), ..notification_in("agent:big", "") };
    assert_eq!(code(h.op.raise_notification(&big_body).await.unwrap_err()), "body_too_large");

    // Procedure tokens raise their own rows; ingest tokens do not.
    h.procedure.raise_notification(&notification_in("agent:procedure", "")).await.unwrap();
    assert_eq!(code(h.ingest.raise_notification(&notification_in("agent:ingest", "")).await.unwrap_err()), "forbidden");

    // Acknowledge all clears whatever is still open, but not a row snoozed into
    // the future: that one must resurface when its snooze lapses.
    let cleared = h.op.ack_notifications(&AckNotificationsIn { ids: vec![], all: true }).await.unwrap();
    assert_eq!(cleared.open, 0);
    assert!(cleared.items.is_empty());
    let rows = h.op.notifications(None, 0, true).await.unwrap();
    assert_eq!(rows.items.iter().filter(|n| n.open).count(), 0);
    assert!(rows.items.iter().find(|n| n.id == reopened.id).unwrap().read_at.is_none(), "ack all skips a snoozed row");
}

#[tokio::test]
async fn retired_alerts_close_legacy_rows_even_without_a_current_provider() {
    use domain::notifications::{raise, resolve_retired_alerts};
    use domain::providers::provider_notification_key;

    let Some(h) = harness().await else { return };
    let legacy = [
        ("fleet", "fleet:warn:ghost"),
        ("providers:deleted", "provider:deleted:account:old:low"),
        ("providers:deleted", "provider:deleted:account:old:cooldown"),
        ("providers-health:deleted", "provider:deleted:account:old:error"),
        ("providers-health:deleted", "provider:deleted:account:old:health"),
        ("providers-health:deleted", "provider:deleted:collector-stale"),
        ("providers-health:demo:pool:unavailable", "provider:demo:pool:unavailable:health:error"),
        ("providers:demo:pool:unavailable", "provider:demo:pool:unavailable:account:old:low"),
        ("providers:deleted", "provider:deleted:pool:5h:low"),
    ];
    for (source, key) in legacy {
        let mut note = notification_raise(source, key);
        if source.starts_with("providers:") {
            note.subject_type = Some("model_provider".into());
            note.subject_id = None;
        }
        raise(&h.hub, &note).await.unwrap();
    }
    let mut active = Vec::new();
    for id in ["demo:pool:unavailable", &"long-provider".repeat(12), &"a".repeat(104)] {
        for (source, tail) in [("providers", "pool:5h:low"), ("providers-health", "pool:unavailable")] {
            let key = provider_notification_key(id, tail);
            let mut note = notification_raise(&format!("{source}:{id}"), &key);
            note.subject_type = Some("model_provider".into());
            note.subject_id = Some(id.into());
            raise(&h.hub, &note).await.unwrap();
            active.push(key);
        }
    }

    assert_eq!(resolve_retired_alerts(&h.hub).await.unwrap(), legacy.len());
    for (_, key) in legacy {
        assert!(h.notification(key).await.resolved_at.is_some(), "{key}");
    }
    for key in active {
        assert!(h.notification(&key).await.open, "{key}");
    }
}

#[tokio::test]
async fn notifications_automated_sources_reannounce_only_on_escalation_or_reopening() {
    use domain::notifications::sync;

    let Some(h) = harness().await else { return };
    for (source, key) in [
        ("fleet", "fleet:host:atlas"),
        ("monitor", "monitor:unit:demo"),
        ("providers:demo", "provider:demo:pool:5h:low"),
        ("providers-health:demo", "provider:demo:pool:unavailable"),
        ("paperclip", "paperclip:routing:error"),
        ("secrets", "secrets:inventory-stale"),
        ("today", "today:stalled:test"),
        ("today", "today:failed:outbox:paperclip"),
    ] {
        let mut raise = notification_raise(source, key);
        raise.severity = Severity::Warning;
        sync(&h.hub, source, vec![raise.clone()]).await.unwrap();
        let first = h.notification(key).await;
        assert!(first.open);
        h.op.ack_notifications(&AckNotificationsIn { ids: vec![first.id], all: false }).await.unwrap();
        let acked = h.notification(key).await;
        for severity in [Severity::Warning, Severity::Info] {
            raise.severity = severity;
            raise.body = format!("New {} evidence", severity.as_str());
            sync(&h.hub, source, vec![raise.clone()]).await.unwrap();
            let note = h.notification(key).await;
            assert_eq!(note.body, raise.body);
            assert_eq!((note.read_at, note.seq), (acked.read_at, acked.seq), "{source}: {severity:?}");
            assert!(h.op.notifications(Some(acked.seq), 0, true).await.unwrap().items.is_empty());
        }
        for severity in [Severity::Warning, Severity::Critical] {
            raise.severity = severity;
            sync(&h.hub, source, vec![raise.clone()]).await.unwrap();
            let escalated = h.notification(key).await;
            assert_eq!(escalated.severity, severity);
            assert!(escalated.open && escalated.seq > acked.seq);
            h.op.ack_notifications(&AckNotificationsIn { ids: vec![first.id], all: false }).await.unwrap();
        }
        sync(&h.hub, source, vec![]).await.unwrap();
        let resolved = h.notification(key).await;
        raise.severity = Severity::Info;
        sync(&h.hub, source, vec![raise]).await.unwrap();
        let reopened = h.notification(key).await;
        assert!(reopened.open && reopened.seq > resolved.seq, "reopen even at lower severity");
    }
}

#[tokio::test]
async fn notifications_tray_units_keep_ack_on_evidence_changes() {
    let Some(h) = harness().await else { return };
    let key = "unit:example";
    let mut batch = SyncNotificationsIn {
        source: "units:test-host".into(),
        items: vec![SyncNotificationItem {
            dedupe_key: key.into(),
            severity: Severity::Warning,
            title: "Unit failed".into(),
            body: "first failure".into(),
            subject_type: None,
            subject_id: None,
            url: None,
        }],
    };
    h.op.sync_notifications(&batch).await.unwrap();
    let first = h.notification(key).await;
    h.op.ack_notifications(&AckNotificationsIn { ids: vec![first.id], all: false }).await.unwrap();
    let acked = h.notification(key).await;
    batch.items[0].body = "new evidence".into();
    h.op.sync_notifications(&batch).await.unwrap();
    let updated = h.notification(key).await;
    assert_eq!(updated.body, "new evidence");
    assert_eq!((updated.read_at, updated.seq), (acked.read_at, acked.seq));
}

/// The `hub_post_summary` path: one row per day, replaced in place on a re-run.
#[tokio::test]
async fn summary_notification_replaces_its_day() {
    let Some(h) = harness().await else { return };

    let first = fleetix_hubd::mcp::summary_input("2026-11-15", "headline\nNeeds you: nothing", Severity::Info).unwrap();
    let posted = h.op.raise_notification(&first).await.unwrap();
    assert_eq!(posted.source, "summary", "the summary source is not reserved");
    assert_eq!(posted.dedupe_key, "summary:2026-11-15");
    assert_eq!(posted.title, "Daily summary 2026-11-15");

    // Same day, same text: one row, no seq bump, so no second popup.
    let unchanged = h.op.raise_notification(&first).await.unwrap();
    assert_eq!((unchanged.id, unchanged.seq), (posted.id, posted.seq), "an unchanged summary touches nothing");
    h.op.ack_notifications(&AckNotificationsIn { ids: vec![posted.id], all: false }).await.unwrap();
    let acked = h.notification(&first.dedupe_key).await;

    // A corrected re-run keeps the row and the key, moves the body and the seq.
    let second = fleetix_hubd::mcp::summary_input("2026-11-15", "headline changed", Severity::Info).unwrap();
    let replaced = h.op.raise_notification(&second).await.unwrap();
    assert_eq!(replaced.id, posted.id);
    assert_eq!(replaced.dedupe_key, "summary:2026-11-15");
    assert_eq!(replaced.body, "headline changed");
    assert_eq!(replaced.severity, Severity::Info);
    assert!(replaced.read_at.is_none() && replaced.seq > acked.seq, "a changed summary is announced once");

    let rows = h.op.notifications(None, 0, true).await.unwrap().items;
    assert_eq!(rows.iter().filter(|row| row.dedupe_key.starts_with("summary:")).count(), 1);

    // The next day is a new row, and a malformed day never becomes a key.
    h.op.raise_notification(&fleetix_hubd::mcp::summary_input("2026-11-16", "next day", Severity::Info).unwrap()).await.unwrap();
    assert_eq!(h.op.notifications(None, 0, true).await.unwrap().items.len(), 2);
    assert!(fleetix_hubd::mcp::summary_input("2026-13-01", "bad", Severity::Info).is_err());
    assert!(fleetix_hubd::mcp::summary_input("2026-11-15x", "bad", Severity::Info).is_err());
}

#[tokio::test]
async fn operator_regression_posting_summary_resolves_previous_summaries_and_staleness() {
    let Some(h) = harness().await else { return };
    // Seed rows left open by earlier versions, including the producer's stale alert.
    let prior = [("summary", "summary:2026-11-19"), ("summary", "summary:2026-11-21"), ("hub", "hub:summary-stale")];
    for (source, key) in prior {
        domain::sqlx::query(
            "insert into notifications (id, company_id, source, dedupe_key, severity, title, body)
             values ($1, $2, $3, $4, 'info', $4, '')",
        )
        .bind(Uuid::new_v4())
        .bind(&h.hub.config.company_id)
        .bind(source)
        .bind(key)
        .execute(&h.hub.db)
        .await
        .unwrap();
    }
    let unrelated = h.op.raise_notification(&notification_in("summary:unrelated", "")).await.unwrap();
    let cursor = h.op.notifications(None, 0, true).await.unwrap().cursor;

    let input = fleetix_hubd::mcp::summary_input("2026-11-23", "today's summary", Severity::Info).unwrap();
    let posted = h.op.raise_notification(&input).await.unwrap();
    assert!(posted.open);

    let changes = h.op.notifications(Some(cursor), 0, true).await.unwrap().items;
    for (_, key) in prior {
        let row = changes.iter().find(|row| row.dedupe_key == key).unwrap_or_else(|| panic!("no feed update for {key}"));
        assert!(row.resolved_at.is_some() && !row.open);
    }
    let all = h.op.notifications(None, 0, true).await.unwrap().items;
    assert!(all.iter().any(|row| row.id == unrelated.id && row.open));
}

#[tokio::test]
async fn summary_supersession_resolves_a_snoozed_day() {
    let Some(h) = harness().await else { return };
    let older = fleetix_hubd::mcp::summary_input("2026-11-21", "older", Severity::Info).unwrap();
    let newer = fleetix_hubd::mcp::summary_input("2026-11-23", "newer", Severity::Info).unwrap();
    let posted = h.op.raise_notification(&older).await.unwrap();
    let until = SnoozeNotificationIn { until: Utc::now() + chrono::Duration::hours(1) };
    let snoozed = h.op.snooze_notification(posted.id, &until).await.unwrap();
    assert!(!snoozed.open && snoozed.resolved_at.is_none());

    let latest = h.op.raise_notification(&newer).await.unwrap();
    let all = h.op.notifications(None, 0, true).await.unwrap().items;
    let retired = all.iter().find(|row| row.id == posted.id).unwrap();
    assert!(retired.resolved_at.is_some() && !retired.open);
    assert!(retired.seq > snoozed.seq);

    h.op.snooze_notification(latest.id, &until).await.unwrap();
    let reposted = h.op.raise_notification(&older).await.unwrap();
    assert_eq!((reposted.resolved_at, reposted.seq), (retired.resolved_at, retired.seq));
}

#[tokio::test]
async fn summary_out_of_order_repost_keeps_the_newest_day_open() {
    let Some(h) = harness().await else { return };
    let older = fleetix_hubd::mcp::summary_input("2026-11-21", "older", Severity::Info).unwrap();
    let newer = fleetix_hubd::mcp::summary_input("2026-11-23", "newer", Severity::Info).unwrap();
    h.op.raise_notification(&older).await.unwrap();
    let latest = h.op.raise_notification(&newer).await.unwrap();

    let before = h.op.notifications(None, 0, true).await.unwrap();
    let retired = before.items.iter().find(|row| row.dedupe_key == older.dedupe_key).unwrap();
    let reposted = h.op.raise_notification(&older).await.unwrap();
    assert!(!reposted.open && reposted.resolved_at.is_some());
    assert_eq!((reposted.seq, reposted.updated_at), (retired.seq, retired.updated_at));
    let corrected = RaiseNotificationIn { body: "corrected older summary".into(), ..older };
    let corrected = h.op.raise_notification(&corrected).await.unwrap();
    assert!(!corrected.open && corrected.resolved_at.is_some());
    assert_eq!(corrected.body, "corrected older summary");
    let backfill = fleetix_hubd::mcp::summary_input("2026-11-22", "late first post", Severity::Info).unwrap();
    let backfill = h.op.raise_notification(&backfill).await.unwrap();
    assert!(!backfill.open && backfill.resolved_at.is_some());
    let open = h.op.notifications(None, 0, false).await.unwrap().items;
    assert_eq!(open.iter().map(|row| row.id).collect::<Vec<_>>(), vec![latest.id]);
}

#[tokio::test]
async fn summary_non_daily_keys_do_not_participate_in_supersession() {
    let Some(h) = harness().await else { return };
    let daily = fleetix_hubd::mcp::summary_input("2026-11-23", "daily", Severity::Info).unwrap();
    let posted = h.op.raise_notification(&daily).await.unwrap();
    for key in ["summary:weekly", "summary:2026-02-30", "summary:2026-1-02"] {
        let other = RaiseNotificationIn { source: Some("summary".into()), ..notification_in(key, "other") };
        h.op.raise_notification(&other).await.unwrap();
        assert!(h.op.notifications(None, 0, false).await.unwrap().items.iter().any(|row| row.id == posted.id), "{key}");
    }
    h.op.raise_notification(&daily).await.unwrap();
    assert_eq!(h.op.notifications(None, 0, false).await.unwrap().open, 4, "daily posts leave non-daily rows alone too");
}

#[tokio::test]
async fn summary_identical_stale_repost_does_not_resolve_the_alert() {
    let Some(h) = harness().await else { return };
    let input = fleetix_hubd::mcp::summary_input("2026-11-23", "unchanged", Severity::Info).unwrap();
    let posted = h.op.raise_notification(&input).await.unwrap();
    domain::sqlx::query(
        "update notifications set created_at = now() - interval '30 hours', updated_at = now() - interval '30 hours' where id = $1",
    )
    .bind(posted.id)
    .execute(&h.hub.db)
    .await
    .unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, None, Some(26)).await;
    let open = h.op.notifications(None, 0, false).await.unwrap().items;
    let stale = open.iter().find(|row| row.dedupe_key == "hub:summary-stale").unwrap();

    let reposted = h.op.raise_notification(&input).await.unwrap();
    assert_eq!(reposted.seq, posted.seq);
    let open = h.op.notifications(None, 0, false).await.unwrap().items;
    assert!(open.iter().any(|row| row.id == stale.id && row.seq == stale.seq));

    h.op.ack_notifications(&AckNotificationsIn { ids: vec![posted.id], all: false }).await.unwrap();
    let reposted = h.op.raise_notification(&input).await.unwrap();
    assert!(reposted.read_at.is_some());
    let open = h.op.notifications(None, 0, false).await.unwrap().items;
    assert!(open.iter().any(|row| row.id == stale.id && row.seq == stale.seq), "an ack and unchanged repost do not clear staleness");

    let snoozed =
        h.op.snooze_notification(posted.id, &SnoozeNotificationIn { until: Utc::now() + chrono::Duration::hours(1) }).await.unwrap();
    let reposted = h.op.raise_notification(&input).await.unwrap();
    assert_eq!(reposted.seq, snoozed.seq);
    fleetix_hubd::notify_pass(&h.hub, None, None, Some(26)).await;
    let open = h.op.notifications(None, 0, false).await.unwrap().items;
    assert!(open.iter().any(|row| row.id == stale.id && row.seq == stale.seq), "a snooze and unchanged repost do not clear staleness");

    let weekly = RaiseNotificationIn { source: Some("summary".into()), ..notification_in("summary:weekly", "weekly") };
    h.op.raise_notification(&weekly).await.unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, None, Some(26)).await;
    let open = h.op.notifications(None, 0, false).await.unwrap().items;
    assert!(open.iter().any(|row| row.id == stale.id && row.seq == stale.seq), "a weekly summary is not fresh daily evidence");

    let backfill = fleetix_hubd::mcp::summary_input("2026-11-22", "late first post", Severity::Info).unwrap();
    assert!(h.op.raise_notification(&backfill).await.unwrap().resolved_at.is_some());
    let open = h.op.notifications(None, 0, false).await.unwrap().items;
    assert!(open.iter().any(|row| row.id == stale.id && row.seq == stale.seq), "a resolved backfill does not clear staleness");

    let refreshed = RaiseNotificationIn { body: "changed".into(), ..input };
    h.op.raise_notification(&refreshed).await.unwrap();
    let open = h.op.notifications(None, 0, false).await.unwrap().items;
    assert!(open.iter().any(|row| row.id == stale.id && row.seq == stale.seq), "editing the old day does not clear staleness");

    let next = fleetix_hubd::mcp::summary_input("2026-11-24", "new day", Severity::Info).unwrap();
    h.op.raise_notification(&next).await.unwrap();
    let all = h.op.notifications(None, 0, true).await.unwrap().items;
    assert!(all.iter().any(|row| row.id == stale.id && row.resolved_at.is_some()));
}

#[tokio::test]
async fn notification_feed_never_skips_a_truncated_change() {
    let Some(h) = harness().await else { return };
    let op = actor(Role::Operator, "operator");
    let start = domain::notifications::page(&h.hub, &op, None, None, true, 200).await.unwrap().cursor;
    for key in ["agent:feed-a", "agent:feed-b", "agent:feed-c"] {
        h.op.raise_notification(&notification_in(key, "")).await.unwrap();
    }
    // A one-row window walks the changes oldest first and never jumps past one.
    let mut cursor = start;
    let mut seen = Vec::new();
    for _ in 0..3 {
        let page = domain::notifications::page(&h.hub, &op, None, Some(cursor), true, 1).await.unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.cursor, page.items[0].seq, "the cursor stops at the last row delivered");
        seen.push(page.items[0].dedupe_key.clone());
        cursor = page.cursor;
    }
    assert_eq!(seen, ["agent:feed-a", "agent:feed-b", "agent:feed-c"]);
    let done = domain::notifications::page(&h.hub, &op, None, Some(cursor), true, 1).await.unwrap();
    assert!(done.items.is_empty() && done.cursor == cursor);
}

#[tokio::test]
async fn secret_notifications_follow_custodian() {
    let Some(h) = harness().await else { return };
    domain::system::issue_token(&h.hub.db, "dejana", Role::Member, Some("member".into())).await.unwrap();
    let member = HubClient::new(&h.url, "member");
    let path = std::env::temp_dir().join(format!("hub-secret-owner-{}.json", Uuid::new_v4()));
    let mut inventory = json!({"schemaVersion":1,"generatedAt":Utc::now().to_rfc3339(),"secrets":[{"id":"private","tree":"home","scope":"dejana","category":"oauth","project":null,"kind":"external","custodian":"dejana","expiry":{"type":"unknown"},"rotatedAt":null,"rotation":{"method":"replace","command":"replace","note":""},"consumers":[]}]});
    let mut operator = inventory["secrets"][0].clone();
    operator["id"] = json!("operator");
    operator["custodian"] = json!("can");
    inventory["secrets"].as_array_mut().unwrap().push(operator);
    std::fs::write(&path, inventory.to_string()).unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, Some(&path), None).await;
    let mine = member.notifications(None, 0, true).await.unwrap().items;
    assert_eq!(mine.len(), 1);
    assert_eq!(mine[0].dedupe_key, "member:dejana:secrets:unknown");
    assert!(mine[0].body.contains("private"));
    let operator = h.op.notifications(None, 0, true).await.unwrap().items;
    let summary = operator.iter().find(|n| n.dedupe_key == "secrets:unknown").unwrap();
    assert!(summary.body.contains("operator") && !summary.body.contains("private"));
    inventory["secrets"][0]["custodian"] = json!("can");
    std::fs::write(&path, inventory.to_string()).unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, Some(&path), None).await;
    assert!(member.notifications(None, 0, true).await.unwrap().items[0].resolved_at.is_some());
    let summary = h.op.notifications(None, 0, false).await.unwrap().items.into_iter().find(|n| n.dedupe_key == "secrets:unknown").unwrap();
    assert!(summary.body.contains("private") && summary.title.starts_with("2 secrets"));
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn secret_inventory_pass_preserves_rows_when_unreadable() {
    let Some(h) = harness().await else { return };
    let path = std::env::temp_dir().join(format!("hub-secret-inventory-{}.json", Uuid::new_v4()));
    let now = Utc::now();
    let mut inventory = json!({"schemaVersion":1,"generatedAt":now.to_rfc3339(),"secrets":[{"id":"home/can/test","tree":"home","scope":"can","category":"oauth","project":null,"kind":"external","custodian":"can","expiry":{"type":"at","date":now.date_naive().to_string()},"rotatedAt":null,"rotation":{"method":"replace","command":"replace","note":""},"consumers":[]}]});
    let mut unknown = inventory["secrets"][0].clone();
    unknown["id"] = json!("home/can/unknown");
    unknown["expiry"] = json!({"type":"unknown"});
    inventory["secrets"].as_array_mut().unwrap().push(unknown);
    std::fs::write(&path, inventory.to_string()).unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, Some(&path), None).await;
    let rows = h.op.notifications(None, 0, true).await.unwrap().items;
    let expired = rows.iter().find(|n| n.dedupe_key == "secrets:home-can-test:expired").unwrap();
    assert!(expired.open);
    inventory["generatedAt"] = json!((now - chrono::Duration::hours(26)).to_rfc3339());
    std::fs::write(&path, inventory.to_string()).unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, Some(&path), None).await;
    let rows = h.op.notifications(None, 0, true).await.unwrap().items;
    assert!(rows.iter().find(|n| n.dedupe_key == "secrets:home-can-test:expired").unwrap().open);
    assert!(rows.iter().find(|n| n.dedupe_key == "secrets:inventory-stale").unwrap().open);
    inventory["generatedAt"] = json!(now.to_rfc3339());
    inventory["secrets"][0]["expiry"]["date"] = json!((now.date_naive() + chrono::Duration::days(60)).to_string());
    std::fs::write(&path, inventory.to_string()).unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, Some(&path), None).await;
    let rows = h.op.notifications(None, 0, true).await.unwrap().items;
    let expired = rows.iter().find(|n| n.dedupe_key == "secrets:home-can-test:expired").unwrap();
    assert!(expired.resolved_at.is_some());
    let seq = expired.seq;
    let unknown = rows.iter().find(|n| n.dedupe_key == "secrets:unknown").unwrap();
    assert!(unknown.open);
    let unknown_seq = unknown.seq;
    std::fs::remove_file(&path).unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, Some(&path), None).await;
    let rows = h.op.notifications(None, 0, true).await.unwrap().items;
    assert_eq!(rows.iter().find(|n| n.dedupe_key == "secrets:home-can-test:expired").unwrap().seq, seq);
    let unknown = rows.iter().find(|n| n.dedupe_key == "secrets:unknown").unwrap();
    assert!(unknown.open);
    assert_eq!(unknown.seq, unknown_seq);
    assert!(rows.iter().find(|n| n.dedupe_key == "secrets:inventory-stale").unwrap().open);
    std::fs::write(&path, inventory.to_string()).unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, Some(&path), None).await;
    let rows = h.op.notifications(None, 0, true).await.unwrap().items;
    assert!(rows.iter().find(|n| n.dedupe_key == "secrets:inventory-stale").unwrap().resolved_at.is_some());
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn status_feed_checks_resolve_on_recovery_and_hold_through_errors() {
    let Some(h) = harness().await else { return };
    let h = &h;
    let doc = |status: &str| {
        let body = json!({"metadata":{"timestamp":Utc::now().to_rfc3339()},"summary":{},
            "checks":[{"id":"backup.clickhouse","status":status,"message":"no backup in 30 h"}]});
        domain::feeds::parse(body.to_string().as_bytes())
    };
    let pass = move |polled| async move {
        let eval = domain::feeds::evaluate("syndb", "s3", domain::feeds::CheckStatus::Warn, 2700, polled, Utc::now());
        fleetix_hubd::feeds::sync(&h.hub, &[("syndb".to_string(), eval)].into_iter().collect()).await.unwrap();
        h.op.notifications(None, 0, true).await.unwrap().items
    };
    let find = |rows: &[Notification], key: &str| rows.iter().find(|n| n.dedupe_key == key).cloned();

    let rows = pass(doc("fail")).await;
    let check = find(&rows, "monitor:syndb:backup.clickhouse").unwrap();
    assert!(check.open && check.severity == Severity::Critical && check.source == "monitor");
    h.op.ack_notifications(&AckNotificationsIn { ids: vec![check.id], all: false }).await.unwrap();
    let acked = find(&h.op.notifications(None, 0, true).await.unwrap().items, "monitor:syndb:backup.clickhouse").unwrap();

    // An unreadable feed raises its feed row and leaves the check exactly as it was.
    let rows = pass(Err("HTTP 403 AccessDenied".into())).await;
    let feed = find(&rows, "monitor:syndb:feed").unwrap();
    assert!(feed.open && feed.severity == Severity::Warning);
    let held = find(&rows, "monitor:syndb:backup.clickhouse").unwrap();
    assert_eq!((held.seq, held.resolved_at, held.read_at), (acked.seq, None, acked.read_at));

    // The check recovers: both rows resolve.
    let rows = pass(doc("ok")).await;
    assert!(find(&rows, "monitor:syndb:backup.clickhouse").unwrap().resolved_at.is_some());
    assert!(find(&rows, "monitor:syndb:feed").unwrap().resolved_at.is_some());

    for (table, renamed) in [("notifications", "broken_notifications"), ("broken_notifications", "notifications")] {
        domain::sqlx::query(&format!("alter table {table} rename to {renamed}")).execute(&h.hub.db).await.unwrap();
        let result = fleetix_hubd::feeds::sync(&h.hub, &Default::default()).await;
        let failed = renamed == "broken_notifications";
        assert_eq!(result.is_err(), failed);
        assert_eq!(h.hub.sync_failures().iter().any(|f| f.source == "monitor"), failed);
    }

    // The source is reserved: no API caller can fake it.
    assert!(h.op.raise_notification(&notification_in("monitor:syndb:x", "fake")).await.is_err());
}

#[tokio::test]
async fn stalled_generation_notifies_and_resolves() {
    let Some(h) = harness().await else { return };
    let item = h.brief(None).await;
    let wf = h.workflow("poster-txt2img").await;
    let input = GenerateIn { workflow_id: wf.id, inputs: json!({ "prompt": "test" }), variants: 1 };
    let old = h.op.generate(item.id, &input).await.unwrap();
    let fresh = h.op.generate(item.id, &input).await.unwrap();
    // Two statements: the trigger restamps state_since on the state change.
    for sql in [
        "update generation_requests set state = 'dispatched' where id = $1",
        "update generation_requests set state_since = now() - interval '7 hours' where id = $1",
    ] {
        domain::sqlx::query(sql).bind(old.id).execute(&h.hub.db).await.unwrap();
    }
    domain::sqlx::query("update generation_requests set state = 'running', updated_at = now() where id = $1")
        .bind(fresh.id)
        .execute(&h.hub.db)
        .await
        .unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, None, None).await;
    let rows = h.op.notifications(None, 0, true).await.unwrap().items;
    let key = format!("today:stalled:{}", old.id);
    let stalled = rows.iter().find(|n| n.dedupe_key == key).expect("old dispatched generation raises");
    assert!(stalled.open && stalled.severity == Severity::Warning);
    assert!(stalled.title.contains("Kiln story") && stalled.title.contains("dispatched"));
    assert!(stalled.body.starts_with("dispatched since "));
    assert_eq!(stalled.subject_type.as_deref(), Some("content"));
    assert_eq!(stalled.subject_id.as_deref(), Some(item.id.to_string().as_str()));
    assert!(!rows.iter().any(|n| n.dedupe_key == format!("today:stalled:{}", fresh.id)));
    domain::sqlx::query("update generation_requests set state = 'succeeded', updated_at = now() where id = $1")
        .bind(old.id)
        .execute(&h.hub.db)
        .await
        .unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, None, None).await;
    let rows = h.op.notifications(None, 0, true).await.unwrap().items;
    assert!(rows.iter().find(|n| n.dedupe_key == key).unwrap().resolved_at.is_some());
}

#[tokio::test]
async fn producer_pass_reopens_a_lapsed_snooze_and_tracks_summary_staleness() {
    let Some(h) = harness().await else { return };

    // A snoozed row is hidden; the producer pass announces it once the snooze lapses.
    let row = h.op.raise_notification(&notification_in("agent:snoozed", "wait")).await.unwrap();
    let snoozed = h.op.snooze_notification(row.id, &SnoozeNotificationIn { until: Utc::now() + chrono::Duration::hours(1) }).await.unwrap();
    assert!(!snoozed.open, "a snoozed row is not open");
    domain::sqlx::query("update notifications set snoozed_until = now() - interval '1 minute' where id = $1")
        .bind(row.id)
        .execute(&h.hub.db)
        .await
        .unwrap();

    // No summary has ever been written, so the hub source raises staleness.
    fleetix_hubd::notify_pass(&h.hub, None, None, Some(26)).await;
    let rows = h.op.notifications(None, 0, true).await.unwrap();
    let reopened = rows.items.iter().find(|n| n.id == row.id).expect("the snoozed row survives");
    assert!(reopened.snoozed_until.is_none() && reopened.open, "a lapsed snooze reopens");
    assert!(reopened.seq > snoozed.seq, "the reopen moves the feed cursor");
    let stale = rows.items.iter().find(|n| n.dedupe_key == "hub:summary-stale").expect("summary staleness is raised");
    assert!(stale.open && stale.severity == Severity::Warning && stale.source == "hub");

    // The day's summary resolves it on the next pass.
    domain::notifications::raise(&h.hub, &notification_raise("summary", "summary:2026-11-15")).await.unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, None, Some(26)).await;
    let rows = h.op.notifications(None, 0, true).await.unwrap();
    let stale = rows.items.iter().find(|n| n.dedupe_key == "hub:summary-stale").unwrap();
    assert!(stale.resolved_at.is_some() && !stale.open, "a fresh summary resolves the raise");

    // With the rule unset the source syncs empty, so nothing stale can survive.
    fleetix_hubd::notify_pass(&h.hub, None, None, None).await;
    let rows = h.op.notifications(None, 0, true).await.unwrap();
    assert!(rows.items.iter().find(|n| n.dedupe_key == "hub:summary-stale").unwrap().resolved_at.is_some());
}

#[tokio::test]
async fn stale_observations_and_quiet_rows_never_hide_a_crossed_deadline() {
    let Some(h) = harness().await else { return };
    let mut provider = renewal_seed("crossed-token", None, None);
    provider["expiry_kind"] = json!("provider");
    // Many quiet rows: unknown cadence and never-expiring credentials.
    let mut rows = vec![provider];
    for i in 0..210 {
        let mut quiet = renewal_seed(&format!("quiet-{i:03}"), None, None);
        if i % 2 == 0 {
            quiet["expiry_kind"] = json!("never");
        }
        rows.push(quiet);
    }
    seed_renewals(&h, serde_json::Value::Array(rows)).await;

    // A fresh provider answer: the credential already expired.
    let now = Utc::now();
    let expired = h
        .procedure
        .observe_renewal(
            "crossed-token",
            &ObserveRenewalIn { outcome: Observation::Date, expires_at: Some(now - chrono::Duration::days(1)), observed_at: now },
        )
        .await
        .unwrap();
    assert_eq!(expired.status, "overdue");

    // An older answer (replayed or delayed) is refused and changes nothing;
    // one already past the 48 h window is refused as stale.
    for (observed_at, expected) in [
        (now, "observation_out_of_order"),
        (now - chrono::Duration::hours(1), "observation_out_of_order"),
        (now - chrono::Duration::hours(49), "observation_stale"),
    ] {
        let stale = h
            .procedure
            .observe_renewal("crossed-token", &ObserveRenewalIn { outcome: Observation::Never, expires_at: None, observed_at })
            .await
            .unwrap_err();
        assert_eq!(code(stale), expected);
    }
    assert_eq!(renewal(&h, "crossed-token").await.status, "overdue");

    // Newer-but-stale successes cannot rebuild evidence either: an expired
    // date seen 96 h ago and a `never` seen 72 h ago are both refused, so a
    // fresh row keeps no good evidence and stays unverifiable.
    let mut fresh = renewal_seed("stale-token", None, None);
    fresh["expiry_kind"] = json!("provider");
    seed_renewals(&h, json!([fresh])).await;
    for (outcome, expires_at, hours) in [(Observation::Date, Some(now - chrono::Duration::days(1)), 96), (Observation::Never, None, 72)] {
        let refused = h
            .procedure
            .observe_renewal("stale-token", &ObserveRenewalIn { outcome, expires_at, observed_at: now - chrono::Duration::hours(hours) })
            .await
            .unwrap_err();
        assert_eq!(code(refused), "observation_stale");
    }
    let row = renewal(&h, "stale-token").await;
    assert_eq!(row.status, "unverifiable");
    assert!(row.last_good_at.is_none() && row.observed_at.is_none());

    // More than 200 quiet rows never push the overdue renewal out of Today.
    let today = h.op.today().await.unwrap();
    let item = today.renewals.iter().find(|item| item.subject_id == expired.id).expect("overdue renewal is in Today");
    assert_eq!(item.status, "overdue");
    assert_eq!(today.renewals.first().map(|item| item.subject_id), Some(expired.id), "the most urgent row comes first");
}

#[tokio::test]
async fn a_queued_pipeline_run_gets_the_pending_bound_until_it_really_runs() {
    let Some(h) = harness().await else { return };
    h.manual_pipeline();
    let item = h.brief(None).await;
    let g = h.pipeline(item.id).await;
    h.tick().await;
    let key = format!("today:stalled:{}", g.id);
    let backdate = |hours: i64| {
        let db = h.hub.db.clone();
        async move {
            domain::sqlx::query(
                "update execution_attempts set state_since = now() - make_interval(hours => $2::int)
                  where generation_request_id = $1 and state in ('submitted', 'queued', 'running')",
            )
            .bind(g.id)
            .bind(hours as i32)
            .execute(&db)
            .await
            .unwrap();
        }
    };
    let stalled = || async {
        fleetix_hubd::notify_pass(&h.hub, None, None, None).await;
        h.op.notifications(None, 0, true).await.unwrap().items.into_iter().find(|n| n.dedupe_key == key && n.open)
    };

    // The pipeline reports Pending: the hub shows the generation as running,
    // but a queued run is judged by the 6 h pending bound, not the 2 h one.
    assert_eq!(h.pipeline_receipt(g.id, JobStatus::Queued, Vec::new()).await.unwrap().state, GenerationState::Running);
    backdate(3).await;
    assert!(stalled().await.is_none(), "3 h in the queue is within the pending bound");
    backdate(7).await;
    let queued = stalled().await.expect("7 h in the queue is stalled");
    assert!(queued.body.starts_with("queued since "), "{}", queued.body);

    // Execution starts: the running clock starts now, not when it was queued.
    h.pipeline_receipt(g.id, JobStatus::Running, Vec::new()).await.unwrap();
    assert!(stalled().await.is_none(), "a run that just started is not stalled");
    backdate(3).await;
    let running = stalled().await.expect("3 h of execution is stalled");
    assert!(running.body.starts_with("running since "), "{}", running.body);
}

#[tokio::test]
async fn member_renewals_are_private_and_produced() {
    let Some(h) = harness().await else { return };
    domain::system::issue_token(&h.hub.db, "dejana", Role::Member, Some("member-renewals".into())).await.unwrap();
    domain::system::issue_token(&h.hub.db, "other", Role::Member, Some("other-renewals".into())).await.unwrap();
    let member = HubClient::new(&h.url, "member-renewals");
    let other = HubClient::new(&h.url, "other-renewals");
    assert_eq!(
        code(member.sync_notifications(&SyncNotificationsIn { source: "renewals".into(), items: vec![] }).await.unwrap_err()),
        "reserved_key"
    );
    assert_eq!(code(member.raise_notification(&notification_in("renewal:private:overdue", "fake")).await.unwrap_err()), "reserved_key");
    let mut private = renewal_seed("private", Some(30), Some(Utc::now() - chrono::Duration::days(1)));
    private["owner"] = json!("dejana");
    let mut provider = renewal_seed("private-provider", None, None);
    provider["owner"] = json!("dejana");
    provider["expiry_kind"] = json!("provider");
    let mut removed = renewal_seed("removed", Some(30), Some(Utc::now() - chrono::Duration::days(1)));
    removed["owner"] = json!("dejana");
    let mut last = renewal_seed("last", Some(30), Some(Utc::now() - chrono::Duration::days(1)));
    last["owner"] = json!("other");
    seed_renewals(&h, json!([private.clone(), provider, removed, last, renewal_seed("public", Some(30), None)])).await;
    let own = member.renewals().await.unwrap();
    assert_eq!(own.len(), 3);
    assert_eq!(other.renewals().await.unwrap().len(), 1);
    assert!(h.op.renewals().await.unwrap().iter().all(|r| r.key != "private"));
    assert!(h.agent.renewals().await.unwrap().iter().all(|r| r.key != "private"));
    let id = own.iter().find(|r| r.key == "private").unwrap().id;
    assert!(!h.op.today().await.unwrap().renewals.iter().any(|r| r.subject_id == id));
    assert_eq!(code(h.op.renewal_renewed("private", &RenewalRenewedIn { due_at: None }).await.unwrap_err()), "not_found");
    assert_eq!(code(member.renewal_renewed("public", &RenewalRenewedIn { due_at: None }).await.unwrap_err()), "not_found");
    assert_eq!(code(other.renewal_renewed("private", &RenewalRenewedIn { due_at: None }).await.unwrap_err()), "not_found");
    let observation = ObserveRenewalIn { outcome: Observation::Never, expires_at: None, observed_at: Utc::now() };
    assert_eq!(code(h.op.observe_renewal("private-provider", &observation).await.unwrap_err()), "not_found");
    assert_eq!(code(member.observe_renewal("private-provider", &observation).await.unwrap_err()), "forbidden");
    h.procedure.observe_renewal("private-provider", &observation).await.unwrap();
    assert_eq!(code(h.op.get::<Vec<HistoryEntry>>(&format!("/history/renewal/{id}")).await.unwrap_err()), "not_found");
    assert_eq!(code(h.agent.get::<Vec<HistoryEntry>>(&format!("/history/renewal/{id}")).await.unwrap_err()), "not_found");
    assert_eq!(code(member.get::<Vec<HistoryEntry>>(&format!("/history/renewal/{id}")).await.unwrap_err()), "forbidden");
    fleetix_hubd::notify_pass(&h.hub, None, None, None).await;
    let notes = member.notifications(None, 0, true).await.unwrap();
    assert!(notes.items.iter().any(|n| n.dedupe_key == "member:dejana:renewal:private:overdue" && n.severity == Severity::Critical));
    assert!(h.op.notifications(None, 0, true).await.unwrap().items.iter().all(|n| !n.dedupe_key.contains("private")));
    assert_eq!(code(h.op.get::<NotificationPage>("/notifications?owner=dejana&state=all").await.unwrap_err()), "forbidden");
    let private_note = notes.items.iter().find(|n| n.dedupe_key == "member:dejana:renewal:private:overdue").unwrap();
    let ack = AckNotificationsIn { ids: vec![private_note.id], all: false };
    assert_eq!(code(h.op.post::<_, NotificationPage>("/notifications/ack?owner=dejana", &ack).await.unwrap_err()), "forbidden");
    let until = SnoozeNotificationIn { until: Utc::now() + chrono::Duration::hours(1) };
    assert_eq!(
        code(h.op.post::<_, Notification>(&format!("/notifications/{}/snooze?owner=dejana", private_note.id), &until).await.unwrap_err()),
        "forbidden"
    );
    assert_eq!(
        code(
            h.op.post::<_, NotificationPage>("/notifications/ack?owner=dejana", &AckNotificationsIn { ids: vec![], all: true })
                .await
                .unwrap_err()
        ),
        "forbidden"
    );
    assert!(member.notifications(None, 0, true).await.unwrap().items.iter().all(|n| n.read_at.is_none()));
    assert!(notes.items.iter().any(|n| n.dedupe_key == "member:dejana:renewal:removed:overdue" && n.resolved_at.is_none()));
    domain::sqlx::query("delete from renewals where key = 'removed'").execute(&h.hub.db).await.unwrap();
    assert!(
        other
            .notifications(None, 0, true)
            .await
            .unwrap()
            .items
            .iter()
            .any(|n| n.dedupe_key == "member:other:renewal:last:overdue" && n.resolved_at.is_none())
    );
    domain::sqlx::query("delete from renewals where key = 'last'").execute(&h.hub.db).await.unwrap();
    member.renewal_renewed("private", &RenewalRenewedIn { due_at: None }).await.unwrap();
    fleetix_hubd::notify_pass(&h.hub, None, None, None).await;
    assert!(
        member
            .notifications(None, 0, true)
            .await
            .unwrap()
            .items
            .iter()
            .any(|n| n.dedupe_key == "member:dejana:renewal:private:overdue" && n.resolved_at.is_some())
    );
    assert!(
        member
            .notifications(None, 0, true)
            .await
            .unwrap()
            .items
            .iter()
            .any(|n| n.dedupe_key == "member:dejana:renewal:removed:overdue" && n.resolved_at.is_some())
    );
    private["owner"] = serde_json::Value::Null;
    assert!(
        other
            .notifications(None, 0, true)
            .await
            .unwrap()
            .items
            .iter()
            .any(|n| n.dedupe_key == "member:other:renewal:last:overdue" && n.resolved_at.is_some())
    );
    // Ownership is fixed once a renewal exists: a re-seed cannot publish it.
    let seed: bootstrap::Seed = serde_json::from_value(json!({ "renewals": [private] })).unwrap();
    assert!(bootstrap::apply_seed(&h.hub, &seed, "fixture-company").await.is_err());
    assert!(h.op.renewals().await.unwrap().iter().all(|r| r.key != "private"));
    // Her acknowledgements never reach the operator's notification history.
    member.ack_notifications(&AckNotificationsIn { ids: vec![], all: true }).await.unwrap();
    let history: Vec<HistoryEntry> = h.op.get("/history/notification/*").await.unwrap();
    assert!(history.iter().all(|e| !e.actor.starts_with("member:")), "{history:?}");
    // A deleted member renewal keeps its history hidden.
    domain::sqlx::query("delete from renewals where key = 'private'").execute(&h.hub.db).await.unwrap();
    assert_eq!(code(h.op.get::<Vec<HistoryEntry>>(&format!("/history/renewal/{id}")).await.unwrap_err()), "not_found");
}

#[tokio::test]
async fn member_renewal_producer_rejects_legacy_key_collision() {
    let Some(h) = harness().await else { return };
    let mut private = renewal_seed("collision", Some(30), None);
    private["owner"] = json!("dejana");
    seed_renewals(&h, json!([private])).await;
    domain::sqlx::query("insert into notifications (id, company_id, source, dedupe_key, severity, title, owner) values ($1, $2, 'member:dejana:agent', 'member:dejana:renewal:collision:unknown', 'info', 'old', 'dejana')")
        .bind(Uuid::new_v4()).bind(&h.hub.config.company_id).execute(&h.hub.db).await.unwrap();
    assert!(domain::notifications::sync_member_renewals(&h.hub).await.is_err());
    let title: String =
        domain::sqlx::query_scalar("select title from notifications where dedupe_key = 'member:dejana:renewal:collision:unknown'")
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
    assert_eq!(title, "old");
}

async fn fleet_harness() -> Option<H> {
    let db = fresh_db().await?;
    let assets = std::env::temp_dir().join(format!("ihub-test-{}", Uuid::new_v4()));
    tokio::fs::create_dir_all(&assets).await.unwrap();
    Some(
        start_with(&db, &assets, |s| {
            s.fleet_status_file = Some(assets.join("fleet.json"));
            s.fleet_issues = Some(domain::FleetIssues {
                company_id: "ops-co".into(),
                project_id: Some("ops-project".into()),
                assignee_agent_id: Some("ops-agent".into()),
                ..Default::default()
            });
        })
        .await,
    )
}

fn fleet_snapshot() -> serde_json::Value {
    json!({"schemaVersion": 1, "generatedAt": Utc::now(), "hosts": [], "monitoring": {}})
}

fn fleet_host(name: &str, health: &str, failures: &[&str]) -> serde_json::Value {
    json!({"name": name, "health": health, "failures": failures, "checkedAt": Utc::now()})
}

impl H {
    async fn write_fleet(&self, snapshot: &serde_json::Value) {
        tokio::fs::write(self.assets.join("fleet.json"), snapshot.to_string()).await.unwrap();
    }

    async fn notify_fleet(&self) {
        fleetix_hubd::notify_pass(&self.hub, Some(&self.assets.join("fleet.json")), None, None).await;
    }

    async fn notification(&self, key: &str) -> Notification {
        self.op
            .notifications(None, 0, true)
            .await
            .unwrap()
            .items
            .into_iter()
            .find(|n| n.dedupe_key == key)
            .unwrap_or_else(|| panic!("missing notification {key}"))
    }

    async fn fleet_episode(&self, key: &str) -> (String, Option<String>, Option<String>) {
        domain::sqlx::query_as(
            "select state, paperclip_status, escalation_reason from fleet_issue_episodes where condition_key = $1 order by opened_at desc limit 1",
        )
        .bind(key).fetch_one(&self.hub.db).await.unwrap()
    }

    async fn has_notification(&self, key: &str) -> bool {
        self.op.notifications(None, 0, true).await.unwrap().items.iter().any(|note| note.dedupe_key == key)
    }
}

#[tokio::test]
async fn fleet_snapshot_to_paperclip_episode_recovers_and_refiles_on_recurrence() {
    let Some(h) = fleet_harness().await else { return };
    let board = h.fx.paperclip.as_ref().unwrap();
    let key = "fleet:host:edge";
    let mut snapshot = fleet_snapshot();
    snapshot["hosts"] = json!([fleet_host("edge", "degraded", &["disk", "service"])]);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    assert!(!h.has_notification(key).await);
    h.tick().await;
    let first = board.issue("fixture-issue-1").unwrap();
    let first_request = board.issue_requests().pop().unwrap();
    assert_eq!(first_request.company_id, "ops-co");
    assert_eq!(first_request.project_id.as_deref(), Some("ops-project"));
    assert_eq!(first_request.assignee_agent_id.as_deref(), Some("ops-agent"));
    assert_eq!(first.priority.as_deref(), Some("high"));
    h.notify_fleet().await;
    assert!(!h.has_notification(key).await, "backlog is still Paperclip's responsibility");

    snapshot["hosts"] = json!([fleet_host("edge", "unreachable", &["service", "network", "power"])]);
    h.write_fleet(&snapshot).await;
    for _ in 0..2 {
        h.notify_fleet().await;
        h.tick().await;
    }
    assert_eq!(board.issue_requests().len(), 1);
    let comments = board.issue_comments();
    assert_eq!(comments.len(), 1);
    assert_eq!(comments[0].issue_id, first.reference.id);
    assert!(comments[0].body.contains("**Added:**\n- network\n- power"));
    assert!(comments[0].body.contains("**Removed:**\n- disk"));
    assert!(comments[0].body.ends_with("network\npower\nservice"));
    assert_eq!(board.issue(first.reference.id.as_str()).unwrap().priority.as_deref(), Some("critical"));
    board.edit_issue_view(&first.reference.id, |issue| issue.status = "blocked".into()).unwrap();
    h.notify_fleet().await;
    let note = h.notification(key).await;
    assert_eq!(note.url, first.reference.url);
    assert!(note.body.starts_with("Paperclip marked the issue blocked."));

    // Neither a missing snapshot nor an expected offline host proves recovery.
    tokio::fs::remove_file(h.assets.join("fleet.json")).await.unwrap();
    h.notify_fleet().await;
    assert!(h.notification(key).await.resolved_at.is_none());
    assert_eq!(h.fleet_episode("fleet:stale").await.0, "open");
    assert!(!h.has_notification("fleet:stale").await);
    snapshot["hosts"] = json!([]);
    snapshot["expectedOfflineHosts"] = json!(["laptop", "spare"]);
    snapshot["offlineHosts"] = json!([{"name": "edge"}, {"name": "spare"}]);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    assert_eq!(h.fleet_episode(key).await.0, "open");
    assert!(h.notification(key).await.resolved_at.is_none());
    assert_eq!(h.fleet_episode("fleet:stale").await.0, "resolved");
    h.tick().await;
    assert_eq!(board.issue(first.reference.id.as_str()).unwrap().status, "blocked");

    snapshot["hosts"] = json!([fleet_host("edge", "healthy", &[])]);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    assert!(h.notification(key).await.resolved_at.is_some());
    h.tick().await;
    assert_eq!(board.issue(first.reference.id.as_str()).unwrap().status, "done");
    assert!(board.issue_updates().iter().any(|u| {
        u.issue_id == first.reference.id
            && u.status.as_deref() == Some("done")
            && u.comment.as_deref().is_some_and(|text| text.contains("Fleet condition cleared"))
    }));

    snapshot = fleet_snapshot();
    snapshot["hosts"] = json!([fleet_host("edge", "degraded", &["disk", "service"])]);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    assert!(h.notification(key).await.resolved_at.is_some(), "recurrence starts with Paperclip");
    h.tick().await;
    let requests = board.issue_requests();
    let recurrence = requests.iter().filter(|r| r.title.starts_with("Fleet: fleet:host:edge")).collect::<Vec<_>>();
    assert_eq!(recurrence.len(), 2);
    assert_ne!(recurrence[0].origin_key, recurrence[1].origin_key);
    assert_ne!(recurrence[0].title, recurrence[1].title);
    let new_issue = board.issue("fixture-issue-2").unwrap();
    assert_ne!(new_issue.reference.url, first.reference.url);
    board.edit_issue_view(&new_issue.reference.id, |issue| issue.status = "blocked".into()).unwrap();
    h.notify_fleet().await;
    let reopened = h.notification(key).await;
    assert_eq!(reopened.id, note.id);
    assert_eq!(reopened.url, new_issue.reference.url);
    assert!(reopened.open && reopened.seq > note.seq);
}

#[tokio::test]
async fn fleet_escalates_remote_blockers_and_bounds_delivery_or_progress_waits() {
    use domain::ports::{PaperclipIssueView, PortError};

    let Some(h) = fleet_harness().await else { return };
    let board = h.fx.paperclip.as_ref().unwrap();
    let immediate = [
        ("blocked", json!({"status":"blocked"}), "paperclip_blocked"),
        ("cancelled", json!({"status":"cancelled"}), "paperclip_cancelled"),
        ("failed", json!({"interruption":{"state":"failed"}}), "paperclip_failed"),
        ("user-state", json!({"interruption":{"state":"waiting_for_user"}}), "paperclip_waiting_for_user"),
        ("user-owner", json!({"interruption":{"responsibility":"user"}}), "paperclip_waiting_for_user"),
        ("execution", json!({"executionBlocker":{"cause":"test"}}), "paperclip_execution_blocked"),
        ("blocker", json!({"blockerAttention":{"state":"stalled"}}), "paperclip_blocker_stalled"),
        ("review", json!({"reviewAttention":{"state":"stalled"}}), "paperclip_review_stalled"),
        ("handoff", json!({"successfulRunHandoff":{"state":"escalated"}}), "paperclip_handoff_escalated"),
    ];
    let delayed = ["done", "delivery", "missing", "offline", "rejected", "backlog"];
    let mut snapshot = fleet_snapshot();
    snapshot["hosts"] = json!(
        immediate.iter().map(|(host, _, _)| *host).chain(delayed).map(|host| fleet_host(host, "degraded", &["fault"])).collect::<Vec<_>>()
    );
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    domain::sqlx::query("update outbox set next_attempt_at = 'infinity' where payload->>'origin_key' like '%:host:delivery:%'")
        .execute(&h.hub.db)
        .await
        .unwrap();
    h.tick().await;
    let issue_id = |host: &str| {
        domain::sqlx::query_scalar::<_, String>("select paperclip_issue_id from fleet_issue_episodes where condition_key = $1")
            .bind(format!("fleet:host:{host}"))
            .fetch_one(&h.hub.db)
    };
    for (host, view, _) in &immediate {
        let id = issue_id(host).await.unwrap();
        let view: PaperclipIssueView = serde_json::from_value(view.clone()).unwrap();
        board
            .edit_issue_view(&id, |current| {
                *current = PaperclipIssueView { status: if view.status.is_empty() { "in_progress".into() } else { view.status }, ..view }
            })
            .unwrap();
    }
    let done = issue_id("done").await.unwrap();
    board.edit_issue_view(&done, |issue| issue.status = "done".into()).unwrap();
    for (host, error) in [
        ("missing", PortError::NotFound),
        ("offline", PortError::Unreachable("offline".into())),
        ("rejected", PortError::Rejected { status: 503, message: "unavailable".into() }),
    ] {
        board.set_issue_read_error(&issue_id(host).await.unwrap(), Some(error));
    }

    h.notify_fleet().await;
    for (host, _, reason) in immediate {
        let key = format!("fleet:host:{host}");
        assert_eq!(h.fleet_episode(&key).await.2.as_deref(), Some(reason));
        assert!(h.notification(&key).await.url.is_some());
    }
    let waiting_key = "fleet:host:user-state";
    let waiting = issue_id("user-state").await.unwrap();
    board.edit_issue_view(&waiting, |issue| *issue = serde_json::from_value(json!({})).unwrap()).unwrap();
    h.notify_fleet().await;
    assert_eq!(h.fleet_episode(waiting_key).await.2.as_deref(), Some("paperclip_waiting_for_user"));
    assert!(h.notification(waiting_key).await.open);
    board
        .edit_issue_view(&waiting, |issue| {
            issue.status = "in_progress".into();
            issue.interruption = None;
        })
        .unwrap();
    let checked_at = || {
        domain::sqlx::query_scalar::<_, chrono::DateTime<Utc>>(
            "select paperclip_checked_at from fleet_issue_episodes where condition_key = $1",
        )
        .bind(waiting_key)
        .fetch_one(&h.hub.db)
    };
    let mut last_check = checked_at().await.unwrap();
    for error in [PortError::Unreachable("offline".into()), PortError::NotFound] {
        board.set_issue_read_error(&waiting, Some(error));
        h.notify_fleet().await;
        assert_eq!(h.fleet_episode(waiting_key).await.2.as_deref(), Some("paperclip_waiting_for_user"));
        assert!(h.notification(waiting_key).await.open);
        let checked = checked_at().await.unwrap();
        assert!(checked > last_check, "failed reads must advance polling rotation");
        last_check = checked;
    }
    board.set_issue_read_error(&waiting, None);
    h.notify_fleet().await;
    assert_eq!(h.fleet_episode(waiting_key).await, ("open".into(), Some("in_progress".into()), None));
    assert!(h.notification(waiting_key).await.resolved_at.is_some());
    let blocked_key = "fleet:host:blocked";
    let blocked_id = issue_id("blocked").await.unwrap();
    board.edit_issue_view(&blocked_id, |issue| issue.status = "done".into()).unwrap();
    h.notify_fleet().await;
    assert_eq!(h.fleet_episode(blocked_key).await, ("open".into(), Some("done".into()), None));
    assert!(h.notification(blocked_key).await.resolved_at.is_some());
    for host in delayed {
        assert!(!h.has_notification(&format!("fleet:host:{host}")).await, "{host} is still within its grace window");
    }
    assert_eq!(h.fleet_episode("fleet:host:missing").await, ("open".into(), Some("not_found".into()), None));
    let done_seen = || {
        domain::sqlx::query_scalar::<_, Option<chrono::DateTime<Utc>>>(
            "select paperclip_done_seen_at from fleet_issue_episodes where condition_key = 'fleet:host:done'",
        )
        .fetch_one(&h.hub.db)
    };
    let first_seen = done_seen().await.unwrap().unwrap();
    h.notify_fleet().await;
    assert_eq!(done_seen().await.unwrap(), Some(first_seen));
    board.edit_issue_view(&done, |issue| issue.status = "in_progress".into()).unwrap();
    h.notify_fleet().await;
    assert_eq!(done_seen().await.unwrap(), None);
    board.edit_issue_view(&done, |issue| issue.status = "done".into()).unwrap();
    h.notify_fleet().await;
    let now = Utc::now();
    let seen = now - chrono::Duration::minutes(16);
    let last_live = seen - chrono::Duration::minutes(1);
    domain::sqlx::query(
        "update fleet_issue_episodes set paperclip_done_seen_at = $1, last_observed_at = $2 where condition_key = 'fleet:host:done'",
    )
    .bind(seen)
    .bind(last_live)
    .execute(&h.hub.db)
    .await
    .unwrap();
    let done_key = "fleet:host:done";
    tokio::fs::remove_file(h.assets.join("fleet.json")).await.unwrap();
    h.notify_fleet().await;
    assert_eq!(h.fleet_episode(done_key).await, ("open".into(), Some("done".into()), None));
    let mut stale = snapshot.clone();
    stale["generatedAt"] = json!(last_live);
    h.write_fleet(&stale).await;
    for _ in 0..2 {
        h.notify_fleet().await;
        assert_eq!(h.fleet_episode(done_key).await.2, None);
    }
    let mut offline = snapshot.clone();
    offline["hosts"].as_array_mut().unwrap().retain(|host| host["name"] != "done");
    offline["expectedOfflineHosts"] = json!(["done"]);
    offline["generatedAt"] = json!(now);
    offline["offlineHosts"] = json!([{"name":"done", "lastHealth":"degraded", "lastSeen":last_live}]);
    h.write_fleet(&offline).await;
    for _ in 0..2 {
        h.notify_fleet().await;
        assert_eq!(h.fleet_episode(done_key).await.2, None);
    }
    let pre_grace = seen + chrono::Duration::minutes(2);
    snapshot["generatedAt"] = json!(pre_grace);
    let done_host = |snapshot: &mut serde_json::Value, at| {
        snapshot["hosts"].as_array_mut().unwrap().iter_mut().find(|host| host["name"] == "done").unwrap()["checkedAt"] = json!(at);
    };
    done_host(&mut snapshot, pre_grace);
    h.write_fleet(&snapshot).await;
    for _ in 0..2 {
        h.notify_fleet().await;
        assert_eq!(h.fleet_episode(done_key).await.2, None);
    }
    snapshot["generatedAt"] = json!(now);
    done_host(&mut snapshot, now);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    for (host, age) in
        [("delivery", "30 minutes"), ("missing", "2 hours"), ("offline", "2 hours"), ("rejected", "2 hours"), ("backlog", "2 hours")]
    {
        domain::sqlx::query("update fleet_issue_episodes set opened_at = now() - $2::interval where condition_key = $1")
            .bind(format!("fleet:host:{host}"))
            .bind(age)
            .execute(&h.hub.db)
            .await
            .unwrap();
    }
    // A linked episode already over its deadline must escalate locally, without
    // letting a remote result decide the reason. The offline case still errors.
    board.edit_issue_view(&issue_id("backlog").await.unwrap(), |issue| issue.status = "blocked".into()).unwrap();
    h.notify_fleet().await;
    for (host, reason) in [
        ("done", "paperclip_done_unsolved"),
        ("delivery", "paperclip_delivery_timeout"),
        ("missing", "paperclip_timeout"),
        ("offline", "paperclip_timeout"),
        ("rejected", "paperclip_timeout"),
        ("backlog", "paperclip_timeout"),
    ] {
        let key = format!("fleet:host:{host}");
        let episode = h.fleet_episode(&key).await;
        assert_eq!((episode.0.as_str(), episode.2.as_deref()), ("open", Some(reason)));
        assert_eq!(h.notification(&key).await.url.is_some(), host != "delivery");
    }
    let delivery_key = "fleet:host:delivery";
    let timed_out = h.notification(delivery_key).await;
    domain::sqlx::query("update outbox set next_attempt_at = now() where payload->>'origin_key' like '%:host:delivery:%'")
        .execute(&h.hub.db)
        .await
        .unwrap();
    h.tick().await;
    let linked = h.notification(delivery_key).await;
    assert_eq!(linked.seq, timed_out.seq);
    assert!(linked.url.is_some());
    h.notify_fleet().await;
    assert!(h.notification(delivery_key).await.resolved_at.is_some());
    assert_eq!(h.fleet_episode(delivery_key).await.0, "open");
}

#[tokio::test]
async fn fresh_snapshots_do_not_make_carried_fleet_failures_fresh_observations() {
    let Some(h) = fleet_harness().await else { return };
    let board = h.fx.paperclip.as_ref().unwrap();
    let now = chrono::DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap();
    let seen = now - chrono::Duration::minutes(16);
    let old_finish = seen - chrono::Duration::minutes(1);
    let mut snapshot = fleet_snapshot();
    snapshot["generatedAt"] = json!(now - chrono::Duration::minutes(1));
    snapshot["monitoring"]["alerts"] = json!([{"key":"api", "name":"API", "group":"test", "detail":["fault"]}]);
    snapshot["nightly"] = json!({"startedAt": old_finish - chrono::Duration::hours(1), "finishedAt": old_finish, "error":"failed"});
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    h.tick().await;

    let alert = "fleet:alert:api";
    let nightly = "fleet:nightly";
    for key in [alert, nightly] {
        let issue_id: String = domain::sqlx::query_scalar(
            "update fleet_issue_episodes set paperclip_done_seen_at = $1 where condition_key = $2 returning paperclip_issue_id",
        )
        .bind(seen)
        .bind(key)
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
        board.edit_issue_view(&issue_id, |issue| issue.status = "done".into()).unwrap();
    }
    let observed_at = |key| {
        domain::sqlx::query_scalar::<_, Option<chrono::DateTime<Utc>>>(
            "select last_observed_at from fleet_issue_episodes where condition_key = $1",
        )
        .bind(key)
        .fetch_one(&h.hub.db)
    };
    snapshot["generatedAt"] = json!(now);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    h.notify_fleet().await;
    assert_eq!(observed_at(alert).await.unwrap(), None);
    assert_eq!(observed_at(nightly).await.unwrap(), Some(old_finish));
    for key in [alert, nightly] {
        assert_eq!(h.fleet_episode(key).await, ("open".into(), Some("done".into()), None));
    }

    snapshot["nightly"] = json!({"startedAt": seen, "finishedAt": now, "error":"failed again"});
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    assert_eq!(observed_at(nightly).await.unwrap(), Some(now));
    h.notify_fleet().await;
    assert_eq!(h.fleet_episode(nightly).await.2.as_deref(), Some("paperclip_done_unsolved"));
    assert_eq!(h.fleet_episode(alert).await.2, None);
}

#[tokio::test]
async fn fleet_recovery_without_an_alert_and_upgrade_hide_unescalated_legacy_notifications() {
    let Some(h) = fleet_harness().await else { return };
    let board = h.fx.paperclip.as_ref().unwrap();
    let mut snapshot = fleet_snapshot();
    snapshot["hosts"] = json!([fleet_host("legacy", "degraded", &["disk"]), fleet_host("quiet", "degraded", &["disk"])]);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    h.tick().await;

    let legacy_key = "fleet:host:legacy";
    let quiet_key = "fleet:host:quiet";
    domain::notifications::raise(&h.hub, &notification_raise("fleet", legacy_key)).await.unwrap();
    let legacy_note = h.notification(legacy_key).await;
    domain::sqlx::query("update fleet_issue_episodes set notification_id = $1 where condition_key = $2")
        .bind(legacy_note.id)
        .bind(legacy_key)
        .execute(&h.hub.db)
        .await
        .unwrap();
    let quiet_id: String = domain::sqlx::query_scalar("select paperclip_issue_id from fleet_issue_episodes where condition_key = $1")
        .bind(quiet_key)
        .fetch_one(&h.hub.db)
        .await
        .unwrap();
    board.edit_issue_view(&quiet_id, |issue| issue.status = "done".into()).unwrap();

    tokio::fs::remove_file(h.assets.join("fleet.json")).await.unwrap();
    h.notify_fleet().await;
    assert!(h.notification(legacy_key).await.resolved_at.is_some());
    assert_eq!(h.fleet_episode(legacy_key).await.0, "open");
    assert_eq!(h.fleet_episode(quiet_key).await, ("open".into(), Some("done".into()), None));
    assert!(!h.has_notification(quiet_key).await);

    let mut expected = fleet_snapshot();
    expected["expectedOfflineHosts"] = json!(["legacy"]);
    expected["offlineHosts"] = json!([{"name":"legacy"}]);
    h.write_fleet(&expected).await;
    h.notify_fleet().await;
    assert_eq!(h.fleet_episode(legacy_key).await.0, "open");
    assert_eq!(h.fleet_episode(quiet_key).await.0, "resolved");
    h.tick().await;
    assert!(board.issue_updates().iter().any(|update| { update.issue_id == quiet_id && update.status.as_deref() == Some("done") }));
    assert!(!h.has_notification(quiet_key).await);
}

#[tokio::test]
async fn fleet_pass_maps_snapshot_signals_to_notification_severity_and_paperclip_priority() {
    let Some(h) = fleet_harness().await else { return };
    let board = h.fx.paperclip.as_ref().unwrap();
    let now = Utc::now();
    let mut snapshot = fleet_snapshot();
    snapshot["generatedAt"] = json!(now - chrono::Duration::minutes(30));
    snapshot["hosts"] = json!([fleet_host("down", "unreachable", &[]), fleet_host("edge", "degraded", &[])]);
    snapshot["monitoring"] = json!({
        "error": "monitor read failed",
        "alerts": [
            {"key": "api", "name": "API", "group": "test", "detail": ["first"]},
            {"key": "api", "name": "API", "group": "test", "detail": ["second"]}
        ]
    });
    snapshot["offlineHosts"] = json!([{"name": "laptop", "offlineSince": now - chrono::Duration::days(8)}]);
    snapshot["hostWarnings"] = json!({"edge": ["configuration drift"]});
    snapshot["probeCoverage"] = json!({"edge": {"sectionsFailed": ["systemd"], "userBusErrors": ["no user bus"]}});
    snapshot["nightly"] = json!({"startedAt": now - chrono::Duration::hours(5)});
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    h.tick().await;
    let requests = board.issue_requests();
    assert!(!h.op.notifications(None, 0, false).await.unwrap().items.iter().any(|note| note.source == "fleet"));
    for n in 1..=requests.len() {
        board.edit_issue_view(&format!("fixture-issue-{n}"), |issue| issue.status = "blocked".into()).unwrap();
    }
    h.notify_fleet().await;
    for (key, severity, priority) in [
        ("host:down", Severity::Critical, Some("critical")),
        ("host:edge", Severity::Warning, Some("high")),
        ("stale", Severity::Critical, Some("high")),
        ("monitoring", Severity::Critical, Some("high")),
        ("alert:api", Severity::Warning, Some("high")),
        ("offline:laptop", Severity::Warning, Some("medium")),
        ("probe:edge", Severity::Warning, Some("medium")),
        ("nightly:stalled", Severity::Warning, Some("medium")),
    ] {
        let note = h.notification(&format!("fleet:{key}")).await;
        assert_eq!(note.severity, severity, "{key}");
        assert_eq!(note.url.is_some(), priority.is_some(), "{key}");
        let title = format!("Fleet: fleet:{key}");
        let matching: Vec<_> = requests.iter().filter(|r| r.title == title).collect();
        assert_eq!(matching.len(), usize::from(priority.is_some()), "{key}");
        assert_eq!(matching.first().and_then(|r| r.priority.as_deref()), priority, "{key}");
    }
    assert_eq!(requests.len(), 8);
    assert!(h.hub.sync_failures().is_empty(), "duplicate alert keys must not abort the pass");
    let alert = h.notification("fleet:alert:api").await;
    assert!(alert.body.contains("first") && alert.body.contains("second"));
    let probe = h.notification("fleet:probe:edge").await;
    assert!(probe.body.contains("systemd") && probe.body.contains("no user bus"));
    assert!(!h.has_notification("fleet:warn:edge").await);

    snapshot["probeCoverage"] = json!({});
    snapshot["offlineHosts"] = json!([{"name": "edge"}]);
    snapshot["monitoring"]["alerts"][0]["detail"] = json!(["first", "first"]);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    h.tick().await;
    assert!(h.notification("fleet:probe:edge").await.open, "an offline host has not recovered its probes");
    assert_eq!(h.notification("fleet:alert:api").await.seq, alert.seq, "duplicate detail must not change evidence");
    assert!(!board.issue_comments().iter().any(|comment| comment.body.contains("Alert: API")));

    snapshot["nightly"]["finishedAt"] = json!(now);
    snapshot["nightly"]["error"] = json!("update failed");
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    h.tick().await;
    assert!(!h.op.notifications(None, 0, false).await.unwrap().items.iter().any(|n| n.dedupe_key.starts_with("fleet:nightly:")));
    board.edit_issue_view(&format!("fixture-issue-{}", board.issue_requests().len()), |issue| issue.status = "blocked".into()).unwrap();
    h.notify_fleet().await;
    assert!(h.notification("fleet:nightly:stalled").await.resolved_at.is_some());
    let failed =
        h.op.notifications(None, 0, false).await.unwrap().items.into_iter().find(|n| n.dedupe_key.starts_with("fleet:nightly:")).unwrap();
    assert_eq!(failed.severity, Severity::Warning);
    assert!(failed.url.is_some());
    let request = board.issue_requests().pop().unwrap();
    assert_eq!(request.title, "Fleet: fleet:nightly");
    assert_eq!(request.priority.as_deref(), Some("medium"));
}

#[tokio::test]
async fn exhausted_fleet_create_is_rearmed_by_the_next_notify_pass() {
    let Some(h) = fleet_harness().await else { return };
    let board = h.fx.paperclip.as_ref().unwrap();
    let mut snapshot = fleet_snapshot();
    snapshot["hosts"] = json!([fleet_host("edge", "degraded", &["disk"])]);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    let (id, origin): (Uuid, String) = domain::sqlx::query_as(
        "update outbox set attempts = $1 where topic = 'paperclip.create_issue' returning id, payload->>'origin_key'",
    )
    .bind(domain::outbox::MAX_ATTEMPTS - 1)
    .fetch_one(&h.hub.db)
    .await
    .unwrap();
    board.unreachable.store(true, std::sync::atomic::Ordering::SeqCst);
    h.tick().await;
    let state: String = domain::sqlx::query_scalar("select state from outbox where id = $1").bind(id).fetch_one(&h.hub.db).await.unwrap();
    assert_eq!(state, "dead");
    board.unreachable.store(false, std::sync::atomic::Ordering::SeqCst);
    h.notify_fleet().await;
    let escalated = h.notification("fleet:host:edge").await;
    assert!(escalated.open && escalated.url.is_none());
    assert!(escalated.body.starts_with("Paperclip issue delivery failed."));
    let aggregate = h.notification("today:failed:outbox:paperclip").await;
    assert_eq!(aggregate.severity, Severity::Critical);
    assert!(aggregate.body.contains("paperclip.create_issue"));
    h.tick().await;
    let requests = board.issue_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].origin_key, origin, "retry a possibly committed remote create with the same idempotency key");
    assert!(h.notification("fleet:host:edge").await.url.is_some());
    assert_eq!(h.notification("fleet:host:edge").await.seq, escalated.seq, "linking a URL must not announce the row again");
    h.notify_fleet().await;
    assert!(h.notification("today:failed:outbox:paperclip").await.resolved_at.is_some(), "the delivered replay supersedes dead g0");
    assert!(h.notification("fleet:host:edge").await.resolved_at.is_some());
    assert_eq!(h.fleet_episode("fleet:host:edge").await.2, None);
    let rows: Vec<String> = domain::sqlx::query_scalar("select state from outbox where topic = 'paperclip.create_issue' order by state")
        .fetch_all(&h.hub.db)
        .await
        .unwrap();
    assert_eq!(rows, ["dead", "delivered"]);
}

#[tokio::test]
async fn paperclip_routing_and_dead_deliveries_are_reported_separately() {
    let Some(h) = fleet_harness().await else { return };
    let board = h.fx.paperclip.as_ref().unwrap();
    let mut snapshot = fleet_snapshot();
    h.write_fleet(&snapshot).await;
    let routing = "paperclip:routing:error";
    let delivery = "paperclip:delivery:error";
    let reject = |message: &str| board.set_routing_error(Some(domain::ports::PortError::Rejected { status: 403, message: message.into() }));
    reject("routing probe denied");
    domain::notifications::raise(&h.hub, &notification_raise("paperclip", delivery)).await.unwrap();
    let aggregate = "today:failed:outbox:paperclip";
    h.notify_fleet().await;
    let note = h.notification(routing).await;
    assert_eq!(note.severity, Severity::Critical);
    assert!(note.resolved_at.is_none() && note.body.contains("routing probe denied"));
    assert!(h.notification(delivery).await.resolved_at.is_some(), "reconciliation retires the legacy delivery alert");

    for (operation, health, failure, topic) in [
        ("comment", "degraded", "new evidence", "paperclip.comment_issue"),
        ("close", "healthy", "", "paperclip.update_issue"),
        ("create", "degraded", "recurrence", "paperclip.create_issue"),
    ] {
        board.set_routing_error(None);
        if operation == "comment" {
            snapshot["hosts"] = json!([fleet_host("edge", "degraded", &["initial"])]);
            h.write_fleet(&snapshot).await;
            h.notify_fleet().await;
            h.tick().await;
            assert!(!h.has_notification("fleet:host:edge").await);
        }
        snapshot["hosts"] = json!([fleet_host("edge", health, &[failure])]);
        h.write_fleet(&snapshot).await;
        h.notify_fleet().await;
        assert!(h.notification(routing).await.resolved_at.is_some(), "routing probe must clear the alert");
        let message = format!("{operation} denied");
        reject(&message);
        h.tick().await;
        assert!(h.notification(delivery).await.resolved_at.is_some(), "the worker does not reopen the legacy delivery alert");
        assert!(h.notification(routing).await.resolved_at.is_some(), "worker failure is not a routing probe failure");
        let state: String = domain::sqlx::query_scalar("select state from outbox where topic = $1 and last_error like $2")
            .bind(topic)
            .bind(format!("%{message}"))
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
        assert_eq!(state, "dead");
    }

    board.set_routing_error(None);
    h.notify_fleet().await;
    h.tick().await;
    assert!(h.notification(aggregate).await.open, "the unreplayed close and create are still dead");
    assert!(h.notification("fleet:host:edge").await.url.is_none(), "unchanged routing does not re-arm a permanent failure");

    reject("configured route unavailable");
    h.notify_fleet().await;
    assert!(h.notification(routing).await.open && h.notification(aggregate).await.open);
    board.set_routing_error(None);
    h.notify_fleet().await;
    assert!(!h.notification(routing).await.open);
    h.tick().await;
    assert!(h.notification("fleet:host:edge").await.url.is_some(), "routing recovery re-arms the dead create");
    assert_eq!(board.issue_updates().len(), 0, "a permanent 4xx close is not re-armed");

    snapshot["hosts"] = json!([fleet_host("edge", "degraded", &["more evidence"])]);
    h.write_fleet(&snapshot).await;
    reject("probe denied again");
    h.notify_fleet().await;
    board.set_routing_error(None);
    h.tick().await;
    assert_eq!(board.issue_comments().len(), 1);
    assert!(h.notification(routing).await.open, "successful delivery must not clear an outstanding probe error");
}

#[tokio::test]
async fn fleet_mutations_retry_ambiguous_writes_and_rearm_exhausted_recovery() {
    use domain::{outbox, ports::PortError};

    let Some(h) = fleet_harness().await else { return };
    let board = h.fx.paperclip.as_ref().unwrap();
    let mut snapshot = fleet_snapshot();
    snapshot["hosts"] = json!([fleet_host("edge", "degraded", &["disk"])]);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    h.tick().await;
    board.edit_issue_view("fixture-issue-1", |issue| issue.status = "blocked".into()).unwrap();
    h.notify_fleet().await;

    for (topic, health, attempts) in
        [(outbox::PAPERCLIP_COMMENT_ISSUE, "degraded", 0), (outbox::PAPERCLIP_UPDATE_ISSUE, "healthy", outbox::MAX_ATTEMPTS - 2)]
    {
        snapshot["hosts"] = json!([fleet_host("edge", health, &["network"])]);
        h.write_fleet(&snapshot).await;
        h.notify_fleet().await;
        let id: Uuid = domain::sqlx::query_scalar("update outbox set attempts = $1 where topic = $2 returning id")
            .bind(attempts)
            .bind(topic)
            .fetch_one(&h.hub.db)
            .await
            .unwrap();
        let state = || domain::sqlx::query_scalar::<_, String>("select state from outbox where id = $1").bind(id).fetch_one(&h.hub.db);
        board.set_routing_error(Some(PortError::Ambiguous("HTTP 502 on a write".into())));
        h.tick().await;
        assert_eq!(state().await.unwrap(), "pending", "{topic}");
        h.notify_fleet().await;
        let count =
            || domain::sqlx::query_scalar::<_, i64>("select count(*) from outbox where topic = $1").bind(topic).fetch_one(&h.hub.db);
        assert_eq!(count().await.unwrap(), 1, "don't replace a pending row");
        h.release_look_outbox().await;
        if topic == outbox::PAPERCLIP_COMMENT_ISSUE {
            board.set_routing_error(None);
            h.tick().await;
            assert_eq!(state().await.unwrap(), "delivered");
            assert_eq!(board.issue_comments()[0].client_request_id, Some(id.to_string()));
        } else {
            h.tick().await;
            assert_eq!(state().await.unwrap(), "dead");
            domain::sqlx::query(
                "update notifications set resolved_at = now() - interval '31 days', read_at = now() where dedupe_key = 'fleet:host:edge'",
            )
            .execute(&h.hub.db)
            .await
            .unwrap();
            assert_eq!(domain::notifications::prune(&h.hub).await.unwrap(), 1, "recovery must not require a retained notification");
            board.set_routing_error(None);
            for _ in 0..2 {
                h.notify_fleet().await;
                h.tick().await;
            }
            let rearmed: Uuid =
                domain::sqlx::query_scalar("select id from outbox where idempotency_key like '%:resolve:g1' and state = 'delivered'")
                    .fetch_one(&h.hub.db)
                    .await
                    .unwrap();
            assert_eq!(count().await.unwrap(), 2);
            assert_eq!(board.issue("fixture-issue-1").unwrap().status, "done");
            assert_eq!(board.issue_updates()[0].comment_client_request_id, Some(rearmed.to_string()));
        }
    }
    assert_eq!(board.issue_comments().len(), 2, "one evidence comment and one recovery comment");
}

#[tokio::test]
async fn fleet_create_skips_recovered_episode_and_worker_reports_progress() {
    let Some(h) = fleet_harness().await else { return };
    let board = h.fx.paperclip.as_ref().unwrap();
    let mut snapshot = fleet_snapshot();
    snapshot["hosts"] = json!([fleet_host("edge", "degraded", &["disk"])]);
    h.write_fleet(&snapshot).await;
    h.notify_fleet().await;
    h.write_fleet(&fleet_snapshot()).await;
    h.notify_fleet().await;

    *h.hub.worker_last_tick.write().unwrap() = None;
    assert_eq!(worker::drain_outbox(&h.hub).await.unwrap(), 1);
    assert!(h.hub.worker_last_tick.read().unwrap().is_none(), "drain alone is not a completed tick");
    assert!(board.issue_requests().is_empty(), "a stale create must not wake an agent");
    h.tick().await;
    assert!(h.hub.worker_last_tick.read().unwrap().is_some());
}

#[tokio::test]
async fn fleet_and_system_status_preserve_switch_train_gates() {
    let Some(h) = fleet_harness().await else { return };
    let status = || h.op.get::<serde_json::Value>("/status");
    assert!(status().await.unwrap().get("switchTrainGates").is_none(), "missing snapshot");
    tokio::fs::write(h.assets.join("fleet.json"), "{ broken").await.unwrap();
    assert!(status().await.unwrap().get("switchTrainGates").is_none(), "invalid snapshot");

    let mut snapshot = fleet_snapshot();
    h.write_fleet(&snapshot).await;
    assert!(status().await.unwrap().get("switchTrainGates").is_none(), "legacy snapshot");
    let gates = json!({
        "activeTrains": [{"id": "train-1", "hosts": ["atlas"], "phase": "waiting", "startedAt": null,
                          "waitedSeconds": 12, "detail": null}],
        "memoryGate": {"memAvailableGib": 12.5, "memFloorGib": 16.0, "scopeBudgetGib": 8.0, "admissible": false,
                       "topCgroupHolders": [{"path": "/build.slice", "currentGib": 3.25}]},
        "intents": [{"id": "intent-1", "hosts": ["atlas"], "action": "switch", "owner": "operator",
                     "deadline": "2026-11-25T13:00:00Z", "remainingSeconds": 1200}]
    });
    snapshot["switchTrainGates"] = gates.clone();
    h.write_fleet(&snapshot).await;

    for route in ["/fleet/status", "/status"] {
        let body: serde_json::Value = h.op.get(route).await.unwrap();
        assert_eq!(body["switchTrainGates"], gates, "{route}");
    }
    // Both MCP tools reserialize these same typed HTTP client results.
    assert_eq!(serde_json::to_value(h.op.fleet_status().await.unwrap()).unwrap()["switchTrainGates"], gates);
    assert_eq!(serde_json::to_value(h.op.status().await.unwrap()).unwrap()["switchTrainGates"], gates);

    domain::system::issue_token(&h.hub.db, "dejana", Role::Member, Some("member-gates".into())).await.unwrap();
    let member = HubClient::new(&h.url, "member-gates");
    assert!(member.get::<serde_json::Value>("/status").await.unwrap().get("switchTrainGates").is_none(), "member status omits gates");
    assert!(member.status().await.unwrap().switch_train_gates.is_none());
}

#[tokio::test]
async fn fleet_status_headers_report_snapshot_age_and_staleness() {
    let Some(h) = fleet_harness().await else { return };
    let http = reqwest::Client::new();
    for (age, stale) in [(Some(5), "false"), (Some(1800), "true"), (None, "true")] {
        let mut snapshot = fleet_snapshot();
        let generated = age.map(|secs| Utc::now() - chrono::Duration::seconds(secs));
        snapshot["generatedAt"] = json!(generated.map(|t| t.to_rfc3339()).unwrap_or_else(|| "unknown".into()));
        h.write_fleet(&snapshot).await;
        let response = http.get(format!("{}/v1/fleet/status", h.url)).bearer_auth("op").send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["x-fleet-status-stale"], stale);
        let header = response.headers().get("x-fleet-status-age-seconds");
        match (generated, age) {
            (Some(generated), Some(age)) => {
                let reported: i64 = header.unwrap().to_str().unwrap().parse().unwrap();
                assert!((age..=Utc::now().signed_duration_since(generated).num_seconds()).contains(&reported));
            }
            _ => assert!(header.is_none()),
        }
        assert_eq!(response.json::<serde_json::Value>().await.unwrap()["generatedAt"], snapshot["generatedAt"]);
    }
}
