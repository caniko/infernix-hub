//! H2: the operator decides a native Paperclip approval with their own board
//! key, then the hub links it and re-checks the revision and payload hash.
//! Skips (passes trivially) when `HUB_TEST_DATABASE_URL` is unset.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use contracts::client::{ClientError, HubClient, PaperclipBoard};
use contracts::*;
use domain::ports::{PortError, PortResult, ProviderPost, ProviderState, PublishRequest, Publisher, ReplyRequest};
use fleetix_hubd::bootstrap::{self, Settings};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Default)]
struct Mock {
    status: HashMap<String, String>,
    payload: HashMap<String, Value>,
    read_failure: Option<StatusCode>,
    rate_limit_next_create: bool,
    create_calls: u32,
    /// `(action, bearer, decisionNote)` per decision request.
    decisions: Vec<(String, String, Option<String>)>,
    next: u32,
}

type MockState = Arc<Mutex<Mock>>;

async fn create_approval(State(mock): State<MockState>, Json(body): Json<Value>) -> Result<Json<Value>, StatusCode> {
    let mut mock = mock.lock().await;
    mock.create_calls += 1;
    if std::mem::take(&mut mock.rate_limit_next_create) {
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }
    mock.next += 1;
    let id = format!("approval-{}", mock.next);
    mock.status.insert(id.clone(), "pending".into());
    mock.payload.insert(id.clone(), body["payload"].clone());
    Ok(Json(json!({ "id": id, "status": "pending" })))
}

async fn read_approval(State(mock): State<MockState>, Path(id): Path<String>) -> Result<Json<Value>, StatusCode> {
    let mock = mock.lock().await;
    let Some(status) = mock.status.get(&id) else {
        let failure = mock.read_failure.unwrap_or(StatusCode::NOT_FOUND);
        drop(mock);
        if failure == StatusCode::REQUEST_TIMEOUT {
            std::future::pending::<()>().await;
        }
        return Err(failure);
    };
    let payload = mock.payload.get(&id).cloned().unwrap_or(Value::Null);
    let mut body = json!({ "id": id, "status": status, "payload": payload });
    if status != "pending" {
        body["decidedByUserId"] = json!("board-user-1");
        body["decidedAt"] = json!(Utc::now().to_rfc3339());
    }
    Ok(Json(body))
}

async fn decide(mock: MockState, id: String, headers: HeaderMap, body: Value, approve: bool) -> Json<Value> {
    let mut mock = mock.lock().await;
    let action = if approve { "approve" } else { "reject" };
    let bearer = headers.get(axum::http::header::AUTHORIZATION).and_then(|v| v.to_str().ok()).unwrap_or_default().to_string();
    let note = body.get("decisionNote").and_then(Value::as_str).map(str::to_string);
    mock.decisions.push((action.to_string(), bearer, note));
    mock.status.insert(id.clone(), if approve { "approved" } else { "rejected" }.into());
    Json(json!({ "id": id, "status": mock.status.get(&id) }))
}

async fn approve(State(mock): State<MockState>, Path(id): Path<String>, headers: HeaderMap, Json(body): Json<Value>) -> Json<Value> {
    decide(mock, id, headers, body, true).await
}

async fn reject(State(mock): State<MockState>, Path(id): Path<String>, headers: HeaderMap, Json(body): Json<Value>) -> Json<Value> {
    decide(mock, id, headers, body, false).await
}

struct H {
    op: HubClient,
    hub: domain::Hub,
    server: tokio::task::JoinHandle<()>,
    mock: MockState,
    mock_url: String,
}

async fn fresh_db() -> Option<String> {
    let Ok(base) = std::env::var("HUB_TEST_DATABASE_URL") else {
        eprintln!("HUB_TEST_DATABASE_URL unset; skipping DB-backed test");
        return None;
    };
    let admin = domain::sqlx::PgPool::connect(&base).await.expect("connect admin db");
    let name = format!("t_{}", Uuid::new_v4().simple());
    domain::sqlx::query(&format!("create database {name}")).execute(&admin).await.unwrap();
    let (head, query) = base.split_once('?').map(|(h, q)| (h.to_string(), format!("?{q}"))).unwrap_or((base.clone(), String::new()));
    let head = head.rsplit_once('/').map(|(h, _)| h.to_string()).unwrap();
    Some(format!("{head}/{name}{query}"))
}

#[tokio::test]
async fn status_separates_live_postiz_reads_from_fixture_publishing() {
    let Some(db_url) = fresh_db().await else { return };
    let assets = std::env::temp_dir().join(format!("ihub-postiz-status-{}", Uuid::new_v4()));
    tokio::fs::create_dir(&assets).await.unwrap();
    let token_file = assets.join("token");
    tokio::fs::write(&token_file, "stub-token").await.unwrap();
    let mut settings = Settings::fixture(&db_url, "127.0.0.1:0");
    settings.asset_dir = assets.clone();
    settings.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    settings.seed_file = Some(settings.registry_dir.join("hub.fixture.json"));
    settings.company_id = Some("fixture-test".into());
    settings.postiz_url = Some("http://127.0.0.1:1".into());
    settings.postiz_token_file = Some(token_file);
    let (state, _) = bootstrap::build(&settings).await.unwrap();
    let token = domain::system::issue_token(&state.hub.db, "operator", Role::Operator, Some("op".into())).await.unwrap();
    let principal = domain::system::authenticate(&state.hub, &token).await.unwrap().unwrap();
    let status = domain::system::status(&state.hub, &domain::Actor { principal, correlation_id: None }).await.unwrap();
    let publisher = status.integrations.iter().find(|i| i.name == "publisher").unwrap();
    assert_eq!(publisher.mode, AdapterMode::Fixture);
    let postiz = status.integrations.iter().find(|i| i.name == "postiz").unwrap();
    assert_eq!(postiz.mode, AdapterMode::Live);
    assert!(postiz.detail.contains("Read-only"), "{}", postiz.detail);
    tokio::fs::remove_dir_all(assets).await.unwrap();
}

async fn harness() -> Option<H> {
    let db_url = fresh_db().await?;
    let assets = std::env::temp_dir().join(format!("ihub-approval-{}", Uuid::new_v4()));

    // A Paperclip stand-in: the hub uses its live port, the operator uses
    // their own board key. Nobody sends the operator key to the hub.
    let mock: MockState = Arc::new(Mutex::new(Mock::default()));
    let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_url = format!("http://{}", mock_listener.local_addr().unwrap());
    let mock_routes = Router::new()
        .route("/api/companies/{company}/approvals", post(create_approval))
        .route("/api/approvals/{id}", get(read_approval))
        .route("/api/approvals/{id}/approve", post(approve))
        .route("/api/approvals/{id}/reject", post(reject))
        .with_state(mock.clone());
    tokio::spawn(async move { axum::serve(mock_listener, mock_routes).await.unwrap() });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut s = Settings::fixture(&db_url, &addr);
    s.asset_dir = assets;
    s.registry_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry").into();
    s.seed_file = Some(concat!(env!("CARGO_MANIFEST_DIR"), "/../../registry/hub.fixture.json").into());
    let (mut state, _fixtures) = bootstrap::build(&s).await.unwrap();
    // The hub keeps its own token; the operator's key never reaches it.
    state.hub.paperclip = Arc::new(integrations::live::PaperclipClient::new(
        reqwest::Client::new(),
        integrations::live::PaperclipConfig::new(mock_url.clone(), "hub-token"),
    ));
    for (name, role, token) in [("operator", Role::Operator, "op"), ("agent", Role::Agent, "ag")] {
        domain::system::issue_token(&state.hub.db, name, role, Some(token.into())).await.unwrap();
    }
    let hub = state.hub.clone();
    let url = state.hub.config.public_url.clone();
    let server = tokio::spawn(async move { axum::serve(listener, fleetix_hubd::router(state)).await.unwrap() });
    Some(H { op: HubClient::new(&url, "op"), hub, server, mock, mock_url })
}

fn code(error: ClientError) -> String {
    match error {
        ClientError::Api { error, .. } => error.code,
        other => panic!("expected API error, got {other}"),
    }
}

async fn freeze(h: &H, content: Uuid, text: &str) -> ReleaseRevision {
    h.op.freeze_release(
        content,
        &FreezeReleaseIn {
            account_ids: vec!["fixture-mastodon".into()],
            text: text.into(),
            platform_settings: json!({}),
            reply_to: None,
            timing: TimingScope { not_before: Utc::now(), not_after: Utc::now() + chrono::Duration::hours(2) },
        },
    )
    .await
    .unwrap()
}

async fn content(h: &H) -> ContentItem {
    let persona = h.op.personas().await.unwrap().remove(0);
    h.op.create_brief(&CreateBriefIn {
        persona_id: persona.id,
        news_item_id: None,
        title: "Sorrel release".into(),
        brief: Brief {
            angle: "a".into(),
            audience: "b".into(),
            copy_direction: "c".into(),
            visual_direction: "d".into(),
            producer: Producer::Direct,
        },
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn rate_limited_approval_is_retried_after_backoff() {
    let Some(h) = harness().await else { return };
    let item = content(&h).await;
    let release = freeze(&h, item.id, "Retry rate-limited approval").await;
    h.op.request_review(release.id).await.unwrap();
    h.mock.lock().await.rate_limit_next_create = true;
    worker::drain_outbox(&h.hub).await.unwrap();
    let key = release.id.to_string();
    let (state, backed_off): (String, bool) = domain::sqlx::query_as(
        "select state, next_attempt_at > now() and last_error like '%429%'
         from outbox where payload->>'release_revision_id' = $1",
    )
    .bind(&key)
    .fetch_one(&h.hub.db)
    .await
    .unwrap();
    assert_eq!((state.as_str(), backed_off), ("pending", true));
    domain::sqlx::query("update outbox set next_attempt_at = now() where payload->>'release_revision_id' = $1")
        .bind(&key)
        .execute(&h.hub.db)
        .await
        .unwrap();
    worker::drain_outbox(&h.hub).await.unwrap();
    assert!(h.op.release(release.id).await.unwrap().paperclip_approval_id.is_some());
    let mock = h.mock.lock().await;
    assert_eq!((mock.create_calls, mock.next), (2, 1));
}

#[tokio::test]
async fn superseded_unstarted_review_is_delivered_without_an_approval() {
    let Some(h) = harness().await else { return };
    let item = content(&h).await;
    let old = freeze(&h, item.id, "Obsolete revision").await;
    h.op.request_review(old.id).await.unwrap();
    let current = freeze(&h, item.id, "Replacement revision").await;
    h.op.request_review(current.id).await.unwrap();
    worker::drain_outbox(&h.hub).await.unwrap();
    let old = h.op.release(old.id).await.unwrap();
    assert_eq!(old.state, ReleaseState::Superseded);
    assert!(old.paperclip_approval_id.is_none());
    assert!(h.op.release(current.id).await.unwrap().paperclip_approval_id.is_some());
    let (state, error): (String, Option<String>) = domain::sqlx::query_as(
        "select state, last_error from outbox where topic = 'paperclip.create_approval' and payload->>'release_revision_id' = $1",
    )
    .bind(old.id.to_string())
    .fetch_one(&h.hub.db)
    .await
    .unwrap();
    assert_eq!((state.as_str(), error), ("delivered", None));
    assert_eq!(h.mock.lock().await.create_calls, 1);
}

#[tokio::test]
async fn successful_approval_post_is_not_replayed_when_receipt_persistence_fails() {
    let Some(h) = harness().await else { return };
    let item = content(&h).await;
    let release = freeze(&h, item.id, "One approval only").await;
    h.op.request_review(release.id).await.unwrap();
    let db = &h.hub.db;
    let key = release.id.to_string();
    // Let the dispatch marker commit but reject any transaction recording the ID.
    domain::sqlx::query("alter table release_revisions add constraint reject_approval_receipt check (paperclip_approval_id is null)")
        .execute(db)
        .await
        .unwrap();
    worker::tick(&h.hub).await.unwrap();
    assert_eq!(h.mock.lock().await.next, 1, "the native API received the POST");
    assert!(h.op.release(release.id).await.unwrap().paperclip_approval_id.is_none());
    domain::sqlx::query("alter table release_revisions drop constraint reject_approval_receipt").execute(db).await.unwrap();
    for _ in 0..2 {
        domain::sqlx::query("update outbox set next_attempt_at = now() where payload->>'release_revision_id' = $1")
            .bind(&key)
            .execute(db)
            .await
            .unwrap();
        worker::tick(&h.hub).await.unwrap();
    }
    let (state, error): (String, String) = domain::sqlx::query_as(
        "select state, last_error from outbox where topic = 'paperclip.create_approval' and payload->>'release_revision_id' = $1",
    )
    .bind(key)
    .fetch_one(db)
    .await
    .unwrap();
    assert_eq!(state, "dead");
    assert!(error.contains("reconcile"), "{error}");
    assert_eq!(h.mock.lock().await.next, 1, "a lost local receipt must never result in a second POST");
    h.server.abort();
}

#[tokio::test]
async fn worker_tick_isolates_deleted_approvals_but_fails_on_paperclip_outage_or_timeout() {
    let Some(h) = harness().await else { return };
    let item = content(&h).await;
    let revision = freeze(&h, item.id, "Retry before send").await;
    h.op.request_review(revision.id).await.unwrap();

    let mut unreachable = h.hub.clone();
    unreachable.paperclip = Arc::new(integrations::live::PaperclipClient::new(
        reqwest::Client::new(),
        integrations::live::PaperclipConfig::new("not a URL", "hub-token"),
    ));
    worker::tick(&unreachable).await.unwrap();
    assert_eq!(h.mock.lock().await.next, 0);

    domain::sqlx::query("update outbox set next_attempt_at = now() where payload->>'release_revision_id' = $1")
        .bind(revision.id.to_string())
        .execute(&h.hub.db)
        .await
        .unwrap();
    worker::tick(&h.hub).await.unwrap();
    let approval_id = h.op.release(revision.id).await.unwrap().paperclip_approval_id.expect("pre-send failure can be retried");
    assert_eq!(h.mock.lock().await.next, 1);
    h.mock.lock().await.status.remove(&approval_id);

    let next = freeze(&h, content(&h).await.id, "Another approval still reconciles").await;
    h.op.request_review(next.id).await.unwrap();
    worker::tick(&h.hub).await.unwrap();
    let next_approval_id = h.op.release(next.id).await.unwrap().paperclip_approval_id.unwrap();
    PaperclipBoard::new(h.mock_url.clone(), "operator-board-key").decide(&next_approval_id, true, None).await.unwrap();
    worker::tick(&h.hub).await.unwrap();
    assert_eq!(h.op.release(next.id).await.unwrap().state, ReleaseState::Approved);
    assert_eq!(h.op.release(revision.id).await.unwrap().state, ReleaseState::InReview);
    assert!(!h.hub.sync_failures().iter().any(|failure| failure.source == "worker"));

    let mut last_success = None;
    for (index, status) in [StatusCode::UNAUTHORIZED, StatusCode::SERVICE_UNAVAILABLE, StatusCode::REQUEST_TIMEOUT].into_iter().enumerate()
    {
        h.mock.lock().await.read_failure = Some(status);
        let error = worker::tick(&h.hub).await.unwrap_err();
        assert_eq!(error.code(), "paperclip_approval_read");
        if status == StatusCode::REQUEST_TIMEOUT {
            assert!(error.to_string().contains("approval lookup timed out"));
        }
        let failure = h.hub.sync_failures().into_iter().find(|f| f.source == "worker").unwrap();
        assert_eq!(failure.consecutive_failures, index as u32 + 1);
        assert!(failure.last_ok_at.is_some());
        if index == 0 {
            last_success = failure.last_ok_at;
        }
        assert_eq!(failure.last_ok_at, last_success, "a failed tick must not advance the success heartbeat");
    }
    h.mock.lock().await.read_failure = None;
    worker::tick(&h.hub).await.unwrap();
    assert!(!h.hub.sync_failures().iter().any(|failure| failure.source == "worker"));
    h.server.abort();
}

#[tokio::test]
async fn cancelling_during_windmill_submission_stops_the_late_root_job() {
    let Some(mut h) = harness().await else { return };
    let entered = Arc::new(tokio::sync::Notify::new());
    let respond = Arc::new(tokio::sync::Notify::new());
    let cancelled = Arc::new(Mutex::new(Vec::new()));
    let routes = Router::new()
        .route(
            "/api/w/test/jobs/run/{*path}",
            post({
                let (entered, respond) = (entered.clone(), respond.clone());
                move || async move {
                    entered.notify_one();
                    respond.notified().await;
                    "late-job"
                }
            }),
        )
        .route(
            "/api/w/test/jobs_u/queue/cancel/{id}",
            post({
                let cancelled = cancelled.clone();
                move |Path(id): Path<String>| async move {
                    cancelled.lock().await.push(id);
                    StatusCode::NO_CONTENT
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let windmill_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    h.hub.windmill = Arc::new(integrations::live::WindmillClient::new(
        reqwest::Client::new(),
        integrations::live::WindmillConfig::new(windmill_url, "test", "hub-token"),
    ));
    let item = content(&h).await;
    let workflow = h.op.workflows().await.unwrap().into_iter().find(|workflow| workflow.name == "poster-txt2img").unwrap();
    let generation =
        h.op.generate(item.id, &GenerateIn { workflow_id: workflow.id, inputs: json!({ "prompt": "late job" }), variants: 1 })
            .await
            .unwrap();

    let worker = tokio::spawn({
        let hub = h.hub.clone();
        async move { worker::drain_outbox(&hub).await.unwrap() }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified()).await.expect("POST entered Windmill");
    assert_eq!(h.op.cancel_generation(generation.id).await.unwrap().state, GenerationState::Cancelled);
    assert!(cancelled.lock().await.is_empty(), "the job ID has not arrived");
    respond.notify_one();
    worker.await.unwrap();
    worker::drain_outbox(&h.hub).await.unwrap();
    assert_eq!(*cancelled.lock().await, ["late-job"]);
    let current = domain::production::get_generation(&h.hub, generation.id).await.unwrap();
    assert_eq!(current.state, GenerationState::Cancelled);
    assert!(current.attempts.iter().any(|attempt| attempt.kind == AttemptKind::WindmillRoot
        && attempt.external_id == "late-job"
        && attempt.state == AttemptState::Cancelled));
    server.abort();
    h.server.abort();
}

#[derive(Default)]
struct LookupPublisher {
    slow_started: tokio::sync::Notify,
    finish_slow: tokio::sync::Notify,
    slow_reads: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl Publisher for LookupPublisher {
    async fn lookup(&self, _: &str, key: &str) -> PortResult<Option<ProviderPost>> {
        if key == "slow" {
            self.slow_reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.slow_started.notify_one();
            self.finish_slow.notified().await;
        }
        Ok(Some(ProviderPost { provider_id: key.into(), state: ProviderState::Published, url: None, raw: json!({}) }))
    }

    async fn submit(&self, _: &PublishRequest) -> PortResult<ProviderPost> {
        Err(PortError::Unsupported("test only reads".into()))
    }

    async fn reply(&self, _: &ReplyRequest) -> PortResult<ProviderPost> {
        Err(PortError::Unsupported("test only reads".into()))
    }

    async fn lookup_reply(&self, _: &str, _: &str) -> PortResult<Option<ProviderPost>> {
        Err(PortError::Unsupported("test only reads posts".into()))
    }
}

#[tokio::test]
async fn publication_polls_apply_independently_and_fence_expired_results() {
    let Some(mut h) = harness().await else { return };
    let publisher = Arc::new(LookupPublisher::default());
    Arc::make_mut(&mut h.hub.channels).insert("fixture".into(), publisher.clone());
    let db = &h.hub.db;
    let mut ids = Vec::new();
    for key in ["slow", "fast"] {
        let revision = freeze(&h, content(&h).await.id, key).await;
        let id = Uuid::new_v4();
        domain::sqlx::query(
            "insert into publication_intents (id, release_revision_id, account_id, due_at, state)
             values ($1, $2, 'fixture-mastodon', now(), 'accepted')",
        )
        .bind(id)
        .bind(revision.id)
        .execute(db)
        .await
        .unwrap();
        domain::sqlx::query(
            "insert into delivery_attempts (id, intent_id, attempt, idempotency_key, trigger_id, state)
             values ($1, $2, 1, $3, $3, 'accepted')",
        )
        .bind(Uuid::new_v4())
        .bind(id)
        .bind(key)
        .execute(db)
        .await
        .unwrap();
        ids.push(id);
    }
    let poll = tokio::spawn({
        let hub = h.hub.clone();
        async move { domain::release::reconcile_intents(&hub).await.unwrap() }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), publisher.slow_started.notified()).await.unwrap();
    // A second worker must not re-read the in-flight delivery.
    tokio::time::timeout(std::time::Duration::from_secs(2), domain::release::reconcile_intents(&h.hub)).await.unwrap().unwrap();
    assert_eq!(publisher.slow_reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    let state = |id| async move {
        domain::sqlx::query_scalar::<_, String>("select state from publication_intents where id = $1").bind(id).fetch_one(db).await.unwrap()
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while state(ids[1]).await != "published" {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the fast lookup is applied while the slow lookup is still blocked");

    domain::sqlx::query("update publication_intents set reconcile_leased_until = now() - interval '1 second' where id = $1")
        .bind(ids[0])
        .execute(db)
        .await
        .unwrap();
    publisher.finish_slow.notify_one();
    poll.await.unwrap();
    assert_eq!(state(ids[0]).await, "accepted", "an expired poll cannot publish the intent");
    h.server.abort();
}

#[tokio::test]
async fn rejected_artifact_does_not_publish_its_staged_object() {
    let Some(h) = harness().await else { return };
    let bytes = b"unreferenced artifact";
    let digest = domain::hash::sha256_hex(bytes);
    let key = format!("sha256/{}/{digest}", &digest[..2]);
    let err = domain::production::upload_artifact(
        &h.hub,
        &domain::Actor::system(),
        Uuid::new_v4(),
        "image",
        "image/png",
        &digest,
        &mut &bytes[..],
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), "not_found");
    assert_eq!(h.hub.assets.get(&key).await.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    h.server.abort();
}

#[tokio::test]
async fn operator_decision_links_exactly_the_reviewed_revision() {
    let Some(h) = harness().await else { return };
    let item = content(&h).await;
    let release = freeze(&h, item.id, "First frozen text").await;
    h.op.request_review(release.id).await.unwrap();
    worker::tick(&h.hub).await.unwrap();
    let release = h.op.release(release.id).await.unwrap();
    let approval_id = release.paperclip_approval_id.clone().expect("the live port created the approval");

    let board = PaperclipBoard::new(h.mock_url.clone(), "operator-board-key");
    board.decide(&approval_id, true, Some("ship it")).await.expect("the operator approves with their own key");

    {
        let mock = h.mock.lock().await;
        assert_eq!(mock.decisions, vec![("approve".to_string(), "Bearer operator-board-key".to_string(), Some("ship it".to_string()))]);
    }

    let linked = h.op.link_approval(release.id, &LinkApprovalIn { approval_id: approval_id.clone() }).await.unwrap();
    assert_eq!(linked.state, ReleaseState::Approved);
    assert_eq!(linked.approved_by.as_deref(), Some("paperclip:board-user-1"));
    assert_eq!(linked.paperclip_approval_id.as_deref(), Some(approval_id.as_str()));
    h.server.abort();
}

#[tokio::test]
async fn a_payload_change_after_the_decision_makes_the_link_fail() {
    let Some(h) = harness().await else { return };
    let item = content(&h).await;
    let release = freeze(&h, item.id, "First frozen text").await;
    h.op.request_review(release.id).await.unwrap();
    worker::tick(&h.hub).await.unwrap();
    let approval_id = h.op.release(release.id).await.unwrap().paperclip_approval_id.expect("approval created");

    PaperclipBoard::new(h.mock_url.clone(), "operator-board-key").decide(&approval_id, true, None).await.expect("the operator approves");

    // Editing means freezing a new revision; the old approval must not carry.
    let newer = freeze(&h, item.id, "Edited frozen text").await;
    let error = h.op.link_approval(newer.id, &LinkApprovalIn { approval_id }).await.unwrap_err();
    assert_eq!(code(error), "approval_payload_mismatch");
    h.server.abort();
}

#[tokio::test]
async fn a_rejected_approval_links_as_rejected() {
    let Some(h) = harness().await else { return };
    let item = content(&h).await;
    let release = freeze(&h, item.id, "First frozen text").await;
    h.op.request_review(release.id).await.unwrap();
    worker::tick(&h.hub).await.unwrap();
    let approval_id = h.op.release(release.id).await.unwrap().paperclip_approval_id.expect("approval created");

    PaperclipBoard::new(h.mock_url.clone(), "operator-board-key").decide(&approval_id, false, Some("not yet")).await.unwrap();
    let linked = h.op.link_approval(release.id, &LinkApprovalIn { approval_id }).await.unwrap();
    assert_eq!(linked.state, ReleaseState::Rejected);
    h.server.abort();
}

#[tokio::test]
async fn linking_after_the_worker_applied_the_decision_returns_it() {
    let Some(h) = harness().await else { return };
    let item = content(&h).await;
    let release = freeze(&h, item.id, "First frozen text").await;
    h.op.request_review(release.id).await.unwrap();
    worker::tick(&h.hub).await.unwrap();
    let approval_id = h.op.release(release.id).await.unwrap().paperclip_approval_id.expect("approval created");

    PaperclipBoard::new(h.mock_url.clone(), "operator-board-key").decide(&approval_id, true, None).await.unwrap();
    // The worker's reconciliation applies the decision before the client links it.
    worker::tick(&h.hub).await.unwrap();
    assert_eq!(h.op.release(release.id).await.unwrap().state, ReleaseState::Approved);

    let linked = h.op.link_approval(release.id, &LinkApprovalIn { approval_id }).await.unwrap();
    assert_eq!(linked.state, ReleaseState::Approved);
    h.server.abort();
}
