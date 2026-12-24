//! Hub HTTP API. Handlers are thin: authenticate, attach the correlation id,
//! call the shared `hub-domain` command, map errors. Business rules live in
//! the domain so the UI, CLI and agent tools share one authorization path.

use std::collections::BTreeMap;
use std::path::Path as FsPath;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, request::Parts};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use contracts::*;
use domain::ports::PortError;
use domain::{Actor, DomainError, Hub, notifications};
use plugin::{Pack, ServerContext, ServerHost, valid_pack_id, validate_packs};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

pub mod bootstrap;
pub mod feeds;

/// Exit status for a server startup failure, including errors wrapped in context.
pub fn exit_code(error: &anyhow::Error) -> i32 {
    if error.is::<bootstrap::PendingMigrations>() || error.is::<bootstrap::SchemaAhead>() { 78 } else { 1 }
}
pub mod mcp;
mod paperclip_activity;
pub mod plugin;
pub mod providers;

#[derive(Clone)]
pub struct AppState {
    pub hub: Hub,
    /// Present in fixture mode so the operator can act as the Paperclip board.
    pub fixture_paperclip: Option<Arc<integrations::fixture::FixturePaperclip>>,
    /// Fleet snapshot path; `None` means the hub serves no fleet section.
    pub fleet_status_file: Option<std::path::PathBuf>,
    pub secret_inventory_file: Option<std::path::PathBuf>,
    pub mail_calendar: Arc<mail_calendar::Runtime>,
}

/// An API failure in the wire error shape. Domain outcomes keep their stable
/// codes; `coded` covers failures outside the domain, such as an unreadable
/// fleet snapshot.
pub struct ApiErr {
    status: StatusCode,
    code: &'static str,
    message: String,
    correlation_id: Option<String>,
}

impl ApiErr {
    /// Map a domain outcome onto the wire error shape. Pack routes use this so
    /// their errors look like core ones.
    pub fn domain(error: DomainError, correlation_id: Option<String>) -> Self {
        let status = match &error {
            DomainError::Forbidden(_) | DomainError::Denied { .. } => StatusCode::FORBIDDEN,
            DomainError::NotFound(_) => StatusCode::NOT_FOUND,
            DomainError::Conflict { .. } => StatusCode::CONFLICT,
            DomainError::Invalid { code: "invalid_promotion_payload" | "reserved_intel_external_id" | "invalid_intent_window", .. } => {
                StatusCode::BAD_REQUEST
            }
            DomainError::Invalid { .. } => StatusCode::UNPROCESSABLE_ENTITY,
            DomainError::Unavailable { .. } => StatusCode::SERVICE_UNAVAILABLE,
            DomainError::RateLimited { .. } => StatusCode::TOO_MANY_REQUESTS,
            DomainError::Db(_) | DomainError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let message = match &error {
            // Do not leak SQL details to callers.
            DomainError::Db(e) => {
                tracing::error!(error = %e, correlation_id = ?correlation_id, "database error");
                "database error".to_string()
            }
            e => e.to_string(),
        };
        Self { status, code: error.code(), message, correlation_id }
    }

    fn coded(status: StatusCode, code: &'static str, message: impl Into<String>, correlation_id: Option<String>) -> Self {
        Self { status, code, message: message.into(), correlation_id }
    }
}

impl IntoResponse for ApiErr {
    fn into_response(self) -> Response {
        let error = ApiError { code: self.code.into(), message: self.message, correlation_id: self.correlation_id };
        (self.status, Json(error)).into_response()
    }
}

type R<T> = Result<Json<T>, ApiErr>;

/// Only handlers explicitly marked as supporting the restricted notification client.
#[derive(Clone)]
struct TrayEndpoint;

/// Authenticated caller extracted from `Authorization: Bearer`.
pub struct Caller(pub Actor);

impl FromRequestParts<AppState> for Caller {
    type Rejection = ApiErr;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let correlation_id = parts
            .headers
            .get(CORRELATION_HEADER)
            .and_then(|v| v.to_str().ok())
            .filter(|v| v.len() <= 128)
            .map(String::from)
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let token = parts
            .headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or_else(|| ApiErr::domain(DomainError::Forbidden("missing bearer token".into()), Some(correlation_id.clone())))?;
        let principal = domain::system::authenticate(&state.hub, token)
            .await
            .map_err(|e| ApiErr::domain(e, Some(correlation_id.clone())))?
            .ok_or_else(|| ApiErr::domain(DomainError::Forbidden("unknown token".into()), Some(correlation_id.clone())))?;
        if principal.role == contracts::Role::RecoveryTray && parts.extensions.get::<TrayEndpoint>().is_none() {
            return Err(ApiErr::domain(DomainError::Forbidden("recovery tray only".into()), Some(correlation_id)));
        }
        tracing::Span::current().record("correlation_id", correlation_id.as_str());
        Ok(Caller(Actor { principal, correlation_id: Some(correlation_id) }))
    }
}

fn err(actor: &Actor) -> impl Fn(DomainError) -> ApiErr + '_ {
    move |e| ApiErr::domain(e, actor.correlation_id.clone())
}

macro_rules! call {
    ($actor:expr, $e:expr) => {
        $e.await.map(Json).map_err(err(&$actor))
    };
}

mod inference;
mod intel;
pub mod mail_calendar;
mod postiz;

pub fn router(state: AppState) -> Router {
    router_with(state, Vec::new())
}

/// Build the HTTP router, nesting each pack at `/v1/p/<id>`. Pack routers are
/// `Router<AppState>`; the state is attached once, after registration.
pub fn router_with(state: AppState, pack_routes: Vec<(String, Router<AppState>)>) -> Router {
    router_with_activity(state, pack_routes, Default::default())
}

fn router_with_activity(
    state: AppState,
    pack_routes: Vec<(String, Router<AppState>)>,
    activity: Arc<paperclip_activity::Monitor>,
) -> Router {
    let mut v1 = Router::new()
        .merge(inference::routes())
        .route("/status", get(status))
        .route("/humanize", post(humanize))
        .route("/fleet/status", get(fleet_status))
        .route("/paperclip/activity", get(paperclip_activity::get).layer(axum::Extension(activity)))
        .route("/secrets", get(secrets))
        .route("/system/pause", post(set_pause))
        .route("/today", get(today))
        .route("/intel/signals", intel::signals())
        .route("/intel/signals/{id}", get(intel::detail))
        .route("/intel/signals/{id}/decision", post(intel::decide))
        .route("/intel/signals/{id}/clearance", post(intel::clear))
        .route("/intel/sources", get(intel::sources))
        .route("/intel/promotions/from-mail", post(intel::promote_from_mail))
        .route("/search", get(search))
        .route("/history/{subject_type}/{id}", get(history))
        .route("/ingest/news", post(ingest_news))
        .route("/ingest/interactions", post(ingest_interaction))
        .route("/ingest/opportunities", post(ingest_opportunity))
        .route("/news", get(news_list))
        .route("/news/{id}", get(news_get))
        .route("/opportunities", get(opportunity_list))
        .route("/opportunities/{id}", get(opportunity_get))
        .route("/opportunities/{id}/decision", post(opportunity_decide))
        .route("/renewals", get(renewal_list))
        .route("/renewals/{key}/renewed", post(renewal_renewed))
        .route("/renewals/{key}/observe", post(renewal_observe))
        .route("/notifications", get(notification_list).post(raise_notification))
        .route("/notifications/ack", post(ack_notifications))
        .route("/notifications/sync", post(sync_notifications))
        .route("/notifications/{id}/snooze", post(snooze_notification))
        .route("/personas", get(personas).post(create_persona))
        .route("/projects", get(projects).post(create_project))
        .route("/projects/{id}", get(project).put(update_project))
        .route("/projects/{id}/members/{persona_id}", axum::routing::put(put_project_member).delete(remove_project_member))
        .route("/projects/{id}/accounts", axum::routing::put(set_project_accounts))
        .route("/personas/{id}/canon", get(canon_list).post(canon_propose))
        .route("/personas/{id}/memories", get(soul_memories).post(create_soul_memory))
        .route("/personas/{id}/memories/retrieve", post(retrieve_soul_context))
        .route("/personas/{id}/novelty-check", post(check_hook_novelty))
        .route("/personas/{id}/exemplars", get(voice_exemplars).post(create_voice_exemplar))
        .route("/personas/{id}/state", get(persona_state).put(upsert_persona_state))
        .route("/personas/{id}/profile", axum::routing::put(set_profile))
        .route("/personas/{id}/canon-draft", post(draft_canon))
        .route("/personas/{id}/look", get(individual_look))
        .route("/personas/{id}/look/uploads", post(upload_look_image).layer(axum::extract::DefaultBodyLimit::max(32 * 1024 * 1024)))
        .route("/personas/{id}/look/sources", post(add_look_source))
        .route("/personas/{id}/look/passes", post(request_look_pass))
        .route("/personas/{id}/look/reference", post(pin_look_reference))
        .route("/canon/reviews", get(canon_reviews))
        .route("/canon/{id}/request-comments", post(request_canon_comments))
        .route("/canon/{id}/comments", post(canon_comment))
        .route("/canon/{id}/decision", post(canon_decide))
        .route("/workflows", get(workflows))
        .route("/accounts", get(accounts))
        .route("/content", get(content_list).post(create_brief))
        .route("/content/{id}", get(content_detail))
        .route("/content/{id}/brief", post(update_brief))
        .route("/content/{id}/generations", post(generate))
        .route("/content/{id}/releases", post(freeze))
        .route("/generations/{id}/cancel", post(cancel_generation))
        .route("/generations/{id}/receipts", post(receipt))
        // Artifact bytes (renders, videos) are far past the JSON body limit.
        .route("/generations/{id}/artifacts", post(upload_artifact))
        .route("/assets", get(assets))
        .route("/assets/{id}/select", post(select_asset))
        .route("/assets/{id}/content", get(asset_content))
        .route("/releases/{id}/request-review", post(request_review))
        .route("/releases/{id}", get(release_get))
        .route("/releases/{id}/link-approval", post(link_approval))
        .route("/releases/{id}/schedule", post(schedule))
        .route("/intents", get(intents))
        .route("/intents/{id}/cancel", post(cancel_intent))
        .route("/intents/{id}/dispatch", post(dispatch))
        .route("/intents/{id}/resolve", post(resolve_intent))
        .route("/relationships", get(relationships))
        .route("/relationships/{id}", get(relationship))
        .route("/relationships/{id}/drafts", post(draft_reply))
        .route("/relationships/{id}/draft-reply", post(draft_assistant_reply))
        .route("/relationships/{id}/takeover", post(takeover))
        .route("/relationships/{id}/release", post(release_rel))
        .route("/relationships/{id}/handoff", post(handoff))
        .route("/relationships/{id}/follow-up", post(follow_up))
        .route("/drafts/{id}/decision", post(decide_draft))
        .route("/chat/{subject_type}/{id}", get(chat).post(send_chat))
        .route("/fixtures/paperclip/approvals", get(fixture_approvals))
        .route("/fixtures/paperclip/approvals/{id}/decide", post(fixture_decide))
        .merge(providers::routes())
        .merge(mail_calendar::routes())
        .merge(postiz::routes());
    for (id, routes) in pack_routes {
        v1 = v1.nest(&format!("/p/{id}"), routes);
    }
    Router::new()
        .nest("/v1", v1)
        .route("/openapi.json", get(openapi))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .layer(tower_http::trace::TraceLayer::new_for_http().make_span_with(|req: &axum::http::Request<Body>| {
            let cid = req.headers().get(CORRELATION_HEADER).and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
            tracing::info_span!("http", method = %req.method(), path = %req.uri().path(), correlation_id = %cid)
        }))
        .layer(axum::extract::DefaultBodyLimit::max(2 * 1024 * 1024))
        .with_state(state)
}

/// Library entry point used by `fleetix-hubd serve` and `canix-hub serve`.
///
/// Builds the state exactly as the upstream binary does, installs the packs
/// enabled by `packs.json`, mounts their routes and serves until Ctrl-C.
/// Startup fails when `packs.json` enables an id this binary lacks.
pub async fn run(settings: bootstrap::Settings, packs: Vec<Box<dyn Pack>>) -> anyhow::Result<()> {
    use anyhow::Context as _;

    validate_packs(&packs)?;
    let (mut state, _fixtures) = bootstrap::build(&settings).await?;
    let configs = read_packs_config(settings.packs_config.as_deref())?;
    for id in configs.keys() {
        anyhow::ensure!(packs.iter().any(|p| p.id() == id), "packs.json enables unknown pack {id:?}; this binary has no such pack");
    }
    let base = ServerContext {
        db: state.hub.db.clone(),
        // Same bounds as the built-in adapters: a pack call can never hang
        // the worker while it holds an outbox row.
        http: reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(5))
            .timeout(std::time::Duration::from_secs(60))
            .build()?,
        public_url: settings.public_url.clone(),
        state_dir: settings.asset_dir.clone(),
        config: Value::Null,
        credentials_dir: std::env::var_os("CREDENTIALS_DIRECTORY")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| settings.asset_dir.join("credentials")),
    };
    let mut channels = (*state.hub.channels).clone();
    let mut pipelines = (*state.hub.pipelines).clone();
    let mut topics: BTreeMap<String, Arc<dyn domain::outbox::OutboxHandler>> = BTreeMap::new();
    let mut model_providers = (*state.hub.providers).clone();
    let mut workflows = Vec::new();
    let mut routes = Vec::new();
    let mut integrations = state.hub.config.integrations.clone();
    for pack in &packs {
        let Some(config) = configs.get(pack.id()) else { continue };
        let ctx = ServerContext { config: config.clone(), ..base.clone() };
        let mut host = ServerHost::new(pack.id(), &ctx);
        pack.install(&mut host)?;
        let regs = host.finish();
        merge_pack_channels(regs.pack_id, &mut channels, regs.channels, settings.publisher == AdapterMode::Fixture, &state.hub.publisher)?;
        for (id, pipeline) in regs.pipelines {
            anyhow::ensure!(!pipelines.contains_key(&id), "pack {}: pipeline {id} is registered twice", regs.pack_id);
            pipelines.insert(id, pipeline);
        }
        for (topic, handler) in regs.topics {
            anyhow::ensure!(!topics.contains_key(&topic), "pack {}: topic {topic} is registered twice", regs.pack_id);
            topics.insert(topic, handler);
        }
        for (id, provider) in regs.model_providers {
            anyhow::ensure!(!model_providers.contains_key(&id), "pack {}: model provider {id} is registered twice", regs.pack_id);
            model_providers.insert(id, provider);
        }
        workflows.extend(regs.workflows);
        if let Some(router) = regs.routes {
            routes.push((regs.pack_id.to_string(), router));
        }
        integrations.extend(regs.integrations);
    }
    // A pack channel is live even when `HUB_PUBLISHER` is a fixture adapter, so
    // the approval guard runs again over the complete channel registry.
    bootstrap::require_live_approvals(settings.paperclip, settings.publisher, &state.hub.publisher, &channels)
        .context("publishing channels")?;
    let mut hub = state.hub.clone();
    hub.config = Arc::new(domain::HubConfig { integrations, ..(*state.hub.config).clone() });
    hub.channels = Arc::new(channels);
    hub.pipelines = Arc::new(pipelines);
    hub.topics = Arc::new(topics);
    hub.providers = Arc::new(model_providers);
    state.hub = hub;
    domain::providers::sync_registered_providers(&state.hub).await.context("syncing registered model providers")?;
    register_pack_workflows(&state.hub, &workflows).await.context("registering pack workflows")?;

    let feeds = match &settings.feeds_config {
        Some(path) => {
            feeds::load(path, std::env::var_os("CREDENTIALS_DIRECTORY").map(std::path::PathBuf::from).as_deref()).context("status feeds")?
        }
        None => Vec::new(),
    };
    let activity = Arc::new(paperclip_activity::Monitor::default());
    let recovery_wake = tokio::sync::watch::Sender::new(());
    if !settings.no_worker {
        state.mail_calendar.spawn(state.hub.clone());
        if let Ok(mut states) = state.hub.feeds.write() {
            *states = feeds::pending_states(&feeds);
        }
        tokio::spawn(feeds::run(state.hub.clone(), feeds));
        tokio::spawn(providers::run_loop(state.hub.clone(), recovery_wake.clone()));
        tokio::spawn(paperclip_activity::run(state.hub.clone(), activity.clone()));
        spawn_worker(&state.hub, Duration::from_secs(2));
        tokio::spawn(notify_loop(state.hub.clone(), state.fleet_status_file.clone(), state.secret_inventory_file.clone()));
    }
    let listener = tokio::net::TcpListener::bind(&settings.bind).await.with_context(|| format!("binding {}", settings.bind))?;
    tracing::info!(bind = %settings.bind, "listening");
    let router = router_with_activity(state, routes, activity);
    let router = if settings.no_worker { router } else { router.layer(axum::Extension(recovery_wake)) };
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

pub fn spawn_worker(hub: &Hub, every: Duration) {
    hub.mark_worker_started();
    hub.worker_enabled.store(true, Ordering::Release);
    tokio::spawn(worker::run(hub.clone(), every));
}

async fn database_health(hub: &Hub) -> Result<(), &'static str> {
    match tokio::time::timeout(Duration::from_secs(2), domain::sqlx::query("select 1").execute(&hub.db)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(_)) => Err("unavailable"),
        Err(_) => Err("timed out"),
    }
}

fn worker_health(hub: &Hub) -> Result<&'static str, String> {
    if !hub.worker_enabled.load(Ordering::Acquire) {
        return Ok("disabled");
    }
    hub.worker_health(Utc::now(), Duration::from_secs(180)).map(|()| "ok")
}

async fn healthz(State(s): State<AppState>) -> (StatusCode, String) {
    if let Err(error) = database_health(&s.hub).await {
        return (StatusCode::SERVICE_UNAVAILABLE, format!("database {error}"));
    }
    match worker_health(&s.hub) {
        Ok(_) => (StatusCode::OK, "ok".into()),
        Err(error) => (StatusCode::SERVICE_UNAVAILABLE, error),
    }
}

async fn readyz(State(s): State<AppState>) -> (StatusCode, Json<Value>) {
    let database = database_health(&s.hub).await;
    let worker = worker_health(&s.hub);
    let mut failures = s.hub.sync_failures();
    let ready = database.is_ok() && worker.is_ok() && failures.iter().all(|failure| failure.consecutive_failures < 3);
    // This route is unauthenticated. Full diagnostics are on /v1/status.
    for failure in &mut failures {
        failure.last_error = Some("sync failed".into());
    }
    (
        if ready { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE },
        Json(serde_json::json!({
            "status": if ready { "ok" } else { "degraded" },
            "database": database.map_or_else(|error| error, |()| "ok"),
            "worker": worker.unwrap_or("unhealthy").to_string(),
            "syncFailures": failures,
        })),
    )
}

/// Producers ride one in-process loop next to the worker: no scheduler, no
/// second process. `--no-worker` starts neither.
pub async fn notify_loop(hub: Hub, fleet_status_file: Option<std::path::PathBuf>, secret_inventory_file: Option<std::path::PathBuf>) {
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    loop {
        tick.tick().await;
        notify_pass(&hub, fleet_status_file.as_deref(), secret_inventory_file.as_deref(), hub.config.summary_stale_hours).await;
    }
}

/// One pass: each source syncs the set it currently sees, then lapsed snoozes
/// are announced and old rows pruned. A failed step is logged and the others
/// still run; nothing here is fatal.
pub async fn notify_pass(
    hub: &Hub,
    fleet_status_file: Option<&FsPath>,
    secret_inventory_file: Option<&FsPath>,
    summary_stale_hours: Option<u32>,
) {
    let today = async {
        let today = domain::content::system_today(hub).await?;
        notifications::today_with_stalled(hub, &today).await
    }
    .await;
    match today {
        Ok(raises) => notify_sync(hub, "today", raises).await,
        Err(error) => record_notification_sync(hub, "today", Err(error)),
    }
    record_notification_sync(hub, "renewals", notifications::sync_member_renewals(hub).await.map(|()| 0));
    let fleet = if let Some(path) = fleet_status_file { Some(read_fleet_status(Some(path)).await) } else { None };
    record_notification_sync(hub, "provider-quota", domain::providers::reconcile_quota_notifications(hub).await.map(|_| 0));
    record_notification_sync(hub, "provider-health", domain::providers::reconcile_provider_health_notifications(hub).await.map(|_| 0));
    record_notification_sync(hub, "retired-alerts", notifications::resolve_retired_alerts(hub).await);
    if let Some(fleet) = fleet {
        record_notification_sync(hub, "fleet-escalations", notifications::reconcile_fleet_episode_escalations(hub).await);
        let result = notifications::sync_fleet(hub, fleet.as_ref().map_err(ToString::to_string), Utc::now()).await;
        record_notification_sync(hub, "fleet", result);
    }
    if let Some(path) = secret_inventory_file {
        match read_secret_inventory(Some(path)).await {
            Ok(inventory) => {
                let now = chrono::Utc::now();
                let result: domain::DResult<()> = async {
                    let members: std::collections::BTreeSet<String> =
                        domain::sqlx::query_scalar("select name from principals where role = 'member'")
                            .fetch_all(&hub.db)
                            .await?
                            .into_iter()
                            .collect();
                    let mut raises = domain::notifications::secret_raises(&inventory, now, &members)?;
                    if domain::notifications::secret_inventory_stale(&inventory, now) {
                        raises.push((
                            None,
                            secret_inventory_stale(format!(
                                "{}: generatedAt {} is stale or invalid",
                                path.display(),
                                inventory.generated_at
                            )),
                        ));
                    }
                    domain::notifications::sync_secrets(hub, raises).await?;
                    Ok(())
                }
                .await;
                record_notification_sync(hub, "secrets", result.map(|()| 0));
            }
            Err(error) => {
                let raise = secret_inventory_stale(format!("{}: {}: {error}", path.display(), secret_error_code(&error)));
                record_notification_sync(hub, "secrets", notifications::raise(hub, &raise).await.map(usize::from));
            }
        }
    }
    record_notification_sync(hub, "hub", notifications::sync_summary_staleness(hub, summary_stale_hours).await);
    record_notification_sync(hub, "snooze-expiry", notifications::expire_snoozes(hub).await);
    record_notification_sync(hub, "notification-prune", notifications::prune(hub).await.map(|pruned| pruned as usize));
    if let Some(fi) = &hub.config.fleet_issues {
        let result = match hub.paperclip.verify_routing(&fi.company_id, fi.project_id.as_deref(), fi.assignee_agent_id.as_deref()).await {
            Ok(()) => {
                let recovered = async {
                    let resolved = notifications::clear_paperclip_routing_error(hub).await?;
                    let rearmed = notifications::rearm_permanent_dead_fleet_creates(hub, resolved > 0).await?;
                    Ok(resolved + rearmed)
                }
                .await;
                Some(recovered)
            }
            Err(PortError::Rejected { status, message }) if (400..500).contains(&status) && status != 429 => {
                let detail = format!("Paperclip routing rejected ({status}): {message}");
                tracing::error!("{detail}");
                Some(notifications::report_paperclip_routing_error(hub, &detail).await.map(|()| 0))
            }
            Err(error) => {
                tracing::warn!(%error, "could not verify Paperclip routing");
                None
            }
        };
        if let Some(result) = result {
            record_notification_sync(hub, "paperclip", result);
        }
    }
}

async fn notify_sync(hub: &Hub, source: &str, raises: Vec<notifications::Raise>) {
    record_notification_sync(hub, source, notifications::sync(hub, source, raises).await);
}

fn record_notification_sync(hub: &Hub, source: &str, result: domain::DResult<usize>) {
    match result {
        Ok(changed) => {
            hub.record_sync_ok(source);
            if changed > 0 {
                tracing::debug!(source, changed, "notifications: producer pass");
            }
        }
        Err(error) => {
            tracing::error!(%error, source, "notifications: producer pass failed");
            hub.record_sync_error(source, error);
        }
    }
}

/// Merge one pack's channels into the registry.
///
/// A pack channel posts for real, so it may replace a fixture-only alias (a
/// seeded account transport or the built-in `fixture` name) instead of
/// colliding with it. A collision with a live built-in or an earlier pack still
/// fails startup.
fn merge_pack_channels(
    pack: &str,
    channels: &mut BTreeMap<String, Arc<dyn domain::ports::Publisher>>,
    incoming: BTreeMap<String, Arc<dyn domain::ports::Publisher>>,
    fixture_only: bool,
    builtin: &Arc<dyn domain::ports::Publisher>,
) -> anyhow::Result<()> {
    for (name, publisher) in incoming {
        let replaces_fixture_alias = fixture_only && channels.get(&name).is_some_and(|existing| Arc::ptr_eq(existing, builtin));
        anyhow::ensure!(
            replaces_fixture_alias || !channels.contains_key(&name),
            "pack {pack}: channel {name} collides with a built-in channel or an earlier pack"
        );
        channels.insert(name, publisher);
    }
    Ok(())
}

/// Register every workflow a pack declared. Startup fails on a refused
/// definition, so no request can name a workflow the hub never recorded.
async fn register_pack_workflows(hub: &domain::Hub, specs: &[domain::production::WorkflowSpec]) -> anyhow::Result<()> {
    use anyhow::Context as _;

    for spec in specs {
        domain::production::register_workflow(hub, spec).await.with_context(|| format!("registering {} v{}", spec.name, spec.version))?;
    }
    Ok(())
}

/// `packs.json`: a JSON object mapping pack id to that pack's config object.
fn read_packs_config(path: Option<&FsPath>) -> anyhow::Result<BTreeMap<String, Value>> {
    use anyhow::Context as _;

    let Some(path) = path else { return Ok(BTreeMap::new()) };
    let body = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let configs: BTreeMap<String, Value> = serde_json::from_str(&body).with_context(|| format!("parsing {}", path.display()))?;
    for id in configs.keys() {
        anyhow::ensure!(valid_pack_id(id), "pack id {id:?} must match [a-z0-9-]+");
    }
    Ok(configs)
}

pub const OPENAPI: &str = include_str!("../openapi.json");

async fn openapi() -> impl IntoResponse {
    ([(axum::http::header::CONTENT_TYPE, "application/json")], OPENAPI)
}

async fn status(State(s): State<AppState>, Caller(a): Caller) -> R<SystemStatus> {
    let mut status = domain::system::status(&s.hub, &a).await.map_err(err(&a))?;
    if a.principal.role != Role::Member {
        status.switch_train_gates = read_fleet_status(s.fleet_status_file.as_deref()).await.ok().and_then(|fleet| fleet.switch_train_gates);
    }
    Ok(Json(status))
}

async fn humanize(State(s): State<AppState>, Caller(a): Caller, Json(input): Json<HumanizeInput>) -> R<HumanizePreview> {
    a.require(domain::OPERATOR_OR_AGENT).map_err(err(&a))?;
    Ok(Json(s.hub.humanize_draft(input).await))
}

/// Why the fleet snapshot could not be served. The codes are stable: the
/// desktop and CLI branch on them.
#[derive(Debug, PartialEq, Eq)]
pub enum FleetStatusError {
    /// `HUB_FLEET_STATUS_FILE` is not set.
    Unconfigured,
    /// The file is missing or unreadable.
    Unavailable(String),
    /// Not a snapshot, or a schema version this hub does not know.
    Invalid(String),
}

impl std::fmt::Display for FleetStatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unconfigured => f.write_str("no fleet snapshot is configured"),
            Self::Unavailable(message) | Self::Invalid(message) => f.write_str(message),
        }
    }
}

/// Read the snapshot another tool rewrites atomically every few minutes.
///
/// Re-read per request: the file is small, and a cache would only add
/// staleness. `tokio::fs` keeps the read off the runtime threads.
pub async fn read_fleet_status(path: Option<&FsPath>) -> Result<contracts::fleet::FleetStatus, FleetStatusError> {
    let Some(path) = path else { return Err(FleetStatusError::Unconfigured) };
    let body = tokio::fs::read_to_string(path).await.map_err(|e| FleetStatusError::Unavailable(format!("{}: {e}", path.display())))?;
    let status: contracts::fleet::FleetStatus = serde_json::from_str(&body).map_err(|e| FleetStatusError::Invalid(e.to_string()))?;
    if status.schema_version != contracts::fleet::SCHEMA_VERSION {
        return Err(FleetStatusError::Invalid(format!(
            "schemaVersion {} is not {}",
            status.schema_version,
            contracts::fleet::SCHEMA_VERSION
        )));
    }
    Ok(status)
}

fn fleet_error(error: FleetStatusError, correlation_id: Option<String>) -> ApiErr {
    match error {
        FleetStatusError::Unconfigured => {
            ApiErr::coded(StatusCode::NOT_FOUND, "fleet_status_unconfigured", "HUB_FLEET_STATUS_FILE is not set", correlation_id)
        }
        FleetStatusError::Unavailable(message) => {
            ApiErr::coded(StatusCode::SERVICE_UNAVAILABLE, "fleet_status_unavailable", message, correlation_id)
        }
        FleetStatusError::Invalid(message) => ApiErr::coded(StatusCode::BAD_GATEWAY, "fleet_status_invalid", message, correlation_id),
    }
}

/// The hub never collects fleet data itself.
async fn fleet_status(State(s): State<AppState>, Caller(a): Caller) -> Result<impl IntoResponse, ApiErr> {
    a.require(&[Role::Operator, Role::Agent, Role::Procedure, Role::Ingest]).map_err(err(&a))?;
    let status = read_fleet_status(s.fleet_status_file.as_deref()).await.map_err(|e| fleet_error(e, a.correlation_id.clone()))?;
    let (stale, age) = notifications::fleet_snapshot_stale(&status, Utc::now());
    let mut headers = HeaderMap::new();
    headers.insert("x-fleet-status-stale", HeaderValue::from_static(if stale { "true" } else { "false" }));
    if let Some(seconds) = age {
        headers.insert("x-fleet-status-age-seconds", HeaderValue::from(seconds));
    }
    Ok((headers, Json(status)))
}

pub async fn read_secret_inventory(path: Option<&FsPath>) -> Result<contracts::SecretInventory, FleetStatusError> {
    let Some(path) = path else { return Err(FleetStatusError::Unconfigured) };
    let body = tokio::fs::read_to_string(path).await.map_err(|e| FleetStatusError::Unavailable(format!("{}: {e}", path.display())))?;
    let inventory: contracts::SecretInventory = serde_json::from_str(&body).map_err(|e| FleetStatusError::Invalid(e.to_string()))?;
    if inventory.schema_version != 1 {
        return Err(FleetStatusError::Invalid(format!("schemaVersion {} is not 1", inventory.schema_version)));
    }
    Ok(inventory)
}

fn secret_error_code(error: &FleetStatusError) -> &'static str {
    match error {
        FleetStatusError::Unconfigured => "secret_inventory_unconfigured",
        FleetStatusError::Unavailable(_) => "secret_inventory_unavailable",
        FleetStatusError::Invalid(_) => "secret_inventory_invalid",
    }
}

fn secret_inventory_stale(body: String) -> domain::notifications::Raise {
    domain::notifications::Raise {
        source: "secrets".into(),
        dedupe_key: "secrets:inventory-stale".into(),
        severity: Severity::Warning,
        title: "Secret inventory is stale".into(),
        body,
        subject_type: None,
        subject_id: None,
        url: None,
    }
}

async fn secrets(State(s): State<AppState>, Caller(a): Caller) -> R<contracts::SecretInventoryView> {
    a.require(&[Role::Operator, Role::Agent, Role::Procedure, Role::Ingest]).map_err(err(&a))?;
    let inventory = read_secret_inventory(s.secret_inventory_file.as_deref()).await.map_err(|e| {
        let status = match e {
            FleetStatusError::Unconfigured => StatusCode::NOT_FOUND,
            FleetStatusError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            FleetStatusError::Invalid(_) => StatusCode::BAD_GATEWAY,
        };
        ApiErr::coded(status, secret_error_code(&e), e.to_string(), a.correlation_id.clone())
    })?;
    let now = chrono::Utc::now();
    Ok(Json(contracts::SecretInventoryView {
        schema_version: inventory.schema_version,
        generated_at: inventory.generated_at,
        secrets: inventory
            .secrets
            .into_iter()
            .map(|secret| contracts::SecretView { state: domain::notifications::secret_state(&secret, now).into(), secret })
            .collect(),
    }))
}
async fn set_pause(State(s): State<AppState>, Caller(a): Caller, Json(b): Json<PauseIn>) -> R<SystemStatus> {
    call!(a, domain::system::set_pause(&s.hub, &a, b))
}
async fn today(State(s): State<AppState>, Caller(a): Caller) -> R<Today> {
    call!(a, domain::content::today(&s.hub, &a))
}
#[derive(Deserialize)]
struct SearchQ {
    q: String,
}
async fn search(State(s): State<AppState>, Caller(a): Caller, Query(q): Query<SearchQ>) -> R<Vec<SearchHit>> {
    call!(a, domain::content::search(&s.hub, &a, &q.q))
}
async fn history(State(s): State<AppState>, Caller(a): Caller, Path((t, id)): Path<(String, String)>) -> R<Vec<HistoryEntry>> {
    // Signal audit is always unavailable, including to granted stewards.
    if matches!(t.as_str(), "signal" | "intel_source") {
        return call!(a, domain::history_for_actor(&s.hub, &a, &t, &id));
    }
    let readers = if t == "notification" { domain::OPERATOR } else { domain::ANY_READER };
    a.require(readers).map_err(err(&a))?;
    call!(a, domain::history_for_actor(&s.hub, &a, &t, &id))
}

fn idempotency(h: &HeaderMap) -> Option<String> {
    h.get(IDEMPOTENCY_HEADER).and_then(|v| v.to_str().ok()).map(String::from)
}

async fn ingest_news(State(s): State<AppState>, Caller(a): Caller, h: HeaderMap, Json(b): Json<NewsEventIn>) -> R<IngestReceipt> {
    call!(a, domain::news::ingest(&s.hub, &a, b, idempotency(&h)))
}
async fn ingest_interaction(State(s): State<AppState>, Caller(a): Caller, Json(b): Json<InteractionIn>) -> R<IngestReceipt> {
    call!(a, domain::engagement::ingest(&s.hub, &a, b))
}
async fn news_list(State(s): State<AppState>, Caller(a): Caller) -> R<Vec<NewsItem>> {
    call!(a, domain::news::list(&s.hub, &a))
}
async fn news_get(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<NewsItem> {
    call!(a, domain::news::get(&s.hub, &a, id))
}
async fn ingest_opportunity(State(s): State<AppState>, Caller(a): Caller, Json(b): Json<OpportunityIn>) -> R<Opportunity> {
    call!(a, domain::opportunities::ingest(&s.hub, &a, b))
}
#[derive(Deserialize)]
struct OpportunityQ {
    state: Option<String>,
    due_within_days: Option<i32>,
}
async fn opportunity_list(State(s): State<AppState>, Caller(a): Caller, Query(q): Query<OpportunityQ>) -> R<Vec<Opportunity>> {
    let state = match q.state.as_deref() {
        None => None,
        Some(raw) => Some(OpportunityState::parse(raw).ok_or_else(|| {
            ApiErr::domain(
                DomainError::Invalid { code: "invalid_state", message: format!("{raw:?} is not an opportunity state") },
                a.correlation_id.clone(),
            )
        })?),
    };
    call!(a, domain::opportunities::list(&s.hub, &a, state, q.due_within_days))
}
async fn opportunity_get(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<Opportunity> {
    call!(a, domain::opportunities::get(&s.hub, &a, id))
}
async fn opportunity_decide(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<OpportunityDecisionIn>,
) -> R<Opportunity> {
    call!(a, domain::opportunities::decide(&s.hub, &a, id, b))
}
async fn renewal_list(State(s): State<AppState>, Caller(a): Caller) -> R<Vec<Renewal>> {
    call!(a, domain::renewals::list(&s.hub, &a))
}
async fn renewal_renewed(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(key): Path<String>,
    Json(b): Json<RenewalRenewedIn>,
) -> R<Renewal> {
    call!(a, domain::renewals::renewed(&s.hub, &a, &key, b))
}
async fn renewal_observe(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(key): Path<String>,
    Json(b): Json<ObserveRenewalIn>,
) -> R<Renewal> {
    call!(a, domain::renewals::observe(&s.hub, &a, &key, b))
}

#[derive(Deserialize)]
struct NotificationsQ {
    /// `open` (default) or `all`.
    state: Option<String>,
    after: Option<i64>,
    wait: Option<u64>,
    limit: Option<i64>,
    owner: Option<String>,
}

/// `GET /v1/notifications`: cursor replay plus a long poll.
///
/// The wake future is enabled *before* the query, so a raise that commits while
/// the query runs is not lost; the connection is back in the pool before the
/// wait starts.
// ponytail: in-process wake; a split worker process is seen at the client's next re-poll (<=55 s). LISTEN/NOTIFY if the worker is ever split.
async fn notification_list(State(s): State<AppState>, Caller(a): Caller, Query(q): Query<NotificationsQ>) -> R<NotificationPage> {
    let all = match q.state.as_deref() {
        None | Some("open") => false,
        Some("all") => true,
        Some(raw) => {
            return Err(ApiErr::domain(
                DomainError::Invalid { code: "invalid_state", message: format!("{raw:?} is not notification state open or all") },
                a.correlation_id.clone(),
            ));
        }
    };
    let wait = q.wait.unwrap_or(0).min(domain::notifications::MAX_WAIT_SECS);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(wait);
    loop {
        let notified = s.hub.notified.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let page =
            domain::notifications::page(&s.hub, &a, q.owner.as_deref(), q.after, all, q.limit.unwrap_or(domain::notifications::MAX_LIMIT))
                .await
                .map_err(err(&a))?;
        // A feed window of only filtered-out rows still moved the cursor: return
        // it, or the client would wait on changes it has already passed.
        let advanced = q.after.is_some_and(|after| page.cursor != after);
        if !page.items.is_empty() || advanced || wait == 0 || tokio::time::timeout_at(deadline, notified).await.is_err() {
            return Ok(Json(page));
        }
    }
}

async fn raise_notification(
    State(s): State<AppState>,
    Caller(a): Caller,
    Query(q): Query<NotificationsQ>,
    Json(b): Json<RaiseNotificationIn>,
) -> R<Notification> {
    call!(a, domain::notifications::post(&s.hub, &a, q.owner.as_deref(), b))
}

async fn sync_notifications(
    State(s): State<AppState>,
    Caller(a): Caller,
    Query(q): Query<NotificationsQ>,
    Json(b): Json<SyncNotificationsIn>,
) -> R<SyncNotificationsOut> {
    let changed = domain::notifications::sync_api(&s.hub, &a, q.owner.as_deref(), b).await.map_err(err(&a))?;
    Ok(Json(SyncNotificationsOut { changed }))
}

async fn ack_notifications(
    State(s): State<AppState>,
    Caller(a): Caller,
    Query(q): Query<NotificationsQ>,
    Json(b): Json<AckNotificationsIn>,
) -> R<NotificationPage> {
    call!(a, domain::notifications::ack(&s.hub, &a, q.owner.as_deref(), b))
}

async fn snooze_notification(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Query(q): Query<NotificationsQ>,
    Json(b): Json<SnoozeNotificationIn>,
) -> R<Notification> {
    call!(a, domain::notifications::snooze(&s.hub, &a, q.owner.as_deref(), id, b))
}
async fn personas(State(s): State<AppState>, Caller(a): Caller) -> R<Vec<Persona>> {
    call!(a, domain::canon::list_personas(&s.hub, &a))
}

async fn individual_look(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<IndividualLook> {
    call!(a, domain::look::get(&s.hub, &a, id))
}
async fn pin_look_reference(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<PinIn>) -> R<PinOut> {
    call!(a, domain::look::pin(&s.hub, &a, id, b))
}
async fn upload_look_image(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    h: HeaderMap,
    body: axum::body::Bytes,
) -> R<Asset> {
    let mime = header(&h, axum::http::header::CONTENT_TYPE.as_str()).unwrap_or_default();
    let attested = h.get("x-attest-not-real-person").is_some_and(|value| value == "true");
    call!(a, domain::look::upload(&s.hub, &a, id, mime, attested, &body))
}
async fn add_look_source(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<LookSourceIn>) -> R<Asset> {
    call!(a, domain::look::add_source(&s.hub, &a, id, b))
}
async fn request_look_pass(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<LookPassIn>) -> R<LookPass> {
    call!(a, domain::look::request_pass(&s.hub, &a, id, b))
}

async fn projects(State(s): State<AppState>, Caller(a): Caller) -> R<Vec<Project>> {
    call!(a, domain::projects::list(&s.hub, &a))
}
async fn project(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<Project> {
    call!(a, domain::projects::get(&s.hub, &a, id))
}
async fn create_project(State(s): State<AppState>, Caller(a): Caller, Json(b): Json<ProjectIn>) -> R<Project> {
    call!(a, domain::projects::create(&s.hub, &a, b))
}
async fn update_project(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<ProjectIn>) -> R<Project> {
    call!(a, domain::projects::update(&s.hub, &a, id, b))
}
async fn put_project_member(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path((id, persona)): Path<(Uuid, Uuid)>,
    Json(b): Json<ProjectMemberIn>,
) -> R<Project> {
    call!(a, domain::projects::put_member(&s.hub, &a, id, persona, b))
}
async fn remove_project_member(State(s): State<AppState>, Caller(a): Caller, Path((id, persona)): Path<(Uuid, Uuid)>) -> R<Project> {
    call!(a, domain::projects::remove_member(&s.hub, &a, id, persona))
}
async fn set_project_accounts(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<ProjectAccountsIn>,
) -> R<Project> {
    call!(a, domain::projects::set_accounts(&s.hub, &a, id, b))
}
#[derive(Deserialize)]
struct NewPersona {
    name: String,
}
async fn create_persona(State(s): State<AppState>, Caller(a): Caller, Json(b): Json<NewPersona>) -> R<Persona> {
    call!(a, domain::canon::create_persona(&s.hub, &a, &b.name))
}
async fn canon_list(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<Vec<CanonRevision>> {
    call!(a, domain::canon::list(&s.hub, &a, id))
}
#[derive(Deserialize)]
struct SoulMemoriesQ {
    #[serde(default)]
    include_sandbox: bool,
}
async fn soul_memories(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Query(q): Query<SoulMemoriesQ>,
) -> R<Vec<SoulMemory>> {
    call!(a, domain::soul::list_memories(&s.hub, &a, id, q.include_sandbox))
}
async fn create_soul_memory(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<CreateSoulMemoryIn>,
) -> R<SoulMemory> {
    call!(a, domain::soul::create_memory(&s.hub, &a, id, b))
}
async fn retrieve_soul_context(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<RetrieveSoulContextIn>,
) -> R<SoulContextOut> {
    call!(a, domain::soul::retrieve_context(&s.hub, &a, id, b))
}
async fn check_hook_novelty(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<NoveltyCheckIn>,
) -> R<NoveltyCheckOut> {
    call!(a, domain::soul::check_hook_novelty(&s.hub, &a, Some(id), b))
}
#[derive(Deserialize)]
struct VoiceExemplarsQ {
    mode: Option<VoiceMode>,
}
async fn voice_exemplars(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Query(q): Query<VoiceExemplarsQ>,
) -> R<Vec<VoiceExemplar>> {
    call!(a, domain::soul::list_voice_exemplars(&s.hub, &a, id, q.mode))
}
async fn create_voice_exemplar(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<CreateVoiceExemplarIn>,
) -> R<VoiceExemplar> {
    call!(a, domain::soul::create_voice_exemplar(&s.hub, &a, id, b))
}
async fn persona_state(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<Option<PersonaState>> {
    call!(a, domain::soul::latest_persona_state(&s.hub, &a, id))
}
async fn upsert_persona_state(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<UpsertPersonaStateIn>,
) -> R<PersonaState> {
    call!(a, domain::soul::upsert_persona_state(&s.hub, &a, id, b))
}
async fn set_profile(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<IndividualProfile>) -> R<Persona> {
    call!(a, domain::canon::set_profile(&s.hub, &a, id, b))
}
async fn draft_canon(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<CanonDraftIn>) -> R<CanonBody> {
    call!(a, domain::canon::draft_canon(&s.hub, &a, id, b))
}
async fn canon_reviews(State(s): State<AppState>, Caller(a): Caller) -> R<Vec<CanonRevision>> {
    call!(a, domain::canon::reviews(&s.hub, &a))
}
async fn request_canon_comments(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<CanonRevision> {
    call!(a, domain::canon::request_comments(&s.hub, &a, id))
}
async fn canon_comment(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<CanonCommentIn>,
) -> R<CanonRevision> {
    call!(a, domain::canon::comment(&s.hub, &a, id, b))
}
async fn canon_propose(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<CanonProposalIn>,
) -> R<CanonRevision> {
    call!(a, domain::canon::propose(&s.hub, &a, id, b))
}
async fn canon_decide(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<CanonDecisionIn>,
) -> R<CanonRevision> {
    call!(a, domain::canon::decide(&s.hub, &a, id, b))
}
async fn workflows(State(s): State<AppState>, Caller(a): Caller) -> R<Vec<Workflow>> {
    call!(a, domain::production::workflows(&s.hub, &a))
}
async fn accounts(State(s): State<AppState>, Caller(a): Caller) -> R<Vec<Account>> {
    call!(a, domain::system::accounts(&s.hub, &a))
}
async fn content_list(State(s): State<AppState>, Caller(a): Caller, Query(query): Query<ListPageQuery>) -> Result<Response, ApiErr> {
    domain::content::list(&s.hub, &a, query).await.map(list_response).map_err(err(&a))
}

pub(crate) fn list_response<T: serde::Serialize>(page: ListPage<T>) -> Response {
    let mut response = Json(page.items).into_response();
    if let Some(cursor) = page.next_cursor {
        response.headers_mut().insert(NEXT_CURSOR_HEADER, HeaderValue::try_from(cursor).expect("list cursor is ASCII"));
    }
    response
}
async fn create_brief(State(s): State<AppState>, Caller(a): Caller, Json(b): Json<CreateBriefIn>) -> R<ContentItem> {
    call!(a, domain::content::create_brief(&s.hub, &a, b))
}
async fn content_detail(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<ContentDetail> {
    call!(a, domain::content::detail(&s.hub, &a, id))
}
async fn update_brief(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<Brief>) -> R<ContentItem> {
    call!(a, domain::content::update_brief(&s.hub, &a, id, b))
}
async fn generate(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<GenerateIn>) -> R<GenerationRequest> {
    call!(a, domain::production::generate(&s.hub, &a, id, b))
}
async fn freeze(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<FreezeReleaseIn>) -> R<ReleaseRevision> {
    call!(a, domain::release::freeze(&s.hub, &a, id, b))
}
async fn cancel_generation(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<CancelOut> {
    call!(a, domain::production::cancel(&s.hub, &a, id))
}
async fn receipt(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<ReceiptIn>) -> R<GenerationRequest> {
    call!(a, domain::production::record_receipt(&s.hub, &a, id, b))
}

fn header<'a>(h: &'a HeaderMap, name: &str) -> Option<&'a str> {
    h.get(name).and_then(|v| v.to_str().ok())
}

/// `POST /v1/generations/{id}/artifacts`: raw output bytes with
/// `x-artifact-source`, `content-type` and `x-sha256`.
async fn upload_artifact(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    h: HeaderMap,
    body: axum::body::Body,
) -> R<GenerationRequest> {
    let source = header(&h, "x-artifact-source").unwrap_or_default();
    let sha256 = header(&h, "x-sha256").unwrap_or_default();
    let mime = header(&h, axum::http::header::CONTENT_TYPE.as_str()).unwrap_or("application/octet-stream");
    let mut body = integrations::store::body_reader(body.into_data_stream());
    domain::production::upload_artifact(&s.hub, &a, id, source, mime, sha256, &mut body).await.map(Json).map_err(|error| {
        if error.code() == "artifact_too_large" {
            ApiErr::coded(StatusCode::PAYLOAD_TOO_LARGE, error.code(), error.to_string(), a.correlation_id)
        } else {
            err(&a)(error)
        }
    })
}
async fn assets(State(s): State<AppState>, Caller(a): Caller) -> R<Vec<Asset>> {
    call!(a, domain::production::all_assets(&s.hub, &a))
}
async fn select_asset(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<SelectAssetIn>) -> R<Asset> {
    call!(a, domain::production::select_asset(&s.hub, &a, id, b))
}
async fn asset_content(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> Result<Response, ApiErr> {
    let (mime, reader) = domain::production::asset_content(&s.hub, &a, id).await.map_err(err(&a))?;
    let mut resp = axum::body::Body::from_stream(integrations::store::asset_stream(reader)).into_response();
    resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_str(&mime).unwrap_or(HeaderValue::from_static("application/octet-stream")),
    );
    // Content-addressed: safe to cache, never sniff.
    resp.headers_mut().insert("x-content-type-options", HeaderValue::from_static("nosniff"));
    resp.headers_mut()
        .insert(axum::http::header::CONTENT_SECURITY_POLICY, HeaderValue::from_static("default-src 'none'; style-src 'unsafe-inline'"));
    Ok(resp)
}
async fn request_review(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<ReleaseRevision> {
    call!(a, domain::release::request_review(&s.hub, &a, id))
}
/// One frozen revision; the operator's clients read the text, settings and
/// payload hash before deciding in Paperclip.
async fn release_get(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<ReleaseRevision> {
    call!(a, domain::release::show(&s.hub, &a, id))
}
async fn link_approval(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<LinkApprovalIn>,
) -> R<ReleaseRevision> {
    call!(a, domain::release::link_approval(&s.hub, &a, id, b))
}
async fn schedule(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<ScheduleIn>,
) -> R<Vec<PublicationIntent>> {
    call!(a, domain::release::schedule(&s.hub, &a, id, b))
}
async fn intents(State(s): State<AppState>, Caller(a): Caller, Query(query): Query<PublicationIntentsQuery>) -> R<Vec<PublicationIntent>> {
    call!(a, domain::release::all_intents(&s.hub, &a, query))
}
async fn cancel_intent(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<PublicationIntent> {
    call!(a, domain::release::cancel_intent(&s.hub, &a, id))
}
async fn dispatch(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<DispatchIn>) -> R<DispatchOut> {
    call!(a, domain::release::dispatch(&s.hub, &a, id, b))
}
async fn resolve_intent(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<Uuid>,
    Json(b): Json<ResolveIntentIn>,
) -> R<PublicationIntent> {
    call!(a, domain::release::resolve_intent(&s.hub, &a, id, b))
}
async fn relationships(State(s): State<AppState>, Caller(a): Caller, Query(query): Query<ListPageQuery>) -> Result<Response, ApiErr> {
    domain::engagement::list(&s.hub, &a, query).await.map(list_response).map_err(err(&a))
}
async fn relationship(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<RelationshipDetail> {
    call!(a, domain::engagement::detail(&s.hub, &a, id))
}
async fn draft_reply(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<DraftReplyIn>) -> R<ReplyDraft> {
    call!(a, domain::engagement::draft_reply(&s.hub, &a, id, b))
}
async fn draft_assistant_reply(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<ReplyDraft> {
    call!(a, domain::engagement::draft_assistant_reply(&s.hub, &a, id))
}
async fn takeover(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<Relationship> {
    call!(a, domain::engagement::takeover(&s.hub, &a, id))
}
async fn release_rel(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<Relationship> {
    call!(a, domain::engagement::release_to_agent(&s.hub, &a, id))
}
async fn handoff(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>) -> R<HandoffOut> {
    call!(a, domain::engagement::handoff(&s.hub, &a, id))
}
async fn follow_up(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<FollowUpIn>) -> R<Relationship> {
    call!(a, domain::engagement::set_follow_up(&s.hub, &a, id, b))
}
async fn decide_draft(State(s): State<AppState>, Caller(a): Caller, Path(id): Path<Uuid>, Json(b): Json<DraftDecisionIn>) -> R<ReplyDraft> {
    call!(a, domain::engagement::decide_draft(&s.hub, &a, id, b))
}
async fn chat(State(s): State<AppState>, Caller(a): Caller, Path((t, id)): Path<(String, Uuid)>) -> R<Vec<ChatMessage>> {
    call!(a, domain::content::chat(&s.hub, &a, &t, id))
}
async fn send_chat(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path((t, id)): Path<(String, Uuid)>,
    Json(b): Json<ChatMessageIn>,
) -> R<Vec<ChatMessage>> {
    call!(a, domain::content::send_chat(&s.hub, &a, &t, id, b))
}

// Fixture-only board actions. Absent (404) when Paperclip is live.
fn fixture(s: &AppState, a: &Actor) -> Result<Arc<integrations::fixture::FixturePaperclip>, ApiErr> {
    a.require(domain::OPERATOR).map_err(err(a))?;
    s.fixture_paperclip.clone().ok_or_else(|| ApiErr::domain(DomainError::NotFound("fixture paperclip"), a.correlation_id.clone()))
}
async fn fixture_approvals(State(s): State<AppState>, Caller(a): Caller) -> Result<Json<serde_json::Value>, ApiErr> {
    let f = fixture(&s, &a)?;
    Ok(Json(serde_json::to_value(f.approvals()).unwrap_or_default()))
}
#[derive(Deserialize)]
struct Decide {
    approve: bool,
}
async fn fixture_decide(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(id): Path<String>,
    Json(b): Json<Decide>,
) -> Result<Json<serde_json::Value>, ApiErr> {
    let f = fixture(&s, &a)?;
    let view = f
        .decide(&id, b.approve, &format!("fixture-board:{}", a.principal.name))
        .map_err(|e| ApiErr::domain(DomainError::Invalid { code: "fixture", message: e.to_string() }, None))?;
    Ok(Json(serde_json::to_value(view).unwrap_or_default()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_file(name: &str, body: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("fleet-status-{}-{name}.json", Uuid::new_v4()));
        std::fs::write(&path, body).unwrap();
        path
    }

    const SNAPSHOT: &str = r#"{
      "schemaVersion": 1,
      "generatedAt": "2026-11-10T03:10:00Z",
      "targetRevision": "new",
      "hosts": [
        {"name": "atlas", "health": "healthy", "revision": "new", "checkedAt": "2026-11-10T03:09:00Z"},
        {"name": "nomad", "health": "healthy", "revision": "old", "checkedAt": "2026-11-10T03:09:00Z"}
      ],
      "monitoring": {"monitored": 4, "alerts": []}
    }"#;

    #[test]
    fn a_pack_channel_replaces_a_fixture_alias_but_not_a_live_one() {
        let builtin: Arc<dyn domain::ports::Publisher> = Arc::new(integrations::fixture::FixturePublisher::default());
        let pack: Arc<dyn domain::ports::Publisher> = Arc::new(integrations::fixture::FixturePublisher::default());
        let mut channels = BTreeMap::from([("plinth".to_string(), builtin.clone()), ("fixture".to_string(), builtin.clone())]);

        // Fixture mode: the pack wins over a seeded transport alias and over
        // the built-in `fixture` name.
        for name in ["plinth", "fixture"] {
            let incoming = BTreeMap::from([(name.to_string(), pack.clone())]);
            merge_pack_channels("plinth", &mut channels, incoming, true, &builtin).unwrap();
            assert!(Arc::ptr_eq(channels.get(name).unwrap(), &pack), "{name} belongs to the pack");
        }

        // A live collision is still a startup failure: an earlier pack's
        // channel, and the built-in adapter outside fixture mode.
        let mut taken = BTreeMap::from([("plinth".to_string(), pack.clone())]);
        let err = merge_pack_channels("studio", &mut taken, BTreeMap::from([("plinth".to_string(), pack.clone())]), true, &builtin)
            .unwrap_err()
            .to_string();
        assert!(err.contains("studio") && err.contains("plinth"), "the pack and channel are named: {err}");

        let mut live = BTreeMap::from([("postiz".to_string(), builtin.clone())]);
        let err = merge_pack_channels("plinth", &mut live, BTreeMap::from([("postiz".to_string(), pack.clone())]), false, &builtin)
            .unwrap_err()
            .to_string();
        assert!(err.contains("plinth") && err.contains("postiz"), "the pack and channel are named: {err}");
    }

    #[tokio::test]
    async fn read_secret_inventory_accepts_mixed_rotation_metadata() {
        use serde_json::json;

        let mut secrets = vec![json!({
            "id":"unannotated","tree":"root","scope":"host-a","category":"oauth","kind":"external",
            "expiry":{"type":"unknown"},"rotation":null,"consumers":[]
        })];
        for (i, note) in [None, Some("dashboard"), None, Some("portal"), None, Some("console")].into_iter().enumerate() {
            secrets.push(json!({
                "id":format!("annotated-{i}"),"tree":"home","scope":"can","category":"oauth","kind":"external",
                "custodian":"can","expiry":{"type":"at","date":"2026-11-10"},"consumers":[],
                "rotation":{"method":"manual","command":null,"note":note}
            }));
        }
        let input = json!({"schemaVersion":1,"generatedAt":"2026-11-10T03:10:00Z","secrets":secrets});
        let path = temp_file("secret-rotations", &input.to_string());
        let result = read_secret_inventory(Some(&path)).await;
        std::fs::remove_file(path).unwrap();
        let inventory = result.unwrap();
        assert_eq!(inventory.secrets.len(), secrets.len());
        for (secret, row) in inventory.secrets.iter().zip(secrets) {
            assert_eq!(serde_json::to_value(&secret.rotation).unwrap(), row["rotation"]);
        }
    }

    #[tokio::test]
    async fn secret_inventory_rejects_unsupported_schema_and_expiry() {
        let unsupported = temp_file("secret-schema", r#"{"schemaVersion":2,"generatedAt":"invalid","secrets":[]}"#);
        assert!(matches!(read_secret_inventory(Some(&unsupported)).await, Err(FleetStatusError::Invalid(_))));
        std::fs::remove_file(unsupported).unwrap();
        let invalid = temp_file(
            "secret-expiry",
            r#"{"schemaVersion":1,"generatedAt":"invalid","secrets":[{"id":"x","tree":"home","scope":"can","category":"oauth","project":null,"kind":"external","custodian":"can","expiry":{"type":"other"},"rotatedAt":null,"rotation":{"method":"manual","command":"","note":""},"consumers":[]}]}"#,
        );
        assert!(matches!(read_secret_inventory(Some(&invalid)).await, Err(FleetStatusError::Invalid(_))));
        std::fs::remove_file(invalid).unwrap();
    }

    #[tokio::test]
    async fn fleet_status_reads_the_snapshot_and_maps_its_failures() {
        let ok = temp_file("ok", SNAPSHOT);
        let status = read_fleet_status(Some(&ok)).await.unwrap();
        assert_eq!(status.hosts.len(), 2);
        assert_eq!(status.attention(), 1, "nomad is outdated");
        std::fs::remove_file(&ok).unwrap();

        assert!(matches!(read_fleet_status(None).await, Err(FleetStatusError::Unconfigured)));
        let missing = std::env::temp_dir().join(format!("missing-{}.json", Uuid::new_v4()));
        assert!(matches!(read_fleet_status(Some(&missing)).await, Err(FleetStatusError::Unavailable(_))));

        let broken = temp_file("broken", "{ not json");
        assert!(matches!(read_fleet_status(Some(&broken)).await, Err(FleetStatusError::Invalid(_))));
        std::fs::remove_file(&broken).unwrap();

        let stale_schema = temp_file("schema", &SNAPSHOT.replace("\"schemaVersion\": 1", "\"schemaVersion\": 2"));
        assert!(matches!(read_fleet_status(Some(&stale_schema)).await, Err(FleetStatusError::Invalid(_))));
        std::fs::remove_file(&stale_schema).unwrap();

        for (error, want_status, want_code) in [
            (FleetStatusError::Unconfigured, StatusCode::NOT_FOUND, "fleet_status_unconfigured"),
            (FleetStatusError::Unavailable("gone".into()), StatusCode::SERVICE_UNAVAILABLE, "fleet_status_unavailable"),
            (FleetStatusError::Invalid("bad".into()), StatusCode::BAD_GATEWAY, "fleet_status_invalid"),
        ] {
            let api = fleet_error(error, None);
            assert_eq!(api.status, want_status);
            assert_eq!(api.code, want_code);
        }
    }
}
