use std::time::Duration;
use tokio::sync::watch;

use axum::Json;
use axum::extract::{Path, State, rejection::JsonRejection};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use contracts::recovery::*;
use domain::providers::recovery::{self, Command};
use domain::{DomainError, Hub};
use futures_util::{Stream, TryStreamExt};
use uuid::Uuid;

use crate::{ApiErr, AppState, Caller, R, err};

// This is not an OAuth redirect endpoint. In particular, never accept
// credentials or authorization codes in a query string.
pub(super) async fn no_query(req: axum::extract::Request, next: axum::middleware::Next) -> Result<axum::response::Response, ApiErr> {
    if req.uri().query().is_some() {
        return Err(ApiErr::coded(StatusCode::BAD_REQUEST, "unexpected_query", "query parameters not supported", None));
    }
    Ok(next.run(req).await)
}

// Serde errors may contain a rejected value or field name. Never echo one.
type Body<T> = Result<Json<T>, JsonRejection>;
fn payload<T>(input: Body<T>) -> Result<T, ApiErr> {
    input.map(|Json(v)| v).map_err(|e| ApiErr::coded(e.status(), "invalid_recovery_payload", "invalid recovery payload", None))
}

pub(super) async fn identities(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(provider): Path<String>,
    body: Body<IdentityInventory>,
) -> R<usize> {
    recovery::identities(&s.hub, &a, &provider, payload(body)?).await.map(Json).map_err(err(&a))
}

pub(super) async fn presence(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(provider): Path<String>,
    body: Body<Presence>,
) -> Result<StatusCode, ApiErr> {
    recovery::ingest_presence(&s.hub, &a, &provider, payload(body)?).await.map_err(err(&a))?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn provider(State(s): State<AppState>, Caller(a): Caller, Path(provider): Path<String>) -> R<OperatorRecovery> {
    recovery::inspect(&s.hub, &a, &provider, None).await.map(Json).map_err(err(&a))
}

pub(super) async fn account(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path((provider, account)): Path<(String, String)>,
) -> R<OperatorRecovery> {
    recovery::inspect(&s.hub, &a, &provider, Some(&account)).await.map(Json).map_err(err(&a))
}

pub(super) async fn account_history(
    State(s): State<AppState>,
    Caller(a): Caller,
    path: Result<Path<(String, String, i64)>, axum::extract::rejection::PathRejection>,
) -> R<Vec<RecoveryAudit>> {
    let Path((provider, account, before)) =
        path.map_err(|_| ApiErr::coded(StatusCode::BAD_REQUEST, "invalid_cursor", "invalid event cursor", None))?;
    recovery::account_history(&s.hub, &a, &provider, &account, before).await.map(Json).map_err(err(&a))
}

pub(super) async fn clear_suspension(
    State(s): State<AppState>,
    Caller(a): Caller,
    Path(provider): Path<String>,
    body: Body<ClearSuspension>,
) -> Result<StatusCode, ApiErr> {
    recovery::clear_suspension(&s.hub, &a, &provider, &payload(body)?.account_id).await.map_err(err(&a))?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn queue(State(s): State<AppState>, Caller(a): Caller) -> R<RecoveryQueue> {
    recovery::queue(&s.hub, &a).await.map(Json).map_err(err(&a))
}

type TaskPath = Result<Path<Uuid>, axum::extract::rejection::PathRejection>;

fn task_id(path: TaskPath) -> Result<Uuid, ApiErr> {
    path.map(|Path(id)| id).map_err(|_| ApiErr::coded(StatusCode::BAD_REQUEST, "invalid_task", "invalid recovery task", None))
}

pub(super) async fn start(State(s): State<AppState>, Caller(a): Caller, path: TaskPath, body: Body<Start>) -> R<Decision> {
    payload(body)?;
    recovery::decide(&s.hub, &a, task_id(path)?, Command::Start).await.map(Json).map_err(err(&a))
}

pub(super) async fn complete(
    State(s): State<AppState>,
    Caller(a): Caller,
    path: TaskPath,
    body: Body<LoginVerificationReport>,
) -> R<Decision> {
    recovery::decide(&s.hub, &a, task_id(path)?, Command::Complete(payload(body)?)).await.map(Json).map_err(err(&a))
}

pub(super) async fn action(State(s): State<AppState>, Caller(a): Caller, path: TaskPath, body: Body<Action>) -> R<Decision> {
    recovery::decide(&s.hub, &a, task_id(path)?, Command::Action(payload(body)?)).await.map(Json).map_err(err(&a))
}

pub(super) async fn events(
    State(s): State<AppState>,
    Caller(a): Caller,
    headers: HeaderMap,
    wake: Option<axum::Extension<watch::Sender<()>>>,
) -> Result<Sse<impl Stream<Item = Result<Event, DomainError>>>, ApiErr> {
    let after = headers
        .get("last-event-id")
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(|v| v.parse::<i64>().ok())
                .filter(|v| *v >= 0)
                .ok_or_else(|| ApiErr::coded(StatusCode::BAD_REQUEST, "invalid_cursor", "invalid event cursor", None))
        })
        .transpose()?;
    let stream =
        recovery::personal_events(&s.hub, &a, after, wake.map(|w| w.subscribe())).await.map_err(err(&a))?.and_then(|e| async move {
            Event::default()
                .id(e.event_id.to_string())
                .event("recovery")
                .json_data(e)
                .map_err(|_| DomainError::Internal("recovery event encoding failed".into()))
        });
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

// Only the cursor crosses worker boundaries. Never broadcast one user's task
// or inventory to another user's stream, even during lag or reconnect.
struct Committed(watch::Sender<i64>);

impl recovery::RecoveryEventSink for Committed {
    fn emit(&self, event: recovery::RecoveryEvent) {
        let (recovery::RecoveryEvent::Transition(row) | recovery::RecoveryEvent::TaskAutoResolved(row)) = event;
        self.0.send_replace(row.event_id);
    }
}

async fn recovery_coalescer(mut events: watch::Receiver<i64>, wake: watch::Sender<()>) {
    while events.changed().await.is_ok() {
        // Bound latency from the first transition, even under continuous load.
        tokio::time::sleep(Duration::from_millis(250)).await;
        events.mark_unchanged();
        wake.send_replace(());
    }
}

async fn recovery_snooze(hub: &Hub, mut events: watch::Receiver<i64>) {
    let mut tick = tokio::time::interval(Duration::from_secs(15));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tick.tick().await;
    let mut due = true;
    loop {
        if due && let Err(error) = recovery::revalidate(hub).await {
            tracing::error!(%error,"provider recovery revalidation failed");
        }
        // A restart must recover snoozes even if no user opens the console.
        let next = domain::sqlx::query_scalar::<_, Option<chrono::DateTime<chrono::Utc>>>(
            "select min(snooze_until) from provider_recovery_tasks where closed_at is null",
        )
        .fetch_one(&hub.db)
        .await;
        let limit = Duration::from_secs(15);
        let wait = match next {
            Ok(Some(at)) => (at - chrono::Utc::now()).to_std().unwrap_or_default().clamp(Duration::from_millis(100), limit),
            Ok(None) => limit,
            Err(error) => {
                tracing::error!(%error,"recovery deadline read failed");
                limit
            }
        };
        due = tokio::select! {
            _ = tick.tick() => true,
            _ = tokio::time::sleep(wait) => true,
            changed = events.changed() => if changed.is_err() {return} else {false},
        };
    }
}

pub(super) async fn workers(hub: &Hub, wake: watch::Sender<()>) {
    let sink = Committed(watch::Sender::new(0));
    let pump = async {
        let mut cursor = None;
        loop {
            if cursor.is_none() {
                match domain::sqlx::query_scalar("select coalesce(max(event_id),0) from provider_recovery_audit_events")
                    .fetch_one(&hub.db)
                    .await
                {
                    Ok(id) => cursor = Some(id),
                    Err(error) => tracing::error!(%error,"recovery cursor unavailable"),
                }
            }
            if let Some(after) = cursor {
                if let Err(error) = recovery::dispatch(hub, after, &sink).await {
                    tracing::error!(%error,"recovery event stream interrupted");
                }
                cursor = Some(after.max(*sink.0.borrow()));
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    };
    tokio::join!(pump, recovery_coalescer(sink.0.subscribe(), wake), recovery_snooze(hub, sink.0.subscribe()));
}
