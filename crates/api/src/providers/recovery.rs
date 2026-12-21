use std::time::Duration;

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

pub(super) async fn complete(State(s): State<AppState>, Caller(a): Caller, path: TaskPath, body: Body<Completion>) -> R<Decision> {
    recovery::decide(&s.hub, &a, task_id(path)?, Command::Complete(payload(body)?)).await.map(Json).map_err(err(&a))
}

pub(super) async fn action(State(s): State<AppState>, Caller(a): Caller, path: TaskPath, body: Body<Action>) -> R<Decision> {
    recovery::decide(&s.hub, &a, task_id(path)?, Command::Action(payload(body)?)).await.map(Json).map_err(err(&a))
}

pub(super) async fn events(
    State(s): State<AppState>,
    Caller(a): Caller,
    headers: HeaderMap,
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
    let stream = recovery::personal_events(&s.hub, &a, after).await.map_err(err(&a))?.and_then(|e| async move {
        Event::default()
            .id(e.event_id.to_string())
            .event("recovery")
            .json_data(e)
            .map_err(|_| DomainError::Internal("recovery event encoding failed".into()))
    });
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

pub(super) async fn revalidation_loop(hub: &Hub) {
    let mut timer = tokio::time::interval(Duration::from_secs(15));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        timer.tick().await;
        if let Err(error) = recovery::revalidate(hub).await {
            tracing::error!(%error,"provider recovery revalidation failed");
        }
    }
}
