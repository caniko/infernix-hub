use super::*;
use axum::extract::rejection::JsonRejection;
use domain::inference::{self, IdleTarget, Target};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/inference/permit", post(permit))
        .route("/inference/wakes", post(wake))
        .route("/inference/wakes/pending", get(pending))
        .route("/inference/wakes/{id}/settle", post(settle))
        .route("/inference/wakes/idle", post(idle))
        .layer(axum::extract::DefaultBodyLimit::max(4096))
}
async fn permit(State(state): State<AppState>, Caller(actor): Caller, body: Result<Json<Target>, JsonRejection>) -> R<inference::Permit> {
    let Json(key) = body.map_err(|_| {
        ApiErr::coded(StatusCode::BAD_REQUEST, "invalid_permit", "expected only providerId, modelId, revision and capability", None)
    })?;
    call!(actor, inference::permit(&state.hub, &actor, &key))
}
async fn wake(
    State(state): State<AppState>,
    Caller(actor): Caller,
    body: Result<Json<Target>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiErr> {
    let Json(key) = body.map_err(|_| {
        ApiErr::coded(StatusCode::BAD_REQUEST, "invalid_wake", "expected only providerId, modelId, revision and capability", None)
    })?;
    let id = inference::wake(&state.hub, &actor, &key).await.map_err(err(&actor))?;
    Ok((StatusCode::ACCEPTED, Json(serde_json::json!({"id":id}))))
}
async fn pending(State(state): State<AppState>, Caller(actor): Caller) -> R<Vec<inference::Pending>> {
    call!(actor, inference::pending(&state.hub, &actor))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settlement {
    ready: bool,
}
async fn settle(
    State(state): State<AppState>,
    Caller(actor): Caller,
    Path(id): Path<Uuid>,
    body: Result<Json<Settlement>, JsonRejection>,
) -> Result<StatusCode, ApiErr> {
    let Json(body) = body.map_err(|_| ApiErr::coded(StatusCode::BAD_REQUEST, "invalid_settlement", "expected only ready", None))?;
    inference::settle(&state.hub, &actor, id, body.ready).await.map_err(err(&actor))?;
    Ok(StatusCode::NO_CONTENT)
}
async fn idle(
    State(state): State<AppState>,
    Caller(actor): Caller,
    body: Result<Json<IdleTarget>, JsonRejection>,
) -> Result<StatusCode, ApiErr> {
    let Json(key) = body.map_err(|_| {
        ApiErr::coded(StatusCode::BAD_REQUEST, "invalid_idle", "expected only wakeId, providerId, modelId and revision", None)
    })?;
    inference::mark_idle(&state.hub, &actor, &key).await.map_err(err(&actor))?;
    Ok(StatusCode::NO_CONTENT)
}
