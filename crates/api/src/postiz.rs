use axum::extract::{Path, Query, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use contracts::{PostizIntegration, PostizPost, PostizPostsQuery, PostizSlotOut, PostizSyncIn, PostizSyncOut};
use domain::postiz;
use serde::Deserialize;

use crate::{AppState, Caller, R, err};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/publisher/postiz/integrations", get(integrations))
        .route("/publisher/postiz/sync", post(sync))
        .route("/publisher/postiz/posts", get(posts))
        .route("/publisher/postiz/integrations/{integration_id}/find-slot", get(find_slot))
}

#[derive(Deserialize)]
struct IntegrationsQuery {
    #[serde(default)]
    refresh: bool,
}

async fn integrations(
    State(state): State<AppState>,
    Caller(actor): Caller,
    Query(q): Query<IntegrationsQuery>,
) -> R<Vec<PostizIntegration>> {
    postiz::list_integrations(&state.hub, &actor, q.refresh).await.map(Json).map_err(err(&actor))
}

async fn sync(State(state): State<AppState>, Caller(actor): Caller, body: Option<Json<PostizSyncIn>>) -> R<PostizSyncOut> {
    let input = body.map(|Json(input)| input).unwrap_or_default();
    postiz::sync(&state.hub, &actor, input).await.map(Json).map_err(err(&actor))
}

async fn posts(State(state): State<AppState>, Caller(actor): Caller, Query(q): Query<PostizPostsQuery>) -> R<Vec<PostizPost>> {
    postiz::list_posts(&state.hub, &actor, q).await.map(Json).map_err(err(&actor))
}

async fn find_slot(State(state): State<AppState>, Caller(actor): Caller, Path(integration_id): Path<String>) -> R<PostizSlotOut> {
    postiz::find_slot(&state.hub, &actor, &integration_id).await.map(Json).map_err(err(&actor))
}
