use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostizIntegration {
    pub id: String,
    pub name: String,
    pub identifier: String,
    pub profile: Option<String>,
    pub disabled: bool,
    pub picture: Option<String>,
    pub synced_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostizPost {
    pub post_id: String,
    pub integration_id: String,
    pub state: String,
    pub publish_date: DateTime<Utc>,
    pub release_url: Option<String>,
    pub content_preview: String,
    pub intent_id: Option<Uuid>,
    pub synced_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PostizSyncIn {
    pub start_date: Option<DateTime<Utc>>,
    pub end_date: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostizSyncOut {
    pub integrations_synced: u64,
    pub posts_synced: u64,
    pub start_date: DateTime<Utc>,
    pub end_date: DateTime<Utc>,
    pub synced_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PostizPostsQuery {
    pub start_date: Option<DateTime<Utc>>,
    pub end_date: Option<DateTime<Utc>>,
    pub integration_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostizSlotCollision {
    pub source: String,
    pub id: String,
    pub scheduled_at: DateTime<Utc>,
    pub state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostizSlotOut {
    pub integration_id: String,
    pub postiz_suggested_at: DateTime<Utc>,
    pub suggested_at: DateTime<Utc>,
    pub adjusted_for_collision: bool,
    #[serde(default)]
    pub collisions: Vec<PostizSlotCollision>,
}
