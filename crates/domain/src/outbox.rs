//! Transactional outbox. Commands are written with the state change that
//! causes them. The worker claims a committed lease before delivery and
//! fences each acknowledgement with the lease token.

use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use uuid::Uuid;

use crate::{Actor, DResult, Hub};

pub const PAPERCLIP_CREATE_ISSUE: &str = "paperclip.create_issue";
pub const PAPERCLIP_COMMENT_ISSUE: &str = "paperclip.comment_issue";
pub const PAPERCLIP_UPDATE_ISSUE: &str = "paperclip.update_issue";
pub const PAPERCLIP_CREATE_APPROVAL: &str = "paperclip.create_approval";
pub const WINDMILL_RUN_GENERATION: &str = "windmill.run_generation";
pub const WINDMILL_CANCEL_JOB: &str = "windmill.cancel_job";
pub const WINDMILL_SCHEDULE_PUBLICATION: &str = "windmill.schedule_publication";
pub const PUBLISHER_SEND_REPLY: &str = "publisher.send_reply";
pub const MAX_ATTEMPTS: i32 = 12;
pub const PERMANENT_4XX_PREFIX: &str = "permanent 4xx: ";

/// Core topics the worker handles itself; packs may not override them.
pub const CORE_TOPICS: &[&str] = &[
    PAPERCLIP_CREATE_ISSUE,
    PAPERCLIP_COMMENT_ISSUE,
    PAPERCLIP_UPDATE_ISSUE,
    PAPERCLIP_CREATE_APPROVAL,
    WINDMILL_RUN_GENERATION,
    WINDMILL_CANCEL_JOB,
    WINDMILL_SCHEDULE_PUBLICATION,
    PUBLISHER_SEND_REPLY,
];

/// What to do with a claimed row after a delivery attempt.
#[derive(Debug, Clone, PartialEq)]
pub enum Delivery {
    Done,
    Retry(String),
    /// Postpone without spending a retry (e.g. `PipelineStatus::Deferred`).
    Defer(Duration),
    Dead(String),
}

/// A pack-owned outbox topic. The worker's core match stays; only topics it
/// does not know are looked up in `Hub::topics`.
#[async_trait]
pub trait OutboxHandler: Send + Sync {
    async fn deliver(&self, hub: &Hub, row: &OutboxRow) -> Delivery;
}

pub async fn enqueue(tx: &mut sqlx::PgConnection, actor: &Actor, topic: &str, idempotency_key: &str, payload: Value) -> DResult<Uuid> {
    let id: Uuid = sqlx::query_scalar(
        "insert into outbox (id, topic, idempotency_key, payload, correlation_id) values ($1, $2, $3, $4, $5)
         on conflict (idempotency_key) do update set idempotency_key = excluded.idempotency_key
         returning id",
    )
    .bind(Uuid::new_v4())
    .bind(topic)
    .bind(idempotency_key)
    .bind(payload)
    .bind(&actor.correlation_id)
    .fetch_one(tx)
    .await?;
    Ok(id)
}

#[derive(Debug, Clone)]
pub struct OutboxRow {
    pub id: Uuid,
    pub topic: String,
    pub idempotency_key: String,
    pub payload: Value,
    pub attempts: i32,
    pub correlation_id: Option<String>,
    pub lease_token: Uuid,
}

/// Claim one due row. The single autocommitted statement releases the row
/// lock before the caller does admission checks or delivers the command.
pub async fn claim_due(db: &sqlx::PgPool) -> DResult<Option<OutboxRow>> {
    let lease_token = Uuid::new_v4();
    let row: Option<(Uuid, String, String, Value, i32, Option<String>)> = sqlx::query_as(
        "with due as (
             select id from outbox where state = 'pending' and next_attempt_at <= now()
               and (leased_until is null or leased_until <= now())
             order by next_attempt_at, id limit 1 for update skip locked
         )
         update outbox o set lease_token = $1, leased_until = now() + interval '5 minutes'
         from due where o.id = due.id
         returning o.id, o.topic, o.idempotency_key, o.payload, o.attempts, o.correlation_id",
    )
    .bind(lease_token)
    .fetch_optional(db)
    .await?;
    Ok(row.map(|(id, topic, idempotency_key, payload, attempts, correlation_id)| OutboxRow {
        id,
        topic,
        idempotency_key,
        payload,
        attempts,
        correlation_id,
        lease_token,
    }))
}

/// Lock the live claim while changing the state that authorizes a remote write.
pub async fn lock_claim(tx: &mut sqlx::PgConnection, row: &OutboxRow) -> DResult<bool> {
    Ok(sqlx::query_scalar::<_, Uuid>(
        "select id from outbox where id = $1 and lease_token = $2 and leased_until > now() and state = 'pending' for update",
    )
    .bind(row.id)
    .bind(row.lease_token)
    .fetch_optional(tx)
    .await?
    .is_some())
}

pub async fn mark_delivered(tx: &mut sqlx::PgConnection, row: &OutboxRow) -> DResult<()> {
    sqlx::query(
        "update outbox set state = 'delivered', delivered_at = now(), attempts = attempts + 1, last_error = null,
            lease_token = null, leased_until = null where id = $1 and lease_token = $2 and state = 'pending'",
    )
    .bind(row.id)
    .bind(row.lease_token)
    .execute(tx)
    .await?;
    Ok(())
}

/// Back off exponentially (capped at 10 min). `None` means the claim was superseded.
pub async fn fail(tx: &mut sqlx::PgConnection, row: &OutboxRow, error: &str, permanent: bool) -> DResult<Option<bool>> {
    Ok(sqlx::query_scalar(
        "update outbox set attempts = attempts + 1, last_error = $2,
           state = case when $3 or attempts + 1 >= $4 then 'dead' else 'pending' end,
           next_attempt_at = now() + least(interval '10 minutes', interval '2 seconds' * power(2, attempts)),
           lease_token = null, leased_until = null
         where id = $1 and lease_token = $5 and state = 'pending' returning state = 'dead'",
    )
    .bind(row.id)
    .bind(error)
    .bind(permanent)
    .bind(MAX_ATTEMPTS)
    .bind(row.lease_token)
    .fetch_optional(tx)
    .await?)
}

/// Postpone without spending a retry. Return whether the reason changed.
pub async fn defer(tx: &mut sqlx::PgConnection, row: &OutboxRow, secs: i64, reason: &str) -> DResult<bool> {
    let changed = sqlx::query_scalar(
        "update outbox o set next_attempt_at = now() + make_interval(secs => $2), last_error = $3,
           lease_token = null, leased_until = null
         from (select last_error from outbox where id = $1) prev
         where o.id = $1 and o.lease_token = $4 and o.state = 'pending'
         returning prev.last_error is distinct from $3",
    )
    .bind(row.id)
    .bind(secs as f64)
    .bind(reason)
    .bind(row.lease_token)
    .fetch_optional(tx)
    .await?;
    Ok(changed.unwrap_or(false))
}
