//! Integration worker: delivers outbox commands, reconciles external state
//! through authoritative reads, and listens to ComfyUI progress. It never
//! decides workflow stages on its own; every state change goes through
//! `hub-domain`.

use std::time::{Duration, Instant};

use domain::outbox::Delivery;
use domain::ports::{ApprovalRequest, GenerationJob, IssueCommentRequest, IssueRequest, IssueUpdateRequest, PortError, PublicationTimer};
use domain::{DResult, Hub, engagement, notifications, outbox, production, release};
use serde_json::Value;
use uuid::Uuid;

fn classify(e: PortError, ambiguous_retry_safe: bool) -> Delivery {
    match e {
        PortError::Unreachable(m) => Delivery::Retry(m),
        PortError::Ambiguous(m) if ambiguous_retry_safe => Delivery::Retry(format!("ambiguous: {m}")),
        PortError::Ambiguous(m) => Delivery::Dead(format!("outcome unknown, reconcile before retrying: {m}")),
        PortError::Rejected { status, message } if status >= 500 || status == 429 => Delivery::Retry(format!("{status}: {message}")),
        other => Delivery::Dead(other.to_string()),
    }
}

fn uuid_field(payload: &Value, field: &str) -> Option<Uuid> {
    payload[field].as_str().and_then(|s| Uuid::parse_str(s).ok())
}

fn permanent_issue_error(error: &PortError) -> Option<String> {
    match error {
        PortError::Rejected { status, message } if (400..500).contains(status) && *status != 429 => {
            Some(format!("{}{status}: {message}", outbox::PERMANENT_4XX_PREFIX))
        }
        _ => None,
    }
}

async fn issue_error(hub: &Hub, error: PortError) -> Delivery {
    if let Some(detail) = permanent_issue_error(&error) {
        if let Err(err) = notifications::report_paperclip_delivery_error(hub, &detail).await {
            tracing::error!(error = %err, "could not record Paperclip delivery error");
        }
        Delivery::Dead(detail)
    } else {
        classify(error, true)
    }
}

async fn issue_delivered(hub: &Hub) -> Delivery {
    if let Err(error) = notifications::clear_paperclip_delivery_error(hub).await {
        tracing::error!(%error, "could not clear Paperclip delivery error");
    }
    Delivery::Done
}

/// A pipeline submission row the outbox dead-letters can never be delivered
/// again. End its attempt in the same transaction that dead-letters the row, or
/// the generation waits forever for a run nothing will follow. The submission
/// claim stays on the attempt, so a run this row may already have started is
/// never submitted a second time.
async fn dead_letter_pipeline(tx: &mut domain::sqlx::PgConnection, row: &outbox::OutboxRow, error: &str) -> DResult<()> {
    if row.topic != production::PIPELINE_RUN {
        return Ok(());
    }
    let Some(attempt_id) = uuid_field(&row.payload, "attempt_id") else { return Ok(()) };
    production::fail_dead_pipeline_submission(tx, attempt_id, error).await
}

async fn deliver(hub: &Hub, row: &outbox::OutboxRow) -> Delivery {
    let p = &row.payload;
    match row.topic.as_str() {
        outbox::PAPERCLIP_CREATE_ISSUE => {
            let notification_id = uuid_field(p, "notification_id");
            let episode_id = uuid_field(p, "episode_id");
            if !p["episode_id"].is_null() && (episode_id.is_none() || notification_id.is_none()) {
                return Delivery::Dead("bad payload".into());
            }
            let link = match (uuid_field(p, "content_item_id"), uuid_field(p, "canon_revision_id"), notification_id) {
                (Some(id), None, None) => {
                    Some((id, "update content_items set paperclip_issue_id = $2, paperclip_issue_url = $3 where id = $1"))
                }
                (None, Some(id), None) => {
                    Some((id, "update canon_revisions set review_issue_id = $2, review_issue_url = $3 where id = $1"))
                }
                (None, None, Some(_)) => None,
                _ => return Delivery::Dead("bad payload".into()),
            };
            let req = IssueRequest {
                company_id: p["company_id"].as_str().unwrap_or_default().into(),
                title: p["title"].as_str().unwrap_or_default().into(),
                description: p["description"].as_str().unwrap_or_default().into(),
                origin_key: p["origin_key"].as_str().unwrap_or_default().into(),
                // Frozen when the brief was created (delegated producer only).
                project_id: p["project_id"].as_str().map(String::from),
                assignee_agent_id: p["assignee_agent_id"].as_str().map(String::from),
                priority: p["priority"].as_str().map(String::from),
            };
            if let Some(id) = episode_id {
                match domain::sqlx::query_scalar::<_, bool>("select state = 'resolved' from fleet_issue_episodes where id = $1")
                    .bind(id)
                    .fetch_optional(&hub.db)
                    .await
                {
                    Ok(Some(true)) => return Delivery::Done,
                    Ok(_) => {}
                    Err(e) => return Delivery::Retry(e.to_string()),
                }
            }
            // Retrying is safe: adapters dedupe on origin_key.
            let issue = match hub.paperclip.create_issue(&req).await {
                Ok(issue) => issue,
                Err(e) => return issue_error(hub, e).await,
            };
            issue_delivered(hub).await;
            match (link, episode_id.zip(notification_id)) {
                (None, Some((episode_id, notification_id))) => {
                    match notifications::record_fleet_episode_issue(&hub.db, episode_id, notification_id, &issue.id, issue.url.as_deref())
                        .await
                    {
                        Ok(()) => {
                            hub.notified.notify_waiters();
                            Delivery::Done
                        }
                        Err(e) => Delivery::Retry(e.to_string()),
                    }
                }
                (None, None) => Delivery::Done,
                (Some((id, query)), _) => {
                    match domain::sqlx::query(query).bind(id).bind(&issue.id).bind(&issue.url).execute(&hub.db).await {
                        Ok(_) => Delivery::Done,
                        Err(e) => Delivery::Retry(e.to_string()),
                    }
                }
            }
        }
        outbox::PAPERCLIP_COMMENT_ISSUE => {
            let mut req: IssueCommentRequest = match serde_json::from_value(p.clone()) {
                Ok(req) => req,
                Err(e) => return Delivery::Dead(format!("bad payload: {e}")),
            };
            req.client_request_id = Some(row.id.to_string());
            match hub.paperclip.comment_issue(&req).await {
                Ok(_) => issue_delivered(hub).await,
                Err(e) => issue_error(hub, e).await,
            }
        }
        outbox::PAPERCLIP_UPDATE_ISSUE => {
            let mut req: IssueUpdateRequest = match serde_json::from_value(p.clone()) {
                Ok(req) => req,
                Err(e) => return Delivery::Dead(format!("bad payload: {e}")),
            };
            req.comment_client_request_id = req.comment.as_ref().map(|_| row.id.to_string());
            match hub.paperclip.update_issue(&req).await {
                Ok(_) => issue_delivered(hub).await,
                Err(e) => issue_error(hub, e).await,
            }
        }
        outbox::PAPERCLIP_CREATE_APPROVAL => {
            let Some(release_id) = uuid_field(p, "release_revision_id") else { return Delivery::Dead("bad payload".into()) };
            // Replay after a crash that lost only the outbox commit: the
            // approval was created and recorded; do not create a second one.
            match domain::sqlx::query_scalar::<_, bool>("select paperclip_approval_id is not null from release_revisions where id = $1")
                .bind(release_id)
                .fetch_optional(&hub.db)
                .await
            {
                Ok(Some(true)) => return Delivery::Done,
                Ok(_) => {}
                Err(e) => return Delivery::Retry(e.to_string()),
            }
            let req = ApprovalRequest {
                company_id: p["company_id"].as_str().unwrap_or_default().into(),
                title: p["title"].as_str().unwrap_or_default().into(),
                summary: p["summary"].as_str().unwrap_or_default().into(),
                issue_id: p["issue_id"].as_str().map(String::from),
                release_revision_id: release_id.to_string(),
                payload_hash: p["payload_hash"].as_str().unwrap_or_default().into(),
                actions: p["actions"].clone(),
            };
            match hub.paperclip.create_approval(&req).await {
                Ok(a) => match release::record_approval_created(hub, release_id, &a.id).await {
                    Ok(()) => Delivery::Done,
                    Err(e) => Delivery::Retry(e.to_string()),
                },
                // Paperclip 0.3.1 approvals have no idempotency key: an
                // ambiguous create is dead-lettered and the operator links the
                // approval that exists (`link-approval` verifies its hash).
                Err(e) => classify(e, false),
            }
        }
        outbox::WINDMILL_RUN_GENERATION => {
            let job: GenerationJob = match serde_json::from_value(p.clone()) {
                Ok(j) => j,
                Err(e) => return Delivery::Dead(format!("bad payload: {e}")),
            };
            let Ok(gen_id) = Uuid::parse_str(&job.generation_request_id) else { return Delivery::Dead("bad payload".into()) };
            if let Err(e) = production::push_source_image(hub, gen_id).await {
                return classify(e, true);
            }
            // A second procedure run could resubmit prompts; on an ambiguous
            // start we stop and let prompt reconciliation find the work.
            match hub.windmill.run_generation(&job).await {
                Ok(job_id) => match production::record_dispatched(hub, gen_id, &job_id).await {
                    Ok(()) => Delivery::Done,
                    Err(e) => Delivery::Dead(format!("procedure {job_id} started but not recorded: {e}")),
                },
                Err(e) => classify(e, false),
            }
        }
        production::PIPELINE_RUN => {
            let job: production::PipelineJob = match serde_json::from_value(p.clone()) {
                Ok(j) => j,
                Err(e) => return Delivery::Dead(format!("bad payload: {e}")),
            };
            match production::deliver_pipeline(hub, &job).await {
                Ok(production::PipelineDelivery::Done) => Delivery::Done,
                Ok(production::PipelineDelivery::Retry(e)) => Delivery::Retry(e),
                Ok(production::PipelineDelivery::Defer(wait)) => Delivery::Defer(wait),
                Ok(production::PipelineDelivery::Dead(e)) => Delivery::Dead(e),
                Err(e) => Delivery::Dead(e.to_string()),
            }
        }
        outbox::WINDMILL_SCHEDULE_PUBLICATION => {
            let timer: PublicationTimer = match serde_json::from_value(p.clone()) {
                Ok(t) => t,
                Err(e) => return Delivery::Dead(format!("bad payload: {e}")),
            };
            // Duplicate timers converge on the same intent, so retrying is safe.
            match hub.windmill.schedule_publication(&timer).await {
                Ok(job_id) => {
                    tracing::info!(intent = %timer.intent_id, rev = timer.schedule_revision, %job_id, "publication timer armed");
                    Delivery::Done
                }
                Err(e) => classify(e, true),
            }
        }
        outbox::PUBLISHER_SEND_REPLY => {
            let Some(draft) = uuid_field(p, "draft_id") else { return Delivery::Dead("bad payload".into()) };
            match engagement::deliver_reply(hub, draft).await {
                Ok(engagement::ReplyDelivery::Retry(e)) => Delivery::Retry(e),
                Ok(other) => {
                    tracing::info!(%draft, result = ?other, "reply delivery");
                    Delivery::Done
                }
                Err(e) => Delivery::Retry(e.to_string()),
            }
        }
        other => match hub.topics.get(other) {
            Some(handler) => handler.deliver(hub, row).await,
            None => Delivery::Dead(format!("unknown topic {other}")),
        },
    }
}

async fn record_failure(tx: &mut domain::sqlx::PgConnection, row: &outbox::OutboxRow, error: &str, permanent: bool) -> DResult<bool> {
    let dead = outbox::fail(tx, row.id, error, permanent).await?;
    if dead {
        dead_letter_pipeline(tx, row, error).await?;
    }
    Ok(dead)
}

fn log_failure(error: &str, attempts: i32, dead: bool) {
    if dead {
        tracing::error!(%error, attempts, "outbox item dead-lettered");
    } else {
        tracing::warn!(%error, attempts, "outbox delivery will retry");
    }
}

/// Deliver due outbox rows, one row per transaction.
// ponytail: the row lock is held across the remote call; fine for one worker
// and small batches, switch to a lease column if delivery gets slow. A crash
// between a non-idempotent call and its record still replays it; approvals and
// generations check their recorded effect first, which closes the common case.
pub async fn drain_outbox(hub: &Hub) -> DResult<usize> {
    let mut n = 0;
    loop {
        let mut tx = hub.db.begin().await?;
        let rows = outbox::claim_due(&mut tx, 1).await?;
        let Some(row) = rows.into_iter().next() else { return Ok(n) };
        let span = tracing::info_span!("outbox", topic = %row.topic, correlation_id = row.correlation_id.as_deref().unwrap_or(""));
        let _g = span.enter();
        let gen_id = match row.topic.as_str() {
            outbox::WINDMILL_RUN_GENERATION => row.payload["generation_request_id"].as_str().and_then(|s| Uuid::parse_str(s).ok()),
            production::PIPELINE_RUN => row.payload["request"]["generation_request_id"].as_str().and_then(|s| Uuid::parse_str(s).ok()),
            _ => None,
        };
        // The ComfyUI procedure records its start; a pipeline submission
        // guards itself in `deliver_pipeline`.
        if row.topic == outbox::WINDMILL_RUN_GENERATION
            && let Some(gen_id) = gen_id
            && let Some((done, why)) = production::dispatch_blocker(hub, gen_id).await?
        {
            tracing::info!(%why, "generation command not sent");
            let dead = if done {
                outbox::mark_delivered(&mut tx, row.id).await?;
                None
            } else {
                Some(record_failure(&mut tx, &row, &why, true).await?)
            };
            tx.commit().await?;
            hub.record_worker_tick();
            if let Some(dead) = dead {
                log_failure(&why, row.attempts + 1, dead);
            }
            n += 1;
            continue;
        }
        if let Some(gen_id) = gen_id
            && let production::Admission::Defer(reason) = production::admission(hub, gen_id).await?
        {
            if outbox::defer(&mut tx, row.id, 5, &reason).await? {
                tracing::info!(%reason, "generation awaiting GPU admission");
                domain::sqlx::query(
                    "insert into audit_log (actor, action, subject_type, subject_id, detail) values ('system:worker', 'generation.awaiting_admission', 'generation', $1, $2)",
                )
                .bind(gen_id.to_string())
                .bind(serde_json::json!({ "reason": reason }))
                .execute(&mut *tx)
                .await?;
            }
            tx.commit().await?;
            hub.record_worker_tick();
            n += 1;
            continue;
        }
        let delivery = deliver(hub, &row).await;
        let failure = match &delivery {
            Delivery::Retry(e) | Delivery::Dead(e) => {
                Some((e, record_failure(&mut tx, &row, e, matches!(delivery, Delivery::Dead(_))).await?))
            }
            Delivery::Done => {
                outbox::mark_delivered(&mut tx, row.id).await?;
                None
            }
            Delivery::Defer(wait) => {
                tracing::info!(secs = wait.as_secs(), "outbox delivery deferred by its handler");
                outbox::defer(&mut tx, row.id, wait.as_secs() as i64, "deferred by topic handler").await?;
                None
            }
        };
        tx.commit().await?;
        hub.record_worker_tick();
        if let Some((error, dead)) = failure {
            log_failure(error, row.attempts + 1, dead);
        }
        n += 1;
    }
}

/// One reconciliation pass over every open external receipt.
pub async fn reconcile(hub: &Hub) -> DResult<()> {
    reconcile_inner(hub, None).await
}

async fn reconcile_inner(hub: &Hub, postiz_pacing: Option<(&mut Option<Instant>, Duration)>) -> DResult<()> {
    // Local repairs first: pipeline deadlines and stranded generations never
    // wait behind a remote read.
    production::reconcile_pipeline_deadlines(hub).await?;
    hub.record_worker_tick();
    for p in production::open_prompts(hub).await? {
        if let Err(e) = production::reconcile_prompt(hub, &p).await {
            tracing::warn!(prompt_id = %p.prompt_id, error = %e, "prompt reconcile failed");
        }
        hub.record_worker_tick();
    }
    hub.record_worker_tick();
    for (release_id, approval_id) in release::releases_in_review(hub).await? {
        match hub.paperclip.get_approval(&approval_id).await {
            Ok(view) => release::apply_approval(hub, release_id, &view).await?,
            Err(e) => tracing::warn!(%approval_id, error = %e, "approval read failed"),
        }
        hub.record_worker_tick();
    }
    hub.record_worker_tick();
    if let Some((last, interval)) = postiz_pacing {
        let include_postiz = last.is_none_or(|at| at.elapsed() >= interval);
        if include_postiz {
            *last = Some(Instant::now());
        }
        release::reconcile_intents_filtered(hub, include_postiz).await?;
    } else {
        release::reconcile_intents(hub).await?;
    }
    hub.record_worker_tick();
    engagement::reconcile_replies(hub).await?;
    hub.record_worker_tick();
    // Each bounded poll batch (20 at up to 5 s per read) gets its own heartbeat.
    production::reconcile_procedures(hub).await?;
    hub.record_worker_tick();
    production::reconcile_pipeline_runs(hub).await?;
    hub.record_worker_tick();
    Ok(())
}

/// Outbox + reconcile, for tests and the `dev` loop.
pub async fn tick(hub: &Hub) -> DResult<()> {
    tick_inner(hub, None).await
}

async fn tick_inner(hub: &Hub, postiz_pacing: Option<(&mut Option<Instant>, Duration)>) -> DResult<()> {
    hub.record_worker_tick();
    drain_outbox(hub).await?;
    reconcile_inner(hub, postiz_pacing).await
}

/// Long-running worker: periodic ticks plus `/ws` progress listeners
/// (reconnecting; history reconciliation stays authoritative). An engine with
/// `capabilities.on_demand` (socket-activated, idle-exits) only gets a
/// job-scoped subscription while one of its prompts is open.
pub async fn run(hub: Hub, every: Duration) {
    hub.mark_worker_started();
    let _postiz_sync = (hub.config.postiz_periodic_sync && hub.postiz_data.is_some()).then(|| {
        let hub = hub.clone();
        AbortOnDrop(tokio::spawn(async move {
            let secs = std::env::var("HUB_POSTIZ_SYNC_INTERVAL_SECS").ok().and_then(|value| value.parse().ok()).unwrap_or(300u64);
            let mut interval = tokio::time::interval(Duration::from_secs(secs.clamp(30, u64::from(u32::MAX))));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                match domain::postiz::sync_if_configured(&hub).await {
                    Ok(Some(_)) => hub.record_sync_ok("postiz"),
                    Ok(None) => {}
                    Err(e) => {
                        hub.record_sync_error("postiz", &e);
                        tracing::warn!(error = %e, "Postiz sync failed");
                    }
                }
                hub.record_worker_tick();
            }
        }))
    });
    let engines: Vec<(String, String, bool)> =
        domain::sqlx::query_as("select id, base_url, coalesce(capabilities ->> 'on_demand', 'false') = 'true' from engine_instances")
            .fetch_all(&hub.db)
            .await
            .unwrap_or_default();
    for (id, url, on_demand) in engines {
        let hub = hub.clone();
        if on_demand {
            tokio::spawn(async move { listen_on_demand(hub, id, url, every).await });
            continue;
        }
        tokio::spawn(async move {
            let mut backoff = Duration::from_secs(1);
            loop {
                let (tx, mut rx) = tokio::sync::mpsc::channel(256);
                let comfy = hub.comfy.clone();
                let url2 = url.clone();
                let sub = tokio::spawn(async move { comfy.subscribe(&url2, &production::comfy_client_id(), tx).await });
                while let Some(ev) = rx.recv().await {
                    backoff = Duration::from_secs(1);
                    if let Err(e) = apply_progress(&hub, &ev).await {
                        tracing::warn!(error = %e, "progress update failed");
                    }
                }
                let result = sub.await;
                tracing::info!(engine = %id, ?result, "progress socket closed; reconnecting");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        });
    }
    let secs = std::env::var("HUB_POSTIZ_RECONCILE_INTERVAL_SECS").ok().and_then(|value| value.parse::<u64>().ok()).unwrap_or(30);
    let postiz_interval = Duration::from_secs(secs.max(5));
    let mut last_postiz_reconcile = None;
    loop {
        if let Err(e) = tick_inner(&hub, Some((&mut last_postiz_reconcile, postiz_interval))).await {
            tracing::error!(error = %e, "worker tick failed");
        }
        if let Err(e) = domain::look::notify_finished(&hub).await {
            tracing::warn!(error = %e, "look notification failed");
        }
        tokio::time::sleep(every).await;
    }
}

/// Record one progress event and reconcile on a terminal hint.
async fn apply_progress(hub: &Hub, ev: &domain::ports::ProgressEvent) -> DResult<()> {
    let Some(prompt_id) = production::record_progress(hub, ev).await? else { return Ok(()) };
    if let Some(p) = production::open_prompts(hub).await?.into_iter().find(|p| p.prompt_id == prompt_id) {
        production::reconcile_prompt(hub, &p).await?;
    }
    Ok(())
}

/// A spawned subscription that is aborted when its owner goes away, including
/// when the owner itself is aborted. A bare `JoinHandle` would leave the socket
/// blocked and the engine unable to idle-exit.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Subscribe per open prompt, never for the process lifetime: the socket closes
/// as soon as its prompt reaches a terminal state, so the engine may idle-exit.
async fn listen_on_demand(hub: Hub, engine_id: String, url: String, every: Duration) {
    let mut subscribed: std::collections::BTreeMap<String, AbortOnDrop<()>> = std::collections::BTreeMap::new();
    loop {
        let open: Vec<String> = production::open_prompts(&hub)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|p| p.engine_id == engine_id)
            .map(|p| p.prompt_id)
            .collect();
        // Dropping a guard aborts its socket: that is what lets the engine idle.
        subscribed.retain(|prompt_id, _| open.contains(prompt_id));
        for prompt_id in open {
            if subscribed.contains_key(&prompt_id) {
                continue;
            }
            let hub = hub.clone();
            let url = url.clone();
            let task = tokio::spawn(async move {
                let (tx, mut rx) = tokio::sync::mpsc::channel(64);
                let comfy = hub.comfy.clone();
                // Owning the spawned socket keeps it abortable: dropping this
                // guard (including by aborting the task) closes the connection.
                let _sub = AbortOnDrop(tokio::spawn(async move { comfy.subscribe(&url, &production::comfy_client_id(), tx).await }));
                while let Some(ev) = rx.recv().await {
                    if let Err(e) = apply_progress(&hub, &ev).await {
                        tracing::warn!(error = %e, "progress update failed");
                    }
                }
            });
            subscribed.insert(prompt_id, AbortOnDrop(task));
        }
        tokio::time::sleep(every).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn distinguishes_permanent_issue_errors_from_retryable_and_ambiguous_writes() {
        for status in [400, 401, 403, 404, 422, 499] {
            let error = PortError::Rejected { status, message: "routing".into() };
            assert_eq!(permanent_issue_error(&error), Some(format!("permanent 4xx: {status}: routing")));
        }
        for status in [429, 500, 503] {
            let error = PortError::Rejected { status, message: "wait".into() };
            assert!(permanent_issue_error(&error).is_none());
            assert!(matches!(classify(error, false), Delivery::Retry(_)));
        }
        let ambiguous = PortError::Ambiguous("timeout".into());
        assert!(matches!(classify(ambiguous.clone(), false), Delivery::Dead(_)));
        assert!(matches!(classify(ambiguous, true), Delivery::Retry(_)));
    }

    /// The bug this guards: aborting the listener left its separately spawned
    /// subscription blocked on the socket forever.
    #[tokio::test]
    async fn aborting_a_listener_aborts_its_subscription() {
        struct Flag(Arc<AtomicBool>);
        impl Drop for Flag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = Flag(dropped.clone());
        let sub = tokio::spawn(async move {
            let _flag = flag;
            std::future::pending::<()>().await;
        });
        // Drop the owner the way `subscribed.retain` does when a prompt ends.
        let owner = AbortOnDrop(sub);
        drop(owner);
        for _ in 0..200 {
            if dropped.load(Ordering::SeqCst) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the subscription outlived its listener");
    }
}
