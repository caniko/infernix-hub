use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use contracts::recovery::*;
use futures_util::{Stream, stream};
use sqlx::{PgConnection, PgPool, types::Json};
use uuid::Uuid;

use crate::{Actor, DResult, DomainError, Hub};

// A fleet is small. A single recovery writer orders cross-provider leases,
// reservation swaps and event cursors, including across multiple Hub processes.
// Acquire before reading recovery state; never call a provider under this lock.
pub(super) async fn lock(db: &mut PgConnection) -> DResult<DateTime<Utc>> {
    sqlx::query("select pg_advisory_xact_lock(hashtextextended('hub.provider_recovery',0))").execute(&mut *db).await?;
    Ok(sqlx::query_scalar("select clock_timestamp()").fetch_one(db).await?)
}

pub(super) enum Evidence {
    Inventory,
    Presence { quota: bool },
}

pub(super) async fn grant(db: &mut PgConnection, actor: &Actor, provider: &str, host: &str, user: &str, required: Evidence) -> DResult<()> {
    let grant: Option<(serde_json::Value, serde_json::Value, bool)> = sqlx::query_as(
        "select provider_ids, evidence_kinds, can_claim_operations from model_source_grants where principal_name = $1 and host = $2 and unix_user = $3 for share",
    )
    .bind(&actor.principal.name)
    .bind(host)
    .bind(user)
    .fetch_optional(db)
    .await?;
    let denied = || DomainError::Forbidden("workstation evidence not granted".into());
    let (providers, evidence, can_claim) = grant.ok_or_else(denied)?;
    let providers = super::super::parse_grant_list(&actor.principal.name, "provider_ids", providers)?;
    let evidence = super::super::parse_grant_list(&actor.principal.name, "evidence_kinds", evidence)?;
    let allows = |kind: &str| super::super::is_unrestricted_grant(&evidence) || evidence.iter().any(|k| k == kind);
    let policy = super::policy(provider)?;
    let authorized = match required {
        Evidence::Inventory => can_claim && allows("account_inventory"),
        Evidence::Presence { quota } => (allows("presence") || allows("account_presence")) && (!quota || allows("quota_windows")),
    };
    if !authorized || !(super::super::is_unrestricted_grant(&providers) || providers.iter().any(|id| id == policy.id || id == policy.cli)) {
        return Err(denied());
    }
    Ok(())
}

pub(super) async fn presence(db: &mut PgConnection, p: &Presence, id: Option<&str>) -> DResult<bool> {
    let samples = super::inventory::samples(&p.provider_id, p.observed_at, p.neon_quota)?;
    let reachable = p.reachable.unwrap_or(true) && p.agy_installed;
    let verified = (reachable && p.auth_state == AuthState::Authenticated && id.is_some()).then_some(p.observed_at);
    let result = sqlx::query(
        "insert into provider_workstation_presence as old (provider_id, host, unix_user, last_seen_at, reachable, keyring_state, auth_state,
             last_known_account, last_verified_at, quota, current_account)
         values ($1,$2,$3,$4,$5,$6,$7,$8,$9,case when $8::text is null or $10::jsonb = '{}' then '{}'::jsonb else jsonb_build_object($8,$10::jsonb) end,
                 case when $9::timestamptz is not null then $8 end)
         on conflict (provider_id,host,unix_user) do update set
             last_seen_at = excluded.last_seen_at, reachable = excluded.reachable, keyring_state = excluded.keyring_state,
             auth_state = excluded.auth_state, current_account = excluded.current_account,
             last_known_account = case when excluded.reachable then coalesce($8,old.last_known_account) else coalesce(old.last_known_account,$8) end,
             last_verified_at = case when excluded.reachable and $8 is not null and $8 is distinct from old.last_known_account then $9 else coalesce($9,old.last_verified_at) end,
             quota = case when excluded.quota = '{}' then old.quota
                       else jsonb_set(old.quota,array[$8],coalesce((
                         select jsonb_object_agg(k, case
                           when o.v is null then n.v
                           when n.v is null then o.v
                           when (n.v->>'at')::timestamptz >= (o.v->>'at')::timestamptz then n.v
                           else o.v end)
                         from jsonb_each(coalesce(old.quota -> $8,'{}'::jsonb)) as o(k,v)
                         full join jsonb_each($10::jsonb) as n(k,v) using (k)
                       ),'{}'::jsonb)) end
         where old.last_seen_at < excluded.last_seen_at",
    ).bind(&p.provider_id).bind(&p.host).bind(&p.unix_user).bind(p.observed_at).bind(reachable)
        .bind(p.keyring_state.as_str()).bind(p.auth_state.as_str()).bind(id).bind(verified)
        .bind(Json(samples)).execute(db).await?;
    Ok(result.rows_affected() == 1)
}

// Store measured windows without accepting an unapproved workstation binding.
pub(super) async fn receipt_quota(db: &mut PgConnection, t: &RecoveryTask, id: &str, now: DateTime<Utc>, quota: NeonQuota) -> DResult<()> {
    let samples = super::inventory::samples(&t.provider_id, now, Some(quota))?;
    if samples.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "update provider_workstation_presence set quota=jsonb_set(quota,array[$4],coalesce((
             select jsonb_object_agg(k, case
               when o.v is null then n.v
               when n.v is null then o.v
               when (n.v->>'at')::timestamptz >= (o.v->>'at')::timestamptz then n.v
               else o.v end)
             from jsonb_each(coalesce(quota -> $4::text,'{}'::jsonb)) as o(k,v)
             full join jsonb_each($5::jsonb) as n(k,v) using (k)
         ),'{}'::jsonb))
         where provider_id=$1 and host=$2 and unix_user=$3",
    )
    .bind(&t.provider_id)
    .bind(&t.host)
    .bind(&t.unix_user)
    .bind(id)
    .bind(Json(samples))
    .execute(db)
    .await?;
    Ok(())
}

pub(super) async fn restriction(db: &mut PgConnection, provider: &str, id: &str, actor: &str, suspended: bool) -> DResult<()> {
    sqlx::query("insert into provider_recovery_audit_events (provider_id,account_id,actor,event_type) values ($1,$2,$3,$4)")
        .bind(provider)
        .bind(id)
        .bind(actor)
        .bind(if suspended { "account_suspended" } else { "suspension_cleared" })
        .execute(db)
        .await?;
    Ok(())
}

pub(super) async fn tasks(db: &mut PgConnection) -> DResult<Vec<RecoveryTask>> {
    crate::decode(
        sqlx::query_scalar(
            "select to_jsonb(t) || jsonb_build_object('lease_expires_at', least(t.lease_expires_at, a.lease_expires_at))
             from provider_recovery_tasks t left join provider_recovery_attempts a on a.attempt_id=t.lease_id
             where t.closed_reason is null order by t.queued_at,t.id for update of t",
        )
        .fetch_all(db)
        .await?,
    )
}

pub(super) async fn event(db: &mut PgConnection, task: RecoveryTask, actor: &str, kind: &str) -> DResult<()> {
    let task = super::present(task);
    sqlx::query(
        "insert into provider_recovery_audit_events (provider_id,account_id,host,unix_user,actor,event_type,task_id,task)
                 values ($1,$2,$3,$4,$5,$6,$7,$8)",
    )
    .bind(&task.provider_id)
    .bind(&task.current_account_id)
    .bind(&task.host)
    .bind(&task.unix_user)
    .bind(actor)
    .bind(kind)
    .bind(task.id)
    .bind(Json(&task))
    .execute(db)
    .await?;
    Ok(())
}

pub(super) async fn save(db: &mut PgConnection, fleet: &super::Fleet, actor: &str, action: Option<(Uuid, &str)>) -> DResult<()> {
    let old: BTreeMap<_, _> = fleet.before.iter().map(|t| (t.id, t)).collect();
    let mut changed: Vec<_> = fleet.tasks.iter().filter(|t| old.get(&t.id).copied() != Some(*t)).collect();
    if changed.is_empty() {
        return Ok(());
    }
    // Free every losing claim first, so a newly promoted PC can reuse it in this transaction.
    let swaps: Vec<_> = changed
        .iter()
        .filter(|t| old.get(&t.id).is_some_and(|o| o.recommended_account_id != t.recommended_account_id || t.closed_reason.is_some()))
        .map(|t| t.id)
        .collect();
    if !swaps.is_empty() {
        sqlx::query("update provider_account_reservations set released_at=$2 where task_id = any($1) and released_at is null")
            .bind(&swaps)
            .bind(fleet.now)
            .execute(&mut *db)
            .await?;
    }
    for t in &changed {
        if let Some(prior) = old.get(&t.id)
            && let Some(attempt) = prior.lease_id.filter(|id| Some(*id) != t.lease_id)
        {
            let outcome = if prior.lease_expires_at.is_some_and(|at| at <= fleet.now) {
                "expired"
            } else {
                action.filter(|(id, _)| *id == t.id).map_or("invalidated", |(_, kind)| kind)
            };
            sqlx::query("update provider_recovery_attempts set finished_at=$2, outcome=$3 where attempt_id=$1 and finished_at is null")
                .bind(attempt)
                .bind(fleet.now)
                .bind(outcome)
                .execute(&mut *db)
                .await?;
        }
    }
    changed.sort_by_key(|t| (t.closed_reason.is_none(), t.lease_id.is_some()));
    for t in changed {
        sqlx::query(
            "insert into provider_recovery_tasks select * from jsonb_populate_record(null::provider_recovery_tasks, $1)
             on conflict (id) do update set current_account_id=excluded.current_account_id, trigger_kind=excluded.trigger_kind,
                 explicit_target=excluded.explicit_target, snooze_until=excluded.snooze_until, closed_at=excluded.closed_at,
                 verified_account=excluded.verified_account, verified_at=excluded.verified_at,
                 recommended_account_id=excluded.recommended_account_id, expected_account=excluded.expected_account,
                 actual_signed_in_account=excluded.actual_signed_in_account, auth_state=excluded.auth_state, quota_state=excluded.quota_state,
                 actual_quota_valid_until=excluded.actual_quota_valid_until, suspension_cleared_at=excluded.suspension_cleared_at,
                 recovery_state=excluded.recovery_state, wait_reason=excluded.wait_reason, resume_after=excluded.resume_after,
                 failure_code=excluded.failure_code, lease_id=excluded.lease_id, lease_expires_at=excluded.lease_expires_at,
                 queue_position=excluded.queue_position, queued_at=excluded.queued_at, acknowledged_at=excluded.acknowledged_at,
                 closed_reason=excluded.closed_reason, coverage_gaps=excluded.coverage_gaps",
        ).bind(Json(t)).execute(&mut *db).await?;
        let prior = old.get(&t.id);
        if let Some(attempt) = t.lease_id
            && prior.is_none_or(|o| o.lease_id != Some(attempt))
        {
            sqlx::query(
                "insert into provider_recovery_attempts(attempt_id, task_id, unix_user, expected_account, lease_expires_at)
                         values ($1,$2,$3,$4,$5)",
            )
            .bind(attempt)
            .bind(t.id)
            .bind(&t.unix_user)
            .bind(&t.expected_account)
            .bind(t.lease_expires_at)
            .execute(&mut *db)
            .await?;
        }
        if let Some(id) = &t.recommended_account_id
            && t.closed_reason.is_none()
            && prior.is_none_or(|o| o.recommended_account_id.as_ref() != Some(id))
        {
            sqlx::query("insert into provider_account_reservations(provider_id,account_id,task_id) values ($1,$2,$3)")
                .bind(&t.provider_id)
                .bind(id)
                .bind(t.id)
                .execute(&mut *db)
                .await?;
        }
        let kind = if t.recovery_state == RecoveryState::RecoveredAutomatically {
            t.recovery_state.as_str()
        } else if let Some((_, kind)) = action.filter(|(id, _)| *id == t.id) {
            kind
        } else if prior.is_some_and(|o| o.lease_id.is_some() && o.lease_expires_at.is_some_and(|at| at <= fleet.now)) {
            "approval_expired"
        } else {
            t.closed_reason.as_deref().unwrap_or_else(|| t.recovery_state.as_str())
        };
        event(db, fleet.project(t), actor, kind).await?;
    }
    Ok(())
}

// Use the (provider_id, account_id, event_id desc) index independently for
// each account so a busy workstation cannot crowd out quieter accounts.
pub(super) async fn recent_history<T: serde::de::DeserializeOwned>(db: &mut PgConnection, provider: &str) -> DResult<Vec<T>> {
    let rows = sqlx::query_scalar(
        "select to_jsonb(h) from model_accounts a cross join lateral (
            select * from provider_recovery_audit_events e where e.provider_id=a.provider_id and e.account_id=a.id order by event_id desc limit 20
         ) h where a.provider_id=$1 order by h.event_id desc",
    )
    .bind(provider)
    .fetch_all(db)
    .await?;
    crate::decode(rows)
}

pub(super) async fn history(db: &mut PgConnection, provider: &str) -> DResult<BTreeMap<String, Vec<RecoveryDomainEvent>>> {
    let mut history: BTreeMap<String, Vec<_>> = BTreeMap::new();
    for event in recent_history::<RecoveryDomainEvent>(db, provider).await? {
        history.entry(event.account_id.clone()).or_default().push(event);
    }
    Ok(history)
}

/// Durable fan-out for internal consumers. Each reader owns its cursor; slow
/// readers neither lose events nor occupy a database connection between reads.
pub fn subscribe(hub: &Hub, after: i64) -> impl Stream<Item = DResult<RecoveryDomainEvent>> + use<> {
    stream_events(hub.db.clone(), None, after, None)
}

pub(super) fn stream_events(
    db: PgPool,
    owner: Option<String>,
    after: i64,
    wake: Option<tokio::sync::watch::Receiver<()>>,
) -> impl Stream<Item = DResult<RecoveryDomainEvent>> {
    stream::try_unfold((db, owner, after, wake), |(db, owner, cursor, mut wake)| async move {
        loop {
            let row = sqlx::query_scalar("select to_jsonb(e) from provider_recovery_audit_events e where event_id > $1 and ($2::text is null or unix_user = $2) order by event_id limit 1")
                .bind(cursor).bind(&owner).fetch_optional(&db).await?;
            if let Some(value) = row {
                let mut event: RecoveryDomainEvent = crate::decode_one(value)?;
                if owner.is_some()
                    && let Some(task) = &mut event.task
                {
                    super::engine::scope_gaps(task);
                }
                let next = event.event_id;
                return Ok(Some((event, (db, owner, next, wake))));
            }
            if let Some(signal) = &mut wake {
                // Notifications are hints only. Always replay the scoped, durable log,
                // including when another process commits or a worker is unavailable.
                if matches!(tokio::time::timeout(Duration::from_secs(5), signal.changed()).await, Ok(Err(_))) {
                    wake = None;
                }
            } else {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    })
}
