//! Provider recovery is a local decision, never an OAuth transport. All writers
//! revalidate under the same transaction lock before taking or releasing claims.
mod engine;
mod events;
mod inventory;
mod store;
mod views;

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use contracts::{Role, recovery::*};
use futures_util::Stream;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::{Actor, DResult, DomainError, Hub, OPERATOR, conflict, invalid};
pub use contracts::recovery::RecoveryDomainEvent;
use engine::{close, fail, personal, present};
pub use events::{NoopRecoveryEventSink, RecoveryEvent, RecoveryEventSink, dispatch};
use inventory::{POLICIES, Pool, validate_quota};
pub use store::subscribe;
pub use views::{account_history, inspect};

fn owner(hub: &Hub, actor: &Actor) -> DResult<String> {
    actor.require(&[Role::Member, Role::RecoveryTray])?;
    hub.resolve_owner(actor)
}

fn policy(id: &str) -> DResult<&'static inventory::Policy> {
    POLICIES.iter().find(|p| p.id == id || p.cli == id).ok_or(DomainError::NotFound("recovery provider"))
}

struct Fleet {
    now: DateTime<Utc>,
    pools: BTreeMap<&'static str, Pool>,
    before: Vec<RecoveryTask>,
    tasks: Vec<RecoveryTask>,
}

impl Fleet {
    async fn load_raw(db: &mut PgConnection, now: DateTime<Utc>) -> DResult<Self> {
        let mut pools = BTreeMap::new();
        for p in POLICIES {
            let mut pool = Pool::load(db, p).await?;
            for a in pool.accounts.values_mut().filter(|a| a.newly_suspended && !a.suspended) {
                store::restriction(db, p.id, &a.id, "provider", true).await?;
                a.suspended = true;
            }
            pools.insert(p.id, pool);
        }
        let before = store::tasks(db).await?;
        Ok(Self { now, pools, tasks: before.clone(), before })
    }

    async fn load(db: &mut PgConnection, now: DateTime<Utc>) -> DResult<Self> {
        let mut fleet = Self::load_raw(db, now).await?;
        fleet.reconcile();
        Ok(fleet)
    }

    fn reconcile(&mut self) {
        for (provider, pool) in &self.pools {
            engine::reconcile(&mut self.tasks, provider, pool, self.now);
        }
        engine::positions(&mut self.tasks);
    }

    async fn save(&self, db: &mut PgConnection, actor: &str, action: Option<(Uuid, &str)>) -> DResult<()> {
        store::save(db, self, actor, action).await
    }

    fn next(&self, user: &str) -> Option<RecoveryTask> {
        self.tasks.iter().find(|t| t.unix_user == user && t.recovery_state == RecoveryState::ActionRequired).map(|t| self.personal_view(t))
    }

    fn personal_view(&self, task: &RecoveryTask) -> RecoveryTask {
        let mut view = personal(self.project(task));
        if view.recommended_account_id.as_deref().is_some_and(|acc| self.reserved(task, acc)) {
            view.actions.retain(|a| a != "start");
            if view.guidance.is_none() {
                view.guidance = Some(
                    "Reserved account is currently signed in on another workstation. Resolve that mismatch or choose another account."
                        .into(),
                );
            }
        }
        view
    }
}

// Account IDs can be reused after a proxy inventory replacement. Invalidate
// the old native measurements and consent in the same writer transaction.
pub(super) async fn forget_source(db: &mut PgConnection, provider: &str, id: &str) -> DResult<()> {
    if !POLICIES.iter().any(|p| p.id == provider) {
        return Ok(());
    }
    store::lock(db).await?;
    sqlx::query("update provider_workstation_presence set quota=quota - $2::text where provider_id=$1 and quota ? $2")
        .bind(provider)
        .bind(id)
        .execute(&mut *db)
        .await?;
    sqlx::query("delete from provider_recovery_identities where provider_id=$1 and account_id=$2")
        .bind(provider)
        .bind(id)
        .execute(&mut *db)
        .await?;
    sqlx::query("update provider_recovery_tasks set actual_quota_valid_until=null where provider_id=$1 and closed_reason is null and actual_signed_in_account=$2")
        .bind(provider)
        .bind(id)
        .execute(db)
        .await?;
    Ok(())
}

pub(super) async fn on_quota_ingest(db: &mut PgConnection, provider: &str) -> DResult<()> {
    if POLICIES.iter().any(|p| p.id == provider) {
        reconcile_db(db).await?;
    }
    Ok(())
}

async fn reconcile_db(db: &mut PgConnection) -> DResult<()> {
    let now = store::lock(db).await?;
    Fleet::load(db, now).await?.save(db, "revalidation", None).await
}

pub async fn revalidate(hub: &Hub) -> DResult<()> {
    let mut tx = hub.db.begin().await?;
    reconcile_db(&mut tx).await?;
    tx.commit().await?;
    Ok(())
}

/// Only the owning quota collector can bind proxy inventory to native logins.
/// A presence reporter must not be able to redirect a user's next approval.
pub async fn identities(hub: &Hub, actor: &Actor, provider: &str, input: IdentityInventory) -> DResult<usize> {
    actor.require(&[Role::Collector])?;
    policy(provider)?;
    let mut ids = std::collections::BTreeSet::new();
    for row in &input.accounts {
        if !valid_email(&row.email)
            || row.id.is_empty()
            || row.id.len() > 512
            || !row.id.bytes().all(|c| c.is_ascii_alphanumeric() || b"._+-:@".contains(&c))
            || !ids.insert(&row.id)
        {
            return Err(invalid("invalid_identity", "invalid native identity inventory"));
        }
    }
    let mut tx = hub.db.begin().await?;
    store::grant(&mut tx, actor, provider, &input.host, &input.unix_user, store::Evidence::Inventory).await?;
    let now = store::lock(&mut tx).await?;
    let before: BTreeMap<String, String> =
        sqlx::query_as("select account_id, email from provider_recovery_identities where provider_id=$1 and host=$2 and unix_user=$3")
            .bind(provider)
            .bind(&input.host)
            .bind(&input.unix_user)
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .collect();
    sqlx::query("delete from provider_recovery_identities where provider_id=$1 and host=$2 and unix_user=$3")
        .bind(provider)
        .bind(&input.host)
        .bind(&input.unix_user)
        .execute(&mut *tx)
        .await?;
    let after: Vec<(String, String)> = sqlx::query_as(
        "insert into provider_recovery_identities(provider_id,account_id,host,unix_user,credential_fingerprint,email)
         select a.provider_id,a.id,a.host,a.unix_user,a.credential_fingerprint,i.email from model_accounts a
         join jsonb_to_recordset($4::jsonb) i(id text,email text) on i.id=a.id
         where a.provider_id=$1 and a.host=$2 and a.unix_user=$3
         returning account_id, email",
    )
    .bind(provider)
    .bind(&input.host)
    .bind(&input.unix_user)
    .bind(sqlx::types::Json(&input.accounts))
    .fetch_all(&mut *tx)
    .await?;
    let count = after.len();
    let after: BTreeMap<String, String> = after.into_iter().collect();
    let changed: std::collections::BTreeSet<&str> =
        before.keys().chain(after.keys()).filter(|id| before.get(*id) != after.get(*id)).map(String::as_str).collect();
    let mut fleet = Fleet::load_raw(&mut tx, now).await?;
    if !changed.is_empty() {
        for t in fleet.tasks.iter_mut().filter(|t| t.provider_id == provider && t.unix_user == input.unix_user && t.closed_reason.is_none())
        {
            if t.actual_signed_in_account.as_deref().is_some_and(|id| changed.contains(id)) {
                t.actual_signed_in_account = None;
                t.actual_quota_valid_until = None;
                t.verified_account = None;
                t.verified_at = None;
                if t.failure_code == Some(FailureCode::AccountMismatch) {
                    t.failure_code = Some(FailureCode::VerificationFailed);
                }
            }
            if t.recovery_state == RecoveryState::AwaitingApproval {
                let target = t.recommended_account_id.as_deref().unwrap_or(&t.current_account_id);
                if changed.contains(target) {
                    engine::cancel(t);
                }
            }
        }
    }
    fleet.reconcile();
    fleet.save(&mut tx, &actor.name(), None).await?;
    tx.commit().await?;
    Ok(count)
}

pub async fn ingest_presence(hub: &Hub, actor: &Actor, provider: &str, mut p: Presence) -> DResult<()> {
    actor.require(&[Role::Collector])?;
    let config = policy(provider)?;
    if policy(&p.provider_id)?.id != config.id || (p.account_mapping == AccountMapping::Matched) != p.signed_in_account.is_some() {
        return Err(invalid("invalid_presence", "wrong provider or inconsistent account mapping"));
    }
    let provider = config.id;
    p.provider_id = provider.into();
    validate_quota(p.neon_quota)?;
    let mut tx = hub.db.begin().await?;
    store::grant(&mut tx, actor, provider, &p.host, &p.unix_user, store::Evidence::Presence { quota: p.neon_quota.is_some() }).await?;
    let now = store::lock(&mut tx).await?;
    if p.observed_at > now + Duration::minutes(1) {
        return Err(invalid("invalid_presence", "future observation"));
    }
    // A tolerated fast workstation clock must not fence a later leased
    // receipt, which uses the Hub clock under this same writer lock.
    p.observed_at = p.observed_at.min(now);
    let pool = Pool::load(&mut tx, config).await?;
    let account = match p.account_mapping {
        AccountMapping::Ambiguous | AccountMapping::Unmapped => {
            p.auth_state = AuthState::Ambiguous;
            p.neon_quota = None;
            None
        }
        AccountMapping::Matched => pool.resolve(&p.unix_user, p.signed_in_account.as_deref(), p.signed_in_display.as_deref())?,
        AccountMapping::None if matches!(p.auth_state, AuthState::Suspended | AuthState::Expired | AuthState::Unauthenticated) => pool
            .stations
            .iter()
            .find(|s| s.host == p.host && s.unix_user == p.unix_user)
            .and_then(|s| s.last_known_account.as_ref())
            .and_then(|id| pool.accounts.get(id))
            .filter(|a| a.assigned_to(&p.unix_user)),
        AccountMapping::None => None,
    };
    if account.is_none()
        && (p.signed_in_account.is_some()
            || p.auth_state == AuthState::Suspended
            || (p.auth_state == AuthState::Authenticated && p.reachable.unwrap_or(true) && p.agy_installed))
    {
        return Err(invalid("missing_account", "identity required for observed authentication state"));
    }
    if store::presence(&mut tx, &p, account.map(|a| a.id.as_str())).await? {
        if p.auth_state == AuthState::Suspended
            && let Some(a) = account
            && !a.suspended
        {
            store::restriction(&mut tx, provider, &a.id, &actor.name(), true).await?;
        }
        let mut fleet = Fleet::load(&mut tx, now).await?;
        // A later probe can invalidate a mismatch receipt, never mint one.
        for task in &mut fleet.tasks {
            if task.provider_id == provider
                && task.host == p.host
                && task.unix_user == p.unix_user
                && (p.auth_state != AuthState::Authenticated
                    || p.keyring_state != Keyring::Unlocked
                    || !p.reachable.unwrap_or(true)
                    || !p.agy_installed
                    || task.actual_signed_in_account.as_ref() != account.map(|a| &a.id))
            {
                task.actual_quota_valid_until = None;
            }
        }
        fleet.save(&mut tx, &actor.name(), None).await?;
    }
    tx.commit().await?;
    Ok(())
}

pub async fn queue(hub: &Hub, actor: &Actor) -> DResult<RecoveryQueue> {
    let user = owner(hub, actor)?;
    let mut tx = hub.db.begin().await?;
    let now = store::lock(&mut tx).await?;
    let fleet = Fleet::load(&mut tx, now).await?;
    fleet.save(&mut tx, "revalidation", None).await?;
    tx.commit().await?;
    let mut tasks: Vec<_> =
        fleet.tasks.iter().filter(|t| t.unix_user == user && t.closed_reason.is_none()).map(|t| fleet.personal_view(t)).collect();
    let next_actionable_task = tasks.iter().find(|t| t.recovery_state == RecoveryState::ActionRequired).cloned();
    tasks.sort_by_key(|t| t.queue_position.unwrap_or(i32::MAX));
    Ok(RecoveryQueue { tasks, next_actionable_task_id: next_actionable_task.as_ref().map(|t| t.id), next_actionable_task })
}

pub async fn personal_events(
    hub: &Hub,
    actor: &Actor,
    after: Option<i64>,
    wake: Option<tokio::sync::watch::Receiver<()>>,
) -> DResult<impl Stream<Item = DResult<RecoveryDomainEvent>> + use<>> {
    let user = owner(hub, actor)?;
    let cursor = match after {
        Some(id) => id,
        None => {
            sqlx::query_scalar("select coalesce(max(event_id),0) from provider_recovery_audit_events where unix_user=$1")
                .bind(&user)
                .fetch_one(&hub.db)
                .await?
        }
    };
    Ok(store::stream_events(hub.db.clone(), Some(user), cursor, wake))
}

pub enum Command {
    Start,
    Complete(LoginVerificationReport),
    Action(Action),
}

pub async fn decide(hub: &Hub, actor: &Actor, id: Uuid, command: Command) -> DResult<Decision> {
    let user = owner(hub, actor)?;
    if actor.principal.role == Role::RecoveryTray && !matches!(command, Command::Action(Action::AckNotification {} | Action::Snooze { .. }))
    {
        return Err(DomainError::Forbidden("tray may only acknowledge or snooze".into()));
    }
    let mut tx = hub.db.begin().await?;
    let now = store::lock(&mut tx).await?;
    let mut fleet = Fleet::load(&mut tx, now).await?;
    let index = fleet
        .tasks
        .iter()
        .position(|t| t.id == id && t.unix_user == user && t.closed_reason.is_none())
        .ok_or(DomainError::NotFound("recovery task"))?;
    let task = &fleet.tasks[index];
    let config = policy(&task.provider_id)?;
    let pool = &fleet.pools[config.id];
    let event = match command {
        Command::Start => {
            if task.recommended_account_id.as_deref().is_some_and(|acc| fleet.reserved(task, acc)) {
                return Err(conflict("account_reserved", "target account is held by another workstation"));
            }
            engine::start(&mut fleet.tasks[index], now)?;
            "awaiting_approval"
        }
        Command::Complete(report) => {
            let kind = complete(&mut tx, pool, &mut fleet.tasks[index], report, now, &actor.name()).await?;
            fleet.pools.insert(config.id, Pool::load(&mut tx, config).await?);
            kind
        }
        Command::Action(Action::ClaimLogin { lease_id }) => {
            engine::check_lease(task, lease_id)?;
            if task.recommended_account_id.as_deref().is_some_and(|acc| fleet.reserved(task, acc)) {
                return Err(conflict("account_reserved", "target account is held by another workstation"));
            }
            let claim = sqlx::query(
                "update provider_recovery_attempts set claimed_at=$3
                 where attempt_id=$1 and task_id=$2 and claimed_at is null and finished_at is null and lease_expires_at > $3",
            )
            .bind(lease_id)
            .bind(id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
            if claim.rows_affected() != 1 {
                return Err(conflict("approval_unavailable", "approval already claimed or expired"));
            }
            "login_claimed"
        }
        Command::Action(Action::AcceptActualAccount { account_id, verified_at }) => {
            let actual = task
                .actual_signed_in_account
                .as_deref()
                .filter(|_| task.failure_code == Some(FailureCode::AccountMismatch))
                .ok_or_else(|| conflict("no_mismatch", "no verified alternative identity"))?;
            if actual != account_id || task.verified_at != Some(verified_at) {
                return Err(conflict("stale_verification", "the signed-in account must be reviewed again"));
            }
            if fleet.actual_conflict(task, pool, actual).is_some() {
                return Err(conflict("account_unavailable", "account or workstation unavailable"));
            }
            bind_account(&mut tx, task, actual, now, None).await?;
            fleet.tasks[index].auth_state = AuthState::Authenticated;
            fleet.tasks[index].quota_state = QuotaState::Available;
            close(&mut fleet.tasks[index], RecoveryState::Authenticated, now);
            fleet.pools.insert(config.id, Pool::load(&mut tx, config).await?);
            "accepted_actual_account"
        }
        Command::Action(action) => {
            if let Action::OverrideAccount { account_id } = &action
                && fleet.reserved(task, account_id)
            {
                return Err(conflict("account_reserved", "account is reserved by another workstation"));
            }
            let first = fleet.tasks.iter().filter(|t| t.unix_user == user).map(|t| t.queued_at).min().unwrap_or(now);
            engine::action(&mut fleet.tasks[index], action, pool, first, now)?
        }
    };
    fleet.reconcile();
    fleet.save(&mut tx, &actor.name(), Some((id, event))).await?;
    tx.commit().await?;
    let next_actionable_task = fleet.next(&user);
    let task = fleet.tasks.iter().find(|t| t.id == id).ok_or(DomainError::NotFound("recovery task"))?;
    Ok(Decision {
        task: fleet.personal_view(task),
        next_actionable_task_id: next_actionable_task.as_ref().map(|t| t.id),
        next_actionable_task,
    })
}

async fn bind_account(db: &mut PgConnection, task: &RecoveryTask, id: &str, now: DateTime<Utc>, quota: Option<NeonQuota>) -> DResult<()> {
    let p = Presence {
        account_mapping: AccountMapping::None,
        provider_id: task.provider_id.clone(),
        host: task.host.clone(),
        unix_user: task.unix_user.clone(),
        observed_at: now,
        agy_installed: true,
        reachable: Some(true),
        keyring_state: Keyring::Unlocked,
        auth_state: AuthState::Authenticated,
        signed_in_account: None,
        signed_in_display: None,
        neon_quota: quota,
    };
    if !store::presence(db, &p, Some(id)).await? {
        return Err(conflict("newer_presence", "workstation has reported a newer identity"));
    }
    Ok(())
}

fn verified_until(q: NeonQuota, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    if q.state != QuotaReportState::Available {
        return None;
    }
    let mut until = now + inventory::QUOTA_TTL;
    for measurement in [q.gemini_5h, q.gemini_weekly] {
        let m = measurement?;
        if m.remaining_fraction <= 0. {
            return None;
        }
        until = until.min(m.reset_time?);
    }
    (until > now).then_some(until)
}

async fn complete(
    db: &mut PgConnection,
    pool: &Pool,
    t: &mut RecoveryTask,
    report: LoginVerificationReport,
    now: DateTime<Utc>,
    actor: &str,
) -> DResult<&'static str> {
    engine::check_lease(t, report.attempt_id)?;
    let claimed: bool = sqlx::query_scalar(
        "select exists(select 1 from provider_recovery_attempts
         where attempt_id=$1 and task_id=$2 and claimed_at is not null and finished_at is null and lease_expires_at > $3)",
    )
    .bind(report.attempt_id)
    .bind(t.id)
    .bind(now)
    .fetch_one(&mut *db)
    .await?;
    if !claimed {
        return Err(conflict("approval_unclaimed", "approval attempt has not been claimed"));
    }
    let r = report.verification;
    if t.host != r.host || t.unix_user != r.unix_user {
        return Err(conflict("wrong_attempt", "report does not match approval target"));
    }
    validate_quota(r.neon_quota)?;
    let event = report.error_code.map_or("verified", LoginError::as_str);
    // Native exhaustion supersedes positive proxy evidence even on failed verification.
    if r.auth_state == AuthState::Authenticated
        && matches!(report.error_code, None | Some(LoginError::VerificationFailed | LoginError::AccountMismatch))
        && let Some(q) = r.neon_quota
        && [q.gemini_5h, q.gemini_weekly]
            .into_iter()
            .flatten()
            .any(|m| m.remaining_fraction <= 0. && m.reset_time.is_none_or(|at| at > now))
        && let Some(a) = pool.resolve(&t.unix_user, r.signed_in_account.as_deref(), r.signed_in_display.as_deref())?
    {
        store::receipt_quota(db, t, &a.id, now, q).await?;
    }
    match (report.outcome, report.error_code) {
        (LoginOutcome::Cancelled, Some(LoginError::ApprovalCancelled)) | (LoginOutcome::Failed, Some(LoginError::ApprovalTimeout)) => {
            engine::cancel(t);
            return Ok(event);
        }
        (LoginOutcome::Failed, Some(error @ (LoginError::OfflineHost | LoginError::KeyringLocked))) => {
            sqlx::query(
                "update provider_workstation_presence set reachable=$4, current_account=case when $4 then current_account end,
                         keyring_state=case when $4 then 'locked' else keyring_state end
                         where provider_id=$1 and host=$2 and unix_user=$3",
            )
            .bind(&t.provider_id)
            .bind(&t.host)
            .bind(&t.unix_user)
            .bind(error == LoginError::KeyringLocked)
            .execute(db)
            .await?;
            return Ok(event);
        }
        (LoginOutcome::Failed, Some(LoginError::AccountSuspended)) => {
            let actual = pool.resolve(&t.unix_user, r.signed_in_account.as_deref(), r.signed_in_display.as_deref())?;
            let target = t.recommended_account_id.as_ref().unwrap_or(&t.current_account_id);
            if (r.signed_in_account.is_some() || r.signed_in_display.is_some()) && actual.is_none_or(|a| &a.id != target) {
                return Err(conflict("wrong_attempt", "restriction does not match approval target"));
            }
            store::restriction(db, &t.provider_id, target, actor, true).await?;
            fail(t, FailureCode::AccountSuspended);
        }
        (LoginOutcome::Failed, Some(LoginError::BridgeError)) => fail(t, FailureCode::TransportFailed),
        (LoginOutcome::Failed, Some(LoginError::VerificationFailed)) => fail(t, FailureCode::VerificationFailed),
        (LoginOutcome::Verified, None) | (LoginOutcome::Failed, Some(LoginError::AccountMismatch)) => {
            if r.auth_state != AuthState::Authenticated || r.signed_in_account.is_none() {
                fail(t, FailureCode::VerificationFailed);
                return Ok("verification_failed");
            }
            let actual = pool.resolve(&t.unix_user, r.signed_in_account.as_deref(), r.signed_in_display.as_deref())?;
            engine::verifying(t);
            let mut verifying = t.clone();
            pool.attach_accounts(&mut verifying, now);
            store::event(db, verifying, actor, "verifying").await?;
            let target = t.recommended_account_id.as_ref().unwrap_or(&t.current_account_id);
            let proof = r.neon_quota.and_then(|q| verified_until(q, now));
            t.verified_at = Some(now);
            t.verified_account = actual.map(|a| {
                let mut snapshot = a.snapshot(now);
                if let Some(q) = r.neon_quota {
                    snapshot.neon_quota = q;
                    snapshot.quota_state = if proof.is_some() {
                        QuotaState::Available
                    } else if [q.gemini_5h, q.gemini_weekly]
                        .into_iter()
                        .flatten()
                        .any(|m| m.remaining_fraction <= 0. && m.reset_time.is_none_or(|at| at > now))
                    {
                        QuotaState::Exhausted
                    } else {
                        QuotaState::Stale
                    };
                }
                snapshot
            });
            let Some(a) = actual.filter(|a| &a.id == target) else {
                let Some(identity) = actual.map(|a| a.id.clone()).or(r.signed_in_account) else {
                    fail(t, FailureCode::VerificationFailed);
                    return Ok("verification_failed");
                };
                t.actual_signed_in_account = Some(identity);
                t.actual_quota_valid_until = proof.filter(|_| actual.is_some());
                if let (Some(a), Some(quota)) = (actual, r.neon_quota)
                    && t.actual_quota_valid_until.is_some()
                    && a.id != t.current_account_id
                {
                    store::receipt_quota(db, t, &a.id, now, quota).await?;
                }
                fail(t, FailureCode::AccountMismatch);
                return Ok("account_mismatch");
            };
            if report.outcome != LoginOutcome::Verified || t.expected_account.as_deref() != Some(a.login()) || proof.is_none() {
                fail(t, FailureCode::VerificationFailed);
                return Ok("verification_failed");
            }
            bind_account(db, t, &a.id, now, r.neon_quota).await?;
            t.actual_signed_in_account = None;
            t.actual_quota_valid_until = None;
            t.auth_state = AuthState::Authenticated;
            t.quota_state = t.verified_account.as_ref().map_or_else(|| a.quota(now), |a| a.quota_state);
            close(t, RecoveryState::Authenticated, now);
        }
        _ => return Err(invalid("invalid_receipt", "inconsistent login outcome")),
    }
    Ok(event)
}

pub async fn clear_suspension(hub: &Hub, actor: &Actor, provider: &str, id: &str) -> DResult<()> {
    actor.require(OPERATOR)?;
    let config = policy(provider)?;
    let provider = config.id;
    let mut tx = hub.db.begin().await?;
    let now = store::lock(&mut tx).await?;
    let pool = Pool::load(&mut tx, config).await?;
    if !pool.accounts.get(id).is_some_and(|a| a.suspended || a.newly_suspended) {
        return Err(conflict("not_suspended", "account not suspended"));
    }
    store::restriction(&mut tx, provider, id, &actor.name(), false).await?;
    sqlx::query("update provider_workstation_presence set auth_state='unknown' where provider_id=$1 and last_known_account=$2 and auth_state='suspended'")
        .bind(provider).bind(id).execute(&mut *tx).await?;
    let mut fleet = Fleet::load(&mut tx, now).await?;
    for t in fleet.tasks.iter_mut().filter(|t| {
        t.provider_id == provider
            && t.failure_code == Some(FailureCode::AccountSuspended)
            && (t.current_account_id == id || t.expected_account.as_deref() == pool.accounts.get(id).map(|a| a.login()))
    }) {
        t.suspension_cleared_at = Some(now);
    }
    fleet.save(&mut tx, &actor.name(), None).await?;
    tx.commit().await?;
    Ok(())
}

#[derive(serde::Serialize)]
pub struct PersonalAccount {
    id: String,
    provider_id: String,
    sign_in_recovery: PersonalStates,
}

#[derive(serde::Serialize)]
struct PersonalStates {
    quota_state: QuotaState,
    auth_state: AuthState,
    recovery_state: RecoveryState,
}

// Do not fetch or serialize operator inventory, event history or other users'
// observations for a member. Shared accounts require a personal binding.
pub async fn personal_accounts(hub: &Hub, actor: &Actor, provider: &str) -> DResult<Vec<PersonalAccount>> {
    actor.require(&[Role::Member])?;
    let user = owner(hub, actor)?;
    let config = policy(provider)?;
    let mut tx = hub.db.begin().await?;
    let now = store::lock(&mut tx).await?;
    let fleet = Fleet::load(&mut tx, now).await?;
    fleet.save(&mut tx, "revalidation", None).await?;
    tx.commit().await?;
    let pool = &fleet.pools[config.id];
    let mut rows = Vec::new();
    for a in pool.accounts.values().filter(|a| a.assigned_to(&user)) {
        let station = pool
            .stations
            .iter()
            .filter(|s| s.unix_user == user && s.last_known_account.as_ref() == Some(&a.id))
            .max_by_key(|s| s.last_seen_at);
        if station.is_none() && a.owner.as_deref() != Some(&user) {
            continue;
        }
        let task = fleet
            .tasks
            .iter()
            .find(|t| t.provider_id == provider && t.unix_user == user && t.current_account_id == a.id && t.closed_reason.is_none());
        let sign_in_recovery = PersonalStates {
            quota_state: a.quota(now),
            auth_state: if a.suspended { AuthState::Suspended } else { station.map_or(AuthState::Unknown, |s| s.auth(a)) },
            recovery_state: task.map(|t| t.recovery_state).unwrap_or(if a.suspended {
                RecoveryState::Failed
            } else {
                RecoveryState::Healthy
            }),
        };
        rows.push(PersonalAccount { id: a.id.clone(), provider_id: provider.into(), sign_in_recovery });
    }
    Ok(rows)
}

pub async fn accounts(hub: &Hub, actor: &Actor, provider: &str) -> DResult<Vec<InspectedAccount>> {
    let config = policy(provider).ok();
    let provider = config.map_or(provider, |p| p.id);
    let rows = super::list_accounts(hub, actor, provider).await?;
    // Existing agent inventory reads do not confer access to personal recovery history.
    if actor.principal.role != Role::Operator || config.is_none() {
        return Ok(rows.into_iter().map(|account| InspectedAccount { account, sign_in_recovery: None }).collect());
    }
    let mut tx = hub.db.begin().await?;
    let now = store::lock(&mut tx).await?;
    let fleet = Fleet::load(&mut tx, now).await?;
    fleet.save(&mut tx, "revalidation", None).await?;
    let mut history = store::history(&mut tx, provider).await?;
    tx.commit().await?;
    let pool = &fleet.pools[provider];
    Ok(rows
        .into_iter()
        .map(|account| {
            let sign_in_recovery = pool.accounts.get(&account.id).map(|a| {
                let summary = fleet.account_status(provider, a);
                let mut active_workstations = Vec::new();
                let mut offline_held_workstations = Vec::new();
                for s in pool.stations.iter().filter(|s| s.last_known_account.as_ref() == Some(&a.id)) {
                    let w = Workstation { host: s.host.clone(), unix_user: s.unix_user.clone(), last_seen_at: s.last_seen_at };
                    if s.offline(now) {
                        offline_held_workstations.push(w);
                    } else {
                        active_workstations.push(w);
                    }
                }
                SignInRecovery {
                    quota_state: summary.account.quota_state,
                    auth_state: summary.auth_state,
                    recovery_state: summary.recovery_state,
                    active_workstations,
                    offline_held_workstations,
                    last_verified_at: summary.last_verified_at,
                    suggested_replacement: fleet.account_task(provider, &a.id).and_then(|t| t.recommended_account_id.clone()),
                    queue_position: summary.queue_position,
                    open_tasks: fleet
                        .tasks
                        .iter()
                        .filter(|t| t.provider_id == provider && t.current_account_id == a.id && t.closed_at.is_none())
                        .map(|t| fleet.project(t))
                        .collect(),
                    history: history.remove(&a.id).unwrap_or_default(),
                }
            });
            InspectedAccount { account, sign_in_recovery }
        })
        .collect())
}
