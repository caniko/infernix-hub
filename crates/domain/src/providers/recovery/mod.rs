//! Provider recovery is a local decision, never an OAuth transport. All writers
//! revalidate under the same transaction lock before taking or releasing claims.
mod engine;
mod inventory;
mod store;

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use contracts::{Role, recovery::*};
use futures_util::Stream;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::{Actor, DResult, DomainError, Hub, OPERATOR, conflict, invalid};
pub use contracts::recovery::RecoveryDomainEvent;
use engine::{close, fail, personal, present};
use inventory::{POLICIES, Pool, validate_quota};
pub use store::subscribe;

fn owner(hub: &Hub, actor: &Actor) -> DResult<String> {
    actor.require(&[Role::Member, Role::RecoveryTray])?;
    hub.resolve_owner(actor)
}

fn policy(id: &str) -> DResult<&'static inventory::Policy> {
    POLICIES.iter().find(|p| p.id == id).ok_or(DomainError::NotFound("recovery provider"))
}

struct Fleet {
    now: DateTime<Utc>,
    pools: BTreeMap<&'static str, Pool>,
    before: Vec<RecoveryTask>,
    tasks: Vec<RecoveryTask>,
}

impl Fleet {
    async fn load(db: &mut PgConnection, now: DateTime<Utc>) -> DResult<Self> {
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
        let mut fleet = Self { now, pools, tasks: before.clone(), before };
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

    // Keep computed presentation data out of the dirty comparison. Polling a
    // queue must not write new events or trigger another round of SSE reads.
    fn project(&self, task: &RecoveryTask) -> RecoveryTask {
        let mut t = task.clone();
        let Some(pool) = self.pools.get(t.provider_id.as_str()) else { return t };
        let current = pool.accounts.get(&t.current_account_id);
        t.quota_reset_at = current.and_then(|a| a.next_reset(self.now));
        if let Some(target) = t.recommended_account_id.as_ref().and_then(|id| pool.accounts.get(id)) {
            t.recommended_quota = target.snapshot();
        }
        if t.recovery_state == RecoveryState::Authenticated {
            let verified = t.actual_signed_in_account.as_ref().or(t.recommended_account_id.as_ref()).unwrap_or(&t.current_account_id);
            if let Some(account) = pool.accounts.get(verified) {
                t.verified_quota = account.snapshot();
            }
        }
        if engine::can_override(&t) {
            t.eligible_overrides = pool
                .accounts
                .keys()
                .filter(|id| {
                    Some(*id) != t.recommended_account_id.as_ref() && free(&self.tasks, &t, id) && pool.eligible(id, &t, self.now, false)
                })
                .cloned()
                .collect();
        }
        t.actual_account_conflict_free = t.failure_code == Some(FailureCode::AccountMismatch)
            && t.actual_signed_in_account.as_deref().is_some_and(|id| self.can_accept(&t, pool, id));
        t
    }

    fn can_accept(&self, task: &RecoveryTask, pool: &Pool, actual: &str) -> bool {
        free(&self.tasks, task, actual)
            && pool.eligible(actual, task, self.now, true)
            && task.actual_quota_valid_until.is_some_and(|at| at > self.now)
            && pool.stations.iter().any(|s| s.matches(task) && s.gap(self.now).is_none() && s.keyring_state == Keyring::Unlocked)
    }

    fn next(&self, user: &str) -> Option<RecoveryTask> {
        self.tasks
            .iter()
            .find(|t| t.unix_user == user && t.recovery_state == RecoveryState::ActionRequired)
            .map(|t| personal(self.project(t)))
    }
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
    sqlx::query("delete from provider_recovery_identities where provider_id=$1 and host=$2 and unix_user=$3")
        .bind(provider)
        .bind(&input.host)
        .bind(&input.unix_user)
        .execute(&mut *tx)
        .await?;
    let result = sqlx::query(
        "insert into provider_recovery_identities(provider_id,account_id,host,unix_user,credential_fingerprint,email)
         select a.provider_id,a.id,a.host,a.unix_user,a.credential_fingerprint,i.email from model_accounts a
         join jsonb_to_recordset($4::jsonb) i(id text,email text) on i.id=a.id
         where a.provider_id=$1 and a.host=$2 and a.unix_user=$3",
    )
    .bind(provider)
    .bind(&input.host)
    .bind(&input.unix_user)
    .bind(sqlx::types::Json(&input.accounts))
    .execute(&mut *tx)
    .await?;
    Fleet::load(&mut tx, now).await?.save(&mut tx, &actor.name(), None).await?;
    tx.commit().await?;
    Ok(result.rows_affected() as usize)
}

pub async fn ingest_presence(hub: &Hub, actor: &Actor, provider: &str, mut p: Presence) -> DResult<()> {
    actor.require(&[Role::Collector])?;
    let config = policy(provider)?;
    if p.provider_id != provider || p.schema_version != 1 {
        return Err(invalid("invalid_presence", "wrong provider or schema version"));
    }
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
    let identity = p.signed_in_account.as_deref().or_else(|| {
        (p.auth_state == AuthState::Suspended && p.signed_in_email.is_none())
            .then(|| {
                pool.accounts
                    .get(pool.stations.iter().find(|s| s.host == p.host && s.unix_user == p.unix_user)?.last_known_account.as_ref()?)
                    .map(|a| a.login.as_str())
            })
            .flatten()
    });
    let account = pool.resolve(&p.unix_user, identity, p.signed_in_email.as_deref())?;
    if account.is_none()
        && (identity.is_some() || p.signed_in_email.is_some() || matches!(p.auth_state, AuthState::Authenticated | AuthState::Suspended))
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
    let next_actionable_task = fleet.next(&user);
    let mut tasks: Vec<_> =
        fleet.tasks.iter().filter(|t| t.unix_user == user && t.closed_reason.is_none()).map(|t| personal(fleet.project(t))).collect();
    tasks.sort_by_key(|t| t.queue_position.unwrap_or(i32::MAX));
    Ok(RecoveryQueue { tasks, next_actionable_task })
}

pub async fn personal_events(
    hub: &Hub,
    actor: &Actor,
    after: Option<i64>,
) -> DResult<impl Stream<Item = DResult<RecoveryDomainEvent>> + use<>> {
    let user = owner(hub, actor)?;
    let cursor = match after {
        Some(id) => id,
        None => {
            sqlx::query_scalar("select coalesce(max(event_id),0) from provider_recovery_events where unix_user=$1")
                .bind(&user)
                .fetch_one(&hub.db)
                .await?
        }
    };
    Ok(store::stream_events(hub.db.clone(), Some(user), cursor))
}

pub enum Command {
    Start,
    Complete(Completion),
    Action(Action),
}

fn free(tasks: &[RecoveryTask], task: &RecoveryTask, id: &str) -> bool {
    !tasks.iter().any(|other| {
        other.provider_id == task.provider_id
            && other.id != task.id
            && other.closed_reason.is_none()
            && other.recommended_account_id.as_deref() == Some(id)
    })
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
            engine::start(&mut fleet.tasks[index], now)?;
            "awaiting_approval"
        }
        Command::Complete(report) => {
            let kind = complete(&mut tx, pool, &mut fleet.tasks[index], report, now, &actor.name()).await?;
            fleet.pools.insert(config.id, Pool::load(&mut tx, config).await?);
            kind
        }
        Command::Action(Action::AcceptActualAccount {}) => {
            let actual = task
                .actual_signed_in_account
                .as_deref()
                .filter(|_| task.failure_code == Some(FailureCode::AccountMismatch))
                .ok_or_else(|| conflict("no_mismatch", "no verified alternative identity"))?;
            if !fleet.can_accept(task, pool, actual) {
                return Err(conflict("account_unavailable", "account or workstation unavailable"));
            }
            bind_account(&mut tx, task, actual, now, None).await?;
            fleet.tasks[index].auth_state = AuthState::Authenticated;
            fleet.tasks[index].quota_state = QuotaState::Available;
            close(&mut fleet.tasks[index], "accepted_actual_account");
            fleet.pools.insert(config.id, Pool::load(&mut tx, config).await?);
            "accepted_actual_account"
        }
        Command::Action(action) => {
            if let Action::OverrideAccount { account_id } = &action
                && !free(&fleet.tasks, task, account_id)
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
    Ok(Decision { task: personal(fleet.project(task)), next_actionable_task })
}

async fn bind_account(db: &mut PgConnection, task: &RecoveryTask, id: &str, now: DateTime<Utc>, quota: Option<NeonQuota>) -> DResult<()> {
    let p = Presence {
        schema_version: 1,
        provider_id: task.provider_id.clone(),
        host: task.host.clone(),
        unix_user: task.unix_user.clone(),
        observed_at: now,
        agy_installed: true,
        reachable: Some(true),
        keyring_state: Keyring::Unlocked,
        auth_state: AuthState::Authenticated,
        signed_in_account: None,
        signed_in_email: None,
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
    let mut until = now + Duration::hours(1);
    for measurement in [q.gemini_5h, q.gemini_weekly] {
        let m = measurement?;
        if m.remaining_fraction == 0. {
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
    r: Completion,
    now: DateTime<Utc>,
    actor: &str,
) -> DResult<&'static str> {
    engine::check_lease(t, r.lease_id)?;
    if t.host != r.host || t.unix_user != r.unix_user || t.expected_account.as_ref() != Some(&r.expected_account) {
        return Err(conflict("wrong_attempt", "report does not match approval target"));
    }
    validate_quota(r.neon_quota)?;
    let actual = pool.resolve(&t.unix_user, r.signed_in_account.as_deref(), r.signed_in_email.as_deref())?;
    match r.outcome {
        LoginOutcome::ApprovalCancelled | LoginOutcome::ApprovalExpired => {
            engine::cancel(t);
            return Ok(r.outcome.as_str());
        }
        LoginOutcome::HostUnreachable | LoginOutcome::KeyringLocked => {
            sqlx::query(
                "update provider_account_presence set reachable=$4, keyring_state=case when $4 then 'locked' else keyring_state end
                         where provider_id=$1 and host=$2 and unix_user=$3",
            )
            .bind(&t.provider_id)
            .bind(&t.host)
            .bind(&t.unix_user)
            .bind(r.outcome == LoginOutcome::KeyringLocked)
            .execute(db)
            .await?;
            return Ok(r.outcome.as_str());
        }
        LoginOutcome::AccountSuspended => {
            let target = t.recommended_account_id.as_ref().unwrap_or(&t.current_account_id);
            if (r.signed_in_account.is_some() || r.signed_in_email.is_some()) && actual.is_none_or(|a| &a.id != target) {
                return Err(conflict("wrong_attempt", "restriction does not match approval target"));
            }
            store::restriction(db, &t.provider_id, target, actor, true).await?;
            fail(t, FailureCode::AccountSuspended);
        }
        LoginOutcome::TransportFailed => fail(t, FailureCode::TransportFailed),
        LoginOutcome::VerificationFailed => fail(t, FailureCode::VerificationFailed),
        LoginOutcome::Verified | LoginOutcome::AccountMismatch => {
            engine::verifying(t);
            store::event(db, t, actor, "verifying").await?;
            let target = t.recommended_account_id.as_ref().unwrap_or(&t.current_account_id);
            let proof = r.neon_quota.and_then(|q| verified_until(q, now)).filter(|_| r.keyring_state == Some(Keyring::Unlocked));
            let Some(a) = actual.filter(|a| &a.id == target) else {
                let Some(identity) = actual.map(|a| a.id.clone()).or(r.signed_in_account).or(r.signed_in_email) else {
                    fail(t, FailureCode::VerificationFailed);
                    return Ok("verification_failed");
                };
                t.actual_signed_in_account = Some(identity);
                // A native name is not an inventory ID. Only a resolved
                // identity and explicit negative match can support consent.
                t.actual_quota_valid_until =
                    proof.filter(|_| actual.is_some() && r.outcome == LoginOutcome::AccountMismatch && r.matched_expected == Some(false));
                if let (Some(a), Some(quota)) = (actual, r.neon_quota)
                    && t.actual_quota_valid_until.is_some()
                    && a.id != t.current_account_id
                {
                    store::mismatch_quota(db, t, &a.id, now, quota).await?;
                }
                fail(t, FailureCode::AccountMismatch);
                return Ok("account_mismatch");
            };
            if r.outcome != LoginOutcome::Verified || r.matched_expected != Some(true) || proof.is_none() {
                fail(t, FailureCode::VerificationFailed);
                return Ok("verification_failed");
            }
            bind_account(db, t, &a.id, now, r.neon_quota).await?;
            t.actual_signed_in_account = None;
            t.actual_quota_valid_until = None;
            t.auth_state = AuthState::Authenticated;
            t.quota_state = QuotaState::Available;
            close(t, "authenticated");
        }
    }
    Ok(r.outcome.as_str())
}

pub async fn clear_suspension(hub: &Hub, actor: &Actor, provider: &str, id: &str) -> DResult<()> {
    actor.require(OPERATOR)?;
    let config = policy(provider)?;
    let mut tx = hub.db.begin().await?;
    let now = store::lock(&mut tx).await?;
    let pool = Pool::load(&mut tx, config).await?;
    if !pool.accounts.get(id).is_some_and(|a| a.suspended || a.newly_suspended) {
        return Err(conflict("not_suspended", "account not suspended"));
    }
    store::restriction(&mut tx, provider, id, &actor.name(), false).await?;
    sqlx::query("update provider_account_presence set auth_state='unknown' where provider_id=$1 and last_known_account=$2 and auth_state='suspended'")
        .bind(provider).bind(id).execute(&mut *tx).await?;
    let mut fleet = Fleet::load(&mut tx, now).await?;
    for t in fleet.tasks.iter_mut().filter(|t| {
        t.provider_id == provider
            && t.failure_code == Some(FailureCode::AccountSuspended)
            && (t.current_account_id == id || t.expected_account.as_ref() == pool.accounts.get(id).map(|a| &a.login))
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
    for a in pool.accounts.values().filter(|a| a.owned_by(&user)) {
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
    let rows = super::list_accounts(hub, actor, provider).await?;
    // Existing agent inventory reads do not confer access to personal recovery history.
    if actor.principal.role != Role::Operator || policy(provider).is_err() {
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
                let open_tasks: Vec<_> = fleet
                    .tasks
                    .iter()
                    .filter(|t| t.provider_id == provider && t.current_account_id == a.id && t.closed_reason.is_none())
                    .map(|t| fleet.project(t))
                    .collect();
                let task = open_tasks.first();
                let mut active_workstations = Vec::new();
                let mut offline_held_workstations = Vec::new();
                let mut latest = None;
                let mut last_verified_at = None;
                for s in pool.stations.iter().filter(|s| s.last_known_account.as_ref() == Some(&a.id)) {
                    let w = Workstation { host: s.host.clone(), unix_user: s.unix_user.clone(), last_seen_at: s.last_seen_at };
                    if s.gap(now).is_some() {
                        offline_held_workstations.push(w);
                    } else {
                        active_workstations.push(w);
                    }
                    last_verified_at = last_verified_at.max(s.last_verified_at);
                    latest = latest.max(s.last_seen_at.map(|at| (at, s.auth(a).as_str())));
                }
                let auth_state = if a.suspended {
                    AuthState::Suspended
                } else {
                    latest.and_then(|(_, v)| AuthState::parse(v)).unwrap_or(AuthState::Unknown)
                };
                let history = history.remove(&a.id).unwrap_or_default();
                let recovery_state =
                    task.map(|t| t.recovery_state).unwrap_or(if a.suspended { RecoveryState::Failed } else { RecoveryState::Healthy });
                SignInRecovery {
                    quota_state: a.quota(now),
                    auth_state,
                    recovery_state,
                    active_workstations,
                    offline_held_workstations,
                    last_verified_at,
                    suggested_replacement: task.and_then(|t| t.recommended_account_id.clone()),
                    queue_position: task.and_then(|t| t.queue_position),
                    open_tasks,
                    history,
                }
            });
            InspectedAccount { account, sign_in_recovery }
        })
        .collect())
}
