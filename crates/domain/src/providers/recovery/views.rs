use contracts::recovery::*;

use super::{Fleet, Pool, policy, present, store};
use crate::{Actor, DResult, DomainError, Hub, OPERATOR};

impl Fleet {
    pub(super) fn account_task(&self, provider: &str, id: &str) -> Option<&RecoveryTask> {
        self.tasks.iter().find(|t| t.provider_id == provider && t.current_account_id == id && t.closed_reason.is_none())
    }

    pub(super) fn account_status(&self, provider: &str, a: &super::inventory::Account) -> OperatorAccount {
        let task = self.account_task(provider, &a.id);
        let bindings = self.pools[provider].stations.iter().filter(|s| s.last_known_account.as_ref() == Some(&a.id));
        let last_verified_at = bindings.clone().filter_map(|s| s.last_verified_at).max();
        let auth_state = if a.suspended {
            AuthState::Suspended
        } else {
            bindings.max_by_key(|s| s.last_seen_at).map_or(AuthState::Unknown, |s| s.auth(a))
        };
        OperatorAccount {
            account: a.snapshot(self.now),
            auth_state,
            recovery_state: task.map(|t| t.recovery_state).unwrap_or(if a.suspended {
                RecoveryState::Failed
            } else {
                RecoveryState::Healthy
            }),
            last_verified_at,
            queue_position: task.and_then(|t| t.queue_position),
        }
    }

    pub(super) fn reserved(&self, task: &RecoveryTask, id: &str) -> bool {
        self.tasks.iter().any(|other| {
            other.provider_id == task.provider_id
                && other.id != task.id
                && other.closed_reason.is_none()
                && super::engine::held_accounts(other).any(|held| held == id)
        })
    }

    pub(super) fn actual_conflict(&self, task: &RecoveryTask, pool: &Pool, actual: &str) -> Option<ConflictReason> {
        use ConflictReason::*;
        if let Some(reason) = pool.conflict(actual, task, self.now, true) {
            return Some(reason);
        }
        if self.reserved(task, actual) {
            return Some(ReservedElsewhere);
        }
        let Some(proof) = task.verified_account.as_ref().filter(|a| a.account_id == actual) else {
            return Some(UnknownAccount);
        };
        if proof.quota_state == QuotaState::Exhausted {
            return Some(QuotaExhausted);
        }
        if task.actual_quota_valid_until.is_none_or(|at| at <= self.now)
            || !pool.stations.iter().any(|s| {
                s.matches(task)
                    && !s.offline(self.now)
                    && s.keyring_state == Keyring::Unlocked
                    && (s.last_seen_at <= task.verified_at
                        || (s.auth_state == AuthState::Authenticated && s.current_account.as_deref() == Some(actual)))
            })
        {
            return Some(QuotaStale);
        }
        None
    }

    /// Use the same snapshot as the decision. Don't persist transient choices
    /// on the task row or emit a new transition on every queue read.
    pub(super) fn project(&self, task: &RecoveryTask) -> RecoveryTask {
        let mut t = task.clone();
        let pool = &self.pools[t.provider_id.as_str()];
        pool.attach_accounts(&mut t, self.now);
        if t.closed_reason.is_none() {
            let mut candidates: Vec<_> = pool
                .candidates(task, self.now, |id| task.recommended_account_id.as_deref() != Some(id) && !self.reserved(task, id))
                .collect();
            candidates.sort_unstable_by(super::inventory::Candidate::compare);
            t.eligible_overrides = candidates.into_iter().map(|c| c.account.snapshot(self.now)).collect();
            if t.failure_code == Some(FailureCode::AccountMismatch)
                && let Some(id) = &t.actual_signed_in_account
            {
                t.actual_account_conflict_reason = self.actual_conflict(task, pool, id);
                t.can_accept_actual_account = t.actual_account_conflict_reason.is_none();
            }
        }
        t
    }
}

/// Older account history is read without taking the fleet's decision lock.
pub async fn account_history(hub: &Hub, actor: &Actor, provider: &str, account: &str, before: i64) -> DResult<Vec<RecoveryAudit>> {
    actor.require(OPERATOR)?;
    let provider = policy(provider)?.id;
    crate::decode(
        sqlx::query_scalar(
            "select to_jsonb(e) from provider_recovery_audit_events e where provider_id=$1 and event_id < $3
             and (account_id=$2 or task->>'recommended_account_id'=$2 or task->'verified_account'->>'account_id'=$2)
             order by event_id desc limit 20",
        )
        .bind(provider)
        .bind(account)
        .bind(before)
        .fetch_all(&hub.db)
        .await?,
    )
}

pub async fn inspect(hub: &Hub, actor: &Actor, provider: &str, account: Option<&str>) -> DResult<OperatorRecovery> {
    actor.require(OPERATOR)?;
    let provider = policy(provider)?.id;
    let mut tx = hub.db.begin().await?;
    let now = store::lock(&mut tx).await?;
    let fleet = Fleet::load(&mut tx, now).await?;
    let pool = &fleet.pools[provider];
    if account.is_some_and(|id| !pool.accounts.contains_key(id)) {
        return Err(DomainError::NotFound("provider account"));
    }
    fleet.save(&mut tx, "revalidation", None).await?;
    // Account detail also matches historical recommendations and verification
    // snapshots. Keep that JSON search outside the writer transaction.
    let history = if let Some(id) = account {
        tx.commit().await?;
        account_history(hub, actor, provider, id, i64::MAX).await?
    } else {
        let history = store::recent_history(&mut tx, provider).await?;
        tx.commit().await?;
        history
    };
    let tasks = fleet
        .tasks
        .iter()
        .filter(|t| {
            t.provider_id == provider
                && t.closed_reason.is_none()
                && account.is_none_or(|id| {
                    t.current_account_id == id
                        || t.recommended_account_id.as_deref() == Some(id)
                        || t.actual_signed_in_account.as_deref() == Some(id)
                })
        })
        .map(|t| present(fleet.project(t)))
        .collect();
    let workstations = pool
        .stations
        .iter()
        .filter(|s| account.is_none() || s.last_known_account.as_deref() == account)
        .map(|s| WorkstationPresence {
            host: s.host.clone(),
            unix_user: s.unix_user.clone(),
            reachable: !s.offline(now),
            last_seen_at: s.last_seen_at,
            last_verified_at: s.last_verified_at,
            current_account: s.current_account.clone(),
            last_known_account: s.last_known_account.clone(),
            keyring_state: s.keyring_state,
            auth_state: s.last_known_account.as_ref().and_then(|id| pool.accounts.get(id)).map_or(s.auth_state, |a| s.auth(a)),
        })
        .collect();
    let accounts =
        pool.accounts.values().filter(|a| account.is_none_or(|id| id == a.id)).map(|a| fleet.account_status(provider, a)).collect();
    Ok(OperatorRecovery { tasks, workstations, accounts, history })
}
