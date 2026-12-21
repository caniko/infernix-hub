use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Duration, Utc};
use contracts::recovery::{RecoveryState::*, *};
use uuid::Uuid;

use super::inventory::{Pool, Station};
use crate::{DResult, conflict, invalid};

fn transition(t: &mut RecoveryTask, state: RecoveryState) {
    if t.recovery_state != state {
        t.acknowledged_at = None;
    }
    t.recovery_state = state;
    t.lease_id = None;
    t.lease_expires_at = None;
    t.wait_reason = None;
    t.resume_after = None;
    t.failure_code = None;
    t.suspension_cleared_at = None;
    t.queue_position = None;
}

pub(super) fn fail(t: &mut RecoveryTask, code: FailureCode) {
    transition(t, Failed);
    t.failure_code = Some(code);
    if code != FailureCode::AccountMismatch {
        t.recommended_account_id = None;
    }
}

pub(super) fn close(t: &mut RecoveryTask, reason: &str) {
    transition(t, if reason == "recovered_automatically" { Healthy } else { Authenticated });
    t.closed_reason = Some(reason.into());
}

fn wait(t: &mut RecoveryTask, reason: WaitReason, until: Option<DateTime<Utc>>) {
    transition(t, Waiting);
    t.wait_reason = Some(reason);
    t.resume_after = until;
    t.recommended_account_id = None;
    t.expected_account = None;
}

fn trigger(auth: AuthState, quota: QuotaState) -> Option<Trigger> {
    match (auth, quota) {
        (AuthState::Authenticated, QuotaState::Exhausted) => Some(Trigger::QuotaExhaustedSwitch),
        (AuthState::Unauthenticated | AuthState::Expired, QuotaState::Available) => Some(Trigger::CredentialReauth),
        _ => None,
    }
}

fn new_task(provider: &str, station: &Station, current: &str, cause: Trigger, now: DateTime<Utc>) -> RecoveryTask {
    RecoveryTask {
        id: Uuid::new_v4(),
        provider_id: provider.into(),
        host: station.host.clone(),
        unix_user: station.unix_user.clone(),
        current_account_id: current.into(),
        trigger: cause,
        recommended_account_id: None,
        expected_account: None,
        actual_signed_in_account: None,
        actual_quota_valid_until: None,
        suspension_cleared_at: None,
        auth_state: station.auth_state,
        quota_state: QuotaState::Unknown,
        recovery_state: Queued,
        wait_reason: None,
        resume_after: None,
        failure_code: None,
        lease_id: None,
        lease_expires_at: None,
        queue_position: None,
        queued_at: now,
        acknowledged_at: None,
        closed_reason: None,
        coverage_gaps: Vec::new(),
        actions: Vec::new(),
        guidance: None,
        eligible_overrides: Vec::new(),
        actual_account_conflict_free: false,
        recommended_quota: QuotaSnapshot::default(),
        verified_quota: QuotaSnapshot::default(),
        quota_reset_at: None,
    }
}

fn unavailable(s: &Station, now: DateTime<Utc>) -> Option<WaitReason> {
    if s.gap(now).is_some() {
        Some(WaitReason::OfflineHost)
    } else {
        (s.keyring_state != Keyring::Unlocked).then_some(WaitReason::KeyringLocked)
    }
}

fn revalidate(t: &mut RecoveryTask, pool: &Pool, s: &Station, now: DateTime<Utc>) {
    t.coverage_gaps = pool.stations.iter().filter_map(|s| s.gap(now)).collect();
    if t.failure_code == Some(FailureCode::AccountSuspended) {
        return;
    }
    let Some(current) = s.last_known_account.as_ref().and_then(|id| pool.accounts.get(id)) else {
        fail(t, FailureCode::VerificationFailed);
        return;
    };
    t.auth_state = s.auth(current);
    t.quota_state = current.quota(now);
    if t.auth_state == AuthState::Suspended
        || t.recommended_account_id.as_ref().is_some_and(|id| pool.accounts.get(id).is_some_and(|a| a.suspended))
    {
        fail(t, FailureCode::AccountSuspended);
        return;
    }
    // A reporter can see the native login before its leased receipt, even
    // when reauth keeps the same account. A quota reset on the original
    // account during a switch is still an automatic recovery.
    let changed_account = current.id != t.current_account_id;
    if t.recovery_state == AwaitingApproval && (changed_account || t.trigger == Trigger::CredentialReauth) {
        if changed_account && t.recommended_account_id.as_ref() != Some(&current.id) {
            t.actual_signed_in_account = Some(current.id.clone());
            t.actual_quota_valid_until = None;
        }
        if t.lease_expires_at.is_some_and(|at| at > now) {
            if let Some(reason) = unavailable(s, now) {
                wait(t, reason, None);
            }
            return;
        }
    }
    let wrong_login = changed_account && t.actual_signed_in_account.as_ref() == Some(&current.id);
    if t.auth_state == AuthState::Authenticated && t.quota_state == QuotaState::Available && !wrong_login {
        close(t, "recovered_automatically");
        return;
    }
    if t.recovery_state == Failed {
        if t.recommended_account_id.as_ref().is_some_and(|id| !pool.eligible(id, t, now, false)) {
            t.recommended_account_id = None;
        }
        return;
    }
    if t.wait_reason == Some(WaitReason::Snoozed) && t.resume_after.is_some_and(|at| at > now) {
        return;
    }
    if let Some(reason) = unavailable(s, now) {
        wait(t, reason, None);
        return;
    }
    if !current.usable() || !current.owned_by(&t.unix_user) || t.auth_state == AuthState::Ambiguous {
        fail(t, FailureCode::VerificationFailed);
        return;
    }
    if wrong_login {
        // A later presence packet for the mismatched identity cannot accept
        // it on the user's behalf, including after an explicit retry.
        if t.trigger == Trigger::CredentialReauth {
            let Some(original) = pool
                .accounts
                .get(&t.current_account_id)
                .filter(|a| a.usable() && a.owned_by(&t.unix_user) && a.quota(now) == QuotaState::Available)
            else {
                fail(t, FailureCode::VerificationFailed);
                return;
            };
            t.expected_account = Some(original.login.clone());
        }
    } else if let Some(cause) = trigger(t.auth_state, t.quota_state) {
        if cause != t.trigger || changed_account {
            t.trigger = cause;
            t.current_account_id.clone_from(&current.id);
            t.recommended_account_id = None;
            transition(t, Queued);
        }
    } else if t.quota_state != QuotaState::Exhausted {
        // A reset or lost probe is not evidence that another login is needed.
        // Wait for fresh verification rather than starting an obsolete flow.
        if t.recovery_state != Verifying {
            verifying(t);
            t.recommended_account_id = None;
            t.expected_account = None;
            t.resume_after = Some(now + Duration::minutes(5));
        } else if t.resume_after.is_some_and(|at| at <= now) {
            fail(t, FailureCode::VerificationFailed);
        }
        return;
    } else {
        wait(t, WaitReason::AllAccountsExhausted, pool.earliest_reset(&t.unix_user, now));
        return;
    }
    if t.recovery_state == Verifying {
        transition(t, Queued);
    }
    if t.recommended_account_id.as_ref().is_some_and(|id| !pool.eligible(id, t, now, false)) {
        t.recommended_account_id = None;
        transition(t, Queued);
    }
    if t.lease_expires_at.is_some_and(|at| at <= now) || t.recovery_state == Waiting {
        transition(t, Queued);
    }
    if t.trigger == Trigger::CredentialReauth && !wrong_login {
        t.expected_account = Some(current.login.clone());
    }
}

pub(super) fn reconcile(tasks: &mut Vec<RecoveryTask>, provider: &str, pool: &Pool, now: DateTime<Utc>) {
    // Two passes: retire stale claims before selecting any new targets. Existing
    // valid claims (including overrides) win over recomputing a better rank.
    for s in &pool.stations {
        if let Some(t) = tasks.iter_mut().find(|t| t.provider_id == provider && t.closed_reason.is_none() && s.matches(t)) {
            revalidate(t, pool, s, now);
        } else if let Some(a) = s.last_known_account.as_ref().and_then(|id| pool.accounts.get(id))
            && let Some(cause) = trigger(s.auth(a), a.quota(now))
            && a.usable()
            && a.owned_by(&s.unix_user)
        {
            let mut t = new_task(provider, s, &a.id, cause, now);
            revalidate(&mut t, pool, s, now);
            tasks.push(t);
        }
    }
    tasks.sort_by_key(|t| (t.queued_at, t.id));
    let mut held: BTreeSet<_> = tasks
        .iter()
        .filter(|t| t.provider_id == provider && t.closed_reason.is_none())
        .filter_map(|t| t.recommended_account_id.clone())
        .collect();
    for t in tasks.iter_mut().filter(|t| {
        t.provider_id == provider
            && t.trigger == Trigger::QuotaExhaustedSwitch
            && matches!(t.recovery_state, Queued | ActionRequired | AwaitingApproval)
    }) {
        if t.recommended_account_id.is_none() {
            let Some(id) = pool.recommend(t, now, |id| !held.contains(id)) else {
                wait(t, WaitReason::AllAccountsExhausted, pool.earliest_reset(&t.unix_user, now));
                continue;
            };
            held.insert(id.clone());
            t.recommended_account_id = Some(id);
        }
        t.expected_account = t.recommended_account_id.as_ref().and_then(|id| pool.accounts.get(id)).map(|a| a.login.clone());
    }
}

pub(super) fn positions(tasks: &mut [RecoveryTask]) {
    // A returning workstation or a priority change can move ahead of the
    // leased task. Keep the current slot for a fresh click on cancellation.
    tasks.sort_by_key(|t| (t.recovery_state != AwaitingApproval, t.queued_at, t.id));
    let (active, rest) = tasks.split_at_mut(tasks.partition_point(|t| t.recovery_state == AwaitingApproval));
    for t in active {
        if let Some(first) =
            rest.iter().find(|other| other.unix_user == t.unix_user && matches!(other.recovery_state, Queued | ActionRequired))
            && first.queued_at <= t.queued_at
        {
            t.queued_at = first.queued_at - Duration::microseconds(1);
        }
    }
    let mut positions = BTreeMap::new();
    for t in tasks.iter_mut().filter(|t| matches!(t.recovery_state, Queued | ActionRequired | AwaitingApproval)) {
        let position = positions.entry(&t.unix_user).or_insert(0);
        *position += 1;
        if t.recovery_state != AwaitingApproval {
            let state = if *position == 1 { ActionRequired } else { Queued };
            if t.recovery_state != state {
                t.recovery_state = state;
                t.acknowledged_at = None;
            }
        }
        t.queue_position = Some(*position);
    }
}

pub(super) fn scope_gaps(t: &mut RecoveryTask) {
    t.coverage_gaps.retain(|g| g.unix_user == t.unix_user);
}

pub(super) fn personal(mut t: RecoveryTask) -> RecoveryTask {
    scope_gaps(&mut t);
    present(t)
}

pub(super) fn can_override(t: &RecoveryTask) -> bool {
    t.trigger == Trigger::QuotaExhaustedSwitch
        && (matches!(t.recovery_state, ActionRequired | Queued)
            || (t.recovery_state == Failed && t.failure_code != Some(FailureCode::AccountSuspended)))
}

pub(super) fn present(mut t: RecoveryTask) -> RecoveryTask {
    let actions: &[&str] = match t.recovery_state {
        Failed if t.actual_account_conflict_free => &["retry", "accept_actual_account"],
        Waiting => &["retry", "snooze"],
        Failed if t.failure_code == Some(FailureCode::AccountSuspended) && t.suspension_cleared_at.is_none() => {
            t.guidance = Some(
                "Account restricted. Resolve the provider restriction and have an operator clear the suspension before retrying.".into(),
            );
            &[]
        }
        Failed => &["retry"],
        AwaitingApproval => &["cancel_approval", "skip"],
        ActionRequired | Queued => &["prioritize", "skip", "snooze"],
        _ => &[],
    };
    t.actions = actions.iter().map(|s| (*s).into()).collect();
    if t.recovery_state == ActionRequired {
        t.actions.push("start".into());
    }
    if can_override(&t) {
        t.actions.push("override_account".into());
    }
    t
}

pub(super) fn check_lease(t: &RecoveryTask, id: Uuid) -> DResult<()> {
    if t.recovery_state != AwaitingApproval || t.lease_id != Some(id) {
        return Err(conflict("stale_approval", "approval lease is no longer active"));
    }
    Ok(())
}

pub(super) fn start(t: &mut RecoveryTask, now: DateTime<Utc>) -> DResult<()> {
    if t.recovery_state != ActionRequired {
        return Err(conflict("not_actionable", "task is not next for approval"));
    }
    transition(t, AwaitingApproval);
    t.lease_id = Some(Uuid::new_v4());
    t.lease_expires_at = Some(now + Duration::minutes(5));
    Ok(())
}

pub(super) fn verifying(t: &mut RecoveryTask) {
    transition(t, Verifying);
}
pub(super) fn cancel(t: &mut RecoveryTask) {
    transition(t, ActionRequired);
}

pub(super) fn action(t: &mut RecoveryTask, action: Action, pool: &Pool, first: DateTime<Utc>, now: DateTime<Utc>) -> DResult<&'static str> {
    let queued = matches!(t.recovery_state, Queued | ActionRequired);
    match action {
        Action::Prioritize {} if queued => {
            t.queued_at = first - Duration::microseconds(1);
            Ok("prioritized")
        }
        Action::Skip {} if queued || t.recovery_state == AwaitingApproval => {
            transition(t, Queued);
            t.queued_at = now;
            Ok("skipped")
        }
        Action::Snooze { resume_after } if queued || t.recovery_state == Waiting => {
            if resume_after <= now {
                return Err(invalid("invalid_snooze", "resume_after must be in the future"));
            }
            wait(t, WaitReason::Snoozed, Some(resume_after));
            Ok("snoozed")
        }
        Action::CancelApproval { lease_id } => {
            check_lease(t, lease_id)?;
            cancel(t);
            Ok("approval_cancelled")
        }
        Action::OverrideAccount { account_id } if can_override(t) => {
            if !pool.eligible(&account_id, t, now, false) {
                return Err(conflict("account_unavailable", "account is not eligible"));
            }
            if t.recovery_state == Failed {
                transition(t, Queued);
            }
            t.recommended_account_id = Some(account_id);
            Ok("account_overridden")
        }
        Action::Retry {}
            if matches!(t.recovery_state, Failed | Waiting)
                && (t.failure_code != Some(FailureCode::AccountSuspended) || t.suspension_cleared_at.is_some()) =>
        {
            transition(t, Queued);
            Ok("retried")
        }
        Action::AckNotification {} => {
            t.acknowledged_at = Some(now);
            Ok("notification_acknowledged")
        }
        _ => Err(conflict("invalid_recovery_action", "action not available in current recovery state")),
    }
}
