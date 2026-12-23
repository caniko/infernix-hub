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

pub(super) fn close(t: &mut RecoveryTask, state: RecoveryState, now: DateTime<Utc>) {
    transition(t, state);
    t.snooze_until = None;
    t.closed_at = Some(now);
    t.closed_reason = Some(if state == Authenticated { Completed } else { state }.as_str().into());
}

fn wait(t: &mut RecoveryTask, reason: WaitReason, until: Option<DateTime<Utc>>) {
    transition(t, Waiting);
    t.wait_reason = Some(reason);
    t.resume_after = until;
    t.recommended_account_id = None;
    t.expected_account = None;
    t.explicit_target = false;
}

fn trigger(auth: AuthState, quota: QuotaState) -> Option<Trigger> {
    match auth {
        AuthState::Suspended => Some(Trigger::AccountSuspended),
        AuthState::Unauthenticated | AuthState::Expired => Some(Trigger::AuthExpired),
        AuthState::Authenticated | AuthState::Unknown if quota == QuotaState::Exhausted => Some(Trigger::QuotaExhausted),
        _ => None,
    }
}

fn replacement(t: &RecoveryTask) -> bool {
    t.trigger_kind != Trigger::AuthExpired || t.quota_state == QuotaState::Exhausted
}

fn new_task(provider: &str, station: &Station, current: &str, cause: Trigger, now: DateTime<Utc>) -> RecoveryTask {
    RecoveryTask {
        id: Uuid::new_v4(),
        provider_id: provider.into(),
        host: station.host.clone(),
        unix_user: station.unix_user.clone(),
        current_account_id: current.into(),
        trigger_kind: cause,
        explicit_target: false,
        current_account: None,
        recommended_account: None,
        verified_account: None,
        verified_at: None,
        eligible_overrides: Vec::new(),
        can_accept_actual_account: false,
        actual_account_conflict_reason: None,
        snooze_until: None,
        closed_at: None,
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
    }
}

fn revalidate(t: &mut RecoveryTask, pool: &Pool, s: &Station, now: DateTime<Utc>) {
    t.coverage_gaps = pool.stations.iter().filter_map(|s| s.gap(now)).collect();
    let muted = t.snooze_until.is_some_and(|at| at > now);
    let waking = !muted && t.snooze_until.take().is_some();
    if t.failure_code == Some(FailureCode::AccountSuspended) {
        // Only operator clearance followed by an explicit retry can unlock it.
        return;
    }
    let Some(observed) = s.last_known_account.as_ref().and_then(|id| pool.accounts.get(id)).filter(|a| a.assigned_to(&t.unix_user)) else {
        fail(t, FailureCode::VerificationFailed);
        return;
    };
    let changed = observed.id != t.current_account_id;
    let leased = t.recovery_state == AwaitingApproval && t.lease_expires_at.is_some_and(|at| at > now);
    if leased && changed && t.recommended_account_id.as_ref() != Some(&observed.id) {
        t.actual_signed_in_account = Some(observed.id.clone());
        t.actual_quota_valid_until = None;
    }
    // A native heartbeat may race /complete. A different login never consents
    // to a mismatch, even after retry or a Hub restart.
    let wrong = changed && t.actual_signed_in_account.as_ref() == Some(&observed.id);
    let current = if wrong || (changed && leased) {
        let Some(original) = pool.accounts.get(&t.current_account_id) else {
            fail(t, FailureCode::VerificationFailed);
            return;
        };
        original
    } else {
        observed
    };
    if !(wrong || changed && leased) {
        t.auth_state = s.auth(current);
    }
    t.quota_state = current.quota(now);
    let target_suspended = t.recommended_account_id.as_ref().is_some_and(|id| pool.accounts.get(id).is_some_and(|a| a.suspended));
    if (target_suspended && (t.explicit_target || leased)) || (leased && current.suspended && t.recommended_account_id.is_none()) {
        fail(t, FailureCode::AccountSuspended);
        return;
    }
    let mismatch = t.failure_code == Some(FailureCode::AccountMismatch);
    let disproved = mismatch
        && !wrong
        && s.auth_state == AuthState::Authenticated
        && s.last_seen_at.is_some_and(|seen| t.verified_at.is_none_or(|v| seen > v));
    if disproved {
        t.actual_signed_in_account = None;
        t.actual_quota_valid_until = None;
    }
    let restored = t.quota_state == QuotaState::Available;
    let keep_lease = leased && (changed || t.recommended_account_id.is_none());
    if !keep_lease && !wrong && restored && t.auth_state == AuthState::Authenticated && (!mismatch || disproved) {
        t.recommended_account_id = None;
        t.verified_account = Some(current.snapshot(now));
        t.verified_at = s.last_verified_at;
        close(t, RecoveredAutomatically, now);
        return;
    }
    if s.offline(now) {
        wait(t, WaitReason::OfflineHost, None);
        return;
    }
    if s.keyring_state != Keyring::Unlocked {
        wait(t, WaitReason::KeyringLocked, None);
        return;
    }
    if t.recovery_state == Failed && (!waking || (mismatch && !disproved)) {
        if t.recommended_account_id.as_ref().is_some_and(|id| pool.conflict(id, t, now, false).is_some()) {
            t.recommended_account_id = None;
        }
        return;
    }
    if muted {
        wait(t, WaitReason::Snoozed, t.snooze_until);
        return;
    }
    if (!current.suspended && !current.usable(&t.unix_user)) || t.auth_state == AuthState::Ambiguous {
        fail(t, FailureCode::VerificationFailed);
        return;
    }
    let target_id = t.recommended_account_id.as_deref().unwrap_or(&t.current_account_id);
    let expected_unchanged = pool.accounts.get(target_id).is_some_and(|a| t.expected_account.as_deref() == Some(a.login()));
    if leased
        && expected_unchanged
        && t.recommended_account_id
            .as_ref()
            .map_or_else(|| t.quota_state != QuotaState::Exhausted, |id| pool.conflict(id, t, now, true).is_none())
    {
        return;
    }
    if matches!(t.recovery_state, AwaitingApproval | Waiting | Failed) {
        transition(t, Queued);
    }
    if !wrong {
        if let Some(cause) = trigger(t.auth_state, t.quota_state) {
            if cause != t.trigger_kind || t.current_account_id != current.id {
                t.trigger_kind = cause;
                t.current_account_id.clone_from(&current.id);
                t.recommended_account_id = None;
                t.explicit_target = false;
                transition(t, Queued);
            }
        } else {
            // Passing a reset timestamp alone cannot prove restored quota.
            if t.recovery_state != Verifying {
                verifying(t);
                t.recommended_account_id = None;
                t.expected_account = None;
                t.resume_after = Some(now + Duration::minutes(5));
            } else if t.resume_after.is_some_and(|at| at <= now) {
                fail(t, FailureCode::VerificationFailed);
            }
            return;
        }
    }
    if t.recovery_state == Verifying {
        transition(t, Queued);
    }
    if !replacement(t) {
        t.recommended_account_id = None;
        t.explicit_target = false;
        t.expected_account = Some(current.login().to_owned());
    } else if t.recommended_account_id.as_ref().is_some_and(|id| pool.conflict(id, t, now, false).is_some()) {
        t.recommended_account_id = None;
        t.explicit_target = false;
    }
}

// A verified native login is in use before the user consents to binding it.
// An unknown login string is not an inventory hold.
pub(super) fn held_accounts(task: &RecoveryTask) -> impl Iterator<Item = &str> {
    let actual = task.actual_signed_in_account.as_deref().filter(|id| task.verified_account.as_ref().is_some_and(|a| a.account_id == *id));
    task.recommended_account_id.as_deref().into_iter().chain(actual)
}

pub(super) fn reconcile(tasks: &mut Vec<RecoveryTask>, provider: &str, pool: &Pool, now: DateTime<Utc>) {
    // Two passes: retire stale claims before selecting any new targets. Existing
    // valid claims (including overrides) win over recomputing a better rank.
    for s in &pool.stations {
        if let Some(t) = tasks.iter_mut().find(|t| t.provider_id == provider && s.matches(t)) {
            if t.closed_reason.is_some() {
                continue;
            }
            revalidate(t, pool, s, now);
        } else if let Some(a) = s.last_known_account.as_ref().and_then(|id| pool.accounts.get(id))
            && let Some(cause) = trigger(s.auth(a), a.quota(now))
            && (a.usable(&s.unix_user) || (a.suspended && a.assigned_to(&s.unix_user)))
            && s.dismissed_at.is_none_or(|at| s.last_seen_at.is_some_and(|seen| seen > at))
        {
            let mut t = new_task(provider, s, &a.id, cause, now);
            revalidate(&mut t, pool, s, now);
            tasks.push(t);
        }
    }
    tasks.sort_by(|a, b| (a.queued_at, &a.host, a.id).cmp(&(b.queued_at, &b.host, b.id)));
    let mut held: BTreeSet<_> = tasks
        .iter()
        .filter(|t| t.provider_id == provider && t.closed_reason.is_none())
        .flat_map(held_accounts)
        .map(str::to_owned)
        .collect();
    for t in tasks.iter_mut().filter(|t| t.provider_id == provider && replacement(t) && matches!(t.recovery_state, Queued | ActionRequired))
    {
        if t.recommended_account_id.is_none() {
            let best = pool.candidates(t, now, |id| !held.contains(id)).min_by(super::inventory::Candidate::compare);
            let Some(account) = best.map(|candidate| candidate.account) else {
                wait(t, WaitReason::AllAccountsExhausted, pool.earliest_reset(&t.unix_user, now));
                continue;
            };
            held.insert(account.id.clone());
            t.recommended_account_id = Some(account.id.clone());
        }
        t.expected_account = t.recommended_account_id.as_ref().and_then(|id| pool.accounts.get(id)).map(|a| a.login().to_owned());
    }
    // Snoozing mutes prompts, not the underlying wait or its reset deadline.
    for t in tasks.iter_mut().filter(|t| t.provider_id == provider && t.wait_reason == Some(WaitReason::Snoozed) && replacement(t)) {
        if pool.candidates(t, now, |id| !held.contains(id)).next().is_none() {
            wait(t, WaitReason::AllAccountsExhausted, pool.earliest_reset(&t.unix_user, now));
        }
    }
}

pub(super) fn positions(tasks: &mut [RecoveryTask]) {
    // A returning workstation or a priority change can move ahead of the
    // leased task. Keep the current slot for a fresh click on cancellation.
    tasks.sort_by(|a, b| {
        (a.recovery_state != AwaitingApproval, a.queued_at, &a.host, a.id).cmp(&(
            b.recovery_state != AwaitingApproval,
            b.queued_at,
            &b.host,
            b.id,
        ))
    });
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

fn can_override(t: &RecoveryTask) -> bool {
    replacement(t) && matches!(t.recovery_state, ActionRequired | Queued | Failed)
}

pub(super) fn present(mut t: RecoveryTask) -> RecoveryTask {
    let actions: &[&str] = match t.recovery_state {
        Failed if t.failure_code == Some(FailureCode::AccountMismatch) && t.can_accept_actual_account => {
            &["retry", "accept_actual_account", "snooze"]
        }
        Failed if t.failure_code == Some(FailureCode::AccountSuspended) && t.suspension_cleared_at.is_none() => {
            t.guidance = Some(
                "Account restricted. Resolve the provider restriction and have an operator clear the suspension before retrying.".into(),
            );
            &["snooze"]
        }
        Failed => &["retry", "snooze"],
        Waiting => &["retry", "snooze"],
        AwaitingApproval => &["cancel_approval"],
        ActionRequired | Queued => &["prioritize", "skip", "snooze"],
        _ => &[],
    };
    t.actions = actions.iter().map(|s| (*s).into()).collect();
    if matches!(t.recovery_state, ActionRequired | Queued | Waiting | Failed) {
        t.actions.push("cancel".into());
    }
    if t.recovery_state == ActionRequired {
        t.actions.push("start".into());
    }
    if can_override(&t) && !t.eligible_overrides.is_empty() {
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
        Action::Skip {} if queued => {
            close(t, Skipped, now);
            Ok("skipped")
        }
        Action::Cancel {} if queued || matches!(t.recovery_state, Waiting | Failed) => {
            close(t, Cancelled, now);
            Ok("cancelled")
        }
        Action::Snooze { preset, resume_after } if queued || matches!(t.recovery_state, Waiting | Failed) => {
            let until = match (preset, resume_after) {
                (Some(mode), None) => {
                    let reset = pool
                        .accounts
                        .get(&t.current_account_id)
                        .and_then(|a| a.exhausted_resets(now).min())
                        .or_else(|| pool.earliest_reset(&t.unix_user, now));
                    mode.deadline(now, &chrono::Local, reset).ok_or_else(|| invalid("invalid_snooze", "no upcoming deadline"))?
                }
                (None, Some(at)) if at > now => at,
                _ => return Err(invalid("invalid_snooze", "provide one preset or a future resume_after")),
            };
            t.snooze_until = Some(until);
            if queued {
                wait(t, WaitReason::Snoozed, Some(until));
            }
            Ok("snoozed")
        }
        Action::CancelApproval { lease_id } => {
            check_lease(t, lease_id)?;
            cancel(t);
            Ok("approval_cancelled")
        }
        Action::OverrideAccount { account_id } if can_override(t) => {
            if pool.conflict(&account_id, t, now, false).is_some() {
                return Err(conflict("account_unavailable", "account is not eligible"));
            }
            if t.recovery_state == Failed {
                t.snooze_until = None;
                t.actual_quota_valid_until = None;
                transition(t, Queued);
            }
            t.recommended_account_id = Some(account_id);
            t.explicit_target = true;
            Ok("account_overridden")
        }
        Action::Retry {}
            if matches!(t.recovery_state, Failed | Waiting)
                && (t.failure_code != Some(FailureCode::AccountSuspended) || t.suspension_cleared_at.is_some()) =>
        {
            t.snooze_until = None;
            // Retry revokes consent, not the last observed login. Keep that
            // identity out of other workstations' choices until a new receipt.
            if t.actual_signed_in_account.is_none() {
                t.verified_account = None;
                t.verified_at = None;
            }
            t.actual_quota_valid_until = None;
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
