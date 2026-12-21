use chrono::{Local, Utc};

use super::*;
use crate::format::fmt_dt;

fn expected(t: &RecoveryTask, mask: bool) -> String {
    identity(t.expected_account.as_ref().or(t.recommended_account_id.as_ref()).unwrap_or(&t.current_account_id), mask)
}

pub(super) fn confirmation(item: &RecoveryTask, mask: bool) -> String {
    let t = item;
    let account = if t.closed_reason.as_deref() == Some("accepted_actual_account") {
        t.actual_signed_in_account.as_deref().map(|name| identity(name, mask))
    } else {
        None
    }
    .unwrap_or_else(|| expected(t, mask));
    let mut text = format!("Signed in as {account} on {}", t.host);
    if let Some(percent) = item.verified_quota.weekly_remaining_percent {
        text.push_str(&format!(" · {percent:.0}% weekly remaining"));
    }
    if let Some(percent) = item.verified_quota.remaining_5h_percent {
        text.push_str(&format!(" · {percent:.0}% 5h remaining"));
    }
    text
}

pub(super) fn description(t: &RecoveryTask, mask: bool, quota: &QuotaSnapshot) -> String {
    let target = expected(t, mask);
    match t.recovery_state {
        Healthy => "Signed in, quota available".into(),
        Queued => t.queue_position.map_or_else(|| "Waiting in queue".into(), |position| format!("Queue position #{position}")),
        ActionRequired => match t.trigger {
            Trigger::CredentialReauth => format!("Session expired — reauthenticate {target}"),
            Trigger::QuotaExhaustedSwitch => {
                let mut text = format!("Quota exhausted — switch to {target}");
                if let Some(left) = quota.weekly_remaining_percent { text.push_str(&format!(" · {left:.0}% weekly remaining")); }
                if let Some(reset) = quota.weekly_reset_at { text.push_str(&format!(" · weekly reset {}", fmt_dt(reset))); }
                text
            }
        },
        AwaitingApproval => format!("Complete sign-in for {target} in your browser"),
        Verifying => "Checking signed-in Google account and Neon 5h/weekly quota…".into(),
        Authenticated => format!("Signed in as {target}"),
        Waiting => match t.wait_reason {
            Some(WaitReason::OfflineHost) => "PC offline".into(),
            Some(WaitReason::KeyringLocked) => "Desktop keyring locked".into(),
            Some(WaitReason::AllAccountsExhausted) => t.resume_after.map_or_else(|| "All accounts exhausted".into(), |at| format!("All accounts exhausted — earliest reset {}", fmt_dt(at))),
            Some(WaitReason::Snoozed) => t.resume_after.map_or_else(|| "Snoozed".into(), |at| format!("Snoozed until {}", fmt_dt(at))),
            None => "Waiting for workstation status".into(),
        },
        Failed => match t.failure_code {
            Some(FailureCode::AccountMismatch) => {
                let actual = identity(t.actual_signed_in_account.as_deref().unwrap_or("a different account"), mask);
                format!("Signed into {actual} instead of {target}")
            }
            Some(FailureCode::AccountSuspended) if t.suspension_cleared_at.is_none() =>
                "Excluded — Google or Antigravity has restricted this account. Resolve the restriction and ask an operator to clear the suspension before retrying.".into(),
            Some(FailureCode::AccountSuspended) => "Restriction cleared. Retry to verify the account.".into(),
            Some(FailureCode::ApprovalCancelled) => "Sign-in cancelled. Retry when you’re ready.".into(),
            Some(FailureCode::ApprovalExpired) => "Approval expired. Retry to request a new sign-in.".into(),
            Some(FailureCode::TransportFailed) => "Couldn't reach the workstation. Check its connection and retry.".into(),
            _ => "Couldn't verify the Google account or quota. Check the desktop session and retry.".into(),
        },
    }
}

pub(super) fn gaps(t: &RecoveryTask, mask: bool) -> Element {
    rsx! {
        if !t.coverage_gaps.is_empty() {
            div { role: "alert", style: "border-inline-start:3px solid var(--warn);padding-inline-start:10px",
                for gap in &t.coverage_gaps {
                    div {
                        "{gap.host} "
                        match gap.reason.as_str() {
                            "offline_host" => "is offline",
                            "stale_presence" => "has not checked in recently",
                            _ => "has not reported its account",
                        }
                        if let Some(id) = &gap.last_known_account { " (keeping last-known account {identity(id, mask)} reserved)" }
                    }
                }
                "Unchecked PCs could still hold another session."
            }
        }
    }
}

#[component]
pub(super) fn TaskRow(item: RecoveryTask, mask: bool, disabled: bool, send: Callback<(Uuid, Command)>) -> Element {
    let t = &item;
    let id = t.id;
    let state = t.recovery_state;
    let mismatch = state == Failed && t.failure_code == Some(FailureCode::AccountMismatch);
    let suspended = t.failure_code == Some(FailureCode::AccountSuspended) && t.suspension_cleared_at.is_none();
    let can = |action: &str| !suspended && t.actions.iter().any(|a| a == action);
    let reset = item.quota_reset_at;
    let mut choosing = use_signal(|| false);
    let mut snoozing = use_signal(|| false);
    let submit = move |command| send.call((id, command));
    rsx! {
        div { class: if state == Queued { "row" } else { "stack" },
            style: "min-width:0;gap:8px;overflow-wrap:anywhere",
            div { class: "row",
                strong { "{t.unix_user}@{t.host}" }
                Chip { label: label(state).to_string(), tone: Some(if state == Failed { "bad" } else { "muted" }.into()) }
            }
            div { role: "status", {description(t, mask, &item.recommended_quota)} }
            if state != Queued { {gaps(t, mask)} }
            if !matches!(state, Verifying | Healthy | Authenticated) && !suspended {
                div { class: "row",
                    if state == ActionRequired && can("start") {
                        button { class: "btn primary", id: "recovery-start", disabled: disabled || choosing() || snoozing(),
                            onclick: move |_| submit(Command::Start), "Continue with Google" }
                    }
                    if state == Queued && can("prioritize") {
                        button { class: "btn secondary", disabled, onclick: move |_| submit(Command::Prioritize), "Prioritize" }
                    }
                    if state == AwaitingApproval && let Some(lease) = t.lease_id && can("cancel_approval") {
                        button { class: "btn secondary", disabled, onclick: move |_| submit(Command::Cancel(lease)), "Cancel" }
                    }
                    if matches!(state, Waiting | Failed) && can("retry") {
                        button { class: "btn secondary", disabled, onclick: move |_| submit(Command::Retry),
                            if mismatch { "Retry with {expected(t, mask)}" } else { "Retry" } }
                    }
                    if mismatch && can("accept_actual_account") && item.actual_account_conflict_free
                        && t.actual_quota_valid_until.is_none_or(|at| at > Utc::now()) && let Some(actual) = &t.actual_signed_in_account {
                        button { class: "btn secondary", disabled, onclick: move |_| submit(Command::Keep), "Keep {identity(actual, mask)}" }
                    }
                    if matches!(state, ActionRequired | Failed) && can("override_account") {
                        button { class: "btn secondary", disabled, aria_expanded: choosing(), onclick: move |_| { choosing.toggle(); snoozing.set(false); }, "Change account" }
                    }
                    if matches!(state, ActionRequired | Queued) && can("skip") {
                        button { class: "btn secondary", disabled, onclick: move |_| submit(Command::Skip), "Skip" }
                    }
                    if matches!(state, ActionRequired | Waiting) && can("snooze") {
                        button { class: "btn secondary", disabled, aria_expanded: snoozing(), onclick: move |_| { snoozing.toggle(); choosing.set(false); }, "Snooze" }
                    }
                }
                if choosing() {
                    div { class: "row", role: "group", aria_label: "Replacement account",
                        if item.eligible_overrides.is_empty() {
                            span { "No other eligible accounts." }
                        }
                        for account in &item.eligible_overrides {
                            {
                                let value = account.clone();
                                rsx! { button { class: "btn secondary", disabled, key: "{account}",
                                    onclick: move |_| { choosing.set(false); submit(Command::Override(value.clone())); },
                                    "{identity(account, mask)}" } }
                            }
                        }
                    }
                }
                if snoozing() {
                    div { class: "row", role: "group", aria_label: "Snooze sign-in",
                        for (mode, caption) in Horizon::MENU {
                            button { class: "btn secondary", disabled: disabled || mode.deadline(Utc::now(), &Local, reset).is_none(),
                                onclick: move |_| {
                                    if let Some(at) = mode.deadline(Utc::now(), &Local, reset) { snoozing.set(false); submit(Command::Snooze(at)); }
                                }, "{caption}" }
                        }
                    }
                }
            }
        }
    }
}
