use chrono::{Local, Utc};

use super::*;
use crate::format::fmt_dt;

fn expected(t: &RecoveryTask, mask: bool) -> String {
    identity(t.expected_account.as_ref().or(t.recommended_account_id.as_ref()).unwrap_or(&t.current_account_id), mask)
}

pub(super) fn badges(auth: AuthState, quota: QuotaState, state: RecoveryState, reset: Option<String>) -> Element {
    let auth = match auth {
        AuthState::Authenticated => "Authenticated",
        AuthState::Expired => "Expired",
        AuthState::Suspended => "Suspended",
        AuthState::Unauthenticated => "Signed out",
        AuthState::Ambiguous => "Ambiguous",
        AuthState::Unknown => "Unknown",
    };
    let balance = match quota {
        QuotaState::Available => "Available",
        QuotaState::Exhausted => "Exhausted",
        QuotaState::Stale => "Stale",
        QuotaState::Unknown => "Unknown",
    };
    rsx! {
        div { class: "row", style: "flex-wrap:wrap;gap:6px",
            Chip { label: format!("Auth: {auth}"), tone: Some("muted".into()) }
            Chip { label: format!("Quota: {balance}"), tone: Some(if quota == QuotaState::Exhausted { "warn" } else { "muted" }.into()) }
            if let Some(text) = reset { span { class: "form-help", "{text}" } }
            Chip { label: format!("Recovery: {}", label(state)), tone: Some(match state {
                Failed => "bad", ActionRequired => "warn", Healthy | Authenticated => "ok", _ => "muted"
            }.into()) }
        }
    }
}

pub(super) fn meters(account: Option<&TaskAccount>) -> Element {
    let q = account.map(|a| a.neon_quota);
    let windows = [("gemini-5h", q.and_then(|q| q.gemini_5h)), ("gemini-weekly", q.and_then(|q| q.gemini_weekly))]
        .map(|(name, m)| (name, m.map(|m| m.remaining_fraction * 100.), m.and_then(|m| m.reset_time)));
    rsx! {
        div { style: "display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,14rem),1fr));gap:10px",
            for (name, left, reset) in windows {
                div { class: "stack", style: "gap:3px;min-width:0",
                    span { "{name} · " if let Some(p) = left { "{p:.0}% remaining" } else { "Quota not reported" } }
                    if let Some(p) = left { meter { aria_label: "{name} remaining", min: "0", max: "100", value: "{p}", style: "width:100%" } }
                    span { class: "form-help", if let Some(at) = reset { "Resets {fmt_dt(at)}" } else { "Reset not reported" } }
                }
            }
        }
    }
}

pub(super) fn confirmation(t: &RecoveryTask, mask: bool) -> String {
    let account = t.actual_signed_in_account.as_deref().map(|name| identity(name, mask)).unwrap_or_else(|| expected(t, mask));
    format!("Signed in as {account} on {}@{}", t.unix_user, t.host)
}

pub(super) fn description(t: &RecoveryTask, mask: bool) -> String {
    let target = expected(t, mask);
    let current = identity(&t.current_account_id, mask);
    match t.recovery_state {
        Healthy => "Signed in, quota available".into(),
        Queued => t.queue_position.map_or_else(|| "Waiting in queue".into(), |position| format!("Queue position #{position}")),
        ActionRequired => match t.trigger_kind {
            Trigger::AuthExpired => format!("Session expired on {current}. Sign in again as {target}."),
            Trigger::QuotaExhausted => format!("Quota exhausted on {current}. Recommended replacement: {target}"),
            Trigger::AccountSuspended => format!("{current} is suspended and excluded. Recommended replacement: {target}"),
        },
        AwaitingApproval => format!("Complete Google sign-in in your browser for {target} on {}@{}", t.unix_user, t.host),
        Verifying => "Verifying signed-in Google account and Neon quota...".into(),
        Authenticated => format!("Signed in as {target}"),
        Waiting => match t.wait_reason {
            Some(WaitReason::OfflineHost) => "PC offline".into(),
            Some(WaitReason::KeyringLocked) => format!("Desktop keyring locked — unlock desktop session on {}", t.host),
            Some(WaitReason::AllAccountsExhausted) => t.resume_after.map_or_else(
                || "All eligible accounts exhausted".into(),
                |at| format!("All eligible accounts exhausted — earliest reset at {}", fmt_dt(at)),
            ),
            Some(WaitReason::Snoozed) => t.resume_after.map_or_else(|| "Snoozed".into(), |at| format!("Snoozed until {}", fmt_dt(at))),
            None => "Waiting for workstation status".into(),
        },
        Failed => match t.failure_code {
            Some(FailureCode::AccountMismatch) => {
                let actual = identity(t.actual_signed_in_account.as_deref().unwrap_or("a different account"), mask);
                format!("Signed into {actual}, expected {target}.")
            }
            Some(FailureCode::AccountSuspended) if t.suspension_cleared_at.is_none() => {
                "Google or Antigravity has restricted this account. Resolve the restriction before retrying.".into()
            }
            Some(FailureCode::AccountSuspended) => "Restriction cleared. Retry to verify the account.".into(),
            Some(FailureCode::ApprovalCancelled) => "Sign-in cancelled. Retry when you’re ready.".into(),
            Some(FailureCode::ApprovalExpired) => "Approval timed out. Retry and complete Google sign-in in your browser.".into(),
            Some(FailureCode::TransportFailed) => {
                "Sign-in bridge unavailable. Check the desktop session and workstation connection, then retry.".into()
            }
            _ => "Couldn't verify the Google account or quota. Check the desktop session and retry.".into(),
        },
        Completed | RecoveredAutomatically | Cancelled | Skipped => label(t.recovery_state).into(),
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
                            "stale_presence" => "has not reported recently",
                            _ => "has not reported its account",
                        }
                        if let Some(id) = &gap.last_known_account { "; last known account {identity(id, mask)} is held out of recommendations" }
                        else { " — coverage not fully verified" }
                    }
                }
            }
        }
    }
}

#[component]
pub(super) fn TaskRow(
    item: RecoveryTask,
    mask: bool,
    disabled: bool,
    send: Callback<(RecoveryTask, Command)>,
    notifications: bool,
    chained: bool,
) -> Element {
    let t = &item;
    let state = t.recovery_state;
    let mismatch = state == Failed && t.failure_code == Some(FailureCode::AccountMismatch);
    let suspended = t.failure_code == Some(FailureCode::AccountSuspended) && t.suspension_cleared_at.is_none();
    let can = |action: &str| t.actions.iter().any(|a| a == action);
    let reset = t.reset(Utc::now());
    let mut choosing = use_signal(|| false);
    let mut snoozing = use_signal(|| false);
    let shown = item.clone();
    let submit = use_callback(move |command| send.call((shown.clone(), command)));
    let compact = chained && state == ActionRequired;
    rsx! {
        div { class: "stack", style: "min-width:0;gap:8px;overflow-wrap:anywhere;padding-block:10px;border-top:1px solid var(--line-subtle)",
            strong { "{t.unix_user}@{t.host}" }
            {badges(t.auth_state, t.quota_state, state, reset.map(|at| format!("Reset {}", fmt_dt(at))))}
            div { role: "status", {description(t, mask)} }
            if state == ActionRequired { {meters(t.recommended_account.as_ref().or(t.current_account.as_ref()))} }
            if state == Authenticated { {meters(t.verified_account.as_ref())} }
            if matches!(state, ActionRequired | Failed) { {gaps(t, mask)} }
            if matches!(state, AwaitingApproval | Verifying) {
                progress { aria_label: "Sign-in progress" }
                if state == AwaitingApproval && let Some(at) = t.lease_expires_at { span { "Approval expires {fmt_dt(at)}" } }
            }
            if suspended { Chip { label: "Excluded".to_string(), tone: Some("bad".into()) } }
            if !matches!(state, Verifying | Healthy | Authenticated) {
                div { class: "row", style: "flex-wrap:wrap",
                    if state == ActionRequired && can("start") {
                        button { class: "btn primary", disabled: disabled || choosing() || snoozing(),
                            onclick: move |_| submit.call(Command::Start), "Continue with Google" }
                    }
                    if state == Queued && can("prioritize") {
                        button { class: "btn secondary", disabled, onclick: move |_| submit.call(Command::Prioritize), "Prioritize" }
                    }
                    if state == AwaitingApproval && let Some(lease) = t.lease_id && can("cancel_approval") {
                            button { class: "btn secondary", disabled, onclick: move |_| submit.call(Command::Cancel(lease)), "Cancel" }
                    }
                    if matches!(state, Waiting | Failed) && !suspended && can("retry") {
                        button { class: "btn secondary", disabled, onclick: move |_| submit.call(Command::Retry),
                            if mismatch { "Retry as {expected(t, mask)}" } else { "Retry" } }
                    }
                    if mismatch {
                        if t.can_accept_actual_account && can("accept_actual_account")
                            && t.actual_quota_valid_until.is_some_and(|at| at > Utc::now())
                            && let (Some(actual), Some(at)) = (&t.actual_signed_in_account, t.verified_at) {
                            {
                                let id = actual.clone();
                                rsx! { button { class: "btn secondary", disabled, onclick: move |_| submit.call(Command::Keep(id.clone(), at)), "Keep {identity(actual, mask)}" } }
                            }
                        } else {
                            span { class: "form-help", "Cannot keep this account: " {t.actual_account_conflict_reason.map_or_else(|| "Eligibility not verified.".into(), |reason| reason.as_str().replace('_', " "))} }
                        }
                    }
                    if !compact && can("override_account") {
                        button { class: "btn secondary", disabled, aria_expanded: choosing(), onclick: move |_| { choosing.toggle(); snoozing.set(false); }, "Change account" }
                    }
                    if matches!(state, ActionRequired | Queued) && can("skip") {
                        button { class: "btn secondary", disabled, onclick: move |_| submit.call(Command::Skip), "Skip" }
                    }
                    if !compact && can("snooze") {
                        button { class: "btn secondary", disabled, aria_expanded: snoozing(), onclick: move |_| { snoozing.toggle(); choosing.set(false); }, "Snooze" }
                    }
                    if notifications && !compact && state != AwaitingApproval && t.acknowledged_at.is_none() {
                        button { class: "btn ghost", disabled, onclick: move |_| submit.call(Command::Acknowledge), "Acknowledge" }
                    }
                }
                if choosing() {
                    div { class: "stack", role: "group", aria_label: "Replacement account",
                        if item.eligible_overrides.is_empty() { span { "No other eligible accounts." } }
                        for candidate in &item.eligible_overrides {
                            {
                                let id = &candidate.account_id;
                                let value = id.clone();
                                rsx! { div { key: "{id}", class: "stack",
                                    button { class: "btn secondary", disabled,
                                        onclick: move |_| { choosing.set(false); submit.call(Command::Override(value.clone())); },
                                        "{identity(id, mask)}" }
                                    {meters(Some(candidate))}
                                } }
                            }
                        }
                    }
                }
                if snoozing() {
                    div { class: "row", role: "group", aria_label: "Snooze sign-in", style: "flex-wrap:wrap",
                        for (preset, caption) in SnoozePreset::MENU {
                            button { class: "btn secondary", disabled: disabled || preset.deadline(Utc::now(), &Local, reset).is_none(),
                                onclick: move |_| {
                                    if let Some(at) = preset.deadline(Utc::now(), &Local, reset) { snoozing.set(false); submit.call(Command::Snooze(at)); }
                                }, "{caption}" }
                        }
                    }
                }
            }
        }
    }
}
