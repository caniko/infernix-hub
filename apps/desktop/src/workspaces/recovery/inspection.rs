//! The provider endpoint adds a read-only projection for operators. It is not
//! an authority to start a login for someone else's workstation.
use chrono::Utc;

use super::*;
use crate::{api::timed, format::fmt_dt};

fn status(s: &WorkstationPresence) -> String {
    let link = if s.reachable { "Reachable" } else { "Offline or stale" };
    format!("{link} · Keyring: {}", s.keyring_state.as_str())
}

fn summary(event: &RecoveryDomainEvent, mask: bool) -> String {
    let Some(t) = &event.task else { return event.event_type.replace('_', " ") };
    let mut text = match event.event_type.as_str() {
        "queued" | "action_required" if t.trigger_kind == Trigger::QuotaExhausted => "Quota exhaustion detected".into(),
        "account_overridden" => "Override chosen".into(),
        "account_mismatch" => {
            format!("Account mismatch: {}", identity(t.actual_signed_in_account.as_deref().unwrap_or("unknown"), mask))
        }
        "retried" => "Retry requested".into(),
        "authenticated" => "Verified sign-in".into(),
        "accepted_actual_account" => {
            format!("Kept verified account {}", identity(t.actual_signed_in_account.as_deref().unwrap_or("unknown"), mask))
        }
        "recovered_automatically" if t.trigger_kind == Trigger::QuotaExhausted => "Auto-resolved after quota recovery".into(),
        _ => event.event_type.replace('_', " "),
    };
    if let Some(account) = reservation(t) {
        text.push_str(&format!(" · Reserved {}", identity(account, mask)));
    } else if let Some(account) = &t.expected_account
        && t.closed_reason.as_deref() != Some("accepted_actual_account")
    {
        text.push_str(&format!(" · {}", identity(account, mask)));
    }
    text
}
#[derive(Default)]
struct Inventory {
    view: Option<OperatorRecovery>,
    failed: bool,
}
type Data = Signal<Inventory>;

pub(in crate::workspaces) fn use_inspections(enabled: bool) {
    let hub = use_context::<HubClient>();
    let mut data = use_context_provider(|| Signal::new(Inventory::default()));
    use_resource(use_reactive((&enabled,), move |(enabled,)| {
        let client = hub.clone();
        async move {
            if !enabled {
                data.set(Inventory::default());
                return;
            }
            loop {
                match timed(client.get::<OperatorRecovery>("/providers/antigravity/recovery")).await {
                    Ok(mut view) => {
                        view.history.sort_by_key(|row| row.event.event_id);
                        data.set(Inventory { view: Some(view), failed: false });
                    }
                    Err(_) => data.set(Inventory { failed: true, ..Default::default() }),
                }
                tokio::time::sleep(Duration::from_secs(15)).await;
            }
        }
    }));
}

fn reservation(t: &RecoveryTask) -> Option<&str> {
    t.recommended_account_id.as_deref().filter(|id| *id != t.current_account_id && t.closed_reason.is_none())
}

#[derive(Clone, Copy, PartialEq)]
enum Filter {
    All,
    Active,
    Held,
    Reserved,
}

#[component]
pub(super) fn OperatorQueue(mask: bool) -> Element {
    let data = use_context::<Data>();
    let inventory = data.read();
    let mut filter = use_signal(|| Filter::All);
    if inventory.failed {
        return rsx! { p { role: "alert", "Workstation assignments unavailable." } };
    }
    let Some(view) = &inventory.view else { return rsx! {} };
    let mut tasks: Vec<_> = view.tasks.iter().collect();
    let assigned = view.workstations.iter().filter(|s| s.last_known_account.is_some());
    let active = assigned.clone().filter(|s| s.reachable).count();
    let held = assigned.count() - active;
    let reserved = tasks.iter().filter(|t| reservation(t).is_some()).count();
    let needed = tasks.iter().filter(|t| t.recovery_state == ActionRequired).count();
    tasks.sort_by_key(|t| (&t.unix_user, t.queue_position.unwrap_or(i32::MAX), t.queued_at));
    rsx! {
        section { class: "glass-card panel", style: "overflow-wrap:anywhere;min-width:0",
            div { class: "row", style: "flex-wrap:wrap",
                h2 { "Sign-in queue" }
                Chip { label: format!("{needed} action required"), tone: Some(if needed > 0 { "warn" } else { "muted" }.into()) }
                span { "{tasks.len()} open · {active} active · {held} offline held · {reserved} reserved" }
            }
            if !tasks.is_empty() {
                p { class: "form-help", "Open Today or Notifications in your personal session to sign in." }
                for t in &tasks {
                    div { class: "row", key: "{t.id}", style: "flex-wrap:wrap",
                        strong { "{t.unix_user}@{t.host}" }
                        span { "{label(t.recovery_state)}" if let Some(pos) = t.queue_position { " #{pos}" } }
                        span { "{identity(&t.current_account_id, mask)}" if let Some(id) = reservation(t) { " → {identity(id, mask)}" } }
                    }
                }
            }
            details {
                summary { "Workstation assignments" }
                div { class: "filter-row", role: "group", aria_label: "Filter assignments",
                    for (mode, title) in [(Filter::All, "All"), (Filter::Active, "Active"), (Filter::Held, "Offline held"), (Filter::Reserved, "Reserved")] {
                        button { class: "filter-chip", aria_pressed: filter() == mode, onclick: move |_| filter.set(mode), "{title}" }
                    }
                }
                for station in &view.workstations {
                    if let Some(id) = &station.last_known_account
                        && (filter() == Filter::All || filter() == if station.reachable { Filter::Active } else { Filter::Held }) {
                        div { class: "stack", style: "padding-block:10px;border-top:1px solid var(--line-subtle)",
                            strong { "{station.unix_user}@{station.host} · {status(station)}" }
                            span { if !station.reachable { "Last known account held: " } else { "Active: " } "{identity(id, mask)}" }
                            {task::meters(view.accounts.iter().find(|a| a.account.account_id == *id).map(|a| &a.account))}
                        }
                    }
                }
                if matches!(filter(), Filter::All | Filter::Reserved) {
                    for t in &tasks {
                        if let Some(id) = reservation(t) {
                            div { class: "stack", style: "padding-block:10px;border-top:1px solid var(--line-subtle)",
                                strong { "{identity(id, mask)} reserved for {t.unix_user}@{t.host}" }
                                {task::meters(t.recommended_account.as_ref())}
                            }
                        }
                    }
                }
            }
        }
    }
}

fn columns(view: &OperatorAccount) -> Element {
    let reset = view.account.neon_quota;
    let reset = [reset.gemini_5h, reset.gemini_weekly]
        .into_iter()
        .flatten()
        .filter(|m| m.remaining_fraction <= 0.)
        .filter_map(|m| m.reset_time)
        .filter(|at| *at > Utc::now())
        .min();
    rsx! {
        {task::badges(view.auth_state,view.account.quota_state,view.recovery_state,reset.map(|at|format!("Reset {}",fmt_dt(at))))}
        if let Some(pos) = view.queue_position { span { "#{pos}" } }
    }
}

#[component]
pub(in crate::workspaces) fn Status(id: String) -> Element {
    let data = use_context::<Data>();
    let inventory = data.read();
    let Some(fleet) = &inventory.view else { return rsx! {} };
    let Some(view) = fleet.accounts.iter().find(|a| a.account.account_id == id) else { return rsx! {} };
    rsx! {
        {columns(view)}
        for t in fleet.tasks.iter().filter(|t|t.current_account_id==id) { span { class: "form-help", "{t.unix_user}@{t.host}" } }
    }
}

#[component]
pub(in crate::workspaces) fn Inspector(id: String, mask: bool) -> Element {
    let data = use_context::<Data>();
    let inventory = data.read();
    if inventory.failed {
        return rsx! { p { role: "alert", "Sign-in & recovery details unavailable." } };
    }
    let Some(fleet) = &inventory.view else { return rsx! {} };
    let Some(view) = fleet.accounts.iter().find(|a| a.account.account_id == id) else { return rsx! {} };
    let reserved = fleet.tasks.iter().find(|t| reservation(t) == Some(id.as_str()));
    let tasks = fleet.tasks.iter().filter(|t| t.current_account_id == id);
    let matched = if tasks.clone().any(|t| t.failure_code == Some(FailureCode::AccountMismatch)) {
        "Mismatch"
    } else if fleet.workstations.iter().any(|s| s.current_account.as_ref() == Some(&id) && s.auth_state == AuthState::Authenticated) {
        "Matched"
    } else {
        "Not reported"
    };
    let history = fleet.history.iter().map(|row| &row.event).filter(|e| e.account_id == id);
    let latest = view.last_verified_at.map(fmt_dt).unwrap_or_else(|| "Not verified".into());
    rsx! {
        section { class: "inspector-section stack", style: "overflow-wrap:anywhere", aria_label: "Sign-in & recovery",
            h3 { "Sign-in & recovery" }
            {columns(view)}
            if view.auth_state == AuthState::Suspended {
                p { "Excluded — Google or Antigravity has restricted this account. Resolve the restriction before retrying." }
            }
            for station in fleet.workstations.iter().filter(|s|s.last_known_account.as_ref()==Some(&id)) {
                div { "{status(station)} · " if !station.reachable { "last-known binding held for " } "{station.unix_user}@{station.host}"
                    if let Some(at) = station.last_seen_at { " · last seen {fmt_dt(at)}" }
                }
            }
            div { "Last verification: {latest}" }
            div { "Identity match: {matched}" }
            {task::meters(Some(&view.account))}
            if let Some(target) = tasks.clone().find_map(reservation) { div { "Suggested replacement: {identity(target, mask)}" } }
            if let Some(t) = reserved { div { "Reserved for {t.unix_user}@{t.host}" if let Some(pos) = t.queue_position { " · #{pos}" } } }
            for t in tasks {
                div { "{t.unix_user}@{t.host} · " {task::description(t, mask)} }
                {task::gaps(t, mask)}
            }
            details {
                summary { "Recovery history ({history.clone().count()})" }
                ol {
                    for event in history {
                        li { key: "{event.event_id}", "{fmt_dt(event.occurred_at)} · {summary(event,mask)}"
                            if let Some(host) = &event.host { " · {host}" }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn inventory(tasks: serde_json::Value, key: &str, history: serde_json::Value) -> Data {
        let view = serde_json::from_value(json!({
            "accounts":[{"account_id":"a","neon_quota":{"state":"exhausted",(key):{"remaining_fraction":0.0}},
                "auth_state":"authenticated","quota_state":"exhausted","recovery_state":"queued","queue_position":2,"last_verified_at":"2026-01-02T03:04:00Z"}],
            "workstations":[{"unix_user":"alice","host":"one","keyring_state":"unlocked","reachable":true,"last_known_account":"a","current_account":"a","auth_state":"authenticated"},
                {"unix_user":"alice","host":"offline","keyring_state":"unavailable","reachable":false,"last_known_account":"a","auth_state":"unknown"}],
            "tasks":tasks,"history":history
        })).unwrap();
        Signal::new(Inventory { view: Some(view), failed: false })
    }
    #[test]
    fn fleet_lists_every_open_reservation_and_preserves_offline_bindings() {
        fn app() -> Element {
            use_context_provider(|| {
                let task = |host, target, position| {
                    json!({
                        "id":Uuid::new_v4(), "provider_id":"antigravity", "host":host, "unix_user":"alice",
                        "trigger":"quota_exhausted_switch", "current_account_id":"a", "recommended_account_id":target,
                        "auth_state":"authenticated", "quota_state":"exhausted", "recovery_state":"queued",
                        "queue_position":position, "queued_at":"2026-01-02T03:04:00Z"
                    })
                };
                let first = task("one", "b", 2);
                let mut data = inventory(
                    json!([first, task("two", "c", 3)]),
                    "gemini_5h",
                    json!([{"actor":"collector","account_id":"a","provider_id":"antigravity","event_id":1,"occurred_at":"2026-01-02T03:04:00Z","event_type":"queued","task":first}]),
                );
                data.write().view.as_mut().unwrap().accounts[0].account.neon_quota.gemini_weekly =
                    Some(Measurement { remaining_fraction: 0.54, reset_time: None });
                data
            });
            rsx! { OperatorQueue { mask:false } Inspector { id:"a",mask:false } }
        }
        let output = format!("{:?}", VirtualDom::new(app).rebuild_to_vec());
        for label in [
            "2 open · 1 active · 1 offline held · 2 reserved",
            "alice@offline",
            "Last known account held:",
            "b reserved for alice@one",
            "c reserved for alice@two",
            "54% remaining",
            "Quota exhaustion detected · Reserved b",
        ] {
            assert!(output.contains(label), "missing {label}");
        }
        assert!(!output.contains("Continue with Google"));
    }

    #[test]
    fn zero_in_either_window_does_not_sign_out_a_verified_account() {
        for key in ["gemini_5h", "gemini_weekly"] {
            let mut dom = VirtualDom::new_with_props(
                |key: &'static str| {
                    use_context_provider(|| {
                        let task = super::super::tests::row("one", Queued, 2);
                        inventory(
                            json!([{ "id":task["id"],"provider_id":"antigravity","unix_user":"alice","host":"one","current_account_id":"a","recommended_account_id":"other","trigger_kind":"quota_exhausted","queued_at":"2026-01-02T03:03:00Z","recovery_state":"queued","auth_state":"authenticated","quota_state":"exhausted" }]),
                            key,
                            json!([
                                {"actor":"collector","event_id":1,"occurred_at":"2026-01-02T03:03:00Z","event_type":"queued","provider_id":"antigravity","account_id":"a"},
                                {"actor":"alice","event_id":2,"occurred_at":"2026-01-02T03:04:00Z","event_type":"prioritized","provider_id":"antigravity","account_id":"a"}
                            ]),
                        )
                    });
                    rsx! { Inspector { id: "a", mask:false } }
                },
                key,
            );
            let output = format!("{:?}", dom.rebuild_to_vec());
            for phrase in [
                "Quota: Exhausted",
                "Auth: Authenticated",
                "Reachable · Keyring: unlocked",
                "Identity match: Matched",
                "Recovery: Queued",
                "#2",
                "alice@one",
                "alice@offline",
                "last-known binding",
                "Suggested replacement: other",
                "Last verification: 2026-01-02",
                "prioritized",
            ] {
                assert!(output.contains(phrase), "missing {phrase} in {output}");
            }
            assert!(output.find(" · queued").unwrap() < output.find(" · prioritized").unwrap());
        }
    }
}
