//! The provider endpoint adds a read-only projection for operators. It is not
//! an authority to start a login for someone else's workstation.
use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use contracts::providers::QuotaWindow;
use serde::Deserialize;

use super::*;
use crate::{api::timed, format::fmt_dt};

#[derive(Deserialize)]
struct Account {
    id: String,
    windows: Vec<QuotaWindow>,
    sign_in_recovery: Option<SignInRecovery>,
}

#[derive(Default)]
struct Inventory {
    accounts: BTreeMap<String, Account>,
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
                match timed(client.get::<Vec<Account>>("/providers/antigravity/accounts")).await {
                    Ok(rows) => {
                        let mut accounts = BTreeMap::new();
                        for mut row in rows {
                            if let Some(view) = &mut row.sign_in_recovery {
                                view.history.sort_by_key(|event| event.event_id);
                                accounts.insert(row.id.clone(), row);
                            }
                        }
                        data.set(Inventory { accounts, failed: false });
                    }
                    Err(_) => data.set(Inventory { failed: true, ..Default::default() }),
                }
                tokio::time::sleep(Duration::from_secs(15)).await;
            }
        }
    }));
}

#[component]
pub(super) fn OperatorQueue(mask: bool) -> Element {
    let data = use_context::<Data>();
    let inventory = data.read();
    let mut tasks: Vec<_> =
        inventory.accounts.values().filter_map(|row| row.sign_in_recovery.as_ref()).flat_map(|view| &view.open_tasks).collect();
    if tasks.is_empty() {
        return rsx! {};
    }
    tasks.sort_by_key(|t| (&t.unix_user, t.queue_position.unwrap_or(i32::MAX), t.queued_at));
    rsx! {
        section { class: "glass-card panel", style: "overflow-wrap:anywhere;min-width:0",
            h2 { "Sign-in queue" }
            p { class: "form-help", "Open Today or Notifications in your personal session to sign in." }
            table { style: "table-layout:fixed;width:100%;text-align:left",
                thead { tr { th { "Workstation" } th { "Recovery" } th { "Account" } } }
                tbody {
                    for t in tasks {
                        tr { key: "{t.id}",
                            td { "{t.unix_user}@{t.host}" }
                            td { "{label(t.recovery_state)}" if let Some(pos) = t.queue_position { " #{pos}" } }
                            td { "{identity(&t.current_account_id, mask)}"
                                if let Some(id) = &t.recommended_account_id { " → {identity(id, mask)}" }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn balances(windows: &[QuotaWindow]) -> impl Iterator<Item = (&'static str, Option<f64>, Option<DateTime<Utc>>)> {
    windows.iter().filter_map(|w| {
        let name = match w.window_key.as_str() {
            "gemini-5h" => "5h",
            "gemini-weekly" => "Weekly",
            _ => return None,
        };
        Some((name, w.remaining_percent.or_else(|| w.used_percent.map(|v| 100. - v)), w.resets_at))
    })
}

fn columns(view: &SignInRecovery) -> Element {
    let quota = match view.quota_state {
        QuotaState::Available => "Available",
        QuotaState::Exhausted => "Exhausted",
        QuotaState::Stale => "Stale",
        QuotaState::Unknown => "Unknown",
    };
    let auth = match view.auth_state {
        AuthState::Authenticated => "Signed in",
        AuthState::Expired => "Expired",
        AuthState::Suspended => "Suspended",
        AuthState::Unauthenticated => "Signed out",
        AuthState::Ambiguous => "Ambiguous",
        AuthState::Unknown => "Unknown",
    };
    let state = label(view.recovery_state);
    rsx! {
        span { class: "row form-help", style: "gap:2px 10px;overflow-wrap:anywhere",
            span { "Quota: {quota}" }
            span { "Auth: {auth}" }
            span { "Recovery: {state}" if let Some(pos) = view.queue_position { " #{pos}" } }
        }
    }
}

#[component]
pub(in crate::workspaces) fn Status(id: String) -> Element {
    let data = use_context::<Data>();
    let inventory = data.read();
    let Some(row) = inventory.accounts.get(&id) else { return rsx! {} };
    rsx! {
        if let Some(view) = &row.sign_in_recovery {
            {columns(view)}
            for t in &view.open_tasks { span { class: "form-help", "{t.unix_user}@{t.host}" } }
        }
    }
}

#[component]
pub(in crate::workspaces) fn Inspector(id: String, mask: bool) -> Element {
    let data = use_context::<Data>();
    let inventory = data.read();
    if inventory.failed {
        return rsx! { p { role: "alert", "Sign-in & recovery details unavailable." } };
    }
    let Some(row) = inventory.accounts.get(&id) else { return rsx! {} };
    let Some(view) = &row.sign_in_recovery else { return rsx! {} };
    let reserved = inventory
        .accounts
        .values()
        .filter_map(|a| a.sign_in_recovery.as_ref())
        .flat_map(|other| &other.open_tasks)
        .find(|t| t.recommended_account_id.as_ref() == Some(&id));
    let latest = view.last_verified_at.map(fmt_dt).unwrap_or_else(|| "Not verified".into());
    rsx! {
        section { class: "inspector-section stack", style: "overflow-wrap:anywhere", aria_label: "Sign-in & recovery",
            h3 { "Sign-in & recovery" }
            {columns(view)}
            if view.auth_state == AuthState::Suspended {
                p { "Excluded — Google or Antigravity has restricted this account. Resolve the restriction before retrying." }
            }
            for station in &view.active_workstations {
                div { if view.auth_state == AuthState::Authenticated { "Live sign-in: " } else { "Online: " } "{station.unix_user}@{station.host}" }
            }
            for station in &view.offline_held_workstations {
                div { "Offline · last-known binding held for {station.unix_user}@{station.host}"
                    if let Some(at) = station.last_seen_at { " · last seen {fmt_dt(at)}" }
                }
            }
            div { "Last verification: {latest}" }
            for (window, left, reset) in balances(&row.windows) {
                div { "{window}: " if let Some(left) = left { "{left:.0}% remaining" } else { "Not observed" }
                    if let Some(at) = reset { " · resets {fmt_dt(at)}" }
                }
            }
            if let Some(target) = &view.suggested_replacement { div { "Suggested replacement: {identity(target, mask)}" } }
            if let Some(t) = reserved { div { "Reserved for {t.unix_user}@{t.host}" } }
            for t in &view.open_tasks {
                div { "{t.unix_user}@{t.host} · " {task::description(t, mask, &t.recommended_quota)} }
                {task::gaps(t, mask)}
            }
            details {
                summary { "Recovery history ({view.history.len()})" }
                ol {
                    for event in &view.history {
                        li { key: "{event.event_id}", "{fmt_dt(event.occurred_at)} · {event.event_type.replace('_', \" \")}"
                            if let Some(host) = &event.host { " · {host}" }
                            if let Some(t) = &event.task && let Some(account) = &t.expected_account { " · {identity(account, mask)}" }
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

    #[test]
    fn operator_queue_includes_every_workstation_even_without_recent_history() {
        use super::super::tests::row;
        let mut dom = VirtualDom::new(|| {
            use_context_provider(|| {
                let mut second = row("two", Queued, 2);
                second["recommended_account_id"] = json!("third");
                let account = serde_json::from_value(json!({
                    "id":"main", "windows":[], "sign_in_recovery":{
                        "auth_state":"authenticated", "quota_state":"exhausted", "recovery_state":"action_required",
                        "active_workstations":[], "offline_held_workstations":[], "history":[],
                        "open_tasks":[row("one", ActionRequired, 1), second]
                    }
                }))
                .unwrap();
                Signal::new(Inventory { accounts: BTreeMap::from([("main".into(), account)]), failed: false })
            });
            rsx! { OperatorQueue { mask:false } }
        });
        let output = format!("{:?}", dom.rebuild_to_vec());
        for value in ["alice@one", "alice@two", "secondary", "third"] {
            assert!(output.contains(value), "{output}");
        }
    }

    #[test]
    fn older_proxy_zero_cannot_override_reconciled_recovery_state() {
        for key in ["gemini-5h", "gemini-weekly"] {
            let mut dom = VirtualDom::new_with_props(
                |key: &'static str| {
                    use_context_provider(|| {
                        let account: Account = serde_json::from_value(json!({
                        "id":"a", "windows":[{"window_key":key,"label":"Neon","remaining_percent":0}],
                        "sign_in_recovery":{
                            "auth_state":"authenticated", "quota_state":"available", "recovery_state":"queued", "queue_position":2,
                            "last_verified_at":"2026-01-02T03:04:00Z",
                            "open_tasks":[],
                            "active_workstations":[{"unix_user":"alice","host":"one"}],
                            "offline_held_workstations":[{"unix_user":"alice","host":"two"}],
                            "suggested_replacement":"other", "history":[
                                {"event_id":1,"occurred_at":"2026-01-02T03:03:00Z","event_type":"queued","provider_id":"antigravity","account_id":"a"},
                                {"event_id":2,"occurred_at":"2026-01-02T03:04:00Z","event_type":"prioritized","provider_id":"antigravity","account_id":"a"}
                            ]
                        }
                    })).unwrap();
                        Signal::new(Inventory { accounts: BTreeMap::from([("a".into(), account)]), failed: false })
                    });
                    rsx! { Inspector { id: "a", mask:false } }
                },
                key,
            );
            let output = format!("{:?}", dom.rebuild_to_vec());
            for phrase in [
                "Quota: Available",
                "Auth: Signed in",
                "Recovery: Queued",
                "#2",
                "alice@one",
                "alice@two",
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
