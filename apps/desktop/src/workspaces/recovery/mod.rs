mod bridge;
mod client;
mod inspection;
mod task;
#[cfg(test)]
pub(super) mod tests;

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use client::{Command, Personal};
use contracts::{
    Role,
    client::HubClient,
    providers::mask_email,
    recovery::{RecoveryState::*, *},
};
use dioxus::prelude::*;
use uuid::Uuid;

use crate::{components::Chip, state::Store};
pub(super) use inspection::{Inspector, Status, use_inspections};
use task::{TaskRow, confirmation};

fn identity(value: &str, mask: bool) -> String {
    if mask && value.contains('@') { mask_email(value) } else { value.to_owned() }
}

fn label(state: RecoveryState) -> &'static str {
    match state {
        Healthy => "Healthy",
        Queued => "Queued",
        ActionRequired => "Action required",
        AwaitingApproval => "Awaiting approval",
        Verifying => "Verifying",
        Authenticated => "Authenticated",
        Waiting => "Waiting",
        Failed => "Failed",
        Completed => "Completed",
        Skipped => "Skipped",
        Cancelled => "Cancelled",
        RecoveredAutomatically => "Recovered automatically",
    }
}

#[component]
pub(super) fn PersonalCard(notifications: bool) -> Element {
    let store = use_context::<Store>();
    let status = store.status.read();
    rsx! {
        if status.error.is_none() && let Some(s) = &status.data && s.principal.role == Role::Member {
            QueuePanel { key: "{s.principal.id}", member: true, notifications, mask: false }
        }
    }
}

#[derive(Default)]
struct Progress {
    completed: Vec<Uuid>,
    receipt: Option<RecoveryTask>,
}

impl Progress {
    fn confirm(&mut self, item: RecoveryTask) {
        if !self.completed.contains(&item.id) {
            self.completed.push(item.id);
            self.receipt = Some(item);
        }
    }
}

fn visible(row: &RecoveryTask, notifications: bool, now: DateTime<Utc>) -> bool {
    !notifications
        || matches!(row.recovery_state, AwaitingApproval | Verifying)
        || (row.acknowledged_at.is_none() && row.snooze_until.map_or(row.wait_reason != Some(WaitReason::Snoozed), |until| until <= now))
}

fn focused(tasks: &[RecoveryTask], notifications: bool, now: DateTime<Utc>) -> Option<&RecoveryTask> {
    tasks.iter().filter(|row| visible(row, notifications, now)).min_by_key(|i| match i.recovery_state {
        AwaitingApproval => 0,
        ActionRequired => 1,
        Failed if !i.actions.is_empty() => 2,
        Verifying => 3,
        Failed | Queued => 4,
        Waiting => 5,
        _ => 6,
    })
}

fn apply(decision: Decision, mut tasks: Signal<Vec<RecoveryTask>>, mut progress: Signal<Progress>) {
    let item = decision.task;
    let mut list = tasks.write();
    if item.recovery_state == Authenticated {
        list.retain(|row| row.id != item.id);
        progress.write().confirm(item);
    } else if let Some(row) = list.iter_mut().find(|row| row.id == item.id) {
        *row = item;
    }
    if let Some(next) = decision.next_actionable_task {
        list.retain(|row| row.id != next.id);
        list.insert(0, next);
    }
}

#[component]
pub(super) fn QueuePanel(member: bool, notifications: bool, mask: bool) -> Element {
    let hub = use_context::<HubClient>();
    let client = use_hook(|| try_consume_context::<Arc<Personal>>().or_else(|| Personal::session(member, hub).map(Arc::new)));
    let inspection_only = !member && client.is_none();
    let mut tasks = use_signal(Vec::<RecoveryTask>::new);
    let mut progress = use_signal(Progress::default);
    let mut failed_read = use_signal(|| false);
    let mut message = use_signal(|| None::<&'static str>);
    let mut busy = use_signal(|| false);
    let mut paused = use_signal(|| false);
    let mut epoch = use_signal(|| 0u64);
    let events = client.clone();
    use_future(move || {
        let client = events.clone();
        async move {
            let Some(client) = client else { return };
            client
                .watch(move |event| {
                    if let Some(item) = event.task {
                        if item.recovery_state == Authenticated {
                            // All other positions and reservations predate the handoff.
                            // Do not briefly offer Skip/Prioritize for a stale queue.
                            tasks.write().clear();
                            progress.write().confirm(item);
                        } else if item.recovery_state == Verifying
                            && let Some(row) = tasks.write().iter_mut().find(|row| row.id == item.id)
                        {
                            *row = item;
                        }
                    }
                    epoch += 1;
                })
                .await;
        }
    });
    let reader = client.clone();
    use_resource(move || {
        let revision = epoch();
        let client = reader.clone();
        async move {
            let Some(client) = client else { return };
            // A verification event invalidates the previous GET. Give its paired
            // completion event a chance to supply the receipt before the next GET.
            if tasks.peek().iter().any(|i| i.recovery_state == Verifying) {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            loop {
                let result = client.queue().await;
                if *epoch.peek() != revision {
                    return;
                }
                match result {
                    Ok(mut queue) => {
                        queue.tasks.retain(|row| {
                            if row.recovery_state == Authenticated {
                                progress.write().confirm(row.clone());
                                false
                            } else {
                                row.recovery_state != Healthy && row.closed_reason.is_none()
                            }
                        });
                        if *tasks.peek() != queue.tasks {
                            tasks.set(queue.tasks);
                        }
                        if *failed_read.peek() {
                            failed_read.set(false);
                        }
                    }
                    Err(error) => {
                        if matches!(error.status, Some(401 | 403 | 404)) {
                            tasks.write().clear();
                            progress.set(Progress::default());
                        }
                        failed_read.set(true);
                    }
                }
                let active = tasks.peek().iter().any(|i| matches!(i.recovery_state, AwaitingApproval | Verifying));
                tokio::time::sleep(Duration::from_secs(if active { 2 } else { 30 })).await;
            }
        }
    });
    let receipt_id = progress.read().receipt.as_ref().map(|i| i.id);
    use_resource(use_reactive((&receipt_id,), move |(id,)| async move {
        if id.is_some() {
            tokio::time::sleep(Duration::from_secs(6)).await;
            progress.write().receipt = None;
            if tasks.peek().is_empty() {
                progress.write().completed.clear();
            }
        }
    }));
    let send = use_callback(move |(item, action): (RecoveryTask, Command)| {
        let Some(client) = client.as_ref() else { return };
        if *busy.peek() || *failed_read.peek() {
            return;
        }
        if !tasks.peek().contains(&item) {
            message.set(Some("The queue changed. Review the account and workstation before continuing."));
            return;
        }
        busy.set(true);
        message.set(None);
        let client = Arc::clone(client);
        let start = action == Command::Start;
        spawn(async move {
            match client.submit(&item, action).await {
                Ok(response) => {
                    if start
                        && let Some(lease) = response.task.lease_id
                        && let Err(error) = client.launch(&response.task, lease).await
                    {
                        message.set(Some(error));
                        epoch += 1;
                        busy.set(false);
                        return;
                    }
                    apply(response, tasks, progress);
                }
                Err(error) => message.set(Some(error)),
            }
            epoch += 1;
            busy.set(false);
        });
    });
    let stop = use_callback(move |()| {
        paused.set(true);
        progress.set(Progress::default());
    });
    let rows = tasks.read();
    let progress = progress.read();
    let done = progress.completed.len();
    let count = rows.iter().filter(|i| !matches!(i.recovery_state, Waiting | Failed)).count() + done;
    let disabled = busy() || failed_read();
    let now = Utc::now();
    let focus = focused(&rows, notifications, now);
    rsx! {
        if inspection_only { inspection::OperatorQueue { mask } }
        if failed_read() || message().is_some() {
            div { class: "row", role: "alert",
                span { {message().unwrap_or("Can't refresh workstation sign-ins.")} }
                button { class: "btn secondary", onclick: move |_| { message.set(None); epoch += 1; }, "Refresh queue" }
            }
        }
        if let Some(item) = &progress.receipt {
            div { class: "row", role: "status", style: "overflow-wrap:anywhere; margin-bottom:12px",
                Chip { label: "Authenticated".to_string(), tone: Some("ok".into()) }
                span { {confirmation(item, mask)} }
                {task::meters(item.verified_account.as_ref())}
            }
        }
        if let Some(first) = focus {
            if paused() && !matches!(first.recovery_state, AwaitingApproval | Verifying) {
                button { class: "btn secondary", onclick: move |_| paused.set(false), "Resume workstation sign-in" }
            } else {
                section { class: "glass-card panel", style: "overflow-wrap:anywhere; min-width:0", aria_label: "Workstation sign-in",
                    div { class: "row",
                        h2 { if notifications { "Workstation sign-ins" } else { "Sign-in required" } }
                        if count > 1 && count > done { Chip { label: format!("{} of {count} workstations", done + 1), tone: Some("warn".into()) } }
                    }
                    for row in rows.iter().filter(|row| visible(row, notifications, now) && (notifications || row.id == first.id || row.recovery_state == Failed)) {
                        TaskRow { key: "{row.id}:{row.recovery_state}", item: row.clone(), mask, disabled, send,
                            notifications, chained: done > 0 && row.id == first.id }
                    }
                    if first.recovery_state == ActionRequired && done > 0 {
                        button { class: "btn ghost", style: "align-self:flex-start", disabled, onclick: move |_| stop.call(()), "Stop" }
                    }
                }
            }
        }
    }
}
