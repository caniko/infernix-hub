use chrono::{DateTime, Utc};
pub use contracts::recovery::Horizon;
use contracts::recovery::{FailureCode, RecoveryState::*, RecoveryTask, Trigger, WaitReason};
use serde::Deserialize;
use uuid::Uuid;

#[derive(Deserialize)]
pub struct Queue {
    pub tasks: Vec<RecoveryTask>,
}

#[derive(Debug, Default, PartialEq, Eq, Clone)]
pub struct Badge {
    pub pending: usize,
    pub muted: usize,
    pub urgent: bool,
    pub snoozable: Vec<(Uuid, String)>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Toast {
    pub title: String,
    pub body: String,
    pub ids: Vec<Uuid>,
}

fn intervention(t: &RecoveryTask) -> bool {
    match t.recovery_state {
        ActionRequired => true,
        Failed => {
            matches!(t.failure_code, Some(FailureCode::AccountMismatch | FailureCode::AccountSuspended))
                || t.actions.iter().any(|a| a == "retry" || a == "accept_actual_account")
        }
        _ => false,
    }
}

fn detail(t: &RecoveryTask) -> String {
    if t.recovery_state == Failed {
        return match t.failure_code {
            Some(FailureCode::AccountMismatch) => "Wrong account selected. Review the signed-in account.",
            Some(FailureCode::AccountSuspended) => "Account restricted. Review the restriction before retrying.",
            _ => "Sign-in failed. Review the next step.",
        }
        .into();
    }
    match (&t.trigger, &t.recommended_account_id) {
        (Trigger::QuotaExhaustedSwitch, Some(account)) => format!("Switch to {account} (quota exhausted)"),
        (Trigger::QuotaExhaustedSwitch, None) => "Choose another account (quota exhausted)".into(),
        _ => "Sign in again in the Personal Console".into(),
    }
}

#[derive(Default)]
pub struct Summary {
    pub badge: Badge,
    pub toast: Option<Toast>,
    pub wake: Option<DateTime<Utc>>,
}

impl Queue {
    pub fn summary(&self) -> Summary {
        let mut out = Summary::default();
        let mut urgent = Vec::new();
        let mut queued = Vec::new();
        for t in &self.tasks {
            if t.closed_reason.is_some() || matches!(t.recovery_state, Healthy | Authenticated) {
                continue;
            }
            if t.wait_reason == Some(WaitReason::Snoozed) {
                out.badge.muted += 1;
                out.wake = out.wake.into_iter().chain(t.resume_after).min();
                continue;
            }
            out.badge.pending += 1;
            if t.actions.iter().any(|a| a == "snooze") {
                out.badge.snoozable.push((t.id, t.host.clone()));
            }
            if t.recovery_state == Queued {
                queued.push(t);
            } else if intervention(t) && t.acknowledged_at.is_none() {
                urgent.push(t);
            }
        }
        let Some(first) = urgent.first() else { return out };
        out.badge.urgent = true;
        let count = urgent.len() + queued.len();
        let (title, body) = if count == 1 {
            let what = if first.recovery_state == Failed { "Sign-in needs review" } else { "Sign-in required" };
            (format!("{what} on {}", first.host), detail(first))
        } else {
            let hosts = urgent.iter().chain(&queued).take(5).map(|t| t.host.as_str()).collect::<Vec<_>>().join(", ");
            (format!("{count} workstations need sign-in attention"), hosts)
        };
        out.toast = Some(Toast { title, body, ids: urgent.into_iter().map(|t| t.id).collect() });
        out
    }
}

pub trait Notifications {
    async fn notify(&self, replace: u32, toast: &Toast) -> anyhow::Result<u32>;
    async fn close(&self, id: u32) -> anyhow::Result<()>;
}

// One group per personal session. Expiry is not a user decision: remember
// the displayed tasks without reusing an invalid native replacement ID.
#[derive(Default)]
pub struct Group {
    current: Option<(u32, Toast)>,
    quiet: Vec<Uuid>,
}

impl Group {
    pub async fn reconcile(&mut self, desktop: &impl Notifications, next: Option<Toast>) -> anyhow::Result<()> {
        let Some(next) = next else {
            self.quiet.clear();
            return self.retract(desktop).await;
        };
        self.quiet.retain(|id| next.ids.contains(id));
        if next.ids.iter().all(|id| self.quiet.contains(id)) {
            return self.retract(desktop).await;
        }
        if self.current.as_ref().is_some_and(|(_, old)| *old == next) {
            return Ok(());
        }
        let replace = self.current.as_ref().map_or(0, |(id, _)| *id);
        let id = desktop.notify(replace, &next).await?;
        self.current = Some((id, next));
        Ok(())
    }

    pub async fn retract(&mut self, desktop: &impl Notifications) -> anyhow::Result<()> {
        if let Some((id, _)) = &self.current {
            desktop.close(*id).await?;
            self.current = None;
        }
        Ok(())
    }

    pub fn active(&self, id: u32) -> bool {
        self.current.as_ref().is_some_and(|(active, _)| *active == id)
    }

    pub fn closed(&mut self, id: u32) -> &[Uuid] {
        if self.active(id)
            && let Some((_, toast)) = self.current.take()
        {
            self.quiet = toast.ids;
            return &self.quiet;
        }
        &[]
    }
}
