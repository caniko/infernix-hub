use std::collections::{HashMap, HashSet};

use anyhow::Result;
use chrono::{DateTime, Utc};
pub use contracts::recovery::RecoveryQueue as Queue;
use contracts::recovery::{Decision, FailureCode, RecoveryState::*, RecoveryTask, Trigger};
use uuid::Uuid;

pub use contracts::recovery::RecoveryDomainEvent as RecoveryNotificationEvent;

// Deliberately narrower than the console's action vocabulary. In particular,
// neither a close signal nor a menu callback can skip a task or start login.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    AckNotification,
    Snooze { resume_after: DateTime<Utc> },
}

pub trait RecoveryQueueReadPort {
    async fn queue(&self) -> Result<Queue>;
    async fn action(&self, id: Uuid, action: Action) -> Result<Decision>;
}

impl From<Action> for contracts::recovery::Action {
    fn from(value: Action) -> Self {
        match value {
            Action::AckNotification => Self::AckNotification {},
            Action::Snooze { resume_after } => Self::Snooze { preset: None, resume_after: Some(resume_after) },
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub struct Entry {
    pub id: Uuid,
    pub label: String,
    pub snoozable: bool,
    pub reset: Option<DateTime<Utc>>,
}

#[derive(Debug, Default, PartialEq, Eq, Clone)]
pub struct Badge {
    pub actionable_count: usize,
    pub queued: usize,
    pub muted: usize,
    pub urgent: bool,
    pub entries: Vec<Entry>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Toast {
    pub tag: String,
    pub title: String,
    pub body: String,
    tasks: Vec<(Uuid, Option<FailureCode>)>,
    queued: Vec<Uuid>,
}

fn intervention(t: &RecoveryTask) -> bool {
    match t.recovery_state {
        ActionRequired => true,
        Failed => match t.failure_code {
            Some(FailureCode::ApprovalCancelled) => false,
            _ => t.actions.iter().any(|a| matches!(a.as_str(), "retry" | "accept_actual_account" | "override_account")),
        },
        _ => false,
    }
}

fn detail(t: &RecoveryTask) -> String {
    if t.recovery_state == Failed {
        return match t.failure_code {
            Some(FailureCode::AccountMismatch) => "review the signed-in account",
            Some(FailureCode::AccountSuspended) => "review the account restriction",
            Some(FailureCode::VerificationFailed) => "review failed verification",
            _ => "review failed sign-in",
        }
        .into();
    }
    match (t.trigger_kind, &t.recommended_account_id) {
        (_, Some(account)) => format!("switch to {account}"),
        (Trigger::QuotaExhausted | Trigger::AccountSuspended, None) => "choose another account".into(),
        _ => "sign in again".into(),
    }
}

pub trait Notifications {
    async fn notify(&self, replace: u32, toast: &Toast, ring: bool) -> Result<u32>;
    async fn close(&self, id: u32) -> Result<()>;
}

// One native replacement ID per personal session. A closed native ID is not
// reusable. Keep the task fingerprints so a repeated snapshot stays quiet.
#[derive(Default)]
pub struct Group {
    current: Option<(u32, Toast)>,
    quiet: HashMap<Uuid, Option<FailureCode>>,
}

impl Group {
    pub(super) async fn reconcile(
        &mut self,
        desktop: &impl Notifications,
        queue: &Queue,
        badge: &mut Badge,
        muted: &HashMap<Uuid, DateTime<Utc>>,
        waking: &HashSet<Uuid>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let mut visible = Vec::new();
        let mut ring = false;
        let mut quiet = HashMap::new();
        for t in &queue.tasks {
            if t.closed_reason.is_some() || matches!(t.recovery_state, Healthy | Authenticated) {
                continue;
            }
            if muted.contains_key(&t.id) || t.recovery_state == Waiting {
                badge.muted += 1;
                continue;
            }
            if t.recovery_state == Queued {
                badge.queued += 1;
                if let Some(prev) = self.quiet.get(&t.id) {
                    quiet.insert(t.id, *prev);
                }
            } else if intervention(t) {
                badge.actionable_count += 1;
                let failure = t.failure_code;
                if waking.contains(&t.id) && t.recovery_state != ActionRequired
                    || self.quiet.get(&t.id) == Some(&failure) && !waking.contains(&t.id)
                {
                    quiet.insert(t.id, failure);
                } else if t.acknowledged_at.is_none() {
                    ring |= waking.contains(&t.id)
                        || t.recovery_state == Failed && self.current.as_ref().is_none_or(|(_, old)| !old.tasks.contains(&(t.id, failure)));
                    visible.push(t);
                }
            } else {
                if matches!(t.recovery_state, AwaitingApproval | Verifying)
                    && let Some(prev) = self.quiet.get(&t.id)
                {
                    quiet.insert(t.id, *prev);
                }
                continue;
            }
            let prefix = if t.recovery_state == Queued { "queued · " } else { "" };
            badge.entries.push(Entry {
                id: t.id,
                label: format!("{}: {prefix}{}", t.host, detail(t)),
                snoozable: t.actions.iter().any(|a| a == "snooze"),
                reset: t.reset(now),
            });
        }
        self.quiet = quiet;
        let Some(first) = visible.first() else {
            // Reuse the group during approval instead of ringing at each handoff.
            if badge.queued > 0
                && queue.tasks.iter().any(|t| t.closed_reason.is_none() && matches!(t.recovery_state, AwaitingApproval | Verifying))
            {
                return Ok(());
            }
            return self.retract(desktop).await;
        };
        badge.urgent = true;
        let count = visible.len() + badge.queued;
        let (title, body) = if count == 1 {
            let what = if first.recovery_state == Failed { "sign-in needs review" } else { "sign-in needed" };
            (format!("Antigravity {what} on {}", first.host), detail(first))
        } else {
            let hosts = visible
                .iter()
                .map(|t| t.host.as_str())
                .chain(
                    queue
                        .tasks
                        .iter()
                        .filter(|t| t.recovery_state == Queued && t.closed_reason.is_none() && !muted.contains_key(&t.id))
                        .map(|t| t.host.as_str()),
                )
                .take(5)
                .collect::<Vec<_>>()
                .join(", ");
            (format!("{count} PCs need Antigravity sign-in"), hosts)
        };
        let queued: Vec<Uuid> = queue
            .tasks
            .iter()
            .filter(|t| t.recovery_state == Queued && t.closed_reason.is_none() && !muted.contains_key(&t.id))
            .map(|t| t.id)
            .collect();
        let next = Toast {
            tag: format!("{}:provider-signin-recovery", first.unix_user),
            title,
            body,
            tasks: visible.into_iter().map(|t| (t.id, t.failure_code)).collect(),
            queued,
        };
        if self.current.as_ref().is_some_and(|(_, old)| *old == next) && !ring {
            return Ok(());
        }
        let replace = self.current.as_ref().map_or(0, |(id, _)| *id);
        let id = desktop.notify(replace, &next, ring || replace == 0).await?;
        self.current = Some((id, next));
        Ok(())
    }

    pub async fn retract(&mut self, desktop: &impl Notifications) -> Result<()> {
        if let Some((id, _)) = &self.current {
            desktop.close(*id).await?;
            self.current = None;
        }
        Ok(())
    }

    pub fn active(&self, id: u32) -> bool {
        self.current.as_ref().is_some_and(|(active, _)| *active == id)
    }

    pub(super) fn cancelled(&mut self, id: Uuid) {
        self.quiet.insert(id, None);
    }

    pub fn closed(&mut self, id: u32) -> Vec<Uuid> {
        if self.active(id)
            && let Some((_, toast)) = self.current.take()
        {
            self.quiet.extend(toast.tasks.iter().copied());
            self.quiet.extend(toast.queued.into_iter().map(|id| (id, None)));
            return toast.tasks.into_iter().map(|(id, _)| id).collect();
        }
        Vec::new()
    }
}
