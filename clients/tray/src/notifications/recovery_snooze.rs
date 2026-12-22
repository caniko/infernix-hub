use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Local, Utc};
use contracts::recovery::{RecoveryState, WaitReason};
use uuid::Uuid;

use super::recovery_coalescer::{Action, Badge, Group, Notifications, Queue, RecoveryNotificationEvent, RecoveryQueueReadPort};
pub use contracts::recovery::SnoozePreset as Horizon;

#[derive(Default)]
pub struct Recovery {
    pub group: Group,
    pub badge: Badge,
    owner: Option<String>,
    snapshot: Option<Queue>,
    deadlines: HashMap<Uuid, DateTime<Utc>>,
}

impl Recovery {
    pub fn has_snapshot(&self) -> bool {
        self.snapshot.is_some()
    }

    // Cancellation returns the task to ActionRequired without a failure code.
    // Remember the user's decision, but never render unvalidated SSE payloads.
    pub fn observe(&mut self, event: &RecoveryNotificationEvent) {
        if event.event_type == "approval_cancelled"
            && let Some(id) = event.task_id.or_else(|| event.task.as_ref().map(|t| t.id))
        {
            self.group.cancelled(id);
        }
    }

    // A timer only requests a fresh personal snapshot. It never promotes a
    // cached waiting task. Failed reads leave the wake pending for retry.
    pub async fn refresh(&mut self, source: &impl RecoveryQueueReadPort, desktop: &impl Notifications, now: DateTime<Utc>) -> Result<()> {
        let queue = source.queue().await?;
        if let Some(first) = queue.tasks.first() {
            let user = &first.unix_user;
            ensure!(
                !user.is_empty() && self.owner.as_ref().is_none_or(|u| u == user) && queue.tasks.iter().all(|r| r.unix_user == *user),
                "unexpected personal queue owner"
            );
            self.owner.get_or_insert_with(|| user.clone());
        }
        let mut muted = HashMap::new();
        let mut waking = HashSet::new();
        for task in &queue.tasks {
            if task.closed_reason.is_some() || matches!(task.recovery_state, RecoveryState::Authenticated | RecoveryState::Healthy) {
                continue;
            }
            // resume_after also represents verification and quota timers.
            let resume = task
                .resume_after
                .filter(|_| task.wait_reason == Some(WaitReason::Snoozed) || task.recovery_state == RecoveryState::ActionRequired);
            if let Some(at) = task.snooze_until.or(resume).filter(|at| *at > now) {
                muted.insert(task.id, at);
            } else if self.deadlines.get(&task.id).is_some_and(|at| *at <= now) {
                // Retry can revoke a future deadline. Only an elapsed one is a timer wake.
                waking.insert(task.id);
            }
        }
        self.badge = Badge::default();
        let snapshot = self.snapshot.insert(queue);
        self.deadlines = muted;
        self.group.reconcile(desktop, snapshot, &mut self.badge, &self.deadlines, &waking, now).await
    }

    pub fn delay(&self, now: DateTime<Utc>) -> Duration {
        // Bound clock drift, suspend/resume and missed SSE messages.
        let poll = Duration::from_secs(60);
        self.deadlines.values().min().map_or(poll, |at| (*at - now).to_std().unwrap_or_default().min(poll))
    }

    pub async fn snooze(
        &mut self,
        source: &impl RecoveryQueueReadPort,
        desktop: &impl Notifications,
        id: Uuid,
        mode: Horizon,
        now: DateTime<Utc>,
    ) -> Result<()> {
        if let Some(entry) = self.badge.entries.iter().find(|e| e.id == id && e.snoozable) {
            let resume_after = mode.deadline(now, &Local, entry.reset).context("no future reset or local deadline")?;
            let decision = source.action(id, Action::Snooze { resume_after }).await?;
            let task = decision.task;
            let confirmed = task.snooze_until.or_else(|| task.resume_after.filter(|_| task.wait_reason == Some(WaitReason::Snoozed)));
            if let Some(at) = confirmed.filter(|at| *at > now)
                && let Some(snapshot) = &self.snapshot
            {
                // Silence immediately on confirmation, even if the following
                // GET fails. Only a fresh GET may remove a mute or wake a task.
                self.deadlines.insert(id, at);
                self.badge = Badge::default();
                self.group.reconcile(desktop, snapshot, &mut self.badge, &self.deadlines, &HashSet::new(), now).await?;
            }
        }
        Ok(())
    }

    pub async fn dismiss(&mut self, source: &impl RecoveryQueueReadPort, id: u32) {
        for task in self.group.closed(id) {
            if let Err(error) = source.action(task, Action::AckNotification).await {
                eprintln!("could not acknowledge sign-in notification: {error}");
            }
        }
    }
}
