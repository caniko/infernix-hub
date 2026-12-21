use std::time::Duration;

use anyhow::Result;
use chrono::{DateTime, Local, Utc};
use uuid::Uuid;

use crate::{
    policy::{Badge, Group, Horizon, Notifications, Queue},
    source::{Action, RecoveryQueueSource},
};

#[derive(Default)]
pub struct Recovery {
    pub group: Group,
    pub badge: Badge,
    queue: Option<Queue>,
    wake: Option<DateTime<Utc>>,
}

impl Recovery {
    pub fn has_snapshot(&self) -> bool {
        self.queue.is_some()
    }

    // Never turn a timer directly into a popup. The queue GET revalidates
    // presence, resets and reservations under the engine's transaction lock.
    pub async fn refresh(&mut self, source: &impl RecoveryQueueSource, desktop: &impl Notifications) -> Result<()> {
        let queue = source.queue().await?;
        let summary = queue.summary();
        self.queue = Some(queue);
        self.wake = summary.wake;
        self.badge = summary.badge;
        self.group.reconcile(desktop, summary.toast).await
    }

    pub fn delay(&self, now: DateTime<Utc>) -> Duration {
        // Bound clock drift, suspend/resume and missed SSE messages. A stale
        // snoozed response must not spin if the Hub clock is behind ours.
        let poll = Duration::from_secs(60);
        self.wake.map_or(poll, |at| (at - now).to_std().unwrap_or_default().clamp(Duration::from_secs(1), poll))
    }

    pub async fn snooze(&self, source: &impl RecoveryQueueSource, id: Uuid, mode: Horizon, now: DateTime<Utc>) -> Result<()> {
        if let Some(row) = self.queue.as_ref().and_then(|q| q.tasks.iter().find(|r| r.id == id))
            && self.badge.snoozable.iter().any(|(task, _)| *task == id)
        {
            let resume_after = mode.deadline(now, &Local, row.quota_reset_at).ok_or_else(|| anyhow::anyhow!("invalid local deadline"))?;
            source.action(id, Action::Snooze { resume_after }).await?;
        }
        Ok(())
    }

    pub async fn dismiss(&mut self, source: &impl RecoveryQueueSource, id: u32) {
        for task in self.group.closed(id) {
            if let Err(error) = source.action(*task, Action::AckNotification).await {
                eprintln!("could not acknowledge sign-in notification: {error}");
            }
        }
    }
}
