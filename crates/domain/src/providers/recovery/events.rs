use contracts::recovery::RecoveryDomainEvent;
use futures_util::TryStreamExt;
use tokio::sync::broadcast;

use crate::{DResult, Hub};

#[derive(Clone, Debug)]
pub enum RecoveryEvent {
    TaskAutoResolved(RecoveryDomainEvent),
    Transition(RecoveryDomainEvent),
}

pub trait RecoveryEventSink: Send + Sync {
    fn emit(&self, event: RecoveryEvent);
}

pub struct NoopRecoveryEventSink;

impl RecoveryEventSink for NoopRecoveryEventSink {
    fn emit(&self, _: RecoveryEvent) {}
}

impl RecoveryEventSink for broadcast::Sender<RecoveryEvent> {
    fn emit(&self, event: RecoveryEvent) {
        // A subscriber that lags or reconnects can replay from its last event_id.
        let _ = self.send(event);
    }
}

/// Feed an injected sink from committed events only, including transitions made
/// by the quota collector's outer transaction and other Hub processes.
pub async fn dispatch(hub: &Hub, after: i64, sink: &dyn RecoveryEventSink) -> DResult<()> {
    let events = super::subscribe(hub, after);
    tokio::pin!(events);
    while let Some(event) = events.try_next().await? {
        sink.emit(if event.event_type == "recovered_automatically" {
            RecoveryEvent::TaskAutoResolved(event)
        } else {
            RecoveryEvent::Transition(event)
        });
    }
    Ok(())
}
