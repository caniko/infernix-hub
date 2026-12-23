//! Personal requests use a member credential, never the operator's provider client.
use std::{path::PathBuf, time::Duration};

use chrono::{DateTime, Utc};
use contracts::{client::HubClient, recovery::*};
use serde_json::json;
use uuid::Uuid;

use crate::{api, state::UiError};

#[derive(Clone)]
pub(super) struct Personal {
    pub hub: HubClient,
    pub origin: String,
    pub token: String,
    pub socket: Option<PathBuf>,
    pub bridge_token_file: Option<PathBuf>,
}

impl Personal {
    pub fn session(member: bool, hub: HubClient) -> Option<Self> {
        let base = api::hub_url();
        if !member {
            return None;
        }
        let token = std::env::var("HUB_TOKEN").ok().filter(|s| !s.is_empty())?;
        let socket = std::env::var_os("XDG_RUNTIME_DIR").map(|dir| PathBuf::from(dir).join("canix/agy-login-bridge.sock"));
        let bridge_token_file = socket.as_ref().map(|path| path.with_extension("token"));
        Some(Self { hub, origin: base.trim_end_matches('/').to_owned(), token, socket, bridge_token_file })
    }

    pub async fn queue(&self) -> Result<RecoveryQueue, UiError> {
        api::timed(self.hub.get("/me/recovery/queue")).await
    }

    pub(super) async fn post(&self, id: Uuid, op: &str, body: serde_json::Value) -> Result<Decision, UiError> {
        api::timed(self.hub.post(&format!("/me/recovery/tasks/{id}/{op}"), &body)).await
    }

    // Only called by the click handler. Recheck the lease against what the
    // person actually saw: a poll, a different console or a returning PC can
    // change the recommendation or the coverage disclosure during /start.
    pub async fn submit(&self, shown: &RecoveryTask, command: Command) -> Result<Decision, &'static str> {
        let stale = "The queue changed. Check the workstation and account again.";
        if !matches!(command, Command::Start) {
            if let Command::Cancel(attempt) = command {
                return self.cancel_run(shown.id, attempt).await;
            }
            return self
                .post(shown.id, "action", command.body())
                .await
                .map_err(|_| "Couldn't apply that action. Check the queue and retry.");
        }
        if shown.recovery_state != RecoveryState::ActionRequired || shown.provider_id != "antigravity" {
            return Err(stale);
        }
        let decision = self.post(shown.id, "start", json!({})).await.map_err(|_| stale)?;
        let task = &decision.task;
        let Some(lease) = task.lease_id.filter(|_| task.id == shown.id && task.recovery_state == RecoveryState::AwaitingApproval) else {
            return Err(stale);
        };
        if task.host != shown.host
            || task.unix_user != shown.unix_user
            || task.expected_account != shown.expected_account
            || task.recommended_account_id != shown.recommended_account_id
            || task.trigger_kind != shown.trigger_kind
            || task.current_account_id != shown.current_account_id
            || task.coverage_gaps != shown.coverage_gaps
            || task.lease_expires_at.is_none_or(|at| at <= Utc::now())
            || task.provider_id != "antigravity"
        {
            self.release(task.id, lease).await?;
            return Err(stale);
        }
        Ok(decision)
    }

    async fn release(&self, id: Uuid, lease: Uuid) -> Result<(), &'static str> {
        self.post(id, "action", Command::Cancel(lease).body())
            .await
            .map(|_| ())
            .map_err(|_| "Check the queue. Cancel any outstanding approval before retrying.")
    }

    pub async fn launch(&self, task: &RecoveryTask, lease: Uuid) -> Result<(), &'static str> {
        if let Err(message) = self.request_launch(task, lease).await {
            self.release(task.id, lease).await?;
            return Err(message);
        }
        Ok(())
    }

    // Closed tasks are absent from GET /queue. Only a committed event (or
    // decision), not removal from the list, can confirm authentication.
    pub async fn watch(&self, mut receive: impl FnMut(RecoveryDomainEvent)) {
        let Ok(http) = reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none()).build() else { return };
        let mut cursor = None;
        loop {
            let mut request = http.get(format!("{}/v1/me/recovery/events", self.origin)).bearer_auth(&self.token);
            if let Some(id) = cursor {
                request = request.header("Last-Event-ID", format!("{id}"));
            }
            if let Ok(Ok(mut response)) = tokio::time::timeout(Duration::from_secs(6), request.send()).await
                && response.status().is_success()
            {
                let mut pending = Vec::new();
                while let Ok(Ok(Some(chunk))) = tokio::time::timeout(Duration::from_secs(45), response.chunk()).await {
                    pending.extend_from_slice(&chunk);
                    // Axum emits one compact JSON data line per recovery event.
                    while let Some(end) = pending.iter().position(|&b| b == b'\n') {
                        if let Some(data) = pending[..end].strip_prefix(b"data:")
                            && let Ok(event) = serde_json::from_slice::<RecoveryDomainEvent>(data)
                            && cursor.is_none_or(|id| event.event_id > id)
                        {
                            cursor = Some(event.event_id);
                            let verifying = event.task.as_ref().is_some_and(|i| i.recovery_state == RecoveryState::Verifying);
                            receive(event);
                            // Verification and completion commit together. Allow a paint
                            // even when both arrive in the same HTTP chunk.
                            if verifying {
                                tokio::time::sleep(Duration::from_millis(350)).await;
                            }
                        }
                        pending.drain(..=end);
                    }
                    if pending.len() > 256 * 1024 {
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }
}

#[derive(Clone, PartialEq)]
pub(super) enum Command {
    Start,
    Cancel(Uuid),
    Acknowledge,
    Prioritize,
    Skip,
    Retry,
    Override(String),
    Snooze(DateTime<Utc>),
    Keep(String, DateTime<Utc>),
}

impl Command {
    pub(super) fn body(&self) -> serde_json::Value {
        let action = match self {
            Self::Start => return json!({}),
            Self::Cancel(id) => Action::CancelApproval { lease_id: *id },
            Self::Acknowledge => Action::AckNotification {},
            Self::Prioritize => Action::Prioritize {},
            Self::Skip => Action::Skip {},
            Self::Retry => Action::Retry {},
            Self::Override(id) => Action::OverrideAccount { account_id: id.clone() },
            Self::Snooze(at) => Action::Snooze { preset: None, resume_after: Some(*at) },
            Self::Keep(id, at) => Action::AcceptActualAccount { account_id: id.clone(), verified_at: *at },
        };
        json!(action)
    }
}
