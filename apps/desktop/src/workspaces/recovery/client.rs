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
}

impl Personal {
    pub fn session(member: bool, hub: HubClient) -> Option<Self> {
        let base = api::hub_url();
        if !member {
            return None;
        }
        let token = std::env::var("HUB_TOKEN").ok().filter(|s| !s.is_empty())?;
        let socket = std::env::var_os("XDG_RUNTIME_DIR").map(|dir| PathBuf::from(dir).join("canix/agy-login.sock"));
        Some(Self { hub, origin: base.trim_end_matches('/').to_owned(), token, socket })
    }

    pub async fn queue(&self) -> Result<RecoveryQueue, UiError> {
        api::timed(self.hub.get("/me/recovery/queue")).await
    }

    async fn post(&self, id: Uuid, op: &str, body: serde_json::Value) -> Result<RecoveryTask, UiError> {
        let response: Decision = api::timed(self.hub.post(&format!("/me/recovery/tasks/{id}/{op}"), &body)).await?;
        Ok(response.task)
    }

    // Only called by the click handler. Recheck the lease against what the
    // person actually saw: a poll, a different console or a returning PC can
    // change the recommendation or the coverage disclosure during /start.
    pub async fn submit(&self, shown: &RecoveryTask, command: Command) -> Result<RecoveryTask, &'static str> {
        let stale = "The queue changed. Check the workstation and account again.";
        if !matches!(command, Command::Start) {
            return self
                .post(shown.id, "action", command.body())
                .await
                .map_err(|_| "Couldn't apply that action. Check the queue and retry.");
        }
        let task = self.post(shown.id, "start", json!({})).await.map_err(|_| stale)?;
        let Some(lease) = task.lease_id.filter(|_| task.id == shown.id && task.recovery_state == RecoveryState::AwaitingApproval) else {
            return Err(stale);
        };
        if task.host != shown.host
            || task.unix_user != shown.unix_user
            || task.expected_account != shown.expected_account
            || task.recommended_account_id != shown.recommended_account_id
            || task.trigger != shown.trigger
            || task.current_account_id != shown.current_account_id
            || task.coverage_gaps != shown.coverage_gaps
            || task.lease_expires_at.is_none_or(|at| at <= Utc::now())
            || task.provider_id != "antigravity"
        {
            self.release(task.id, lease).await?;
            return Err(stale);
        }
        Ok(task)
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

    async fn request_launch(&self, task: &RecoveryTask, lease: Uuid) -> Result<(), &'static str> {
        let unavailable = "Can't reach this desktop’s sign-in service. Check the desktop session and try again.";
        let socket = self.socket.as_ref().filter(|s| s.is_absolute()).ok_or(unavailable)?;
        let expected = task.expected_account.as_deref().filter(|s| !s.is_empty()).ok_or("Missing Google account. Refresh the queue.")?;
        // The user-session service owns the browser, verification and /complete.
        // No Hub credentials, command strings or callback data cross this socket.
        let descriptor = json!({"task_id":task.id, "attempt_id":lease, "target_host":task.host,
            "target_user":task.unix_user, "expected_account":expected});
        // The socket answers only after the native flow posts /complete.
        // Use a dedicated, credential-free client with no network fallback.
        let response = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .unix_socket(socket.as_path())
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(315))
            .build()
            .map_err(|_| unavailable)?
            .post("http://localhost/launch")
            .header("Origin", &self.origin)
            .json(&descriptor)
            .send()
            .await
            .map_err(|_| unavailable)?;
        match response.status().as_u16() {
            204 => Ok(()),
            400 => Err("Invalid sign-in target. Refresh the queue before retrying."),
            409 => Err("The desktop is busy or this approval expired. Check your browser before retrying."),
            _ => Err(unavailable),
        }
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
    Prioritize,
    Skip,
    Retry,
    Override(String),
    Snooze(DateTime<Utc>),
    Keep,
}

impl Command {
    fn body(&self) -> serde_json::Value {
        match self {
            Self::Start => json!({}),
            Self::Cancel(id) => json!({"action":"cancel_approval", "lease_id":id}),
            Self::Prioritize => json!({"action":"prioritize"}),
            Self::Skip => json!({"action":"skip"}),
            Self::Retry => json!({"action":"retry"}),
            Self::Override(id) => json!({"action":"override_account", "account_id":id}),
            Self::Snooze(at) => json!({"action":"snooze", "resume_after":at}),
            Self::Keep => json!({"action":"accept_actual_account"}),
        }
    }
}
