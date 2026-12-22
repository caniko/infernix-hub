//! Descriptor-based sign-ins use the local user socket even for a remote PC.
//! The bridge owns verification and /complete; only a Hub decision confirms success.
use std::time::Duration;

use chrono::Utc;
use contracts::recovery::{Decision, LoginRun, RecoveryTask};
use uuid::Uuid;

use super::client::{Command, Personal};

const UNAVAILABLE: &str = "Can't reach the sign-in bridge. Check the desktop session and bridge token, then retry.";
const INVALID: &str = "The bridge returned an invalid sign-in result. Refresh the queue before retrying.";

impl Personal {
    async fn bridge(&self) -> Result<reqwest::Client, &'static str> {
        let socket = self.socket.as_ref().filter(|s| s.is_absolute()).ok_or(UNAVAILABLE)?;
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("Origin", self.origin.parse().map_err(|_| UNAVAILABLE)?);
        let path = self.bridge_token_file.as_ref().ok_or(UNAVAILABLE)?;
        let token = tokio::fs::read_to_string(path).await.map_err(|_| UNAVAILABLE)?;
        if token.trim().is_empty() {
            return Err(UNAVAILABLE);
        }
        let mut auth = reqwest::header::HeaderValue::try_from(format!("Bearer {}", token.trim())).map_err(|_| UNAVAILABLE)?;
        auth.set_sensitive(true);
        headers.insert("Authorization", auth);
        reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .unix_socket(socket.as_path())
            .default_headers(headers)
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|_| UNAVAILABLE)
    }

    pub(super) async fn cancel_run(&self, id: Uuid, attempt: Uuid) -> Result<Decision, &'static str> {
        // Revoke the Hub attempt even when the bridge isn't reachable.
        let stop = async {
            self.bridge()
                .await?
                .post(format!("http://localhost/v1/login-runs/{attempt}/cancel"))
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .map_err(|_| UNAVAILABLE)
        };
        let cancel = Command::Cancel(attempt).body();
        let (bridge, hub) = tokio::join!(stop, self.post(id, "action", cancel));
        let decision = hub.map_err(|_| "Couldn't cancel approval in Hub. Refresh the queue and retry.")?;
        bridge.map_err(|_| "Approval revoked. Close the Google tab; the bridge didn't confirm cancellation.")?;
        Ok(decision)
    }

    pub(super) async fn request_launch(&self, task: &RecoveryTask, attempt_id: Uuid) -> Result<(), &'static str> {
        let seconds = (task.lease_expires_at.ok_or(INVALID)? - Utc::now()).num_seconds();
        if seconds < 1 {
            return Err(INVALID);
        }
        let descriptor = LoginRun {
            task_id: task.id,
            attempt_id,
            target_host: task.host.clone(),
            target_user: task.unix_user.clone(),
            expected_account: task.expected_account.clone().ok_or(INVALID)?,
            trigger_kind: task.trigger_kind,
            timeout_seconds: seconds.min(900) as u64,
        };
        let response =
            self.bridge().await?.post("http://localhost/v1/login-runs").json(&descriptor).send().await.map_err(|_| UNAVAILABLE)?;
        match response.status().as_u16() {
            202 => Ok(()),
            409 => Err("The desktop is busy or this approval expired. Check your browser before retrying."),
            _ => Err(UNAVAILABLE),
        }
    }
}
