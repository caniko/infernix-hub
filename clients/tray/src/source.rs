use std::{io, time::Duration};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use contracts::recovery::{Decision, RecoveryDomainEvent};
use futures_util::{StreamExt, TryStreamExt};
use reqwest::{
    Client, Url,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
    redirect::Policy,
};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    io::StreamReader,
};
use uuid::Uuid;

use crate::policy::Queue;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Action {
    AckNotification,
    Snooze { resume_after: DateTime<Utc> },
}

pub trait RecoveryQueueSource {
    async fn queue(&self) -> Result<Queue>;
    async fn events(&self, dirty: &mpsc::Sender<()>) -> Result<()>;
    async fn action(&self, id: Uuid, action: Action) -> Result<Decision>;
}

pub struct Personal {
    root: String,
    client: Client,
}

const TIMEOUT: Duration = Duration::from_secs(5);

impl Personal {
    pub fn from_env() -> Result<Self> {
        ensure!(
            std::env::var_os("HUB_TOKEN").is_none() && std::env::var_os("HUB_TOKEN_FILE").is_none(),
            "do not run the recovery tray with console credentials"
        );
        let file = std::env::var_os("HUB_RECOVERY_TRAY_TOKEN_FILE")
            .context("set HUB_RECOVERY_TRAY_TOKEN_FILE to a personal recovery credential")?;
        let token = std::fs::read_to_string(file)?;
        let origin = std::env::var("HUB_URL").context("set HUB_URL to the Hub origin")?;
        Self::connect(&origin, token.trim(), std::env::var("HUB_RECOVERY_VPN_ORIGIN").ok().as_deref())
    }

    #[cfg(test)]
    pub(crate) fn new(origin: &str, token: &str) -> Result<Self> {
        Self::connect(origin, token, None)
    }

    fn connect(origin: &str, token: &str, vpn: Option<&str>) -> Result<Self> {
        let url = Url::parse(origin)?;
        let local = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
        let private_vpn = vpn == Some(origin)
            && url.host_str().and_then(|host| host.parse::<std::net::Ipv4Addr>().ok()).is_some_and(|ip| ip.is_private());
        ensure!(
            (url.scheme() == "https" || ((local || private_vpn) && url.scheme() == "http"))
                && url.host().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none(),
            "expected a secure Hub origin, not an endpoint"
        );
        ensure!(!token.is_empty() && !token.contains(char::is_whitespace), "invalid personal credential");
        let mut bearer = HeaderValue::from_str(&format!("Bearer {token}"))?;
        bearer.set_sensitive(true);
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, bearer);
        let client = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .default_headers(headers)
            .connect_timeout(TIMEOUT)
            .read_timeout(Duration::from_secs(45))
            .build()?;
        Ok(Self { root: format!("{url}v1/me/recovery"), client })
    }
}

fn success(response: reqwest::Response) -> Result<reqwest::Response> {
    let response = response.error_for_status()?;
    ensure!(response.status().is_success(), "personal recovery request returned {}", response.status());
    Ok(response)
}

// Credentials are opaque. The member-only queue, not an operator status
// endpoint or a token prefix, is authoritative for the personal scope.
pub fn denied(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<reqwest::Error>().and_then(reqwest::Error::status),
        Some(reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN)
    )
}

impl RecoveryQueueSource for Personal {
    async fn queue(&self) -> Result<Queue> {
        let response = self.client.get(format!("{}/queue", self.root)).timeout(TIMEOUT).send().await?;
        Ok(success(response)?.json().await?)
    }

    async fn action(&self, id: Uuid, action: Action) -> Result<Decision> {
        let response = self.client.post(format!("{}/tasks/{id}/action", self.root)).timeout(TIMEOUT).json(&action).send().await?;
        Ok(success(response)?.json().await?)
    }

    async fn events(&self, dirty: &mpsc::Sender<()>) -> Result<()> {
        let response = self.client.get(format!("{}/events", self.root)).header("accept", "text/event-stream").send().await?;
        let bytes = success(response)?.bytes_stream().map_err(io::Error::other);
        let mut lines = FramedRead::new(StreamReader::new(bytes), LinesCodec::new_with_max_length(1024 * 1024));
        // Subscribe before fetching. On every reconnect the snapshot covers
        // the gap, including tasks removed while the stream was down.
        let _ = dirty.try_send(());
        while let Some(line) = lines.next().await {
            // Axum's json_data writes one JSON data line per recovery event.
            if let Some(data) = line?.strip_prefix("data:") {
                let _: RecoveryDomainEvent = serde_json::from_str(data)?;
                let _ = dirty.try_send(());
            }
        }
        Ok(())
    }
}
