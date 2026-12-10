pub mod clients;
pub mod config;
mod error_classify;
pub mod hub_sync;
mod management;
mod pool;
mod rolling;
mod router;
mod spool;
pub mod verify;
pub mod worker;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use axum::{Router, extract::Request};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, TimeDelta, Utc};
use config::Config;
use contracts::providers::{
    AccountError, AccountErrorKind, AccountErrorSource, ProxyLogEntry, QuotaObservationState, QuotaStatus, QuotaWindow, ResetGrant,
};
use error_classify::{account_secrets, classify_oauth_error, classify_upstream_http_error, local_error, probe_error, safe_label};
pub use pool::Lane;
use pool::{Account, Pool, enforces_quota, quota_window_active};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, Notify, RwLock, watch};
use uuid::Uuid;

#[derive(PartialEq, Eq)]
enum EnrollmentLiveness {
    Enrolled,
    Removed,
    Unknown,
}

pub struct Proxy {
    config: Config,
    worker_bearers: Vec<String>,
    hub_sync_configured: bool,
    pub(crate) source_host: String,
    pub(crate) source_user: String,
    state: Arc<RwLock<ProxyState>>,
    activity: Arc<Mutex<spool::Spool>>,
    http: reqwest::Client,
    credential_changes: RwLock<()>,
    oauth_refresh: Mutex<HashMap<String, Weak<Mutex<()>>>>,
    quota_probes: Mutex<HashMap<ProbeKey, Arc<InFlightProbe>>>,
    #[cfg(test)]
    stale_probe_waited: Notify,
    local_discovery: Mutex<Option<Instant>>,
    local_discovery_generation: AtomicU64,
    quota_actions: Mutex<()>,
    cooldown_state_write: Arc<Mutex<()>>,
    codex_keys: Mutex<CodexKeys>,
    google_tokens: Mutex<HashMap<[u8; 32], VerifiedGoogleToken>>,
    hub_sync_notify: Arc<Notify>,
    shutdown: Notify,
    management_mock: Option<reqwest::Url>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuotaRefreshOutcome {
    Updated,
    Suppressed,
}

type QuotaProbeResult = Result<QuotaRefreshOutcome, Box<AccountError>>;
type ProbeKey = (String, Option<reqwest::Url>);

struct InFlightProbe {
    account: Account,
    started_at: Instant,
    result: watch::Receiver<Option<QuotaProbeResult>>,
}

#[derive(serde::Serialize)]
struct RecentUpstreamError {
    timestamp: DateTime<Utc>,
    account_id: String,
    lane: &'static str,
    scope: Option<String>,
    status: Option<u16>,
    reason: &'static str,
    parsed_delay_secs: Option<u64>,
    parsed_reset_at: Option<DateTime<Utc>>,
    chosen_until: Option<DateTime<Utc>>,
    verified_reset: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TokenPurpose {
    Routing,
    QuotaProbe,
}

impl TokenPurpose {
    fn allows(self, account: &Account) -> bool {
        match self {
            Self::Routing => !account.disabled,
            Self::QuotaProbe => account.can_probe_quota(),
        }
    }
}

struct VerifiedGoogleToken {
    expires: Instant,
    client_id: String,
    email: String,
}

struct UsageRefresh {
    started: Instant,
    running: bool,
    follow_up: bool,
    touched: Option<(Instant, Account)>,
}

struct ProxyState {
    pool: Pool,
    usage_refreshes: HashMap<ProbeKey, UsageRefresh>,
    probe_generation: u64,
    logs: VecDeque<ProxyLogEntry>,
    recent_errors: VecDeque<RecentUpstreamError>,
    captures: Captures,
}

struct Captures {
    lease: Option<Instant>,
    lease_generation: u64,
    epoch: Uuid,
    sequence: u64,
    dropped: u64,
    records: VecDeque<Value>,
}

const LOG_CAP: usize = 256;
const CAPTURE_CAP: usize = 96;
const CAPTURE_BYTES: usize = 64 * 1024;
const CLAUDE_AGENT: &str = "claude-code/2.1.273";
const CODEX_OAUTH_CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";

#[derive(Default)]
struct CodexKeys {
    fetched: Option<Instant>,
    attempted: Option<Instant>,
    jwks: Value,
}

impl Default for Captures {
    fn default() -> Self {
        Self { lease: None, lease_generation: 0, epoch: Uuid::new_v4(), sequence: 0, dropped: 0, records: VecDeque::new() }
    }
}

impl Captures {
    fn enabled(&self) -> bool {
        self.lease.is_some_and(|until| until > Instant::now())
    }

    fn push(&mut self, batch: Vec<Value>) {
        while self.records.len() + batch.len() > CAPTURE_CAP {
            let Some(oldest) = self.records.pop_front() else { break };
            let id = &oldest["id"];
            self.records.retain(|event| &event["id"] != id);
            self.dropped += 1;
        }
        for mut event in batch {
            self.sequence += 1;
            event["epoch"] = Value::String(self.epoch.to_string());
            event["sequence"] = Value::from(self.sequence);
            self.records.push_back(event);
        }
    }
}

impl Proxy {
    pub fn new(config: Config) -> Result<Self> {
        let (source_host, source_user) = hub_sync::source_identity();
        let mut pool = Pool::load(&config)?;
        pool.set_source(source_host.clone(), source_user.clone());
        let http = with_env_root_certificates(
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .connect_timeout(Duration::from_secs(10))
                .read_timeout(Duration::from_secs(180)),
        )?
        .build()?;
        Ok(Self {
            config,
            worker_bearers: Vec::new(),
            hub_sync_configured: false,
            source_host,
            source_user,
            http,
            activity: Arc::new(Mutex::new(spool::Spool::memory())),
            state: Arc::new(RwLock::new(ProxyState {
                pool,
                usage_refreshes: HashMap::new(),
                probe_generation: 0,
                logs: VecDeque::new(),
                recent_errors: VecDeque::new(),
                captures: Captures::default(),
            })),
            credential_changes: RwLock::new(()),
            oauth_refresh: Mutex::new(HashMap::new()),
            quota_probes: Mutex::new(HashMap::new()),
            #[cfg(test)]
            stale_probe_waited: Notify::new(),
            local_discovery: Mutex::new(None),
            local_discovery_generation: AtomicU64::new(0),
            quota_actions: Mutex::new(()),
            cooldown_state_write: Arc::new(Mutex::new(())),
            codex_keys: Mutex::new(CodexKeys::default()),
            google_tokens: Mutex::new(HashMap::new()),
            hub_sync_notify: Arc::new(Notify::new()),
            shutdown: Notify::new(),
            management_mock: None,
        })
    }

    async fn persist_cooldown_state(&self) {
        if let Err(error) = self.schedule_cooldown_state_write().await {
            tracing::warn!(%error, "proxy cooldown state writer failed");
        }
    }

    fn schedule_cooldown_state_write(&self) -> tokio::task::JoinHandle<()> {
        // Enqueue before awaiting the previous writer so disconnects don't lose committed changes.
        let writer = self.cooldown_state_write.clone();
        let state = self.state.clone();
        let path = self.config.state_dir.join(pool::COOLDOWN_STATE_FILE);
        tokio::spawn(async move {
            let writer = writer.lock_owned().await;
            let snapshot = state.read().await.pool.cooldown_state(Utc::now());
            match tokio::task::spawn_blocking(move || {
                let _writer = writer;
                config::write_private(&path, &serde_json::to_vec(&snapshot)?, true)
            })
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(%error, "could not persist proxy cooldown state"),
                Err(error) => tracing::warn!(%error, "proxy cooldown state writer failed"),
            }
        })
    }

    pub fn with_hub_sync_configured(mut self, configured: bool) -> Self {
        self.hub_sync_configured = configured;
        self
    }

    pub fn with_worker_config(self, worker: Option<&worker::WorkerConfig>) -> Self {
        self.with_worker_configs(worker, None)
    }

    pub fn with_worker_configs(mut self, codex: Option<&worker::WorkerConfig>, google: Option<&worker::GoogleWorkerConfig>) -> Self {
        self.worker_bearers = codex
            .and_then(worker::WorkerConfig::bearer)
            .into_iter()
            .chain(google.and_then(worker::GoogleWorkerConfig::bearer))
            .map(str::to_owned)
            .collect();
        self
    }

    pub(crate) fn set_mock_endpoints(&mut self, base: reqwest::Url) {
        self.management_mock = Some(base);
    }

    pub fn app(self: Arc<Self>) -> Router {
        Router::new()
            .merge(router::routes())
            .nest("/v0/management", management::routes(self.clone(), false))
            .nest("/v8/management", management::routes(self.clone(), true))
            .with_state(self)
            .layer(
                tower_http::trace::TraceLayer::new_for_http()
                    .make_span_with(|request: &Request| tracing::debug_span!("proxy_http", method = %request.method()))
                    .on_failure(()),
            )
    }

    pub async fn shutdown_requested(&self) {
        self.shutdown.notified().await;
    }

    fn notify_hub_sync(&self) {
        self.hub_sync_notify.notify_one();
    }

    async fn log(&self, level: &'static str, message: &str) {
        match level {
            "error" => tracing::error!(message = %message),
            "warn" => tracing::warn!(message = %message),
            _ => tracing::info!(message = %message),
        }
        let mut state = self.state.write().await;
        if state.logs.len() == LOG_CAP {
            state.logs.pop_front();
        }
        state.logs.push_back(ProxyLogEntry { at: Utc::now(), stream: "proxy".into(), level: level.into(), message: message.into() });
    }

    async fn log_account_error(&self, account: &Account, error: &AccountError) {
        let label = safe_label(account);
        tracing::warn!(
            account = %label, lane = account.lane.name(), kind = error.kind.as_str(), source = ?error.source,
            http_status = error.http_status, provider_code = error.provider_code.as_deref(), message = %error.message,
            "upstream account error"
        );
        self.log("warn", &format!("{} ({label}): {}", account.lane.name(), error.summary())).await;
    }

    async fn log_quota_probe_unsupported(&self, account: &Account, error: &AccountError) {
        let label = safe_label(account);
        tracing::info!(
            account = %label, lane = account.lane.name(), kind = error.kind.as_str(), source = ?error.source,
            http_status = error.http_status, message = %error.message,
            "quota probe unsupported by organization policy"
        );
        self.log("info", &format!("{} ({label}): {}", account.lane.name(), error.summary())).await;
    }

    async fn report_account_error(&self, account: &Account, error: &AccountError) {
        self.report_account_error_for(account, error, TokenPurpose::Routing).await;
    }

    async fn report_account_error_for(&self, account: &Account, error: &AccountError, purpose: TokenPurpose) {
        let changed = {
            let mut state = self.state.write().await;
            state
                .pool
                .accounts
                .get_mut(&account.id)
                .filter(|a| purpose.allows(a) && a.same_secret(account))
                .is_some_and(|a| a.record_error_once(error))
        };
        if changed {
            self.notify_hub_sync();
        }
        self.log_account_error(account, error).await;
    }

    async fn authorize_codex(&self, token: &str) -> bool {
        let Some((account, user)) = self.verify_codex_jwt_identity(token).await else {
            return false;
        };
        if !pool::jwt_claims(token)["exp"].as_i64().is_some_and(|exp| exp > Utc::now().timestamp()) {
            return false;
        }
        let matches_login = |a: &Account| {
            !a.disabled
                && !a.api_key
                && a.lane == Lane::Codex
                && a.chatgpt_id.as_ref() == Some(&account)
                && a.chatgpt_user.as_ref() == Some(&user)
        };
        let candidates: Vec<_> = self
            .state
            .read()
            .await
            .pool
            .accounts
            .values()
            .filter(|a| matches_login(a))
            .map(|a| (a.id.clone(), a.provenance_manifest.clone()))
            .collect();
        let mut allowed = false;
        for (id, manifest) in candidates {
            if let Some(path) = &manifest {
                match self.provenance_enrollment_liveness(path).await {
                    EnrollmentLiveness::Enrolled => {}
                    EnrollmentLiveness::Removed => {
                        self.evict_provenance_openai(&id, path).await;
                        continue;
                    }
                    EnrollmentLiveness::Unknown => continue,
                }
            }
            allowed |=
                self.state.read().await.pool.accounts.get(&id).is_some_and(|a| a.provenance_manifest == manifest && matches_login(a));
        }
        allowed
    }

    async fn evict_provenance_openai(&self, id: &str, manifest: &Path) {
        let mut state = self.state.write().await;
        if state.pool.accounts.get(id).is_some_and(|a| a.provenance_manifest.as_deref() == Some(manifest)) {
            state.pool.accounts.remove(id);
            state.pool.revision += 1;
            self.notify_hub_sync();
        }
    }

    pub(crate) async fn verify_codex_jwt_identity(&self, token: &str) -> Option<(String, String)> {
        let (signed, signature) = token.rsplit_once('.').filter(|_| token.len() <= 32_768)?;
        let (header, payload) = signed.split_once('.')?;
        let (header, claims) = decode_jwt_segment(header).zip(decode_jwt_segment(payload))?;
        let kid = pool::text(&header, &["kid"]).filter(|id| id.len() <= 256)?;
        const AUDIENCE: &str = "https://api.openai.com/v1";
        let aud = &claims["aud"];
        let login = &claims["https://api.openai.com/auth"];
        let account = pool::text(login, &["chatgpt_account_id"])?;
        let user = pool::text(login, &["chatgpt_user_id"])?;
        if header["alg"] != "RS256"
            || claims["iss"] != "https://auth.openai.com"
            || !(aud == AUDIENCE || aud.as_array().is_some_and(|aud| aud.iter().any(|a| a == AUDIENCE)))
        {
            return None;
        }
        let signature = URL_SAFE_NO_PAD.decode(signature).ok()?;
        let mut keys = self.codex_keys.lock().await;
        let fresh = keys.fetched.is_some_and(|at| at.elapsed() < Duration::from_secs(3600));
        if (!fresh || jwk(&keys.jwks, kid).is_none()) && keys.attempted.is_none_or(|at| at.elapsed() >= Duration::from_secs(30)) {
            keys.attempted = Some(Instant::now());
            let url = self
                .management_mock
                .as_ref()
                .and_then(|base| base.join("/test/openai-jwks").ok())
                .map_or_else(|| "https://auth.openai.com/.well-known/jwks.json".to_owned(), |url| url.to_string());
            if let Ok(jwks) = provider_json(self.http.get(url)).await {
                keys.jwks = jwks;
                keys.fetched = Some(Instant::now());
            }
        }
        if keys.fetched.is_none_or(|at| at.elapsed() >= Duration::from_secs(3600)) {
            return None;
        }
        jwk(&keys.jwks, kid)?.verify(&ring::signature::RSA_PKCS1_2048_8192_SHA256, signed.as_bytes(), &signature).ok()?;
        Some((account.to_owned(), user.to_owned()))
    }

    async fn verify_pool_codex_identities(&self, provenance_only: bool) {
        let pending: Vec<_> = self
            .state
            .read()
            .await
            .pool
            .accounts
            .values()
            .filter(|a| {
                a.lane == Lane::Codex
                    && !a.api_key
                    && a.verified_codex_identity.is_none()
                    && (!provenance_only || a.provenance_manifest.is_some())
            })
            .map(|a| (a.id.clone(), a.access.clone()))
            .collect();
        let verified = futures_util::future::join_all(pending.into_iter().map(|(id, access)| async move {
            let identity = self.verify_codex_jwt_identity(&access).await?;
            Some((id, access, identity))
        }))
        .await;
        let mut state = self.state.write().await;
        for (id, access, identity) in verified.into_iter().flatten() {
            if let Some(account) = state.pool.accounts.get_mut(&id).filter(|a| a.access == access && a.lane == Lane::Codex && !a.api_key) {
                account.verified_codex_identity = Some(identity);
            }
        }
    }

    pub async fn discover_local_commands(&self) {
        let _last = self.local_discovery.lock().await;
        self.discover_local_commands_locked().await;
        self.state.write().await.pool.finish_startup_discovery(Utc::now());
        self.local_discovery_generation.fetch_add(1, Ordering::Release);
    }

    pub async fn refresh_local_commands(&self, min_interval: Duration) -> bool {
        let seen = self.local_discovery_generation.load(Ordering::Acquire);
        self.refresh_local_commands_since(min_interval, seen).await
    }

    async fn refresh_local_commands_since(&self, min_interval: Duration, seen: u64) -> bool {
        if !self.config.discover_local {
            return false;
        }
        let mut last = self.local_discovery.lock().await;
        if last.is_some_and(|at| at.elapsed() < min_interval) {
            // Reuse a pass completed since the caller's snapshot only while it is fresh.
            return self.local_discovery_generation.load(Ordering::Acquire) != seen;
        }
        self.discover_local_commands_locked().await;
        *last = Some(Instant::now());
        self.local_discovery_generation.fetch_add(1, Ordering::Release);
        true
    }

    async fn discover_local_commands_locked(&self) {
        if !self.config.discover_local {
            return;
        }
        let raw = read_local_opencode_auth().await;
        self.discover_local_commands_with_opencode(raw.as_ref()).await;
    }

    async fn discover_local_commands_with_opencode(&self, raw: Option<&Value>) {
        let mut candidates = raw.map_or_else(Vec::new, |raw| pool::parse_opencode_candidates(raw, &self.config.exclude_local_lanes));
        {
            let _guard = self.credential_changes.write().await;
            let manifests = if self.config.exclude_local_lanes.contains(&Lane::Codex) {
                Vec::new()
            } else {
                pool::provenance_openai_manifests(&self.config, &self.source_user)
            };
            let cached: Vec<_> = self
                .state
                .read()
                .await
                .pool
                .accounts
                .values()
                .filter(|a| a.lane == Lane::Codex)
                .filter_map(|a| Some((a.id.clone(), a.provenance_manifest.clone()?)))
                .collect();
            let loaded = futures_util::future::join_all(manifests.into_iter().map(|(enrollment, path)| async move {
                let access = self.fetch_provenance_openai_access(&path, None).await?;
                let mut next = access.into_account(&enrollment, path)?;
                next.verified_codex_identity = self.verify_codex_jwt_identity(&next.access).await;
                Some(next)
            }))
            .await;
            if !cached.is_empty() || loaded.iter().any(Option::is_some) {
                self.verify_pool_codex_identities(false).await;
            }
            futures_util::future::join_all(
                candidates.iter_mut().flat_map(|row| &mut row.accounts).filter(|a| a.lane == Lane::Codex && !a.api_key).map(
                    |a| async move {
                        a.verified_codex_identity = self.verify_codex_jwt_identity(&a.access).await;
                    },
                ),
            )
            .await;
            {
                let mut state = self.state.write().await;
                let revision = state.pool.revision;
                pool::reconcile_codex_against_provenance(&mut state.pool, &self.config);
                let accepted: Vec<&Account> =
                    loaded.iter().flatten().filter(|next| pool::accepts_provenance_update(&state.pool, next)).collect();
                pool::add_opencode_candidates_with_provenance(&mut state.pool, candidates, &accepted);
                for next in loaded.iter().flatten() {
                    pool::add_provenance_openai(&mut state.pool, &self.config, next.clone());
                }
                if state.pool.revision != revision {
                    self.notify_hub_sync();
                }
            }
            for (id, path) in cached {
                if !loaded.iter().flatten().any(|a| a.id == id && a.provenance_manifest.as_ref() == Some(&path))
                    && self.provenance_enrollment_liveness(&path).await == EnrollmentLiveness::Removed
                {
                    self.evict_provenance_openai(&id, &path).await;
                }
            }
        }
        if self.config.exclude_local_lanes.contains(&Lane::Google) {
            return;
        }
        let manifests = pool::provenance_google_manifests(&self.config, &self.source_user);
        let loaded = futures_util::future::join_all(manifests.into_iter().map(|(label, path)| async move {
            Some((
                label,
                Self::provenance_oauth(self.config.provenance_oauth_bin.as_deref(), &path, &["agy-token"], Duration::from_secs(5)).await?,
            ))
        }))
        .await;
        let mut state = self.state.write().await;
        let revision = state.pool.revision;
        let before = state.pool.accounts.len();
        for (label, raw) in loaded.into_iter().flatten() {
            pool::add_provenance_google(&mut state.pool, &label, raw);
        }
        if state.pool.accounts.len() != before {
            state.pool.revision += 1;
        }
        if state.pool.revision != revision {
            self.notify_hub_sync();
        }
    }

    async fn google_tokeninfo(&self, token: &str) -> Result<Value, &'static str> {
        let tokeninfo_url = self
            .management_mock
            .as_ref()
            .and_then(|base| base.join("/test/google-tokeninfo").ok())
            .map_or_else(|| "https://oauth2.googleapis.com/tokeninfo".to_owned(), |url| url.to_string());
        provider_json(self.http.post(tokeninfo_url).form(&[("access_token", token)])).await
    }

    async fn google_token_email(&self, token: &str) -> Option<String> {
        let info = self.google_tokeninfo(token).await.ok()?;
        let verified = info["email_verified"] == true || info["email_verified"] == "true";
        verified.then(|| pool::text(&info, &["email"]).map(str::to_owned)).flatten()
    }

    async fn hydrate_google_metadata(&self) {
        self.hydrate_missing_google_metadata(true, TokenPurpose::QuotaProbe).await;
    }

    async fn hydrate_missing_google_metadata(&self, include_project: bool, purpose: TokenPurpose) {
        let missing: Vec<Account> = {
            let state = self.state.read().await;
            state
                .pool
                .accounts
                .values()
                .filter(|a| {
                    purpose.allows(a) && a.needs_google_metadata() && (include_project || (a.email.is_none() && a.google_client.is_some()))
                })
                .cloned()
                .collect()
        };
        if missing.is_empty() {
            return;
        }
        let resolved = futures_util::future::join_all(missing.into_iter().map(|account| async move {
            let mut account = self.token_account_for(&account, false, purpose).await.ok()?;
            let base = account.base.clone();
            let lookup = async |access: &str, email, project| {
                tokio::join!(async { if email { self.google_token_email(access).await } else { None } }, async {
                    if project { self.google_project_id(base.as_ref(), access).await } else { None }
                },)
            };
            let need_email = account.email.is_none();
            let need_project = include_project && account.project.is_none();
            let (mut email, mut project) = lookup(&account.access, need_email, need_project).await;
            let retry_email = need_email && email.is_none();
            let retry_project = need_project && project.is_none();
            if (retry_email || retry_project)
                && account.refresh.is_some()
                && let Ok(fresh) = self.token_account_for(&account, true, purpose).await
                && fresh.access != account.access
            {
                account = fresh;
                let (found_email, found_project) = lookup(&account.access, retry_email, retry_project).await;
                email = email.or(found_email);
                project = project.or(found_project);
            }
            Some((account, email, project))
        }))
        .await;
        let mut state = self.state.write().await;
        let before = state.pool.revision;
        for (account, email, project) in resolved.into_iter().flatten() {
            if let Some(current) =
                state.pool.accounts.get_mut(&account.id).filter(|c| purpose.allows(c) && !c.api_key && c.same_credential(&account))
            {
                let email_changed = current.email.is_none() && email.is_some();
                if email_changed {
                    current.email = email;
                }
                let project_changed = project.is_some() && current.set_google_project(project);
                if email_changed || project_changed {
                    state.pool.refresh_account_settings(&account.id);
                }
                if project_changed {
                    state.pool.rolling_touches.forget(&account.id);
                    state.pool.restore_discovered_cooldowns(Utc::now());
                    state.pool.revision += 1;
                }
            }
        }
        if state.pool.revision != before {
            drop(state);
            self.persist_cooldown_state().await;
        }
    }

    async fn authorize_google(&self, token: &str) -> bool {
        if token.is_empty() || token.len() > 32_768 || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return false;
        }
        let matches_pool = |pool: &Pool, client_id: &str, email: &str| {
            pool.accounts.values().any(|a| {
                !a.disabled
                    && !a.api_key
                    && a.lane == Lane::Google
                    && a.google_client.as_deref() == Some(client_id)
                    && a.email.as_deref().is_some_and(|e| e.eq_ignore_ascii_case(email))
            })
        };
        {
            let state = self.state.read().await;
            if state.pool.accounts.values().any(|a| {
                !a.disabled && !a.api_key && a.lane == Lane::Google && !a.access.is_empty() && config::matches_secret(&a.access, token)
            }) {
                return true;
            }
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        {
            let now = Instant::now();
            let mut cache = self.google_tokens.lock().await;
            cache.retain(|_, entry| entry.expires > now);
            if let Some(entry) = cache.get(&digest) {
                let client_id = entry.client_id.clone();
                let email = entry.email.clone();
                drop(cache);
                return matches_pool(&self.state.read().await.pool, &client_id, &email);
            }
        }
        // Remember the generation before reading the pool or awaiting tokeninfo.
        // An overlapping reload can finish discovery before its metadata is hydrated.
        let discovery_seen = self.local_discovery_generation.load(Ordering::Acquire);
        let reload_interval = Duration::from_secs(15);
        self.hydrate_missing_google_metadata(false, TokenPurpose::Routing).await;
        let has_pool_candidates = |pool: &Pool| {
            pool.accounts
                .values()
                .any(|a| !a.disabled && !a.api_key && a.lane == Lane::Google && a.google_client.is_some() && a.email.is_some())
        };
        let mut has_candidates = has_pool_candidates(&self.state.read().await.pool);
        let mut refreshed = false;
        if !has_candidates && self.refresh_local_commands_since(reload_interval, discovery_seen).await {
            refreshed = true;
            self.hydrate_missing_google_metadata(false, TokenPurpose::Routing).await;
            has_candidates = has_pool_candidates(&self.state.read().await.pool);
        }
        if !has_candidates {
            return false;
        }
        let Ok(info) = self.google_tokeninfo(token).await else {
            return false;
        };
        let verified = info["email_verified"] == true || info["email_verified"] == "true";
        let Some(email) = verified.then(|| pool::text(&info, &["email"])).flatten() else {
            return false;
        };
        let Some(expires_in) =
            info["expires_in"].as_u64().or_else(|| info["expires_in"].as_str().and_then(|s| s.parse::<u64>().ok())).filter(|n| *n > 0)
        else {
            return false;
        };
        let clients: Vec<&str> = [pool::text(&info, &["aud"]), pool::text(&info, &["azp"])].into_iter().flatten().collect();
        let mut matched_client = {
            let state = self.state.read().await;
            clients.iter().copied().find(|client_id| matches_pool(&state.pool, client_id, email)).map(str::to_owned)
        };
        if matched_client.is_none() && !refreshed && self.refresh_local_commands_since(reload_interval, discovery_seen).await {
            self.hydrate_missing_google_metadata(false, TokenPurpose::Routing).await;
            let state = self.state.read().await;
            matched_client = clients.iter().copied().find(|client_id| matches_pool(&state.pool, client_id, email)).map(str::to_owned);
        }
        let Some(client_id) = matched_client else {
            return false;
        };
        let now = Instant::now();
        let mut cache = self.google_tokens.lock().await;
        cache.retain(|_, entry| entry.expires > now);
        if cache.len() >= 256
            && !cache.contains_key(&digest)
            && let Some(oldest) = cache.iter().min_by_key(|(_, entry)| entry.expires).map(|(k, _)| *k)
        {
            cache.remove(&oldest);
        }
        cache.insert(
            digest,
            VerifiedGoogleToken { expires: now + Duration::from_secs(expires_in.clamp(1, 3600)), client_id, email: email.to_owned() },
        );
        true
    }

    #[cfg(test)]
    async fn token(&self, a: &Account, force: bool) -> Result<String, Box<AccountError>> {
        self.token_account(a, force).await.map(|a| a.access)
    }

    async fn token_account(&self, a: &Account, force: bool) -> Result<Account, Box<AccountError>> {
        self.token_account_for(a, force, TokenPurpose::Routing).await
    }

    async fn oauth_lock(&self, id: &str) -> Arc<Mutex<()>> {
        let mut locks = self.oauth_refresh.lock().await;
        if let Some(lock) = locks.get(id).and_then(Weak::upgrade) {
            return lock;
        }
        locks.retain(|_, lock| lock.strong_count() != 0);
        let lock = Arc::new(Mutex::new(()));
        locks.insert(id.to_owned(), Arc::downgrade(&lock));
        lock
    }

    async fn record_recent_error(&self, error: RecentUpstreamError) {
        let mut state = self.state.write().await;
        if state.recent_errors.len() == 50 {
            state.recent_errors.pop_back();
        }
        state.recent_errors.push_front(error);
    }

    async fn provenance_oauth<T: serde::de::DeserializeOwned>(
        configured_bin: Option<&Path>,
        path: &Path,
        args: &[&str],
        timeout: Duration,
    ) -> Option<T> {
        use std::process::Stdio;
        use tokio::io::AsyncReadExt;

        let limit = if args == ["status"] { 64 * 1024 } else { 2 * 1024 * 1024 };
        let candidates: &[&Path] = match configured_bin {
            Some(bin) => &[bin],
            None => &[Path::new("provenance-oauth"), Path::new("/run/current-system/sw/bin/provenance-oauth")],
        };
        for bin in candidates {
            let mut child = match tokio::process::Command::new(bin)
                .arg("--config")
                .arg(path)
                .args(args)
                .env_clear()
                .envs(
                    ["PATH", "HOME", "USER", "XDG_RUNTIME_DIR", "XDG_STATE_HOME"]
                        .into_iter()
                        .filter_map(|key| std::env::var_os(key).map(|value| (key, value))),
                )
                .stdin(Stdio::null())
                .stderr(Stdio::null())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
            {
                Ok(child) => child,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return None,
            };
            let result = tokio::time::timeout(timeout, async {
                let mut stdout = Vec::new();
                child.stdout.take()?.take((limit + 1) as u64).read_to_end(&mut stdout).await.ok()?;
                (stdout.len() <= limit && child.wait().await.ok()?.success()).then_some(stdout)
            })
            .await;
            if let Ok(Some(stdout)) = result {
                return serde_json::from_slice(&stdout).ok();
            }
            let _ = child.kill().await;
            let _ = child.wait().await;
            return None;
        }
        None
    }

    async fn provenance_enrollment_liveness(&self, manifest: &Path) -> EnrollmentLiveness {
        use EnrollmentLiveness::*;
        match tokio::fs::try_exists(manifest).await {
            Ok(false) => return Removed,
            Err(_) => return Unknown,
            Ok(true) => {}
        }
        let status =
            Self::provenance_oauth::<Value>(self.config.provenance_oauth_bin.as_deref(), manifest, &["status"], Duration::from_secs(5))
                .await;
        match status.as_ref().and_then(|value| value.get("state")).and_then(Value::as_str) {
            Some("enrolled") => Enrolled,
            Some("removed" | "reauthorization-required") => Removed,
            _ => Unknown,
        }
    }

    async fn fetch_provenance_openai_access(
        &self,
        manifest: &Path,
        rejected_access_sha256: Option<&str>,
    ) -> Option<ProvenanceOpenAiAccess> {
        let bin = self.config.provenance_oauth_bin.clone();
        let manifest = manifest.to_owned();
        let rejected = rejected_access_sha256.map(str::to_owned);
        let (send, receive) = tokio::sync::oneshot::channel();
        // A dropped request must not interrupt the helper's locked refresh exchange.
        tokio::spawn(async move {
            let args: &[&str] = if let Some(hash) = rejected.as_deref() {
                &["access", "--proxy", "--refresh-if-access-sha256", hash]
            } else {
                &["access", "--proxy"]
            };
            let _ = send.send(Self::provenance_oauth(bin.as_deref(), &manifest, args, Duration::from_secs(15)).await);
        });
        receive.await.ok().flatten()
    }

    pub(crate) async fn token_holding_credential_read(&self, a: &Account, force: bool) -> Result<String, Box<AccountError>> {
        self.token_account_for_inner(a, force, TokenPurpose::Routing, false).await.map(|a| a.access)
    }

    async fn token_account_for(&self, a: &Account, force: bool, purpose: TokenPurpose) -> Result<Account, Box<AccountError>> {
        self.token_account_for_inner(a, force, purpose, true).await
    }

    async fn token_account_for_inner(
        &self,
        a: &Account,
        force: bool,
        purpose: TokenPurpose,
        acquire_credential_read: bool,
    ) -> Result<Account, Box<AccountError>> {
        let auth_error = |message| {
            let kind = if force { AccountErrorKind::Other } else { AccountErrorKind::AuthExpired };
            Box::new(local_error(kind, AccountErrorSource::OAuthRefresh, message))
        };
        let superseded =
            || Box::new(local_error(AccountErrorKind::Other, AccountErrorSource::OAuthRefresh, "credential changed or was disabled"));
        if !purpose.allows(a) {
            return Err(superseded());
        }
        if a.api_key || a.lane == Lane::Go {
            return if force { Err(auth_error("credential renewal is unavailable for this provider")) } else { Ok(a.clone()) };
        }
        let expired = |message| Box::new(local_error(AccountErrorKind::AuthExpired, AccountErrorSource::OAuthRefresh, message));
        if a.lane == Lane::Codex
            && let Some(manifest) = &a.provenance_manifest
        {
            match self.provenance_enrollment_liveness(manifest).await {
                EnrollmentLiveness::Enrolled => {}
                EnrollmentLiveness::Removed => {
                    self.evict_provenance_openai(&a.id, manifest).await;
                    return Err(expired("provenance OpenAI enrollment was removed"));
                }
                EnrollmentLiveness::Unknown => {
                    return Err(Box::new(local_error(
                        AccountErrorKind::UpstreamUnavailable,
                        AccountErrorSource::OAuthRefresh,
                        "could not verify provenance OpenAI enrollment",
                    )));
                }
            }
        }
        let valid = |a: &Account| !a.access.is_empty() && a.expires.is_none_or(|expires| expires > Utc::now() + TimeDelta::seconds(30));
        if !force && valid(a) {
            return Ok(a.clone());
        }
        let _changes = if acquire_credential_read { Some(self.credential_changes.read().await) } else { None };
        let lock = self.oauth_lock(&a.id).await;
        let _guard = lock.lock().await;
        let current = self
            .state
            .read()
            .await
            .pool
            .find(&a.id)
            .filter(|c| {
                purpose.allows(c)
                    && if a.provenance_manifest.is_some() || c.provenance_manifest.is_some() {
                        a.provenance_manifest == c.provenance_manifest
                            && a.lane == Lane::Codex
                            && c.lane == Lane::Codex
                            && a.accepts_provenance_openai(c)
                    } else {
                        c.same_credential(a)
                    }
            })
            .cloned()
            .ok_or_else(superseded)?;
        if (!force || current.access != a.access) && valid(&current) {
            return Ok(current);
        }
        if current.lane == Lane::Codex
            && let Some(manifest) = &current.provenance_manifest
        {
            let rejected = force.then(|| hex::encode(Sha256::digest(a.access.as_bytes())));
            let access = self.fetch_provenance_openai_access(manifest, rejected.as_deref()).await.ok_or_else(|| {
                let kind = if force { AccountErrorKind::UpstreamUnavailable } else { AccountErrorKind::AuthExpired };
                Box::new(local_error(kind, AccountErrorSource::OAuthRefresh, "provenance OpenAI access unavailable"))
            })?;
            if force && access.access_token == a.access {
                return Err(expired("provenance OpenAI returned the rejected access token"));
            }
            let mut next = access
                .into_account(&current.id, manifest.clone())
                .filter(|next| current.accepts_provenance_openai(next))
                .ok_or_else(|| expired("provenance OpenAI identity could not be verified"))?;
            let unchanged = next.access == current.access;
            if !valid(&next) {
                return Err(expired("provenance OpenAI returned an expiring access token"));
            }
            next.verified_codex_identity = self.verify_codex_jwt_identity(&next.access).await;
            let mut state = self.state.write().await;
            let entry = state
                .pool
                .accounts
                .get_mut(&current.id)
                .filter(|entry| {
                    purpose.allows(entry) && entry.provenance_manifest == current.provenance_manifest && entry.same_secret(&current)
                })
                .ok_or_else(superseded)?;
            if !unchanged && entry.error_generation == current.error_generation {
                if entry.clear_account_error() || entry.probe_failed {
                    self.notify_hub_sync();
                }
                entry.probe_failed = false;
            }
            entry.update_provenance_openai(next);
            return state.pool.refresh_account_settings(&current.id).cloned().ok_or_else(superseded);
        }
        if matches!(a.lane, Lane::Claude | Lane::Codex) {
            let usable = |next: &Account| {
                next.lane == current.lane
                    && !next.api_key
                    && valid(next)
                    && (current.lane != Lane::Codex || codex_reload_matches(&current, next))
                    && next.organization.as_ref().zip(current.organization.as_ref()).is_none_or(|(x, y)| x == y)
            };
            let mut discovered_conflicts = Vec::new();
            let mut updated = if current.local {
                let (reloaded, conflicts) = Pool::reload_local_with_conflicts(&self.config, &current);
                discovered_conflicts.extend(conflicts);
                reloaded
            } else {
                Pool::reload_file(&self.config, &current)
            }
            .filter(usable);
            if current.local
                && self.config.discover_local
                && !self.config.exclude_local_lanes.contains(&current.lane)
                && let Some(raw) = read_local_opencode_auth().await
            {
                // Always inspect OpenCode auth for newly discovered API-key conflicts,
                // even when a disk credential already changed its access token.
                let mut found = Pool::default();
                pool::add_opencode(&mut found, &raw, &self.config.exclude_local_lanes);
                discovered_conflicts.extend(found.collect_api_key_conflict_fps());
                if updated.as_ref().is_none_or(|next| next.access == current.access) {
                    updated = found
                        .accounts
                        .get(&current.id)
                        .filter(|next| !found.is_api_key_conflicted(next) && usable(next))
                        .cloned()
                        .or(updated);
                }
            }
            let mut state = self.state.write().await;
            state.pool.merge_api_key_conflict_fps(&discovered_conflicts);
            let reloaded = updated
                .map(|mut next| {
                    state.pool.apply_account_settings(&mut next);
                    next
                })
                .filter(|next| purpose.allows(next) && !state.pool.is_api_key_conflicted(next));
            let unchanged = reloaded.as_ref().is_some_and(|next| next.access == current.access);
            if let Some(updated) = reloaded
                && (!force || updated.access != current.access)
            {
                let entry = state
                    .pool
                    .accounts
                    .get_mut(&a.id)
                    .filter(|entry| entry.same_secret(&current) && purpose.allows(entry))
                    .ok_or_else(superseded)?;
                if !entry.same_secret(&updated) && entry.error_generation == current.error_generation {
                    let cleared = entry.clear_account_error() || entry.probe_failed;
                    entry.probe_failed = false;
                    if cleared {
                        self.notify_hub_sync();
                    }
                }
                entry.replace_access(updated.access);
                entry.replace_refresh(updated.refresh);
                entry.codex_oauth_explicit = updated.codex_oauth_explicit;
                entry.expires = updated.expires;
                entry.source_fingerprint = updated.source_fingerprint;
                entry.email = updated.email.or_else(|| entry.email.take());
                entry.priority = updated.priority;
                entry.weight = updated.weight;
                entry.note = updated.note;
                entry.auth_plan = updated.auth_plan;
                entry.auth_multiplier = updated.auth_multiplier;
                entry.observed_plan = updated.observed_plan.or_else(|| entry.observed_plan.take());
                return state.pool.refresh_account_settings(&a.id).cloned().ok_or_else(superseded);
            }
            let can_refresh_codex = !current.local
                && current.lane == Lane::Codex
                && !current.api_key
                && current.refresh.as_deref().is_some_and(|token| !token.is_empty() && token != "spillway-pool")
                && !state.pool.is_api_key_conflicted(&current);
            let unchanged = unchanged
                .then(|| state.pool.accounts.get(&a.id).filter(|entry| purpose.allows(entry) && entry.same_secret(&current)).cloned())
                .flatten();
            drop(state);
            if can_refresh_codex {
                return self.refresh_codex_oauth(&current, purpose).await;
            }
            if let Some(unchanged) = unchanged {
                // Let the caller classify the original 401, not a reload failure.
                return Ok(unchanged);
            }
            return Err(auth_error("no usable credential found on reload"));
        }
        let (Some(refresh), Some(id), Some(secret)) = (&current.refresh, &current.google_client, &current.google_secret) else {
            return Err(auth_error("Google OAuth refresh fields unavailable"));
        };
        let token_url = self
            .management_mock
            .as_ref()
            .and_then(|base| base.join("/test/google-token").ok())
            .map_or_else(|| "https://oauth2.googleapis.com/token".to_owned(), |url| url.to_string());
        let refreshed = async {
            let response = self
                .http
                .post(token_url)
                .form(&[("grant_type", "refresh_token"), ("client_id", id), ("client_secret", secret), ("refresh_token", refresh)])
                .timeout(Duration::from_secs(12))
                .send()
                .await
                .map_err(|_| {
                    local_error(AccountErrorKind::UpstreamUnavailable, AccountErrorSource::OAuthRefresh, "Google OAuth request failed.")
                })?;
            let status = response.status();
            if !status.is_success() {
                let bytes = error_body(response).await;
                return Err(classify_oauth_error(Lane::Google, status, &bytes, &account_secrets(&current)));
            }
            let body = provider_response_json(response)
                .await
                .map_err(|message| local_error(AccountErrorKind::UpstreamUnavailable, AccountErrorSource::OAuthRefresh, message))?;
            let access = body["access_token"]
                .as_str()
                .filter(|s| !s.is_empty() && s.len() <= 32_768 && s.bytes().all(|b| b.is_ascii_graphic()))
                .ok_or_else(|| {
                    local_error(AccountErrorKind::Other, AccountErrorSource::OAuthRefresh, "Google OAuth did not return a usable token.")
                })?
                .to_owned();
            Ok((access, body["expires_in"].as_i64().unwrap_or(3600).clamp(60, 86400)))
        }
        .await;
        let (access, expires_in) = match refreshed {
            Ok(result) => result,
            Err(error) => {
                self.report_account_error_for(&current, &error, purpose).await;
                return Err(Box::new(error));
            }
        };
        let mut state = self.state.write().await;
        let next = state.pool.accounts.get_mut(&a.id).filter(|n| n.same_secret(&current) && purpose.allows(n)).ok_or_else(superseded)?;
        if next.access != access
            && next.error_generation == current.error_generation
            && next.last_error.as_ref().is_none_or(|err| !err.kind.is_blocking() || err.kind == AccountErrorKind::AuthExpired)
        {
            let cleared = next.clear_account_error() || next.probe_failed;
            next.probe_failed = false;
            if cleared {
                self.notify_hub_sync();
            }
        }
        next.replace_access(access);
        next.expires = Some(Utc::now() + TimeDelta::seconds(expires_in));
        Ok(next.clone())
    }

    async fn refresh_codex_oauth(&self, current: &Account, purpose: TokenPurpose) -> Result<Account, Box<AccountError>> {
        let superseded =
            || Box::new(local_error(AccountErrorKind::Other, AccountErrorSource::OAuthRefresh, "credential changed or was disabled"));
        let Some(refresh) = current.refresh.as_deref().filter(|token| !token.is_empty() && *token != "spillway-pool") else {
            return Err(Box::new(local_error(
                AccountErrorKind::AuthExpired,
                AccountErrorSource::OAuthRefresh,
                "OpenAI OAuth refresh token unavailable",
            )));
        };
        let client_id = current.codex_client_id.as_deref().unwrap_or(CODEX_OAUTH_CLIENT_ID);
        let token_url = self
            .management_mock
            .as_ref()
            .and_then(|base| base.join("/test/codex-token").ok())
            .map_or_else(|| "https://auth.openai.com/oauth/token".to_owned(), |url| url.to_string());
        let refreshed = async {
            let response = self
                .http
                .post(token_url)
                .form(&[("grant_type", "refresh_token"), ("refresh_token", refresh), ("client_id", client_id)])
                .timeout(Duration::from_secs(12))
                .send()
                .await
                .map_err(|_| {
                    local_error(AccountErrorKind::UpstreamUnavailable, AccountErrorSource::OAuthRefresh, "OpenAI OAuth request failed.")
                })?;
            let status = response.status();
            if !status.is_success() {
                let bytes = error_body(response).await;
                return Err(classify_oauth_error(Lane::Codex, status, &bytes, &account_secrets(current)));
            }
            let body = provider_response_json(response)
                .await
                .map_err(|message| local_error(AccountErrorKind::UpstreamUnavailable, AccountErrorSource::OAuthRefresh, message))?;
            let valid_token = |raw: Option<&str>| {
                raw.filter(|s| !s.is_empty() && s.len() <= 32_768 && s.bytes().all(|b| b.is_ascii_graphic())).map(str::to_owned)
            };
            let access = valid_token(body["access_token"].as_str()).ok_or_else(|| {
                local_error(AccountErrorKind::Other, AccountErrorSource::OAuthRefresh, "OpenAI OAuth did not return a usable token.")
            })?;
            let next_refresh = valid_token(body["refresh_token"].as_str()).unwrap_or_else(|| refresh.to_owned());
            let id_token = valid_token(body["id_token"].as_str());
            let access_claims = pool::jwt_claims(&access);
            let claims = id_token.as_deref().map(pool::jwt_claims).unwrap_or_else(|| access_claims.clone());
            let access_chat = &access_claims["https://api.openai.com/auth"];
            let chat = &claims["https://api.openai.com/auth"];
            let chatgpt_id = pool::text(access_chat, &["chatgpt_account_id"])
                .or_else(|| pool::text(chat, &["chatgpt_account_id"]))
                .map(str::to_owned)
                .or_else(|| current.chatgpt_id.clone());
            let chatgpt_user = pool::text(access_chat, &["chatgpt_user_id"])
                .or_else(|| pool::text(chat, &["chatgpt_user_id"]))
                .map(str::to_owned)
                .or_else(|| current.chatgpt_user.clone());
            let email = pool::text(&claims, &["email"]).map(str::to_owned);
            let plan = pool::text(chat, &["chatgpt_plan_type"]).map(str::to_owned);
            let jwt_exp = access_claims["exp"].as_i64().and_then(|ts| DateTime::from_timestamp(ts, 0));
            let expires_in = body["expires_in"].as_i64().map(|secs| Utc::now() + TimeDelta::seconds(secs.clamp(60, 30 * 86400)));
            let expires = jwt_exp.or(expires_in).or_else(|| Some(Utc::now() + TimeDelta::hours(1)));
            let mut candidate = current.clone();
            candidate.access.clone_from(&access);
            candidate.refresh = Some(next_refresh.clone());
            candidate.chatgpt_id.clone_from(&chatgpt_id);
            candidate.chatgpt_user.clone_from(&chatgpt_user);
            if !codex_reload_matches(current, &candidate) {
                return Err(local_error(
                    AccountErrorKind::AuthExpired,
                    AccountErrorSource::OAuthRefresh,
                    "OpenAI OAuth refresh returned a credential for a different account.",
                ));
            }
            Ok((access, next_refresh, id_token, expires, chatgpt_id, chatgpt_user, email, plan))
        }
        .await;
        let (access, next_refresh, id_token, expires, chatgpt_id, chatgpt_user, email, plan) = match refreshed {
            Ok(result) => result,
            Err(error) => {
                self.report_account_error_for(current, &error, purpose).await;
                return Err(Box::new(error));
            }
        };
        let saved_fingerprint = match self.persist_codex_auth_file(
            current,
            &access,
            &next_refresh,
            id_token.as_deref(),
            expires,
            chatgpt_id.as_deref(),
        ) {
            Ok(fingerprint) => fingerprint,
            Err(err) => {
                tracing::error!(account = %safe_label(current), error = %err, "failed to persist rotated OpenAI OAuth token to auth_dir");
                None
            }
        };
        let mut state = self.state.write().await;
        let next =
            state.pool.accounts.get_mut(&current.id).filter(|n| n.same_secret(current) && purpose.allows(n)).ok_or_else(superseded)?;
        if next.access != access
            && next.error_generation == current.error_generation
            && next.last_error.as_ref().is_none_or(|err| !err.kind.is_blocking() || err.kind == AccountErrorKind::AuthExpired)
        {
            let cleared = next.clear_account_error() || next.probe_failed;
            next.probe_failed = false;
            if cleared {
                self.notify_hub_sync();
            }
        }
        next.replace_access(access);
        next.replace_refresh(Some(next_refresh));
        next.codex_oauth_explicit = true;
        next.expires = expires;
        if next.chatgpt_id.is_none() {
            next.chatgpt_id = chatgpt_id;
        }
        if next.chatgpt_user.is_none() {
            next.chatgpt_user = chatgpt_user;
        }
        if next.email.is_none() {
            next.email = email;
        }
        if plan.is_some() {
            next.observed_plan = plan;
        }
        next.source_fingerprint = saved_fingerprint.or_else(|| Some(next.compute_source_fingerprint(id_token.as_deref())));
        state.pool.refresh_account_settings(&current.id).cloned().ok_or_else(superseded)
    }

    fn persist_codex_auth_file(
        &self,
        current: &Account,
        access: &str,
        refresh: &str,
        id_token: Option<&str>,
        expires: Option<DateTime<Utc>>,
        chatgpt_id: Option<&str>,
    ) -> Result<Option<String>> {
        ensure!(!current.local && pool::filename(&current.name), "cannot persist non-file credential");
        let path = self.config.auth_dir.join(&current.name);
        let original = config::read_text(&path)?.unwrap_or_default();
        let mut saved = config::json_object(&original)?;
        saved.entry("type").or_insert_with(|| serde_json::json!("codex"));
        saved.entry("auth_mode").or_insert_with(|| serde_json::json!("chatgpt"));
        if let Some(tokens) = saved.get_mut("tokens").and_then(Value::as_object_mut) {
            tokens.insert("access_token".into(), serde_json::json!(access));
            tokens.insert("refresh_token".into(), serde_json::json!(refresh));
            if let Some(id_token) = id_token {
                tokens.insert("id_token".into(), serde_json::json!(id_token));
            }
            if let Some(account_id) = chatgpt_id {
                tokens.insert("account_id".into(), serde_json::json!(account_id));
            }
            for stale in ["access", "accessToken", "access_token", "refresh", "refreshToken", "refresh_token"] {
                saved.remove(stale);
            }
        } else {
            for stale in ["access", "accessToken", "token", "refresh", "refreshToken", "accountId"] {
                saved.remove(stale);
            }
            saved.insert("access_token".into(), serde_json::json!(access));
            saved.insert("refresh_token".into(), serde_json::json!(refresh));
            if let Some(id_token) = id_token {
                saved.insert("id_token".into(), serde_json::json!(id_token));
            }
            if let Some(account_id) = chatgpt_id {
                saved.insert("account_id".into(), serde_json::json!(account_id));
            }
        }
        for stale in ["expiresAt", "expiry", "expired", "expires"] {
            saved.remove(stale);
        }
        if let Some(expires) = expires {
            saved.insert("expires_at".into(), serde_json::json!(expires.to_rfc3339()));
        }
        saved.insert("last_refresh".into(), serde_json::json!(Utc::now().to_rfc3339()));
        let saved = Value::Object(saved);
        let fingerprint = pool::parse_credentials(&current.name, &saved, false)?
            .into_iter()
            .find(|a| a.id == current.id)
            .and_then(|a| a.source_fingerprint);
        config::write_private(&path, &serde_json::to_vec_pretty(&saved)?, true)?;
        Ok(fingerprint)
    }

    async fn schedule_usage_refresh(self: &Arc<Self>, id: String) {
        self.schedule_usage_refresh_on_origin(id, None).await;
    }

    async fn schedule_usage_refresh_on_origin(self: &Arc<Self>, id: String, origin_override: Option<reqwest::Url>) {
        self.queue_usage_refresh((id, origin_override), None).await;
    }

    async fn schedule_touched_usage_refresh(self: &Arc<Self>, account: Account, origin_override: Option<reqwest::Url>) {
        self.queue_usage_refresh((account.id.clone(), origin_override), Some(account)).await;
    }

    async fn queue_usage_refresh(self: &Arc<Self>, key: ProbeKey, touched_account: Option<Account>) {
        let id = &key.0;
        const INTERVAL: Duration = Duration::from_secs(15);
        let now = Instant::now();
        let fresh_after = touched_account.is_some();
        let touched = touched_account.map(|account| (now, account));
        let mut state = self.state.write().await;
        state.usage_refreshes.retain(|_, refresh| refresh.running || now.saturating_duration_since(refresh.started) < INTERVAL);
        if !state
            .pool
            .accounts
            .get(id)
            .is_some_and(|a| !a.disabled && a.can_probe_quota() && touched.as_ref().is_none_or(|(_, expected)| a.same_credential(expected)))
        {
            return;
        }
        let earliest = if let Some(refresh) = state.usage_refreshes.get_mut(&key) {
            if refresh.running {
                refresh.follow_up |= fresh_after;
                if let Some(touched) = touched {
                    refresh.touched = Some(touched);
                }
                return;
            }
            if !fresh_after {
                return;
            }
            refresh.running = true;
            refresh.touched = touched;
            refresh.started + INTERVAL
        } else {
            state.usage_refreshes.insert(key.clone(), UsageRefresh { started: now, running: true, follow_up: false, touched });
            now
        };
        drop(state);
        let proxy = self.clone();
        tokio::spawn(async move {
            let mut earliest = earliest;
            loop {
                if earliest > Instant::now() {
                    tokio::time::sleep_until(earliest.into()).await;
                }
                let started = Instant::now();
                let (account, min_started) = {
                    let mut state = proxy.state.write().await;
                    let refresh = state.usage_refreshes.get_mut(&key).unwrap();
                    refresh.started = started;
                    refresh.follow_up = false;
                    let touched = refresh.touched.take();
                    let min_started = touched.as_ref().map(|(at, _)| *at);
                    let account = state
                        .pool
                        .accounts
                        .get(&key.0)
                        .filter(|a| {
                            !a.disabled && a.can_probe_quota() && touched.as_ref().is_none_or(|(_, expected)| a.same_credential(expected))
                        })
                        .cloned();
                    (account, min_started)
                };
                if let Some(account) = account {
                    let _ = proxy.refresh_usage_since(&account, min_started, key.1.as_ref()).await;
                }
                let mut state = proxy.state.write().await;
                let refresh = state.usage_refreshes.get_mut(&key).unwrap();
                if !refresh.follow_up {
                    refresh.running = false;
                    break;
                }
                earliest = started + INTERVAL;
            }
        });
    }

    async fn oauth_usage_json(
        &self,
        account: &mut Account,
        request: impl Fn(&Account) -> reqwest::RequestBuilder,
    ) -> Result<Value, Box<AccountError>> {
        let send = |account: &Account| request(account).timeout(Duration::from_secs(12)).send();
        let mut response = send(account).await.map_err(|_| probe_transport_error())?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED && !account.api_key {
            match self.token_account_for(account, true, TokenPurpose::QuotaProbe).await {
                Ok(fresh) if fresh.access != account.access => {
                    *account = fresh;
                    response = send(account).await.map_err(|_| probe_transport_error())?;
                }
                Err(error) => return Err(error),
                Ok(fresh) => {
                    *account = fresh;
                    return Err(unchanged_quota_credential());
                }
            }
        }
        quota_response_json(account, Ok(response)).await
    }

    fn antigravity_hosts(&self, base: Option<&reqwest::Url>) -> Vec<reqwest::Url> {
        if let Some(base) = base {
            return vec![base.clone()];
        }
        let mut hosts = vec![self.config.antigravity.clone()];
        if hosts[0].host_str() == Some("daily-cloudcode-pa.googleapis.com") {
            let mut standard = hosts[0].clone();
            if standard.set_host(Some("cloudcode-pa.googleapis.com")).is_ok() {
                hosts.push(standard);
            }
        }
        hosts
    }

    async fn google_project_id(&self, base: Option<&reqwest::Url>, token: &str) -> Option<String> {
        for mut url in self.antigravity_hosts(base) {
            url.set_path(&format!("{}/v1internal:loadCodeAssist", url.path().trim_end_matches('/')));
            let request = self
                .http
                .post(url)
                .bearer_auth(token)
                .header("user-agent", crate::router::ANTIGRAVITY_USER_AGENT)
                .json(&serde_json::json!({"metadata":{"ideType":"ANTIGRAVITY"}}));
            if let Ok(raw) = provider_json(request).await
                && let Some(project) = pool::text(&raw, &["cloudaicompanionProject", "/cloudaicompanionProject/id"])
            {
                return Some(project.trim().to_owned());
            }
        }
        None
    }

    async fn refresh_google_project(&self, account: &Account, worker_base: Option<&reqwest::Url>) -> Option<Account> {
        let _changes = self.credential_changes.read().await;
        let lock = self.oauth_lock(&account.id).await;
        let _guard = lock.lock().await;
        let project = self.google_project_id(worker_base.or(account.base.as_ref()), &account.access).await?;
        if project.is_empty() || account.project.as_deref() == Some(project.as_str()) {
            return None;
        }
        let mut state = self.state.write().await;
        let current = state.pool.accounts.get_mut(&account.id).filter(|a| !a.disabled && a.same_secret(account))?;
        current.set_google_project(Some(project));
        state.pool.rolling_touches.forget(&account.id);
        state.pool.restore_discovered_cooldowns(Utc::now());
        self.notify_hub_sync();
        state.pool.accounts.get(&account.id).cloned()
    }

    async fn google_quota_windows(
        &self,
        account: &mut Account,
        project: &mut Option<String>,
        origin_override: Option<&reqwest::Url>,
    ) -> Result<GoogleQuotaProbe, Box<AccountError>> {
        use integrations::providers::antigravity;
        let hosts = self.antigravity_hosts(origin_override.or(account.base.as_ref()));
        let request = |url, access: &str, project: Option<&str>| {
            let body = project.map_or_else(|| serde_json::json!({}), |id| serde_json::json!({"project":id}));
            self.http
                .post(url)
                .bearer_auth(access)
                .header("user-agent", crate::router::ANTIGRAVITY_USER_AGENT)
                .json(&body)
                .timeout(Duration::from_secs(12))
        };
        let mut renewed = false;
        let mut failure: Option<Box<AccountError>> = None;
        let mut received = false;
        // Establish whether the primary can answer before consulting the secondary.
        let attempts =
            || hosts.iter().flat_map(|host| [("retrieveUserQuotaSummary", true), ("fetchAvailableModels", false)].map(|op| (host, op)));
        let mut pending = attempts();
        while let Some((host, (op, summary))) = pending.next() {
            let mut url = host.clone();
            url.set_path(&format!("{}/v1internal:{op}", url.path().trim_end_matches('/')));
            loop {
                let at = Utc::now();
                let response = quota_response_json(account, request(url.clone(), &account.access, project.as_deref()).send().await).await;
                match response {
                    Ok(raw) => {
                        received = true;
                        let (windows, disabled_keys) = if summary {
                            antigravity::parse_antigravity_summary_detail(&raw, at)
                        } else {
                            (antigravity::parse_antigravity_models_fallback(&raw, at), BTreeSet::new())
                        };
                        let has_evidence = windows.iter().any(|w| quota_evidence(w) || (summary && w.resets_at.is_some()));
                        if has_evidence || !disabled_keys.is_empty() {
                            return Ok(GoogleQuotaProbe { windows, summary, disabled_keys });
                        }
                        break;
                    }
                    Err(err)
                        if matches!(err.http_status, Some(401 | 403))
                            && err.kind == AccountErrorKind::AuthExpired
                            && !renewed
                            && account.refresh.is_some() =>
                    {
                        renewed = true;
                        let fresh = match self.token_account_for(account, true, TokenPurpose::QuotaProbe).await {
                            Ok(fresh) if fresh.access != account.access => fresh,
                            Err(error) => return Err(error),
                            Ok(_) => return Err(unchanged_quota_credential()),
                        };
                        *account = fresh;
                        if project.is_none()
                            && let Some(discovered) =
                                self.google_project_id(origin_override.or(account.base.as_ref()), &account.access).await
                        {
                            // Retry the primary summary first on the newly discovered project.
                            *project = Some(discovered);
                            pending = attempts();
                            break;
                        }
                    }
                    Err(err)
                        if matches!(
                            err.kind,
                            AccountErrorKind::VerificationRequired
                                | AccountErrorKind::AccountSuspended
                                | AccountErrorKind::AuthExpired
                                | AccountErrorKind::BillingRequired
                        ) =>
                    {
                        return Err(err);
                    }
                    Err(err) => {
                        if failure.as_ref().is_none_or(|past| {
                            past.kind == AccountErrorKind::ProbeFailed || (err.kind.is_blocking() && !past.kind.is_blocking())
                        }) {
                            failure = Some(err);
                        }
                        break;
                    }
                }
            }
        }
        Err(failure
            .filter(|err| !received || err.kind != AccountErrorKind::ProbeFailed)
            .unwrap_or_else(|| probe_error("provider returned no quota evidence")))
    }

    async fn refresh_usage(self: &Arc<Self>, account: &Account) -> QuotaProbeResult {
        self.refresh_usage_since(account, None, None).await
    }

    async fn refresh_usage_after(self: &Arc<Self>, account: &Account, min_started: Instant) -> QuotaProbeResult {
        self.refresh_usage_since(account, Some(min_started), None).await
    }

    async fn refresh_usage_since(
        self: &Arc<Self>,
        account: &Account,
        min_started: Option<Instant>,
        origin_override: Option<&reqwest::Url>,
    ) -> QuotaProbeResult {
        let key = (account.id.clone(), origin_override.cloned());
        loop {
            let (mut result, qualifying) = {
                let mut probes = self.quota_probes.lock().await;
                if let Some(probe) = probes.get(&key).filter(|p| p.account.same_credential(account) && p.result.has_changed().is_ok()) {
                    let ok = min_started.is_none_or(|min| probe.started_at >= min);
                    (probe.result.clone(), ok)
                } else {
                    let current = self
                        .state
                        .read()
                        .await
                        .pool
                        .accounts
                        .get(&account.id)
                        .filter(|a| a.can_probe_quota() && a.same_credential(account))
                        .cloned()
                        .ok_or_else(|| probe_error("credential changed before quota refresh"))?;
                    let (sender, receiver) = watch::channel(None);
                    let probe = Arc::new(InFlightProbe { account: current, started_at: Instant::now(), result: receiver.clone() });
                    probes.insert(key.clone(), probe.clone());
                    let proxy = self.clone();
                    let key = key.clone();
                    tokio::spawn(async move {
                        let result = proxy.run_quota_probe(&probe.account, key.1.as_ref()).await;
                        let mut probes = proxy.quota_probes.lock().await;
                        if probes.get(&key).is_some_and(|entry| Arc::ptr_eq(entry, &probe)) {
                            probes.remove(&key);
                        }
                        sender.send_replace(Some(result));
                    });
                    (receiver, true)
                }
            };
            #[cfg(test)]
            if !qualifying {
                self.stale_probe_waited.notify_one();
            }
            let outcome = result
                .wait_for(Option::is_some)
                .await
                .map_err(|_| probe_error("quota probe task stopped"))?
                .clone()
                .ok_or_else(|| probe_error("quota probe result unavailable"))?;
            if qualifying {
                return outcome;
            }
        }
    }

    async fn run_quota_probe(&self, account: &Account, origin_override: Option<&reqwest::Url>) -> QuotaProbeResult {
        use integrations::providers::{claude, opencode};
        let probe_requested_at = Utc::now();
        let mut account = {
            let mut state = self.state.write().await;
            // Allocate from one sequence so removing and re-enrolling an ID cannot reuse an in-flight generation.
            let last_generation = state.probe_generation;
            let current = state
                .pool
                .accounts
                .get_mut(&account.id)
                .filter(|c| c.can_probe_quota() && c.same_credential(account))
                .ok_or_else(|| probe_error("credential changed before quota refresh"))?;
            let now = Utc::now();
            if let Some(error) = &current.quota_probe_policy_error
                && error.backoff_until.is_some_and(|until| until > now)
            {
                return Ok(QuotaRefreshOutcome::Suppressed);
            }
            if let Some(error) = &current.last_error
                && error.source == AccountErrorSource::QuotaProbe
                && error.kind == AccountErrorKind::QuotaExhausted
                && error.backoff_until.is_some_and(|until| until > now)
            {
                return Ok(QuotaRefreshOutcome::Suppressed);
            }
            let generation = last_generation
                .max(current.probe_generation)
                .checked_add(1)
                .ok_or_else(|| probe_error("quota probe generation exhausted"))?;
            current.probe_generation = generation;
            let current = current.clone();
            state.probe_generation = generation;
            current
        };
        let generation = account.probe_generation;
        let error_generation = account.error_generation;
        let mut google_summary = false;
        let mut disabled_keys = BTreeSet::new();
        let mut probed_project = None;
        let result = async {
            account = self.token_account_for(&account, false, TokenPurpose::QuotaProbe).await?;
            match account.lane {
                Lane::Claude => {
                    let mut url = self.config.anthropic.clone();
                    url.set_path("/api/oauth/usage");
                    url.set_query(Some("cedar_ember=1"));
                    let raw = self.oauth_usage_json(&mut account, |a| self.claude_oauth(self.http.get(url.clone()), &a.access)).await?;
                    let now = Utc::now();
                    let (grants, next) = claude_grants(&raw, now);
                    Ok((None, None, claude::parse_claude_oauth_usage(&raw, now), grants, next))
                }
                Lane::Codex => {
                    let url = self.wham("/backend-api/wham/usage");
                    let raw = self
                        .oauth_usage_json(&mut account, |a| openai_account(self.http.get(url.clone()).bearer_auth(&a.access), a))
                        .await?;
                    let (plan, windows, mut grant) = opencode::parse_chatgpt_wham_usage(&raw, Utc::now());
                    let credits = self.wham("/backend-api/wham/rate-limit-reset-credits");
                    let mut grants = Vec::new();
                    if let Ok(raw) = provider_json(openai_account(self.http.get(credits).bearer_auth(&account.access), &account)).await
                        && let Some(credits) = raw["credits"].as_array()
                    {
                        let at = Utc::now();
                        let mut usable = credits
                            .iter()
                            .filter_map(|row| {
                                if row["status"] != "available" || row["reset_type"] != "codex_rate_limits" {
                                    return None;
                                }
                                let id = row["id"].as_str()?;
                                let expiry = row["expires_at"].as_str()?.parse::<chrono::DateTime<Utc>>().ok()?;
                                (expiry > at).then_some((expiry, id))
                            })
                            .collect::<Vec<_>>();
                        usable.sort_unstable();
                        let applicable = grant.as_ref().is_some_and(|g| g.applicable)
                            || windows.iter().any(|w| w.status == QuotaStatus::Rejected || w.used_percent.is_some_and(|n| n >= 100.0))
                            || account.cooldown_until().is_some_and(|t| t > at);
                        grants = usable
                            .into_iter()
                            .map(|(expiry, id)| ResetGrant {
                                grant_id: id.into(),
                                available_count: 1,
                                applicable,
                                checked_at: at,
                                expires_at: Some(expiry),
                                scope: Some("general".into()),
                                cleared_windows: vec![],
                                weekly_credit_back: false,
                                unavailable_reason: None,
                            })
                            .collect();
                        grant = None;
                    }
                    let next = grants.first().map(|g| g.grant_id.clone());
                    if grants.is_empty() {
                        grants.extend(grant);
                    }
                    Ok((plan, None, windows, grants, next))
                }
                Lane::Go => {
                    let url = router::upstream(self, &account, &axum::http::Uri::from_static("/v1/usage"))
                        .ok_or_else(|| probe_error("invalid OpenCode Go usage endpoint"))?;
                    let request = self.http.get(url).bearer_auth(&account.access).timeout(Duration::from_secs(12));
                    let raw = quota_response_json(&account, request.send().await).await?;
                    Ok((None, None, opencode::parse_opencode_go_usage(&raw, Utc::now()), vec![], None))
                }
                Lane::Google => {
                    // A project discovered by this probe is not yet part of the enrolled route.
                    probed_project = match &account.project {
                        Some(project) => Some(project.clone()),
                        None => self.google_project_id(origin_override.or(account.base.as_ref()), &account.access).await,
                    };
                    let probe = self.google_quota_windows(&mut account, &mut probed_project, origin_override).await?;
                    google_summary = probe.summary;
                    disabled_keys = probe.disabled_keys;
                    let email = if origin_override.is_none() && account.email.is_none() {
                        self.google_token_email(&account.access).await
                    } else {
                        None
                    };
                    Ok((None, email, probe.windows, vec![], None))
                }
            }
        }
        .await
        .and_then(|r| {
            if google_summary || r.2.iter().any(quota_evidence) || !r.3.is_empty() {
                Ok(r)
            } else {
                Err(probe_error("provider returned no quota evidence"))
            }
        });
        let mut state = self.state.write().await;
        let current = state
            .pool
            .accounts
            .get_mut(&account.id)
            .filter(|c| c.can_probe_quota() && c.probe_generation == generation && c.same_secret(&account))
            .ok_or_else(|| probe_error("quota refresh was superseded"))?;
        let error_is_current = current.error_generation == error_generation;
        let was_probe_failed = current.probe_failed;
        let had_policy_error = current.quota_probe_policy_error.take().is_some();
        let project_changed = probed_project.is_some() && current.set_google_project(probed_project);
        if project_changed {
            state.pool.rolling_touches.forget(&account.id);
            state.pool.restore_discovered_cooldowns(Utc::now());
        }
        let current = state.pool.accounts.get_mut(&account.id).ok_or_else(|| probe_error("quota refresh was superseded"))?;
        let changed;
        let mut unsupported_logged = None;
        let mut reconciled = false;
        let result = match result {
            Ok((plan, email, windows, grants, next)) => {
                if plan.is_some() {
                    current.observed_plan = plan;
                }
                if email.is_some() && current.email.is_none() {
                    current.email = email;
                }
                let now = Utc::now();
                merge_probe_windows(current, windows, google_summary, &disabled_keys, now);
                reconciled = reconcile_probe_cooldowns(current, probe_requested_at, now);
                current.grants = grants;
                current.next_grant = next;
                current.observed = Some(now);
                current.probe_failed = false;
                changed = (error_is_current && current.clear_account_error()) || had_policy_error;
                Ok(QuotaRefreshOutcome::Updated)
            }
            Err(e) => {
                let unsupported = e.kind == AccountErrorKind::QuotaProbeUnsupported;
                current.probe_failed = !unsupported;
                if unsupported {
                    // Inference success or failure cannot change organization policy for quota probes.
                    current.quota_probe_policy_error = Some((*e).clone());
                    changed = true;
                } else {
                    changed = (error_is_current && current.record_error_once(&e)) || had_policy_error;
                    if error_is_current
                        && e.source == AccountErrorSource::QuotaProbe
                        && e.kind == AccountErrorKind::QuotaExhausted
                        && let Some(last) = current
                            .last_error
                            .as_mut()
                            .filter(|l| l.source == AccountErrorSource::QuotaProbe && l.kind == AccountErrorKind::QuotaExhausted)
                    {
                        let default_first = e.occurred_at + TimeDelta::minutes(15);
                        let backoff_until = if last.consecutive_count >= 2 && e.backoff_until == Some(default_first) {
                            let delay = error_classify::quota_probe_429_backoff(last.consecutive_count, None);
                            TimeDelta::from_std(delay).ok().and_then(|d| last.occurred_at.checked_add_signed(d))
                        } else {
                            e.backoff_until
                        };
                        last.backoff_until = backoff_until.max(last.backoff_until);
                    }
                }
                if current.lane == Lane::Google {
                    let now = Utc::now();
                    current.windows.retain(|w| {
                        let keep = w.resets_at.is_some() || quota_window_active(Lane::Google, w, now);
                        if !keep {
                            current.google_fallback_keys.remove(&w.window_key);
                        }
                        keep
                    });
                }
                for window in &mut current.windows {
                    window.stale = true;
                    window.observation_state = QuotaObservationState::StaleLastGood;
                    window.error_reason = Some(e.summary());
                }
                if unsupported {
                    unsupported_logged = Some(e);
                    Ok(QuotaRefreshOutcome::Suppressed)
                } else {
                    Err(e)
                }
            }
        };
        let probe_state_changed = was_probe_failed != current.probe_failed;
        state.pool.refresh_account_settings(&account.id);
        if state.pool.rolling_starter.enabled
            && let Some(current) = state.pool.accounts.get(&account.id)
        {
            state.pool.rolling_touches.observe(current, Utc::now());
        }
        state.pool.revision += i64::from(project_changed);
        drop(state);
        self.persist_cooldown_state().await;
        if project_changed || changed || probe_state_changed || reconciled {
            self.notify_hub_sync();
        }
        if let Some(error) = unsupported_logged {
            self.log_quota_probe_unsupported(&account, &error).await;
        } else if let Err(error) = &result {
            self.log_account_error(&account, error).await;
        }
        result
    }

    fn claude_oauth(&self, request: reqwest::RequestBuilder, token: &str) -> reqwest::RequestBuilder {
        request
            .bearer_auth(token)
            .header("anthropic-beta", "oauth-2025-04-20")
            .header("user-agent", CLAUDE_AGENT)
            .header("cache-control", "no-cache")
    }

    fn wham(&self, path: &str) -> reqwest::Url {
        let mut url = self.config.codex.clone();
        url.set_path(path);
        url
    }
}

struct GoogleQuotaProbe {
    windows: Vec<QuotaWindow>,
    summary: bool,
    disabled_keys: BTreeSet<String>,
}

fn quota_evidence(window: &QuotaWindow) -> bool {
    window.used_percent.is_some() || window.status == QuotaStatus::Rejected
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProvenanceOpenAiAccess {
    access_token: String,
    expires_at: u64,
    #[serde(default, rename = "chatgptAccountId")]
    chatgpt_account_id: Option<String>,
    #[serde(default, rename = "chatgptUserId")]
    chatgpt_user_id: Option<String>,
}

impl ProvenanceOpenAiAccess {
    fn into_account(self, enrollment: &str, manifest: PathBuf) -> Option<Account> {
        pool::provenance_openai_account(
            enrollment,
            manifest,
            self.access_token,
            self.expires_at,
            self.chatgpt_account_id,
            self.chatgpt_user_id,
        )
    }
}

fn codex_reload_matches(enrolled: &Account, next: &Account) -> bool {
    let basic = enrolled.chatgpt_user.as_ref().is_none_or(|user| next.chatgpt_user.as_ref() == Some(user))
        && enrolled.chatgpt_id.as_ref().is_none_or(|id| next.chatgpt_id.as_ref() == Some(id));
    if !basic {
        return false;
    }
    if next.access != enrolled.access {
        let claims = pool::jwt_claims(&next.access);
        let auth = &claims["https://api.openai.com/auth"];
        return enrolled.chatgpt_id.as_ref().is_none_or(|id| pool::text(auth, &["chatgpt_account_id"]) == Some(id.as_str()))
            && enrolled.chatgpt_user.as_ref().is_none_or(|user| pool::text(auth, &["chatgpt_user_id"]) == Some(user.as_str()));
    }
    true
}

fn google_quota_scope(w: &QuotaWindow) -> Option<String> {
    if let Some(scope) = ["gemini-argon", "gemini", "3p"]
        .into_iter()
        .find(|scope| w.window_key.strip_prefix(scope).is_some_and(|suffix| suffix.starts_with('-')))
    {
        return Some(scope.to_owned());
    }
    pool::window_effective_scope(w).map(pool::google_bucket)
}

/// R62.7: distinguish bucket-wide Google windows (`3p-5h`, `gemini-weekly`, wildcard scopes) from
/// concrete model-scoped windows (`o3-mini`, `o4-mini`) during probe merging so a healthy partial
/// probe for one concrete model never drops a still-active exhausted window for another model.
fn google_merge_scope(w: &QuotaWindow) -> Option<(String, bool)> {
    if let Some(scope) = ["gemini-argon", "gemini", "3p"]
        .into_iter()
        .find(|scope| w.window_key.strip_prefix(scope).is_some_and(|suffix| suffix.starts_with('-')))
    {
        return Some((scope.to_owned(), true));
    }
    let raw = pool::window_effective_scope(w)?;
    let low = raw.to_ascii_lowercase();
    if pool::is_concrete_model_scope(&low) { Some((low, false)) } else { Some((pool::google_bucket(&low), true)) }
}

fn is_weekly_window(w: &QuotaWindow) -> bool {
    w.kind == contracts::providers::QuotaWindowKind::Weekly || w.window_key.ends_with("-weekly")
}

fn reconcile_probe_cooldowns(account: &mut Account, requested: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    let healthy = |scope: Option<&str>| {
        let mut measured = false;
        for w in &account.windows {
            if scope.is_some() && google_quota_scope(w).as_deref() != scope {
                continue;
            }
            if quota_window_active(account.lane, w, now) && enforces_quota(w) {
                return false;
            }
            measured |= !w.stale
                && (if scope.is_some() {
                    !is_weekly_window(w)
                } else {
                    pool::inference_quota_window(w) && w.kind != contracts::providers::QuotaWindowKind::Custom && w.scope_model.is_none()
                })
                && w.observation_state == QuotaObservationState::Measured
                && w.observed_at.is_some_and(|at| at >= requested)
                && quota_window_active(account.lane, w, now);
        }
        measured
    };
    if account.lane == Lane::Google {
        let mut reconciled = false;
        for scope in ["gemini", "gemini-argon", "3p"] {
            if let Some(&cooldown) = account.scoped_cooldowns.get(scope)
                && healthy(Some(scope))
            {
                let (next, changed) = cooldown.reconcile_quota(requested, now);
                if changed {
                    reconciled = true;
                    match next {
                        Some(remaining) => {
                            account.scoped_cooldowns.insert(scope.into(), remaining);
                        }
                        None => {
                            account.scoped_cooldowns.remove(scope);
                        }
                    }
                }
            }
        }
        reconciled
    } else if let Some(cooldown) = account.cooldown
        && healthy(None)
    {
        let (next, changed) = cooldown.reconcile_quota(requested, now);
        if changed {
            account.cooldown = next;
        }
        changed
    } else {
        false
    }
}

fn google_reset_displaced(old: &QuotaWindow, new: &QuotaWindow) -> bool {
    new.resets_at.is_some_and(|new| old.resets_at.is_none_or(|old| (new - old).abs() > TimeDelta::minutes(5)))
}

fn merge_probe_windows(
    account: &mut Account,
    windows: Vec<QuotaWindow>,
    google_summary: bool,
    disabled_keys: &BTreeSet<String>,
    now: DateTime<Utc>,
) {
    let google = account.lane == Lane::Google;
    let codex_recovered = account.lane == Lane::Codex && !windows.iter().any(|w| w.status == QuotaStatus::Rejected);
    let measured = |healthy_only: bool| {
        let mut buckets = BTreeSet::new();
        let mut concrete = BTreeSet::new();
        for w in windows.iter().filter(|w| quota_evidence(w) && (!healthy_only || !enforces_quota(w))) {
            if let Some((scope, bucket_wide)) = google_merge_scope(w) {
                let key = (scope, is_weekly_window(w));
                if bucket_wide {
                    buckets.insert(key);
                } else {
                    concrete.insert(key);
                }
            }
        }
        (buckets, concrete)
    };
    let (covered_buckets, covered_concrete) = if google_summary { measured(false) } else { (BTreeSet::new(), BTreeSet::new()) };
    let (healthy_buckets, healthy_concrete) = if google { measured(true) } else { (BTreeSet::new(), BTreeSet::new()) };
    let mut merged: BTreeMap<_, _> = windows.into_iter().map(|w| (w.window_key.clone(), w)).collect();
    let mut fallback = if google && !google_summary { merged.keys().cloned().collect() } else { BTreeSet::new() };
    for old in std::mem::take(&mut account.windows) {
        if disabled_keys.contains(&old.window_key) || (codex_recovered && old.window_key == "rate_limit_denied") {
            continue;
        }
        let from_fallback = account.google_fallback_keys.contains(&old.window_key);
        let old_weekly = is_weekly_window(&old);
        let old_scope = google_merge_scope(&old);
        let old_bucket = google_quota_scope(&old).map(|scope| (scope, old_weekly));
        // A partial session summary cannot retire weekly quota (or vice versa), or retire a concrete model.
        let omitted_summary_bucket = google_summary
            && !from_fallback
            && !merged.contains_key(&old.window_key)
            && old_scope.as_ref().is_some_and(|(_, wide)| *wide)
            && old_bucket.as_ref().is_some_and(|key| covered_buckets.contains(key));
        let old_concrete = old_scope.and_then(|(scope, wide)| (!wide).then_some((scope, old_weekly)));
        let matches_set = |buckets: &BTreeSet<(String, bool)>, concrete: &BTreeSet<(String, bool)>| {
            old_bucket.as_ref().is_some_and(|key| buckets.contains(key)) || old_concrete.as_ref().is_some_and(|key| concrete.contains(key))
        };
        let keep = match merged.get(&old.window_key) {
            Some(new) => quota_evidence(&old) && !quota_evidence(new) && !(google && google_reset_displaced(&old, new)),
            None => {
                !(omitted_summary_bucket
                    || from_fallback && matches_set(&covered_buckets, &covered_concrete)
                    || old.resets_at.is_none() && google && matches_set(&healthy_buckets, &healthy_concrete))
            }
        };
        if keep && quota_window_active(account.lane, &old, now) {
            if from_fallback {
                fallback.insert(old.window_key.clone());
            } else {
                fallback.remove(&old.window_key);
            }
            merged.insert(old.window_key.clone(), old);
        }
    }
    account.windows = merged.into_values().collect();
    account.google_fallback_keys = fallback;
}

async fn read_local_opencode_auth() -> Option<Value> {
    // Unit tests use fixture accounts and must never export the host's credentials.
    if cfg!(test) {
        return None;
    }
    use std::process::Stdio;
    let read = tokio::process::Command::new("opencode")
        .args(["auth", "export", "--standalone"])
        .env_clear()
        .envs(
            ["PATH", "HOME", "XDG_DATA_HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "OPENCODE_DB"]
                .into_iter()
                .filter_map(|key| std::env::var_os(key).map(|value| (key, value))),
        )
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .output();
    let output = tokio::time::timeout(Duration::from_secs(3), read).await.ok()?.ok()?;
    if !output.status.success() || output.stdout.len() > 2 * 1024 * 1024 {
        return None;
    }
    serde_json::from_slice(&output.stdout).ok()
}

fn decode_jwt_segment(segment: &str) -> Option<Value> {
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(segment).ok()?).ok()
}

fn jwk(jwks: &Value, kid: &str) -> Option<ring::signature::RsaPublicKeyComponents<Vec<u8>>> {
    let key = jwks["keys"].as_array()?.iter().find(|key| key["kid"] == kid && key["kty"] == "RSA")?;
    Some(ring::signature::RsaPublicKeyComponents {
        n: URL_SAFE_NO_PAD.decode(key["n"].as_str()?).ok()?,
        e: URL_SAFE_NO_PAD.decode(key["e"].as_str()?).ok()?,
    })
}

fn claude_grants(raw: &Value, now: DateTime<Utc>) -> (Vec<ResetGrant>, Option<String>) {
    let block = &raw["cedar_ember"];
    if block["eligible"] != true {
        return (vec![], None);
    }
    let time = |v: &Value| v.as_str().and_then(|s| s.parse::<DateTime<Utc>>().ok());
    let cooling = time(&block["cooldown_until"]).is_some_and(|t| t > now);
    let grants = block["grants"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|grant| {
            let id = pool::text(grant, &["id"])?;
            let available = u32::try_from(grant["resets_left"].as_u64()?).ok()?;
            let expires_at = time(&grant["ends_at"]);
            if available == 0 || expires_at.is_some_and(|t| t <= now) {
                return None;
            }
            let clears = grant["clears"].as_array()?.iter().map(Value::as_str).collect::<Option<Vec<_>>>()?;
            let known = clears.iter().all(|c| matches!(*c, "five_hour" | "seven_day" | "seven_day_overage_included"));
            let weekly = grant["gives_back_weekly"].as_bool();
            let scope = match (known && clears.contains(&"seven_day_overage_included"), clears.contains(&"seven_day"), weekly) {
                (true, true, Some(false)) => "general",
                (true, false, Some(true)) => "fable",
                _ => "unknown",
            };
            let valid_date = |key| pool::text(grant, &[key]).is_none() || time(&grant[key]).is_some();
            let applicable = scope != "unknown"
                && !cooling
                && grant["usable_now"] == true
                && grant["paused"] != true
                && pool::text(grant, &["unavailable_reason"]).is_none()
                && valid_date("starts_at")
                && valid_date("ends_at")
                && time(&grant["starts_at"]).is_none_or(|t| t <= now);
            Some(ResetGrant {
                grant_id: id.into(),
                available_count: available,
                applicable,
                checked_at: now,
                expires_at,
                scope: Some(scope.into()),
                cleared_windows: clears.into_iter().map(str::to_owned).collect(),
                weekly_credit_back: weekly.unwrap_or_default(),
                unavailable_reason: (!applicable).then(|| "reset grant is not currently applicable".into()),
            })
        })
        .collect::<Vec<_>>();
    let next = pool::text(block, &["next_grant_id"]).map(str::to_owned);
    (grants, next)
}

fn openai_account(request: reqwest::RequestBuilder, account: &Account) -> reqwest::RequestBuilder {
    if let Some(id) = &account.chatgpt_id { request.header("chatgpt-account-id", id) } else { request }
}

async fn bounded_body(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>, &'static str> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "upstream body failed")? {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err("upstream body too large");
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn error_body(response: reqwest::Response) -> Vec<u8> {
    tokio::time::timeout(Duration::from_secs(3), bounded_body(response, error_classify::ERROR_BODY_LIMIT))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default()
}

fn probe_transport_error() -> Box<AccountError> {
    Box::new(local_error(AccountErrorKind::UpstreamUnavailable, AccountErrorSource::QuotaProbe, "quota probe request failed"))
}

fn unchanged_quota_credential() -> Box<AccountError> {
    let mut error = local_error(
        AccountErrorKind::AuthExpired,
        AccountErrorSource::QuotaProbe,
        "No renewed credential was available after the quota endpoint returned 401.",
    );
    error.http_status = Some(401);
    Box::new(error)
}

async fn quota_response_json(account: &Account, response: Result<reqwest::Response, reqwest::Error>) -> Result<Value, Box<AccountError>> {
    let response = response.map_err(|_| probe_transport_error())?;
    let status = response.status();
    if status.is_success() {
        return provider_response_json(response).await.map_err(probe_error);
    }
    let headers = response.headers().clone();
    let bytes = error_body(response).await;
    Err(classify_upstream_http_error(account.lane, status, &headers, &bytes, AccountErrorSource::QuotaProbe, &account_secrets(account))
        .map(Box::new)
        .unwrap_or_else(|| probe_error("upstream rejected quota probe")))
}

async fn provider_json(request: reqwest::RequestBuilder) -> Result<Value, &'static str> {
    let response = request.timeout(Duration::from_secs(12)).send().await.map_err(|_| "upstream request failed")?;
    provider_response_json(response).await
}

async fn provider_response_json(response: reqwest::Response) -> Result<Value, &'static str> {
    if !response.status().is_success() {
        return Err("upstream rejected request");
    }
    serde_json::from_slice(&bounded_body(response, 2 * 1024 * 1024).await?).map_err(|_| "invalid upstream JSON")
}

const NIX_SANDBOX_NO_CERT_FILE: &str = "/no-cert-file.crt";

fn with_env_root_certificates(builder: reqwest::ClientBuilder) -> Result<reqwest::ClientBuilder> {
    let Some(path) = std::env::var_os("SSL_CERT_FILE").filter(|value| !value.is_empty()) else {
        return Ok(builder);
    };
    with_root_certificates_from_path(builder, Path::new(&path))
}

pub(crate) fn with_root_certificates_from_path(mut builder: reqwest::ClientBuilder, path: &Path) -> Result<reqwest::ClientBuilder> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == ErrorKind::NotFound && path == Path::new(NIX_SANDBOX_NO_CERT_FILE) => {
            return Ok(builder);
        }
        Err(error) => return Err(error).with_context(|| format!("read SSL_CERT_FILE {}", path.display())),
    };
    let certs = reqwest::Certificate::from_pem_bundle(&bytes).with_context(|| format!("parse SSL_CERT_FILE {}", path.display()))?;
    ensure!(!certs.is_empty(), "SSL_CERT_FILE {} contains no certificates", path.display());
    for cert in certs {
        builder = builder.add_root_certificate(cert);
    }
    Ok(builder)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod quota_probe_backoff_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{http::StatusCode, routing::get};
    use serde_json::json;

    use super::*;
    use crate::tests::{Scratch, fixture, serve};

    #[tokio::test]
    async fn claude_403_policy_and_429_backoff_suppress_spam_and_502() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mock = serve(Router::new().route(
            "/api/oauth/usage",
            get({
                let calls = calls.clone();
                move || async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        (
                            StatusCode::FORBIDDEN,
                            axum::Json(json!({"type":"error","error":{"type":"permission_error",
                                "message":"OAuth authentication is currently not allowed for this organization"}})),
                        )
                    } else {
                        (StatusCode::TOO_MANY_REQUESTS, axum::Json(json!({"type":"error","error":{"type":"rate_limit_error"}})))
                    }
                }
            }),
        ))
        .await;
        let dir = Scratch::new();
        let proxy = fixture(&dir, &mock);

        // 1. Claude 403 org policy -> suppressed, info-logged, no warn/502, 24h backoff skips upstream.
        let account_a = proxy.state.read().await.pool.accounts["a.json"].clone();
        assert_eq!(proxy.refresh_usage(&account_a).await.unwrap(), QuotaRefreshOutcome::Suppressed);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        {
            let state = proxy.state.read().await;
            let err = state.pool.accounts["a.json"].quota_probe_policy_error.as_ref().unwrap();
            assert_eq!(err.kind, AccountErrorKind::QuotaProbeUnsupported);
            assert!(err.backoff_until.unwrap() - err.occurred_at >= TimeDelta::hours(23));
            assert!(state.logs.iter().any(|l| l.level == "info" && l.message.contains("Organization policy")));
            assert!(!state.logs.iter().any(|l| l.level == "warn" && l.message.contains("Organization policy")));
        }
        let errors = management::refresh_selected(&proxy, Some("a.json"), Some("claude")).await.unwrap();
        assert!(errors.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!proxy.state.read().await.logs.iter().any(|l| l.message.contains("one or more quota probes failed")));

        // 2. Claude 429 -> fresh error sets 15m backoff; second call skips upstream cleanly without warn/502.
        let account_b = proxy.state.read().await.pool.accounts["b.json"].clone();
        let err = proxy.refresh_usage(&account_b).await.unwrap_err();
        assert_eq!(err.kind, AccountErrorKind::QuotaExhausted);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        {
            let state = proxy.state.read().await;
            let recorded = state.pool.accounts["b.json"].last_error.as_ref().unwrap();
            assert!(recorded.backoff_until.is_some_and(|until| until > Utc::now() + TimeDelta::minutes(14)));
        }
        assert_eq!(proxy.refresh_usage(&account_b).await.unwrap(), QuotaRefreshOutcome::Suppressed);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let errors = management::refresh_selected(&proxy, Some("b.json"), Some("claude")).await.unwrap();
        assert!(errors.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
