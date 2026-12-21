use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::Read,
    net::IpAddr,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use clap::Args;
use contracts::{client::HubClient, providers::*};
use integrations::providers::{
    antigravity::probe_antigravity_quota,
    claude::{probe_claude_oauth_usage, probe_meridian_quota},
    opencode::{probe_chatgpt_wham_usage, probe_opencode_go_usage},
};
use reqwest::{Client, Method, Url};
use serde::Deserialize;
use serde_json::{Value, json};

const PROVIDERS: [(&str, &str, &str); 4] = [
    ("claude", "Claude", "claude-code"),
    ("antigravity", "Antigravity", "google"),
    ("openai", "OpenAI", "openai"),
    ("opencode-go", "OpenCode Go", "opencode-go"),
];
const REFRESH: ProviderCapability = ProviderCapability::RefreshQuota;
const OVERRIDE: ProviderCapability = ProviderCapability::SetPoolOverride;
const MAX_INPUT: u64 = 2 * 1024 * 1024;

#[derive(Args)]
pub(crate) struct Options {
    #[arg(long)]
    host: Option<String>,
    #[arg(long)]
    user: Option<String>,
    /// Loopback Meridian; uses MERIDIAN_API_KEY if set.
    #[arg(long)]
    meridian_url: Option<String>,
    #[arg(long, requires = "proxy_management_key_file")]
    proxy_url: Option<String>,
    #[arg(long, requires = "proxy_url")]
    proxy_management_key_file: Option<PathBuf>,
    /// Publish owner-scoped Antigravity login identities to a private Hub.
    #[arg(long, requires = "proxy_url")]
    recovery_identities: bool,
    /// JSON render of Canix's Accounts.pkl (no credential material).
    #[arg(long)]
    accounts_file: Option<PathBuf>,
    #[arg(long)]
    claim_ops: bool,
}

#[derive(Default, Deserialize)]
struct Catalog {
    services: BTreeMap<String, Service>,
    #[serde(default)]
    hosts: BTreeMap<String, Host>,
    #[serde(default)]
    users: BTreeMap<String, BTreeMap<String, String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Service {
    default_account: Option<String>,
    accounts: BTreeMap<String, Enrollment>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Enrollment {
    label: Option<String>,
    /// Optional runtime deployment evidence in the rendered inventory.
    #[serde(default)]
    deployments: Vec<Deployment>,
}

#[derive(Deserialize)]
struct Deployment {
    host: String,
    user: String,
}

#[derive(Deserialize)]
struct Host {
    #[serde(default)]
    accounts: BTreeMap<String, String>,
}

impl Catalog {
    fn selected(&self, service: &str, host: &str, user: &str) -> Option<&str> {
        self.hosts
            .get(host)
            .and_then(|h| h.accounts.get(service))
            .or_else(|| self.users.get(user).and_then(|u| u.get(service)))
            .map(String::as_str)
            .or_else(|| self.services.get(service)?.default_account.as_deref())
    }
}

pub(super) struct Proxy {
    http: Client,
    url: Url,
    key: String,
}

#[derive(Default, Deserialize)]
struct ProxyInventory {
    #[serde(default)]
    hub_sync_configured: bool,
    #[serde(skip)]
    unavailable: bool,
    credentials: Vec<Value>,
}

impl ProxyInventory {
    fn from_response(response: Value) -> Result<Self> {
        serde_json::from_value(response).map_err(|_| anyhow::anyhow!("invalid local proxy credential inventory"))
    }
}

struct Collector {
    http: Client,
    host: String,
    user: String,
    uid: u32,
    home: PathBuf,
    catalog: Catalog,
    meridian: Option<Url>,
    proxy: Option<Proxy>,
}

/// Only configured local services may receive these credentials. In particular,
/// don't use environment-configured HTTP proxies or follow redirects.
fn loopback(raw: &str) -> Result<Url> {
    let url = Url::parse(raw).map_err(|_| anyhow::anyhow!("invalid local provider URL"))?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url
                .host_str()
                .is_some_and(|h| h == "localhost" || h.trim_matches(['[', ']']).parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())),
        "provider URL must be loopback HTTP(S) without credentials, query or fragment"
    );
    Ok(url)
}

fn read_local(path: &Path, owner: Option<u32>) -> Result<Option<String>> {
    let meta = match fs::metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let safe = |m: &fs::Metadata| m.is_file() && m.len() <= MAX_INPUT && owner.is_none_or(|uid| m.uid() == uid && m.mode() & 0o077 == 0);
    ensure!(safe(&meta), "expected a small regular file (private and session-owned for credentials)");
    let file = fs::File::open(path)?;
    let opened = file.metadata()?;
    ensure!(safe(&opened) && meta.ino() == opened.ino() && meta.dev() == opened.dev(), "local file changed while opening");
    let mut value = String::new();
    file.take(MAX_INPUT + 1).read_to_string(&mut value)?;
    ensure!(value.len() as u64 <= MAX_INPUT, "local file exceeds size limit");
    Ok(Some(value))
}

fn str_field(v: &Value) -> Option<&str> {
    v.as_str().map(str::trim).filter(|s| !s.is_empty())
}

fn quota_scope_field(v: &Value) -> Option<&str> {
    v.as_str().map(trim_quota_scope).filter(|s| !s.is_empty())
}

fn datetime(v: &Value) -> Option<DateTime<Utc>> {
    str_field(v)?.parse().ok()
}

fn model_account(provider: &str, id: &str, label: &str) -> ModelAccount {
    // The remaining ModelAccount fields have contract defaults.
    serde_json::from_value(json!({"id": format!("{provider}:{id}"), "provider_id": provider,
        "source_account_id": id, "display_name": label}))
    .expect("valid account fields")
}

fn session_id(arg: &str) -> Result<String> {
    let out = Command::new("id").arg(arg).output().context("reading Unix session identity")?;
    ensure!(out.status.success(), "could not read Unix session identity");
    Ok(String::from_utf8(out.stdout)?.trim().into())
}

pub(super) fn session_uid() -> Result<u32> {
    let uid = session_id("-u")?.parse()?;
    ensure!(uid != 0, "run as the credential-owning user, not root");
    Ok(uid)
}

pub(super) fn local_client() -> Result<Client> {
    Ok(Client::builder().redirect(reqwest::redirect::Policy::none()).no_proxy().timeout(Duration::from_secs(20)).build()?)
}

impl Proxy {
    pub(super) fn open(http: Client, raw_url: &str, path: &Path, uid: u32) -> Result<Self> {
        let mut url = loopback(raw_url)?;
        ensure!(matches!(url.path().trim_end_matches('/'), "" | "/v8/management"), "proxy must expose Spillway v8 management");
        url.set_path("/v8/management/");
        let key =
            read_local(path, Some(uid)).context("reading private proxy management key")?.context("proxy management key file not found")?;
        ensure!(!key.trim().is_empty(), "proxy management key is empty");
        Ok(Self { http, url, key: key.trim().into() })
    }

    pub(super) async fn request(&self, method: Method, path: &str, payload: Option<Value>) -> Result<Value> {
        let mut request = self.http.request(method, self.url.join(path)?).bearer_auth(&self.key);
        if let Some(body) = payload {
            request = request.json(&body);
        }
        let mut response = request.send().await.map_err(|_| anyhow::anyhow!("local proxy request failed"))?;
        ensure!(response.status().is_success(), "local proxy rejected the request");
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| anyhow::anyhow!("local proxy response failed"))? {
            ensure!(body.len() + chunk.len() <= MAX_INPUT as usize, "local proxy response is too large");
            body.extend_from_slice(&chunk);
        }
        if body.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&body).map_err(|_| anyhow::anyhow!("invalid local proxy response"))
    }
}

pub(super) async fn run(client: &HubClient, options: Options) -> Result<()> {
    let user = session_id("-un")?;
    let uid = session_uid()?;
    ensure!(options.user.is_none_or(|u| u == user), "--user must be the invoking Unix user");
    let local_host = fs::read_to_string("/proc/sys/kernel/hostname")?.trim().to_owned();
    let host = options.host.unwrap_or_else(|| local_host.clone());
    super::provider_id(&host).map_err(anyhow::Error::msg)?;
    if options.claim_ops {
        ensure!(host == local_host || local_host.split('.').next() == Some(host.as_str()), "claiming operations requires the local host");
    }
    let catalog = if let Some(path) = options.accounts_file {
        serde_json::from_str(&read_local(&path, None)?.context("accounts file not found")?)
            .map_err(|_| anyhow::anyhow!("invalid accounts catalogue JSON"))?
    } else {
        Catalog::default()
    };
    let http = local_client()?;
    let proxy = if let (Some(raw_url), Some(path)) = (options.proxy_url, options.proxy_management_key_file) {
        Some(Proxy::open(http.clone(), &raw_url, &path, uid)?)
    } else {
        None
    };
    let collector = Collector {
        http,
        host,
        user,
        uid,
        home: env::var_os("HOME").context("HOME is required")?.into(),
        catalog,
        proxy,
        meridian: options.meridian_url.as_deref().map(loopback).transpose()?,
    };
    let proxy = collector.proxy_inventory().await.unwrap_or_else(|error| {
        eprintln!("Could not read local proxy inventory; skipping proxy-owned Antigravity fallback: {error}");
        ProxyInventory { unavailable: true, ..ProxyInventory::default() }
    });
    let mut supported = Vec::new();
    for (provider, label, service) in PROVIDERS {
        let Some(batch) = collector.batch(provider, label, service, &proxy).await else {
            continue;
        };
        if !batch.capabilities.is_empty() {
            supported.push(provider.to_owned());
        }
        if !batch.accounts.is_empty() {
            crate::print(client.ingest_provider_observations(provider, &batch).await?);
        }
    }
    if options.recovery_identities && !proxy.unavailable {
        use contracts::recovery::{IdentityInventory, NativeIdentity, valid_email};
        let accounts = proxy
            .credentials
            .iter()
            .filter_map(|row| {
                let id = collector.proxy_id("antigravity", row)?;
                let email = str_field(&row["email"]).filter(|s| valid_email(s))?;
                Some(NativeIdentity { id, email: email.to_owned() })
            })
            .collect();
        let inventory = IdentityInventory { host: collector.host.clone(), unix_user: collector.user.clone(), accounts };
        let _: usize = client.post("/providers/antigravity/recovery/identities", &inventory).await?;
    }
    if options.claim_ops && !supported.is_empty() {
        let input = ClaimOperationsIn {
            host: collector.host.clone(),
            unix_user: collector.user.clone(),
            router_id: None,
            provider_ids: supported,
            limit: 10,
        };
        for op in client.claim_provider_operations(&input).await? {
            let result = collector.execute(client, &op).await;
            let receipt = match result {
                Ok(receipt) => OperationReceiptIn { status: OperationStatus::Succeeded, receipt: Some(receipt), error: None },
                Err((status, reason)) => OperationReceiptIn { status, receipt: None, error: Some(reason.into()) },
            };
            let reported = client.report_provider_operation_receipt(op.id, &receipt).await?;
            crate::print(json!({"operation_id": reported.id, "status": reported.status}));
        }
    }
    Ok(())
}

impl Collector {
    fn secret(&self, path: &Path) -> Option<String> {
        match read_local(path, Some(self.uid)) {
            Ok(value) => value,
            Err(_) => {
                eprintln!("Skipped unreadable or unsafe local credential file.");
                None
            }
        }
    }

    fn credential_json(&self, path: &Path) -> Value {
        self.secret(path).and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default()
    }

    fn local_account(&self, provider: &str, source: &str, label: &str) -> ModelAccount {
        let mut account = model_account(provider, &format!("{}:{}:{source}", self.host, self.user), label);
        account.enrollment_state = EnrollmentState::Deployed;
        account.capabilities.insert(REFRESH);
        account
    }

    async fn local_accounts(&self, provider: &str, selected: Option<&str>) -> Vec<ModelAccount> {
        match provider {
            "claude" => {
                if let Some(url) = &self.meridian {
                    let key = env::var("MERIDIAN_API_KEY").ok();
                    match probe_meridian_quota(&self.http, url.as_str(), key.as_deref()).await {
                        Ok(rows) if !rows.is_empty() => {
                            return rows
                                .into_iter()
                                .map(|mut a| {
                                    a.email = None;
                                    a.capabilities.insert(REFRESH);
                                    a
                                })
                                .collect();
                        }
                        _ => eprintln!("Meridian quota unavailable; checking local Claude credentials."),
                    }
                }
                let runtime = Path::new("/run/claude-code").join(&self.user);
                let user_runtime = Path::new("/run/user").join(self.uid.to_string()).join("claude-code-token");
                let candidates = [runtime, user_runtime, self.home.join(".claude/.credentials.json")];
                let mut failed = None;
                for (i, path) in candidates.iter().enumerate() {
                    let Some(raw) = self.secret(path) else { continue };
                    let data: Value = serde_json::from_str(raw.trim()).unwrap_or_default();
                    let token = str_field(&data["claudeAiOauth"]["accessToken"])
                        .or_else(|| str_field(&data["access_token"]))
                        .or_else(|| (!raw.trim().starts_with('{')).then_some(raw.trim()));
                    let Some(token) = token.filter(|t| !t.is_empty()) else { continue };
                    let mut a = if i < 2
                        && let Some(id) = selected
                    {
                        let mut a = model_account(provider, id, id);
                        a.is_active = true;
                        a
                    } else {
                        self.local_account(provider, "local", "Local Claude")
                    };
                    a.capabilities.insert(REFRESH);
                    let result = probe_claude_oauth_usage(&self.http, token).await;
                    record(&mut a, result);
                    if a.enrollment_state == EnrollmentState::Verified {
                        return vec![a];
                    }
                    failed.get_or_insert(a);
                }
                failed.into_iter().collect()
            }
            "antigravity" => {
                let gemini = env::var_os("GEMINI_HOME").map_or_else(|| self.home.join(".gemini"), PathBuf::from);
                let data = env::var_os("XDG_DATA_HOME").map_or_else(|| self.home.join(".local/share"), PathBuf::from);
                let t3_profile = hex::encode(ring::digest::digest(&ring::digest::SHA256, b"antigravity"));
                let acp_token = "antigravity-acp/acp_token.json";
                let mut paths = vec![
                    data.join("t3code-native/userdata/providers/antigravity").join(t3_profile).join(acp_token),
                    gemini.join(acp_token),
                ];
                if let Some(path) = env::var_os("T3_ANTIGRAVITY_TOKEN_FILE") {
                    paths.insert(0, path.into());
                }
                for path in paths {
                    let raw = self.credential_json(&path);
                    let (Some(client), Some(secret), Some(refresh)) = (
                        str_field(&raw["client_id"]),
                        str_field(&raw["client_secret"]),
                        str_field(&raw["refresh_token"]).or_else(|| str_field(&raw["token"]["refresh_token"])),
                    ) else {
                        continue;
                    };
                    let mut a = self.local_account(provider, "local", "Local Antigravity");
                    let result = probe_antigravity_quota(&self.http, client, secret, refresh, str_field(&raw["project_id"])).await.map(
                        |(fingerprint, windows)| {
                            a.credential_fingerprint = fingerprint;
                            windows
                        },
                    );
                    record(&mut a, result);
                    return vec![a];
                }
                Vec::new()
            }
            "opencode-go" => {
                let data = env::var_os("XDG_DATA_HOME").map_or_else(|| self.home.join(".local/share"), PathBuf::from);
                let code = self.credential_json(&data.join("opencode/auth.json"));
                let Some(key) = str_field(&code["opencode-go"]["key"]) else { return Vec::new() };
                let mut a = self.local_account(provider, "go", "OpenCode Go");
                a.lane = Some("opencode-go".into());
                a.lane_observed = true;
                record(&mut a, probe_opencode_go_usage(&self.http, key).await);
                vec![a]
            }
            "openai" => {
                let data = env::var_os("XDG_DATA_HOME").map_or_else(|| self.home.join(".local/share"), PathBuf::from);
                let code = self.credential_json(&data.join("opencode/auth.json"));
                let codex_dir = env::var_os("CODEX_HOME").map_or_else(|| self.home.join(".codex"), PathBuf::from);
                let codex = self.credential_json(&codex_dir.join("auth.json"));
                let mut accounts = Vec::new();
                let identities = [
                    (
                        "openai",
                        "OpenCode ChatGPT",
                        str_field(&code["openai"]["access"]).or_else(|| str_field(&code["openai"]["accessToken"])),
                        str_field(&code["openai"]["accountId"]).or_else(|| str_field(&code["openai"]["account_id"])),
                    ),
                    ("codex", "Codex ChatGPT", str_field(&codex["tokens"]["access_token"]), str_field(&codex["tokens"]["account_id"])),
                ];
                for (source, label, token, id) in identities {
                    let Some(token) = token else { continue };
                    let mut a = self.local_account(provider, source, label);
                    a.lane = Some("codex".into());
                    a.lane_observed = true;
                    let result = probe_chatgpt_wham_usage(&self.http, token, id).await.map(|(plan, windows, grant)| {
                        a.plan = plan;
                        a.reset_grant = grant;
                        a.credential_fingerprint = id.map(|id| hex::encode(ring::digest::digest(&ring::digest::SHA256, id.as_bytes())));
                        windows
                    });
                    record(&mut a, result);
                    accounts.push(a);
                }
                accounts
            }
            _ => Vec::new(),
        }
    }

    async fn batch(&self, provider: &str, label: &str, service: &str, proxy: &ProxyInventory) -> Option<ObservationBatch> {
        if matches!(provider, "antigravity" | "openai" | "opencode-go") && (proxy.hub_sync_configured || proxy.unavailable) {
            return None;
        }
        let now = Utc::now();
        let selected = self.catalog.selected(service, &self.host, &self.user);
        let proxy_accounts = self.proxy_accounts(provider, &proxy.credentials, now);
        // A reachable proxy inventory already represents the pooled accounts;
        // the catalogue and local files can describe the same accounts under other IDs.
        let proxy_owns_accounts = matches!(provider, "antigravity" | "openai" | "opencode-go") && !proxy_accounts.is_empty();
        let mut accounts = BTreeMap::new();
        if !proxy_owns_accounts && let Some(entry) = self.catalog.services.get(service) {
            for (id, entry) in &entry.accounts {
                let mut a = model_account(provider, id, entry.label.as_deref().unwrap_or(id));
                let deployed = entry.deployments.iter().any(|d| d.host == self.host && d.user == self.user);
                a.is_preferred = Some(id.as_str()) == selected;
                a.is_preferred_observed = selected.is_some();
                a.enrollment_state = if a.is_preferred {
                    EnrollmentState::Selected
                } else if deployed {
                    EnrollmentState::Deployed
                } else {
                    EnrollmentState::Catalogued
                };
                accounts.insert(a.id.clone(), a);
            }
        }
        let local = if proxy_owns_accounts { Vec::new() } else { self.local_accounts(provider, selected).await };
        for mut a in local.into_iter().chain(proxy_accounts) {
            if let Some(catalogued) = accounts.get(&a.id) {
                a.is_preferred |= catalogued.is_preferred;
                a.is_preferred_observed |= catalogued.is_preferred_observed;
                a.display_name.clone_from(&catalogued.display_name);
            }
            accounts.insert(a.id.clone(), a);
        }
        let accounts: Vec<_> = accounts.into_values().collect();
        let capabilities = accounts.iter().flat_map(|a| a.capabilities.iter().copied()).collect();
        let health = if accounts
            .iter()
            .any(|a| a.enabled && a.last_error.as_ref().map_or(a.status_message.is_some(), AccountError::is_notification_worthy))
        {
            ProviderHealth::Degraded
        } else if accounts.iter().any(|a| a.enrollment_state == EnrollmentState::Verified) {
            ProviderHealth::Healthy
        } else {
            ProviderHealth::Unobserved
        };
        Some(ObservationBatch {
            provider_id: provider.into(),
            provider_label: label.into(),
            provider_family: provider.into(),
            source_host: self.host.clone(),
            source_user: self.user.clone(),
            source_publisher: Some("fleetix-cli-collector".into()),
            collected_at: now,
            account_inventory_complete: false,
            health,
            status_message: None,
            router_id: None,
            replace_router_owner: false,
            capabilities,
            evidence_kinds: [EvidenceKind::AccountInventory, EvidenceKind::QuotaWindows, EvidenceKind::ResetGrants].into(),
            accounts,
            quota_samples: Vec::new(),
            reset_grants: Vec::new(),
            key_groups: Vec::new(),
            models: Vec::new(),
            routing_status: None,
            proxy_logs: Vec::new(),
        })
    }

    async fn proxy_request(&self, method: Method, path: &str, payload: Option<Value>) -> Result<Value> {
        self.proxy.as_ref().context("local proxy is not configured")?.request(method, path, payload).await
    }

    async fn proxy_inventory(&self) -> Result<ProxyInventory> {
        if self.proxy.is_none() {
            return Ok(ProxyInventory::default());
        }
        ProxyInventory::from_response(self.proxy_request(Method::GET, "usage/windows", None).await?)
    }

    fn proxy_id(&self, provider: &str, row: &Value) -> Option<String> {
        proxy_family(provider, row)?;
        let id = str_field(&row["id"])?;
        Some(format!("{provider}:{}:{}:{id}", self.host, self.user))
    }

    fn row_selectors(&self, row: &Value) -> Vec<String> {
        let mut out = Vec::new();
        for key in ["id", "name", "auth_index", "enrollment", "provenance_enrollment", "hub_id"] {
            if let Some(val) = str_field(&row[key]) {
                out.push(val.to_owned());
            }
        }
        if let Some(raw_id) = str_field(&row["id"]).or_else(|| str_field(&row["name"])) {
            let raw_prov = str_field(&row["provider"]).or_else(|| str_field(&row["type"]));
            let raw_lane = str_field(&row["lane"]);
            // Only synthesize the native alias accepted by Pool::find.
            if let Some(prefix) = raw_lane.and_then(lane_provider_family).or_else(|| raw_prov.and_then(lane_provider_family)) {
                out.push(format!("{prefix}:{raw_id}"));
                if str_field(&row["hub_id"]).is_none() {
                    out.push(format!("{prefix}:{}:{}:{raw_id}", self.host, self.user));
                }
            }
        }
        out
    }

    fn analyze_proxy_inventory(&self, provider: &str, rows: &[Value]) -> AnalyzedProxyInventory {
        let mut ambiguous_ids: BTreeSet<String> = BTreeSet::new();
        let mut meta: BTreeMap<String, CliAccountMeta> = BTreeMap::new();
        let mut selector_owners: BTreeMap<String, SelectorOwner> = BTreeMap::new();
        for row in rows {
            let id = self.proxy_id(provider, row);
            // R46.1 + R46.13: index every selector recognized by native proxy `Pool::find` in a
            // single O(N log N) pass so collision checks never rescan the inventory quadratically.
            for sel in self.row_selectors(row) {
                match selector_owners.get_mut(&sel) {
                    Some(SelectorOwner::One(prev)) if *prev != id => {
                        *selector_owners.get_mut(&sel).unwrap() = SelectorOwner::Conflict;
                    }
                    None => {
                        selector_owners.insert(sel, SelectorOwner::One(id.clone()));
                    }
                    _ => {}
                }
            }
            let Some(id) = id else {
                continue;
            };
            let idx = str_field(&row["auth_index"]).map(str::to_owned);
            let disabled = row["disabled"].as_bool() == Some(true);
            let is_api_key = row["api_key"].is_object();
            let row_pref = row["preferred"].as_bool();
            if let Some(existing) = meta.get_mut(&id) {
                if let Some(ref i) = idx {
                    if existing.auth_index.as_deref().is_some_and(|prev| prev != i) {
                        ambiguous_ids.insert(id.clone());
                    } else if existing.auth_index.is_none() {
                        existing.auth_index = Some(i.clone());
                    }
                }
                if existing.disabled != disabled || existing.is_api_key != is_api_key {
                    ambiguous_ids.insert(id.clone());
                }
                // R46.8: aggregate explicit `preferred` evidence across compatible rows
                // independently of row order, rejecting contradictory booleans as ambiguous.
                if let Some(p) = row_pref {
                    if existing.preferred.is_some_and(|prev| prev != p) {
                        ambiguous_ids.insert(id.clone());
                    } else {
                        existing.preferred = Some(p);
                    }
                }
                if existing.lane.observe(provider, row).is_err() || existing.lane.is_ambiguous() {
                    ambiguous_ids.insert(id);
                }
            } else {
                let mut lane = CliAccountLaneAgg::default();
                if lane.observe(provider, row).is_err() || lane.is_ambiguous() {
                    ambiguous_ids.insert(id.clone());
                }
                meta.insert(id, CliAccountMeta { auth_index: idx, disabled, is_api_key, lane, preferred: row_pref });
            }
        }
        for (id, m) in &meta {
            if let Some(idx) = m.auth_index.as_deref()
                && selector_owners.get(idx) != Some(&SelectorOwner::One(Some(id.clone())))
            {
                ambiguous_ids.insert(id.clone());
            }
        }
        AnalyzedProxyInventory { meta, ambiguous_ids }
    }

    fn proxy_accounts(&self, provider: &str, rows: &[Value], now: DateTime<Utc>) -> Vec<ModelAccount> {
        let analyzed = self.analyze_proxy_inventory(provider, rows);
        let mut merged: BTreeMap<String, (ModelAccount, Option<String>, bool)> = BTreeMap::new();
        for row in rows {
            let Some(id) = self.proxy_id(provider, row) else {
                continue;
            };
            if analyzed.ambiguous_ids.contains(&id) {
                continue;
            }
            let Some(meta) = analyzed.meta.get(&id) else {
                continue;
            };
            let Some(source_id) = id.strip_prefix(provider).and_then(|rest| rest.strip_prefix(':')) else {
                continue;
            };
            let (lane, lane_observed) = meta.lane.resolved();
            let row_label = str_field(&row["label"]);
            let row_email = str_field(&row["email"]).map(mask_email);
            let row_plan = str_field(&row["plan"]["label"]).map(str::to_owned);
            let row_mult =
                row["tier_multiplier"].as_f64().or_else(|| row["plan"]["multiplier"].as_f64()).filter(|m| m.is_finite() && *m > 0.0);
            let row_priority = row["priority"].as_i64().and_then(|n| i32::try_from(n).ok()).unwrap_or(0);
            let row_weight = row["weight"].as_u64().and_then(|n| i32::try_from(n).ok()).map_or(1, |n| n as u32);
            let row_next_pick = row["next_pick"].as_bool() == Some(true);
            let row_cooldown = datetime(&row["cooldown_until"]);
            let row_observed = datetime(&row["observed_at"]);
            let row_error = serde_json::from_value::<AccountError>(row["last_error"].clone()).ok().map(AccountError::sanitized);
            let row_error_observed = row_error.is_some() || row.get("last_error").is_some_and(Value::is_null);
            let row_legacy_error = row_error.is_none() && matches!(row["status"].as_str(), Some("error" | "unavailable"));
            let row_windows: Vec<QuotaWindow> = row["windows"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|w| {
                    let key = str_field(&w["key"])?;
                    let used = w["used_percent"].as_f64().filter(|v| v.is_finite()).map(|n| n.clamp(0.0, 100.0));
                    let remaining = w["remaining_percent"]
                        .as_f64()
                        .filter(|v| v.is_finite())
                        .map(|n| n.clamp(0.0, 100.0))
                        .or_else(|| used.map(|n| 100.0 - n));
                    let used_amount = w["used_amount"].as_f64().filter(|v| v.is_finite());
                    let limit_amount = w["limit_amount"].as_f64().filter(|v| v.is_finite());
                    let currency = str_field(&w["currency"]).map(str::to_owned);
                    let explicit_kind = serde_json::from_value::<QuotaWindowKind>(w["kind"].clone()).ok();
                    let explicit_unit = serde_json::from_value::<QuotaUnit>(w["unit"].clone()).ok();
                    let stale = w["stale"].as_bool() == Some(true);
                    let minutes = w["duration_seconds"].as_u64().and_then(|n| u32::try_from(n / 60).ok()).filter(|n| *n > 0);
                    let scope_model = quota_scope_field(&w["scope_model"]).or_else(|| quota_scope_field(&w["model"])).map(str::to_owned);
                    let is_model_scoped =
                        scope_model.is_some() || explicit_kind == Some(QuotaWindowKind::ModelScoped) || w["scoped"].as_bool() == Some(true);
                    let status = match w["status"].as_str() {
                        Some("allowed") => QuotaStatus::Allowed,
                        Some("warning" | "allowed_warning") => QuotaStatus::Warning,
                        Some("rejected") => QuotaStatus::Rejected,
                        _ => QuotaStatus::Unknown,
                    };
                    let has_measurement = used.is_some() || remaining.is_some() || used_amount.is_some() || limit_amount.is_some();
                    Some(QuotaWindow {
                        window_key: key.into(),
                        label: quota_scope_field(&w["label"])
                            .unwrap_or(if is_model_scoped && scope_model.is_none() { "" } else { key })
                            .into(),
                        kind: explicit_kind.unwrap_or(if is_model_scoped {
                            QuotaWindowKind::ModelScoped
                        } else {
                            match minutes {
                                Some(300) => QuotaWindowKind::Session,
                                Some(1440) => QuotaWindowKind::Daily,
                                Some(10080) => QuotaWindowKind::Weekly,
                                _ => QuotaWindowKind::Custom,
                            }
                        }),
                        unit: explicit_unit.unwrap_or(QuotaUnit::Percent),
                        used_percent: used,
                        remaining_percent: remaining,
                        used_amount,
                        limit_amount,
                        currency,
                        resets_at: datetime(&w["resets_at"]),
                        window_duration_mins: minutes,
                        cadence: match w["reset_cadence"].as_str() {
                            Some("on_use") => ResetCadence::RollingOnUse,
                            Some("fixed") => ResetCadence::Fixed,
                            _ => ResetCadence::Unknown,
                        },
                        scope_model,
                        status,
                        observation_state: match (has_measurement, stale) {
                            (true, true) => QuotaObservationState::StaleLastGood,
                            (true, false) => QuotaObservationState::Measured,
                            (false, _) => QuotaObservationState::Unavailable,
                        },
                        observed_at: datetime(&w["observed_at"]).or(row_observed),
                        stale,
                        error_reason: None,
                    })
                })
                .collect();

            let (a, explicit_label, legacy_error) = merged.entry(id.clone()).or_insert_with(|| {
                let mut a = model_account(provider, source_id, "Local proxy account");
                a.lane = lane;
                a.lane_observed = lane_observed;
                a.enabled = !meta.disabled;
                if let Some(pref) = meta.preferred {
                    a.is_preferred = pref;
                    a.is_preferred_observed = true;
                } else {
                    a.is_preferred = false;
                }
                if meta.auth_index.is_some() && !meta.is_api_key {
                    a.capabilities.extend([REFRESH, OVERRIDE, ProviderCapability::ClearLaneOverride]);
                }
                a.priority = row_priority;
                a.weight = row_weight;
                (a, None, false)
            });

            if let Some(label) = row_label
                && explicit_label.as_deref().is_none_or(|cur| label < cur)
            {
                *explicit_label = Some(label.to_owned());
            }
            if let Some(email) = row_email
                && a.masked_email.as_deref().is_none_or(|cur| email.as_str() < cur)
            {
                a.masked_email = Some(email);
            }
            if let Some(plan) = row_plan
                && a.plan.as_deref().is_none_or(|cur| plan.as_str() < cur)
            {
                a.plan = Some(plan);
            }
            if let Some(mult) = row_mult {
                a.tier_multiplier = Some(a.tier_multiplier.map_or(mult, |prev| prev.min(mult)));
            }
            a.priority = a.priority.max(row_priority);
            a.weight = a.weight.max(row_weight);
            a.is_next_pick |= row_next_pick;
            if let Some(cd) = row_cooldown
                && a.cooldown_until.is_none_or(|cur| cd > cur)
            {
                a.cooldown_until = Some(cd);
            }
            if let Some(obs) = row_observed
                && a.last_observed_at.is_none_or(|cur| obs > cur)
            {
                a.last_observed_at = Some(obs);
            }
            a.last_error_observed |= row_error_observed;
            if let Some(err) = row_error {
                let replace = a.last_error.as_ref().is_none_or(|cur| {
                    (
                        err.blocks_routing(now),
                        err.occurred_at,
                        err.backoff_until,
                        err.consecutive_count,
                        err.kind.as_str(),
                        err.source.as_str(),
                        err.http_status,
                        err.provider_code.as_deref(),
                        err.message.as_str(),
                        err.action_hint.as_deref(),
                        err.action_url.as_deref(),
                    ) > (
                        cur.blocks_routing(now),
                        cur.occurred_at,
                        cur.backoff_until,
                        cur.consecutive_count,
                        cur.kind.as_str(),
                        cur.source.as_str(),
                        cur.http_status,
                        cur.provider_code.as_deref(),
                        cur.message.as_str(),
                        cur.action_hint.as_deref(),
                        cur.action_url.as_deref(),
                    )
                });
                if replace {
                    a.last_error = Some(err);
                }
            }
            *legacy_error |= row_legacy_error;
            merge_quota_windows(&mut a.windows, row_windows);
        }
        merged
            .into_values()
            .map(|(mut a, explicit_label, raw_legacy_error)| {
                if let Some(label) = explicit_label {
                    a.display_name = label;
                }
                let legacy_error = a.last_error.is_none() && raw_legacy_error;
                a.enrollment_state = if legacy_error {
                    EnrollmentState::Error
                } else if a.last_observed_at.is_some() {
                    EnrollmentState::Verified
                } else {
                    EnrollmentState::Deployed
                };
                a.status = AccountStatus::resolve_with_error(
                    a.enabled,
                    a.cooldown_until,
                    now,
                    a.is_next_pick,
                    legacy_error,
                    a.last_error.as_ref(),
                );
                a.status_message = a
                    .last_error
                    .as_ref()
                    .map(AccountError::summary)
                    .or_else(|| legacy_error.then(|| "Local proxy reports an account error".into()));
                a
            })
            .collect()
    }

    fn resolve_refresh_indices(
        &self,
        provider: &str,
        credentials: &[Value],
        target: Option<&str>,
    ) -> Result<Vec<String>, (OperationStatus, &'static str)> {
        let failed = |message| (OperationStatus::Failed, message);
        let analyzed = self.analyze_proxy_inventory(provider, credentials);
        if let Some(target_id) = target {
            if analyzed.ambiguous_ids.contains(target_id) {
                return Err(failed("Account identity is ambiguous on the local proxy"));
            }
            // R47.1: a targeted refresh for a local OAuth account (not present in proxy
            // credentials, e.g. when no management proxy is configured) must proceed to `batch()`
            // with zero proxy POSTs rather than failing early.
            let Some(meta) = analyzed.meta.get(target_id) else {
                return Ok(Vec::new());
            };
            if meta.disabled || meta.is_api_key {
                return Ok(Vec::new());
            }
            return Ok(meta.auth_index.clone().into_iter().collect());
        }
        let mut indices = Vec::new();
        for (id, meta) in &analyzed.meta {
            if analyzed.ambiguous_ids.contains(id) || meta.disabled || meta.is_api_key {
                continue;
            }
            if let Some(idx) = &meta.auth_index {
                indices.push(idx.clone());
            }
        }
        Ok(indices)
    }

    fn resolve_pool_override_target(
        &self,
        provider: &str,
        credentials: &[Value],
        target: &str,
        requested_lane: Option<&str>,
    ) -> Result<(String, Option<String>), (OperationStatus, &'static str)> {
        let failed = |message| (OperationStatus::Failed, message);
        let requested_lane = requested_lane.map(canonical_cli_lane);
        if let Some(req_l) = requested_lane.as_deref()
            && !cli_lane_belongs_to_provider(provider, req_l)
        {
            return Err(failed("Requested lane does not belong to provider"));
        }
        let analyzed = self.analyze_proxy_inventory(provider, credentials);
        if analyzed.ambiguous_ids.contains(target) {
            return Err(failed("Account identity is ambiguous on the local proxy"));
        }
        let Some(meta) = analyzed.meta.get(target) else {
            return Err(failed("Account is not switchable on the local proxy"));
        };
        if meta.disabled || meta.is_api_key {
            return Err(failed("Account is not switchable on the local proxy"));
        }
        let Some(index) = meta.auth_index.clone() else {
            return Err(failed("Account is not switchable on the local proxy"));
        };
        let (row_lane, _) = meta.lane.resolved();
        if let (Some(req_l), Some(actual_l)) = (requested_lane.as_deref(), row_lane.as_deref())
            && req_l != actual_l
        {
            return Err(failed("Account does not belong to requested lane"));
        }
        let effective_lane = requested_lane.or(row_lane);
        if let Some(eff_l) = effective_lane.as_deref()
            && !cli_lane_belongs_to_provider(provider, eff_l)
        {
            return Err(failed("Account lane does not belong to provider"));
        }
        Ok((index, effective_lane))
    }

    async fn execute(&self, client: &HubClient, op: &ProviderOperation) -> Result<Value, (OperationStatus, &'static str)> {
        let failed = |message| (OperationStatus::Failed, message);
        let ambiguous = (OperationStatus::Ambiguous, "Local proxy write outcome is unknown");
        let provider = op.provider_id.as_str();
        let (_, label, service) =
            PROVIDERS.iter().copied().find(|(p, _, _)| *p == provider).ok_or_else(|| failed("Provider is not local"))?;
        if op.target_host.as_deref().is_some_and(|h| h != self.host) || op.target_user.as_deref().is_some_and(|u| u != self.user) {
            return Err(failed("Operation targets a different session"));
        }
        let proxy = self.proxy_inventory().await.map_err(|_| failed("Could not read local proxy inventory"))?;
        if matches!(provider, "antigravity" | "openai" | "opencode-go") && proxy.hub_sync_configured {
            return Err(failed("Provider operations are owned by the native proxy"));
        }
        match &op.command {
            ProviderCommand::Quota(QuotaCommand::RefreshQuota { account_id }) => {
                let target = account_id.as_ref().or(op.target_account_id.as_ref());
                // R46.2: validate refresh targets through the same collision-checked inventory
                // analyzer used by collection and pool override so a colliding `auth_index` never
                // probes a different account.
                let indices = self.resolve_refresh_indices(provider, &proxy.credentials, target.map(String::as_str))?;
                for index in indices {
                    let result = self
                        .proxy_request(Method::POST, "usage/refresh", Some(json!({"auth_index": index})))
                        .await
                        .map_err(|_| ambiguous)?;
                    if result["errors"].as_object().is_some_and(|errors| !errors.is_empty()) {
                        return Err(failed("Local proxy reported a refresh failure"));
                    }
                }
                let proxy = self.proxy_inventory().await.map_err(|_| failed("Could not read refreshed proxy inventory"))?;
                let batch =
                    self.batch(provider, label, service, &proxy).await.ok_or_else(|| failed("Provider is owned by the native proxy"))?;
                if !batch.accounts.iter().any(|a| {
                    target.is_none_or(|id| id == &a.id)
                        && a.capabilities.contains(&REFRESH)
                        && a.enrollment_state == EnrollmentState::Verified
                        && a.status_message.is_none()
                }) {
                    return Err(failed("No matching local account was verified"));
                }
                client
                    .ingest_provider_observations(provider, &batch)
                    .await
                    .map_err(|_| failed("Hub did not accept refreshed observations"))?;
            }
            ProviderCommand::Routing(RoutingCommand::SetPoolOverride { account_id: Some(target), lane }) => {
                if op.target_router_id.is_some() || op.expected_revision.is_some() {
                    return Err(failed("Local CLI collector cannot execute router-bound or revision-guarded routing operations"));
                }
                if op.target_host.as_deref() != Some(&self.host) || op.target_user.as_deref() != Some(&self.user) {
                    return Err(failed("Local proxy switching requires an explicit host and user"));
                }
                let (index, effective_lane) = self.resolve_pool_override_target(provider, &proxy.credentials, target, lane.as_deref())?;
                self.proxy_request(
                    Method::PUT,
                    "routing/preferred-auth",
                    Some(json!({"provider": effective_lane.as_deref().or_else(|| canonical_routing_lane(provider)).unwrap_or(provider), "auth_index": index})),
                )
                .await
                .map_err(|_| ambiguous)?;
                return Ok(json!({"applied": true, "lane": effective_lane, "applied_account_id": target}));
            }
            ProviderCommand::Routing(RoutingCommand::ClearLaneOverride { lane }) => {
                if op.target_router_id.is_some() || op.expected_revision.is_some() {
                    return Err(failed("Local CLI collector cannot execute router-bound or revision-guarded routing operations"));
                }
                if op.target_host.as_deref() != Some(&self.host) || op.target_user.as_deref() != Some(&self.user) {
                    return Err(failed("Local proxy switching requires an explicit host and user"));
                }
                if proxy_family(provider, &json!({"provider":lane})).is_none() {
                    return Err(failed("Lane does not belong to provider"));
                }
                self.proxy_request(Method::PUT, "routing/preferred-auth", Some(json!({"provider":lane,"auth_index":""})))
                    .await
                    .map_err(|_| ambiguous)?;
                return Ok(json!({"applied": true, "lane": canonical_cli_lane(lane), "applied_account_id": Value::Null}));
            }
            _ => return Err(failed("This operation has no supported local implementation")),
        }
        Ok(json!({"applied": true}))
    }
}

#[derive(PartialEq, Eq)]
enum SelectorOwner {
    One(Option<String>),
    Conflict,
}

struct CliAccountMeta {
    auth_index: Option<String>,
    disabled: bool,
    is_api_key: bool,
    lane: CliAccountLaneAgg,
    preferred: Option<bool>,
}

struct AnalyzedProxyInventory {
    meta: BTreeMap<String, CliAccountMeta>,
    ambiguous_ids: BTreeSet<String>,
}

#[derive(Default)]
struct CliAccountLaneAgg {
    explicit_named_lanes: std::collections::BTreeSet<String>,
    inferred_lanes: std::collections::BTreeSet<String>,
    declared_child_lanes: std::collections::BTreeSet<String>,
    explicit_null_lane: bool,
}

impl CliAccountLaneAgg {
    fn observe(&mut self, provider: &str, row: &Value) -> Result<(), &'static str> {
        let (row_lane, _) = proxy_row_lane(provider, row)?;
        if let Some(declared) = proxy_family(provider, row) {
            self.declared_child_lanes.insert(canonical_cli_lane(declared));
        }
        if row.get("lane").is_some_and(Value::is_null) {
            self.explicit_null_lane = true;
        } else if row.get("lane").is_some() {
            if let Some(l) = row_lane {
                self.explicit_named_lanes.insert(l);
            }
        } else if let Some(l) = row_lane {
            self.inferred_lanes.insert(l);
        }
        Ok(())
    }

    fn is_ambiguous(&self) -> bool {
        self.declared_child_lanes.len() > 1
            || self.explicit_named_lanes.len() > 1
            || (self.explicit_null_lane && !self.explicit_named_lanes.is_empty())
            || (!self.explicit_null_lane && self.explicit_named_lanes.union(&self.inferred_lanes).count() > 1)
    }

    fn resolved(&self) -> (Option<String>, bool) {
        if self.explicit_null_lane {
            (None, true)
        } else if let Some(l) = self.explicit_named_lanes.iter().next().or_else(|| self.inferred_lanes.iter().next()) {
            (Some(l.clone()), true)
        } else {
            (None, false)
        }
    }
}

fn canonical_cli_lane(name: &str) -> String {
    match name {
        "openai" | "openai_compat" => "codex",
        "opencode" | "go" => "opencode-go",
        "anthropic" => "claude",
        "google" | "gemini" => "antigravity",
        other => other,
    }
    .to_owned()
}

fn cli_lane_belongs_to_provider(provider: &str, lane: &str) -> bool {
    lane_belongs_to_provider(provider, lane)
}

fn proxy_row_lane(provider: &str, row: &Value) -> Result<(Option<String>, bool), &'static str> {
    if let Some(raw_lane) = row.get("lane") {
        if raw_lane.is_null() {
            return Ok((None, true));
        }
        let Some(raw_str) = str_field(raw_lane) else {
            return Err("Account lane is invalid");
        };
        let lane = canonical_cli_lane(raw_str);
        if !cli_lane_belongs_to_provider(provider, &lane) {
            return Err("Account lane does not belong to provider");
        }
        if let Some(declared) = proxy_family(provider, row)
            && canonical_cli_lane(declared) != lane
        {
            return Err("Account lane contradicts declared provider");
        }
        return Ok((Some(lane), true));
    }
    let lane = proxy_family(provider, row).map(canonical_cli_lane);
    let observed = lane.is_some();
    Ok((lane, observed))
}

fn proxy_family<'a>(provider: &str, row: &'a Value) -> Option<&'a str> {
    let family = str_field(&row["provider"]).or_else(|| str_field(&row["type"]))?;
    (lane_provider_family(family) == Some(provider)).then_some(family)
}

fn record(account: &mut ModelAccount, result: Result<Vec<QuotaWindow>, String>) {
    match result {
        Ok(windows) => {
            if account.reset_grant.is_some() || windows.iter().any(|w| w.observation_state == QuotaObservationState::Measured) {
                account.last_observed_at = Some(Utc::now());
                account.enrollment_state = EnrollmentState::Verified;
            }
            account.windows = windows;
        }
        Err(_) => {
            account.status = AccountStatus::Error;
            account.status_message = Some("Local quota probe unavailable".into());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn antigravity_uses_one_proxy_publisher_and_canonical_ids() {
        let collector = Collector {
            http: Client::new(),
            host: "host-a".into(),
            user: "operator".into(),
            uid: 1000,
            home: PathBuf::new(),
            catalog: serde_json::from_value(json!({"services":{"google":{"accounts":{"primary":{}}}}})).unwrap(),
            meridian: None,
            proxy: None,
        };
        let mut credentials: Vec<_> = (1..=6).map(|i| json!({"provider":"antigravity","id":format!("google-{i}")})).collect();
        credentials[0]["next_pick"] = json!(true);
        credentials[0]["last_error"] = json!({
            "kind":"verification_required", "source":"oauth_refresh", "occurred_at":"2026-11-22T10:00:00Z",
            "message":"Verify your account", "consecutive_count":1, "action_hint":"Sign in to Antigravity"
        });
        let native = ProxyInventory::from_response(json!({"credentials":credentials,"hub_sync_configured":true})).unwrap();
        assert!(collector.batch("antigravity", "Antigravity", "google", &native).await.is_none());
        assert!(collector.batch("openai", "OpenAI", "openai", &native).await.is_none());
        let unavailable = ProxyInventory { unavailable: true, ..ProxyInventory::default() };
        assert!(collector.batch("antigravity", "Antigravity", "google", &unavailable).await.is_none());
        assert!(collector.batch("openai", "OpenAI", "openai", &unavailable).await.is_none());
        let external = ProxyInventory::from_response(json!({"credentials":credentials})).unwrap();
        let accounts = collector.batch("antigravity", "Antigravity", "google", &external).await.unwrap().accounts;
        assert_eq!(accounts.len(), 6);
        assert_eq!(accounts[0].id, "antigravity:host-a:operator:google-1");
        assert_eq!(accounts[0].status, AccountStatus::Error);
        assert_eq!(accounts[0].status_message.as_deref(), Some("Verification required: Verify your account"));
        let error = accounts[0].last_error.as_ref().unwrap();
        assert_eq!(error.source, AccountErrorSource::OAuthRefresh);
        assert_eq!(error.action_hint.as_deref(), Some("Sign in to Antigravity"));
        assert!(accounts[1].last_error.is_none());
        assert!(!accounts[1].last_error_observed);
        let mut transient = external;
        transient.credentials[1]["last_error"] = Value::Null;
        transient.credentials[0]["last_error"]["kind"] = json!("upstream_unavailable");
        let batch = collector.batch("antigravity", "Antigravity", "google", &transient).await.unwrap();
        assert!(batch.accounts[1].last_error_observed);
        assert_ne!(batch.health, ProviderHealth::Degraded, "one transient error must not trigger the fallback alert");
    }

    #[test]
    fn catalogue_selects_host_then_user_then_fleet() {
        let catalog: Catalog = serde_json::from_value(json!({
            "services": {"google": {"defaultAccount": "fleet", "accounts": {
                "fleet": {"sourceHost": "a", "secretName": "not-a-token"},
                "user": {},
                "host": {}
            }}},
            "users": {"alice": {"google": "user"}},
            "hosts": {"atlas": {"accounts": {"google": "host"}}}
        }))
        .unwrap();
        assert_eq!(catalog.selected("google", "atlas", "alice"), Some("host"));
        assert_eq!(catalog.selected("google", "nomad", "alice"), Some("user"));
        assert_eq!(catalog.selected("google", "nomad", "bob"), Some("fleet"));
        assert_eq!(catalog.services["google"].accounts.len(), 3);
    }

    #[test]
    fn credentials_cannot_be_forwarded_to_remote_or_deceptive_origins() {
        for url in ["http://localhost.evil.invalid", "https://user@127.0.0.1", "http://127.0.0.1?token=x", "https://192.0.2.1"] {
            assert!(loopback(url).is_err(), "{url}");
        }
        assert!(loopback("http://127.0.0.1:8080").is_ok());
        assert!(loopback("http://[::1]:8080").is_ok());
    }

    #[test]
    fn explicit_null_lane_overrides_provider_inference() {
        let collector = Collector {
            http: Client::new(),
            host: "host-a".into(),
            user: "operator".into(),
            uid: 1000,
            home: PathBuf::from("/nonexistent"),
            catalog: Catalog::default(),
            proxy: None,
            meridian: None,
        };
        let rows = vec![
            json!({"id": "c1", "auth_index": "idx-1", "provider": "codex", "lane": null}),
            json!({"id": "c2", "auth_index": "idx-2", "provider": "codex"}),
        ];
        let accounts = collector.proxy_accounts("openai", &rows, Utc::now());
        assert_eq!(accounts.len(), 2);
        assert_eq!(accounts[0].lane, None, "A310: explicit lane:null must not fall back to provider inference");
        assert!(accounts[0].lane_observed, "A310: explicit lane:null must set lane_observed=true");
        assert_eq!(accounts[1].lane.as_deref(), Some("codex"));
        assert!(accounts[1].lane_observed);
        // Explicit null stays unobserved by the router; dispatch can use the single family lane.
        let laneless = collector.resolve_pool_override_target("openai", &rows, &accounts[0].id, None).unwrap();
        assert_eq!(laneless, ("idx-1".into(), None));
        let ok = collector.resolve_pool_override_target("openai", &rows, &accounts[1].id, None).unwrap();
        assert_eq!(ok, ("idx-2".into(), Some("codex".into())));

        // R43.9: foreign/contradictory lane `{provider:"codex", lane:"claude"}` must be rejected
        // before dispatch and omitted from collection.
        let foreign_rows = vec![json!({"id": "bad", "auth_index": "idx-bad", "provider": "codex", "lane": "claude"})];
        assert!(collector.proxy_accounts("openai", &foreign_rows, Utc::now()).is_empty());
        let foreign_err = collector.resolve_pool_override_target("openai", &foreign_rows, "openai:host-a:operator:bad", None);
        assert!(foreign_err.is_err(), "R43.9: foreign lane row must reject before PUT");

        // R43.10: duplicate rows with the same Hub ID and differing `auth_index` values must be
        // rejected as ambiguous before dispatch and omitted from collection.
        let dup_rows = vec![
            json!({"id": "dup", "auth_index": "idx-a", "provider": "codex"}),
            json!({"id": "dup", "auth_index": "idx-b", "provider": "codex"}),
        ];
        assert!(collector.proxy_accounts("openai", &dup_rows, Utc::now()).is_empty());
        let dup_err = collector.resolve_pool_override_target("openai", &dup_rows, "openai:host-a:operator:dup", None);
        assert!(dup_err.is_err(), "R43.10: duplicate Hub ID with different auth_index must reject as ambiguous");

        // R44.6: distinct IDs A and B sharing one `auth_index` must be rejected by both dispatch
        // and collection so a PUT for B cannot silently switch A.
        let shared_idx_rows = vec![
            json!({"id": "acct-a", "auth_index": "idx-shared", "provider": "codex"}),
            json!({"id": "acct-b", "auth_index": "idx-shared", "provider": "codex"}),
        ];
        assert!(collector.proxy_accounts("openai", &shared_idx_rows, Utc::now()).is_empty());
        let shared_err = collector.resolve_pool_override_target("openai", &shared_idx_rows, "openai:host-a:operator:acct-b", None);
        assert!(shared_err.is_err(), "R44.6: shared auth_index across distinct IDs must reject before PUT");

        // R44.7: mixed-switchability duplicate rows (same ID, index, lane, one disabled/api-key)
        // must be omitted from collection as well as rejected by dispatch.
        let mixed_rows = vec![
            json!({"id": "mix", "auth_index": "idx-mix", "provider": "codex", "disabled": true}),
            json!({"id": "mix", "auth_index": "idx-mix", "provider": "codex", "disabled": false}),
        ];
        assert!(
            collector.proxy_accounts("openai", &mixed_rows, Utc::now()).is_empty(),
            "R44.7: mixed-switchability duplicate must be omitted from collection"
        );
        assert!(collector.resolve_pool_override_target("openai", &mixed_rows, "openai:host-a:operator:mix", None).is_err());

        // Either family routes an unannotated inventory row to its own canonical lane.
        let rows = vec![
            json!({"id": "u1", "auth_index": "idx-u1", "provider": "openai"}),
            json!({"id": "u2", "auth_index": "idx-u2", "provider": "opencode-go"}),
        ];
        for (provider, id, index, lane) in [("openai", "u1", "idx-u1", "codex"), ("opencode-go", "u2", "idx-u2", "opencode-go")] {
            let accounts = collector.proxy_accounts(provider, &rows, Utc::now());
            assert_eq!(accounts.len(), 1);
            assert_eq!(accounts[0].id, format!("{provider}:host-a:operator:{id}"));
            assert_eq!(accounts[0].lane.as_deref(), Some(lane));
            assert_eq!(
                collector.resolve_pool_override_target(provider, &rows, &accounts[0].id, None).unwrap(),
                (index.into(), Some(lane.into()))
            );
        }

        // R45.1: A(auth_index=K) colliding with B(id=K, auth_index=J) must be rejected because
        // Pool::find resolves account IDs before auth_index; B remains safely switchable via J.
        let id_collide_rows = vec![
            json!({"id": "acct-a", "auth_index": "key-k", "provider": "codex"}),
            json!({"id": "key-k", "auth_index": "key-j", "provider": "codex"}),
        ];
        let id_collide_accts = collector.proxy_accounts("openai", &id_collide_rows, Utc::now());
        assert_eq!(id_collide_accts.len(), 1, "R45.1: colliding acct-a must be omitted while B remains");
        assert_eq!(id_collide_accts[0].id, "openai:host-a:operator:key-k");
        assert!(
            collector.resolve_pool_override_target("openai", &id_collide_rows, "openai:host-a:operator:acct-a", None).is_err(),
            "R45.1: override targeting acct-a whose auth_index equals B's id must reject"
        );
        assert_eq!(
            collector.resolve_pool_override_target("openai", &id_collide_rows, "openai:host-a:operator:key-k", None).unwrap(),
            ("key-j".into(), Some("codex".into())),
            "R45.1: non-colliding B must remain switchable via key-j"
        );

        // R45.11: contradictory declared child providers with explicit lane:null must be rejected
        // by BOTH collection and dispatch (even with a caller-supplied lane).
        let contra_null_rows = vec![
            json!({"id": "c-bad", "auth_index": "idx-cbad", "provider": "codex", "lane": null}),
            json!({"id": "c-bad", "auth_index": "idx-cbad", "provider": "opencode-go", "lane": null}),
        ];
        assert!(
            collector.proxy_accounts("openai", &contra_null_rows, Utc::now()).is_empty(),
            "R45.11: contradictory child providers with lane:null must be omitted from collection"
        );
        assert!(
            collector.resolve_pool_override_target("openai", &contra_null_rows, "openai:host-a:operator:c-bad", Some("codex")).is_err(),
            "R45.11: contradictory child providers with lane:null must reject dispatch even with caller lane"
        );

        // R45.12: valid umbrella + child pair (`provider:"openai"` + `provider:"codex"`, no lane)
        // must be accepted by BOTH collection and dispatch with unified lane `"codex"`.
        let umbrella_child_rows = vec![
            json!({"id": "pair-1", "auth_index": "idx-pair", "provider": "openai"}),
            json!({"id": "pair-1", "auth_index": "idx-pair", "provider": "codex"}),
        ];
        let pair_accts = collector.proxy_accounts("openai", &umbrella_child_rows, Utc::now());
        assert_eq!(pair_accts.len(), 1, "R45.12: umbrella+child pair must collect as one account");
        assert_eq!(pair_accts[0].lane.as_deref(), Some("codex"), "R45.12: umbrella+child pair must resolve lane=codex");
        assert!(pair_accts[0].lane_observed);
        assert_eq!(
            collector.resolve_pool_override_target("openai", &umbrella_child_rows, &pair_accts[0].id, None).unwrap(),
            ("idx-pair".into(), Some("codex".into())),
            "R45.12: umbrella+child pair must dispatch cleanly to codex"
        );

        // R46.1 + R46.2: A(auth_index=E) colliding with B(enrollment=E, auth_index=J) must be
        // rejected for collection, override, AND refresh; bulk refresh probes only non-colliding B.
        let enroll_collide_rows = vec![
            json!({"id": "acct-a", "auth_index": "enr-k", "provider": "codex"}),
            json!({"id": "acct-b", "auth_index": "idx-b", "enrollment": "enr-k", "provider": "codex"}),
        ];
        let enroll_accts = collector.proxy_accounts("openai", &enroll_collide_rows, Utc::now());
        assert_eq!(enroll_accts.len(), 1, "R46.1: enrollment-colliding acct-a must be omitted");
        assert_eq!(enroll_accts[0].id, "openai:host-a:operator:acct-b");
        assert!(
            collector.resolve_pool_override_target("openai", &enroll_collide_rows, "openai:host-a:operator:acct-a", None).is_err(),
            "R46.1: override targeting acct-a whose auth_index equals B's enrollment must reject"
        );
        assert!(
            collector.resolve_refresh_indices("openai", &enroll_collide_rows, Some("openai:host-a:operator:acct-a")).is_err(),
            "R46.2: targeted refresh of colliding acct-a must reject before POST"
        );
        assert_eq!(
            collector.resolve_refresh_indices("openai", &enroll_collide_rows, None).unwrap(),
            vec!["idx-b".to_owned()],
            "R46.2: bulk refresh must probe only non-colliding acct-b once"
        );
        assert!(
            collector.resolve_refresh_indices("openai", &id_collide_rows, Some("openai:host-a:operator:acct-a")).is_err(),
            "R46.2: targeted refresh of ID-colliding acct-a must reject before POST"
        );
        assert_eq!(
            collector.resolve_refresh_indices("openai", &id_collide_rows, None).unwrap(),
            vec!["key-j".to_owned()],
            "R46.2: bulk refresh with ID collision must not probe B twice"
        );

        // R46.8: umbrella row omitting `preferred` + child row with `preferred: false` must
        // yield `is_preferred: false, is_preferred_observed: true` in BOTH row orders.
        let pref_order_1 = vec![
            json!({"id": "p8", "auth_index": "idx-p8", "provider": "openai"}),
            json!({"id": "p8", "auth_index": "idx-p8", "provider": "codex", "preferred": false}),
        ];
        let pref_order_2 = vec![
            json!({"id": "p8", "auth_index": "idx-p8", "provider": "codex", "preferred": false}),
            json!({"id": "p8", "auth_index": "idx-p8", "provider": "openai"}),
        ];
        for rows in [&pref_order_1, &pref_order_2] {
            let accts = collector.proxy_accounts("openai", rows, Utc::now());
            assert_eq!(accts.len(), 1);
            assert!(
                !accts[0].is_preferred && accts[0].is_preferred_observed,
                "R46.8: preferred:false must be observed regardless of row order"
            );
        }

        // R47.1: targeted refresh for a local OAuth account (not in proxy inventory, e.g. no
        // management proxy configured) must return Ok(empty) so `batch()` can run the local probe.
        assert_eq!(
            collector.resolve_refresh_indices("claude", &[], Some("claude:host-a:operator:local")).unwrap(),
            Vec::<String>::new(),
            "R47.1: local OAuth account absent from proxy inventory must not fail before batch()"
        );

        // R52.7: compatible duplicate proxy rows merge windows, status, scope_model, and
        // tier_multiplier deterministically regardless of row order!
        let r52_row_a = json!({
            "id": "m52", "auth_index": "idx-m52", "provider": "openai", "tier_multiplier": 5.0,
            "windows": [
                {"key": "weekly", "label": "Weekly", "used_percent": 30.0, "duration_seconds": 604800, "status": "allowed"},
                {"key": "model_cap", "label": "Model A", "used_percent": 10.0, "scoped": true, "scope_model": "model-a"}
            ]
        });
        let r52_row_b = json!({
            "id": "m52", "auth_index": "idx-m52", "provider": "codex", "tier_multiplier": 1.0,
            "windows": [
                {"key": "weekly", "label": "Weekly", "used_percent": 30.0, "duration_seconds": 604800, "status": "rejected"},
                {"key": "five_hour", "label": "5h", "used_percent": 15.0, "duration_seconds": 18000},
                {"key": "model_cap", "label": "Model B", "used_percent": 40.0, "scoped": true, "scope_model": "model-b"}
            ]
        });
        let merged_1 = collector.proxy_accounts("openai", &[r52_row_a.clone(), r52_row_b.clone()], Utc::now());
        let merged_2 = collector.proxy_accounts("openai", &[r52_row_b, r52_row_a], Utc::now());
        assert_eq!(merged_1.len(), 1);
        assert_eq!(merged_1, merged_2, "R52.7: CLI proxy_accounts merge must be strictly order-independent");
        let win_keys: Vec<(&str, Option<&str>, QuotaStatus)> =
            merged_1[0].windows.iter().map(|w| (w.window_key.as_str(), w.scope_model.as_deref(), w.status)).collect();
        assert_eq!(
            win_keys,
            vec![
                ("five_hour", None, QuotaStatus::Unknown),
                ("model_cap", Some("model-a"), QuotaStatus::Unknown),
                ("model_cap", Some("model-b"), QuotaStatus::Unknown),
                ("weekly", None, QuotaStatus::Rejected),
            ],
            "R52.7: CLI collector must preserve distinct scope_model windows and Rejected status"
        );
        assert_eq!(merged_1[0].tier_multiplier, Some(1.0), "R52.7: CLI collector must merge conservative min tier_multiplier");

        // R53.8 + R53.9: native `"allowed_warning"` status maps to Warning; duplicate error rows
        // with differing `backoff_until` deterministically prefer the blocking error (Status::Error);
        // explicit label `"Local proxy account"` vs `"Zulu"` yields identical display_name in both orders!
        let now = Utc::now();
        let future_backoff = now + chrono::Duration::minutes(30);
        let r53_row_a = json!({
            "id": "e53", "auth_index": "idx-e53", "provider": "codex",
            "label": "Local proxy account",
            "last_error": {"kind": "other", "source": "inference", "message": "oops", "occurred_at": now, "consecutive_count": 1},
            "windows": [{"key": "five_hour", "label": "5h", "used_percent": 82.0, "duration_seconds": 18000, "status": "allowed_warning"}]
        });
        let r53_row_b = json!({
            "id": "e53", "auth_index": "idx-e53", "provider": "codex",
            "label": "Zulu",
            "last_error": {"kind": "other", "source": "inference", "message": "oops", "occurred_at": now, "consecutive_count": 1, "backoff_until": future_backoff},
            "windows": []
        });
        let m53_1 = collector.proxy_accounts("openai", &[r53_row_a.clone(), r53_row_b.clone()], now);
        let m53_2 = collector.proxy_accounts("openai", &[r53_row_b, r53_row_a], now);
        assert_eq!(m53_1, m53_2, "R53.9: duplicate errors and explicit labels must merge identically in both row orders");
        assert_eq!(m53_1[0].status, AccountStatus::Error, "R53.9: error with future backoff_until must win and block routing");
        assert_eq!(m53_1[0].display_name, "Local proxy account", "R53.9: explicit label must not be treated as fallback default");
        assert_eq!(m53_1[0].windows[0].status, QuotaStatus::Warning, "R53.8: native allowed_warning must map to QuotaStatus::Warning");

        // R55.8: CLI collector must preserve leading NBSP (`\u{00a0}`) on scope_model/label while
        // trimming ASCII whitespace identically to `trim_quota_scope` and SQL `btrim(..., E' \t\n\r\f')`.
        let r55_8_row = json!({
            "id": "nbsp55", "auth_index": "idx-nbsp55", "provider": "codex",
            "windows": [
                {"key": "model_cap", "label": "\u{00a0}Model A", "used_percent": 10.0, "scoped": true, "scope_model": "\u{00a0}model-a"},
                {"key": "model_cap", "label": " Model A ", "used_percent": 20.0, "scoped": true, "scope_model": " model-a "},
                {"key": "weekly", "label": " \t", "used_percent": 30.0, "scoped": true}
            ]
        });
        let m55_8 = collector.proxy_accounts("openai", &[r55_8_row], now);
        let s55_8: Vec<(Option<&str>, &str)> = m55_8[0].windows.iter().map(|w| (w.scope_model.as_deref(), w.label.as_str())).collect();
        assert!(
            s55_8.contains(&(Some("\u{00a0}model-a"), "\u{00a0}Model A")) && s55_8.contains(&(Some("model-a"), "Model A")),
            "R55.8: CLI collector must preserve NBSP while trimming ASCII whitespace, got {:?}",
            s55_8
        );
        let blank_cli = m55_8[0].windows.iter().find(|w| w.window_key == "weekly").expect("blank scoped window");
        assert_eq!(blank_cli.label, "", "R56.6: CLI collector must not substitute window_key into blank scoped label");
        assert_eq!(quota_window_scope_key(blank_cli), "", "R56.6: CLI collector must preserve empty scope key");

        // R57.4: CLI collector must match Spillway/Pool::find on native short aliases — `codex:x`
        // does NOT collide with Codex row `x` (whose native alias is `openai:x`), so `cx-short`
        // is accepted while `cx-collide` (`openai:x`) is rejected as ambiguous!
        let r57_4_rows = vec![
            json!({"id": "cx-short", "auth_index": "codex:x", "provider": "codex", "windows": []}),
            json!({"id": "cx-collide", "auth_index": "openai:x", "provider": "codex", "windows": []}),
            json!({"id": "x", "auth_index": "idx-cx-x", "hub_id": "openai:host-a:operator:x", "provider": "codex", "windows": []}),
        ];
        let m57_4 = collector.proxy_accounts("openai", &r57_4_rows, now);
        let ids57_4: Vec<&str> = m57_4.iter().map(|a| a.source_account_id.as_str()).collect();
        assert!(
            ids57_4.contains(&"host-a:operator:cx-short") && !ids57_4.contains(&"host-a:operator:cx-collide"),
            "R57.4: CLI collector must accept cx-short (codex:x) and reject cx-collide (openai:x), got {:?}",
            ids57_4
        );

        // R58.13 + R59.13: CLI collector must preserve explicit `kind: "spend"`, `unit: "currency"`,
        // `used_amount`, `limit_amount`, `currency`, remaining-only percent windows, and `Measured` state.
        let r58_13_row = json!({
            "id": "cl-spend", "auth_index": "idx-cl-spend", "provider": "claude",
            "windows": [
                {
                    "key": "extra_usage", "label": "Extra usage", "kind": "spend", "unit": "currency",
                    "used_percent": 25.0, "used_amount": 12.5, "limit_amount": 50.0, "currency": "USD",
                    "scoped": false, "stale": false, "status": "allowed"
                },
                {
                    "key": "five_hour", "label": "5h", "kind": "session", "unit": "percent",
                    "used_percent": null, "remaining_percent": 40.0,
                    "scoped": false, "stale": false, "status": "allowed"
                }
            ]
        });
        let m58_13 = collector.proxy_accounts("claude", &[r58_13_row], now);
        let w58_13 = m58_13[0].windows.iter().find(|w| w.window_key == "extra_usage").expect("spend window");
        assert_eq!(w58_13.kind, QuotaWindowKind::Spend);
        assert_eq!(w58_13.unit, QuotaUnit::Currency);
        assert_eq!(w58_13.used_amount, Some(12.5));
        assert_eq!(w58_13.limit_amount, Some(50.0));
        assert_eq!(w58_13.currency.as_deref(), Some("USD"));
        assert_eq!(w58_13.observation_state, QuotaObservationState::Measured);
        let w59_13 = m58_13[0].windows.iter().find(|w| w.window_key == "five_hour").expect("remaining-only window");
        assert_eq!(w59_13.remaining_percent, Some(40.0));
        assert_eq!(w59_13.observation_state, QuotaObservationState::Measured);
    }
}
