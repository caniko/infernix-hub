//! Configuration from the environment, adapter selection and registry seeding.
//!
//! Each integration is configured independently. Secrets are read from
//! `*_TOKEN_FILE` paths (systemd credentials / agenix), never from argv.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use chrono::{DateTime, Utc};
use contracts::{AccountCapabilities, AdapterMode, ExpiryKind, IntegrationStatus, Verification};
use domain::ports;
use domain::{Hub, HubConfig};
use integrations::fixture::{
    DisabledHumanizer, FixtureAssistant, FixtureComfy, FixtureGpuPeer, FixtureHumanizer, FixturePaperclip, FixturePublisher,
    FixtureWindmill,
};
use integrations::humanizer::HttpHumanizer;
use serde::Deserialize;
use serde_json::Value;

use crate::AppState;

#[derive(Debug)]
pub struct PendingMigrations {
    pub database_head: i64,
    pub bundled_head: i64,
    pub pending: Vec<i64>,
}

impl std::fmt::Display for PendingMigrations {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "database at {}, binary bundles {}; pending {:?}; run `fleetix-hubd migrate` first",
            self.database_head, self.bundled_head, self.pending
        )
    }
}

impl std::error::Error for PendingMigrations {}

#[derive(Debug)]
pub struct SchemaAhead(pub Vec<i64>);

impl std::fmt::Display for SchemaAhead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "database schema is ahead of this binary; unknown applied migrations: {:?}", self.0)
    }
}

impl std::error::Error for SchemaAhead {}

#[derive(Debug, Clone)]
pub struct Settings {
    pub database_url: String,
    pub bind: String,
    pub public_url: String,
    pub asset_dir: PathBuf,
    pub registry_dir: PathBuf,
    pub seed_file: Option<PathBuf>,
    /// Fleet snapshot written by `canix fleet status --write`; absent when the
    /// hub has no fleet configured.
    pub fleet_status_file: Option<PathBuf>,
    pub secret_inventory_file: Option<PathBuf>,
    /// Status feeds to poll (`feeds::load`); unset means none.
    pub feeds_config: Option<PathBuf>,
    pub principal_owners_config: Option<PathBuf>,
    pub paperclip_activity_member: Option<String>,
    pub mail_config: Option<PathBuf>,
    pub calendar_config: Option<PathBuf>,
    pub intel_config: Option<PathBuf>,
    /// Raise `hub:summary-stale` when no daily summary has been written for
    /// this many hours; unset disables the rule.
    pub summary_stale_hours: Option<u32>,
    pub company_id: Option<String>,
    /// Paperclip routing for fleet degradations (`HUB_FLEET_ISSUE_*`).
    pub fleet_issues: Option<domain::FleetIssues>,
    pub paperclip: AdapterMode,
    pub windmill: AdapterMode,
    pub comfy: AdapterMode,
    pub publisher: AdapterMode,
    pub postiz_url: Option<String>,
    pub postiz_token_file: Option<PathBuf>,
    pub assistant: AdapterMode,
    pub humanizer: AdapterMode,
    pub humanizer_auto_apply: bool,
    /// Pack enablement and per-pack JSON config (id -> object).
    pub packs_config: Option<PathBuf>,
    /// Do not start the outbox worker with `serve`.
    pub no_worker: bool,
}

fn env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

fn mode(key: &str) -> anyhow::Result<AdapterMode> {
    mode_or(key, "fixture")
}

fn mode_or(key: &str, default: &str) -> anyhow::Result<AdapterMode> {
    let v = env(key).unwrap_or_else(|| default.into());
    AdapterMode::parse(&v).with_context(|| format!("{key} must be fixture|live|disabled, got {v}"))
}

fn secret(key: &str) -> anyhow::Result<String> {
    let path = env(&format!("{key}_FILE")).with_context(|| format!("{key}_FILE is required for live mode"))?;
    Ok(std::fs::read_to_string(&path).with_context(|| format!("reading {key}_FILE"))?.trim().to_string())
}

impl Settings {
    pub fn from_env() -> anyhow::Result<Self> {
        let bind = env("HUB_BIND").unwrap_or_else(|| "127.0.0.1:8470".into());
        Ok(Self {
            database_url: env("DATABASE_URL").context("DATABASE_URL is required")?,
            public_url: env("HUB_PUBLIC_URL").unwrap_or_else(|| format!("http://{bind}")),
            bind,
            asset_dir: env("HUB_ASSET_DIR").map(PathBuf::from).unwrap_or_else(|| "var/assets".into()),
            registry_dir: env("HUB_REGISTRY_DIR").map(PathBuf::from).unwrap_or_else(|| "registry".into()),
            seed_file: env("HUB_SEED_FILE").map(PathBuf::from),
            fleet_status_file: env("HUB_FLEET_STATUS_FILE").map(PathBuf::from),
            secret_inventory_file: env("HUB_SECRET_INVENTORY_FILE").map(PathBuf::from),
            feeds_config: env("HUB_FEEDS_CONFIG").map(PathBuf::from),
            principal_owners_config: env("HUB_PRINCIPAL_OWNERS_CONFIG").map(PathBuf::from),
            paperclip_activity_member: env("HUB_PAPERCLIP_ACTIVITY_MEMBER"),
            mail_config: env("HUB_MAIL_CONFIG").map(PathBuf::from),
            calendar_config: env("HUB_CALENDAR_CONFIG").map(PathBuf::from),
            intel_config: env("HUB_INTEL_CONFIG").map(PathBuf::from),
            summary_stale_hours: match env("HUB_SUMMARY_STALE_HOURS") {
                None => None,
                Some(v) => Some(v.parse().with_context(|| format!("HUB_SUMMARY_STALE_HOURS must be a number of hours, got {v}"))?),
            },
            company_id: env("HUB_COMPANY_ID"),
            fleet_issues: env("HUB_FLEET_ISSUE_COMPANY_ID")
                .map(|company_id| -> anyhow::Result<_> {
                    let mut route = domain::FleetIssues {
                        company_id,
                        project_id: env("HUB_FLEET_ISSUE_PROJECT_ID"),
                        assignee_agent_id: env("HUB_FLEET_ISSUE_AGENT_ID"),
                        ..Default::default()
                    };
                    if let Some(value) = env("HUB_FLEET_ESCALATION_TIMEOUT_SECS") {
                        route.escalation_timeout_secs =
                            value.parse().context("HUB_FLEET_ESCALATION_TIMEOUT_SECS must be a nonnegative integer")?;
                    }
                    Ok(route)
                })
                .transpose()?,
            paperclip: mode("HUB_PAPERCLIP")?,
            windmill: mode("HUB_WINDMILL")?,
            comfy: mode("HUB_COMFY")?,
            publisher: mode("HUB_PUBLISHER")?,
            postiz_url: env("POSTIZ_URL"),
            postiz_token_file: env("POSTIZ_TOKEN_FILE").map(PathBuf::from),
            assistant: mode("HUB_ASSISTANT")?,
            humanizer: mode_or("HUB_HUMANIZER", "disabled")?,
            humanizer_auto_apply: matches!(env("HUB_HUMANIZER_AUTO_APPLY").as_deref(), Some("1" | "true")),
            packs_config: env("HUB_PACKS_CONFIG").map(PathBuf::from),
            no_worker: matches!(env("HUB_NO_WORKER").as_deref(), Some("1" | "true")),
        })
    }

    /// Everything simulated; for `dev` and tests.
    pub fn fixture(database_url: &str, bind: &str) -> Self {
        Self {
            database_url: database_url.into(),
            bind: bind.into(),
            public_url: format!("http://{bind}"),
            asset_dir: "var/assets".into(),
            registry_dir: "registry".into(),
            seed_file: Some("registry/hub.fixture.json".into()),
            fleet_status_file: None,
            secret_inventory_file: None,
            feeds_config: None,
            principal_owners_config: None,
            paperclip_activity_member: None,
            mail_config: None,
            calendar_config: None,
            intel_config: None,
            summary_stale_hours: None,
            company_id: None,
            fleet_issues: None,
            paperclip: AdapterMode::Fixture,
            windmill: AdapterMode::Fixture,
            comfy: AdapterMode::Fixture,
            publisher: AdapterMode::Fixture,
            postiz_url: None,
            postiz_token_file: None,
            assistant: AdapterMode::Fixture,
            humanizer: AdapterMode::Fixture,
            humanizer_auto_apply: false,
            packs_config: None,
            no_worker: false,
        }
    }
}

/// Handles to in-process fixtures (tests drive them directly).
#[derive(Clone, Default)]
pub struct Fixtures {
    pub paperclip: Option<Arc<FixturePaperclip>>,
    pub comfy: Option<Arc<FixtureComfy>>,
    pub windmill: Option<FixtureWindmill>,
    pub publisher: Option<Arc<FixturePublisher>>,
    pub gpu_peer: Option<Arc<FixtureGpuPeer>>,
}

struct Disabled(&'static str);

fn disabled<T>(what: &'static str) -> ports::PortResult<T> {
    Err(ports::PortError::Unsupported(format!("{what} integration is disabled")))
}

#[async_trait::async_trait]
impl ports::Publisher for Disabled {
    async fn submit(&self, _: &ports::PublishRequest) -> ports::PortResult<ports::ProviderPost> {
        disabled(self.0)
    }
    async fn lookup(&self, _: &str, _: &str) -> ports::PortResult<Option<ports::ProviderPost>> {
        disabled(self.0)
    }
    async fn reply(&self, _: &ports::ReplyRequest) -> ports::PortResult<ports::ProviderPost> {
        disabled(self.0)
    }
    async fn lookup_reply(&self, _: &str, _: &str) -> ports::PortResult<Option<ports::ProviderPost>> {
        disabled(self.0)
    }
}

fn status(name: &str, mode: AdapterMode, live: Verification, detail: &str) -> IntegrationStatus {
    let verification = match mode {
        AdapterMode::Fixture => Verification::FixtureTested,
        AdapterMode::Live => live,
        AdapterMode::Disabled => Verification::Built,
    };
    let detail = match mode {
        AdapterMode::Fixture => "simulated in-process; proves hub logic only".to_string(),
        _ => detail.to_string(),
    };
    IntegrationStatus { name: name.into(), mode, verification, detail }
}

/// Fixture approvals can never authorize a real post, whatever `HUB_PUBLISHER`
/// says. Only a channel backed by the in-process fixture adapter (or the
/// disabled publisher) is simulated; every other transport — the built-in live
/// adapter, each `n8n:<platform>` channel and any pack channel — publishes for
/// real and therefore needs live Paperclip approvals.
pub(crate) fn require_live_approvals(
    paperclip: AdapterMode,
    publisher: AdapterMode,
    builtin: &Arc<dyn ports::Publisher>,
    channels: &BTreeMap<String, Arc<dyn ports::Publisher>>,
) -> anyhow::Result<()> {
    if paperclip == AdapterMode::Live {
        return Ok(());
    }
    let simulated = |channel: &Arc<dyn ports::Publisher>| publisher != AdapterMode::Live && Arc::ptr_eq(channel, builtin);
    for (transport, channel) in channels {
        if !simulated(channel) {
            bail!(
                "publishing channel {transport:?} posts for real, but HUB_PAPERCLIP={}: \
                 fixture approvals cannot authorize real publishing (set HUB_PAPERCLIP=live or remove the channel)",
                paperclip
            );
        }
    }
    Ok(())
}

pub async fn build(s: &Settings) -> anyhow::Result<(AppState, Fixtures)> {
    build_with_config_policy(s, true, true).await
}

pub async fn build_worker(s: &Settings) -> anyhow::Result<(AppState, Fixtures)> {
    build_with_config_policy(s, s.mail_config.is_some(), s.calendar_config.is_some()).await
}

async fn build_with_config_policy(
    s: &Settings,
    mail_config_managed: bool,
    calendar_authoritative: bool,
) -> anyhow::Result<(AppState, Fixtures)> {
    let intel: domain::intel::IntelConfig = load_runtime_json(s.intel_config.as_deref(), "intel")?;
    intel.validate()?;
    let principal_owners = load_runtime_json(s.principal_owners_config.as_deref(), "principal owners")?;
    let mail_calendar = crate::mail_calendar::Runtime::new(
        load_runtime_json(s.mail_config.as_deref(), "mail")?,
        load_runtime_json(s.calendar_config.as_deref(), "calendar")?,
    )?;
    // Only the publisher has a real disabled mode; the others would silently
    // fall back to a simulation that the status page reports as disabled.
    for (name, mode) in
        [("HUB_PAPERCLIP", s.paperclip), ("HUB_WINDMILL", s.windmill), ("HUB_COMFY", s.comfy), ("HUB_ASSISTANT", s.assistant)]
    {
        if mode == AdapterMode::Disabled {
            bail!("{name}=disabled is not supported; use fixture or live");
        }
    }
    // Simulated approvals must never authorize a real post. This early check
    // covers the built-in adapter before the database is touched; the
    // per-channel guard below also covers n8n and pack channels.
    if s.publisher == AdapterMode::Live && s.paperclip != AdapterMode::Live {
        bail!("HUB_PUBLISHER=live requires HUB_PAPERCLIP=live (fixture approvals cannot authorize real publishing)");
    }
    if s.windmill == AdapterMode::Fixture && s.comfy != AdapterMode::Fixture {
        bail!("HUB_WINDMILL=fixture runs the procedure in-process and needs HUB_COMFY=fixture");
    }
    let db = domain::sqlx::postgres::PgPoolOptions::new()
        .max_connections(16)
        .connect(&s.database_url)
        .await
        .context("connecting to PostgreSQL")?;
    // Under harbor-db the runtime role cannot run DDL: migrations are a
    // separate unit and the server refuses to start against a stale schema.
    let migrations = domain::migration_status(&db).await?;
    if !migrations.ahead.is_empty() {
        return Err(SchemaAhead(migrations.ahead).into());
    }
    if env("HUB_MIGRATE_ON_START").as_deref() == Some("0") {
        if !migrations.pending.is_empty() {
            let applied = domain::applied_migrations(&db).await?;
            return Err(PendingMigrations {
                database_head: applied.last().copied().unwrap_or(0),
                bundled_head: domain::MIGRATOR.iter().map(|m| m.version).max().unwrap_or(0),
                pending: migrations.pending,
            }
            .into());
        }
    } else {
        domain::MIGRATOR.run(&db).await.context("running migrations")?;
    }
    let http = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(std::time::Duration::from_secs(60))
        .build()?;
    let mut fx = Fixtures::default();
    let mut windmill_client: Option<integrations::live::WindmillClient> = None;

    let paperclip: Arc<dyn ports::Paperclip> = match s.paperclip {
        AdapterMode::Live => {
            let config = integrations::live::PaperclipConfig::new(
                env("PAPERCLIP_URL").unwrap_or_else(|| "http://127.0.0.1:3117".into()),
                secret("PAPERCLIP_TOKEN")?,
            );
            Arc::new(integrations::live::PaperclipClient::new(http.clone(), config).with_public_url(env("PAPERCLIP_PUBLIC_URL")))
        }
        _ => {
            let f = Arc::new(FixturePaperclip::default());
            fx.paperclip = Some(f.clone());
            f
        }
    };
    let comfy: Arc<dyn ports::Comfy> = match s.comfy {
        AdapterMode::Live => Arc::new(integrations::live::ComfyClient::new(http.clone())),
        _ => {
            let f = Arc::new(FixtureComfy::default());
            fx.comfy = Some(f.clone());
            f
        }
    };
    // The GPU co-tenant check follows the engine: a live ComfyUI shares a
    // real GPU with llama-swap; a fixture engine gets a fixture peer.
    let gpu_peer: Arc<dyn ports::GpuPeer> = match s.comfy {
        AdapterMode::Live => Arc::new(integrations::gpu_peer::LlamaSwapPeer::new(http.clone())),
        _ => {
            let f = Arc::new(FixtureGpuPeer::default());
            fx.gpu_peer = Some(f.clone());
            f
        }
    };
    let windmill: Arc<dyn ports::Windmill> = match s.windmill {
        AdapterMode::Live => {
            let client = integrations::live::WindmillClient::new(
                http.clone(),
                integrations::live::WindmillConfig::new(
                    env("WINDMILL_URL").unwrap_or_else(|| "http://127.0.0.1:8040".into()),
                    env("WINDMILL_WORKSPACE").unwrap_or_else(|| "studio".into()),
                    secret("WINDMILL_TOKEN")?,
                ),
            );
            windmill_client = Some(client.clone());
            Arc::new(client)
        }
        _ => {
            let f = FixtureWindmill::new(fx.comfy.clone().expect("checked above"));
            fx.windmill = Some(f.clone());
            Arc::new(f)
        }
    };
    let live_postiz = match (&s.postiz_url, &s.postiz_token_file) {
        (Some(url), Some(token_file)) => Some(Arc::new(integrations::live::PostizClient::new(
            http.clone(),
            integrations::live::PostizConfig::new(
                url.clone(),
                std::fs::read_to_string(token_file).context("reading POSTIZ_TOKEN_FILE")?.trim().to_owned(),
            ),
        ))),
        _ if s.publisher == AdapterMode::Live => bail!("a live publisher requires POSTIZ_URL and POSTIZ_TOKEN_FILE"),
        _ => None,
    };
    let publisher: Arc<dyn ports::Publisher> = match s.publisher {
        AdapterMode::Live => live_postiz.clone().context("missing live Postiz client")?,
        AdapterMode::Disabled => Arc::new(Disabled("publisher")),
        AdapterMode::Fixture => {
            let f = Arc::new(FixturePublisher::default());
            fx.publisher = Some(f.clone());
            f
        }
    };
    let postiz_periodic_sync = live_postiz.is_some();
    let postiz_data: Option<Arc<dyn ports::PostizDataSource>> = match live_postiz {
        Some(client) => Some(client),
        None => fx.publisher.clone().map(|fixture| fixture as Arc<dyn ports::PostizDataSource>),
    };
    let assistant: Arc<dyn ports::Assistant> = match s.assistant {
        AdapterMode::Live => Arc::new(integrations::assistant::OpenAiAssistant::new(
            &env("LLM_URL").unwrap_or_else(|| "http://127.0.0.1:8013/v1".into()),
            &env("LLM_MODEL").unwrap_or_else(|| "qwen3.8-27b".into()),
        )),
        _ => Arc::new(FixtureAssistant),
    };
    let humanizer: Arc<dyn ports::Humanizer> = match s.humanizer {
        AdapterMode::Live => {
            let url = env("HUMANIZER_URL").unwrap_or_else(|| "http://127.0.0.1:3000".into());
            let token = env("HUMANIZER_TOKEN_FILE").map(|_| secret("HUMANIZER_TOKEN")).transpose()?.or_else(|| env("HUMANIZER_TOKEN"));
            let timeout = env("HUMANIZER_TIMEOUT_SECS")
                .map(|v| v.parse::<NonZeroU64>().context("HUMANIZER_TIMEOUT_SECS must be a positive integer"))
                .transpose()?
                .map(|secs| Duration::from_secs(secs.get()));
            Arc::new(HttpHumanizer::new(&url, token, timeout)?)
        }
        AdapterMode::Fixture => Arc::new(FixtureHumanizer),
        AdapterMode::Disabled => Arc::new(DisabledHumanizer),
    };

    let seed: Option<Seed> = match &s.seed_file {
        Some(p) => Some(serde_json::from_str(&std::fs::read_to_string(p).with_context(|| format!("reading {}", p.display()))?)?),
        None => None,
    };
    let company_id = s
        .company_id
        .clone()
        .or_else(|| seed.as_ref().and_then(|s| s.company_id.clone()))
        .context("HUB_COMPANY_ID (the Paperclip company id) is required")?;

    let config = HubConfig {
        intel,
        postiz_periodic_sync,
        public_url: s.public_url.trim_end_matches('/').to_string(),
        company_id,
        integrations: vec![
            status(
                "paperclip",
                s.paperclip,
                Verification::ContractVerified,
                "board API 0.3.1; OpenAPI-checked, no authenticated call made yet",
            ),
            status(
                "windmill",
                s.windmill,
                Verification::ContractVerified,
                "CE 1.839.0; OpenAPI-checked; procedures come from registry/windmill",
            ),
            status("comfyui", s.comfy, Verification::ContractVerified, "0.37.0; checked against server source"),
            status(
                "publisher",
                s.publisher,
                Verification::Built,
                match s.publisher {
                    AdapterMode::Live => {
                        "Postiz submission, channel and post sync, slot discovery and reconciliation by post ID; not live-verified"
                    }
                    AdapterMode::Fixture => "Fixture publishing and Postiz channel, post, slot and media data",
                    AdapterMode::Disabled if postiz_periodic_sync => "Publishing disabled",
                    AdapterMode::Disabled => "Publishing and Postiz data access disabled",
                },
            ),
            status("assistant", s.assistant, Verification::ContractVerified, "llama-swap OpenAI-compatible endpoint"),
            status(
                "humanizer",
                s.humanizer,
                Verification::ContractVerified,
                if s.humanizer == AdapterMode::Disabled { "disabled" } else { "humanizer-rs synchronous rewrite endpoint" },
            ),
        ]
        .into_iter()
        .chain(
            (postiz_periodic_sync && s.publisher != AdapterMode::Live)
                .then(|| status("postiz", AdapterMode::Live, Verification::Built, "Read-only: live Postiz channel, post and slot data")),
        )
        .collect(),
        humanizer_auto_apply: s.humanizer_auto_apply,
        dispatch_early_secs: 30,
        dispatch_window_secs: 15 * 60,
        fleet_issues: s.fleet_issues.clone(),
        summary_stale_hours: s.summary_stale_hours,
        principal_owners,
        paperclip_activity_member: s.paperclip_activity_member.clone(),
    };
    // Publishing channels are addressed by `accounts.transport`. The built-in
    // adapter answers under its own real name only; a `fixture` deployment
    // aliases the seeded account transports to the in-process fixture adapter
    // so core dispatch keeps working. In live mode an unregistered transport
    // stays `Dead` for an operator; it never falls back to another provider.
    let mut channels: BTreeMap<String, Arc<dyn ports::Publisher>> = BTreeMap::new();
    let builtin_transport = match s.publisher {
        AdapterMode::Live => "postiz",
        AdapterMode::Fixture => "fixture",
        AdapterMode::Disabled => "disabled",
    };
    channels.insert(builtin_transport.to_string(), publisher.clone());
    if s.publisher == AdapterMode::Fixture
        && let Some(seed) = &seed
    {
        for account in &seed.accounts {
            channels.insert(account.transport.clone(), publisher.clone());
        }
    }
    // n8n contract v1: one live channel per platform workflow,
    // `n8n:<platform>`. It replaces a fixture alias of the same name.
    if let Some(platforms) = env("N8N_PUBLISH_PLATFORMS") {
        let url = env("N8N_PUBLISH_URL").context("N8N_PUBLISH_URL is required with N8N_PUBLISH_PLATFORMS")?;
        let token = secret("N8N_WEBHOOK_TOKEN")?;
        for platform in platforms.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let cfg = integrations::live::N8nPublisherConfig::new(url.clone(), token.clone(), platform);
            channels.insert(format!("n8n:{platform}"), Arc::new(integrations::live::N8nPublisher::new(http.clone(), cfg)));
        }
    }
    require_live_approvals(s.paperclip, s.publisher, &publisher, &channels).context("publishing channels")?;
    // Built-in pipelines are the upstream registry's pipeline workflows: one
    // generic Windmill script per `pipeline_id` (or its in-process stand-in).
    // Packs register their own pipelines and workflow rows.
    let mut pipelines: BTreeMap<String, Arc<dyn ports::Pipeline>> = BTreeMap::new();
    for spec in read_registry(&s.registry_dir.join("pipeline"))? {
        let Some(id) = spec.pipeline_id.clone() else { continue };
        let pipeline: Arc<dyn ports::Pipeline> = match &windmill_client {
            Some(client) => Arc::new(integrations::live::WindmillPipeline::new(client.clone(), spec.windmill_path.clone())),
            None => Arc::new(integrations::fixture::FixturePipeline::new(
                fx.windmill.clone().context("fixture windmill is required for a fixture pipeline")?,
            )),
        };
        pipelines.insert(id, pipeline);
    }
    use integrations::providers::{FullFixtureModelProvider, ReadOnlyFixtureModelProvider};
    let fixture_providers =
        s.paperclip == AdapterMode::Fixture && s.windmill == AdapterMode::Fixture && s.assistant == AdapterMode::Fixture;
    let mut full_fixtures = Vec::new();
    let mut providers: BTreeMap<String, Arc<dyn ports::ModelProvider>> = BTreeMap::new();
    if fixture_providers {
        for (id, label) in [("claude", "Claude"), ("antigravity", "Antigravity"), ("openai", "OpenAI"), ("opencode-go", "OpenCode Go")] {
            let provider = Arc::new(FullFixtureModelProvider::new(id, label, id));
            providers.insert(id.into(), provider.clone());
            full_fixtures.push(provider);
        }
        providers.insert("acme-readonly".into(), Arc::new(ReadOnlyFixtureModelProvider::new("acme-readonly", "Acme Read-Only", "custom")));
    }
    let hub = Hub {
        db,
        config: Arc::new(config),
        paperclip,
        windmill,
        comfy,
        publisher,
        postiz_data,
        assistant,
        humanizer,
        gpu_peer,
        assets: Arc::new(integrations::store::LocalAssetStore::new(&s.asset_dir)),
        channels: Arc::new(channels),
        pipelines: Arc::new(pipelines),
        topics: Arc::new(BTreeMap::new()),
        providers: Arc::new(providers),
        notified: Arc::new(tokio::sync::Notify::new()),
        feeds: Default::default(),
        worker_enabled: Default::default(),
        worker_started_at: Default::default(),
        worker_last_tick: Default::default(),
        sync_health: Default::default(),
    };
    if let Some(seed) = &seed {
        apply_seed(&hub, seed, &hub.config.company_id).await?;
    }
    load_registry(&hub, &s.registry_dir.join("comfyui")).await?;
    load_registry(&hub, &s.registry_dir.join("pipeline")).await?;
    if fixture_providers {
        let actor = domain::providers::internal_operator("fixture-seed");
        domain::providers::sync_registered_providers(&hub).await?;
        if domain::sqlx::query_scalar::<_, bool>("select not exists(select 1 from model_quota_samples)").fetch_one(&hub.db).await? {
            for (id, provider) in hub.providers.iter() {
                if let Some(batch) = provider.collect().await? {
                    domain::providers::ingest_observations(&hub, &actor, id, batch).await?;
                }
            }
        }
        if domain::sqlx::query_scalar::<_, bool>("select not exists(select 1 from activity_exchanges)").fetch_one(&hub.db).await? {
            for provider in full_fixtures {
                domain::providers::activity::ingest_activity(&hub, &actor, provider.seed_activity()).await?;
            }
        }
    } else {
        domain::providers::purge_fixture_data(&hub).await?;
    }
    mail_calendar.register_mail_accounts(&hub, mail_config_managed).await.context("registering mail accounts")?;
    mail_calendar.reconcile_calendar_sources(&hub, calendar_authoritative).await.context("reconciling calendar sources")?;
    Ok((
        AppState {
            hub,
            fixture_paperclip: fx.paperclip.clone(),
            fleet_status_file: s.fleet_status_file.clone(),
            secret_inventory_file: s.secret_inventory_file.clone(),
            mail_calendar: Arc::new(mail_calendar),
        },
        fx,
    ))
}

fn load_runtime_json<T: serde::de::DeserializeOwned + Default>(path: Option<&Path>, name: &str) -> anyhow::Result<T> {
    let Some(path) = path else {
        return Ok(T::default());
    };
    let bytes = std::fs::read(path).with_context(|| format!("reading {name} configuration"))?;
    // Serde diagnostics can contain invalid values, including private URLs.
    serde_json::from_slice(&bytes).map_err(|e| anyhow::anyhow!("invalid {name} configuration at line {}, column {}", e.line(), e.column()))
}

#[derive(Debug, Deserialize)]
pub struct Seed {
    /// Only fixture seeds carry a company id; live runs use HUB_COMPANY_ID.
    pub company_id: Option<String>,
    #[serde(default)]
    pub engines: Vec<SeedEngine>,
    #[serde(default)]
    pub personas: Vec<SeedPersona>,
    #[serde(default)]
    pub accounts: Vec<SeedAccount>,
    #[serde(default)]
    pub renewals: Vec<SeedRenewal>,
}

#[derive(Debug, Deserialize)]
pub struct SeedEngine {
    pub id: String,
    pub base_url: String,
    #[serde(default)]
    pub capabilities: Value,
}

#[derive(Debug, Deserialize)]
pub struct SeedPersona {
    pub company_id: Option<String>,
    pub name: String,
    pub voice: String,
    #[serde(default)]
    pub rules: Vec<String>,
    #[serde(default)]
    pub avoid: Vec<String>,
    #[serde(default)]
    pub world: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct SeedAccount {
    pub company_id: Option<String>,
    pub id: String,
    pub platform: String,
    pub handle: String,
    pub transport: String,
    pub persona: Option<String>,
    pub capabilities: AccountCapabilities,
}

/// One credential deadline; `key` is stable across re-seeds.
#[derive(Debug, Deserialize)]
pub struct SeedRenewal {
    pub key: String,
    pub owner: Option<String>,
    pub title: String,
    #[serde(default)]
    pub procedure: String,
    /// Provider pages to open; a browser opens them, so they must be https.
    #[serde(default)]
    pub urls: Vec<String>,
    pub account: Option<String>,
    pub cadence_days: Option<i32>,
    pub warn_days: Option<i32>,
    pub due_at: Option<DateTime<Utc>>,
    /// `cadence` (default), `never` or `provider`; refreshed by every re-seed.
    #[serde(default)]
    pub expiry_kind: ExpiryKind,
}

/// Idempotent seed: engines, personas (with accepted canon r1), accounts and
/// renewal deadlines.
pub async fn apply_seed(hub: &Hub, seed: &Seed, company_id: &str) -> anyhow::Result<()> {
    for e in &seed.engines {
        domain::production::register_engine(hub, &e.id, &e.base_url, e.capabilities.clone()).await?;
    }
    for p in &seed.personas {
        let company_id = p.company_id.as_deref().unwrap_or(company_id);
        anyhow::ensure!(!company_id.trim().is_empty(), "empty company for persona {}", p.name);
        let exists: bool = domain::sqlx::query_scalar("select exists(select 1 from personas where company_id = $1 and name = $2)")
            .bind(company_id)
            .bind(&p.name)
            .fetch_one(&hub.db)
            .await?;
        if exists {
            continue;
        }
        let id = uuid::Uuid::new_v4();
        domain::sqlx::query("insert into personas (id, company_id, name) values ($1, $2, $3)")
            .bind(id)
            .bind(company_id)
            .bind(&p.name)
            .execute(&hub.db)
            .await?;
        let body = contracts::CanonBody { voice: p.voice.clone(), rules: p.rules.clone(), avoid: p.avoid.clone(), world: p.world.clone() };
        domain::sqlx::query(
            "insert into canon_revisions (id, persona_id, revision, body, state, source, rationale, proposed_by, decided_by, decided_at)
             values ($1, $2, 1, $3, 'accepted', 'operator', 'seed', 'seed', 'seed', now())",
        )
        .bind(uuid::Uuid::new_v4())
        .bind(id)
        .bind(serde_json::to_value(&body)?)
        .execute(&hub.db)
        .await?;
    }
    for a in &seed.accounts {
        let company_id = a.company_id.as_deref().unwrap_or(company_id);
        anyhow::ensure!(!company_id.trim().is_empty(), "empty company for account {}", a.id);
        let persona_id = match &a.persona {
            Some(n) => {
                let ids: Vec<uuid::Uuid> =
                    domain::sqlx::query_scalar("select id from personas where company_id = $1 and name = $2 limit 2")
                        .bind(company_id)
                        .bind(n)
                        .fetch_all(&hub.db)
                        .await?;
                let [id] = ids.as_slice() else {
                    anyhow::bail!("account {} requires exactly one persona {n:?} in company {company_id}", a.id);
                };
                Some(*id)
            }
            None => None,
        };
        domain::system::upsert_account(
            hub,
            &contracts::Account {
                id: a.id.clone(),
                company_id: company_id.to_string(),
                platform: a.platform.clone(),
                handle: a.handle.clone(),
                transport: a.transport.clone(),
                persona_id,
                capabilities: a.capabilities.clone(),
            },
        )
        .await?;
    }
    for r in &seed.renewals {
        if let Some(owner) = &r.owner {
            domain::notifications::validate_member_renewal_key(owner, &r.key)?;
        }
        // The operator's browser opens these, so anything but https is a trust
        // boundary failure. Check before the upsert: a bad seed writes nothing.
        for url in &r.urls {
            anyhow::ensure!(url.starts_with("https://"), "renewal {:?}: url {url:?} must start with https://", r.key);
        }
        // Moving a key between owners would leave its earlier notifications in the
        // old owner's view, so ownership is fixed once a renewal exists.
        let existing: Option<Option<String>> = domain::sqlx::query_scalar("select owner from renewals where company_id = $1 and key = $2")
            .bind(company_id)
            .bind(&r.key)
            .fetch_optional(&hub.db)
            .await?;
        if let Some(owner) = existing {
            anyhow::ensure!(owner == r.owner, "renewal {:?}: owner cannot change from {owner:?} to {:?}", r.key, r.owner);
        }
        // Facts come from the seed; `due_at` and `renewed_at` belong to the
        // operator's renewals and are only written on insert. Observation
        // columns are the collector's and are never touched here.
        domain::sqlx::query(
            "insert into renewals (id, company_id, key, account_id, title, procedure, urls, cadence_days, warn_days, due_at, expiry_kind, owner)
             values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
             on conflict (company_id, key) do update set
               account_id = excluded.account_id, title = excluded.title, procedure = excluded.procedure,
               urls = excluded.urls, cadence_days = excluded.cadence_days, warn_days = excluded.warn_days,
               expiry_kind = excluded.expiry_kind, owner = excluded.owner,
               updated_at = now()",
        )
        .bind(uuid::Uuid::new_v4())
        .bind(company_id)
        .bind(&r.key)
        .bind(r.account.as_deref())
        .bind(&r.title)
        .bind(&r.procedure)
        .bind(&r.urls)
        .bind(r.cadence_days)
        .bind(r.warn_days.unwrap_or(14))
        .bind(r.due_at)
        .bind(r.expiry_kind.as_str())
        .bind(&r.owner)
        .execute(&hub.db)
        .await?;
    }
    Ok(())
}

/// Register every `registry/comfyui/*.json` or `registry/pipeline/*.json`
/// workflow version it can satisfy.
pub async fn load_registry(hub: &Hub, dir: &Path) -> anyhow::Result<()> {
    for spec in read_registry(dir)? {
        if let Some(engine) = &spec.engine_instance_id {
            let known: Option<String> =
                domain::sqlx::query_scalar("select id from engine_instances where id = $1").bind(engine).fetch_optional(&hub.db).await?;
            if known.is_none() {
                tracing::warn!(workflow = %spec.name, engine = %engine, "engine not registered; skipping workflow");
                continue;
            }
        }
        domain::production::register_workflow(hub, &spec).await.with_context(|| format!("registering {} v{}", spec.name, spec.version))?;
    }
    Ok(())
}

fn read_registry(dir: &Path) -> anyhow::Result<Vec<domain::production::WorkflowSpec>> {
    let Ok(entries) = std::fs::read_dir(dir) else { return Ok(Vec::new()) };
    let mut paths: Vec<_> =
        entries.filter_map(|e| e.ok().map(|e| e.path())).filter(|p| p.extension().is_some_and(|e| e == "json")).collect();
    paths.sort();
    // One id, one definition: the pipeline registry is keyed by `pipeline_id`,
    // so a second file would silently win by sort order.
    let mut pipeline_files: BTreeMap<String, PathBuf> = BTreeMap::new();
    let mut specs = Vec::with_capacity(paths.len());
    for path in &paths {
        let spec: domain::production::WorkflowSpec =
            serde_json::from_str(&std::fs::read_to_string(path)?).with_context(|| format!("parsing {}", path.display()))?;
        if let Some(id) = &spec.pipeline_id
            && let Some(first) = pipeline_files.insert(id.clone(), path.clone())
        {
            bail!("pipeline id {id:?} is defined by both {} and {}", first.display(), path.display());
        }
        specs.push(spec);
    }
    Ok(specs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_migrations_explain_heads_and_map_to_config_exit() {
        let error = PendingMigrations { database_head: 2, bundled_head: 8, pending: vec![3, 4, 8] };
        assert_eq!(error.to_string(), "database at 2, binary bundles 8; pending [3, 4, 8]; run `fleetix-hubd migrate` first");
        assert_eq!(crate::exit_code(&anyhow::Error::new(error).context("startup")), 78);
        assert_eq!(crate::exit_code(&anyhow::anyhow!("other error")), 1);
    }

    #[test]
    fn schema_ahead_names_the_unknown_versions_and_maps_to_config_exit() {
        let error = SchemaAhead(vec![21, 22]);
        assert_eq!(error.to_string(), "database schema is ahead of this binary; unknown applied migrations: [21, 22]");
        assert_eq!(crate::exit_code(&anyhow::Error::new(error).context("startup")), 78);
    }

    fn channel(name: &'static str) -> Arc<dyn ports::Publisher> {
        Arc::new(Disabled(name))
    }

    #[test]
    fn every_non_fixture_channel_needs_live_paperclip_approvals() {
        let builtin = channel("fixture");
        let aliases = BTreeMap::from([("fixture".to_string(), builtin.clone()), ("mastodon".to_string(), builtin.clone())]);
        assert!(require_live_approvals(AdapterMode::Fixture, AdapterMode::Fixture, &builtin, &aliases).is_ok());

        // A live n8n workflow and a pack channel post for real whatever the
        // built-in publisher mode says.
        let live = BTreeMap::from([
            ("fixture".to_string(), builtin.clone()),
            ("n8n:youtube".to_string(), channel("n8n")),
            ("plinth".to_string(), channel("plinth")),
        ]);
        let err = require_live_approvals(AdapterMode::Fixture, AdapterMode::Fixture, &builtin, &live).unwrap_err().to_string();
        assert!(err.contains("publishing channel"), "the guard explains itself: {err}");
        for transport in ["n8n:youtube", "plinth"] {
            let single = BTreeMap::from([("fixture".to_string(), builtin.clone()), (transport.to_string(), channel(transport))]);
            let err = require_live_approvals(AdapterMode::Fixture, AdapterMode::Fixture, &builtin, &single).unwrap_err().to_string();
            assert!(err.contains(transport), "the failing channel is named: {err}");
        }
        assert!(
            require_live_approvals(AdapterMode::Live, AdapterMode::Fixture, &builtin, &live).is_ok(),
            "live approvals authorize every channel"
        );

        // The disabled publisher simulates like the fixture one, so it needs no
        // live approvals; a pack channel alongside it still does.
        let disabled = channel("disabled");
        let off = BTreeMap::from([("disabled".to_string(), disabled.clone())]);
        assert!(require_live_approvals(AdapterMode::Fixture, AdapterMode::Disabled, &disabled, &off).is_ok());
        let mut mixed = off;
        mixed.insert("plinth".to_string(), channel("plinth"));
        assert!(require_live_approvals(AdapterMode::Fixture, AdapterMode::Disabled, &disabled, &mixed).is_err());
    }

    #[test]
    fn duplicate_builtin_pipeline_ids_fail_startup_naming_both_files() {
        let dir = std::env::temp_dir().join(format!("hub-pipeline-dup-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        for (file, path) in [("a.json", "f/studio/a"), ("b.json", "f/studio/b")] {
            std::fs::write(
                dir.join(file),
                format!(r#"{{"name":"{file}","version":1,"pipeline_id":"studio.render","windmill_path":"{path}"}}"#),
            )
            .unwrap();
        }
        let err = read_registry(&dir).unwrap_err().to_string();
        assert!(err.contains("a.json") && err.contains("b.json"), "both files are named: {err}");
        assert!(err.contains("studio.render"), "{err}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
