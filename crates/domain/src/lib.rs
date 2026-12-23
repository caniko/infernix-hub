//! Hub domain: the one command layer behind the HTTP API, the worker, the CLI
//! and agent tools. Every mutation goes through a function here that checks
//! the caller's role, changes state and records outbound commands in one
//! transaction.

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, RwLock};

use chrono::{DateTime, Utc};
use contracts::{Principal, Role};
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::PgPool;

pub mod calendar;
pub mod canon;
pub mod content;
pub mod engagement;
pub mod feeds;
pub mod hash;
mod humanizer;
pub mod inference;
pub mod intel;
pub mod look;
pub mod mail;
pub mod mail_bi;
pub mod news;
pub mod notifications;
pub mod opportunities;
pub mod outbox;
pub mod ports;
pub mod postiz;
pub mod production;
pub mod projects;
pub mod providers;
pub mod release;
pub mod renewals;
pub mod soul;
pub mod system;

#[cfg(test)]
mod intel_tests;
#[cfg(test)]
mod mail_calendar_tests;

pub use sqlx;

#[derive(Debug, thiserror::Error)]
pub enum DomainError {
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("{code}: {message}")]
    Denied { code: &'static str, message: String },
    #[error("{0} not found")]
    NotFound(&'static str),
    #[error("{code}: {message}")]
    Conflict { code: &'static str, message: String },
    #[error("{code}: {message}")]
    Invalid { code: &'static str, message: String },
    /// A required external read failed; we fail closed.
    #[error("{code}: {message}")]
    Unavailable { code: &'static str, message: String },
    #[error("{code}: {message}")]
    RateLimited { code: &'static str, message: String },
    #[error("database: {0}")]
    Db(#[from] sqlx::Error),
    #[error("internal: {0}")]
    Internal(String),
}

impl DomainError {
    pub fn code(&self) -> &'static str {
        match self {
            DomainError::Forbidden(_) => "forbidden",
            DomainError::NotFound(_) => "not_found",
            DomainError::Conflict { code, .. } | DomainError::Invalid { code, .. } | DomainError::Unavailable { code, .. } => code,
            DomainError::Denied { code, .. } | DomainError::RateLimited { code, .. } => code,
            DomainError::Db(_) => "database",
            DomainError::Internal(_) => "internal",
        }
    }
}

pub fn conflict(code: &'static str, message: impl Into<String>) -> DomainError {
    DomainError::Conflict { code, message: message.into() }
}

pub fn invalid(code: &'static str, message: impl Into<String>) -> DomainError {
    DomainError::Invalid { code, message: message.into() }
}

pub type DResult<T> = Result<T, DomainError>;

struct ListCursor {
    at: Option<DateTime<Utc>>,
    id: uuid::Uuid,
}

impl ListCursor {
    fn parse(cursor: Option<&str>, collection: &str, nullable: bool) -> DResult<Option<Self>> {
        let Some(cursor) = cursor else { return Ok(None) };
        let invalid_cursor = || invalid("invalid_cursor", "Expected a continuation cursor from this list");
        let (at, id) = cursor
            .strip_prefix(collection)
            .and_then(|tail| tail.strip_prefix('/'))
            .and_then(|tail| tail.split_once('/'))
            .ok_or_else(invalid_cursor)?;
        let at = if nullable && at.is_empty() { None } else { Some(at.parse().map_err(|_| invalid_cursor())?) };
        let id = uuid::Uuid::parse_str(id).map_err(|_| invalid_cursor())?;
        Ok(Some(Self { at, id }))
    }

    fn page<T>(
        mut items: Vec<T>,
        limit: usize,
        collection: &str,
        key: impl FnOnce(&T) -> (Option<DateTime<Utc>>, uuid::Uuid),
    ) -> contracts::ListPage<T> {
        let next_cursor = if items.len() > limit {
            items.truncate(limit);
            let (at, id) = key(&items[limit - 1]);
            let at = at.map(|at| at.to_rfc3339()).unwrap_or_default();
            Some(format!("{collection}/{at}/{id}"))
        } else {
            None
        };
        contracts::ListPage { items, next_cursor }
    }
}

fn list_limit(query: &contracts::ListPageQuery) -> usize {
    query.limit.unwrap_or(200).clamp(1, 200) as usize
}

/// Static configuration the domain needs at runtime.
#[derive(Debug, Clone, Default)]
pub struct HubConfig {
    /// Authenticated principal name → owner of mail and calendar data.
    pub principal_owners: BTreeMap<String, String>,
    /// One member principal may read cross-company activity. No owner aliases.
    pub paperclip_activity_member: Option<String>,
    /// URL external procedures use to reach this hub (receipts, dispatch).
    pub public_url: String,
    pub company_id: String,
    pub intel: intel::IntelConfig,
    /// Adapter name → (mode, verification, detail) for the status report.
    pub integrations: Vec<contracts::IntegrationStatus>,
    pub postiz_periodic_sync: bool,
    /// Opt in to applying verified rewrites to assistant engagement drafts.
    pub humanizer_auto_apply: bool,
    /// How early a timer may fire relative to `due_at` (clock skew).
    pub dispatch_early_secs: i64,
    /// How long after `due_at` a dispatch is still within its window.
    pub dispatch_window_secs: i64,
    /// Where fleet degradations are filed as Paperclip issues; unset files none.
    pub fleet_issues: Option<FleetIssues>,
    /// How long a daily summary stays fresh; unset disables the stale alert.
    pub summary_stale_hours: Option<u32>,
}

/// Paperclip routing for fleet notifications (the operations company, its
/// project and the agent that starts the fix).
#[derive(Debug, Clone, PartialEq)]
pub struct FleetIssues {
    pub company_id: String,
    pub project_id: Option<String>,
    pub assignee_agent_id: Option<String>,
    pub escalation_timeout_secs: u64,
}

impl Default for FleetIssues {
    fn default() -> Self {
        Self { company_id: String::new(), project_id: None, assignee_agent_id: None, escalation_timeout_secs: 7200 }
    }
}

#[derive(Clone)]
pub struct Hub {
    pub db: PgPool,
    pub config: Arc<HubConfig>,
    pub paperclip: Arc<dyn ports::Paperclip>,
    pub windmill: Arc<dyn ports::Windmill>,
    pub comfy: Arc<dyn ports::Comfy>,
    pub publisher: Arc<dyn ports::Publisher>,
    pub postiz_data: Option<Arc<dyn ports::PostizDataSource>>,
    pub assets: Arc<dyn ports::AssetStore>,
    pub assistant: Arc<dyn ports::Assistant>,
    pub humanizer: Arc<dyn ports::Humanizer>,
    pub gpu_peer: Arc<dyn ports::GpuPeer>,
    /// Publishing channels keyed by `accounts.transport`; dispatch uses only
    /// the transport frozen into the release action.
    pub channels: Arc<BTreeMap<String, Arc<dyn ports::Publisher>>>,
    /// Generation pipelines keyed by `workflows.pipeline_id`.
    pub pipelines: Arc<BTreeMap<String, Arc<dyn ports::Pipeline>>>,
    /// Pack-provided outbox topics. Core topics stay in the worker's match.
    pub topics: Arc<BTreeMap<String, Arc<dyn outbox::OutboxHandler>>>,
    /// Registered AI model providers (built-ins, fixtures, and pack providers).
    pub providers: Arc<BTreeMap<String, Arc<dyn ports::ModelProvider>>>,
    /// Wakes long-polling notification readers after a committed change.
    pub notified: Arc<tokio::sync::Notify>,
    /// Status feed states the producer loop last saw, for `/v1/status`.
    pub feeds: Arc<std::sync::RwLock<Vec<contracts::FeedState>>>,
    pub worker_enabled: Arc<AtomicBool>,
    pub worker_started_at: Arc<RwLock<Option<DateTime<Utc>>>>,
    pub worker_last_tick: Arc<RwLock<Option<DateTime<Utc>>>>,
    pub sync_health: Arc<RwLock<BTreeMap<String, SyncSourceHealth>>>,
}

#[derive(Debug, Clone, Default)]
pub struct SyncSourceHealth {
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
    pub last_ok_at: Option<DateTime<Utc>>,
    pub last_error_at: Option<DateTime<Utc>>,
}

/// The authenticated caller plus the request's correlation id.
#[derive(Debug, Clone)]
pub struct Actor {
    pub principal: Principal,
    pub correlation_id: Option<String>,
}

impl Actor {
    pub fn require(&self, roles: &[Role]) -> DResult<()> {
        if roles.contains(&self.principal.role) {
            Ok(())
        } else {
            Err(DomainError::Forbidden(format!("role {} may not perform this action", self.principal.role)))
        }
    }

    pub fn name(&self) -> String {
        format!("{}:{}", self.principal.role, self.principal.name)
    }

    /// The internal worker identity.
    pub fn system() -> Self {
        Actor { principal: Principal { id: uuid::Uuid::nil(), name: "worker".into(), role: Role::Procedure }, correlation_id: None }
    }
}

pub const ANY_READER: &[Role] = &[Role::Operator, Role::Agent];
pub const OPERATOR: &[Role] = &[Role::Operator];
pub const OPERATOR_OR_AGENT: &[Role] = &[Role::Operator, Role::Agent];
/// The procedure role is a machine caller; observations are its only renewal
/// write, and never a rotation.
pub const OPERATOR_OR_PROCEDURE: &[Role] = &[Role::Operator, Role::Procedure];
/// Collectors authenticate per `(host, unix_user)` for telemetry and operation receipts.
pub const OPERATOR_OR_COLLECTOR: &[Role] = &[Role::Operator, Role::Collector];

impl HubConfig {
    pub fn can_read_paperclip_activity(&self, actor: &Actor) -> bool {
        actor.principal.role == Role::Operator
            || (actor.principal.role == Role::Member && self.paperclip_activity_member.as_deref() == Some(&actor.principal.name))
    }

    fn resolve_owner(&self, actor: &Actor) -> DResult<String> {
        let name = &actor.principal.name;
        if self.principal_owners.is_empty() && matches!(actor.principal.role, Role::Operator | Role::Member) {
            return Ok(name.clone());
        }
        self.principal_owners
            .get(name)
            .filter(|owner| !owner.trim().is_empty())
            .cloned()
            .ok_or_else(|| DomainError::Forbidden("principal is not mapped to a mail/calendar owner".into()))
    }
}

impl Hub {
    pub fn resolve_owner(&self, actor: &Actor) -> DResult<String> {
        self.config.resolve_owner(actor)
    }

    /// Only internal/procedure entry points accept an explicit owner.
    fn sync_owner<'a>(actor: &Actor, owner: &'a str) -> DResult<&'a str> {
        actor.require(&[Role::Procedure])?;
        if owner.trim().is_empty() {
            return Err(invalid("invalid_owner", "owner must not be empty"));
        }
        Ok(owner)
    }
}

/// Decode rows produced by `select to_jsonb(t) from (...) t` into contract
/// types. Column names are the contract field names.
pub(crate) fn decode<T: DeserializeOwned>(rows: Vec<Value>) -> DResult<Vec<T>> {
    rows.into_iter().map(|v| serde_json::from_value(v).map_err(|e| DomainError::Internal(format!("decode: {e}")))).collect()
}

pub(crate) fn decode_one<T: DeserializeOwned>(row: Value) -> DResult<T> {
    serde_json::from_value(row).map_err(|e| DomainError::Internal(format!("decode: {e}")))
}

/// Append to the audit log inside the caller's transaction.
pub(crate) async fn audit(
    tx: &mut sqlx::PgConnection,
    actor: &Actor,
    action: &str,
    subject_type: &str,
    subject_id: impl ToString,
    detail: Value,
) -> DResult<()> {
    sqlx::query(
        "insert into audit_log (actor, action, subject_type, subject_id, correlation_id, detail)
         values ($1, $2, $3, $4, $5, $6)",
    )
    .bind(actor.name())
    .bind(action)
    .bind(subject_type)
    .bind(subject_id.to_string())
    .bind(&actor.correlation_id)
    .bind(detail)
    .execute(tx)
    .await?;
    Ok(())
}

pub async fn history(db: &PgPool, subject_type: &str, subject_id: &str) -> DResult<Vec<contracts::HistoryEntry>> {
    history_in_scope(db, subject_type, subject_id, None, true).await
}

pub async fn history_for_actor(hub: &Hub, actor: &Actor, subject_type: &str, subject_id: &str) -> DResult<Vec<contracts::HistoryEntry>> {
    if matches!(subject_type, "intent" | "release") {
        actor.require(OPERATOR)?;
    }
    if subject_type == "opportunity" && actor.principal.role == Role::Agent {
        let id = uuid::Uuid::parse_str(subject_id).map_err(|_| DomainError::NotFound("opportunity"))?;
        opportunities::get(hub, actor, id).await?;
    }
    let operator = actor.principal.role == Role::Operator;
    let owner = (subject_type == "notification" && operator).then_some(actor.principal.name.as_str());
    history_in_scope(&hub.db, subject_type, subject_id, owner, operator).await
}

async fn history_in_scope(
    db: &PgPool,
    subject_type: &str,
    subject_id: &str,
    owner: Option<&str>,
    include_release_details: bool,
) -> DResult<Vec<contracts::HistoryEntry>> {
    if matches!(subject_type, "signal" | "intel_source") {
        return Err(DomainError::NotFound("history"));
    }
    // Fail closed: only an existing ownerless renewal has readable history, so a
    // member's renewal stays hidden even after its row is gone.
    if subject_type == "renewal" {
        let public: bool = sqlx::query_scalar("select exists(select 1 from renewals where id::text = $1 and owner is null)")
            .bind(subject_id)
            .fetch_one(db)
            .await?;
        if !public {
            return Err(DomainError::NotFound("renewal"));
        }
    }
    // Release audits on content can contain intent IDs and raw approval payloads.
    // Old bulk notification audits have no owner marker. Hide those rather than
    // exposing identifiers from the former cross-owner operator view.
    let rows: Vec<Value> = sqlx::query_scalar(
        "select to_jsonb(a) from (select id, at, actor, action, subject_type, subject_id, correlation_id, detail
         from audit_log a where subject_type = $1 and subject_id = $2
           and ($4 or $1 <> 'content' or a.action not like 'release.%')
           and ($1 <> 'notification'
                or ($2 = '*' and a.detail ? 'owner' and (a.detail->>'owner' is null or a.detail->>'owner' = $3))
                or exists (select 1 from notifications n where n.id::text=$2 and (n.owner is null or n.owner=$3)))
         order by id desc limit 200) a",
    )
    .bind(subject_type)
    .bind(subject_id)
    .bind(owner)
    .bind(include_release_details)
    .fetch_all(db)
    .await?;
    decode(rows)
}

pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!();

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MigrationStatus {
    pub pending: Vec<i64>,
    pub ahead: Vec<i64>,
}

pub async fn migration_status(db: &PgPool) -> DResult<MigrationStatus> {
    Ok(compare_migrations(&applied_migrations(db).await?))
}

fn compare_migrations(applied: &[i64]) -> MigrationStatus {
    let bundled: Vec<_> = MIGRATOR.iter().filter(|m| !m.migration_type.is_down_migration()).map(|m| m.version).collect();
    MigrationStatus {
        pending: bundled.iter().copied().filter(|v| !applied.contains(v)).collect(),
        ahead: applied.iter().copied().filter(|v| !bundled.contains(v)).collect(),
    }
}

/// Embedded migrations not yet applied successfully (all of them on an empty database).
pub async fn pending_migrations(db: &PgPool) -> DResult<Vec<i64>> {
    Ok(migration_status(db).await?.pending)
}

pub async fn applied_migrations(db: &PgPool) -> DResult<Vec<i64>> {
    let exists: bool = sqlx::query_scalar("select to_regclass('_sqlx_migrations') is not null").fetch_one(db).await?;
    let applied: Vec<i64> = if exists {
        sqlx::query_scalar("select version from _sqlx_migrations where success order by version").fetch_all(db).await?
    } else {
        vec![]
    };
    Ok(applied)
}

#[cfg(test)]
mod owner_tests {
    use super::*;

    #[test]
    fn distinguishes_missing_and_unknown_migrations() {
        let mut applied = compare_migrations(&[]).pending;
        let missing = applied.pop().unwrap();
        applied.push(missing + 1);
        assert_eq!(compare_migrations(&applied), MigrationStatus { pending: vec![missing], ahead: vec![missing + 1] });
    }

    #[test]
    fn owner_mapping_is_fail_closed_when_configured_even_for_procedures() {
        let procedure = Actor::system();
        let mut user = procedure.clone();
        user.principal.name = "alice-login".into();
        user.principal.role = Role::Operator;
        let mut config = HubConfig::default();
        assert_eq!(config.resolve_owner(&user).unwrap(), "alice-login");
        config.principal_owners.insert("alice-login".into(), "alice".into());
        assert_eq!(config.resolve_owner(&user).unwrap(), "alice");
        assert!(matches!(config.resolve_owner(&procedure), Err(DomainError::Forbidden(_))));
        assert!(matches!(Hub::sync_owner(&user, "alice"), Err(DomainError::Forbidden(_))));
        assert_eq!(Hub::sync_owner(&procedure, "alice").unwrap(), "alice");
    }

    #[test]
    fn empty_mail_owner_map_only_falls_back_for_humans() {
        let mut config = HubConfig::default();
        let mut actor = Actor::system();
        for role in [Role::Agent, Role::Ingest, Role::Procedure, Role::Collector] {
            actor.principal.role = role;
            assert!(matches!(config.resolve_owner(&actor), Err(DomainError::Forbidden(_))));
        }
        for role in [Role::Operator, Role::Member] {
            actor.principal.role = role;
            assert_eq!(config.resolve_owner(&actor).unwrap(), actor.principal.name);
        }
        actor.principal.role = Role::Agent;
        config.principal_owners.insert(actor.principal.name.clone(), "mapped".into());
        assert_eq!(config.resolve_owner(&actor).unwrap(), "mapped");
    }
}
