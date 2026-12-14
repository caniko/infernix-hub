//! Ports to the systems the hub does not own. Each has a live adapter and a
//! fixture adapter in `hub-integrations`; the domain only sees these traits.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
pub use contracts::{HumanizeInput, HumanizeOutput, HumanizeOutput as HumanizeResult};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, thiserror::Error)]
pub enum PortError {
    /// The request never reached the remote side; safe to retry.
    #[error("unreachable: {0}")]
    Unreachable(String),
    /// The request may have been applied remotely (timeout/reset after send).
    /// Never resubmit on this; reconcile first.
    #[error("outcome unknown: {0}")]
    Ambiguous(String),
    /// The remote side answered and refused.
    #[error("rejected ({status}): {message}")]
    Rejected { status: u16, message: String },
    #[error("unsupported: {0}")]
    Unsupported(String),
    #[error("not found")]
    NotFound,
}

pub type PortResult<T> = Result<T, PortError>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForeignRef {
    pub id: String,
    pub url: Option<String>,
}

// ── Paperclip ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IssueRequest {
    pub company_id: String,
    pub title: String,
    pub description: String,
    /// Stable hub key so a retried create links the same issue.
    pub origin_key: String,
    /// Paperclip project (studio company) that owns the issue.
    #[serde(default)]
    pub project_id: Option<String>,
    /// Paperclip agent assigned to start the work (the Showrunner).
    #[serde(default)]
    pub assignee_agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueCommentRequest {
    pub issue_id: String,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "clientRequestId")]
    pub client_request_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueUpdateRequest {
    pub issue_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "commentClientRequestId")]
    pub comment_client_request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reopen: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PaperclipIssueView {
    pub status: String,
    pub interruption: Option<PaperclipInterruption>,
    pub execution_blocker: Option<PaperclipExecutionBlocker>,
    pub blocker_attention: Option<PaperclipAttention>,
    pub review_attention: Option<PaperclipAttention>,
    pub successful_run_handoff: Option<PaperclipAttention>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PaperclipInterruption {
    pub state: Option<String>,
    pub responsibility: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PaperclipExecutionBlocker {}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct PaperclipAttention {
    pub state: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalRequest {
    pub company_id: String,
    pub title: String,
    pub summary: String,
    pub issue_id: Option<String>,
    /// The exact release revision the approval authorizes.
    pub release_revision_id: String,
    pub payload_hash: String,
    pub actions: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalStatus {
    Pending,
    Approved,
    Rejected,
    RevisionRequested,
    Cancelled,
}

/// Authoritative read of a native approval.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalView {
    pub id: String,
    pub status: ApprovalStatus,
    /// The human board user who decided, as Paperclip reports it.
    pub decided_by_user_id: Option<String>,
    pub decided_at: Option<DateTime<Utc>>,
    /// Hash echoed from the approval's own payload.
    pub payload_hash: Option<String>,
    pub release_revision_id: Option<String>,
    pub raw: Value,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PaperclipCompany {
    pub id: Uuid,
    pub name: String,
    pub status: String,
}

#[async_trait]
pub trait Paperclip: Send + Sync {
    fn board_url(&self) -> Option<String>;
    async fn activity_companies(&self) -> PortResult<Vec<PaperclipCompany>>;
    async fn work_activity(&self, company: Uuid) -> PortResult<contracts::paperclip::CompanyActivity>;
    async fn create_issue(&self, req: &IssueRequest) -> PortResult<ForeignRef>;
    async fn get_issue(&self, _id: &str) -> PortResult<PaperclipIssueView> {
        Err(PortError::Unsupported("Paperclip issue reads are unavailable".into()))
    }
    async fn comment_issue(&self, _req: &IssueCommentRequest) -> PortResult<ForeignRef> {
        Err(PortError::Unsupported("Paperclip issue comments are unavailable".into()))
    }
    async fn update_issue(&self, _req: &IssueUpdateRequest) -> PortResult<ForeignRef> {
        Err(PortError::Unsupported("Paperclip issue updates are unavailable".into()))
    }
    async fn verify_routing(&self, _company_id: &str, _project_id: Option<&str>, _assignee_agent_id: Option<&str>) -> PortResult<()> {
        Ok(())
    }
    async fn create_approval(&self, req: &ApprovalRequest) -> PortResult<ForeignRef>;
    async fn get_approval(&self, id: &str) -> PortResult<ApprovalView>;
}

// ── Windmill ────────────────────────────────────────────────────────────────

/// Versioned input to the generation procedure (request_version = 1).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GenerationJob {
    pub request_version: i32,
    pub generation_request_id: String,
    pub windmill_path: String,
    pub engine_instance_id: String,
    pub engine_base_url: String,
    /// API-format ComfyUI graph with the bound inputs already applied, one per variant.
    pub prompts: Vec<Value>,
    /// Hub-chosen prompt ids, one per prompt, sent as `prompt_id` so a lost
    /// submission response can still be reconciled by id.
    pub prompt_ids: Vec<String>,
    /// `client_id` for `/prompt` so the hub's `/ws` listener receives progress.
    pub comfy_client_id: String,
    /// Hub endpoint the procedure posts receipts to.
    pub receipt_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublicationTimer {
    pub intent_id: String,
    pub schedule_revision: i32,
    pub due_at: DateTime<Utc>,
    pub dispatch_url: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobView {
    pub id: String,
    pub status: JobStatus,
    pub raw: Value,
}

#[async_trait]
pub trait Windmill: Send + Sync {
    /// Starts the async, version-pinned generation procedure; returns the root job id.
    async fn run_generation(&self, job: &GenerationJob) -> PortResult<String>;
    /// Arms the publication timer; returns the job id. The hub rejects stale revisions.
    async fn schedule_publication(&self, timer: &PublicationTimer) -> PortResult<String>;
    async fn job(&self, id: &str) -> PortResult<JobView>;
    async fn cancel_job(&self, id: &str) -> PortResult<()>;
}

// ── ComfyUI ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutputFile {
    pub node_id: String,
    pub filename: String,
    pub subfolder: String,
    pub kind: String,
}

/// Whole-prompt outcome from `/history/{prompt_id}` (not per-node events).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PromptOutcome {
    /// Not in history: queued, running, or unknown to the engine.
    Pending {
        queue_position: Option<usize>,
        running: bool,
    },
    Succeeded {
        outputs: Vec<OutputFile>,
    },
    Failed {
        message: String,
    },
    /// Neither queued, running nor in history (history may have been cleared).
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CancelOutcome {
    Dequeued,
    Interrupted,
    AlreadyFinished,
    /// Targeted cancellation not supported and the prompt is running; we
    /// refuse to interrupt globally.
    Unsupported(String),
}

/// Progress hints from `/ws`. Display only: a node's `executed` output is not
/// whole-workflow success; terminal state comes from `outcome`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ProgressEvent {
    Started {
        prompt_id: String,
    },
    Executing {
        prompt_id: String,
        node: String,
    },
    Progress {
        prompt_id: String,
        node: Option<String>,
        value: u64,
        max: u64,
    },
    NodeExecuted {
        prompt_id: String,
        node: String,
    },
    /// `execution_success`: a hint to reconcile now.
    Finished {
        prompt_id: String,
    },
    Error {
        prompt_id: String,
        message: String,
    },
    Interrupted {
        prompt_id: String,
    },
}

/// Prompt ids the engine reports in `/queue`, ours or not.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct EngineLoad {
    pub running: Vec<String>,
    pub pending: Vec<String>,
}

#[async_trait]
pub trait Comfy: Send + Sync {
    /// Puts an input image where `LoadImage` reads it. Idempotent for the same name and bytes.
    async fn upload(&self, base_url: &str, name: &str, mime: &str, bytes: &[u8]) -> PortResult<()>;
    /// Current queue, for GPU admission.
    async fn load(&self, base_url: &str) -> PortResult<EngineLoad>;
    /// Streams progress for prompts submitted with `client_id` until the socket
    /// closes; the caller reconnects and reconciles through `outcome`.
    async fn subscribe(&self, base_url: &str, client_id: &str, tx: tokio::sync::mpsc::Sender<ProgressEvent>) -> PortResult<()>;
    async fn outcome(&self, base_url: &str, prompt_id: &str) -> PortResult<PromptOutcome>;
    async fn fetch(&self, base_url: &str, file: &OutputFile) -> PortResult<Vec<u8>>;
    async fn cancel(&self, base_url: &str, prompt_id: &str) -> PortResult<CancelOutcome>;
}

// ── Pipelines (additive generation backend) ─────────────────────────────────

/// Versioned input to a registered pipeline (request_version = 1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PipelineRequest {
    pub request_version: i32,
    pub generation_request_id: Uuid,
    /// Registered pipeline id, e.g. `studio.render`.
    pub pipeline_id: String,
    /// Pipeline-specific inputs; the pipeline validates them.
    pub inputs: Value,
    /// Stable per attempt.
    pub idempotency_key: String,
    /// Hub endpoint the pipeline posts receipts to.
    pub receipt_url: String,
    /// Hub endpoint that accepts artifact bytes (`POST`).
    pub artifact_url: String,
}

/// Opaque external handle for a pipeline run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PipelineRun {
    pub external_id: String,
    pub raw: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum PipelineStatus {
    Pending,
    Running {
        progress: Option<f32>,
    },
    /// Deferred by the pipeline (e.g. VRAM busy); the worker defers the
    /// outbox row instead of spending a retry.
    Deferred {
        reason: String,
    },
    /// The complete output manifest.
    Succeeded {
        artifacts: Vec<contracts::ArtifactRef>,
    },
    Failed {
        reason: String,
    },
    Cancelled,
}

/// A registered generation pipeline. ComfyUI stays the built-in path; this is
/// an additive second backend selected by `workflows.pipeline_id`.
#[async_trait]
pub trait Pipeline: Send + Sync {
    async fn submit(&self, req: &PipelineRequest) -> PortResult<PipelineRun>;
    async fn status(&self, run: &PipelineRun) -> PortResult<PipelineStatus>;
    async fn cancel(&self, run: &PipelineRun) -> PortResult<CancelOutcome>;
    /// The run an earlier submission of this request started, if the backend
    /// still knows it. Read when the hub holds a submission claim but never
    /// recorded the handle (a crash between the two), so the run is adopted
    /// instead of submitted twice. `Ok(None)` means the backend has no such
    /// run; the default implements a backend that cannot answer.
    async fn find(&self, _req: &PipelineRequest) -> PortResult<Option<PipelineRun>> {
        Ok(None)
    }
}

// ── Publishing & engagement transport ───────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaBlob {
    pub sha256: String,
    pub mime: String,
    pub alt_text: String,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishRequest {
    pub account_id: String,
    pub platform: String,
    /// Stable per delivery attempt; providers that support it dedupe on it.
    pub idempotency_key: String,
    pub text: String,
    pub media: Vec<MediaBlob>,
    pub platform_settings: Value,
    pub reply_to: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderState {
    /// Transport accepted it; not yet confirmed on the platform.
    Accepted,
    Published,
    Failed,
    /// The provider cannot confirm whether the platform published it.
    OutcomeUnknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderPost {
    pub provider_id: String,
    pub state: ProviderState,
    pub url: Option<String>,
    pub raw: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplyRequest {
    pub account_id: String,
    pub idempotency_key: String,
    pub thread_id: String,
    pub in_reply_to: Option<String>,
    pub text: String,
}

#[async_trait]
pub trait Publisher: Send + Sync {
    async fn submit(&self, req: &PublishRequest) -> PortResult<ProviderPost>;
    /// Reconciliation read by idempotency key; `None` means the provider has no record.
    async fn lookup(&self, account_id: &str, idempotency_key: &str) -> PortResult<Option<ProviderPost>>;

    async fn lookup_post(&self, req: &LookupRequest) -> PortResult<Option<ProviderPost>> {
        self.lookup(&req.account_id, &req.idempotency_key).await
    }

    /// Partition lookups into independently deadline-bound remote reads.
    /// Adapters may combine requests only when one remote read answers all of them.
    fn lookup_reads<'a>(&'a self, requests: &'a [LookupRequest]) -> Vec<LookupRead<'a>> {
        requests
            .iter()
            .enumerate()
            .map(|(index, request)| LookupRead {
                indices: vec![index],
                fetch: Box::pin(async move { vec![self.lookup_post(request).await] }),
            })
            .collect()
    }

    async fn reply(&self, req: &ReplyRequest) -> PortResult<ProviderPost>;
    async fn lookup_reply(&self, account_id: &str, idempotency_key: &str) -> PortResult<Option<ProviderPost>>;
}

#[derive(Debug, Clone)]
pub struct LookupRequest {
    pub account_id: String,
    pub idempotency_key: String,
    pub provider_post_id: Option<String>,
    pub submitted_at: Option<DateTime<Utc>>,
}

type LookupOutcomes = Vec<PortResult<Option<ProviderPost>>>;

/// One remote status read, returning outcomes in the order of its request indices.
pub struct LookupRead<'a> {
    pub indices: Vec<usize>,
    pub fetch: std::pin::Pin<Box<dyn Future<Output = LookupOutcomes> + Send + 'a>>,
}

#[derive(Debug, Clone)]
pub struct RemotePostizIntegration {
    pub id: String,
    pub name: String,
    pub identifier: String,
    pub profile: Option<String>,
    pub disabled: bool,
    pub picture: Option<String>,
    pub raw: Value,
}

#[derive(Debug, Clone)]
pub struct RemotePostizPost {
    pub post_id: String,
    pub integration_id: String,
    pub state: String,
    pub publish_date: DateTime<Utc>,
    pub release_url: Option<String>,
    pub content_preview: String,
    pub raw: Value,
}

#[async_trait]
pub trait PostizDataSource: Send + Sync {
    async fn list_integrations(&self) -> PortResult<Vec<RemotePostizIntegration>>;
    async fn list_posts(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> PortResult<Vec<RemotePostizPost>>;
    async fn find_slot(&self, integration_id: &str) -> PortResult<DateTime<Utc>>;
}

/// Run four independent items at a time without cancelling the rest on failure.
pub async fn for_each_status<I, F, Fut>(items: I, read: F) -> crate::DResult<()>
where
    I: Iterator + Send,
    F: Fn(I::Item) -> Fut + Sync,
    Fut: Future<Output = crate::DResult<()>> + Send,
{
    let items = std::sync::Mutex::new(items);
    let lane = || async {
        let mut result = Ok(());
        loop {
            let item = items.lock().unwrap_or_else(|e| e.into_inner()).next();
            let Some(item) = item else { return result };
            result = result.and(read(item).await);
        }
    };
    let (a, b, c, d) = tokio::join!(lane(), lane(), lane(), lane());
    a.and(b).and(c).and(d)
}

// ── Durable media ───────────────────────────────────────────────────────────

pub type AssetReader = Box<dyn tokio::io::AsyncRead + Unpin + Send>;

/// Validated bytes not yet visible to readers. Dropping discards the staging object.
#[async_trait]
pub trait StagedAsset: Send {
    async fn publish(self: Box<Self>) -> std::io::Result<(String, u64)>;
}

#[async_trait]
pub trait AssetStore: Send + Sync {
    /// Writes to a temporary object, fsyncs, verifies the checksum and moves it
    /// into place; returns the storage key only once the object is final.
    async fn put(&self, sha256: &str, bytes: &[u8]) -> std::io::Result<String>;
    async fn get(&self, key: &str) -> std::io::Result<Vec<u8>>;
    /// Validate the advertised digest and size without publishing the object.
    async fn stage_reader(
        &self,
        sha256: &str,
        body: &mut (dyn tokio::io::AsyncRead + Unpin + Send),
        limit: u64,
    ) -> std::io::Result<Box<dyn StagedAsset>>;
    /// Verify the whole immutable object before returning a reader for that same object.
    async fn open_verified(&self, key: &str, sha256: &str) -> std::io::Result<AssetReader>;
}

// ── Creative assistant (local inference) ────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssistantTurn {
    pub role: String,
    pub body: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssistantReply {
    pub body: String,
    /// A suggested canon change; recorded as a proposal, never applied.
    pub canon_suggestion: Option<contracts::CanonBody>,
    pub model: String,
}

#[async_trait]
pub trait Assistant: Send + Sync {
    /// `context` carries the brief, accepted canon and linked Paperclip work.
    async fn reply(&self, context: &Value, turns: &[AssistantTurn]) -> PortResult<AssistantReply>;
}

/// Synchronous humanizer-rs wire request. The Hub preview DTO is separate.
#[derive(Debug, Clone, Default, Serialize)]
pub struct HumanizeRequest {
    pub text: String,
    pub locked_facts: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_chars: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub best_of_n: Option<u8>,
    pub allow_q3_fallback: bool,
    pub skip_judge: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub voice: Option<VoiceOptions>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct VoiceOptions {
    pub mode: contracts::VoiceMode,
    pub avoid: Vec<String>,
    pub exemplars: Vec<HumanizerVoiceExemplar>,
    pub reference_lines: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_similarity_band: Option<[f32; 2]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spoken: Option<SpokenConstraints>,
}

#[derive(Debug, Clone, Serialize)]
pub struct HumanizerVoiceExemplar {
    pub draft: String,
    pub rewrite: String,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct SpokenConstraints {
    pub max_sentence_words: Option<usize>,
    pub min_words: Option<usize>,
    pub max_words: Option<usize>,
    pub forbid_parentheses: bool,
    pub forbid_urls: bool,
}

impl Default for SpokenConstraints {
    fn default() -> Self {
        Self { max_sentence_words: Some(28), min_words: None, max_words: None, forbid_parentheses: true, forbid_urls: true }
    }
}

#[async_trait]
pub trait Humanizer: Send + Sync {
    /// Rewrite a draft synchronously and report the judge result.
    async fn humanize(&self, req: HumanizeInput) -> PortResult<HumanizeOutput>;

    /// Voice-aware rewrite, using the strict humanizer-rs wire options.
    async fn humanize_with_voice(&self, _req: &HumanizeRequest) -> PortResult<HumanizeResult> {
        Err(PortError::Unsupported("humanizer voice options are unavailable".into()))
    }

    fn is_enabled(&self) -> bool {
        true
    }
}

// ── Shared-GPU peers ────────────────────────────────────────────────────────

/// Another GPU tenant (llama-swap) whose loaded models occupy the device.
#[async_trait]
pub trait GpuPeer: Send + Sync {
    /// True when any model is loaded or loading at `running_url` (llama-swap `GET /running`).
    async fn busy(&self, running_url: &str) -> PortResult<bool>;
}

// ── Generic AI Model Providers ──────────────────────────────────────────────

/// Targeted intent handed to a [`ProviderOps`] facet.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderIntent {
    pub operation_id: Uuid,
    pub provider_id: String,
    pub actor: String,
    pub idempotency_key: String,
    pub target_account_id: Option<String>,
    pub target_host: Option<String>,
    pub target_user: Option<String>,
    pub target_router_id: Option<String>,
    pub expected_revision: Option<i64>,
    #[serde(default)]
    pub require_rescue_confirmation: bool,
}

/// Immediate outcome of submitting a typed command to a [`ModelProvider`] facet.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ProviderDispatch {
    /// Command completed synchronously with a sanitized receipt.
    Completed { receipt: Value },
    /// Command accepted and queued for an async worker or user-session collector.
    Accepted { receipt: Option<Value> },
    /// Command requires attended operator action (e.g. FIDO2 / browser login / ops queue).
    AwaitingOperator { message: String, receipt: Option<Value> },
}

/// Result of reconciling an earlier submitted operation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ProviderReconciliation {
    Applied { receipt: Value },
    NotApplied { reason: String },
    StillPending,
    Unknown { reason: String },
}

/// Generic capability-gated command facet for a [`ModelProvider`].
#[async_trait]
pub trait ProviderOps<C: Send + Sync>: Send + Sync {
    fn supported(&self) -> contracts::providers::ProviderCapabilities;
    async fn submit(&self, intent: &ProviderIntent, command: &C) -> PortResult<ProviderDispatch>;
    async fn reconcile(&self, _intent: &ProviderIntent) -> PortResult<ProviderReconciliation> {
        Ok(ProviderReconciliation::Unknown { reason: "reconciliation not implemented by provider".into() })
    }
}

/// Capability facets exposed by a [`ModelProvider`]. A push-only or read-only
/// provider leaves command facets `None` instead of implementing fake methods.
pub struct ProviderFacets<'a> {
    pub observations: std::collections::BTreeSet<contracts::providers::EvidenceKind>,
    pub quota: Option<&'a dyn ProviderOps<contracts::providers::QuotaCommand>>,
    pub accounts: Option<&'a dyn ProviderOps<contracts::providers::AccountCommand>>,
    pub credentials: Option<&'a dyn ProviderOps<contracts::providers::CredentialCommand>>,
    pub key_groups: Option<&'a dyn ProviderOps<contracts::providers::KeyGroupCommand>>,
    pub models: Option<&'a dyn ProviderOps<contracts::providers::ModelCommand>>,
    pub routing: Option<&'a dyn ProviderOps<contracts::providers::RoutingCommand>>,
    pub probes: Option<&'a dyn ProviderOps<contracts::providers::ProbeCommand>>,
}

impl<'a> ProviderFacets<'a> {
    pub fn observation_only(observations: std::collections::BTreeSet<contracts::providers::EvidenceKind>) -> Self {
        Self { observations, quota: None, accounts: None, credentials: None, key_groups: None, models: None, routing: None, probes: None }
    }

    pub fn capabilities(&self) -> contracts::providers::ProviderCapabilities {
        let mut caps = contracts::providers::ProviderCapabilities::new();
        if let Some(f) = self.quota {
            caps.extend(f.supported());
        }
        if let Some(f) = self.accounts {
            caps.extend(f.supported());
        }
        if let Some(f) = self.credentials {
            caps.extend(f.supported());
        }
        if let Some(f) = self.key_groups {
            caps.extend(f.supported());
        }
        if let Some(f) = self.models {
            caps.extend(f.supported());
        }
        if let Some(f) = self.routing {
            caps.extend(f.supported());
        }
        if let Some(f) = self.probes {
            caps.extend(f.supported());
        }
        caps
    }
}

/// Generic trait implemented by every AI model provider integration (built-ins,
/// fixtures, push collectors, Spillway-compatible proxies, and Canix packs).
#[async_trait]
pub trait ModelProvider: Send + Sync {
    fn descriptor(&self) -> contracts::providers::ProviderDescriptor;
    fn facets(&self) -> ProviderFacets<'_>;

    /// Whether commands submitted to this provider are queued for an external collector/worker
    /// rather than executed synchronously by the Hub process (A149).
    fn queues_for_collector(&self) -> bool {
        false
    }

    /// Optional server-side observation pull. Push-collected providers return
    /// `Ok(None)` and emit observations through `POST /v1/providers/{id}/observations`.
    async fn collect(&self) -> PortResult<Option<contracts::providers::ObservationBatch>> {
        Ok(None)
    }
}
