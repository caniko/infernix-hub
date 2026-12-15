use std::{
    collections::{BTreeMap, btree_map::Entry},
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use contracts::{
    client::HubClient,
    providers::{
        AccountStatus, EnrollmentState, EvidenceKind, ModelAccount, ObservationBatch, ProviderHealth, QuotaObservationState, QuotaSampleIn,
        QuotaStatus, QuotaUnit, QuotaWindow, QuotaWindowKind, ResetCadence,
    },
};
use integrations::providers::opencode::codex_plan_percent;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};

const PROVIDER: &str = "omp";
const CODEX: &str = "openai-codex";
const LABEL: &str = "OpenAI Codex (OMP)";
const MAX_SNAPSHOT_BYTES: usize = 1024 * 1024;
const SNAPSHOT_VERSION: u32 = 1;

#[derive(clap::Args)]
pub(crate) struct Options {
    /// Snapshot path, or '-' for stdin.
    #[arg(long)]
    snapshot_file: PathBuf,
    #[arg(long, value_parser = source_component)]
    host: String,
    #[arg(long, value_parser = source_component)]
    user: String,
}

fn source_component(value: &str) -> Result<String, &'static str> {
    if value.contains(':') {
        return Err("host and user cannot contain ':'");
    }
    super::provider_id(value)
}

// Borrow individual rows so one bad row does not discard the snapshot.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Snapshot<'a> {
    version: Option<u32>,
    generated_at: i64,
    #[serde(borrow)]
    reports: Vec<&'a RawValue>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawReport<'a> {
    provider: String,
    fetched_at: i64,
    #[serde(borrow)]
    limits: Vec<&'a RawValue>,
    metadata: Metadata,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    account_id: String,
    email: Option<String>,
    plan_type: Option<String>,
    allowed: Option<bool>,
    limit_reached: Option<bool>,
}

#[derive(Deserialize)]
struct Limit {
    id: String,
    scope: Scope,
    window: Window,
    amount: Amount,
    status: Option<String>,
}

#[derive(Deserialize)]
struct Scope {
    provider: String,
    shared: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Window {
    duration_ms: f64,
    resets_at: Option<i64>,
}

#[derive(Deserialize)]
struct Amount {
    unit: String,
    used: f64,
    remaining: f64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SanitizedSnapshot {
    version: u32,
    generated_at: i64,
    reports: Vec<SanitizedReport>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct SanitizedReport {
    provider: String,
    #[serde(with = "chrono::serde::ts_milliseconds")]
    fetched_at: DateTime<Utc>,
    source_id: String,
    plan_type: Option<String>,
    limits: Vec<ChatLimit>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ChatLimit {
    duration_mins: u32,
    resets_at: Option<i64>,
    used_percent: f64,
    remaining_percent: f64,
    status: QuotaStatus,
}

pub(super) async fn run(client: &HubClient, options: Options) -> Result<()> {
    let input = read_input(&options.snapshot_file)?;
    for report in usable_reports(parse_snapshot(&input)?)? {
        let batch = observation_batch(report, &options.host, &options.user);
        crate::print(client.ingest_provider_observations(PROVIDER, &batch).await?);
    }
    Ok(())
}

pub(crate) fn sanitize(input: &Path) -> Result<()> {
    let input = read_input(input)?;
    let sanitized = sanitize_bytes(&input)?;
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &sanitized)?;
    io::Write::write_all(&mut stdout, b"\n")?;
    Ok(())
}

fn sanitize_bytes(input: &[u8]) -> Result<SanitizedSnapshot> {
    let snapshot = parse_snapshot(input)?;
    ensure!(snapshot.version.is_none(), "sanitize-omp expects raw OMP usage JSON");
    let generated_at = snapshot.generated_at;
    let reports = usable_reports(snapshot)?;
    Ok(SanitizedSnapshot { version: SNAPSHOT_VERSION, generated_at, reports })
}

fn usable_reports(snapshot: Snapshot<'_>) -> Result<Vec<SanitizedReport>> {
    let reports = normalize_reports(snapshot)?;
    ensure!(!reports.is_empty(), "OMP snapshot contained no usable Codex reports");
    Ok(reports)
}

fn read_input(path: &Path) -> Result<Vec<u8>> {
    if path.as_os_str() == "-" {
        read_snapshot(io::stdin().lock())
    } else {
        read_snapshot(File::open(path).context("opening OMP snapshot")?)
    }
}

fn read_snapshot(input: impl Read) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    input.take(MAX_SNAPSHOT_BYTES as u64 + 1).read_to_end(&mut bytes).context("reading OMP snapshot")?;
    ensure!(bytes.len() <= MAX_SNAPSHOT_BYTES, "OMP snapshot exceeds 1 MiB");
    Ok(bytes)
}

fn parse_snapshot(input: &[u8]) -> Result<Snapshot<'_>> {
    // Serde errors can contain input strings. Never report the underlying error.
    let snapshot: Snapshot<'_> = serde_json::from_slice(input).map_err(|_| anyhow::anyhow!("invalid OMP snapshot JSON"))?;
    DateTime::from_timestamp_millis(snapshot.generated_at).context("invalid OMP snapshot timestamp")?;
    Ok(snapshot)
}

fn normalize_reports(snapshot: Snapshot<'_>) -> Result<Vec<SanitizedReport>> {
    ensure!(matches!(snapshot.version, None | Some(SNAPSHOT_VERSION)), "unsupported OMP snapshot version");
    let mut reports = BTreeMap::<_, SanitizedReport>::new();
    for raw in snapshot.reports {
        let report = match snapshot.version {
            None => serde_json::from_str::<RawReport<'_>>(raw.get()).ok().and_then(normalize_raw_report),
            Some(_) => serde_json::from_str::<SanitizedReport>(raw.get()).ok(),
        };
        let Some(mut report) = report else { continue };
        if report.provider != CODEX
            || report.source_id.len() != 16
            || !report.source_id.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        {
            continue;
        }
        report.plan_type = recognized_plan(report.plan_type.as_deref());
        let mut windows = BTreeMap::<_, ChatLimit>::new();
        for mut limit in report.limits {
            let Some((key, _)) = window_kind(limit.duration_mins) else { continue };
            limit.used_percent = limit.used_percent.clamp(0.0, 100.0);
            limit.remaining_percent = limit.remaining_percent.clamp(0.0, 100.0);
            match windows.entry(key) {
                Entry::Vacant(slot) => {
                    slot.insert(limit);
                }
                Entry::Occupied(mut slot) if limit.remaining_percent < slot.get().remaining_percent => {
                    slot.insert(limit);
                }
                _ => {}
            }
        }
        if windows.is_empty() {
            continue;
        }
        report.limits = windows.into_values().collect();
        match reports.entry(report.source_id.clone()) {
            Entry::Vacant(slot) => {
                slot.insert(report);
            }
            Entry::Occupied(mut slot) => {
                let existing = slot.get();
                if report.fetched_at > existing.fetched_at
                    || (report.fetched_at == existing.fetched_at && lowest_remaining(&report) < lowest_remaining(existing))
                {
                    slot.insert(report);
                }
            }
        }
    }
    Ok(reports.into_values().collect())
}

fn observation_batch(report: SanitizedReport, host: &str, user: &str) -> ObservationBatch {
    let at = report.fetched_at;
    let source_publisher = format!("omp-usage-tracker:{}", report.source_id);
    let account = model_account(report.source_id, report.plan_type, at, host, user);
    let quota_samples = report
        .limits
        .into_iter()
        .filter_map(|limit| Some(QuotaSampleIn { window: quota_window(limit, at)?, account_id: account.id.clone(), observed_at: at }))
        .collect();
    ObservationBatch {
        provider_id: PROVIDER.into(),
        provider_label: LABEL.into(),
        provider_family: "openai".into(),
        source_host: host.into(),
        source_user: user.into(),
        source_publisher: Some(source_publisher),
        collected_at: at,
        account_inventory_complete: false,
        health: ProviderHealth::Healthy,
        status_message: None,
        router_id: None,
        replace_router_owner: false,
        capabilities: Default::default(),
        evidence_kinds: [EvidenceKind::AccountInventory, EvidenceKind::QuotaWindows].into(),
        accounts: vec![account],
        quota_samples,
        reset_grants: Vec::new(),
        key_groups: Vec::new(),
        models: Vec::new(),
        routing_status: None,
        proxy_logs: Vec::new(),
    }
}

fn lowest_remaining(report: &SanitizedReport) -> f64 {
    report.limits.iter().map(|limit| limit.remaining_percent).fold(100.0, f64::min)
}

fn observed_text(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
}

fn recognized_plan(value: Option<&str>) -> Option<String> {
    let normalized = observed_text(value)?.to_ascii_lowercase();
    match normalized.as_str() {
        "free" | "go" | "plus" | "pro" | "prolite" | "pro_lite" | "promax" | "pro_max" | "team" | "business" | "enterprise" | "edu" => {
            Some(normalized)
        }
        _ => None,
    }
}

fn normalize_raw_report(report: RawReport<'_>) -> Option<SanitizedReport> {
    let account_id = observed_text(Some(&report.metadata.account_id))?;
    let email = observed_text(report.metadata.email.as_deref()).map(str::to_lowercase);
    let fetched_at = DateTime::from_timestamp_millis(report.fetched_at)?;
    let mut digest = Sha256::new();
    digest.update(b"openai-codex:");
    digest.update(account_id.as_bytes());
    if let Some(email) = &email {
        digest.update(b"\0");
        digest.update(email.as_bytes());
    }
    Some(SanitizedReport {
        provider: report.provider,
        fetched_at,
        source_id: hex::encode(&digest.finalize()[..8]),
        plan_type: recognized_plan(report.metadata.plan_type.as_deref()),
        limits: report
            .limits
            .into_iter()
            .filter_map(|raw| raw_chat_limit(serde_json::from_str(raw.get()).ok()?, &report.metadata))
            .collect(),
    })
}

fn model_account(source_id: String, plan: Option<String>, at: DateTime<Utc>, host: &str, user: &str) -> ModelAccount {
    ModelAccount {
        id: format!("{PROVIDER}:{host}:{user}:{source_id}"),
        provider_id: PROVIDER.into(),
        source_account_id: source_id,
        lane: Some("codex".into()),
        lane_observed: true,
        display_name: "OMP Codex account".into(),
        email: None,
        masked_email: None,
        note: None,
        plan,
        tier_multiplier: None,
        observed_capacity_ratio: None,
        status: AccountStatus::Ready,
        enabled: true,
        priority: 0,
        weight: 1,
        cooldown_until: None,
        status_message: None,
        last_error: None,
        last_error_observed: false,
        is_active: false,
        is_preferred: false,
        is_preferred_observed: false,
        is_next_pick: false,
        enrollment_state: EnrollmentState::Verified,
        host: Some(host.into()),
        unix_user: Some(user.into()),
        credential_fingerprint: None,
        last_used_at: None,
        last_observed_at: Some(at),
        capabilities: Default::default(),
        success_count: 0,
        failure_count: 0,
        windows: Vec::new(),
        reset_grant: None,
        rolling_starter: None,
    }
}

fn raw_chat_limit(limit: Limit, metadata: &Metadata) -> Option<ChatLimit> {
    // OMP uses two-part IDs for chat plan slots and three-part IDs for
    // separately metered features (including features with shared=true).
    if !matches!(limit.id.as_str(), "openai-codex:primary" | "openai-codex:secondary")
        || limit.scope.provider != CODEX
        || !limit.scope.shared
        || limit.amount.unit != "percent"
    {
        return None;
    }
    let duration_mins = (limit.window.duration_ms / 60_000.0).round() as u32;
    let (used_percent, remaining_percent) = if limit.status.as_deref() == Some("exhausted") {
        (limit.amount.used, limit.amount.remaining)
    } else {
        codex_plan_percent(limit.amount.used, limit.amount.remaining, metadata.allowed, metadata.limit_reached)
    };
    let status = match limit.status.as_deref() {
        Some("warning") => QuotaStatus::Warning,
        Some("exhausted") => QuotaStatus::Rejected,
        _ if remaining_percent <= 0.0 => QuotaStatus::Rejected,
        Some("ok") => QuotaStatus::Allowed,
        _ => QuotaStatus::Unknown,
    };
    Some(ChatLimit { duration_mins, resets_at: limit.window.resets_at, used_percent, remaining_percent, status })
}

fn window_kind(mins: u32) -> Option<(&'static str, QuotaWindowKind)> {
    match mins {
        8640..=11520 => Some(("primary_window", QuotaWindowKind::Weekly)),
        1..=360 => Some(("session_window", QuotaWindowKind::Session)),
        _ => None,
    }
}

fn quota_window(limit: ChatLimit, at: DateTime<Utc>) -> Option<QuotaWindow> {
    let (key, kind) = window_kind(limit.duration_mins)?;
    let label = match (kind, limit.duration_mins) {
        (QuotaWindowKind::Weekly, _) => "Weekly".into(),
        (_, 300) => "5-hour".into(),
        (_, mins) => format!("{mins} min"),
    };
    Some(QuotaWindow {
        window_key: key.into(),
        label,
        kind,
        unit: QuotaUnit::Percent,
        used_percent: Some(limit.used_percent),
        remaining_percent: Some(limit.remaining_percent),
        used_amount: None,
        limit_amount: None,
        currency: None,
        resets_at: limit.resets_at.and_then(DateTime::from_timestamp_millis),
        window_duration_mins: Some(limit.duration_mins),
        cadence: ResetCadence::Unknown,
        scope_model: None,
        status: limit.status,
        observation_state: QuotaObservationState::Measured,
        observed_at: Some(at),
        stale: false,
        error_reason: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    const AT: i64 = 1_780_000_000_000;

    fn window(slot: &str, duration: i64, remaining: f64) -> Value {
        json!({
            "id": format!("openai-codex:{slot}"), "label": "Plan limit",
            "scope": {"provider": CODEX, "windowId": slot, "shared": true},
            "window": {"id": slot, "label": "Plan window", "durationMs": duration, "resetsAt": AT + duration},
            "amount": {"unit": "percent", "used": 100.0 - remaining, "remaining": remaining},
            "status": if remaining == 0.0 { "exhausted" } else { "ok" },
        })
    }

    fn report(account: &str, at: i64, limits: Vec<Value>) -> Value {
        json!({
            "provider": CODEX, "fetchedAt": at, "limits": limits,
            "metadata": {"accountId": account, "email": "member@example.test", "planType": "pro", "credentialId": "not-exported"},
            "policy": {"priority": i64::MAX, "state": "reserved", "reservePct": 80},
        })
    }

    fn raw_snapshot(reports: Vec<Value>) -> Vec<u8> {
        serde_json::to_vec(&json!({"generatedAt": AT + 1, "reports": reports, "capacity": {}})).unwrap()
    }

    fn batches(input: &[u8]) -> Vec<ObservationBatch> {
        normalize_reports(parse_snapshot(input).unwrap())
            .unwrap()
            .into_iter()
            .map(|report| observation_batch(report, "atlas", "can"))
            .collect()
    }

    fn batch(reports: Vec<Value>) -> ObservationBatch {
        let [batch]: [_; 1] = batches(&raw_snapshot(reports)).try_into().unwrap();
        batch
    }

    #[test]
    fn normalizes_by_duration_not_slot_and_excludes_feature_meters() {
        for (weekly, session) in [("primary", "secondary"), ("secondary", "primary")] {
            let mut unshared = window(weekly, 604_800_000, 0.0);
            unshared["scope"]["shared"] = json!(false);
            let mut tokens = window(weekly, 604_800_000, 0.0);
            tokens["amount"]["unit"] = json!("tokens");
            let batch = batch(vec![report(
                "upstream-id",
                AT,
                vec![
                    window(weekly, 604_800_000, 53.0),
                    window(session, 18_000_000, 120.0),
                    window(weekly, 86_400_000, 0.0),
                    window("spark:primary", 604_800_000, 0.0),
                    window("review:primary", 604_800_000, 0.0),
                    unshared,
                    tokens,
                ],
            )]);
            let [weekly_sample, session_sample] = batch.quota_samples.as_slice() else { panic!("expected one window of each kind") };
            let (weekly_win, session_win) = (&weekly_sample.window, &session_sample.window);
            assert_eq!(
                (weekly_win.window_key.as_str(), weekly_win.label.as_str(), weekly_win.kind, weekly_win.window_duration_mins),
                ("primary_window", "Weekly", QuotaWindowKind::Weekly, Some(10080))
            );
            assert_eq!(
                (session_win.window_key.as_str(), session_win.label.as_str(), session_win.kind, session_win.window_duration_mins),
                ("session_window", "5-hour", QuotaWindowKind::Session, Some(300))
            );
            assert_eq!(weekly_win.remaining_percent, Some(53.0));
            assert_eq!((session_win.used_percent, session_win.remaining_percent), (Some(0.0), Some(100.0)));
            assert_eq!(weekly_win.observed_at.unwrap().timestamp_millis(), AT);
            assert_eq!(weekly_win.resets_at.unwrap().timestamp_millis(), AT + 604_800_000);
        }
    }

    #[test]
    fn rounded_codex_usage_preserves_the_last_percent_through_sanitization() {
        let mut row = report("member", AT, vec![window("primary", 604_800_000, 0.0)]);
        row["limits"][0]["status"] = json!("warning");
        row["metadata"]["allowed"] = json!(true);
        for (reached, expected) in [(false, 1.0), (true, 0.0)] {
            row["metadata"]["limitReached"] = json!(reached);
            let sanitized = sanitize_bytes(&raw_snapshot(vec![row.clone()])).unwrap();
            let batches = batches(&serde_json::to_vec(&sanitized).unwrap());
            let weekly = &batches[0].quota_samples[0].window;
            assert_eq!(weekly.remaining_percent, Some(expected));
            assert_eq!(weekly.used_percent, Some(100.0 - expected));
        }
    }

    #[test]
    fn exhausted_plan_is_healthy_routerless_and_only_exports_allowlisted_fields() {
        let mut row = report("upstream-id", AT, vec![window("primary", 604_800_000, 0.0)]);
        row["policy"] = json!({"priority": "bad"});
        row["metadata"]["allowed"] = json!(false);
        row["metadata"]["limitReached"] = json!(true);
        let batch = batch(vec![row]);
        let account = &batch.accounts[0];
        assert_eq!((batch.provider_id.as_str(), batch.provider_label.as_str(), batch.provider_family.as_str()), ("omp", LABEL, "openai"));
        assert_eq!(batch.health, ProviderHealth::Healthy);
        assert_eq!(batch.source_publisher, Some(format!("omp-usage-tracker:{}", account.source_account_id)));
        assert_eq!(batch.collected_at.timestamp_millis(), AT);
        assert!(batch.router_id.is_none() && batch.routing_status.is_none() && !batch.replace_router_owner);
        assert!(batch.capabilities.is_empty() && !batch.account_inventory_complete && batch.reset_grants.is_empty());
        assert_eq!(account.status, AccountStatus::Ready);
        assert_eq!(account.enrollment_state, EnrollmentState::Verified);
        assert_eq!(account.lane.as_deref(), Some("codex"));
        assert!(account.enabled && !account.is_active && !account.is_next_pick && !account.is_preferred && !account.is_preferred_observed);
        assert!(account.last_error.is_none() && account.cooldown_until.is_none() && account.status_message.is_none());
        assert!(account.capabilities.is_empty() && account.tier_multiplier.is_none());
        assert!(account.windows.is_empty());
        assert_eq!(batch.quota_samples[0].window.status, QuotaStatus::Rejected);
        assert_eq!(batch.quota_samples[0].window.kind, QuotaWindowKind::Weekly);
        assert_eq!(account.priority, 0);
        assert_eq!(account.plan.as_deref(), Some("pro"));
        assert_eq!(account.masked_email, None);
        let wire = serde_json::to_string(&batch).unwrap();
        for not_exported in ["member@example.test", "m***r@example.test", "upstream-id", "not-exported", "reservePct"] {
            assert!(!wire.contains(not_exported));
        }
    }

    #[test]
    fn keeps_members_of_one_workspace_distinct_and_deduplicates_by_time_then_remaining() {
        let mut reports: Vec<_> = [(AT - 10, 0.0), (AT, 30.0), (AT, 50.0)]
            .into_iter()
            .map(|(at, remaining)| report(" workspace ", at, vec![window("primary", 18_000_000, remaining)]))
            .collect();
        reports[1]["metadata"]["email"] = json!(" MEMBER@EXAMPLE.TEST ");
        let mut teammate = report("workspace", AT - 5, vec![window("secondary", 18_000_000, 90.0)]);
        teammate["metadata"]["email"] = json!("teammate@example.test");
        reports.push(teammate);
        reports.push(report("another-workspace", AT, vec![window("primary", 18_000_000, 20.0)]));
        let all = batches(&raw_snapshot(reports));
        assert_eq!(all.len(), 3);
        assert!(all.windows(2).all(|pair| pair[0].accounts[0].id < pair[1].accounts[0].id));
        for (identity, fetched_at, remaining) in [
            ("workspace\0member@example.test", AT, 30.0),
            ("workspace\0teammate@example.test", AT - 5, 90.0),
            ("another-workspace\0member@example.test", AT, 20.0),
        ] {
            let digest = hex::encode(Sha256::digest(format!("openai-codex:{identity}")));
            let id = format!("omp:atlas:can:{}", &digest[..16]);
            let batch = all.iter().find(|batch| batch.accounts[0].id == id).unwrap();
            let at = DateTime::from_timestamp_millis(fetched_at).unwrap();
            assert_eq!(batch.collected_at, at);
            assert_eq!(batch.source_publisher, Some(format!("omp-usage-tracker:{}", &digest[..16])));
            let [sample] = batch.quota_samples.as_slice() else { panic!("expected exactly one sample") };
            assert_eq!(sample.account_id, id);
            assert_eq!(sample.observed_at, at);
            assert_eq!(sample.window.observed_at, Some(at));
            assert_eq!(sample.window.remaining_percent, Some(remaining));
        }
    }

    #[test]
    fn sanitized_snapshot_round_trips_without_raw_metadata_or_identity_changes() {
        let input = raw_snapshot(vec![report("private-account", AT, vec![window("primary", 18_000_000, 80.0)])]);
        let snapshot = parse_snapshot(&input).unwrap();
        let wire = serde_json::to_string(&SanitizedSnapshot {
            version: SNAPSHOT_VERSION,
            generated_at: snapshot.generated_at,
            reports: normalize_reports(snapshot).unwrap(),
        })
        .unwrap();
        for private in [
            "member@example.test",
            "m***r@example.test",
            "maskedEmail",
            "private-account",
            "not-exported",
            "credentialId",
            "policy",
            "capacity",
            "Plan window",
        ] {
            assert!(!wire.contains(private));
        }
        let [raw]: [_; 1] = batches(&input).try_into().unwrap();
        let [sanitized]: [_; 1] = batches(wire.as_bytes()).try_into().unwrap();
        assert_eq!(serde_json::to_value(raw).unwrap(), serde_json::to_value(sanitized).unwrap());
    }

    #[test]
    fn skips_bad_reports_without_replacing_last_good_windows() {
        let good = report("account-1", AT, vec![json!("bad limit"), window("primary", 18_000_000, 80.0)]);
        let mut partial = report("account-1", AT + 1, vec![window("primary", 0, 0.0), window("spark:primary", 18_000_000, 0.0)]);
        partial["limits"][0]["window"].as_object_mut().unwrap().remove("durationMs");
        let mut wrong_provider = report("account-2", AT, vec![window("primary", 18_000_000, 100.0)]);
        wrong_provider["provider"] = json!("anthropic");
        let mut missing_identity = report("", AT, vec![window("primary", 18_000_000, 100.0)]);
        missing_identity["metadata"].as_object_mut().unwrap().remove("accountId");
        let mut wrong_type = good.clone();
        wrong_type["fetchedAt"] = json!("not-a-timestamp");
        let rejected = vec![partial, wrong_provider, missing_identity, wrong_type, json!(null)];
        assert!(batches(&raw_snapshot(rejected.clone())).is_empty());
        let parsed = batch(rejected.into_iter().chain([good]).collect());
        assert_eq!(parsed.quota_samples[0].window.remaining_percent, Some(80.0));
        let err = parse_snapshot(br#"{"generatedAt":"sensitive value","reports":[]}"#).err().unwrap();
        assert_eq!(err.to_string(), "invalid OMP snapshot JSON");
    }

    #[test]
    fn bounds_snapshot_reads_even_for_unbounded_streams() {
        assert_eq!(read_snapshot(io::repeat(b' ').take(MAX_SNAPSHOT_BYTES as u64)).unwrap().len(), MAX_SNAPSHOT_BYTES);
        assert_eq!(read_snapshot(io::repeat(b' ')).unwrap_err().to_string(), "OMP snapshot exceeds 1 MiB");
    }

    #[test]
    fn omits_email_restricts_plan_labels_and_rejects_empty_snapshots() {
        let mut custom_plan = report("account-1", AT, vec![window("primary", 18_000_000, 80.0)]);
        custom_plan["metadata"]["email"] = json!("a***b@example.test");
        custom_plan["metadata"]["planType"] = json!("internal-secret-org-plan");
        let [raw]: [_; 1] = batches(&raw_snapshot(vec![custom_plan])).try_into().unwrap();
        assert_eq!(raw.accounts[0].plan, None);
        assert_eq!(raw.accounts[0].masked_email, None);
        assert!(!serde_json::to_string(&raw).unwrap().contains("a***b@example.test"));

        let v1_input = serde_json::to_vec(&json!({
            "version": SNAPSHOT_VERSION,
            "generatedAt": AT + 1,
            "reports": [
                {
                    "provider": CODEX,
                    "fetchedAt": AT,
                    "sourceId": "0123456789abcdef",
                    "maskedEmail": "a***b@example.test",
                    "planType": "arbitrary-text",
                    "limits": [{"durationMins": 300, "usedPercent": 20.0, "remainingPercent": 80.0, "resetsAt": null, "status": "allowed"}]
                },
                {
                    "provider": CODEX,
                    "fetchedAt": AT,
                    "sourceId": "fedcba9876543210",
                    "maskedEmail": "c***t@gmail.com",
                    "planType": "PROMAX",
                    "limits": [{"durationMins": 10080, "usedPercent": 100.0, "remainingPercent": 0.0, "resetsAt": null, "status": "rejected"}]
                }
            ]
        }))
        .unwrap();
        let all = batches(&v1_input);
        assert_eq!(all.len(), 2);
        let first = all.iter().find(|b| b.accounts[0].source_account_id == "0123456789abcdef").unwrap();
        assert_eq!(first.accounts[0].masked_email, None);
        assert_eq!(first.accounts[0].plan, None);
        let second = all.iter().find(|b| b.accounts[0].source_account_id == "fedcba9876543210").unwrap();
        assert_eq!(second.accounts[0].masked_email, None);
        assert_eq!(second.accounts[0].plan.as_deref(), Some("promax"));

        let empty_raw = raw_snapshot(Vec::new());
        let sanitize_err = sanitize_bytes(&empty_raw).err().unwrap();
        assert_eq!(sanitize_err.to_string(), "OMP snapshot contained no usable Codex reports");
        let ingest_err = usable_reports(parse_snapshot(&empty_raw).unwrap()).err().unwrap();
        assert_eq!(ingest_err.to_string(), "OMP snapshot contained no usable Codex reports");
    }
}
