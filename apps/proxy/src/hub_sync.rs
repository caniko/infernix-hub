use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    env,
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use contracts::{
    client::{ClientError, HubClient},
    providers::*,
};
use serde_json::json;
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};

use crate::{
    Proxy,
    management::{self, Changes, Failure},
    pool::{Lane, Pool},
};

const FAMILIES: [&str; 4] = ["claude", "antigravity", "openai", "opencode-go"];
const DEADLINE: Duration = Duration::from_secs(10);

pub(crate) fn apply_observation_forecast(
    pool: &mut Pool,
    collected_at: chrono::DateTime<Utc>,
    result: &mut Result<Result<ObservationAck, ClientError>, tokio::time::error::Elapsed>,
) {
    // Hub may compute a forecast after a policy change using a batch captured before it.
    if !pool.forecast_policy_is_current(collected_at) {
        return;
    }
    match result.as_mut().ok().and_then(|result| result.as_mut().ok()).and_then(|ack| ack.routing_forecast.take()) {
        Some(snapshot) => pool.set_routing_forecast(snapshot, Utc::now()),
        None => pool.clear_routing_forecast(),
    }
}

pub async fn poll_quota(proxy: Arc<Proxy>) {
    let mut ticks = interval(Duration::from_secs(300));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        let _ = management::refresh_selected(&proxy, None, None).await;
        management::sweep_rolling_windows(&proxy, false, None).await;
    }
}

pub(crate) fn source_identity() -> (String, String) {
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .or_else(|| env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "localhost".into());
    let user = env::var("USER").unwrap_or_else(|_| "unknown".into());
    (host, user)
}

/// Try local persistence before serving requests; the sync task retries a failed bind.
pub async fn start(proxy: Arc<Proxy>, url: String, token: String) -> tokio::task::JoinHandle<()> {
    let url = Arc::new(url.trim_end_matches('/').to_owned());
    let activity_bound = bind_activity(&proxy, &url).await;
    tokio::spawn(run(proxy, url, token, activity_bound))
}

async fn bind_activity(proxy: &Arc<Proxy>, url: &Arc<String>) -> bool {
    let proxy = proxy.clone();
    let url = url.clone();
    match tokio::task::spawn_blocking(move || {
        let identity = crate::spool::Identity { hub_url: &url, source_host: &proxy.source_host, source_user: &proxy.source_user };
        proxy.activity.blocking_lock().bind(&proxy.config.state_dir, &identity)
    })
    .await
    {
        Ok(Ok(())) => true,
        Ok(Err(error)) => {
            tracing::error!(%error, "cannot bind proxy activity spool; will retry");
            false
        }
        Err(error) => {
            tracing::error!(%error, "proxy activity spool initializer stopped; will retry");
            false
        }
    }
}

async fn run(proxy: Arc<Proxy>, url: Arc<String>, token: String, mut activity_bound: bool) {
    let hub = HubClient::new(url.as_str(), token);
    let host = proxy.source_host.clone();
    let user = proxy.source_user.clone();
    let router_id = proxy.state.read().await.pool.router_instance_id.clone();
    let claim = ClaimOperationsIn {
        host: host.clone(),
        unix_user: user.clone(),
        provider_ids: FAMILIES.map(str::to_owned).into(),
        router_id: Some(router_id),
        limit: 10,
    };
    let mut receipts = VecDeque::new();
    let mut tick = interval(Duration::from_secs(3));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut observation_due = true;
    let mut observation_retry_at = Instant::now();
    let mut observation_backoff = Duration::from_secs(3);
    let mut count = 0_u8;
    loop {
        tokio::select! {
            _ = tick.tick() => count = (count + 1) % 10,
            _ = proxy.hub_sync_notify.notified() => {
                // One fixed debounce window, even if notifications keep arriving.
                let _ = timeout(Duration::from_secs(1), async {
                    loop { proxy.hub_sync_notify.notified().await; }
                }).await;
                observation_due = true;
            }
        }
        if !activity_bound {
            activity_bound = bind_activity(&proxy, &url).await;
        }
        observation_due |= count == 0;
        if observation_due && Instant::now() >= observation_retry_at {
            let batches = observations(&proxy, &host, &user).await;
            let results = futures_util::future::join_all(
                batches.iter().map(|batch| timeout(DEADLINE, hub.ingest_provider_observations(&batch.provider_id, batch))),
            )
            .await;
            observation_due = false;
            for (batch, mut result) in batches.iter().zip(results) {
                if batch.provider_id == "antigravity" {
                    apply_observation_forecast(&mut proxy.state.write().await.pool, batch.collected_at, &mut result);
                }
                let failure = match result {
                    Ok(Ok(_)) => continue,
                    Ok(Err(_)) => "request_failed",
                    Err(_) => "timeout",
                };
                observation_due = true;
                tracing::warn!(
                    provider = batch.provider_id,
                    failure,
                    retry_secs = observation_backoff.as_secs(),
                    "hub observation delivery failed"
                );
            }
            if observation_due {
                observation_retry_at = Instant::now() + observation_backoff;
                observation_backoff = (observation_backoff * 2).min(Duration::from_secs(60));
            } else {
                observation_backoff = Duration::from_secs(3);
            }
        }

        if activity_bound {
            deliver_activity(&proxy, &hub).await;
        }

        if receipts.is_empty() {
            match timeout(DEADLINE, hub.claim_provider_operations(&claim)).await {
                Ok(Ok(ops)) => {
                    for op in ops.into_iter().take(claim.limit as usize) {
                        let result = execute(proxy.clone(), &op).await;
                        let receipt = match result {
                            Ok(value) => OperationReceiptIn { status: OperationStatus::Succeeded, receipt: Some(value), error: None },
                            Err(Failure(_, message)) => {
                                OperationReceiptIn { status: OperationStatus::Failed, receipt: None, error: Some(message.into()) }
                            }
                        };
                        receipts.push_back((op.id, receipt));
                        observation_due = true;
                    }
                }
                _ => proxy.log("warn", "hub operation claim failed").await,
            }
        }
        while let Some((id, receipt)) = receipts.front() {
            // Keep the result until delivered; the Hub can return dispatched operations again.
            if timeout(DEADLINE, hub.report_provider_operation_receipt(*id, receipt)).await.is_ok_and(|r| r.is_ok()) {
                receipts.pop_front();
            } else {
                proxy.log("warn", "hub operation receipt delivery failed").await;
                break;
            }
        }
    }
}

fn legacy_activity_family(row: &ActivityExchangeIn) -> &'static str {
    let go_account =
        |id: &str| id.starts_with("opencode-go:") || id.splitn(4, ':').last().is_some_and(|id| id.starts_with("local-opencode-go-"));
    if matches!(row.client.as_str(), "opencode" | "opencode-go")
        || row.account_id.as_deref().is_some_and(go_account)
        || row.attempts.iter().any(|a| a.provider_id == "opencode-go" || a.account_id.as_deref().is_some_and(go_account))
    {
        Lane::Go.family()
    } else {
        Lane::Codex.family()
    }
}

fn rewrite_legacy_activity(row: &mut ActivityExchangeIn, family: &str) {
    let rewrite_account = |id: &mut Option<String>, family: &str| {
        if let Some(id) = id.as_mut().filter(|id| id.starts_with("opencode:")) {
            id.replace_range(.."opencode".len(), family);
        }
    };
    row.provider_id.replace_range(.., family);
    rewrite_account(&mut row.account_id, family);
    for attempt in &mut row.attempts {
        if attempt.provider_id == "opencode" {
            attempt.provider_id.replace_range(.., family);
        }
        rewrite_account(&mut attempt.account_id, &attempt.provider_id);
        rewrite_account(&mut attempt.moved_from_account_id, &attempt.provider_id);
    }
}

pub(crate) async fn deliver_activity(proxy: &Proxy, hub: &HubClient) {
    let activity = proxy.activity.clone();
    let batches = tokio::task::spawn_blocking(move || {
        let mut spool = activity.blocking_lock();
        spool.purge_expired(Utc::now())?;
        let mut batches = BTreeMap::new();
        for row in spool.rows() {
            let replacement = (row.provider_id == "opencode").then(|| legacy_activity_family(row));
            let batch: &mut Vec<_> = batches.entry((row.provider_id.as_str(), replacement)).or_default();
            if batch.len() < 64 {
                let mut row = row.clone();
                if let Some(family) = replacement {
                    rewrite_legacy_activity(&mut row, family);
                }
                batch.push(row);
            }
        }
        Ok::<_, anyhow::Error>(
            batches.into_iter().map(|((stored, replacement), rows)| (stored.to_owned(), replacement, rows)).collect::<Vec<_>>(),
        )
    })
    .await;
    let batches = match batches {
        Ok(Ok(batches)) => batches,
        Ok(Err(error)) => {
            tracing::error!(%error, "cannot purge expired proxy activity bodies");
            return;
        }
        Err(error) => {
            tracing::error!(%error, "proxy activity spool reader stopped");
            return;
        }
    };
    let results = futures_util::future::join_all(batches.into_iter().map(|(stored_provider, replacement, exchanges)| async move {
        let provider = replacement.unwrap_or(&stored_provider);
        let batch = ActivityIngestBatch { source_host: proxy.source_host.clone(), source_user: proxy.source_user.clone(), exchanges };
        let denied = match timeout(DEADLINE, hub.ingest_activity(&batch)).await {
            Ok(Ok(ack)) if ack.accepted.saturating_add(ack.deduplicated) == batch.exchanges.len() => false,
            Ok(Err(ClientError::Api { status: 403, .. })) => true,
            _ => {
                tracing::warn!(%provider, "hub activity delivery failed; retaining batch");
                return None;
            }
        };
        if denied {
            tracing::warn!(%provider, discarded_rows = batch.exchanges.len(), "discarding proxy activity rejected by Hub authorization");
        }
        Some((stored_provider, batch.exchanges.into_iter().map(|row| row.source_exchange_id)))
    }))
    .await;
    // Compaction matches the original spool provider. Several replacement families may share it.
    let mut completed = BTreeMap::<_, BTreeSet<_>>::new();
    for (stored_provider, ids) in results.into_iter().flatten() {
        completed.entry(stored_provider).or_default().extend(ids);
    }
    if !completed.is_empty() {
        let activity = proxy.activity.clone();
        match tokio::task::spawn_blocking(move || activity.blocking_lock().acknowledge(&completed)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::error!(%error, "cannot compact submitted proxy activity"),
            Err(error) => tracing::error!(%error, "proxy activity spool writer stopped"),
        }
    }
}

pub(crate) async fn observations(proxy: &Proxy, host: &str, user: &str) -> Vec<ObservationBatch> {
    use ProviderCapability::*;
    let state = proxy.state.read().await;
    let pool = &state.pool;
    let at = Utc::now();
    let clients = management::client_status(proxy);
    FAMILIES
        .into_iter()
        .map(|family| {
            let mut capabilities: BTreeSet<_> = [
                RefreshQuota,
                SetEnabled,
                SetPriority,
                SetWeight,
                SetCapacity,
                SetNote,
                ReadProxyStatus,
                ReadProxyLogs,
                SetRoutePolicy,
                SetPoolOverride,
                ClearLaneOverride,
                MoveConversation,
                ReadClientWiring,
                ApplyClientWiring,
                UndoClientWiring,
            ]
            .into();
            let lanes = family_lanes(family).collect::<Vec<_>>();
            let starter_supported = lanes.iter().any(|&lane| !crate::rolling::scopes(lane).is_empty());
            if starter_supported {
                capabilities.insert(ConfigureRollingStarter);
            }
            if lanes.iter().copied().any(crate::rolling::supports_synthetic) {
                capabilities.insert(TriggerRollingStart);
            }
            let picks: BTreeSet<_> = lanes.iter().filter_map(|lane| pool.preview(*lane)).collect();
            let mut enabled = 0;
            let mut unavailable = 0;
            let mut errors = 0;
            let accounts: Vec<_> = pool
                .accounts
                .values()
                .filter(|a| a.lane.family() == family)
                .map(|a| {
                    let error = a.reported_error();
                    if !a.disabled {
                        enabled += 1;
                        unavailable += usize::from(a.quarantined(at) || a.cooldown_until().is_some_and(|until| until > at));
                        errors += usize::from(error.map_or(a.probe_failed, AccountError::is_notification_worthy));
                    }
                    let mut account_caps = capabilities.clone();
                    if !a.can_probe_quota() {
                        account_caps.remove(&RefreshQuota);
                    }
                    if a.api_key || !crate::rolling::supports_synthetic(a.lane) {
                        account_caps.remove(&TriggerRollingStart);
                    }
                    let is_next = picks.contains(&a.id);
                    ModelAccount {
                        id: a.hub_id_for(host, user),
                        provider_id: family.into(),
                        source_account_id: a.id.clone(),
                        lane: Some(a.lane.name().to_owned()),
                        lane_observed: true,
                        display_name: crate::error_classify::safe_label(a),
                        email: None,
                        masked_email: a.email.as_deref().map(mask_email),
                        note: a.note.clone(),
                        plan: a.plan.clone(),
                        tier_multiplier: a.multiplier,
                        observed_capacity_ratio: None,
                        status: AccountStatus::resolve_with_error(
                            !a.disabled,
                            a.cooldown_until(),
                            at,
                            is_next,
                            a.probe_failed && error.is_none(),
                            error,
                        ),
                        enabled: !a.disabled,
                        priority: a.priority,
                        weight: a.weight,
                        cooldown_until: a.cooldown_until(),
                        status_message: error.map(AccountError::summary).or_else(|| a.probe_failed.then(|| "quota probe failed".into())),
                        last_error: error.cloned(),
                        last_error_observed: true,
                        is_active: false,
                        is_preferred: pool.preferred(a.lane) == Some(a.id.as_str()),
                        is_preferred_observed: true,
                        is_next_pick: is_next,
                        enrollment_state: if a.observed.is_some() { EnrollmentState::Verified } else { EnrollmentState::Deployed },
                        host: Some(host.into()),
                        unix_user: Some(user.into()),
                        credential_fingerprint: if a.lane == Lane::Google { a.credential_fingerprint() } else { None },
                        last_used_at: a.last_used,
                        last_observed_at: a.observed,
                        capabilities: account_caps,
                        success_count: a.success,
                        failure_count: a.failure,
                        windows: a.windows.clone(),
                        reset_grant: a.grants.iter().max_by_key(|g| (g.applicable, g.available_count)).cloned(),
                        rolling_starter: pool.rolling_touches.account_status(a, &pool.rolling_starter, at),
                    }
                })
                .collect();
            let models: BTreeSet<_> = pool.accounts.values().filter(|a| a.lane.family() == family).flat_map(|a| a.models.iter()).collect();
            let mut policy = pool.policy.clone();
            // A146: distinguish an intentional `None` from an unresolved configured preference;
            // withhold full policy certification when the configured account is missing while
            // still certifying all other policy fields and `rolling_starter`.
            let (resolved_pref, policy_resolved) = match pool.policy.preferred_account_id.as_deref() {
                Some(id) => match pool.find(id) {
                    Some(a) => (Some(a.hub_id_for(host, user)), true),
                    None => (None, false),
                },
                None => (None, true),
            };
            policy.preferred_account_id = resolved_pref;
            let observed_policy_fields = (!policy_resolved).then(|| {
                contracts::providers::ObservedPolicyField::ALL
                    .into_iter()
                    .filter(|f| *f != contracts::providers::ObservedPolicyField::PreferredAccountId)
                    .collect()
            });
            let router_id = pool.router_instance_id.clone();
            policy.applied_preferred_by_lane =
                accounts.iter().filter(|a| a.is_preferred).filter_map(|a| Some((a.lane.clone()?, a.id.clone()))).collect();
            if let Some((at, id)) = accounts.iter().filter_map(|a| Some((a.last_used_at?, &a.id))).max() {
                policy.last_used_account_id = Some(id.clone());
                policy.last_used_at = Some(at);
            } else {
                policy.last_used_account_id = None;
                policy.last_used_at = None;
            }
            let (last_used_by_lane, last_used_at_by_lane) = family_lanes(family)
                .filter_map(|lane| {
                    let (at, id) = accounts
                        .iter()
                        .filter(|a| a.lane.as_deref() == Some(lane.name()))
                        .filter_map(|a| Some((a.last_used_at?, &a.id)))
                        .max()?;
                    Some(((lane.name().to_owned(), id.clone()), (lane.name().to_owned(), at)))
                })
                .unzip();
            policy.last_used_by_lane = last_used_by_lane;
            policy.last_used_at_by_lane = last_used_at_by_lane;
            let (health, status_message) = if enabled > 0 && unavailable == enabled {
                (ProviderHealth::Degraded, Some(format!("All {enabled} enabled accounts are unavailable.")))
            } else if errors > 0 {
                (ProviderHealth::Degraded, Some(format!("{errors} of {enabled} enabled accounts reported errors.")))
            } else {
                (ProviderHealth::Healthy, None)
            };
            ObservationBatch {
                provider_id: family.into(),
                provider_label: match family {
                    "claude" => "Claude",
                    "antigravity" => "Antigravity",
                    "openai" => "OpenAI",
                    _ => "OpenCode Go",
                }
                .into(),
                provider_family: family.into(),
                source_host: host.into(),
                source_user: user.into(),
                source_publisher: Some("fleetix-agent-proxy".into()),
                collected_at: at,
                account_inventory_complete: true,
                health,
                status_message,
                router_id: Some(router_id.clone()),
                replace_router_owner: false,
                capabilities,
                evidence_kinds: [
                    EvidenceKind::AccountInventory,
                    EvidenceKind::QuotaWindows,
                    EvidenceKind::ResetGrants,
                    EvidenceKind::RequestMetadata,
                    EvidenceKind::TraceEdges,
                ]
                .into(),
                accounts,
                quota_samples: vec![],
                reset_grants: vec![],
                key_groups: vec![],
                models: models
                    .into_iter()
                    .map(|id| DiscoveredModel {
                        id: id.clone(),
                        provider_id: family.into(),
                        family: Some(family.into()),
                        display_name: None,
                        group_id: None,
                        context_window: None,
                        supports_thinking: None,
                        discovered_at: None,
                    })
                    .collect(),
                routing_status: Some(RoutingView {
                    provider_id: family.into(),
                    router_id: Some(router_id.clone()),
                    revision: pool.config_revision,
                    cas_revision: None,
                    policy,
                    clients: clients.clone(),
                    runtime: Some(ProxyRuntimeStatus {
                        router_id,
                        running: true,
                        endpoint: Some(proxy.config.url.clone()),
                        port: Some(proxy.config.bind.port()),
                        lan_bind: !proxy.config.bind.ip().is_loopback(),
                        auto_start: false,
                        debug_logs: false,
                        build_version: Some(env!("CARGO_PKG_VERSION").into()),
                        client_key_hint: None,
                        shared_profile_owner: None,
                        crash_restarts: 0,
                        last_error: None,
                        updated_at: at,
                    }),
                    lockouts: vec![],
                    recent_logs: state.logs.iter().cloned().collect(),
                    rolling_starter: if starter_supported { pool.rolling_starter.clone() } else { RollingWindowStarterConfig::default() },
                    provenance_version: contracts::providers::ROUTING_PROVENANCE_VERSION,
                    revision_observed: true,
                    policy_revision: policy_resolved.then_some(pool.config_revision),
                    rolling_starter_revision: starter_supported.then_some(pool.config_revision),
                    preferences_revision: Some(pool.config_revision),
                    preferences_observed: true,
                    observed_policy_fields,
                    unresolvable_policy_fields: if policy_resolved {
                        std::collections::BTreeSet::new()
                    } else {
                        std::collections::BTreeSet::from([contracts::providers::ObservedPolicyField::PreferredAccountId])
                    },
                    rolling_starter_observed: starter_supported,
                }),
                proxy_logs: vec![],
            }
        })
        .collect()
}

fn scope(pool: &Pool, family: &str, id: &str) -> Result<Lane, Failure> {
    pool.find(id)
        .filter(|a| a.lane.family() == family)
        .map(|a| a.lane)
        .ok_or(Failure(axum::http::StatusCode::NOT_FOUND, "account not found for provider"))
}

fn family_lanes(family: &str) -> impl Iterator<Item = Lane> {
    [Lane::Claude, Lane::Codex, Lane::Google, Lane::Go].into_iter().filter(move |lane| lane.family() == family)
}

fn applied_preferences(pool: &Pool, family: &str) -> BTreeMap<String, String> {
    family_lanes(family).filter_map(|lane| Some((lane.name().to_owned(), pool.hub_id(pool.find(pool.preferred(lane)?)?)))).collect()
}

fn hub_policy(pool: &Pool) -> Option<contracts::providers::RoutingPolicy> {
    let mut policy = pool.policy.writable();
    match pool.policy.preferred_account_id.as_deref() {
        Some(id) => {
            policy.preferred_account_id = Some(pool.hub_id(pool.find(id)?));
            Some(policy)
        }
        None => Some(policy),
    }
}

// A197: when the router retains a `preferred_account_id` that no longer resolves in its pool,
// report `unresolvable_policy_fields: ["preferred_account_id"]` explicitly on the receipt instead
// of silently omitting `policy`, so Hub never infers a false clear certification.
fn attach_policy_receipt(receipt: &mut serde_json::Value, policy: Option<contracts::providers::RoutingPolicy>) {
    if let Some(policy) = policy {
        receipt["policy"] = json!(policy);
    } else {
        receipt["unresolvable_policy_fields"] = json!([contracts::providers::ObservedPolicyField::PreferredAccountId]);
    }
}

pub(crate) async fn execute(proxy: Arc<Proxy>, op: &ProviderOperation) -> Result<serde_json::Value, Failure> {
    use axum::http::StatusCode;
    let family = op.provider_id.as_str();
    if !FAMILIES.contains(&family) {
        return Err(Failure(StatusCode::NOT_FOUND, "unknown provider"));
    }
    // A134 + R20: fence execution unconditionally against missing or mismatched router bindings
    // BEFORE mutating any local state or sweeping this proxy's pool.
    let actual_router = proxy.state.read().await.pool.router_instance_id.clone();
    if op.target_router_id.as_deref() != Some(actual_router.as_str()) {
        return Err(Failure(StatusCode::CONFLICT, "operation targets a different or unbound router instance"));
    }
    match &op.command {
        ProviderCommand::Quota(QuotaCommand::RefreshQuota { account_id }) => {
            let id = account_id.as_deref().or(op.target_account_id.as_deref());
            let errors = management::refresh_selected(&proxy, id, Some(family)).await?;
            if !errors.is_empty() {
                return Err(Failure(StatusCode::BAD_GATEWAY, "one or more quota probes failed"));
            }
        }
        ProviderCommand::Quota(QuotaCommand::ConfigureRollingStarter { .. } | QuotaCommand::ResetRollingStarter)
            if family_lanes(family).all(|lane| crate::rolling::scopes(lane).is_empty()) =>
        {
            return Err(Failure(StatusCode::BAD_REQUEST, "unsupported rolling starter provider"));
        }
        ProviderCommand::Quota(QuotaCommand::ConfigureRollingStarter { config }) => {
            let (view, policy, revision) = management::configure_starter(&proxy, Some(config.clone()), op.expected_revision).await?;
            let mut receipt = json!({"config": view["config"], "rolling_starter": view["config"], "revision": revision});
            attach_policy_receipt(&mut receipt, policy);
            return Ok(receipt);
        }
        ProviderCommand::Quota(QuotaCommand::ResetRollingStarter) => {
            let (view, policy, revision) = management::configure_starter(&proxy, None, op.expected_revision).await?;
            let mut receipt = json!({"config": view["config"], "rolling_starter": view["config"], "revision": revision});
            attach_policy_receipt(&mut receipt, policy);
            return Ok(receipt);
        }
        ProviderCommand::Quota(QuotaCommand::TriggerRollingStart { account_id, model_id, scope }) => {
            return management::start_rolling_window(&proxy, json!({"account_id":account_id,"model":model_id,"scope":scope}), Some(family))
                .await;
        }
        ProviderCommand::Quota(QuotaCommand::SweepRollingStarts) => {
            return Ok(json!(management::sweep_rolling_windows(&proxy, true, Some(family)).await));
        }
        ProviderCommand::Routing(RoutingCommand::ResetRoutePolicy) => {
            let (_, policy, starter, revision) = management::reset_routing_policy(&proxy, op.expected_revision).await?;
            let mut receipt = json!({"rolling_starter": starter, "revision": revision});
            attach_policy_receipt(&mut receipt, policy);
            return Ok(receipt);
        }
        ProviderCommand::Routing(RoutingCommand::ApplyClientWiring { client_id } | RoutingCommand::ReapplyClientWiring { client_id }) => {
            management::wire_client(proxy, client_id, false).await?
        }
        ProviderCommand::Routing(RoutingCommand::UndoClientWiring { client_id }) => management::wire_client(proxy, client_id, true).await?,
        command => {
            let _credential_guard = if matches!(command, ProviderCommand::Account(c) if !matches!(c, AccountCommand::SetCapacity { .. })) {
                Some(proxy.credential_changes.write().await)
            } else {
                None
            };
            let pool = &mut proxy.state.write().await.pool;
            match command {
                ProviderCommand::Routing(RoutingCommand::SetRoutePolicy { policy }) => {
                    if let Some(expected) = op.expected_revision
                        && pool.config_revision != expected
                    {
                        return Err(Failure(StatusCode::CONFLICT, "stale routing configuration revision"));
                    }
                    if let Some(id) = policy.preferred_account_id.as_deref()
                        && !pool
                            .policy
                            .preferred_account_id
                            .as_deref()
                            .zip(pool.find(id))
                            .is_some_and(|(current, account)| pool.find(current).is_some_and(|preferred| preferred.id == account.id))
                    {
                        scope(pool, family, id)?;
                    }
                    let mut policy = policy.clone();
                    if std::mem::take(&mut policy.omit_weekly_forecast_rescue) {
                        policy.weekly_forecast_rescue = pool.policy.weekly_forecast_rescue.clone();
                    }
                    management::update_policy(pool, policy)?;
                    let mut receipt = json!({
                        "applied": true,
                        "rolling_starter": pool.rolling_starter,
                        "revision": pool.config_revision
                    });
                    attach_policy_receipt(&mut receipt, hub_policy(pool));
                    return Ok(receipt);
                }
                ProviderCommand::Routing(RoutingCommand::SetPoolOverride { account_id, lane }) => {
                    if let Some(expected) = op.expected_revision
                        && pool.config_revision != expected
                    {
                        return Err(Failure(StatusCode::CONFLICT, "stale routing configuration revision"));
                    }
                    if account_id.is_none() && lane.is_some() {
                        return Err(Failure(StatusCode::BAD_REQUEST, "use clear_lane_override to clear a lane"));
                    }
                    let mut lane = lane
                        .as_deref()
                        .map(|name| {
                            Lane::parse(name)
                                .filter(|lane| lane.family() == family)
                                .ok_or(Failure(StatusCode::BAD_REQUEST, "lane does not belong to provider"))
                        })
                        .transpose()?;
                    let applied = if let Some(id) = account_id {
                        let target = scope(pool, family, id)?;
                        if lane.is_some_and(|lane| lane != target) {
                            return Err(Failure(StatusCode::BAD_REQUEST, "account does not belong to lane"));
                        }
                        lane = Some(target);
                        management::override_account(pool, lane, Some(id))?;
                        pool.find(id).map(|account| pool.hub_id(account))
                    } else {
                        management::clear_overrides(pool, &family_lanes(family).collect::<Vec<_>>(), false)?;
                        None
                    };
                    let mut receipt = json!({
                        "ok": true,
                        "applied": true,
                        "applied_account_id": applied,
                        "applied_preferred_by_lane": applied_preferences(pool, family),
                        "rolling_starter": pool.rolling_starter,
                        "revision": pool.config_revision
                    });
                    attach_policy_receipt(&mut receipt, hub_policy(pool));
                    if let Some(lane) = lane {
                        receipt["lane"] = json!(lane.name());
                    }
                    return Ok(receipt);
                }
                ProviderCommand::Routing(RoutingCommand::ClearLaneOverride { lane }) => {
                    if let Some(expected) = op.expected_revision
                        && pool.config_revision != expected
                    {
                        return Err(Failure(StatusCode::CONFLICT, "stale routing configuration revision"));
                    }
                    let lane = Lane::parse(lane)
                        .filter(|lane| lane.family() == family)
                        .ok_or(Failure(StatusCode::BAD_REQUEST, "lane does not belong to provider"))?;
                    management::override_account(pool, Some(lane), None)?;
                    let mut receipt = json!({
                        "ok": true,
                        "applied": true,
                        "lane": lane.name(),
                        "applied_account_id": null,
                        "applied_preferred_by_lane": applied_preferences(pool, family),
                        "rolling_starter": pool.rolling_starter,
                        "revision": pool.config_revision
                    });
                    attach_policy_receipt(&mut receipt, hub_policy(pool));
                    return Ok(receipt);
                }
                ProviderCommand::Routing(RoutingCommand::MoveConversation { session_id, target_account_id, include_subagents }) => {
                    scope(pool, family, target_account_id)?;
                    let count = pool
                        .move_session(session_id, target_account_id, *include_subagents)
                        .map_err(|e| Failure(StatusCode::CONFLICT, e))?;
                    return Ok(json!({"applied":true, "bindings_moved":count}));
                }
                ProviderCommand::Account(command) => {
                    let (id, changes) = match command {
                        AccountCommand::SetEnabled { account_id, enabled } => {
                            (account_id, Changes { disabled: Some(!enabled), ..Default::default() })
                        }
                        AccountCommand::SetPriority { account_id, priority } => {
                            (account_id, Changes { priority: Some(*priority), ..Default::default() })
                        }
                        AccountCommand::SetWeight { account_id, weight } => {
                            (account_id, Changes { weight: Some(*weight), ..Default::default() })
                        }
                        AccountCommand::SetNote { account_id, note } => {
                            (account_id, Changes { note: Some(json!(note)), ..Default::default() })
                        }
                        AccountCommand::SetCapacity { account_id, plan, tier_multiplier } => {
                            if tier_multiplier.is_some_and(|n| !n.is_finite() || n <= 0.0) {
                                return Err(Failure(StatusCode::BAD_REQUEST, "invalid credential tier multiplier"));
                            }
                            (
                                account_id,
                                Changes { plan: Some(json!(plan)), tier_multiplier: Some(json!(tier_multiplier)), ..Default::default() },
                            )
                        }
                        _ => return Err(Failure(StatusCode::NOT_IMPLEMENTED, "unsupported account operation")),
                    };
                    scope(pool, family, id)?;
                    management::change(&proxy, pool, id, changes)?;
                }
                _ => return Err(Failure(StatusCode::NOT_IMPLEMENTED, "unsupported proxy operation")),
            }
        }
    }
    Ok(json!({"applied":true}))
}
