use std::collections::BTreeMap;

use super::{dashboard::account_name, *};

#[component]
pub(super) fn Routing(providers: Vec<ProviderSummary>, stale: bool) -> Element {
    let running = use_signal(BTreeMap::<String, bool>::new);
    let descriptors = providers.iter().map(|provider| provider.descriptor.clone()).collect::<Vec<_>>();
    let (mut capable, unsupported): (Vec<_>, Vec<_>) = providers.into_iter().partition(has_routing);
    capable.sort_by_key(|p| !running.read().get(&p.descriptor.id).copied().unwrap_or_default());
    let unsupported = unsupported.into_iter().map(|p| p.descriptor.label).collect::<Vec<_>>().join(", ");
    rsx! {
        for provider in capable {
            RouterCard { key: "{provider.descriptor.id}", provider, running }
        }
        if !unsupported.is_empty() {
            aside { class: "severity-row form-help",
                strong { "No proxy or routing controls: " }
                "{unsupported}"
            }
        }
        if !descriptors.is_empty() {
            ProviderAdapterInspector { providers: descriptors, stale }
        }
    }
}

#[component]
fn ProviderAdapterInspector(providers: Vec<ProviderDescriptor>, stale: bool) -> Element {
    let now = Utc::now();
    rsx! {
        section { class: "glass-card stack",
            h2 { "Provider adapter inspector" }
            div { class: "adapter-inspector-grid",
                for provider in providers {
                    {
                        let (health, tone) = match provider.health {
                            ProviderHealth::Healthy if stale => ("Healthy (last known)", "muted"),
                            ProviderHealth::Healthy => ("Healthy", "ok"),
                            ProviderHealth::Degraded => ("Degraded", "warn"),
                            ProviderHealth::Offline => ("Offline", "bad"),
                            ProviderHealth::Unobserved => ("Not observed", "muted"),
                        };
                        let capability_count = provider.capabilities.len();
                        rsx! {
                            article { key: "{provider.id}", class: "adapter-inspector-card provider-inset stack",
                                div { class: "row",
                                    h3 { "{provider.label}" }
                                    Chip { label: health.to_string(), tone: Some(tone.to_string()) }
                                }
                                p { class: "form-help", "ID: {provider.id} · Family: {provider.family}" }
                                if let Some(router) = &provider.router_id { p { class: "form-help", "Router ID: {router}" } }
                                if let Some(message) = &provider.status_message { p { "{message}" } }
                                p { "Mode: {adapter_mode_label(provider.mode)} · Verification: {verification_label(provider.verification)}" }
                                p { "Last observed: "
                                    if let Some(observed) = provider.last_observed_at {
                                        time { datetime: observed.to_rfc3339(), title: observed.to_rfc3339(), "{date(Some(observed))}" }
                                        " · {format_relative_age(observed, now)}"
                                    } else {
                                        "Not observed"
                                    }
                                }
                                div { class: "row",
                                    strong { "Evidence" }
                                    if provider.evidence_kinds.is_empty() {
                                        span { class: "muted", "None" }
                                    }
                                    for &kind in &provider.evidence_kinds {
                                        span { key: "{kind:?}", class: "chip muted", "{evidence_kind_label(kind)}" }
                                    }
                                }
                                details {
                                    summary { "Supported capabilities ({capability_count})" }
                                    if provider.capabilities.is_empty() {
                                        p { class: "muted", "None" }
                                    } else {
                                        ul {
                                            for cap in &provider.capabilities {
                                                li { key: "{cap:?}", "{capability_label(*cap)}" }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn capability_label(capability: ProviderCapability) -> String {
    let wire_name = serde_json::to_value(capability).unwrap_or_default();
    wire_name.as_str().unwrap_or("Unknown").replace('_', " ").replace("oauth", "OAuth")
}

fn has_routing(provider: &ProviderSummary) -> bool {
    provider.descriptor.router_id.is_some()
        || provider.descriptor.capabilities.iter().any(|cap| {
            matches!(
                cap,
                ProviderCapability::ReadProxyStatus
                    | ProviderCapability::ControlProxy
                    | ProviderCapability::SetRoutePolicy
                    | ProviderCapability::ReadClientWiring
                    | ProviderCapability::ManageLockouts
                    | ProviderCapability::ReadProxyLogs
                    | ProviderCapability::ConfigureProxy
                    | ProviderCapability::SetPoolOverride
                    | ProviderCapability::ClearLaneOverride
                    | ProviderCapability::MoveConversation
                    | ProviderCapability::ManageClientKey
                    | ProviderCapability::ApplyClientWiring
                    | ProviderCapability::UndoClientWiring
            )
        })
}

/// Snapshot key for `RouterDetails` / `RoutingPolicyView` (A138): includes router identity,
/// revision, and policy verification provenance so a partial → full transition at the SAME
/// revision remounts the editor from the verified snapshot instead of enabling Save on an
/// earlier unverified draft.
pub(super) fn policy_editor_key(view: &RoutingView) -> String {
    format!(
        "{}:{}:{}:{}:{:?}",
        view.router_id.as_deref().unwrap_or(""),
        view.revision,
        view.cas_revision(),
        view.policy_verified_for(&ObservedPolicyField::LEGACY_WRITABLE),
        view.policy_revision
    )
}

#[component]
fn RouterCard(provider: ProviderSummary, mut running: Signal<BTreeMap<String, bool>>) -> Element {
    let client = use_context::<HubClient>();
    let panel = use_context::<PanelState>();
    let id = segment(&provider.descriptor.id);
    let provider_id = provider.descriptor.id.clone();
    let data = use_resource(move || {
        let (id, client) = (id.clone(), client.clone());
        let provider_id = provider_id.clone();
        let _ = (panel.epoch)();
        async move {
            let view = timed(client.provider_routing(&path_id(id)?)).await?;
            let is_running = view.runtime.as_ref().is_some_and(|runtime| runtime.running);
            if running.peek().get(&provider_id).copied() != Some(is_running) {
                running.write().insert(provider_id, is_running);
            }
            Ok(view)
        }
    });
    let result = data.read();
    rsx! {
        section { class: "glass-card stack",
            h2 { "{provider.descriptor.label} · Routing & Proxy" }
            {read_view(result.as_ref(), |view| {
                let editor_key = policy_editor_key(view);
                rsx! { RouterDetails { key: "{editor_key}", provider: provider.clone(), view: view.clone() } }
            })}
            if panel.operator() && provider.descriptor.capabilities.contains(&ProviderCapability::ReadProxyLogs) {
                details {
                    summary { "Redacted proxy logs" }
                    Logs { provider_id: provider.descriptor.id.clone() }
                }
            }
        }
    }
}

#[component]
fn RouterDetails(provider: ProviderSummary, view: RoutingView) -> Element {
    let display_revision = view.revision;
    let cas_revision = view.cas_revision();
    let panel = use_context::<PanelState>();
    let can_rotate = panel.operator() && supports(&provider, None, ProviderCapability::ManageClientKey);
    let running = view.runtime.as_ref().map(|r| r.running);
    rsx! {
        div { class: "provider-inset stack",
            h3 { "Proxy runtime" }
            if let Some(runtime) = &view.runtime {
                div { class: "row",
                    Chip { label: if runtime.running { "Running".to_string() } else { "Stopped".to_string() }, tone: Some(if runtime.running { "ok".into() } else { "muted".into() }) }
                    span { class: "form-help", "Observed " span { class: "nowrap-unit", "{fmt_dt(runtime.updated_at)}" } }
                }
                dl { class: "kv-grid content-bounded", style: "max-width: 46rem;",
                    div { class: "kv-item proxy-endpoint",
                        dt { class: "kv-label", "Endpoint" }
                        dd { class: "kv-value nowrap-unit",
                            if let Some(endpoint) = &runtime.endpoint { "{endpoint}" }
                            else if let Some(port) = runtime.port { "Port {port}" }
                            else { "—" }
                        }
                    }
                    for (label, value) in [
                        ("LAN access", if runtime.lan_bind { "Enabled" } else { "Off" }.into()),
                        ("Build", runtime.build_version.clone().unwrap_or_else(|| "—".into())),
                        ("Client Key", runtime.client_key_hint.clone().unwrap_or_else(|| "—".into())),
                        ("Crashes", runtime.crash_restarts.to_string()),
                    ] {
                        div { key: "{label}", class: "kv-item", dt { class: "kv-label", "{label}" } dd { class: "kv-value", "{value}" } }
                    }
                }
                if let Some(owner) = &runtime.shared_profile_owner { p { class: "form-help", "Shared profile owner: {owner}" } }
                if let Some(error) = &runtime.last_error { p { class: "severity-row severity-warn", role: "status", "{error}" } }
            } else { p { class: "muted", "Proxy runtime not observed." } }
            div { class: "row",
                if running != Some(true) {
                    OperationButton { provider: provider.clone(), label: "Start", tone: "primary",
                        command: ProviderCommand::Routing(RoutingCommand::ControlProxy { action: ProxyAction::Start }) }
                }
                for (action, label, tone) in [(ProxyAction::Restart, "Restart", "secondary"), (ProxyAction::Stop, "Stop", "warning")] {
                    OperationButton { key: "{label}", provider: provider.clone(), label, tone, confirm: true, disabled: running == Some(false),
                        command: ProviderCommand::Routing(RoutingCommand::ControlProxy { action }) }
                }
            }
            if can_rotate {
                div { class: "row",
                    OperationButton { provider: provider.clone(), label: "Regenerate client key", tone: "danger", confirm: true,
                        disabled: view.runtime.as_ref().is_some_and(|r| r.shared_profile_owner.is_some()),
                        command: ProviderCommand::Routing(RoutingCommand::RegenerateClientKey) }
                    span { class: "form-help", "After regeneration, reconnect existing clients with the new key." }
                }
            }
        }
        RoutingPolicyView {
            provider: provider.clone(),
            policy: view.policy.clone(),
            display_revision,
            revision: cas_revision,
            router_id: view.router_id.clone(),
            verified: view.policy_verified_for(&ObservedPolicyField::LEGACY_WRITABLE),
        }
        if panel.operator() && supports(&provider, None, ProviderCapability::ConfigureProxy) && let Some(runtime) = &view.runtime {
            details { class: "provider-inset", summary { "Proxy configuration" }
                ProxyConfig { provider: provider.clone(), runtime: runtime.clone(), revision: cas_revision, router_id: view.router_id.clone() }
            }
        }
        MoveConversation { provider: provider.clone(), session_id: String::new() }
        if !view.clients.is_empty() || provider.descriptor.capabilities.contains(&ProviderCapability::ReadClientWiring) {
            div { class: "provider-inset stack",
                h3 { "Client wiring" }
                if view.clients.is_empty() { p { class: "muted", "No client wiring observed." } }
                for client in &view.clients {
                    article { key: "{client.client_id}", class: "quota-window",
                        div { class: "row",
                            strong { "{client.display_name}" }
                            span { "{client_wiring_label(client.state)} · Backup: " if client.backup_available { "Available" } else { "None" } }
                        }
                        if let Some(owner) = &client.managed_by { p { "Managed by {owner}" } }
                        if let Some(detail) = &client.detail { p { "{detail}" } }
                        if let Some(instructions) = &client.instructions { pre { class: "raw-json", "{instructions}" } }
                        if client.state != ClientWiringState::ExternallyManaged {
                            div { class: "row",
                                OperationButton { provider: provider.clone(), label: "Apply", confirm: true, disabled: client.state != ClientWiringState::NotApplied,
                                    command: ProviderCommand::Routing(RoutingCommand::ApplyClientWiring { client_id: client.client_id.clone() }) }
                                OperationButton { provider: provider.clone(), label: "Undo", confirm: true, disabled: !client.backup_available,
                                    command: ProviderCommand::Routing(RoutingCommand::UndoClientWiring { client_id: client.client_id.clone() }) }
                                OperationButton { provider: provider.clone(), label: "Reapply", confirm: true, disabled: client.state == ClientWiringState::NotApplied,
                                    command: ProviderCommand::Routing(RoutingCommand::ReapplyClientWiring { client_id: client.client_id.clone() }) }
                            }
                        }
                    }
                }
            }
        }
        if !view.lockouts.is_empty() || provider.descriptor.capabilities.contains(&ProviderCapability::ManageLockouts) {
            div { class: "provider-inset stack",
                h3 { "Outside-tool lockouts" }
                if view.lockouts.is_empty() { p { class: "muted", "No lockouts reported." } }
                for lock in &view.lockouts {
                    div { key: "{lock.id}", class: "row",
                        span { "{lock.tool_name} · {lock.reason} · {fmt_dt(lock.locked_at)}" }
                        OperationButton { provider: provider.clone(), label: "Unlock", confirm: true,
                            command: ProviderCommand::Routing(RoutingCommand::UnlockOutsideTool { lockout_id: lock.id.clone() }) }
                    }
                }
            }
        }
    }
}

#[component]
fn ProxyConfig(
    provider: ProviderSummary,
    runtime: ProxyRuntimeStatus,
    revision: i64,
    #[props(optional)] router_id: Option<String>,
) -> Element {
    let mut port = use_signal(|| runtime.port.map(|n| n.to_string()).unwrap_or_default());
    let mut lan = use_signal(|| runtime.lan_bind);
    let mut auto = use_signal(|| runtime.auto_start);
    let lan_help = format!("proxy-lan-help-{}", use_hook(Uuid::new_v4));
    let port_num = port().parse::<u16>().ok().filter(|n| *n > 0);
    rsx! { div { class: "row content-bounded",
        Field { label: "Port", kind: "number", value: port(), change: move |v| port.set(v) }
        div { class: "form-field", style: "max-width: 15rem;",
            Check { label: "Allow LAN", value: lan(), description_id: lan_help.clone(), change: move |v| lan.set(v) }
            p { class: "form-help", id: lan_help, "Let other devices on your local network connect to the proxy." }
        }
        Check { label: "Auto start", value: auto(), change: move |v| auto.set(v) }
        OperationButton { provider, label: "Save proxy configuration", revision, router_id, confirm: lan() && !runtime.lan_bind,
            disabled: !port().is_empty() && port_num.is_none(),
            command: ProviderCommand::Routing(RoutingCommand::UpdateProxyConfig {
                port: port_num, lan_bind: Some(lan()), auto_start: Some(auto()), debug_logs: None,
            }) }
    } }
}

const STRATEGIES: &[RouteStrategy] = &[
    RouteStrategy::TierAscending,
    RouteStrategy::CapacityBalanced,
    RouteStrategy::SoonestReset,
    RouteStrategy::FillFirst,
    RouteStrategy::RoundRobin,
    RouteStrategy::WeightedRoundRobin,
];
const ORDERS: &[(ApiKeyOrder, &str)] =
    &[(ApiKeyOrder::KeysLast, "Keys last"), (ApiKeyOrder::KeysFirst, "Keys first"), (ApiKeyOrder::SubscriptionsOnly, "Subscriptions only")];

fn policy_editor_command(mut policy: RoutingPolicy) -> ProviderCommand {
    policy.omit_weekly_forecast_rescue = true;
    ProviderCommand::Routing(RoutingCommand::SetRoutePolicy { policy })
}

#[component]
fn RoutingPolicyView(
    provider: ProviderSummary,
    policy: RoutingPolicy,
    display_revision: i64,
    revision: i64,
    #[props(optional)] router_id: Option<String>,
    verified: bool,
) -> Element {
    let mut draft = use_signal(|| policy.writable());
    let mut affinity = use_signal(|| policy.session_affinity_secs.to_string());
    let mut cooldown = use_signal(|| policy.failover_cooldown_secs.to_string());
    let mut near_reset = use_signal(|| policy.near_reset_wait_secs.to_string());
    let mut first_byte = use_signal(|| policy.first_byte_timeout_secs.to_string());
    let mut preferred = use_signal(|| policy.preferred_account_id.clone().unwrap_or_default());
    let family_lanes = provider_family_lanes(&provider.descriptor.family);
    let default_lane = policy
        .applied_preferred_by_lane
        .keys()
        .next()
        .cloned()
        .or_else(|| family_lanes.first().map(|l| (*l).to_owned()))
        .unwrap_or_default();
    let mut override_lane = use_signal(move || default_lane);
    let help_id = use_hook(Uuid::new_v4);
    let strategy_help = format!("routing-strategy-help-{help_id}");
    let key_order_help = format!("routing-key-order-help-{help_id}");
    let near_reset_help = format!("routing-near-reset-help-{help_id}");
    let saved_strategy = route_strategy_label(policy.strategy);
    let saved_key_order = api_key_order_label(policy.api_key_order);
    let (a, c, n, f) = (affinity().parse(), cooldown().parse(), near_reset().parse(), first_byte().parse());
    let valid = a.is_ok() && c.is_ok() && n.is_ok() && f.is_ok();
    let policy = RoutingPolicy {
        session_affinity_secs: a.unwrap_or_default(),
        failover_cooldown_secs: c.unwrap_or_default(),
        near_reset_wait_secs: n.unwrap_or_default(),
        first_byte_timeout_secs: f.unwrap_or_default(),
        ..draft()
    };
    let current = policy.clone();
    let key_order_caption = match current.api_key_order {
        ApiKeyOrder::KeysLast => "Prefer subscription logins; fall back to API keys last.",
        ApiKeyOrder::KeysFirst => "Try API keys before subscription logins.",
        ApiKeyOrder::SubscriptionsOnly => "Use subscription logins without falling back to API keys.",
    };
    let mask = use_context::<PanelState>().settings.read().mask_emails;
    let mut options = vec![(String::new(), "Automatic".into())];
    options.extend(
        provider.accounts.iter().filter(|a| a.enabled || preferred.read().as_str() == a.id).map(|a| (a.id.clone(), account_name(a, mask))),
    );
    let selected_acct = optional(&preferred());
    let selected_acct_lane =
        selected_acct.as_deref().and_then(|id| provider.accounts.iter().find(|a| a.id == id)).and_then(|a| a.lane.clone());
    let can_set_override = supports(&provider, None, ProviderCapability::SetPoolOverride);
    let can_clear_lane = supports(&provider, None, ProviderCapability::ClearLaneOverride);
    let override_action = describe_override_action(
        &provider.descriptor.family,
        can_set_override,
        can_clear_lane,
        selected_acct,
        optional(&override_lane()),
        selected_acct_lane,
    );
    let lane_options: Vec<(String, String)> = family_lanes.iter().map(|l| ((*l).to_owned(), (*l).to_owned())).collect();
    rsx! {
        section { class: "provider-inset stack",
            h3 { "Routing policy" }
            p { class: "form-help", "Revision {display_revision} · current strategy: {saved_strategy} · key order: {saved_key_order}" }
            if supports(&provider, None, ProviderCapability::SetRoutePolicy) {
                div { class: "form-grid-2 content-bounded", style: "align-items: start;",
                    div { class: "form-field",
                        Choice { label: "Strategy", value: format!("{:?}", current.strategy), description_id: strategy_help.clone(),
                            options: STRATEGIES.iter().map(|&v| (format!("{v:?}"), route_strategy_label(v).to_string())).collect(),
                            change: move |key: String| if let Some(&v) = STRATEGIES.iter().find(|v| format!("{v:?}") == key) { draft.write().strategy = v; } }
                        p { class: "form-help", id: strategy_help, "{super::route_strategy_description(current.strategy)}" }
                    }
                    div { class: "form-field",
                        Choice { label: "Key order", value: format!("{:?}", current.api_key_order), description_id: key_order_help.clone(),
                            options: ORDERS.iter().map(|(v, label)| (format!("{v:?}"), label.to_string())).collect(),
                            change: move |key: String| if let Some((v, _)) = ORDERS.iter().find(|(v, _)| format!("{v:?}") == key) { draft.write().api_key_order = *v; } }
                        p { class: "form-help", id: key_order_help, "{key_order_caption}" }
                    }
                    Field { label: "Session affinity (seconds)", kind: "number", value: affinity(), change: move |v| affinity.set(v) }
                    Field { label: "Failover cooldown (seconds)", kind: "number", value: cooldown(), change: move |v| cooldown.set(v) }
                    div { class: "form-field",
                        Field { label: "Near-reset wait (seconds)", kind: "number", value: near_reset(), description_id: near_reset_help.clone(),
                            change: move |v| near_reset.set(v) }
                        p { class: "form-help", id: near_reset_help, "Maximum wait for a quota reset, where supported. 0 skips the wait." }
                    }
                    Field { label: "First-byte timeout (seconds)", kind: "number", value: first_byte(), change: move |v| first_byte.set(v) }
                }
                div { class: "row",
                    Check { label: "Switch on server error", value: current.switch_on_server_error, change: move |v| draft.write().switch_on_server_error = v }
                    OperationButton { provider: provider.clone(), label: "Save policy", tone: "primary", revision, router_id: router_id.clone(), disabled: !valid || !verified,
                        command: policy_editor_command(policy) }
                }
            }
        }
        if let Some(override_action) = override_action {
            section { class: "provider-inset stack",
                h3 { "Account override" }
                p { class: "form-help",
                    if override_action.show_account_picker {
                        "Choose Automatic to follow the routing policy."
                    } else {
                        "Clear a lane override back to Automatic."
                    }
                }
                div { class: "row content-bounded",
                    if override_action.show_account_picker {
                        Choice { label: "Preferred pool account", value: preferred(), options, change: move |v| preferred.set(v) }
                    }
                    if override_action.show_lane_picker && !lane_options.is_empty() {
                        Choice { label: "Lane", value: override_lane(), options: lane_options, change: move |v| override_lane.set(v) }
                    }
                    OperationButton { provider, label: override_action.action_label, revision, router_id, confirm: true,
                        command: ProviderCommand::Routing(override_action.command) }
                }
                if let Some(scope_note) = override_action.scope_note {
                    p { class: "form-help", "{scope_note}" }
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct OverrideAction {
    pub command: RoutingCommand,
    pub show_account_picker: bool,
    pub show_lane_picker: bool,
    pub action_label: &'static str,
    pub scope_note: Option<String>,
}

/// R48.10 + R49.10 + R50.11: derive both the routing command and exact UI scope controls so:
/// - `ClearLaneOverride`-only multi-lane providers still expose a lane-clear control without
///   requiring `SetPoolOverride`,
/// - the Lane picker is shown only when it governs the command,
/// - known account lanes display their effective lane instead of an ignored selector, and
/// - provider-wide clears are labeled explicitly.
pub(super) fn describe_override_action(
    family: &str,
    can_set_override: bool,
    can_clear_lane: bool,
    account_id: Option<String>,
    selected_lane: Option<String>,
    account_lane: Option<String>,
) -> Option<OverrideAction> {
    let multi_lane = family_has_multiple_lanes(family);
    if !can_set_override {
        if can_clear_lane && let Some(default_lane) = provider_family_lanes(family).first() {
            let lane = if multi_lane { selected_lane.unwrap_or_else(|| (*default_lane).to_owned()) } else { (*default_lane).to_owned() };
            return Some(OverrideAction {
                command: RoutingCommand::ClearLaneOverride { lane: lane.clone() },
                show_account_picker: false,
                show_lane_picker: multi_lane,
                action_label: "Clear lane override",
                scope_note: Some(format!("Clears the {lane} lane override to Automatic.")),
            });
        }
        return None;
    }
    Some(match account_id {
        Some(id) if multi_lane => {
            if let Some(acct_lane) = account_lane {
                OverrideAction {
                    command: RoutingCommand::SetPoolOverride { account_id: Some(id), lane: Some(acct_lane.clone()) },
                    show_account_picker: true,
                    show_lane_picker: false,
                    action_label: "Apply override",
                    scope_note: Some(format!("Effective lane: {acct_lane}.")),
                }
            } else {
                let lane = selected_lane
                    .or_else(|| provider_family_lanes(family).first().map(|l| (*l).to_owned()))
                    .unwrap_or_else(|| "codex".to_owned());
                OverrideAction {
                    command: RoutingCommand::SetPoolOverride { account_id: Some(id), lane: Some(lane) },
                    show_account_picker: true,
                    show_lane_picker: true,
                    action_label: "Apply override",
                    scope_note: Some("Applies to the selected lane.".into()),
                }
            }
        }
        Some(id) => OverrideAction {
            command: RoutingCommand::SetPoolOverride { account_id: Some(id), lane: None },
            show_account_picker: true,
            show_lane_picker: false,
            action_label: "Apply override",
            scope_note: None,
        },
        None if multi_lane && can_clear_lane => {
            let lane = selected_lane
                .or_else(|| provider_family_lanes(family).first().map(|l| (*l).to_owned()))
                .unwrap_or_else(|| "codex".to_owned());
            OverrideAction {
                command: RoutingCommand::ClearLaneOverride { lane: lane.clone() },
                show_account_picker: true,
                show_lane_picker: true,
                action_label: "Clear lane override",
                scope_note: Some(format!("Clears the {lane} lane override to Automatic.")),
            }
        }
        None if multi_lane => OverrideAction {
            command: RoutingCommand::SetPoolOverride { account_id: None, lane: None },
            show_account_picker: true,
            show_lane_picker: false,
            action_label: "Clear all overrides",
            scope_note: Some("Provider-wide clear: clears overrides across all lanes.".into()),
        },
        None => OverrideAction {
            command: RoutingCommand::SetPoolOverride { account_id: None, lane: None },
            show_account_picker: true,
            show_lane_picker: false,
            action_label: "Apply override",
            scope_note: None,
        },
    })
}

#[component]
pub(super) fn MoveConversation(provider: ProviderSummary, session_id: String) -> Element {
    let mut session = use_signal(|| session_id.clone());
    let mut target = use_signal(String::new);
    let mut include = use_signal(|| false);
    let mask = use_context::<PanelState>().settings.read().mask_emails;
    let mut accounts = vec![(String::new(), "Select an account".into())];
    accounts.extend(provider.accounts.iter().filter(|a| a.enabled).map(|a| (a.id.clone(), account_name(a, mask))));
    if !supports(&provider, None, ProviderCapability::MoveConversation) {
        return rsx! {};
    }
    rsx! { div { class: "provider-inset stack",
        h3 { "Move Conversation" }
        p { class: "muted", "Reassign one session; moving can sacrifice its warm cache." }
        div { class: "row",
            if session_id.is_empty() {
                Field { label: "Session ID", value: session(), change: move |v| session.set(v) }
            } else { span { class: "mono", "{session_id}" } }
            Choice { label: "Target account", value: target(), options: accounts, change: move |v| target.set(v) }
            Check { label: "Include subagents", value: include(), change: move |v| include.set(v) }
            OperationButton { provider, label: "Move Conversation", confirm: true,
                disabled: optional(&session()).is_none() || target().is_empty(),
                command: ProviderCommand::Routing(RoutingCommand::MoveConversation { session_id: session().trim().into(), target_account_id: target(), include_subagents: include() }) }
        }
    } }
}

#[component]
fn Logs(provider_id: String) -> Element {
    let client = use_context::<HubClient>();
    let mut loaded = use_signal(Loaded::<Vec<ProxyLogEntry>>::default);
    let mut live = use_signal(|| false);
    let mut follow = use_signal(|| true);
    let mut cleared = use_signal(|| None::<DateTime<Utc>>);
    let id = segment(&provider_id);
    use_resource(move || {
        let (id, client) = (id.clone(), client.clone());
        let live = live();
        async move {
            if live {
                let id = match path_id(id) {
                    Ok(id) => id,
                    Err(error) => {
                        loaded.write().failed(error);
                        return;
                    }
                };
                loop {
                    match timed(client.provider_logs(&id)).await {
                        Ok(rows) => loaded.set(Loaded::ready(rows)),
                        Err(error) => loaded.write().failed(error),
                    }
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });
    let mut node = use_signal(|| None::<Event<MountedData>>);
    use_effect(move || {
        let _ = loaded.read();
        if follow()
            && let Some(element) = node.cloned()
        {
            spawn(async move {
                let _ = element.scroll_to(ScrollBehavior::Instant).await;
            });
        }
    });
    let logs = loaded.cloned();
    let rows = logs.data.unwrap_or_default();
    rsx! { div { class: "stack",
        div { class: "row",
            Check { label: "Live stream", value: live(), change: move |v| live.set(v) }
            Check { label: "Follow tail", value: follow(), change: move |v| follow.set(v) }
            button { class: "btn btn-glass", onclick: move |_| cleared.set(rows.iter().map(|row| row.at).max()), "Clear view" }
        }
        if let Some(error) = logs.error { ErrorCard { code: error.code, message: error.message } }
        if !live() { p { class: "muted", "Live updates are paused." } }
        div { class: "provider-logs", tabindex: "0", aria_label: "Redacted proxy log entries",
            for entry in loaded.read().data.iter().flatten().filter(|r| cleared().is_none_or(|at| r.at > at)) {
                p { class: "mono",
                    span { class: "chip", "{entry.stream} · {entry.level}" }
                    " {fmt_dt(entry.at)} · {entry.message}"
                }
            }
            div { onmounted: move |e| node.set(Some(e)) }
        }
    } }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use contracts::providers::{ObservedPolicyField, RollingWindowStarterConfig, RoutingCommand, RoutingPolicy, RoutingView};

    use super::{describe_override_action, policy_editor_command, policy_editor_key};
    use crate::workspaces::providers::dashboard::starter_editor_key;

    fn sample_view(router_id: &str, revision: i64, full_policy: bool, full_starter: bool) -> RoutingView {
        RoutingView {
            provider_id: "claude".into(),
            router_id: Some(router_id.into()),
            revision,
            cas_revision: None,
            runtime: None,
            policy: RoutingPolicy::default(),
            clients: Vec::new(),
            lockouts: Vec::new(),
            recent_logs: Vec::new(),
            rolling_starter: RollingWindowStarterConfig::default(),
            provenance_version: contracts::providers::ROUTING_PROVENANCE_VERSION,
            revision_observed: true,
            policy_revision: full_policy.then_some(revision),
            rolling_starter_revision: full_starter.then_some(revision),
            preferences_revision: Some(revision),
            preferences_observed: true,
            observed_policy_fields: (!full_policy).then(|| BTreeSet::from([ObservedPolicyField::Strategy])),
            unresolvable_policy_fields: BTreeSet::new(),
            rolling_starter_observed: full_starter,
        }
    }

    #[test]
    fn legacy_routing_policy_unlocks_editor_at_the_same_revision() {
        let partial = sample_view("router-a", 8, false, false);
        let mut legacy = partial.clone();
        legacy.observed_policy_fields = Some(ObservedPolicyField::LEGACY_WRITABLE.into_iter().collect());
        legacy.policy_revision = Some(8);
        assert!(!legacy.policy_verified());
        assert!(legacy.policy_verified_for(&ObservedPolicyField::LEGACY_WRITABLE));
        assert_ne!(policy_editor_key(&partial), policy_editor_key(&legacy));
        legacy.policy.weekly_forecast_rescue.enabled = true;
        let command = serde_json::to_value(policy_editor_command(legacy.policy.writable())).unwrap();
        assert_eq!(command["payload"]["op"], "set_route_policy");
        assert!(command.pointer("/payload/policy/weekly_forecast_rescue").is_none());

        legacy.cas_revision = Some(9);
        assert!(!legacy.policy_verified_for(&ObservedPolicyField::LEGACY_WRITABLE));
    }

    #[test]
    fn astra_a138_partial_to_full_at_same_revision_changes_editor_key() {
        let partial_rev8 = sample_view("router-a", 8, false, false);
        let full_rev8 = sample_view("router-a", 8, true, true);
        let full_rev8_router_b = sample_view("router-b", 8, true, true);

        assert!(!partial_rev8.policy_verified());
        assert!(full_rev8.policy_verified());
        assert_ne!(
            policy_editor_key(&partial_rev8),
            policy_editor_key(&full_rev8),
            "A138: partial -> full policy transition at the same revision must change editor key so draft signals reinitialize"
        );
        assert_ne!(
            policy_editor_key(&full_rev8),
            policy_editor_key(&full_rev8_router_b),
            "A138: router change at the same revision must change policy editor key"
        );

        assert!(!partial_rev8.rolling_starter_verified());
        assert!(full_rev8.rolling_starter_verified());
        assert_ne!(
            starter_editor_key(&partial_rev8, 1),
            starter_editor_key(&full_rev8, 1),
            "A138: unverified -> verified starter transition at the same revision must change starter editor key"
        );
        assert_ne!(
            starter_editor_key(&full_rev8, 1),
            starter_editor_key(&full_rev8_router_b, 1),
            "A138: router change at the same revision must change starter editor key"
        );

        // R47.13: row display revision (2) vs sibling CAS revision (7) stay distinct in the editor key.
        let mut headerless_rev2 = sample_view("router-a", 2, false, false);
        headerless_rev2.revision_observed = false;
        headerless_rev2.cas_revision = Some(7);
        let mut headerless_rev3 = headerless_rev2.clone();
        headerless_rev3.revision = 3;
        assert_ne!(
            policy_editor_key(&headerless_rev2),
            policy_editor_key(&headerless_rev3),
            "R47.13: display revision change with same sibling CAS revision must update editor key"
        );

        // R48.10 + R49.10 + R50.11: multi-lane override controls match the exact scope sent by the command.
        let clear_lane = describe_override_action("opencode", true, true, None, Some("opencode-go".into()), None).unwrap();
        assert_eq!(clear_lane.command, RoutingCommand::ClearLaneOverride { lane: "opencode-go".into() });
        assert!(clear_lane.show_account_picker);
        assert!(clear_lane.show_lane_picker, "R49.10: lane-scoped Automatic clear shows lane picker");

        let clear_only =
            describe_override_action("opencode", false, true, Some("oc:a".into()), Some("codex".into()), Some("codex".into())).unwrap();
        assert_eq!(clear_only.command, RoutingCommand::ClearLaneOverride { lane: "codex".into() });
        assert!(!clear_only.show_account_picker, "R50.11: ClearLaneOverride-only hides account picker");
        assert!(clear_only.show_lane_picker, "R50.11: ClearLaneOverride-only shows lane picker");
        let clear_only_single = describe_override_action("codex", false, true, None, None, None).unwrap();
        assert_eq!(clear_only_single.command, RoutingCommand::ClearLaneOverride { lane: "codex".into() });
        assert!(!clear_only_single.show_account_picker);
        assert!(!clear_only_single.show_lane_picker, "R51.11: clear-only single-lane hides lane picker");
        assert!(describe_override_action("custom", false, true, None, None, None).is_none());
        assert!(describe_override_action("opencode", false, false, None, None, None).is_none());

        let clear_wide = describe_override_action("opencode", true, false, None, Some("opencode-go".into()), None).unwrap();
        assert_eq!(clear_wide.command, RoutingCommand::SetPoolOverride { account_id: None, lane: None });
        assert!(!clear_wide.show_lane_picker, "R49.10: provider-wide clear must hide lane picker");
        assert!(
            clear_wide.scope_note.as_deref().is_some_and(|s| s.contains("Provider-wide")),
            "R49.10: provider-wide clear must be labeled explicitly"
        );

        let fixed_lane_acct =
            describe_override_action("opencode", true, true, Some("oc:a".into()), Some("opencode-go".into()), Some("codex".into()))
                .unwrap();
        assert_eq!(
            fixed_lane_acct.command,
            RoutingCommand::SetPoolOverride { account_id: Some("oc:a".into()), lane: Some("codex".into()) }
        );
        assert!(!fixed_lane_acct.show_lane_picker, "R49.10: known account lane must hide ignored lane picker");
        assert_eq!(fixed_lane_acct.scope_note.as_deref(), Some("Effective lane: codex."));

        let laneless_acct =
            describe_override_action("opencode", true, true, Some("oc:u".into()), Some("opencode-go".into()), None).unwrap();
        assert_eq!(
            laneless_acct.command,
            RoutingCommand::SetPoolOverride { account_id: Some("oc:u".into()), lane: Some("opencode-go".into()) }
        );
        assert!(laneless_acct.show_lane_picker, "R49.10: laneless account on multi-lane provider shows lane picker");

        let single_lane = describe_override_action("claude", true, true, None, None, None).unwrap();
        assert_eq!(single_lane.command, RoutingCommand::SetPoolOverride { account_id: None, lane: None });
        assert!(!single_lane.show_lane_picker);
    }
}
