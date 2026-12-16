use std::path::PathBuf;

use anyhow::{Result, bail};
use clap::{Subcommand, ValueEnum};
use contracts::{client::HubClient, providers::*};
use uuid::Uuid;

pub(super) mod codex_reset;
mod collect;
mod omp;
mod transfer;

#[derive(Subcommand)]
pub(super) enum Command {
    List {
        #[arg(long)]
        json: bool,
    },
    Quota {
        #[arg(value_parser = provider_id)]
        provider_id: String,
        #[arg(long)]
        account: Option<String>,
        #[arg(long, default_value_t = 48, value_parser = clap::value_parser!(u32).range(1..=840))]
        range_hours: u32,
    },
    Accounts {
        #[arg(value_parser = provider_id)]
        provider_id: String,
    },
    Refresh {
        #[arg(value_parser = provider_id)]
        provider_id: String,
        #[arg(long)]
        account: Option<String>,
    },
    Use {
        #[arg(value_parser = provider_id)]
        provider_id: String,
        #[arg(required_unless_present = "clear")]
        account_id: Option<String>,
        #[arg(long, conflicts_with = "persistent_scope")]
        pool_override: bool,
        #[arg(long, requires = "pool_override")]
        lane: Option<String>,
        #[arg(long, requires = "pool_override", conflicts_with = "account_id")]
        clear: bool,
        #[arg(long, value_enum)]
        persistent_scope: Option<Scope>,
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        user: Option<String>,
    },
    Policy {
        #[command(subcommand)]
        command: PolicyCommand,
    },
    Starter {
        #[command(subcommand)]
        command: StarterCommand,
    },
    Account {
        #[command(subcommand)]
        command: AccountAction,
    },
    Collect(collect::Options),
    /// Arm one saved reset for a confirmed weekly Codex denial on the local proxy.
    CodexReset {
        #[command(subcommand)]
        command: codex_reset::Action,
    },
    /// Upload a raw or sanitized OpenAI Codex quota snapshot produced by OMP.
    IngestOmp(omp::Options),
    /// Convert raw OMP usage JSON to a private quota snapshot without contacting Hub.
    SanitizeOmp {
        /// Raw snapshot path, or '-' for stdin.
        #[arg(long, default_value = "-")]
        input: PathBuf,
    },
    /// Encrypt retained activity metadata for offline transfer.
    TransferExport {
        path: PathBuf,
    },
    /// Authenticate and merge an offline activity metadata archive.
    TransferImport {
        path: PathBuf,
    },
}

#[derive(Subcommand)]
pub(super) enum PolicyCommand {
    Show {
        #[arg(value_parser = provider_id)]
        provider_id: String,
    },
    Set {
        #[arg(value_parser = provider_id)]
        provider_id: String,
        #[command(flatten)]
        options: PolicyOptions,
    },
}

#[derive(clap::Args)]
pub(super) struct PolicyOptions {
    #[arg(long, value_parser = wire_enum::<RouteStrategy>, conflicts_with = "reset")]
    strategy: Option<RouteStrategy>,
    #[arg(long, conflicts_with = "reset")]
    failover_cooldown_secs: Option<u64>,
    #[arg(long, conflicts_with = "reset")]
    switch_on_server_error: Option<bool>,
    #[arg(long, conflicts_with = "reset")]
    near_reset_wait_secs: Option<u64>,
    #[arg(long, conflicts_with = "reset")]
    first_byte_timeout_secs: Option<u64>,
    #[arg(long, conflicts_with = "reset")]
    session_affinity_secs: Option<u64>,
    #[arg(long, value_parser = wire_enum::<ApiKeyOrder>, conflicts_with = "reset")]
    key_order: Option<ApiKeyOrder>,
    #[arg(long, conflicts_with = "reset")]
    clear_preferred_account: bool,
    #[arg(long)]
    reset: bool,
}

impl PolicyOptions {
    fn apply(&self, mut policy: RoutingPolicy) -> RoutingPolicy {
        policy.strategy = self.strategy.unwrap_or(policy.strategy);
        policy.failover_cooldown_secs = self.failover_cooldown_secs.unwrap_or(policy.failover_cooldown_secs);
        policy.switch_on_server_error = self.switch_on_server_error.unwrap_or(policy.switch_on_server_error);
        policy.near_reset_wait_secs = self.near_reset_wait_secs.unwrap_or(policy.near_reset_wait_secs);
        policy.first_byte_timeout_secs = self.first_byte_timeout_secs.unwrap_or(policy.first_byte_timeout_secs);
        policy.session_affinity_secs = self.session_affinity_secs.unwrap_or(policy.session_affinity_secs);
        policy.api_key_order = self.key_order.unwrap_or(policy.api_key_order);
        if self.clear_preferred_account {
            policy.preferred_account_id = None;
        }
        policy
    }
}

#[derive(Subcommand)]
pub(super) enum StarterCommand {
    Show {
        #[arg(value_parser = provider_id)]
        provider_id: String,
    },
    Set {
        #[arg(value_parser = provider_id)]
        provider_id: String,
        #[command(flatten)]
        options: StarterOptions,
    },
    Trigger {
        #[arg(value_parser = provider_id)]
        provider_id: String,
        #[arg(long, required_unless_present = "sweep", conflicts_with = "sweep")]
        account: Option<String>,
        #[arg(long, requires = "account")]
        scope: Option<String>,
        #[arg(long, requires = "account")]
        model: Option<String>,
        #[arg(long)]
        sweep: bool,
    },
}

#[derive(clap::Args)]
pub(super) struct StarterOptions {
    #[arg(long, conflicts_with = "reset")]
    enabled: Option<bool>,
    #[arg(long, value_parser = wire_enum::<RollingTouchMode>, conflicts_with = "reset")]
    mode: Option<RollingTouchMode>,
    #[arg(long, conflicts_with = "reset")]
    stagger_mins: Option<u32>,
    #[arg(long, value_parser = active_hours, value_name = "START-END|off", conflicts_with = "reset")]
    active_hours: Option<(Option<u8>, Option<u8>)>,
    #[arg(long, value_name = "LANE,...", conflicts_with = "reset")]
    lanes: Option<String>,
    #[arg(long, value_name = "SCOPE,...", conflicts_with = "reset")]
    scopes: Option<String>,
    #[arg(long, value_name = "SCOPE=MODEL", value_parser = scope_model, conflicts_with = "reset")]
    scope_model: Vec<(String, String)>,
    #[arg(long, conflicts_with = "reset")]
    grace_mins: Option<u32>,
    #[arg(long, conflicts_with = "reset")]
    failure_backoff_mins: Option<u32>,
    #[arg(long, conflicts_with = "reset")]
    touch_higher_tiers: Option<bool>,
    #[arg(long, conflicts_with = "reset")]
    max_live_body_bytes: Option<usize>,
    #[arg(long, value_name = "PROVIDER", conflicts_with_all = ["reset", "all_providers"])]
    provider_scope: Option<String>,
    #[arg(long, conflicts_with_all = ["reset", "provider_scope"])]
    all_providers: bool,
    #[arg(long)]
    reset: bool,
}

#[derive(Subcommand)]
pub(super) enum AccountAction {
    Capacity {
        #[arg(value_parser = provider_id)]
        provider_id: String,
        #[arg(long)]
        account: String,
        #[arg(long, help = "Plan override; omit to remove")]
        plan: Option<String>,
        #[arg(long, help = "Positive tier multiplier override; omit to remove")]
        multiplier: Option<f64>,
    },
}

fn wire_enum<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, String> {
    serde_json::from_value(serde_json::Value::String(value.replace('-', "_"))).map_err(|e| e.to_string())
}

fn active_hours(value: &str) -> Result<(Option<u8>, Option<u8>), &'static str> {
    if value == "off" {
        return Ok((None, None));
    }
    let hour = |value: &str| value.parse::<u8>().ok().filter(|&hour| hour < 24);
    value
        .split_once('-')
        .and_then(|(start, end)| Some((Some(hour(start)?), Some(hour(end)?))))
        .ok_or("expected start-end (hours 0–23) or off")
}

fn scope_model(value: &str) -> Result<(String, String), &'static str> {
    let (scope, model) =
        value.split_once('=').filter(|(scope, model)| !scope.is_empty() && !model.is_empty()).ok_or("expected scope=model")?;
    Ok((scope.into(), model.into()))
}

fn csv(value: &str) -> Vec<String> {
    value.split(',').map(str::trim).filter(|item| !item.is_empty()).map(str::to_owned).collect()
}

#[derive(Clone, Copy, ValueEnum)]
pub(super) enum Scope {
    Fleet,
    Host,
    User,
}

fn provider_id(s: &str) -> Result<String, &'static str> {
    if s.is_empty() || matches!(s, "." | "..") || !s.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_.:".contains(&c)) {
        return Err("invalid provider id");
    }
    Ok(s.into())
}

fn text(s: &str) -> String {
    s.chars().filter(|ch| !ch.is_control()).collect()
}

fn pct(n: Option<f64>) -> String {
    n.map_or_else(|| "—".into(), |n| format!("{n:.1}%"))
}

fn date(t: Option<chrono::DateTime<chrono::Utc>>) -> String {
    t.map_or_else(|| "—".into(), |t| t.to_rfc3339())
}

#[allow(clippy::too_many_arguments)]
async fn submit(
    client: &HubClient,
    provider: &str,
    command: ProviderCommand,
    account: Option<String>,
    host: Option<String>,
    user: Option<String>,
    expected_revision: Option<i64>,
    target_router_id: Option<String>,
) -> Result<()> {
    let op = client
        .submit_provider_operation(
            provider,
            &SubmitOperationIn {
                idempotency_key: Uuid::new_v4().to_string(),
                expected_revision,
                target_account_id: account,
                target_host: host,
                target_user: user,
                target_router_id,
                command,
            },
        )
        .await?;
    let status = op.status;
    crate::print(op);
    if matches!(status, OperationStatus::Failed | OperationStatus::Ambiguous | OperationStatus::Cancelled) {
        bail!("provider operation ended with status {status:?}");
    }
    Ok(())
}

pub(super) use omp::sanitize as sanitize_omp;

pub(super) async fn run(client: &HubClient, cmd: Command) -> Result<()> {
    match cmd {
        Command::List { json } => {
            let rows = client.providers().await?;
            if json {
                crate::print(rows);
            } else {
                println!("PROVIDER\tHEALTH\tENABLED/TOTAL\tACTIVE\tPREFERRED\tPOOLS REMAINING");
                for row in rows {
                    let pools =
                        row.pools.iter().map(|p| format!("{} {}", text(&p.label), pct(p.weighted_remaining_percent))).collect::<Vec<_>>();
                    println!(
                        "{}\t{:?}\t{}/{}\t{}\t{}\t{}",
                        text(&row.descriptor.id),
                        row.descriptor.health,
                        row.enabled_accounts,
                        row.account_count,
                        text(row.active_account_id.as_deref().unwrap_or("—")),
                        text(row.preferred_account_id.as_deref().unwrap_or("—")),
                        if pools.is_empty() { "—".into() } else { pools.join(", ") }
                    );
                }
            }
        }
        Command::Quota { provider_id, account, range_hours } => {
            let report = client
                .provider_quota(
                    &provider_id,
                    &QuotaQuery { account_id: account.clone(), range_hours: Some(range_hours), ..Default::default() },
                )
                .await?;
            println!("{} · as of {}", text(&report.provider.label), report.as_of.to_rfc3339());
            for a in report.accounts.iter().filter(|a| account.as_ref().is_none_or(|id| id == &a.id)) {
                for w in &a.windows {
                    println!(
                        "{} / {}: {} remaining; resets {}; {:?}{}",
                        text(&a.id),
                        text(&w.label),
                        pct(w.remaining_percent),
                        date(w.resets_at),
                        w.observation_state,
                        if w.stale { " (stale)" } else { "" }
                    );
                }
            }
            for pool in report.pools {
                println!(
                    "Pool {}: {} remaining ({}/{} accounts; {}); next reset {}",
                    text(&pool.label),
                    pct(pool.weighted_remaining_percent),
                    pool.included_accounts,
                    pool.eligible_accounts,
                    text(&pool.capacity_basis),
                    date(pool.next_reset_at)
                );
                if let Some(f) = pool.forecast {
                    print_forecast(&f);
                }
            }
            for f in report.forecasts {
                print_forecast(&f);
            }
            for w in report.past_windows {
                println!(
                    "Past {} / {}: {} → {}; minimum remaining {}; {} samples",
                    text(&w.account_id),
                    text(&w.label),
                    w.started_at.to_rfc3339(),
                    w.ended_at.to_rfc3339(),
                    pct(w.min_remaining_percent),
                    w.sample_count
                );
            }
        }
        Command::Accounts { provider_id } => {
            let policy = client.provider_routing(&provider_id).await?.policy;
            for (label, by_lane, legacy) in [
                ("requested", policy.requested_preferred_by_lane, policy.requested_preferred_account_id),
                ("applied", policy.applied_preferred_by_lane, policy.preferred_account_id),
                ("last_used", policy.last_used_by_lane, policy.last_used_account_id),
            ] {
                let values = by_lane.iter().map(|(lane, id)| format!("{}={}", text(lane), text(id))).collect::<Vec<_>>();
                println!("{label}: {}", if values.is_empty() { text(legacy.as_deref().unwrap_or("—")) } else { values.join(", ") });
            }
            println!("ACCOUNT\tLANE\tSTATUS\tENROLLMENT\tEMAIL\tPLAN\tPRIORITY\tWEIGHT\tSELECTION");
            for a in client.provider_accounts(&provider_id).await? {
                println!(
                    "{}\t{}\t{:?}\t{:?}\t{}\t{}\t{}\t{}\t{}{}{}",
                    text(&a.id),
                    text(a.lane.as_deref().unwrap_or("—")),
                    a.status,
                    a.enrollment_state,
                    text(a.masked_email.as_deref().or(a.email.as_deref()).unwrap_or("—")),
                    text(a.plan.as_deref().unwrap_or("—")),
                    a.priority,
                    a.weight,
                    if a.is_active { "active " } else { "" },
                    if a.is_preferred { "preferred " } else { "" },
                    if a.is_next_pick { "next" } else { "" }
                );
            }
        }
        Command::Refresh { provider_id, account } => {
            let cmd = ProviderCommand::Quota(QuotaCommand::RefreshQuota { account_id: account.clone() });
            submit(client, &provider_id, cmd, account, None, None, None, None).await?;
        }
        Command::Use { provider_id, account_id, pool_override, lane, clear: _, persistent_scope, host, user } => {
            let id = || account_id.clone().ok_or_else(|| anyhow::anyhow!("account_id is required"));
            let command = if pool_override {
                ProviderCommand::Routing(match (account_id.clone(), lane) {
                    (None, Some(lane)) => RoutingCommand::ClearLaneOverride { lane },
                    (account_id, lane) => RoutingCommand::SetPoolOverride { account_id, lane },
                })
            } else if let Some(scope) = persistent_scope {
                let (scope, target) = match scope {
                    Scope::Fleet => ("fleet", None),
                    Scope::Host => ("host", Some(host.clone().ok_or_else(|| anyhow::anyhow!("host scope requires --host"))?)),
                    Scope::User => ("user", Some(user.clone().ok_or_else(|| anyhow::anyhow!("user scope requires --user"))?)),
                };
                ProviderCommand::Account(AccountCommand::SelectPersistentAccount { account_id: id()?, scope: scope.into(), target })
            } else {
                ProviderCommand::Account(AccountCommand::SelectLocalAccount {
                    account_id: id()?,
                    host: host.clone(),
                    unix_user: user.clone(),
                })
            };
            submit(client, &provider_id, command, account_id, host, user, None, None).await?;
        }
        Command::Policy { command: PolicyCommand::Show { provider_id } } => {
            crate::print(client.provider_routing(&provider_id).await?.policy);
        }
        Command::Policy { command: PolicyCommand::Set { provider_id, options } } => {
            let (command, expected_revision, target_router_id) = if options.reset {
                (RoutingCommand::ResetRoutePolicy, None, None)
            } else {
                options.guarded_edit(&provider_id, client.provider_routing(&provider_id).await?)?
            };
            submit(client, &provider_id, ProviderCommand::Routing(command), None, None, None, expected_revision, target_router_id).await?;
        }
        Command::Starter { command: StarterCommand::Show { provider_id } } => {
            let (routing, accounts) = tokio::try_join!(client.provider_routing(&provider_id), client.provider_accounts(&provider_id))?;
            let status: std::collections::BTreeMap<_, _> = accounts.into_iter().filter_map(|a| Some((a.id, a.rolling_starter?))).collect();
            crate::print(serde_json::json!({"config":routing.rolling_starter,"status":status}));
        }
        Command::Starter { command: StarterCommand::Set { provider_id, options } } => {
            let (command, expected_revision, target_router_id) = if options.reset {
                (QuotaCommand::ResetRollingStarter, None, None)
            } else {
                let (routing, providers) = tokio::try_join!(client.provider_routing(&provider_id), client.providers())?;
                if !routing.rolling_starter_verified() {
                    bail!(
                        "rolling starter config for `{provider_id}` is incomplete or unverified at revision {} (rolling_starter_revision={:?}); wait for a full proxy observation before editing, or use --reset",
                        routing.cas_revision(),
                        routing.rolling_starter_revision
                    );
                }
                let provider_family = providers
                    .into_iter()
                    .find(|p| p.descriptor.id == provider_id)
                    .map(|p| p.descriptor.family)
                    .unwrap_or_else(|| provider_id.clone());
                let expected_rev = routing.cas_revision();
                let mut config = routing.rolling_starter;
                let was_enabled = config.enabled;
                config.enabled = options.enabled.unwrap_or(config.enabled);
                if options.all_providers {
                    config.provider_id = None;
                } else if let Some(scope) = options.provider_scope {
                    config.provider_id = Some(scope);
                } else if config.provider_id.is_none() && !was_enabled && config.enabled {
                    config.provider_id = Some(provider_family);
                }
                config.mode = options.mode.unwrap_or(config.mode);
                config.stagger_mins = options.stagger_mins.unwrap_or(config.stagger_mins);
                if let Some((start, end)) = options.active_hours {
                    config.active_hours_start = start;
                    config.active_hours_end = end;
                }
                if let Some(lanes) = options.lanes {
                    config.lanes = csv(&lanes);
                }
                if let Some(scopes) = options.scopes {
                    config.scopes = csv(&scopes);
                }
                config.scope_models.extend(options.scope_model);
                config.opportunistic_grace_mins = options.grace_mins.unwrap_or(config.opportunistic_grace_mins);
                config.failure_backoff_mins = options.failure_backoff_mins.unwrap_or(config.failure_backoff_mins);
                config.touch_higher_tiers = options.touch_higher_tiers.unwrap_or(config.touch_higher_tiers);
                config.max_live_touch_body_bytes = options.max_live_body_bytes.unwrap_or(config.max_live_touch_body_bytes);
                (QuotaCommand::ConfigureRollingStarter { config }, Some(expected_rev), routing.router_id)
            };
            submit(client, &provider_id, ProviderCommand::Quota(command), None, None, None, expected_revision, target_router_id).await?;
        }
        Command::Starter { command: StarterCommand::Trigger { provider_id, account, scope, model, .. } } => {
            let command = match &account {
                Some(id) => QuotaCommand::TriggerRollingStart { account_id: id.clone(), model_id: model, scope },
                None => QuotaCommand::SweepRollingStarts,
            };
            submit(client, &provider_id, ProviderCommand::Quota(command), account, None, None, None, None).await?;
        }
        Command::Account { command: AccountAction::Capacity { provider_id, account, plan, multiplier } } => {
            if multiplier.is_some_and(|n| !n.is_finite() || n <= 0.0) {
                bail!("multiplier must be finite and positive");
            }
            let command = AccountCommand::SetCapacity { account_id: account.clone(), plan, tier_multiplier: multiplier };
            submit(client, &provider_id, ProviderCommand::Account(command), Some(account), None, None, None, None).await?;
        }
        Command::Collect(options) => collect::run(client, options).await?,
        Command::IngestOmp(options) => omp::run(client, options).await?,
        Command::SanitizeOmp { .. } | Command::CodexReset { .. } => unreachable!("local command is handled before Hub client construction"),
        Command::TransferExport { path } => transfer::export(client, &path).await?,
        Command::TransferImport { path } => transfer::import(client, &path).await?,
    }
    Ok(())
}

fn print_forecast(f: &QuotaForecast) {
    println!(
        "Forecast {} / {}: {:.2} points/hour; exhaustion {}; resets first: {}",
        text(f.account_id.as_deref().unwrap_or("pool")),
        text(&f.window_key),
        f.drain_pct_per_hour,
        date(f.projected_exhaustion_at),
        f.resets_before_exhaustion
    );
}

impl PolicyOptions {
    fn guarded_edit(&self, provider_id: &str, routing: RoutingView) -> Result<(RoutingCommand, Option<i64>, Option<String>)> {
        if !routing.policy_verified_for(&ObservedPolicyField::LEGACY_WRITABLE) {
            bail!(
                "routing policy for `{provider_id}` is incomplete or unverified at revision {} (policy_revision={:?}); wait for a full proxy observation before editing, or use --reset",
                routing.cas_revision(),
                routing.policy_revision
            );
        }
        let mut policy = self.apply(routing.policy.writable());
        policy.omit_weekly_forecast_rescue = true;
        Ok((RoutingCommand::SetRoutePolicy { policy }, Some(routing.cas_revision()), routing.router_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Cli {
        #[command(subcommand)]
        command: Command,
    }

    #[test]
    fn pool_override_clear_requires_the_flag_and_no_account() {
        let parsed = Cli::try_parse_from(["providers", "use", "openai", "--pool-override", "--lane", "codex", "--clear"]).unwrap();
        assert!(matches!(parsed.command, Command::Use { account_id: None, lane: Some(lane), clear: true, .. } if lane == "codex"));
        for args in [
            vec!["providers", "use", "openai", "--clear"],
            vec!["providers", "use", "openai", "--pool-override"],
            vec!["providers", "use", "openai", "account", "--pool-override", "--clear"],
        ] {
            assert!(Cli::try_parse_from(args).is_err());
        }
    }

    #[test]
    fn batch_b_provider_config_commands_parse() {
        let parse = |args: &[&str]| Cli::try_parse_from(std::iter::once("providers").chain(args.iter().copied()));
        assert!(matches!(
            parse(&[
                "policy",
                "set",
                "claude",
                "--strategy",
                "round-robin",
                "--switch-on-server-error",
                "false",
                "--near-reset-wait-secs",
                "0",
                "--first-byte-timeout-secs",
                "7",
                "--key-order",
                "subscriptions-only"
            ])
            .unwrap()
            .command,
            Command::Policy {
                command: PolicyCommand::Set {
                    options: PolicyOptions {
                        strategy: Some(RouteStrategy::RoundRobin),
                        switch_on_server_error: Some(false),
                        near_reset_wait_secs: Some(0),
                        first_byte_timeout_secs: Some(7),
                        key_order: Some(ApiKeyOrder::SubscriptionsOnly),
                        ..
                    },
                    ..
                }
            }
        ));
        assert!(matches!(parse(&["starter", "set", "antigravity", "--mode", "live-only", "--active-hours", "21-07",
            "--scope-model", "gemini=gemini-example"]).unwrap().command,
            Command::Starter { command: StarterCommand::Set { options: StarterOptions { mode: Some(RollingTouchMode::LiveOnly),
                active_hours: Some((Some(21), Some(7))), scope_model, .. }, .. } } if scope_model == [("gemini".into(), "gemini-example".into())]));
        assert!(parse(&["starter", "set", "antigravity", "--active-hours", "9-24"]).is_err());
        assert!(parse(&["policy", "set", "claude", "--reset", "--session-affinity-secs", "3"]).is_err());
        assert!(parse(&["starter", "trigger", "antigravity", "--scope", "gemini"]).is_err());
        assert!(parse(&["starter", "trigger", "antigravity", "--sweep", "--account", "a"]).is_err());
        assert!(parse(&["starter", "trigger", "antigravity", "--sweep"]).is_ok());
        assert!(matches!(
            parse(&["account", "capacity", "claude", "--account", "a", "--plan", "Max", "--multiplier", "5"]).unwrap().command,
            Command::Account { command: AccountAction::Capacity { multiplier: Some(5.0), .. } }
        ));
    }

    #[test]
    fn policy_set_accepts_verified_legacy_fields_at_the_current_revision() {
        let args = ["providers", "policy", "set", "claude", "--strategy", "round-robin"];
        let Command::Policy { command: PolicyCommand::Set { options, .. } } = Cli::try_parse_from(args).unwrap().command else {
            panic!("expected policy edit");
        };
        let mut retained = RoutingPolicy::default();
        retained.weekly_forecast_rescue.enabled = true;
        let mut routing: RoutingView = serde_json::from_value(serde_json::json!({
            "provider_id": "claude", "router_id": "legacy", "revision": 8, "provenance_version": 1,
            "revision_observed": true, "policy_revision": 8, "policy": retained,
            "clients": [], "lockouts": [], "recent_logs": [], "rolling_starter": RollingWindowStarterConfig::default(),
            "observed_policy_fields": ObservedPolicyField::LEGACY_WRITABLE,
        }))
        .unwrap();
        let (command, revision, router) = options.guarded_edit("claude", routing.clone()).unwrap();
        let wire = serde_json::to_value(ProviderCommand::Routing(command)).unwrap();
        assert_eq!(wire["payload"]["policy"]["strategy"], "round_robin");
        assert!(wire.pointer("/payload/policy/weekly_forecast_rescue").is_none());
        assert_eq!((revision, router.as_deref()), (Some(8), Some("legacy")));
        routing.observed_policy_fields.as_mut().unwrap().remove(&ObservedPolicyField::FirstByteTimeoutSecs);
        assert!(options.guarded_edit("claude", routing).is_err());
    }

    #[test]
    fn sol_s8_policy_edit_preserves_preference_unless_explicitly_cleared() {
        let current = RoutingPolicy {
            preferred_account_id: Some("persisted".into()),
            applied_preferred_by_lane: [("claude".into(), "override".into())].into(),
            ..Default::default()
        };
        for clear in [false, true] {
            let mut args = vec!["providers", "policy", "set", "claude", "--near-reset-wait-secs", "2"];
            if clear {
                args.push("--clear-preferred-account");
            }
            let Command::Policy { command: PolicyCommand::Set { options, .. } } = Cli::try_parse_from(args).unwrap().command else {
                panic!("expected policy edit");
            };
            let policy = options.apply(current.clone());
            assert_eq!(policy.near_reset_wait_secs, 2);
            assert_eq!(policy.preferred_account_id.as_deref(), (!clear).then_some("persisted"));
            assert_eq!(policy.applied_preferred_by_lane, current.applied_preferred_by_lane);
        }
    }
}
