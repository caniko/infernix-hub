//! `fleetix-hub-tray`: the desktop side of hub notifications.
//!
//! One `current_thread` runtime, one long-poll connection, a StatusNotifierItem
//! icon and freedesktop popups. No GTK or WebKit is linked: the console is
//! spawned on demand and exits on close (plan D1). The 2026-11-15 COSMIC spike
//! proved the ksni item, its menu, `Activate` and `Notify`; `ActionInvoked`
//! needs a real click, so popups carry no actions and the icon, tooltip and
//! popups alone carry the state.

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};
use std::{pin::Pin, task::Poll};

use anyhow::{Context, Result};
use contracts::client::HubClient;
use contracts::providers::{
    AccountCommand, OperationStatus, ProviderCapability, ProviderCommand, ProviderOperation, ProviderSummary, QuotaCommand, RoutingCommand,
    SubmitOperationIn,
};
use contracts::{AckNotificationsIn, Notification, NotificationPage, Severity, SyncNotificationItem, SyncNotificationsIn};
use ksni::menu::{MenuItem, StandardItem, SubMenu};
use ksni::{ToolTip, Tray, TrayMethods};
use tokio::{
    io::AsyncWriteExt,
    sync::{Semaphore, mpsc},
};
use zbus::zvariant::Value;

/// The server holds a feed request for this long; the client waits longer.
const FEED_WAIT: u64 = 50;
const FETCH_TIMEOUT: Duration = Duration::from_secs(70);
const ACK_TIMEOUT: Duration = Duration::from_secs(15);
const BACKOFF_START: u64 = 5;
const OPERATION_POLL: Duration = Duration::from_secs(3);
const OPERATION_WATCH: Duration = Duration::from_secs(120);
const CONSOLE_START_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_ACTIVE_OPERATIONS: usize = 32;
const BACKOFF_MAX: u64 = 60;
/// Newest open rows kept for the menu.
const MENU_ROWS: usize = 5;
/// More new rows than this arrive as one summary popup.
const POPUP_LIMIT: usize = 3;

fn failed_units(output: &str) -> Vec<&str> {
    output
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let first = fields.next()?;
            let unit = if first == "●" { fields.next()? } else { first };
            let _load = fields.next()?;
            (fields.next()? == "failed").then_some(unit)
        })
        .collect()
}

fn remember_failed(last: &mut HashMap<String, Instant>, units: Vec<&str>, now: Instant) {
    for unit in units {
        last.insert(unit.to_string(), now);
    }
    last.retain(|_, seen| now.duration_since(*seen) < Duration::from_secs(3600));
}

fn key_safe(key: &str) -> String {
    key.chars()
        .map(|c| c.to_ascii_lowercase())
        .map(|c| if c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, ':' | '.' | '_' | '-') { c } else { '-' })
        .take(128)
        .collect()
}

/// The server prefixes a member's keys with `member:<name>:` and caps the
/// stored key at 128 bytes, so the folded name is cut to 80 bytes. A hash of
/// the unfolded host and unit keeps keys distinct when folding or cutting
/// would merge two units.
// ponytail: DefaultHasher is stable within a build only; a toolchain bump re-keys rows once.
fn unit_key(host: &str, unit: &str) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (host, unit).hash(&mut hasher);
    let mut key = key_safe(&format!("unit:{host}:{unit}"));
    key.truncate(80);
    format!("{key}:{:08x}", hasher.finish() as u32)
}

async fn report_units(client: HubClient) {
    let mut last = HashMap::new();
    let mut interval = tokio::time::interval(Duration::from_secs(300));
    loop {
        interval.tick().await;
        let result = async {
            let hostname = std::fs::read_to_string("/proc/sys/kernel/hostname")?;
            let output = tokio::time::timeout(
                Duration::from_secs(15),
                tokio::process::Command::new("systemctl")
                    .args(["--user", "list-units", "--state=failed", "--plain", "--no-legend"])
                    .kill_on_drop(true)
                    .output(),
            )
            .await??;
            anyhow::ensure!(output.status.success(), "systemctl exited with {}", output.status);
            let text = std::str::from_utf8(&output.stdout)?;
            remember_failed(&mut last, failed_units(text), Instant::now());
            let items = last
                .keys()
                .map(|unit| SyncNotificationItem {
                    dedupe_key: unit_key(hostname.trim(), unit),
                    severity: Severity::Warning,
                    title: format!("{unit} failed on {}", hostname.trim()),
                    body: "A user unit has failed.".into(),
                    subject_type: None,
                    subject_id: None,
                    url: None,
                })
                .collect();
            tokio::time::timeout(
                Duration::from_secs(15),
                // Per-host source: one token may run a tray on several hosts, and a
                // sync resolves every row of its source that it does not list.
                client.sync_notifications(&SyncNotificationsIn { source: key_safe(&format!("units:{}", hostname.trim())), items }),
            )
            .await??;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(error) = result {
            eprintln!("fleetix-hub-tray: unit report: {error:#}");
        }
    }
}

fn quiet_transition(held: &mut usize, active: bool, count: usize) -> Option<usize> {
    if active {
        *held += count;
        None
    } else if *held > 0 {
        Some(std::mem::take(held))
    } else {
        None
    }
}

async fn gaming() -> bool {
    matches!(tokio::time::timeout(Duration::from_secs(2), tokio::process::Command::new("gamemoded").arg("-s").kill_on_drop(true).output()).await,
        Ok(Ok(output)) if output.status.success() && String::from_utf8_lossy(&output.stdout).contains("is active"))
}

async fn release_held(notifier: Option<&Notifier>, held: &mut usize, active: bool, count: usize) {
    if let Some(count) = quiet_transition(held, active, count)
        && let Some(notifier) = notifier
    {
        notifier
            .popup(&Popup {
                title: "Fleetix Hub".into(),
                body: format!("{count} hub notifications while you were playing"),
                critical: false,
            })
            .await;
    }
}

#[derive(Default)]
struct State {
    offline: bool,
    open: i64,
    critical: i64,
    /// `None` until the first snapshot; a feed cursor afterwards.
    cursor: Option<i64>,
    /// Newest open rows, at most [`MENU_ROWS`], keyed by id.
    items: Vec<Notification>,
    /// Observed AI model provider summaries for quick quota overview & switching.
    providers: Vec<ProviderSummary>,
    providers_stale: bool,
    operation_status: Option<String>,
    refresh_generation: u64,
    refresh_statuses: BTreeMap<String, String>,
    mask_emails: bool,
    settings_after: Option<tokio::time::Instant>,
}

#[derive(Debug, PartialEq)]
struct Popup {
    title: String,
    body: String,
    critical: bool,
}

#[derive(Debug, Clone, PartialEq)]
struct ProviderMenuEntry {
    provider_id: String,
    label: String,
    summary_line: String,
    can_refresh: bool,
    can_pool_override: bool,
    can_select_local: bool,
    preferred_account_id: Option<String>,
    accounts: Vec<(String, String, bool)>,
}

#[derive(Debug, PartialEq)]
struct View {
    icon: &'static str,
    status: ksni::Status,
    tooltip: String,
    /// Newest open titles; the tray adds its fixed entries around them.
    menu: Vec<String>,
    providers: Vec<ProviderMenuEntry>,
    providers_stale: bool,
    operation_statuses: Vec<String>,
}

fn toast_worthy(item: &Notification) -> bool {
    item.open && matches!(item.severity, Severity::Warning | Severity::Critical)
}

/// An incremental feed announces new or reopened rows. Startup announces the
/// entire alert backlog, including rows beyond the snapshot page.
fn apply_feed(state: &mut State, page: NotificationPage, snapshot: bool) -> (usize, Vec<Popup>) {
    let alerts = || page.items.iter().filter(|item| toast_worthy(item));
    let count = alerts().count();
    let (count, popups) = if snapshot {
        let startup_alerts = usize::try_from(page.warning.saturating_add(page.critical)).unwrap_or(usize::MAX).max(count);
        let summary = (startup_alerts > 0)
            .then(|| Popup {
                title: "Fleetix Hub".into(),
                body: format!("{startup_alerts} recent open hub alerts"),
                critical: page.critical > 0 || alerts().any(|item| item.severity == Severity::Critical),
            })
            .into_iter()
            .collect();
        (startup_alerts, summary)
    } else if count > POPUP_LIMIT {
        (
            count,
            vec![Popup {
                title: "Fleetix Hub".into(),
                body: format!("{count} new hub notifications"),
                critical: alerts().any(|item| item.severity == Severity::Critical),
            }],
        )
    } else {
        let popups = alerts()
            .map(|item| Popup { title: item.title.clone(), body: item.body.clone(), critical: item.severity == Severity::Critical })
            .collect();
        (count, popups)
    };

    state.cursor = Some(page.cursor);
    state.open = page.open;
    state.critical = page.critical;
    for item in page.items {
        match state.items.iter().position(|known| known.id == item.id) {
            Some(at) if item.open => state.items[at] = item,
            Some(at) => {
                state.items.remove(at);
            }
            None if item.open => state.items.push(item),
            None => {}
        }
    }
    state.items.sort_by_key(|item| std::cmp::Reverse(item.seq));
    state.items.truncate(MENU_ROWS);
    (count, popups)
}

fn provider_menu_entries(state: &State) -> Vec<ProviderMenuEntry> {
    state
        .providers
        .iter()
        .map(|p| {
            let pool_str = p
                .pools
                .first()
                .and_then(|pool| pool.weighted_remaining_percent.map(|rem| format!("{:.0}% left ({})", rem, pool.label)))
                .unwrap_or_else(|| format!("{} acct(s)", p.account_count));
            let accounts = p
                .accounts
                .iter()
                .map(|a| {
                    let display = if state.mask_emails {
                        a.masked_email
                            .as_deref()
                            .unwrap_or_else(|| if a.email.is_some() || a.display_name.contains('@') { "Account" } else { &a.display_name })
                    } else {
                        a.email.as_deref().unwrap_or(&a.display_name)
                    };
                    let rem = a.windows.first().and_then(|w| w.remaining_percent).map(|r| format!(" · {r:.0}%")).unwrap_or_default();
                    let active_mark = if a.is_preferred || a.is_active { "✓ " } else { "" };
                    (a.id.clone(), format!("{active_mark}{display}{rem}"), a.is_preferred || a.is_active)
                })
                .collect();
            ProviderMenuEntry {
                provider_id: p.descriptor.id.clone(),
                label: p.descriptor.label.clone(),
                summary_line: format!("{}: {pool_str}", p.descriptor.label),
                can_refresh: p.descriptor.capabilities.contains(&ProviderCapability::RefreshQuota),
                can_pool_override: p.descriptor.capabilities.contains(&ProviderCapability::SetPoolOverride),
                can_select_local: p.descriptor.capabilities.contains(&ProviderCapability::SelectLocalAccount),
                preferred_account_id: p.preferred_account_id.clone(),
                accounts,
            }
        })
        .collect()
}

fn view(state: &State) -> View {
    let icon = if state.offline {
        "network-offline-symbolic"
    } else if state.critical > 0 {
        "dialog-warning-symbolic"
    } else if state.open > 0 {
        "mail-unread-symbolic"
    } else {
        "mail-read-symbolic"
    };
    let providers = provider_menu_entries(state);
    let mut tooltip = format!("Fleetix Hub: {} open", state.open);
    if !providers.is_empty() {
        let quota_parts: Vec<&str> = providers.iter().take(3).map(|p| p.summary_line.as_str()).collect();
        tooltip.push_str(" | ");
        tooltip.push_str(&quota_parts.join(" · "));
    }
    if state.providers_stale {
        tooltip.push_str(" | AI quotas stale");
    }
    let statuses = state.operation_status.iter().chain(state.refresh_statuses.values()).cloned().collect::<Vec<_>>();
    for status in &statuses {
        tooltip.push_str(" | ");
        tooltip.push_str(status);
    }
    View {
        icon,
        status: if state.open > 0 { ksni::Status::NeedsAttention } else { ksni::Status::Active },
        tooltip,
        menu: state.items.iter().map(|item| item.title.clone()).collect(),
        providers,
        providers_stale: state.providers_stale,
        operation_statuses: statuses,
    }
}

enum Action {
    Open(&'static str),
    RefreshProviders,
    RefreshProvider(String),
    UseProviderAccount { provider_id: String, account_id: Option<String>, pool_override: bool },
    AckAll,
    Quit,
}

struct HubTray {
    view: View,
    actions: mpsc::UnboundedSender<Action>,
}

fn entry(label: impl Into<String>, activate: impl Fn(&mut HubTray) + Send + Sync + 'static) -> MenuItem<HubTray> {
    StandardItem { label: label.into(), activate: Box::new(activate), ..Default::default() }.into()
}

impl Tray for HubTray {
    fn id(&self) -> String {
        "fleetix-hub-tray".into()
    }
    fn title(&self) -> String {
        "Fleetix Hub".into()
    }
    fn icon_name(&self) -> String {
        self.view.icon.into()
    }
    fn status(&self) -> ksni::Status {
        self.view.status
    }
    fn tool_tip(&self) -> ToolTip {
        ToolTip { title: self.view.tooltip.clone(), ..Default::default() }
    }
    fn activate(&mut self, _x: i32, _y: i32) {
        let _ = self.actions.send(Action::Open("notifications"));
    }
    fn menu(&self) -> Vec<MenuItem<Self>> {
        let mut menu = vec![
            entry("Open Fleetix Hub", |tray| {
                let _ = tray.actions.send(Action::Open("notifications"));
            }),
            entry("Open AI Usage", |tray| {
                let _ = tray.actions.send(Action::Open("providers"));
            }),
        ];
        if !self.view.providers.is_empty() {
            menu.push(MenuItem::Separator);
            for p in &self.view.providers {
                let mut sub = Vec::new();
                if p.can_refresh {
                    let provider_id = p.provider_id.clone();
                    sub.push(entry("Refresh quota", move |tray| {
                        let _ = tray.actions.send(Action::RefreshProvider(provider_id.clone()));
                    }));
                }
                if p.can_pool_override {
                    let pid = p.provider_id.clone();
                    let label = if p.preferred_account_id.is_none() { "✓ Automatic" } else { "Automatic" };
                    sub.push(entry(label, move |tray| {
                        let _ = tray.actions.send(Action::UseProviderAccount {
                            provider_id: pid.clone(),
                            account_id: None,
                            pool_override: true,
                        });
                    }));
                }
                for (aid, label, _) in &p.accounts {
                    if p.can_pool_override || p.can_select_local {
                        let pid = p.provider_id.clone();
                        let aid_c = aid.clone();
                        let use_pool = p.can_pool_override;
                        sub.push(entry(format!("Use {label}"), move |tray| {
                            let _ = tray.actions.send(Action::UseProviderAccount {
                                provider_id: pid.clone(),
                                account_id: Some(aid_c.clone()),
                                pool_override: use_pool,
                            });
                        }));
                    } else {
                        sub.push(StandardItem { label: label.clone(), enabled: false, ..Default::default() }.into());
                    }
                }
                menu.push(SubMenu { label: p.summary_line.clone(), submenu: sub, ..Default::default() }.into());
            }
            menu.push(entry("Refresh AI quotas", |tray| {
                let _ = tray.actions.send(Action::RefreshProviders);
            }));
        }
        if self.view.providers_stale {
            menu.push(StandardItem { label: "AI quotas stale".into(), enabled: false, ..Default::default() }.into());
        }
        for status in &self.view.operation_statuses {
            menu.push(StandardItem { label: status.clone(), enabled: false, ..Default::default() }.into());
        }
        menu.push(MenuItem::Separator);
        menu.extend(self.view.menu.iter().map(|title| {
            entry(title.clone(), |tray| {
                let _ = tray.actions.send(Action::Open("notifications"));
            })
        }));
        menu.push(MenuItem::Separator);
        menu.push(entry("Acknowledge all", |tray| {
            let _ = tray.actions.send(Action::AckAll);
        }));
        menu.push(entry("Quit", |tray| {
            let _ = tray.actions.send(Action::Quit);
        }));
        menu
    }
}

struct Notifier {
    proxy: NotificationsProxy<'static>,
}

impl Notifier {
    /// `None` without a session bus or a notification server: popups are
    /// best-effort, the icon still carries the state.
    async fn connect() -> Option<Self> {
        let connection = zbus::Connection::session().await.ok()?;
        NotificationsProxy::new(&connection).await.ok().map(|proxy| Self { proxy })
    }

    async fn popup(&self, popup: &Popup) {
        let mut hints: HashMap<String, Value<'static>> = HashMap::new();
        hints.insert("urgency".into(), Value::U8(if popup.critical { 2 } else { 1 }));
        let _ = self.proxy.notify("Fleetix Hub", 0, "", &popup.title, &escape_markup(&popup.body), &[], hints, -1).await;
    }
}

/// Notification servers with `body-markup` render a subset of HTML (links,
/// images) in the body. Bodies are untrusted text (agents, status feeds), so
/// they are escaped; a server without markup shows the entities instead.
fn escape_markup(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

// The freedesktop `Notify` signature is the specification itself: eight
// arguments that cannot be shortened, so the lint is silenced for this module.
#[allow(clippy::too_many_arguments)]
mod freedesktop {
    use super::*;

    #[zbus::proxy(
        interface = "org.freedesktop.Notifications",
        default_service = "org.freedesktop.Notifications",
        default_path = "/org/freedesktop/Notifications"
    )]
    pub trait Notifications {
        fn notify(
            &self,
            app_name: &str,
            replaces_id: u32,
            app_icon: &str,
            summary: &str,
            body: &str,
            actions: &[&str],
            hints: HashMap<String, Value<'static>>,
            expire_timeout: i32,
        ) -> zbus::Result<u32>;
    }
}

use freedesktop::NotificationsProxy;

struct Desktop {
    command: String,
    child: Option<tokio::process::Child>,
}

impl Desktop {
    async fn open(&mut self, workspace: &str) -> std::io::Result<()> {
        use std::io::ErrorKind;
        let runtime = std::env::var_os("XDG_RUNTIME_DIR")
            .ok_or_else(|| std::io::Error::new(ErrorKind::NotFound, "XDG_RUNTIME_DIR is not set; cannot activate the console"))?;
        let socket = std::path::PathBuf::from(runtime).join("fleetix-hub-console.sock");
        let existing = match connect_console(&socket).await? {
            Some(stream) => Some(stream),
            None => match self.child.as_mut() {
                Some(child) => {
                    if child.try_wait()?.is_none() {
                        Some(wait_for_console(child, &socket, CONSOLE_START_TIMEOUT).await?)
                    } else {
                        None
                    }
                }
                _ => None,
            },
        };
        if let Some(mut stream) = existing {
            tokio::time::timeout(Duration::from_secs(1), async {
                stream.write_all(workspace.as_bytes()).await?;
                stream.shutdown().await
            })
            .await??;
            return Ok(());
        }
        // A separate scope keeps the console alive across tray restarts.
        let child = tokio::process::Command::new("systemd-run")
            .args(["--user", "--scope", "--collect", "--quiet", "--unit=fleetix-hub-console", "--"])
            .arg(&self.command)
            .args(["--workspace", workspace])
            .spawn()?;
        let child = self.child.insert(child);
        wait_for_console(child, &socket, CONSOLE_START_TIMEOUT).await?;
        Ok(())
    }
}

async fn connect_console(socket: &std::path::Path) -> std::io::Result<Option<tokio::net::UnixStream>> {
    use std::io::ErrorKind;
    match tokio::net::UnixStream::connect(socket).await {
        Ok(stream) => Ok(Some(stream)),
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused) => Ok(None),
        Err(error) => Err(error),
    }
}

async fn wait_for_console(
    child: &mut tokio::process::Child,
    socket: &std::path::Path,
    deadline: Duration,
) -> std::io::Result<tokio::net::UnixStream> {
    tokio::select! {
        biased;
        result = child.wait() => Err(std::io::Error::other(format!("console launcher exited before activation: {}", result?))),
        ready = tokio::time::timeout(deadline, async {
            loop {
                if let Some(stream) = connect_console(socket).await? {
                    return Ok(stream);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }) => ready.map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "console activation socket did not become ready"))?,
    }
}

type ProviderSnapshot = (Result<Vec<ProviderSummary>, String>, Result<bool, String>);

async fn bounded<T, E: std::fmt::Display>(deadline: Duration, request: impl Future<Output = Result<T, E>>) -> Result<T, String> {
    match tokio::time::timeout(deadline, request).await {
        Ok(result) => result.map_err(|error| error.to_string()),
        Err(_) => Err(format!("no answer within {} s", deadline.as_secs())),
    }
}

fn apply_provider_snapshot(state: &mut State, started: tokio::time::Instant, (providers, mask): ProviderSnapshot) {
    state.providers_stale = providers.is_err();
    if let Ok(providers) = providers {
        state.providers = providers;
    }
    state.mask_emails =
        state.offline || state.providers_stale || state.settings_after.is_some_and(|after| started < after) || mask.unwrap_or(true);
}

fn set_feed_offline(state: &mut State, offline: bool) {
    if offline {
        state.mask_emails = true;
    } else if state.offline {
        state.settings_after = Some(tokio::time::Instant::now());
    }
    state.offline = offline;
}

enum Update {
    Providers(tokio::time::Instant, ProviderSnapshot),
    Operation(String),
    Refresh(u64, String, String),
}

async fn refresh_summaries(client: HubClient, mut requested: mpsc::Receiver<()>, updates: mpsc::Sender<Update>) {
    let mut tick = tokio::time::interval(Duration::from_secs(60));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            request = requested.recv() => if request.is_none() { break; }
        }
        let started = tokio::time::Instant::now();
        let (providers, settings) =
            tokio::join!(bounded(ACK_TIMEOUT, client.providers()), bounded(ACK_TIMEOUT, client.provider_settings()),);
        if updates.send(Update::Providers(started, (providers, settings.map(|s| s.mask_emails)))).await.is_err() {
            break;
        }
    }
}

fn refresh_targets<'a>(providers: &'a [ProviderSummary], selected: Option<&'a str>) -> impl Iterator<Item = &'a str> {
    providers.iter().filter_map(move |p| {
        let id = p.descriptor.id.as_str();
        (selected.is_none_or(|selected| selected == id) && p.descriptor.capabilities.contains(&ProviderCapability::RefreshQuota))
            .then_some(id)
    })
}

async fn watch_operation<F>(
    provider_id: &str,
    mut operation: ProviderOperation,
    timing: (Duration, Duration),
    mut poll: impl FnMut(uuid::Uuid) -> F,
    updates: &mpsc::Sender<Update>,
    report: impl Fn(String) -> Update,
) -> String
where
    F: Future<Output = Result<ProviderOperation, String>>,
{
    let id = operation.id;
    let (delay, deadline) = timing;
    let describe = |operation: &ProviderOperation| {
        let mut status = format!("{provider_id}: {:?} ({id})", operation.status);
        if let Some(error) = &operation.error {
            status.push_str(": ");
            status.push_str(error);
        }
        status
    };
    let mut last_error: Option<String> = None;
    let watched = tokio::time::timeout(deadline, async {
        let mut previous = None;
        loop {
            let mut status = describe(&operation);
            if matches!(
                operation.status,
                OperationStatus::Succeeded | OperationStatus::Failed | OperationStatus::Ambiguous | OperationStatus::Cancelled
            ) {
                return status;
            }
            if let Some(error) = &last_error {
                status.push_str(": cannot check status: ");
                status.push_str(error);
            }
            if previous.as_ref() != Some(&status) {
                if updates.send(report(status.clone())).await.is_err() {
                    return status;
                }
                previous = Some(status);
            }
            tokio::time::sleep(delay).await;
            match poll(id).await {
                Ok(next) => {
                    operation = next;
                    last_error = None;
                }
                Err(error) => last_error = Some(error),
            }
        }
    })
    .await;
    watched.unwrap_or_else(|_| {
        let status = describe(&operation);
        match last_error {
            Some(error) => format!("{status}: stopped waiting; last status lookup failed: {error}"),
            None => format!("{status}: stopped waiting"),
        }
    })
}

struct ProviderWorker {
    client: HubClient,
    updates: mpsc::Sender<Update>,
    refresh: mpsc::Sender<()>,
    slots: std::sync::Arc<Semaphore>,
}

impl ProviderWorker {
    fn submit(&self, provider_id: &str, body: SubmitOperationIn, generation: Option<u64>) -> bool {
        let Ok(slot) = self.slots.clone().try_acquire_owned() else { return false };
        let client = self.client.clone();
        let updates = self.updates.clone();
        let refresh = self.refresh.clone();
        let provider_id = provider_id.to_owned();
        tokio::spawn(async move {
            let report = |status| match generation {
                Some(generation) => Update::Refresh(generation, provider_id.clone(), status),
                None => Update::Operation(status),
            };
            let status = match bounded(ACK_TIMEOUT, client.submit_provider_operation(&provider_id, &body)).await {
                Ok(operation) => {
                    let status = watch_operation(
                        &provider_id,
                        operation,
                        (OPERATION_POLL, OPERATION_WATCH),
                        |id| bounded(ACK_TIMEOUT, client.provider_operation(id)),
                        &updates,
                        &report,
                    )
                    .await;
                    // Coalesce completion-triggered refreshes with any pending refresh.
                    let _ = refresh.try_send(());
                    status
                }
                Err(error) => format!("{provider_id}: submission failed: {error}"),
            };
            drop(slot);
            let _ = updates.send(report(status)).await;
        });
        true
    }
}

async fn fetch(client: &HubClient, after: Option<i64>, wait: u64) -> Result<NotificationPage, String> {
    // The feed must include closed rows (acknowledged, snoozed, resolved) or a
    // cached menu entry would never leave; the startup snapshot wants open rows.
    match tokio::time::timeout(FETCH_TIMEOUT, client.notifications(after, wait, after.is_some())).await {
        Ok(Ok(page)) => Ok(page),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err(format!("no answer within {} s", FETCH_TIMEOUT.as_secs())),
    }
}

async fn wait_for_feed<F: Future>(request: F, mut step: impl AsyncFnMut(Pin<&mut F>) -> Poll<Option<F::Output>>) -> Option<F::Output> {
    tokio::pin!(request);
    // Poll the same request and timeout through provider updates and menu actions.
    loop {
        if let Poll::Ready(result) = step(request.as_mut()).await {
            return result;
        }
    }
}

/// Handle one tray click; `true` means the daemon should exit.
fn act(action: Action, worker: &ProviderWorker, desktop: &mpsc::Sender<&'static str>, state: &mut State) -> bool {
    match action {
        Action::Open(workspace) => {
            if desktop.try_send(workspace).is_err() {
                set_operation_status(state, "Console activation already queued".into());
            }
        }
        refresh @ (Action::RefreshProviders | Action::RefreshProvider(_)) => {
            let selected = match &refresh {
                Action::RefreshProvider(id) => Some(id.as_str()),
                _ => None,
            };
            state.refresh_generation += 1;
            state.refresh_statuses.clear();
            let generation = state.refresh_generation;
            for id in refresh_targets(&state.providers, selected) {
                let body = SubmitOperationIn {
                    idempotency_key: format!("tray-refresh-{id}-{}", uuid::Uuid::new_v4()),
                    expected_revision: None,
                    target_account_id: None,
                    target_host: None,
                    target_user: None,
                    target_router_id: None,
                    command: ProviderCommand::Quota(QuotaCommand::RefreshQuota { account_id: None }),
                };
                if !worker.submit(id, body, Some(generation)) {
                    state.refresh_statuses.insert(id.into(), format!("{id}: too many pending operations; refresh not submitted"));
                }
            }
        }
        Action::UseProviderAccount { provider_id, account_id, pool_override } => {
            let provider = state.providers.iter().find(|p| p.descriptor.id == provider_id);
            let target = provider.and_then(|p| {
                account_id
                    .as_deref()
                    .and_then(|aid| p.accounts.iter().find(|a| a.id == aid))
                    .or_else(|| p.accounts.iter().find(|a| a.is_preferred))
                    .or_else(|| p.accounts.first())
            });
            let target_host = target.and_then(|a| a.host.clone());
            let target_user = target.and_then(|a| a.unix_user.clone());
            let command = if pool_override {
                ProviderCommand::Routing(RoutingCommand::SetPoolOverride { account_id: account_id.clone(), lane: None })
            } else if let Some(aid) = account_id.clone() {
                ProviderCommand::Account(AccountCommand::SelectLocalAccount {
                    account_id: aid,
                    host: target_host.clone(),
                    unix_user: target_user.clone(),
                })
            } else {
                return false;
            };
            let body = SubmitOperationIn {
                idempotency_key: format!("tray-use-{provider_id}-{}", uuid::Uuid::new_v4()),
                expected_revision: None,
                target_account_id: account_id,
                target_host,
                target_user,
                target_router_id: None,
                command,
            };
            if !worker.submit(&provider_id, body, None) {
                set_operation_status(state, "Too many pending provider operations; account selection was not submitted".into());
            }
        }
        // Nothing is applied here: the acknowledgement bumps `seq`, so the feed
        // reports the rows as closed and the in-flight poll wakes at once.
        Action::AckAll => {
            let client = worker.client.clone();
            tokio::spawn(async move {
                let all = AckNotificationsIn { ids: Vec::new(), all: true };
                if let Err(error) = bounded(ACK_TIMEOUT, client.ack_notifications(&all)).await {
                    eprintln!("fleetix-hub-tray: acknowledge all: {error}");
                }
            });
        }
        Action::Quit => return true,
    }
    false
}

fn set_operation_status(state: &mut State, status: String) {
    eprintln!("fleetix-hub-tray: {status}");
    state.operation_status = Some(status);
}

fn apply_update(state: &mut State, update: Update) {
    match update {
        Update::Providers(started, snapshot) => apply_provider_snapshot(state, started, snapshot),
        Update::Operation(status) => set_operation_status(state, status),
        Update::Refresh(generation, provider, status) if generation == state.refresh_generation => {
            eprintln!("fleetix-hub-tray: {status}");
            state.refresh_statuses.insert(provider, status);
        }
        Update::Refresh(..) => {}
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let client = HubClient::new(
        std::env::var("HUB_URL").context("set HUB_URL, e.g. http://127.0.0.1:8470")?,
        std::env::var("HUB_TOKEN").context("set HUB_TOKEN to a hub operator token")?,
    );
    let desktop_command = std::env::var("HUB_DESKTOP_COMMAND").unwrap_or_else(|_| "fleetix-hub-desktop".into());
    if std::env::var("HUB_REPORT_UNITS").as_deref() == Ok("1") {
        tokio::spawn(report_units(client.clone()));
    }
    let quiet = std::env::var("HUB_QUIET_WHILE_GAMING").as_deref() == Ok("1");
    let mut held = 0;
    let mut gaming_check = tokio::time::interval(Duration::from_secs(10));
    // The tick is only polled while popups are held; the default `Burst` would
    // replay every tick missed meanwhile and starve the feed.
    gaming_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let (sender, mut actions) = mpsc::unbounded_channel();
    let tray = HubTray { view: view(&State::default()), actions: sender };
    // COSMIC's status-area applet owns org.kde.StatusNotifierWatcher only while
    // it runs and the name is not D-Bus activatable, so a plain `spawn()` fails
    // whenever the tray starts before the shell (spike, 2026-11-15).
    let handle = tray.assume_sni_available(true).spawn().await.context("registering the status notifier item")?;
    let notifier = Notifier::connect().await;
    let (desktop, mut openings) = mpsc::channel(1);
    let mut state = State { mask_emails: true, ..State::default() };
    let (updates, mut incoming) = mpsc::channel(32);
    let (refresh, requested) = mpsc::channel(1);
    let desktop_updates = updates.clone();
    tokio::spawn(async move {
        let mut desktop = Desktop { command: desktop_command, child: None };
        while let Some(workspace) = openings.recv().await {
            if let Err(error) = desktop.open(workspace).await {
                let _ = desktop_updates.send(Update::Operation(format!("Cannot open the console: {error}"))).await;
            }
        }
    });
    tokio::spawn(refresh_summaries(client.clone(), requested, updates.clone()));
    let worker = ProviderWorker { client: client.clone(), updates, refresh, slots: Semaphore::new(MAX_ACTIVE_OPERATIONS).into() };
    let mut backoff = BACKOFF_START;
    let mut retry_at = tokio::time::Instant::now();

    loop {
        let snapshot = state.cursor.is_none();
        let wait = if snapshot { 0 } else { FEED_WAIT };
        let cursor = state.cursor;
        let request = async {
            tokio::time::sleep_until(retry_at).await;
            fetch(&client, cursor, wait).await
        };
        let Some(fetched) = wait_for_feed(request, async |page| {
            tokio::select! {
                page = page => Poll::Ready(Some(page)),
                Some(update) = incoming.recv() => {
                    apply_update(&mut state, update);
                    let _ = handle.update(|tray| tray.view = view(&state)).await;
                    Poll::Pending
                }
                Some(action) = actions.recv() => {
                    if act(action, &worker, &desktop, &mut state) {
                        return Poll::Ready(None);
                    }
                    let _ = handle.update(|tray| tray.view = view(&state)).await;
                    Poll::Pending
                }
                _ = gaming_check.tick(), if quiet && held > 0 => {
                    release_held(notifier.as_ref(), &mut held, gaming().await, 0).await;
                    Poll::Pending
                }
            }
        })
        .await
        else {
            break;
        };
        let page = match fetched {
            Ok(page) => page,
            Err(error) => {
                // Offline: no popup. The cursor is kept, so recovery resumes the
                // feed and announces what changed meanwhile; only daemon startup
                // takes the silent snapshot.
                set_feed_offline(&mut state, true);
                let _ = handle.update(|tray| tray.view = view(&state)).await;
                eprintln!("fleetix-hub-tray: {error}; retrying in {backoff}s");
                retry_at = tokio::time::Instant::now() + Duration::from_secs(backoff);
                backoff = (backoff * 2).min(BACKOFF_MAX);
                continue;
            }
        };
        backoff = BACKOFF_START;
        if state.offline {
            set_feed_offline(&mut state, false);
            let _ = worker.refresh.try_send(());
        }
        let (count, popups) = apply_feed(&mut state, page, snapshot);
        let _ = handle.update(|tray| tray.view = view(&state)).await;
        let active = quiet && (count > 0 || held > 0) && gaming().await;
        if quiet {
            release_held(notifier.as_ref(), &mut held, active, count).await;
        }
        if let Some(notifier) = &notifier {
            if active {
                continue;
            }
            for popup in &popups {
                notifier.popup(popup).await;
            }
        }
    }

    handle.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[tokio::test]
    async fn provider_updates_do_not_restart_a_hung_feed_deadline() {
        let mut updates = tokio::time::interval(Duration::from_millis(5));
        let mut state = State::default();
        let mut update_count = 0;
        let starts = std::cell::Cell::new(0);
        let request = async {
            starts.set(starts.get() + 1);
            tokio::time::timeout(Duration::from_millis(80), std::future::pending::<()>()).await
        };
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            wait_for_feed(request, async |page| {
                tokio::select! {
                    page = page => Poll::Ready(Some(page)),
                    _ = updates.tick() => {
                        apply_update(&mut state, Update::Providers(tokio::time::Instant::now(), (Ok(Vec::new()), Ok(false))));
                        update_count += 1;
                        Poll::Pending
                    }
                }
            }),
        )
        .await
        .expect("provider updates must not starve the original deadline")
        .unwrap();
        assert!(result.is_err());
        assert_eq!(starts.get(), 1);
        assert!(update_count > 1, "provider updates must be handled during the pending request");
    }

    #[test]
    fn parses_failed_unit_lines() {
        assert_eq!(
            failed_units("  foo.service loaded failed failed Foo\n● bar.timer loaded failed failed Bar\n\n"),
            vec!["foo.service", "bar.timer"]
        );
        assert!(failed_units("").is_empty());
    }

    #[test]
    fn failed_units_remain_for_one_hour_after_last_sighting() {
        let now = Instant::now();
        let mut last = HashMap::new();
        remember_failed(&mut last, vec!["foo.service"], now);
        remember_failed(&mut last, vec![], now + Duration::from_secs(3599));
        assert!(last.contains_key("foo.service"));
        remember_failed(&mut last, vec!["foo.service"], now + Duration::from_secs(3600));
        remember_failed(&mut last, vec![], now + Duration::from_secs(7199));
        assert!(last.contains_key("foo.service"));
        remember_failed(&mut last, vec![], now + Duration::from_secs(7200));
        assert!(last.is_empty());
    }

    #[test]
    fn quiet_mode_counts_notifications_and_summarizes_once() {
        let mut held = 0;
        assert_eq!(quiet_transition(&mut held, true, 4), None);
        assert_eq!(quiet_transition(&mut held, true, 2), None);
        assert_eq!(held, 6);
        assert_eq!(quiet_transition(&mut held, false, 0), Some(6));
        assert_eq!(quiet_transition(&mut held, false, 0), None);
    }

    fn note(id: u128, seq: i64, title: &str, severity: Severity, open: bool) -> Notification {
        Notification {
            id: Uuid::from_u128(id),
            seq,
            source: "test".into(),
            dedupe_key: format!("test:{id}"),
            severity,
            title: title.into(),
            body: String::new(),
            subject_type: None,
            subject_id: None,
            url: None,
            read_at: None,
            resolved_at: None,
            snoozed_until: None,
            created_at: Default::default(),
            updated_at: Default::default(),
            open,
        }
    }

    fn page(cursor: i64, open: i64, critical: i64, items: Vec<Notification>) -> NotificationPage {
        NotificationPage { items, cursor, open, warning: 0, critical }
    }

    fn apply(state: &mut State, page: NotificationPage) -> Vec<Popup> {
        apply_feed(state, page, false).1
    }

    #[test]
    fn startup_alerts_include_open_alerts_outside_the_snapshot_page() {
        for (warning, critical) in [(1, 0), (0, 1)] {
            let items = (2..=201).map(|seq| note(seq as u128, seq, "Info", Severity::Info, true)).collect();
            let page = NotificationPage { warning, ..page(201, 201, critical, items) };
            let (count, popups) = apply_feed(&mut State::default(), page, true);
            assert_eq!(count, 1);
            assert_eq!(popups.len(), 1);
            assert_eq!(popups[0].body, "1 recent open hub alerts");
            assert_eq!(popups[0].critical, critical > 0);
        }
    }

    #[test]
    fn view_offline_shows_the_offline_icon() {
        // The icon reports reachability; the status still follows the last known
        // open count, so an unreachable hub cannot hide pending attention.
        let shown = view(&State { offline: true, open: 3, critical: 1, ..Default::default() });
        assert_eq!(shown.icon, "network-offline-symbolic");
        assert_eq!(shown.status, ksni::Status::NeedsAttention);
        assert_eq!(shown.tooltip, "Fleetix Hub: 3 open");
        assert_eq!(view(&State { offline: true, ..Default::default() }).status, ksni::Status::Active);
    }

    #[test]
    fn view_without_open_rows_is_quiet() {
        let view = view(&State::default());
        assert_eq!(view.icon, "mail-read-symbolic");
        assert_eq!(view.status, ksni::Status::Active);
        assert_eq!(view.tooltip, "Fleetix Hub: 0 open");
        assert!(view.menu.is_empty());
    }

    #[test]
    fn view_with_open_rows_wants_attention() {
        let state = State { open: 2, ..Default::default() };
        let view = view(&state);
        assert_eq!(view.icon, "mail-unread-symbolic");
        assert_eq!(view.status, ksni::Status::NeedsAttention);
        assert_eq!(view.tooltip, "Fleetix Hub: 2 open");
    }

    #[test]
    fn view_with_critical_rows_warns() {
        let state = State { open: 2, critical: 1, ..Default::default() };
        let view = view(&state);
        assert_eq!(view.icon, "dialog-warning-symbolic");
        assert_eq!(view.status, ksni::Status::NeedsAttention);
    }

    #[test]
    fn apply_pops_a_reopened_row_once_and_drops_it_from_the_menu_when_acked() {
        let mut state = State::default();
        let row = note(1, 5, "Renewal due", Severity::Warning, true);

        assert_eq!(apply(&mut state, page(5, 1, 0, vec![row.clone()])).len(), 1);
        assert_eq!(view(&state).menu, vec!["Renewal due".to_string()]);

        // Acknowledged: the feed returns the same row with `open == false`.
        let mut acked = row.clone();
        acked.open = false;
        acked.read_at = Some(Default::default());
        assert!(apply(&mut state, page(6, 0, 0, vec![acked])).is_empty());
        assert!(view(&state).menu.is_empty());
        assert_eq!(state.cursor, Some(6));

        // Reopened by its producer: exactly one popup, back in the menu.
        let mut reopened = row.clone();
        reopened.seq = 7;
        assert_eq!(apply(&mut state, page(7, 1, 0, vec![reopened])).len(), 1);
        assert_eq!(view(&state).menu, vec!["Renewal due".to_string()]);
    }

    #[test]
    fn apply_summarises_more_than_three_new_rows() {
        let mut state = State::default();
        let items = (0..4).map(|i| note(i, i as i64 + 1, &format!("row {i}"), Severity::Warning, true)).collect();
        let popups = apply(&mut state, page(4, 4, 0, items));
        assert_eq!(popups.len(), 1);
        assert_eq!(popups[0].body, "4 new hub notifications");
        assert!(!popups[0].critical);
        assert_eq!(view(&state).menu.len(), 4);
    }

    #[test]
    fn info_stays_in_the_menu_without_counting_towards_toasts() {
        let mut state = State::default();
        let mut items: Vec<_> = (0..4).map(|i| note(i, i as i64 + 1, &format!("info {i}"), Severity::Info, true)).collect();
        assert!(apply(&mut state, page(4, 4, 0, items.clone())).is_empty());
        assert_eq!(view(&state).menu.len(), 4);
        items.push(note(4, 5, "Warning", Severity::Warning, true));
        items.push(note(5, 6, "Critical", Severity::Critical, true));
        let popups = apply(&mut state, page(6, 6, 1, items));
        assert_eq!(popups.iter().map(|p| (p.title.as_str(), p.critical)).collect::<Vec<_>>(), [("Warning", false), ("Critical", true)]);
        assert_eq!(state.open, 6);
        assert_eq!(view(&state).menu.len(), 5);
    }

    #[test]
    fn apply_keeps_the_newest_five_titles_newest_first() {
        let mut state = State::default();
        let items = (0..7).map(|i| note(i, i as i64 + 1, &format!("row {i}"), Severity::Info, true)).collect();
        apply(&mut state, page(7, 7, 0, items));
        let menu = view(&state).menu;
        assert_eq!(menu.len(), MENU_ROWS);
        assert_eq!(menu[0], "row 6");
        assert_eq!(menu[4], "row 2");
    }

    #[test]
    fn unit_keys_fit_the_member_namespace_and_stay_distinct() {
        let long = format!("{}.service", "a".repeat(200));
        let key = unit_key("murph", &long);
        assert!(format!("member:dejana:{key}").len() <= 128, "{key}");
        assert_ne!(unit_key("murph", "foo@bar.service"), unit_key("murph", "foo-bar.service"));
        assert_ne!(unit_key("murph", "x.service"), unit_key("starlord", "x.service"));
        assert_eq!(unit_key("murph", "x.service"), unit_key("murph", "x.service"));
    }

    fn provider(id: &str, can_refresh: bool) -> ProviderSummary {
        ProviderSummary {
            descriptor: contracts::providers::ProviderDescriptor {
                inference: Default::default(),
                id: id.into(),
                label: id.into(),
                family: id.into(),
                mode: contracts::AdapterMode::Fixture,
                verification: contracts::Verification::FixtureTested,
                evidence_kinds: Default::default(),
                capabilities: can_refresh.then_some(ProviderCapability::RefreshQuota).into_iter().collect(),
                router_id: None,
                health: Default::default(),
                status_message: None,
                last_observed_at: None,
            },
            account_count: 0,
            enabled_accounts: 0,
            active_account_id: None,
            preferred_account_id: None,
            requested_preferred_by_lane: Default::default(),
            applied_preferred_by_lane: Default::default(),
            last_used_by_lane: Default::default(),
            next_pick_account_id: None,
            pools: Vec::new(),
            accounts: Vec::new(),
            routed_account_ids: None,
        }
    }

    #[test]
    fn provider_and_global_refresh_dispatch_different_targets() {
        let state = State {
            providers: vec![provider("claude", true), provider("openai", true), provider("readonly", false)],
            ..Default::default()
        };
        let (actions, mut received) = mpsc::unbounded_channel();
        let mut tray = HubTray { view: view(&state), actions };
        let menu = tray.menu();
        let claude = menu
            .iter()
            .find_map(|item| match item {
                MenuItem::SubMenu(item) if item.label.starts_with("claude:") => Some(item),
                _ => None,
            })
            .unwrap();
        let MenuItem::Standard(refresh) = &claude.submenu[0] else { panic!("missing provider refresh") };
        (refresh.activate)(&mut tray);
        let Action::RefreshProvider(id) = received.try_recv().unwrap() else { panic!("unexpected provider refresh action") };
        assert_eq!(refresh_targets(&state.providers, Some(&id)).collect::<Vec<_>>(), ["claude"]);

        let global = menu
            .iter()
            .find_map(|item| match item {
                MenuItem::Standard(item) if item.label == "Refresh AI quotas" => Some(item),
                _ => None,
            })
            .unwrap();
        (global.activate)(&mut tray);
        assert!(matches!(received.try_recv().unwrap(), Action::RefreshProviders));
        assert_eq!(refresh_targets(&state.providers, None).collect::<Vec<_>>(), ["claude", "openai"]);
    }

    #[test]
    fn provider_failure_keeps_last_good_summary_and_masks_until_recovery() {
        let mut state = State::default();
        apply_provider_snapshot(&mut state, tokio::time::Instant::now(), (Ok(vec![provider("claude", true)]), Ok(false)));
        assert!(!state.mask_emails);
        apply_provider_snapshot(&mut state, tokio::time::Instant::now(), (Err("connection refused".into()), Ok(false)));
        let stale = view(&state);
        assert_eq!(stale.providers[0].provider_id, "claude");
        assert!(stale.tooltip.contains("AI quotas stale"));
        assert!(state.mask_emails);
        apply_provider_snapshot(&mut state, tokio::time::Instant::now(), (Ok(vec![provider("openai", true)]), Err("no settings".into())));
        assert!(!state.providers_stale);
        assert!(state.mask_emails);
        assert_eq!(state.providers[0].descriptor.id, "openai");
    }

    #[test]
    fn feed_disconnect_masks_until_a_new_settings_request_succeeds_after_reconnect() {
        let mut state = State::default();
        let old_request = tokio::time::Instant::now() - Duration::from_secs(1);
        let snapshot = || (Ok(vec![provider("claude", true)]), Ok(false));
        apply_provider_snapshot(&mut state, old_request, snapshot());
        assert!(!state.mask_emails);
        set_feed_offline(&mut state, true);
        assert!(state.mask_emails);
        apply_provider_snapshot(&mut state, tokio::time::Instant::now(), snapshot());
        assert!(state.mask_emails);
        set_feed_offline(&mut state, false);
        apply_provider_snapshot(&mut state, old_request, snapshot());
        assert!(state.mask_emails);
        apply_provider_snapshot(&mut state, tokio::time::Instant::now(), snapshot());
        assert!(!state.mask_emails);
    }

    #[test]
    fn refresh_failure_stays_visible_when_another_provider_succeeds() {
        let mut state = State { refresh_generation: 2, ..Default::default() };
        apply_update(&mut state, Update::Refresh(2, "claude".into(), "claude: Failed".into()));
        apply_update(&mut state, Update::Refresh(2, "openai".into(), "openai: Succeeded".into()));
        apply_update(&mut state, Update::Refresh(1, "claude".into(), "claude: old status".into()));
        assert_eq!(view(&state).operation_statuses, ["claude: Failed", "openai: Succeeded"]);
    }

    #[tokio::test]
    async fn early_launcher_exit_reports_failure_without_an_activation_socket() {
        let socket = std::env::temp_dir().join(format!("nonexistent-console-{}.sock", Uuid::new_v4()));
        for code in [0, 17] {
            let mut child = tokio::process::Command::new("sh").args(["-c", &format!("exit {code}")]).spawn().unwrap();
            let error = wait_for_console(&mut child, &socket, Duration::from_secs(2)).await.unwrap_err();
            assert!(error.to_string().contains(&format!("exited before activation: exit status: {code}")), "{error}");
        }
    }

    #[tokio::test]
    async fn request_errors_and_timeouts_remain_distinguishable() {
        let http = bounded(ACK_TIMEOUT, async { Err::<(), _>("HTTP 403: operator required") }).await;
        assert_eq!(http.unwrap_err(), "HTTP 403: operator required");
        let timeout = bounded(Duration::ZERO, std::future::pending::<Result<(), String>>()).await;
        assert_eq!(timeout.unwrap_err(), "no answer within 0 s");
    }

    fn pending_operation() -> ProviderOperation {
        ProviderOperation {
            id: Uuid::new_v4(),
            provider_id: "claude".into(),
            actor: "member".into(),
            idempotency_key: "test".into(),
            command_kind: "quota.refresh_quota".into(),
            command: ProviderCommand::Quota(QuotaCommand::RefreshQuota { account_id: None }),
            target_account_id: None,
            target_host: None,
            target_user: None,
            target_router_id: None,
            expected_revision: None,
            status: OperationStatus::Pending,
            receipt: None,
            error: None,
            created_at: Default::default(),
            updated_at: Default::default(),
        }
    }

    #[tokio::test]
    async fn operation_watch_times_out_with_the_last_known_state_and_id() {
        for lookup_fails in [false, true] {
            let pending = pending_operation();
            let id = pending.id;
            let (updates, _incoming) = mpsc::channel(8);
            let status = watch_operation(
                "claude",
                pending.clone(),
                (Duration::ZERO, Duration::from_millis(20)),
                |_| {
                    let pending = pending.clone();
                    async move { if lookup_fails { Err("collector offline".into()) } else { Ok(pending) } }
                },
                &updates,
                Update::Operation,
            )
            .await;
            assert!(status.contains("Pending") && status.contains(&id.to_string()) && status.contains("stopped waiting"), "{status}");
        }
    }

    #[tokio::test]
    async fn background_poll_tracks_the_accepted_id_through_failures_to_terminal_state() {
        let pending = pending_operation();
        let id = pending.id;
        let terminal = ProviderOperation { status: OperationStatus::Failed, error: Some("upstream rejected".into()), ..pending.clone() };
        let (updates, mut incoming) = mpsc::channel(1);
        let (ready, release) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let mut first = true;
            let mut terminal = Some((terminal, release));
            watch_operation(
                "claude",
                pending,
                (Duration::ZERO, OPERATION_WATCH),
                |polled| {
                    assert_eq!(polled, id);
                    let completion =
                        if std::mem::take(&mut first) { None } else { Some(terminal.take().expect("polled after terminal state")) };
                    async move {
                        let Some((operation, mut release)) = completion else { return Err("HTTP 502".into()) };
                        release.recv().await.unwrap();
                        Ok(operation)
                    }
                },
                &updates,
                Update::Operation,
            )
            .await
        });
        for expected in ["Pending", "HTTP 502"] {
            let Some(Update::Operation(message)) = incoming.recv().await else { panic!("missing poll update") };
            assert!(message.contains(expected) && message.contains(&id.to_string()), "{message}");
        }
        assert!(!task.is_finished());
        ready.send(()).await.unwrap();
        let message = task.await.unwrap();
        assert!(message.contains("Failed") && message.contains("upstream rejected"));
    }
}
