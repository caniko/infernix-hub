use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use anyhow::{Result, ensure};
use chrono::{DateTime, Local, TimeDelta, Timelike, Utc};
use contracts::providers::{
    QuotaObservationState, QuotaWindow, QuotaWindowKind, ResetCadence, RollingScopeStatus, RollingWindowStarterConfig, RollingWindowStatus,
};
use serde::Serialize;

use crate::{
    google_quota_scope,
    pool::{Account, Lane, bounded_identifier, model_cooldown_scope, quota_window_active},
};

pub(crate) const GOOGLE_SCOPES: [&str; 3] = ["gemini", "gemini-argon", "3p"];
pub(crate) const DEFAULT_SCOPE: &str = "default";

pub(crate) fn scopes(lane: Lane) -> &'static [&'static str] {
    match lane {
        Lane::Google => &GOOGLE_SCOPES,
        Lane::Claude | Lane::Codex => &[DEFAULT_SCOPE],
        Lane::Go => &[],
    }
}

pub(crate) fn supports_synthetic(lane: Lane) -> bool {
    matches!(lane, Lane::Claude | Lane::Google)
}

pub(crate) fn validate(config: &RollingWindowStarterConfig) -> Result<()> {
    let lane_supported = |name| Lane::parse(name).is_some_and(|lane| !scopes(lane).is_empty());
    let scope_supported = |scope: &str| scope == DEFAULT_SCOPE || GOOGLE_SCOPES.contains(&scope);
    ensure!(config.lanes.iter().all(|lane| lane_supported(lane)), "unsupported rolling starter lane");
    ensure!(
        config.provider_id.as_deref().is_none_or(|name| lane_supported(name) || name == Lane::Codex.family()),
        "unsupported rolling starter provider"
    );
    ensure!(config.scopes.iter().all(|scope| scope_supported(scope)), "unsupported rolling starter scope");
    ensure!(config.model_id.as_deref().is_none_or(bounded_identifier), "invalid rolling starter model");
    ensure!(
        config.scope_models.iter().all(|(scope, model)| scope_supported(scope)
            && bounded_identifier(model)
            && (scope == DEFAULT_SCOPE || model_cooldown_scope(Lane::Google, model).as_ref() == Some(scope))),
        "invalid rolling starter scope model"
    );
    ensure!(
        matches!((config.active_hours_start, config.active_hours_end), (None, None) | (Some(0..=23), Some(0..=23))),
        "invalid rolling starter active hours"
    );
    Ok(())
}

pub(crate) fn active_hours(config: &RollingWindowStarterConfig, now: DateTime<Utc>) -> bool {
    let (Some(start), Some(end)) = (config.active_hours_start, config.active_hours_end) else { return true };
    let hour = now.with_timezone(&Local).hour();
    let (start, end) = (u32::from(start), u32::from(end));
    if start < end { (start..end).contains(&hour) } else { hour >= start || hour < end }
}

pub(crate) fn configured(config: &RollingWindowStarterConfig, lane: Lane, scope: &str) -> bool {
    scopes(lane).contains(&scope)
        && config.provider_id.as_deref().is_none_or(|name| Lane::parse(name) == Some(lane) || lane.family() == name)
        && (config.lanes.is_empty() || config.lanes.iter().any(|name| Lane::parse(name) == Some(lane)))
        && (config.scopes.is_empty() || config.scopes.iter().any(|name| name == scope))
}

fn rolling_window(lane: Lane, scope: &str, window: &QuotaWindow) -> bool {
    (window.cadence == ResetCadence::RollingOnUse || (lane == Lane::Codex && window.kind == QuotaWindowKind::Session))
        && if lane == Lane::Google {
            google_quota_scope(window).as_deref() == Some(scope)
        } else {
            crate::pool::window_effective_scope(window).is_none()
        }
}

fn running(account: &Account, scope: &str, now: DateTime<Utc>) -> bool {
    account.windows.iter().any(|w| rolling_window(account.lane, scope, w) && w.resets_at.is_some_and(|at| at > now))
}

fn untouched(account: &Account, scope: &str, now: DateTime<Utc>) -> bool {
    account.windows.iter().any(|w| {
        rolling_window(account.lane, scope, w)
            && w.observation_state == QuotaObservationState::Measured
            && !w.stale
            && w.resets_at.is_none()
            && quota_window_active(account.lane, w, now)
            && w.remaining_percent.map_or_else(|| w.used_percent.is_some_and(|used| used <= 0.0), |remaining| remaining >= 100.0)
    })
}

pub(crate) fn model<'a>(
    config: &'a RollingWindowStarterConfig,
    account: &'a Account,
    peers: impl Iterator<Item = &'a Account>,
    scope: &str,
    requested: Option<&'a str>,
    now: DateTime<Utc>,
) -> Option<&'a str> {
    let valid_model = |model: &str| {
        bounded_identifier(model) && (account.lane != Lane::Google || model_cooldown_scope(account.lane, model).as_deref() == Some(scope))
    };
    let supported = |model: &str| valid_model(model) && (account.models.is_empty() || account.models.iter().any(|known| known == model));
    if let Some(model) = requested {
        return supported(model).then_some(model);
    }
    let eligible = |model: &str| valid_model(model) && account.eligible(now, model);
    let lightness = |model: &&'a str| {
        let rank = if model.contains("lite") || model.contains("haiku") || model.contains("nano") {
            0
        } else if model.contains("flash") || model.contains("mini") || model.contains("low") {
            1
        } else if model.contains("opus") || model.contains("high") || model.contains("pro") {
            3
        } else {
            2
        };
        (rank, *model)
    };
    config
        .scope_models
        .get(scope)
        .map(String::as_str)
        .into_iter()
        .chain(config.model_id.as_deref())
        .find(|model| eligible(model))
        .or_else(|| account.models.iter().map(String::as_str).filter(|model| eligible(model)).min_by_key(lightness))
        .or_else(|| {
            if !account.models.is_empty() {
                return None;
            }
            peers
                .filter(|peer| !peer.disabled && peer.lane == account.lane && peer.id != account.id)
                .flat_map(|peer| peer.models.iter().map(String::as_str))
                .filter(|model| eligible(model))
                .min_by_key(lightness)
                .or(match (account.lane, scope) {
                    (Lane::Google, "gemini") => Some("gemini-3.1-flash-lite"),
                    (Lane::Google, "gemini-argon") => Some("gemini-4-argon-low"),
                    (Lane::Google, "3p") => Some("claude-sonnet-4-6"),
                    (Lane::Claude, DEFAULT_SCOPE) => Some("claude-haiku-4-5-20251001"),
                    _ => None,
                }
                .filter(|model| eligible(model)))
        })
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TouchMethod {
    Live,
    Synthetic,
}

#[derive(Default, Serialize)]
pub(crate) struct TouchStatus {
    first_untouched_seen_at: Option<DateTime<Utc>>,
    touch_in_flight: bool,
    last_method: Option<TouchMethod>,
    last_success_at: Option<DateTime<Utc>>,
    backoff_until: Option<DateTime<Utc>>,
    #[serde(skip)]
    touched_while_untouched: bool,
}

type RouteKey = Option<(Option<String>, Option<String>)>;

fn route_key(account: &Account) -> RouteKey {
    (account.lane == Lane::Google).then(|| (account.project.clone(), account.base.as_ref().map(|url| url.as_str().to_owned())))
}

#[derive(Default)]
struct State {
    entries: BTreeMap<(String, RouteKey, &'static str), Arc<Mutex<TouchStatus>>>,
    last_synthetic_at: Option<DateTime<Utc>>,
}

#[derive(Default)]
pub(crate) struct Touches(Mutex<State>);

impl Touches {
    fn observed_locked(state: &mut State, account: &Account, scope: &'static str, now: DateTime<Utc>) -> Option<Arc<Mutex<TouchStatus>>> {
        let untouched = untouched(account, scope, now);
        let key = (account.id.clone(), route_key(account), scope);
        let entry = if untouched { state.entries.entry(key).or_default() } else { state.entries.get_mut(&key)? };
        let mut status = entry.lock().unwrap_or_else(|e| e.into_inner());
        if untouched {
            status.first_untouched_seen_at.get_or_insert(now);
        } else {
            status.first_untouched_seen_at = None;
            // Stale or temporarily missing evidence cannot establish a new rolling cycle.
            if running(account, scope, now) {
                status.touched_while_untouched = false;
            }
        }
        Some(entry.clone())
    }

    pub(crate) fn observe(&self, account: &Account, now: DateTime<Utc>) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        for &scope in scopes(account.lane) {
            Self::observed_locked(&mut state, account, scope, now);
        }
    }

    pub(crate) fn forget(&self, id: &str) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).entries.retain(|(account, _, _), _| account != id);
    }

    pub(crate) fn view(&self, accounts: &BTreeMap<String, Account>) -> serde_json::Value {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state
            .entries
            .iter()
            .filter(|((id, route, _), _)| accounts.get(id).is_some_and(|account| route_key(account) == *route))
            .map(|((id, _, scope), entry)| {
                let status = entry.lock().unwrap_or_else(|e| e.into_inner());
                serde_json::json!({"account_id":id,"scope":scope,"status":&*status})
            })
            .collect::<Vec<_>>()
            .into()
    }

    pub(crate) fn account_status(
        &self,
        account: &Account,
        config: &RollingWindowStarterConfig,
        now: DateTime<Utc>,
    ) -> Option<RollingWindowStatus> {
        if account.api_key || scopes(account.lane).is_empty() {
            return None;
        }
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let route = route_key(account);
        let entries = scopes(account.lane)
            .iter()
            .map(|&scope| {
                let status = state
                    .entries
                    .get(&(account.id.clone(), route.clone(), scope))
                    .map(|entry| entry.lock().unwrap_or_else(|e| e.into_inner()));
                let resets_at = account
                    .windows
                    .iter()
                    .filter(|w| rolling_window(account.lane, scope, w))
                    .filter_map(|w| w.resets_at)
                    .filter(|at| *at > now)
                    .min();
                (
                    scope.to_owned(),
                    RollingScopeStatus {
                        enabled: !account.disabled && config.enabled && configured(config, account.lane, scope),
                        resets_at,
                        first_untouched_seen_at: status.as_ref().and_then(|s| s.first_untouched_seen_at),
                        touch_in_flight: status.as_ref().is_some_and(|s| s.touch_in_flight),
                        last_started_at: status.as_ref().and_then(|s| s.last_success_at),
                        backoff_until: status.as_ref().and_then(|s| s.backoff_until).filter(|at| *at > now),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let last_started_at = entries.values().filter_map(|s| s.last_started_at).max();
        Some(RollingWindowStatus {
            enabled: entries.values().any(|s| s.enabled),
            active_window_started_at: entries.values().filter(|s| s.resets_at.is_some()).filter_map(|s| s.last_started_at).max(),
            last_started_at,
            scopes: entries,
            ..Default::default()
        })
    }

    pub(crate) fn reserve(
        &self,
        account: &Account,
        scope: &'static str,
        method: TouchMethod,
        grace: Option<TimeDelta>,
        config: &RollingWindowStarterConfig,
        now: DateTime<Utc>,
    ) -> Option<TouchGuard> {
        if account.disabled
            || account.api_key
            || account.quarantined(now)
            || account.touch_cooled_down(scope, now)
            || (grace.is_none() && running(account, scope, now) && !untouched(account, scope, now))
        {
            return None;
        }
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let entry = if let Some(entry) = Self::observed_locked(&mut state, account, scope, now) {
            entry
        } else if grace.is_none() {
            state.entries.entry((account.id.clone(), route_key(account), scope)).or_default().clone()
        } else {
            return None;
        };
        let mut status = entry.lock().unwrap_or_else(|e| e.into_inner());
        if status.touch_in_flight
            || status.backoff_until.is_some_and(|at| at > now)
            || grace.is_some_and(|grace| status.touched_while_untouched || status.first_untouched_seen_at.is_none_or(|at| now - at < grace))
        {
            return None;
        }
        if matches!(method, TouchMethod::Synthetic) && grace.is_some() {
            if state.last_synthetic_at.is_some_and(|at| now - at < TimeDelta::minutes(i64::from(config.stagger_mins))) {
                return None;
            }
            state.last_synthetic_at = Some(now);
        }
        status.touch_in_flight = true;
        drop(status);
        Some(TouchGuard { entry, method, backoff: TimeDelta::minutes(i64::from(config.failure_backoff_mins)), completed: false })
    }
}

pub(crate) struct TouchGuard {
    entry: Arc<Mutex<TouchStatus>>,
    method: TouchMethod,
    backoff: TimeDelta,
    completed: bool,
}

impl TouchGuard {
    pub(crate) fn succeed(mut self) {
        let mut status = self.entry.lock().unwrap_or_else(|e| e.into_inner());
        status.touch_in_flight = false;
        status.last_method = Some(self.method);
        status.last_success_at = Some(Utc::now());
        status.touched_while_untouched = true;
        status.backoff_until = None;
        self.completed = true;
    }
}

impl Drop for TouchGuard {
    fn drop(&mut self) {
        if !self.completed {
            let mut status = self.entry.lock().unwrap_or_else(|e| e.into_inner());
            status.touch_in_flight = false;
            status.last_method = Some(self.method);
            status.backoff_until = Some(Utc::now() + self.backoff);
        }
    }
}
