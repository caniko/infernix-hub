use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use contracts::recovery::*;
use sqlx::PgConnection;

use crate::{DResult, invalid};

type WindowRow = (String, bool, f64, Option<DateTime<Utc>>, DateTime<Utc>, bool);

pub(super) struct Policy {
    pub id: &'static str,
    pub short: &'static str,
    pub weekly: &'static str,
}

pub(super) const POLICIES: &[Policy] = &[Policy { id: "antigravity", short: "gemini-5h", weekly: "gemini-weekly" }];

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
pub(super) struct Sample {
    measured: Measurement,
    at: DateTime<Utc>,
    stale: bool,
}

#[derive(sqlx::FromRow)]
pub(super) struct Account {
    pub id: String,
    pub login: String,
    owner: Option<String>,
    enabled: bool,
    ambiguous: bool,
    active: bool,
    cooldown_until: Option<DateTime<Utc>>,
    exhausted_at: Option<DateTime<Utc>>,
    tier_multiplier: Option<f64>,
    pub suspended: bool,
    pub newly_suspended: bool,
    pub expired_at: Option<DateTime<Utc>>,
    #[sqlx(skip)]
    windows: [Option<Sample>; 2],
}

impl Account {
    fn observe(&mut self, slot: usize, sample: Sample) {
        if self.windows[slot].is_none_or(|old| sample.at > old.at) {
            self.windows[slot] = Some(sample);
        }
    }

    pub fn quota(&self, now: DateTime<Utc>) -> QuotaState {
        let mut available = 0;
        let mut stale = false;
        for s in self.windows.iter().flatten() {
            let reset = s.measured.reset_time;
            if reset.is_some_and(|t| t <= now) {
                stale = true;
            } else if s.measured.remaining_fraction == 0.0 {
                // A zero without a reset cannot turn into usable quota just by aging.
                return QuotaState::Exhausted;
            } else if s.stale || now - s.at >= Duration::hours(1) || s.at > now + Duration::minutes(1) {
                stale = true;
            } else if reset.is_some() && (0.0..=1.0).contains(&s.measured.remaining_fraction) {
                available += 1;
            }
        }
        match (available, stale) {
            (2, _) => QuotaState::Available,
            (_, true) => QuotaState::Stale,
            _ => QuotaState::Unknown,
        }
    }

    pub fn usable(&self) -> bool {
        self.enabled
            && !self.ambiguous
            && !self.suspended
            && (valid_email(&self.login) || (valid_native_name(&self.login) && !self.login.ends_with(".json")))
    }

    pub fn owned_by(&self, user: &str) -> bool {
        self.owner.as_deref().is_none_or(|owner| owner == user)
    }

    pub fn snapshot(&self) -> QuotaSnapshot {
        let [short, weekly] = self.windows;
        QuotaSnapshot {
            remaining_5h_percent: short.map(|s| s.measured.remaining_fraction * 100.),
            weekly_remaining_percent: weekly.map(|s| s.measured.remaining_fraction * 100.),
            weekly_reset_at: weekly.and_then(|s| s.measured.reset_time),
        }
    }

    pub fn next_reset(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.windows.iter().flatten().filter_map(|s| s.measured.reset_time).filter(|at| *at > now).min()
    }

    fn exhausted_resets(&self, now: DateTime<Utc>) -> impl Iterator<Item = DateTime<Utc>> {
        self.windows
            .iter()
            .flatten()
            .filter(|s| s.measured.remaining_fraction == 0.0)
            .filter_map(|s| s.measured.reset_time)
            .filter(move |t| *t > now)
    }
}

#[derive(serde::Deserialize)]
pub(super) struct Station {
    pub host: String,
    pub unix_user: String,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub reachable: bool,
    pub keyring_state: Keyring,
    pub auth_state: AuthState,
    pub last_known_account: Option<String>,
    pub last_verified_at: Option<DateTime<Utc>>,
    quota: BTreeMap<String, BTreeMap<String, Sample>>,
}

pub(super) fn samples(p: &Presence) -> DResult<BTreeMap<&'static str, Sample>> {
    let policy = super::policy(&p.provider_id)?;
    let mut samples = BTreeMap::new();
    if let Some(q) = p.neon_quota {
        for (key, window) in [(policy.short, q.gemini_5h), (policy.weekly, q.gemini_weekly)] {
            if let Some(measured) = window {
                samples.insert(key, Sample { measured, at: p.observed_at, stale: false });
            }
        }
    }
    Ok(samples)
}

impl Station {
    pub fn gap(&self, now: DateTime<Utc>) -> Option<CoverageGap> {
        let reason = match self.last_seen_at {
            None => "missing_presence",
            Some(_) if !self.reachable => "offline_host",
            Some(at) if now - at >= Duration::minutes(5) => "stale_presence",
            _ => return None,
        };
        Some(CoverageGap {
            host: self.host.clone(),
            unix_user: self.unix_user.clone(),
            last_known_account: self.last_known_account.clone(),
            last_seen_at: self.last_seen_at,
            reason: reason.into(),
        })
    }

    pub fn matches(&self, task: &RecoveryTask) -> bool {
        self.host == task.host && self.unix_user == task.unix_user
    }

    pub fn auth(&self, account: &Account) -> AuthState {
        if account.suspended {
            AuthState::Suspended
        } else if account.ambiguous {
            AuthState::Ambiguous
        } else if account.expired_at.is_some_and(|at| self.last_seen_at.is_none_or(|seen| at > seen)) {
            AuthState::Expired
        } else {
            self.auth_state
        }
    }
}

pub(super) struct Pool {
    pub accounts: BTreeMap<String, Account>,
    pub stations: Vec<Station>,
}

impl Pool {
    pub async fn load(db: &mut PgConnection, policy: &Policy) -> DResult<Self> {
        let accounts: Vec<Account> = sqlx::query_as(
            "with restriction as (
                select distinct on (account_id) account_id, event_type, occurred_at from provider_recovery_events
                where provider_id = $1 and task_id is null and event_type in ('account_suspended','suspension_cleared') order by account_id, event_id desc
             ) select a.id, coalesce(i.email, a.email, a.source_account_id) as login, a.unix_user as owner, a.tier_multiplier,
                 a.enabled and coalesce(a.error_kind not in ('permission_denied','verification_required','billing_required'),true) as enabled,
                 count(*) over (partition by lower(coalesce(i.email, a.email, a.source_account_id))) > 1 as ambiguous,
                 a.is_active as active, coalesce(r.event_type = 'account_suspended',false) as suspended,
                 a.cooldown_until, case when a.error_kind = 'quota_exhausted' then a.error_at end as exhausted_at,
                 coalesce(a.error_kind = 'account_suspended' and (r.event_type is null or a.error_at > r.occurred_at),false) as newly_suspended,
                 case when a.error_kind = 'auth_expired' then a.error_at end as expired_at
             from model_accounts a left join restriction r on r.account_id = a.id
             left join provider_recovery_identities i on i.provider_id = a.provider_id and i.account_id = a.id
                and i.host = a.host and i.unix_user = a.unix_user and i.credential_fingerprint is not distinct from a.credential_fingerprint
             where a.provider_id = $1",
        ).bind(policy.id).fetch_all(&mut *db).await?;
        let mut accounts: BTreeMap<_, _> = accounts.into_iter().map(|a| (a.id.clone(), a)).collect();
        let rows: Vec<serde_json::Value> = sqlx::query_scalar(
            "with known as (
               select host, unix_user from model_source_grants where (provider_ids in ('[]','[\"*\"]') or provider_ids ? $1)
                 and (evidence_kinds in ('[]','[\"*\"]') or evidence_kinds ? 'account_presence')
               union select host, unix_user from provider_account_presence where provider_id = $1
               union select host, unix_user from model_accounts where provider_id = $1 and is_active and host is not null and unix_user is not null
             ) select to_jsonb(s) from (
               select k.host, k.unix_user, p.last_seen_at, coalesce(p.reachable,false) as reachable,
                      coalesce(p.auth_state,'unknown') as auth_state, coalesce(p.keyring_state,'unavailable') as keyring_state,
                      coalesce(p.last_known_account,a.id) as last_known_account, p.last_verified_at, coalesce(p.quota,'{}') as quota
               from known k left join provider_account_presence p on p.provider_id = $1 and p.host = k.host and p.unix_user = k.unix_user
               left join model_accounts a on p.last_known_account is null and a.provider_id = $1 and a.host = k.host
                     and a.unix_user = k.unix_user and a.is_active
               order by k.host, k.unix_user, a.id
             ) s",
        ).bind(policy.id).fetch_all(&mut *db).await?;
        let stations: Vec<Station> = crate::decode(rows)?;
        let samples: Vec<WindowRow> = sqlx::query_as(
            "select distinct on (account_id, window_key) account_id, window_key = $3,
                    coalesce(remaining_percent,100 - used_percent) / 100.0, resets_at, observed_at, stale or observation_state <> 'measured'
             from model_quota_latest where provider_id = $1 and window_key in ($2,$3) and unit = 'percent'
               and (remaining_percent is not null or used_percent is not null)
             order by account_id, window_key, observed_at desc, sample_id desc, scope_model_key",
        )
        .bind(policy.id)
        .bind(policy.short)
        .bind(policy.weekly)
        .fetch_all(db)
        .await?;
        for (id, weekly, remaining_fraction, reset_time, at, stale) in samples {
            if let Some(a) = accounts.get_mut(&id) {
                a.observe(usize::from(weekly), Sample { at, stale, measured: Measurement { remaining_fraction, reset_time } });
            }
        }
        for s in &stations {
            if s.auth_state == AuthState::Ambiguous
                && let Some(a) = s.last_known_account.as_ref().and_then(|id| accounts.get_mut(id))
            {
                a.ambiguous = true;
            }
            for (id, windows) in &s.quota {
                let Some(a) = accounts.get_mut(id) else { continue };
                for (i, key) in [policy.short, policy.weekly].into_iter().enumerate() {
                    if let Some(sample) = windows.get(key) {
                        a.observe(i, *sample);
                    }
                }
            }
        }
        Ok(Self { accounts, stations })
    }

    // Both native fields must describe the same identity. Never persist an
    // unrecognized opaque string as a provider account.
    pub fn resolve(&self, user: &str, account: Option<&str>, email: Option<&str>) -> DResult<Option<&Account>> {
        let Some(key) = account.or(email) else { return Ok(None) };
        if email.is_some_and(|e| !valid_email(e))
            || account.zip(email).is_some_and(|(id, e)| {
                !id.eq_ignore_ascii_case(e) && !e.split_once('@').is_some_and(|(local, _)| id.eq_ignore_ascii_case(local))
            })
        {
            return Err(invalid("invalid_identity", "invalid account identity"));
        }
        let mut hits = self
            .accounts
            .values()
            .filter(|a| a.owned_by(user) && (a.login.eq_ignore_ascii_case(key) || email.is_some_and(|e| a.login.eq_ignore_ascii_case(e))));
        let Some(found) = hits.next() else {
            if email.is_some() {
                return Ok(None);
            }
            return Err(invalid("unknown_account", "unknown account identity"));
        };
        if hits.next().is_some() || found.ambiguous {
            return Err(invalid("ambiguous_account", "ambiguous account identity"));
        }
        Ok(Some(found))
    }

    pub fn eligible(&self, id: &str, task: &RecoveryTask, now: DateTime<Utc>, accepting: bool) -> bool {
        let Some(a) = self.accounts.get(id) else { return false };
        a.usable()
            && a.owned_by(&task.unix_user)
            && !a.active
            && id != task.current_account_id
            && a.cooldown_until.is_none_or(|until| until <= now)
            && a.quota(now) == QuotaState::Available
            && a.exhausted_at.is_none_or(|at| a.windows.iter().flatten().all(|w| w.at > at))
            && !self.stations.iter().any(|s| s.last_known_account.as_deref() == Some(id) && !(accepting && s.matches(task)))
    }

    pub fn recommend(&self, task: &RecoveryTask, now: DateTime<Utc>, free: impl Fn(&str) -> bool) -> Option<String> {
        self.accounts
            .values()
            .filter(|a| free(&a.id) && self.eligible(&a.id, task, now, false))
            .filter_map(|a| {
                let weekly = a.windows[1]?.measured;
                let multiplier = a.tier_multiplier.filter(|m| m.is_finite() && *m > 0.0).unwrap_or(1.0);
                Some((weekly.reset_time?, weekly.remaining_fraction * multiplier, weekly.remaining_fraction, &a.id))
            })
            .min_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.total_cmp(&a.1)).then_with(|| b.2.total_cmp(&a.2)).then_with(|| a.3.cmp(b.3)))
            .map(|(_, _, _, id)| id.clone())
    }

    pub fn earliest_reset(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.accounts.values().filter(|a| a.usable()).flat_map(|a| a.exhausted_resets(now)).min()
    }
}

pub(super) fn validate_quota(quota: Option<NeonQuota>) -> DResult<()> {
    if let Some(q) = quota
        && [q.gemini_5h, q.gemini_weekly].into_iter().flatten().any(|m| !(0.0..=1.0).contains(&m.remaining_fraction))
    {
        return Err(invalid("invalid_quota", "remaining fraction must be between zero and one"));
    }
    Ok(())
}
