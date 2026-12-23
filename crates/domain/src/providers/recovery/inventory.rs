use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use contracts::recovery::*;
use sqlx::PgConnection;

use crate::{DResult, invalid};

type WindowRow = (String, bool, f64, Option<DateTime<Utc>>, DateTime<Utc>, bool);

pub(super) struct Policy {
    pub id: &'static str,
    pub cli: &'static str,
    pub short: &'static str,
    pub weekly: &'static str,
}

pub(super) const POLICIES: &[Policy] = &[Policy { id: "antigravity", cli: "agy", short: "gemini-5h", weekly: "gemini-weekly" }];
pub(super) const QUOTA_TTL: Duration = Duration::hours(1);

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
pub(super) struct Sample {
    measured: Measurement,
    at: DateTime<Utc>,
    stale: bool,
}

#[derive(sqlx::FromRow)]
pub(super) struct Account {
    pub id: String,
    login: String,
    email: Option<String>,
    pub owner: Option<String>,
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
    // The bridge expects the catalogue slug, not a proxy file name or an email.
    pub fn login(&self) -> &str {
        &self.login
    }

    fn observe(&mut self, slot: usize, sample: Sample) {
        if self.windows[slot].is_none_or(|old| sample.at > old.at) {
            self.windows[slot] = Some(sample);
        }
    }

    pub fn quota(&self, now: DateTime<Utc>) -> QuotaState {
        if self.exhausted_at.is_some_and(|at| self.windows.iter().any(|w| w.is_none_or(|sample| sample.at <= at))) {
            return QuotaState::Exhausted;
        }
        let mut available = 0;
        let mut stale = false;
        for s in self.windows.iter().flatten() {
            let reset = s.measured.reset_time;
            if reset.is_some_and(|t| t <= now) {
                stale = true;
            } else if s.measured.remaining_fraction <= 0.0 {
                // A zero without a reset cannot turn into usable quota just by aging.
                return QuotaState::Exhausted;
            } else if s.stale || now - s.at >= QUOTA_TTL || s.at > now + Duration::minutes(1) {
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

    pub fn assigned_to(&self, user: &str) -> bool {
        self.owner.as_deref().is_none_or(|owner| owner == user)
    }

    pub fn usable(&self, user: &str) -> bool {
        self.enabled
            && !self.ambiguous
            && !self.suspended
            && self.assigned_to(user)
            && valid_native_name(self.login())
            && !self.login().ends_with(".json")
    }

    pub fn snapshot(&self, now: DateTime<Utc>) -> TaskAccount {
        let quota_state = self.quota(now);
        let state = match quota_state {
            QuotaState::Available => QuotaReportState::Available,
            QuotaState::Exhausted => QuotaReportState::Exhausted,
            QuotaState::Stale => QuotaReportState::Unavailable,
            QuotaState::Unknown => QuotaReportState::Incomplete,
        };
        let [gemini_5h, gemini_weekly] = self.windows.map(|w| w.map(|s| s.measured));
        TaskAccount { account_id: self.id.clone(), quota_state, neon_quota: NeonQuota { state, gemini_5h, gemini_weekly } }
    }

    fn weekly_priority(&self) -> Option<(DateTime<Utc>, f64)> {
        let weekly = self.windows[1]?.measured;
        let multiplier = self.tier_multiplier.filter(|m| m.is_finite() && *m > 0.0).unwrap_or(1.0);
        Some((weekly.reset_time?, weekly.remaining_fraction * multiplier))
    }

    pub fn exhausted_resets(&self, now: DateTime<Utc>) -> impl Iterator<Item = DateTime<Utc>> {
        self.windows
            .iter()
            .flatten()
            .filter(|s| s.measured.remaining_fraction <= 0.0)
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
    pub current_account: Option<String>,
    pub dismissed_at: Option<DateTime<Utc>>,
    pub last_known_account: Option<String>,
    pub last_verified_at: Option<DateTime<Utc>>,
    quota: BTreeMap<String, BTreeMap<String, Sample>>,
}

pub(super) fn samples(provider: &str, at: DateTime<Utc>, quota: Option<NeonQuota>) -> DResult<BTreeMap<&'static str, Sample>> {
    let policy = super::policy(provider)?;
    let mut samples = BTreeMap::new();
    if let Some(q) = quota {
        for (key, window) in [(policy.short, q.gemini_5h), (policy.weekly, q.gemini_weekly)] {
            if let Some(measured) = window {
                let stale = matches!(q.state, QuotaReportState::Unavailable | QuotaReportState::Incomplete);
                samples.insert(key, Sample { measured, at, stale });
            }
        }
    }
    Ok(samples)
}

impl Station {
    pub fn offline(&self, now: DateTime<Utc>) -> bool {
        !self.reachable || self.last_seen_at.is_none_or(|at| now - at >= Duration::minutes(5))
    }

    pub fn gap(&self, now: DateTime<Utc>) -> Option<CoverageGap> {
        let reason = match self.last_seen_at {
            None => "missing_presence",
            Some(_) if !self.reachable => "offline_host",
            Some(at) if now - at >= Duration::minutes(5) => "stale_presence",
            _ if self.auth_state == AuthState::Ambiguous => "ambiguous_identity",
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
                select distinct on (account_id) account_id, event_type, occurred_at from provider_recovery_audit_events
                where provider_id = $1 and task_id is null and event_type in ('account_suspended','suspension_cleared') order by account_id, event_id desc
             ) select a.id, native.login, coalesce(i.email,a.email) as email, a.tier_multiplier, a.unix_user as owner,
                 a.enabled and coalesce(a.error_kind not in ('permission_denied','verification_required','billing_required'),true) as enabled,
                 a.source_account_id = '' or count(*) over (partition by lower(a.source_account_id)) > 1
                    or count(*) over (partition by lower(native.login)) > 1 as ambiguous,
                 a.is_active and not exists (
                    select 1 from provider_workstation_presence p where p.provider_id=a.provider_id and p.host=a.host
                    and p.unix_user=a.unix_user and p.last_known_account <> a.id
                    and (a.last_observed_at is null or p.last_seen_at >= a.last_observed_at)
                 ) as active, coalesce(r.event_type = 'account_suspended',false) as suspended,
                 a.cooldown_until, case when a.error_kind = 'quota_exhausted' then a.error_at end as exhausted_at,
                 coalesce(a.error_kind = 'account_suspended' and (r.event_type is null or a.error_at > r.occurred_at),false) as newly_suspended,
                 case when a.error_kind = 'auth_expired' then a.error_at end as expired_at
             from model_accounts a left join restriction r on r.account_id = a.id
             left join provider_recovery_identities i on i.provider_id = a.provider_id and i.account_id = a.id
                and i.host = a.host and i.unix_user = a.unix_user and i.credential_fingerprint is not distinct from a.credential_fingerprint
             cross join lateral (select coalesce(i.email,a.email,a.source_account_id) as address) identity_source
             cross join lateral (select split_part(address,'@',1) ||
                 case when lower(split_part(address,'@',2)) = 'protonmail.com' then '-proton' else '' end as login) native
             where a.provider_id = $1",
        ).bind(policy.id).fetch_all(&mut *db).await?;
        let mut accounts: BTreeMap<_, _> = accounts.into_iter().map(|a| (a.id.clone(), a)).collect();
        let rows: Vec<serde_json::Value> = sqlx::query_scalar(
            "with known as (
               select host, unix_user from model_source_grants where (provider_ids in ('[]','[\"*\"]') or provider_ids ? $1 or provider_ids ? $2)
                 and (evidence_kinds in ('[]','[\"*\"]') or evidence_kinds ?| array['presence','account_presence'])
               union select host, unix_user from provider_workstation_presence where provider_id = $1
               union select host, unix_user from model_accounts where provider_id = $1 and is_active and host is not null and unix_user is not null
             ) select to_jsonb(s) from (
               select k.host, k.unix_user, p.last_seen_at, coalesce(p.reachable,false) as reachable,
                      coalesce(p.auth_state,'unknown') as auth_state, coalesce(p.keyring_state,'unavailable') as keyring_state,
                      p.current_account, coalesce(p.last_known_account,a.id) as last_known_account, p.last_verified_at, coalesce(p.quota,'{}') as quota,
                      (select max(t.closed_at) from provider_recovery_tasks t where t.provider_id=$1 and t.host=k.host
                         and t.unix_user=k.unix_user and t.recovery_state in ('skipped','cancelled')) as dismissed_at
               from known k left join provider_workstation_presence p on p.provider_id = $1 and p.host = k.host and p.unix_user = k.unix_user
               left join lateral (select min(id) as id from model_accounts where provider_id=$1 and host=k.host and unix_user=k.unix_user
                                  and is_active having count(*)=1) a on p.last_known_account is null
               order by k.host, k.unix_user
             ) s",
        ).bind(policy.id).bind(policy.cli).fetch_all(&mut *db).await?;
        let stations: Vec<Station> = crate::decode(rows)?;
        let samples: Vec<WindowRow> = sqlx::query_as(
            "select distinct on (account_id, replace(window_key,'_','-')) account_id, replace(window_key,'_','-') = $3,
                    coalesce(remaining_percent,100 - used_percent) / 100.0, resets_at, observed_at, stale or observation_state <> 'measured'
             from model_quota_latest where provider_id = $1 and replace(window_key,'_','-') in ($2,$3) and unit = 'percent'
               and (remaining_percent is not null or used_percent is not null)
             order by account_id, replace(window_key,'_','-'), observed_at desc, sample_id desc, scope_model_key",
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

    pub fn attach_accounts(&self, t: &mut RecoveryTask, now: DateTime<Utc>) {
        let snapshot = |id: &str| self.accounts.get(id).filter(|a| a.assigned_to(&t.unix_user)).map(|a| a.snapshot(now));
        t.recommended_account = t.recommended_account_id.as_deref().and_then(snapshot);
        t.current_account = snapshot(&t.current_account_id);
    }

    // Both native fields must describe the same identity.
    pub fn resolve(&self, user: &str, account: Option<&str>, email: Option<&str>) -> DResult<Option<&Account>> {
        let Some(key) = account.or(email) else { return Ok(None) };
        if email.is_some_and(|e| !valid_email(e))
            || account.is_some_and(|id| !valid_native_name(id) && !valid_email(id))
            || account.zip(email).is_some_and(|(id, e)| {
                !id.eq_ignore_ascii_case(e)
                    && !e.split_once('@').is_some_and(|(local, domain)| {
                        if domain.eq_ignore_ascii_case("protonmail.com") {
                            id.strip_suffix("-proton").is_some_and(|name| name.eq_ignore_ascii_case(local))
                        } else {
                            id.eq_ignore_ascii_case(local)
                        }
                    })
            })
        {
            return Err(invalid("invalid_identity", "invalid account identity"));
        }
        let mut hits = self
            .accounts
            .values()
            .filter(|a| a.assigned_to(user))
            .filter(|a| a.login().eq_ignore_ascii_case(key) || a.email.as_ref().is_some_and(|e| e.eq_ignore_ascii_case(key)));
        let Some(found) = hits.next() else {
            return Ok(None);
        };
        if found.email.as_deref().zip(email).is_some_and(|(a, b)| !a.eq_ignore_ascii_case(b)) {
            return Ok(None);
        }
        if hits.next().is_some() || found.ambiguous {
            return Err(invalid("ambiguous_account", "ambiguous account identity"));
        }
        Ok(Some(found))
    }

    /// One conflict policy for recommendation, overrides, and explicit consent.
    /// The caller checks reservations after all invalid claims have been retired.
    pub fn conflict(&self, id: &str, task: &RecoveryTask, now: DateTime<Utc>, accepting: bool) -> Option<ConflictReason> {
        use ConflictReason::*;
        let Some(a) = self.accounts.get(id).filter(|a| !a.ambiguous && a.assigned_to(&task.unix_user)) else {
            return Some(UnknownAccount);
        };
        if a.suspended {
            return Some(Suspended);
        }
        if !a.usable(&task.unix_user) {
            return Some(Disabled);
        }
        if a.cooldown_until.is_some_and(|until| until > now) {
            return Some(QuotaExhausted);
        }
        match a.quota(now) {
            QuotaState::Exhausted => return Some(QuotaExhausted),
            QuotaState::Stale | QuotaState::Unknown => return Some(QuotaStale),
            QuotaState::Available => {}
        }
        let mut offline = false;
        for s in &self.stations {
            if s.last_known_account.as_deref() == Some(id) && !(accepting && s.matches(task)) {
                if !s.offline(now) {
                    return Some(ActiveElsewhere);
                }
                offline = true;
            }
        }
        if offline {
            return Some(HeldOfflineElsewhere);
        }
        (a.active || id == task.current_account_id).then_some(ActiveElsewhere)
    }

    pub fn candidates<'a>(
        &'a self,
        task: &RecoveryTask,
        now: DateTime<Utc>,
        free: impl Fn(&str) -> bool,
    ) -> impl Iterator<Item = Candidate<'a>> {
        self.accounts.values().filter(move |a| free(&a.id) && self.conflict(&a.id, task, now, false).is_none()).filter_map(|account| {
            let (reset, capacity) = account.weekly_priority()?;
            Some(Candidate { account, reset, capacity })
        })
    }

    pub fn earliest_reset(&self, user: &str, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.accounts.values().filter(|a| a.usable(user)).flat_map(|a| a.exhausted_resets(now)).min()
    }
}

pub(super) struct Candidate<'a> {
    pub account: &'a Account,
    reset: DateTime<Utc>,
    capacity: f64,
}

impl Candidate<'_> {
    pub fn compare(&self, other: &Self) -> std::cmp::Ordering {
        self.reset
            .cmp(&other.reset)
            .then_with(|| other.capacity.total_cmp(&self.capacity))
            .then_with(|| self.account.id.cmp(&other.account.id))
    }
}

pub(super) fn validate_quota(quota: Option<NeonQuota>) -> DResult<()> {
    if let Some(q) = quota
        && [q.gemini_5h, q.gemini_weekly].into_iter().flatten().any(|m| !m.remaining_fraction.is_finite() || m.remaining_fraction > 1.0)
    {
        return Err(invalid("invalid_quota", "remaining fraction must be finite and at most one"));
    }
    Ok(())
}
