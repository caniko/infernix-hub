//! Sanitized observations and decisions only. The native login runs on the workstation.
use chrono::{DateTime, TimeDelta, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Horizon {
    Minutes15,
    Hour,
    Tomorrow,
    UntilReset,
}

impl Horizon {
    pub const MENU: [(Self, &'static str); 4] = [
        (Self::Minutes15, "15 minutes"),
        (Self::Hour, "1 hour"),
        (Self::Tomorrow, "Tomorrow at 09:00"),
        (Self::UntilReset, "Until quota reset"),
    ];

    pub fn deadline(self, now: DateTime<Utc>, zone: &impl TimeZone, reset: Option<DateTime<Utc>>) -> Option<DateTime<Utc>> {
        let hour = now + TimeDelta::hours(1);
        Some(match self {
            Self::Minutes15 => now + TimeDelta::minutes(15),
            Self::Hour => hour,
            Self::Tomorrow => {
                let tomorrow = now.with_timezone(zone).date_naive().succ_opt()?.and_hms_opt(9, 0, 0)?;
                zone.from_local_datetime(&tomorrow).earliest()?.to_utc()
            }
            Self::UntilReset => reset.filter(|at| *at > now).unwrap_or(hour),
        })
    }
}

wire_enum!(QuotaState { Available = "available", Exhausted = "exhausted", Stale = "stale", Unknown = "unknown" });
wire_enum!(AuthState {
    Authenticated = "authenticated", Unauthenticated = "unauthenticated", Expired = "expired",
    Suspended = "suspended", Ambiguous = "ambiguous", Unknown = "unknown"
});
wire_enum!(RecoveryState {
    Healthy = "healthy", Queued = "queued", ActionRequired = "action_required", AwaitingApproval = "awaiting_approval",
    Verifying = "verifying", Authenticated = "authenticated", Waiting = "waiting", Failed = "failed"
});
wire_enum!(Trigger { QuotaExhaustedSwitch = "quota_exhausted_switch", CredentialReauth = "credential_reauth" });
wire_enum!(WaitReason {
    OfflineHost = "offline_host", KeyringLocked = "keyring_locked", AllAccountsExhausted = "all_accounts_exhausted", Snoozed = "snoozed"
});
wire_enum!(FailureCode {
    AccountMismatch = "account_mismatch", ApprovalCancelled = "approval_cancelled", ApprovalExpired = "approval_expired",
    AccountSuspended = "account_suspended", TransportFailed = "transport_failed", VerificationFailed = "verification_failed"
});
wire_enum!(Keyring { Unlocked = "unlocked", Locked = "locked", Unavailable = "unavailable" });
wire_enum!(QuotaReportState { Available = "available", Exhausted = "exhausted", Incomplete = "incomplete", Unavailable = "unavailable" });
wire_enum!(LoginOutcome {
    Verified = "verified", AccountMismatch = "account_mismatch", ApprovalCancelled = "approval_cancelled",
    ApprovalExpired = "approval_expired", KeyringLocked = "keyring_locked", HostUnreachable = "host_unreachable",
    AccountSuspended = "account_suspended", TransportFailed = "transport_failed", VerificationFailed = "verification_failed"
});

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Measurement {
    pub remaining_fraction: f64,
    pub reset_time: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NeonQuota {
    pub state: QuotaReportState,
    pub gemini_5h: Option<Measurement>,
    pub gemini_weekly: Option<Measurement>,
}

/// An explicit inventory binding, never inferred from masked labels or file names.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentityInventory {
    pub host: String,
    pub unix_user: String,
    pub accounts: Vec<NativeIdentity>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeIdentity {
    pub id: String,
    pub email: String,
}

pub fn valid_native_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && !name.starts_with('.')
        && !name.ends_with('.')
        && !name.contains("..")
        && !name.starts_with("ya29.")
        && !name.starts_with("eyJ")
        && !["access_token", "refresh_token", "id_token", "bearer"].iter().any(|k| name.eq_ignore_ascii_case(k))
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || b"._+-".contains(&c))
}

pub fn valid_email(email: &str) -> bool {
    email.len() <= 254
        && email.split_once('@').is_some_and(|(name, domain)| {
            valid_native_name(name)
                && domain.contains('.')
                && domain.split('.').all(|part| {
                    !part.is_empty()
                        && part.len() <= 63
                        && !part.starts_with('-')
                        && !part.ends_with('-')
                        && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
                })
        })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Presence {
    pub schema_version: u32,
    pub provider_id: String,
    pub host: String,
    pub unix_user: String,
    pub observed_at: DateTime<Utc>,
    pub agy_installed: bool,
    pub reachable: Option<bool>,
    pub keyring_state: Keyring,
    #[serde(deserialize_with = "probe_auth")]
    pub auth_state: AuthState,
    pub signed_in_account: Option<String>,
    pub signed_in_email: Option<String>,
    pub neon_quota: Option<NeonQuota>,
}

fn probe_auth<'de, D: serde::Deserializer<'de>>(d: D) -> Result<AuthState, D::Error> {
    let value = String::deserialize(d)?;
    if value == "probe_failed" {
        return Ok(AuthState::Unknown);
    }
    AuthState::parse(&value).ok_or_else(|| serde::de::Error::custom("invalid auth state"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Start {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Completion {
    /// The caller wraps the native report with the lease returned by /start.
    pub lease_id: Uuid,
    pub host: String,
    pub unix_user: String,
    pub outcome: LoginOutcome,
    pub expected_account: String,
    pub signed_in_account: Option<String>,
    pub signed_in_email: Option<String>,
    pub matched_expected: Option<bool>,
    pub keyring_state: Option<Keyring>,
    pub neon_quota: Option<NeonQuota>,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Prioritize {},
    Skip {},
    Snooze { resume_after: DateTime<Utc> },
    OverrideAccount { account_id: String },
    AcceptActualAccount {},
    Retry {},
    CancelApproval { lease_id: Uuid },
    AckNotification {},
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClearSuspension {
    pub account_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoverageGap {
    pub host: String,
    pub unix_user: String,
    pub last_known_account: Option<String>,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub reason: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct QuotaSnapshot {
    pub remaining_5h_percent: Option<f64>,
    pub weekly_remaining_percent: Option<f64>,
    pub weekly_reset_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RecoveryTask {
    pub id: Uuid,
    pub provider_id: String,
    pub host: String,
    pub unix_user: String,
    pub current_account_id: String,
    pub trigger: Trigger,
    pub recommended_account_id: Option<String>,
    /// Native identity for the login runner (not necessarily the Hub inventory key).
    pub expected_account: Option<String>,
    pub actual_signed_in_account: Option<String>,
    pub actual_quota_valid_until: Option<DateTime<Utc>>,
    pub suspension_cleared_at: Option<DateTime<Utc>>,
    pub auth_state: AuthState,
    pub quota_state: QuotaState,
    pub recovery_state: RecoveryState,
    pub wait_reason: Option<WaitReason>,
    pub resume_after: Option<DateTime<Utc>>,
    pub failure_code: Option<FailureCode>,
    pub lease_id: Option<Uuid>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub queue_position: Option<i32>,
    pub queued_at: DateTime<Utc>,
    pub acknowledged_at: Option<DateTime<Utc>>,
    pub closed_reason: Option<String>,
    #[serde(default)]
    pub coverage_gaps: Vec<CoverageGap>,
    #[serde(default)]
    pub actions: Vec<String>,
    pub guidance: Option<String>,
    /// Computed under the reservation lock. Historical events retain the
    /// snapshot at the time of the decision, not a live inventory reference.
    #[serde(default)]
    pub eligible_overrides: Vec<String>,
    #[serde(default)]
    pub actual_account_conflict_free: bool,
    #[serde(default)]
    pub recommended_quota: QuotaSnapshot,
    #[serde(default)]
    pub verified_quota: QuotaSnapshot,
    pub quota_reset_at: Option<DateTime<Utc>>,
}

#[derive(Serialize, Deserialize)]
pub struct RecoveryQueue {
    pub tasks: Vec<RecoveryTask>,
    pub next_actionable_task: Option<RecoveryTask>,
}

#[derive(Serialize, Deserialize)]
pub struct Decision {
    pub task: RecoveryTask,
    pub next_actionable_task: Option<RecoveryTask>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RecoveryDomainEvent {
    pub event_id: i64,
    pub occurred_at: DateTime<Utc>,
    pub provider_id: String,
    pub unix_user: Option<String>,
    pub host: Option<String>,
    pub account_id: String,
    pub event_type: String,
    pub task_id: Option<Uuid>,
    pub task: Option<RecoveryTask>,
}

#[derive(Serialize, Deserialize)]
pub struct Workstation {
    pub host: String,
    pub unix_user: String,
    pub last_seen_at: Option<DateTime<Utc>>,
}

#[derive(Serialize, Deserialize)]
pub struct SignInRecovery {
    pub quota_state: QuotaState,
    pub auth_state: AuthState,
    pub recovery_state: RecoveryState,
    pub active_workstations: Vec<Workstation>,
    pub offline_held_workstations: Vec<Workstation>,
    pub last_verified_at: Option<DateTime<Utc>>,
    pub suggested_replacement: Option<String>,
    pub queue_position: Option<i32>,
    pub open_tasks: Vec<RecoveryTask>,
    pub history: Vec<RecoveryDomainEvent>,
}

#[derive(Serialize)]
pub struct InspectedAccount {
    #[serde(flatten)]
    pub account: crate::providers::ModelAccount,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sign_in_recovery: Option<SignInRecovery>,
}
