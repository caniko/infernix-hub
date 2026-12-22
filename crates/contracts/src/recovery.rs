//! Sanitized observations and decisions only. The native login runs on the workstation.
use chrono::{DateTime, TimeDelta, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

impl SnoozePreset {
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
            Self::UntilReset => reset.filter(|at| *at > now)?,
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
    Verifying = "verifying", Authenticated = "authenticated", Waiting = "waiting", Failed = "failed",
    Completed = "completed", Skipped = "skipped", Cancelled = "cancelled", RecoveredAutomatically = "recovered_automatically"
});
wire_enum!(Trigger {
    #[serde(alias = "quota_exhausted_switch")] QuotaExhausted = "quota_exhausted",
    #[serde(alias = "credential_reauth")] AuthExpired = "auth_expired",
    AccountSuspended = "account_suspended"
});
wire_enum!(ConflictReason {
    UnknownAccount = "unknown_account", Disabled = "disabled", Suspended = "suspended",
    QuotaExhausted = "quota_exhausted", QuotaStale = "quota_stale", ActiveElsewhere = "active_elsewhere",
    HeldOfflineElsewhere = "held_offline_elsewhere", ReservedElsewhere = "reserved_elsewhere"
});
wire_enum!(SnoozePreset { Minutes15 = "15m", Hour = "1h", Tomorrow = "tomorrow", UntilReset = "until_reset" });
wire_enum!(WaitReason {
    OfflineHost = "offline_host", KeyringLocked = "keyring_locked", AllAccountsExhausted = "all_accounts_exhausted", Snoozed = "snoozed"
});
wire_enum!(FailureCode {
    AccountMismatch = "account_mismatch", ApprovalCancelled = "approval_cancelled", ApprovalExpired = "approval_expired",
    AccountSuspended = "account_suspended", TransportFailed = "transport_failed", VerificationFailed = "verification_failed"
});
wire_enum!(Keyring { Unlocked = "unlocked", Locked = "locked", Unavailable = "unavailable" });
wire_enum!(QuotaReportState { Available = "available", Exhausted = "exhausted", Incomplete = "incomplete", Unavailable = "unavailable" });
wire_enum!(AccountMapping { Matched = "matched", Ambiguous = "ambiguous", Unmapped = "unmapped", None = "none" });
wire_enum!(LoginOutcome { Verified = "verified", Cancelled = "cancelled", Failed = "failed" });
wire_enum!(LoginError {
    AccountMismatch = "account_mismatch", ApprovalCancelled = "approval_cancelled", ApprovalTimeout = "approval_timeout",
    KeyringLocked = "keyring_locked", OfflineHost = "offline_host", AccountSuspended = "account_suspended",
    BridgeError = "bridge_error", VerificationFailed = "verification_failed"
});

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Measurement {
    pub remaining_fraction: f64,
    pub reset_time: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NeonQuota {
    pub state: QuotaReportState,
    #[serde(default, deserialize_with = "measurement")]
    pub gemini_5h: Option<Measurement>,
    #[serde(default, deserialize_with = "measurement")]
    pub gemini_weekly: Option<Measurement>,
}

// The native probe sends an object with a null fraction for an unobserved window.
fn measurement<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Measurement>, D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Window {
        remaining_fraction: Option<f64>,
        reset_time: Option<DateTime<Utc>>,
    }
    Ok(Option::<Window>::deserialize(d)?
        .and_then(|w| w.remaining_fraction.map(|remaining_fraction| Measurement { remaining_fraction, reset_time: w.reset_time })))
}

/// No source credentials, inventory metadata, or foreign bindings.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskAccount {
    pub account_id: String,
    pub quota_state: QuotaState,
    pub neon_quota: NeonQuota,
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
    pub provider_id: String,
    pub host: String,
    pub unix_user: String,
    pub observed_at: DateTime<Utc>,
    pub agy_installed: bool,
    pub reachable: Option<bool>,
    pub keyring_state: Keyring,
    pub auth_state: AuthState,
    pub signed_in_account: Option<String>,
    pub signed_in_display: Option<String>,
    pub account_mapping: AccountMapping,
    pub neon_quota: Option<NeonQuota>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Start {}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoginVerificationReport {
    pub attempt_id: Uuid,
    pub outcome: LoginOutcome,
    pub error_code: Option<LoginError>,
    pub verification: Verification,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Verification {
    pub host: String,
    pub unix_user: String,
    pub auth_state: AuthState,
    pub signed_in_account: Option<String>,
    pub signed_in_display: Option<String>,
    pub neon_quota: Option<NeonQuota>,
}

#[derive(Serialize, Deserialize)]
pub struct LoginRun {
    pub task_id: Uuid,
    pub attempt_id: Uuid,
    pub target_host: String,
    pub target_user: String,
    pub expected_account: String,
    pub trigger_kind: Trigger,
    pub timeout_seconds: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Prioritize {},
    Skip {},
    Cancel {},
    Snooze {
        #[serde(skip_serializing_if = "Option::is_none")]
        preset: Option<SnoozePreset>,
        #[serde(skip_serializing_if = "Option::is_none")]
        resume_after: Option<DateTime<Utc>>,
    },
    OverrideAccount {
        account_id: String,
    },
    AcceptActualAccount {
        account_id: String,
        verified_at: DateTime<Utc>,
    },
    Retry {},
    ClaimLogin {
        lease_id: Uuid,
    },
    CancelApproval {
        lease_id: Uuid,
    },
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

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RecoveryTask {
    pub id: Uuid,
    pub provider_id: String,
    pub host: String,
    pub unix_user: String,
    pub current_account_id: String,
    #[serde(alias = "trigger")]
    pub trigger_kind: Trigger,
    #[serde(default)]
    pub explicit_target: bool,
    pub current_account: Option<TaskAccount>,
    pub recommended_account: Option<TaskAccount>,
    pub verified_account: Option<TaskAccount>,
    pub verified_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub eligible_overrides: Vec<TaskAccount>,
    #[serde(default)]
    pub can_accept_actual_account: bool,
    pub actual_account_conflict_reason: Option<ConflictReason>,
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
    pub snooze_until: Option<DateTime<Utc>>,
    pub failure_code: Option<FailureCode>,
    pub lease_id: Option<Uuid>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub queue_position: Option<i32>,
    pub queued_at: DateTime<Utc>,
    pub acknowledged_at: Option<DateTime<Utc>>,
    pub closed_reason: Option<String>,
    pub closed_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub coverage_gaps: Vec<CoverageGap>,
    #[serde(default)]
    pub actions: Vec<String>,
    pub guidance: Option<String>,
}

impl RecoveryTask {
    pub fn reset(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let q = self.current_account.as_ref().map(|a| a.neon_quota);
        q.into_iter()
            .flat_map(|q| [q.gemini_5h, q.gemini_weekly])
            .flatten()
            .filter(|m| m.remaining_fraction <= 0.)
            .filter_map(|m| m.reset_time)
            .chain(self.resume_after.filter(|_| self.wait_reason == Some(WaitReason::AllAccountsExhausted)))
            .filter(|at| *at > now)
            .min()
    }
}

#[derive(Serialize, Deserialize)]
pub struct RecoveryQueue {
    pub tasks: Vec<RecoveryTask>,
    pub next_actionable_task: Option<RecoveryTask>,
    pub next_actionable_task_id: Option<Uuid>,
}

#[derive(Serialize, Deserialize)]
pub struct Decision {
    pub task: RecoveryTask,
    pub next_actionable_task_id: Option<Uuid>,
    pub next_actionable_task: Option<RecoveryTask>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OperatorRecovery {
    pub tasks: Vec<RecoveryTask>,
    pub workstations: Vec<WorkstationPresence>,
    pub accounts: Vec<OperatorAccount>,
    pub history: Vec<RecoveryAudit>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecoveryAudit {
    pub actor: String,
    #[serde(flatten)]
    pub event: RecoveryDomainEvent,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OperatorAccount {
    #[serde(flatten)]
    pub account: TaskAccount,
    pub auth_state: AuthState,
    pub recovery_state: RecoveryState,
    pub last_verified_at: Option<DateTime<Utc>>,
    pub queue_position: Option<i32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkstationPresence {
    pub host: String,
    pub unix_user: String,
    pub reachable: bool,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub last_verified_at: Option<DateTime<Utc>>,
    pub current_account: Option<String>,
    pub last_known_account: Option<String>,
    pub keyring_state: Keyring,
    pub auth_state: AuthState,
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
