use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use crate::error::{ApiError, ErrorCode};

pub const PROTOCOL_VERSION: u64 = 1;
pub const SCHEMA_VERSION: i32 = 5;
pub const MIN_READABLE_SCHEMA_VERSION: i32 = 1;
pub const MAX_SAFE_INT: u64 = 9_007_199_254_740_991; // 2^53 - 1
pub const MIN_DEDUPE_RETENTION_DAYS: i64 = 30;
pub const MAX_FUTURE_OCCURRED_AT_SKEW_HOURS: i64 = 24;
pub const DEFAULT_INBOX_LIMIT: usize = 20;
pub const MAX_INBOX_LIMIT: usize = 100;
pub const DEFAULT_TIMER_LIST_LIMIT: usize = 20;
pub const MAX_TIMER_LIST_LIMIT: usize = 100;
pub const DEFAULT_TIMER_GRACE_SECONDS: i64 = 900;
pub const MAX_ACK_BATCH: usize = 100;
pub const MAX_REQUEST_BYTES: usize = 64 * 1024;
pub const MAX_JSON_DEPTH: usize = 16;
pub const UPDATING_RETRY_AFTER_MS: u64 = 500;
pub const RESERVED_NAMESPACE_PREFIX: &str = "agent-wake:";
pub const DEFAULT_LEASE_TTL_SECONDS: u64 = 30;
pub const MAX_LEASE_TTL_SECONDS: u64 = 3600;
pub const DEFAULT_CLAIM_TTL_SECONDS: u64 = 15;
pub const MAX_CLAIM_TTL_SECONDS: u64 = 300;
pub const DEFAULT_CONFIRMATION_TIMEOUT_SECONDS: u64 = 120;
pub const MAX_CONFIRMATION_TIMEOUT_SECONDS: u64 = 3600;
pub const MAX_ATTACH_CONSUMERS: usize = 64;
pub const DEFAULT_DIAGNOSTICS_LIMIT: usize = 50;
pub const MAX_DIAGNOSTICS_LIMIT: usize = 200;
pub const DEFAULT_RESUME_LAUNCHER_TIMEOUT_SECONDS: u64 = 120;
pub const DEFAULT_DETACHED_SURFACE_SPAWN_TIMEOUT_SECONDS: u64 = 15;
pub const MIN_RESUME_LAUNCHER_TIMEOUT_SECONDS: u64 = 5;
pub const MAX_RESUME_LAUNCHER_TIMEOUT_SECONDS: u64 = 3600;
pub const DEFAULT_RESUME_ATTACH_TIMEOUT_SECONDS: u64 = 60;
pub const MIN_RESUME_ATTACH_TIMEOUT_SECONDS: u64 = 1;
pub const MAX_RESUME_ATTACH_TIMEOUT_SECONDS: u64 = 900;
pub const DEFAULT_RESUME_MAX_LAUNCHES_PER_HOUR: u32 = 20;
pub const MAX_RESUME_LAUNCHES_PER_HOUR: u32 = 1000;
pub const DEFAULT_RESUME_HANDOFF_TTL_SECONDS: u64 = 60;
pub const MAX_SURFACE_CONTEXT_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Policy {
    InboxOnly = 0,
    Notify = 1,
    WakeIfOpen = 2,
    ResumeIfClosed = 3,
}

impl Policy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InboxOnly => "inbox_only",
            Self::Notify => "notify",
            Self::WakeIfOpen => "wake_if_open",
            Self::ResumeIfClosed => "resume_if_closed",
        }
    }

    pub fn initial_wake_status(self) -> WakeStatus {
        match self {
            Self::InboxOnly | Self::Notify => WakeStatus::NotEligible,
            Self::WakeIfOpen | Self::ResumeIfClosed => WakeStatus::Pending,
        }
    }
}

impl fmt::Display for Policy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Policy {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "inbox_only" => Ok(Self::InboxOnly),
            "notify" => Ok(Self::Notify),
            "wake_if_open" => Ok(Self::WakeIfOpen),
            "resume_if_closed" => Ok(Self::ResumeIfClosed),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid policy '{}'; expected one of inbox_only, notify, wake_if_open, resume_if_closed.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetKind {
    Consumer,
    Session,
}

impl TargetKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Consumer => "consumer",
            Self::Session => "session",
        }
    }
}

impl FromStr for TargetKind {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "consumer" => Ok(Self::Consumer),
            "session" => Ok(Self::Session),
            _ => Err(ApiError::new(
                ErrorCode::CorruptStore,
                format!("Invalid target_kind '{}' in store.", s),
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRef {
    pub harness: String,
    pub host_profile: String,
    pub session_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetScope {
    Consumer,
    Session(SessionRef),
}

impl TargetScope {
    pub fn to_jcs_value(&self) -> Value {
        match self {
            Self::Consumer => serde_json::json!({ "kind": "consumer" }),
            Self::Session(sr) => serde_json::json!({
                "kind": "session",
                "session_ref": {
                    "harness": sr.harness,
                    "host_profile": sr.host_profile,
                    "session_id": sr.session_id,
                }
            }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WakeStatus {
    NotEligible,
    Pending,
    Claimed,
    Dispatching,
    Admitted,
    Confirmed,
    SuppressedUnconfirmed,
    Interrupted,
    FailedTerminal,
}

impl WakeStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotEligible => "not_eligible",
            Self::Pending => "pending",
            Self::Claimed => "claimed",
            Self::Dispatching => "dispatching",
            Self::Admitted => "admitted",
            Self::Confirmed => "confirmed",
            Self::SuppressedUnconfirmed => "suppressed_unconfirmed",
            Self::Interrupted => "interrupted",
            Self::FailedTerminal => "failed_terminal",
        }
    }
}

impl fmt::Display for WakeStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for WakeStatus {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "not_eligible" => Ok(Self::NotEligible),
            "pending" => Ok(Self::Pending),
            "claimed" => Ok(Self::Claimed),
            "dispatching" => Ok(Self::Dispatching),
            "admitted" => Ok(Self::Admitted),
            "confirmed" => Ok(Self::Confirmed),
            "suppressed_unconfirmed" => Ok(Self::SuppressedUnconfirmed),
            "interrupted" => Ok(Self::Interrupted),
            "failed_terminal" => Ok(Self::FailedTerminal),
            _ => Err(ApiError::new(
                ErrorCode::CorruptStore,
                format!("Invalid wake_status '{}' in store.", s),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoreHealth {
    Ready,
    Uninitialized,
    Updating,
}

impl StoreHealth {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Uninitialized => "uninitialized",
            Self::Updating => "updating",
        }
    }
}

impl fmt::Display for StoreHealth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DaemonPhase {
    Offline,
    Paused,
    Ready,
    Updating,
}

impl DaemonPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Offline => "offline",
            Self::Paused => "paused",
            Self::Ready => "ready",
            Self::Updating => "updating",
        }
    }
}

impl fmt::Display for DaemonPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventInput {
    pub kind: String,
    pub occurred_at: String,
    pub subject_ref: String,
    pub summary: String,
    pub details: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PublishInput {
    pub idempotency_key: String,
    pub consumer_id: String,
    pub requested_policy: Policy,
    pub event: EventInput,
    pub target_scope: TargetScope,
    pub occurrence_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishReceipt {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_incarnation_id: String,
    pub delivery_id: u64,
    pub event_id: String,
    pub producer_namespace: String,
    pub requested_policy: Policy,
    pub effective_policy: Policy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quarantine_reason: Option<String>,
    pub canonical_sha256: String,
    pub duplicate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_health: StoreHealth,
    pub daemon_phase: DaemonPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_incarnation_id: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dedupe_retained_since: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unread_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_unread_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_timers: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliverySummary {
    pub delivery_id: u64,
    pub event_id: String,
    pub producer_namespace: String,
    pub requested_policy: Policy,
    pub effective_policy: Policy,
    pub target_kind: TargetKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pinned_session_ref: Option<SessionRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quarantine_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub downgrade_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub occurrence_id: Option<String>,
    pub wake_status: WakeStatus,
    pub kind: String,
    pub occurred_at: String,
    pub subject_ref: String,
    pub summary: String,
    pub acked_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeliveryDetail {
    pub delivery_id: u64,
    pub event_id: String,
    pub consumer_id: String,
    pub producer_namespace: String,
    pub requested_policy: Policy,
    pub effective_policy: Policy,
    pub target_kind: TargetKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pinned_session_ref: Option<SessionRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quarantine_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub downgrade_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub occurrence_id: Option<String>,
    pub wake_status: WakeStatus,
    pub kind: String,
    pub occurred_at: String,
    pub subject_ref: String,
    pub summary: String,
    pub details: Map<String, Value>,
    pub acked_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InboxResponse {
    pub protocol_version: u64,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_health: Option<StoreHealth>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daemon_phase: Option<DaemonPhase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_incarnation_id: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deliveries: Option<Vec<DeliverySummary>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after_cursor: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_more: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShowResponse {
    pub protocol_version: u64,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_health: Option<StoreHealth>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daemon_phase: Option<DaemonPhase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_incarnation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryDetail>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AckResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_incarnation_id: String,
    pub acknowledged: Vec<u64>,
    pub already_acked: Vec<u64>,
    pub not_found: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub wake_profile: String,
    pub store_health: StoreHealth,
    pub daemon_phase: DaemonPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<Option<i32>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_incarnation_id: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dedupe_retained_since: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_deliveries: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_unread: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_timers: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub integrity_check: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimerState {
    Scheduled,
    Fired,
    Canceled,
    Expired,
}

impl TimerState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::Fired => "fired",
            Self::Canceled => "canceled",
            Self::Expired => "expired",
        }
    }
}

impl fmt::Display for TimerState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TimerState {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "scheduled" => Ok(Self::Scheduled),
            "fired" => Ok(Self::Fired),
            "canceled" => Ok(Self::Canceled),
            "expired" => Ok(Self::Expired),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid timer state '{}'; expected one of scheduled, fired, canceled, expired.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeGrantState {
    Active,
    Consumed,
    Revoked,
}

impl ResumeGrantState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Consumed => "consumed",
            Self::Revoked => "revoked",
        }
    }
}

impl FromStr for ResumeGrantState {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "active" => Ok(Self::Active),
            "consumed" => Ok(Self::Consumed),
            "revoked" => Ok(Self::Revoked),
            _ => Err(ApiError::new(
                ErrorCode::CorruptStore,
                format!("Invalid resume_grant state '{}' in store.", s),
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScheduleSpec {
    Relative { delay_seconds: i64 },
    Absolute { fire_at: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpireSpec {
    None,
    Absolute(String),
    RelativeSeconds(i64),
}

impl ExpireSpec {
    pub fn to_jcs_value(&self) -> Value {
        match self {
            Self::None => serde_json::json!({ "kind": "none" }),
            Self::Absolute(ts) => serde_json::json!({ "kind": "absolute", "expires_at": ts }),
            Self::RelativeSeconds(secs) => {
                serde_json::json!({ "kind": "relative", "expire_after_seconds": secs })
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TimerPayloadInput {
    pub kind: String,
    pub subject_ref: String,
    pub summary: String,
    pub details: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ScheduleTimerInput {
    pub request_id: String,
    pub consumer_id: String,
    pub pinned_session_ref: Option<SessionRef>,
    pub schedule_spec: ScheduleSpec,
    pub grace_seconds: i64,
    pub expire_spec: ExpireSpec,
    pub allow_late_open_wake: bool,
    pub requested_policy: Policy,
    pub payload: TimerPayloadInput,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleTimerResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_incarnation_id: String,
    pub timer_id: String,
    pub occurrence_id: String,
    pub consumer_id: String,
    pub pinned_session_ref: Option<SessionRef>,
    pub requested_policy: Policy,
    pub resume_grant_id: Option<String>,
    pub fire_at: String,
    pub grace_seconds: i64,
    pub grace_until: String,
    pub expires_at: Option<String>,
    pub allow_late_open_wake: bool,
    pub state: TimerState,
    pub duplicate: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimerSummary {
    pub timer_id: String,
    pub occurrence_id: String,
    pub consumer_id: String,
    pub target_kind: TargetKind,
    pub pinned_session_ref: Option<SessionRef>,
    pub requested_policy: Policy,
    pub resume_grant_id: Option<String>,
    pub fire_at: String,
    pub grace_seconds: i64,
    pub grace_until: String,
    pub expires_at: Option<String>,
    pub allow_late_open_wake: bool,
    pub state: TimerState,
    pub kind: String,
    pub subject_ref: String,
    pub summary: String,
    pub created_at: String,
    pub settled_at: Option<String>,
    pub delivery_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub downgrade_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimerDetail {
    pub timer_id: String,
    pub occurrence_id: String,
    pub consumer_id: String,
    pub target_kind: TargetKind,
    pub pinned_session_ref: Option<SessionRef>,
    pub requested_policy: Policy,
    pub resume_grant_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_grant_state: Option<ResumeGrantState>,
    pub schedule_spec: ScheduleSpec,
    pub fire_at: String,
    pub grace_seconds: i64,
    pub grace_until: String,
    pub expires_at: Option<String>,
    pub allow_late_open_wake: bool,
    pub state: TimerState,
    pub kind: String,
    pub subject_ref: String,
    pub summary: String,
    pub details: Map<String, Value>,
    pub created_at: String,
    pub settled_at: Option<String>,
    pub delivery_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub downgrade_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimerListResponse {
    pub protocol_version: u64,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_health: Option<StoreHealth>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daemon_phase: Option<DaemonPhase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_incarnation_id: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timers: Option<Vec<TimerSummary>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after_fire_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_after_timer_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_more: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TimerShowResponse {
    pub protocol_version: u64,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_health: Option<StoreHealth>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub daemon_phase: Option<DaemonPhase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_incarnation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timer: Option<TimerDetail>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelTimerResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_incarnation_id: String,
    pub timer_id: String,
    pub occurrence_id: String,
    pub state: TimerState,
    pub settled_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachMode {
    OrdinaryReopen,
    Reconnect,
    ResumeHandoff,
}

impl AttachMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OrdinaryReopen => "ordinary_reopen",
            Self::Reconnect => "reconnect",
            Self::ResumeHandoff => "resume_handoff",
        }
    }
}

impl FromStr for AttachMode {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "ordinary_reopen" => Ok(Self::OrdinaryReopen),
            "reconnect" => Ok(Self::Reconnect),
            "resume_handoff" => Ok(Self::ResumeHandoff),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid attach_mode '{}'; expected ordinary_reopen, reconnect, or resume_handoff.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SurfaceVisibility {
    ActiveView,
    BackgroundTab,
    HeadlessOwned,
    ServerOnly,
}

impl SurfaceVisibility {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ActiveView => "active_view",
            Self::BackgroundTab => "background_tab",
            Self::HeadlessOwned => "headless_owned",
            Self::ServerOnly => "server_only",
        }
    }

    pub fn is_wake_eligible(self) -> bool {
        matches!(self, Self::ActiveView | Self::HeadlessOwned)
    }
}

impl FromStr for SurfaceVisibility {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "active_view" => Ok(Self::ActiveView),
            "background_tab" => Ok(Self::BackgroundTab),
            "headless_owned" => Ok(Self::HeadlessOwned),
            "server_only" => Ok(Self::ServerOnly),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid surface_visibility '{}'; expected active_view, background_tab, headless_owned, or server_only.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservedEvidence {
    HostEnqueueAccepted = 1,
    HostTurnStarted = 2,
    PayloadMarkerObserved = 3,
    ProviderResponseObserved = 4,
}

impl ObservedEvidence {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::HostEnqueueAccepted => "host_enqueue_accepted",
            Self::HostTurnStarted => "host_turn_started",
            Self::PayloadMarkerObserved => "payload_marker_observed",
            Self::ProviderResponseObserved => "provider_response_observed",
        }
    }
}

impl fmt::Display for ObservedEvidence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ObservedEvidence {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "host_enqueue_accepted" => Ok(Self::HostEnqueueAccepted),
            "host_turn_started" => Ok(Self::HostTurnStarted),
            "payload_marker_observed" => Ok(Self::PayloadMarkerObserved),
            "provider_response_observed" => Ok(Self::ProviderResponseObserved),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid observed_evidence '{}'; expected host_enqueue_accepted, host_turn_started, payload_marker_observed, or provider_response_observed.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LocalReadiness {
    #[default]
    Unknown,
    Ready,
    Busy,
    Draft,
    WaitingApproval,
    UiPrompt,
    QueuedInput,
    Preflight,
    StagedRevert,
    HostReserved,
    Cooldown,
    DraftUnknown,
}

impl LocalReadiness {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Ready => "ready",
            Self::Busy => "busy",
            Self::Draft => "draft",
            Self::WaitingApproval => "waiting_approval",
            Self::UiPrompt => "ui_prompt",
            Self::QueuedInput => "queued_input",
            Self::Preflight => "preflight",
            Self::StagedRevert => "staged_revert",
            Self::HostReserved => "host_reserved",
            Self::Cooldown => "cooldown",
            Self::DraftUnknown => "draft_unknown",
        }
    }
}

impl fmt::Display for LocalReadiness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for LocalReadiness {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "unknown" => Ok(Self::Unknown),
            "ready" => Ok(Self::Ready),
            "busy" => Ok(Self::Busy),
            "draft" => Ok(Self::Draft),
            "waiting_approval" => Ok(Self::WaitingApproval),
            "ui_prompt" => Ok(Self::UiPrompt),
            "queued_input" => Ok(Self::QueuedInput),
            "preflight" => Ok(Self::Preflight),
            "staged_revert" => Ok(Self::StagedRevert),
            "host_reserved" => Ok(Self::HostReserved),
            "cooldown" => Ok(Self::Cooldown),
            "draft_unknown" => Ok(Self::DraftUnknown),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid local_readiness '{}'.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionLeaseRole {
    Owner,
    Standby,
}

impl SessionLeaseRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Owner => "owner",
            Self::Standby => "standby",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptState {
    Claimed,
    Dispatching,
    Admitted,
    Confirmed,
    Deferred,
    Dropped,
    Unconfirmed,
    Interrupted,
    RecoveredDismissed,
    RecoveredRetried,
    Failed,
}

impl AttemptState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Claimed => "claimed",
            Self::Dispatching => "dispatching",
            Self::Admitted => "admitted",
            Self::Confirmed => "confirmed",
            Self::Deferred => "deferred",
            Self::Dropped => "dropped",
            Self::Unconfirmed => "unconfirmed",
            Self::Interrupted => "interrupted",
            Self::RecoveredDismissed => "recovered_dismissed",
            Self::RecoveredRetried => "recovered_retried",
            Self::Failed => "failed",
        }
    }

    pub fn is_in_flight(self) -> bool {
        matches!(self, Self::Claimed | Self::Dispatching | Self::Admitted)
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Confirmed
                | Self::Deferred
                | Self::Dropped
                | Self::Unconfirmed
                | Self::RecoveredDismissed
                | Self::RecoveredRetried
                | Self::Failed
        )
    }
}

impl fmt::Display for AttemptState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AttemptState {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "claimed" => Ok(Self::Claimed),
            "dispatching" => Ok(Self::Dispatching),
            "admitted" => Ok(Self::Admitted),
            "confirmed" => Ok(Self::Confirmed),
            "deferred" => Ok(Self::Deferred),
            "dropped" => Ok(Self::Dropped),
            "unconfirmed" => Ok(Self::Unconfirmed),
            "interrupted" => Ok(Self::Interrupted),
            "recovered_dismissed" => Ok(Self::RecoveredDismissed),
            "recovered_retried" => Ok(Self::RecoveredRetried),
            "failed" => Ok(Self::Failed),
            _ => Err(ApiError::new(
                ErrorCode::CorruptStore,
                format!("Invalid attempt state '{}' in store.", s),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnOutcome {
    Completed,
    Failed,
    Aborted,
    Unknown,
}

impl TurnOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Aborted => "aborted",
            Self::Unknown => "unknown",
        }
    }
}

impl FromStr for TurnOutcome {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "aborted" => Ok(Self::Aborted),
            "unknown" => Ok(Self::Unknown),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid turn_outcome '{}'; expected completed, failed, aborted, or unknown.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WakeReportOutcome {
    Admitted,
    Dropped,
    Failed,
    Unconfirmed,
}

impl FromStr for WakeReportOutcome {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "admitted" => Ok(Self::Admitted),
            "dropped" => Ok(Self::Dropped),
            "failed" => Ok(Self::Failed),
            "unconfirmed" => Ok(Self::Unconfirmed),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid wake.report outcome '{}'; expected admitted, dropped, failed, or unconfirmed.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoverDisposition {
    Dismiss,
    Retry,
}

impl FromStr for RecoverDisposition {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "dismiss" => Ok(Self::Dismiss),
            "retry" => Ok(Self::Retry),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid disposition '{}'; expected dismiss or retry.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClearStopSource {
    HumanTurn,
    OperatorClear,
}

impl FromStr for ClearStopSource {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "human_turn" => Ok(Self::HumanTurn),
            "operator_clear" => Ok(Self::OperatorClear),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid clear_stop source '{}'; expected human_turn or operator_clear.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capabilities {
    #[serde(default = "default_true")]
    pub pull: bool,
    #[serde(default)]
    pub notify_passive: bool,
    #[serde(default)]
    pub notify_next_turn: bool,
    #[serde(default)]
    pub same_chat_wake: bool,
    #[serde(default)]
    pub closed_session_resume: bool,
    #[serde(default)]
    pub draft_detection: bool,
    #[serde(default = "default_confirmation_threshold")]
    pub confirmation_threshold: ObservedEvidence,
}

fn default_true() -> bool {
    true
}

fn default_confirmation_threshold() -> ObservedEvidence {
    ObservedEvidence::HostTurnStarted
}

impl Default for Capabilities {
    /// Fail-closed passive defaults (`docs/protocol.md` D2): an attachment that declares no
    /// capabilities is pull-only and never wake-eligible.
    fn default() -> Self {
        Self {
            pull: true,
            notify_passive: false,
            notify_next_turn: false,
            same_chat_wake: false,
            closed_session_resume: false,
            draft_detection: false,
            confirmation_threshold: ObservedEvidence::HostTurnStarted,
        }
    }
}

impl Capabilities {
    /// Convenience preset for an interactive host declaring both `same_chat_wake` and
    /// `draft_detection` with correlated payload-marker confirmation.
    pub fn interactive_wake_capable() -> Self {
        Self {
            pull: true,
            notify_passive: true,
            notify_next_turn: false,
            same_chat_wake: true,
            closed_session_resume: false,
            draft_detection: true,
            confirmation_threshold: ObservedEvidence::PayloadMarkerObserved,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerBaseline {
    pub wake_baseline_id: u64,
    pub cursor: u64,
    pub unread_count: u64,
    pub new_unread_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionAttachRequest {
    pub attach_mode: AttachMode,
    pub session_ref: SessionRef,
    pub consumer_ids: Vec<String>,
    pub surface_mode: String,
    pub surface_visibility: SurfaceVisibility,
    pub capabilities: Capabilities,
    pub local_readiness: LocalReadiness,
    pub guard_reason: Option<String>,
    pub continuity_token: Option<String>,
    pub handoff_token: Option<String>,
    pub expected_store_incarnation_id: Option<String>,
    pub lease_ttl_seconds: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionAttachResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_incarnation_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub continuity_token: String,
    pub session_lease: SessionLeaseRole,
    pub lease_expires_at: String,
    pub session_stopped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handoff_attempt_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handoff_attempt: Option<HandoffAttemptInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detached_resume_delivery_ids: Option<Vec<u64>>,
    pub baselines: BTreeMap<String, ConsumerBaseline>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffAttemptInfo {
    pub attempt_id: String,
    pub consumer_id: String,
    pub occurrence_id: String,
    pub wake_nonce: String,
    pub delivery_ids: Vec<u64>,
    pub notice_text: String,
    pub state: AttemptState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionHeartbeatRequest {
    pub expected_store_incarnation_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub request_ownership: bool,
    pub local_readiness: Option<LocalReadiness>,
    pub guard_reason: Option<String>,
    pub surface_visibility: Option<SurfaceVisibility>,
    pub lease_ttl_seconds: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionHeartbeatResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub session_lease: SessionLeaseRole,
    pub lease_expires_at: String,
    pub local_readiness: LocalReadiness,
    pub session_stopped: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRebindRequest {
    pub expected_store_incarnation_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub consumer_ids: Vec<String>,
    pub requires_reopen: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRebindResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_incarnation_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub session_lease: SessionLeaseRole,
    pub requires_reopen: bool,
    pub baselines: BTreeMap<String, ConsumerBaseline>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionDetachRequest {
    pub expected_store_incarnation_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionDetachResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub session_lease_released: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionStopResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub session_ref: SessionRef,
    pub session_stopped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeClaimRequest {
    pub expected_store_incarnation_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub consumer_id: String,
    pub occurrence_id: Option<String>,
    pub local_readiness: Option<LocalReadiness>,
    pub guard_reason: Option<String>,
    pub claim_ttl_seconds: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeClaimResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub claimed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub defer_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<AttemptState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wake_nonce: Option<String>,
    pub delivery_ids: Vec<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notice_text: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeDeferRequest {
    pub expected_store_incarnation_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub consumer_id: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeDeferResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub deferred: bool,
    pub consumer_id: String,
    pub reason: String,
    pub pending_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeMarkDispatchingRequest {
    pub expected_store_incarnation_id: String,
    pub attempt_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeMarkDispatchingResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub attempt_id: String,
    pub state: AttemptState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeReleaseUnsentRequest {
    pub expected_store_incarnation_id: String,
    pub attempt_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeReleaseUnsentResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub attempt_id: String,
    pub state: AttemptState,
    pub released_delivery_ids: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeReportRequest {
    pub expected_store_incarnation_id: String,
    pub attempt_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub outcome: WakeReportOutcome,
    pub observed_evidence: Option<ObservedEvidence>,
    pub host_ref: Option<String>,
    pub error_code: Option<String>,
    pub reason: Option<String>,
    pub stop_session: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeReportResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub attempt_id: String,
    pub state: AttemptState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub released_delivery_ids: Option<Vec<u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suppressed_delivery_ids: Option<Vec<u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unread_count: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfirmationCorrelation {
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wake_nonce: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_turn_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeConfirmRequest {
    pub expected_store_incarnation_id: String,
    pub attempt_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub observed_evidence: ObservedEvidence,
    pub correlation: ConfirmationCorrelation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeConfirmResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub attempt_id: String,
    pub state: AttemptState,
    pub confirmed_delivery_ids: Vec<u64>,
    pub unread_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeTurnSettledRequest {
    pub expected_store_incarnation_id: String,
    pub attempt_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub turn_outcome: TurnOutcome,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeTurnSettledResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub attempt_id: String,
    pub state: AttemptState,
    pub turn_outcome: TurnOutcome,
    pub unread_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeRecoverRequest {
    pub expected_store_incarnation_id: String,
    pub consumer_id: String,
    pub attempt_id: String,
    pub disposition: RecoverDisposition,
    pub verified_old_sender_stopped: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeRecoverResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub attempt_id: String,
    pub state: AttemptState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suppressed_delivery_ids: Option<Vec<u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requeued_delivery_ids: Option<Vec<u64>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeHandoffSeed {
    pub attempt_id: String,
    pub owner_epoch: u64,
    pub handoff_token: String,
    pub wake_nonce: String,
    pub delivery_ids: Vec<u64>,
    pub expires_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachmentDiagnostic {
    pub attachment_id: String,
    pub binding_revision: u64,
    pub role: SessionLeaseRole,
    pub surface_mode: String,
    pub surface_visibility: SurfaceVisibility,
    pub local_readiness: LocalReadiness,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub guard_reason: Option<String>,
    pub requires_reopen: bool,
    pub lease_expires_at: String,
    pub consumer_baselines: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptSummaryDiagnostic {
    pub attempt_id: String,
    pub state: AttemptState,
    pub attachment_id: String,
    pub consumer_id: String,
    pub owner_epoch: u64,
    pub delivery_ids: Vec<u64>,
    pub created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dispatched_at: Option<String>,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastConfirmationDiagnostic {
    pub attempt_id: String,
    pub consumer_id: String,
    pub attachment_id: String,
    pub delivery_ids: Vec<u64>,
    pub observed_evidence: ObservedEvidence,
    pub confirmed_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_outcome: Option<TurnOutcome>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionDiagnostic {
    pub session_ref: SessionRef,
    pub owner_epoch: u64,
    pub owner_attachment_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_lease_expires_at: Option<String>,
    pub owner_lease_expired: bool,
    pub session_stopped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped_at: Option<String>,
    pub active_attachments: Vec<AttachmentDiagnostic>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_flight_attempt: Option<AttemptSummaryDiagnostic>,
    pub interrupted_attempts: Vec<AttemptSummaryDiagnostic>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_confirmation: Option<LastConfirmationDiagnostic>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detached_launch: Option<DetachedLaunchDiagnostic>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetachedLaunchDiagnostic {
    pub launch_id: String,
    pub launcher_id: String,
    pub occurrence_id: String,
    pub delivery_id: u64,
    pub surface_kind: String,
    pub state: String,
    pub attach_deadline_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attached_attachment_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub surface_exit_code: Option<i32>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingWorkDiagnostic {
    pub consumer_id: String,
    pub cursor: u64,
    pub unread_count: u64,
    pub pending_wake_count: u64,
    pub pending_delivery_ids: Vec<u64>,
    pub claimed_count: u64,
    pub dispatching_count: u64,
    pub admitted_count: u64,
    pub interrupted_count: u64,
    pub suppressed_unconfirmed_count: u64,
    pub confirmed_count: u64,
    pub failed_terminal_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuppressedAttemptDiagnostic {
    pub recorded_at: String,
    pub consumer_id: String,
    pub session_ref: SessionRef,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attachment_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    pub reason: String,
    pub delivery_ids: Vec<u64>,
    pub repeat_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WakeDiagnosticsResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_health: StoreHealth,
    pub daemon_phase: DaemonPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_incarnation_id: Option<Option<String>>,
    pub sessions: Vec<SessionDiagnostic>,
    pub pending_work: Vec<PendingWorkDiagnostic>,
    pub suppressed_attempts: Vec<SuppressedAttemptDiagnostic>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloResponse {
    pub control: u64,
    pub ok: bool,
    pub protocol_version: u64,
    pub min_supported_version: u64,
    pub max_supported_version: u64,
    pub service_instance_id: String,
    pub service_generation: u64,
    pub schema_version: i32,
    pub store_incarnation_id: Option<String>,
    pub dedupe_retained_since: Option<String>,
    pub store_health: StoreHealth,
    pub daemon_phase: DaemonPhase,
    pub features: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExclusionMechanism {
    SqliteDeleteSharedExclusive,
    FlockContinuous,
}

impl ExclusionMechanism {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SqliteDeleteSharedExclusive => "sqlite_delete_shared_exclusive",
            Self::FlockContinuous => "flock_continuous",
        }
    }
}

impl fmt::Display for ExclusionMechanism {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ExclusionMechanism {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "sqlite_delete_shared_exclusive" => Ok(Self::SqliteDeleteSharedExclusive),
            "flock_continuous" => Ok(Self::FlockContinuous),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid exclusion_mechanism '{}'; expected sqlite_delete_shared_exclusive or flock_continuous.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LockHandoffMode {
    #[default]
    LauncherHeldExclusive,
    InheritedLockFd,
}

impl LockHandoffMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LauncherHeldExclusive => "launcher_held_exclusive",
            Self::InheritedLockFd => "inherited_lock_fd",
        }
    }
}

impl fmt::Display for LockHandoffMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for LockHandoffMode {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "launcher_held_exclusive" => Ok(Self::LauncherHeldExclusive),
            "inherited_lock_fd" => Ok(Self::InheritedLockFd),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid handoff_mode '{}'; expected launcher_held_exclusive or inherited_lock_fd.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LauncherStdinMode {
    #[default]
    Null,
    KeepOpen,
}

impl LauncherStdinMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::KeepOpen => "keep_open",
        }
    }
}

impl fmt::Display for LauncherStdinMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for LauncherStdinMode {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "null" => Ok(Self::Null),
            "keep_open" => Ok(Self::KeepOpen),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid stdin_mode '{}'; expected null or keep_open.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResumeLaunchMode {
    #[default]
    Supervised,
    Detached,
}

impl ResumeLaunchMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Supervised => "supervised",
            Self::Detached => "detached",
        }
    }
}

impl fmt::Display for ResumeLaunchMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ResumeLaunchMode {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "supervised" => Ok(Self::Supervised),
            "detached" => Ok(Self::Detached),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid resume launch mode '{}'; expected supervised or detached.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalSurfaceKind {
    Rex,
    Tmux,
    Zellij,
    Ghostty,
    Custom,
}

impl TerminalSurfaceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Rex => "rex",
            Self::Tmux => "tmux",
            Self::Zellij => "zellij",
            Self::Ghostty => "ghostty",
            Self::Custom => "custom",
        }
    }
}

impl fmt::Display for TerminalSurfaceKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TerminalSurfaceKind {
    type Err = ApiError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "rex" => Ok(Self::Rex),
            "tmux" => Ok(Self::Tmux),
            "zellij" => Ok(Self::Zellij),
            "ghostty" => Ok(Self::Ghostty),
            "custom" => Ok(Self::Custom),
            _ => Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Invalid terminal surface '{}'; expected rex, tmux, zellij, ghostty, or custom.",
                    crate::validate::sanitize_for_display(s)
                ),
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterExclusionInfo {
    pub exclusion_key: String,
    pub mechanism: ExclusionMechanism,
    pub held_by_launcher: bool,
    pub handoff_mode: LockHandoffMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRegistrationRecord {
    pub session_ref: SessionRef,
    pub consumer_id: String,
    pub workspace_path: String,
    pub session_path: String,
    pub exclusion_key: String,
    pub exclusion_mechanism: ExclusionMechanism,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub launcher_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface_context: Option<Map<String, Value>>,
    pub archived: bool,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeRegisterRequest {
    pub session_ref: SessionRef,
    pub consumer_id: String,
    pub workspace_path: String,
    #[serde(default)]
    pub session_path: String,
    pub exclusion_key: String,
    pub exclusion_mechanism: ExclusionMechanism,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launcher_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface_context: Option<Map<String, Value>>,
    #[serde(default)]
    pub archived: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeRegisterResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_incarnation_id: String,
    pub registration: SessionRegistrationRecord,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeUnregisterRequest {
    pub expected_store_incarnation_id: String,
    pub session_ref: SessionRef,
    #[serde(default)]
    pub archive_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeUnregisterResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_incarnation_id: String,
    pub session_ref: SessionRef,
    pub removed: bool,
    pub archived: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeListResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_health: StoreHealth,
    pub daemon_phase: DaemonPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_incarnation_id: Option<Option<String>>,
    pub registrations: Vec<SessionRegistrationRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeClaimRequest {
    pub expected_store_incarnation_id: String,
    pub launcher_id: String,
    pub occurrence_id: String,
    pub resume_grant_id: String,
    pub session_ref: SessionRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_exclusion: Option<WriterExclusionInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_ttl_seconds: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedResumeTarget {
    pub harness: String,
    pub host_profile: String,
    pub session_id: String,
    pub source: String,
    pub workspace_path: String,
    pub session_path: String,
    pub exclusion_key: String,
    pub exclusion_mechanism: ExclusionMechanism,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub launcher_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface_context: Option<Map<String, Value>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeClaimResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub attempt_id: String,
    pub owner_epoch: u64,
    pub grant_state: String,
    pub handoff_token: String,
    pub state: AttemptState,
    pub delivery_ids: Vec<u64>,
    pub wake_nonce: String,
    pub notice_text: String,
    pub resolved_target: ResolvedResumeTarget,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingResumeCandidate {
    pub delivery_id: u64,
    pub occurrence_id: String,
    pub timer_id: String,
    pub resume_grant_id: String,
    pub consumer_id: String,
    pub session_ref: SessionRef,
    pub grace_until: String,
    pub grant_expires_at: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved_launcher_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_mode: Option<ResumeLaunchMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface_kind: Option<TerminalSurfaceKind>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumePendingResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub store_health: StoreHealth,
    pub daemon_phase: DaemonPhase,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_incarnation_id: Option<Option<String>>,
    pub candidates: Vec<PendingResumeCandidate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeDispatchOutcome {
    pub occurrence_id: String,
    pub delivery_id: u64,
    pub consumer_id: String,
    pub session_ref: SessionRef,
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub launcher_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_mode: Option<ResumeLaunchMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface_kind: Option<TerminalSurfaceKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attach_deadline_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_state: Option<AttemptState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child_exit_code: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeRunResponse {
    pub protocol_version: u64,
    pub ok: bool,
    pub observed_at: String,
    pub results: Vec<ResumeDispatchOutcome>,
}
