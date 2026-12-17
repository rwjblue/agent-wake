use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::fmt;
use std::str::FromStr;

use crate::error::{ApiError, ErrorCode};

pub const PROTOCOL_VERSION: u64 = 1;
pub const SCHEMA_VERSION: i32 = 2;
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
