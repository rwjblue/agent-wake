use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

use crate::model::PROTOCOL_VERSION;

/// Canonical typed error codes from `docs/protocol.md` §4.5.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    UnsupportedProtocolVersion,
    UnsupportedSchemaVersion,
    UnsupportedFeature,
    CorruptStore,
    StoreUnreadable,
    StoreIdentityMismatch,
    ServiceInstanceMismatch,
    ServiceUnavailable,
    IdempotencyConflict,
    InvalidPayload,
    InvalidDeadline,
    InvalidCursor,
    ConsumerUnauthorized,
    PolicyCeilingExceeded,
    ReservedNamespace,
    UnboundCaller,
    NotFound,
    TimerAlreadySettled,
    StaleOwnerEpoch,
    StaleBindingRevision,
    StaleAttempt,
    LeaseHeldByOther,
    SessionMismatch,
    SessionStopped,
    SessionLockedLive,
    SessionArchived,
    ResumeUnauthorized,
    ResumeUnsupported,
    WakeInterruptedRecoveryRequired,
}

impl ErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnsupportedProtocolVersion => "unsupported_protocol_version",
            Self::UnsupportedSchemaVersion => "unsupported_schema_version",
            Self::UnsupportedFeature => "unsupported_feature",
            Self::CorruptStore => "corrupt_store",
            Self::StoreUnreadable => "store_unreadable",
            Self::StoreIdentityMismatch => "store_identity_mismatch",
            Self::ServiceInstanceMismatch => "service_instance_mismatch",
            Self::ServiceUnavailable => "service_unavailable",
            Self::IdempotencyConflict => "idempotency_conflict",
            Self::InvalidPayload => "invalid_payload",
            Self::InvalidDeadline => "invalid_deadline",
            Self::InvalidCursor => "invalid_cursor",
            Self::ConsumerUnauthorized => "consumer_unauthorized",
            Self::PolicyCeilingExceeded => "policy_ceiling_exceeded",
            Self::ReservedNamespace => "reserved_namespace",
            Self::UnboundCaller => "unbound_caller",
            Self::NotFound => "not_found",
            Self::TimerAlreadySettled => "timer_already_settled",
            Self::StaleOwnerEpoch => "stale_owner_epoch",
            Self::StaleBindingRevision => "stale_binding_revision",
            Self::StaleAttempt => "stale_attempt",
            Self::LeaseHeldByOther => "lease_held_by_other",
            Self::SessionMismatch => "session_mismatch",
            Self::SessionStopped => "session_stopped",
            Self::SessionLockedLive => "session_locked_live",
            Self::SessionArchived => "session_archived",
            Self::ResumeUnauthorized => "resume_unauthorized",
            Self::ResumeUnsupported => "resume_unsupported",
            Self::WakeInterruptedRecoveryRequired => "wake_interrupted_recovery_required",
        }
    }

    pub fn is_retryable(self) -> bool {
        matches!(
            self,
            Self::ServiceInstanceMismatch
                | Self::ServiceUnavailable
                | Self::LeaseHeldByOther
                | Self::SessionStopped
                | Self::SessionLockedLive
        )
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    pub code: ErrorCode,
    pub retryable: bool,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    pub code: ErrorCode,
    pub retryable: bool,
    pub message: String,
    pub details: Option<Value>,
}

impl ApiError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            retryable: code.is_retryable(),
            message: message.into(),
            details: None,
        }
    }

    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    pub fn to_wire_response(&self) -> Value {
        let mut error = serde_json::Map::new();
        error.insert("code".into(), Value::String(self.code.as_str().into()));
        error.insert("retryable".into(), Value::Bool(self.retryable));
        error.insert("message".into(), Value::String(self.message.clone()));
        if let Some(details) = &self.details {
            error.insert("details".into(), details.clone());
        }
        serde_json::json!({
            "protocol_version": PROTOCOL_VERSION,
            "ok": false,
            "error": Value::Object(error),
        })
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ApiError {}

pub type Result<T> = std::result::Result<T, ApiError>;
