use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::Path;

use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{Policy, SessionRef};
use crate::paths::{ProfilePaths, open_private_rw, set_file_private_perms};
use crate::validate::{
    sanitize_for_display, validate_consumer_id, validate_producer_namespace, validate_session_ref,
};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProfileConfig {
    #[serde(default)]
    pub producers: BTreeMap<String, RegisteredProducerConfig>,
    #[serde(default)]
    pub bound_callers: BTreeMap<String, BoundCallerConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegisteredProducerConfig {
    pub producer_namespace: String,
    pub policy_ceiling: Policy,
    pub allowed_consumers: Vec<String>,
    /// Producers are publish-only by default (`docs/protocol.md` §7.3).
    /// Set `allow_read: true` in local config only when a producer explicitly needs read access.
    #[serde(default)]
    pub allow_read: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BoundCallerConfig {
    pub consumer_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_namespace: Option<String>,
    #[serde(default = "default_bound_policy_ceiling")]
    pub policy_ceiling: Policy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_ref: Option<SessionRef>,
    /// Explicitly enabled by the local operator to allow this bound session caller to mint
    /// bounded single-use `resume_if_closed` timer grants for its own `session_ref` (`docs/protocol.md` §7.3).
    #[serde(default)]
    pub allow_resume_grants: bool,
}

fn default_bound_policy_ceiling() -> Policy {
    Policy::WakeIfOpen
}

impl ProfileConfig {
    pub fn load_optional(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = fs::read_to_string(path).map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!("Failed to read config '{}': {}", path.display(), e),
            )
        })?;
        let cfg: Self = serde_json::from_str(&raw).map_err(|e| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                format!("Invalid local config JSON '{}': {}", path.display(), e),
            )
        })?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn save_private(&self, paths: &ProfilePaths) -> Result<()> {
        self.validate()?;
        paths.ensure_private_dirs()?;
        let encoded = serde_json::to_string_pretty(self).map_err(|e| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                format!("Failed to serialize config: {}", e),
            )
        })?;
        let tmp_path = paths.profile_dir.join("config.json.tmp");
        {
            let mut file = open_private_rw(&tmp_path)?;
            file.set_len(0).map_err(|e| {
                ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!("Failed to truncate temp config: {}", e),
                )
            })?;
            file.write_all(encoded.as_bytes()).map_err(|e| {
                ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!("Failed to write temp config: {}", e),
                )
            })?;
            file.write_all(b"\n").map_err(|e| {
                ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!("Failed to finish temp config: {}", e),
                )
            })?;
            file.sync_all().map_err(|e| {
                ApiError::new(
                    ErrorCode::StoreUnreadable,
                    format!("Failed to sync temp config: {}", e),
                )
            })?;
        }
        fs::rename(&tmp_path, &paths.config_path).map_err(|e| {
            ApiError::new(
                ErrorCode::StoreUnreadable,
                format!(
                    "Failed to persist config '{}': {}",
                    paths.config_path.display(),
                    e
                ),
            )
        })?;
        set_file_private_perms(&paths.config_path)?;
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        for (name, p) in &self.producers {
            if name.is_empty() || name.len() > 128 {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Producer config key must be 1..=128 bytes.",
                ));
            }
            validate_producer_namespace(&p.producer_namespace, false)?;
            if p.policy_ceiling == Policy::ResumeIfClosed {
                return Err(ApiError::new(
                    ErrorCode::ResumeUnauthorized,
                    format!(
                        "Registered producer '{}' cannot have policy_ceiling 'resume_if_closed'.",
                        sanitize_for_display(name)
                    ),
                ));
            }
            for consumer in &p.allowed_consumers {
                validate_consumer_id(consumer)?;
            }
        }
        for (name, b) in &self.bound_callers {
            if name.is_empty() || name.len() > 128 {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Bound caller config key must be 1..=128 bytes.",
                ));
            }
            validate_consumer_id(&b.consumer_id)?;
            if let Some(ns) = &b.producer_namespace {
                validate_producer_namespace(ns, false)?;
            }
            if b.policy_ceiling == Policy::ResumeIfClosed {
                return Err(ApiError::new(
                    ErrorCode::ResumeUnauthorized,
                    format!(
                        "Bound caller '{}' cannot have policy_ceiling 'resume_if_closed'.",
                        sanitize_for_display(name)
                    ),
                ));
            }
            if b.allow_resume_grants && b.policy_ceiling < Policy::WakeIfOpen {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!(
                        "Bound caller '{}' cannot enable allow_resume_grants with policy_ceiling '{}' below 'wake_if_open'.",
                        sanitize_for_display(name),
                        b.policy_ceiling
                    ),
                ));
            }
            if let Some(sr) = &b.session_ref {
                validate_session_ref(sr)?;
            }
        }
        Ok(())
    }
}

/// Locally grounded caller authority boundary (`docs/protocol.md` §7.3).
/// Never derived from untrusted JSON fields inside wire requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerContext {
    LocalOperatorCli {
        producer_namespace: String,
    },
    RegisteredProducer {
        name: String,
        producer_namespace: String,
        policy_ceiling: Policy,
        allowed_consumers: Vec<String>,
        allow_read: bool,
    },
    BoundAgent {
        consumer_id: String,
        producer_namespace: String,
        policy_ceiling: Policy,
        session_ref: Option<SessionRef>,
        allow_resume_grants: bool,
    },
    /// Internal scheduler path reserved for AW-09 (`agent-wake:scheduler`).
    InternalScheduler,
}

impl CallerContext {
    pub fn local_operator(producer_namespace: Option<&str>) -> Result<Self> {
        let ns = producer_namespace.unwrap_or("operator");
        validate_producer_namespace(ns, false)?;
        Ok(Self::LocalOperatorCli {
            producer_namespace: ns.to_string(),
        })
    }

    pub fn from_registered_producer(config: &ProfileConfig, name: &str) -> Result<Self> {
        let Some(p) = config.producers.get(name) else {
            return Err(ApiError::new(
                ErrorCode::UnboundCaller,
                format!(
                    "Registered producer '{}' is not configured in local profile config.",
                    sanitize_for_display(name)
                ),
            ));
        };
        validate_producer_namespace(&p.producer_namespace, false)?;
        Ok(Self::RegisteredProducer {
            name: name.to_string(),
            producer_namespace: p.producer_namespace.clone(),
            policy_ceiling: p.policy_ceiling,
            allowed_consumers: p.allowed_consumers.clone(),
            allow_read: p.allow_read,
        })
    }

    pub fn from_bound_caller_config(config: &ProfileConfig, name: &str) -> Result<Self> {
        let Some(b) = config.bound_callers.get(name) else {
            return Err(ApiError::new(
                ErrorCode::UnboundCaller,
                format!(
                    "Bound caller '{}' is not configured in local profile config.",
                    sanitize_for_display(name)
                ),
            ));
        };
        let ns = b
            .producer_namespace
            .clone()
            .unwrap_or_else(|| format!("bound:{}", name));
        validate_producer_namespace(&ns, false)?;
        Ok(Self::BoundAgent {
            consumer_id: b.consumer_id.clone(),
            producer_namespace: ns,
            policy_ceiling: b.policy_ceiling,
            session_ref: b.session_ref.clone(),
            allow_resume_grants: b.allow_resume_grants,
        })
    }

    pub fn bound_direct(
        consumer_id: &str,
        session_ref: Option<SessionRef>,
        producer_namespace: Option<&str>,
        policy_ceiling: Policy,
    ) -> Result<Self> {
        validate_consumer_id(consumer_id)?;
        if let Some(sr) = &session_ref {
            validate_session_ref(sr)?;
        }
        let ns = producer_namespace.unwrap_or("bound-agent");
        validate_producer_namespace(ns, false)?;
        if policy_ceiling == Policy::ResumeIfClosed {
            return Err(ApiError::new(
                ErrorCode::ResumeUnauthorized,
                "Bound agent caller cannot hold policy ceiling 'resume_if_closed'.",
            ));
        }
        Ok(Self::BoundAgent {
            consumer_id: consumer_id.to_string(),
            producer_namespace: ns.to_string(),
            policy_ceiling,
            session_ref,
            allow_resume_grants: false,
        })
    }

    /// Authorizes `events.publish` and returns the locally grounded `producer_namespace`.
    pub fn authorize_publish(&self, consumer_id: &str, requested_policy: Policy) -> Result<String> {
        match self {
            Self::InternalScheduler => Ok("agent-wake:scheduler".to_string()),
            Self::LocalOperatorCli { producer_namespace } => {
                validate_producer_namespace(producer_namespace, false)?;
                if requested_policy == Policy::ResumeIfClosed {
                    return Err(ApiError::new(
                        ErrorCode::ResumeUnauthorized,
                        "events.publish permits at most wake_if_open; resume_if_closed requires an operator-authorized timer grant.",
                    ));
                }
                Ok(producer_namespace.clone())
            }
            Self::RegisteredProducer {
                name,
                producer_namespace,
                policy_ceiling,
                allowed_consumers,
                ..
            } => {
                validate_producer_namespace(producer_namespace, false)?;
                if !allowed_consumers.iter().any(|c| c == consumer_id) {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Registered producer '{}' is not authorized for consumer '{}'.",
                            sanitize_for_display(name),
                            sanitize_for_display(consumer_id)
                        ),
                    ));
                }
                if requested_policy == Policy::ResumeIfClosed {
                    return Err(ApiError::new(
                        ErrorCode::ResumeUnauthorized,
                        "External publishers may request at most wake_if_open; resume_if_closed requires an operator-authorized timer grant.",
                    ));
                }
                if requested_policy > *policy_ceiling {
                    return Err(ApiError::new(
                        ErrorCode::PolicyCeilingExceeded,
                        format!(
                            "Registered producer '{}' has local policy ceiling '{}' and cannot request '{}'.",
                            sanitize_for_display(name),
                            policy_ceiling,
                            requested_policy
                        ),
                    ));
                }
                Ok(producer_namespace.clone())
            }
            Self::BoundAgent {
                consumer_id: bound_consumer,
                producer_namespace,
                policy_ceiling,
                ..
            } => {
                validate_producer_namespace(producer_namespace, false)?;
                if bound_consumer != consumer_id {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound caller is scoped to consumer '{}' and cannot publish to '{}'.",
                            sanitize_for_display(bound_consumer),
                            sanitize_for_display(consumer_id)
                        ),
                    ));
                }
                if requested_policy == Policy::ResumeIfClosed {
                    return Err(ApiError::new(
                        ErrorCode::ResumeUnauthorized,
                        "events.publish permits at most wake_if_open; resume_if_closed requires an operator-authorized timer grant.",
                    ));
                }
                if requested_policy > *policy_ceiling {
                    return Err(ApiError::new(
                        ErrorCode::PolicyCeilingExceeded,
                        format!(
                            "Bound caller has local policy ceiling '{}' and cannot request '{}'.",
                            policy_ceiling, requested_policy
                        ),
                    ));
                }
                Ok(producer_namespace.clone())
            }
        }
    }

    pub fn authorize_read(&self, consumer_id: &str) -> Result<VisibilityScope> {
        match self {
            Self::LocalOperatorCli { .. } | Self::InternalScheduler => {
                Ok(VisibilityScope::OperatorAll)
            }
            Self::RegisteredProducer {
                name,
                allowed_consumers,
                allow_read,
                ..
            } => {
                if !*allow_read || !allowed_consumers.iter().any(|c| c == consumer_id) {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Registered producer '{}' is not authorized to read consumer '{}'.",
                            sanitize_for_display(name),
                            sanitize_for_display(consumer_id)
                        ),
                    ));
                }
                Ok(VisibilityScope::ConsumerOnly)
            }
            Self::BoundAgent {
                consumer_id: bound_consumer,
                session_ref,
                ..
            } => {
                if bound_consumer != consumer_id {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound caller is scoped to consumer '{}' and cannot access '{}'.",
                            sanitize_for_display(bound_consumer),
                            sanitize_for_display(consumer_id)
                        ),
                    ));
                }
                match session_ref {
                    Some(sr) => Ok(VisibilityScope::ConsumerOrSession(sr.clone())),
                    None => Ok(VisibilityScope::ConsumerOnly),
                }
            }
        }
    }

    pub fn authorize_ack(&self, consumer_id: &str) -> Result<VisibilityScope> {
        match self {
            Self::RegisteredProducer { name, .. } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Registered producer '{}' is forbidden from acknowledging deliveries; only consumers or the local operator may ACK.",
                    sanitize_for_display(name)
                ),
            )),
            Self::LocalOperatorCli { .. } | Self::InternalScheduler => {
                Ok(VisibilityScope::OperatorAll)
            }
            Self::BoundAgent {
                consumer_id: bound_consumer,
                session_ref,
                ..
            } => {
                if bound_consumer != consumer_id {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound caller is scoped to consumer '{}' and cannot ACK '{}'.",
                            sanitize_for_display(bound_consumer),
                            sanitize_for_display(consumer_id)
                        ),
                    ));
                }
                match session_ref {
                    Some(sr) => Ok(VisibilityScope::ConsumerOrSession(sr.clone())),
                    None => Ok(VisibilityScope::ConsumerOnly),
                }
            }
        }
    }

    pub fn authorize_status(&self) -> Result<()> {
        Ok(())
    }

    /// Stable, injective caller principal identifier used for caller-scoped `timers.schedule`
    /// `request_id` uniqueness, bound-caller cancel ownership, and `resume_grants.issuer_principal`.
    pub fn caller_principal(&self) -> String {
        match self {
            Self::LocalOperatorCli { producer_namespace } => {
                serde_json::to_string(&("operator", producer_namespace))
                    .expect("caller principal tuple serialization cannot fail")
            }
            Self::RegisteredProducer { name, .. } => serde_json::to_string(&("producer", name))
                .expect("caller principal tuple serialization cannot fail"),
            Self::BoundAgent {
                consumer_id,
                producer_namespace,
                session_ref,
                ..
            } => match session_ref {
                Some(sr) => serde_json::to_string(&(
                    "bound",
                    producer_namespace,
                    consumer_id,
                    (&sr.harness, &sr.host_profile, &sr.session_id),
                ))
                .expect("caller principal tuple serialization cannot fail"),
                None => serde_json::to_string(&("bound", producer_namespace, consumer_id))
                    .expect("caller principal tuple serialization cannot fail"),
            },
            Self::InternalScheduler => serde_json::to_string(&("internal", "scheduler"))
                .expect("caller principal tuple serialization cannot fail"),
        }
    }

    /// Authorizes `timers.schedule` per `docs/protocol.md` §§6.3 & 7.3 and returns
    /// `(caller_principal, mint_resume_grant)`.
    pub fn authorize_timer_schedule(
        &self,
        consumer_id: &str,
        pinned_session_ref: Option<&SessionRef>,
        requested_policy: Policy,
    ) -> Result<(String, bool)> {
        match self {
            Self::RegisteredProducer { name, .. } => {
                if requested_policy == Policy::ResumeIfClosed {
                    Err(ApiError::new(
                        ErrorCode::ResumeUnauthorized,
                        format!(
                            "Registered producer '{}' is forbidden from scheduling 'resume_if_closed' timers; only the local operator may authorize closed-session resume.",
                            sanitize_for_display(name)
                        ),
                    ))
                } else {
                    Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Registered producer '{}' is not authorized to schedule reminders; producers publish events while operators or bound sessions schedule timers.",
                            sanitize_for_display(name)
                        ),
                    ))
                }
            }
            Self::LocalOperatorCli { .. } | Self::InternalScheduler => {
                if requested_policy == Policy::ResumeIfClosed {
                    if pinned_session_ref.is_none() {
                        return Err(ApiError::new(
                            ErrorCode::ResumeUnsupported,
                            format!(
                                "Consumer '{}' has no resumable saved-session address. Use policy 'inbox_only' or schedule with a pinned saved session_ref.",
                                sanitize_for_display(consumer_id)
                            ),
                        ));
                    }
                    Ok((self.caller_principal(), true))
                } else {
                    Ok((self.caller_principal(), false))
                }
            }
            Self::BoundAgent {
                consumer_id: bound_consumer,
                policy_ceiling,
                session_ref: bound_session,
                allow_resume_grants,
                ..
            } => {
                if bound_consumer != consumer_id {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound caller is scoped to consumer '{}' and cannot schedule timers for '{}'.",
                            sanitize_for_display(bound_consumer),
                            sanitize_for_display(consumer_id)
                        ),
                    ));
                }
                if let Some(req_sr) = pinned_session_ref {
                    match bound_session {
                        Some(bound_sr) if bound_sr == req_sr => {}
                        _ => {
                            return Err(ApiError::new(
                                ErrorCode::SessionMismatch,
                                "Bound caller cannot schedule a timer pinned to a different saved session_ref.",
                            ));
                        }
                    }
                }
                if requested_policy == Policy::ResumeIfClosed {
                    if !*allow_resume_grants {
                        return Err(ApiError::new(
                            ErrorCode::ResumeUnauthorized,
                            "Bound caller is not authorized to schedule 'resume_if_closed' timers without explicit operator enablement in local config.",
                        ));
                    }
                    if *policy_ceiling < Policy::WakeIfOpen {
                        return Err(ApiError::new(
                            ErrorCode::PolicyCeilingExceeded,
                            format!(
                                "Bound caller policy_ceiling '{}' is below 'wake_if_open' and cannot mint 'resume_if_closed' timer grants.",
                                policy_ceiling
                            ),
                        ));
                    }
                    if pinned_session_ref.is_none() {
                        return Err(ApiError::new(
                            ErrorCode::ResumeUnsupported,
                            format!(
                                "Consumer '{}' has no resumable saved-session address. Supply pinned_session_ref or use a non-resume policy.",
                                sanitize_for_display(consumer_id)
                            ),
                        ));
                    }
                    return Ok((self.caller_principal(), true));
                }
                if requested_policy > *policy_ceiling {
                    return Err(ApiError::new(
                        ErrorCode::PolicyCeilingExceeded,
                        format!(
                            "Bound caller has local policy ceiling '{}' and cannot schedule '{}'.",
                            policy_ceiling, requested_policy
                        ),
                    ));
                }
                Ok((self.caller_principal(), false))
            }
        }
    }

    /// Authorizes read/inspect/list access to timers (`timers.list`, `timers.show`).
    pub fn authorize_timer_read(
        &self,
        requested_consumer: Option<&str>,
    ) -> Result<TimerAccessScope> {
        match self {
            Self::LocalOperatorCli { .. } | Self::InternalScheduler => Ok(TimerAccessScope {
                consumer_filter: requested_consumer.map(str::to_string),
                visibility: VisibilityScope::OperatorAll,
            }),
            Self::RegisteredProducer { name, .. } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Registered producer '{}' is not authorized to inspect timers.",
                    sanitize_for_display(name)
                ),
            )),
            Self::BoundAgent {
                consumer_id: bound_consumer,
                session_ref,
                ..
            } => {
                if let Some(req) = requested_consumer
                    && req != bound_consumer
                {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound caller is scoped to consumer '{}' and cannot inspect timers for '{}'.",
                            sanitize_for_display(bound_consumer),
                            sanitize_for_display(req)
                        ),
                    ));
                }
                let visibility = match session_ref {
                    Some(sr) => VisibilityScope::ConsumerOrSession(sr.clone()),
                    None => VisibilityScope::ConsumerOnly,
                };
                Ok(TimerAccessScope {
                    consumer_filter: Some(bound_consumer.clone()),
                    visibility,
                })
            }
        }
    }

    /// Authorizes canceling a timer (`timers.cancel`).
    pub fn authorize_timer_cancel(&self) -> Result<TimerAccessScope> {
        match self {
            Self::LocalOperatorCli { .. } | Self::InternalScheduler => Ok(TimerAccessScope {
                consumer_filter: None,
                visibility: VisibilityScope::OperatorAll,
            }),
            Self::RegisteredProducer { name, .. } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Registered producer '{}' is forbidden from canceling timers.",
                    sanitize_for_display(name)
                ),
            )),
            Self::BoundAgent {
                consumer_id: bound_consumer,
                session_ref,
                ..
            } => {
                let visibility = match session_ref {
                    Some(sr) => VisibilityScope::ConsumerOrSession(sr.clone()),
                    None => VisibilityScope::ConsumerOnly,
                };
                Ok(TimerAccessScope {
                    consumer_filter: Some(bound_consumer.clone()),
                    visibility,
                })
            }
        }
    }
}

/// Access scope for listing, inspecting, or canceling timers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimerAccessScope {
    pub consumer_filter: Option<String>,
    pub visibility: VisibilityScope,
}

/// Controls read and ACK visibility for `target_kind: "session"` deliveries (`docs/protocol.md` §§2.3, 4.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VisibilityScope {
    /// Local operator CLI can inspect/ACK all deliveries on the consumer.
    OperatorAll,
    /// Caller with no `session_ref` sees only `target_kind = "consumer"` deliveries.
    ConsumerOnly,
    /// Caller bound to `session_ref` sees `target_kind = "consumer"` plus its own pinned session deliveries.
    ConsumerOrSession(SessionRef),
}
