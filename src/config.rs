use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::Path;

use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    DEFAULT_RESUME_ATTACH_TIMEOUT_SECONDS, DEFAULT_RESUME_LAUNCHER_TIMEOUT_SECONDS,
    DEFAULT_RESUME_MAX_LAUNCHES_PER_HOUR, ExclusionMechanism, LauncherStdinMode, LockHandoffMode,
    MAX_RESUME_ATTACH_TIMEOUT_SECONDS, MAX_RESUME_LAUNCHER_TIMEOUT_SECONDS,
    MAX_RESUME_LAUNCHES_PER_HOUR, MIN_RESUME_ATTACH_TIMEOUT_SECONDS,
    MIN_RESUME_LAUNCHER_TIMEOUT_SECONDS, Policy, ResumeLaunchMode, SessionRef, TerminalSurfaceKind,
};
use crate::paths::{ProfilePaths, open_private_rw, set_file_private_perms};
use crate::validate::{
    sanitize_for_display, validate_confirmation_timeout_seconds, validate_consumer_id,
    validate_opaque_id, validate_producer_namespace, validate_session_ref, validate_short_token,
};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProfileConfig {
    #[serde(default)]
    pub producers: BTreeMap<String, RegisteredProducerConfig>,
    #[serde(default)]
    pub bound_callers: BTreeMap<String, BoundCallerConfig>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub bound_adapters: BTreeMap<String, BoundAdapterConfig>,
    /// Operator-configured D2 draft-blind and headless-owned wake exemptions keyed by
    /// `(harness, host_profile, surface_mode)` (`docs/protocol.md` §5.3, D2).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wake_surface_policies: Vec<WakeSurfacePolicyConfig>,
    /// Optional service-side confirmation/dispatch timeout override (seconds).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation_timeout_seconds: Option<u64>,
    /// Operator-configured trusted local closed-session resume launchers (`docs/protocol.md` §6.4).
    /// Executable paths, fixed args, and env come strictly from local config — never from events
    /// or timer payloads.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub resume_launchers: BTreeMap<String, ResumeLauncherConfig>,
}

fn default_resume_launcher_timeout_seconds() -> u64 {
    DEFAULT_RESUME_LAUNCHER_TIMEOUT_SECONDS
}

fn default_resume_attach_timeout_seconds() -> u64 {
    DEFAULT_RESUME_ATTACH_TIMEOUT_SECONDS
}

fn default_resume_exclusion_mechanism() -> ExclusionMechanism {
    ExclusionMechanism::SqliteDeleteSharedExclusive
}

fn default_resume_max_launches_per_hour() -> u32 {
    DEFAULT_RESUME_MAX_LAUNCHES_PER_HOUR
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ResumeLauncherConfig {
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_profile: Option<String>,
    #[serde(default)]
    pub mode: ResumeLaunchMode,
    pub executable: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default = "default_resume_exclusion_mechanism")]
    pub exclusion_mechanism: ExclusionMechanism,
    #[serde(default)]
    pub handoff_mode: LockHandoffMode,
    #[serde(default)]
    pub stdin_mode: LauncherStdinMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface: Option<TerminalSurfaceKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub surface_executable: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub surface_args: Vec<String>,
    #[serde(default = "default_resume_attach_timeout_seconds")]
    pub attach_timeout_seconds: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default = "default_resume_launcher_timeout_seconds")]
    pub timeout_seconds: u64,
    #[serde(default = "default_resume_max_launches_per_hour")]
    pub max_launches_per_hour: u32,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl Default for ResumeLauncherConfig {
    fn default() -> Self {
        Self {
            harness: String::new(),
            host_profile: None,
            mode: ResumeLaunchMode::Supervised,
            executable: String::new(),
            args: Vec::new(),
            exclusion_mechanism: default_resume_exclusion_mechanism(),
            handoff_mode: LockHandoffMode::default(),
            stdin_mode: LauncherStdinMode::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: default_resume_attach_timeout_seconds(),
            env: BTreeMap::new(),
            timeout_seconds: default_resume_launcher_timeout_seconds(),
            max_launches_per_hour: default_resume_max_launches_per_hour(),
            enabled: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BoundAdapterConfig {
    pub harness: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_consumers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_ref: Option<SessionRef>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WakeSurfacePolicyConfig {
    pub harness: String,
    pub host_profile: String,
    pub surface_mode: String,
    /// Explicit operator D2 opt-in allowing interactive wakes when `draft_detection == false`.
    #[serde(default)]
    pub allow_wake_without_draft_guard: bool,
    /// Explicit operator opt-in allowing `surface_visibility == "headless_owned"` wakes.
    #[serde(default)]
    pub allow_headless_owned: bool,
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
        for (name, a) in &self.bound_adapters {
            if name.is_empty() || name.len() > 128 {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    "Bound adapter config key must be 1..=128 bytes.",
                ));
            }
            validate_short_token("harness", &a.harness, 64)?;
            if let Some(consumers) = &a.allowed_consumers {
                if consumers.is_empty() {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        format!(
                            "Bound adapter '{}' allowed_consumers cannot be empty when specified.",
                            sanitize_for_display(name)
                        ),
                    ));
                }
                for cid in consumers {
                    validate_consumer_id(cid)?;
                }
            }
            if let Some(sr) = &a.session_ref {
                validate_session_ref(sr)?;
                if sr.harness != a.harness {
                    return Err(ApiError::new(
                        ErrorCode::SessionMismatch,
                        format!(
                            "Bound adapter '{}' harness '{}' does not match session_ref harness '{}'.",
                            sanitize_for_display(name),
                            sanitize_for_display(&a.harness),
                            sanitize_for_display(&sr.harness)
                        ),
                    ));
                }
            }
        }
        for p in &self.wake_surface_policies {
            validate_short_token("harness", &p.harness, 64)?;
            validate_short_token("host_profile", &p.host_profile, 256)?;
            validate_short_token("surface_mode", &p.surface_mode, 64)?;
        }
        if self.confirmation_timeout_seconds.is_some() {
            validate_confirmation_timeout_seconds(self.confirmation_timeout_seconds)?;
        }
        for (id, launcher) in &self.resume_launchers {
            validate_opaque_id("resume_launcher_id", id)?;
            validate_short_token("harness", &launcher.harness, 64)?;
            if let Some(hp) = &launcher.host_profile {
                validate_short_token("host_profile", hp, 256)?;
            }
            if launcher.executable.is_empty()
                || launcher.executable.len() > 4096
                || launcher.executable.chars().any(|c| c.is_control())
                || !Path::new(&launcher.executable).is_absolute()
            {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!(
                        "Resume launcher '{}' executable must be a non-empty absolute path without control characters.",
                        sanitize_for_display(id)
                    ),
                ));
            }
            if launcher.args.len() > 64 {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!(
                        "Resume launcher '{}' cannot specify more than 64 arguments.",
                        sanitize_for_display(id)
                    ),
                ));
            }
            for arg in &launcher.args {
                if arg.len() > 4096 || arg.chars().any(|c| c == '\0' || c.is_control()) {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        format!(
                            "Resume launcher '{}' contains an invalid argument (control char or >4096 bytes).",
                            sanitize_for_display(id)
                        ),
                    ));
                }
            }
            if launcher.timeout_seconds < MIN_RESUME_LAUNCHER_TIMEOUT_SECONDS
                || launcher.timeout_seconds > MAX_RESUME_LAUNCHER_TIMEOUT_SECONDS
            {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!(
                        "Resume launcher '{}' timeout_seconds must be between {} and {}.",
                        sanitize_for_display(id),
                        MIN_RESUME_LAUNCHER_TIMEOUT_SECONDS,
                        MAX_RESUME_LAUNCHER_TIMEOUT_SECONDS
                    ),
                ));
            }
            if launcher.attach_timeout_seconds < MIN_RESUME_ATTACH_TIMEOUT_SECONDS
                || launcher.attach_timeout_seconds > MAX_RESUME_ATTACH_TIMEOUT_SECONDS
            {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!(
                        "Resume launcher '{}' attach_timeout_seconds must be between {} and {}.",
                        sanitize_for_display(id),
                        MIN_RESUME_ATTACH_TIMEOUT_SECONDS,
                        MAX_RESUME_ATTACH_TIMEOUT_SECONDS
                    ),
                ));
            }
            match launcher.mode {
                ResumeLaunchMode::Supervised => {
                    if launcher.surface.is_some()
                        || launcher.surface_executable.is_some()
                        || !launcher.surface_args.is_empty()
                    {
                        return Err(ApiError::new(
                            ErrorCode::InvalidPayload,
                            format!(
                                "Resume launcher '{}' specifies terminal surface options, which are only valid when mode is 'detached'.",
                                sanitize_for_display(id)
                            ),
                        ));
                    }
                }
                ResumeLaunchMode::Detached => {
                    let Some(surface) = launcher.surface else {
                        return Err(ApiError::new(
                            ErrorCode::InvalidPayload,
                            format!(
                                "Detached resume launcher '{}' must specify a terminal surface (rex, tmux, zellij, ghostty, or custom).",
                                sanitize_for_display(id)
                            ),
                        ));
                    };
                    if surface == TerminalSurfaceKind::Custom
                        && launcher.surface_executable.is_none()
                    {
                        return Err(ApiError::new(
                            ErrorCode::InvalidPayload,
                            format!(
                                "Detached resume launcher '{}' with surface 'custom' must specify surface_executable.",
                                sanitize_for_display(id)
                            ),
                        ));
                    }
                    if let Some(surface_exe) = &launcher.surface_executable
                        && (surface_exe.is_empty()
                            || surface_exe.len() > 4096
                            || surface_exe.chars().any(|c| c.is_control())
                            || !Path::new(surface_exe).is_absolute())
                    {
                        return Err(ApiError::new(
                            ErrorCode::InvalidPayload,
                            format!(
                                "Resume launcher '{}' surface_executable must be a non-empty absolute path without control characters.",
                                sanitize_for_display(id)
                            ),
                        ));
                    }
                    if launcher.surface_args.len() > 64 {
                        return Err(ApiError::new(
                            ErrorCode::InvalidPayload,
                            format!(
                                "Resume launcher '{}' cannot specify more than 64 surface_args.",
                                sanitize_for_display(id)
                            ),
                        ));
                    }
                    for arg in &launcher.surface_args {
                        if arg.len() > 4096 || arg.chars().any(|c| c == '\0' || c.is_control()) {
                            return Err(ApiError::new(
                                ErrorCode::InvalidPayload,
                                format!(
                                    "Resume launcher '{}' contains an invalid surface_arg (control char or >4096 bytes).",
                                    sanitize_for_display(id)
                                ),
                            ));
                        }
                    }
                }
            }
            if launcher.max_launches_per_hour == 0
                || launcher.max_launches_per_hour > MAX_RESUME_LAUNCHES_PER_HOUR
            {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!(
                        "Resume launcher '{}' max_launches_per_hour must be between 1 and {}.",
                        sanitize_for_display(id),
                        MAX_RESUME_LAUNCHES_PER_HOUR
                    ),
                ));
            }
            for (k, v) in &launcher.env {
                if k.is_empty()
                    || k.len() > 128
                    || !k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    || k.as_bytes()[0].is_ascii_digit()
                {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        format!(
                            "Resume launcher '{}' contains invalid env variable name '{}'.",
                            sanitize_for_display(id),
                            sanitize_for_display(k)
                        ),
                    ));
                }
                if v.len() > 4096 || v.chars().any(|c| c == '\0' || c.is_control()) {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        format!(
                            "Resume launcher '{}' env value for '{}' contains control characters or exceeds 4096 bytes.",
                            sanitize_for_display(id),
                            sanitize_for_display(k)
                        ),
                    ));
                }
                if matches!(
                    k.as_str(),
                    "AGENT_WAKE_AS_PRODUCER"
                        | "AGENT_WAKE_AS_BOUND_CALLER"
                        | "AGENT_WAKE_BOUND_CONSUMER"
                        | "AGENT_WAKE_BOUND_HARNESS"
                        | "AGENT_WAKE_BOUND_HOST_PROFILE"
                        | "AGENT_WAKE_BOUND_SESSION_ID"
                        | "AGENT_WAKE_RESUME_HANDOFF_TOKEN"
                        | "AGENT_WAKE_RESUME_LOCK_HELD"
                        | "AGENT_WAKE_RESUME_TARGET_SESSION_ID"
                ) {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        format!(
                            "Resume launcher '{}' cannot override reserved Agent Wake env var '{}'.",
                            sanitize_for_display(id),
                            sanitize_for_display(k)
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn wake_surface_policy(
        &self,
        harness: &str,
        host_profile: &str,
        surface_mode: &str,
    ) -> Option<&WakeSurfacePolicyConfig> {
        self.wake_surface_policies.iter().find(|p| {
            p.harness == harness && p.host_profile == host_profile && p.surface_mode == surface_mode
        })
    }

    /// Resolves a single enabled trusted local resume launcher for `(harness, host_profile)`.
    /// Prefers an explicit `launcher_id` when registered, then an exact `host_profile` match,
    /// then a single harness-wide wildcard launcher. Fails closed on ambiguity.
    pub fn resolve_resume_launcher<'a>(
        &'a self,
        harness: &str,
        host_profile: &str,
        explicit_launcher_id: Option<&str>,
    ) -> Result<Option<(&'a str, &'a ResumeLauncherConfig)>> {
        if let Some(id) = explicit_launcher_id {
            let Some((k, l)) = self.resume_launchers.get_key_value(id) else {
                return Ok(None);
            };
            if !l.enabled
                || l.harness != harness
                || l.host_profile
                    .as_deref()
                    .is_some_and(|hp| hp != host_profile)
            {
                return Ok(None);
            }
            return Ok(Some((k.as_str(), l)));
        }
        let exact: Vec<(&str, &ResumeLauncherConfig)> = self
            .resume_launchers
            .iter()
            .filter(|(_, l)| {
                l.enabled && l.harness == harness && l.host_profile.as_deref() == Some(host_profile)
            })
            .map(|(k, l)| (k.as_str(), l))
            .collect();
        if exact.len() == 1 {
            return Ok(Some(exact[0]));
        }
        if exact.len() > 1 {
            return Err(ApiError::new(
                ErrorCode::ResumeUnsupported,
                format!(
                    "Multiple enabled resume launchers match '{}/{}'; pin an explicit launcher_id on the session registration.",
                    sanitize_for_display(harness),
                    sanitize_for_display(host_profile)
                ),
            ));
        }
        let wildcard: Vec<(&str, &ResumeLauncherConfig)> = self
            .resume_launchers
            .iter()
            .filter(|(_, l)| l.enabled && l.harness == harness && l.host_profile.is_none())
            .map(|(k, l)| (k.as_str(), l))
            .collect();
        if wildcard.len() == 1 {
            return Ok(Some(wildcard[0]));
        }
        if wildcard.len() > 1 {
            return Err(ApiError::new(
                ErrorCode::ResumeUnsupported,
                format!(
                    "Multiple enabled resume launchers match harness '{}'; pin an explicit launcher_id on the session registration.",
                    sanitize_for_display(harness)
                ),
            ));
        }
        Ok(None)
    }

    pub fn has_enabled_resume_launchers(&self) -> bool {
        self.resume_launchers.values().any(|l| l.enabled)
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
    /// Bound harness adapter managing session attachments and wake attempts (`docs/protocol.md` §§5, 7.3).
    BoundAdapter {
        harness: String,
        allowed_consumers: Option<Vec<String>>,
        session_ref: Option<SessionRef>,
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

    pub fn from_bound_adapter_config(config: &ProfileConfig, name: &str) -> Result<Self> {
        let Some(a) = config.bound_adapters.get(name) else {
            return Err(ApiError::new(
                ErrorCode::UnboundCaller,
                format!(
                    "Bound adapter '{}' is not configured in local profile config.",
                    sanitize_for_display(name)
                ),
            ));
        };
        Self::bound_adapter(
            &a.harness,
            a.allowed_consumers.clone(),
            a.session_ref.clone(),
        )
    }

    pub fn bound_adapter(
        harness: &str,
        allowed_consumers: Option<Vec<String>>,
        session_ref: Option<SessionRef>,
    ) -> Result<Self> {
        crate::validate::validate_short_token("harness", harness, 64)?;
        if let Some(consumers) = &allowed_consumers {
            for cid in consumers {
                validate_consumer_id(cid)?;
            }
        }
        if let Some(sr) = &session_ref {
            validate_session_ref(sr)?;
            if sr.harness != harness {
                return Err(ApiError::new(
                    ErrorCode::SessionMismatch,
                    format!(
                        "Bound adapter harness '{}' does not match session_ref harness '{}'.",
                        sanitize_for_display(harness),
                        sanitize_for_display(&sr.harness)
                    ),
                ));
            }
        }
        Ok(Self::BoundAdapter {
            harness: harness.to_string(),
            allowed_consumers,
            session_ref,
        })
    }

    /// Authorizes `events.publish` and returns the locally grounded `producer_namespace`.
    pub fn authorize_publish(&self, consumer_id: &str, requested_policy: Policy) -> Result<String> {
        match self {
            Self::InternalScheduler => Ok("agent-wake:scheduler".to_string()),
            Self::BoundAdapter { harness, .. } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Bound adapter '{}' is not authorized to call events.publish directly.",
                    sanitize_for_display(harness)
                ),
            )),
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
            Self::BoundAdapter {
                harness,
                allowed_consumers,
                session_ref,
            } => {
                if let Some(allowed) = allowed_consumers
                    && !allowed.iter().any(|c| c == consumer_id)
                {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound adapter '{}' is not authorized to read consumer '{}'.",
                            sanitize_for_display(harness),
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
            Self::BoundAdapter { harness, .. } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Bound adapter '{}' cannot acknowledge deliveries directly; ACK must come from explicit agent/operator pull.",
                    sanitize_for_display(harness)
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
            Self::BoundAdapter {
                harness,
                session_ref,
                ..
            } => match session_ref {
                Some(sr) => serde_json::to_string(&(
                    "adapter",
                    harness,
                    (&sr.harness, &sr.host_profile, &sr.session_id),
                ))
                .expect("caller principal tuple serialization cannot fail"),
                None => serde_json::to_string(&("adapter", harness))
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
            Self::BoundAdapter { harness, .. } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Bound adapter '{}' is not authorized to schedule reminders directly.",
                    sanitize_for_display(harness)
                ),
            )),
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
                allowed_consumers: None,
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
                    allowed_consumers: None,
                    visibility,
                })
            }
            Self::BoundAdapter {
                harness,
                allowed_consumers,
                session_ref,
            } => {
                if let (Some(allowed), Some(req)) = (allowed_consumers, requested_consumer)
                    && !allowed.iter().any(|a| a == req)
                {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound adapter '{}' is not authorized to inspect timers for '{}'.",
                            sanitize_for_display(harness),
                            sanitize_for_display(req)
                        ),
                    ));
                }
                let visibility = match session_ref {
                    Some(sr) => VisibilityScope::ConsumerOrSession(sr.clone()),
                    None => VisibilityScope::ConsumerOnly,
                };
                Ok(TimerAccessScope {
                    consumer_filter: requested_consumer.map(str::to_string),
                    allowed_consumers: allowed_consumers.clone(),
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
                allowed_consumers: None,
                visibility: VisibilityScope::OperatorAll,
            }),
            Self::RegisteredProducer { name, .. } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Registered producer '{}' is forbidden from canceling timers.",
                    sanitize_for_display(name)
                ),
            )),
            Self::BoundAdapter { harness, .. } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Bound adapter '{}' is forbidden from canceling timers.",
                    sanitize_for_display(harness)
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
                    allowed_consumers: None,
                    visibility,
                })
            }
        }
    }

    /// Authorizes session attachment/heartbeat/rebind/detach/stop/wake claim-to-settle lifecycle operations.
    pub fn authorize_session_op(
        &self,
        session_ref: &SessionRef,
        consumer_ids: Option<&[String]>,
    ) -> Result<()> {
        match self {
            Self::LocalOperatorCli { .. } | Self::InternalScheduler => Ok(()),
            Self::RegisteredProducer { name, .. } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Registered producer '{}' is forbidden from managing session ownership or wake attempts.",
                    sanitize_for_display(name)
                ),
            )),
            Self::BoundAgent {
                consumer_id: bound_consumer,
                ..
            } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Bound agent caller for consumer '{}' is restricted to pull/ACK/timers and cannot manage session ownership, stop state, or wake attempts.",
                    sanitize_for_display(bound_consumer),
                ),
            )),
            Self::BoundAdapter {
                harness,
                allowed_consumers,
                session_ref: bound_sr,
            } => {
                if session_ref.harness != *harness {
                    return Err(ApiError::new(
                        ErrorCode::SessionMismatch,
                        format!(
                            "Bound adapter for harness '{}' cannot act on harness '{}'.",
                            sanitize_for_display(harness),
                            sanitize_for_display(&session_ref.harness),
                        ),
                    ));
                }
                if let Some(sr) = bound_sr
                    && sr != session_ref
                {
                    return Err(ApiError::new(
                        ErrorCode::SessionMismatch,
                        format!(
                            "Bound adapter is pinned to session '{}/{}/{}' and cannot act on '{}/{}/{}'.",
                            sanitize_for_display(&sr.harness),
                            sanitize_for_display(&sr.host_profile),
                            sanitize_for_display(&sr.session_id),
                            sanitize_for_display(&session_ref.harness),
                            sanitize_for_display(&session_ref.host_profile),
                            sanitize_for_display(&session_ref.session_id),
                        ),
                    ));
                }
                if let (Some(allowed), Some(cids)) = (allowed_consumers, consumer_ids) {
                    for cid in cids {
                        if !allowed.iter().any(|a| a == cid) {
                            return Err(ApiError::new(
                                ErrorCode::ConsumerUnauthorized,
                                format!(
                                    "Bound adapter '{}' is not authorized for consumer '{}'.",
                                    sanitize_for_display(harness),
                                    sanitize_for_display(cid),
                                ),
                            ));
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// Authorizes explicit operator recovery of `interrupted` attempts (`docs/protocol.md` §5.4, D4).
    pub fn authorize_wake_recover(&self) -> Result<()> {
        match self {
            Self::LocalOperatorCli { .. } => Ok(()),
            _ => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                "Only the local operator CLI may run wake.recover on interrupted attempts.",
            )),
        }
    }

    /// Authorizes read-only wake diagnostics without leaking cross-consumer data.
    pub fn authorize_diagnostics(
        &self,
        consumer_filter: Option<&str>,
        session_filter: Option<&SessionRef>,
    ) -> Result<()> {
        match self {
            Self::LocalOperatorCli { .. } | Self::InternalScheduler => Ok(()),
            Self::RegisteredProducer { name, .. } => Err(ApiError::new(
                ErrorCode::ConsumerUnauthorized,
                format!(
                    "Registered producer '{}' is not authorized to read wake diagnostics.",
                    sanitize_for_display(name)
                ),
            )),
            Self::BoundAgent {
                consumer_id,
                session_ref,
                ..
            } => {
                if let Some(cid) = consumer_filter
                    && cid != consumer_id
                {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound caller is scoped to consumer '{}' and cannot inspect diagnostics for '{}'.",
                            sanitize_for_display(consumer_id),
                            sanitize_for_display(cid),
                        ),
                    ));
                }
                if let Some(req_sr) = session_filter {
                    match session_ref {
                        Some(bound_sr) if bound_sr == req_sr => {}
                        _ => {
                            return Err(ApiError::new(
                                ErrorCode::SessionMismatch,
                                "Bound caller cannot inspect diagnostics for an unbound or different session_ref.",
                            ));
                        }
                    }
                }
                Ok(())
            }
            Self::BoundAdapter {
                harness,
                allowed_consumers,
                session_ref,
            } => {
                if let (Some(allowed), Some(cid)) = (allowed_consumers, consumer_filter)
                    && !allowed.iter().any(|a| a == cid)
                {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound adapter '{}' is not authorized to inspect consumer '{}'.",
                            sanitize_for_display(harness),
                            sanitize_for_display(cid),
                        ),
                    ));
                }
                if let Some(req_sr) = session_filter {
                    if req_sr.harness != *harness {
                        return Err(ApiError::new(
                            ErrorCode::SessionMismatch,
                            "Bound adapter cannot inspect diagnostics for a different harness.",
                        ));
                    }
                    if let Some(bound_sr) = session_ref
                        && bound_sr != req_sr
                    {
                        return Err(ApiError::new(
                            ErrorCode::SessionMismatch,
                            "Bound adapter cannot inspect diagnostics for a different session_ref.",
                        ));
                    }
                }
                Ok(())
            }
        }
    }

    /// Authorizes local trusted session registration/unregistration for closed-session resume.
    /// Permitted only for local operator CLI or a bound harness adapter matching the target session.
    pub fn authorize_resume_register(
        &self,
        sr: &SessionRef,
        consumer_id: Option<&str>,
    ) -> Result<()> {
        match self {
            Self::LocalOperatorCli { .. } | Self::InternalScheduler => Ok(()),
            Self::BoundAdapter {
                harness,
                allowed_consumers,
                session_ref,
            } => {
                if sr.harness != *harness {
                    return Err(ApiError::new(
                        ErrorCode::SessionMismatch,
                        format!(
                            "Bound adapter '{}' cannot register session for harness '{}'.",
                            sanitize_for_display(harness),
                            sanitize_for_display(&sr.harness)
                        ),
                    ));
                }
                if let Some(bound_sr) = session_ref
                    && bound_sr != sr
                {
                    return Err(ApiError::new(
                        ErrorCode::SessionMismatch,
                        "Bound adapter cannot register a different session_ref than configured.",
                    ));
                }
                if let (Some(allowed), Some(cid)) = (allowed_consumers, consumer_id)
                    && !allowed.iter().any(|a| a == cid)
                {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound adapter '{}' is not authorized for consumer '{}'.",
                            sanitize_for_display(harness),
                            sanitize_for_display(cid)
                        ),
                    ));
                }
                Ok(())
            }
            Self::RegisteredProducer { name, .. } => Err(ApiError::new(
                ErrorCode::ResumeUnauthorized,
                format!(
                    "Registered producer '{}' cannot register or manage closed-session resume targets.",
                    sanitize_for_display(name)
                ),
            )),
            Self::BoundAgent { .. } => Err(ApiError::new(
                ErrorCode::ResumeUnauthorized,
                "Bound agent callers cannot register or modify local resume targets.",
            )),
        }
    }

    /// Authorizes `resume.claim` and closed-session launcher execution.
    ///
    /// Restricted strictly to the local operator CLI and the internal scheduler so live
    /// host adapters (`BoundAdapter`) cannot self-attest exclusive lock ownership or consume
    /// single-use operator resume grants.
    pub fn authorize_resume_claim(&self) -> Result<()> {
        match self {
            Self::LocalOperatorCli { .. } | Self::InternalScheduler => Ok(()),
            Self::BoundAdapter { harness, .. } => Err(ApiError::new(
                ErrorCode::ResumeUnauthorized,
                format!(
                    "Bound adapter '{}' is not authorized to invoke resume.claim; closed-session resume claims are restricted to the local scheduler or operator CLI.",
                    sanitize_for_display(harness)
                ),
            )),
            Self::RegisteredProducer { name, .. } => Err(ApiError::new(
                ErrorCode::ResumeUnauthorized,
                format!(
                    "Registered producer '{}' is not authorized to invoke resume.claim.",
                    sanitize_for_display(name)
                ),
            )),
            Self::BoundAgent { .. } => Err(ApiError::new(
                ErrorCode::ResumeUnauthorized,
                "Bound agent callers are not authorized to invoke resume.claim.",
            )),
        }
    }

    /// Authorizes read-only `resume.list` / `resume.pending` inspection.
    pub fn authorize_resume_inspect(
        &self,
        consumer_filter: Option<&str>,
        harness_filter: Option<&str>,
    ) -> Result<()> {
        match self {
            Self::LocalOperatorCli { .. } | Self::InternalScheduler => Ok(()),
            Self::BoundAdapter {
                harness,
                allowed_consumers,
                ..
            } => {
                if let Some(h) = harness_filter
                    && h != harness
                {
                    return Err(ApiError::new(
                        ErrorCode::SessionMismatch,
                        "Bound adapter cannot inspect resume registrations for a different harness.",
                    ));
                }
                if let (Some(allowed), Some(cid)) = (allowed_consumers, consumer_filter)
                    && !allowed.iter().any(|a| a == cid)
                {
                    return Err(ApiError::new(
                        ErrorCode::ConsumerUnauthorized,
                        format!(
                            "Bound adapter '{}' is not authorized for consumer '{}'.",
                            sanitize_for_display(harness),
                            sanitize_for_display(cid)
                        ),
                    ));
                }
                Ok(())
            }
            Self::RegisteredProducer { name, .. } => Err(ApiError::new(
                ErrorCode::ResumeUnauthorized,
                format!(
                    "Registered producer '{}' cannot inspect resume registrations.",
                    sanitize_for_display(name)
                ),
            )),
            Self::BoundAgent { .. } => Err(ApiError::new(
                ErrorCode::ResumeUnauthorized,
                "Bound agent callers cannot inspect resume registrations.",
            )),
        }
    }
}

/// Access scope for listing, inspecting, or canceling timers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimerAccessScope {
    pub consumer_filter: Option<String>,
    pub allowed_consumers: Option<Vec<String>>,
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
