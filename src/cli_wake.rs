use chrono::Utc;
use clap::{Args, Subcommand};
use std::str::FromStr;

use crate::config::CallerContext;
use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    AttachMode, Capabilities, ClearStopSource, ConfirmationCorrelation, DEFAULT_DIAGNOSTICS_LIMIT,
    LocalReadiness, MAX_DIAGNOSTICS_LIMIT, ObservedEvidence, RecoverDisposition,
    SessionAttachRequest, SessionDetachRequest, SessionHeartbeatRequest, SessionRebindRequest,
    SessionRef, SurfaceVisibility, TurnOutcome, WakeClaimRequest, WakeConfirmRequest,
    WakeDeferRequest, WakeMarkDispatchingRequest, WakeRecoverRequest, WakeReleaseUnsentRequest,
    WakeReportOutcome, WakeReportRequest, WakeTurnSettledRequest,
};
use crate::paths::ProfilePaths;
use crate::wake::{self, DiagnosticsQuery};

#[derive(Debug, Subcommand)]
pub enum SessionCommand {
    /// Attach or reconnect a view to a session and obtain an owner or standby lease.
    Attach(SessionAttachArgs),
    /// Renew an attachment lease, update local readiness/visibility guards, or request ownership.
    Heartbeat(SessionHeartbeatArgs),
    /// Rebind an attachment to a new consumer_id list, incrementing binding_revision.
    Rebind(SessionRebindArgs),
    /// Detach a live view, releasing the session lease if held and reconciling in-flight attempts.
    Detach(SessionDetachArgs),
    /// Persist a session-scoped stop/interrupt pause blocking automatic wakes.
    Stop(SessionStopArgs),
    /// Clear session_stopped on a human-authored turn or explicit operator clear.
    ClearStop(SessionClearStopArgs),
}

#[derive(Debug, Subcommand)]
pub enum WakeCommand {
    /// Claim eligible unread deliveries for the owning attachment (enforcing leases and guards).
    Claim(WakeClaimArgs),
    /// Record a pre-claim guard deferral without mutating delivery wake_status.
    Defer(WakeDeferArgs),
    /// Persist durable dispatch intent (claimed -> dispatching) before crossing host submit.
    MarkDispatching(WakeMarkDispatchingArgs),
    /// Release an attempt whose post-await revalidation proved the host submit was never crossed.
    ReleaseUnsent(WakeReleaseUnsentArgs),
    /// Report a host submission outcome (admitted, dropped, failed, unconfirmed).
    Report(WakeReportArgs),
    /// Confirm wake delivery once evidence meets confirmation_threshold. Never ACKs deliveries.
    Confirm(WakeConfirmArgs),
    /// Record turn settlement after confirmation (or settle unconfirmed). Never ACKs deliveries.
    TurnSettled(WakeTurnSettledArgs),
    /// Operator-only explicit recovery for an interrupted wake attempt (dismiss or retry).
    Recover(WakeRecoverArgs),
    /// Inspect current lease ownership, attachments, in-flight/interrupted attempts, and suppressions.
    Diagnostics(WakeDiagnosticsArgs),
}

#[derive(Debug, Args)]
pub struct SessionAttachArgs {
    #[arg(long)]
    pub expected_incarnation: Option<String>,
    #[arg(long)]
    pub harness: String,
    #[arg(long)]
    pub host_profile: String,
    #[arg(long)]
    pub session_id: String,
    #[arg(long = "consumer", required = true)]
    pub consumers: Vec<String>,
    #[arg(long, default_value = "ordinary_reopen")]
    pub attach_mode: String,
    #[arg(long)]
    pub continuity_token: Option<String>,
    #[arg(long)]
    pub handoff_token: Option<String>,
    #[arg(long, default_value = "interactive_tui")]
    pub surface_mode: String,
    #[arg(long, default_value = "active_view")]
    pub surface_visibility: String,
    #[arg(long, default_value = "unknown")]
    pub local_readiness: String,
    #[arg(long)]
    pub guard_reason: Option<String>,
    #[arg(long)]
    pub lease_ttl: Option<u64>,
    /// Explicitly declare that this attachment can submit safe same-chat wakes (opt-in; default passive).
    #[arg(long)]
    pub same_chat_wake: bool,
    /// Explicitly declare that this attachment can inspect unsent composer drafts (opt-in; D2 passive by default).
    #[arg(long)]
    pub draft_detection: bool,
    #[arg(long, default_value = "host_turn_started")]
    pub confirmation_threshold: String,
}

#[derive(Debug, Args)]
pub struct SessionHeartbeatArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub attachment_id: String,
    #[arg(long)]
    pub binding_revision: u64,
    #[arg(long)]
    pub owner_epoch: u64,
    #[arg(long)]
    pub request_ownership: bool,
    #[arg(long)]
    pub local_readiness: Option<String>,
    #[arg(long)]
    pub guard_reason: Option<String>,
    #[arg(long)]
    pub surface_visibility: Option<String>,
    #[arg(long)]
    pub lease_ttl: Option<u64>,
}

#[derive(Debug, Args)]
pub struct SessionRebindArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub attachment_id: String,
    #[arg(long)]
    pub binding_revision: u64,
    #[arg(long)]
    pub owner_epoch: u64,
    #[arg(long = "consumer", required = true)]
    pub consumers: Vec<String>,
    #[arg(long)]
    pub requires_reopen: bool,
}

#[derive(Debug, Args)]
pub struct SessionDetachArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub attachment_id: String,
    #[arg(long)]
    pub binding_revision: u64,
    #[arg(long)]
    pub owner_epoch: u64,
    #[arg(long)]
    pub reason: Option<String>,
}

#[derive(Debug, Args)]
pub struct SessionStopArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub harness: String,
    #[arg(long)]
    pub host_profile: String,
    #[arg(long)]
    pub session_id: String,
    #[arg(long)]
    pub reason: Option<String>,
}

#[derive(Debug, Args)]
pub struct SessionClearStopArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub harness: String,
    #[arg(long)]
    pub host_profile: String,
    #[arg(long)]
    pub session_id: String,
    #[arg(long, default_value = "operator_clear")]
    pub source: String,
}

#[derive(Debug, Args)]
pub struct WakeClaimArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub attachment_id: String,
    #[arg(long)]
    pub binding_revision: u64,
    #[arg(long)]
    pub owner_epoch: u64,
    #[arg(long)]
    pub consumer: String,
    #[arg(long)]
    pub occurrence_id: Option<String>,
    #[arg(long)]
    pub local_readiness: Option<String>,
    #[arg(long)]
    pub guard_reason: Option<String>,
    #[arg(long)]
    pub claim_ttl: Option<u64>,
}

#[derive(Debug, Args)]
pub struct WakeDeferArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub attachment_id: String,
    #[arg(long)]
    pub binding_revision: u64,
    #[arg(long)]
    pub owner_epoch: u64,
    #[arg(long)]
    pub consumer: String,
    #[arg(long)]
    pub reason: String,
}

#[derive(Debug, Args)]
pub struct WakeMarkDispatchingArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub attempt_id: String,
    #[arg(long)]
    pub attachment_id: String,
    #[arg(long)]
    pub binding_revision: u64,
    #[arg(long)]
    pub owner_epoch: u64,
}

#[derive(Debug, Args)]
pub struct WakeReleaseUnsentArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub attempt_id: String,
    #[arg(long)]
    pub attachment_id: String,
    #[arg(long)]
    pub binding_revision: u64,
    #[arg(long)]
    pub owner_epoch: u64,
    #[arg(long)]
    pub reason: String,
}

#[derive(Debug, Args)]
pub struct WakeReportArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub attempt_id: String,
    #[arg(long)]
    pub attachment_id: String,
    #[arg(long)]
    pub binding_revision: u64,
    #[arg(long)]
    pub owner_epoch: u64,
    #[arg(long)]
    pub outcome: String,
    #[arg(long)]
    pub observed_evidence: Option<String>,
    #[arg(long)]
    pub host_ref: Option<String>,
    #[arg(long)]
    pub error_code: Option<String>,
    #[arg(long)]
    pub reason: Option<String>,
    #[arg(long)]
    pub stop_session: bool,
}

#[derive(Debug, Args)]
pub struct WakeConfirmArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub attempt_id: String,
    #[arg(long)]
    pub attachment_id: String,
    #[arg(long)]
    pub binding_revision: u64,
    #[arg(long)]
    pub owner_epoch: u64,
    #[arg(long)]
    pub observed_evidence: String,
    #[arg(long)]
    pub session_id: String,
    #[arg(long)]
    pub wake_nonce: Option<String>,
    #[arg(long)]
    pub host_turn_id: Option<String>,
}

#[derive(Debug, Args)]
pub struct WakeTurnSettledArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub attempt_id: String,
    #[arg(long)]
    pub attachment_id: String,
    #[arg(long)]
    pub binding_revision: u64,
    #[arg(long)]
    pub owner_epoch: u64,
    #[arg(long)]
    pub turn_outcome: String,
    #[arg(long)]
    pub reason: Option<String>,
}

#[derive(Debug, Args)]
pub struct WakeRecoverArgs {
    #[arg(long)]
    pub expected_incarnation: String,
    #[arg(long)]
    pub consumer: String,
    #[arg(long)]
    pub attempt_id: String,
    #[arg(long)]
    pub disposition: String,
    #[arg(long)]
    pub verified_old_sender_stopped: bool,
}

#[derive(Debug, Args)]
pub struct WakeDiagnosticsArgs {
    #[arg(long)]
    pub consumer: Option<String>,
    #[arg(long)]
    pub harness: Option<String>,
    #[arg(long)]
    pub host_profile: Option<String>,
    #[arg(long)]
    pub session_id: Option<String>,
    #[arg(long, default_value_t = DEFAULT_DIAGNOSTICS_LIMIT)]
    pub limit: usize,
}

pub fn run_session(
    paths: &ProfilePaths,
    caller: &CallerContext,
    cmd: SessionCommand,
) -> Result<(serde_json::Value, String)> {
    let now = Utc::now();
    match cmd {
        SessionCommand::Attach(a) => {
            let req = SessionAttachRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                session_ref: SessionRef {
                    harness: a.harness,
                    host_profile: a.host_profile,
                    session_id: a.session_id,
                },
                consumer_ids: a.consumers,
                attach_mode: AttachMode::from_str(&a.attach_mode)?,
                continuity_token: a.continuity_token,
                handoff_token: a.handoff_token,
                surface_mode: a.surface_mode,
                surface_visibility: SurfaceVisibility::from_str(&a.surface_visibility)?,
                capabilities: Capabilities {
                    same_chat_wake: a.same_chat_wake,
                    draft_detection: a.draft_detection,
                    closed_session_resume: false,
                    confirmation_threshold: ObservedEvidence::from_str(&a.confirmation_threshold)?,
                    ..Capabilities::default()
                },
                local_readiness: LocalReadiness::from_str(&a.local_readiness)?,
                guard_reason: a.guard_reason,
                lease_ttl_seconds: a.lease_ttl,
            };
            let resp = wake::session_attach(paths, caller, &req, now)?;
            let human = format!(
                "attachment_id={} role={} owner_epoch={} binding_revision={} lease_expires_at={} stopped={}\n",
                resp.attachment_id,
                resp.session_lease.as_str(),
                resp.owner_epoch,
                resp.binding_revision,
                resp.lease_expires_at,
                resp.session_stopped
            );
            Ok((to_json(&resp)?, human))
        }
        SessionCommand::Heartbeat(a) => {
            let req = SessionHeartbeatRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                attachment_id: a.attachment_id,
                binding_revision: a.binding_revision,
                owner_epoch: a.owner_epoch,
                request_ownership: a.request_ownership,
                local_readiness: a
                    .local_readiness
                    .as_deref()
                    .map(LocalReadiness::from_str)
                    .transpose()?,
                guard_reason: a.guard_reason,
                surface_visibility: a
                    .surface_visibility
                    .as_deref()
                    .map(SurfaceVisibility::from_str)
                    .transpose()?,
                lease_ttl_seconds: a.lease_ttl,
            };
            let resp = wake::session_heartbeat(paths, caller, &req, now)?;
            let human = format!(
                "attachment_id={} role={} owner_epoch={} readiness={} lease_expires_at={} stopped={}\n",
                resp.attachment_id,
                resp.session_lease.as_str(),
                resp.owner_epoch,
                resp.local_readiness.as_str(),
                resp.lease_expires_at,
                resp.session_stopped
            );
            Ok((to_json(&resp)?, human))
        }
        SessionCommand::Rebind(a) => {
            let req = SessionRebindRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                attachment_id: a.attachment_id,
                binding_revision: a.binding_revision,
                owner_epoch: a.owner_epoch,
                consumer_ids: a.consumers,
                requires_reopen: a.requires_reopen,
            };
            let resp = wake::session_rebind(paths, caller, &req, now)?;
            let human = format!(
                "attachment_id={} binding_revision={} owner_epoch={} requires_reopen={}\n",
                resp.attachment_id, resp.binding_revision, resp.owner_epoch, resp.requires_reopen
            );
            Ok((to_json(&resp)?, human))
        }
        SessionCommand::Detach(a) => {
            let req = SessionDetachRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                attachment_id: a.attachment_id,
                binding_revision: a.binding_revision,
                owner_epoch: a.owner_epoch,
                reason: a.reason,
            };
            let resp = wake::session_detach(paths, caller, &req, now)?;
            let human = format!("session_lease_released={}\n", resp.session_lease_released);
            Ok((to_json(&resp)?, human))
        }
        SessionCommand::Stop(a) => {
            let sr = SessionRef {
                harness: a.harness,
                host_profile: a.host_profile,
                session_id: a.session_id,
            };
            let resp = wake::session_stop(
                paths,
                caller,
                &a.expected_incarnation,
                &sr,
                a.reason.as_deref(),
                now,
            )?;
            let human = format!(
                "session_stopped={} reason={}\n",
                resp.session_stopped,
                resp.stopped_reason.as_deref().unwrap_or("-")
            );
            Ok((to_json(&resp)?, human))
        }
        SessionCommand::ClearStop(a) => {
            let sr = SessionRef {
                harness: a.harness,
                host_profile: a.host_profile,
                session_id: a.session_id,
            };
            let source = ClearStopSource::from_str(&a.source)?;
            let resp =
                wake::session_clear_stop(paths, caller, &a.expected_incarnation, &sr, source, now)?;
            let human = format!("session_stopped={}\n", resp.session_stopped);
            Ok((to_json(&resp)?, human))
        }
    }
}

pub fn run_wake(
    paths: &ProfilePaths,
    caller: &CallerContext,
    cmd: WakeCommand,
) -> Result<(serde_json::Value, String)> {
    let now = Utc::now();
    match cmd {
        WakeCommand::Claim(a) => {
            let req = WakeClaimRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                attachment_id: a.attachment_id,
                binding_revision: a.binding_revision,
                owner_epoch: a.owner_epoch,
                consumer_id: a.consumer,
                occurrence_id: a.occurrence_id,
                local_readiness: a
                    .local_readiness
                    .as_deref()
                    .map(LocalReadiness::from_str)
                    .transpose()?,
                guard_reason: a.guard_reason,
                claim_ttl_seconds: a.claim_ttl,
            };
            let resp = wake::wake_claim(paths, caller, &req, now)?;
            let human = if resp.claimed {
                format!(
                    "claimed=true attempt_id={} delivery_ids={:?}\n",
                    resp.attempt_id.as_deref().unwrap_or("-"),
                    resp.delivery_ids
                )
            } else if resp.deferred == Some(true) {
                format!(
                    "claimed=false deferred=true reason={}\n",
                    resp.defer_reason.as_deref().unwrap_or("-")
                )
            } else {
                "claimed=false pending=0\n".to_string()
            };
            Ok((to_json(&resp)?, human))
        }
        WakeCommand::Defer(a) => {
            let req = WakeDeferRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                attachment_id: a.attachment_id,
                binding_revision: a.binding_revision,
                owner_epoch: a.owner_epoch,
                consumer_id: a.consumer,
                reason: a.reason,
            };
            let resp = wake::wake_defer(paths, caller, &req, now)?;
            let human = format!(
                "deferred=true consumer={} reason={} pending_count={}\n",
                resp.consumer_id, resp.reason, resp.pending_count
            );
            Ok((to_json(&resp)?, human))
        }
        WakeCommand::MarkDispatching(a) => {
            let req = WakeMarkDispatchingRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                attempt_id: a.attempt_id,
                attachment_id: a.attachment_id,
                binding_revision: a.binding_revision,
                owner_epoch: a.owner_epoch,
            };
            let resp = wake::wake_mark_dispatching(paths, caller, &req, now)?;
            let human = format!(
                "attempt_id={} state={}\n",
                resp.attempt_id,
                resp.state.as_str()
            );
            Ok((to_json(&resp)?, human))
        }
        WakeCommand::ReleaseUnsent(a) => {
            let req = WakeReleaseUnsentRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                attempt_id: a.attempt_id,
                attachment_id: a.attachment_id,
                binding_revision: a.binding_revision,
                owner_epoch: a.owner_epoch,
                reason: a.reason,
            };
            let resp = wake::wake_release_unsent(paths, caller, &req, now)?;
            let human = format!(
                "attempt_id={} state={} released={:?}\n",
                resp.attempt_id,
                resp.state.as_str(),
                resp.released_delivery_ids
            );
            Ok((to_json(&resp)?, human))
        }
        WakeCommand::Report(a) => {
            let req = WakeReportRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                attempt_id: a.attempt_id,
                attachment_id: a.attachment_id,
                binding_revision: a.binding_revision,
                owner_epoch: a.owner_epoch,
                outcome: WakeReportOutcome::from_str(&a.outcome)?,
                observed_evidence: a
                    .observed_evidence
                    .as_deref()
                    .map(ObservedEvidence::from_str)
                    .transpose()?,
                host_ref: a.host_ref,
                error_code: a.error_code,
                reason: a.reason,
                stop_session: a.stop_session,
            };
            let resp = wake::wake_report(paths, caller, &req, now)?;
            let human = format!(
                "attempt_id={} state={}\n",
                resp.attempt_id,
                resp.state.as_str()
            );
            Ok((to_json(&resp)?, human))
        }
        WakeCommand::Confirm(a) => {
            let req = WakeConfirmRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                attempt_id: a.attempt_id,
                attachment_id: a.attachment_id,
                binding_revision: a.binding_revision,
                owner_epoch: a.owner_epoch,
                observed_evidence: ObservedEvidence::from_str(&a.observed_evidence)?,
                correlation: ConfirmationCorrelation {
                    session_id: a.session_id,
                    wake_nonce: a.wake_nonce,
                    host_turn_id: a.host_turn_id,
                },
            };
            let resp = wake::wake_confirm(paths, caller, &req, now)?;
            let human = format!(
                "attempt_id={} state={} confirmed={:?} unread_count={}\n",
                resp.attempt_id,
                resp.state.as_str(),
                resp.confirmed_delivery_ids,
                resp.unread_count
            );
            Ok((to_json(&resp)?, human))
        }
        WakeCommand::TurnSettled(a) => {
            let req = WakeTurnSettledRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                attempt_id: a.attempt_id,
                attachment_id: a.attachment_id,
                binding_revision: a.binding_revision,
                owner_epoch: a.owner_epoch,
                turn_outcome: TurnOutcome::from_str(&a.turn_outcome)?,
                reason: a.reason,
            };
            let resp = wake::wake_turn_settled(paths, caller, &req, now)?;
            let human = format!(
                "attempt_id={} state={} turn_outcome={} unread_count={}\n",
                resp.attempt_id,
                resp.state.as_str(),
                resp.turn_outcome.as_str(),
                resp.unread_count
            );
            Ok((to_json(&resp)?, human))
        }
        WakeCommand::Recover(a) => {
            let req = WakeRecoverRequest {
                expected_store_incarnation_id: a.expected_incarnation,
                consumer_id: a.consumer,
                attempt_id: a.attempt_id,
                disposition: RecoverDisposition::from_str(&a.disposition)?,
                verified_old_sender_stopped: a.verified_old_sender_stopped,
            };
            let resp = wake::wake_recover(paths, caller, &req, now)?;
            let human = format!(
                "attempt_id={} state={}\n",
                resp.attempt_id,
                resp.state.as_str()
            );
            Ok((to_json(&resp)?, human))
        }
        WakeCommand::Diagnostics(a) => {
            if a.limit == 0 || a.limit > MAX_DIAGNOSTICS_LIMIT {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!("--limit must be between 1 and {}.", MAX_DIAGNOSTICS_LIMIT),
                ));
            }
            let session_ref = match (a.harness, a.host_profile, a.session_id) {
                (None, None, None) => None,
                (Some(harness), Some(host_profile), Some(session_id)) => Some(SessionRef {
                    harness,
                    host_profile,
                    session_id,
                }),
                _ => {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        "Provide all three of --harness, --host-profile, and --session-id to filter by session.",
                    ));
                }
            };
            let query = DiagnosticsQuery {
                consumer_id: a.consumer,
                session_ref,
                limit: Some(a.limit),
            };
            let resp = wake::wake_diagnostics(paths, caller, &query, now)?;
            let mut human = format!(
                "store_health={} sessions={} pending_consumers={} suppressed_attempts={}\n",
                resp.store_health.as_str(),
                resp.sessions.len(),
                resp.pending_work.len(),
                resp.suppressed_attempts.len()
            );
            for s in &resp.sessions {
                human.push_str(&format!(
                    "  session={}/{}/{} owner={} epoch={} stopped={} active_views={}\n",
                    s.session_ref.harness,
                    s.session_ref.host_profile,
                    s.session_ref.session_id,
                    s.owner_attachment_id.as_deref().unwrap_or("none"),
                    s.owner_epoch,
                    s.session_stopped,
                    s.active_attachments.len()
                ));
            }
            Ok((to_json(&resp)?, human))
        }
    }
}

fn to_json<T: serde::Serialize>(val: &T) -> Result<serde_json::Value> {
    serde_json::to_value(val).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Failed to serialize JSON output: {}", e),
        )
    })
}
