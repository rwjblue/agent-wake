use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use std::str::FromStr;

use crate::config::CallerContext;
use crate::error::{ApiError, ErrorCode, Result};
use crate::jcs::parse_strict_json_bytes;
use crate::model::{
    AttachMode, Capabilities, ClearStopSource, ConfirmationCorrelation, DEFAULT_DIAGNOSTICS_LIMIT,
    DEFAULT_INBOX_LIMIT, DEFAULT_TIMER_GRACE_SECONDS, DEFAULT_TIMER_LIST_LIMIT, EventInput,
    ExclusionMechanism, ExpireSpec, HelloResponse, LocalReadiness, LockHandoffMode, MAX_ACK_BATCH,
    MAX_DIAGNOSTICS_LIMIT, MAX_INBOX_LIMIT, MAX_SAFE_INT, MAX_TIMER_LIST_LIMIT, ObservedEvidence,
    PROTOCOL_VERSION, Policy, PublishInput, RecoverDisposition, ResumeClaimRequest,
    ResumeRegisterRequest, ResumeUnregisterRequest, SCHEMA_VERSION, ScheduleSpec,
    ScheduleTimerInput, SessionAttachRequest, SessionDetachRequest, SessionHeartbeatRequest,
    SessionRebindRequest, SessionRef, SurfaceVisibility, TargetScope, TimerPayloadInput,
    TimerState, TurnOutcome, WakeClaimRequest, WakeConfirmRequest, WakeDeferRequest,
    WakeMarkDispatchingRequest, WakeRecoverRequest, WakeReleaseUnsentRequest, WakeReportOutcome,
    WakeReportRequest, WakeTurnSettledRequest, WriterExclusionInfo,
};
use crate::paths::ProfilePaths;
use crate::resume;
use crate::store::{self, InboxQuery};
use crate::timers::{self, TimerListQuery};
use crate::validate::{FORBIDDEN_COMMAND_FIELDS, sanitize_for_display, validate_wake_profile};
use crate::wake::{self, DiagnosticsQuery};

/// Identity of a connected RPC service instance for `hello` negotiation and
/// `service_instance_id` fencing (`docs/protocol.md` §§3.1, 3.2).
#[derive(Debug, Clone)]
pub struct RpcServiceIdentity {
    pub service_instance_id: String,
    pub service_generation: u64,
}

/// Executes a single `cli_direct` v1 JSON wire frame against `expected_paths` using locally
/// grounded `caller` authority and clock `now`.
///
/// Fails closed with `consumer_unauthorized` if `request.wake_profile` does not match
/// `expected_paths.wake_profile` so callers configured in one profile cannot cross into another.
///
/// Always returns a v1 wire JSON object (`{ "protocol_version": 1, "ok": true|false, ... }`)
/// along with a boolean indicating `ok`.
pub fn dispatch_cli_direct_bytes(
    raw_request: &[u8],
    expected_paths: &ProfilePaths,
    caller: &CallerContext,
    now: DateTime<Utc>,
) -> (Value, bool) {
    match dispatch_inner(raw_request, expected_paths, caller, now, None) {
        Ok(val) => (val, true),
        Err(err) => (err.to_wire_response(), false),
    }
}

/// Executes a single `rpc_socket`-style JSON wire frame including `control: 1` `hello`
/// negotiation and `service_instance_id` fencing (`docs/protocol.md` §§3.1, 3.2).
pub fn dispatch_rpc_bytes(
    raw_request: &[u8],
    expected_paths: &ProfilePaths,
    caller: &CallerContext,
    now: DateTime<Utc>,
    service: &RpcServiceIdentity,
) -> (Value, bool) {
    let is_control = parse_strict_json_bytes(raw_request)
        .ok()
        .and_then(|v| v.as_object().and_then(|m| m.get("control").cloned()))
        .is_some();
    match dispatch_inner(raw_request, expected_paths, caller, now, Some(service)) {
        Ok(val) => (val, true),
        Err(err) => {
            if is_control {
                (
                    serde_json::json!({
                        "control": 1,
                        "ok": false,
                        "error": err.to_wire_response()["error"],
                    }),
                    false,
                )
            } else {
                (err.to_wire_response(), false)
            }
        }
    }
}

fn dispatch_inner(
    raw_request: &[u8],
    expected_paths: &ProfilePaths,
    caller: &CallerContext,
    now: DateTime<Utc>,
    service: Option<&RpcServiceIdentity>,
) -> Result<Value> {
    let val = parse_strict_json_bytes(raw_request)?;
    let obj = val.as_object().ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "Wire request must be a JSON object.",
        )
    })?;

    // Reject forged authority fields explicitly so untrusted JSON can never escalate privileges.
    for forbidden in [
        "actor_role",
        "producer_namespace",
        "producer_id",
        "caller_context",
    ] {
        if obj.contains_key(forbidden) {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Field '{}' is not permitted in wire requests; caller authority is derived strictly from local configuration.",
                    forbidden
                ),
            ));
        }
    }

    if let Some(ctrl_val) = obj.get("control") {
        let ctrl = parse_safe_u64(ctrl_val, "control")?;
        if ctrl != 1 {
            return Err(ApiError::new(
                ErrorCode::UnsupportedProtocolVersion,
                format!("Unsupported control frame version {}.", ctrl),
            ));
        }
        let op = require_str(obj, "op")?;
        if op != "hello" {
            return Err(ApiError::new(
                ErrorCode::UnsupportedFeature,
                format!(
                    "Unsupported control operation '{}'.",
                    sanitize_for_display(op)
                ),
            ));
        }
        let svc = service.ok_or_else(|| {
            ApiError::new(
                ErrorCode::UnsupportedFeature,
                "Control 'hello' is only supported on RPC transport.",
            )
        })?;
        return handle_hello(obj, expected_paths, caller, svc);
    }

    let proto = require_u64(obj, "protocol_version")?;
    if proto != PROTOCOL_VERSION {
        return Err(ApiError::new(
            ErrorCode::UnsupportedProtocolVersion,
            format!(
                "Client requires protocol version {}; service supports [{}..{}]. Store left untouched.",
                proto, PROTOCOL_VERSION, PROTOCOL_VERSION
            ),
        )
        .with_details(serde_json::json!({
            "min_supported_version": PROTOCOL_VERSION,
            "max_supported_version": PROTOCOL_VERSION,
        })));
    }

    let mut cleaned_obj = obj.clone();
    if let Some(svc) = service {
        let req_inst = require_str(obj, "service_instance_id")?;
        if req_inst != svc.service_instance_id {
            return Err(ApiError::new(
                ErrorCode::ServiceInstanceMismatch,
                format!(
                    "Request targeted daemon instance '{}', but connected instance is '{}'. Re-run hello handshake.",
                    sanitize_for_display(req_inst),
                    sanitize_for_display(&svc.service_instance_id),
                ),
            )
            .with_details(serde_json::json!({
                "actual_service_instance_id": svc.service_instance_id,
            })));
        }
        cleaned_obj.remove("service_instance_id");
    }
    let obj = &cleaned_obj;

    let op = require_str(obj, "op")?;
    let wake_profile = require_str(obj, "wake_profile")?;
    validate_wake_profile(wake_profile)?;
    if wake_profile != expected_paths.wake_profile {
        return Err(ApiError::new(
            ErrorCode::ConsumerUnauthorized,
            format!(
                "Request wake_profile '{}' does not match active profile '{}'; callers cannot cross profile scopes.",
                sanitize_for_display(wake_profile),
                sanitize_for_display(&expected_paths.wake_profile),
            ),
        ));
    }
    let paths = expected_paths;

    match op {
        "status" => {
            reject_unknown_fields(obj, &["protocol_version", "op", "wake_profile"])?;
            let resp = store::status(paths, caller)?;
            to_value(resp)
        }
        "events.publish" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "idempotency_key",
                    "consumer_id",
                    "policy",
                    "event",
                ],
            )?;
            let idempotency_key = require_str(obj, "idempotency_key")?.to_string();
            let consumer_id = require_str(obj, "consumer_id")?.to_string();
            let policy_str = require_str(obj, "policy")?;
            let requested_policy = Policy::from_str(policy_str)?;
            let event_obj = obj
                .get("event")
                .and_then(|v| v.as_object())
                .ok_or_else(|| {
                    ApiError::new(
                        ErrorCode::InvalidPayload,
                        "Missing or non-object required field 'event'.",
                    )
                })?;
            let event = parse_event_input(event_obj)?;
            let input = PublishInput {
                idempotency_key,
                consumer_id,
                requested_policy,
                event,
                target_scope: TargetScope::Consumer,
                occurrence_id: None,
            };
            let resp = store::publish(paths, caller, &input, now)?;
            to_value(resp)
        }
        "events.snapshot" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "consumer_id",
                    "after_cursor",
                ],
            )?;
            let consumer_id = require_str(obj, "consumer_id")?;
            let after_cursor = optional_u64(obj, "after_cursor")?;
            let resp = store::snapshot(paths, caller, consumer_id, after_cursor)?;
            to_value(resp)
        }
        "events.inbox" | "events.list" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "consumer_id",
                    "after_cursor",
                    "up_to_cursor",
                    "limit",
                    "include_acked",
                ],
            )?;
            let consumer_id = require_str(obj, "consumer_id")?.to_string();
            let after_cursor = optional_u64(obj, "after_cursor")?.unwrap_or(0);
            let up_to_cursor = optional_u64(obj, "up_to_cursor")?;
            let limit = match optional_u64(obj, "limit")? {
                Some(n) => {
                    if n == 0 || n > MAX_INBOX_LIMIT as u64 {
                        return Err(ApiError::new(
                            ErrorCode::InvalidPayload,
                            format!("Field 'limit' must be between 1 and {}.", MAX_INBOX_LIMIT),
                        ));
                    }
                    n as usize
                }
                None => DEFAULT_INBOX_LIMIT,
            };
            let include_acked = optional_bool(obj, "include_acked")?.unwrap_or(false);
            let query = InboxQuery {
                consumer_id,
                after_cursor,
                up_to_cursor,
                limit,
                include_acked,
            };
            let resp = store::inbox(paths, caller, &query)?;
            to_value(resp)
        }
        "events.show" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "consumer_id",
                    "delivery_id",
                ],
            )?;
            let consumer_id = require_str(obj, "consumer_id")?;
            let delivery_id = require_u64(obj, "delivery_id")?;
            let resp = store::show(paths, caller, consumer_id, delivery_id)?;
            to_value(resp)
        }
        "events.ack" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "consumer_id",
                    "delivery_ids",
                ],
            )?;
            let expected = require_str(obj, "expected_store_incarnation_id")?;
            let consumer_id = require_str(obj, "consumer_id")?;
            let delivery_ids = require_delivery_id_array(obj, "delivery_ids")?;
            let resp = store::ack(paths, caller, expected, consumer_id, &delivery_ids, now)?;
            to_value(resp)
        }
        "timers.schedule" => {
            let input = parse_schedule_timer_input(obj, caller)?;
            let resp = timers::schedule(paths, caller, &input, now)?;
            to_value(resp)
        }
        "timers.list" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "consumer_id",
                    "state",
                    "include_settled",
                    "after_fire_at",
                    "after_timer_id",
                    "limit",
                ],
            )?;
            let consumer_id = optional_str(obj, "consumer_id")?.map(str::to_string);
            let state = match optional_str(obj, "state")? {
                Some(s) => Some(TimerState::from_str(s)?),
                None => None,
            };
            let include_settled = optional_bool(obj, "include_settled")?.unwrap_or(false);
            let after_fire_at = optional_str(obj, "after_fire_at")?.map(str::to_string);
            let after_timer_id = optional_str(obj, "after_timer_id")?.map(str::to_string);
            let limit = match optional_u64(obj, "limit")? {
                Some(n) => {
                    if n == 0 || n > MAX_TIMER_LIST_LIMIT as u64 {
                        return Err(ApiError::new(
                            ErrorCode::InvalidPayload,
                            format!(
                                "Field 'limit' must be between 1 and {}.",
                                MAX_TIMER_LIST_LIMIT
                            ),
                        ));
                    }
                    n as usize
                }
                None => DEFAULT_TIMER_LIST_LIMIT,
            };
            let query = TimerListQuery {
                consumer_id,
                state,
                include_settled,
                after_fire_at,
                after_timer_id,
                limit,
            };
            let resp = timers::list(paths, caller, &query)?;
            to_value(resp)
        }
        "timers.show" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "timer_id",
                    "consumer_id",
                ],
            )?;
            let timer_id = require_str(obj, "timer_id")?;
            let consumer_id = optional_str(obj, "consumer_id")?;
            let resp = timers::show(paths, caller, timer_id, consumer_id)?;
            to_value(resp)
        }
        "timers.cancel" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "timer_id",
                ],
            )?;
            let expected = require_str(obj, "expected_store_incarnation_id")?;
            let timer_id = require_str(obj, "timer_id")?;
            let resp = timers::cancel(paths, caller, expected, timer_id, now)?;
            to_value(resp)
        }
        "session.attach" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "session_ref",
                    "consumer_ids",
                    "attach_mode",
                    "continuity_token",
                    "handoff_token",
                    "surface_mode",
                    "surface_visibility",
                    "capabilities",
                    "local_readiness",
                    "guard_reason",
                    "lease_ttl_seconds",
                ],
            )?;
            let req = parse_session_attach_req(obj)?;
            let resp = wake::session_attach(paths, caller, &req, now)?;
            to_value(resp)
        }
        "session.heartbeat" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "attachment_id",
                    "binding_revision",
                    "owner_epoch",
                    "request_ownership",
                    "local_readiness",
                    "guard_reason",
                    "surface_visibility",
                    "lease_ttl_seconds",
                ],
            )?;
            let req = SessionHeartbeatRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                attachment_id: require_str(obj, "attachment_id")?.to_string(),
                binding_revision: require_u64(obj, "binding_revision")?,
                owner_epoch: require_u64(obj, "owner_epoch")?,
                request_ownership: optional_bool(obj, "request_ownership")?.unwrap_or(false),
                local_readiness: match optional_str(obj, "local_readiness")? {
                    Some(s) => Some(LocalReadiness::from_str(s)?),
                    None => None,
                },
                guard_reason: optional_str(obj, "guard_reason")?.map(str::to_string),
                surface_visibility: match optional_str(obj, "surface_visibility")? {
                    Some(s) => Some(SurfaceVisibility::from_str(s)?),
                    None => None,
                },
                lease_ttl_seconds: optional_u64(obj, "lease_ttl_seconds")?,
            };
            let resp = wake::session_heartbeat(paths, caller, &req, now)?;
            to_value(resp)
        }
        "session.rebind" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "attachment_id",
                    "binding_revision",
                    "owner_epoch",
                    "consumer_ids",
                    "requires_reopen",
                ],
            )?;
            let req = SessionRebindRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                attachment_id: require_str(obj, "attachment_id")?.to_string(),
                binding_revision: require_u64(obj, "binding_revision")?,
                owner_epoch: require_u64(obj, "owner_epoch")?,
                consumer_ids: require_string_array(obj, "consumer_ids")?,
                requires_reopen: optional_bool(obj, "requires_reopen")?.unwrap_or(false),
            };
            let resp = wake::session_rebind(paths, caller, &req, now)?;
            to_value(resp)
        }
        "session.detach" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "attachment_id",
                    "binding_revision",
                    "owner_epoch",
                    "reason",
                ],
            )?;
            let req = SessionDetachRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                attachment_id: require_str(obj, "attachment_id")?.to_string(),
                binding_revision: require_u64(obj, "binding_revision")?,
                owner_epoch: require_u64(obj, "owner_epoch")?,
                reason: optional_str(obj, "reason")?.map(str::to_string),
            };
            let resp = wake::session_detach(paths, caller, &req, now)?;
            to_value(resp)
        }
        "session.stop" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "session_ref",
                    "reason",
                ],
            )?;
            let expected = require_str(obj, "expected_store_incarnation_id")?;
            let sr = require_session_ref(obj, "session_ref")?;
            let reason = optional_str(obj, "reason")?;
            let resp = wake::session_stop(paths, caller, expected, &sr, reason, now)?;
            to_value(resp)
        }
        "session.clear_stop" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "session_ref",
                    "source",
                ],
            )?;
            let expected = require_str(obj, "expected_store_incarnation_id")?;
            let sr = require_session_ref(obj, "session_ref")?;
            let source = ClearStopSource::from_str(require_str(obj, "source")?)?;
            let resp = wake::session_clear_stop(paths, caller, expected, &sr, source, now)?;
            to_value(resp)
        }
        "wake.claim" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "attachment_id",
                    "binding_revision",
                    "owner_epoch",
                    "consumer_id",
                    "occurrence_id",
                    "local_readiness",
                    "guard_reason",
                    "claim_ttl_seconds",
                ],
            )?;
            let req = WakeClaimRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                attachment_id: require_str(obj, "attachment_id")?.to_string(),
                binding_revision: require_u64(obj, "binding_revision")?,
                owner_epoch: require_u64(obj, "owner_epoch")?,
                consumer_id: require_str(obj, "consumer_id")?.to_string(),
                occurrence_id: optional_str(obj, "occurrence_id")?.map(str::to_string),
                local_readiness: match optional_str(obj, "local_readiness")? {
                    Some(s) => Some(LocalReadiness::from_str(s)?),
                    None => None,
                },
                guard_reason: optional_str(obj, "guard_reason")?.map(str::to_string),
                claim_ttl_seconds: optional_u64(obj, "claim_ttl_seconds")?,
            };
            let resp = wake::wake_claim(paths, caller, &req, now)?;
            to_value(resp)
        }
        "wake.defer" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "attachment_id",
                    "binding_revision",
                    "owner_epoch",
                    "consumer_id",
                    "reason",
                ],
            )?;
            let req = WakeDeferRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                attachment_id: require_str(obj, "attachment_id")?.to_string(),
                binding_revision: require_u64(obj, "binding_revision")?,
                owner_epoch: require_u64(obj, "owner_epoch")?,
                consumer_id: require_str(obj, "consumer_id")?.to_string(),
                reason: require_str(obj, "reason")?.to_string(),
            };
            let resp = wake::wake_defer(paths, caller, &req, now)?;
            to_value(resp)
        }
        "wake.mark_dispatching" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "attempt_id",
                    "attachment_id",
                    "binding_revision",
                    "owner_epoch",
                ],
            )?;
            let req = WakeMarkDispatchingRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                attempt_id: require_str(obj, "attempt_id")?.to_string(),
                attachment_id: require_str(obj, "attachment_id")?.to_string(),
                binding_revision: require_u64(obj, "binding_revision")?,
                owner_epoch: require_u64(obj, "owner_epoch")?,
            };
            let resp = wake::wake_mark_dispatching(paths, caller, &req, now)?;
            to_value(resp)
        }
        "wake.release_unsent" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "attempt_id",
                    "attachment_id",
                    "binding_revision",
                    "owner_epoch",
                    "reason",
                ],
            )?;
            let req = WakeReleaseUnsentRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                attempt_id: require_str(obj, "attempt_id")?.to_string(),
                attachment_id: require_str(obj, "attachment_id")?.to_string(),
                binding_revision: require_u64(obj, "binding_revision")?,
                owner_epoch: require_u64(obj, "owner_epoch")?,
                reason: require_str(obj, "reason")?.to_string(),
            };
            let resp = wake::wake_release_unsent(paths, caller, &req, now)?;
            to_value(resp)
        }
        "wake.report" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "attempt_id",
                    "attachment_id",
                    "binding_revision",
                    "owner_epoch",
                    "outcome",
                    "observed_evidence",
                    "host_ref",
                    "error_code",
                    "reason",
                    "stop_session",
                ],
            )?;
            let req = WakeReportRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                attempt_id: require_str(obj, "attempt_id")?.to_string(),
                attachment_id: require_str(obj, "attachment_id")?.to_string(),
                binding_revision: require_u64(obj, "binding_revision")?,
                owner_epoch: require_u64(obj, "owner_epoch")?,
                outcome: WakeReportOutcome::from_str(require_str(obj, "outcome")?)?,
                observed_evidence: match optional_str(obj, "observed_evidence")? {
                    Some(s) => Some(ObservedEvidence::from_str(s)?),
                    None => None,
                },
                host_ref: optional_str(obj, "host_ref")?.map(str::to_string),
                error_code: optional_str(obj, "error_code")?.map(str::to_string),
                reason: optional_str(obj, "reason")?.map(str::to_string),
                stop_session: optional_bool(obj, "stop_session")?.unwrap_or(false),
            };
            let resp = wake::wake_report(paths, caller, &req, now)?;
            to_value(resp)
        }
        "wake.confirm" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "attempt_id",
                    "attachment_id",
                    "binding_revision",
                    "owner_epoch",
                    "observed_evidence",
                    "correlation",
                ],
            )?;
            let corr_obj = obj
                .get("correlation")
                .and_then(|v| v.as_object())
                .ok_or_else(|| {
                    ApiError::new(
                        ErrorCode::InvalidPayload,
                        "Missing or non-object required field 'correlation'.",
                    )
                })?;
            reject_unknown_fields(corr_obj, &["session_id", "wake_nonce", "host_turn_id"])?;
            let req = WakeConfirmRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                attempt_id: require_str(obj, "attempt_id")?.to_string(),
                attachment_id: require_str(obj, "attachment_id")?.to_string(),
                binding_revision: require_u64(obj, "binding_revision")?,
                owner_epoch: require_u64(obj, "owner_epoch")?,
                observed_evidence: ObservedEvidence::from_str(require_str(
                    obj,
                    "observed_evidence",
                )?)?,
                correlation: ConfirmationCorrelation {
                    session_id: require_str(corr_obj, "session_id")?.to_string(),
                    wake_nonce: optional_str(corr_obj, "wake_nonce")?.map(str::to_string),
                    host_turn_id: optional_str(corr_obj, "host_turn_id")?.map(str::to_string),
                },
            };
            let resp = wake::wake_confirm(paths, caller, &req, now)?;
            to_value(resp)
        }
        "wake.turn_settled" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "attempt_id",
                    "attachment_id",
                    "binding_revision",
                    "owner_epoch",
                    "turn_outcome",
                    "reason",
                ],
            )?;
            let req = WakeTurnSettledRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                attempt_id: require_str(obj, "attempt_id")?.to_string(),
                attachment_id: require_str(obj, "attachment_id")?.to_string(),
                binding_revision: require_u64(obj, "binding_revision")?,
                owner_epoch: require_u64(obj, "owner_epoch")?,
                turn_outcome: TurnOutcome::from_str(require_str(obj, "turn_outcome")?)?,
                reason: optional_str(obj, "reason")?.map(str::to_string),
            };
            let resp = wake::wake_turn_settled(paths, caller, &req, now)?;
            to_value(resp)
        }
        "wake.recover" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "consumer_id",
                    "attempt_id",
                    "disposition",
                    "verified_old_sender_stopped",
                ],
            )?;
            let req = WakeRecoverRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                consumer_id: require_str(obj, "consumer_id")?.to_string(),
                attempt_id: require_str(obj, "attempt_id")?.to_string(),
                disposition: RecoverDisposition::from_str(require_str(obj, "disposition")?)?,
                verified_old_sender_stopped: optional_bool(obj, "verified_old_sender_stopped")?
                    .unwrap_or(false),
            };
            let resp = wake::wake_recover(paths, caller, &req, now)?;
            to_value(resp)
        }
        "wake.diagnostics" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "consumer_id",
                    "session_ref",
                    "limit",
                ],
            )?;
            let limit = match optional_u64(obj, "limit")? {
                Some(n) => {
                    if n == 0 || n > MAX_DIAGNOSTICS_LIMIT as u64 {
                        return Err(ApiError::new(
                            ErrorCode::InvalidPayload,
                            format!(
                                "Field 'limit' must be between 1 and {}.",
                                MAX_DIAGNOSTICS_LIMIT
                            ),
                        ));
                    }
                    n as usize
                }
                None => DEFAULT_DIAGNOSTICS_LIMIT,
            };
            let query = DiagnosticsQuery {
                consumer_id: optional_str(obj, "consumer_id")?.map(str::to_string),
                session_ref: parse_optional_session_ref_val(obj.get("session_ref"))?,
                limit: Some(limit),
            };
            let resp = wake::wake_diagnostics(paths, caller, &query, now)?;
            to_value(resp)
        }
        "resume.register" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "session_ref",
                    "consumer_id",
                    "workspace_path",
                    "session_path",
                    "exclusion_key",
                    "exclusion_mechanism",
                    "launcher_id",
                    "surface_kind",
                    "surface_context",
                    "archived",
                ],
            )?;
            let surface_context = match obj.get("surface_context") {
                None | Some(Value::Null) => None,
                Some(Value::Object(map)) => Some(map.clone()),
                Some(_) => {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        "Field 'surface_context' must be a JSON object or null.",
                    ));
                }
            };
            let exclusion_mechanism = match optional_str(obj, "exclusion_mechanism")? {
                Some(s) => ExclusionMechanism::from_str(s)?,
                None => ExclusionMechanism::SqliteDeleteSharedExclusive,
            };
            let req = ResumeRegisterRequest {
                session_ref: require_session_ref(obj, "session_ref")?,
                consumer_id: require_str(obj, "consumer_id")?.to_string(),
                workspace_path: require_str(obj, "workspace_path")?.to_string(),
                session_path: optional_str(obj, "session_path")?.unwrap_or("").to_string(),
                exclusion_key: require_str(obj, "exclusion_key")?.to_string(),
                exclusion_mechanism,
                launcher_id: optional_str(obj, "launcher_id")?.map(str::to_string),
                surface_kind: optional_str(obj, "surface_kind")?.map(str::to_string),
                surface_context,
                archived: optional_bool(obj, "archived")?.unwrap_or(false),
            };
            let resp = resume::resume_register(paths, caller, &req, now)?;
            to_value(resp)
        }
        "resume.unregister" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "session_ref",
                    "archive_only",
                ],
            )?;
            let req = ResumeUnregisterRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                session_ref: require_session_ref(obj, "session_ref")?,
                archive_only: optional_bool(obj, "archive_only")?.unwrap_or(false),
            };
            let resp = resume::resume_unregister(paths, caller, &req, now)?;
            to_value(resp)
        }
        "resume.list" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "consumer_id",
                    "harness",
                ],
            )?;
            let resp = resume::resume_list(
                paths,
                caller,
                optional_str(obj, "consumer_id")?,
                optional_str(obj, "harness")?,
            )?;
            to_value(resp)
        }
        "resume.pending" => {
            reject_unknown_fields(obj, &["protocol_version", "op", "wake_profile"])?;
            let resp = resume::resume_pending(paths, caller, now)?;
            to_value(resp)
        }
        "resume.claim" => {
            reject_unknown_fields(
                obj,
                &[
                    "protocol_version",
                    "op",
                    "wake_profile",
                    "expected_store_incarnation_id",
                    "launcher_id",
                    "occurrence_id",
                    "resume_grant_id",
                    "session_ref",
                    "writer_exclusion",
                    "handoff_ttl_seconds",
                ],
            )?;
            let writer_exclusion = match obj.get("writer_exclusion") {
                None | Some(Value::Null) => None,
                Some(Value::Object(m)) => {
                    reject_unknown_fields(
                        m,
                        &[
                            "exclusion_key",
                            "mechanism",
                            "held_by_launcher",
                            "handoff_mode",
                        ],
                    )?;
                    Some(WriterExclusionInfo {
                        exclusion_key: require_str(m, "exclusion_key")?.to_string(),
                        mechanism: ExclusionMechanism::from_str(require_str(m, "mechanism")?)?,
                        held_by_launcher: optional_bool(m, "held_by_launcher")?.unwrap_or(false),
                        handoff_mode: match optional_str(m, "handoff_mode")? {
                            Some(s) => LockHandoffMode::from_str(s)?,
                            None => LockHandoffMode::LauncherHeldExclusive,
                        },
                    })
                }
                Some(_) => {
                    return Err(ApiError::new(
                        ErrorCode::InvalidPayload,
                        "Field 'writer_exclusion' must be an object.",
                    ));
                }
            };
            let req = ResumeClaimRequest {
                expected_store_incarnation_id: require_str(obj, "expected_store_incarnation_id")?
                    .to_string(),
                launcher_id: require_str(obj, "launcher_id")?.to_string(),
                occurrence_id: require_str(obj, "occurrence_id")?.to_string(),
                resume_grant_id: require_str(obj, "resume_grant_id")?.to_string(),
                session_ref: require_session_ref(obj, "session_ref")?,
                writer_exclusion,
                handoff_ttl_seconds: optional_u64(obj, "handoff_ttl_seconds")?,
            };
            let resp = resume::resume_claim(paths, caller, &req, now)?;
            to_value(resp)
        }
        "events.follow" => Err(ApiError::new(
            ErrorCode::UnsupportedFeature,
            "Operation 'events.follow' requires optional push-hint support not enabled in direct CLI mode; use 'events.snapshot'.",
        )),
        other => Err(ApiError::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "Operation '{}' is not enabled in direct CLI mode.",
                sanitize_for_display(other)
            ),
        )),
    }
}

pub fn parse_schedule_timer_input(
    obj: &Map<String, Value>,
    caller: &CallerContext,
) -> Result<ScheduleTimerInput> {
    reject_forbidden_command_fields(obj)?;
    reject_unknown_fields(
        obj,
        &[
            "protocol_version",
            "op",
            "wake_profile",
            "request_id",
            "consumer_id",
            "pinned_session_ref",
            "schedule_spec",
            "grace_seconds",
            "expires_at",
            "expire_after_seconds",
            "allow_late_open_wake",
            "policy",
            "payload",
        ],
    )?;

    let consumer_id = require_str(obj, "consumer_id")?.to_string();
    // Session-bound callers default to pinning their own session_ref when `pinned_session_ref`
    // is omitted (matching CLI behavior and docs/protocol.md §2.3 & §6.3); passing explicit
    // `"pinned_session_ref": null` opts out to a consumer-wide timer.
    let pinned_session_ref = match obj.get("pinned_session_ref") {
        None => match caller {
            CallerContext::BoundAgent {
                session_ref: Some(sr),
                ..
            } => Some(sr.clone()),
            _ => None,
        },
        Some(v) => parse_optional_session_ref_val(Some(v))?,
    };

    parse_schedule_timer_fields(obj, consumer_id, pinned_session_ref, None)
}

/// Default delivery policy when omitted by a CLI or MCP caller:
/// `wake_if_open` capped at the bound caller's configured `policy_ceiling` so
/// cross-transport retries with the same `request_id` stay identical without
/// exceeding an `inbox_only` or `notify` ceiling.
pub(crate) fn default_schedule_policy(caller: &CallerContext) -> Policy {
    match caller {
        CallerContext::BoundAgent { policy_ceiling, .. } => {
            std::cmp::min(*policy_ceiling, Policy::WakeIfOpen)
        }
        _ => Policy::WakeIfOpen,
    }
}

pub(crate) fn parse_schedule_timer_fields(
    obj: &Map<String, Value>,
    consumer_id: String,
    pinned_session_ref: Option<SessionRef>,
    default_policy: Option<Policy>,
) -> Result<ScheduleTimerInput> {
    let request_id = require_str(obj, "request_id")?.to_string();

    let spec_obj = obj
        .get("schedule_spec")
        .and_then(|v| v.as_object())
        .ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidDeadline,
                "Missing or non-object required field 'schedule_spec'.",
            )
        })?;
    let schedule_spec = parse_schedule_spec(spec_obj)?;

    let grace_seconds = match obj.get("grace_seconds") {
        None | Some(Value::Null) => DEFAULT_TIMER_GRACE_SECONDS,
        Some(v) => parse_deadline_i64(v, "grace_seconds")?,
    };

    let has_expires_at = matches!(obj.get("expires_at"), Some(v) if !v.is_null());
    let has_expire_after = matches!(obj.get("expire_after_seconds"), Some(v) if !v.is_null());
    if has_expires_at && has_expire_after {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            "Specify at most one of 'expires_at' or 'expire_after_seconds'.",
        ));
    }
    let expire_spec = if has_expires_at {
        let s = obj
            .get("expires_at")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                ApiError::new(
                    ErrorCode::InvalidDeadline,
                    "Field 'expires_at' must be an RFC 3339 string with explicit offset.",
                )
            })?;
        ExpireSpec::Absolute(s.to_string())
    } else if has_expire_after {
        let secs = parse_deadline_i64(
            obj.get("expire_after_seconds").unwrap(),
            "expire_after_seconds",
        )?;
        ExpireSpec::RelativeSeconds(secs)
    } else {
        ExpireSpec::None
    };

    let allow_late_open_wake = optional_bool(obj, "allow_late_open_wake")?.unwrap_or(false);
    let requested_policy = match default_policy {
        None => Policy::from_str(require_str(obj, "policy")?)?,
        Some(default) => match optional_str(obj, "policy")? {
            Some(p) => Policy::from_str(p)?,
            None => default,
        },
    };

    let payload_obj = obj
        .get("payload")
        .and_then(|v| v.as_object())
        .ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                "Missing or non-object required field 'payload'.",
            )
        })?;
    let payload = parse_timer_payload_input(payload_obj)?;

    Ok(ScheduleTimerInput {
        request_id,
        consumer_id,
        pinned_session_ref,
        schedule_spec,
        grace_seconds,
        expire_spec,
        allow_late_open_wake,
        requested_policy,
        payload,
    })
}

pub fn parse_timer_payload_input(obj: &Map<String, Value>) -> Result<TimerPayloadInput> {
    reject_forbidden_command_fields(obj)?;
    reject_unknown_fields(obj, &["kind", "subject_ref", "summary", "details"])?;
    let kind = require_str(obj, "kind")?.to_string();
    let subject_ref = require_str(obj, "subject_ref")?.to_string();
    let summary = require_str(obj, "summary")?.to_string();
    let details = match obj.get("details") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(m)) => {
            reject_forbidden_command_fields(m)?;
            m.clone()
        }
        Some(_) => {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                "Field 'payload.details' must be a JSON object when provided.",
            ));
        }
    };
    Ok(TimerPayloadInput {
        kind,
        subject_ref,
        summary,
        details,
    })
}

pub fn parse_schedule_spec(obj: &Map<String, Value>) -> Result<ScheduleSpec> {
    let kind = obj.get("kind").and_then(|v| v.as_str()).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidDeadline,
            "schedule_spec.kind must be 'relative' or 'absolute'.",
        )
    })?;
    match kind {
        "relative" => {
            reject_unknown_fields(obj, &["kind", "delay_seconds"])?;
            let val = obj.get("delay_seconds").ok_or_else(|| {
                ApiError::new(
                    ErrorCode::InvalidDeadline,
                    "Missing required integer field 'schedule_spec.delay_seconds'.",
                )
            })?;
            let delay_seconds = parse_deadline_i64(val, "schedule_spec.delay_seconds")?;
            Ok(ScheduleSpec::Relative { delay_seconds })
        }
        "absolute" => {
            reject_unknown_fields(obj, &["kind", "fire_at"])?;
            let fire_at = obj.get("fire_at").and_then(|v| v.as_str()).ok_or_else(|| {
                ApiError::new(
                    ErrorCode::InvalidDeadline,
                    "Missing or non-string required field 'schedule_spec.fire_at'.",
                )
            })?;
            Ok(ScheduleSpec::Absolute {
                fire_at: fire_at.to_string(),
            })
        }
        other => Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Invalid schedule_spec.kind '{}'; expected 'relative' or 'absolute'.",
                sanitize_for_display(other)
            ),
        )),
    }
}

pub fn parse_optional_session_ref_val(val: Option<&Value>) -> Result<Option<SessionRef>> {
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(m)) => {
            reject_unknown_fields(m, &["harness", "host_profile", "session_id"])?;
            Ok(Some(SessionRef {
                harness: require_str(m, "harness")?.to_string(),
                host_profile: require_str(m, "host_profile")?.to_string(),
                session_id: require_str(m, "session_id")?.to_string(),
            }))
        }
        Some(_) => Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Field 'pinned_session_ref' must be an object or null.",
        )),
    }
}

pub fn reject_forbidden_command_fields(obj: &Map<String, Value>) -> Result<()> {
    for (key, value) in obj {
        if FORBIDDEN_COMMAND_FIELDS.contains(&key.as_str()) {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Field '{}' is forbidden: timers never store or execute shell commands.",
                    key
                ),
            ));
        }
        reject_forbidden_command_fields_in_value(value)?;
    }
    Ok(())
}

fn reject_forbidden_command_fields_in_value(value: &Value) -> Result<()> {
    match value {
        Value::Object(map) => reject_forbidden_command_fields(map),
        Value::Array(items) => {
            for item in items {
                reject_forbidden_command_fields_in_value(item)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn optional_str<'a>(obj: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Field '{}' must be a string.", key),
        )),
    }
}

fn parse_deadline_i64(val: &Value, field: &str) -> Result<i64> {
    val.as_i64().ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidDeadline,
            format!("Field '{}' must be an integer number of seconds.", field),
        )
    })
}

pub fn parse_event_input(obj: &Map<String, Value>) -> Result<EventInput> {
    reject_unknown_fields(
        obj,
        &["kind", "occurred_at", "subject_ref", "summary", "details"],
    )?;
    let kind = require_str(obj, "kind")?.to_string();
    let occurred_at = require_str(obj, "occurred_at")?.to_string();
    let subject_ref = require_str(obj, "subject_ref")?.to_string();
    let summary = require_str(obj, "summary")?.to_string();
    let details = match obj.get("details") {
        None => Map::new(),
        Some(Value::Object(m)) => m.clone(),
        Some(_) => {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                "Field 'event.details' must be a JSON object when provided.",
            ));
        }
    };
    Ok(EventInput {
        kind,
        occurred_at,
        subject_ref,
        summary,
        details,
    })
}

fn reject_unknown_fields(obj: &Map<String, Value>, allowed: &[&str]) -> Result<()> {
    for key in obj.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                format!(
                    "Unknown or disallowed field '{}' in request.",
                    sanitize_for_display(key)
                ),
            ));
        }
    }
    Ok(())
}

pub(crate) fn require_str<'a>(obj: &'a Map<String, Value>, key: &str) -> Result<&'a str> {
    obj.get(key).and_then(|v| v.as_str()).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Missing or non-string required field '{}'.", key),
        )
    })
}

pub(crate) fn require_u64(obj: &Map<String, Value>, key: &str) -> Result<u64> {
    let val = obj.get(key).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Missing required integer field '{}'.", key),
        )
    })?;
    parse_safe_u64(val, key)
}

pub(crate) fn optional_u64(obj: &Map<String, Value>, key: &str) -> Result<Option<u64>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(val) => Ok(Some(parse_safe_u64(val, key)?)),
    }
}

pub(crate) fn optional_bool(obj: &Map<String, Value>, key: &str) -> Result<Option<bool>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Field '{}' must be a boolean.", key),
        )),
    }
}

pub(crate) fn parse_safe_u64(val: &Value, key: &str) -> Result<u64> {
    let Some(n) = val.as_u64() else {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Field '{}' must be a non-negative safe integer.", key),
        ));
    };
    if n > MAX_SAFE_INT {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Field '{}' value {} exceeds maximum safe integer {}.",
                key, n, MAX_SAFE_INT
            ),
        ));
    }
    Ok(n)
}

pub(crate) fn require_delivery_id_array(obj: &Map<String, Value>, key: &str) -> Result<Vec<u64>> {
    let arr = obj.get(key).and_then(|v| v.as_array()).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Missing or non-array required field '{}'.", key),
        )
    })?;
    if arr.is_empty() || arr.len() > MAX_ACK_BATCH {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Field '{}' must contain between 1 and {} delivery IDs.",
                key, MAX_ACK_BATCH
            ),
        ));
    }
    let mut ids = Vec::with_capacity(arr.len());
    for item in arr {
        let id = parse_safe_u64(item, key)?;
        if id == 0 {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                "delivery_ids must contain positive integers >= 1.",
            ));
        }
        ids.push(id);
    }
    Ok(ids)
}

fn handle_hello(
    obj: &Map<String, Value>,
    paths: &ProfilePaths,
    caller: &CallerContext,
    svc: &RpcServiceIdentity,
) -> Result<Value> {
    reject_unknown_fields(
        obj,
        &["control", "op", "client", "supported_protocol_versions"],
    )?;
    let versions = obj
        .get("supported_protocol_versions")
        .and_then(|v| v.as_array())
        .ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                "Missing or non-array required field 'supported_protocol_versions'.",
            )
        })?;
    let mut parsed_versions = Vec::with_capacity(versions.len());
    for v in versions {
        parsed_versions.push(parse_safe_u64(v, "supported_protocol_versions")?);
    }
    if !parsed_versions.contains(&PROTOCOL_VERSION) {
        let req_desc = parsed_versions
            .first()
            .map(u64::to_string)
            .unwrap_or_else(|| "none".to_string());
        return Err(ApiError::new(
            ErrorCode::UnsupportedProtocolVersion,
            format!(
                "Client requires protocol version {}; service supports [{}..{}]. Store left untouched.",
                req_desc, PROTOCOL_VERSION, PROTOCOL_VERSION
            ),
        )
        .with_details(serde_json::json!({
            "min_supported_version": PROTOCOL_VERSION,
            "max_supported_version": PROTOCOL_VERSION,
        })));
    }
    let st = store::status(paths, caller)?;
    let resp = HelloResponse {
        control: 1,
        ok: true,
        protocol_version: PROTOCOL_VERSION,
        min_supported_version: PROTOCOL_VERSION,
        max_supported_version: PROTOCOL_VERSION,
        service_instance_id: svc.service_instance_id.clone(),
        service_generation: svc.service_generation,
        schema_version: st.schema_version.flatten().unwrap_or(SCHEMA_VERSION),
        store_incarnation_id: st.store_incarnation_id.flatten(),
        dedupe_retained_since: st.dedupe_retained_since.flatten(),
        store_health: st.store_health,
        daemon_phase: st.daemon_phase,
        features: vec![
            "inbox_paging".to_string(),
            "one_shot_timers".to_string(),
            "wake_leases".to_string(),
            "resume_grants".to_string(),
        ],
    };
    to_value(resp)
}

fn parse_session_attach_req(obj: &Map<String, Value>) -> Result<SessionAttachRequest> {
    let session_ref = require_session_ref(obj, "session_ref")?;
    let consumer_ids = require_string_array(obj, "consumer_ids")?;
    let attach_mode = match optional_str(obj, "attach_mode")? {
        Some(s) => AttachMode::from_str(s)?,
        None => AttachMode::OrdinaryReopen,
    };
    let surface_mode = optional_str(obj, "surface_mode")?
        .unwrap_or("interactive_tui")
        .to_string();
    let surface_visibility = match optional_str(obj, "surface_visibility")? {
        Some(s) => SurfaceVisibility::from_str(s)?,
        None => SurfaceVisibility::ActiveView,
    };
    let capabilities = match obj.get("capabilities") {
        None | Some(Value::Null) => Capabilities::default(),
        Some(Value::Object(m)) => {
            reject_unknown_fields(
                m,
                &[
                    "pull",
                    "notify_passive",
                    "notify_next_turn",
                    "same_chat_wake",
                    "closed_session_resume",
                    "draft_detection",
                    "confirmation_threshold",
                ],
            )?;
            let def = Capabilities::default();
            Capabilities {
                pull: optional_bool(m, "pull")?.unwrap_or(def.pull),
                notify_passive: optional_bool(m, "notify_passive")?.unwrap_or(def.notify_passive),
                notify_next_turn: optional_bool(m, "notify_next_turn")?
                    .unwrap_or(def.notify_next_turn),
                same_chat_wake: optional_bool(m, "same_chat_wake")?.unwrap_or(def.same_chat_wake),
                closed_session_resume: optional_bool(m, "closed_session_resume")?
                    .unwrap_or(def.closed_session_resume),
                draft_detection: optional_bool(m, "draft_detection")?
                    .unwrap_or(def.draft_detection),
                confirmation_threshold: match optional_str(m, "confirmation_threshold")? {
                    Some(s) => ObservedEvidence::from_str(s)?,
                    None => def.confirmation_threshold,
                },
            }
        }
        Some(_) => {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                "Field 'capabilities' must be a JSON object.",
            ));
        }
    };
    let local_readiness = match optional_str(obj, "local_readiness")? {
        Some(s) => LocalReadiness::from_str(s)?,
        None => LocalReadiness::Unknown,
    };
    Ok(SessionAttachRequest {
        expected_store_incarnation_id: optional_str(obj, "expected_store_incarnation_id")?
            .map(str::to_string),
        session_ref,
        consumer_ids,
        attach_mode,
        continuity_token: optional_str(obj, "continuity_token")?.map(str::to_string),
        handoff_token: optional_str(obj, "handoff_token")?.map(str::to_string),
        surface_mode,
        surface_visibility,
        capabilities,
        local_readiness,
        guard_reason: optional_str(obj, "guard_reason")?.map(str::to_string),
        lease_ttl_seconds: optional_u64(obj, "lease_ttl_seconds")?,
    })
}

fn require_session_ref(obj: &Map<String, Value>, key: &str) -> Result<SessionRef> {
    let val = obj.get(key).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Missing required object field '{}'.", key),
        )
    })?;
    parse_optional_session_ref_val(Some(val))?.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Field '{}' must be a session_ref object.", key),
        )
    })
}

fn require_string_array(obj: &Map<String, Value>, key: &str) -> Result<Vec<String>> {
    let arr = obj.get(key).and_then(|v| v.as_array()).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Missing or non-array required field '{}'.", key),
        )
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item.as_str().ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidPayload,
                format!("Field '{}' must contain only strings.", key),
            )
        })?;
        out.push(s.to_string());
    }
    Ok(out)
}

fn to_value<T: serde::Serialize>(val: T) -> Result<Value> {
    serde_json::to_value(val).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Failed to serialize wire response: {}", e),
        )
    })
}
