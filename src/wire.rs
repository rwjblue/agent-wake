use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use std::str::FromStr;

use crate::config::CallerContext;
use crate::error::{ApiError, ErrorCode, Result};
use crate::jcs::parse_strict_json_bytes;
use crate::model::{
    DEFAULT_INBOX_LIMIT, DEFAULT_TIMER_GRACE_SECONDS, DEFAULT_TIMER_LIST_LIMIT, EventInput,
    ExpireSpec, MAX_ACK_BATCH, MAX_INBOX_LIMIT, MAX_SAFE_INT, MAX_TIMER_LIST_LIMIT,
    PROTOCOL_VERSION, Policy, PublishInput, ScheduleSpec, ScheduleTimerInput, SessionRef,
    TargetScope, TimerPayloadInput, TimerState,
};
use crate::paths::ProfilePaths;
use crate::store::{self, InboxQuery};
use crate::timers::{self, TimerListQuery};
use crate::validate::{FORBIDDEN_COMMAND_FIELDS, sanitize_for_display, validate_wake_profile};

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
    match dispatch_inner(raw_request, expected_paths, caller, now) {
        Ok(val) => (val, true),
        Err(err) => (err.to_wire_response(), false),
    }
}

fn dispatch_inner(
    raw_request: &[u8],
    expected_paths: &ProfilePaths,
    caller: &CallerContext,
    now: DateTime<Utc>,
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

fn to_value<T: serde::Serialize>(val: T) -> Result<Value> {
    serde_json::to_value(val).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Failed to serialize wire response: {}", e),
        )
    })
}
