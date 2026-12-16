use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use std::str::FromStr;

use crate::config::CallerContext;
use crate::error::{ApiError, ErrorCode, Result};
use crate::jcs::parse_strict_json_bytes;
use crate::model::{
    DEFAULT_INBOX_LIMIT, EventInput, MAX_ACK_BATCH, MAX_INBOX_LIMIT, MAX_SAFE_INT,
    PROTOCOL_VERSION, Policy, PublishInput, TargetScope,
};
use crate::paths::ProfilePaths;
use crate::store::{self, InboxQuery};
use crate::validate::{sanitize_for_display, validate_wake_profile};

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
        "events.follow" => Err(ApiError::new(
            ErrorCode::UnsupportedFeature,
            "Operation 'events.follow' requires optional push-hint support not enabled in direct CLI mode; use 'events.snapshot'.",
        )),
        other => Err(ApiError::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "Operation '{}' is not enabled in AW-08 direct CLI inbox mode.",
                sanitize_for_display(other)
            ),
        )),
    }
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

fn require_str<'a>(obj: &'a Map<String, Value>, key: &str) -> Result<&'a str> {
    obj.get(key).and_then(|v| v.as_str()).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Missing or non-string required field '{}'.", key),
        )
    })
}

fn require_u64(obj: &Map<String, Value>, key: &str) -> Result<u64> {
    let val = obj.get(key).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Missing required integer field '{}'.", key),
        )
    })?;
    parse_safe_u64(val, key)
}

fn optional_u64(obj: &Map<String, Value>, key: &str) -> Result<Option<u64>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(val) => Ok(Some(parse_safe_u64(val, key)?)),
    }
}

fn optional_bool(obj: &Map<String, Value>, key: &str) -> Result<Option<bool>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Field '{}' must be a boolean.", key),
        )),
    }
}

fn parse_safe_u64(val: &Value, key: &str) -> Result<u64> {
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

fn require_delivery_id_array(obj: &Map<String, Value>, key: &str) -> Result<Vec<u64>> {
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
