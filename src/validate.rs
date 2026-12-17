use chrono::{DateTime, Datelike, Timelike, Utc};

use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{MAX_SAFE_INT, RESERVED_NAMESPACE_PREFIX, SessionRef};

/// Escape ASCII and C1 control characters for safe human output and diagnostics.
pub fn sanitize_for_display(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        let code = ch as u32;
        if code <= 0x1F || code == 0x7F || (0x80..=0x9F).contains(&code) {
            out.push_str(&format!("\\u{{{:04x}}}", code));
        } else {
            out.push(ch);
        }
    }
    out
}

pub fn contains_ascii_control(s: &str) -> bool {
    s.bytes().any(|b| b <= 0x1F || b == 0x7F)
}

pub fn validate_wake_profile(profile: &str) -> Result<()> {
    if profile.is_empty()
        || profile.len() > 64
        || profile == "."
        || profile == ".."
        || !profile
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Invalid wake_profile '{}': must match ^[A-Za-z0-9._-]{{1,64}}$ and not be '.' or '..'.",
                sanitize_for_display(profile)
            ),
        ));
    }
    Ok(())
}

pub fn validate_consumer_id(consumer_id: &str) -> Result<()> {
    if consumer_id.is_empty()
        || consumer_id.len() > 128
        || contains_ascii_control(consumer_id)
        || !consumer_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Invalid consumer_id '{}': must match ^[A-Za-z0-9._:-]{{1,128}}$ with no control characters.",
                sanitize_for_display(consumer_id)
            ),
        ));
    }
    Ok(())
}

pub fn validate_opaque_id(field: &str, value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 128
        || contains_ascii_control(value)
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Invalid {} '{}': must match ^[A-Za-z0-9._:-]{{1,128}}$ with no control characters.",
                field,
                sanitize_for_display(value)
            ),
        ));
    }
    Ok(())
}

pub fn validate_producer_namespace(ns: &str, allow_internal: bool) -> Result<()> {
    if ns.is_empty()
        || ns.len() > 128
        || contains_ascii_control(ns)
        || !ns.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b':' | b'-')
        })
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Invalid producer_namespace '{}': must match ^[a-z0-9._:-]{{1,128}}$.",
                sanitize_for_display(ns)
            ),
        ));
    }
    if !allow_internal && ns.starts_with(RESERVED_NAMESPACE_PREFIX) {
        return Err(ApiError::new(
            ErrorCode::ReservedNamespace,
            format!(
                "Producer namespace '{}' uses the reserved '{}' prefix.",
                sanitize_for_display(ns),
                RESERVED_NAMESPACE_PREFIX
            ),
        ));
    }
    Ok(())
}

pub fn validate_idempotency_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > 256 || contains_ascii_control(key) {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Invalid idempotency_key: must be 1..=256 UTF-8 bytes and contain no ASCII control characters.",
        ));
    }
    Ok(())
}

pub fn validate_kind(kind: &str) -> Result<()> {
    if kind.is_empty()
        || kind.len() > 64
        || contains_ascii_control(kind)
        || !kind.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b':' | b'-')
        })
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Invalid event.kind '{}': must match ^[a-z0-9._:-]{{1,64}}$.",
                sanitize_for_display(kind)
            ),
        ));
    }
    Ok(())
}

/// Validates RFC 3339 timestamp with explicit `Z` or `±HH:MM` offset and `T` separator.
/// Returns the UTC instant while callers preserve the original string verbatim.
pub fn validate_occurred_at(occurred_at: &str) -> Result<DateTime<Utc>> {
    if occurred_at.is_empty() || contains_ascii_control(occurred_at) {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Invalid event.occurred_at: must be a valid RFC 3339 timestamp with explicit Z or ±HH:MM offset.",
        ));
    }
    let has_t_sep = occurred_at.as_bytes().get(10) == Some(&b'T')
        || occurred_at.as_bytes().get(10) == Some(&b't');
    if !has_t_sep {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Invalid event.occurred_at '{}': must use RFC 3339 'T' separator and explicit timezone offset.",
                sanitize_for_display(occurred_at)
            ),
        ));
    }
    let parsed = DateTime::parse_from_rfc3339(occurred_at).map_err(|_| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Invalid event.occurred_at '{}': must be a valid RFC 3339 timestamp with explicit Z or ±HH:MM offset.",
                sanitize_for_display(occurred_at)
            ),
        )
    })?;
    Ok(parsed.with_timezone(&Utc))
}

pub fn validate_subject_ref(subject_ref: &str) -> Result<()> {
    if subject_ref.is_empty() || subject_ref.len() > 256 || contains_ascii_control(subject_ref) {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Invalid event.subject_ref: must be 1..=256 UTF-8 bytes and contain no ASCII control characters.",
        ));
    }
    Ok(())
}

pub fn validate_summary(summary: &str) -> Result<()> {
    if summary.is_empty() || summary.len() > 512 || summary.bytes().any(|b| b == 0) {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Invalid event.summary: must be 1..=512 UTF-8 bytes and contain no NUL bytes.",
        ));
    }
    Ok(())
}

pub fn validate_session_ref(sr: &SessionRef) -> Result<()> {
    if sr.harness.is_empty() || sr.harness.len() > 64 || contains_ascii_control(&sr.harness) {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Invalid session_ref.harness: must be 1..=64 bytes with no control characters.",
        ));
    }
    if sr.host_profile.is_empty()
        || sr.host_profile.len() > 256
        || contains_ascii_control(&sr.host_profile)
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Invalid session_ref.host_profile: must be 1..=256 bytes with no control characters.",
        ));
    }
    if sr.session_id.is_empty()
        || sr.session_id.len() > 256
        || contains_ascii_control(&sr.session_id)
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Invalid session_ref.session_id: must be 1..=256 bytes with no control characters.",
        ));
    }
    Ok(())
}

pub fn validate_safe_cursor(cursor: u64) -> Result<()> {
    if cursor > MAX_SAFE_INT {
        return Err(ApiError::new(
            ErrorCode::InvalidCursor,
            format!(
                "Cursor {} exceeds maximum safe integer {}.",
                cursor, MAX_SAFE_INT
            ),
        ));
    }
    Ok(())
}

pub fn validate_safe_delivery_id(id: u64) -> Result<()> {
    if id == 0 || id > MAX_SAFE_INT {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "delivery_id {} must be in safe integer range 1..={}.",
                id, MAX_SAFE_INT
            ),
        ));
    }
    Ok(())
}

pub fn validate_store_incarnation_id(id: &str) -> Result<()> {
    if id.is_empty() || id.len() > 128 || contains_ascii_control(id) {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Invalid expected_store_incarnation_id: must be 1..=128 bytes with no control characters.",
        ));
    }
    Ok(())
}

pub fn validate_request_id(request_id: &str) -> Result<()> {
    if request_id.is_empty() || request_id.len() > 256 || contains_ascii_control(request_id) {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Invalid request_id: must be 1..=256 UTF-8 bytes and contain no ASCII control characters.",
        ));
    }
    Ok(())
}

pub fn validate_timer_id(timer_id: &str) -> Result<()> {
    validate_opaque_id("timer_id", timer_id)
}

/// Validates an RFC 3339 deadline timestamp with explicit `Z` or `±HH:MM` offset and `T` separator.
/// Returns `ErrorCode::InvalidDeadline` on any malformed date, missing offset, or control character.
pub fn validate_deadline_rfc3339(field: &str, value: &str) -> Result<DateTime<Utc>> {
    if value.is_empty() || contains_ascii_control(value) {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Invalid {}: must be a valid RFC 3339 timestamp with explicit Z or ±HH:MM offset.",
                field
            ),
        ));
    }
    let has_t_sep =
        value.as_bytes().get(10) == Some(&b'T') || value.as_bytes().get(10) == Some(&b't');
    if !has_t_sep {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Invalid {} '{}': must use RFC 3339 'T' separator and explicit timezone offset.",
                field,
                sanitize_for_display(value)
            ),
        ));
    }
    let parsed = DateTime::parse_from_rfc3339(value).map_err(|_| {
        ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Invalid {} '{}': must be a valid RFC 3339 timestamp with explicit Z or ±HH:MM offset.",
                field,
                sanitize_for_display(value)
            ),
        )
    })?;
    if parsed.nanosecond() >= 1_000_000_000 {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Invalid {} '{}': leap-second ':60' timestamps are not supported.",
                field,
                sanitize_for_display(value)
            ),
        ));
    }
    let utc = parsed.with_timezone(&Utc);
    if utc.year() < 0 || utc.year() > 9999 {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Invalid {} '{}': resolved UTC year must be within RFC 3339 range 0000..=9999.",
                field,
                sanitize_for_display(value)
            ),
        ));
    }
    Ok(DateTime::from_timestamp_millis(utc.timestamp_millis()).unwrap_or(utc))
}

/// Parses a human-friendly relative duration such as `30s`, `15m`, `4h`, `1d`, or `1h30m`
/// into non-negative seconds. Rejects empty, negative, unitless, unknown-unit, or overflowing values
/// with `ErrorCode::InvalidDeadline`.
pub fn parse_relative_duration(input: &str) -> Result<i64> {
    let trimmed = input.trim();
    if trimmed.is_empty() || contains_ascii_control(trimmed) {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            "Invalid relative duration: expected non-empty duration such as '30s', '15m', '4h', or '1h30m'.",
        ));
    }
    if trimmed.starts_with('-') {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Invalid relative duration '{}': negative delays are not permitted.",
                sanitize_for_display(trimmed)
            ),
        ));
    }
    let bytes = trimmed.as_bytes();
    let mut pos = 0usize;
    let mut total: i64 = 0;
    let mut segments = 0usize;
    while pos < bytes.len() {
        let num_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == num_start || pos >= bytes.len() {
            return Err(ApiError::new(
                ErrorCode::InvalidDeadline,
                format!(
                    "Invalid relative duration '{}': expected <number><unit> segments using s, m, h, or d.",
                    sanitize_for_display(trimmed)
                ),
            ));
        }
        let num: i64 = trimmed[num_start..pos].parse().map_err(|_| {
            ApiError::new(
                ErrorCode::InvalidDeadline,
                format!(
                    "Invalid relative duration '{}': delay overflows safe range.",
                    sanitize_for_display(trimmed)
                ),
            )
        })?;
        let unit = bytes[pos];
        pos += 1;
        let multiplier: i64 = match unit {
            b's' | b'S' => 1,
            b'm' | b'M' => 60,
            b'h' | b'H' => 3600,
            b'd' | b'D' => 86_400,
            _ => {
                return Err(ApiError::new(
                    ErrorCode::InvalidDeadline,
                    format!(
                        "Invalid relative duration '{}': unsupported unit '{}'; expected s, m, h, or d.",
                        sanitize_for_display(trimmed),
                        unit as char
                    ),
                ));
            }
        };
        let part = num.checked_mul(multiplier).ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidDeadline,
                format!(
                    "Invalid relative duration '{}': delay overflows safe range.",
                    sanitize_for_display(trimmed)
                ),
            )
        })?;
        total = total.checked_add(part).ok_or_else(|| {
            ApiError::new(
                ErrorCode::InvalidDeadline,
                format!(
                    "Invalid relative duration '{}': delay overflows safe range.",
                    sanitize_for_display(trimmed)
                ),
            )
        })?;
        segments += 1;
    }
    if segments == 0 {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            "Invalid relative duration: expected at least one <number><unit> segment.",
        ));
    }
    Ok(total)
}

pub const FORBIDDEN_COMMAND_FIELDS: &[&str] =
    &["command", "shell", "exec", "argv", "script", "cmd"];

pub fn validate_short_token(field: &str, value: &str, max_len: usize) -> Result<()> {
    if value.is_empty() || value.len() > max_len || contains_ascii_control(value) {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Invalid {}: must be 1..={} bytes with no ASCII control characters.",
                field, max_len
            ),
        ));
    }
    Ok(())
}

pub fn validate_consumer_id_list(consumer_ids: &[String]) -> Result<Vec<String>> {
    use crate::model::MAX_ATTACH_CONSUMERS;
    if consumer_ids.is_empty() || consumer_ids.len() > MAX_ATTACH_CONSUMERS {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "consumer_ids must contain between 1 and {} consumer IDs.",
                MAX_ATTACH_CONSUMERS
            ),
        ));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut out = Vec::with_capacity(consumer_ids.len());
    for cid in consumer_ids {
        validate_consumer_id(cid)?;
        if seen.insert(cid.clone()) {
            out.push(cid.clone());
        }
    }
    Ok(out)
}

pub fn validate_lease_ttl_seconds(ttl: Option<u64>) -> Result<u64> {
    use crate::model::{DEFAULT_LEASE_TTL_SECONDS, MAX_LEASE_TTL_SECONDS};
    let secs = ttl.unwrap_or(DEFAULT_LEASE_TTL_SECONDS);
    if secs == 0 || secs > MAX_LEASE_TTL_SECONDS {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "lease_ttl_seconds must be between 1 and {} (got {}).",
                MAX_LEASE_TTL_SECONDS, secs
            ),
        ));
    }
    Ok(secs)
}

pub fn validate_claim_ttl_seconds(ttl: Option<u64>) -> Result<u64> {
    use crate::model::{DEFAULT_CLAIM_TTL_SECONDS, MAX_CLAIM_TTL_SECONDS};
    let secs = ttl.unwrap_or(DEFAULT_CLAIM_TTL_SECONDS);
    if secs == 0 || secs > MAX_CLAIM_TTL_SECONDS {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "claim_ttl_seconds must be between 1 and {} (got {}).",
                MAX_CLAIM_TTL_SECONDS, secs
            ),
        ));
    }
    Ok(secs)
}

pub fn validate_confirmation_timeout_seconds(timeout: Option<u64>) -> Result<u64> {
    use crate::model::{DEFAULT_CONFIRMATION_TIMEOUT_SECONDS, MAX_CONFIRMATION_TIMEOUT_SECONDS};
    let secs = timeout.unwrap_or(DEFAULT_CONFIRMATION_TIMEOUT_SECONDS);
    if secs == 0 || secs > MAX_CONFIRMATION_TIMEOUT_SECONDS {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "confirmation_timeout_seconds must be between 1 and {} (got {}).",
                MAX_CONFIRMATION_TIMEOUT_SECONDS, secs
            ),
        ));
    }
    Ok(secs)
}

pub fn validate_confirmation_threshold(threshold: crate::model::ObservedEvidence) -> Result<()> {
    if threshold < crate::model::ObservedEvidence::HostTurnStarted {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "confirmation_threshold must be at least 'host_turn_started'; 'host_enqueue_accepted' is admission evidence only.",
        ));
    }
    Ok(())
}
