use chrono::{DateTime, Utc};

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
