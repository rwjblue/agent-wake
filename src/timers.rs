use chrono::{DateTime, Datelike, Duration, Utc};
use rusqlite::{OptionalExtension, Row, params};
use serde_json::{Map, Value};
use std::str::FromStr;

use crate::config::{CallerContext, TimerAccessScope, VisibilityScope};
use crate::error::{ApiError, ErrorCode, Result};
use crate::jcs::{canonicalize_jcs, sha256_hex};
use crate::model::{
    CancelTimerResponse, DEFAULT_TIMER_LIST_LIMIT, DaemonPhase, ExpireSpec, MAX_REQUEST_BYTES,
    MAX_TIMER_LIST_LIMIT, PROTOCOL_VERSION, Policy, ResumeGrantState, SCHEMA_VERSION, ScheduleSpec,
    ScheduleTimerInput, ScheduleTimerResponse, SessionRef, StoreHealth, TargetKind, TimerDetail,
    TimerListResponse, TimerShowResponse, TimerState, TimerSummary, UPDATING_RETRY_AFTER_MS,
};
use crate::paths::{ProfilePaths, ReadLockState, path_exists_checked};
use crate::store::{
    format_utc_rfc3339, format_utc_rfc3339_ms, generate_prefixed_id, map_sqlite_err,
    migrate_store_under_exclusive_lock, open_existing_rw_checked, open_readonly_checked,
    open_writable_latest_rw, tighten_db_sidecar_perms, truncate_to_millis,
};
use crate::validate::{
    sanitize_for_display, validate_consumer_id, validate_deadline_rfc3339, validate_kind,
    validate_request_id, validate_session_ref, validate_store_incarnation_id, validate_subject_ref,
    validate_summary, validate_timer_id,
};

/// Upper bound for relative delays and grace/expiry offsets (100 years) to prevent calendar overflow.
const MAX_OFFSET_SECONDS: i64 = 100 * 365 * 86_400;

/// Computes the canonical RFC 8785 (JCS) representation and lowercase hex SHA-256 digest of a
/// timer's original schedule specification (`docs/protocol.md` §6.3.1).
///
/// Compares original `delay_seconds` for relative timers (never recomputed wall clock) so retries
/// after lost replies succeed idempotently while any spec, policy, target, or payload change fails
/// with `idempotency_conflict`.
pub fn canonical_timer_schedule_digest(input: &ScheduleTimerInput) -> Result<(String, String)> {
    let schedule_val = match &input.schedule_spec {
        ScheduleSpec::Relative { delay_seconds } => serde_json::json!({
            "kind": "relative",
            "delay_seconds": delay_seconds,
        }),
        ScheduleSpec::Absolute { fire_at } => serde_json::json!({
            "kind": "absolute",
            "fire_at": fire_at,
        }),
    };
    let pinned_val = match &input.pinned_session_ref {
        None => Value::Null,
        Some(sr) => serde_json::json!({
            "harness": sr.harness,
            "host_profile": sr.host_profile,
            "session_id": sr.session_id,
        }),
    };

    let mut payload_obj = Map::new();
    payload_obj.insert(
        "details".into(),
        Value::Object(input.payload.details.clone()),
    );
    payload_obj.insert("kind".into(), Value::String(input.payload.kind.clone()));
    payload_obj.insert(
        "subject_ref".into(),
        Value::String(input.payload.subject_ref.clone()),
    );
    payload_obj.insert(
        "summary".into(),
        Value::String(input.payload.summary.clone()),
    );

    let mut semantic = Map::new();
    semantic.insert(
        "allow_late_open_wake".into(),
        Value::Bool(input.allow_late_open_wake),
    );
    semantic.insert(
        "consumer_id".into(),
        Value::String(input.consumer_id.clone()),
    );
    semantic.insert("expire_spec".into(), input.expire_spec.to_jcs_value());
    semantic.insert("grace_seconds".into(), Value::from(input.grace_seconds));
    semantic.insert("payload".into(), Value::Object(payload_obj));
    semantic.insert("pinned_session_ref".into(), pinned_val);
    semantic.insert(
        "requested_policy".into(),
        Value::String(input.requested_policy.as_str().into()),
    );
    semantic.insert("schedule_spec".into(), schedule_val);

    let canonical = canonicalize_jcs(&Value::Object(semantic))?;
    let hash = sha256_hex(canonical.as_bytes());
    Ok((canonical, hash))
}

fn checked_add_seconds(base: DateTime<Utc>, seconds: i64, field: &str) -> Result<DateTime<Utc>> {
    if seconds < 0 {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!("Field '{}' must be >= 0 seconds (got {}).", field, seconds),
        ));
    }
    if seconds > MAX_OFFSET_SECONDS {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Field '{}' ({} seconds) exceeds maximum supported range.",
                field, seconds
            ),
        ));
    }
    let delta = Duration::try_seconds(seconds).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidDeadline,
            format!("Field '{}' overflows timestamp range.", field),
        )
    })?;
    let resolved = base.checked_add_signed(delta).ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidDeadline,
            format!("Field '{}' overflows UTC timestamp bounds.", field),
        )
    })?;
    if resolved.year() < 0 || resolved.year() > 9999 {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Field '{}' resolves outside RFC 3339 year bounds (0000..=9999).",
                field
            ),
        ));
    }
    Ok(truncate_to_millis(resolved))
}

fn validate_offset_bounds(seconds: i64, field: &str) -> Result<()> {
    if seconds < 0 {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!("Field '{}' must be >= 0 seconds (got {}).", field, seconds),
        ));
    }
    if seconds > MAX_OFFSET_SECONDS {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Field '{}' ({} seconds) exceeds maximum supported range.",
                field, seconds
            ),
        ));
    }
    Ok(())
}

/// Schedules a durable one-shot timer pinned to `(consumer_id, pinned_session_ref)` at creation.
///
/// Idempotent on `(store_incarnation_id, caller_principal, request_id)` over the canonical
/// `schedule_spec`. Never stores or executes shell commands.
pub fn schedule(
    paths: &ProfilePaths,
    caller: &CallerContext,
    input: &ScheduleTimerInput,
    now: DateTime<Utc>,
) -> Result<ScheduleTimerResponse> {
    validate_request_id(&input.request_id)?;
    validate_consumer_id(&input.consumer_id)?;
    if let Some(sr) = &input.pinned_session_ref {
        validate_session_ref(sr)?;
    }
    validate_kind(&input.payload.kind)?;
    validate_subject_ref(&input.payload.subject_ref)?;
    validate_summary(&input.payload.summary)?;

    validate_offset_bounds(input.grace_seconds, "grace_seconds")?;

    // Validate clock-independent syntax and range bounds before lookup; clock-dependent resolution
    // and expiry ordering run after the existing-request lookup so identical retries of committed
    // relative timers with an absolute expires_at stay idempotent after wall clock advances.
    let parsed_abs_fire_at = match &input.schedule_spec {
        ScheduleSpec::Relative { delay_seconds } => {
            validate_offset_bounds(*delay_seconds, "delay_seconds")?;
            None
        }
        ScheduleSpec::Absolute { fire_at } => Some(validate_deadline_rfc3339("fire_at", fire_at)?),
    };

    let parsed_abs_expires_at = match &input.expire_spec {
        ExpireSpec::None => None,
        ExpireSpec::Absolute(ts) => Some(validate_deadline_rfc3339("expires_at", ts)?),
        ExpireSpec::RelativeSeconds(secs) => {
            validate_offset_bounds(*secs, "expire_after_seconds")?;
            if *secs < input.grace_seconds {
                return Err(ApiError::new(
                    ErrorCode::InvalidDeadline,
                    format!(
                        "Invalid deadline ordering: expire_after_seconds ({}) must be >= grace_seconds ({}).",
                        secs, input.grace_seconds
                    ),
                ));
            }
            None
        }
    };

    let (caller_principal, mint_resume_grant) = caller.authorize_timer_schedule(
        &input.consumer_id,
        input.pinned_session_ref.as_ref(),
        input.requested_policy,
    )?;

    let (_canonical, schedule_spec_sha256) = canonical_timer_schedule_digest(input)?;
    let schedule_spec_val = serde_json::to_value(&input.schedule_spec).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Failed to serialize schedule_spec: {}", e),
        )
    })?;
    let schedule_spec_json = canonicalize_jcs(&schedule_spec_val)?;
    crate::wire::reject_forbidden_command_fields(&input.payload.details)?;
    let payload_details_json = canonicalize_jcs(&Value::Object(input.payload.details.clone()))?;
    if payload_details_json.len() > MAX_REQUEST_BYTES {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Timer payload details exceed maximum allowed size of {} bytes.",
                MAX_REQUEST_BYTES
            ),
        ));
    }

    let (_shared_lock, mut conn, _meta) = open_writable_latest_rw(paths, now)?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "timers.schedule begin immediate"))?;

    let store_incarnation_id: String = tx
        .query_row(
            "SELECT store_incarnation_id FROM store_meta WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "timers.schedule read store_meta"))?;

    struct ExistingTimer {
        timer_id: String,
        occurrence_id: String,
        schedule_spec_sha256: String,
        consumer_id: String,
        target_kind: String,
        pinned_harness: Option<String>,
        pinned_host_profile: Option<String>,
        pinned_session_id: Option<String>,
        requested_policy: String,
        resume_grant_id: Option<String>,
        fire_at: String,
        grace_seconds: i64,
        grace_until: String,
        expires_at: Option<String>,
        allow_late_open_wake: i64,
        state: String,
    }

    let existing: Option<ExistingTimer> = tx
        .query_row(
            "SELECT timer_id, occurrence_id, schedule_spec_sha256, consumer_id, target_kind, \
                    pinned_harness, pinned_host_profile, pinned_session_id, requested_policy, \
                    resume_grant_id, fire_at, grace_seconds, grace_until, expires_at, \
                    allow_late_open_wake, state \
             FROM timers \
             WHERE caller_principal = ?1 AND request_id = ?2",
            params![&caller_principal, &input.request_id],
            |row| {
                Ok(ExistingTimer {
                    timer_id: row.get(0)?,
                    occurrence_id: row.get(1)?,
                    schedule_spec_sha256: row.get(2)?,
                    consumer_id: row.get(3)?,
                    target_kind: row.get(4)?,
                    pinned_harness: row.get(5)?,
                    pinned_host_profile: row.get(6)?,
                    pinned_session_id: row.get(7)?,
                    requested_policy: row.get(8)?,
                    resume_grant_id: row.get(9)?,
                    fire_at: row.get(10)?,
                    grace_seconds: row.get(11)?,
                    grace_until: row.get(12)?,
                    expires_at: row.get(13)?,
                    allow_late_open_wake: row.get(14)?,
                    state: row.get(15)?,
                })
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "timers.schedule lookup existing"))?;

    if let Some(ex) = existing {
        if ex.schedule_spec_sha256 == schedule_spec_sha256 {
            tx.commit()
                .map_err(|e| map_sqlite_err(e, "timers.schedule dup commit"))?;
            let pinned = reconstruct_session_ref(
                &ex.target_kind,
                ex.pinned_harness,
                ex.pinned_host_profile,
                ex.pinned_session_id,
            )?;
            return Ok(ScheduleTimerResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                store_incarnation_id,
                timer_id: ex.timer_id,
                occurrence_id: ex.occurrence_id,
                consumer_id: ex.consumer_id,
                pinned_session_ref: pinned,
                requested_policy: Policy::from_str(&ex.requested_policy)?,
                resume_grant_id: ex.resume_grant_id,
                fire_at: ex.fire_at,
                grace_seconds: ex.grace_seconds,
                grace_until: ex.grace_until,
                expires_at: ex.expires_at,
                allow_late_open_wake: ex.allow_late_open_wake != 0,
                state: TimerState::from_str(&ex.state)?,
                duplicate: true,
            });
        } else {
            return Err(ApiError::new(
                ErrorCode::IdempotencyConflict,
                format!(
                    "Timer request_id '{}' was already committed with a different canonical schedule specification.",
                    sanitize_for_display(&input.request_id),
                ),
            )
            .with_details(serde_json::json!({
                "existing_timer_id": ex.timer_id,
                "existing_occurrence_id": ex.occurrence_id,
                "existing_schedule_spec_sha256": ex.schedule_spec_sha256,
                "incoming_schedule_spec_sha256": schedule_spec_sha256,
            })));
        }
    }

    // Resolve clock-dependent deadlines and validate ordering only for new schedules (retries of
    // previously committed timers are handled above so retries arriving after fire_at or after
    // relative grace_until would overtake an absolute expires_at remain idempotent).
    let now_ms_dt = truncate_to_millis(now);
    let (fire_at_utc, is_absolute) = match (&input.schedule_spec, parsed_abs_fire_at) {
        (ScheduleSpec::Relative { delay_seconds }, _) => (
            checked_add_seconds(now_ms_dt, *delay_seconds, "delay_seconds")?,
            false,
        ),
        (ScheduleSpec::Absolute { .. }, Some(dt)) => (dt, true),
        (ScheduleSpec::Absolute { fire_at }, None) => {
            (validate_deadline_rfc3339("fire_at", fire_at)?, true)
        }
    };

    if is_absolute && fire_at_utc < now_ms_dt {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Absolute deadline fire_at ({}) is in the past relative to current time ({}).",
                format_utc_rfc3339_ms(fire_at_utc),
                format_utc_rfc3339_ms(now_ms_dt),
            ),
        ));
    }

    let grace_until_utc = checked_add_seconds(fire_at_utc, input.grace_seconds, "grace_seconds")?;

    let expires_at_utc = match (&input.expire_spec, parsed_abs_expires_at) {
        (ExpireSpec::None, _) => None,
        (ExpireSpec::Absolute(_), Some(dt)) => Some(dt),
        (ExpireSpec::Absolute(ts), None) => Some(validate_deadline_rfc3339("expires_at", ts)?),
        (ExpireSpec::RelativeSeconds(secs), _) => Some(checked_add_seconds(
            fire_at_utc,
            *secs,
            "expire_after_seconds",
        )?),
    };

    if let Some(exp) = expires_at_utc
        && exp < grace_until_utc
    {
        return Err(ApiError::new(
            ErrorCode::InvalidDeadline,
            format!(
                "Invalid deadline ordering: expires_at ({}) must be >= grace_until ({}).",
                format_utc_rfc3339_ms(exp),
                format_utc_rfc3339_ms(grace_until_utc),
            ),
        ));
    }

    let timer_id = generate_prefixed_id("tmr_")?;
    let occurrence_id = generate_prefixed_id("occ_")?;
    let resume_grant_id = if mint_resume_grant {
        Some(generate_prefixed_id("rg_")?)
    } else {
        None
    };

    let (target_kind, pinned_harness, pinned_host_profile, pinned_session_id) =
        match &input.pinned_session_ref {
            None => (TargetKind::Consumer, None, None, None),
            Some(sr) => (
                TargetKind::Session,
                Some(sr.harness.as_str()),
                Some(sr.host_profile.as_str()),
                Some(sr.session_id.as_str()),
            ),
        };

    let fire_at_str = format_utc_rfc3339_ms(fire_at_utc);
    let fire_at_unix_ms = fire_at_utc.timestamp_millis();
    let grace_until_str = format_utc_rfc3339_ms(grace_until_utc);
    let grace_until_unix_ms = grace_until_utc.timestamp_millis();
    let expires_at_str = expires_at_utc.map(format_utc_rfc3339_ms);
    let expires_at_unix_ms = expires_at_utc.map(|t| t.timestamp_millis());
    let created_at_str = format_utc_rfc3339(now);
    let created_at_unix_ms = now_ms_dt.timestamp_millis();

    tx.execute(
        "INSERT INTO timers (
            timer_id, occurrence_id, caller_principal, request_id,
            schedule_spec_sha256, schedule_spec_json, consumer_id,
            target_kind, pinned_harness, pinned_host_profile, pinned_session_id,
            requested_policy, allow_late_open_wake, resume_grant_id,
            payload_kind, payload_subject_ref, payload_summary, payload_details_json,
            fire_at, fire_at_unix_ms, grace_seconds, grace_until, grace_until_unix_ms,
            expires_at, expires_at_unix_ms, state, created_at, created_at_unix_ms,
            settled_at, settled_at_unix_ms, delivery_id, downgrade_reason
        ) VALUES (
            ?1, ?2, ?3, ?4,
            ?5, ?6, ?7,
            ?8, ?9, ?10, ?11,
            ?12, ?13, ?14,
            ?15, ?16, ?17, ?18,
            ?19, ?20, ?21, ?22, ?23,
            ?24, ?25, 'scheduled', ?26, ?27,
            NULL, NULL, NULL, NULL
        )",
        params![
            &timer_id,
            &occurrence_id,
            &caller_principal,
            &input.request_id,
            &schedule_spec_sha256,
            &schedule_spec_json,
            &input.consumer_id,
            target_kind.as_str(),
            pinned_harness,
            pinned_host_profile,
            pinned_session_id,
            input.requested_policy.as_str(),
            i64::from(input.allow_late_open_wake),
            resume_grant_id.as_deref(),
            &input.payload.kind,
            &input.payload.subject_ref,
            &input.payload.summary,
            &payload_details_json,
            &fire_at_str,
            fire_at_unix_ms,
            input.grace_seconds,
            &grace_until_str,
            grace_until_unix_ms,
            expires_at_str.as_deref(),
            expires_at_unix_ms,
            &created_at_str,
            created_at_unix_ms,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "timers.schedule insert timer"))?;

    if let (Some(grant_id), Some(sr)) = (&resume_grant_id, &input.pinned_session_ref) {
        tx.execute(
            "INSERT INTO resume_grants (
                grant_id, store_incarnation_id, occurrence_id, timer_id,
                issuer_principal, wake_profile, pinned_harness, pinned_host_profile,
                pinned_session_id, max_attempts, grant_expires_at, grant_expires_at_unix_ms,
                state, created_at, consumed_at, revoked_at, revoke_reason
            ) VALUES (
                ?1, ?2, ?3, ?4,
                ?5, ?6, ?7, ?8,
                ?9, 1, ?10, ?11,
                'active', ?12, NULL, NULL, NULL
            )",
            params![
                grant_id,
                &store_incarnation_id,
                &occurrence_id,
                &timer_id,
                &caller_principal,
                &paths.wake_profile,
                &sr.harness,
                &sr.host_profile,
                &sr.session_id,
                &grace_until_str,
                grace_until_unix_ms,
                &created_at_str,
            ],
        )
        .map_err(|e| map_sqlite_err(e, "timers.schedule insert resume_grant"))?;
    }

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "timers.schedule commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    paths.notify_scheduler_wake();

    Ok(ScheduleTimerResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_incarnation_id,
        timer_id,
        occurrence_id,
        consumer_id: input.consumer_id.clone(),
        pinned_session_ref: input.pinned_session_ref.clone(),
        requested_policy: input.requested_policy,
        resume_grant_id,
        fire_at: fire_at_str,
        grace_seconds: input.grace_seconds,
        grace_until: grace_until_str,
        expires_at: expires_at_str,
        allow_late_open_wake: input.allow_late_open_wake,
        state: TimerState::Scheduled,
        duplicate: false,
    })
}

#[derive(Debug, Clone)]
pub struct TimerListQuery {
    pub consumer_id: Option<String>,
    pub state: Option<TimerState>,
    pub include_settled: bool,
    pub after_fire_at: Option<String>,
    pub after_timer_id: Option<String>,
    pub limit: usize,
}

impl Default for TimerListQuery {
    fn default() -> Self {
        Self {
            consumer_id: None,
            state: None,
            include_settled: false,
            after_fire_at: None,
            after_timer_id: None,
            limit: DEFAULT_TIMER_LIST_LIMIT,
        }
    }
}

/// Read-only listing of timers ordered by earliest `fire_at` then `timer_id`, supporting
/// keyset pagination via `(after_fire_at, after_timer_id)`.
/// Never creates files, initializes or migrates a store, or spawns a daemon.
pub fn list(
    paths: &ProfilePaths,
    caller: &CallerContext,
    query: &TimerListQuery,
) -> Result<TimerListResponse> {
    if let Some(c) = &query.consumer_id {
        validate_consumer_id(c)?;
    }
    if query.limit == 0 || query.limit > MAX_TIMER_LIST_LIMIT {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!("limit must be between 1 and {}.", MAX_TIMER_LIST_LIMIT),
        ));
    }
    let after_cursor: Option<(i64, String)> = match (&query.after_fire_at, &query.after_timer_id) {
        (None, None) => None,
        (Some(ts), Some(tid)) => {
            let dt = validate_deadline_rfc3339("after_fire_at", ts)?;
            validate_timer_id(tid)?;
            Some((dt.timestamp_millis(), tid.clone()))
        }
        _ => {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                "after_fire_at and after_timer_id must either both be provided or both be omitted.",
            ));
        }
    };
    let scope = caller.authorize_timer_read(query.consumer_id.as_deref())?;

    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => {
            return Ok(TimerListResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                store_health: Some(StoreHealth::Updating),
                daemon_phase: Some(DaemonPhase::Updating),
                retry_after_ms: Some(UPDATING_RETRY_AFTER_MS),
                store_incarnation_id: None,
                timers: None,
                next_after_fire_at: None,
                next_after_timer_id: None,
                has_more: None,
            });
        }
        ReadLockState::Acquired(guard) => Some(guard),
        ReadLockState::NoLockFile => None,
    };

    if !path_exists_checked(&paths.db_path)? {
        return Ok(TimerListResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: Some(StoreHealth::Uninitialized),
            daemon_phase: Some(DaemonPhase::Offline),
            retry_after_ms: None,
            store_incarnation_id: Some(None),
            timers: Some(Vec::new()),
            next_after_fire_at: None,
            next_after_timer_id: None,
            has_more: Some(false),
        });
    }

    let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;
    if meta.schema_version < 2 {
        return Ok(TimerListResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: Some(StoreHealth::Ready),
            daemon_phase: Some(paths.observe_daemon_phase()),
            retry_after_ms: None,
            store_incarnation_id: Some(Some(meta.store_incarnation_id)),
            timers: Some(Vec::new()),
            next_after_fire_at: None,
            next_after_timer_id: None,
            has_more: Some(false),
        });
    }

    let mut clauses = Vec::new();
    let mut param_values: Vec<rusqlite::types::Value> = Vec::new();

    if let Some(c) = &scope.consumer_filter {
        clauses.push("consumer_id = ?".to_string());
        param_values.push(rusqlite::types::Value::Text(c.clone()));
    }
    if let Some(allowed) = &scope.allowed_consumers {
        if allowed.is_empty() {
            clauses.push("1 = 0".to_string());
        } else {
            let placeholders = allowed.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
            clauses.push(format!("consumer_id IN ({})", placeholders));
            for c in allowed {
                param_values.push(rusqlite::types::Value::Text(c.clone()));
            }
        }
    }
    match &scope.visibility {
        VisibilityScope::OperatorAll => {}
        VisibilityScope::ConsumerOnly => {
            clauses.push("target_kind = 'consumer'".to_string());
        }
        VisibilityScope::ConsumerOrSession(sr) => {
            clauses.push(
                "(target_kind = 'consumer' OR (target_kind = 'session' AND pinned_harness = ? AND pinned_host_profile = ? AND pinned_session_id = ?))"
                    .to_string(),
            );
            param_values.push(rusqlite::types::Value::Text(sr.harness.clone()));
            param_values.push(rusqlite::types::Value::Text(sr.host_profile.clone()));
            param_values.push(rusqlite::types::Value::Text(sr.session_id.clone()));
        }
    }
    if let Some(st) = query.state {
        clauses.push("state = ?".to_string());
        param_values.push(rusqlite::types::Value::Text(st.as_str().to_string()));
    } else if !query.include_settled {
        clauses.push("state = 'scheduled'".to_string());
    }
    if let Some((after_ms, after_tid)) = after_cursor {
        clauses.push("(fire_at_unix_ms > ? OR (fire_at_unix_ms = ? AND timer_id > ?))".to_string());
        param_values.push(rusqlite::types::Value::Integer(after_ms));
        param_values.push(rusqlite::types::Value::Integer(after_ms));
        param_values.push(rusqlite::types::Value::Text(after_tid));
    }

    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", clauses.join(" AND "))
    };
    let fetch_limit = (query.limit + 1) as i64;
    param_values.push(rusqlite::types::Value::Integer(fetch_limit));

    let sql = format!(
        "SELECT timer_id, occurrence_id, consumer_id, target_kind, \
                pinned_harness, pinned_host_profile, pinned_session_id, \
                requested_policy, resume_grant_id, fire_at, grace_seconds, \
                grace_until, expires_at, allow_late_open_wake, state, \
                payload_kind, payload_subject_ref, payload_summary, \
                created_at, settled_at, delivery_id, downgrade_reason \
         FROM timers{} \
         ORDER BY fire_at_unix_ms ASC, timer_id ASC \
         LIMIT ?",
        where_sql
    );

    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| map_sqlite_err(e, "timers.list prepare"))?;
    let rows = stmt
        .query_map(
            rusqlite::params_from_iter(param_values),
            row_to_timer_summary,
        )
        .map_err(|e| map_sqlite_err(e, "timers.list query"))?;
    let mut timers = Vec::new();
    for r in rows {
        timers.push(r.map_err(|e| map_sqlite_err(e, "timers.list row"))??);
    }

    let has_more = timers.len() > query.limit;
    if has_more {
        timers.truncate(query.limit);
    }

    let (next_after_fire_at, next_after_timer_id) = if has_more {
        match timers.last() {
            Some(last) => (Some(last.fire_at.clone()), Some(last.timer_id.clone())),
            None => (None, None),
        }
    } else {
        (None, None)
    };

    Ok(TimerListResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_health: Some(StoreHealth::Ready),
        daemon_phase: Some(paths.observe_daemon_phase()),
        retry_after_ms: None,
        store_incarnation_id: Some(Some(meta.store_incarnation_id)),
        timers: Some(timers),
        next_after_fire_at,
        next_after_timer_id,
        has_more: Some(has_more),
    })
}

/// Read-only inspection of one timer by `timer_id`.
/// Never creates files, migrates a store, or spawns a daemon.
pub fn show(
    paths: &ProfilePaths,
    caller: &CallerContext,
    timer_id: &str,
    consumer_filter: Option<&str>,
) -> Result<TimerShowResponse> {
    validate_timer_id(timer_id)?;
    if let Some(c) = consumer_filter {
        validate_consumer_id(c)?;
    }
    let scope = caller.authorize_timer_read(consumer_filter)?;

    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => {
            return Ok(TimerShowResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                store_health: Some(StoreHealth::Updating),
                daemon_phase: Some(DaemonPhase::Updating),
                retry_after_ms: Some(UPDATING_RETRY_AFTER_MS),
                store_incarnation_id: None,
                timer: None,
            });
        }
        ReadLockState::Acquired(guard) => Some(guard),
        ReadLockState::NoLockFile => None,
    };

    if !path_exists_checked(&paths.db_path)? {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            format!("Timer '{}' not found.", sanitize_for_display(timer_id)),
        ));
    }

    let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;
    if meta.schema_version < 2 {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            format!("Timer '{}' not found.", sanitize_for_display(timer_id)),
        ));
    }

    let detail_opt: Option<Result<TimerDetail>> = conn
        .query_row(
            "SELECT t.timer_id, t.occurrence_id, t.consumer_id, t.target_kind, \
                    t.pinned_harness, t.pinned_host_profile, t.pinned_session_id, \
                    t.requested_policy, t.resume_grant_id, g.state, t.schedule_spec_json, \
                    t.fire_at, t.grace_seconds, t.grace_until, t.expires_at, \
                    t.allow_late_open_wake, t.state, t.payload_kind, t.payload_subject_ref, \
                    t.payload_summary, t.payload_details_json, t.created_at, t.settled_at, \
                    t.delivery_id, t.downgrade_reason \
             FROM timers t \
             LEFT JOIN resume_grants g ON g.grant_id = t.resume_grant_id \
             WHERE t.timer_id = ?1",
            params![timer_id],
            row_to_timer_detail,
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "timers.show query"))?;

    let detail = match detail_opt {
        Some(res) => res?,
        None => {
            return Err(ApiError::new(
                ErrorCode::NotFound,
                format!("Timer '{}' not found.", sanitize_for_display(timer_id)),
            ));
        }
    };

    if !timer_visible_to_scope(
        &scope,
        &detail.consumer_id,
        detail.target_kind,
        detail.pinned_session_ref.as_ref(),
    ) {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            format!("Timer '{}' not found.", sanitize_for_display(timer_id)),
        ));
    }

    Ok(TimerShowResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_health: None,
        daemon_phase: None,
        retry_after_ms: None,
        store_incarnation_id: Some(meta.store_incarnation_id),
        timer: Some(detail),
    })
}

/// Atomically cancels a scheduled timer inside `BEGIN IMMEDIATE`, guarded by
/// `expected_store_incarnation_id`.
///
/// Racing with scheduler firing or expiry resolves to a single durable decision: if firing or
/// expiry committed first, returns `timer_already_settled` with the settled state and
/// `delivery_id` (when fired).
pub fn cancel(
    paths: &ProfilePaths,
    caller: &CallerContext,
    expected_store_incarnation_id: &str,
    timer_id: &str,
    now: DateTime<Utc>,
) -> Result<CancelTimerResponse> {
    validate_store_incarnation_id(expected_store_incarnation_id)?;
    validate_timer_id(timer_id)?;
    let scope = caller.authorize_timer_cancel()?;

    if !path_exists_checked(&paths.db_path)? {
        return Err(ApiError::new(
            ErrorCode::StoreIdentityMismatch,
            format!(
                "Expected store incarnation '{}' does not match uninitialized store. Re-snapshot and rebaseline before mutating.",
                sanitize_for_display(expected_store_incarnation_id),
            ),
        )
        .with_details(serde_json::json!({
            "expected_store_incarnation_id": expected_store_incarnation_id,
            "actual_store_incarnation_id": Value::Null,
        })));
    }

    // Verify store_incarnation_id and schema_version on a single shared-lock RW open before any
    // migration so a mismatched cancel never mutates a v1/v2 store on disk and already-v3 stores
    // pay only 1 flock + 1 SQLite open.
    let (_shared_lock, mut conn) = {
        let fast = {
            let shared = paths.acquire_shared_migrate_lock()?;
            let (conn, meta) = open_existing_rw_checked(&paths.db_path, false)?;
            if meta.store_incarnation_id != expected_store_incarnation_id {
                return Err(ApiError::new(
                    ErrorCode::StoreIdentityMismatch,
                    format!(
                        "Expected store incarnation '{}' does not match active store '{}'. Re-snapshot and rebaseline before mutating.",
                        sanitize_for_display(expected_store_incarnation_id),
                        sanitize_for_display(&meta.store_incarnation_id),
                    ),
                )
                .with_details(serde_json::json!({
                    "expected_store_incarnation_id": expected_store_incarnation_id,
                    "actual_store_incarnation_id": meta.store_incarnation_id,
                })));
            }
            if meta.schema_version < 2 {
                return Err(ApiError::new(
                    ErrorCode::NotFound,
                    format!("Timer '{}' not found.", sanitize_for_display(timer_id)),
                ));
            }
            if meta.schema_version >= SCHEMA_VERSION {
                Some((shared, conn))
            } else {
                None
            }
        };
        if let Some(pair) = fast {
            pair
        } else {
            migrate_store_under_exclusive_lock(paths)?;
            let shared = paths.acquire_shared_migrate_lock()?;
            let (conn, _meta) = open_existing_rw_checked(&paths.db_path, false)?;
            (shared, conn)
        }
    };
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "timers.cancel begin immediate"))?;

    let actual_incarnation: String = tx
        .query_row(
            "SELECT store_incarnation_id FROM store_meta WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "timers.cancel read store_meta"))?;

    if actual_incarnation != expected_store_incarnation_id {
        return Err(ApiError::new(
            ErrorCode::StoreIdentityMismatch,
            format!(
                "Expected store incarnation '{}' does not match active store '{}'. Re-snapshot and rebaseline before mutating.",
                sanitize_for_display(expected_store_incarnation_id),
                sanitize_for_display(&actual_incarnation),
            ),
        )
        .with_details(serde_json::json!({
            "expected_store_incarnation_id": expected_store_incarnation_id,
            "actual_store_incarnation_id": actual_incarnation,
        })));
    }

    struct CancelRow {
        occurrence_id: String,
        caller_principal: String,
        consumer_id: String,
        target_kind: String,
        pinned_harness: Option<String>,
        pinned_host_profile: Option<String>,
        pinned_session_id: Option<String>,
        resume_grant_id: Option<String>,
        state: String,
        settled_at: Option<String>,
        delivery_id: Option<i64>,
    }

    let row_opt: Option<CancelRow> = tx
        .query_row(
            "SELECT occurrence_id, caller_principal, consumer_id, target_kind, pinned_harness, \
                    pinned_host_profile, pinned_session_id, resume_grant_id, state, settled_at, \
                    delivery_id \
             FROM timers WHERE timer_id = ?1",
            params![timer_id],
            |r| {
                Ok(CancelRow {
                    occurrence_id: r.get(0)?,
                    caller_principal: r.get(1)?,
                    consumer_id: r.get(2)?,
                    target_kind: r.get(3)?,
                    pinned_harness: r.get(4)?,
                    pinned_host_profile: r.get(5)?,
                    pinned_session_id: r.get(6)?,
                    resume_grant_id: r.get(7)?,
                    state: r.get(8)?,
                    settled_at: r.get(9)?,
                    delivery_id: r.get(10)?,
                })
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "timers.cancel lookup timer"))?;

    let row = row_opt.ok_or_else(|| {
        ApiError::new(
            ErrorCode::NotFound,
            format!("Timer '{}' not found.", sanitize_for_display(timer_id)),
        )
    })?;

    let target_kind = TargetKind::from_str(&row.target_kind)?;
    let pinned = reconstruct_session_ref(
        &row.target_kind,
        row.pinned_harness,
        row.pinned_host_profile,
        row.pinned_session_id,
    )?;

    if !timer_visible_to_scope(&scope, &row.consumer_id, target_kind, pinned.as_ref()) {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            format!("Timer '{}' not found.", sanitize_for_display(timer_id)),
        ));
    }

    // Bound callers may cancel their own pinned-session timers or consumer-wide timers they
    // themselves scheduled, but cannot cancel consumer-wide timers created by another principal.
    if matches!(caller, CallerContext::BoundAgent { .. })
        && target_kind == TargetKind::Consumer
        && row.caller_principal != caller.caller_principal()
    {
        return Err(ApiError::new(
            ErrorCode::ConsumerUnauthorized,
            format!(
                "Bound caller cannot cancel consumer-wide timer '{}' scheduled by another principal.",
                sanitize_for_display(timer_id)
            ),
        ));
    }

    let settled_at_str = format_utc_rfc3339(now);
    let settled_at_unix_ms = now.timestamp_millis();

    let updated = tx
        .execute(
            "UPDATE timers SET state = 'canceled', settled_at = ?1, settled_at_unix_ms = ?2 \
             WHERE timer_id = ?3 AND state = 'scheduled'",
            params![&settled_at_str, settled_at_unix_ms, timer_id],
        )
        .map_err(|e| map_sqlite_err(e, "timers.cancel conditional update"))?;

    if updated == 0 {
        return Err(ApiError::new(
            ErrorCode::TimerAlreadySettled,
            format!(
                "Timer '{}' already settled in state '{}'.",
                sanitize_for_display(timer_id),
                sanitize_for_display(&row.state),
            ),
        )
        .with_details(serde_json::json!({
            "timer_id": timer_id,
            "occurrence_id": row.occurrence_id,
            "state": row.state,
            "settled_at": row.settled_at,
            "delivery_id": row.delivery_id.map(|id| id as u64),
        })));
    }

    if let Some(grant_id) = &row.resume_grant_id {
        tx.execute(
            "UPDATE resume_grants SET state = 'revoked', revoked_at = ?1, revoke_reason = 'timer_canceled' \
             WHERE grant_id = ?2 AND state = 'active'",
            params![&settled_at_str, grant_id],
        )
        .map_err(|e| map_sqlite_err(e, "timers.cancel revoke resume_grant"))?;
    }

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "timers.cancel commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    paths.notify_scheduler_wake();

    Ok(CancelTimerResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_incarnation_id: actual_incarnation,
        timer_id: timer_id.to_string(),
        occurrence_id: row.occurrence_id,
        state: TimerState::Canceled,
        settled_at: settled_at_str,
    })
}

fn timer_visible_to_scope(
    scope: &TimerAccessScope,
    consumer_id: &str,
    target_kind: TargetKind,
    pinned_session_ref: Option<&SessionRef>,
) -> bool {
    if let Some(req_consumer) = &scope.consumer_filter
        && req_consumer != consumer_id
    {
        return false;
    }
    if let Some(allowed) = &scope.allowed_consumers
        && !allowed.iter().any(|a| a == consumer_id)
    {
        return false;
    }
    match (&scope.visibility, target_kind) {
        (VisibilityScope::OperatorAll, _) => true,
        (_, TargetKind::Consumer) => true,
        (VisibilityScope::ConsumerOnly, TargetKind::Session) => false,
        (VisibilityScope::ConsumerOrSession(sr), TargetKind::Session) => {
            pinned_session_ref == Some(sr)
        }
    }
}

pub(crate) fn reconstruct_session_ref(
    target_kind_s: &str,
    harness: Option<String>,
    host_profile: Option<String>,
    session_id: Option<String>,
) -> Result<Option<SessionRef>> {
    let target_kind = TargetKind::from_str(target_kind_s)?;
    match (target_kind, harness, host_profile, session_id) {
        (TargetKind::Session, Some(h), Some(hp), Some(sid)) => Ok(Some(SessionRef {
            harness: h,
            host_profile: hp,
            session_id: sid,
        })),
        (TargetKind::Consumer, None, None, None) => Ok(None),
        _ => Err(ApiError::new(
            ErrorCode::CorruptStore,
            "Inconsistent target_kind / pinned_session_ref columns in timers table.",
        )),
    }
}

fn row_to_timer_summary(row: &Row<'_>) -> rusqlite::Result<Result<TimerSummary>> {
    let timer_id: String = row.get(0)?;
    let occurrence_id: String = row.get(1)?;
    let consumer_id: String = row.get(2)?;
    let target_kind_s: String = row.get(3)?;
    let pinned_harness: Option<String> = row.get(4)?;
    let pinned_host_profile: Option<String> = row.get(5)?;
    let pinned_session_id: Option<String> = row.get(6)?;
    let requested_policy_s: String = row.get(7)?;
    let resume_grant_id: Option<String> = row.get(8)?;
    let fire_at: String = row.get(9)?;
    let grace_seconds: i64 = row.get(10)?;
    let grace_until: String = row.get(11)?;
    let expires_at: Option<String> = row.get(12)?;
    let allow_late_open_wake: i64 = row.get(13)?;
    let state_s: String = row.get(14)?;
    let kind: String = row.get(15)?;
    let subject_ref: String = row.get(16)?;
    let summary: String = row.get(17)?;
    let created_at: String = row.get(18)?;
    let settled_at: Option<String> = row.get(19)?;
    let delivery_id: Option<i64> = row.get(20)?;
    let downgrade_reason: Option<String> = row.get(21)?;

    let parsed = (|| -> Result<TimerSummary> {
        let target_kind = TargetKind::from_str(&target_kind_s)?;
        let pinned_session_ref = reconstruct_session_ref(
            &target_kind_s,
            pinned_harness,
            pinned_host_profile,
            pinned_session_id,
        )?;
        Ok(TimerSummary {
            timer_id,
            occurrence_id,
            consumer_id,
            target_kind,
            pinned_session_ref,
            requested_policy: Policy::from_str(&requested_policy_s)?,
            resume_grant_id,
            fire_at,
            grace_seconds,
            grace_until,
            expires_at,
            allow_late_open_wake: allow_late_open_wake != 0,
            state: TimerState::from_str(&state_s)?,
            kind,
            subject_ref,
            summary,
            created_at,
            settled_at,
            delivery_id: delivery_id.map(|id| id as u64),
            downgrade_reason,
        })
    })();
    Ok(parsed)
}

fn row_to_timer_detail(row: &Row<'_>) -> rusqlite::Result<Result<TimerDetail>> {
    let timer_id: String = row.get(0)?;
    let occurrence_id: String = row.get(1)?;
    let consumer_id: String = row.get(2)?;
    let target_kind_s: String = row.get(3)?;
    let pinned_harness: Option<String> = row.get(4)?;
    let pinned_host_profile: Option<String> = row.get(5)?;
    let pinned_session_id: Option<String> = row.get(6)?;
    let requested_policy_s: String = row.get(7)?;
    let resume_grant_id: Option<String> = row.get(8)?;
    let resume_grant_state_s: Option<String> = row.get(9)?;
    let schedule_spec_json: String = row.get(10)?;
    let fire_at: String = row.get(11)?;
    let grace_seconds: i64 = row.get(12)?;
    let grace_until: String = row.get(13)?;
    let expires_at: Option<String> = row.get(14)?;
    let allow_late_open_wake: i64 = row.get(15)?;
    let state_s: String = row.get(16)?;
    let kind: String = row.get(17)?;
    let subject_ref: String = row.get(18)?;
    let summary: String = row.get(19)?;
    let details_json: String = row.get(20)?;
    let created_at: String = row.get(21)?;
    let settled_at: Option<String> = row.get(22)?;
    let delivery_id: Option<i64> = row.get(23)?;
    let downgrade_reason: Option<String> = row.get(24)?;

    let parsed = (|| -> Result<TimerDetail> {
        let target_kind = TargetKind::from_str(&target_kind_s)?;
        let pinned_session_ref = reconstruct_session_ref(
            &target_kind_s,
            pinned_harness,
            pinned_host_profile,
            pinned_session_id,
        )?;
        let resume_grant_state = match resume_grant_state_s {
            Some(s) => Some(ResumeGrantState::from_str(&s)?),
            None => None,
        };
        let schedule_spec: ScheduleSpec =
            serde_json::from_str(&schedule_spec_json).map_err(|_| {
                ApiError::new(
                    ErrorCode::CorruptStore,
                    "Corrupt schedule_spec_json in timers table.",
                )
            })?;
        let details_val: Value = serde_json::from_str(&details_json).map_err(|_| {
            ApiError::new(
                ErrorCode::CorruptStore,
                "Corrupt payload_details_json in timers table.",
            )
        })?;
        let details = match details_val {
            Value::Object(m) => m,
            _ => {
                return Err(ApiError::new(
                    ErrorCode::CorruptStore,
                    "Expected JSON object in payload_details_json column.",
                ));
            }
        };
        Ok(TimerDetail {
            timer_id,
            occurrence_id,
            consumer_id,
            target_kind,
            pinned_session_ref,
            requested_policy: Policy::from_str(&requested_policy_s)?,
            resume_grant_id,
            resume_grant_state,
            schedule_spec,
            fire_at,
            grace_seconds,
            grace_until,
            expires_at,
            allow_late_open_wake: allow_late_open_wake != 0,
            state: TimerState::from_str(&state_s)?,
            kind,
            subject_ref,
            summary,
            details,
            created_at,
            settled_at,
            delivery_id: delivery_id.map(|id| id as u64),
            downgrade_reason,
        })
    })();
    Ok(parsed)
}
