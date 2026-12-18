use chrono::{DateTime, Duration, Utc};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Map, Value};
use std::path::Path;
use std::str::FromStr;

use crate::config::{CallerContext, ProfileConfig};
use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    AttemptState, Capabilities, DEFAULT_RESUME_HANDOFF_TTL_SECONDS, DaemonPhase,
    ExclusionMechanism, LocalReadiness, MAX_SURFACE_CONTEXT_BYTES, PROTOCOL_VERSION,
    PendingResumeCandidate, ResolvedResumeTarget, ResumeClaimRequest, ResumeClaimResponse,
    ResumeLaunchMode, ResumeListResponse, ResumePendingResponse, ResumeRegisterRequest,
    ResumeRegisterResponse, ResumeUnregisterRequest, ResumeUnregisterResponse, SessionRef,
    SessionRegistrationRecord, StoreHealth, SurfaceVisibility, TerminalSurfaceKind,
    UPDATING_RETRY_AFTER_MS, WakeStatus,
};
use crate::notice::render_static_notice;
use crate::paths::{ProfilePaths, ReadLockState, path_exists_checked};
use crate::store::{
    format_utc_rfc3339_ms, generate_prefixed_id, map_sqlite_err, open_readonly_checked,
    open_writable_latest_rw, tighten_db_sidecar_perms, truncate_to_millis,
};
use crate::validate::{
    sanitize_for_display, validate_consumer_id, validate_lease_ttl_seconds, validate_opaque_id,
    validate_session_ref, validate_short_token, validate_store_incarnation_id,
};
use crate::wake::{
    load_attempt_delivery_ids, load_lease, open_existing_v3_rw, record_suppression,
    set_deliveries_wake_status, sweep_expired_tx, verify_store_incarnation,
};

use super::lock::verify_exclusive_writer_lock_held;
use super::surface::resolve_surface_executable;

fn validate_abs_path(field: &str, value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 4096
        || value.chars().any(|c| c == '\0' || c.is_control())
        || !Path::new(value).is_absolute()
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Field '{}' must be a non-empty absolute path without control characters.",
                field
            ),
        ));
    }
    Ok(())
}

fn validate_exclusion_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > 512 || key.chars().any(|c| c == '\0' || c.is_control()) {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Field 'exclusion_key' must be 1..=512 non-control bytes.",
        ));
    }
    Ok(())
}

fn validate_surface_kind(kind: &str) -> Result<()> {
    if kind.is_empty()
        || kind.len() > 64
        || !kind.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Field 'surface_kind' must be 1..=64 lowercase ASCII letters, digits, '.', '_', or '-'.",
        ));
    }
    Ok(())
}

fn validate_surface_context(ctx: &Map<String, Value>) -> Result<String> {
    for key in ctx.keys() {
        if key.is_empty() || key.len() > 128 || key.chars().any(|c| c == '\0' || c.is_control()) {
            return Err(ApiError::new(
                ErrorCode::InvalidPayload,
                "Field 'surface_context' contains an invalid key.",
            ));
        }
    }
    let encoded = serde_json::to_string(ctx).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Failed to serialize surface_context: {}", e),
        )
    })?;
    if encoded.len() > MAX_SURFACE_CONTEXT_BYTES {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Field 'surface_context' exceeds maximum serialized size of {} bytes.",
                MAX_SURFACE_CONTEXT_BYTES
            ),
        ));
    }
    Ok(encoded)
}

fn parse_surface_context_json(raw: Option<String>) -> Result<Option<Map<String, Value>>> {
    let Some(text) = raw else {
        return Ok(None);
    };
    let val: Value = serde_json::from_str(&text).map_err(|e| {
        ApiError::new(
            ErrorCode::CorruptStore,
            format!(
                "Corrupt surface_context_json in session_registrations: {}",
                e
            ),
        )
    })?;
    match val {
        Value::Object(map) => Ok(Some(map)),
        _ => Err(ApiError::new(
            ErrorCode::CorruptStore,
            "Corrupt surface_context_json in session_registrations: expected JSON object.",
        )),
    }
}

pub(crate) fn load_registration_tx(
    tx: &Transaction<'_>,
    sr: &SessionRef,
) -> Result<Option<SessionRegistrationRecord>> {
    load_registration_conn(tx, sr)
}

pub(crate) fn load_registration_conn(
    conn: &Connection,
    sr: &SessionRef,
) -> Result<Option<SessionRegistrationRecord>> {
    let schema_version: i32 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap_or(5);
    load_registration_conn_with_version(conn, sr, schema_version)
}

pub(crate) fn load_registration_conn_with_version(
    conn: &Connection,
    sr: &SessionRef,
    schema_version: i32,
) -> Result<Option<SessionRegistrationRecord>> {
    #[allow(clippy::type_complexity)]
    let raw: Option<(
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        i64,
        String,
        String,
    )> = if schema_version >= 5 {
        conn.query_row(
            "SELECT harness, host_profile, session_id, consumer_id, workspace_path, session_path, \
                    exclusion_key, exclusion_mechanism, launcher_id, surface_kind, surface_context_json, \
                    archived, created_at, updated_at \
             FROM session_registrations \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3",
            params![&sr.harness, &sr.host_profile, &sr.session_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    row.get(9)?,
                    row.get(10)?,
                    row.get(11)?,
                    row.get(12)?,
                    row.get(13)?,
                ))
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "load session_registration"))?
    } else {
        conn.query_row(
            "SELECT harness, host_profile, session_id, consumer_id, workspace_path, session_path, \
                    exclusion_key, exclusion_mechanism, launcher_id, archived, created_at, updated_at \
             FROM session_registrations \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3",
            params![&sr.harness, &sr.host_profile, &sr.session_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    None,
                    None,
                    row.get(9)?,
                    row.get(10)?,
                    row.get(11)?,
                ))
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "load session_registration"))?
    };

    let Some(r) = raw else {
        return Ok(None);
    };
    Ok(Some(SessionRegistrationRecord {
        session_ref: SessionRef {
            harness: r.0,
            host_profile: r.1,
            session_id: r.2,
        },
        consumer_id: r.3,
        workspace_path: r.4,
        session_path: r.5,
        exclusion_key: r.6,
        exclusion_mechanism: ExclusionMechanism::from_str(&r.7)?,
        launcher_id: r.8,
        surface_kind: r.9,
        surface_context: parse_surface_context_json(r.10)?,
        archived: r.11 != 0,
        created_at: r.12,
        updated_at: r.13,
    }))
}

/// Registers or updates local trusted metadata for a managed resumable session
/// (`docs/protocol.md` §6.4). Registration records exact saved target paths, canonical
/// exclusion key, and optional opaque terminal surface hints; it never grants launch permission
/// by itself.
pub fn resume_register(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &ResumeRegisterRequest,
    now: DateTime<Utc>,
) -> Result<ResumeRegisterResponse> {
    validate_session_ref(&req.session_ref)?;
    validate_consumer_id(&req.consumer_id)?;
    validate_abs_path("workspace_path", &req.workspace_path)?;
    if !req.session_path.is_empty() {
        validate_abs_path("session_path", &req.session_path)?;
    }
    validate_exclusion_key(&req.exclusion_key)?;
    if let Some(lid) = &req.launcher_id {
        validate_opaque_id("launcher_id", lid)?;
    }
    if let Some(sk) = &req.surface_kind {
        validate_surface_kind(sk)?;
    }
    let encoded_surface_ctx = match &req.surface_context {
        Some(ctx) => Some(validate_surface_context(ctx)?),
        None => None,
    };
    caller.authorize_resume_register(&req.session_ref, Some(&req.consumer_id))?;

    let (_shared, mut conn, meta) = open_writable_latest_rw(paths, now)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "resume.register begin immediate"))?;

    let existing = load_registration_tx(&tx, &req.session_ref)?;
    if let Some(reg) = &existing {
        caller.authorize_resume_register(&reg.session_ref, Some(&reg.consumer_id))?;
    }

    // D5 invariant: never mix incompatible exclusion mechanisms on the same writable history.
    let conflicting_mech: Option<String> = tx
        .query_row(
            "SELECT exclusion_mechanism FROM session_registrations \
             WHERE exclusion_key = ?1 \
               AND NOT (harness = ?2 AND host_profile = ?3 AND session_id = ?4) \
               AND exclusion_mechanism != ?5 \
             LIMIT 1",
            params![
                &req.exclusion_key,
                &req.session_ref.harness,
                &req.session_ref.host_profile,
                &req.session_ref.session_id,
                req.exclusion_mechanism.as_str(),
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "check exclusion_mechanism consistency"))?;
    if let Some(other) = conflicting_mech {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Exclusion key '{}' is already registered with mechanism '{}'; never mix incompatible exclusion mechanisms on the same writable history.",
                sanitize_for_display(&req.exclusion_key),
                sanitize_for_display(&other)
            ),
        ));
    }

    let created_at = existing
        .as_ref()
        .map(|e| e.created_at.clone())
        .unwrap_or_else(|| now_s.clone());
    let effective_launcher_id = req
        .launcher_id
        .clone()
        .or_else(|| existing.as_ref().and_then(|e| e.launcher_id.clone()));
    let preserve_existing_surface = req.surface_kind.is_none() && req.surface_context.is_none();
    let effective_surface_kind = if preserve_existing_surface {
        existing.as_ref().and_then(|e| e.surface_kind.clone())
    } else {
        req.surface_kind.clone()
    };
    let effective_surface_context = if preserve_existing_surface {
        existing.as_ref().and_then(|e| e.surface_context.clone())
    } else {
        req.surface_context.clone()
    };
    let effective_surface_ctx_json = if preserve_existing_surface {
        match &effective_surface_context {
            Some(ctx) => Some(serde_json::to_string(ctx).map_err(|e| {
                ApiError::new(
                    ErrorCode::InvalidPayload,
                    format!("Failed to serialize preserved surface_context: {}", e),
                )
            })?),
            None => None,
        }
    } else {
        encoded_surface_ctx
    };
    let archived_int: i64 = if req.archived { 1 } else { 0 };

    tx.execute(
        "INSERT INTO session_registrations \
         (harness, host_profile, session_id, consumer_id, workspace_path, session_path, \
          exclusion_key, exclusion_mechanism, launcher_id, surface_kind, surface_context_json, \
          archived, created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14) \
         ON CONFLICT(harness, host_profile, session_id) DO UPDATE SET \
           consumer_id = excluded.consumer_id, \
           workspace_path = excluded.workspace_path, \
           session_path = excluded.session_path, \
           exclusion_key = excluded.exclusion_key, \
           exclusion_mechanism = excluded.exclusion_mechanism, \
           launcher_id = COALESCE(excluded.launcher_id, session_registrations.launcher_id), \
           surface_kind = excluded.surface_kind, \
           surface_context_json = excluded.surface_context_json, \
           archived = excluded.archived, \
           updated_at = excluded.updated_at",
        params![
            &req.session_ref.harness,
            &req.session_ref.host_profile,
            &req.session_ref.session_id,
            &req.consumer_id,
            &req.workspace_path,
            &req.session_path,
            &req.exclusion_key,
            req.exclusion_mechanism.as_str(),
            effective_launcher_id.as_deref(),
            effective_surface_kind.as_deref(),
            effective_surface_ctx_json.as_deref(),
            archived_int,
            &created_at,
            &now_s,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "upsert session_registration"))?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "resume.register commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(ResumeRegisterResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_incarnation_id: meta.store_incarnation_id,
        registration: SessionRegistrationRecord {
            session_ref: req.session_ref.clone(),
            consumer_id: req.consumer_id.clone(),
            workspace_path: req.workspace_path.clone(),
            session_path: req.session_path.clone(),
            exclusion_key: req.exclusion_key.clone(),
            exclusion_mechanism: req.exclusion_mechanism,
            launcher_id: effective_launcher_id,
            surface_kind: effective_surface_kind,
            surface_context: effective_surface_context,
            archived: req.archived,
            created_at,
            updated_at: now_s,
        },
    })
}

/// Removes or marks archived a local trusted session registration.
pub fn resume_unregister(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &ResumeUnregisterRequest,
    now: DateTime<Utc>,
) -> Result<ResumeUnregisterResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_session_ref(&req.session_ref)?;

    let (_shared, mut conn, _meta) =
        open_existing_v3_rw(paths, &req.expected_store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "resume.unregister begin immediate"))?;
    let active_inc = verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;

    let existing = load_registration_tx(&tx, &req.session_ref)?;
    if let Some(reg) = &existing {
        caller.authorize_resume_register(&reg.session_ref, Some(&reg.consumer_id))?;
    } else {
        caller.authorize_resume_register(&req.session_ref, None)?;
    }

    let (removed, archived) = if req.archive_only {
        let updated = tx
            .execute(
                "UPDATE session_registrations SET archived = 1, updated_at = ?1 \
                 WHERE harness = ?2 AND host_profile = ?3 AND session_id = ?4",
                params![
                    &now_s,
                    &req.session_ref.harness,
                    &req.session_ref.host_profile,
                    &req.session_ref.session_id,
                ],
            )
            .map_err(|e| map_sqlite_err(e, "archive session_registration"))?;
        (false, updated > 0)
    } else {
        let deleted = tx
            .execute(
                "DELETE FROM session_registrations \
                 WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3",
                params![
                    &req.session_ref.harness,
                    &req.session_ref.host_profile,
                    &req.session_ref.session_id,
                ],
            )
            .map_err(|e| map_sqlite_err(e, "delete session_registration"))?;
        (deleted > 0, false)
    };

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "resume.unregister commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(ResumeUnregisterResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_incarnation_id: active_inc,
        session_ref: req.session_ref.clone(),
        removed,
        archived,
    })
}

/// Read-only listing of local trusted session registrations. Creates zero files on uninitialized store.
pub fn resume_list(
    paths: &ProfilePaths,
    caller: &CallerContext,
    consumer_filter: Option<&str>,
    harness_filter: Option<&str>,
) -> Result<ResumeListResponse> {
    if let Some(cid) = consumer_filter {
        validate_consumer_id(cid)?;
    }
    if let Some(h) = harness_filter {
        validate_short_token("harness", h, 64)?;
    }
    caller.authorize_resume_inspect(consumer_filter, harness_filter)?;

    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => {
            return Ok(ResumeListResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                store_health: StoreHealth::Updating,
                daemon_phase: DaemonPhase::Updating,
                retry_after_ms: Some(UPDATING_RETRY_AFTER_MS),
                store_incarnation_id: None,
                registrations: Vec::new(),
            });
        }
        ReadLockState::Acquired(g) => Some(g),
        ReadLockState::NoLockFile => None,
    };

    if !path_exists_checked(&paths.db_path)? {
        return Ok(ResumeListResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: StoreHealth::Uninitialized,
            daemon_phase: DaemonPhase::Offline,
            retry_after_ms: None,
            store_incarnation_id: Some(None),
            registrations: Vec::new(),
        });
    }

    let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;
    let daemon_phase = paths.observe_daemon_phase();
    if meta.schema_version < 4 {
        return Ok(ResumeListResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: StoreHealth::Ready,
            daemon_phase,
            retry_after_ms: None,
            store_incarnation_id: Some(Some(meta.store_incarnation_id)),
            registrations: Vec::new(),
        });
    }

    let effective_harness = harness_filter.or(match caller {
        CallerContext::BoundAdapter { harness, .. } => Some(harness.as_str()),
        _ => None,
    });
    let allowed_consumers: Option<&[String]> = match caller {
        CallerContext::BoundAdapter {
            allowed_consumers: Some(c),
            ..
        } => Some(c.as_slice()),
        _ => None,
    };
    let adapter_session_ref: Option<&SessionRef> = match caller {
        CallerContext::BoundAdapter {
            session_ref: Some(sr),
            ..
        } => Some(sr),
        _ => None,
    };

    #[allow(clippy::type_complexity)]
    let raw_rows: Vec<(
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        i64,
        String,
        String,
    )> = if meta.schema_version >= 5 {
        let mut stmt = conn
            .prepare(
                "SELECT harness, host_profile, session_id, consumer_id, workspace_path, session_path, \
                        exclusion_key, exclusion_mechanism, launcher_id, surface_kind, surface_context_json, \
                        archived, created_at, updated_at \
                 FROM session_registrations \
                 ORDER BY harness ASC, host_profile ASC, session_id ASC",
            )
            .map_err(|e| map_sqlite_err(e, "prepare resume.list"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, Option<String>>(8)?,
                    row.get::<_, Option<String>>(9)?,
                    row.get::<_, Option<String>>(10)?,
                    row.get::<_, i64>(11)?,
                    row.get::<_, String>(12)?,
                    row.get::<_, String>(13)?,
                ))
            })
            .map_err(|e| map_sqlite_err(e, "query resume.list"))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| map_sqlite_err(e, "read resume.list row"))?);
        }
        out
    } else {
        let mut stmt = conn
            .prepare(
                "SELECT harness, host_profile, session_id, consumer_id, workspace_path, session_path, \
                        exclusion_key, exclusion_mechanism, launcher_id, archived, created_at, updated_at \
                 FROM session_registrations \
                 ORDER BY harness ASC, host_profile ASC, session_id ASC",
            )
            .map_err(|e| map_sqlite_err(e, "prepare resume.list"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, Option<String>>(8)?,
                    None,
                    None,
                    row.get::<_, i64>(9)?,
                    row.get::<_, String>(10)?,
                    row.get::<_, String>(11)?,
                ))
            })
            .map_err(|e| map_sqlite_err(e, "query resume.list"))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| map_sqlite_err(e, "read resume.list row"))?);
        }
        out
    };

    let mut registrations = Vec::new();
    for r in raw_rows {
        let sr = SessionRef {
            harness: r.0,
            host_profile: r.1,
            session_id: r.2,
        };
        let consumer_id = r.3;
        if let Some(h) = effective_harness
            && sr.harness != h
        {
            continue;
        }
        if let Some(cid) = consumer_filter
            && consumer_id != cid
        {
            continue;
        }
        if let Some(allowed) = allowed_consumers
            && !allowed.iter().any(|a| a == &consumer_id)
        {
            continue;
        }
        if let Some(bound_sr) = adapter_session_ref
            && &sr != bound_sr
        {
            continue;
        }
        registrations.push(SessionRegistrationRecord {
            session_ref: sr,
            consumer_id,
            workspace_path: r.4,
            session_path: r.5,
            exclusion_key: r.6,
            exclusion_mechanism: ExclusionMechanism::from_str(&r.7)?,
            launcher_id: r.8,
            surface_kind: r.9,
            surface_context: parse_surface_context_json(r.10)?,
            archived: r.11 != 0,
            created_at: r.12,
            updated_at: r.13,
        });
    }

    Ok(ResumeListResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_health: StoreHealth::Ready,
        daemon_phase,
        retry_after_ms: None,
        store_incarnation_id: Some(Some(meta.store_incarnation_id)),
        registrations,
    })
}

/// Read-only inspection of due unacked `resume_if_closed` deliveries with active grants and their
/// current resume eligibility (`ready`, `live_session_open`, `session_stopped`, `unregistered`, etc.).
/// Creates zero files on an uninitialized store.
pub fn resume_pending(
    paths: &ProfilePaths,
    caller: &CallerContext,
    now: DateTime<Utc>,
) -> Result<ResumePendingResponse> {
    caller.authorize_resume_inspect(None, None)?;

    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => {
            return Ok(ResumePendingResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                store_health: StoreHealth::Updating,
                daemon_phase: DaemonPhase::Updating,
                retry_after_ms: Some(UPDATING_RETRY_AFTER_MS),
                store_incarnation_id: None,
                candidates: Vec::new(),
            });
        }
        ReadLockState::Acquired(g) => Some(g),
        ReadLockState::NoLockFile => None,
    };

    if !path_exists_checked(&paths.db_path)? {
        return Ok(ResumePendingResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: StoreHealth::Uninitialized,
            daemon_phase: DaemonPhase::Offline,
            retry_after_ms: None,
            store_incarnation_id: Some(None),
            candidates: Vec::new(),
        });
    }

    let cfg = ProfileConfig::load_optional(&paths.config_path)?;
    let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;
    let daemon_phase = paths.observe_daemon_phase();
    if meta.schema_version < 3 {
        return Ok(ResumePendingResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: StoreHealth::Ready,
            daemon_phase,
            retry_after_ms: None,
            store_incarnation_id: Some(Some(meta.store_incarnation_id)),
            candidates: Vec::new(),
        });
    }

    let now_ms = truncate_to_millis(now).timestamp_millis();
    let effective_harness = match caller {
        CallerContext::BoundAdapter { harness, .. } => Some(harness.as_str()),
        _ => None,
    };
    let allowed_consumers: Option<&[String]> = match caller {
        CallerContext::BoundAdapter {
            allowed_consumers: Some(c),
            ..
        } => Some(c.as_slice()),
        _ => None,
    };
    let adapter_session_ref: Option<&SessionRef> = match caller {
        CallerContext::BoundAdapter {
            session_ref: Some(sr),
            ..
        } => Some(sr),
        _ => None,
    };

    #[allow(clippy::type_complexity)]
    let rows_vec: Vec<(
        i64,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        i64,
        String,
        i64,
        String,
    )> = {
        let mut stmt = conn
            .prepare(
                "SELECT d.delivery_id, d.occurrence_id, t.timer_id, g.grant_id, d.consumer_id, \
                        g.pinned_harness, g.pinned_host_profile, g.pinned_session_id, \
                        t.grace_until, t.grace_until_unix_ms, g.grant_expires_at, g.grant_expires_at_unix_ms, \
                        g.store_incarnation_id \
                 FROM deliveries d \
                 JOIN resume_grants g ON g.occurrence_id = d.occurrence_id \
                 JOIN timers t ON t.timer_id = g.timer_id \
                 WHERE d.acked_at IS NULL \
                   AND d.effective_policy = 'resume_if_closed' \
                   AND d.wake_status = 'pending' \
                   AND g.state = 'active' \
                 ORDER BY d.delivery_id ASC",
            )
            .map_err(|e| map_sqlite_err(e, "prepare resume.pending"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    row.get(9)?,
                    row.get(10)?,
                    row.get(11)?,
                    row.get(12)?,
                ))
            })
            .map_err(|e| map_sqlite_err(e, "query resume.pending"))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| map_sqlite_err(e, "read resume.pending row"))?);
        }
        out
    };

    let mut candidates = Vec::new();
    for (
        did,
        occ_id,
        timer_id,
        grant_id,
        consumer_id,
        harness,
        host_profile,
        session_id,
        grace_until,
        grace_until_ms,
        grant_expires_at,
        grant_expires_at_ms,
        grant_inc,
    ) in rows_vec
    {
        if let Some(h) = effective_harness
            && harness != h
        {
            continue;
        }
        if let Some(allowed) = allowed_consumers
            && !allowed.iter().any(|a| a == &consumer_id)
        {
            continue;
        }
        let sr = SessionRef {
            harness,
            host_profile,
            session_id,
        };
        if let Some(bound_sr) = adapter_session_ref
            && bound_sr != &sr
        {
            continue;
        }
        let (status, reason, resolved_launcher_id, launch_mode, surface_kind) =
            classify_pending_candidate(
                &conn,
                &cfg,
                meta.schema_version,
                &meta.store_incarnation_id,
                &grant_inc,
                &sr,
                grace_until_ms,
                grant_expires_at_ms,
                now_ms,
            )?;
        candidates.push(PendingResumeCandidate {
            delivery_id: did as u64,
            occurrence_id: occ_id,
            timer_id,
            resume_grant_id: grant_id,
            consumer_id,
            session_ref: sr,
            grace_until,
            grant_expires_at,
            status,
            reason,
            resolved_launcher_id,
            launch_mode,
            surface_kind,
        });
    }

    Ok(ResumePendingResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_health: StoreHealth::Ready,
        daemon_phase,
        retry_after_ms: None,
        store_incarnation_id: Some(Some(meta.store_incarnation_id)),
        candidates,
    })
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn classify_pending_candidate(
    conn: &Connection,
    cfg: &ProfileConfig,
    schema_version: i32,
    active_incarnation: &str,
    grant_incarnation: &str,
    sr: &SessionRef,
    grace_until_ms: i64,
    grant_expires_at_ms: i64,
    now_ms: i64,
) -> Result<(
    String,
    Option<String>,
    Option<String>,
    Option<ResumeLaunchMode>,
    Option<TerminalSurfaceKind>,
)> {
    if grant_incarnation != active_incarnation {
        return Ok((
            "expired_past_grace".to_string(),
            Some("store_incarnation_mismatch".to_string()),
            None,
            None,
            None,
        ));
    }
    if now_ms > grace_until_ms || now_ms > grant_expires_at_ms {
        return Ok((
            "expired_past_grace".to_string(),
            Some("past_grace_or_expiry".to_string()),
            None,
            None,
            None,
        ));
    }

    let lease: Option<(Option<String>, Option<i64>, i64)> = conn
        .query_row(
            "SELECT owner_attachment_id, owner_lease_expires_at_ms, session_stopped \
             FROM session_leases WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3",
            params![&sr.harness, &sr.host_profile, &sr.session_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "check lease for pending candidate"))?;

    if let Some((owner, owner_exp_ms, stopped)) = lease {
        if stopped != 0 {
            return Ok((
                "session_stopped".to_string(),
                Some("session_stopped".to_string()),
                None,
                None,
                None,
            ));
        }
        if owner.is_some() && owner_exp_ms.is_none_or(|exp| exp > now_ms) {
            return Ok((
                "live_session_open".to_string(),
                Some("live_attachment_owns_session".to_string()),
                None,
                None,
                None,
            ));
        }
    }

    let interrupted: Option<String> = conn
        .query_row(
            "SELECT attempt_id FROM wake_attempts \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 AND state = 'interrupted' LIMIT 1",
            params![&sr.harness, &sr.host_profile, &sr.session_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "check interrupted for pending candidate"))?;
    if interrupted.is_some() {
        return Ok((
            "interrupted_recovery_required".to_string(),
            Some("wake_interrupted_recovery_required".to_string()),
            None,
            None,
            None,
        ));
    }

    let in_flight: Option<String> = conn
        .query_row(
            "SELECT attempt_id FROM wake_attempts \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
               AND state IN ('claimed', 'dispatching', 'admitted') LIMIT 1",
            params![&sr.harness, &sr.host_profile, &sr.session_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "check in_flight for pending candidate"))?;
    if in_flight.is_some() {
        return Ok((
            "live_session_open".to_string(),
            Some("in_flight_attempt".to_string()),
            None,
            None,
            None,
        ));
    }

    if schema_version >= 5 {
        let active_detached: Option<(String, String)> = conn
            .query_row(
                "SELECT launcher_id, surface_kind FROM resume_detached_launches \
                 WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
                   AND state IN ('spawning', 'awaiting_attach') \
                   AND attach_deadline_at_ms > ?4 \
                 LIMIT 1",
                params![&sr.harness, &sr.host_profile, &sr.session_id, now_ms],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "check active detached launch for pending candidate"))?;
        if let Some((lid, sk)) = active_detached {
            return Ok((
                "launch_in_flight".to_string(),
                Some("detached_launch_awaiting_attach".to_string()),
                Some(lid),
                Some(ResumeLaunchMode::Detached),
                TerminalSurfaceKind::from_str(&sk).ok(),
            ));
        }
    }

    if schema_version < 4 {
        return Ok((
            "unregistered".to_string(),
            Some("session_not_registered".to_string()),
            None,
            None,
            None,
        ));
    }

    let Some(reg) = load_registration_conn_with_version(conn, sr, schema_version)? else {
        return Ok((
            "unregistered".to_string(),
            Some("session_not_registered".to_string()),
            None,
            None,
            None,
        ));
    };
    if reg.archived {
        return Ok((
            "archived".to_string(),
            Some("session_archived".to_string()),
            None,
            None,
            None,
        ));
    }

    let resolved = match cfg.resolve_resume_launcher(
        &sr.harness,
        &sr.host_profile,
        reg.launcher_id.as_deref(),
    ) {
        Ok(Some((lid, lcfg))) => (lid.to_string(), lcfg),
        Ok(None) => {
            return Ok((
                "launcher_missing".to_string(),
                Some("no_enabled_resume_launcher".to_string()),
                None,
                None,
                None,
            ));
        }
        Err(err) => {
            return Ok((
                "launcher_missing".to_string(),
                Some(err.message),
                None,
                None,
                None,
            ));
        }
    };

    let mode = resolved.1.mode;
    let surface = resolved.1.surface;

    if mode == ResumeLaunchMode::Supervised
        && resolved.1.exclusion_mechanism != reg.exclusion_mechanism
    {
        return Ok((
            "launcher_missing".to_string(),
            Some("exclusion_mechanism_mismatch".to_string()),
            Some(resolved.0),
            Some(mode),
            surface,
        ));
    }
    if !Path::new(&reg.workspace_path).is_dir() {
        return Ok((
            "workspace_missing".to_string(),
            Some("workspace_path_missing".to_string()),
            Some(resolved.0),
            Some(mode),
            surface,
        ));
    }
    let needs_session_path = mode == ResumeLaunchMode::Supervised
        || !reg.session_path.is_empty()
        || resolved
            .1
            .args
            .iter()
            .any(|arg| arg.contains("{session_path}"));
    if needs_session_path && !Path::new(&reg.session_path).is_file() {
        return Ok((
            "session_artifact_missing".to_string(),
            Some("session_path_missing".to_string()),
            Some(resolved.0),
            Some(mode),
            surface,
        ));
    }
    if !is_executable_file(Path::new(&resolved.1.executable)) {
        return Ok((
            "launcher_missing".to_string(),
            Some("launcher_executable_unavailable".to_string()),
            Some(resolved.0),
            Some(mode),
            surface,
        ));
    }
    if mode == ResumeLaunchMode::Detached && resolve_surface_executable(resolved.1).is_none() {
        return Ok((
            "launcher_missing".to_string(),
            Some("surface_executable_unavailable".to_string()),
            Some(resolved.0),
            Some(mode),
            surface,
        ));
    }

    let one_hour_ago_ms = now_ms - 3_600_000;
    let recent_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM resume_launch_log \
             WHERE launcher_id = ?1 AND launched_at_unix_ms >= ?2 \
               AND COALESCE(outcome, '') != 'released_pre_spawn'",
            params![&resolved.0, one_hour_ago_ms],
            |r| r.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "count recent launches"))?;
    if recent_count >= resolved.1.max_launches_per_hour as i64 {
        return Ok((
            "rate_limited".to_string(),
            Some("max_launches_per_hour_exceeded".to_string()),
            Some(resolved.0),
            Some(mode),
            surface,
        ));
    }

    Ok((
        "ready".to_string(),
        None,
        Some(resolved.0),
        Some(mode),
        surface,
    ))
}

pub(crate) fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        (meta.permissions().mode() & 0o111) != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

/// Atomically verifies all §6.4 preconditions, consumes the single-use `resume_grant_id`,
/// claims launcher session ownership, and mints a single-use `handoff_token` (`docs/protocol.md` §6.4,
/// `fixtures/protocol/story-1-deployment-timer-closed-resume.json`).
pub fn resume_claim(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &ResumeClaimRequest,
    now: DateTime<Utc>,
) -> Result<ResumeClaimResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("launcher_id", &req.launcher_id)?;
    validate_opaque_id("occurrence_id", &req.occurrence_id)?;
    validate_opaque_id("resume_grant_id", &req.resume_grant_id)?;
    validate_session_ref(&req.session_ref)?;
    let ttl_secs = validate_lease_ttl_seconds(
        req.handoff_ttl_seconds
            .or(Some(DEFAULT_RESUME_HANDOFF_TTL_SECONDS)),
    )?;
    caller.authorize_resume_claim()?;

    let cfg = ProfileConfig::load_optional(&paths.config_path)?;
    let (_shared, mut conn, _meta) =
        open_existing_v3_rw(paths, &req.expected_store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let now_ms = now.timestamp_millis();
    let exp = truncate_to_millis(now + Duration::seconds(ttl_secs as i64));
    let exp_s = format_utc_rfc3339_ms(exp);
    let exp_ms = exp.timestamp_millis();

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "resume.claim begin immediate"))?;

    let active_inc = verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    // 1. Locate pinned occurrence delivery so diagnostics/fallback always know delivery_id.
    #[allow(clippy::type_complexity)]
    let deliv: Option<(
        i64,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        String,
        Option<String>,
        String,
    )> = tx
        .query_row(
            "SELECT delivery_id, consumer_id, target_kind, pinned_harness, pinned_host_profile, \
                    pinned_session_id, wake_status, acked_at, effective_policy \
             FROM deliveries WHERE occurrence_id = ?1",
            params![&req.occurrence_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                ))
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "resume.claim lookup occurrence delivery"))?;

    let (delivery_id_i64, consumer_id, tk, ph, php, psid, ws, acked_at, effective_policy) =
        deliv.ok_or_else(|| {
            ApiError::new(
                ErrorCode::NotFound,
                format!(
                    "Occurrence '{}' not found in deliveries.",
                    sanitize_for_display(&req.occurrence_id)
                ),
            )
        })?;
    let delivery_id = delivery_id_i64 as u64;

    if tk != "session"
        || ph.as_deref() != Some(req.session_ref.harness.as_str())
        || php.as_deref() != Some(req.session_ref.host_profile.as_str())
        || psid.as_deref() != Some(req.session_ref.session_id.as_str())
    {
        return Err(ApiError::new(
            ErrorCode::SessionMismatch,
            format!(
                "Occurrence '{}' is not pinned to session '{}/{}/{}'.",
                sanitize_for_display(&req.occurrence_id),
                sanitize_for_display(&req.session_ref.harness),
                sanitize_for_display(&req.session_ref.host_profile),
                sanitize_for_display(&req.session_ref.session_id),
            ),
        ));
    }

    // 2. Verify local trusted session registration (never resume an unregistered or archived target).
    let Some(reg) = load_registration_tx(&tx, &req.session_ref)? else {
        record_suppression(
            &tx,
            now,
            &consumer_id,
            &req.session_ref,
            Some(&req.launcher_id),
            None,
            "unsupported",
            Some(ErrorCode::ResumeUnsupported.as_str()),
            "resume_unavailable",
            &[delivery_id],
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "resume.claim commit unsupported suppression"))?;
        tighten_db_sidecar_perms(&paths.db_path)?;
        return Err(ApiError::new(
            ErrorCode::ResumeUnsupported,
            format!(
                "Harness '{}' session '{}' has no local trusted closed-session resume registration. Delivery #{} remains unread in inbox; no new conversation was started.",
                sanitize_for_display(&req.session_ref.harness),
                sanitize_for_display(&req.session_ref.session_id),
                delivery_id
            ),
        )
        .with_details(serde_json::json!({
            "delivery_id": delivery_id,
            "diagnostic": "resume_unavailable",
            "fallback_applied": "notify_and_inbox_only",
        })));
    };

    if reg.archived {
        record_suppression(
            &tx,
            now,
            &consumer_id,
            &req.session_ref,
            Some(&req.launcher_id),
            None,
            "blocked",
            Some(ErrorCode::SessionArchived.as_str()),
            "session_archived",
            &[delivery_id],
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "resume.claim commit archived suppression"))?;
        tighten_db_sidecar_perms(&paths.db_path)?;
        return Err(ApiError::new(
            ErrorCode::SessionArchived,
            "Registered session is archived; refusing closed-session resume.",
        )
        .with_details(serde_json::json!({
            "delivery_id": delivery_id,
            "diagnostic": "session_archived",
            "fallback_applied": "notify_and_inbox_only",
        })));
    }

    // 3. Verify continuous single-writer exclusion metadata (D5: exact key & mechanism, held by launcher).
    let Some(excl) = &req.writer_exclusion else {
        record_suppression(
            &tx,
            now,
            &consumer_id,
            &req.session_ref,
            Some(&req.launcher_id),
            None,
            "unsupported",
            Some(ErrorCode::ResumeUnsupported.as_str()),
            "missing_writer_exclusion",
            &[delivery_id],
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "resume.claim commit missing exclusion"))?;
        tighten_db_sidecar_perms(&paths.db_path)?;
        return Err(ApiError::new(
            ErrorCode::ResumeUnsupported,
            "resume.claim requires continuous single-writer exclusion metadata held by the launcher.",
        )
        .with_details(serde_json::json!({
            "delivery_id": delivery_id,
            "diagnostic": "resume_unavailable",
            "fallback_applied": "notify_and_inbox_only",
        })));
    };
    if !excl.held_by_launcher {
        record_suppression(
            &tx,
            now,
            &consumer_id,
            &req.session_ref,
            Some(&req.launcher_id),
            None,
            "deferred",
            Some(ErrorCode::SessionLockedLive.as_str()),
            "writer_lock_not_held",
            &[delivery_id],
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "resume.claim commit lock not held"))?;
        tighten_db_sidecar_perms(&paths.db_path)?;
        return Err(ApiError::new(
            ErrorCode::SessionLockedLive,
            "Launcher does not hold the continuous single-writer exclusion lock; refusing closed-session resume.",
        ));
    }
    if excl.exclusion_key != reg.exclusion_key || excl.mechanism != reg.exclusion_mechanism {
        return Err(ApiError::new(
            ErrorCode::ResumeUnsupported,
            format!(
                "Writer exclusion ({}, {}) does not match local trusted registration ({}, {}).",
                sanitize_for_display(&excl.exclusion_key),
                excl.mechanism,
                sanitize_for_display(&reg.exclusion_key),
                reg.exclusion_mechanism
            ),
        ));
    }
    // Verify server-side that an exclusive OS writer lock is genuinely held on the registered
    // key (never trust self-attested `held_by_launcher: true` alone while live views hold SHARED).
    if !verify_exclusive_writer_lock_held(paths, &reg.exclusion_key, reg.exclusion_mechanism)? {
        record_suppression(
            &tx,
            now,
            &consumer_id,
            &req.session_ref,
            Some(&req.launcher_id),
            None,
            "deferred",
            Some(ErrorCode::SessionLockedLive.as_str()),
            "writer_lock_not_verified",
            &[delivery_id],
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "resume.claim commit unverified lock"))?;
        tighten_db_sidecar_perms(&paths.db_path)?;
        return Err(ApiError::new(
            ErrorCode::SessionLockedLive,
            "Exclusive writer lock is not currently held on the registered exclusion key; refusing closed-session resume.",
        ));
    }

    // 4. Prefer an eligible live adapter; refuse if session_stopped or already owned by a live view.
    let existing_lease = load_lease(&tx, &req.session_ref)?;
    if let Some(lease) = &existing_lease {
        if lease.session_stopped {
            record_suppression(
                &tx,
                now,
                &consumer_id,
                &req.session_ref,
                Some(&req.launcher_id),
                None,
                "blocked",
                Some(ErrorCode::SessionStopped.as_str()),
                lease.stopped_reason.as_deref().unwrap_or("session_stopped"),
                &[delivery_id],
            )?;
            tx.commit()
                .map_err(|e| map_sqlite_err(e, "resume.claim commit stopped suppression"))?;
            tighten_db_sidecar_perms(&paths.db_path)?;
            return Err(ApiError::new(
                ErrorCode::SessionStopped,
                "Session is stopped; refusing closed-session resume.",
            ));
        }
        if let Some(owner) = &lease.owner_attachment_id {
            record_suppression(
                &tx,
                now,
                &consumer_id,
                &req.session_ref,
                Some(&req.launcher_id),
                None,
                "deferred",
                Some(ErrorCode::LeaseHeldByOther.as_str()),
                "live_session_open",
                &[delivery_id],
            )?;
            tx.commit()
                .map_err(|e| map_sqlite_err(e, "resume.claim commit live-owner deferral"))?;
            tighten_db_sidecar_perms(&paths.db_path)?;
            return Err(ApiError::new(
                ErrorCode::LeaseHeldByOther,
                format!(
                    "Session already has live owner attachment '{}'; deferring to open session without spawning a second writer.",
                    sanitize_for_display(owner)
                ),
            ));
        }
    }

    // 5. Fail closed if an unresolved interrupted attempt or another in-flight attempt exists.
    let interrupted: Option<String> = tx
        .query_row(
            "SELECT attempt_id FROM wake_attempts \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 AND state = 'interrupted' LIMIT 1",
            params![
                &req.session_ref.harness,
                &req.session_ref.host_profile,
                &req.session_ref.session_id
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "resume.claim check interrupted"))?;
    if let Some(int_id) = interrupted {
        let ids = load_attempt_delivery_ids(&tx, &int_id)?;
        return Err(ApiError::new(
            ErrorCode::WakeInterruptedRecoveryRequired,
            format!(
                "Wake attempt '{}' was interrupted after durable dispatch intent. Run explicit operator wake.recover first.",
                int_id
            ),
        )
        .with_details(serde_json::json!({
            "interrupted_attempt_id": int_id,
            "delivery_ids": ids,
        })));
    }

    let in_flight: Option<String> = tx
        .query_row(
            "SELECT attempt_id FROM wake_attempts \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
               AND state IN ('claimed', 'dispatching', 'admitted') LIMIT 1",
            params![
                &req.session_ref.harness,
                &req.session_ref.host_profile,
                &req.session_ref.session_id
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "resume.claim check in_flight"))?;
    if let Some(existing_attempt) = in_flight {
        return Err(ApiError::new(
            ErrorCode::LeaseHeldByOther,
            format!(
                "Session already has in-flight wake attempt '{}'; refusing duplicate resume.",
                sanitize_for_display(&existing_attempt)
            ),
        ));
    }

    let active_detached: Option<String> = tx
        .query_row(
            "SELECT launch_id FROM resume_detached_launches \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
               AND state IN ('spawning', 'awaiting_attach') LIMIT 1",
            params![
                &req.session_ref.harness,
                &req.session_ref.host_profile,
                &req.session_ref.session_id
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "resume.claim check active detached launch"))?;
    if let Some(existing_launch) = active_detached {
        return Err(ApiError::new(
            ErrorCode::LeaseHeldByOther,
            format!(
                "Session already has detached resume launch '{}' awaiting attach; refusing duplicate resume.",
                sanitize_for_display(&existing_launch)
            ),
        ));
    }

    // 6. Verify delivery eligibility & single-use resume_grant.
    if effective_policy != "resume_if_closed" {
        return Err(ApiError::new(
            ErrorCode::ResumeUnauthorized,
            format!(
                "Occurrence '{}' has effective_policy '{}', not 'resume_if_closed'.",
                sanitize_for_display(&req.occurrence_id),
                sanitize_for_display(&effective_policy)
            ),
        ));
    }
    if acked_at.is_some() || ws != "pending" {
        return Err(ApiError::new(
            ErrorCode::StaleAttempt,
            format!(
                "Occurrence '{}' delivery #{} is no longer pending (wake_status '{}').",
                sanitize_for_display(&req.occurrence_id),
                delivery_id,
                ws
            ),
        ));
    }

    #[allow(clippy::type_complexity)]
    let grant_row: Option<(String, String, String, String, String, String, i64, i64)> = tx
        .query_row(
            "SELECT g.grant_id, g.state, g.store_incarnation_id, g.pinned_harness, \
                    g.pinned_host_profile, g.pinned_session_id, g.grant_expires_at_unix_ms, \
                    t.grace_until_unix_ms \
             FROM resume_grants g \
             JOIN timers t ON t.timer_id = g.timer_id \
             WHERE g.grant_id = ?1 AND g.occurrence_id = ?2",
            params![&req.resume_grant_id, &req.occurrence_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                ))
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "resume.claim lookup resume_grant"))?;

    let (grant_id, grant_state, grant_inc, g_h, g_hp, g_sid, grant_exp_ms, grace_until_ms) =
        grant_row.ok_or_else(|| {
            ApiError::new(
                ErrorCode::ResumeUnauthorized,
                format!(
                    "Resume grant '{}' does not match occurrence '{}'.",
                    sanitize_for_display(&req.resume_grant_id),
                    sanitize_for_display(&req.occurrence_id)
                ),
            )
        })?;

    if grant_state != "active" {
        return Err(ApiError::new(
            ErrorCode::ResumeUnauthorized,
            format!(
                "Resume grant '{}' is '{}' and cannot be reused.",
                sanitize_for_display(&grant_id),
                sanitize_for_display(&grant_state)
            ),
        ));
    }
    if grant_inc != active_inc
        || g_h != req.session_ref.harness
        || g_hp != req.session_ref.host_profile
        || g_sid != req.session_ref.session_id
    {
        return Err(ApiError::new(
            ErrorCode::ResumeUnauthorized,
            "Resume grant does not match active store incarnation or target session_ref.",
        ));
    }
    if now_ms > grant_exp_ms || now_ms > grace_until_ms {
        tx.execute(
            "UPDATE resume_grants SET state = 'revoked', revoked_at = ?1, revoke_reason = 'expired_before_launch' \
             WHERE grant_id = ?2 AND state = 'active'",
            params![&now_s, &grant_id],
        )
        .map_err(|e| map_sqlite_err(e, "resume.claim revoke expired grant"))?;
        record_suppression(
            &tx,
            now,
            &consumer_id,
            &req.session_ref,
            Some(&req.launcher_id),
            None,
            "expired",
            Some(ErrorCode::ResumeUnauthorized.as_str()),
            "grant_past_grace_or_expiry",
            &[delivery_id],
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "resume.claim commit expired grant revocation"))?;
        tighten_db_sidecar_perms(&paths.db_path)?;
        return Err(ApiError::new(
            ErrorCode::ResumeUnauthorized,
            format!(
                "Resume grant '{}' passed its grace_until/expiry deadline; grant revoked and closed-session resume refused.",
                sanitize_for_display(&grant_id)
            ),
        ));
    }

    // 7. Enforce optional local launcher rate limit if configured in config.json.
    //    We reserve the launch slot atomically inside this same BEGIN IMMEDIATE transaction below
    //    so concurrent workers cannot both pass the check before either records its launch.
    let resolved_rate_limit_launcher_id: Option<String> = if let Some((resolved_lid, lcfg)) = cfg
        .resolve_resume_launcher(
            &req.session_ref.harness,
            &req.session_ref.host_profile,
            reg.launcher_id.as_deref(),
        )? {
        let one_hour_ago_ms = now_ms - 3_600_000;
        let recent_count: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM resume_launch_log \
                 WHERE launcher_id = ?1 AND launched_at_unix_ms >= ?2 \
                   AND COALESCE(outcome, '') != 'released_pre_spawn'",
                params![resolved_lid, one_hour_ago_ms],
                |r| r.get(0),
            )
            .map_err(|e| map_sqlite_err(e, "resume.claim count recent launches"))?;
        if recent_count >= lcfg.max_launches_per_hour as i64 {
            record_suppression(
                &tx,
                now,
                &consumer_id,
                &req.session_ref,
                Some(&req.launcher_id),
                None,
                "deferred",
                Some(ErrorCode::ServiceUnavailable.as_str()),
                "launch_rate_limited",
                &[delivery_id],
            )?;
            tx.commit()
                .map_err(|e| map_sqlite_err(e, "resume.claim commit rate limit"))?;
            tighten_db_sidecar_perms(&paths.db_path)?;
            return Err(ApiError::new(
                ErrorCode::ServiceUnavailable,
                format!(
                    "Resume launcher '{}' exceeded max_launches_per_hour ({}); refusing additional launch.",
                    sanitize_for_display(resolved_lid),
                    lcfg.max_launches_per_hour
                ),
            ));
        }
        Some(resolved_lid.to_string())
    } else {
        None
    };

    // 8. Ensure launcher_id is not currently active on a different session.
    let active_other_launcher: Option<(String, String, String)> = tx
        .query_row(
            "SELECT harness, host_profile, session_id FROM attachments \
             WHERE attachment_id = ?1 AND state = 'active'",
            params![&req.launcher_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "check active launcher attachment"))?;
    if let Some((oh, ohp, osid)) = active_other_launcher {
        return Err(ApiError::new(
            ErrorCode::LeaseHeldByOther,
            format!(
                "Launcher attachment '{}' is already active on session '{}/{}/{}'.",
                sanitize_for_display(&req.launcher_id),
                sanitize_for_display(&oh),
                sanitize_for_display(&ohp),
                sanitize_for_display(&osid)
            ),
        ));
    }

    // 9. Atomically consume resume_grant, take session lease ownership, create launcher attachment,
    //    insert claimed wake_attempt + wake_handoffs, and return single-use handoff_token.
    let consumed = tx
        .execute(
            "UPDATE resume_grants SET state = 'consumed', consumed_at = ?1 \
             WHERE grant_id = ?2 AND state = 'active'",
            params![&now_s, &grant_id],
        )
        .map_err(|e| map_sqlite_err(e, "resume.claim consume resume_grant"))?;
    if consumed != 1 {
        return Err(ApiError::new(
            ErrorCode::ResumeUnauthorized,
            format!(
                "Resume grant '{}' is no longer active.",
                sanitize_for_display(&grant_id)
            ),
        ));
    }

    let next_epoch = existing_lease.map(|l| l.owner_epoch + 1).unwrap_or(1);
    tx.execute(
        "INSERT INTO session_leases \
         (harness, host_profile, session_id, owner_epoch, owner_attachment_id, \
          owner_lease_expires_at, owner_lease_expires_at_ms, session_stopped, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, ?8) \
         ON CONFLICT(harness, host_profile, session_id) DO UPDATE SET \
           owner_epoch = excluded.owner_epoch, \
           owner_attachment_id = excluded.owner_attachment_id, \
           owner_lease_expires_at = excluded.owner_lease_expires_at, \
           owner_lease_expires_at_ms = excluded.owner_lease_expires_at_ms, \
           updated_at = excluded.updated_at",
        params![
            &req.session_ref.harness,
            &req.session_ref.host_profile,
            &req.session_ref.session_id,
            next_epoch as i64,
            &req.launcher_id,
            &exp_s,
            exp_ms,
            &now_s,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "resume.claim upsert session_lease"))?;

    let launcher_caps = Capabilities {
        pull: true,
        notify_passive: false,
        notify_next_turn: false,
        same_chat_wake: true,
        closed_session_resume: true,
        draft_detection: false,
        confirmation_threshold: crate::model::ObservedEvidence::HostTurnStarted,
    };
    let launcher_caps_json = serde_json::to_string(&launcher_caps).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Failed to serialize launcher capabilities: {}", e),
        )
    })?;
    let launcher_continuity = generate_prefixed_id("ct_lnch_")?;
    tx.execute(
        "INSERT INTO attachments \
         (attachment_id, harness, host_profile, session_id, binding_revision, continuity_token, \
          surface_mode, surface_visibility, capabilities_json, local_readiness, guard_reason, \
          requires_reopen, state, lease_expires_at, lease_expires_at_ms, created_at, updated_at, detached_at) \
         VALUES (?1, ?2, ?3, ?4, 1, ?5, 'resume_launcher', ?6, ?7, ?8, NULL, 0, 'active', ?9, ?10, ?11, ?11, NULL) \
         ON CONFLICT(attachment_id) DO UPDATE SET \
           harness = excluded.harness, \
           host_profile = excluded.host_profile, \
           session_id = excluded.session_id, \
           binding_revision = 1, \
           continuity_token = excluded.continuity_token, \
           surface_mode = excluded.surface_mode, \
           surface_visibility = excluded.surface_visibility, \
           capabilities_json = excluded.capabilities_json, \
           local_readiness = excluded.local_readiness, \
           guard_reason = NULL, \
           requires_reopen = 0, \
           state = 'active', \
           lease_expires_at = excluded.lease_expires_at, \
           lease_expires_at_ms = excluded.lease_expires_at_ms, \
           updated_at = excluded.updated_at, \
           detached_at = NULL",
        params![
            &req.launcher_id,
            &req.session_ref.harness,
            &req.session_ref.host_profile,
            &req.session_ref.session_id,
            &launcher_continuity,
            SurfaceVisibility::HeadlessOwned.as_str(),
            &launcher_caps_json,
            LocalReadiness::Ready.as_str(),
            &exp_s,
            exp_ms,
            &now_s,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "resume.claim upsert launcher attachment"))?;

    let attempt_id = generate_prefixed_id("attm_")?;
    let wake_nonce = generate_prefixed_id("nonce_")?;
    let handoff_token = generate_prefixed_id("ho_")?;
    let unread_count =
        crate::wake::count_visible_unread(&tx, &consumer_id, &req.session_ref, None)?;
    let notice_text = render_static_notice(
        &attempt_id,
        &consumer_id,
        unread_count.max(1),
        &[delivery_id],
    )?;

    tx.execute(
        "INSERT INTO wake_attempts \
         (attempt_id, consumer_id, harness, host_profile, session_id, attachment_id, binding_revision, \
          owner_epoch, occurrence_id, wake_nonce, state, claim_expires_at, claim_expires_at_ms, \
          created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7, ?8, ?9, 'claimed', ?10, ?11, ?12, ?12)",
        params![
            &attempt_id,
            &consumer_id,
            &req.session_ref.harness,
            &req.session_ref.host_profile,
            &req.session_ref.session_id,
            &req.launcher_id,
            next_epoch as i64,
            &req.occurrence_id,
            &wake_nonce,
            &exp_s,
            exp_ms,
            &now_s,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "resume.claim insert wake_attempt"))?;

    tx.execute(
        "INSERT INTO wake_attempt_deliveries (attempt_id, delivery_id) VALUES (?1, ?2)",
        params![&attempt_id, delivery_id_i64],
    )
    .map_err(|e| map_sqlite_err(e, "resume.claim insert wake_attempt_deliveries"))?;

    set_deliveries_wake_status(&tx, &[delivery_id], WakeStatus::Claimed)?;

    tx.execute(
        "INSERT INTO wake_handoffs \
         (handoff_token, attempt_id, occurrence_id, consumer_id, harness, host_profile, session_id, \
          owner_epoch, expires_at, expires_at_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            &handoff_token,
            &attempt_id,
            &req.occurrence_id,
            &consumer_id,
            &req.session_ref.harness,
            &req.session_ref.host_profile,
            &req.session_ref.session_id,
            next_epoch as i64,
            &exp_s,
            exp_ms,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "resume.claim insert wake_handoff"))?;

    if let Some(resolved_lid) = resolved_rate_limit_launcher_id {
        let launch_id = generate_prefixed_id("rlaunch_")?;
        tx.execute(
            "INSERT INTO resume_launch_log \
             (launch_id, launcher_id, attempt_id, occurrence_id, harness, host_profile, session_id, \
              launched_at, launched_at_unix_ms, outcome) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'claimed')",
            params![
                &launch_id,
                &resolved_lid,
                &attempt_id,
                &req.occurrence_id,
                &req.session_ref.harness,
                &req.session_ref.host_profile,
                &req.session_ref.session_id,
                &now_s,
                now_ms,
            ],
        )
        .map_err(|e| map_sqlite_err(e, "resume.claim reserve resume_launch_log slot"))?;
    }

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "resume.claim commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(ResumeClaimResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        attempt_id,
        owner_epoch: next_epoch,
        grant_state: "consumed".to_string(),
        handoff_token,
        state: AttemptState::Claimed,
        delivery_ids: vec![delivery_id],
        wake_nonce,
        notice_text,
        resolved_target: ResolvedResumeTarget {
            harness: reg.session_ref.harness,
            host_profile: reg.session_ref.host_profile,
            session_id: reg.session_ref.session_id,
            source: "local_trusted_registration".to_string(),
            workspace_path: reg.workspace_path,
            session_path: reg.session_path,
            exclusion_key: reg.exclusion_key,
            exclusion_mechanism: reg.exclusion_mechanism,
            launcher_id: reg.launcher_id,
            surface_kind: reg.surface_kind,
            surface_context: reg.surface_context,
        },
    })
}
