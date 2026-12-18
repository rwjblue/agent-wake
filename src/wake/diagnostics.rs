use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

use crate::config::CallerContext;
use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    AttachmentDiagnostic, AttemptState, AttemptSummaryDiagnostic, DEFAULT_DIAGNOSTICS_LIMIT,
    DaemonPhase, DetachedLaunchDiagnostic, LastConfirmationDiagnostic, LocalReadiness,
    MAX_DIAGNOSTICS_LIMIT, ObservedEvidence, PROTOCOL_VERSION, PendingWorkDiagnostic,
    SessionDiagnostic, SessionLeaseRole, SessionRef, StoreHealth, SuppressedAttemptDiagnostic,
    SurfaceVisibility, TurnOutcome, UPDATING_RETRY_AFTER_MS, WakeDiagnosticsResponse,
};
use crate::paths::{ProfilePaths, ReadLockState, path_exists_checked};
use crate::store::{map_sqlite_err, open_readonly_checked, truncate_to_millis};
use crate::validate::{validate_consumer_id, validate_session_ref};

#[derive(Debug, Clone, Default)]
pub struct DiagnosticsQuery {
    pub consumer_id: Option<String>,
    pub session_ref: Option<SessionRef>,
    pub limit: Option<usize>,
}

/// Read-only diagnostics for session ownership, pending work, suppressed attempts, and last
/// confirmation without leaking any untrusted message contents (`summary`, `details`, `subject_ref`).
/// Never creates directories/files, mutates the database, or spawns a daemon.
pub fn wake_diagnostics(
    paths: &ProfilePaths,
    caller: &CallerContext,
    query: &DiagnosticsQuery,
    now: DateTime<Utc>,
) -> Result<WakeDiagnosticsResponse> {
    if let Some(cid) = &query.consumer_id {
        validate_consumer_id(cid)?;
    }
    if let Some(sr) = &query.session_ref {
        validate_session_ref(sr)?;
    }
    let limit = query.limit.unwrap_or(DEFAULT_DIAGNOSTICS_LIMIT);
    if limit == 0 || limit > MAX_DIAGNOSTICS_LIMIT {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!("limit must be between 1 and {}.", MAX_DIAGNOSTICS_LIMIT),
        ));
    }
    caller.authorize_diagnostics(query.consumer_id.as_deref(), query.session_ref.as_ref())?;

    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => {
            return Ok(WakeDiagnosticsResponse {
                protocol_version: PROTOCOL_VERSION,
                ok: true,
                store_health: StoreHealth::Updating,
                daemon_phase: DaemonPhase::Updating,
                retry_after_ms: Some(UPDATING_RETRY_AFTER_MS),
                store_incarnation_id: None,
                sessions: Vec::new(),
                pending_work: Vec::new(),
                suppressed_attempts: Vec::new(),
            });
        }
        ReadLockState::Acquired(guard) => Some(guard),
        ReadLockState::NoLockFile => None,
    };

    if !path_exists_checked(&paths.db_path)? {
        return Ok(WakeDiagnosticsResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            store_health: StoreHealth::Uninitialized,
            daemon_phase: DaemonPhase::Offline,
            retry_after_ms: None,
            store_incarnation_id: Some(None),
            sessions: Vec::new(),
            pending_work: Vec::new(),
            suppressed_attempts: Vec::new(),
        });
    }

    let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;
    let now_ms = truncate_to_millis(now).timestamp_millis();

    let effective_consumer = match (&query.consumer_id, caller) {
        (Some(c), _) => Some(c.clone()),
        (None, CallerContext::BoundAgent { consumer_id, .. }) => Some(consumer_id.clone()),
        _ => None,
    };
    let effective_session = match (&query.session_ref, caller) {
        (Some(sr), _) => Some(sr.clone()),
        (None, CallerContext::BoundAgent { session_ref, .. }) => session_ref.clone(),
        (None, CallerContext::BoundAdapter { session_ref, .. }) => session_ref.clone(),
        _ => None,
    };
    let harness_filter: Option<&str> = match caller {
        CallerContext::BoundAdapter { harness, .. } => Some(harness.as_str()),
        _ => None,
    };
    let allowed_consumers: Option<&[String]> = match caller {
        CallerContext::BoundAdapter {
            allowed_consumers: Some(allowed),
            ..
        } => Some(allowed.as_slice()),
        _ => None,
    };
    let exclude_session_pinned = matches!(
        caller,
        CallerContext::BoundAgent {
            session_ref: None,
            ..
        } | CallerContext::BoundAdapter {
            session_ref: None,
            ..
        }
    );

    let sessions = if meta.schema_version >= 3 {
        read_session_diagnostics(
            &conn,
            meta.schema_version,
            effective_session.as_ref(),
            harness_filter,
            effective_consumer.as_deref(),
            allowed_consumers,
            exclude_session_pinned,
            now_ms,
        )?
    } else {
        Vec::new()
    };

    let pending_work = read_pending_work(
        &conn,
        effective_consumer.as_deref(),
        effective_session.as_ref(),
        caller,
    )?;

    let suppressed_attempts = if meta.schema_version >= 3 {
        read_suppressed_attempts(
            &conn,
            effective_consumer.as_deref(),
            allowed_consumers,
            effective_session.as_ref(),
            harness_filter,
            exclude_session_pinned,
            limit,
        )?
    } else {
        Vec::new()
    };

    Ok(WakeDiagnosticsResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_health: StoreHealth::Ready,
        daemon_phase: paths.observe_daemon_phase(),
        retry_after_ms: None,
        store_incarnation_id: Some(Some(meta.store_incarnation_id)),
        sessions,
        pending_work,
        suppressed_attempts,
    })
}

fn consumer_visible(
    cid: &str,
    consumer_filter: Option<&str>,
    allowed_consumers: Option<&[String]>,
) -> bool {
    if let Some(cf) = consumer_filter
        && cid != cf
    {
        return false;
    }
    if let Some(allowed) = allowed_consumers
        && !allowed.iter().any(|a| a == cid)
    {
        return false;
    }
    true
}

fn filter_visible_delivery_ids(
    conn: &Connection,
    ids: Vec<u64>,
    exclude_session_pinned: bool,
) -> Result<Vec<u64>> {
    if !exclude_session_pinned {
        return Ok(ids);
    }
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        let tk: Option<String> = conn
            .query_row(
                "SELECT target_kind FROM deliveries WHERE delivery_id = ?1",
                params![id as i64],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "check delivery target_kind for diagnostics"))?;
        if tk.as_deref() == Some("consumer") {
            out.push(id);
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn read_session_diagnostics(
    conn: &Connection,
    schema_version: i32,
    session_filter: Option<&SessionRef>,
    harness_filter: Option<&str>,
    consumer_filter: Option<&str>,
    allowed_consumers: Option<&[String]>,
    exclude_session_pinned: bool,
    now_ms: i64,
) -> Result<Vec<SessionDiagnostic>> {
    let mut stmt = conn
        .prepare(
            "SELECT harness, host_profile, session_id, owner_epoch, owner_attachment_id, \
                    owner_lease_expires_at, owner_lease_expires_at_ms, session_stopped, \
                    stopped_reason, stopped_at \
             FROM session_leases \
             ORDER BY harness ASC, host_profile ASC, session_id ASC",
        )
        .map_err(|e| map_sqlite_err(e, "prepare diagnostics sessions"))?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<i64>>(6)?,
                row.get::<_, i64>(7)?,
                row.get::<_, Option<String>>(8)?,
                row.get::<_, Option<String>>(9)?,
            ))
        })
        .map_err(|e| map_sqlite_err(e, "query diagnostics sessions"))?;

    let mut out = Vec::new();
    for r in rows {
        let (h, hp, sid, epoch, owner_att, exp_s, exp_ms, stopped, stopped_reason, stopped_at) =
            r.map_err(|e| map_sqlite_err(e, "read diagnostics session"))?;
        let sr = SessionRef {
            harness: h,
            host_profile: hp,
            session_id: sid,
        };
        if let Some(sf) = session_filter
            && sf != &sr
        {
            continue;
        }
        if let Some(hf) = harness_filter
            && sr.harness != hf
        {
            continue;
        }

        let owner_lease_expired = owner_att.is_some() && exp_ms.is_some_and(|ms| ms <= now_ms);
        let effective_owner = if owner_lease_expired {
            None
        } else {
            owner_att.clone()
        };

        let active_attachments = read_active_attachments(
            conn,
            &sr,
            effective_owner.as_deref(),
            consumer_filter,
            allowed_consumers,
            now_ms,
        )?;

        let in_flight_attempt = read_attempts_for_session(
            conn,
            &sr,
            &["claimed", "dispatching", "admitted"],
            consumer_filter,
            allowed_consumers,
            exclude_session_pinned,
            1,
        )?
        .into_iter()
        .next();

        let interrupted_attempts = read_attempts_for_session(
            conn,
            &sr,
            &["interrupted"],
            consumer_filter,
            allowed_consumers,
            exclude_session_pinned,
            20,
        )?;

        let last_confirmation = read_last_confirmation(
            conn,
            &sr,
            consumer_filter,
            allowed_consumers,
            exclude_session_pinned,
        )?;

        let detached_launch = if schema_version >= 5 && !exclude_session_pinned {
            read_latest_detached_launch(conn, &sr, consumer_filter, allowed_consumers, now_ms)?
        } else {
            None
        };

        if consumer_filter.is_some() || allowed_consumers.is_some() {
            let matches_att = active_attachments
                .iter()
                .any(|a| !a.consumer_baselines.is_empty());
            let matches_attempt = {
                let mut stmt = conn
                    .prepare(
                        "SELECT DISTINCT consumer_id FROM wake_attempts \
                         WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3",
                    )
                    .map_err(|e| map_sqlite_err(e, "prepare session consumer attempts"))?;
                let rows = stmt
                    .query_map(
                        params![&sr.harness, &sr.host_profile, &sr.session_id],
                        |row| row.get::<_, String>(0),
                    )
                    .map_err(|e| map_sqlite_err(e, "query session consumer attempts"))?;
                let mut found = false;
                for row in rows {
                    let cid =
                        row.map_err(|e| map_sqlite_err(e, "read session consumer attempt"))?;
                    if consumer_visible(&cid, consumer_filter, allowed_consumers) {
                        found = true;
                        break;
                    }
                }
                found
            };
            if !matches_att && !matches_attempt && detached_launch.is_none() {
                continue;
            }
        }

        out.push(SessionDiagnostic {
            session_ref: sr,
            owner_epoch: epoch.max(0) as u64,
            owner_attachment_id: effective_owner,
            owner_lease_expires_at: if owner_lease_expired { None } else { exp_s },
            owner_lease_expired,
            session_stopped: stopped != 0,
            stopped_reason,
            stopped_at,
            active_attachments,
            in_flight_attempt,
            interrupted_attempts,
            last_confirmation,
            detached_launch,
        });
    }

    // Also include sessions that have detached launch records without a prior session_leases row.
    if schema_version >= 5 && !exclude_session_pinned {
        let mut seen: BTreeSet<(String, String, String)> = out
            .iter()
            .map(|s| {
                (
                    s.session_ref.harness.clone(),
                    s.session_ref.host_profile.clone(),
                    s.session_ref.session_id.clone(),
                )
            })
            .collect();
        let mut stmt = conn
            .prepare(
                "SELECT DISTINCT harness, host_profile, session_id \
                 FROM resume_detached_launches \
                 ORDER BY harness ASC, host_profile ASC, session_id ASC",
            )
            .map_err(|e| map_sqlite_err(e, "prepare detached-only diagnostics sessions"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(|e| map_sqlite_err(e, "query detached-only diagnostics sessions"))?;
        for r in rows {
            let (h, hp, sid) =
                r.map_err(|e| map_sqlite_err(e, "read detached-only diagnostics session"))?;
            if !seen.insert((h.clone(), hp.clone(), sid.clone())) {
                continue;
            }
            let sr = SessionRef {
                harness: h,
                host_profile: hp,
                session_id: sid,
            };
            if let Some(sf) = session_filter
                && sf != &sr
            {
                continue;
            }
            if let Some(hf) = harness_filter
                && sr.harness != hf
            {
                continue;
            }
            let Some(detached_launch) =
                read_latest_detached_launch(conn, &sr, consumer_filter, allowed_consumers, now_ms)?
            else {
                continue;
            };
            out.push(SessionDiagnostic {
                session_ref: sr,
                owner_epoch: 0,
                owner_attachment_id: None,
                owner_lease_expires_at: None,
                owner_lease_expired: false,
                session_stopped: false,
                stopped_reason: None,
                stopped_at: None,
                active_attachments: Vec::new(),
                in_flight_attempt: None,
                interrupted_attempts: Vec::new(),
                last_confirmation: None,
                detached_launch: Some(detached_launch),
            });
        }
    }

    Ok(out)
}

fn read_latest_detached_launch(
    conn: &Connection,
    sr: &SessionRef,
    consumer_filter: Option<&str>,
    allowed_consumers: Option<&[String]>,
    now_ms: i64,
) -> Result<Option<DetachedLaunchDiagnostic>> {
    #[allow(clippy::type_complexity)]
    let row: Option<(
        String,
        String,
        String,
        i64,
        String,
        String,
        String,
        String,
        i64,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<i32>,
        String,
        String,
        Option<String>,
    )> = conn
        .query_row(
            "SELECT launch_id, launcher_id, occurrence_id, delivery_id, consumer_id, surface_kind, \
                    state, attach_deadline_at, attach_deadline_at_ms, attached_attachment_id, \
                    error_code, reason, surface_exit_code, created_at, updated_at, finished_at \
             FROM resume_detached_launches \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
             ORDER BY created_at_unix_ms DESC LIMIT 1",
            params![&sr.harness, &sr.host_profile, &sr.session_id],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                    r.get(9)?,
                    r.get(10)?,
                    r.get(11)?,
                    r.get(12)?,
                    r.get(13)?,
                    r.get(14)?,
                    r.get(15)?,
                ))
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "read latest detached launch diagnostic"))?;

    let Some((
        launch_id,
        launcher_id,
        occurrence_id,
        delivery_id,
        consumer_id,
        surface_kind,
        mut state,
        attach_deadline_at,
        attach_deadline_at_ms,
        attached_attachment_id,
        mut error_code,
        mut reason,
        surface_exit_code,
        created_at,
        updated_at,
        finished_at,
    )) = row
    else {
        return Ok(None);
    };

    if !consumer_visible(&consumer_id, consumer_filter, allowed_consumers) {
        return Ok(None);
    }

    if matches!(state.as_str(), "spawning" | "awaiting_attach") && attach_deadline_at_ms <= now_ms {
        state = "timed_out".to_string();
        if error_code.is_none() {
            error_code = Some(ErrorCode::ServiceUnavailable.as_str().to_string());
        }
        if reason.is_none() {
            reason = Some("detached_attach_timed_out".to_string());
        }
    }

    Ok(Some(DetachedLaunchDiagnostic {
        launch_id,
        launcher_id,
        occurrence_id,
        delivery_id: delivery_id.max(0) as u64,
        surface_kind,
        state,
        attach_deadline_at,
        attached_attachment_id,
        error_code,
        reason,
        surface_exit_code,
        created_at,
        updated_at,
        finished_at,
    }))
}

fn read_active_attachments(
    conn: &Connection,
    sr: &SessionRef,
    effective_owner: Option<&str>,
    consumer_filter: Option<&str>,
    allowed_consumers: Option<&[String]>,
    now_ms: i64,
) -> Result<Vec<AttachmentDiagnostic>> {
    let mut stmt = conn
        .prepare(
            "SELECT attachment_id, binding_revision, surface_mode, surface_visibility, \
                    local_readiness, guard_reason, requires_reopen, lease_expires_at \
             FROM attachments \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
               AND state = 'active' AND lease_expires_at_ms > ?4 \
             ORDER BY created_at ASC, attachment_id ASC",
        )
        .map_err(|e| map_sqlite_err(e, "prepare diagnostics attachments"))?;
    let rows = stmt
        .query_map(
            params![&sr.harness, &sr.host_profile, &sr.session_id, now_ms],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, String>(7)?,
                ))
            },
        )
        .map_err(|e| map_sqlite_err(e, "query diagnostics attachments"))?;

    let mut out = Vec::new();
    for r in rows {
        let (att_id, rev, mode, vis_s, ready_s, guard_reason, req_reopen, exp_s) =
            r.map_err(|e| map_sqlite_err(e, "read diagnostics attachment"))?;
        let mut bstmt = conn
            .prepare(
                "SELECT consumer_id, wake_baseline_id FROM attachment_baselines WHERE attachment_id = ?1 ORDER BY consumer_id ASC",
            )
            .map_err(|e| map_sqlite_err(e, "prepare attachment baselines"))?;
        let brows = bstmt
            .query_map(params![&att_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .map_err(|e| map_sqlite_err(e, "query attachment baselines"))?;
        let mut baselines = BTreeMap::new();
        for br in brows {
            let (cid, base) = br.map_err(|e| map_sqlite_err(e, "read baseline"))?;
            if consumer_visible(&cid, consumer_filter, allowed_consumers) {
                baselines.insert(cid, base.max(0) as u64);
            }
        }
        let role = if effective_owner == Some(att_id.as_str()) {
            SessionLeaseRole::Owner
        } else {
            SessionLeaseRole::Standby
        };
        out.push(AttachmentDiagnostic {
            attachment_id: att_id,
            binding_revision: rev.max(1) as u64,
            role,
            surface_mode: mode,
            surface_visibility: SurfaceVisibility::from_str(&vis_s)?,
            local_readiness: LocalReadiness::from_str(&ready_s)?,
            guard_reason,
            requires_reopen: req_reopen != 0,
            lease_expires_at: exp_s,
            consumer_baselines: baselines,
        });
    }
    Ok(out)
}

fn read_attempt_delivery_ids_conn(conn: &Connection, attempt_id: &str) -> Result<Vec<u64>> {
    let mut stmt = conn
        .prepare(
            "SELECT delivery_id FROM wake_attempt_deliveries WHERE attempt_id = ?1 ORDER BY delivery_id ASC",
        )
        .map_err(|e| map_sqlite_err(e, "prepare diag attempt deliveries"))?;
    let rows = stmt
        .query_map(params![attempt_id], |row| {
            Ok(row.get::<_, i64>(0)?.max(0) as u64)
        })
        .map_err(|e| map_sqlite_err(e, "query diag attempt deliveries"))?;
    let mut ids = Vec::new();
    for r in rows {
        ids.push(r.map_err(|e| map_sqlite_err(e, "read diag attempt delivery"))?);
    }
    Ok(ids)
}

#[allow(clippy::too_many_arguments)]
fn read_attempts_for_session(
    conn: &Connection,
    sr: &SessionRef,
    states: &[&str],
    consumer_filter: Option<&str>,
    allowed_consumers: Option<&[String]>,
    exclude_session_pinned: bool,
    limit: usize,
) -> Result<Vec<AttemptSummaryDiagnostic>> {
    let placeholders = states.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
    let sql = format!(
        "SELECT attempt_id, state, attachment_id, consumer_id, owner_epoch, created_at, dispatched_at, updated_at \
         FROM wake_attempts \
         WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 AND state IN ({}) \
         ORDER BY created_at DESC, attempt_id DESC",
        placeholders
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| map_sqlite_err(e, "prepare session attempts"))?;
    let mut sql_params: Vec<&dyn rusqlite::ToSql> =
        vec![&sr.harness, &sr.host_profile, &sr.session_id];
    for s in states {
        sql_params.push(s);
    }
    let rows = stmt
        .query_map(sql_params.as_slice(), |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, String>(7)?,
            ))
        })
        .map_err(|e| map_sqlite_err(e, "query session attempts"))?;
    let mut out = Vec::new();
    for r in rows {
        let (
            attempt_id,
            state_s,
            attachment_id,
            consumer_id,
            epoch,
            created_at,
            dispatched_at,
            updated_at,
        ) = r.map_err(|e| map_sqlite_err(e, "read session attempt"))?;
        if !consumer_visible(&consumer_id, consumer_filter, allowed_consumers) {
            continue;
        }
        let raw_ids = read_attempt_delivery_ids_conn(conn, &attempt_id)?;
        let had_ids = !raw_ids.is_empty();
        let delivery_ids = filter_visible_delivery_ids(conn, raw_ids, exclude_session_pinned)?;
        if exclude_session_pinned && had_ids && delivery_ids.is_empty() {
            continue;
        }
        out.push(AttemptSummaryDiagnostic {
            attempt_id,
            state: AttemptState::from_str(&state_s)?,
            attachment_id,
            consumer_id,
            owner_epoch: epoch.max(0) as u64,
            delivery_ids,
            created_at,
            dispatched_at,
            updated_at,
        });
        if out.len() >= limit {
            break;
        }
    }
    Ok(out)
}

fn read_last_confirmation(
    conn: &Connection,
    sr: &SessionRef,
    consumer_filter: Option<&str>,
    allowed_consumers: Option<&[String]>,
    exclude_session_pinned: bool,
) -> Result<Option<LastConfirmationDiagnostic>> {
    let mut stmt = conn
        .prepare(
            "SELECT attempt_id, consumer_id, attachment_id, observed_evidence, confirmed_at, turn_outcome \
             FROM wake_attempts \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
               AND state = 'confirmed' AND confirmed_at IS NOT NULL AND observed_evidence IS NOT NULL \
             ORDER BY confirmed_at DESC, attempt_id DESC",
        )
        .map_err(|e| map_sqlite_err(e, "prepare last confirmation"))?;
    let rows = stmt
        .query_map(
            params![&sr.harness, &sr.host_profile, &sr.session_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, Option<String>>(5)?,
                ))
            },
        )
        .map_err(|e| map_sqlite_err(e, "query last confirmation"))?;

    for row in rows {
        let (attempt_id, consumer_id, attachment_id, ev_s, confirmed_at, outcome_s) =
            row.map_err(|e| map_sqlite_err(e, "read last confirmation"))?;
        if !consumer_visible(&consumer_id, consumer_filter, allowed_consumers) {
            continue;
        }
        let raw_ids = read_attempt_delivery_ids_conn(conn, &attempt_id)?;
        let had_ids = !raw_ids.is_empty();
        let delivery_ids = filter_visible_delivery_ids(conn, raw_ids, exclude_session_pinned)?;
        if exclude_session_pinned && had_ids && delivery_ids.is_empty() {
            continue;
        }
        let turn_outcome = match outcome_s {
            Some(s) => Some(TurnOutcome::from_str(&s)?),
            None => None,
        };
        return Ok(Some(LastConfirmationDiagnostic {
            attempt_id,
            consumer_id,
            attachment_id,
            delivery_ids,
            observed_evidence: ObservedEvidence::from_str(&ev_s)?,
            confirmed_at,
            turn_outcome,
        }));
    }
    Ok(None)
}

fn read_pending_work(
    conn: &Connection,
    consumer_filter: Option<&str>,
    session_filter: Option<&SessionRef>,
    caller: &CallerContext,
) -> Result<Vec<PendingWorkDiagnostic>> {
    let mut consumers = BTreeSet::new();
    if let Some(c) = consumer_filter {
        consumers.insert(c.to_string());
    } else {
        let mut stmt = conn
            .prepare("SELECT consumer_id FROM consumer_cursors ORDER BY consumer_id ASC")
            .map_err(|e| map_sqlite_err(e, "prepare consumer list"))?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| map_sqlite_err(e, "query consumer list"))?;
        for r in rows {
            let cid = r.map_err(|e| map_sqlite_err(e, "read consumer_id"))?;
            if let CallerContext::BoundAdapter {
                allowed_consumers: Some(allowed),
                ..
            } = caller
                && !allowed.iter().any(|a| a == &cid)
            {
                continue;
            }
            consumers.insert(cid);
        }
    }

    let mut out = Vec::new();
    for cid in consumers {
        let cursor: i64 = conn
            .query_row(
                "SELECT high_water_delivery_id FROM consumer_cursors WHERE consumer_id = ?1",
                params![&cid],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "diag cursor"))?
            .unwrap_or(0);

        let mut stmt = conn
            .prepare(
                "SELECT delivery_id, wake_status, target_kind, pinned_harness, pinned_host_profile, pinned_session_id \
                 FROM deliveries WHERE consumer_id = ?1 AND acked_at IS NULL ORDER BY delivery_id ASC",
            )
            .map_err(|e| map_sqlite_err(e, "prepare diag unread deliveries"))?;
        let rows = stmt
            .query_map(params![&cid], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                ))
            })
            .map_err(|e| map_sqlite_err(e, "query diag unread deliveries"))?;

        let mut diag = PendingWorkDiagnostic {
            consumer_id: cid,
            cursor: cursor.max(0) as u64,
            unread_count: 0,
            pending_wake_count: 0,
            pending_delivery_ids: Vec::new(),
            claimed_count: 0,
            dispatching_count: 0,
            admitted_count: 0,
            interrupted_count: 0,
            suppressed_unconfirmed_count: 0,
            confirmed_count: 0,
            failed_terminal_count: 0,
        };

        for r in rows {
            let (id, ws, tk, ph, php, psid) =
                r.map_err(|e| map_sqlite_err(e, "read diag delivery"))?;
            if tk == "session" {
                if matches!(
                    caller,
                    CallerContext::BoundAgent {
                        session_ref: None,
                        ..
                    } | CallerContext::BoundAdapter {
                        session_ref: None,
                        ..
                    }
                ) {
                    continue;
                }
                if let Some(sf) = session_filter
                    && (ph.as_deref() != Some(sf.harness.as_str())
                        || php.as_deref() != Some(sf.host_profile.as_str())
                        || psid.as_deref() != Some(sf.session_id.as_str()))
                {
                    continue;
                }
            }
            diag.unread_count += 1;
            match ws.as_str() {
                "pending" => {
                    diag.pending_wake_count += 1;
                    diag.pending_delivery_ids.push(id.max(0) as u64);
                }
                "claimed" => diag.claimed_count += 1,
                "dispatching" => diag.dispatching_count += 1,
                "admitted" => diag.admitted_count += 1,
                "interrupted" => diag.interrupted_count += 1,
                "suppressed_unconfirmed" => diag.suppressed_unconfirmed_count += 1,
                "confirmed" => diag.confirmed_count += 1,
                "failed_terminal" => diag.failed_terminal_count += 1,
                _ => {}
            }
        }
        out.push(diag);
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn read_suppressed_attempts(
    conn: &Connection,
    consumer_filter: Option<&str>,
    allowed_consumers: Option<&[String]>,
    session_filter: Option<&SessionRef>,
    harness_filter: Option<&str>,
    exclude_session_pinned: bool,
    limit: usize,
) -> Result<Vec<SuppressedAttemptDiagnostic>> {
    let mut clauses: Vec<String> = Vec::new();
    let mut param_values: Vec<rusqlite::types::Value> = Vec::new();

    if let Some(cf) = consumer_filter {
        clauses.push("consumer_id = ?".to_string());
        param_values.push(rusqlite::types::Value::Text(cf.to_string()));
    }
    if let Some(allowed) = allowed_consumers {
        if allowed.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = allowed.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
        clauses.push(format!("consumer_id IN ({})", placeholders));
        for a in allowed {
            param_values.push(rusqlite::types::Value::Text(a.clone()));
        }
    }
    if let Some(sf) = session_filter {
        clauses.push("harness = ? AND host_profile = ? AND session_id = ?".to_string());
        param_values.push(rusqlite::types::Value::Text(sf.harness.clone()));
        param_values.push(rusqlite::types::Value::Text(sf.host_profile.clone()));
        param_values.push(rusqlite::types::Value::Text(sf.session_id.clone()));
    }
    if let Some(hf) = harness_filter {
        clauses.push("harness = ?".to_string());
        param_values.push(rusqlite::types::Value::Text(hf.to_string()));
    }

    let where_sql = if clauses.is_empty() {
        String::new()
    } else {
        format!("WHERE {} ", clauses.join(" AND "))
    };
    let sql = if exclude_session_pinned {
        format!(
            "SELECT recorded_at, consumer_id, harness, host_profile, session_id, attachment_id, \
                    attempt_id, outcome, error_code, reason, delivery_ids_json, repeat_count \
             FROM wake_suppressions \
             {}ORDER BY recorded_at_ms DESC, suppression_id DESC",
            where_sql
        )
    } else {
        param_values.push(rusqlite::types::Value::Integer(limit as i64));
        format!(
            "SELECT recorded_at, consumer_id, harness, host_profile, session_id, attachment_id, \
                    attempt_id, outcome, error_code, reason, delivery_ids_json, repeat_count \
             FROM wake_suppressions \
             {}ORDER BY recorded_at_ms DESC, suppression_id DESC LIMIT ?",
            where_sql
        )
    };

    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| map_sqlite_err(e, "prepare wake_suppressions"))?;
    let rows = stmt
        .query_map(rusqlite::params_from_iter(param_values.iter()), |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, Option<String>>(8)?,
                row.get::<_, String>(9)?,
                row.get::<_, String>(10)?,
                row.get::<_, i64>(11)?,
            ))
        })
        .map_err(|e| map_sqlite_err(e, "query wake_suppressions"))?;

    let mut out = Vec::new();
    for r in rows {
        let (
            recorded_at,
            consumer_id,
            h,
            hp,
            sid,
            attachment_id,
            attempt_id,
            outcome,
            error_code,
            reason,
            ids_json,
            repeat_count,
        ) = r.map_err(|e| map_sqlite_err(e, "read wake_suppression"))?;
        let sr = SessionRef {
            harness: h,
            host_profile: hp,
            session_id: sid,
        };
        let raw_ids: Vec<u64> = serde_json::from_str(&ids_json).unwrap_or_default();
        let had_ids = !raw_ids.is_empty();
        let delivery_ids = filter_visible_delivery_ids(conn, raw_ids, exclude_session_pinned)?;
        if exclude_session_pinned && had_ids && delivery_ids.is_empty() {
            continue;
        }
        out.push(SuppressedAttemptDiagnostic {
            recorded_at,
            consumer_id,
            session_ref: sr,
            attachment_id,
            attempt_id,
            outcome,
            error_code,
            reason,
            delivery_ids,
            repeat_count: repeat_count.max(1) as u64,
        });
        if out.len() >= limit {
            break;
        }
    }
    Ok(out)
}
