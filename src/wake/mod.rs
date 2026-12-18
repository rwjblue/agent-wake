mod diagnostics;
mod dispatch;
mod leases;

pub use diagnostics::{DiagnosticsQuery, wake_diagnostics};
pub(crate) use dispatch::wake_verify_dispatching_guards;
pub use dispatch::{
    wake_claim, wake_confirm, wake_defer, wake_mark_dispatching, wake_recover, wake_release_unsent,
    wake_report, wake_turn_settled,
};
pub use leases::{
    create_resume_handoff, session_attach, session_clear_stop, session_detach, session_heartbeat,
    session_rebind, session_stop,
};

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::str::FromStr;

use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    AttemptState, Capabilities, LocalReadiness, SCHEMA_VERSION, SessionRef, SurfaceVisibility,
    WakeStatus,
};
use crate::paths::{FileLockGuard, ProfilePaths, path_exists_checked};
use crate::store::{
    StoreMeta, format_utc_rfc3339_ms, map_sqlite_err, migrate_store_under_exclusive_lock,
    open_existing_rw_checked, truncate_to_millis,
};
use crate::validate::sanitize_for_display;

#[derive(Debug, Clone)]
pub(crate) struct AttachmentRow {
    pub attachment_id: String,
    pub session_ref: SessionRef,
    pub binding_revision: u64,
    pub surface_mode: String,
    pub surface_visibility: SurfaceVisibility,
    pub capabilities: Capabilities,
    pub local_readiness: LocalReadiness,
    pub guard_reason: Option<String>,
    pub requires_reopen: bool,
    pub state: String,
}

/// Ensures an existing profile store exists, matches `expected_store_incarnation_id`, and is
/// opened read-write at schema v3 under a single shared `migrate.lock` cycle on the common path.
/// Verifies incarnation before running any migration so a mismatched call never mutates a v1/v2 store.
pub(crate) fn open_existing_v3_rw(
    paths: &ProfilePaths,
    expected_store_incarnation_id: &str,
) -> Result<(FileLockGuard, Connection, StoreMeta)> {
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
            "actual_store_incarnation_id": serde_json::Value::Null,
        })));
    }
    {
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
        if meta.schema_version >= SCHEMA_VERSION {
            return Ok((shared, conn, meta));
        }
    }
    migrate_store_under_exclusive_lock(paths)?;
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
    Ok((shared, conn, meta))
}

#[derive(Debug, Clone)]
pub(crate) struct LeaseRow {
    pub owner_epoch: u64,
    pub owner_attachment_id: Option<String>,
    pub session_stopped: bool,
    pub stopped_reason: Option<String>,
}

pub(crate) fn verify_store_incarnation(tx: &Transaction<'_>, expected: &str) -> Result<String> {
    let actual: String = tx
        .query_row(
            "SELECT store_incarnation_id FROM store_meta WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "read store_incarnation_id"))?;
    if actual != expected {
        return Err(ApiError::new(
            ErrorCode::StoreIdentityMismatch,
            format!(
                "Expected store incarnation '{}' does not match active store '{}'. Re-snapshot and rebaseline before mutating.",
                sanitize_for_display(expected),
                sanitize_for_display(&actual),
            ),
        )
        .with_details(serde_json::json!({
            "expected_store_incarnation_id": expected,
            "actual_store_incarnation_id": actual,
        })));
    }
    Ok(actual)
}

pub(crate) fn load_lease(tx: &Transaction<'_>, sr: &SessionRef) -> Result<Option<LeaseRow>> {
    tx.query_row(
        "SELECT owner_epoch, owner_attachment_id, session_stopped, stopped_reason \
         FROM session_leases \
         WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3",
        params![&sr.harness, &sr.host_profile, &sr.session_id],
        |row| {
            let epoch: i64 = row.get(0)?;
            let stopped: i64 = row.get(2)?;
            Ok(LeaseRow {
                owner_epoch: epoch.max(0) as u64,
                owner_attachment_id: row.get(1)?,
                session_stopped: stopped != 0,
                stopped_reason: row.get(3)?,
            })
        },
    )
    .optional()
    .map_err(|e| map_sqlite_err(e, "load session lease"))
}

pub(crate) fn load_attachment(
    tx: &Transaction<'_>,
    attachment_id: &str,
) -> Result<Option<AttachmentRow>> {
    #[allow(clippy::type_complexity)]
    let raw: Option<(
        String,
        String,
        String,
        String,
        i64,
        String,
        String,
        String,
        String,
        Option<String>,
        i64,
        String,
    )> = tx
        .query_row(
            "SELECT attachment_id, harness, host_profile, session_id, binding_revision, \
                    surface_mode, surface_visibility, capabilities_json, local_readiness, guard_reason, \
                    requires_reopen, state \
             FROM attachments WHERE attachment_id = ?1",
            params![attachment_id],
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
                ))
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "load attachment"))?;

    let Some(r) = raw else {
        return Ok(None);
    };
    let capabilities: Capabilities = serde_json::from_str(&r.7).map_err(|_| {
        ApiError::new(
            ErrorCode::CorruptStore,
            "Corrupt capabilities_json in attachments table.",
        )
    })?;
    Ok(Some(AttachmentRow {
        attachment_id: r.0,
        session_ref: SessionRef {
            harness: r.1,
            host_profile: r.2,
            session_id: r.3,
        },
        binding_revision: r.4.max(1) as u64,
        surface_mode: r.5,
        surface_visibility: SurfaceVisibility::from_str(&r.6)?,
        capabilities,
        local_readiness: LocalReadiness::from_str(&r.8)?,
        guard_reason: r.9,
        requires_reopen: r.10 != 0,
        state: r.11,
    }))
}

pub(crate) fn load_attempt_delivery_ids(
    tx: &Transaction<'_>,
    attempt_id: &str,
) -> Result<Vec<u64>> {
    let mut stmt = tx
        .prepare(
            "SELECT delivery_id FROM wake_attempt_deliveries WHERE attempt_id = ?1 ORDER BY delivery_id ASC",
        )
        .map_err(|e| map_sqlite_err(e, "prepare attempt deliveries"))?;
    let rows = stmt
        .query_map(params![attempt_id], |row| {
            let id: i64 = row.get(0)?;
            Ok(id.max(0) as u64)
        })
        .map_err(|e| map_sqlite_err(e, "query attempt deliveries"))?;
    let mut ids = Vec::new();
    for r in rows {
        ids.push(r.map_err(|e| map_sqlite_err(e, "read attempt delivery"))?);
    }
    Ok(ids)
}

pub(crate) fn consume_wake_retry_exemptions(
    tx: &Transaction<'_>,
    delivery_ids: &[u64],
) -> Result<()> {
    for &id in delivery_ids {
        tx.execute(
            "DELETE FROM wake_retry_exemptions WHERE delivery_id = ?1",
            params![id as i64],
        )
        .map_err(|e| map_sqlite_err(e, "consume wake_retry_exemption"))?;
    }
    Ok(())
}

pub(crate) fn set_deliveries_wake_status(
    tx: &Transaction<'_>,
    delivery_ids: &[u64],
    status: WakeStatus,
) -> Result<()> {
    let status_s = status.as_str();
    for &id in delivery_ids {
        tx.execute(
            "UPDATE deliveries SET wake_status = ?1 WHERE delivery_id = ?2",
            params![status_s, id as i64],
        )
        .map_err(|e| map_sqlite_err(e, "update delivery wake_status"))?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_suppression(
    tx: &Transaction<'_>,
    now: DateTime<Utc>,
    consumer_id: &str,
    sr: &SessionRef,
    attachment_id: Option<&str>,
    attempt_id: Option<&str>,
    outcome: &str,
    error_code: Option<&str>,
    reason: &str,
    delivery_ids: &[u64],
) -> Result<()> {
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let now_ms = now.timestamp_millis();
    let ids_json = serde_json::to_string(delivery_ids).unwrap_or_else(|_| "[]".to_string());
    tx.execute(
        "INSERT INTO wake_suppressions \
         (recorded_at, recorded_at_ms, consumer_id, harness, host_profile, session_id, attachment_id, attempt_id, outcome, error_code, reason, delivery_ids_json, repeat_count) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 1) \
         ON CONFLICT(harness, host_profile, session_id, consumer_id, outcome, reason) \
         DO UPDATE SET \
           recorded_at = excluded.recorded_at, \
           recorded_at_ms = excluded.recorded_at_ms, \
           attachment_id = excluded.attachment_id, \
           attempt_id = excluded.attempt_id, \
           error_code = excluded.error_code, \
           delivery_ids_json = excluded.delivery_ids_json, \
           repeat_count = wake_suppressions.repeat_count + 1",
        params![
            &now_s,
            now_ms,
            consumer_id,
            &sr.harness,
            &sr.host_profile,
            &sr.session_id,
            attachment_id,
            attempt_id,
            outcome,
            error_code,
            reason,
            &ids_json,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "upsert wake_suppression"))?;
    Ok(())
}

/// Counts visible unread deliveries for `(consumer_id, session_ref)`.
pub(crate) fn count_visible_unread(
    tx: &Transaction<'_>,
    consumer_id: &str,
    sr: &SessionRef,
    after_cursor: Option<u64>,
) -> Result<u64> {
    let after = after_cursor.unwrap_or(0) as i64;
    let count: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM deliveries \
             WHERE consumer_id = ?1 AND acked_at IS NULL AND delivery_id > ?2 \
               AND (target_kind = 'consumer' OR (target_kind = 'session' AND pinned_harness = ?3 AND pinned_host_profile = ?4 AND pinned_session_id = ?5))",
            params![consumer_id, after, &sr.harness, &sr.host_profile, &sr.session_id],
            |row| row.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "count visible unread"))?;
    Ok(count.max(0) as u64)
}

pub(crate) fn consumer_cursor(tx: &Transaction<'_>, consumer_id: &str) -> Result<u64> {
    let cur: i64 = tx
        .query_row(
            "SELECT high_water_delivery_id FROM consumer_cursors WHERE consumer_id = ?1",
            params![consumer_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "read consumer cursor"))?
        .unwrap_or(0);
    Ok(cur.max(0) as u64)
}

/// Deterministically reconciles expired attachment leases, session owner leases, and claimed TTLs
/// at `now` inside a write transaction (`docs/protocol.md` §5.4).
pub(crate) fn sweep_expired_tx(tx: &Transaction<'_>, now: DateTime<Utc>) -> Result<()> {
    let now = truncate_to_millis(now);
    let now_ms = now.timestamp_millis();
    let now_s = format_utc_rfc3339_ms(now);

    // 1. Expire active attachments whose lease_expires_at_ms <= now_ms.
    let expired_attachments: Vec<(String, String, String, String)> = {
        let mut stmt = tx
            .prepare(
                "SELECT attachment_id, harness, host_profile, session_id \
                 FROM attachments \
                 WHERE state = 'active' AND lease_expires_at_ms <= ?1",
            )
            .map_err(|e| map_sqlite_err(e, "prepare expired attachments"))?;
        let rows = stmt
            .query_map(params![now_ms], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .map_err(|e| map_sqlite_err(e, "query expired attachments"))?;
        let mut list = Vec::new();
        for r in rows {
            list.push(r.map_err(|e| map_sqlite_err(e, "read expired attachment"))?);
        }
        list
    };

    for (att_id, harness, host_profile, session_id) in &expired_attachments {
        tx.execute(
            "UPDATE attachments SET state = 'expired', updated_at = ?1 WHERE attachment_id = ?2",
            params![&now_s, att_id],
        )
        .map_err(|e| map_sqlite_err(e, "mark attachment expired"))?;

        tx.execute(
            "UPDATE session_leases \
             SET owner_attachment_id = NULL, owner_lease_expires_at = NULL, owner_lease_expires_at_ms = NULL, updated_at = ?1 \
             WHERE harness = ?2 AND host_profile = ?3 AND session_id = ?4 AND owner_attachment_id = ?5",
            params![&now_s, harness, host_profile, session_id, att_id],
        )
        .map_err(|e| map_sqlite_err(e, "clear expired owner lease"))?;

        reconcile_attempts_for_lost_attachment(tx, now, att_id, "owner_lease_expired")?;
    }

    // 2. Also clear any session_leases whose owner_lease_expires_at_ms <= now_ms (e.g. launcher leases).
    let expired_leases: Vec<(String, String, String, String)> = {
        let mut stmt = tx
            .prepare(
                "SELECT owner_attachment_id, harness, host_profile, session_id \
                 FROM session_leases \
                 WHERE owner_attachment_id IS NOT NULL AND owner_lease_expires_at_ms IS NOT NULL AND owner_lease_expires_at_ms <= ?1",
            )
            .map_err(|e| map_sqlite_err(e, "prepare expired session leases"))?;
        let rows = stmt
            .query_map(params![now_ms], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .map_err(|e| map_sqlite_err(e, "query expired session leases"))?;
        let mut list = Vec::new();
        for r in rows {
            list.push(r.map_err(|e| map_sqlite_err(e, "read expired session lease"))?);
        }
        list
    };

    for (owner_id, harness, host_profile, session_id) in &expired_leases {
        tx.execute(
            "UPDATE session_leases \
             SET owner_attachment_id = NULL, owner_lease_expires_at = NULL, owner_lease_expires_at_ms = NULL, updated_at = ?1 \
             WHERE harness = ?2 AND host_profile = ?3 AND session_id = ?4 AND owner_attachment_id = ?5",
            params![&now_s, harness, host_profile, session_id, owner_id],
        )
        .map_err(|e| map_sqlite_err(e, "clear expired session lease"))?;
        reconcile_attempts_for_lost_attachment(tx, now, owner_id, "owner_lease_expired")?;
    }

    // 3. Expire unclaimed-to-dispatch attempts whose claim_expires_at_ms <= now_ms (known unsent -> deferred).
    let expired_claims: Vec<(String, String, String, String, String, String)> = {
        let mut stmt = tx
            .prepare(
                "SELECT attempt_id, consumer_id, harness, host_profile, session_id, attachment_id \
                 FROM wake_attempts \
                 WHERE state = 'claimed' AND claim_expires_at_ms IS NOT NULL AND claim_expires_at_ms <= ?1",
            )
            .map_err(|e| map_sqlite_err(e, "prepare expired claims"))?;
        let rows = stmt
            .query_map(params![now_ms], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            })
            .map_err(|e| map_sqlite_err(e, "query expired claims"))?;
        let mut list = Vec::new();
        for r in rows {
            list.push(r.map_err(|e| map_sqlite_err(e, "read expired claim"))?);
        }
        list
    };

    for (attempt_id, consumer_id, harness, host_profile, session_id, att_id) in expired_claims {
        let ids = load_attempt_delivery_ids(tx, &attempt_id)?;
        tx.execute(
            "UPDATE wake_attempts SET state = 'deferred', reason = 'claim_ttl_expired', settled_at = ?1, updated_at = ?1 \
             WHERE attempt_id = ?2 AND state = 'claimed'",
            params![&now_s, &attempt_id],
        )
        .map_err(|e| map_sqlite_err(e, "defer expired claim"))?;
        set_deliveries_wake_status(tx, &ids, WakeStatus::Pending)?;
        let sr = SessionRef {
            harness,
            host_profile,
            session_id,
        };
        record_suppression(
            tx,
            now,
            &consumer_id,
            &sr,
            Some(&att_id),
            Some(&attempt_id),
            "deferred",
            None,
            "claim_ttl_expired",
            &ids,
        )?;
    }

    // 4. Timeout `dispatching` or `admitted` attempts whose service-side confirmation deadline
    //    elapsed even while their owning attachment stayed alive (`docs/protocol.md` §5.4):
    //    - `dispatching` -> `interrupted` + deliveries `interrupted` (fails closed per D4)
    //    - `admitted` -> `unconfirmed` + deliveries `suppressed_unconfirmed` (never replays; unblocks newer work)
    #[allow(clippy::type_complexity)]
    let timed_out_attempts: Vec<(String, String, String, String, String, String, String)> = {
        let mut stmt = tx
            .prepare(
                "SELECT attempt_id, state, consumer_id, harness, host_profile, session_id, attachment_id \
                 FROM wake_attempts \
                 WHERE state IN ('dispatching', 'admitted') \
                   AND confirmation_deadline_at_ms IS NOT NULL \
                   AND confirmation_deadline_at_ms <= ?1",
            )
            .map_err(|e| map_sqlite_err(e, "prepare timed out wake attempts"))?;
        let rows = stmt
            .query_map(params![now_ms], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                ))
            })
            .map_err(|e| map_sqlite_err(e, "query timed out wake attempts"))?;
        let mut list = Vec::new();
        for r in rows {
            list.push(r.map_err(|e| map_sqlite_err(e, "read timed out wake attempt"))?);
        }
        list
    };

    for (attempt_id, state_s, consumer_id, harness, host_profile, session_id, att_id) in
        timed_out_attempts
    {
        let ids = load_attempt_delivery_ids(tx, &attempt_id)?;
        let sr = SessionRef {
            harness,
            host_profile,
            session_id,
        };
        if state_s == "dispatching" {
            tx.execute(
                "UPDATE wake_attempts \
                 SET state = 'interrupted', reason = 'dispatch_timeout', \
                     confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     settled_at = ?1, updated_at = ?1 \
                 WHERE attempt_id = ?2 AND state = 'dispatching'",
                params![&now_s, &attempt_id],
            )
            .map_err(|e| map_sqlite_err(e, "interrupt timed out dispatching attempt"))?;
            consume_wake_retry_exemptions(tx, &ids)?;
            set_deliveries_wake_status(tx, &ids, WakeStatus::Interrupted)?;
            record_suppression(
                tx,
                now,
                &consumer_id,
                &sr,
                Some(&att_id),
                Some(&attempt_id),
                "interrupted",
                Some(ErrorCode::WakeInterruptedRecoveryRequired.as_str()),
                "dispatch_timeout",
                &ids,
            )?;
        } else {
            tx.execute(
                "UPDATE wake_attempts \
                 SET state = 'unconfirmed', reason = 'confirmation_timeout', \
                     confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     settled_at = ?1, updated_at = ?1 \
                 WHERE attempt_id = ?2 AND state = 'admitted'",
                params![&now_s, &attempt_id],
            )
            .map_err(|e| map_sqlite_err(e, "unconfirm timed out admitted attempt"))?;
            consume_wake_retry_exemptions(tx, &ids)?;
            set_deliveries_wake_status(tx, &ids, WakeStatus::SuppressedUnconfirmed)?;
            record_suppression(
                tx,
                now,
                &consumer_id,
                &sr,
                Some(&att_id),
                Some(&attempt_id),
                "unconfirmed",
                None,
                "confirmation_timeout",
                &ids,
            )?;
        }
    }

    // 5. Expire detached interactive resume launches whose attach_deadline_at_ms <= now_ms.
    // Leaves the triggering delivery `pending` and unread (never `interrupted`) while releasing
    // the per-session in-flight lock and recording a clear diagnostic suppression.
    let expired_detached: Vec<(String, i64, String, String, String, String)> = {
        let mut stmt = tx
            .prepare(
                "SELECT launch_id, delivery_id, consumer_id, harness, host_profile, session_id \
                 FROM resume_detached_launches \
                 WHERE state IN ('spawning', 'awaiting_attach') AND attach_deadline_at_ms <= ?1",
            )
            .map_err(|e| map_sqlite_err(e, "prepare expired detached launches"))?;
        let rows = stmt
            .query_map(params![now_ms], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            })
            .map_err(|e| map_sqlite_err(e, "query expired detached launches"))?;
        let mut list = Vec::new();
        for r in rows {
            list.push(r.map_err(|e| map_sqlite_err(e, "read expired detached launch"))?);
        }
        list
    };

    for (launch_id, delivery_id, consumer_id, harness, host_profile, session_id) in expired_detached
    {
        let updated = tx
            .execute(
                "UPDATE resume_detached_launches \
                 SET state = 'timed_out', error_code = ?1, reason = 'detached_attach_timed_out', \
                     updated_at = ?2, finished_at = ?2 \
                 WHERE launch_id = ?3 AND state IN ('spawning', 'awaiting_attach')",
                params![ErrorCode::ServiceUnavailable.as_str(), &now_s, &launch_id],
            )
            .map_err(|e| map_sqlite_err(e, "timeout detached launch"))?;
        if updated > 0 {
            tx.execute(
                "UPDATE resume_launch_log \
                 SET outcome = 'detached_attach_timed_out', finished_at = ?1 \
                 WHERE launch_id = ?2",
                params![&now_s, &launch_id],
            )
            .map_err(|e| map_sqlite_err(e, "update detached launch log on timeout"))?;
            let sr = SessionRef {
                harness,
                host_profile,
                session_id,
            };
            record_suppression(
                tx,
                now,
                &consumer_id,
                &sr,
                None,
                None,
                "timed_out",
                Some(ErrorCode::ServiceUnavailable.as_str()),
                "detached_attach_timed_out",
                &[delivery_id.max(0) as u64],
            )?;
        }
    }

    Ok(())
}

/// Reconciles active/unsettled attempts when their owning attachment detaches or expires:
/// - `claimed` (known unsent) -> `deferred`, deliveries -> `pending`
/// - `dispatching` / `admitted` (uncertain) -> `interrupted`, deliveries -> `interrupted`
/// - `confirmed` with NULL `turn_outcome` -> stays `confirmed`, `turn_outcome = 'unknown'`
pub(crate) fn reconcile_attempts_for_lost_attachment(
    tx: &Transaction<'_>,
    now: DateTime<Utc>,
    attachment_id: &str,
    reason: &str,
) -> Result<()> {
    reconcile_attempts_for_attachment_filtered(tx, now, attachment_id, reason, None)
}

/// On `session.rebind`, reconciles all in-flight attempts when `requires_reopen` is set, or
/// reconciles only attempts for removed consumers and re-anchors retained consumers' healthy
/// in-flight attempts to `new_rev`.
pub(crate) fn reconcile_attempts_for_rebind(
    tx: &Transaction<'_>,
    now: DateTime<Utc>,
    attachment_id: &str,
    kept_consumers: &[String],
    requires_reopen: bool,
    new_rev: u64,
) -> Result<()> {
    if requires_reopen {
        return reconcile_attempts_for_lost_attachment(tx, now, attachment_id, "session_rebound");
    }
    reconcile_attempts_for_attachment_filtered(
        tx,
        now,
        attachment_id,
        "session_rebound",
        Some(kept_consumers),
    )?;
    let now_s = format_utc_rfc3339_ms(now);
    tx.execute(
        "UPDATE wake_attempts SET binding_revision = ?1, updated_at = ?2 \
         WHERE attachment_id = ?3 \
           AND (state IN ('claimed', 'dispatching', 'admitted') OR (state = 'confirmed' AND turn_outcome IS NULL))",
        params![new_rev as i64, &now_s, attachment_id],
    )
    .map_err(|e| map_sqlite_err(e, "re-anchor retained consumer attempts on rebind"))?;
    Ok(())
}

fn reconcile_attempts_for_attachment_filtered(
    tx: &Transaction<'_>,
    now: DateTime<Utc>,
    attachment_id: &str,
    reason: &str,
    keep_consumers: Option<&[String]>,
) -> Result<()> {
    let now_s = format_utc_rfc3339_ms(now);
    let attempts: Vec<(String, String, String, String, String, String)> = {
        let mut stmt = tx
            .prepare(
                "SELECT attempt_id, state, consumer_id, harness, host_profile, session_id \
                 FROM wake_attempts \
                 WHERE attachment_id = ?1 AND (state IN ('claimed', 'dispatching', 'admitted') OR (state = 'confirmed' AND turn_outcome IS NULL))",
            )
            .map_err(|e| map_sqlite_err(e, "prepare lost attachment attempts"))?;
        let rows = stmt
            .query_map(params![attachment_id], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            })
            .map_err(|e| map_sqlite_err(e, "query lost attachment attempts"))?;
        let mut list = Vec::new();
        for r in rows {
            list.push(r.map_err(|e| map_sqlite_err(e, "read lost attachment attempt"))?);
        }
        list
    };

    for (attempt_id, state_s, consumer_id, harness, host_profile, session_id) in attempts {
        if let Some(kept) = keep_consumers
            && kept.iter().any(|c| c == &consumer_id)
        {
            continue;
        }
        let state = AttemptState::from_str(&state_s)?;
        let ids = load_attempt_delivery_ids(tx, &attempt_id)?;
        let sr = SessionRef {
            harness,
            host_profile,
            session_id,
        };
        match state {
            AttemptState::Claimed => {
                tx.execute(
                    "UPDATE wake_attempts SET state = 'deferred', reason = ?1, \
                     claim_expires_at = NULL, claim_expires_at_ms = NULL, \
                     confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     settled_at = ?2, updated_at = ?2 WHERE attempt_id = ?3",
                    params![reason, &now_s, &attempt_id],
                )
                .map_err(|e| map_sqlite_err(e, "defer lost claimed attempt"))?;
                set_deliveries_wake_status(tx, &ids, WakeStatus::Pending)?;
                record_suppression(
                    tx,
                    now,
                    &consumer_id,
                    &sr,
                    Some(attachment_id),
                    Some(&attempt_id),
                    "deferred",
                    None,
                    reason,
                    &ids,
                )?;
            }
            AttemptState::Dispatching | AttemptState::Admitted => {
                tx.execute(
                    "UPDATE wake_attempts SET state = 'interrupted', reason = ?1, \
                     confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     settled_at = ?2, updated_at = ?2 WHERE attempt_id = ?3",
                    params![reason, &now_s, &attempt_id],
                )
                .map_err(|e| map_sqlite_err(e, "interrupt lost dispatching/admitted attempt"))?;
                consume_wake_retry_exemptions(tx, &ids)?;
                set_deliveries_wake_status(tx, &ids, WakeStatus::Interrupted)?;
                record_suppression(
                    tx,
                    now,
                    &consumer_id,
                    &sr,
                    Some(attachment_id),
                    Some(&attempt_id),
                    "interrupted",
                    Some(ErrorCode::WakeInterruptedRecoveryRequired.as_str()),
                    reason,
                    &ids,
                )?;
            }
            AttemptState::Confirmed => {
                tx.execute(
                    "UPDATE wake_attempts SET turn_outcome = 'unknown', settled_at = ?1, updated_at = ?1 WHERE attempt_id = ?2 AND turn_outcome IS NULL",
                    params![&now_s, &attempt_id],
                )
                .map_err(|e| map_sqlite_err(e, "mark confirmed turn_outcome unknown"))?;
            }
            _ => {}
        }
    }
    Ok(())
}

/// Validates universal fencing on an attachment operation:
/// 1. `session_leases.owner_epoch == expected_owner_epoch` (else `stale_owner_epoch`)
/// 2. `attachment.state == "active"` and `attachment.binding_revision == expected_binding_revision`
///    (else `stale_binding_revision`)
pub(crate) fn verify_fenced_attachment(
    tx: &Transaction<'_>,
    attachment_id: &str,
    expected_binding_revision: u64,
    expected_owner_epoch: u64,
) -> Result<(AttachmentRow, LeaseRow)> {
    let att = load_attachment(tx, attachment_id)?.ok_or_else(|| {
        ApiError::new(
            ErrorCode::NotFound,
            format!(
                "Attachment '{}' not found.",
                sanitize_for_display(attachment_id)
            ),
        )
    })?;
    let lease = load_lease(tx, &att.session_ref)?.ok_or_else(|| {
        ApiError::new(
            ErrorCode::CorruptStore,
            "Missing session_leases row for existing attachment.",
        )
    })?;

    if lease.owner_epoch != expected_owner_epoch {
        return Err(ApiError::new(
            ErrorCode::StaleOwnerEpoch,
            format!(
                "Session owner_epoch {} is superseded by active owner_epoch {}.",
                expected_owner_epoch, lease.owner_epoch
            ),
        )
        .with_details(serde_json::json!({
            "expected_owner_epoch": expected_owner_epoch,
            "actual_owner_epoch": lease.owner_epoch,
        })));
    }

    if att.state != "active" || att.binding_revision != expected_binding_revision {
        return Err(ApiError::new(
            ErrorCode::StaleBindingRevision,
            format!(
                "Attachment '{}' binding_revision {} (state '{}') is stale; current revision is {}.",
                sanitize_for_display(attachment_id),
                expected_binding_revision,
                att.state,
                att.binding_revision,
            ),
        )
        .with_details(serde_json::json!({
            "expected_binding_revision": expected_binding_revision,
            "actual_binding_revision": att.binding_revision,
            "attachment_state": att.state,
        })));
    }

    Ok((att, lease))
}
