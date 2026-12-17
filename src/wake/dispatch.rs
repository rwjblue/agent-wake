use chrono::{DateTime, Duration, Utc};
use rusqlite::{OptionalExtension, Transaction, params};
use std::str::FromStr;

use crate::config::{CallerContext, ProfileConfig};
use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    AttemptState, LocalReadiness, ObservedEvidence, PROTOCOL_VERSION, RecoverDisposition,
    SessionRef, SurfaceVisibility, TurnOutcome, WakeClaimRequest, WakeClaimResponse,
    WakeConfirmRequest, WakeConfirmResponse, WakeDeferRequest, WakeDeferResponse,
    WakeMarkDispatchingRequest, WakeMarkDispatchingResponse, WakeRecoverRequest,
    WakeRecoverResponse, WakeReleaseUnsentRequest, WakeReleaseUnsentResponse, WakeReportOutcome,
    WakeReportRequest, WakeReportResponse, WakeStatus, WakeTurnSettledRequest,
    WakeTurnSettledResponse,
};
use crate::notice::render_static_notice;
use crate::paths::ProfilePaths;
use crate::store::{
    format_utc_rfc3339_ms, generate_prefixed_id, map_sqlite_err, open_existing_rw_checked,
    tighten_db_sidecar_perms, truncate_to_millis,
};
use crate::validate::{
    sanitize_for_display, validate_claim_ttl_seconds, validate_confirmation_threshold,
    validate_confirmation_timeout_seconds, validate_consumer_id, validate_opaque_id,
    validate_short_token, validate_store_incarnation_id,
};

use super::{
    AttachmentRow, LeaseRow, consume_wake_retry_exemptions, count_visible_unread,
    load_attempt_delivery_ids, load_lease, prepare_existing_v3_store, record_suppression,
    set_deliveries_wake_status, sweep_expired_tx, verify_fenced_attachment,
    verify_store_incarnation,
};

#[derive(Debug, Clone)]
struct AttemptRow {
    attempt_id: String,
    consumer_id: String,
    session_ref: SessionRef,
    attachment_id: String,
    binding_revision: u64,
    owner_epoch: u64,
    wake_nonce: String,
    state: AttemptState,
    turn_outcome: Option<TurnOutcome>,
}

fn load_attempt(tx: &Transaction<'_>, attempt_id: &str) -> Result<Option<AttemptRow>> {
    #[allow(clippy::type_complexity)]
    let row: Option<(
        String,
        String,
        String,
        String,
        String,
        String,
        i64,
        i64,
        String,
        String,
        Option<String>,
    )> = tx
        .query_row(
            "SELECT attempt_id, consumer_id, harness, host_profile, session_id, attachment_id, \
                    binding_revision, owner_epoch, wake_nonce, state, turn_outcome \
             FROM wake_attempts WHERE attempt_id = ?1",
            params![attempt_id],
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
                ))
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "load wake_attempt"))?;

    match row {
        None => Ok(None),
        Some((
            attempt_id,
            consumer_id,
            harness,
            host_profile,
            session_id,
            attachment_id,
            binding_revision,
            owner_epoch,
            wake_nonce,
            state_s,
            turn_outcome_s,
        )) => {
            let state = AttemptState::from_str(&state_s)?;
            let turn_outcome = match turn_outcome_s {
                Some(s) => Some(TurnOutcome::from_str(&s)?),
                None => None,
            };
            Ok(Some(AttemptRow {
                attempt_id,
                consumer_id,
                session_ref: SessionRef {
                    harness,
                    host_profile,
                    session_id,
                },
                attachment_id,
                binding_revision: binding_revision.max(1) as u64,
                owner_epoch: owner_epoch.max(0) as u64,
                wake_nonce,
                state,
                turn_outcome,
            }))
        }
    }
}

fn ensure_owner(att: &AttachmentRow, lease: &LeaseRow) -> Result<()> {
    if lease.owner_attachment_id.as_deref() != Some(att.attachment_id.as_str()) {
        return Err(ApiError::new(
            ErrorCode::LeaseHeldByOther,
            format!(
                "Attachment '{}' does not hold the active owner lease for session '{}/{}/{}'.",
                sanitize_for_display(&att.attachment_id),
                sanitize_for_display(&att.session_ref.harness),
                sanitize_for_display(&att.session_ref.host_profile),
                sanitize_for_display(&att.session_ref.session_id),
            ),
        ));
    }
    Ok(())
}

fn verify_attempt_owner_fence(
    tx: &Transaction<'_>,
    caller: &CallerContext,
    attempt_id: &str,
    attachment_id: &str,
    binding_revision: u64,
    owner_epoch: u64,
) -> Result<(AttachmentRow, LeaseRow, AttemptRow)> {
    let (att, lease) = verify_fenced_attachment(tx, attachment_id, binding_revision, owner_epoch)?;
    ensure_owner(&att, &lease)?;
    let attempt = load_attempt(tx, attempt_id)?.ok_or_else(|| {
        ApiError::new(
            ErrorCode::NotFound,
            format!(
                "Wake attempt '{}' not found.",
                sanitize_for_display(attempt_id)
            ),
        )
    })?;
    caller.authorize_session_op(
        &att.session_ref,
        Some(std::slice::from_ref(&attempt.consumer_id)),
    )?;
    if attempt.session_ref != att.session_ref {
        return Err(ApiError::new(
            ErrorCode::SessionMismatch,
            "Wake attempt belongs to a different session_ref.",
        ));
    }
    if attempt.owner_epoch != lease.owner_epoch {
        return Err(ApiError::new(
            ErrorCode::StaleOwnerEpoch,
            format!(
                "Wake attempt '{}' belongs to owner_epoch {}, not active owner_epoch {}.",
                attempt.attempt_id, attempt.owner_epoch, lease.owner_epoch
            ),
        ));
    }
    if attempt.attachment_id != att.attachment_id {
        return Err(ApiError::new(
            ErrorCode::LeaseHeldByOther,
            format!(
                "Wake attempt '{}' is owned by attachment '{}', not '{}'.",
                attempt.attempt_id, attempt.attachment_id, att.attachment_id
            ),
        ));
    }
    if attempt.binding_revision != att.binding_revision {
        return Err(ApiError::new(
            ErrorCode::StaleBindingRevision,
            format!(
                "Wake attempt '{}' belongs to binding_revision {}, not active binding_revision {}.",
                attempt.attempt_id, attempt.binding_revision, att.binding_revision
            ),
        ));
    }
    Ok((att, lease, attempt))
}

fn mark_session_stopped_tx(
    tx: &Transaction<'_>,
    sr: &SessionRef,
    reason: &str,
    now_s: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE session_leases \
         SET session_stopped = 1, stopped_reason = ?1, stopped_at = ?2, updated_at = ?2 \
         WHERE harness = ?3 AND host_profile = ?4 AND session_id = ?5",
        params![reason, now_s, &sr.harness, &sr.host_profile, &sr.session_id],
    )
    .map_err(|e| map_sqlite_err(e, "set session_stopped from wake transition"))?;
    Ok(())
}

/// Server-derived wake claim enforcing owner lease fencing, stop/interrupted fail-closed gates,
/// D2 draft-blind policy, local readiness guards, and burst coalescing (`docs/protocol.md` §§4.4, 5.2, 5.3).
pub fn wake_claim(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &WakeClaimRequest,
    now: DateTime<Utc>,
) -> Result<WakeClaimResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;
    validate_consumer_id(&req.consumer_id)?;
    if let Some(occ) = &req.occurrence_id {
        validate_opaque_id("occurrence_id", occ)?;
    }
    if let Some(reason) = &req.guard_reason {
        validate_short_token("guard_reason", reason, 128)?;
    }
    let claim_ttl = validate_claim_ttl_seconds(req.claim_ttl_seconds)?;
    let cfg = ProfileConfig::load_optional(&paths.config_path)?;

    prepare_existing_v3_store(paths, &req.expected_store_incarnation_id)?;
    let _shared = paths.acquire_shared_migrate_lock()?;
    let (mut conn, _meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let claim_exp = truncate_to_millis(now + Duration::seconds(claim_ttl as i64));
    let claim_exp_s = format_utc_rfc3339_ms(claim_exp);
    let claim_exp_ms = claim_exp.timestamp_millis();

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "wake.claim begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let (att, lease) = verify_fenced_attachment(
        &tx,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    )?;
    caller.authorize_session_op(
        &att.session_ref,
        Some(std::slice::from_ref(&req.consumer_id)),
    )?;

    if lease.owner_attachment_id.as_deref() != Some(att.attachment_id.as_str()) {
        record_suppression(
            &tx,
            now,
            &req.consumer_id,
            &att.session_ref,
            Some(&att.attachment_id),
            None,
            "denied",
            Some(ErrorCode::LeaseHeldByOther.as_str()),
            "standby_cannot_claim",
            &[],
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "wake.claim commit standby suppression"))?;
        return Err(ApiError::new(
            ErrorCode::LeaseHeldByOther,
            format!(
                "Attachment '{}' is standby (active owner is '{}'); duplicate wake denied.",
                sanitize_for_display(&att.attachment_id),
                lease
                    .owner_attachment_id
                    .as_deref()
                    .map(sanitize_for_display)
                    .unwrap_or_else(|| "none".to_string()),
            ),
        ));
    }

    if att.requires_reopen {
        return Err(ApiError::new(
            ErrorCode::StaleBindingRevision,
            "Attachment requires reopen after destructive rebind; wake.claim refused.",
        ));
    }

    let wake_baseline_id: Option<i64> = tx
        .query_row(
            "SELECT wake_baseline_id FROM attachment_baselines WHERE attachment_id = ?1 AND consumer_id = ?2",
            params![&att.attachment_id, &req.consumer_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "lookup attachment baseline"))?;
    let wake_baseline_id = wake_baseline_id.ok_or_else(|| {
        ApiError::new(
            ErrorCode::ConsumerUnauthorized,
            format!(
                "Attachment '{}' is not subscribed to consumer '{}'.",
                sanitize_for_display(&att.attachment_id),
                sanitize_for_display(&req.consumer_id),
            ),
        )
    })? as u64;

    // Fail closed if any unresolved interrupted attempt exists on this session.
    let interrupted: Option<String> = tx
        .query_row(
            "SELECT attempt_id FROM wake_attempts \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 AND state = 'interrupted' LIMIT 1",
            params![
                &att.session_ref.harness,
                &att.session_ref.host_profile,
                &att.session_ref.session_id,
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "check interrupted attempts"))?;

    if let Some(int_id) = interrupted {
        let ids = load_attempt_delivery_ids(&tx, &int_id)?;
        let unread_count = count_visible_unread(&tx, &req.consumer_id, &att.session_ref, None)?;
        record_suppression(
            &tx,
            now,
            &req.consumer_id,
            &att.session_ref,
            Some(&att.attachment_id),
            Some(&int_id),
            "blocked",
            Some(ErrorCode::WakeInterruptedRecoveryRequired.as_str()),
            "interrupted_attempt_requires_recovery",
            &ids,
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "wake.claim commit interrupted block"))?;
        return Err(ApiError::new(
            ErrorCode::WakeInterruptedRecoveryRequired,
            format!(
                "Wake attempt '{}' was interrupted after durable dispatch intent; explicit operator recovery required before further auto-wakes.",
                int_id
            ),
        )
        .with_details(serde_json::json!({
            "interrupted_attempt_id": int_id,
            "delivery_ids": ids,
            "unread_count": unread_count,
        })));
    }

    if lease.session_stopped {
        record_suppression(
            &tx,
            now,
            &req.consumer_id,
            &att.session_ref,
            Some(&att.attachment_id),
            None,
            "blocked",
            Some(ErrorCode::SessionStopped.as_str()),
            lease.stopped_reason.as_deref().unwrap_or("session_stopped"),
            &[],
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "wake.claim commit stopped block"))?;
        return Err(ApiError::new(
            ErrorCode::SessionStopped,
            "Session is stopped; automatic wakes are suppressed until a human turn or operator clear.",
        ));
    }

    // Update attachment readiness snapshot if supplied in claim request.
    let effective_readiness = req.local_readiness.unwrap_or(att.local_readiness);
    if let Some(lr) = req.local_readiness {
        tx.execute(
            "UPDATE attachments SET local_readiness = ?1, guard_reason = ?2, updated_at = ?3 WHERE attachment_id = ?4",
            params![lr.as_str(), req.guard_reason.as_deref(), &now_s, &att.attachment_id],
        )
        .map_err(|e| map_sqlite_err(e, "update readiness during claim"))?;
    }

    // Check single in-flight attempt per session.
    let in_flight: Option<String> = tx
        .query_row(
            "SELECT attempt_id FROM wake_attempts \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
               AND state IN ('claimed', 'dispatching', 'admitted') LIMIT 1",
            params![
                &att.session_ref.harness,
                &att.session_ref.host_profile,
                &att.session_ref.session_id,
            ],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "check in-flight attempt"))?;

    if let Some(existing_id) = in_flight {
        return defer_claim(
            tx,
            now,
            &req.consumer_id,
            &att,
            Some(&existing_id),
            "in_flight_attempt",
            &paths.db_path,
        );
    }

    if !att.capabilities.same_chat_wake {
        return defer_claim(
            tx,
            now,
            &req.consumer_id,
            &att,
            None,
            "same_chat_wake_unsupported",
            &paths.db_path,
        );
    }

    let surface_policy = cfg.wake_surface_policy(
        &att.session_ref.harness,
        &att.session_ref.host_profile,
        &att.surface_mode,
    );
    let operator_allows_headless = surface_policy.is_some_and(|p| p.allow_headless_owned);
    let operator_allows_draft_blind =
        surface_policy.is_some_and(|p| p.allow_wake_without_draft_guard);

    match att.surface_visibility {
        SurfaceVisibility::ActiveView => {}
        SurfaceVisibility::HeadlessOwned => {
            if !operator_allows_headless {
                return defer_claim(
                    tx,
                    now,
                    &req.consumer_id,
                    &att,
                    None,
                    "surface_headless_owned_unconfigured",
                    &paths.db_path,
                );
            }
        }
        SurfaceVisibility::BackgroundTab | SurfaceVisibility::ServerOnly => {
            return defer_claim(
                tx,
                now,
                &req.consumer_id,
                &att,
                None,
                &format!("surface_{}", att.surface_visibility.as_str()),
                &paths.db_path,
            );
        }
    }

    // D2 draft-blind policy: hosts without draft_detection fail closed unless the local operator
    // explicitly opted `(harness, host_profile, surface_mode)` in via config.json.
    if !att.capabilities.draft_detection
        && !operator_allows_draft_blind
        && !(att.surface_visibility == SurfaceVisibility::HeadlessOwned && operator_allows_headless)
    {
        return defer_claim(
            tx,
            now,
            &req.consumer_id,
            &att,
            None,
            "draft_detection_unavailable",
            &paths.db_path,
        );
    }

    let readiness_ok = effective_readiness == LocalReadiness::Ready
        || (effective_readiness == LocalReadiness::DraftUnknown && operator_allows_draft_blind);
    if !readiness_ok {
        let reason = req
            .guard_reason
            .as_deref()
            .or(att.guard_reason.as_deref())
            .unwrap_or_else(|| effective_readiness.as_str())
            .to_string();
        return defer_claim(
            tx,
            now,
            &req.consumer_id,
            &att,
            None,
            &reason,
            &paths.db_path,
        );
    }

    // Server-side derivation of eligible delivery_ids (§4.4), including timer deadline re-evaluation
    // for deferred deliveries so late or expired reminders never wake past their grace/expiry window.
    let candidate_deliveries: Vec<(u64, Option<String>)> = if let Some(occ_id) = &req.occurrence_id
    {
        #[allow(clippy::type_complexity)]
        let row: Option<(i64, String, Option<String>, Option<String>, Option<String>, String, Option<String>)> = tx
            .query_row(
                "SELECT delivery_id, target_kind, pinned_harness, pinned_host_profile, pinned_session_id, wake_status, acked_at \
                 FROM deliveries WHERE consumer_id = ?1 AND occurrence_id = ?2",
                params![&req.consumer_id, occ_id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "lookup occurrence delivery"))?;

        let (did, tk, ph, php, psid, ws, acked) = row.ok_or_else(|| {
            ApiError::new(
                ErrorCode::NotFound,
                format!(
                    "Occurrence '{}' not found for consumer '{}'.",
                    sanitize_for_display(occ_id),
                    sanitize_for_display(&req.consumer_id)
                ),
            )
        })?;

        if tk == "session"
            && (ph.as_deref() != Some(att.session_ref.harness.as_str())
                || php.as_deref() != Some(att.session_ref.host_profile.as_str())
                || psid.as_deref() != Some(att.session_ref.session_id.as_str()))
        {
            return Err(ApiError::new(
                ErrorCode::SessionMismatch,
                format!(
                    "Occurrence '{}' is pinned to a different session than '{}/{}/{}'.",
                    sanitize_for_display(occ_id),
                    sanitize_for_display(&att.session_ref.harness),
                    sanitize_for_display(&att.session_ref.host_profile),
                    sanitize_for_display(&att.session_ref.session_id),
                ),
            ));
        }

        let is_retry_exempt: bool = tx
            .query_row(
                "SELECT 1 FROM wake_retry_exemptions WHERE delivery_id = ?1",
                params![did],
                |_| Ok(true),
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "check wake_retry_exemption for occurrence"))?
            .unwrap_or(false);

        if acked.is_some()
            || ws != "pending"
            || ((did as u64) <= wake_baseline_id && !is_retry_exempt)
        {
            Vec::new()
        } else {
            vec![(did as u64, Some(occ_id.clone()))]
        }
    } else {
        let mut stmt = tx
            .prepare(
                "SELECT delivery_id, occurrence_id FROM deliveries \
                 WHERE consumer_id = ?1 AND acked_at IS NULL AND wake_status = 'pending' \
                   AND (delivery_id > ?2 OR EXISTS ( \
                        SELECT 1 FROM wake_retry_exemptions e WHERE e.delivery_id = deliveries.delivery_id \
                   )) \
                   AND (target_kind = 'consumer' OR \
                        (target_kind = 'session' AND pinned_harness = ?3 AND pinned_host_profile = ?4 AND pinned_session_id = ?5)) \
                 ORDER BY delivery_id ASC",
            )
            .map_err(|e| map_sqlite_err(e, "prepare claimable deliveries query"))?;
        let rows = stmt
            .query_map(
                params![
                    &req.consumer_id,
                    wake_baseline_id as i64,
                    &att.session_ref.harness,
                    &att.session_ref.host_profile,
                    &att.session_ref.session_id,
                ],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)? as u64,
                        row.get::<_, Option<String>>(1)?,
                    ))
                },
            )
            .map_err(|e| map_sqlite_err(e, "query claimable deliveries"))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| map_sqlite_err(e, "read claimable delivery"))?);
        }
        out
    };

    let now_ms = now.timestamp_millis();
    let mut delivery_ids = Vec::with_capacity(candidate_deliveries.len());
    for (did, occ_opt) in candidate_deliveries {
        let mut stale_timer_reason: Option<&'static str> = None;
        if let Some(occ_id) = occ_opt.as_deref() {
            let timer_bounds: Option<(i64, Option<i64>, i64)> = tx
                .query_row(
                    "SELECT grace_until_unix_ms, expires_at_unix_ms, allow_late_open_wake \
                     FROM timers WHERE occurrence_id = ?1",
                    params![occ_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(|e| map_sqlite_err(e, "check timer deadline on claim"))?;
            if let Some((grace_until_ms, expires_at_ms, allow_late)) = timer_bounds {
                if expires_at_ms.is_some_and(|exp| now_ms > exp) {
                    stale_timer_reason = Some("timer_expired");
                } else if allow_late == 0 && now_ms > grace_until_ms {
                    stale_timer_reason = Some("timer_grace_elapsed");
                }
            }
        }
        if let Some(reason) = stale_timer_reason {
            tx.execute(
                "UPDATE deliveries SET wake_status = 'not_eligible' WHERE delivery_id = ?1",
                params![did as i64],
            )
            .map_err(|e| map_sqlite_err(e, "downgrade stale timer delivery wake_status"))?;
            tx.execute(
                "DELETE FROM wake_retry_exemptions WHERE delivery_id = ?1",
                params![did as i64],
            )
            .map_err(|e| map_sqlite_err(e, "clear stale timer retry exemption"))?;
            record_suppression(
                &tx,
                now,
                &req.consumer_id,
                &att.session_ref,
                Some(&att.attachment_id),
                None,
                "suppressed",
                None,
                reason,
                &[did],
            )?;
        } else {
            delivery_ids.push(did);
        }
    }

    if delivery_ids.is_empty() {
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "wake.claim commit empty"))?;
        return Ok(WakeClaimResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            claimed: false,
            deferred: None,
            defer_reason: None,
            attempt_id: None,
            state: None,
            wake_nonce: None,
            delivery_ids: Vec::new(),
            notice_text: None,
        });
    }

    let attempt_id = generate_prefixed_id("attm_")?;
    let wake_nonce = generate_prefixed_id("nonce_")?;

    tx.execute(
        "INSERT INTO wake_attempts \
         (attempt_id, consumer_id, harness, host_profile, session_id, attachment_id, binding_revision, \
          owner_epoch, occurrence_id, wake_nonce, state, claim_expires_at, claim_expires_at_ms, created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'claimed', ?11, ?12, ?13, ?13)",
        params![
            &attempt_id,
            &req.consumer_id,
            &att.session_ref.harness,
            &att.session_ref.host_profile,
            &att.session_ref.session_id,
            &att.attachment_id,
            att.binding_revision as i64,
            lease.owner_epoch as i64,
            req.occurrence_id.as_deref(),
            &wake_nonce,
            &claim_exp_s,
            claim_exp_ms,
            &now_s,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "insert wake_attempt"))?;

    for &did in &delivery_ids {
        tx.execute(
            "INSERT INTO wake_attempt_deliveries (attempt_id, delivery_id) VALUES (?1, ?2)",
            params![&attempt_id, did as i64],
        )
        .map_err(|e| map_sqlite_err(e, "insert wake_attempt_delivery"))?;
    }
    set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::Claimed)?;

    let unread_count = count_visible_unread(&tx, &req.consumer_id, &att.session_ref, None)?;
    let notice_text =
        render_static_notice(&attempt_id, &req.consumer_id, unread_count, &delivery_ids)?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "wake.claim commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(WakeClaimResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        claimed: true,
        deferred: None,
        defer_reason: None,
        attempt_id: Some(attempt_id),
        state: Some(AttemptState::Claimed),
        wake_nonce: Some(wake_nonce),
        delivery_ids,
        notice_text: Some(notice_text),
    })
}

fn defer_claim(
    tx: Transaction<'_>,
    now: DateTime<Utc>,
    consumer_id: &str,
    att: &AttachmentRow,
    attempt_id: Option<&str>,
    reason: &str,
    db_path: &std::path::Path,
) -> Result<WakeClaimResponse> {
    record_suppression(
        &tx,
        now,
        consumer_id,
        &att.session_ref,
        Some(&att.attachment_id),
        attempt_id,
        "deferred",
        None,
        reason,
        &[],
    )?;
    tx.commit()
        .map_err(|e| map_sqlite_err(e, "wake.claim defer commit"))?;
    tighten_db_sidecar_perms(db_path)?;
    Ok(WakeClaimResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        claimed: false,
        deferred: Some(true),
        defer_reason: Some(reason.to_string()),
        attempt_id: None,
        state: None,
        wake_nonce: None,
        delivery_ids: Vec::new(),
        notice_text: None,
    })
}

/// Records a pre-claim deferral (e.g. busy/draft guard detected before calling `wake.claim`)
/// without mutating delivery `wake_status`.
pub fn wake_defer(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &WakeDeferRequest,
    now: DateTime<Utc>,
) -> Result<WakeDeferResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;
    validate_consumer_id(&req.consumer_id)?;
    validate_short_token("reason", &req.reason, 128)?;

    prepare_existing_v3_store(paths, &req.expected_store_incarnation_id)?;
    let _shared = paths.acquire_shared_migrate_lock()?;
    let (mut conn, _meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let now = truncate_to_millis(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "wake.defer begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let (att, lease) = verify_fenced_attachment(
        &tx,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    )?;
    caller.authorize_session_op(
        &att.session_ref,
        Some(std::slice::from_ref(&req.consumer_id)),
    )?;
    ensure_owner(&att, &lease)?;

    record_suppression(
        &tx,
        now,
        &req.consumer_id,
        &att.session_ref,
        Some(&att.attachment_id),
        None,
        "deferred",
        None,
        &req.reason,
        &[],
    )?;

    let pending_count: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM deliveries \
             WHERE consumer_id = ?1 AND acked_at IS NULL AND wake_status = 'pending' \
               AND (target_kind = 'consumer' OR \
                    (target_kind = 'session' AND pinned_harness = ?2 AND pinned_host_profile = ?3 AND pinned_session_id = ?4))",
            params![
                &req.consumer_id,
                &att.session_ref.harness,
                &att.session_ref.host_profile,
                &att.session_ref.session_id,
            ],
            |row| row.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "count pending for wake.defer"))?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "wake.defer commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(WakeDeferResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        deferred: true,
        consumer_id: req.consumer_id.clone(),
        reason: req.reason.clone(),
        pending_count: pending_count.max(0) as u64,
    })
}

/// Persists durable dispatch intent (`claimed -> dispatching`) right before host submission
/// (`docs/protocol.md` §§4.5, 5.3).
pub fn wake_mark_dispatching(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &WakeMarkDispatchingRequest,
    now: DateTime<Utc>,
) -> Result<WakeMarkDispatchingResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attempt_id", &req.attempt_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;

    let cfg = ProfileConfig::load_optional(&paths.config_path)?;
    let conf_timeout_secs =
        validate_confirmation_timeout_seconds(cfg.confirmation_timeout_seconds)?;

    prepare_existing_v3_store(paths, &req.expected_store_incarnation_id)?;
    let _shared = paths.acquire_shared_migrate_lock()?;
    let (mut conn, _meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let conf_deadline = truncate_to_millis(now + Duration::seconds(conf_timeout_secs as i64));
    let conf_deadline_s = format_utc_rfc3339_ms(conf_deadline);
    let conf_deadline_ms = conf_deadline.timestamp_millis();

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "wake.mark_dispatching begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let (att, lease, attempt) = verify_attempt_owner_fence(
        &tx,
        caller,
        &req.attempt_id,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    )?;

    if lease.session_stopped {
        return Err(ApiError::new(
            ErrorCode::SessionStopped,
            "Session was stopped before dispatch; release the unsent attempt instead of dispatching.",
        ));
    }
    if attempt.state != AttemptState::Claimed {
        return Err(ApiError::new(
            ErrorCode::StaleAttempt,
            format!(
                "Wake attempt '{}' is in state '{}', expected 'claimed'.",
                attempt.attempt_id,
                attempt.state.as_str()
            ),
        ));
    }

    let delivery_ids = load_attempt_delivery_ids(&tx, &attempt.attempt_id)?;
    // Re-check every delivery is still unacked and claimed before committing durable dispatch intent.
    let mut still_unacked_claimed = Vec::new();
    let mut any_invalid = false;
    for &did in &delivery_ids {
        let row: Option<(Option<String>, String)> = tx
            .query_row(
                "SELECT acked_at, wake_status FROM deliveries WHERE delivery_id = ?1",
                params![did as i64],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "recheck delivery before mark_dispatching"))?;
        match row {
            Some((None, ws)) if ws == "claimed" => still_unacked_claimed.push(did),
            _ => any_invalid = true,
        }
    }
    if any_invalid {
        tx.execute(
            "UPDATE wake_attempts \
             SET state = 'dropped', claim_expires_at = NULL, claim_expires_at_ms = NULL, \
                 confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                 reason = 'acked_before_dispatch', settled_at = ?1, updated_at = ?1 \
             WHERE attempt_id = ?2",
            params![&now_s, &attempt.attempt_id],
        )
        .map_err(|e| map_sqlite_err(e, "drop acked_before_dispatch attempt"))?;
        set_deliveries_wake_status(&tx, &still_unacked_claimed, WakeStatus::Pending)?;
        record_suppression(
            &tx,
            now,
            &attempt.consumer_id,
            &att.session_ref,
            Some(&att.attachment_id),
            Some(&attempt.attempt_id),
            "dropped",
            None,
            "acked_before_dispatch",
            &delivery_ids,
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "wake.mark_dispatching drop commit"))?;
        tighten_db_sidecar_perms(&paths.db_path)?;
        return Ok(WakeMarkDispatchingResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            attempt_id: attempt.attempt_id,
            state: AttemptState::Dropped,
            reason: Some("acked_before_dispatch".to_string()),
        });
    }

    tx.execute(
        "UPDATE wake_attempts \
         SET state = 'dispatching', claim_expires_at = NULL, claim_expires_at_ms = NULL, \
             confirmation_deadline_at = ?1, confirmation_deadline_at_ms = ?2, \
             dispatched_at = ?3, updated_at = ?3 \
         WHERE attempt_id = ?4",
        params![
            &conf_deadline_s,
            conf_deadline_ms,
            &now_s,
            &attempt.attempt_id
        ],
    )
    .map_err(|e| map_sqlite_err(e, "mark wake_attempt dispatching"))?;
    set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::Dispatching)?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "wake.mark_dispatching commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(WakeMarkDispatchingResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        attempt_id: attempt.attempt_id,
        state: AttemptState::Dispatching,
        reason: None,
    })
}

/// Revalidates durable session/attempt guards (`store_incarnation_id`, active owner lease,
/// `binding_revision`, `owner_epoch`, `attempt.state == dispatching`, and `!session_stopped`)
/// immediately before an adapter crosses the host submit boundary.
///
/// Returns `Ok(None)` when safe to submit, `Ok(Some(reason))` when `session_stopped` was set
/// mid-flight (so the caller should release the unsent attempt), or `Err(...)` when the fence
/// or attempt state is no longer valid.
pub(crate) fn wake_verify_dispatching_guards(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &WakeMarkDispatchingRequest,
    now: DateTime<Utc>,
) -> Result<Option<String>> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attempt_id", &req.attempt_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;

    prepare_existing_v3_store(paths, &req.expected_store_incarnation_id)?;
    let _shared = paths.acquire_shared_migrate_lock()?;
    let (mut conn, _meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let now = truncate_to_millis(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "wake.verify_dispatching_guards begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let fence_res = verify_attempt_owner_fence(
        &tx,
        caller,
        &req.attempt_id,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    );
    // Commit any expiry sweep side effects even if fencing fails so stale leases/attempts stay reconciled.
    let (_att, lease, attempt) = match fence_res {
        Ok(tuple) => tuple,
        Err(err) => {
            tx.commit()
                .map_err(|e| map_sqlite_err(e, "wake.verify_dispatching_guards commit sweep"))?;
            tighten_db_sidecar_perms(&paths.db_path)?;
            return Err(err);
        }
    };

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "wake.verify_dispatching_guards commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    if attempt.state != AttemptState::Dispatching {
        return Err(ApiError::new(
            ErrorCode::StaleAttempt,
            format!(
                "Wake attempt '{}' is in state '{}', expected 'dispatching' before host submission.",
                attempt.attempt_id,
                attempt.state.as_str()
            ),
        ));
    }
    if lease.session_stopped {
        return Ok(Some("session_stopped_mid_flight".to_string()));
    }
    Ok(None)
}

/// Releases an attempt back to `deferred` / `pending` when synchronous post-await revalidation
/// proves the host submit boundary was NEVER crossed (`docs/protocol.md` §§4.5, 5.3).
pub fn wake_release_unsent(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &WakeReleaseUnsentRequest,
    now: DateTime<Utc>,
) -> Result<WakeReleaseUnsentResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attempt_id", &req.attempt_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;
    validate_short_token("reason", &req.reason, 128)?;

    prepare_existing_v3_store(paths, &req.expected_store_incarnation_id)?;
    let _shared = paths.acquire_shared_migrate_lock()?;
    let (mut conn, _meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "wake.release_unsent begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let (att, _lease, attempt) = verify_attempt_owner_fence(
        &tx,
        caller,
        &req.attempt_id,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    )?;

    if !matches!(
        attempt.state,
        AttemptState::Claimed | AttemptState::Dispatching
    ) {
        return Err(ApiError::new(
            ErrorCode::StaleAttempt,
            format!(
                "Wake attempt '{}' in state '{}' cannot be released as unsent.",
                attempt.attempt_id,
                attempt.state.as_str()
            ),
        ));
    }

    let delivery_ids = load_attempt_delivery_ids(&tx, &attempt.attempt_id)?;
    tx.execute(
        "UPDATE wake_attempts \
         SET state = 'deferred', claim_expires_at = NULL, claim_expires_at_ms = NULL, \
             confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
             reason = ?1, settled_at = ?2, updated_at = ?2 \
         WHERE attempt_id = ?3",
        params![&req.reason, &now_s, &attempt.attempt_id],
    )
    .map_err(|e| map_sqlite_err(e, "release unsent wake_attempt"))?;
    set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::Pending)?;

    record_suppression(
        &tx,
        now,
        &attempt.consumer_id,
        &att.session_ref,
        Some(&att.attachment_id),
        Some(&attempt.attempt_id),
        "deferred",
        None,
        &req.reason,
        &delivery_ids,
    )?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "wake.release_unsent commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(WakeReleaseUnsentResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        attempt_id: attempt.attempt_id,
        state: AttemptState::Deferred,
        released_delivery_ids: delivery_ids,
    })
}

/// Reports host submission outcomes (`admitted`, `dropped`, `failed`, `unconfirmed`) after a
/// fenced dispatch (`docs/protocol.md` §§4.5, 5.2).
pub fn wake_report(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &WakeReportRequest,
    now: DateTime<Utc>,
) -> Result<WakeReportResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attempt_id", &req.attempt_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;
    if let Some(hr) = &req.host_ref {
        validate_short_token("host_ref", hr, 128)?;
    }
    if let Some(ec) = &req.error_code {
        validate_short_token("error_code", ec, 64)?;
    }
    if let Some(r) = &req.reason {
        validate_short_token("reason", r, 128)?;
    }

    let cfg = ProfileConfig::load_optional(&paths.config_path)?;
    let conf_timeout_secs =
        validate_confirmation_timeout_seconds(cfg.confirmation_timeout_seconds)?;

    prepare_existing_v3_store(paths, &req.expected_store_incarnation_id)?;
    let _shared = paths.acquire_shared_migrate_lock()?;
    let (mut conn, _meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let conf_deadline = truncate_to_millis(now + Duration::seconds(conf_timeout_secs as i64));
    let conf_deadline_s = format_utc_rfc3339_ms(conf_deadline);
    let conf_deadline_ms = conf_deadline.timestamp_millis();

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "wake.report begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let (att, _lease, attempt) = verify_attempt_owner_fence(
        &tx,
        caller,
        &req.attempt_id,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    )?;

    let delivery_ids = load_attempt_delivery_ids(&tx, &attempt.attempt_id)?;
    let (new_state, released, suppressed, unread_out) = match req.outcome {
        WakeReportOutcome::Admitted => {
            if attempt.state != AttemptState::Dispatching {
                return Err(ApiError::new(
                    ErrorCode::StaleAttempt,
                    format!(
                        "Wake attempt '{}' in state '{}' cannot transition to 'admitted'.",
                        attempt.attempt_id,
                        attempt.state.as_str()
                    ),
                ));
            }
            tx.execute(
                "UPDATE wake_attempts \
                 SET state = 'admitted', observed_evidence = COALESCE(?1, observed_evidence), \
                     host_ref = COALESCE(?2, host_ref), \
                     confirmation_deadline_at = ?3, confirmation_deadline_at_ms = ?4, \
                     updated_at = ?5 \
                 WHERE attempt_id = ?6",
                params![
                    req.observed_evidence.map(|e| e.as_str()),
                    req.host_ref.as_deref(),
                    &conf_deadline_s,
                    conf_deadline_ms,
                    &now_s,
                    &attempt.attempt_id,
                ],
            )
            .map_err(|e| map_sqlite_err(e, "mark wake_attempt admitted"))?;
            consume_wake_retry_exemptions(&tx, &delivery_ids)?;
            set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::Admitted)?;
            (AttemptState::Admitted, None, None, None)
        }
        WakeReportOutcome::Dropped => {
            if !matches!(
                attempt.state,
                AttemptState::Claimed | AttemptState::Dispatching
            ) {
                return Err(ApiError::new(
                    ErrorCode::StaleAttempt,
                    format!(
                        "Wake attempt '{}' in state '{}' cannot transition to 'dropped'.",
                        attempt.attempt_id,
                        attempt.state.as_str()
                    ),
                ));
            }
            let reason = req.reason.as_deref().unwrap_or("host_dropped");
            tx.execute(
                "UPDATE wake_attempts \
                 SET state = 'dropped', claim_expires_at = NULL, claim_expires_at_ms = NULL, \
                     confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     error_code = ?1, reason = ?2, settled_at = ?3, updated_at = ?3 \
                 WHERE attempt_id = ?4",
                params![
                    req.error_code.as_deref(),
                    reason,
                    &now_s,
                    &attempt.attempt_id
                ],
            )
            .map_err(|e| map_sqlite_err(e, "mark wake_attempt dropped"))?;
            set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::Pending)?;
            if req.stop_session {
                mark_session_stopped_tx(&tx, &att.session_ref, reason, &now_s)?;
            }
            record_suppression(
                &tx,
                now,
                &attempt.consumer_id,
                &att.session_ref,
                Some(&att.attachment_id),
                Some(&attempt.attempt_id),
                "dropped",
                req.error_code.as_deref(),
                reason,
                &delivery_ids,
            )?;
            (AttemptState::Dropped, Some(delivery_ids), None, None)
        }
        WakeReportOutcome::Failed => {
            if !matches!(
                attempt.state,
                AttemptState::Claimed | AttemptState::Dispatching | AttemptState::Admitted
            ) {
                return Err(ApiError::new(
                    ErrorCode::StaleAttempt,
                    format!(
                        "Wake attempt '{}' in state '{}' cannot transition to 'failed'.",
                        attempt.attempt_id,
                        attempt.state.as_str()
                    ),
                ));
            }
            let reason = req.reason.as_deref().unwrap_or("host_failed");
            tx.execute(
                "UPDATE wake_attempts \
                 SET state = 'failed', claim_expires_at = NULL, claim_expires_at_ms = NULL, \
                     confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     error_code = ?1, reason = ?2, settled_at = ?3, updated_at = ?3 \
                 WHERE attempt_id = ?4",
                params![
                    req.error_code.as_deref(),
                    reason,
                    &now_s,
                    &attempt.attempt_id
                ],
            )
            .map_err(|e| map_sqlite_err(e, "mark wake_attempt failed"))?;
            consume_wake_retry_exemptions(&tx, &delivery_ids)?;
            set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::FailedTerminal)?;
            if req.stop_session {
                mark_session_stopped_tx(&tx, &att.session_ref, reason, &now_s)?;
            }
            record_suppression(
                &tx,
                now,
                &attempt.consumer_id,
                &att.session_ref,
                Some(&att.attachment_id),
                Some(&attempt.attempt_id),
                "failed",
                req.error_code.as_deref(),
                reason,
                &delivery_ids,
            )?;
            (AttemptState::Failed, None, None, None)
        }
        WakeReportOutcome::Unconfirmed => {
            if !matches!(
                attempt.state,
                AttemptState::Dispatching | AttemptState::Admitted
            ) {
                return Err(ApiError::new(
                    ErrorCode::StaleAttempt,
                    format!(
                        "Wake attempt '{}' in state '{}' cannot transition to 'unconfirmed'.",
                        attempt.attempt_id,
                        attempt.state.as_str()
                    ),
                ));
            }
            let reason = req.reason.as_deref().unwrap_or("confirmation_unobserved");
            tx.execute(
                "UPDATE wake_attempts \
                 SET state = 'unconfirmed', confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     error_code = ?1, reason = ?2, settled_at = ?3, updated_at = ?3 \
                 WHERE attempt_id = ?4",
                params![
                    req.error_code.as_deref(),
                    reason,
                    &now_s,
                    &attempt.attempt_id
                ],
            )
            .map_err(|e| map_sqlite_err(e, "mark wake_attempt unconfirmed"))?;
            consume_wake_retry_exemptions(&tx, &delivery_ids)?;
            set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::SuppressedUnconfirmed)?;
            if req.stop_session {
                mark_session_stopped_tx(&tx, &att.session_ref, reason, &now_s)?;
            }
            record_suppression(
                &tx,
                now,
                &attempt.consumer_id,
                &att.session_ref,
                Some(&att.attachment_id),
                Some(&attempt.attempt_id),
                "unconfirmed",
                req.error_code.as_deref(),
                reason,
                &delivery_ids,
            )?;
            let unread = count_visible_unread(&tx, &attempt.consumer_id, &att.session_ref, None)?;
            (
                AttemptState::Unconfirmed,
                None,
                Some(delivery_ids),
                Some(unread),
            )
        }
    };

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "wake.report commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(WakeReportResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        attempt_id: attempt.attempt_id,
        state: new_state,
        released_delivery_ids: released,
        suppressed_delivery_ids: suppressed,
        unread_count: unread_out,
    })
}

/// Confirms wake delivery once evidence meets the attachment's `confirmation_threshold` and
/// correlation matches the attempt. Updates ONLY the attempt's `delivery_ids` to `confirmed`
/// and NEVER mutates `acked_at` (`docs/protocol.md` §§4.5, 5.2, 5.3).
pub fn wake_confirm(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &WakeConfirmRequest,
    now: DateTime<Utc>,
) -> Result<WakeConfirmResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attempt_id", &req.attempt_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;
    validate_short_token("correlation.session_id", &req.correlation.session_id, 128)?;
    if let Some(n) = &req.correlation.wake_nonce {
        validate_opaque_id("correlation.wake_nonce", n)?;
    }
    if let Some(tid) = &req.correlation.host_turn_id {
        validate_short_token("correlation.host_turn_id", tid, 128)?;
    }
    validate_confirmation_threshold(req.observed_evidence)?;

    prepare_existing_v3_store(paths, &req.expected_store_incarnation_id)?;
    let _shared = paths.acquire_shared_migrate_lock()?;
    let (mut conn, _meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "wake.confirm begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let (att, _lease, attempt) = verify_attempt_owner_fence(
        &tx,
        caller,
        &req.attempt_id,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    )?;

    if !matches!(
        attempt.state,
        AttemptState::Dispatching | AttemptState::Admitted
    ) {
        return Err(ApiError::new(
            ErrorCode::StaleAttempt,
            format!(
                "Wake attempt '{}' is in state '{}', expected 'dispatching' or 'admitted'.",
                attempt.attempt_id,
                attempt.state.as_str()
            ),
        ));
    }

    if req.observed_evidence < att.capabilities.confirmation_threshold {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "observed_evidence '{}' does not meet attachment confirmation_threshold '{}'.",
                req.observed_evidence.as_str(),
                att.capabilities.confirmation_threshold.as_str()
            ),
        ));
    }

    if req.correlation.session_id != att.session_ref.session_id {
        return Err(ApiError::new(
            ErrorCode::SessionMismatch,
            "Confirmation correlation.session_id does not match attempt session_id.",
        ));
    }

    if req.observed_evidence == ObservedEvidence::PayloadMarkerObserved
        && req.correlation.wake_nonce.is_none()
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "payload_marker_observed requires correlation.wake_nonce.",
        ));
    }
    if let Some(nonce) = &req.correlation.wake_nonce
        && nonce != &attempt.wake_nonce
    {
        return Err(ApiError::new(
            ErrorCode::InvalidPayload,
            "Confirmation correlation.wake_nonce does not match attempt wake_nonce.",
        ));
    }

    let delivery_ids = load_attempt_delivery_ids(&tx, &attempt.attempt_id)?;
    tx.execute(
        "UPDATE wake_attempts \
         SET state = 'confirmed', observed_evidence = ?1, host_ref = COALESCE(?2, host_ref), \
             confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
             confirmed_at = ?3, updated_at = ?3 \
         WHERE attempt_id = ?4",
        params![
            req.observed_evidence.as_str(),
            req.correlation.host_turn_id.as_deref(),
            &now_s,
            &attempt.attempt_id,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "confirm wake_attempt"))?;

    consume_wake_retry_exemptions(&tx, &delivery_ids)?;
    set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::Confirmed)?;
    let unread_count = count_visible_unread(&tx, &attempt.consumer_id, &att.session_ref, None)?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "wake.confirm commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(WakeConfirmResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        attempt_id: attempt.attempt_id,
        state: AttemptState::Confirmed,
        confirmed_delivery_ids: delivery_ids,
        unread_count,
    })
}

/// Records turn settlement after `wake.confirm` (or marks an unconfirmed in-flight turn
/// `unconfirmed` + `suppressed_unconfirmed` if the turn ended without meeting confirmation
/// threshold). Never auto-ACKs deliveries (`docs/protocol.md` §§4.5, 5.2).
pub fn wake_turn_settled(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &WakeTurnSettledRequest,
    now: DateTime<Utc>,
) -> Result<WakeTurnSettledResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attempt_id", &req.attempt_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;
    if let Some(r) = &req.reason {
        validate_short_token("reason", r, 128)?;
    }

    prepare_existing_v3_store(paths, &req.expected_store_incarnation_id)?;
    let _shared = paths.acquire_shared_migrate_lock()?;
    let (mut conn, _meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "wake.turn_settled begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let (att, _lease, attempt) = verify_attempt_owner_fence(
        &tx,
        caller,
        &req.attempt_id,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    )?;

    let final_state = match attempt.state {
        AttemptState::Confirmed if attempt.turn_outcome.is_none() => {
            tx.execute(
                "UPDATE wake_attempts SET turn_outcome = ?1, reason = COALESCE(?2, reason), settled_at = ?3, updated_at = ?3 \
                 WHERE attempt_id = ?4",
                params![
                    req.turn_outcome.as_str(),
                    req.reason.as_deref(),
                    &now_s,
                    &attempt.attempt_id,
                ],
            )
            .map_err(|e| map_sqlite_err(e, "record turn_settled on confirmed attempt"))?;
            AttemptState::Confirmed
        }
        AttemptState::Dispatching | AttemptState::Admitted => {
            // Turn settled before confirmation evidence met threshold -> suppressed_unconfirmed (fail closed).
            let delivery_ids = load_attempt_delivery_ids(&tx, &attempt.attempt_id)?;
            let reason = req.reason.as_deref().unwrap_or("turn_settled_unconfirmed");
            tx.execute(
                "UPDATE wake_attempts \
                 SET state = 'unconfirmed', turn_outcome = ?1, reason = ?2, \
                     confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     settled_at = ?3, updated_at = ?3 \
                 WHERE attempt_id = ?4",
                params![
                    req.turn_outcome.as_str(),
                    reason,
                    &now_s,
                    &attempt.attempt_id
                ],
            )
            .map_err(|e| map_sqlite_err(e, "settle unconfirmed wake_attempt"))?;
            set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::SuppressedUnconfirmed)?;
            record_suppression(
                &tx,
                now,
                &attempt.consumer_id,
                &att.session_ref,
                Some(&att.attachment_id),
                Some(&attempt.attempt_id),
                "unconfirmed",
                None,
                reason,
                &delivery_ids,
            )?;
            AttemptState::Unconfirmed
        }
        _ => {
            return Err(ApiError::new(
                ErrorCode::StaleAttempt,
                format!(
                    "Wake attempt '{}' in state '{}' is already settled or terminal.",
                    attempt.attempt_id,
                    attempt.state.as_str()
                ),
            ));
        }
    };

    if req.turn_outcome == TurnOutcome::Aborted {
        let reason = req.reason.as_deref().unwrap_or("turn_aborted");
        mark_session_stopped_tx(&tx, &att.session_ref, reason, &now_s)?;
    }

    let unread_count = count_visible_unread(&tx, &attempt.consumer_id, &att.session_ref, None)?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "wake.turn_settled commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(WakeTurnSettledResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        attempt_id: attempt.attempt_id,
        state: final_state,
        turn_outcome: req.turn_outcome,
        unread_count,
    })
}

/// Explicit operator-only recovery for an `interrupted` wake attempt (`docs/protocol.md` §§4.5, 5.2, 5.3).
pub fn wake_recover(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &WakeRecoverRequest,
    now: DateTime<Utc>,
) -> Result<WakeRecoverResponse> {
    caller.authorize_wake_recover()?;
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_consumer_id(&req.consumer_id)?;
    validate_opaque_id("attempt_id", &req.attempt_id)?;

    prepare_existing_v3_store(paths, &req.expected_store_incarnation_id)?;
    let _shared = paths.acquire_shared_migrate_lock()?;
    let (mut conn, _meta) = open_existing_rw_checked(&paths.db_path, false)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "wake.recover begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let attempt = load_attempt(&tx, &req.attempt_id)?.ok_or_else(|| {
        ApiError::new(
            ErrorCode::NotFound,
            format!(
                "Wake attempt '{}' not found.",
                sanitize_for_display(&req.attempt_id)
            ),
        )
    })?;
    if attempt.consumer_id != req.consumer_id {
        return Err(ApiError::new(
            ErrorCode::ConsumerUnauthorized,
            format!(
                "Wake attempt '{}' does not belong to consumer '{}'.",
                attempt.attempt_id,
                sanitize_for_display(&req.consumer_id)
            ),
        ));
    }
    if attempt.state != AttemptState::Interrupted {
        return Err(ApiError::new(
            ErrorCode::StaleAttempt,
            format!(
                "Wake attempt '{}' is in state '{}', expected 'interrupted'.",
                attempt.attempt_id,
                attempt.state.as_str()
            ),
        ));
    }

    let delivery_ids = load_attempt_delivery_ids(&tx, &attempt.attempt_id)?;
    let (new_state, suppressed, requeued) = match req.disposition {
        RecoverDisposition::Dismiss => {
            tx.execute(
                "UPDATE wake_attempts \
                 SET state = 'recovered_dismissed', reason = 'operator_dismissed', \
                     confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     settled_at = ?1, updated_at = ?1 \
                 WHERE attempt_id = ?2",
                params![&now_s, &attempt.attempt_id],
            )
            .map_err(|e| map_sqlite_err(e, "dismiss interrupted attempt"))?;
            set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::SuppressedUnconfirmed)?;
            for &did in &delivery_ids {
                tx.execute(
                    "DELETE FROM wake_retry_exemptions WHERE delivery_id = ?1",
                    params![did as i64],
                )
                .map_err(|e| map_sqlite_err(e, "clear wake_retry_exemption on dismiss"))?;
            }
            record_suppression(
                &tx,
                now,
                &attempt.consumer_id,
                &attempt.session_ref,
                Some(&attempt.attachment_id),
                Some(&attempt.attempt_id),
                "recovered_dismissed",
                None,
                "operator_dismissed",
                &delivery_ids,
            )?;
            (AttemptState::RecoveredDismissed, Some(delivery_ids), None)
        }
        RecoverDisposition::Retry => {
            if !req.verified_old_sender_stopped {
                return Err(ApiError::new(
                    ErrorCode::InvalidPayload,
                    "wake.recover with disposition 'retry' requires verified_old_sender_stopped = true.",
                ));
            }
            if let Some(lease) = load_lease(&tx, &attempt.session_ref)?
                && lease.owner_attachment_id.as_deref() == Some(attempt.attachment_id.as_str())
            {
                return Err(ApiError::new(
                    ErrorCode::LeaseHeldByOther,
                    format!(
                        "Old sender attachment '{}' still holds an active lease; wait for expiry or detach it first.",
                        attempt.attachment_id
                    ),
                ));
            }
            tx.execute(
                "UPDATE wake_attempts \
                 SET state = 'recovered_retried', reason = 'operator_retried', \
                     confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     settled_at = ?1, updated_at = ?1 \
                 WHERE attempt_id = ?2",
                params![&now_s, &attempt.attempt_id],
            )
            .map_err(|e| map_sqlite_err(e, "retry interrupted attempt"))?;
            set_deliveries_wake_status(&tx, &delivery_ids, WakeStatus::Pending)?;
            for &did in &delivery_ids {
                tx.execute(
                    "INSERT OR REPLACE INTO wake_retry_exemptions (delivery_id, consumer_id, granted_at) \
                     VALUES (?1, ?2, ?3)",
                    params![did as i64, &attempt.consumer_id, &now_s],
                )
                .map_err(|e| map_sqlite_err(e, "grant single-use wake_retry_exemption"))?;
            }
            (AttemptState::RecoveredRetried, None, Some(delivery_ids))
        }
    };

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "wake.recover commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(WakeRecoverResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        attempt_id: attempt.attempt_id,
        state: new_state,
        suppressed_delivery_ids: suppressed,
        requeued_delivery_ids: requeued,
    })
}
