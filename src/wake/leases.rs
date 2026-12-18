use chrono::{DateTime, Duration, Utc};
use rusqlite::{OptionalExtension, Transaction, params};
use std::collections::BTreeMap;
use std::str::FromStr;

use crate::config::{CallerContext, ProfileConfig};
use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    AttachMode, AttemptState, ClearStopSource, ConsumerBaseline, HandoffAttemptInfo,
    PROTOCOL_VERSION, ResumeHandoffSeed, SessionAttachRequest, SessionAttachResponse,
    SessionDetachRequest, SessionDetachResponse, SessionHeartbeatRequest, SessionHeartbeatResponse,
    SessionLeaseRole, SessionRebindRequest, SessionRebindResponse, SessionRef, SessionStopResponse,
    WakeStatus,
};
use crate::notice::render_static_notice;
use crate::paths::ProfilePaths;
use crate::store::{
    format_utc_rfc3339_ms, generate_prefixed_id, map_sqlite_err, open_writable_latest_rw,
    tighten_db_sidecar_perms, truncate_to_millis,
};
use crate::validate::{
    sanitize_for_display, validate_confirmation_threshold, validate_confirmation_timeout_seconds,
    validate_consumer_id_list, validate_lease_ttl_seconds, validate_opaque_id,
    validate_session_ref, validate_short_token, validate_store_incarnation_id,
};

use super::{
    consumer_cursor, count_visible_unread, load_attachment, load_attempt_delivery_ids, load_lease,
    open_existing_v3_rw, reconcile_attempts_for_lost_attachment, reconcile_attempts_for_rebind,
    set_deliveries_wake_status, sweep_expired_tx, verify_fenced_attachment,
    verify_store_incarnation,
};

/// Registers or reconnects a live view against `(session_ref, consumer_ids)` and returns a
/// gap-free starting snapshot (`docs/protocol.md` §§2.1, 5.2, 5.3).
pub fn session_attach(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &SessionAttachRequest,
    now: DateTime<Utc>,
) -> Result<SessionAttachResponse> {
    validate_session_ref(&req.session_ref)?;
    let consumer_ids = validate_consumer_id_list(&req.consumer_ids)?;
    validate_short_token("surface_mode", &req.surface_mode, 64)?;
    if let Some(reason) = &req.guard_reason {
        validate_short_token("guard_reason", reason, 128)?;
    }
    if let Some(exp) = &req.expected_store_incarnation_id {
        validate_store_incarnation_id(exp)?;
    }
    let ttl_secs = validate_lease_ttl_seconds(req.lease_ttl_seconds)?;
    validate_confirmation_threshold(req.capabilities.confirmation_threshold)?;
    caller.authorize_session_op(&req.session_ref, Some(&consumer_ids))?;

    let (_shared, mut conn, _meta) = if let Some(exp) = &req.expected_store_incarnation_id {
        open_existing_v3_rw(paths, exp)?
    } else {
        open_writable_latest_rw(paths, now)?
    };
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let lease_exp = truncate_to_millis(now + Duration::seconds(ttl_secs as i64));
    let lease_exp_s = format_utc_rfc3339_ms(lease_exp);
    let lease_exp_ms = lease_exp.timestamp_millis();

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "session.attach begin immediate"))?;

    sweep_expired_tx(&tx, now)?;

    let store_incarnation_id = if let Some(expected) = &req.expected_store_incarnation_id {
        verify_store_incarnation(&tx, expected)?
    } else {
        tx.query_row(
            "SELECT store_incarnation_id FROM store_meta WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "session.attach read store_incarnation_id"))?
    };

    let caps_json = serde_json::to_string(&req.capabilities).map_err(|e| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!("Failed to serialize capabilities: {}", e),
        )
    })?;

    let response = match req.attach_mode {
        AttachMode::OrdinaryReopen => attach_ordinary_reopen(
            &tx,
            req,
            &consumer_ids,
            &caps_json,
            &store_incarnation_id,
            now,
            &now_s,
            &lease_exp_s,
            lease_exp_ms,
        )?,
        AttachMode::Reconnect => attach_reconnect(
            &tx,
            req,
            &consumer_ids,
            &caps_json,
            &store_incarnation_id,
            now,
            &now_s,
            &lease_exp_s,
            lease_exp_ms,
        )?,
        AttachMode::ResumeHandoff => attach_resume_handoff(
            &tx,
            req,
            &consumer_ids,
            &caps_json,
            &store_incarnation_id,
            now,
            &now_s,
            &lease_exp_s,
            lease_exp_ms,
        )?,
    };

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "session.attach commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    Ok(response)
}

#[allow(clippy::too_many_arguments)]
fn attach_ordinary_reopen(
    tx: &Transaction<'_>,
    req: &SessionAttachRequest,
    consumer_ids: &[String],
    caps_json: &str,
    store_incarnation_id: &str,
    now: DateTime<Utc>,
    now_s: &str,
    lease_exp_s: &str,
    lease_exp_ms: i64,
) -> Result<SessionAttachResponse> {
    let attachment_id = generate_prefixed_id("att_")?;
    let continuity_token = generate_prefixed_id("ct_")?;
    let (owner_epoch, role, session_stopped) = acquire_or_join_session_lease(
        tx,
        &req.session_ref,
        &attachment_id,
        now_s,
        lease_exp_s,
        lease_exp_ms,
    )?;

    tx.execute(
        "INSERT INTO attachments \
         (attachment_id, harness, host_profile, session_id, binding_revision, continuity_token, \
          surface_mode, surface_visibility, capabilities_json, local_readiness, guard_reason, \
          requires_reopen, state, lease_expires_at, lease_expires_at_ms, created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6, ?7, ?8, ?9, ?10, 0, 'active', ?11, ?12, ?13, ?13)",
        params![
            &attachment_id,
            &req.session_ref.harness,
            &req.session_ref.host_profile,
            &req.session_ref.session_id,
            &continuity_token,
            &req.surface_mode,
            req.surface_visibility.as_str(),
            caps_json,
            req.local_readiness.as_str(),
            req.guard_reason.as_deref(),
            lease_exp_s,
            lease_exp_ms,
            now_s,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "insert ordinary attachment"))?;

    let mut baselines = BTreeMap::new();
    for cid in consumer_ids {
        let cur = consumer_cursor(tx, cid)?;
        tx.execute(
            "INSERT INTO attachment_baselines (attachment_id, consumer_id, wake_baseline_id) VALUES (?1, ?2, ?3)",
            params![&attachment_id, cid, cur as i64],
        )
        .map_err(|e| map_sqlite_err(e, "insert attachment baseline"))?;
        let unread_count = count_visible_unread(tx, cid, &req.session_ref, None)?;
        baselines.insert(
            cid.clone(),
            ConsumerBaseline {
                wake_baseline_id: cur,
                cursor: cur,
                unread_count,
                new_unread_count: 0,
            },
        );
    }

    let detached_resume_delivery_ids = claim_detached_launch_handoff_tx(
        tx,
        store_incarnation_id,
        &req.session_ref,
        consumer_ids,
        &attachment_id,
        session_stopped,
        now,
        now_s,
        &mut baselines,
    )?;

    Ok(SessionAttachResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_incarnation_id: store_incarnation_id.to_string(),
        attachment_id,
        binding_revision: 1,
        owner_epoch,
        continuity_token,
        session_lease: role,
        lease_expires_at: lease_exp_s.to_string(),
        session_stopped,
        handoff_attempt_id: None,
        handoff_attempt: None,
        detached_resume_delivery_ids,
        baselines,
    })
}

#[allow(clippy::too_many_arguments)]
fn attach_reconnect(
    tx: &Transaction<'_>,
    req: &SessionAttachRequest,
    consumer_ids: &[String],
    caps_json: &str,
    store_incarnation_id: &str,
    now: DateTime<Utc>,
    now_s: &str,
    lease_exp_s: &str,
    lease_exp_ms: i64,
) -> Result<SessionAttachResponse> {
    let token = req.continuity_token.as_deref().ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "attach_mode 'reconnect' requires continuity_token.",
        )
    })?;
    validate_opaque_id("continuity_token", token)?;

    let prev_att_id: Option<String> = tx
        .query_row(
            "SELECT attachment_id FROM attachments WHERE continuity_token = ?1",
            params![token],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "lookup continuity_token"))?;

    let prev_att_id = prev_att_id.ok_or_else(|| {
        ApiError::new(
            ErrorCode::StaleBindingRevision,
            "continuity_token is unknown or superseded; reopen with attach_mode 'ordinary_reopen'.",
        )
    })?;
    let prev = load_attachment(tx, &prev_att_id)?.ok_or_else(|| {
        ApiError::new(
            ErrorCode::StaleBindingRevision,
            "Prior attachment for continuity_token was not found.",
        )
    })?;

    if prev.session_ref != req.session_ref {
        return Err(ApiError::new(
            ErrorCode::SessionMismatch,
            "continuity_token belongs to a different session_ref.",
        ));
    }
    if prev.state == "detached" {
        return Err(ApiError::new(
            ErrorCode::StaleBindingRevision,
            "Attachment was explicitly detached; reopen with attach_mode 'ordinary_reopen'.",
        ));
    }

    let mut prior_baselines: BTreeMap<String, u64> = BTreeMap::new();
    {
        let mut stmt = tx
            .prepare("SELECT consumer_id, wake_baseline_id FROM attachment_baselines WHERE attachment_id = ?1")
            .map_err(|e| map_sqlite_err(e, "prepare prior baselines"))?;
        let rows = stmt
            .query_map(params![&prev.attachment_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?.max(0) as u64,
                ))
            })
            .map_err(|e| map_sqlite_err(e, "query prior baselines"))?;
        for r in rows {
            let (cid, base) = r.map_err(|e| map_sqlite_err(e, "read prior baseline"))?;
            prior_baselines.insert(cid, base);
        }
    }

    // Reconnect preserves baselines only for the exact consumer set previously attached.
    if prior_baselines.len() != consumer_ids.len()
        || !consumer_ids.iter().all(|c| prior_baselines.contains_key(c))
    {
        return Err(ApiError::new(
            ErrorCode::StaleBindingRevision,
            "Reconnect consumer_ids do not match prior attachment bindings; use session.rebind or ordinary_reopen.",
        ));
    }

    let new_rev = prev
        .binding_revision
        .checked_add(1)
        .ok_or_else(|| ApiError::new(ErrorCode::InvalidPayload, "binding_revision overflow."))?;
    let new_token = generate_prefixed_id("ct_")?;

    let lease = load_lease(tx, &req.session_ref)?.ok_or_else(|| {
        ApiError::new(
            ErrorCode::CorruptStore,
            "Missing session_leases row for reconnecting attachment.",
        )
    })?;

    let (owner_epoch, role, kept_uninterrupted_lease) = match lease.owner_attachment_id.as_deref() {
        // Still the active owner (e.g. RPC restarted before lease expired): keep same owner_epoch!
        Some(existing) if existing == prev.attachment_id => {
            tx.execute(
                "UPDATE session_leases SET owner_lease_expires_at = ?1, owner_lease_expires_at_ms = ?2, updated_at = ?3 \
                 WHERE harness = ?4 AND host_profile = ?5 AND session_id = ?6",
                params![
                    lease_exp_s,
                    lease_exp_ms,
                    now_s,
                    &req.session_ref.harness,
                    &req.session_ref.host_profile,
                    &req.session_ref.session_id,
                ],
            )
            .map_err(|e| map_sqlite_err(e, "renew owner lease on reconnect"))?;
            (lease.owner_epoch, SessionLeaseRole::Owner, true)
        }
        // Another live view took ownership while disconnected: rejoin as standby without bumping epoch.
        Some(_) => (lease.owner_epoch, SessionLeaseRole::Standby, false),
        // Vacant lease (expired while disconnected): claim ownership and increment owner_epoch.
        None => {
            let next_epoch = lease.owner_epoch + 1;
            tx.execute(
                "UPDATE session_leases \
                 SET owner_epoch = ?1, owner_attachment_id = ?2, owner_lease_expires_at = ?3, \
                     owner_lease_expires_at_ms = ?4, updated_at = ?5 \
                 WHERE harness = ?6 AND host_profile = ?7 AND session_id = ?8",
                params![
                    next_epoch as i64,
                    &prev.attachment_id,
                    lease_exp_s,
                    lease_exp_ms,
                    now_s,
                    &req.session_ref.harness,
                    &req.session_ref.host_profile,
                    &req.session_ref.session_id,
                ],
            )
            .map_err(|e| map_sqlite_err(e, "reclaim owner lease on reconnect"))?;
            (next_epoch, SessionLeaseRole::Owner, false)
        }
    };

    if kept_uninterrupted_lease {
        // Re-anchor healthy in-flight attempts on this uninterrupted owner attachment to the new
        // binding_revision so report/confirm/turn_settled continue seamlessly across transport reconnect.
        tx.execute(
            "UPDATE wake_attempts SET binding_revision = ?1, updated_at = ?2 \
             WHERE attachment_id = ?3 \
               AND (state IN ('claimed', 'dispatching', 'admitted') OR (state = 'confirmed' AND turn_outcome IS NULL))",
            params![new_rev as i64, now_s, &prev.attachment_id],
        )
        .map_err(|e| map_sqlite_err(e, "re-anchor attempts on uninterrupted reconnect"))?;
    } else {
        // Lease was lost while disconnected: reconcile any residual in-flight attempts before rebinding.
        reconcile_attempts_for_lost_attachment(
            tx,
            now,
            &prev.attachment_id,
            "reconnect_after_lease_loss",
        )?;
    }

    tx.execute(
        "UPDATE attachments \
         SET binding_revision = ?1, continuity_token = ?2, surface_mode = ?3, surface_visibility = ?4, \
             capabilities_json = ?5, local_readiness = ?6, guard_reason = ?7, state = 'active', \
             lease_expires_at = ?8, lease_expires_at_ms = ?9, updated_at = ?10 \
         WHERE attachment_id = ?11",
        params![
            new_rev as i64,
            &new_token,
            &req.surface_mode,
            req.surface_visibility.as_str(),
            caps_json,
            req.local_readiness.as_str(),
            req.guard_reason.as_deref(),
            lease_exp_s,
            lease_exp_ms,
            now_s,
            &prev.attachment_id,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "update attachment on reconnect"))?;

    let mut baselines = BTreeMap::new();
    for cid in consumer_ids {
        let base = prior_baselines[cid];
        let cur = consumer_cursor(tx, cid)?;
        let unread_count = count_visible_unread(tx, cid, &req.session_ref, None)?;
        let new_unread_count = count_visible_unread(tx, cid, &req.session_ref, Some(base))?;
        baselines.insert(
            cid.clone(),
            ConsumerBaseline {
                wake_baseline_id: base,
                cursor: cur,
                unread_count,
                new_unread_count,
            },
        );
    }

    let detached_resume_delivery_ids = claim_detached_launch_handoff_tx(
        tx,
        store_incarnation_id,
        &req.session_ref,
        consumer_ids,
        &prev.attachment_id,
        lease.session_stopped,
        now,
        now_s,
        &mut baselines,
    )?;

    Ok(SessionAttachResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_incarnation_id: store_incarnation_id.to_string(),
        attachment_id: prev.attachment_id,
        binding_revision: new_rev,
        owner_epoch,
        continuity_token: new_token,
        session_lease: role,
        lease_expires_at: lease_exp_s.to_string(),
        session_stopped: lease.session_stopped,
        handoff_attempt_id: None,
        handoff_attempt: None,
        detached_resume_delivery_ids,
        baselines,
    })
}

#[allow(clippy::too_many_arguments)]
fn attach_resume_handoff(
    tx: &Transaction<'_>,
    req: &SessionAttachRequest,
    consumer_ids: &[String],
    caps_json: &str,
    store_incarnation_id: &str,
    now: DateTime<Utc>,
    now_s: &str,
    lease_exp_s: &str,
    lease_exp_ms: i64,
) -> Result<SessionAttachResponse> {
    let token = req.handoff_token.as_deref().ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            "attach_mode 'resume_handoff' requires handoff_token.",
        )
    })?;
    validate_opaque_id("handoff_token", token)?;

    #[allow(clippy::type_complexity)]
    let row: Option<(String, String, String, String, String, i64, i64, Option<String>)> = tx
        .query_row(
            "SELECT attempt_id, consumer_id, harness, host_profile, session_id, owner_epoch, expires_at_ms, consumed_at \
             FROM wake_handoffs WHERE handoff_token = ?1",
            params![token],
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
        .map_err(|e| map_sqlite_err(e, "lookup handoff_token"))?;

    let (attempt_id, ho_consumer, h, hp, sid, ho_epoch, exp_ms, consumed_at) =
        row.ok_or_else(|| ApiError::new(ErrorCode::NotFound, "handoff_token not found."))?;

    let ho_sr = SessionRef {
        harness: h,
        host_profile: hp,
        session_id: sid,
    };
    if ho_sr != req.session_ref {
        return Err(ApiError::new(
            ErrorCode::SessionMismatch,
            "handoff_token is bound to a different session_ref.",
        ));
    }
    if consumed_at.is_some() || exp_ms <= now.timestamp_millis() {
        return Err(ApiError::new(
            ErrorCode::StaleAttempt,
            "handoff_token has already been consumed or expired.",
        ));
    }
    if !consumer_ids.iter().any(|c| c == &ho_consumer) {
        return Err(ApiError::new(
            ErrorCode::ConsumerUnauthorized,
            format!(
                "resume_handoff must include handoff consumer '{}'.",
                sanitize_for_display(&ho_consumer)
            ),
        ));
    }

    let lease = load_lease(tx, &req.session_ref)?.ok_or_else(|| {
        ApiError::new(
            ErrorCode::CorruptStore,
            "Missing session_leases row for handoff.",
        )
    })?;
    if lease.session_stopped {
        return Err(ApiError::new(
            ErrorCode::SessionStopped,
            "Session is stopped; resume_handoff cannot bypass session_stopped.",
        ));
    }
    if lease.owner_epoch != ho_epoch as u64 {
        return Err(ApiError::new(
            ErrorCode::StaleOwnerEpoch,
            format!(
                "Handoff owner_epoch {} is superseded by active owner_epoch {}.",
                ho_epoch, lease.owner_epoch
            ),
        ));
    }

    let attempt_meta: Option<(String, String, Option<String>)> = tx
        .query_row(
            "SELECT wake_nonce, state, occurrence_id FROM wake_attempts WHERE attempt_id = ?1",
            params![&attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "load handoff wake_attempt"))?;
    let (wake_nonce, attempt_state_s, attempt_occ_id) = attempt_meta.ok_or_else(|| {
        ApiError::new(
            ErrorCode::StaleAttempt,
            "Handed-off wake_attempt no longer exists.",
        )
    })?;
    let attempt_state = AttemptState::from_str(&attempt_state_s)?;
    if !matches!(
        attempt_state,
        AttemptState::Claimed | AttemptState::Dispatching
    ) {
        return Err(ApiError::new(
            ErrorCode::StaleAttempt,
            format!(
                "Handed-off wake attempt '{}' is in state '{}', expected 'claimed' or 'dispatching'.",
                attempt_id,
                attempt_state.as_str()
            ),
        ));
    }
    let delivery_ids = load_attempt_delivery_ids(tx, &attempt_id)?;
    let unread_count = count_visible_unread(tx, &ho_consumer, &req.session_ref, None)?;
    let notice_text = render_static_notice(&attempt_id, &ho_consumer, unread_count, &delivery_ids)?;

    let attachment_id = generate_prefixed_id("att_")?;
    let continuity_token = generate_prefixed_id("ct_")?;

    tx.execute(
        "UPDATE wake_handoffs SET consumed_at = ?1, consumed_by_attachment_id = ?2 WHERE handoff_token = ?3 AND consumed_at IS NULL",
        params![now_s, &attachment_id, token],
    )
    .map_err(|e| map_sqlite_err(e, "consume handoff_token"))?;

    // Detach any launcher attachment row previously holding the lease so its expiry sweep cannot
    // interfere with the child's transferred attempt.
    if let Some(prev_owner) = &lease.owner_attachment_id {
        tx.execute(
            "UPDATE attachments SET state = 'detached', detached_at = ?1, updated_at = ?1 \
             WHERE attachment_id = ?2 AND state = 'active'",
            params![now_s, prev_owner],
        )
        .map_err(|e| map_sqlite_err(e, "detach launcher attachment on handoff"))?;
    }

    tx.execute(
        "INSERT INTO attachments \
         (attachment_id, harness, host_profile, session_id, binding_revision, continuity_token, \
          surface_mode, surface_visibility, capabilities_json, local_readiness, guard_reason, \
          requires_reopen, state, lease_expires_at, lease_expires_at_ms, created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6, ?7, ?8, ?9, ?10, 0, 'active', ?11, ?12, ?13, ?13)",
        params![
            &attachment_id,
            &req.session_ref.harness,
            &req.session_ref.host_profile,
            &req.session_ref.session_id,
            &continuity_token,
            &req.surface_mode,
            req.surface_visibility.as_str(),
            caps_json,
            req.local_readiness.as_str(),
            req.guard_reason.as_deref(),
            lease_exp_s,
            lease_exp_ms,
            now_s,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "insert handoff child attachment"))?;

    // Transfer ownership of the session lease and handed-off attempt at the same owner_epoch.
    tx.execute(
        "UPDATE session_leases \
         SET owner_attachment_id = ?1, owner_lease_expires_at = ?2, owner_lease_expires_at_ms = ?3, updated_at = ?4 \
         WHERE harness = ?5 AND host_profile = ?6 AND session_id = ?7",
        params![
            &attachment_id,
            lease_exp_s,
            lease_exp_ms,
            now_s,
            &req.session_ref.harness,
            &req.session_ref.host_profile,
            &req.session_ref.session_id,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "transfer lease to handoff child"))?;

    tx.execute(
        "UPDATE wake_attempts SET attachment_id = ?1, binding_revision = 1, updated_at = ?2 WHERE attempt_id = ?3",
        params![&attachment_id, now_s, &attempt_id],
    )
    .map_err(|e| map_sqlite_err(e, "transfer attempt to handoff child"))?;

    let mut baselines = BTreeMap::new();
    for cid in consumer_ids {
        let cur = consumer_cursor(tx, cid)?;
        tx.execute(
            "INSERT INTO attachment_baselines (attachment_id, consumer_id, wake_baseline_id) VALUES (?1, ?2, ?3)",
            params![&attachment_id, cid, cur as i64],
        )
        .map_err(|e| map_sqlite_err(e, "insert handoff child baseline"))?;
        let unread_count = count_visible_unread(tx, cid, &req.session_ref, None)?;
        baselines.insert(
            cid.clone(),
            ConsumerBaseline {
                wake_baseline_id: cur,
                cursor: cur,
                unread_count,
                new_unread_count: 0,
            },
        );
    }

    let handoff_info = HandoffAttemptInfo {
        attempt_id: attempt_id.clone(),
        consumer_id: ho_consumer,
        occurrence_id: attempt_occ_id.unwrap_or_default(),
        wake_nonce,
        delivery_ids,
        notice_text,
        state: attempt_state,
    };

    Ok(SessionAttachResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_incarnation_id: store_incarnation_id.to_string(),
        attachment_id,
        binding_revision: 1,
        owner_epoch: ho_epoch as u64,
        continuity_token,
        session_lease: SessionLeaseRole::Owner,
        lease_expires_at: lease_exp_s.to_string(),
        session_stopped: false,
        handoff_attempt_id: Some(attempt_id),
        handoff_attempt: Some(handoff_info),
        detached_resume_delivery_ids: None,
        baselines,
    })
}

/// If a detached interactive resume launch is currently awaiting attach for `sr`, marks it
/// `attached`, hands off the triggering delivery plus any other eligible same-session
/// `resume_if_closed` deliveries whose active unexpired grants were deferred while that launch
/// was in flight (consuming those grants so closing the reopened tab never opens a second tab),
/// records them in `wake_retry_exemptions` without replaying unrelated older unread backlog,
/// and returns the sorted handed-off delivery IDs.
#[allow(clippy::too_many_arguments)]
fn claim_detached_launch_handoff_tx(
    tx: &Transaction<'_>,
    store_incarnation_id: &str,
    sr: &SessionRef,
    consumer_ids: &[String],
    attachment_id: &str,
    session_stopped: bool,
    now: DateTime<Utc>,
    now_s: &str,
    baselines: &mut BTreeMap<String, ConsumerBaseline>,
) -> Result<Option<Vec<u64>>> {
    let active: Option<(String, i64, String)> = tx
        .query_row(
            "SELECT launch_id, delivery_id, consumer_id \
             FROM resume_detached_launches \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
               AND state IN ('spawning', 'awaiting_attach') \
             ORDER BY created_at_unix_ms ASC LIMIT 1",
            params![&sr.harness, &sr.host_profile, &sr.session_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "lookup active detached launch on attach"))?;

    let Some((launch_id, trigger_delivery_id_i64, launch_consumer_id)) = active else {
        return Ok(None);
    };

    tx.execute(
        "UPDATE resume_detached_launches \
         SET state = 'attached', attached_attachment_id = ?1, updated_at = ?2, finished_at = ?2 \
         WHERE launch_id = ?3 AND state IN ('spawning', 'awaiting_attach')",
        params![attachment_id, now_s, &launch_id],
    )
    .map_err(|e| map_sqlite_err(e, "mark detached launch attached"))?;

    tx.execute(
        "UPDATE resume_launch_log \
         SET outcome = 'detached_attached', finished_at = ?1 \
         WHERE launch_id = ?2",
        params![now_s, &launch_id],
    )
    .map_err(|e| map_sqlite_err(e, "update detached launch log on attach"))?;

    if session_stopped {
        return Ok(None);
    }

    let mut handoff_targets: BTreeMap<u64, String> = BTreeMap::new();

    if consumer_ids.iter().any(|c| c == &launch_consumer_id) {
        let pending_unread: bool = tx
            .query_row(
                "SELECT 1 FROM deliveries \
                 WHERE delivery_id = ?1 AND consumer_id = ?2 \
                   AND acked_at IS NULL AND wake_status = 'pending'",
                params![trigger_delivery_id_i64, &launch_consumer_id],
                |_| Ok(true),
            )
            .optional()
            .map_err(|e| map_sqlite_err(e, "check detached resume delivery eligibility"))?
            .unwrap_or(false);
        if pending_unread && trigger_delivery_id_i64 > 0 {
            handoff_targets.insert(trigger_delivery_id_i64 as u64, launch_consumer_id);
        }
    }

    // Also hand off all other eligible same-session `resume_if_closed` deliveries whose
    // active, unexpired, within-grace grants were deferred while this detached launch was
    // in flight, consuming their grants so closing this tab never triggers a duplicate launch.
    let now_ms = now.timestamp_millis();
    let mut deferred_grants: Vec<(String, u64, String)> = Vec::new();
    {
        let mut stmt = tx
            .prepare(
                "SELECT g.grant_id, d.delivery_id, d.consumer_id \
                 FROM resume_grants g \
                 JOIN timers t ON t.timer_id = g.timer_id \
                 JOIN deliveries d ON d.occurrence_id = g.occurrence_id \
                 WHERE g.state = 'active' \
                   AND g.store_incarnation_id = ?1 \
                   AND g.pinned_harness = ?2 \
                   AND g.pinned_host_profile = ?3 \
                   AND g.pinned_session_id = ?4 \
                   AND g.grant_expires_at_unix_ms >= ?5 \
                   AND t.grace_until_unix_ms >= ?5 \
                   AND d.target_kind = 'session' \
                   AND d.pinned_harness = ?2 \
                   AND d.pinned_host_profile = ?3 \
                   AND d.pinned_session_id = ?4 \
                   AND d.effective_policy = 'resume_if_closed' \
                   AND d.acked_at IS NULL \
                   AND d.wake_status = 'pending' \
                 ORDER BY d.delivery_id ASC",
            )
            .map_err(|e| map_sqlite_err(e, "prepare deferred detached resume handoff lookup"))?;
        let rows = stmt
            .query_map(
                params![
                    store_incarnation_id,
                    &sr.harness,
                    &sr.host_profile,
                    &sr.session_id,
                    now_ms,
                ],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )
            .map_err(|e| map_sqlite_err(e, "query deferred detached resume handoff candidates"))?;
        for r in rows {
            let (grant_id, did_i64, cid) =
                r.map_err(|e| map_sqlite_err(e, "read deferred detached resume handoff row"))?;
            if did_i64 > 0 && consumer_ids.iter().any(|c| c == &cid) {
                deferred_grants.push((grant_id, did_i64 as u64, cid));
            }
        }
    }

    for (grant_id, did, cid) in deferred_grants {
        let consumed = tx
            .execute(
                "UPDATE resume_grants SET state = 'consumed', consumed_at = ?1 \
                 WHERE grant_id = ?2 AND state = 'active'",
                params![now_s, &grant_id],
            )
            .map_err(|e| map_sqlite_err(e, "consume deferred detached resume grant on handoff"))?;
        if consumed == 1 {
            handoff_targets.insert(did, cid);
        }
    }

    if handoff_targets.is_empty() {
        return Ok(None);
    }

    let mut handed_off = Vec::with_capacity(handoff_targets.len());
    for (delivery_id, cid) in handoff_targets {
        let inserted = tx
            .execute(
                "INSERT INTO wake_retry_exemptions (delivery_id, consumer_id, granted_at) \
                 VALUES (?1, ?2, ?3) \
                 ON CONFLICT(delivery_id) DO NOTHING",
                params![delivery_id as i64, &cid, now_s],
            )
            .map_err(|e| map_sqlite_err(e, "grant wake_retry_exemption for detached resume"))?;

        if inserted > 0
            && let Some(baseline) = baselines.get_mut(&cid)
            && delivery_id <= baseline.wake_baseline_id
        {
            baseline.new_unread_count = baseline.new_unread_count.saturating_add(1);
        }
        handed_off.push(delivery_id);
    }

    Ok(Some(handed_off))
}

fn acquire_or_join_session_lease(
    tx: &Transaction<'_>,
    sr: &SessionRef,
    attachment_id: &str,
    now_s: &str,
    lease_exp_s: &str,
    lease_exp_ms: i64,
) -> Result<(u64, SessionLeaseRole, bool)> {
    match load_lease(tx, sr)? {
        None => {
            tx.execute(
                "INSERT INTO session_leases \
                 (harness, host_profile, session_id, owner_epoch, owner_attachment_id, \
                  owner_lease_expires_at, owner_lease_expires_at_ms, session_stopped, updated_at) \
                 VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, 0, ?7)",
                params![
                    &sr.harness,
                    &sr.host_profile,
                    &sr.session_id,
                    attachment_id,
                    lease_exp_s,
                    lease_exp_ms,
                    now_s,
                ],
            )
            .map_err(|e| map_sqlite_err(e, "insert initial session lease"))?;
            Ok((1, SessionLeaseRole::Owner, false))
        }
        Some(existing) if existing.owner_attachment_id.is_some() => {
            // Standby attach invariant: NEVER increment owner_epoch while a healthy owner holds the lease!
            Ok((
                existing.owner_epoch,
                SessionLeaseRole::Standby,
                existing.session_stopped,
            ))
        }
        Some(existing) => {
            let next_epoch = existing.owner_epoch + 1;
            tx.execute(
                "UPDATE session_leases \
                 SET owner_epoch = ?1, owner_attachment_id = ?2, owner_lease_expires_at = ?3, \
                     owner_lease_expires_at_ms = ?4, updated_at = ?5 \
                 WHERE harness = ?6 AND host_profile = ?7 AND session_id = ?8",
                params![
                    next_epoch as i64,
                    attachment_id,
                    lease_exp_s,
                    lease_exp_ms,
                    now_s,
                    &sr.harness,
                    &sr.host_profile,
                    &sr.session_id,
                ],
            )
            .map_err(|e| map_sqlite_err(e, "promote new attachment to owner"))?;
            Ok((
                next_epoch,
                SessionLeaseRole::Owner,
                existing.session_stopped,
            ))
        }
    }
}

/// Renews an attachment's lease, optionally updates local readiness/visibility guards, and
/// optionally promotes a standby attachment to `owner` (incrementing `owner_epoch`) once the
/// previous owner has detached or expired (`docs/protocol.md` §5.2).
pub fn session_heartbeat(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &SessionHeartbeatRequest,
    now: DateTime<Utc>,
) -> Result<SessionHeartbeatResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;
    if let Some(reason) = &req.guard_reason {
        validate_short_token("guard_reason", reason, 128)?;
    }
    let ttl_secs = validate_lease_ttl_seconds(req.lease_ttl_seconds)?;

    let (_shared, mut conn, _meta) =
        open_existing_v3_rw(paths, &req.expected_store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let lease_exp = truncate_to_millis(now + Duration::seconds(ttl_secs as i64));
    let lease_exp_s = format_utc_rfc3339_ms(lease_exp);
    let lease_exp_ms = lease_exp.timestamp_millis();

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "session.heartbeat begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let (att, lease) = verify_fenced_attachment(
        &tx,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    )?;
    caller.authorize_session_op(&att.session_ref, None)?;
    authorize_attachment_consumers_in_tx(&tx, caller, &att.attachment_id)?;

    let new_readiness = req.local_readiness.unwrap_or(att.local_readiness);
    let new_guard_reason = if req.local_readiness == Some(crate::model::LocalReadiness::Ready)
        && req.guard_reason.is_none()
    {
        None
    } else if req.guard_reason.is_some() {
        req.guard_reason.clone()
    } else {
        att.guard_reason.clone()
    };
    let new_visibility = req.surface_visibility.unwrap_or(att.surface_visibility);

    let (final_epoch, final_role) = match lease.owner_attachment_id.as_deref() {
        Some(owner_id) if owner_id == att.attachment_id => {
            tx.execute(
                "UPDATE session_leases \
                 SET owner_lease_expires_at = ?1, owner_lease_expires_at_ms = ?2, updated_at = ?3 \
                 WHERE harness = ?4 AND host_profile = ?5 AND session_id = ?6",
                params![
                    &lease_exp_s,
                    lease_exp_ms,
                    &now_s,
                    &att.session_ref.harness,
                    &att.session_ref.host_profile,
                    &att.session_ref.session_id,
                ],
            )
            .map_err(|e| map_sqlite_err(e, "renew owner lease"))?;
            (lease.owner_epoch, SessionLeaseRole::Owner)
        }
        Some(other_owner) => {
            if req.request_ownership {
                return Err(ApiError::new(
                    ErrorCode::LeaseHeldByOther,
                    format!(
                        "Session '{}/{}/{}' is currently owned by attachment '{}' (owner_epoch {}).",
                        sanitize_for_display(&att.session_ref.harness),
                        sanitize_for_display(&att.session_ref.host_profile),
                        sanitize_for_display(&att.session_ref.session_id),
                        sanitize_for_display(other_owner),
                        lease.owner_epoch,
                    ),
                ));
            }
            (lease.owner_epoch, SessionLeaseRole::Standby)
        }
        None => {
            if req.request_ownership {
                let next_epoch = lease.owner_epoch + 1;
                tx.execute(
                    "UPDATE session_leases \
                     SET owner_epoch = ?1, owner_attachment_id = ?2, owner_lease_expires_at = ?3, \
                         owner_lease_expires_at_ms = ?4, updated_at = ?5 \
                     WHERE harness = ?6 AND host_profile = ?7 AND session_id = ?8",
                    params![
                        next_epoch as i64,
                        &att.attachment_id,
                        &lease_exp_s,
                        lease_exp_ms,
                        &now_s,
                        &att.session_ref.harness,
                        &att.session_ref.host_profile,
                        &att.session_ref.session_id,
                    ],
                )
                .map_err(|e| map_sqlite_err(e, "promote standby to owner"))?;
                (next_epoch, SessionLeaseRole::Owner)
            } else {
                (lease.owner_epoch, SessionLeaseRole::Standby)
            }
        }
    };

    tx.execute(
        "UPDATE attachments \
         SET local_readiness = ?1, guard_reason = ?2, surface_visibility = ?3, \
             lease_expires_at = ?4, lease_expires_at_ms = ?5, updated_at = ?6 \
         WHERE attachment_id = ?7",
        params![
            new_readiness.as_str(),
            new_guard_reason.as_deref(),
            new_visibility.as_str(),
            &lease_exp_s,
            lease_exp_ms,
            &now_s,
            &att.attachment_id,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "update attachment heartbeat"))?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "session.heartbeat commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(SessionHeartbeatResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        attachment_id: att.attachment_id,
        binding_revision: att.binding_revision,
        owner_epoch: final_epoch,
        session_lease: final_role,
        lease_expires_at: lease_exp_s,
        local_readiness: new_readiness,
        session_stopped: lease.session_stopped,
    })
}

/// Reassigns an attachment's `consumer_ids`, incrementing `binding_revision` to immediately fence
/// in-flight calls targeting the previous binding (`docs/protocol.md` §2.3).
pub fn session_rebind(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &SessionRebindRequest,
    now: DateTime<Utc>,
) -> Result<SessionRebindResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;
    let consumer_ids = validate_consumer_id_list(&req.consumer_ids)?;

    let (_shared, mut conn, _meta) =
        open_existing_v3_rw(paths, &req.expected_store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "session.rebind begin immediate"))?;

    let store_incarnation_id = verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let (att, lease) = verify_fenced_attachment(
        &tx,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    )?;
    caller.authorize_session_op(&att.session_ref, Some(&consumer_ids))?;
    authorize_attachment_consumers_in_tx(&tx, caller, &att.attachment_id)?;

    let new_rev = att
        .binding_revision
        .checked_add(1)
        .ok_or_else(|| ApiError::new(ErrorCode::InvalidPayload, "binding_revision overflow."))?;

    // Reconcile attempts for removed consumers (or all attempts when requires_reopen=true),
    // and re-anchor retained consumers' healthy in-flight attempts to new_rev.
    reconcile_attempts_for_rebind(
        &tx,
        now,
        &att.attachment_id,
        &consumer_ids,
        req.requires_reopen,
        new_rev,
    )?;

    tx.execute(
        "UPDATE attachments SET binding_revision = ?1, requires_reopen = ?2, updated_at = ?3 WHERE attachment_id = ?4",
        params![
            new_rev as i64,
            if req.requires_reopen { 1 } else { 0 },
            &now_s,
            &att.attachment_id,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "bump binding_revision on rebind"))?;

    tx.execute(
        "DELETE FROM attachment_baselines WHERE attachment_id = ?1",
        params![&att.attachment_id],
    )
    .map_err(|e| map_sqlite_err(e, "replace attachment baselines"))?;

    let mut baselines = BTreeMap::new();
    for cid in &consumer_ids {
        let cur = consumer_cursor(&tx, cid)?;
        tx.execute(
            "INSERT INTO attachment_baselines (attachment_id, consumer_id, wake_baseline_id) VALUES (?1, ?2, ?3)",
            params![&att.attachment_id, cid, cur as i64],
        )
        .map_err(|e| map_sqlite_err(e, "insert rebind baseline"))?;
        let unread_count = count_visible_unread(&tx, cid, &att.session_ref, None)?;
        baselines.insert(
            cid.clone(),
            ConsumerBaseline {
                wake_baseline_id: cur,
                cursor: cur,
                unread_count,
                new_unread_count: 0,
            },
        );
    }

    let role = if lease.owner_attachment_id.as_deref() == Some(att.attachment_id.as_str()) {
        SessionLeaseRole::Owner
    } else {
        SessionLeaseRole::Standby
    };

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "session.rebind commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(SessionRebindResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        store_incarnation_id,
        attachment_id: att.attachment_id,
        binding_revision: new_rev,
        owner_epoch: lease.owner_epoch,
        session_lease: role,
        requires_reopen: req.requires_reopen,
        baselines,
    })
}

/// Cleanly detaches a live view, releasing the session lease if held and reconciling any
/// in-flight attempt safely (`claimed -> deferred`, `dispatching|admitted -> interrupted`).
pub fn session_detach(
    paths: &ProfilePaths,
    caller: &CallerContext,
    req: &SessionDetachRequest,
    now: DateTime<Utc>,
) -> Result<SessionDetachResponse> {
    validate_store_incarnation_id(&req.expected_store_incarnation_id)?;
    validate_opaque_id("attachment_id", &req.attachment_id)?;
    if let Some(reason) = &req.reason {
        validate_short_token("reason", reason, 128)?;
    }

    let (_shared, mut conn, _meta) =
        open_existing_v3_rw(paths, &req.expected_store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "session.detach begin immediate"))?;

    verify_store_incarnation(&tx, &req.expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let (att, lease) = verify_fenced_attachment(
        &tx,
        &req.attachment_id,
        req.binding_revision,
        req.owner_epoch,
    )?;
    caller.authorize_session_op(&att.session_ref, None)?;
    authorize_attachment_consumers_in_tx(&tx, caller, &att.attachment_id)?;

    let released = lease.owner_attachment_id.as_deref() == Some(att.attachment_id.as_str());
    if released {
        tx.execute(
            "UPDATE session_leases \
             SET owner_attachment_id = NULL, owner_lease_expires_at = NULL, owner_lease_expires_at_ms = NULL, updated_at = ?1 \
             WHERE harness = ?2 AND host_profile = ?3 AND session_id = ?4",
            params![
                &now_s,
                &att.session_ref.harness,
                &att.session_ref.host_profile,
                &att.session_ref.session_id,
            ],
        )
        .map_err(|e| map_sqlite_err(e, "release owner lease on detach"))?;
    }

    tx.execute(
        "UPDATE attachments SET state = 'detached', detached_at = ?1, updated_at = ?1 WHERE attachment_id = ?2",
        params![&now_s, &att.attachment_id],
    )
    .map_err(|e| map_sqlite_err(e, "mark attachment detached"))?;

    let reason = req.reason.as_deref().unwrap_or("attachment_detached");
    reconcile_attempts_for_lost_attachment(&tx, now, &att.attachment_id, reason)?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "session.detach commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(SessionDetachResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        session_lease_released: released,
    })
}

/// For attachment-local mutations (`session.heartbeat`, `session.rebind`, `session.detach`),
/// enforces a `BoundAdapter`'s consumer allowlist against the target attachment's own bindings
/// (not unrelated views on the same session).
fn authorize_attachment_consumers_in_tx(
    tx: &Transaction<'_>,
    caller: &CallerContext,
    attachment_id: &str,
) -> Result<()> {
    let CallerContext::BoundAdapter {
        harness,
        allowed_consumers: Some(allowed),
        session_ref: _,
    } = caller
    else {
        return Ok(());
    };

    let mut stmt = tx
        .prepare("SELECT consumer_id FROM attachment_baselines WHERE attachment_id = ?1")
        .map_err(|e| map_sqlite_err(e, "prepare attachment bound consumers check"))?;
    let rows = stmt
        .query_map(params![attachment_id], |row| row.get::<_, String>(0))
        .map_err(|e| map_sqlite_err(e, "query attachment bound consumers"))?;
    let mut bound = Vec::new();
    for r in rows {
        bound.push(r.map_err(|e| map_sqlite_err(e, "read attachment bound consumer"))?);
    }

    if bound.is_empty() || bound.iter().any(|c| !allowed.iter().any(|a| a == c)) {
        return Err(ApiError::new(
            ErrorCode::ConsumerUnauthorized,
            format!(
                "Bound adapter '{}' is not authorized to mutate attachment '{}' bound outside its consumer allowlist.",
                sanitize_for_display(harness),
                sanitize_for_display(attachment_id),
            ),
        ));
    }
    Ok(())
}

fn authorize_session_consumers_in_tx(
    tx: &Transaction<'_>,
    caller: &CallerContext,
    session_ref: &SessionRef,
) -> Result<()> {
    let CallerContext::BoundAdapter {
        harness,
        allowed_consumers: Some(allowed),
        session_ref: _,
    } = caller
    else {
        return Ok(());
    };

    let load_bound = |active_only: bool| -> Result<Vec<String>> {
        let sql = if active_only {
            "SELECT DISTINCT ab.consumer_id \
             FROM attachment_baselines ab \
             JOIN attachments a ON a.attachment_id = ab.attachment_id \
             WHERE a.harness = ?1 AND a.host_profile = ?2 AND a.session_id = ?3 AND a.state = 'active'"
        } else {
            "SELECT DISTINCT ab.consumer_id \
             FROM attachment_baselines ab \
             JOIN attachments a ON a.attachment_id = ab.attachment_id \
             WHERE a.harness = ?1 AND a.host_profile = ?2 AND a.session_id = ?3"
        };
        let mut stmt = tx
            .prepare(sql)
            .map_err(|e| map_sqlite_err(e, "prepare session bound consumers check"))?;
        let rows = stmt
            .query_map(
                params![
                    &session_ref.harness,
                    &session_ref.host_profile,
                    &session_ref.session_id
                ],
                |row| row.get::<_, String>(0),
            )
            .map_err(|e| map_sqlite_err(e, "query session bound consumers"))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| map_sqlite_err(e, "read session bound consumer"))?);
        }
        Ok(out)
    };

    let mut bound = load_bound(true)?;
    if bound.is_empty() {
        bound = load_bound(false)?;
    }
    if bound.is_empty() || bound.iter().any(|cid| !allowed.iter().any(|a| a == cid)) {
        return Err(ApiError::new(
            ErrorCode::ConsumerUnauthorized,
            format!(
                "Bound adapter '{}' is not authorized to mutate session '{}/{}/{}' outside its consumer allowlist.",
                sanitize_for_display(harness),
                sanitize_for_display(&session_ref.harness),
                sanitize_for_display(&session_ref.host_profile),
                sanitize_for_display(&session_ref.session_id),
            ),
        ));
    }
    Ok(())
}

/// Persists session-scoped Stop/Interrupt pause on `session_ref` so neither standby failover,
/// view reload, nor closed-session resume can bypass it (`docs/protocol.md` §5.3).
pub fn session_stop(
    paths: &ProfilePaths,
    caller: &CallerContext,
    expected_store_incarnation_id: &str,
    session_ref: &SessionRef,
    reason: Option<&str>,
    now: DateTime<Utc>,
) -> Result<SessionStopResponse> {
    validate_store_incarnation_id(expected_store_incarnation_id)?;
    validate_session_ref(session_ref)?;
    if let Some(r) = reason {
        validate_short_token("reason", r, 128)?;
    }
    caller.authorize_session_op(session_ref, None)?;

    let (_shared, mut conn, _meta) = open_existing_v3_rw(paths, expected_store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let reason_s = reason.unwrap_or("user_stopped").to_string();

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "session.stop begin immediate"))?;

    verify_store_incarnation(&tx, expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;
    authorize_session_consumers_in_tx(&tx, caller, session_ref)?;

    if load_lease(&tx, session_ref)?.is_none() {
        tx.execute(
            "INSERT INTO session_leases \
             (harness, host_profile, session_id, owner_epoch, session_stopped, stopped_reason, stopped_at, updated_at) \
             VALUES (?1, ?2, ?3, 0, 1, ?4, ?5, ?5)",
            params![
                &session_ref.harness,
                &session_ref.host_profile,
                &session_ref.session_id,
                &reason_s,
                &now_s,
            ],
        )
        .map_err(|e| map_sqlite_err(e, "insert stopped session lease"))?;
    } else {
        tx.execute(
            "UPDATE session_leases \
             SET session_stopped = 1, stopped_reason = ?1, stopped_at = ?2, updated_at = ?2 \
             WHERE harness = ?3 AND host_profile = ?4 AND session_id = ?5",
            params![
                &reason_s,
                &now_s,
                &session_ref.harness,
                &session_ref.host_profile,
                &session_ref.session_id,
            ],
        )
        .map_err(|e| map_sqlite_err(e, "set session_stopped"))?;
    }

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "session.stop commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(SessionStopResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        session_ref: session_ref.clone(),
        session_stopped: true,
        stopped_at: Some(now_s),
        stopped_reason: Some(reason_s),
    })
}

/// Clears `session_stopped` only on an observed human-authored turn or explicit operator clear
/// (`docs/protocol.md` §5.3).
pub fn session_clear_stop(
    paths: &ProfilePaths,
    caller: &CallerContext,
    expected_store_incarnation_id: &str,
    session_ref: &SessionRef,
    source: ClearStopSource,
    now: DateTime<Utc>,
) -> Result<SessionStopResponse> {
    validate_store_incarnation_id(expected_store_incarnation_id)?;
    validate_session_ref(session_ref)?;
    if source == ClearStopSource::OperatorClear {
        caller.authorize_wake_recover()?;
    } else {
        caller.authorize_session_op(session_ref, None)?;
    }

    let (_shared, mut conn, _meta) = open_existing_v3_rw(paths, expected_store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "session.clear_stop begin immediate"))?;

    verify_store_incarnation(&tx, expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;
    if source != ClearStopSource::OperatorClear {
        authorize_session_consumers_in_tx(&tx, caller, session_ref)?;
    }

    if load_lease(&tx, session_ref)?.is_none() {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            format!(
                "Session '{}/{}/{}' has no recorded lease state.",
                sanitize_for_display(&session_ref.harness),
                sanitize_for_display(&session_ref.host_profile),
                sanitize_for_display(&session_ref.session_id),
            ),
        ));
    }

    tx.execute(
        "UPDATE session_leases \
         SET session_stopped = 0, stopped_reason = NULL, stopped_at = NULL, updated_at = ?1 \
         WHERE harness = ?2 AND host_profile = ?3 AND session_id = ?4",
        params![
            &now_s,
            &session_ref.harness,
            &session_ref.host_profile,
            &session_ref.session_id,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "clear session_stopped"))?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "session.clear_stop commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(SessionStopResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        session_ref: session_ref.clone(),
        session_stopped: false,
        stopped_at: None,
        stopped_reason: None,
    })
}

/// Mints a single-use `handoff_token` for one session-pinned occurrence so a scheduled resume
/// hands off only its specific claimed occurrence without replaying unrelated inbox backlog
/// (`docs/protocol.md` §§5.3, 6.4).
///
/// Experimental AW-12 launcher groundwork (library-only until AW-12 wires closed-session resume).
/// Strictly gated on an active, unexpired `resume_grant` and inclusive `grace_until` deadline.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn create_resume_handoff(
    paths: &ProfilePaths,
    caller: &CallerContext,
    expected_store_incarnation_id: &str,
    launcher_id: &str,
    consumer_id: &str,
    occurrence_id: &str,
    session_ref: &SessionRef,
    handoff_ttl_seconds: Option<u64>,
    now: DateTime<Utc>,
) -> Result<ResumeHandoffSeed> {
    validate_store_incarnation_id(expected_store_incarnation_id)?;
    validate_opaque_id("launcher_id", launcher_id)?;
    crate::validate::validate_consumer_id(consumer_id)?;
    validate_opaque_id("occurrence_id", occurrence_id)?;
    validate_session_ref(session_ref)?;
    let ttl_secs = validate_lease_ttl_seconds(handoff_ttl_seconds)?;
    caller.authorize_session_op(session_ref, Some(&[consumer_id.to_string()]))?;

    let cfg = ProfileConfig::load_optional(&paths.config_path)?;
    let conf_timeout_secs =
        validate_confirmation_timeout_seconds(cfg.confirmation_timeout_seconds)?;

    let (_shared, mut conn, _meta) = open_existing_v3_rw(paths, expected_store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let now_ms = now.timestamp_millis();
    let exp = truncate_to_millis(now + Duration::seconds(ttl_secs as i64));
    let exp_s = format_utc_rfc3339_ms(exp);
    let exp_ms = exp.timestamp_millis();
    let conf_deadline = truncate_to_millis(now + Duration::seconds(conf_timeout_secs as i64));
    let conf_deadline_s = format_utc_rfc3339_ms(conf_deadline);
    let conf_deadline_ms = conf_deadline.timestamp_millis();

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "create_resume_handoff begin immediate"))?;

    let active_inc = verify_store_incarnation(&tx, expected_store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    let existing_lease = load_lease(&tx, session_ref)?;
    if let Some(lease) = &existing_lease {
        if lease.session_stopped {
            return Err(ApiError::new(
                ErrorCode::SessionStopped,
                "Session is stopped; refusing scheduled resume handoff.",
            ));
        }
        if let Some(owner) = &lease.owner_attachment_id {
            return Err(ApiError::new(
                ErrorCode::LeaseHeldByOther,
                format!(
                    "Session already has live owner attachment '{}'; defer to open session instead of resume handoff.",
                    sanitize_for_display(owner)
                ),
            ));
        }
    }

    // Fail closed if an unresolved interrupted attempt exists on this session.
    let interrupted: Option<String> = tx
        .query_row(
            "SELECT attempt_id FROM wake_attempts \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 AND state = 'interrupted' LIMIT 1",
            params![&session_ref.harness, &session_ref.host_profile, &session_ref.session_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "check interrupted before handoff"))?;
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

    // Locate the pinned occurrence delivery and verify effective_policy == resume_if_closed.
    #[allow(clippy::type_complexity)]
    let deliv: Option<(i64, String, Option<String>, Option<String>, Option<String>, String, Option<String>, String)> = tx
        .query_row(
            "SELECT delivery_id, target_kind, pinned_harness, pinned_host_profile, pinned_session_id, \
                    wake_status, acked_at, effective_policy \
             FROM deliveries WHERE consumer_id = ?1 AND occurrence_id = ?2",
            params![consumer_id, occurrence_id],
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
        .map_err(|e| map_sqlite_err(e, "lookup handoff occurrence"))?;

    let (delivery_id_i64, tk, ph, php, psid, ws, acked_at, effective_policy) =
        deliv.ok_or_else(|| {
            ApiError::new(
                ErrorCode::NotFound,
                format!(
                    "Occurrence '{}' not found for consumer '{}'.",
                    sanitize_for_display(occurrence_id),
                    sanitize_for_display(consumer_id)
                ),
            )
        })?;
    if tk != "session"
        || ph.as_deref() != Some(session_ref.harness.as_str())
        || php.as_deref() != Some(session_ref.host_profile.as_str())
        || psid.as_deref() != Some(session_ref.session_id.as_str())
    {
        return Err(ApiError::new(
            ErrorCode::SessionMismatch,
            format!(
                "Occurrence '{}' is not pinned to session '{}/{}/{}'.",
                sanitize_for_display(occurrence_id),
                sanitize_for_display(&session_ref.harness),
                sanitize_for_display(&session_ref.host_profile),
                sanitize_for_display(&session_ref.session_id),
            ),
        ));
    }
    if effective_policy != "resume_if_closed" {
        return Err(ApiError::new(
            ErrorCode::ResumeUnauthorized,
            format!(
                "Occurrence '{}' has effective_policy '{}', not 'resume_if_closed'.",
                sanitize_for_display(occurrence_id),
                sanitize_for_display(&effective_policy)
            ),
        ));
    }
    if acked_at.is_some() || ws != "pending" {
        return Err(ApiError::new(
            ErrorCode::StaleAttempt,
            format!(
                "Occurrence '{}' delivery #{} is not pending (wake_status '{}').",
                sanitize_for_display(occurrence_id),
                delivery_id_i64,
                ws
            ),
        ));
    }

    // Verify an active, unexpired single-use resume_grant and inclusive grace_until deadline (D3).
    #[allow(clippy::type_complexity)]
    let grant_row: Option<(String, String, String, String, String, i64, i64)> = tx
        .query_row(
            "SELECT g.grant_id, g.store_incarnation_id, g.pinned_harness, g.pinned_host_profile, \
                    g.pinned_session_id, g.grant_expires_at_unix_ms, t.grace_until_unix_ms \
             FROM resume_grants g \
             JOIN timers t ON t.timer_id = g.timer_id \
             WHERE g.occurrence_id = ?1 AND g.state = 'active'",
            params![occurrence_id],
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
        .map_err(|e| map_sqlite_err(e, "lookup active resume_grant for handoff"))?;
    let (grant_id, grant_inc, g_h, g_hp, g_sid, grant_exp_ms, grace_until_ms) = grant_row
        .ok_or_else(|| {
            ApiError::new(
                ErrorCode::ResumeUnauthorized,
                format!(
                    "Occurrence '{}' does not hold an active resume_grant.",
                    sanitize_for_display(occurrence_id)
                ),
            )
        })?;
    if grant_inc != active_inc
        || g_h != session_ref.harness
        || g_hp != session_ref.host_profile
        || g_sid != session_ref.session_id
    {
        return Err(ApiError::new(
            ErrorCode::ResumeUnauthorized,
            "Active resume_grant does not match target store incarnation or session_ref.",
        ));
    }
    if now_ms > grant_exp_ms || now_ms > grace_until_ms {
        return Err(ApiError::new(
            ErrorCode::ResumeUnauthorized,
            format!(
                "Resume grant '{}' has passed its grace_until/expiry deadline; refusing closed-session resume.",
                sanitize_for_display(&grant_id)
            ),
        ));
    }

    let consumed = tx
        .execute(
            "UPDATE resume_grants SET state = 'consumed', consumed_at = ?1 WHERE grant_id = ?2 AND state = 'active'",
            params![&now_s, &grant_id],
        )
        .map_err(|e| map_sqlite_err(e, "consume resume_grant on handoff"))?;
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
    if next_epoch == 1 {
        tx.execute(
            "INSERT INTO session_leases \
             (harness, host_profile, session_id, owner_epoch, owner_attachment_id, \
              owner_lease_expires_at, owner_lease_expires_at_ms, session_stopped, updated_at) \
             VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, 0, ?7)",
            params![
                &session_ref.harness,
                &session_ref.host_profile,
                &session_ref.session_id,
                launcher_id,
                &exp_s,
                exp_ms,
                &now_s,
            ],
        )
        .map_err(|e| map_sqlite_err(e, "insert handoff session lease"))?;
    } else {
        tx.execute(
            "UPDATE session_leases \
             SET owner_epoch = ?1, owner_attachment_id = ?2, owner_lease_expires_at = ?3, \
                 owner_lease_expires_at_ms = ?4, updated_at = ?5 \
             WHERE harness = ?6 AND host_profile = ?7 AND session_id = ?8",
            params![
                next_epoch as i64,
                launcher_id,
                &exp_s,
                exp_ms,
                &now_s,
                &session_ref.harness,
                &session_ref.host_profile,
                &session_ref.session_id,
            ],
        )
        .map_err(|e| map_sqlite_err(e, "update handoff session lease"))?;
    }

    let attempt_id = generate_prefixed_id("attm_")?;
    let wake_nonce = generate_prefixed_id("nonce_")?;
    let handoff_token = generate_prefixed_id("ho_")?;
    let delivery_id = delivery_id_i64 as u64;

    tx.execute(
        "INSERT INTO wake_attempts \
         (attempt_id, consumer_id, harness, host_profile, session_id, attachment_id, binding_revision, \
          owner_epoch, occurrence_id, wake_nonce, state, confirmation_deadline_at, confirmation_deadline_at_ms, \
          created_at, dispatched_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7, ?8, ?9, 'dispatching', ?10, ?11, ?12, ?12, ?12)",
        params![
            &attempt_id,
            consumer_id,
            &session_ref.harness,
            &session_ref.host_profile,
            &session_ref.session_id,
            launcher_id,
            next_epoch as i64,
            occurrence_id,
            &wake_nonce,
            &conf_deadline_s,
            conf_deadline_ms,
            &now_s,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "insert handoff wake attempt"))?;

    tx.execute(
        "INSERT INTO wake_attempt_deliveries (attempt_id, delivery_id) VALUES (?1, ?2)",
        params![&attempt_id, delivery_id_i64],
    )
    .map_err(|e| map_sqlite_err(e, "insert handoff delivery link"))?;

    set_deliveries_wake_status(&tx, &[delivery_id], WakeStatus::Dispatching)?;

    tx.execute(
        "INSERT INTO wake_handoffs \
         (handoff_token, attempt_id, occurrence_id, consumer_id, harness, host_profile, session_id, \
          owner_epoch, expires_at, expires_at_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            &handoff_token,
            &attempt_id,
            occurrence_id,
            consumer_id,
            &session_ref.harness,
            &session_ref.host_profile,
            &session_ref.session_id,
            next_epoch as i64,
            &exp_s,
            exp_ms,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "insert wake_handoff"))?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "create_resume_handoff commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(ResumeHandoffSeed {
        attempt_id,
        owner_epoch: next_epoch,
        handoff_token,
        wake_nonce,
        delivery_ids: vec![delivery_id],
        expires_at: exp_s,
    })
}
