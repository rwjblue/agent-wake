use chrono::{DateTime, Duration, Utc};
use rusqlite::{OptionalExtension, params};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::str::FromStr;
use std::thread;
use std::time::{Duration as StdDuration, Instant};

use crate::config::{CallerContext, ProfileConfig, ResumeLauncherConfig};
use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    AttemptState, LauncherStdinMode, PROTOCOL_VERSION, PendingResumeCandidate, ResumeClaimRequest,
    ResumeDispatchOutcome, ResumeLaunchMode, ResumeRunResponse, SessionDetachRequest, SessionRef,
    SessionRegistrationRecord, TerminalSurfaceKind, WakeMarkDispatchingRequest,
    WakeReleaseUnsentRequest, WakeStatus, WriterExclusionInfo,
};
use crate::paths::{ProfilePaths, ReadLockState, STATE_DIR_ENV, path_exists_checked};
use crate::store::{
    format_utc_rfc3339_ms, generate_prefixed_id, map_sqlite_err, open_existing_latest_rw,
    open_readonly_checked, tighten_db_sidecar_perms, truncate_to_millis,
};
use crate::wake::{
    consume_wake_retry_exemptions, load_attempt_delivery_ids, load_lease, open_existing_v3_rw,
    record_suppression, session_detach, set_deliveries_wake_status, sweep_expired_tx,
    verify_store_incarnation, wake_mark_dispatching, wake_release_unsent,
};

use super::lock::{WriterLockGuard, try_acquire_exclusive_writer_lock};
use super::registry::{is_executable_file, load_registration_conn, resume_claim, resume_pending};
use super::surface::{SurfaceLaunchRequest, build_surface_adapter, resolve_surface_executable};

const AMBIENT_CALLER_ENV_VARS: &[&str] = &[
    "AGENT_WAKE_AS_PRODUCER",
    "AGENT_WAKE_AS_BOUND_CALLER",
    "AGENT_WAKE_AS_BOUND_ADAPTER",
    "AGENT_WAKE_BOUND_CONSUMER",
    "AGENT_WAKE_BOUND_HARNESS",
    "AGENT_WAKE_BOUND_HOST_PROFILE",
    "AGENT_WAKE_BOUND_SESSION_ID",
    "AGENT_WAKE_RESUME_HANDOFF_TOKEN",
    "AGENT_WAKE_RESUME_LOCK_HELD",
    "AGENT_WAKE_RESUME_TARGET_SESSION_ID",
];

#[derive(Debug, Clone, Default)]
pub struct ResumeRunOptions {
    pub occurrence_id: Option<String>,
}

/// Lists pending closed-session resume candidates that are currently `ready` for launch
/// (along with `store_incarnation_id`), used by the scheduler daemon to spawn non-blocking
/// per-session supervised workers.
pub fn list_ready_resume_candidates(
    paths: &ProfilePaths,
    now: DateTime<Utc>,
) -> Result<Option<(String, Vec<PendingResumeCandidate>)>> {
    let pending = resume_pending(paths, &CallerContext::InternalScheduler, now)?;
    let Some(Some(store_incarnation_id)) = pending.store_incarnation_id else {
        return Ok(None);
    };
    let candidates: Vec<PendingResumeCandidate> = pending
        .candidates
        .into_iter()
        .filter(|c| c.status == "ready" || c.status == "expired_past_grace")
        .collect();
    Ok(Some((store_incarnation_id, candidates)))
}

/// Evaluates all currently pending `resume_if_closed` deliveries (or a single `occurrence_id`)
/// and supervises safe closed-session launches using trusted local launcher configuration.
///
/// Guarantees:
/// - Prefers an active live attachment (`deferred_live_session`) without spawning a second writer.
/// - Acquires and holds the continuous single-writer OS lock across `resume.claim`,
///   `wake.mark_dispatching`, child spawn, handoff, wake confirmation, and child exit.
/// - Re-checks `now <= grace_until`, workspace existence, and exact target artifact existence
///   immediately before spawn.
/// - Fails closed into `interrupted` if the child exits or times out after dispatch without
///   confirming the wake, requiring explicit operator `wake.recover`.
pub fn run_pending_resumes(
    paths: &ProfilePaths,
    caller: &CallerContext,
    opts: &ResumeRunOptions,
    now: DateTime<Utc>,
) -> Result<ResumeRunResponse> {
    if !matches!(
        caller,
        CallerContext::LocalOperatorCli { .. } | CallerContext::InternalScheduler
    ) {
        return Err(ApiError::new(
            ErrorCode::ResumeUnauthorized,
            "Only local operator CLI or internal scheduler may execute resume.run.",
        ));
    }

    let _ = sweep_timed_out_detached_launches(paths, now);
    let pending = resume_pending(paths, caller, now)?;
    let observed_at = format_utc_rfc3339_ms(truncate_to_millis(now));
    let Some(Some(store_incarnation_id)) = pending.store_incarnation_id else {
        return Ok(ResumeRunResponse {
            protocol_version: PROTOCOL_VERSION,
            ok: true,
            observed_at,
            results: Vec::new(),
        });
    };

    let mut results = Vec::new();
    for cand in pending.candidates {
        if let Some(target_occ) = &opts.occurrence_id
            && &cand.occurrence_id != target_occ
        {
            continue;
        }
        let outcome = run_single_candidate(paths, caller, &store_incarnation_id, &cand)?;
        results.push(outcome);
    }

    Ok(ResumeRunResponse {
        protocol_version: PROTOCOL_VERSION,
        ok: true,
        observed_at,
        results,
    })
}

/// Executes one closed-session resume candidate with full preflight, continuous single-writer
/// lock supervision, and fail-closed post-exit reconciliation.
pub fn run_single_candidate(
    paths: &ProfilePaths,
    caller: &CallerContext,
    store_incarnation_id: &str,
    cand: &PendingResumeCandidate,
) -> Result<ResumeDispatchOutcome> {
    run_single_candidate_with_cancel(paths, caller, store_incarnation_id, cand, &|| false)
}

fn make_outcome(
    cand: &PendingResumeCandidate,
    outcome: impl Into<String>,
) -> ResumeDispatchOutcome {
    ResumeDispatchOutcome {
        occurrence_id: cand.occurrence_id.clone(),
        delivery_id: cand.delivery_id,
        consumer_id: cand.consumer_id.clone(),
        session_ref: cand.session_ref.clone(),
        outcome: outcome.into(),
        launcher_id: cand.resolved_launcher_id.clone(),
        launch_mode: cand.launch_mode,
        surface_kind: cand.surface_kind,
        launch_id: None,
        attach_deadline_at: None,
        attempt_id: None,
        attempt_state: None,
        error_code: None,
        reason: None,
        child_exit_code: None,
    }
}

/// Executes one closed-session resume candidate while observing `should_cancel` so scheduler
/// shutdown can promptly terminate, reap, and reconcile active child launches before exiting.
pub fn run_single_candidate_with_cancel(
    paths: &ProfilePaths,
    caller: &CallerContext,
    store_incarnation_id: &str,
    cand: &PendingResumeCandidate,
    should_cancel: &dyn Fn() -> bool,
) -> Result<ResumeDispatchOutcome> {
    if should_cancel() {
        let mut out = make_outcome(cand, "cancelled");
        out.reason = Some("scheduler_shutdown_before_claim".to_string());
        return Ok(out);
    }

    let now = Utc::now();
    let cfg = ProfileConfig::load_optional(&paths.config_path)?;

    // Fast path for non-ready statuses that require durable suppression or grant expiry cleanup.
    match cand.status.as_str() {
        "live_session_open" => {
            record_candidate_suppression(
                paths,
                store_incarnation_id,
                now,
                cand,
                "deferred",
                Some(ErrorCode::LeaseHeldByOther.as_str()),
                cand.reason.as_deref().unwrap_or("live_session_open"),
            )?;
            let mut out = make_outcome(cand, "deferred_live_session");
            out.launcher_id = None;
            out.error_code = Some(ErrorCode::LeaseHeldByOther.as_str().to_string());
            out.reason = cand.reason.clone();
            return Ok(out);
        }
        "launch_in_flight" => {
            let mut out = make_outcome(cand, "deferred_launch_in_flight");
            out.error_code = Some(ErrorCode::LeaseHeldByOther.as_str().to_string());
            out.reason = cand
                .reason
                .clone()
                .or_else(|| Some("detached_launch_awaiting_attach".to_string()));
            return Ok(out);
        }
        "session_stopped" => {
            record_candidate_suppression(
                paths,
                store_incarnation_id,
                now,
                cand,
                "blocked",
                Some(ErrorCode::SessionStopped.as_str()),
                "session_stopped",
            )?;
            let mut out = make_outcome(cand, "blocked_stopped");
            out.launcher_id = None;
            out.error_code = Some(ErrorCode::SessionStopped.as_str().to_string());
            out.reason = Some("session_stopped".to_string());
            return Ok(out);
        }
        "interrupted_recovery_required" => {
            let mut out = make_outcome(cand, "blocked_interrupted");
            out.launcher_id = None;
            out.error_code = Some(
                ErrorCode::WakeInterruptedRecoveryRequired
                    .as_str()
                    .to_string(),
            );
            out.reason = Some("wake_interrupted_recovery_required".to_string());
            return Ok(out);
        }
        "expired_past_grace" => {
            revoke_expired_grant(paths, store_incarnation_id, now, cand)?;
            let mut out = make_outcome(cand, "expired");
            out.launcher_id = None;
            out.error_code = Some(ErrorCode::ResumeUnauthorized.as_str().to_string());
            out.reason = cand.reason.clone();
            return Ok(out);
        }
        "unregistered" | "archived" | "launcher_missing" => {
            let err_code = if cand.status == "archived" {
                ErrorCode::SessionArchived
            } else {
                ErrorCode::ResumeUnsupported
            };
            record_candidate_suppression(
                paths,
                store_incarnation_id,
                now,
                cand,
                "unsupported",
                Some(err_code.as_str()),
                cand.reason.as_deref().unwrap_or(&cand.status),
            )?;
            let mut out = make_outcome(cand, "unsupported");
            out.error_code = Some(err_code.as_str().to_string());
            out.reason = cand.reason.clone();
            return Ok(out);
        }
        "workspace_missing" | "session_artifact_missing" => {
            record_candidate_suppression(
                paths,
                store_incarnation_id,
                now,
                cand,
                "blocked",
                Some(ErrorCode::NotFound.as_str()),
                cand.reason.as_deref().unwrap_or(&cand.status),
            )?;
            let mut out = make_outcome(cand, "failed_precheck");
            out.error_code = Some(ErrorCode::NotFound.as_str().to_string());
            out.reason = cand.reason.clone();
            return Ok(out);
        }
        "rate_limited" => {
            record_candidate_suppression(
                paths,
                store_incarnation_id,
                now,
                cand,
                "deferred",
                Some(ErrorCode::ServiceUnavailable.as_str()),
                "launch_rate_limited",
            )?;
            let mut out = make_outcome(cand, "rate_limited");
            out.error_code = Some(ErrorCode::ServiceUnavailable.as_str().to_string());
            out.reason = Some("max_launches_per_hour_exceeded".to_string());
            return Ok(out);
        }
        "ready" => {}
        other => {
            let mut out = make_outcome(cand, "failed_precheck");
            out.reason = Some(other.to_string());
            return Ok(out);
        }
    }

    // Reload local trusted registration & launcher config immediately before locking.
    let reg = {
        let (_shared, conn, _meta) = open_existing_v3_rw(paths, store_incarnation_id)?;
        load_registration_conn(&conn, &cand.session_ref)?
    };
    let Some(reg) = reg else {
        let mut out = make_outcome(cand, "unsupported");
        out.launcher_id = None;
        out.error_code = Some(ErrorCode::ResumeUnsupported.as_str().to_string());
        out.reason = Some("session_not_registered".to_string());
        return Ok(out);
    };

    let Some((launcher_config_id, launcher_cfg)) = cfg.resolve_resume_launcher(
        &cand.session_ref.harness,
        &cand.session_ref.host_profile,
        reg.launcher_id.as_deref(),
    )?
    else {
        record_candidate_suppression(
            paths,
            store_incarnation_id,
            now,
            cand,
            "unsupported",
            Some(ErrorCode::ResumeUnsupported.as_str()),
            "no_enabled_resume_launcher",
        )?;
        let mut out = make_outcome(cand, "unsupported");
        out.launcher_id = None;
        out.error_code = Some(ErrorCode::ResumeUnsupported.as_str().to_string());
        out.reason = Some("no_enabled_resume_launcher".to_string());
        return Ok(out);
    };

    if launcher_cfg.mode == ResumeLaunchMode::Detached {
        return run_detached_candidate(
            paths,
            store_incarnation_id,
            cand,
            &reg,
            launcher_config_id,
            launcher_cfg,
            should_cancel,
        );
    }

    if launcher_cfg.exclusion_mechanism != reg.exclusion_mechanism {
        let mut out = make_outcome(cand, "unsupported");
        out.launcher_id = Some(launcher_config_id.to_string());
        out.launch_mode = Some(ResumeLaunchMode::Supervised);
        out.error_code = Some(ErrorCode::ResumeUnsupported.as_str().to_string());
        out.reason = Some("exclusion_mechanism_mismatch".to_string());
        return Ok(out);
    }

    // 1. Acquire continuous single-writer OS lock BEFORE claiming grant or spawning child.
    let Some(writer_lock) =
        try_acquire_exclusive_writer_lock(paths, &reg.exclusion_key, reg.exclusion_mechanism)?
    else {
        record_candidate_suppression(
            paths,
            store_incarnation_id,
            Utc::now(),
            cand,
            "deferred",
            Some(ErrorCode::SessionLockedLive.as_str()),
            "session_locked_live",
        )?;
        let mut out = make_outcome(cand, "deferred_locked_live");
        out.launcher_id = Some(launcher_config_id.to_string());
        out.launch_mode = Some(ResumeLaunchMode::Supervised);
        out.error_code = Some(ErrorCode::SessionLockedLive.as_str().to_string());
        out.reason = Some("session_locked_live".to_string());
        return Ok(out);
    };

    // 2. While holding the OS lock continuously, atomically consume grant & mint handoff_token.
    let launcher_run_id = generate_prefixed_id("lnch_")?;
    let claim_req = ResumeClaimRequest {
        expected_store_incarnation_id: store_incarnation_id.to_string(),
        launcher_id: launcher_run_id.clone(),
        occurrence_id: cand.occurrence_id.clone(),
        resume_grant_id: cand.resume_grant_id.clone(),
        session_ref: cand.session_ref.clone(),
        writer_exclusion: Some(WriterExclusionInfo {
            exclusion_key: reg.exclusion_key.clone(),
            mechanism: reg.exclusion_mechanism,
            held_by_launcher: true,
            handoff_mode: launcher_cfg.handoff_mode,
        }),
        handoff_ttl_seconds: Some(launcher_cfg.timeout_seconds.clamp(30, 300)),
    };

    let claim = match resume_claim(paths, caller, &claim_req, Utc::now()) {
        Ok(c) => c,
        Err(err) => {
            let mapped_outcome = match err.code {
                ErrorCode::LeaseHeldByOther => "deferred_live_session",
                ErrorCode::SessionLockedLive => "deferred_locked_live",
                ErrorCode::SessionStopped => "blocked_stopped",
                ErrorCode::WakeInterruptedRecoveryRequired => "blocked_interrupted",
                ErrorCode::ResumeUnsupported | ErrorCode::SessionArchived => "unsupported",
                ErrorCode::ResumeUnauthorized => "expired",
                ErrorCode::ServiceUnavailable => "rate_limited",
                _ => "failed_precheck",
            };
            let mut out = make_outcome(cand, mapped_outcome);
            out.launcher_id = Some(launcher_config_id.to_string());
            out.launch_mode = Some(ResumeLaunchMode::Supervised);
            out.error_code = Some(err.code.as_str().to_string());
            out.reason = Some(err.message);
            return Ok(out);
        }
    };

    // 3. Immediate pre-spawn recheck of shutdown cancellation, grace deadline, workspace, target artifact, and executable.
    let pre_spawn_now = Utc::now();
    let pre_spawn_failure = if should_cancel() {
        Some("scheduler_shutdown_before_spawn".to_string())
    } else {
        verify_pre_spawn_target(
            &reg.workspace_path,
            &reg.session_path,
            launcher_cfg,
            &cand.grace_until,
            pre_spawn_now,
        )
    };
    if let Some(fail_reason) = pre_spawn_failure {
        let _ = wake_release_unsent(
            paths,
            caller,
            &WakeReleaseUnsentRequest {
                expected_store_incarnation_id: store_incarnation_id.to_string(),
                attempt_id: claim.attempt_id.clone(),
                attachment_id: launcher_run_id.clone(),
                binding_revision: 1,
                owner_epoch: claim.owner_epoch,
                reason: fail_reason.clone(),
            },
            Utc::now(),
        );
        let _ = session_detach(
            paths,
            caller,
            &SessionDetachRequest {
                expected_store_incarnation_id: store_incarnation_id.to_string(),
                attachment_id: launcher_run_id.clone(),
                binding_revision: 1,
                owner_epoch: claim.owner_epoch,
                reason: Some(fail_reason.clone()),
            },
            Utc::now(),
        );
        let _ = update_launch_log_by_attempt(
            paths,
            &claim.attempt_id,
            "released_pre_spawn",
            true,
            Utc::now(),
        );
        let is_cancelled = fail_reason == "scheduler_shutdown_before_spawn";
        let mut out = make_outcome(
            cand,
            if is_cancelled {
                "cancelled"
            } else {
                "failed_precheck"
            },
        );
        out.launcher_id = Some(launcher_config_id.to_string());
        out.launch_mode = Some(ResumeLaunchMode::Supervised);
        out.attempt_id = Some(claim.attempt_id);
        out.attempt_state = Some(AttemptState::Deferred);
        out.error_code = if is_cancelled {
            None
        } else {
            Some(ErrorCode::NotFound.as_str().to_string())
        };
        out.reason = Some(fail_reason);
        return Ok(out);
    }

    // 4. Commit durable dispatching intent BEFORE spawning the child process.
    let dispatched = wake_mark_dispatching(
        paths,
        caller,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: store_incarnation_id.to_string(),
            attempt_id: claim.attempt_id.clone(),
            attachment_id: launcher_run_id.clone(),
            binding_revision: 1,
            owner_epoch: claim.owner_epoch,
        },
        Utc::now(),
    )?;

    if dispatched.state == AttemptState::Dropped {
        let _ = session_detach(
            paths,
            caller,
            &SessionDetachRequest {
                expected_store_incarnation_id: store_incarnation_id.to_string(),
                attachment_id: launcher_run_id.clone(),
                binding_revision: 1,
                owner_epoch: claim.owner_epoch,
                reason: Some("acked_before_dispatch".to_string()),
            },
            Utc::now(),
        );
        let _ = update_launch_log_by_attempt(
            paths,
            &claim.attempt_id,
            "released_pre_spawn",
            true,
            Utc::now(),
        );
        let mut out = make_outcome(cand, "dropped");
        out.launcher_id = Some(launcher_config_id.to_string());
        out.launch_mode = Some(ResumeLaunchMode::Supervised);
        out.attempt_id = Some(claim.attempt_id);
        out.attempt_state = Some(AttemptState::Dropped);
        out.reason = dispatched.reason;
        return Ok(out);
    }

    ensure_launch_log_started(
        paths,
        launcher_config_id,
        &claim.attempt_id,
        &cand.occurrence_id,
        &cand.session_ref,
        Utc::now(),
    )?;

    // 5. Spawn child using strictly trusted local executable, resolved args, and recorded cwd,
    //    handing off kernel exclusion so writer safety survives unexpected launcher death.
    let spawn_result = spawn_supervised_child(
        paths,
        launcher_cfg,
        &writer_lock,
        &reg.workspace_path,
        &reg.session_path,
        &reg.session_ref.session_id,
        &claim.handoff_token,
    );

    let (mut child, _handoff_handles) = match spawn_result {
        Ok(c) => c,
        Err(spawn_err) => {
            // OS refused to start the child process: the host submit boundary was NEVER crossed.
            let _ = wake_release_unsent(
                paths,
                caller,
                &WakeReleaseUnsentRequest {
                    expected_store_incarnation_id: store_incarnation_id.to_string(),
                    attempt_id: claim.attempt_id.clone(),
                    attachment_id: launcher_run_id.clone(),
                    binding_revision: 1,
                    owner_epoch: claim.owner_epoch,
                    reason: "spawn_failed".to_string(),
                },
                Utc::now(),
            );
            let _ = session_detach(
                paths,
                caller,
                &SessionDetachRequest {
                    expected_store_incarnation_id: store_incarnation_id.to_string(),
                    attachment_id: launcher_run_id.clone(),
                    binding_revision: 1,
                    owner_epoch: claim.owner_epoch,
                    reason: Some("spawn_failed".to_string()),
                },
                Utc::now(),
            );
            let _ = update_launch_log_by_attempt(
                paths,
                &claim.attempt_id,
                "spawn_failed",
                true,
                Utc::now(),
            );
            let mut out = make_outcome(cand, "failed_precheck");
            out.launcher_id = Some(launcher_config_id.to_string());
            out.launch_mode = Some(ResumeLaunchMode::Supervised);
            out.attempt_id = Some(claim.attempt_id);
            out.attempt_state = Some(AttemptState::Deferred);
            out.error_code = Some(ErrorCode::ServiceUnavailable.as_str().to_string());
            out.reason = Some(format!("spawn_failed: {}", spawn_err));
            return Ok(out);
        }
    };

    // 6. Supervise child while continuously holding `writer_lock` and `_handoff_handles` until
    //    child exits, times out, or scheduler shutdown cancels supervision.
    let (exit_code, stop_reason) = wait_for_child_bounded(
        &mut child,
        StdDuration::from_secs(launcher_cfg.timeout_seconds),
        should_cancel,
    );

    // 7. Reconcile final durable attempt state BEFORE releasing `writer_lock`.
    let (final_state, final_outcome, fail_reason) = reconcile_after_child_exit(
        paths,
        store_incarnation_id,
        &claim.attempt_id,
        &cand.consumer_id,
        &cand.session_ref,
        &launcher_run_id,
        stop_reason,
        exit_code,
        Utc::now(),
    )?;

    let _ =
        update_launch_log_by_attempt(paths, &claim.attempt_id, &final_outcome, true, Utc::now());

    // `writer_lock` and `_handoff_handles` drop cleanly here only after the child is completely reaped and DB reconciled.
    drop(_handoff_handles);
    drop(writer_lock);
    let mut out = make_outcome(cand, final_outcome);
    out.launcher_id = Some(launcher_config_id.to_string());
    out.launch_mode = Some(ResumeLaunchMode::Supervised);
    out.attempt_id = Some(claim.attempt_id);
    out.attempt_state = Some(final_state);
    out.error_code = if final_state == AttemptState::Interrupted {
        Some(
            ErrorCode::WakeInterruptedRecoveryRequired
                .as_str()
                .to_string(),
        )
    } else {
        None
    };
    out.reason = fail_reason;
    out.child_exit_code = exit_code;
    Ok(out)
}

/// Executes a detached interactive resume launch through a pluggable terminal surface adapter.
///
/// Lifecycle:
/// 1. Probe non-blocking OS writer lock (if any) so an unmanaged live session is never duplicated.
/// 2. Atomically verify all safety gates in SQLite, consume the single-use `resume_grant_id`,
///    and insert a durable `resume_detached_launches` row (`state = 'spawning'`) whose partial
///    unique index prevents concurrent scheduler ticks from spawning duplicate tabs.
/// 3. Release the OS lock probe BEFORE spawning the terminal surface so the reopened interactive
///    session can acquire its own normal live lock immediately on startup.
/// 4. Invoke the surface adapter with a short spawn timeout (no shell interpolation, no inherited
///    lifeline/flock fd). On non-zero/error, mark `launch_failed` and release the in-flight lock
///    without stranding the delivery in `interrupted`.
/// 5. On exit 0, transition `spawning -> awaiting_attach` (unless the interactive client already
///    attached) and return immediately so the scheduler never blocks.
fn run_detached_candidate(
    paths: &ProfilePaths,
    store_incarnation_id: &str,
    cand: &PendingResumeCandidate,
    reg: &SessionRegistrationRecord,
    launcher_config_id: &str,
    launcher_cfg: &ResumeLauncherConfig,
    should_cancel: &dyn Fn() -> bool,
) -> Result<ResumeDispatchOutcome> {
    let surface_kind = launcher_cfg.surface.ok_or_else(|| {
        ApiError::new(
            ErrorCode::InvalidPayload,
            format!(
                "Detached resume launcher '{}' is missing surface configuration.",
                launcher_config_id
            ),
        )
    })?;
    let mut base_out = make_outcome(cand, "failed_precheck");
    base_out.launcher_id = Some(launcher_config_id.to_string());
    base_out.launch_mode = Some(ResumeLaunchMode::Detached);
    base_out.surface_kind = Some(surface_kind);

    if should_cancel() {
        base_out.outcome = "cancelled".to_string();
        base_out.reason = Some("scheduler_shutdown_before_claim".to_string());
        return Ok(base_out);
    }

    // 1. Pre-flight check workspace, session artifact (when needed), agent exe, and surface exe.
    let now = Utc::now();
    if let Some(fail_reason) = verify_pre_spawn_detached_target(
        &reg.workspace_path,
        &reg.session_path,
        launcher_cfg,
        &cand.grace_until,
        now,
    ) {
        record_candidate_suppression(
            paths,
            store_incarnation_id,
            now,
            cand,
            "blocked",
            Some(ErrorCode::NotFound.as_str()),
            &fail_reason,
        )?;
        base_out.error_code = Some(ErrorCode::NotFound.as_str().to_string());
        base_out.reason = Some(fail_reason);
        return Ok(base_out);
    }

    let surface_adapter = build_surface_adapter(launcher_cfg)?;

    // 2. Non-blocking probe of the session's OS writer lock (dropped BEFORE invoking surface)
    //    so a live view holding SHARED is never duplicated.
    let probe_lock = if !reg.exclusion_key.is_empty() {
        match try_acquire_exclusive_writer_lock(paths, &reg.exclusion_key, reg.exclusion_mechanism)?
        {
            Some(guard) => Some(guard),
            None => {
                record_candidate_suppression(
                    paths,
                    store_incarnation_id,
                    Utc::now(),
                    cand,
                    "deferred",
                    Some(ErrorCode::SessionLockedLive.as_str()),
                    "session_locked_live",
                )?;
                base_out.outcome = "deferred_locked_live".to_string();
                base_out.error_code = Some(ErrorCode::SessionLockedLive.as_str().to_string());
                base_out.reason = Some("session_locked_live".to_string());
                return Ok(base_out);
            }
        }
    } else {
        None
    };

    // 3. Atomically verify all safety gates, consume resume_grant, and reserve launch-in-flight.
    let spawn_timeout_secs = launcher_cfg.timeout_seconds.min(60);
    let reservation = reserve_detached_launch(
        paths,
        store_incarnation_id,
        cand,
        launcher_config_id,
        launcher_cfg,
        surface_kind,
        spawn_timeout_secs,
        Utc::now(),
    )?;

    // Release OS writer lock probe BEFORE launching the interactive tab so the reopened session
    // can acquire its normal live lock without contention.
    drop(probe_lock);

    let (launch_id, _initial_deadline_s) = match reservation {
        DetachedReservation::Reserved {
            launch_id,
            attach_deadline_at,
        } => (launch_id, attach_deadline_at),
        DetachedReservation::Aborted {
            outcome,
            error_code,
            reason,
        } => {
            base_out.outcome = outcome;
            base_out.error_code = error_code;
            base_out.reason = reason;
            return Ok(base_out);
        }
    };

    // 4. Build direct argv + clean profile env (no supervised handoff/lock env vars!).
    let mut argv = Vec::with_capacity(1 + launcher_cfg.args.len());
    argv.push(launcher_cfg.executable.clone());
    for arg in &launcher_cfg.args {
        argv.push(
            arg.replace("{session_path}", &reg.session_path)
                .replace("{session_id}", &reg.session_ref.session_id),
        );
    }

    let mut env = BTreeMap::new();
    for (k, v) in &launcher_cfg.env {
        env.insert(k.clone(), v.clone());
    }
    let abs_state_root = absolutize_for_child(&paths.state_root).map_err(|e| {
        ApiError::new(
            ErrorCode::StoreUnreadable,
            format!("Failed to resolve state_dir for detached launch: {}", e),
        )
    })?;
    env.insert(
        STATE_DIR_ENV.to_string(),
        abs_state_root.to_string_lossy().to_string(),
    );
    env.insert("AGENT_WAKE_PROFILE".to_string(), paths.wake_profile.clone());
    if let Ok(exe) = std::env::current_exe() {
        env.insert(
            "AGENT_WAKE_BIN".to_string(),
            exe.to_string_lossy().to_string(),
        );
    }

    let short_sid: String = reg.session_ref.session_id.chars().take(16).collect();
    let title = format!("agent-wake: {} ({})", reg.session_ref.harness, short_sid);
    let pass_surface_context = surface_kind == TerminalSurfaceKind::Custom
        || reg.surface_kind.is_none()
        || reg.surface_kind.as_deref() == Some(surface_kind.as_str());

    let req = SurfaceLaunchRequest {
        launch_id: launch_id.clone(),
        delivery_id: cand.delivery_id,
        occurrence_id: cand.occurrence_id.clone(),
        cwd: PathBuf::from(&reg.workspace_path),
        title,
        argv,
        env,
        surface_kind: reg.surface_kind.clone(),
        surface_context: if pass_surface_context {
            reg.surface_context.clone()
        } else {
            None
        },
        session_ref: reg.session_ref.clone(),
        consumer_id: cand.consumer_id.clone(),
        session_path: if reg.session_path.is_empty() {
            None
        } else {
            Some(reg.session_path.clone())
        },
        spawn_timeout: StdDuration::from_secs(spawn_timeout_secs),
    };

    // 5. Invoke pluggable surface adapter and expect prompt exit 0.
    match surface_adapter.launch(&req, should_cancel) {
        Ok(res) => {
            let done_now = truncate_to_millis(Utc::now());
            let updated_deadline = truncate_to_millis(
                done_now + Duration::seconds(launcher_cfg.attach_timeout_seconds as i64),
            );
            let updated_deadline_s = format_utc_rfc3339_ms(updated_deadline);
            let awaiting_deadline = mark_detached_launch_awaiting_attach(
                paths,
                &launch_id,
                res.exit_code,
                done_now,
                &updated_deadline_s,
                updated_deadline.timestamp_millis(),
            )?;

            base_out.outcome = "detached_launched".to_string();
            base_out.launch_id = Some(launch_id);
            base_out.attach_deadline_at = awaiting_deadline;
            base_out.child_exit_code = Some(res.exit_code);
            Ok(base_out)
        }
        Err(err) => {
            let fail_now = truncate_to_millis(Utc::now());
            mark_detached_launch_failed(
                paths,
                &launch_id,
                cand,
                &err.reason,
                err.exit_code,
                fail_now,
            )?;
            base_out.outcome = "detached_launch_failed".to_string();
            base_out.launch_id = Some(launch_id);
            base_out.error_code = Some(ErrorCode::ServiceUnavailable.as_str().to_string());
            base_out.reason = Some(err.message);
            base_out.child_exit_code = err.exit_code;
            Ok(base_out)
        }
    }
}

enum DetachedReservation {
    Reserved {
        launch_id: String,
        attach_deadline_at: String,
    },
    Aborted {
        outcome: String,
        error_code: Option<String>,
        reason: Option<String>,
    },
}

#[allow(clippy::too_many_arguments)]
fn reserve_detached_launch(
    paths: &ProfilePaths,
    store_incarnation_id: &str,
    cand: &PendingResumeCandidate,
    launcher_config_id: &str,
    launcher_cfg: &ResumeLauncherConfig,
    surface_kind: TerminalSurfaceKind,
    spawn_timeout_secs: u64,
    now: DateTime<Utc>,
) -> Result<DetachedReservation> {
    let (_shared, mut conn, _meta) = open_existing_v3_rw(paths, store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let now_ms = now.timestamp_millis();

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "detached launch reserve begin"))?;

    let active_inc = verify_store_incarnation(&tx, store_incarnation_id)?;
    sweep_expired_tx(&tx, now)?;

    // Check delivery still pending & unacked.
    let deliv_row: Option<(i64, String, Option<String>, String)> = tx
        .query_row(
            "SELECT delivery_id, effective_policy, acked_at, wake_status \
             FROM deliveries WHERE occurrence_id = ?1",
            params![&cand.occurrence_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "detached reserve check delivery"))?;
    let Some((did, eff_policy, acked_at, wake_status)) = deliv_row else {
        return Ok(DetachedReservation::Aborted {
            outcome: "dropped".to_string(),
            error_code: None,
            reason: Some("delivery_not_found".to_string()),
        });
    };
    if eff_policy != "resume_if_closed" || acked_at.is_some() || wake_status != "pending" {
        return Ok(DetachedReservation::Aborted {
            outcome: "dropped".to_string(),
            error_code: None,
            reason: Some("delivery_no_longer_pending".to_string()),
        });
    }

    // Re-check live lease / session_stopped.
    if let Some(lease) = load_lease(&tx, &cand.session_ref)? {
        if lease.session_stopped {
            record_suppression(
                &tx,
                now,
                &cand.consumer_id,
                &cand.session_ref,
                None,
                None,
                "blocked",
                Some(ErrorCode::SessionStopped.as_str()),
                "session_stopped",
                &[did as u64],
            )?;
            tx.commit()
                .map_err(|e| map_sqlite_err(e, "detached reserve commit stopped"))?;
            return Ok(DetachedReservation::Aborted {
                outcome: "blocked_stopped".to_string(),
                error_code: Some(ErrorCode::SessionStopped.as_str().to_string()),
                reason: Some("session_stopped".to_string()),
            });
        }
        if lease.owner_attachment_id.is_some() {
            record_suppression(
                &tx,
                now,
                &cand.consumer_id,
                &cand.session_ref,
                None,
                None,
                "deferred",
                Some(ErrorCode::LeaseHeldByOther.as_str()),
                "live_session_open",
                &[did as u64],
            )?;
            tx.commit()
                .map_err(|e| map_sqlite_err(e, "detached reserve commit live deferral"))?;
            return Ok(DetachedReservation::Aborted {
                outcome: "deferred_live_session".to_string(),
                error_code: Some(ErrorCode::LeaseHeldByOther.as_str().to_string()),
                reason: Some("live_attachment_owns_session".to_string()),
            });
        }
    }

    // Re-check interrupted / in-flight wake attempts.
    let interrupted: Option<String> = tx
        .query_row(
            "SELECT attempt_id FROM wake_attempts \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 AND state = 'interrupted' LIMIT 1",
            params![
                &cand.session_ref.harness,
                &cand.session_ref.host_profile,
                &cand.session_ref.session_id
            ],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "detached reserve check interrupted"))?;
    if interrupted.is_some() {
        return Ok(DetachedReservation::Aborted {
            outcome: "blocked_interrupted".to_string(),
            error_code: Some(
                ErrorCode::WakeInterruptedRecoveryRequired
                    .as_str()
                    .to_string(),
            ),
            reason: Some("wake_interrupted_recovery_required".to_string()),
        });
    }

    let in_flight_attempt: Option<String> = tx
        .query_row(
            "SELECT attempt_id FROM wake_attempts \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
               AND state IN ('claimed', 'dispatching', 'admitted') LIMIT 1",
            params![
                &cand.session_ref.harness,
                &cand.session_ref.host_profile,
                &cand.session_ref.session_id
            ],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "detached reserve check in_flight attempt"))?;
    if in_flight_attempt.is_some() {
        return Ok(DetachedReservation::Aborted {
            outcome: "deferred_live_session".to_string(),
            error_code: Some(ErrorCode::LeaseHeldByOther.as_str().to_string()),
            reason: Some("in_flight_attempt".to_string()),
        });
    }

    // Durable deduplication check: at most one active detached launch per session.
    let active_detached: Option<String> = tx
        .query_row(
            "SELECT launch_id FROM resume_detached_launches \
             WHERE harness = ?1 AND host_profile = ?2 AND session_id = ?3 \
               AND state IN ('spawning', 'awaiting_attach') LIMIT 1",
            params![
                &cand.session_ref.harness,
                &cand.session_ref.host_profile,
                &cand.session_ref.session_id
            ],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "detached reserve check in_flight launch"))?;
    if active_detached.is_some() {
        return Ok(DetachedReservation::Aborted {
            outcome: "deferred_launch_in_flight".to_string(),
            error_code: Some(ErrorCode::LeaseHeldByOther.as_str().to_string()),
            reason: Some("detached_launch_awaiting_attach".to_string()),
        });
    }

    // Re-check single-use resume_grant and grace window.
    #[allow(clippy::type_complexity)]
    let grant_row: Option<(String, String, String, String, String, i64, i64)> = tx
        .query_row(
            "SELECT g.state, g.store_incarnation_id, g.pinned_harness, g.pinned_host_profile, \
                    g.pinned_session_id, g.grant_expires_at_unix_ms, t.grace_until_unix_ms \
             FROM resume_grants g \
             JOIN timers t ON t.timer_id = g.timer_id \
             WHERE g.grant_id = ?1 AND g.occurrence_id = ?2",
            params![&cand.resume_grant_id, &cand.occurrence_id],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                ))
            },
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "detached reserve check resume_grant"))?;
    let Some((g_state, g_inc, g_h, g_hp, g_sid, g_exp_ms, grace_ms)) = grant_row else {
        return Ok(DetachedReservation::Aborted {
            outcome: "expired".to_string(),
            error_code: Some(ErrorCode::ResumeUnauthorized.as_str().to_string()),
            reason: Some("resume_grant_not_found".to_string()),
        });
    };
    if g_state != "active"
        || g_inc != active_inc
        || g_h != cand.session_ref.harness
        || g_hp != cand.session_ref.host_profile
        || g_sid != cand.session_ref.session_id
    {
        return Ok(DetachedReservation::Aborted {
            outcome: "expired".to_string(),
            error_code: Some(ErrorCode::ResumeUnauthorized.as_str().to_string()),
            reason: Some(format!("resume_grant_unavailable_{}", g_state)),
        });
    }
    if now_ms > g_exp_ms || now_ms > grace_ms {
        tx.execute(
            "UPDATE resume_grants SET state = 'revoked', revoked_at = ?1, revoke_reason = 'expired_before_launch' \
             WHERE grant_id = ?2 AND state = 'active'",
            params![&now_s, &cand.resume_grant_id],
        )
        .map_err(|e| map_sqlite_err(e, "detached reserve revoke expired grant"))?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "detached reserve commit expired grant"))?;
        return Ok(DetachedReservation::Aborted {
            outcome: "expired".to_string(),
            error_code: Some(ErrorCode::ResumeUnauthorized.as_str().to_string()),
            reason: Some("past_grace_or_expiry".to_string()),
        });
    }

    // Re-check hourly launch rate limit.
    let one_hour_ago_ms = now_ms - 3_600_000;
    let recent_count: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM resume_launch_log \
             WHERE launcher_id = ?1 AND launched_at_unix_ms >= ?2 \
               AND COALESCE(outcome, '') != 'released_pre_spawn'",
            params![launcher_config_id, one_hour_ago_ms],
            |r| r.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "detached reserve count recent launches"))?;
    if recent_count >= launcher_cfg.max_launches_per_hour as i64 {
        record_suppression(
            &tx,
            now,
            &cand.consumer_id,
            &cand.session_ref,
            None,
            None,
            "deferred",
            Some(ErrorCode::ServiceUnavailable.as_str()),
            "launch_rate_limited",
            &[did as u64],
        )?;
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "detached reserve commit rate limit"))?;
        return Ok(DetachedReservation::Aborted {
            outcome: "rate_limited".to_string(),
            error_code: Some(ErrorCode::ServiceUnavailable.as_str().to_string()),
            reason: Some("max_launches_per_hour_exceeded".to_string()),
        });
    }

    // Consume grant and insert durable launch-in-flight row atomically.
    let consumed = tx
        .execute(
            "UPDATE resume_grants SET state = 'consumed', consumed_at = ?1 \
             WHERE grant_id = ?2 AND state = 'active'",
            params![&now_s, &cand.resume_grant_id],
        )
        .map_err(|e| map_sqlite_err(e, "detached reserve consume resume_grant"))?;
    if consumed != 1 {
        return Ok(DetachedReservation::Aborted {
            outcome: "expired".to_string(),
            error_code: Some(ErrorCode::ResumeUnauthorized.as_str().to_string()),
            reason: Some("resume_grant_already_consumed".to_string()),
        });
    }

    let launch_id = generate_prefixed_id("dln_")?;
    // Give the `spawning` phase its own spawn-timeout runway plus the attach window so a short
    // `attach_timeout_seconds` cannot expire before the surface invocation finishes; once the
    // surface exits 0, `mark_detached_launch_awaiting_attach` tightens the deadline to
    // `done_now + attach_timeout_seconds`.
    let spawning_deadline = truncate_to_millis(
        now + Duration::seconds(
            spawn_timeout_secs.saturating_add(launcher_cfg.attach_timeout_seconds) as i64,
        ),
    );
    let attach_deadline_s = format_utc_rfc3339_ms(spawning_deadline);
    let attach_deadline_ms = spawning_deadline.timestamp_millis();

    tx.execute(
        "INSERT INTO resume_detached_launches \
         (launch_id, launcher_id, occurrence_id, delivery_id, resume_grant_id, consumer_id, \
          harness, host_profile, session_id, surface_kind, state, attach_deadline_at, \
          attach_deadline_at_ms, created_at, created_at_unix_ms, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'spawning', ?11, ?12, ?13, ?14, ?13)",
        params![
            &launch_id,
            launcher_config_id,
            &cand.occurrence_id,
            did,
            &cand.resume_grant_id,
            &cand.consumer_id,
            &cand.session_ref.harness,
            &cand.session_ref.host_profile,
            &cand.session_ref.session_id,
            surface_kind.as_str(),
            &attach_deadline_s,
            attach_deadline_ms,
            &now_s,
            now_ms,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "insert resume_detached_launches"))?;

    tx.execute(
        "INSERT INTO resume_launch_log \
         (launch_id, launcher_id, attempt_id, occurrence_id, harness, host_profile, session_id, \
          launched_at, launched_at_unix_ms, outcome) \
         VALUES (?1, ?2, ?1, ?3, ?4, ?5, ?6, ?7, ?8, 'detached_spawning')",
        params![
            &launch_id,
            launcher_config_id,
            &cand.occurrence_id,
            &cand.session_ref.harness,
            &cand.session_ref.host_profile,
            &cand.session_ref.session_id,
            &now_s,
            now_ms,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "insert detached resume_launch_log"))?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "detached reserve commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(DetachedReservation::Reserved {
        launch_id,
        attach_deadline_at: attach_deadline_s,
    })
}

fn mark_detached_launch_awaiting_attach(
    paths: &ProfilePaths,
    launch_id: &str,
    exit_code: i32,
    now: DateTime<Utc>,
    attach_deadline_s: &str,
    attach_deadline_ms: i64,
) -> Result<Option<String>> {
    let (_shared, mut conn, _meta) = open_existing_latest_rw(paths)?;
    let now_s = format_utc_rfc3339_ms(now);
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "detached awaiting_attach begin"))?;

    let updated = tx
        .execute(
            "UPDATE resume_detached_launches \
             SET state = 'awaiting_attach', attach_deadline_at = ?1, attach_deadline_at_ms = ?2, \
                 surface_exit_code = ?3, updated_at = ?4 \
             WHERE launch_id = ?5 AND state = 'spawning'",
            params![
                attach_deadline_s,
                attach_deadline_ms,
                exit_code,
                &now_s,
                launch_id,
            ],
        )
        .map_err(|e| map_sqlite_err(e, "mark detached launch awaiting_attach"))?;

    if updated > 0 {
        tx.execute(
            "UPDATE resume_launch_log \
             SET outcome = 'detached_awaiting_attach' \
             WHERE launch_id = ?1 AND outcome = 'detached_spawning'",
            params![launch_id],
        )
        .map_err(|e| map_sqlite_err(e, "update detached launch log awaiting_attach"))?;
    } else {
        // The interactive client may already have attached before the surface process exited;
        // record the surface exit code without overwriting the 'attached' state.
        tx.execute(
            "UPDATE resume_detached_launches \
             SET surface_exit_code = COALESCE(surface_exit_code, ?1), updated_at = ?2 \
             WHERE launch_id = ?3",
            params![exit_code, &now_s, launch_id],
        )
        .map_err(|e| map_sqlite_err(e, "record exit code on already-attached detached launch"))?;
    }

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "detached awaiting_attach commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    Ok((updated > 0).then(|| attach_deadline_s.to_string()))
}

fn mark_detached_launch_failed(
    paths: &ProfilePaths,
    launch_id: &str,
    cand: &PendingResumeCandidate,
    reason: &str,
    exit_code: Option<i32>,
    now: DateTime<Utc>,
) -> Result<()> {
    let (_shared, mut conn, _meta) = open_existing_latest_rw(paths)?;
    let now_s = format_utc_rfc3339_ms(now);
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "detached launch_failed begin"))?;

    tx.execute(
        "UPDATE resume_detached_launches \
         SET state = 'launch_failed', error_code = ?1, reason = ?2, surface_exit_code = ?3, \
             updated_at = ?4, finished_at = ?4 \
         WHERE launch_id = ?5 AND state IN ('spawning', 'awaiting_attach')",
        params![
            ErrorCode::ServiceUnavailable.as_str(),
            reason,
            exit_code,
            &now_s,
            launch_id,
        ],
    )
    .map_err(|e| map_sqlite_err(e, "mark detached launch failed"))?;

    tx.execute(
        "UPDATE resume_launch_log \
         SET outcome = 'detached_launch_failed', finished_at = ?1 \
         WHERE launch_id = ?2",
        params![&now_s, launch_id],
    )
    .map_err(|e| map_sqlite_err(e, "update detached launch log failed"))?;

    record_suppression(
        &tx,
        now,
        &cand.consumer_id,
        &cand.session_ref,
        None,
        None,
        "launch_failed",
        Some(ErrorCode::ServiceUnavailable.as_str()),
        reason,
        &[cand.delivery_id],
    )?;

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "detached launch_failed commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    Ok(())
}

fn verify_pre_spawn_detached_target(
    workspace_path: &str,
    session_path: &str,
    launcher: &ResumeLauncherConfig,
    grace_until: &str,
    now: DateTime<Utc>,
) -> Option<String> {
    if let Ok(grace_dt) = DateTime::parse_from_rfc3339(grace_until)
        && now.timestamp_millis() > grace_dt.with_timezone(&Utc).timestamp_millis()
    {
        return Some("past_grace_before_spawn".to_string());
    }
    if !Path::new(workspace_path).is_dir() {
        return Some("workspace_path_missing".to_string());
    }
    let needs_session_path = !session_path.is_empty()
        || launcher
            .args
            .iter()
            .any(|arg| arg.contains("{session_path}"));
    if needs_session_path && !Path::new(session_path).is_file() {
        return Some("session_path_missing".to_string());
    }
    if !is_executable_file(Path::new(&launcher.executable)) {
        return Some("launcher_executable_unavailable".to_string());
    }
    if resolve_surface_executable(launcher).is_none() {
        return Some("surface_executable_unavailable".to_string());
    }
    None
}

/// Sweeps any detached interactive launches whose `attach_deadline_at_ms <= now_ms`.
/// Performs a read-only check first so idle scheduler ticks execute zero writes.
pub fn sweep_timed_out_detached_launches(paths: &ProfilePaths, now: DateTime<Utc>) -> Result<u64> {
    let now = truncate_to_millis(now);
    let now_ms = now.timestamp_millis();
    {
        let _read_guard = match paths.try_acquire_read_migrate_lock()? {
            ReadLockState::Updating => return Ok(0),
            ReadLockState::Acquired(g) => Some(g),
            ReadLockState::NoLockFile => None,
        };
        if !path_exists_checked(&paths.db_path)? {
            return Ok(0);
        }
        let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;
        if meta.schema_version < 5 {
            return Ok(0);
        }
        let due_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM resume_detached_launches \
                 WHERE state IN ('spawning', 'awaiting_attach') AND attach_deadline_at_ms <= ?1",
                params![now_ms],
                |r| r.get(0),
            )
            .map_err(|e| map_sqlite_err(e, "count due detached attach timeouts"))?;
        if due_count == 0 {
            return Ok(0);
        }
    }

    let (_shared, mut conn, _meta) = open_existing_latest_rw(paths)?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "sweep detached timeouts begin"))?;
    let before: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM resume_detached_launches \
             WHERE state IN ('spawning', 'awaiting_attach') AND attach_deadline_at_ms <= ?1",
            params![now_ms],
            |r| r.get(0),
        )
        .map_err(|e| map_sqlite_err(e, "count detached timeouts in tx"))?;
    sweep_expired_tx(&tx, now)?;
    tx.commit()
        .map_err(|e| map_sqlite_err(e, "sweep detached timeouts commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    Ok(before.max(0) as u64)
}

/// Read-only lookup of the earliest active detached launch `attach_deadline_at_ms`, used by the
/// scheduler daemon to wake promptly when an attach timeout expires. Creates zero files.
pub fn next_detached_attach_deadline_ms(paths: &ProfilePaths) -> Result<Option<i64>> {
    let _read_guard = match paths.try_acquire_read_migrate_lock()? {
        ReadLockState::Updating => return Ok(None),
        ReadLockState::Acquired(g) => Some(g),
        ReadLockState::NoLockFile => None,
    };
    if !path_exists_checked(&paths.db_path)? {
        return Ok(None);
    }
    let (conn, meta) = open_readonly_checked(&paths.db_path, false)?;
    if meta.schema_version < 5 {
        return Ok(None);
    }
    conn.query_row(
        "SELECT MIN(attach_deadline_at_ms) FROM resume_detached_launches \
         WHERE state IN ('spawning', 'awaiting_attach')",
        [],
        |r| r.get::<_, Option<i64>>(0),
    )
    .map_err(|e| map_sqlite_err(e, "query next detached attach deadline"))
}

fn verify_pre_spawn_target(
    workspace_path: &str,
    session_path: &str,
    launcher: &ResumeLauncherConfig,
    grace_until: &str,
    now: DateTime<Utc>,
) -> Option<String> {
    if let Ok(grace_dt) = DateTime::parse_from_rfc3339(grace_until)
        && now.timestamp_millis() > grace_dt.with_timezone(&Utc).timestamp_millis()
    {
        return Some("past_grace_before_spawn".to_string());
    }
    if !Path::new(workspace_path).is_dir() {
        return Some("workspace_path_missing".to_string());
    }
    if !Path::new(session_path).is_file() {
        return Some("session_path_missing".to_string());
    }
    if !is_executable_file(Path::new(&launcher.executable)) {
        return Some("launcher_executable_unavailable".to_string());
    }
    None
}

struct ChildHandoffHandles {
    #[cfg(unix)]
    _lifeline_write_fd: Option<std::os::unix::io::OwnedFd>,
}

#[cfg(all(unix, not(target_os = "linux")))]
static SPAWN_FD_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(unix)]
fn create_lifeline_pipe()
-> std::io::Result<(std::os::unix::io::OwnedFd, std::os::unix::io::OwnedFd)> {
    use std::os::unix::io::{FromRawFd, OwnedFd};

    let mut fds = [0 as libc::c_int; 2];
    #[cfg(target_os = "linux")]
    {
        // Atomic O_CLOEXEC on both ends eliminates any fd inheritance race across concurrent workers.
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        // macOS lacks pipe2(2); callers hold `SPAWN_FD_GUARD` across pipe creation + spawn so
        // no concurrent worker's fork() can observe either fd before FD_CLOEXEC is applied.
        if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };

    #[cfg(not(target_os = "linux"))]
    for fd in [fds[0], fds[1]] {
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
    }

    // Both ends remain FD_CLOEXEC in the parent; `pre_exec` clears FD_CLOEXEC on `read_fd`
    // exclusively inside the spawned child. Mark `read_fd` O_NONBLOCK so the child can
    // synchronously probe whether the launcher is still alive after acquiring its own lock.
    let rfl_flags = unsafe { libc::fcntl(fds[0], libc::F_GETFL) };
    if rfl_flags < 0
        || unsafe { libc::fcntl(fds[0], libc::F_SETFL, rfl_flags | libc::O_NONBLOCK) } < 0
    {
        return Err(std::io::Error::last_os_error());
    }

    Ok((read_fd, write_fd))
}

fn absolutize_for_child(path: &Path) -> std::io::Result<std::path::PathBuf> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

fn spawn_supervised_child(
    paths: &ProfilePaths,
    launcher: &ResumeLauncherConfig,
    writer_lock: &WriterLockGuard,
    workspace_path: &str,
    session_path: &str,
    session_id: &str,
    handoff_token: &str,
) -> std::io::Result<(Child, ChildHandoffHandles)> {
    let resolved_args: Vec<String> = launcher
        .args
        .iter()
        .map(|arg| {
            arg.replace("{session_path}", session_path)
                .replace("{session_id}", session_id)
        })
        .collect();

    let mut cmd = Command::new(&launcher.executable);
    cmd.args(&resolved_args).current_dir(workspace_path);

    for var in AMBIENT_CALLER_ENV_VARS {
        cmd.env_remove(var);
    }
    for var in [
        "AGENT_WAKE_RESUME_HANDOFF_TOKEN",
        "AGENT_WAKE_RESUME_LOCK_HELD",
        "AGENT_WAKE_RESUME_TARGET_SESSION_ID",
        "AGENT_WAKE_RESUME_LOCK_FD",
        "AGENT_WAKE_RESUME_CHILD_LOCK_PATH",
        "AGENT_WAKE_RESUME_LIFELINE_FD",
    ] {
        cmd.env_remove(var);
    }
    for (k, v) in &launcher.env {
        cmd.env(k, v);
    }

    let abs_state_root = absolutize_for_child(&paths.state_root)?;
    cmd.env(STATE_DIR_ENV, &abs_state_root);
    cmd.env("AGENT_WAKE_PROFILE", &paths.wake_profile);
    if let Ok(exe) = std::env::current_exe() {
        cmd.env("AGENT_WAKE_BIN", exe);
    }
    cmd.env("AGENT_WAKE_RESUME_HANDOFF_TOKEN", handoff_token);
    cmd.env("AGENT_WAKE_RESUME_LOCK_HELD", "1");
    cmd.env("AGENT_WAKE_RESUME_TARGET_SESSION_ID", session_id);

    #[cfg(all(unix, not(target_os = "linux")))]
    let _spawn_guard = SPAWN_FD_GUARD
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    #[cfg(unix)]
    let (child_inherit_fd, _lifeline_read_fd, lifeline_write_fd) = {
        use std::os::unix::io::AsRawFd;

        if let Some(flock_fd) = writer_lock.flock_raw_fd() {
            cmd.env("AGENT_WAKE_RESUME_LOCK_FD", flock_fd.to_string());
            (Some(flock_fd), None, None)
        } else if let Some(child_lock_path) = writer_lock.child_lock_path() {
            let abs_child_lock = absolutize_for_child(child_lock_path)?;
            let (read_fd, write_fd) = create_lifeline_pipe()?;
            let read_raw = read_fd.as_raw_fd();
            cmd.env("AGENT_WAKE_RESUME_CHILD_LOCK_PATH", &abs_child_lock);
            cmd.env("AGENT_WAKE_RESUME_LIFELINE_FD", read_raw.to_string());
            (Some(read_raw), Some(read_fd), Some(write_fd))
        } else {
            (None, None, None)
        }
    };
    #[cfg(not(unix))]
    {
        if let Some(child_lock_path) = writer_lock.child_lock_path() {
            let abs_child_lock = absolutize_for_child(child_lock_path)?;
            cmd.env("AGENT_WAKE_RESUME_CHILD_LOCK_PATH", &abs_child_lock);
        }
    }

    match launcher.stdin_mode {
        LauncherStdinMode::KeepOpen => {
            cmd.stdin(Stdio::piped());
        }
        LauncherStdinMode::Null => {
            cmd.stdin(Stdio::null());
        }
    }
    cmd.stdout(Stdio::null()).stderr(Stdio::null());

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Isolate the resumed child in its own process group so timeout/shutdown termination
        // can signal the whole group (including any forked grandchildren holding locks), and
        // clear FD_CLOEXEC solely on this child's intended handoff fd after fork().
        unsafe {
            cmd.pre_exec(move || {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if let Some(fd) = child_inherit_fd {
                    let flags = libc::fcntl(fd, libc::F_GETFD);
                    if flags < 0 || libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
    }

    let child = cmd.spawn()?;
    // Parent closes its copy of `lifeline_read_fd` immediately after spawn so ONLY the child
    // holds it, while keeping `lifeline_write_fd` (and `writer_lock`) open until supervision ends.
    #[cfg(unix)]
    {
        drop(_lifeline_read_fd);
        Ok((
            child,
            ChildHandoffHandles {
                _lifeline_write_fd: lifeline_write_fd,
            },
        ))
    }
    #[cfg(not(unix))]
    {
        Ok((child, ChildHandoffHandles {}))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildStopReason {
    Exited,
    TimedOut,
    Cancelled,
}

fn wait_for_child_bounded(
    child: &mut Child,
    timeout: StdDuration,
    should_cancel: &dyn Fn() -> bool,
) -> (Option<i32>, ChildStopReason) {
    let started = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return (status.code(), ChildStopReason::Exited),
            Ok(None) => {
                if should_cancel() {
                    let code = terminate_child(child, StdDuration::from_millis(1500));
                    return (code, ChildStopReason::Cancelled);
                }
                if started.elapsed() >= timeout {
                    let code = terminate_child(child, StdDuration::from_secs(2));
                    return (code, ChildStopReason::TimedOut);
                }
                thread::sleep(StdDuration::from_millis(25));
            }
            Err(_) => {
                let code = child.wait().ok().and_then(|s| s.code());
                return (code, ChildStopReason::Exited);
            }
        }
    }
}

fn terminate_child(child: &mut Child, grace: StdDuration) -> Option<i32> {
    #[cfg(unix)]
    {
        let pid = child.id() as libc::pid_t;
        if pid > 0 {
            // Child runs as its own process-group leader (`setpgid(0, 0)` in `pre_exec`), so
            // `killpg` signals both the direct child and any forked grandchildren holding locks.
            unsafe {
                if libc::killpg(pid, libc::SIGTERM) != 0 {
                    let _ = libc::kill(pid, libc::SIGTERM);
                }
            }
            let mut exited_code = None;
            let deadline = Instant::now() + grace;
            while Instant::now() < deadline {
                if let Ok(Some(status)) = child.try_wait() {
                    exited_code = Some(status.code());
                    break;
                }
                thread::sleep(StdDuration::from_millis(25));
            }
            // Force-terminate any straggling grandchildren still in the child's process group.
            unsafe {
                let _ = libc::killpg(pid, libc::SIGKILL);
            }
            if let Some(code) = exited_code {
                return code;
            }
        }
    }
    let _ = child.kill();
    child.wait().ok().and_then(|s| s.code())
}

#[allow(clippy::too_many_arguments)]
fn reconcile_after_child_exit(
    paths: &ProfilePaths,
    store_incarnation_id: &str,
    attempt_id: &str,
    consumer_id: &str,
    sr: &SessionRef,
    launcher_run_id: &str,
    stop_reason: ChildStopReason,
    exit_code: Option<i32>,
    now: DateTime<Utc>,
) -> Result<(AttemptState, String, Option<String>)> {
    let (_shared, mut conn, _meta) = open_existing_v3_rw(paths, store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "reconcile resume child exit begin"))?;

    let row: Option<(String, String, Option<String>)> = tx
        .query_row(
            "SELECT state, attachment_id, reason FROM wake_attempts WHERE attempt_id = ?1",
            params![attempt_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|e| map_sqlite_err(e, "load attempt after child exit"))?;

    let Some((state_s, owner_att_id, existing_reason)) = row else {
        tx.commit()
            .map_err(|e| map_sqlite_err(e, "reconcile missing attempt commit"))?;
        return Ok((
            AttemptState::Interrupted,
            "launched_interrupted".to_string(),
            Some("attempt_missing_after_exit".to_string()),
        ));
    };
    let state = AttemptState::from_str(&state_s)?;

    // Ensure any lingering launcher or child attachment owned by this resume run is detached.
    for att in [launcher_run_id, owner_att_id.as_str()] {
        tx.execute(
            "UPDATE attachments SET state = 'detached', detached_at = COALESCE(detached_at, ?1), updated_at = ?1 \
             WHERE attachment_id = ?2 AND state = 'active'",
            params![&now_s, att],
        )
        .map_err(|e| map_sqlite_err(e, "detach resume attachment after child exit"))?;
        tx.execute(
            "UPDATE session_leases \
             SET owner_attachment_id = NULL, owner_lease_expires_at = NULL, owner_lease_expires_at_ms = NULL, updated_at = ?1 \
             WHERE harness = ?2 AND host_profile = ?3 AND session_id = ?4 AND owner_attachment_id = ?5",
            params![&now_s, &sr.harness, &sr.host_profile, &sr.session_id, att],
        )
        .map_err(|e| map_sqlite_err(e, "clear resume session lease after child exit"))?;
    }

    let result = match state {
        AttemptState::Confirmed => {
            tx.execute(
                "UPDATE wake_attempts SET turn_outcome = 'unknown', settled_at = COALESCE(settled_at, ?1), updated_at = ?1 \
                 WHERE attempt_id = ?2 AND turn_outcome IS NULL",
                params![&now_s, attempt_id],
            )
            .map_err(|e| map_sqlite_err(e, "settle confirmed child exit"))?;
            (
                AttemptState::Confirmed,
                "launched_confirmed".to_string(),
                None,
            )
        }
        AttemptState::Unconfirmed => (
            AttemptState::Unconfirmed,
            "launched_unconfirmed".to_string(),
            existing_reason.or_else(|| Some("confirmation_marker_missing".to_string())),
        ),
        AttemptState::Failed => (
            AttemptState::Failed,
            "launched_failed".to_string(),
            existing_reason,
        ),
        AttemptState::Interrupted => (
            AttemptState::Interrupted,
            "launched_interrupted".to_string(),
            existing_reason,
        ),
        AttemptState::Dispatching | AttemptState::Admitted | AttemptState::Claimed => {
            let reason = match stop_reason {
                ChildStopReason::Cancelled => "resume_child_cancelled_on_shutdown".to_string(),
                ChildStopReason::TimedOut => "resume_child_timed_out".to_string(),
                ChildStopReason::Exited => format!(
                    "resume_child_exited_unconfirmed_{}",
                    exit_code
                        .map(|c| c.to_string())
                        .unwrap_or_else(|| "signal".to_string())
                ),
            };
            let ids = load_attempt_delivery_ids(&tx, attempt_id)?;
            tx.execute(
                "UPDATE wake_attempts \
                 SET state = 'interrupted', reason = ?1, \
                     claim_expires_at = NULL, claim_expires_at_ms = NULL, \
                     confirmation_deadline_at = NULL, confirmation_deadline_at_ms = NULL, \
                     settled_at = ?2, updated_at = ?2 \
                 WHERE attempt_id = ?3",
                params![&reason, &now_s, attempt_id],
            )
            .map_err(|e| map_sqlite_err(e, "fail-closed interrupt unconfirmed resume child"))?;
            consume_wake_retry_exemptions(&tx, &ids)?;
            set_deliveries_wake_status(&tx, &ids, WakeStatus::Interrupted)?;
            record_suppression(
                &tx,
                now,
                consumer_id,
                sr,
                Some(&owner_att_id),
                Some(attempt_id),
                "interrupted",
                Some(ErrorCode::WakeInterruptedRecoveryRequired.as_str()),
                &reason,
                &ids,
            )?;
            (
                AttemptState::Interrupted,
                "launched_interrupted".to_string(),
                Some(reason),
            )
        }
        other => (
            other,
            format!("settled_{}", other.as_str()),
            existing_reason,
        ),
    };

    tx.commit()
        .map_err(|e| map_sqlite_err(e, "reconcile resume child exit commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;

    Ok(result)
}

fn record_candidate_suppression(
    paths: &ProfilePaths,
    store_incarnation_id: &str,
    now: DateTime<Utc>,
    cand: &PendingResumeCandidate,
    outcome: &str,
    error_code: Option<&str>,
    reason: &str,
) -> Result<()> {
    let (_shared, mut conn, _meta) = open_existing_v3_rw(paths, store_incarnation_id)?;
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "record resume candidate suppression begin"))?;
    record_suppression(
        &tx,
        now,
        &cand.consumer_id,
        &cand.session_ref,
        None,
        None,
        outcome,
        error_code,
        reason,
        &[cand.delivery_id],
    )?;
    tx.commit()
        .map_err(|e| map_sqlite_err(e, "record resume candidate suppression commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    Ok(())
}

fn revoke_expired_grant(
    paths: &ProfilePaths,
    store_incarnation_id: &str,
    now: DateTime<Utc>,
    cand: &PendingResumeCandidate,
) -> Result<()> {
    let (_shared, mut conn, _meta) = open_existing_v3_rw(paths, store_incarnation_id)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "revoke expired resume grant begin"))?;
    tx.execute(
        "UPDATE resume_grants SET state = 'revoked', revoked_at = ?1, revoke_reason = 'expired_before_launch' \
         WHERE grant_id = ?2 AND state = 'active'",
        params![&now_s, &cand.resume_grant_id],
    )
    .map_err(|e| map_sqlite_err(e, "revoke expired resume grant"))?;
    record_suppression(
        &tx,
        now,
        &cand.consumer_id,
        &cand.session_ref,
        None,
        None,
        "expired",
        Some(ErrorCode::ResumeUnauthorized.as_str()),
        "grant_past_grace_or_expiry",
        &[cand.delivery_id],
    )?;
    tx.commit()
        .map_err(|e| map_sqlite_err(e, "revoke expired resume grant commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    Ok(())
}

fn ensure_launch_log_started(
    paths: &ProfilePaths,
    launcher_id: &str,
    attempt_id: &str,
    occurrence_id: &str,
    sr: &SessionRef,
    now: DateTime<Utc>,
) -> Result<()> {
    let (_shared, mut conn, _meta) = open_existing_latest_rw(paths)?;
    let now = truncate_to_millis(now);
    let now_s = format_utc_rfc3339_ms(now);
    let now_ms = now.timestamp_millis();
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "record resume launch start begin"))?;
    let updated = tx
        .execute(
            "UPDATE resume_launch_log SET outcome = 'launched' WHERE attempt_id = ?1",
            params![attempt_id],
        )
        .map_err(|e| map_sqlite_err(e, "update reserved resume_launch_log"))?;
    if updated == 0 {
        let launch_id = generate_prefixed_id("rlaunch_")?;
        tx.execute(
            "INSERT INTO resume_launch_log \
             (launch_id, launcher_id, attempt_id, occurrence_id, harness, host_profile, session_id, \
              launched_at, launched_at_unix_ms, outcome) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'launched')",
            params![
                &launch_id,
                launcher_id,
                attempt_id,
                occurrence_id,
                &sr.harness,
                &sr.host_profile,
                &sr.session_id,
                &now_s,
                now_ms,
            ],
        )
        .map_err(|e| map_sqlite_err(e, "insert resume_launch_log"))?;
    }
    tx.commit()
        .map_err(|e| map_sqlite_err(e, "record resume launch start commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    Ok(())
}

fn update_launch_log_by_attempt(
    paths: &ProfilePaths,
    attempt_id: &str,
    outcome: &str,
    mark_finished: bool,
    now: DateTime<Utc>,
) -> Result<()> {
    let (_shared, mut conn, _meta) = open_existing_latest_rw(paths)?;
    let now_s = format_utc_rfc3339_ms(truncate_to_millis(now));
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| map_sqlite_err(e, "finish resume launch log begin"))?;
    if mark_finished {
        tx.execute(
            "UPDATE resume_launch_log SET outcome = ?1, finished_at = ?2 WHERE attempt_id = ?3",
            params![outcome, &now_s, attempt_id],
        )
        .map_err(|e| map_sqlite_err(e, "update resume_launch_log"))?;
    } else {
        tx.execute(
            "UPDATE resume_launch_log SET outcome = ?1 WHERE attempt_id = ?2",
            params![outcome, attempt_id],
        )
        .map_err(|e| map_sqlite_err(e, "update resume_launch_log"))?;
    }
    tx.commit()
        .map_err(|e| map_sqlite_err(e, "finish resume launch log commit"))?;
    tighten_db_sidecar_perms(&paths.db_path)?;
    Ok(())
}
