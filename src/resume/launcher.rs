use chrono::{DateTime, Utc};
use rusqlite::{OptionalExtension, params};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::str::FromStr;
use std::thread;
use std::time::{Duration as StdDuration, Instant};

use crate::config::{CallerContext, ProfileConfig, ResumeLauncherConfig};
use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    AttemptState, LauncherStdinMode, PROTOCOL_VERSION, PendingResumeCandidate, ResumeClaimRequest,
    ResumeDispatchOutcome, ResumeRunResponse, SessionDetachRequest, SessionRef,
    WakeMarkDispatchingRequest, WakeReleaseUnsentRequest, WakeStatus, WriterExclusionInfo,
};
use crate::paths::{ProfilePaths, STATE_DIR_ENV};
use crate::store::{
    format_utc_rfc3339_ms, generate_prefixed_id, map_sqlite_err, open_existing_latest_rw,
    tighten_db_sidecar_perms, truncate_to_millis,
};
use crate::wake::{
    consume_wake_retry_exemptions, load_attempt_delivery_ids, open_existing_v3_rw,
    record_suppression, session_detach, set_deliveries_wake_status, wake_mark_dispatching,
    wake_release_unsent,
};

use super::lock::{WriterLockGuard, try_acquire_exclusive_writer_lock};
use super::registry::{is_executable_file, load_registration_conn, resume_claim, resume_pending};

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
        return Ok(ResumeDispatchOutcome {
            occurrence_id: cand.occurrence_id.clone(),
            delivery_id: cand.delivery_id,
            consumer_id: cand.consumer_id.clone(),
            session_ref: cand.session_ref.clone(),
            outcome: "cancelled".to_string(),
            launcher_id: cand.resolved_launcher_id.clone(),
            attempt_id: None,
            attempt_state: None,
            error_code: None,
            reason: Some("scheduler_shutdown_before_claim".to_string()),
            child_exit_code: None,
        });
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
            return Ok(ResumeDispatchOutcome {
                occurrence_id: cand.occurrence_id.clone(),
                delivery_id: cand.delivery_id,
                consumer_id: cand.consumer_id.clone(),
                session_ref: cand.session_ref.clone(),
                outcome: "deferred_live_session".to_string(),
                launcher_id: None,
                attempt_id: None,
                attempt_state: None,
                error_code: Some(ErrorCode::LeaseHeldByOther.as_str().to_string()),
                reason: cand.reason.clone(),
                child_exit_code: None,
            });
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
            return Ok(ResumeDispatchOutcome {
                occurrence_id: cand.occurrence_id.clone(),
                delivery_id: cand.delivery_id,
                consumer_id: cand.consumer_id.clone(),
                session_ref: cand.session_ref.clone(),
                outcome: "blocked_stopped".to_string(),
                launcher_id: None,
                attempt_id: None,
                attempt_state: None,
                error_code: Some(ErrorCode::SessionStopped.as_str().to_string()),
                reason: Some("session_stopped".to_string()),
                child_exit_code: None,
            });
        }
        "interrupted_recovery_required" => {
            return Ok(ResumeDispatchOutcome {
                occurrence_id: cand.occurrence_id.clone(),
                delivery_id: cand.delivery_id,
                consumer_id: cand.consumer_id.clone(),
                session_ref: cand.session_ref.clone(),
                outcome: "blocked_interrupted".to_string(),
                launcher_id: None,
                attempt_id: None,
                attempt_state: None,
                error_code: Some(
                    ErrorCode::WakeInterruptedRecoveryRequired
                        .as_str()
                        .to_string(),
                ),
                reason: Some("wake_interrupted_recovery_required".to_string()),
                child_exit_code: None,
            });
        }
        "expired_past_grace" => {
            revoke_expired_grant(paths, store_incarnation_id, now, cand)?;
            return Ok(ResumeDispatchOutcome {
                occurrence_id: cand.occurrence_id.clone(),
                delivery_id: cand.delivery_id,
                consumer_id: cand.consumer_id.clone(),
                session_ref: cand.session_ref.clone(),
                outcome: "expired".to_string(),
                launcher_id: None,
                attempt_id: None,
                attempt_state: None,
                error_code: Some(ErrorCode::ResumeUnauthorized.as_str().to_string()),
                reason: cand.reason.clone(),
                child_exit_code: None,
            });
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
            return Ok(ResumeDispatchOutcome {
                occurrence_id: cand.occurrence_id.clone(),
                delivery_id: cand.delivery_id,
                consumer_id: cand.consumer_id.clone(),
                session_ref: cand.session_ref.clone(),
                outcome: "unsupported".to_string(),
                launcher_id: cand.resolved_launcher_id.clone(),
                attempt_id: None,
                attempt_state: None,
                error_code: Some(err_code.as_str().to_string()),
                reason: cand.reason.clone(),
                child_exit_code: None,
            });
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
            return Ok(ResumeDispatchOutcome {
                occurrence_id: cand.occurrence_id.clone(),
                delivery_id: cand.delivery_id,
                consumer_id: cand.consumer_id.clone(),
                session_ref: cand.session_ref.clone(),
                outcome: "failed_precheck".to_string(),
                launcher_id: cand.resolved_launcher_id.clone(),
                attempt_id: None,
                attempt_state: None,
                error_code: Some(ErrorCode::NotFound.as_str().to_string()),
                reason: cand.reason.clone(),
                child_exit_code: None,
            });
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
            return Ok(ResumeDispatchOutcome {
                occurrence_id: cand.occurrence_id.clone(),
                delivery_id: cand.delivery_id,
                consumer_id: cand.consumer_id.clone(),
                session_ref: cand.session_ref.clone(),
                outcome: "rate_limited".to_string(),
                launcher_id: cand.resolved_launcher_id.clone(),
                attempt_id: None,
                attempt_state: None,
                error_code: Some(ErrorCode::ServiceUnavailable.as_str().to_string()),
                reason: Some("max_launches_per_hour_exceeded".to_string()),
                child_exit_code: None,
            });
        }
        "ready" => {}
        other => {
            return Ok(ResumeDispatchOutcome {
                occurrence_id: cand.occurrence_id.clone(),
                delivery_id: cand.delivery_id,
                consumer_id: cand.consumer_id.clone(),
                session_ref: cand.session_ref.clone(),
                outcome: "failed_precheck".to_string(),
                launcher_id: cand.resolved_launcher_id.clone(),
                attempt_id: None,
                attempt_state: None,
                error_code: None,
                reason: Some(other.to_string()),
                child_exit_code: None,
            });
        }
    }

    // Reload local trusted registration & launcher config immediately before locking.
    let reg = {
        let (_shared, conn, _meta) = open_existing_v3_rw(paths, store_incarnation_id)?;
        load_registration_conn(&conn, &cand.session_ref)?
    };
    let Some(reg) = reg else {
        return Ok(ResumeDispatchOutcome {
            occurrence_id: cand.occurrence_id.clone(),
            delivery_id: cand.delivery_id,
            consumer_id: cand.consumer_id.clone(),
            session_ref: cand.session_ref.clone(),
            outcome: "unsupported".to_string(),
            launcher_id: None,
            attempt_id: None,
            attempt_state: None,
            error_code: Some(ErrorCode::ResumeUnsupported.as_str().to_string()),
            reason: Some("session_not_registered".to_string()),
            child_exit_code: None,
        });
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
        return Ok(ResumeDispatchOutcome {
            occurrence_id: cand.occurrence_id.clone(),
            delivery_id: cand.delivery_id,
            consumer_id: cand.consumer_id.clone(),
            session_ref: cand.session_ref.clone(),
            outcome: "unsupported".to_string(),
            launcher_id: None,
            attempt_id: None,
            attempt_state: None,
            error_code: Some(ErrorCode::ResumeUnsupported.as_str().to_string()),
            reason: Some("no_enabled_resume_launcher".to_string()),
            child_exit_code: None,
        });
    };

    if launcher_cfg.exclusion_mechanism != reg.exclusion_mechanism {
        return Ok(ResumeDispatchOutcome {
            occurrence_id: cand.occurrence_id.clone(),
            delivery_id: cand.delivery_id,
            consumer_id: cand.consumer_id.clone(),
            session_ref: cand.session_ref.clone(),
            outcome: "unsupported".to_string(),
            launcher_id: Some(launcher_config_id.to_string()),
            attempt_id: None,
            attempt_state: None,
            error_code: Some(ErrorCode::ResumeUnsupported.as_str().to_string()),
            reason: Some("exclusion_mechanism_mismatch".to_string()),
            child_exit_code: None,
        });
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
        return Ok(ResumeDispatchOutcome {
            occurrence_id: cand.occurrence_id.clone(),
            delivery_id: cand.delivery_id,
            consumer_id: cand.consumer_id.clone(),
            session_ref: cand.session_ref.clone(),
            outcome: "deferred_locked_live".to_string(),
            launcher_id: Some(launcher_config_id.to_string()),
            attempt_id: None,
            attempt_state: None,
            error_code: Some(ErrorCode::SessionLockedLive.as_str().to_string()),
            reason: Some("session_locked_live".to_string()),
            child_exit_code: None,
        });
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
            return Ok(ResumeDispatchOutcome {
                occurrence_id: cand.occurrence_id.clone(),
                delivery_id: cand.delivery_id,
                consumer_id: cand.consumer_id.clone(),
                session_ref: cand.session_ref.clone(),
                outcome: mapped_outcome.to_string(),
                launcher_id: Some(launcher_config_id.to_string()),
                attempt_id: None,
                attempt_state: None,
                error_code: Some(err.code.as_str().to_string()),
                reason: Some(err.message),
                child_exit_code: None,
            });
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
        return Ok(ResumeDispatchOutcome {
            occurrence_id: cand.occurrence_id.clone(),
            delivery_id: cand.delivery_id,
            consumer_id: cand.consumer_id.clone(),
            session_ref: cand.session_ref.clone(),
            outcome: if is_cancelled {
                "cancelled".to_string()
            } else {
                "failed_precheck".to_string()
            },
            launcher_id: Some(launcher_config_id.to_string()),
            attempt_id: Some(claim.attempt_id),
            attempt_state: Some(AttemptState::Deferred),
            error_code: if is_cancelled {
                None
            } else {
                Some(ErrorCode::NotFound.as_str().to_string())
            },
            reason: Some(fail_reason),
            child_exit_code: None,
        });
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
        return Ok(ResumeDispatchOutcome {
            occurrence_id: cand.occurrence_id.clone(),
            delivery_id: cand.delivery_id,
            consumer_id: cand.consumer_id.clone(),
            session_ref: cand.session_ref.clone(),
            outcome: "dropped".to_string(),
            launcher_id: Some(launcher_config_id.to_string()),
            attempt_id: Some(claim.attempt_id),
            attempt_state: Some(AttemptState::Dropped),
            error_code: None,
            reason: dispatched.reason,
            child_exit_code: None,
        });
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
            return Ok(ResumeDispatchOutcome {
                occurrence_id: cand.occurrence_id.clone(),
                delivery_id: cand.delivery_id,
                consumer_id: cand.consumer_id.clone(),
                session_ref: cand.session_ref.clone(),
                outcome: "failed_precheck".to_string(),
                launcher_id: Some(launcher_config_id.to_string()),
                attempt_id: Some(claim.attempt_id),
                attempt_state: Some(AttemptState::Deferred),
                error_code: Some(ErrorCode::ServiceUnavailable.as_str().to_string()),
                reason: Some(format!("spawn_failed: {}", spawn_err)),
                child_exit_code: None,
            });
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
    Ok(ResumeDispatchOutcome {
        occurrence_id: cand.occurrence_id.clone(),
        delivery_id: cand.delivery_id,
        consumer_id: cand.consumer_id.clone(),
        session_ref: cand.session_ref.clone(),
        outcome: final_outcome,
        launcher_id: Some(launcher_config_id.to_string()),
        attempt_id: Some(claim.attempt_id),
        attempt_state: Some(final_state),
        error_code: if final_state == AttemptState::Interrupted {
            Some(
                ErrorCode::WakeInterruptedRecoveryRequired
                    .as_str()
                    .to_string(),
            )
        } else {
            None
        },
        reason: fail_reason,
        child_exit_code: exit_code,
    })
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
