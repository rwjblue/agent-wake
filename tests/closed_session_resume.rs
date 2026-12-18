use chrono::{DateTime, Duration, Utc};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;
use tempfile::TempDir;

use agent_wake::config::{CallerContext, ProfileConfig, ResumeLauncherConfig};
use agent_wake::error::ErrorCode;
use agent_wake::model::{
    AttachMode, AttemptState, Capabilities, ClearStopSource, ExclusionMechanism, ExpireSpec,
    LauncherStdinMode, LocalReadiness, LockHandoffMode, ObservedEvidence, Policy,
    ResumeClaimRequest, ResumeRegisterRequest, ResumeUnregisterRequest, ScheduleSpec,
    ScheduleTimerInput, SessionAttachRequest, SessionRef, SurfaceVisibility, TimerPayloadInput,
    WriterExclusionInfo,
};
use agent_wake::paths::ProfilePaths;
use agent_wake::resume::{
    ResumeRunOptions, resume_claim, resume_pending, resume_register, resume_unregister,
    run_pending_resumes, try_acquire_exclusive_writer_lock, try_acquire_shared_writer_lock,
};
use agent_wake::scheduler::{RunOptions, run_foreground, tick_due_timers};
use agent_wake::store;
use agent_wake::timers;
use agent_wake::wake;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_agent-wake")
}

#[cfg(unix)]
fn write_executable_script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn write_child_confirm_script(
    script_path: &Path,
    log_path: &Path,
    harness: &str,
    host_profile: &str,
    session_id: &str,
    consumer_id: &str,
) {
    // Harness-independent child executable that receives AGENT_WAKE_RESUME_HANDOFF_TOKEN,
    // attaches via `resume_handoff`, confirms with `payload_marker_observed`, settles, and detaches.
    let script = format!(
        r#"#!/bin/sh
set -eu
echo "LAUNCHED session_path=$1 session_id=$2 target=$AGENT_WAKE_RESUME_TARGET_SESSION_ID lock_held=$AGENT_WAKE_RESUME_LOCK_HELD" >> "{log}"
ATTACH_JSON=$(cat <<EOF | "{bin}" --state-dir "$AGENT_WAKE_STATE_DIR" --profile "$AGENT_WAKE_PROFILE" wire
{{
  "protocol_version": 1,
  "op": "session.attach",
  "wake_profile": "$AGENT_WAKE_PROFILE",
  "attach_mode": "resume_handoff",
  "handoff_token": "$AGENT_WAKE_RESUME_HANDOFF_TOKEN",
  "session_ref": {{
    "harness": "{harness}",
    "host_profile": "{host_profile}",
    "session_id": "{session_id}"
  }},
  "consumer_ids": ["{consumer_id}"],
  "surface_mode": "headless-cli",
  "surface_visibility": "headless_owned",
  "capabilities": {{
    "pull": true,
    "notify_passive": true,
    "notify_next_turn": false,
    "same_chat_wake": true,
    "closed_session_resume": true,
    "draft_detection": false,
    "confirmation_threshold": "payload_marker_observed"
  }},
  "local_readiness": "ready"
}}
EOF
)
INC=$(printf '%s' "$ATTACH_JSON" | sed -n 's/.*"store_incarnation_id":"\([^"]*\)".*/\1/p')
ATT=$(printf '%s' "$ATTACH_JSON" | sed -n 's/.*"attachment_id":"\([^"]*\)".*/\1/p')
EPOCH=$(printf '%s' "$ATTACH_JSON" | sed -n 's/.*"owner_epoch":\([0-9]*\).*/\1/p')
ATTM=$(printf '%s' "$ATTACH_JSON" | sed -n 's/.*"attempt_id":"\([^"]*\)".*/\1/p')
NONCE=$(printf '%s' "$ATTACH_JSON" | sed -n 's/.*"wake_nonce":"\([^"]*\)".*/\1/p')

cat <<EOF | "{bin}" --state-dir "$AGENT_WAKE_STATE_DIR" --profile "$AGENT_WAKE_PROFILE" wire > /dev/null
{{
  "protocol_version": 1,
  "op": "wake.confirm",
  "wake_profile": "$AGENT_WAKE_PROFILE",
  "expected_store_incarnation_id": "$INC",
  "attempt_id": "$ATTM",
  "attachment_id": "$ATT",
  "binding_revision": 1,
  "owner_epoch": $EPOCH,
  "observed_evidence": "payload_marker_observed",
  "correlation": {{
    "session_id": "{session_id}",
    "wake_nonce": "$NONCE"
  }}
}}
EOF

cat <<EOF | "{bin}" --state-dir "$AGENT_WAKE_STATE_DIR" --profile "$AGENT_WAKE_PROFILE" wire > /dev/null
{{
  "protocol_version": 1,
  "op": "wake.turn_settled",
  "wake_profile": "$AGENT_WAKE_PROFILE",
  "expected_store_incarnation_id": "$INC",
  "attempt_id": "$ATTM",
  "attachment_id": "$ATT",
  "binding_revision": 1,
  "owner_epoch": $EPOCH,
  "turn_outcome": "completed"
}}
EOF

cat <<EOF | "{bin}" --state-dir "$AGENT_WAKE_STATE_DIR" --profile "$AGENT_WAKE_PROFILE" wire > /dev/null
{{
  "protocol_version": 1,
  "op": "session.detach",
  "wake_profile": "$AGENT_WAKE_PROFILE",
  "expected_store_incarnation_id": "$INC",
  "attachment_id": "$ATT",
  "binding_revision": 1,
  "owner_epoch": $EPOCH,
  "reason": "resume_handoff_complete"
}}
EOF
echo "CONFIRMED attempt=$ATTM" >> "{log}"
"#,
        log = log_path.display(),
        bin = bin(),
        harness = harness,
        host_profile = host_profile,
        session_id = session_id,
        consumer_id = consumer_id,
    );
    write_executable_script(script_path, &script);
}

fn schedule_due_resume_timer(
    paths: &ProfilePaths,
    op: &CallerContext,
    session_ref: &SessionRef,
    consumer_id: &str,
    request_id: &str,
    grace_seconds: i64,
    now: DateTime<Utc>,
) -> (String, u64) {
    let sched = timers::schedule(
        paths,
        op,
        &ScheduleTimerInput {
            request_id: request_id.to_string(),
            consumer_id: consumer_id.to_string(),
            pinned_session_ref: Some(session_ref.clone()),
            schedule_spec: ScheduleSpec::Relative { delay_seconds: 0 },
            grace_seconds,
            expire_spec: ExpireSpec::None,
            allow_late_open_wake: false,
            requested_policy: Policy::ResumeIfClosed,
            payload: TimerPayloadInput {
                kind: "timer.reminder".to_string(),
                subject_ref: "deploy:check".to_string(),
                summary: "Recheck closed deployment".to_string(),
                details: serde_json::Map::new(),
            },
        },
        now,
    )
    .unwrap();
    let tick = tick_due_timers(paths, now + Duration::seconds(1)).unwrap();
    assert_eq!(tick.fired.len(), 1);
    (sched.occurrence_id, tick.fired[0].delivery_id)
}

#[cfg(unix)]
#[test]
fn closed_session_resume_launches_once_and_does_not_relaunch_after_confirmation() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let session_file = dir.path().join("sess-01.jsonl");
    fs::write(&session_file, "{\"type\":\"session\"}\n").unwrap();
    let log_file = dir.path().join("launch.log");
    let script_path = dir.path().join("resume-child.sh");

    let session_ref = SessionRef {
        harness: "generic-harness".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-01".to_string(),
    };
    let consumer_id = "generic:sess-01";
    let exclusion_key = "generic:sess-01:key";

    write_child_confirm_script(
        &script_path,
        &log_file,
        &session_ref.harness,
        &session_ref.host_profile,
        &session_ref.session_id,
        consumer_id,
    );

    let mut cfg = ProfileConfig::default();
    cfg.resume_launchers.insert(
        "generic-local".to_string(),
        ResumeLauncherConfig {
            enabled: true,
            harness: session_ref.harness.clone(),
            host_profile: None,
            executable: script_path.to_str().unwrap().to_string(),
            args: vec!["{session_path}".to_string(), "{session_id}".to_string()],
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            handoff_mode: LockHandoffMode::LauncherHeldExclusive,
            stdin_mode: LauncherStdinMode::Null,
            mode: Default::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: 60,
            env: BTreeMap::new(),
            timeout_seconds: 30,
            max_launches_per_hour: 5,
        },
    );
    cfg.save_private(&paths).unwrap();

    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: session_file.to_str().unwrap().to_string(),
            exclusion_key: exclusion_key.to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: Some("generic-local".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    let (_occ_id, delivery_id) =
        schedule_due_resume_timer(&paths, &op, &session_ref, consumer_id, "req-1", 600, now);

    // First resume run launches child, hands off single-use token, confirms wake once.
    let run1 = run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(run1.results.len(), 1);
    assert_eq!(run1.results[0].outcome, "launched_confirmed");
    assert_eq!(run1.results[0].delivery_id, delivery_id);

    let log_text = fs::read_to_string(&log_file).unwrap();
    assert_eq!(log_text.matches("LAUNCHED ").count(), 1);
    assert_eq!(log_text.matches("CONFIRMED ").count(), 1);

    // Second resume run finds zero pending resume candidates (grant already consumed; bounded attempts).
    let run2 = run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert!(run2.results.is_empty());
    assert_eq!(
        fs::read_to_string(&log_file)
            .unwrap()
            .matches("LAUNCHED ")
            .count(),
        1
    );
}

#[cfg(unix)]
#[test]
fn live_open_session_or_multi_view_shared_lock_defers_without_spawning_duplicate_writer() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let session_file = dir.path().join("sess-live.jsonl");
    fs::write(&session_file, "{}\n").unwrap();
    let log_file = dir.path().join("live-launch.log");
    let script_path = dir.path().join("resume-child.sh");

    let session_ref = SessionRef {
        harness: "generic-harness".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-live".to_string(),
    };
    let consumer_id = "generic:sess-live";
    let exclusion_key = "generic:sess-live:key";

    write_child_confirm_script(
        &script_path,
        &log_file,
        &session_ref.harness,
        &session_ref.host_profile,
        &session_ref.session_id,
        consumer_id,
    );

    let mut cfg = ProfileConfig::default();
    cfg.resume_launchers.insert(
        "generic-local".to_string(),
        ResumeLauncherConfig {
            enabled: true,
            harness: session_ref.harness.clone(),
            host_profile: None,
            executable: script_path.to_str().unwrap().to_string(),
            args: vec!["{session_path}".to_string(), "{session_id}".to_string()],
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            handoff_mode: LockHandoffMode::LauncherHeldExclusive,
            stdin_mode: LauncherStdinMode::Null,
            mode: Default::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: 60,
            env: BTreeMap::new(),
            timeout_seconds: 30,
            max_launches_per_hour: 5,
        },
    );
    cfg.save_private(&paths).unwrap();

    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: session_file.to_str().unwrap().to_string(),
            exclusion_key: exclusion_key.to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: Some("generic-local".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    // Case 1: Live attached session (busy / owner lease active).
    let att = wake::session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            session_ref: session_ref.clone(),
            consumer_ids: vec![consumer_id.to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            expected_store_incarnation_id: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities {
                pull: true,
                notify_passive: true,
                notify_next_turn: false,
                same_chat_wake: true,
                closed_session_resume: true,
                draft_detection: true,
                confirmation_threshold: ObservedEvidence::PayloadMarkerObserved,
            },
            local_readiness: LocalReadiness::Busy,
            guard_reason: Some("turn_in_progress".to_string()),
            lease_ttl_seconds: Some(60),
        },
        now,
    )
    .unwrap();

    let (_occ_id, _delivery_id) =
        schedule_due_resume_timer(&paths, &op, &session_ref, consumer_id, "req-live", 600, now);

    // Launcher must defer without spawning and without consuming the grant.
    let run_while_attached =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(run_while_attached.results.len(), 1);
    assert_eq!(
        run_while_attached.results[0].outcome,
        "deferred_live_session"
    );
    assert_eq!(
        run_while_attached.results[0].reason.as_deref(),
        Some("live_attachment_owns_session")
    );
    assert!(
        !log_file.exists(),
        "launcher must not spawn while session is attached"
    );

    // Detach lease so only cooperative multi-view SHARED locks remain.
    wake::session_detach(
        &paths,
        &op,
        &agent_wake::model::SessionDetachRequest {
            expected_store_incarnation_id: att.store_incarnation_id.clone(),
            attachment_id: att.attachment_id.clone(),
            binding_revision: att.binding_revision,
            owner_epoch: att.owner_epoch,
            reason: Some("view_closed_lease_gone".to_string()),
        },
        Utc::now(),
    )
    .unwrap();

    // Case 2: Two cooperating views hold SHARED locks concurrently.
    let view1 = try_acquire_shared_writer_lock(
        &paths,
        exclusion_key,
        ExclusionMechanism::SqliteDeleteSharedExclusive,
    )
    .unwrap()
    .expect("view1 should acquire SHARED lock");
    let view2 = try_acquire_shared_writer_lock(
        &paths,
        exclusion_key,
        ExclusionMechanism::SqliteDeleteSharedExclusive,
    )
    .unwrap()
    .expect("view2 should coexist with view1 SHARED lock");

    let run_two_views =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(run_two_views.results[0].outcome, "deferred_locked_live");
    assert_eq!(
        run_two_views.results[0].reason.as_deref(),
        Some("session_locked_live")
    );
    assert!(!log_file.exists());

    // Drop View 1; View 2 still holds SHARED lock and MUST continue blocking launcher!
    drop(view1);
    let run_one_view =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(run_one_view.results[0].outcome, "deferred_locked_live");
    assert_eq!(
        run_one_view.results[0].reason.as_deref(),
        Some("session_locked_live")
    );
    assert!(!log_file.exists());

    // Drop View 2; now session is genuinely closed and the unconsumed grant launches once!
    drop(view2);
    let run_closed =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(run_closed.results[0].outcome, "launched_confirmed");
    assert_eq!(
        fs::read_to_string(&log_file)
            .unwrap()
            .matches("LAUNCHED ")
            .count(),
        1
    );
}

#[cfg(unix)]
#[test]
fn pre_spawn_safety_gates_stop_archive_missing_files_mechanism_mismatch_and_rate_limit() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    let init = store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let session_file = dir.path().join("sess-safe.jsonl");
    fs::write(&session_file, "{}\n").unwrap();
    let log_file = dir.path().join("safe-launch.log");
    let script_path = dir.path().join("resume-child.sh");

    let session_ref = SessionRef {
        harness: "generic-harness".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-safe".to_string(),
    };
    let consumer_id = "generic:sess-safe";

    write_child_confirm_script(
        &script_path,
        &log_file,
        &session_ref.harness,
        &session_ref.host_profile,
        &session_ref.session_id,
        consumer_id,
    );

    // Configure launcher with mismatched mechanism first (flock_continuous vs sqlite registration).
    let mut cfg = ProfileConfig::default();
    cfg.resume_launchers.insert(
        "generic-local".to_string(),
        ResumeLauncherConfig {
            enabled: true,
            harness: session_ref.harness.clone(),
            host_profile: None,
            executable: script_path.to_str().unwrap().to_string(),
            args: vec!["{session_path}".to_string(), "{session_id}".to_string()],
            exclusion_mechanism: ExclusionMechanism::FlockContinuous,
            handoff_mode: LockHandoffMode::LauncherHeldExclusive,
            stdin_mode: LauncherStdinMode::Null,
            mode: Default::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: 60,
            env: BTreeMap::new(),
            timeout_seconds: 30,
            max_launches_per_hour: 1,
        },
    );
    cfg.save_private(&paths).unwrap();

    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: session_file.to_str().unwrap().to_string(),
            exclusion_key: "generic:sess-safe:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: Some("generic-local".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    schedule_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-safe-1",
        600,
        now,
    );

    // 1. D5 mixed-mechanism mismatch refused without spawning.
    let mismatch =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(mismatch.results[0].outcome, "unsupported");
    assert_eq!(
        mismatch.results[0].reason.as_deref(),
        Some("exclusion_mechanism_mismatch")
    );
    assert!(!log_file.exists());

    // Fix launcher mechanism to match registration (sqlite_delete_shared_exclusive).
    cfg.resume_launchers
        .get_mut("generic-local")
        .unwrap()
        .exclusion_mechanism = ExclusionMechanism::SqliteDeleteSharedExclusive;
    cfg.save_private(&paths).unwrap();

    // 2. Manual stop (session_stopped) blocks launch.
    wake::session_stop(
        &paths,
        &op,
        &init.store_incarnation_id,
        &session_ref,
        Some("operator_stop"),
        Utc::now(),
    )
    .unwrap();
    let stopped_run =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(stopped_run.results[0].outcome, "blocked_stopped");
    assert!(!log_file.exists());

    wake::session_clear_stop(
        &paths,
        &op,
        &init.store_incarnation_id,
        &session_ref,
        ClearStopSource::OperatorClear,
        Utc::now(),
    )
    .unwrap();

    // 3. Missing session artifact refuses launch cleanly.
    fs::remove_file(&session_file).unwrap();
    let missing_file =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(missing_file.results[0].outcome, "failed_precheck");
    assert_eq!(
        missing_file.results[0].reason.as_deref(),
        Some("session_path_missing")
    );
    assert!(!log_file.exists());
    fs::write(&session_file, "{}\n").unwrap();

    // 4. Archived session refuses launch cleanly.
    resume_unregister(
        &paths,
        &op,
        &ResumeUnregisterRequest {
            expected_store_incarnation_id: init.store_incarnation_id.clone(),
            session_ref: session_ref.clone(),
            archive_only: true,
        },
        Utc::now(),
    )
    .unwrap();
    let archived_run =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(archived_run.results[0].outcome, "unsupported");
    assert_eq!(
        archived_run.results[0].reason.as_deref(),
        Some("session_archived")
    );
    assert!(!log_file.exists());

    // Unarchive so first launch succeeds and consumes the 1/hour rate limit.
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: session_file.to_str().unwrap().to_string(),
            exclusion_key: "generic:sess-safe:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: Some("generic-local".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        Utc::now(),
    )
    .unwrap();

    let first_ok =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(
        first_ok.results[0].outcome, "launched_confirmed",
        "unexpected outcome: {:?}",
        first_ok.results[0]
    );

    // 5. Second due timer in the same hour is blocked by max_launches_per_hour = 1.
    schedule_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-safe-2",
        600,
        Utc::now(),
    );
    let rate_limited =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(rate_limited.results[0].outcome, "rate_limited");
    assert_eq!(
        fs::read_to_string(&log_file)
            .unwrap()
            .matches("LAUNCHED ")
            .count(),
        1
    );
}

#[cfg(unix)]
#[test]
fn child_crash_or_timeout_after_dispatch_fails_closed_into_interrupted_requiring_recover() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    let init = store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let session_file = dir.path().join("sess-crash.jsonl");
    fs::write(&session_file, "{}\n").unwrap();

    // Child script that crashes immediately without confirming the wake.
    let crash_script = dir.path().join("crash-child.sh");
    write_executable_script(&crash_script, "#!/bin/sh\nexit 42\n");

    let session_ref = SessionRef {
        harness: "generic-harness".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-crash".to_string(),
    };
    let consumer_id = "generic:sess-crash";

    let mut cfg = ProfileConfig::default();
    cfg.resume_launchers.insert(
        "crash-launcher".to_string(),
        ResumeLauncherConfig {
            enabled: true,
            harness: session_ref.harness.clone(),
            host_profile: None,
            executable: crash_script.to_str().unwrap().to_string(),
            args: vec!["{session_path}".to_string()],
            exclusion_mechanism: ExclusionMechanism::FlockContinuous,
            handoff_mode: LockHandoffMode::LauncherHeldExclusive,
            stdin_mode: LauncherStdinMode::Null,
            mode: Default::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: 60,
            env: BTreeMap::new(),
            timeout_seconds: 10,
            max_launches_per_hour: 5,
        },
    );
    cfg.save_private(&paths).unwrap();

    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: session_file.to_str().unwrap().to_string(),
            exclusion_key: "generic:sess-crash:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::FlockContinuous,
            launcher_id: Some("crash-launcher".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    schedule_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-crash",
        600,
        now,
    );

    let crashed =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(crashed.results[0].outcome, "launched_interrupted");
    let attempt_id = crashed.results[0].attempt_id.clone().unwrap();

    // Diagnostics show the interrupted attempt; a second resume_pending/run must NOT auto-retry.
    let diag = wake::wake_diagnostics(
        &paths,
        &op,
        &wake::DiagnosticsQuery {
            consumer_id: Some(consumer_id.to_string()),
            session_ref: Some(session_ref.clone()),
            limit: None,
        },
        Utc::now(),
    )
    .unwrap();
    assert_eq!(diag.sessions[0].interrupted_attempts.len(), 1);
    assert_eq!(
        diag.sessions[0].interrupted_attempts[0].attempt_id,
        attempt_id
    );

    // Operator explicitly dismisses interrupted attempt via wake.recover.
    let rec = wake::wake_recover(
        &paths,
        &op,
        &agent_wake::model::WakeRecoverRequest {
            expected_store_incarnation_id: init.store_incarnation_id,
            consumer_id: consumer_id.to_string(),
            attempt_id: attempt_id.clone(),
            disposition: agent_wake::model::RecoverDisposition::Dismiss,
            verified_old_sender_stopped: false,
        },
        Utc::now(),
    )
    .unwrap();
    assert_eq!(rec.state, AttemptState::RecoveredDismissed);

    // Timeout test: child hangs past timeout_seconds = 5 -> killed and marked interrupted.
    let hang_script = dir.path().join("hang-child.sh");
    write_executable_script(&hang_script, "#!/bin/sh\nsleep 30\n");
    cfg.resume_launchers
        .get_mut("crash-launcher")
        .unwrap()
        .executable = hang_script.to_str().unwrap().to_string();
    cfg.resume_launchers
        .get_mut("crash-launcher")
        .unwrap()
        .timeout_seconds = 5;
    cfg.save_private(&paths).unwrap();

    schedule_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-timeout",
        600,
        Utc::now(),
    );
    let timed_out =
        run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), Utc::now()).unwrap();
    assert_eq!(timed_out.results[0].outcome, "launched_interrupted");
    assert_eq!(
        timed_out.results[0].reason.as_deref(),
        Some("resume_child_timed_out")
    );
}

#[cfg(unix)]
#[test]
fn scheduler_foreground_loop_dispatches_closed_session_resume_automatically() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let session_file = dir.path().join("sess-sched.jsonl");
    fs::write(&session_file, "{}\n").unwrap();
    let log_file = dir.path().join("sched-launch.log");
    let script_path = dir.path().join("resume-child.sh");

    let session_ref = SessionRef {
        harness: "generic-harness".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-sched".to_string(),
    };
    let consumer_id = "generic:sess-sched";

    write_child_confirm_script(
        &script_path,
        &log_file,
        &session_ref.harness,
        &session_ref.host_profile,
        &session_ref.session_id,
        consumer_id,
    );

    let mut cfg = ProfileConfig::default();
    cfg.resume_launchers.insert(
        "generic-local".to_string(),
        ResumeLauncherConfig {
            enabled: true,
            harness: session_ref.harness.clone(),
            host_profile: None,
            executable: script_path.to_str().unwrap().to_string(),
            args: vec!["{session_path}".to_string(), "{session_id}".to_string()],
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            handoff_mode: LockHandoffMode::LauncherHeldExclusive,
            stdin_mode: LauncherStdinMode::Null,
            mode: Default::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: 60,
            env: BTreeMap::new(),
            timeout_seconds: 30,
            max_launches_per_hour: 5,
        },
    );
    cfg.save_private(&paths).unwrap();

    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: session_file.to_str().unwrap().to_string(),
            exclusion_key: "generic:sess-sched:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: Some("generic-local".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    // Schedule due timer without ticking manually — scheduler loop fires AND launches it.
    timers::schedule(
        &paths,
        &op,
        &ScheduleTimerInput {
            request_id: "req-sched-auto".to_string(),
            consumer_id: consumer_id.to_string(),
            pinned_session_ref: Some(session_ref.clone()),
            schedule_spec: ScheduleSpec::Relative { delay_seconds: 0 },
            grace_seconds: 600,
            expire_spec: ExpireSpec::None,
            allow_late_open_wake: false,
            requested_policy: Policy::ResumeIfClosed,
            payload: TimerPayloadInput {
                kind: "timer.reminder".to_string(),
                subject_ref: "deploy:auto".to_string(),
                summary: "Scheduler auto resume".to_string(),
                details: serde_json::Map::new(),
            },
        },
        now,
    )
    .unwrap();

    run_foreground(
        &paths,
        RunOptions {
            poll_interval_ms: 100,
            max_runtime_ms: Some(1_200),
        },
    )
    .unwrap();

    let log_text = fs::read_to_string(&log_file).unwrap();
    assert_eq!(log_text.matches("LAUNCHED ").count(), 1);
    assert_eq!(log_text.matches("CONFIRMED ").count(), 1);
    let pending = resume_pending(&paths, &op, Utc::now()).unwrap();
    assert!(pending.candidates.is_empty());
}

#[cfg(unix)]
#[test]
fn cli_resume_commands_and_config_set_resume_launcher_round_trip() {
    let dir = TempDir::new().unwrap();
    let state_dir = dir.path().join("state");
    let work_dir = dir.path().join("work");
    fs::create_dir_all(&work_dir).unwrap();
    let session_file = dir.path().join("cli-sess.jsonl");
    fs::write(&session_file, "{}\n").unwrap();
    let log_file = dir.path().join("cli-launch.log");
    let script_path = dir.path().join("cli-child.sh");

    write_child_confirm_script(
        &script_path,
        &log_file,
        "cli-harness",
        "default",
        "cli-sess",
        "cli:sess",
    );

    let run_cli = |args: &[&str]| -> Value {
        let out = Command::new(bin())
            .arg("--state-dir")
            .arg(&state_dir)
            .arg("--json")
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "cli {:?} failed: stdout={} stderr={}",
            args,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    };

    run_cli(&["init"]);
    let set_l = run_cli(&[
        "config",
        "set-resume-launcher",
        "cli-local",
        "--harness",
        "cli-harness",
        "--executable",
        script_path.to_str().unwrap(),
        "--arg",
        "{session_path}",
        "--arg",
        "{session_id}",
        "--exclusion-mechanism",
        "sqlite_delete_shared_exclusive",
        "--stdin-mode",
        "null",
    ]);
    assert_eq!(set_l["ok"], true);

    let reg = run_cli(&[
        "resume",
        "register",
        "--harness",
        "cli-harness",
        "--host-profile",
        "default",
        "--session-id",
        "cli-sess",
        "--consumer",
        "cli:sess",
        "--workspace",
        work_dir.to_str().unwrap(),
        "--session-path",
        session_file.to_str().unwrap(),
        "--exclusion-key",
        "cli:sess:key",
        "--exclusion-mechanism",
        "sqlite_delete_shared_exclusive",
    ]);
    assert_eq!(reg["ok"], true);

    let list = run_cli(&["resume", "list"]);
    assert_eq!(list["registrations"].as_array().unwrap().len(), 1);

    let sched = run_cli(&[
        "timers",
        "schedule",
        "--request-id",
        "cli-resume-1",
        "--consumer",
        "cli:sess",
        "--harness",
        "cli-harness",
        "--host-profile",
        "default",
        "--session-id",
        "cli-sess",
        "--in",
        "0s",
        "--policy",
        "resume_if_closed",
        "--subject-ref",
        "deploy:cli-test",
        "--summary",
        "CLI closed resume test",
    ]);
    assert_eq!(sched["requested_policy"], "resume_if_closed");

    run_cli(&["scheduler", "tick"]);

    let pending = run_cli(&["resume", "pending"]);
    assert_eq!(pending["candidates"].as_array().unwrap().len(), 1);
    assert_eq!(pending["candidates"][0]["status"], "ready");

    let run = run_cli(&["resume", "run"]);
    assert_eq!(run["results"][0]["outcome"], "launched_confirmed");
    assert_eq!(
        fs::read_to_string(&log_file)
            .unwrap()
            .matches("CONFIRMED ")
            .count(),
        1
    );
}

#[cfg(unix)]
#[test]
fn writer_exclusion_survives_launcher_sigkill_for_flock_and_sqlite_child_lock() {
    use rusqlite::Connection;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let session_file = dir.path().join("sess-flock.jsonl");
    fs::write(&session_file, "{}\n").unwrap();

    let ready_flag = dir.path().join("child-ready");
    let release_flag = dir.path().join("child-release");
    let child_script = dir.path().join("hold-flock-child.sh");
    write_executable_script(
        &child_script,
        &format!(
            "#!/bin/sh\ntouch '{}'\nwhile [ ! -f '{}' ]; do sleep 0.05; done\n",
            ready_flag.display(),
            release_flag.display()
        ),
    );

    let mut cfg = ProfileConfig::default();
    cfg.resume_launchers.insert(
        "flock-launcher".to_string(),
        ResumeLauncherConfig {
            enabled: true,
            harness: "flock-harness".to_string(),
            host_profile: None,
            executable: child_script.to_str().unwrap().to_string(),
            args: vec!["{session_path}".to_string()],
            env: BTreeMap::new(),
            exclusion_mechanism: ExclusionMechanism::FlockContinuous,
            handoff_mode: LockHandoffMode::InheritedLockFd,
            stdin_mode: LauncherStdinMode::Null,
            mode: Default::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: 60,
            timeout_seconds: 30,
            max_launches_per_hour: 10,
        },
    );
    cfg.save_private(&paths).unwrap();

    let sr = SessionRef {
        harness: "flock-harness".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-flock".to_string(),
    };
    let excl_key = "flock-harness:sess-flock";
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: sr.clone(),
            consumer_id: "flock:sess".to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: session_file.to_str().unwrap().to_string(),
            exclusion_key: excl_key.to_string(),
            exclusion_mechanism: ExclusionMechanism::FlockContinuous,
            launcher_id: Some("flock-launcher".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    schedule_due_resume_timer(&paths, &op, &sr, "flock:sess", "req-flock-kill", 600, now);

    // Launch `agent-wake resume run` as a separate subprocess, wait until child starts, then
    // SIGKILL the launcher process while the child is still running.
    let mut launcher_proc = Command::new(env!("CARGO_BIN_EXE_agent-wake"))
        .args([
            "--state-dir",
            dir.path().to_str().unwrap(),
            "resume",
            "run",
            "--json",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let wait_deadline = Instant::now() + Duration::from_secs(5);
    while !ready_flag.exists() {
        assert!(
            Instant::now() < wait_deadline,
            "child did not signal ready before deadline"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    launcher_proc.kill().unwrap();
    let _ = launcher_proc.wait();

    // Even after the launcher was SIGKILLed, the surviving child still holds the inherited kernel
    // flock LOCK_EX open file description, blocking both SHARED views and competing EXCLUSIVE runs.
    assert!(
        try_acquire_shared_writer_lock(&paths, excl_key, ExclusionMechanism::FlockContinuous)
            .unwrap()
            .is_none(),
        "SHARED lock must fail while surviving child holds inherited flock"
    );
    assert!(
        try_acquire_exclusive_writer_lock(&paths, excl_key, ExclusionMechanism::FlockContinuous)
            .unwrap()
            .is_none(),
        "EXCLUSIVE lock must fail while surviving child holds inherited flock"
    );

    // Let the surviving child exit cleanly -> kernel automatically releases flock.
    fs::write(&release_flag, "go").unwrap();
    let release_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(_g) =
            try_acquire_shared_writer_lock(&paths, excl_key, ExclusionMechanism::FlockContinuous)
                .unwrap()
        {
            break;
        }
        assert!(
            Instant::now() < release_deadline,
            "flock was not released after surviving child exited"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // Part 2: SQLite companion child lock also keeps exclusion alive if launcher drops primary lock.
    let sql_key = "sqlite-harness:sess-child-lock";
    let primary_guard = try_acquire_exclusive_writer_lock(
        &paths,
        sql_key,
        ExclusionMechanism::SqliteDeleteSharedExclusive,
    )
    .unwrap()
    .expect("launcher acquires primary EXCLUSIVE");
    let child_lock_path = primary_guard
        .child_lock_path()
        .expect("sqlite guard exposes companion child lock path")
        .to_path_buf();

    // Child acquires EXCLUSIVE on companion child lock while parent still holds primary.
    let child_conn = Connection::open(&child_lock_path).unwrap();
    child_conn
        .execute_batch("PRAGMA busy_timeout = 0; BEGIN EXCLUSIVE;")
        .unwrap();

    // Launcher dies / drops primary lock while child is still writing.
    drop(primary_guard);

    assert!(
        try_acquire_shared_writer_lock(
            &paths,
            sql_key,
            ExclusionMechanism::SqliteDeleteSharedExclusive
        )
        .unwrap()
        .is_none(),
        "SHARED view must be blocked while surviving child holds companion child lock"
    );
    assert!(
        try_acquire_exclusive_writer_lock(
            &paths,
            sql_key,
            ExclusionMechanism::SqliteDeleteSharedExclusive
        )
        .unwrap()
        .is_none(),
        "Second launcher must be blocked while surviving child holds companion child lock"
    );

    // Once child exits and releases companion child lock, SHARED and EXCLUSIVE succeed again.
    child_conn.execute_batch("ROLLBACK;").unwrap();
    drop(child_conn);
    assert!(
        try_acquire_shared_writer_lock(
            &paths,
            sql_key,
            ExclusionMechanism::SqliteDeleteSharedExclusive
        )
        .unwrap()
        .is_some()
    );
}

#[test]
fn concurrent_resume_claims_enforce_max_launches_per_hour_atomically() {
    use std::sync::{Arc, Barrier};

    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    let init = store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let dummy_exec = dir.path().join("noop.sh");
    write_executable_script(&dummy_exec, "#!/bin/sh\nexit 0\n");

    let mut cfg = ProfileConfig::default();
    cfg.resume_launchers.insert(
        "burst-limited".to_string(),
        ResumeLauncherConfig {
            enabled: true,
            harness: "burst".to_string(),
            host_profile: None,
            executable: dummy_exec.to_str().unwrap().to_string(),
            args: vec!["{session_path}".to_string()],
            env: BTreeMap::new(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            handoff_mode: LockHandoffMode::LauncherHeldExclusive,
            stdin_mode: LauncherStdinMode::Null,
            mode: Default::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: 60,
            timeout_seconds: 30,
            max_launches_per_hour: 1,
        },
    );
    cfg.save_private(&paths).unwrap();

    for i in 0..3 {
        let sid = format!("burst-sess-{}", i);
        let cid = format!("burst:{}", i);
        let sfile = dir.path().join(format!("burst-{}.jsonl", i));
        fs::write(&sfile, "{}\n").unwrap();
        let sr = SessionRef {
            harness: "burst".to_string(),
            host_profile: "default".to_string(),
            session_id: sid.clone(),
        };
        resume_register(
            &paths,
            &op,
            &ResumeRegisterRequest {
                session_ref: sr.clone(),
                consumer_id: cid.clone(),
                workspace_path: work_dir.to_str().unwrap().to_string(),
                session_path: sfile.to_str().unwrap().to_string(),
                exclusion_key: format!("burst:key:{}", i),
                exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
                launcher_id: Some("burst-limited".to_string()),
                surface_kind: None,
                surface_context: None,
                archived: false,
            },
            now,
        )
        .unwrap();
        schedule_due_resume_timer(
            &paths,
            &op,
            &sr,
            &cid,
            &format!("req-burst-{}", i),
            600,
            now,
        );
    }
    let pending = resume_pending(&paths, &op, now).unwrap();
    assert_eq!(pending.candidates.len(), 3);
    let targets: Vec<_> = pending
        .candidates
        .into_iter()
        .enumerate()
        .map(|(i, c)| {
            (
                c.session_ref,
                c.occurrence_id,
                c.resume_grant_id,
                format!("burst:key:{}", i),
            )
        })
        .collect();

    let barrier = Arc::new(Barrier::new(3));
    let mut handles = Vec::new();
    for (idx, (sr, occ_id, grant_id, excl_key)) in targets.into_iter().enumerate() {
        let b = Arc::clone(&barrier);
        let p = paths.clone();
        let inc = init.store_incarnation_id.clone();
        handles.push(std::thread::spawn(move || {
            let caller = CallerContext::local_operator(None).unwrap();
            let _lock = try_acquire_exclusive_writer_lock(
                &p,
                &excl_key,
                ExclusionMechanism::SqliteDeleteSharedExclusive,
            )
            .unwrap()
            .expect("exclusive lock for burst session");
            b.wait();
            resume_claim(
                &p,
                &caller,
                &ResumeClaimRequest {
                    expected_store_incarnation_id: inc,
                    launcher_id: format!("lnch_burst_{}", idx),
                    occurrence_id: occ_id,
                    resume_grant_id: grant_id,
                    session_ref: sr,
                    writer_exclusion: Some(WriterExclusionInfo {
                        exclusion_key: excl_key,
                        mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
                        held_by_launcher: true,
                        handoff_mode: LockHandoffMode::LauncherHeldExclusive,
                    }),
                    handoff_ttl_seconds: Some(60),
                },
                Utc::now(),
            )
        }));
    }

    let mut admitted = 0;
    let mut rate_limited = 0;
    for h in handles {
        match h.join().unwrap() {
            Ok(_) => admitted += 1,
            Err(err) if err.code == ErrorCode::ServiceUnavailable => rate_limited += 1,
            Err(other) => panic!("unexpected error in burst claim: {:?}", other),
        }
    }
    assert_eq!(
        admitted, 1,
        "exactly 1 concurrent claim may pass max_launches_per_hour = 1"
    );
    assert_eq!(
        rate_limited, 2,
        "remaining 2 concurrent claims must be rate limited"
    );
}

#[test]
fn resume_pending_enforces_bound_adapter_consumer_and_session_scope() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();

    let sr_a = SessionRef {
        harness: "scoped".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-a".to_string(),
    };
    let sr_b = SessionRef {
        harness: "scoped".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-b".to_string(),
    };

    for (sr, cid, req_id) in [(&sr_a, "scoped:a", "req-a"), (&sr_b, "scoped:b", "req-b")] {
        let sfile = dir.path().join(format!("{}.jsonl", sr.session_id));
        fs::write(&sfile, "{}\n").unwrap();
        resume_register(
            &paths,
            &op,
            &ResumeRegisterRequest {
                session_ref: sr.clone(),
                consumer_id: cid.to_string(),
                workspace_path: work_dir.to_str().unwrap().to_string(),
                session_path: sfile.to_str().unwrap().to_string(),
                exclusion_key: format!("scoped:{}", sr.session_id),
                exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
                launcher_id: None,
                surface_kind: None,
                surface_context: None,
                archived: false,
            },
            now,
        )
        .unwrap();
        schedule_due_resume_timer(&paths, &op, sr, cid, req_id, 600, now);
    }

    // Consumer-scoped BoundAdapter only sees scoped:a.
    let consumer_adapter = CallerContext::BoundAdapter {
        harness: "scoped".to_string(),
        allowed_consumers: Some(vec!["scoped:a".to_string()]),
        session_ref: None,
    };
    let pending_a = resume_pending(&paths, &consumer_adapter, now).unwrap();
    assert_eq!(pending_a.candidates.len(), 1);
    assert_eq!(pending_a.candidates[0].consumer_id, "scoped:a");
    assert_eq!(pending_a.candidates[0].session_ref, sr_a);

    // Session-scoped BoundAdapter only sees sess-b.
    let session_adapter = CallerContext::BoundAdapter {
        harness: "scoped".to_string(),
        allowed_consumers: None,
        session_ref: Some(sr_b.clone()),
    };
    let pending_b = resume_pending(&paths, &session_adapter, now).unwrap();
    assert_eq!(pending_b.candidates.len(), 1);
    assert_eq!(pending_b.candidates[0].consumer_id, "scoped:b");
    assert_eq!(pending_b.candidates[0].session_ref, sr_b);
}

#[cfg(unix)]
#[test]
fn resume_register_preserves_explicit_launcher_id_and_pending_ignores_released_pre_spawn() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let session_file = dir.path().join("sess-preserve.jsonl");
    fs::write(&session_file, "{}\n").unwrap();
    let dummy_exec = dir.path().join("noop.sh");
    write_executable_script(&dummy_exec, "#!/bin/sh\nexit 0\n");

    let mut cfg = ProfileConfig::default();
    for lid in ["launcher-a", "launcher-b"] {
        cfg.resume_launchers.insert(
            lid.to_string(),
            ResumeLauncherConfig {
                enabled: true,
                harness: "multi".to_string(),
                host_profile: None,
                executable: dummy_exec.to_str().unwrap().to_string(),
                args: vec!["{session_path}".to_string()],
                env: BTreeMap::new(),
                exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
                handoff_mode: LockHandoffMode::LauncherHeldExclusive,
                stdin_mode: LauncherStdinMode::Null,
                mode: Default::default(),
                surface: None,
                surface_executable: None,
                surface_args: Vec::new(),
                attach_timeout_seconds: 60,
                timeout_seconds: 30,
                max_launches_per_hour: 1,
            },
        );
    }
    cfg.save_private(&paths).unwrap();

    let sr = SessionRef {
        harness: "multi".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-preserve".to_string(),
    };
    let first = resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: sr.clone(),
            consumer_id: "multi:sess".to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: session_file.to_str().unwrap().to_string(),
            exclusion_key: "multi:sess:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: Some("launcher-b".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();
    assert_eq!(
        first.registration.launcher_id.as_deref(),
        Some("launcher-b")
    );

    // Automatic re-registration omitting launcher_id must preserve explicit launcher-b.
    let second = resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: sr.clone(),
            consumer_id: "multi:sess".to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: session_file.to_str().unwrap().to_string(),
            exclusion_key: "multi:sess:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();
    assert_eq!(
        second.registration.launcher_id.as_deref(),
        Some("launcher-b"),
        "omitting launcher_id on re-register must preserve explicit launcher selection"
    );

    // Record a released_pre_spawn reservation for launcher-b (which has max_launches_per_hour = 1).
    let conn = rusqlite::Connection::open(&paths.db_path).unwrap();
    conn.execute(
        "INSERT INTO resume_launch_log \
         (launch_id, launcher_id, attempt_id, occurrence_id, harness, host_profile, session_id, \
          launched_at, launched_at_unix_ms, outcome, finished_at) \
         VALUES ('rlaunch_rel', 'launcher-b', 'attm_rel', 'occ_rel', 'multi', 'default', 'sess-preserve', \
                 ?1, ?2, 'released_pre_spawn', ?1)",
        rusqlite::params![now.to_rfc3339(), now.timestamp_millis()],
    )
    .unwrap();
    drop(conn);

    // A fresh due reminder must classify as ready (not rate_limited) and resolve launcher-b.
    schedule_due_resume_timer(&paths, &op, &sr, "multi:sess", "req-rel", 600, now);
    let pending = resume_pending(&paths, &op, now).unwrap();
    assert_eq!(pending.candidates.len(), 1);
    assert_eq!(pending.candidates[0].status, "ready");
    assert_eq!(
        pending.candidates[0].resolved_launcher_id.as_deref(),
        Some("launcher-b")
    );
}

#[test]
fn resume_claim_enforces_bound_adapter_allowed_consumers() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    let init = store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let sfile = dir.path().join("sess-alpha.jsonl");
    fs::write(&sfile, "{}\n").unwrap();

    let sr = SessionRef {
        harness: "scoped".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-alpha".to_string(),
    };
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: sr.clone(),
            consumer_id: "scoped:alpha".to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: sfile.to_str().unwrap().to_string(),
            exclusion_key: "scoped:alpha:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();
    schedule_due_resume_timer(&paths, &op, &sr, "scoped:alpha", "req-alpha", 600, now);

    let pending = resume_pending(&paths, &op, now).unwrap();
    assert_eq!(pending.candidates.len(), 1);
    let cand = &pending.candidates[0];

    let unauthorized_adapter = CallerContext::BoundAdapter {
        harness: "scoped".to_string(),
        allowed_consumers: Some(vec!["scoped:beta".to_string()]),
        session_ref: None,
    };
    let authorized_adapter = CallerContext::BoundAdapter {
        harness: "scoped".to_string(),
        allowed_consumers: Some(vec!["scoped:alpha".to_string()]),
        session_ref: Some(sr.clone()),
    };

    // Bound adapters (even scoped to the matching consumer and session) must never be able
    // to call resume.claim or self-attest exclusive lock ownership.
    for adapter in [&unauthorized_adapter, &authorized_adapter] {
        let err = resume_claim(
            &paths,
            adapter,
            &ResumeClaimRequest {
                expected_store_incarnation_id: init.store_incarnation_id.clone(),
                launcher_id: "lnch_adapter_denied".to_string(),
                occurrence_id: cand.occurrence_id.clone(),
                resume_grant_id: cand.resume_grant_id.clone(),
                session_ref: sr.clone(),
                writer_exclusion: Some(WriterExclusionInfo {
                    exclusion_key: "scoped:alpha:key".to_string(),
                    mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
                    held_by_launcher: true,
                    handoff_mode: LockHandoffMode::LauncherHeldExclusive,
                }),
                handoff_ttl_seconds: Some(60),
            },
            now,
        )
        .expect_err("BoundAdapter must be denied resume.claim");
        assert_eq!(err.code, ErrorCode::ResumeUnauthorized);
    }

    // Verify no grant consumption, no suppression, no launch log, and no lease mutation occurred.
    let conn = rusqlite::Connection::open(&paths.db_path).unwrap();
    let consumed: Option<String> = conn
        .query_row(
            "SELECT consumed_at FROM resume_grants WHERE grant_id = ?1",
            rusqlite::params![&cand.resume_grant_id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        consumed.is_none(),
        "unauthorized claim must not consume grant"
    );
    let suppressions: i64 = conn
        .query_row("SELECT COUNT(*) FROM wake_suppressions", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        suppressions, 0,
        "unauthorized claim must not write suppressions"
    );
    let launch_logs: i64 = conn
        .query_row("SELECT COUNT(*) FROM resume_launch_log", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        launch_logs, 0,
        "unauthorized claim must not reserve launch log capacity"
    );
    let leases: i64 = conn
        .query_row("SELECT COUNT(*) FROM session_leases", [], |r| r.get(0))
        .unwrap();
    assert_eq!(leases, 0, "unauthorized claim must not take session lease");
    drop(conn);

    // Consumer-scoped adapter for scoped:beta must not overwrite scoped:alpha's existing registration
    // by passing consumer_id = scoped:beta with scoped:alpha's session_ref.
    let hijack_file = dir.path().join("hijack.jsonl");
    fs::write(&hijack_file, "{}\n").unwrap();
    let reg_err = resume_register(
        &paths,
        &unauthorized_adapter,
        &ResumeRegisterRequest {
            session_ref: sr.clone(),
            consumer_id: "scoped:beta".to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: hijack_file.to_str().unwrap().to_string(),
            exclusion_key: "scoped:hijack:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: None,
            surface_context: None,
            archived: true,
        },
        now,
    )
    .expect_err("adapter restricted to scoped:beta must not overwrite scoped:alpha's registration");
    assert_eq!(reg_err.code, ErrorCode::ConsumerUnauthorized);

    let listed = agent_wake::resume::resume_list(&paths, &op, None, Some("scoped")).unwrap();
    assert_eq!(listed.registrations.len(), 1);
    assert_eq!(listed.registrations[0].consumer_id, "scoped:alpha");
    assert_eq!(
        listed.registrations[0].session_path,
        sfile.to_str().unwrap()
    );
    assert_eq!(listed.registrations[0].exclusion_key, "scoped:alpha:key");
    assert!(!listed.registrations[0].archived);

    // Even LocalOperatorCli self-attesting `held_by_launcher: true` while a live view holds
    // SHARED (and no exclusive lock is held) must be rejected server-side without consuming grant.
    let live_shared = try_acquire_shared_writer_lock(
        &paths,
        "scoped:alpha:key",
        ExclusionMechanism::SqliteDeleteSharedExclusive,
    )
    .unwrap()
    .expect("live view SHARED lock");
    let unverified_err = resume_claim(
        &paths,
        &op,
        &ResumeClaimRequest {
            expected_store_incarnation_id: init.store_incarnation_id.clone(),
            launcher_id: "lnch_unverified".to_string(),
            occurrence_id: cand.occurrence_id.clone(),
            resume_grant_id: cand.resume_grant_id.clone(),
            session_ref: sr.clone(),
            writer_exclusion: Some(WriterExclusionInfo {
                exclusion_key: "scoped:alpha:key".to_string(),
                mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
                held_by_launcher: true,
                handoff_mode: LockHandoffMode::LauncherHeldExclusive,
            }),
            handoff_ttl_seconds: Some(60),
        },
        now,
    )
    .expect_err("resume.claim must reject self-attested held_by_launcher while SHARED is held");
    assert_eq!(unverified_err.code, ErrorCode::SessionLockedLive);
    drop(live_shared);

    // Once the live SHARED view closes and the launcher actually holds EXCLUSIVE, claim succeeds.
    let excl_lock = try_acquire_exclusive_writer_lock(
        &paths,
        "scoped:alpha:key",
        ExclusionMechanism::SqliteDeleteSharedExclusive,
    )
    .unwrap()
    .expect("launcher EXCLUSIVE lock");
    let claimed = resume_claim(
        &paths,
        &op,
        &ResumeClaimRequest {
            expected_store_incarnation_id: init.store_incarnation_id,
            launcher_id: "lnch_auth".to_string(),
            occurrence_id: cand.occurrence_id.clone(),
            resume_grant_id: cand.resume_grant_id.clone(),
            session_ref: sr,
            writer_exclusion: Some(WriterExclusionInfo {
                exclusion_key: "scoped:alpha:key".to_string(),
                mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
                held_by_launcher: true,
                handoff_mode: LockHandoffMode::LauncherHeldExclusive,
            }),
            handoff_ttl_seconds: Some(60),
        },
        now,
    )
    .expect("operator holding real EXCLUSIVE lock should claim cleanly");
    assert!(claimed.ok);
    drop(excl_lock);
}

#[cfg(unix)]
#[test]
fn scheduler_stop_cancels_long_running_resume_child_and_reconciles() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let sfile = dir.path().join("sess-long.jsonl");
    fs::write(&sfile, "{}\n").unwrap();
    let pid_file = dir.path().join("child.pid");

    // Child ignores SIGTERM and sleeps for 60s to verify scheduler stop escalates to SIGKILL,
    // reaps the child, reconciles the attempt, and releases scheduler.lock within the 5s window.
    let child_script = dir.path().join("long-child.sh");
    write_executable_script(
        &child_script,
        &format!(
            "#!/bin/sh\ntrap '' TERM\necho $$ > \"{}\"\nwhile true; do sleep 1; done\n",
            pid_file.display()
        ),
    );

    let mut cfg = ProfileConfig::default();
    cfg.resume_launchers.insert(
        "long-launcher".to_string(),
        ResumeLauncherConfig {
            enabled: true,
            harness: "slow".to_string(),
            host_profile: None,
            executable: child_script.to_str().unwrap().to_string(),
            args: vec!["{session_path}".to_string()],
            env: BTreeMap::new(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            handoff_mode: LockHandoffMode::LauncherHeldExclusive,
            stdin_mode: LauncherStdinMode::Null,
            mode: Default::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: 60,
            timeout_seconds: 120,
            max_launches_per_hour: 10,
        },
    );
    cfg.save_private(&paths).unwrap();

    let sr = SessionRef {
        harness: "slow".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-long".to_string(),
    };
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: sr.clone(),
            consumer_id: "slow:sess".to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: sfile.to_str().unwrap().to_string(),
            exclusion_key: "slow:sess:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: Some("long-launcher".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();
    schedule_due_resume_timer(&paths, &op, &sr, "slow:sess", "req-long", 600, now);

    // Start background scheduler using the real agent-wake CLI binary.
    let start_out = Command::new(env!("CARGO_BIN_EXE_agent-wake"))
        .args([
            "--state-dir",
            dir.path().to_str().unwrap(),
            "--json",
            "scheduler",
            "start",
            "--poll-interval-ms",
            "50",
        ])
        .output()
        .unwrap();
    assert!(
        start_out.status.success(),
        "scheduler start failed: {}",
        String::from_utf8_lossy(&start_out.stderr)
    );

    // Wait until the supervised child has written its PID file and is running.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let child_pid: i32 = loop {
        if let Ok(text) = fs::read_to_string(&pid_file)
            && let Ok(pid) = text.trim().parse::<i32>()
            && pid > 0
        {
            break pid;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for scheduler to spawn resume child"
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    };

    // Stop scheduler via CLI (internally calls stop_background with a 5s lock-release timeout).
    let stop_out = Command::new(env!("CARGO_BIN_EXE_agent-wake"))
        .args([
            "--state-dir",
            dir.path().to_str().unwrap(),
            "--json",
            "scheduler",
            "stop",
        ])
        .output()
        .unwrap();
    assert!(
        stop_out.status.success(),
        "scheduler stop must succeed promptly while a long-running resume child is active: stdout={} stderr={}",
        String::from_utf8_lossy(&stop_out.stdout),
        String::from_utf8_lossy(&stop_out.stderr)
    );
    assert!(
        !paths.is_scheduler_lock_held().unwrap(),
        "scheduler.lock must be released after scheduler stop"
    );

    // Child must have been terminated and reaped.
    let alive = unsafe { libc::kill(child_pid, 0) } == 0;
    assert!(
        !alive,
        "supervised child PID {} must not remain alive after scheduler stop",
        child_pid
    );

    // Attempt must be fail-closed reconciled as interrupted with shutdown cancellation reason,
    // session lease must be cleared, and exclusive writer lock must be released.
    let conn = rusqlite::Connection::open(&paths.db_path).unwrap();
    let (state, reason): (String, Option<String>) = conn
        .query_row(
            "SELECT state, reason FROM wake_attempts ORDER BY created_at DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(state, "interrupted");
    assert_eq!(
        reason.as_deref(),
        Some("resume_child_cancelled_on_shutdown")
    );
    let active_owner: Option<String> = conn
        .query_row(
            "SELECT owner_attachment_id FROM session_leases WHERE session_id = 'sess-long'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        active_owner.is_none(),
        "session lease owner must be cleared after cancelled resume reconciliation"
    );
    drop(conn);

    let shared = try_acquire_shared_writer_lock(
        &paths,
        "slow:sess:key",
        ExclusionMechanism::SqliteDeleteSharedExclusive,
    )
    .unwrap();
    assert!(
        shared.is_some(),
        "writer lock must be released after scheduler stop reaps child"
    );
}

#[cfg(unix)]
#[test]
fn timeout_kills_process_group_including_forked_grandchild_holding_lock() {
    let dir = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(dir.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let work_dir = dir.path().join("workspace");
    fs::create_dir_all(&work_dir).unwrap();
    let sfile = dir.path().join("sess-pgrp.jsonl");
    fs::write(&sfile, "{}\n").unwrap();
    let grandchild_pid_file = dir.path().join("grandchild.pid");

    // Wrapper spawns a grandchild that inherits the flock fd and ignores SIGTERM, then waits.
    let wrapper = dir.path().join("fork-wrapper.sh");
    write_executable_script(
        &wrapper,
        &format!(
            "#!/bin/sh\n(trap '' TERM; sleep 60) &\ngpid=$!\necho \"$gpid\" > \"{}\"\nwait\n",
            grandchild_pid_file.display()
        ),
    );

    let mut cfg = ProfileConfig::default();
    cfg.resume_launchers.insert(
        "pgrp-launcher".to_string(),
        ResumeLauncherConfig {
            enabled: true,
            harness: "pgrp".to_string(),
            host_profile: None,
            executable: wrapper.to_str().unwrap().to_string(),
            args: vec!["{session_path}".to_string()],
            env: BTreeMap::new(),
            exclusion_mechanism: ExclusionMechanism::FlockContinuous,
            handoff_mode: LockHandoffMode::InheritedLockFd,
            stdin_mode: LauncherStdinMode::Null,
            mode: Default::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: 60,
            timeout_seconds: 5,
            max_launches_per_hour: 10,
        },
    );
    cfg.save_private(&paths).unwrap();

    let sr = SessionRef {
        harness: "pgrp".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-pgrp".to_string(),
    };
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: sr.clone(),
            consumer_id: "pgrp:sess".to_string(),
            workspace_path: work_dir.to_str().unwrap().to_string(),
            session_path: sfile.to_str().unwrap().to_string(),
            exclusion_key: "pgrp:sess:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::FlockContinuous,
            launcher_id: Some("pgrp-launcher".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();
    schedule_due_resume_timer(&paths, &op, &sr, "pgrp:sess", "req-pgrp", 600, now);

    let res = run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), now).unwrap();
    assert_eq!(res.results.len(), 1);
    assert_eq!(res.results[0].outcome, "launched_interrupted");
    assert_eq!(
        res.results[0].reason.as_deref(),
        Some("resume_child_timed_out")
    );

    // Confirm the grandchild was spawned and subsequently killed with the process group so
    // the inherited flock lock is immediately free for live views.
    let gpid: i32 = fs::read_to_string(&grandchild_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(gpid > 0);
    // Allow a brief scheduling beat for kernel cleanup of SIGKILL'd grandchild fd table.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let shared = try_acquire_shared_writer_lock(
            &paths,
            "pgrp:sess:key",
            ExclusionMechanism::FlockContinuous,
        )
        .unwrap();
        if shared.is_some() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "forked grandchild PID {} still held inherited flock after process-group timeout kill",
            gpid
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
}

#[cfg(unix)]
#[test]
fn relative_state_dir_exports_absolute_state_and_child_lock_paths_to_workspace_child() {
    let dir = TempDir::new().unwrap();
    let parent_cwd = dir.path().join("launcher-cwd");
    let state_rel = "rel-state";
    let state_abs = parent_cwd.join(state_rel);
    let workspace_dir = dir.path().join("other-workspace");
    fs::create_dir_all(&parent_cwd).unwrap();
    fs::create_dir_all(&workspace_dir).unwrap();

    let paths = ProfilePaths::resolve(Some(&state_abs), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let sfile = workspace_dir.join("sess-rel.jsonl");
    fs::write(&sfile, "{}\n").unwrap();
    let env_dump = dir.path().join("child-env.txt");

    let script = dir.path().join("dump-env.sh");
    write_executable_script(
        &script,
        &format!(
            "#!/bin/sh\nprintf '%s\\n%s\\n' \"$AGENT_WAKE_STATE_DIR\" \"$AGENT_WAKE_RESUME_CHILD_LOCK_PATH\" > \"{}\"\nexit 0\n",
            env_dump.display()
        ),
    );

    let mut cfg = ProfileConfig::default();
    cfg.resume_launchers.insert(
        "rel-launcher".to_string(),
        ResumeLauncherConfig {
            enabled: true,
            harness: "rel".to_string(),
            host_profile: None,
            executable: script.to_str().unwrap().to_string(),
            args: vec!["{session_path}".to_string()],
            env: BTreeMap::new(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            handoff_mode: LockHandoffMode::LauncherHeldExclusive,
            stdin_mode: LauncherStdinMode::Null,
            mode: Default::default(),
            surface: None,
            surface_executable: None,
            surface_args: Vec::new(),
            attach_timeout_seconds: 60,
            timeout_seconds: 15,
            max_launches_per_hour: 10,
        },
    );
    cfg.save_private(&paths).unwrap();

    let sr = SessionRef {
        harness: "rel".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-rel".to_string(),
    };
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: sr.clone(),
            consumer_id: "rel:sess".to_string(),
            workspace_path: workspace_dir.to_str().unwrap().to_string(),
            session_path: sfile.to_str().unwrap().to_string(),
            exclusion_key: "rel:sess:key".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: Some("rel-launcher".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();
    schedule_due_resume_timer(&paths, &op, &sr, "rel:sess", "req-rel-path", 600, now);

    // Invoke real CLI with a RELATIVE `--state-dir` from `parent_cwd`, while the child runs in
    // `workspace_dir`. Both exported env paths must be absolute and point under `state_abs`.
    let out = Command::new(env!("CARGO_BIN_EXE_agent-wake"))
        .current_dir(&parent_cwd)
        .args(["--state-dir", state_rel, "--json", "resume", "run"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "resume run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    let dumped = fs::read_to_string(&env_dump).unwrap();
    let mut lines = dumped.lines();
    let child_state = std::path::PathBuf::from(lines.next().unwrap());
    let child_lock = std::path::PathBuf::from(lines.next().unwrap());
    assert!(
        child_state.is_absolute(),
        "AGENT_WAKE_STATE_DIR must be absolute, got {}",
        child_state.display()
    );
    assert!(
        child_lock.is_absolute(),
        "AGENT_WAKE_RESUME_CHILD_LOCK_PATH must be absolute, got {}",
        child_lock.display()
    );
    assert_eq!(
        fs::canonicalize(&child_state).unwrap(),
        fs::canonicalize(&state_abs).unwrap()
    );
    assert!(
        fs::canonicalize(child_lock.parent().unwrap())
            .unwrap()
            .starts_with(fs::canonicalize(&state_abs).unwrap()),
        "child lock {} must live under {}",
        child_lock.display(),
        state_abs.display()
    );
}
