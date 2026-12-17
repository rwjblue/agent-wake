use chrono::{DateTime, Duration, Utc};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;
use tempfile::TempDir;

use agent_wake::config::{CallerContext, ProfileConfig, ResumeLauncherConfig};
use agent_wake::model::{
    AttachMode, AttemptState, Capabilities, ClearStopSource, ExclusionMechanism, ExpireSpec,
    LauncherStdinMode, LocalReadiness, LockHandoffMode, ObservedEvidence, Policy,
    ResumeRegisterRequest, ResumeUnregisterRequest, ScheduleSpec, ScheduleTimerInput,
    SessionAttachRequest, SessionRef, SurfaceVisibility, TimerPayloadInput,
};
use agent_wake::paths::ProfilePaths;
use agent_wake::resume::{
    ResumeRunOptions, resume_pending, resume_register, resume_unregister, run_pending_resumes,
    try_acquire_shared_writer_lock,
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
