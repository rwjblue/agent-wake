use chrono::{DateTime, Duration, Utc};
use serde_json::{Map, Value, json};
use std::fs;
use std::path::Path;
use std::process::Command;
use tempfile::TempDir;

use agent_wake::config::{CallerContext, ProfileConfig, ResumeLauncherConfig};
use agent_wake::model::{
    AttachMode, Capabilities, ConfirmationCorrelation, ExclusionMechanism, ExpireSpec,
    LocalReadiness, ObservedEvidence, Policy, ResumeLaunchMode, ResumeRegisterRequest,
    ScheduleSpec, ScheduleTimerInput, SessionAttachRequest, SessionRef, SurfaceVisibility,
    TerminalSurfaceKind, TimerPayloadInput, TurnOutcome, WakeClaimRequest, WakeConfirmRequest,
    WakeMarkDispatchingRequest, WakeTurnSettledRequest,
};
use agent_wake::paths::ProfilePaths;
use agent_wake::resume::{
    ResumeRunOptions, resume_list, resume_pending, resume_register, run_pending_resumes,
    try_acquire_shared_writer_lock,
};
use agent_wake::scheduler::tick_due_timers;
use agent_wake::store;
use agent_wake::timers;
use agent_wake::wake::{self, DiagnosticsQuery};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_agent-wake")
}

#[cfg(unix)]
fn write_executable_script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn run_cli(state_dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(bin())
        .arg("--json")
        .arg("--state-dir")
        .arg(state_dir)
        .args(args)
        .output()
        .unwrap()
}

fn run_cli_ok(state_dir: &Path, args: &[&str]) -> Value {
    let out = run_cli(state_dir, args);
    assert!(
        out.status.success(),
        "cli failed ({:?}):\nstdout: {}\nstderr: {}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

fn make_detached_launcher(
    harness: &str,
    surface: TerminalSurfaceKind,
    surface_executable: Option<&Path>,
    surface_args: Vec<String>,
    agent_executable: &Path,
    agent_args: Vec<String>,
    attach_timeout_seconds: u64,
) -> ResumeLauncherConfig {
    ResumeLauncherConfig {
        harness: harness.to_string(),
        mode: ResumeLaunchMode::Detached,
        surface: Some(surface),
        surface_executable: surface_executable.map(|p| p.to_string_lossy().to_string()),
        surface_args,
        attach_timeout_seconds,
        executable: agent_executable.to_string_lossy().to_string(),
        args: agent_args,
        timeout_seconds: 15,
        max_launches_per_hour: 10,
        exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
        ..ResumeLauncherConfig::default()
    }
}

fn schedule_and_fire_due_resume_timer(
    paths: &ProfilePaths,
    op: &CallerContext,
    session_ref: &SessionRef,
    consumer_id: &str,
    request_id: &str,
    summary: &str,
    now: DateTime<Utc>,
) -> u64 {
    timers::schedule(
        paths,
        op,
        &ScheduleTimerInput {
            request_id: request_id.to_string(),
            consumer_id: consumer_id.to_string(),
            pinned_session_ref: Some(session_ref.clone()),
            schedule_spec: ScheduleSpec::Relative { delay_seconds: 0 },
            grace_seconds: 600,
            expire_spec: ExpireSpec::None,
            allow_late_open_wake: false,
            requested_policy: Policy::ResumeIfClosed,
            payload: TimerPayloadInput {
                kind: "timer.reminder".to_string(),
                subject_ref: "timer/detached-test".to_string(),
                summary: summary.to_string(),
                details: Map::new(),
            },
        },
        now,
    )
    .unwrap();
    let tick = tick_due_timers(paths, now + Duration::seconds(1)).unwrap();
    assert_eq!(tick.fired.len(), 1);
    tick.fired[0].delivery_id
}

#[cfg(unix)]
#[test]
fn detached_interactive_end_to_end_reopen_single_delivery_stays_open() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let workspace = tmp.path().join("workspace with spaces");
    fs::create_dir_all(&workspace).unwrap();

    let fake_agent = tmp.path().join("fake-claude");
    write_executable_script(&fake_agent, "#!/bin/sh\nexit 0\n");

    let surface_shim = tmp.path().join("custom-surface.sh");
    let count_file = tmp.path().join("launch-count.txt");
    let payload_file = tmp.path().join("launch-payload.json");
    let args_file = tmp.path().join("launch-args.txt");
    write_executable_script(
        &surface_shim,
        &format!(
            "#!/bin/sh\nset -eu\nprintf '%s\\n' \"$*\" > \"{args}\"\ncat > \"{payload}\"\nprintf '1\\n' >> \"{count}\"\nexit 0\n",
            args = args_file.display(),
            payload = payload_file.display(),
            count = count_file.display(),
        ),
    );

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "claude-code".to_string(),
        make_detached_launcher(
            "claude-code",
            TerminalSurfaceKind::Custom,
            Some(&surface_shim),
            vec!["--new-tab".to_string()],
            &fake_agent,
            vec!["--resume".to_string(), "{session_id}".to_string()],
            60,
        ),
    );
    cfg.save_private(&paths).unwrap();

    let session_ref = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-detached-1".to_string(),
    };
    let consumer_id = "claude-code:sess-detached-1";

    let mut surface_ctx = Map::new();
    surface_ctx.insert("workspace_tab".to_string(), json!("main-dev"));

    let reg = resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-detached-1".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("custom".to_string()),
            surface_context: Some(surface_ctx.clone()),
            archived: false,
        },
        now,
    )
    .unwrap();
    assert_eq!(reg.registration.surface_kind.as_deref(), Some("custom"));
    assert_eq!(reg.registration.surface_context, Some(surface_ctx));

    // Seed an older unread inbox_only backlog delivery before the closed-session timer fires.
    let backlog = run_cli_ok(
        tmp.path(),
        &[
            "events",
            "publish",
            "--consumer",
            consumer_id,
            "--idempotency-key",
            "backlog-old-1",
            "--occurred-at",
            "2026-01-01T00:00:00Z",
            "--subject-ref",
            "backlog/old",
            "--kind",
            "note",
            "--summary",
            "Older unread backlog item",
            "--policy",
            "inbox_only",
        ],
    );
    let backlog_delivery_id = backlog["delivery_id"].as_u64().unwrap();

    // Schedule and fire a due resume_if_closed timer while session is closed (no live leases).
    let trigger_delivery_id = schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-detached-1",
        "Reopen tab and handle this timer",
        now,
    );
    assert_ne!(trigger_delivery_id, backlog_delivery_id);

    // Run pending resumes -> detached surface adapter runs once and exits 0.
    let t_run = now + Duration::seconds(2);
    let run1 = run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), t_run).unwrap();
    assert_eq!(run1.results.len(), 1);
    assert_eq!(run1.results[0].outcome, "detached_launched");
    assert_eq!(run1.results[0].delivery_id, trigger_delivery_id);
    assert_eq!(
        run1.results[0].launch_mode,
        Some(ResumeLaunchMode::Detached)
    );
    assert_eq!(
        run1.results[0].surface_kind,
        Some(TerminalSurfaceKind::Custom)
    );
    assert!(run1.results[0].launch_id.is_some());
    assert!(run1.results[0].attach_deadline_at.is_some());

    // Verify custom surface received exact JSON v1 payload without shell interpolation.
    let payload: Value = serde_json::from_str(&fs::read_to_string(&payload_file).unwrap()).unwrap();
    assert_eq!(payload["protocol_version"], 1);
    assert_eq!(payload["delivery_id"], trigger_delivery_id);
    assert!(
        payload["occurrence_id"]
            .as_str()
            .is_some_and(|s| s.starts_with("occ_")),
        "expected occurrence_id in custom surface JSON payload, got: {:?}",
        payload
    );
    assert_eq!(payload["surface_kind"], "custom");
    assert_eq!(payload["cwd"], workspace.to_string_lossy().to_string());
    assert_eq!(
        payload["argv"],
        json!([
            fake_agent.to_string_lossy().to_string(),
            "--resume",
            "sess-detached-1"
        ])
    );
    assert_eq!(payload["surface_context"]["workspace_tab"], "main-dev");
    assert_eq!(
        payload["env"]["AGENT_WAKE_STATE_DIR"],
        paths.state_root.to_string_lossy().to_string()
    );
    assert_eq!(payload["env"]["AGENT_WAKE_PROFILE"], "default");
    assert_eq!(fs::read_to_string(&args_file).unwrap().trim(), "--new-tab");

    // Second run AND a second due timer MUST NOT spawn a duplicate tab while awaiting attach!
    let second_delivery_id = schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-detached-2",
        "Second timer while tab opening",
        t_run,
    );
    let run2 = run_pending_resumes(
        &paths,
        &op,
        &ResumeRunOptions::default(),
        t_run + Duration::seconds(2),
    )
    .unwrap();
    assert!(
        run2.results
            .iter()
            .all(|r| r.outcome == "deferred_launch_in_flight"),
        "concurrent/follow-up ticks must defer as deferred_launch_in_flight instead of spawning duplicate tabs, got: {:?}",
        run2.results
    );
    let launch_count = fs::read_to_string(&count_file).unwrap().lines().count();
    assert_eq!(
        launch_count, 1,
        "expected exactly 1 detached surface launch"
    );

    // resume.pending reports launch_in_flight and wake.diagnostics exposes awaiting_attach state.
    let pending = resume_pending(&paths, &op, t_run + Duration::seconds(2)).unwrap();
    assert!(
        pending
            .candidates
            .iter()
            .any(|c| c.status == "launch_in_flight"),
        "expected pending candidates to show launch_in_flight"
    );
    let diag_before = wake::wake_diagnostics(
        &paths,
        &op,
        &DiagnosticsQuery {
            consumer_id: Some(consumer_id.to_string()),
            ..DiagnosticsQuery::default()
        },
        t_run + Duration::seconds(2),
    )
    .unwrap();
    let sess_diag = diag_before
        .sessions
        .iter()
        .find(|s| s.session_ref == session_ref)
        .expect("expected detached-only session in wake.diagnostics");
    let dl = sess_diag
        .detached_launch
        .as_ref()
        .expect("expected detached_launch diagnostic");
    assert_eq!(dl.state, "awaiting_attach");
    assert_eq!(dl.surface_kind, "custom");

    // Reopened interactive session attaches via normal live ordinary_reopen handshake.
    let t_attach = t_run + Duration::seconds(3);
    let attach = wake::session_attach(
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
                closed_session_resume: false,
                draft_detection: true,
                confirmation_threshold: ObservedEvidence::HostTurnStarted,
            },
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        t_attach,
    )
    .unwrap();
    assert_eq!(
        attach.detached_resume_delivery_ids,
        Some(vec![trigger_delivery_id, second_delivery_id]),
        "session.attach must hand off both the triggering delivery and deferred same-session resume_if_closed deliveries (without older backlog)"
    );

    // Normal live wake.claim claims ONLY the handed-off resume deliveries (not the older unread backlog).
    let claim = wake::wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: attach.store_incarnation_id.clone(),
            attachment_id: attach.attachment_id.clone(),
            binding_revision: attach.binding_revision,
            owner_epoch: attach.owner_epoch,
            consumer_id: consumer_id.to_string(),
            occurrence_id: None,
            local_readiness: Some(LocalReadiness::Ready),
            guard_reason: None,
            claim_ttl_seconds: Some(30),
        },
        t_attach,
    )
    .unwrap();
    assert!(
        claim.claimed,
        "expected reopened live session to claim wake"
    );
    assert_eq!(
        claim.delivery_ids,
        vec![trigger_delivery_id, second_delivery_id]
    );
    assert!(!claim.delivery_ids.contains(&backlog_delivery_id));

    // Mark dispatching, confirm, and settle the wake turn cleanly while keeping the session open (no detach!).
    wake::wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: attach.store_incarnation_id.clone(),
            attempt_id: claim.attempt_id.clone().unwrap(),
            attachment_id: attach.attachment_id.clone(),
            binding_revision: attach.binding_revision,
            owner_epoch: attach.owner_epoch,
        },
        t_attach,
    )
    .unwrap();
    wake::wake_confirm(
        &paths,
        &op,
        &WakeConfirmRequest {
            expected_store_incarnation_id: attach.store_incarnation_id.clone(),
            attempt_id: claim.attempt_id.clone().unwrap(),
            attachment_id: attach.attachment_id.clone(),
            binding_revision: attach.binding_revision,
            owner_epoch: attach.owner_epoch,
            observed_evidence: ObservedEvidence::HostTurnStarted,
            correlation: ConfirmationCorrelation {
                session_id: session_ref.session_id.clone(),
                wake_nonce: claim.wake_nonce.clone(),
                host_turn_id: Some("turn-1".to_string()),
            },
        },
        t_attach,
    )
    .unwrap();
    wake::wake_turn_settled(
        &paths,
        &op,
        &WakeTurnSettledRequest {
            expected_store_incarnation_id: attach.store_incarnation_id.clone(),
            attempt_id: claim.attempt_id.clone().unwrap(),
            attachment_id: attach.attachment_id.clone(),
            binding_revision: attach.binding_revision,
            owner_epoch: attach.owner_epoch,
            turn_outcome: TurnOutcome::Completed,
            reason: Some("turn_completed".to_string()),
        },
        t_attach,
    )
    .unwrap();

    // Diagnostics confirm: session stays open with active owner lease, detached launch is attached,
    // zero interrupted attempts, and no duplicate wake claim on the same delivery.
    let diag_after = wake::wake_diagnostics(
        &paths,
        &op,
        &DiagnosticsQuery {
            consumer_id: Some(consumer_id.to_string()),
            ..DiagnosticsQuery::default()
        },
        t_attach,
    )
    .unwrap();
    let sess_after = diag_after
        .sessions
        .iter()
        .find(|s| s.session_ref == session_ref)
        .unwrap();
    assert_eq!(
        sess_after.owner_attachment_id.as_deref(),
        Some(attach.attachment_id.as_str())
    );
    assert_eq!(
        sess_after.detached_launch.as_ref().unwrap().state,
        "attached"
    );
    let pw = diag_after
        .pending_work
        .iter()
        .find(|p| p.consumer_id == consumer_id)
        .unwrap();
    assert_eq!(
        pw.interrupted_count, 0,
        "detached reopen must never leave interrupted attempts"
    );

    let claim_again = wake::wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: attach.store_incarnation_id,
            attachment_id: attach.attachment_id,
            binding_revision: attach.binding_revision,
            owner_epoch: attach.owner_epoch,
            consumer_id: consumer_id.to_string(),
            occurrence_id: None,
            local_readiness: Some(LocalReadiness::Ready),
            guard_reason: None,
            claim_ttl_seconds: Some(30),
        },
        t_attach,
    )
    .unwrap();
    assert!(
        !claim_again.claimed,
        "triggering delivery must only be delivered once"
    );
}

#[cfg(unix)]
#[test]
fn detached_surface_failure_releases_lock_and_keeps_delivery_pending() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let workspace = tmp.path().join("ws");
    fs::create_dir_all(&workspace).unwrap();

    let fake_agent = tmp.path().join("fake-agent");
    write_executable_script(&fake_agent, "#!/bin/sh\nexit 0\n");

    let sentinel = tmp.path().join("allow-launch");
    let surface_shim = tmp.path().join("flaky-surface.sh");
    write_executable_script(
        &surface_shim,
        &format!(
            "#!/bin/sh\nset -eu\ncat > /dev/null\nif [ ! -f \"{s}\" ]; then\n  echo 'terminal server unavailable' >&2\n  exit 42\nfi\nexit 0\n",
            s = sentinel.display()
        ),
    );

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "pi".to_string(),
        make_detached_launcher(
            "pi",
            TerminalSurfaceKind::Custom,
            Some(&surface_shim),
            Vec::new(),
            &fake_agent,
            vec!["--session".to_string(), "{session_path}".to_string()],
            60,
        ),
    );
    cfg.save_private(&paths).unwrap();

    let session_file = tmp.path().join("sess.jsonl");
    fs::write(&session_file, "{}\n").unwrap();
    let session_ref = SessionRef {
        harness: "pi".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-fail-1".to_string(),
    };
    let consumer_id = "pi:sess-fail-1";
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: session_file.to_string_lossy().to_string(),
            exclusion_key: "pi:default:sess-fail-1".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("custom".to_string()),
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-fail-1",
        "Fail once then succeed",
        now,
    );

    let t1 = now + Duration::seconds(2);
    let run_fail = run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), t1).unwrap();
    assert_eq!(run_fail.results.len(), 1);
    assert_eq!(run_fail.results[0].outcome, "detached_launch_failed");
    assert!(
        run_fail.results[0]
            .reason
            .as_deref()
            .unwrap_or("")
            .contains("terminal server unavailable")
    );

    let diag = wake::wake_diagnostics(
        &paths,
        &op,
        &DiagnosticsQuery {
            consumer_id: Some(consumer_id.to_string()),
            ..DiagnosticsQuery::default()
        },
        t1,
    )
    .unwrap();
    let pw = diag
        .pending_work
        .iter()
        .find(|p| p.consumer_id == consumer_id)
        .unwrap();
    assert_eq!(pw.interrupted_count, 0);
    assert!(
        diag.suppressed_attempts
            .iter()
            .any(|s| s.outcome == "launch_failed" && s.reason == "surface_nonzero_exit")
    );
    let dl = diag
        .sessions
        .iter()
        .find(|s| s.session_ref == session_ref)
        .unwrap()
        .detached_launch
        .as_ref()
        .unwrap();
    assert_eq!(dl.state, "launch_failed");

    let list = run_cli_ok(tmp.path(), &["events", "list", "--consumer", consumer_id]);
    assert_eq!(list["deliveries"][0]["wake_status"], "pending");

    fs::write(&sentinel, "ok").unwrap();
    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-fail-2",
        "Recovery timer",
        t1,
    );
    let run_ok = run_pending_resumes(
        &paths,
        &op,
        &ResumeRunOptions::default(),
        t1 + Duration::seconds(2),
    )
    .unwrap();
    assert_eq!(run_ok.results.len(), 1);
    assert_eq!(run_ok.results[0].outcome, "detached_launched");
}

#[cfg(unix)]
#[test]
fn detached_attach_timeout_sweeps_cleanly_without_stranding_delivery() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let workspace = tmp.path().join("ws");
    fs::create_dir_all(&workspace).unwrap();

    let fake_agent = tmp.path().join("fake-agent");
    write_executable_script(&fake_agent, "#!/bin/sh\nexit 0\n");

    let surface_shim = tmp.path().join("noop-surface.sh");
    write_executable_script(&surface_shim, "#!/bin/sh\ncat > /dev/null\nexit 0\n");

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "claude-code".to_string(),
        make_detached_launcher(
            "claude-code",
            TerminalSurfaceKind::Custom,
            Some(&surface_shim),
            Vec::new(),
            &fake_agent,
            vec!["--resume".to_string(), "{session_id}".to_string()],
            5,
        ),
    );
    cfg.save_private(&paths).unwrap();

    let session_ref = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-timeout-1".to_string(),
    };
    let consumer_id = "claude-code:sess-timeout-1";
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-timeout-1".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("custom".to_string()),
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-timeout-1",
        "Timeout test",
        now,
    );

    let t_launch = now + Duration::seconds(2);
    let run = run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), t_launch).unwrap();
    assert_eq!(run.results[0].outcome, "detached_launched");

    // Advance past the 5-second attach timeout without any client attaching -> sweep via scheduler tick.
    let t_after = t_launch + Duration::seconds(10);
    let _ = tick_due_timers(&paths, t_after).unwrap();

    let diag = wake::wake_diagnostics(
        &paths,
        &op,
        &DiagnosticsQuery {
            consumer_id: Some(consumer_id.to_string()),
            ..DiagnosticsQuery::default()
        },
        t_after,
    )
    .unwrap();
    let pw = diag
        .pending_work
        .iter()
        .find(|p| p.consumer_id == consumer_id)
        .unwrap();
    assert_eq!(pw.interrupted_count, 0);
    assert!(
        diag.suppressed_attempts
            .iter()
            .any(|s| s.outcome == "timed_out" && s.reason == "detached_attach_timed_out")
    );
    let dl = diag
        .sessions
        .iter()
        .find(|s| s.session_ref == session_ref)
        .unwrap()
        .detached_launch
        .as_ref()
        .unwrap();
    assert_eq!(dl.state, "timed_out");
    assert_eq!(dl.reason.as_deref(), Some("detached_attach_timed_out"));

    let list = run_cli_ok(tmp.path(), &["events", "list", "--consumer", consumer_id]);
    assert_eq!(list["deliveries"][0]["wake_status"], "pending");
}

#[cfg(unix)]
#[test]
fn detached_launch_defers_while_unmanaged_shared_lock_held_and_releases_probe_before_spawn() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let workspace = tmp.path().join("ws");
    fs::create_dir_all(&workspace).unwrap();

    let fake_agent = tmp.path().join("fake-agent");
    write_executable_script(&fake_agent, "#!/bin/sh\nexit 0\n");
    let surface_shim = tmp.path().join("ok-surface.sh");
    write_executable_script(&surface_shim, "#!/bin/sh\ncat > /dev/null\nexit 0\n");

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "pi".to_string(),
        make_detached_launcher(
            "pi",
            TerminalSurfaceKind::Custom,
            Some(&surface_shim),
            Vec::new(),
            &fake_agent,
            vec!["--session".to_string(), "{session_path}".to_string()],
            60,
        ),
    );
    cfg.save_private(&paths).unwrap();

    let session_file = tmp.path().join("sess.jsonl");
    fs::write(&session_file, "{}\n").unwrap();
    let exclusion_key = "pi:default:sess-lock-probe";
    let session_ref = SessionRef {
        harness: "pi".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-lock-probe".to_string(),
    };
    let consumer_id = "pi:sess-lock-probe";
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: session_file.to_string_lossy().to_string(),
            exclusion_key: exclusion_key.to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("custom".to_string()),
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-lock-1",
        "Wait for shared lock",
        now,
    );

    let held_shared = try_acquire_shared_writer_lock(
        &paths,
        exclusion_key,
        ExclusionMechanism::SqliteDeleteSharedExclusive,
    )
    .unwrap()
    .expect("expected shared lock acquisition");

    let t1 = now + Duration::seconds(2);
    let run_busy = run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), t1).unwrap();
    assert_eq!(run_busy.results.len(), 1);
    assert_eq!(run_busy.results[0].outcome, "deferred_locked_live");

    drop(held_shared);
    let run_ok = run_pending_resumes(
        &paths,
        &op,
        &ResumeRunOptions::default(),
        t1 + Duration::seconds(1),
    )
    .unwrap();
    assert_eq!(run_ok.results.len(), 1);
    assert_eq!(run_ok.results[0].outcome, "detached_launched");

    let reopened_shared = try_acquire_shared_writer_lock(
        &paths,
        exclusion_key,
        ExclusionMechanism::SqliteDeleteSharedExclusive,
    )
    .unwrap();
    assert!(
        reopened_shared.is_some(),
        "detached launcher must release its exclusion probe before spawning"
    );
}

#[cfg(unix)]
#[test]
fn first_party_surfaces_rex_tmux_zellij_ghostty_cli_integration() {
    let tmp = TempDir::new().unwrap();
    let workspace = tmp.path().join("project's dir; $(echo nope)");
    fs::create_dir_all(&workspace).unwrap();

    let fake_agent = tmp.path().join("fake-agent");
    write_executable_script(&fake_agent, "#!/bin/sh\nexit 0\n");

    let _ = run_cli_ok(tmp.path(), &["init"]);
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();

    // 1. Rex surface: verifies `rex --autostart=false window new -s <session_id> -c <cwd> ... -- ...`
    //    and REX_SERVER propagation + fallback without `-s` when Rex returns exit code 3.
    let rex_log = tmp.path().join("rex-calls.log");
    let rex_shim = tmp.path().join("rex-shim.sh");
    write_executable_script(
        &rex_shim,
        &format!(
            "#!/bin/sh\nset -eu\nprintf 'SERVER=%s ARGS=' \"${{REX_SERVER:-}}\" >> \"{log}\"\nfor a in \"$@\"; do printf '[%s] ' \"$a\" >> \"{log}\"; done\nprintf '\\n' >> \"{log}\"\nfor a in \"$@\"; do\n  if [ \"$a\" = \"-s\" ]; then exit 3; fi\ndone\nexit 0\n",
            log = rex_log.display()
        ),
    );
    run_cli_ok(
        tmp.path(),
        &[
            "config",
            "set-resume-launcher",
            "rex-launcher",
            "--harness",
            "rex-harness",
            "--mode",
            "detached",
            "--surface",
            "rex",
            "--surface-executable",
            rex_shim.to_str().unwrap(),
            "--attach-timeout-seconds",
            "45",
            "--executable",
            fake_agent.to_str().unwrap(),
            "--arg",
            "--resume",
            "--arg",
            "{session_id}",
        ],
    );
    run_cli_ok(
        tmp.path(),
        &[
            "resume",
            "register",
            "--harness",
            "rex-harness",
            "--host-profile",
            "default",
            "--session-id",
            "s-rex",
            "--consumer",
            "rex-harness:s-rex",
            "--workspace",
            workspace.to_str().unwrap(),
            "--exclusion-key",
            "rex-harness:default:s-rex",
            "--surface-kind",
            "rex",
            "--surface-context",
            r#"{"session_id":"stale-rex-sess","server":"http://127.0.0.1:7777"}"#,
        ],
    );
    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &SessionRef {
            harness: "rex-harness".to_string(),
            host_profile: "default".to_string(),
            session_id: "s-rex".to_string(),
        },
        "rex-harness:s-rex",
        "req-rex-1",
        "Rex wake",
        now,
    );
    let res = run_cli_ok(tmp.path(), &["resume", "run"]);
    assert_eq!(res["results"][0]["outcome"], "detached_launched");
    let rex_calls = fs::read_to_string(&rex_log).unwrap();
    let lines: Vec<&str> = rex_calls.lines().collect();
    assert_eq!(lines.len(), 2, "expected Rex exit-3 retry without -s");
    assert!(lines[0].contains("SERVER=http://127.0.0.1:7777"));
    assert!(lines[0].contains("[--autostart=false] [window] [new] [-s] [stale-rex-sess]"));
    assert!(lines[0].contains(&format!("[-c] [{}]", workspace.display())));
    assert!(!lines[1].contains("[-s]"));
    assert!(lines[1].contains("[--resume] [s-rex]"));

    // 2. tmux surface: verifies `-S <socket> new-window -t <session>: -n <title> -c <cwd> ... -- <argv>`
    let tmux_log = tmp.path().join("tmux-calls.log");
    let tmux_shim = tmp.path().join("tmux-shim.sh");
    write_executable_script(
        &tmux_shim,
        &format!(
            "#!/bin/sh\nset -eu\nfor a in \"$@\"; do printf '[%s] ' \"$a\" >> \"{log}\"; done\nprintf '\\n' >> \"{log}\"\nexit 0\n",
            log = tmux_log.display()
        ),
    );
    run_cli_ok(
        tmp.path(),
        &[
            "config",
            "set-resume-launcher",
            "tmux-launcher",
            "--harness",
            "tmux-harness",
            "--mode",
            "detached",
            "--surface",
            "tmux",
            "--surface-executable",
            tmux_shim.to_str().unwrap(),
            "--executable",
            fake_agent.to_str().unwrap(),
            "--arg",
            "--resume",
            "--arg",
            "{session_id}",
        ],
    );
    run_cli_ok(
        tmp.path(),
        &[
            "resume",
            "register",
            "--harness",
            "tmux-harness",
            "--host-profile",
            "default",
            "--session-id",
            "s-tmux",
            "--consumer",
            "tmux-harness:s-tmux",
            "--workspace",
            workspace.to_str().unwrap(),
            "--exclusion-key",
            "tmux-harness:default:s-tmux",
            "--surface-kind",
            "tmux",
            "--surface-context",
            r#"{"socket_path":"/tmp/tmux-1000/default","session_name":"dev"}"#,
        ],
    );
    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &SessionRef {
            harness: "tmux-harness".to_string(),
            host_profile: "default".to_string(),
            session_id: "s-tmux".to_string(),
        },
        "tmux-harness:s-tmux",
        "req-tmux-1",
        "tmux wake",
        now,
    );
    let res = run_cli_ok(tmp.path(), &["resume", "run"]);
    assert_eq!(res["results"][0]["outcome"], "detached_launched");
    let tmux_calls = fs::read_to_string(&tmux_log).unwrap();
    assert!(tmux_calls.contains("[-S] [/tmp/tmux-1000/default] [new-window] [-t] [=dev:]"));
    assert!(tmux_calls.contains(&format!("[-c] [{}]", workspace.display())));
    assert!(tmux_calls.contains("[--resume] [s-tmux]"));

    // 3. Zellij surface: verifies `action new-tab` + `run --in-place`
    let zellij_log = tmp.path().join("zellij-calls.log");
    let zellij_shim = tmp.path().join("zellij-shim.sh");
    write_executable_script(
        &zellij_shim,
        &format!(
            "#!/bin/sh\nset -eu\nfor a in \"$@\"; do printf '[%s] ' \"$a\" >> \"{log}\"; done\nprintf '\\n' >> \"{log}\"\nexit 0\n",
            log = zellij_log.display()
        ),
    );
    run_cli_ok(
        tmp.path(),
        &[
            "config",
            "set-resume-launcher",
            "zellij-launcher",
            "--harness",
            "zellij-harness",
            "--mode",
            "detached",
            "--surface",
            "zellij",
            "--surface-executable",
            zellij_shim.to_str().unwrap(),
            "--executable",
            fake_agent.to_str().unwrap(),
            "--arg",
            "--resume",
            "--arg",
            "{session_id}",
        ],
    );
    run_cli_ok(
        tmp.path(),
        &[
            "resume",
            "register",
            "--harness",
            "zellij-harness",
            "--host-profile",
            "default",
            "--session-id",
            "s-zellij",
            "--consumer",
            "zellij-harness:s-zellij",
            "--workspace",
            workspace.to_str().unwrap(),
            "--exclusion-key",
            "zellij-harness:default:s-zellij",
            "--surface-kind",
            "zellij",
            "--surface-context",
            r#"{"session_name":"work"}"#,
        ],
    );
    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &SessionRef {
            harness: "zellij-harness".to_string(),
            host_profile: "default".to_string(),
            session_id: "s-zellij".to_string(),
        },
        "zellij-harness:s-zellij",
        "req-zellij-1",
        "Zellij wake",
        now,
    );
    let res = run_cli_ok(tmp.path(), &["resume", "run"]);
    assert_eq!(res["results"][0]["outcome"], "detached_launched");
    let zellij_calls = fs::read_to_string(&zellij_log).unwrap();
    let zlines: Vec<&str> = zellij_calls.lines().collect();
    assert_eq!(zlines.len(), 2);
    assert!(zlines[0].contains("[--session] [work] [action] [new-tab]"));
    assert!(zlines[1].contains("[--session] [work] [run] [--in-place]"));
    assert!(zlines[1].contains("[--resume] [s-zellij]"));

    // 4. Ghostty surface: verifies OS-aware launch arguments via explicit shim
    let ghostty_log = tmp.path().join("ghostty-calls.log");
    let ghostty_shim = tmp.path().join("ghostty-shim.sh");
    write_executable_script(
        &ghostty_shim,
        &format!(
            "#!/bin/sh\nset -eu\nfor a in \"$@\"; do printf '[%s] ' \"$a\" >> \"{log}\"; done\nprintf '\\n' >> \"{log}\"\nexit 0\n",
            log = ghostty_log.display()
        ),
    );
    run_cli_ok(
        tmp.path(),
        &[
            "config",
            "set-resume-launcher",
            "ghostty-launcher",
            "--harness",
            "ghostty-harness",
            "--mode",
            "detached",
            "--surface",
            "ghostty",
            "--surface-executable",
            ghostty_shim.to_str().unwrap(),
            "--executable",
            fake_agent.to_str().unwrap(),
            "--arg",
            "--resume",
            "--arg",
            "{session_id}",
        ],
    );
    run_cli_ok(
        tmp.path(),
        &[
            "resume",
            "register",
            "--harness",
            "ghostty-harness",
            "--host-profile",
            "default",
            "--session-id",
            "s-ghostty",
            "--consumer",
            "ghostty-harness:s-ghostty",
            "--workspace",
            workspace.to_str().unwrap(),
            "--exclusion-key",
            "ghostty-harness:default:s-ghostty",
            "--surface-kind",
            "ghostty",
        ],
    );
    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &SessionRef {
            harness: "ghostty-harness".to_string(),
            host_profile: "default".to_string(),
            session_id: "s-ghostty".to_string(),
        },
        "ghostty-harness:s-ghostty",
        "req-ghostty-1",
        "Ghostty wake",
        now,
    );
    let res = run_cli_ok(tmp.path(), &["resume", "run"]);
    assert_eq!(res["results"][0]["outcome"], "detached_launched");
    let ghostty_calls = fs::read_to_string(&ghostty_log).unwrap();
    assert!(ghostty_calls.contains(&format!("[--working-directory={}]", workspace.display())));
    assert!(ghostty_calls.contains("[-e]"));
    assert!(ghostty_calls.contains("[--resume] [s-ghostty]"));

    // Verify resume list shows surface_kind on registered sessions.
    let listed = resume_list(&paths, &op, None, None).unwrap();
    assert!(
        listed.registrations.iter().any(
            |r| r.session_ref.session_id == "s-rex" && r.surface_kind.as_deref() == Some("rex")
        )
    );
}

#[test]
fn cli_config_validation_and_supervised_backward_compatibility() {
    let tmp = TempDir::new().unwrap();
    let _ = run_cli_ok(tmp.path(), &["init"]);

    // 1. Detached without --surface is rejected.
    let missing_surface = run_cli(
        tmp.path(),
        &[
            "config",
            "set-resume-launcher",
            "pi-detached",
            "--harness",
            "pi",
            "--mode",
            "detached",
            "--executable",
            "/bin/echo",
        ],
    );
    assert!(!missing_surface.status.success());

    // 2. Detached custom without --surface-executable is rejected.
    let missing_custom_exec = run_cli(
        tmp.path(),
        &[
            "config",
            "set-resume-launcher",
            "pi-custom",
            "--harness",
            "pi",
            "--mode",
            "detached",
            "--surface",
            "custom",
            "--executable",
            "/bin/echo",
        ],
    );
    assert!(!missing_custom_exec.status.success());

    // 3. Supervised mode rejects --surface flags.
    let supervised_with_surface = run_cli(
        tmp.path(),
        &[
            "config",
            "set-resume-launcher",
            "pi-sup",
            "--harness",
            "pi",
            "--mode",
            "supervised",
            "--surface",
            "tmux",
            "--executable",
            "/bin/echo",
        ],
    );
    assert!(!supervised_with_surface.status.success());

    // 4. Existing supervised launcher config (without new fields) still loads & validates cleanly.
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let legacy_json = json!({
        "resume_launchers": {
            "pi": {
                "harness": "pi",
                "executable": "/bin/echo",
                "args": ["--session", "{session_path}"],
                "timeout_seconds": 60,
                "max_launches_per_hour": 5,
                "exclusion_mechanism": "sqlite_delete_shared_exclusive"
            }
        }
    });
    fs::write(
        &paths.config_path,
        serde_json::to_string_pretty(&legacy_json).unwrap(),
    )
    .unwrap();
    let loaded = ProfileConfig::load_optional(&paths.config_path).unwrap();
    let pi_cfg = loaded.resume_launchers.get("pi").unwrap();
    assert_eq!(pi_cfg.mode, ResumeLaunchMode::Supervised);
    assert!(pi_cfg.surface.is_none());
}

#[cfg(unix)]
#[test]
fn detached_spawn_duration_longer_than_attach_timeout_still_hands_off() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let workspace = tmp.path().join("ws");
    fs::create_dir_all(&workspace).unwrap();
    let fake_agent = tmp.path().join("fake-agent");
    write_executable_script(&fake_agent, "#!/bin/sh\nexit 0\n");

    let session_ref = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-slow-spawn".to_string(),
    };
    let consumer_id = "claude-code:sess-slow-spawn";

    // Surface takes ~1.4s (longer than attach_timeout_seconds=1) and the reopened client
    // attaches during that slow spawn before the surface exits.
    let attach_out = tmp.path().join("slow-spawn-attach.json");
    let surface_shim = tmp.path().join("slow-surface.sh");
    write_executable_script(
        &surface_shim,
        &format!(
            "#!/bin/sh\nset -eu\ncat > /dev/null\nsleep 1.4\n\"{bin}\" --json --state-dir \"{state}\" session attach --harness claude-code --host-profile default --session-id sess-slow-spawn --consumer claude-code:sess-slow-spawn --attach-mode ordinary_reopen --surface-mode interactive_tui --surface-visibility active_view --local-readiness ready --lease-ttl 60 --same-chat-wake --draft-detection --confirmation-threshold host_turn_started > \"{out}\"\nexit 0\n",
            bin = bin(),
            state = tmp.path().display(),
            out = attach_out.display(),
        ),
    );

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "claude-code".to_string(),
        make_detached_launcher(
            "claude-code",
            TerminalSurfaceKind::Custom,
            Some(&surface_shim),
            Vec::new(),
            &fake_agent,
            vec!["--resume".to_string(), "{session_id}".to_string()],
            1, // 1s attach timeout, shorter than the 1.4s surface spawn
        ),
    );
    cfg.save_private(&paths).unwrap();

    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-slow-spawn".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("custom".to_string()),
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    let delivery_id = schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-slow-spawn",
        "Slow spawn must not prematurely expire attach deadline",
        now,
    );

    let run = run_pending_resumes(
        &paths,
        &op,
        &ResumeRunOptions::default(),
        now + Duration::seconds(1),
    )
    .unwrap();
    assert_eq!(run.results.len(), 1);
    assert_eq!(run.results[0].outcome, "detached_launched");

    let attach_json: Value =
        serde_json::from_str(&fs::read_to_string(&attach_out).unwrap()).unwrap();
    assert_eq!(
        attach_json["detached_resume_delivery_ids"],
        json!([delivery_id]),
        "attach during slow spawn must still receive the detached resume delivery exemption"
    );

    let diag = wake::wake_diagnostics(
        &paths,
        &op,
        &DiagnosticsQuery {
            consumer_id: Some(consumer_id.to_string()),
            ..DiagnosticsQuery::default()
        },
        Utc::now(),
    )
    .unwrap();
    let dl = diag
        .sessions
        .iter()
        .find(|s| s.session_ref == session_ref)
        .unwrap()
        .detached_launch
        .as_ref()
        .unwrap();
    assert_eq!(dl.state, "attached");
    assert!(
        run.results[0].attach_deadline_at.is_none(),
        "fast attach during spawning must not return a stale pending attach_deadline_at"
    );
}

#[cfg(unix)]
#[test]
fn detached_multi_delivery_handoff_delivers_all_deferred_reminders_without_second_tab() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let workspace = tmp.path().join("ws-multi");
    fs::create_dir_all(&workspace).unwrap();
    let fake_agent = tmp.path().join("fake-agent");
    write_executable_script(&fake_agent, "#!/bin/sh\nexit 0\n");

    let count_file = tmp.path().join("multi-launch-count.txt");
    let surface_shim = tmp.path().join("multi-surface.sh");
    write_executable_script(
        &surface_shim,
        &format!(
            "#!/bin/sh\nset -eu\ncat > /dev/null\nprintf '1\\n' >> \"{count}\"\nexit 0\n",
            count = count_file.display()
        ),
    );

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "claude-code".to_string(),
        make_detached_launcher(
            "claude-code",
            TerminalSurfaceKind::Custom,
            Some(&surface_shim),
            Vec::new(),
            &fake_agent,
            vec!["--resume".to_string(), "{session_id}".to_string()],
            60,
        ),
    );
    cfg.save_private(&paths).unwrap();

    let session_ref = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-multi-handoff".to_string(),
    };
    let consumer_id = "claude-code:sess-multi-handoff";

    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-multi-handoff".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("custom".to_string()),
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    // Seed older unread inbox_only backlog that must NOT be handed off.
    let backlog = run_cli_ok(
        tmp.path(),
        &[
            "events",
            "publish",
            "--consumer",
            consumer_id,
            "--idempotency-key",
            "multi-backlog-1",
            "--occurred-at",
            "2026-01-01T00:00:00Z",
            "--subject-ref",
            "backlog/older",
            "--kind",
            "note",
            "--summary",
            "Older passive backlog",
            "--policy",
            "inbox_only",
        ],
    );
    let backlog_id = backlog["delivery_id"].as_u64().unwrap();

    // Fire reminder #1 and launch the detached tab.
    let d1 = schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-multi-1",
        "First resume reminder",
        now,
    );
    let t1 = now + Duration::seconds(2);
    let run1 = run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), t1).unwrap();
    assert_eq!(run1.results.len(), 1);
    assert_eq!(run1.results[0].outcome, "detached_launched");

    // While the launch is in flight, fire reminders #2 and #3 for the same session.
    let d2 = schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-multi-2",
        "Second resume reminder during launch",
        t1,
    );
    let d3 = schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-multi-3",
        "Third resume reminder during launch",
        t1 + Duration::seconds(1),
    );

    let t2 = t1 + Duration::seconds(3);
    let run2 = run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), t2).unwrap();
    assert_eq!(run2.results.len(), 2);
    assert!(
        run2.results
            .iter()
            .all(|r| r.outcome == "deferred_launch_in_flight")
    );

    // Reopened tab attaches once and receives ALL three resume deliveries (excluding older backlog).
    let t_attach = t2 + Duration::seconds(1);
    let attach = wake::session_attach(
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
                closed_session_resume: false,
                draft_detection: true,
                confirmation_threshold: ObservedEvidence::HostTurnStarted,
            },
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        t_attach,
    )
    .unwrap();
    assert_eq!(attach.detached_resume_delivery_ids, Some(vec![d1, d2, d3]));
    assert_eq!(attach.baselines[consumer_id].new_unread_count, 3);

    // One coalesced wake.claim covers all three deliveries and skips older backlog.
    let claim = wake::wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: attach.store_incarnation_id.clone(),
            attachment_id: attach.attachment_id.clone(),
            binding_revision: attach.binding_revision,
            owner_epoch: attach.owner_epoch,
            consumer_id: consumer_id.to_string(),
            occurrence_id: None,
            local_readiness: Some(LocalReadiness::Ready),
            guard_reason: None,
            claim_ttl_seconds: Some(30),
        },
        t_attach,
    )
    .unwrap();
    assert!(claim.claimed);
    assert_eq!(claim.delivery_ids, vec![d1, d2, d3]);
    assert!(!claim.delivery_ids.contains(&backlog_id));

    let attempt_id = claim.attempt_id.unwrap();
    wake::wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: attach.store_incarnation_id.clone(),
            attempt_id: attempt_id.clone(),
            attachment_id: attach.attachment_id.clone(),
            binding_revision: attach.binding_revision,
            owner_epoch: attach.owner_epoch,
        },
        t_attach,
    )
    .unwrap();
    wake::wake_confirm(
        &paths,
        &op,
        &WakeConfirmRequest {
            expected_store_incarnation_id: attach.store_incarnation_id.clone(),
            attempt_id: attempt_id.clone(),
            attachment_id: attach.attachment_id.clone(),
            binding_revision: attach.binding_revision,
            owner_epoch: attach.owner_epoch,
            observed_evidence: ObservedEvidence::HostTurnStarted,
            correlation: ConfirmationCorrelation {
                session_id: session_ref.session_id.clone(),
                wake_nonce: claim.wake_nonce,
                host_turn_id: Some("turn-multi".to_string()),
            },
        },
        t_attach,
    )
    .unwrap();
    wake::wake_turn_settled(
        &paths,
        &op,
        &WakeTurnSettledRequest {
            expected_store_incarnation_id: attach.store_incarnation_id.clone(),
            attempt_id,
            attachment_id: attach.attachment_id.clone(),
            binding_revision: attach.binding_revision,
            owner_epoch: attach.owner_epoch,
            turn_outcome: TurnOutcome::Completed,
            reason: Some("completed".to_string()),
        },
        t_attach,
    )
    .unwrap();

    // User closes the reopened tab; no lingering active grants or pending candidates may open a second tab.
    wake::session_detach(
        &paths,
        &op,
        &agent_wake::model::SessionDetachRequest {
            expected_store_incarnation_id: attach.store_incarnation_id,
            attachment_id: attach.attachment_id,
            binding_revision: attach.binding_revision,
            owner_epoch: attach.owner_epoch,
            reason: Some("user_closed_tab".to_string()),
        },
        t_attach + Duration::seconds(2),
    )
    .unwrap();

    let pending_after_close = resume_pending(&paths, &op, t_attach + Duration::seconds(3)).unwrap();
    assert!(
        pending_after_close.candidates.is_empty(),
        "no deferred resume candidates should remain after handoff, got: {:?}",
        pending_after_close.candidates
    );
    let run_after_close = run_pending_resumes(
        &paths,
        &op,
        &ResumeRunOptions::default(),
        t_attach + Duration::seconds(3),
    )
    .unwrap();
    assert!(run_after_close.results.is_empty());
    assert_eq!(
        fs::read_to_string(&count_file).unwrap().lines().count(),
        1,
        "closing the reopened tab must not spawn a second tab"
    );
}

#[cfg(unix)]
#[test]
fn detached_custom_wrapper_backgrounded_descendant_survives_resume_run_exit() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let workspace = tmp.path().join("ws-sigpipe");
    fs::create_dir_all(&workspace).unwrap();
    let fake_agent = tmp.path().join("fake-agent");
    write_executable_script(&fake_agent, "#!/bin/sh\nexit 0\n");

    let marker = tmp.path().join("bg-survived.txt");
    let surface_shim = tmp.path().join("bg-wrapper.sh");
    // Background a subshell that sleeps past `agent-wake resume run` exit, writes to both
    // inherited stdout and stderr, and only writes the marker if both writes succeeded.
    write_executable_script(
        &surface_shim,
        &format!(
            "#!/bin/sh\n\
             cat > /dev/null\n\
             (\n\
               sleep 0.4\n\
               printf 'late-stdout-after-cli-exit\\n'\n\
               rc1=$?\n\
               printf 'late-stderr-after-cli-exit\\n' >&2\n\
               rc2=$?\n\
               printf 'out=%d err=%d\\n' \"$rc1\" \"$rc2\" > \"{marker}\"\n\
             ) &\n\
             exit 0\n",
            marker = marker.display()
        ),
    );

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "claude-code".to_string(),
        make_detached_launcher(
            "claude-code",
            TerminalSurfaceKind::Custom,
            Some(&surface_shim),
            Vec::new(),
            &fake_agent,
            vec!["--resume".to_string(), "{session_id}".to_string()],
            60,
        ),
    );
    cfg.save_private(&paths).unwrap();

    let session_ref = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-sigpipe".to_string(),
    };
    let consumer_id = "claude-code:sess-sigpipe";
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-sigpipe".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("custom".to_string()),
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();
    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-sigpipe",
        "Check SIGPIPE survival",
        now,
    );

    // Run `agent-wake resume run` as a separate CLI process that exits immediately after exit 0.
    let started = std::time::Instant::now();
    let res = run_cli_ok(tmp.path(), &["resume", "run"]);
    assert_eq!(res["results"][0]["outcome"], "detached_launched");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "resume run should exit promptly without waiting on backgrounded descendant"
    );

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(4);
    while !marker.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert_eq!(
        fs::read_to_string(&marker).unwrap_or_default().trim(),
        "out=0 err=0",
        "backgrounded custom wrapper descendant must survive stdout/stderr writes after agent-wake resume run exits"
    );
}

#[cfg(unix)]
#[test]
fn detached_surface_scrubs_ambient_multiplexer_env_vars() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let workspace = tmp.path().join("ws-env");
    fs::create_dir_all(&workspace).unwrap();
    let fake_agent = tmp.path().join("fake-agent");
    write_executable_script(&fake_agent, "#!/bin/sh\nexit 0\n");

    let env_dump = tmp.path().join("surface-env.txt");
    let surface_shim = tmp.path().join("dump-env.sh");
    write_executable_script(
        &surface_shim,
        &format!(
            "#!/bin/sh\n\
             cat > /dev/null\n\
             printf 'TMUX=%s\\nTMUX_PANE=%s\\nZELLIJ=%s\\nZELLIJ_SESSION_NAME=%s\\nREX_SESSION=%s\\nREX_SERVER=%s\\n' \\\n\
               \"${{TMUX:-}}\" \"${{TMUX_PANE:-}}\" \"${{ZELLIJ:-}}\" \"${{ZELLIJ_SESSION_NAME:-}}\" \"${{REX_SESSION:-}}\" \"${{REX_SERVER:-}}\" > \"{dump}\"\n\
             exit 0\n",
            dump = env_dump.display()
        ),
    );

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "claude-code".to_string(),
        make_detached_launcher(
            "claude-code",
            TerminalSurfaceKind::Custom,
            Some(&surface_shim),
            Vec::new(),
            &fake_agent,
            vec!["--resume".to_string(), "{session_id}".to_string()],
            60,
        ),
    );
    cfg.save_private(&paths).unwrap();

    let session_ref = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-env-scrub".to_string(),
    };
    let consumer_id = "claude-code:sess-env-scrub";
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-env-scrub".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("custom".to_string()),
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();
    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-env-scrub",
        "Verify ambient env scrubbing",
        now,
    );

    let out = Command::new(bin())
        .arg("--json")
        .arg("--state-dir")
        .arg(tmp.path())
        .args(["resume", "run"])
        .env("TMUX", "/tmp/daemon-tmux,1,0")
        .env("TMUX_PANE", "%9")
        .env("ZELLIJ", "0")
        .env("ZELLIJ_SESSION_NAME", "daemon-zellij")
        .env("REX_SESSION", "daemon-rex")
        .env("REX_SERVER", "unix:///tmp/daemon-rex.sock")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "resume run failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let dumped = fs::read_to_string(&env_dump).unwrap();
    assert_eq!(
        dumped, "TMUX=\nTMUX_PANE=\nZELLIJ=\nZELLIJ_SESSION_NAME=\nREX_SESSION=\nREX_SERVER=\n",
        "ambient multiplexer env vars must be scrubbed before invoking surface clients"
    );
}

#[cfg(unix)]
#[test]
fn detached_real_tmux_closed_pane_reopens_in_original_session() {
    let tmux_available = Command::new("tmux")
        .arg("-V")
        .output()
        .is_ok_and(|o| o.status.success());
    if !tmux_available {
        return;
    }

    let tmp = TempDir::new().unwrap();
    let socket = tmp.path().join("tmux.sock");
    let workspace = tmp.path().join("ws-tmux");
    fs::create_dir_all(&workspace).unwrap();

    // Ensure the disposable tmux server is always torn down even on panic.
    struct TmuxServerGuard(std::path::PathBuf);
    impl Drop for TmuxServerGuard {
        fn drop(&mut self) {
            let _ = Command::new("tmux")
                .env_remove("TMUX")
                .env_remove("TMUX_PANE")
                .args(["-S", &self.0.to_string_lossy(), "kill-server"])
                .output();
        }
    }
    let _tmux_guard = TmuxServerGuard(socket.clone());

    let run_tmux = |args: &[&str]| -> String {
        let out = Command::new("tmux")
            .env_remove("TMUX")
            .env_remove("TMUX_PANE")
            .arg("-S")
            .arg(&socket)
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "tmux {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };

    // Create "work" with two windows, then a newer active session "other".
    run_tmux(&["new-session", "-d", "-s", "work", "-n", "keep", "sleep 60"]);
    run_tmux(&["new-window", "-t", "work:", "-n", "chat", "sleep 60"]);
    let chat_pane = run_tmux(&["list-panes", "-t", "work:chat", "-F", "#{pane_id}"]);
    let captured = run_tmux(&[
        "display-message",
        "-p",
        "-t",
        &chat_pane,
        "#{session_id} #{session_name}",
    ]);
    let (session_id, session_name) = captured.split_once(' ').unwrap();
    assert_eq!(session_name, "work");
    run_tmux(&[
        "new-session",
        "-d",
        "-s",
        "other",
        "-n",
        "distractor",
        "sleep 60",
    ]);

    // Register session with the captured tmux session_id + session_name + pane_id, then CLOSE the pane!
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let marker = tmp.path().join("reopened-pane.txt");
    let fake_agent = tmp.path().join("fake-tmux-agent");
    write_executable_script(
        &fake_agent,
        &format!(
            "#!/bin/sh\n\
             SESS=\"$(tmux -S '{sock}' display-message -p -t \"$TMUX_PANE\" '#{{session_name}}')\"\n\
             printf '%s|%s\\n' \"$SESS\" \"$*\" > '{marker}'\n\
             sleep 5\n",
            sock = socket.display(),
            marker = marker.display()
        ),
    );

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "claude-code".to_string(),
        make_detached_launcher(
            "claude-code",
            TerminalSurfaceKind::Tmux,
            None,
            Vec::new(),
            &fake_agent,
            vec!["--resume".to_string(), "{session_id}".to_string()],
            60,
        ),
    );
    cfg.save_private(&paths).unwrap();

    let session_ref = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-tmux-closed-pane".to_string(),
    };
    let consumer_id = "claude-code:sess-tmux-closed-pane";
    let mut ctx = Map::new();
    ctx.insert("socket_path".into(), json!(socket.to_string_lossy()));
    ctx.insert("pane_id".into(), json!(chat_pane));
    ctx.insert("session_id".into(), json!(session_id));
    ctx.insert("session_name".into(), json!(session_name));

    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-tmux-closed-pane".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("tmux".to_string()),
            surface_context: Some(ctx),
            archived: false,
        },
        now,
    )
    .unwrap();

    // Kill the original pane so it is genuinely closed.
    run_tmux(&["kill-pane", "-t", &chat_pane]);

    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-tmux-closed",
        "Reopen in work session",
        now,
    );

    let res = run_cli_ok(tmp.path(), &["resume", "run"]);
    assert_eq!(res["results"][0]["outcome"], "detached_launched");

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !marker.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert_eq!(
        fs::read_to_string(&marker).unwrap_or_default().trim(),
        "work|--resume sess-tmux-closed-pane",
        "closed tmux pane must reopen in its originally captured 'work' session, not 'other'"
    );
}

#[cfg(unix)]
#[test]
fn detached_real_tmux_restarted_server_reused_id_and_exact_name_matching() {
    let tmux_available = Command::new("tmux")
        .arg("-V")
        .output()
        .is_ok_and(|o| o.status.success());
    if !tmux_available {
        eprintln!("skipping real tmux test: tmux not available on PATH");
        return;
    }

    let tmp = TempDir::new().unwrap();
    let socket = tmp.path().join("tmux-restart.sock");
    let workspace = tmp.path().join("ws-tmux-restart");
    fs::create_dir_all(&workspace).unwrap();

    struct TmuxServerGuard(std::path::PathBuf);
    impl Drop for TmuxServerGuard {
        fn drop(&mut self) {
            let _ = Command::new("tmux")
                .env_remove("TMUX")
                .env_remove("TMUX_PANE")
                .args(["-S", &self.0.to_string_lossy(), "kill-server"])
                .output();
        }
    }
    let _tmux_guard = TmuxServerGuard(socket.clone());

    let run_tmux = |args: &[&str]| -> String {
        let out = Command::new("tmux")
            .env_remove("TMUX")
            .env_remove("TMUX_PANE")
            .arg("-u")
            .arg("-S")
            .arg(&socket)
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "tmux {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };

    // Simulate a restarted tmux server where `$0` now belongs to `other`, while `work` is `$1`.
    run_tmux(&["new-session", "-d", "-s", "other", "-n", "keep", "sleep 60"]);
    run_tmux(&["new-session", "-d", "-s", "work", "-n", "keep", "sleep 60"]);
    run_tmux(&[
        "new-session",
        "-d",
        "-s",
        "workshop",
        "-n",
        "keep",
        "sleep 60",
    ]);

    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let marker = tmp.path().join("restarted-target.txt");
    let fake_agent = tmp.path().join("fake-tmux-agent-2");
    write_executable_script(
        &fake_agent,
        &format!(
            "#!/bin/sh\n\
             SESS=\"$(tmux -u -S '{sock}' display-message -p -t \"$TMUX_PANE\" '#{{session_name}}')\"\n\
             printf '%s\\n' \"$SESS\" > '{marker}'\n\
             sleep 5\n",
            sock = socket.display(),
            marker = marker.display()
        ),
    );

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "claude-code".to_string(),
        make_detached_launcher(
            "claude-code",
            TerminalSurfaceKind::Tmux,
            None,
            Vec::new(),
            &fake_agent,
            vec!["--resume".to_string(), "{session_id}".to_string()],
            60,
        ),
    );
    cfg.save_private(&paths).unwrap();

    // Case A: captured `$0` + `work`, but `$0` was reused for `other` after restart -> must land in `work`.
    let sr_a = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-tmux-reused-id".to_string(),
    };
    let consumer_a = "claude-code:sess-tmux-reused-id";
    let mut ctx_a = Map::new();
    ctx_a.insert("socket_path".into(), json!(socket.to_string_lossy()));
    ctx_a.insert("session_id".into(), json!("$0"));
    ctx_a.insert("session_name".into(), json!("work"));
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: sr_a.clone(),
            consumer_id: consumer_a.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-tmux-reused-id".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("tmux".to_string()),
            surface_context: Some(ctx_a),
            archived: false,
        },
        now,
    )
    .unwrap();
    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &sr_a,
        consumer_a,
        "req-tmux-reused-id",
        "Must not reopen in reused $0 (other)",
        now,
    );
    let res_a = run_cli_ok(tmp.path(), &["resume", "run"]);
    assert_eq!(res_a["results"][0]["outcome"], "detached_launched");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !marker.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert_eq!(
        fs::read_to_string(&marker).unwrap_or_default().trim(),
        "work",
        "reused $0 (now 'other') must fall back to exact session_name 'work'"
    );

    // Case B: kill `work` while `workshop` remains, and make `other` the most recent session.
    // Exact `=work:` must NOT prefix-match `workshop`.
    let _ = fs::remove_file(&marker);
    run_tmux(&["kill-session", "-t", "=work"]);
    run_tmux(&[
        "new-session",
        "-d",
        "-s",
        "zzz-recent",
        "-n",
        "keep",
        "sleep 60",
    ]);

    let sr_b = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-tmux-exact-name".to_string(),
    };
    let consumer_b = "claude-code:sess-tmux-exact-name";
    let mut ctx_b = Map::new();
    ctx_b.insert("socket_path".into(), json!(socket.to_string_lossy()));
    ctx_b.insert("session_name".into(), json!("work"));
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: sr_b.clone(),
            consumer_id: consumer_b.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-tmux-exact-name".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("tmux".to_string()),
            surface_context: Some(ctx_b),
            archived: false,
        },
        now + Duration::seconds(1),
    )
    .unwrap();
    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &sr_b,
        consumer_b,
        "req-tmux-exact-name",
        "Must not prefix-match workshop",
        now + Duration::seconds(1),
    );
    let res_b = run_cli_ok(tmp.path(), &["resume", "run"]);
    assert_eq!(res_b["results"][0]["outcome"], "detached_launched");
    let deadline_b = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !marker.exists() && std::time::Instant::now() < deadline_b {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert_ne!(
        fs::read_to_string(&marker).unwrap_or_default().trim(),
        "workshop",
        "exact =work: target must not prefix-match 'workshop' when 'work' is gone"
    );
}

#[test]
fn schema_v4_to_v5_migration_preserves_existing_v4_rows() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    let init = store::init_store(&paths, now).unwrap();
    let v4_inc = init.store_incarnation_id;

    let workspace = tmp.path().join("v4-ws");
    fs::create_dir_all(&workspace).unwrap();
    let session_file = tmp.path().join("v4-session.jsonl");
    fs::write(&session_file, "{}\n").unwrap();

    let v4_sr = SessionRef {
        harness: "pi".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-v4-legacy".to_string(),
    };
    let v4_consumer = "pi:sess-v4-legacy";

    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: v4_sr.clone(),
            consumer_id: v4_consumer.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: session_file.to_string_lossy().to_string(),
            exclusion_key: "pi:default:sess-v4-legacy".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: Some("pi-supervised".to_string()),
            surface_kind: None,
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();

    let _v4_deliv = schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &v4_sr,
        v4_consumer,
        "req-v4-legacy",
        "Legacy v4 reminder",
        now,
    );

    // Downgrade the store cleanly to authentic schema v4 (no surface_kind/surface_context_json,
    // no resume_detached_launches table, plus a seeded v4 resume_launch_log row).
    {
        let conn = rusqlite::Connection::open(&paths.db_path).unwrap();
        conn.execute_batch(
            "
            INSERT INTO resume_launch_log
                (launch_id, launcher_id, attempt_id, occurrence_id, harness, host_profile, session_id,
                 launched_at, launched_at_unix_ms, outcome, finished_at)
            VALUES
                ('rlaunch_v4_seed', 'pi-supervised', 'attm_v4_seed', 'occ_v4_seed', 'pi', 'default',
                 'sess-v4-legacy', '2026-01-01T00:00:00Z', 1767225600000, 'launched_confirmed',
                 '2026-01-01T00:00:05Z');

            DROP TABLE resume_detached_launches;
            ALTER TABLE session_registrations RENAME TO session_registrations_v5;
            CREATE TABLE session_registrations (
                harness TEXT NOT NULL,
                host_profile TEXT NOT NULL,
                session_id TEXT NOT NULL,
                consumer_id TEXT NOT NULL,
                workspace_path TEXT NOT NULL,
                session_path TEXT NOT NULL,
                exclusion_key TEXT NOT NULL,
                exclusion_mechanism TEXT NOT NULL,
                launcher_id TEXT NULL,
                archived INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (harness, host_profile, session_id)
            );
            INSERT INTO session_registrations
                (harness, host_profile, session_id, consumer_id, workspace_path, session_path,
                 exclusion_key, exclusion_mechanism, launcher_id, archived, created_at, updated_at)
            SELECT harness, host_profile, session_id, consumer_id, workspace_path, session_path,
                   exclusion_key, exclusion_mechanism, launcher_id, archived, created_at, updated_at
            FROM session_registrations_v5;
            DROP TABLE session_registrations_v5;

            UPDATE store_meta SET schema_version = 4 WHERE singleton = 1;
            PRAGMA user_version = 4;
            ",
        )
        .unwrap();
    }

    // 1. Read-only queries succeed on v4 without mutating schema_version.
    let st_v4 = store::status(&paths, &op).unwrap();
    assert_eq!(st_v4.schema_version, Some(Some(4)));
    assert_eq!(st_v4.store_incarnation_id, Some(Some(v4_inc.clone())));

    let list_v4 = resume_list(&paths, &op, None, None).unwrap();
    assert_eq!(list_v4.registrations.len(), 1);
    assert_eq!(list_v4.registrations[0].session_ref, v4_sr);
    assert_eq!(
        list_v4.registrations[0].launcher_id.as_deref(),
        Some("pi-supervised")
    );
    assert_eq!(list_v4.registrations[0].surface_kind, None);
    assert_eq!(list_v4.registrations[0].surface_context, None);

    let pending_v4 = resume_pending(&paths, &op, now + Duration::seconds(2)).unwrap();
    assert_eq!(pending_v4.candidates.len(), 1);

    let diag_v4 = wake::wake_diagnostics(&paths, &op, &DiagnosticsQuery::default(), now).unwrap();
    assert_eq!(diag_v4.store_incarnation_id, Some(Some(v4_inc.clone())));

    let uv_after_ro: i64 = rusqlite::Connection::open(&paths.db_path)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        uv_after_ro, 4,
        "read-only queries must not migrate v4 -> v5"
    );

    // 2. Write with mismatched store_incarnation_id fails closed and leaves v4 untouched.
    let bad_err = agent_wake::resume::resume_unregister(
        &paths,
        &op,
        &agent_wake::model::ResumeUnregisterRequest {
            expected_store_incarnation_id: "01940000-0000-7000-8000-999999999999".to_string(),
            session_ref: v4_sr.clone(),
            archive_only: true,
        },
        now,
    )
    .unwrap_err();
    assert_eq!(
        bad_err.code,
        agent_wake::error::ErrorCode::StoreIdentityMismatch
    );
    let uv_after_bad: i64 = rusqlite::Connection::open(&paths.db_path)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(uv_after_bad, 4);

    // 3. First valid write auto-migrates cleanly to v5 and preserves all v4 rows.
    let new_sr = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-v5-new".to_string(),
    };
    let mut new_ctx = Map::new();
    new_ctx.insert("session_id".into(), json!("$0"));
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: new_sr.clone(),
            consumer_id: "claude-code:sess-v5-new".to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-v5-new".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("tmux".to_string()),
            surface_context: Some(new_ctx),
            archived: false,
        },
        now + Duration::seconds(5),
    )
    .unwrap();

    let st_v5 = store::status(&paths, &op).unwrap();
    assert_eq!(
        st_v5.schema_version,
        Some(Some(agent_wake::model::SCHEMA_VERSION))
    );
    assert_eq!(st_v5.store_incarnation_id, Some(Some(v4_inc)));

    let list_v5 = resume_list(&paths, &op, None, None).unwrap();
    assert_eq!(list_v5.registrations.len(), 2);
    let preserved = list_v5
        .registrations
        .iter()
        .find(|r| r.session_ref == v4_sr)
        .expect("v4 session_registrations row must be preserved");
    assert_eq!(preserved.launcher_id.as_deref(), Some("pi-supervised"));
    assert_eq!(preserved.surface_kind, None);
    assert_eq!(preserved.surface_context, None);

    let conn = rusqlite::Connection::open(&paths.db_path).unwrap();
    let log_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM resume_launch_log WHERE launch_id = 'rlaunch_v4_seed'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        log_count, 1,
        "existing v4 resume_launch_log row must survive migration"
    );
}

#[cfg(unix)]
#[test]
fn detached_concurrent_threads_spawn_single_surface_launch() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(None).unwrap();
    let now = Utc::now();
    store::init_store(&paths, now).unwrap();

    let workspace = tmp.path().join("ws-race");
    fs::create_dir_all(&workspace).unwrap();
    let fake_agent = tmp.path().join("fake-agent");
    write_executable_script(&fake_agent, "#!/bin/sh\nexit 0\n");

    let count_file = tmp.path().join("race-count.txt");
    let surface_shim = tmp.path().join("race-surface.sh");
    write_executable_script(
        &surface_shim,
        &format!(
            "#!/bin/sh\nset -eu\ncat > /dev/null\nsleep 0.08\nprintf '1\\n' >> \"{count}\"\nexit 0\n",
            count = count_file.display()
        ),
    );

    let mut cfg = ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.resume_launchers.insert(
        "claude-code".to_string(),
        make_detached_launcher(
            "claude-code",
            TerminalSurfaceKind::Custom,
            Some(&surface_shim),
            Vec::new(),
            &fake_agent,
            vec!["--resume".to_string(), "{session_id}".to_string()],
            60,
        ),
    );
    cfg.save_private(&paths).unwrap();

    let session_ref = SessionRef {
        harness: "claude-code".to_string(),
        host_profile: "default".to_string(),
        session_id: "sess-concurrent".to_string(),
    };
    let consumer_id = "claude-code:sess-concurrent";
    resume_register(
        &paths,
        &op,
        &ResumeRegisterRequest {
            session_ref: session_ref.clone(),
            consumer_id: consumer_id.to_string(),
            workspace_path: workspace.to_string_lossy().to_string(),
            session_path: String::new(),
            exclusion_key: "claude-code:default:sess-concurrent".to_string(),
            exclusion_mechanism: ExclusionMechanism::SqliteDeleteSharedExclusive,
            launcher_id: None,
            surface_kind: Some("custom".to_string()),
            surface_context: None,
            archived: false,
        },
        now,
    )
    .unwrap();
    schedule_and_fire_due_resume_timer(
        &paths,
        &op,
        &session_ref,
        consumer_id,
        "req-concurrent",
        "Concurrent launch race",
        now,
    );

    let barrier = std::sync::Barrier::new(4);
    let t_run = now + Duration::seconds(2);
    let outcomes: Vec<Vec<String>> = std::thread::scope(|s| {
        let mut handles = Vec::new();
        for _ in 0..4 {
            handles.push(s.spawn(|| {
                barrier.wait();
                let res =
                    run_pending_resumes(&paths, &op, &ResumeRunOptions::default(), t_run).unwrap();
                res.results.into_iter().map(|r| r.outcome).collect()
            }));
        }
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let launched = outcomes
        .iter()
        .flatten()
        .filter(|o| o.as_str() == "detached_launched")
        .count();
    assert_eq!(
        launched, 1,
        "expected exactly 1 detached_launched across 4 threads, got: {:?}",
        outcomes
    );
    assert_eq!(
        fs::read_to_string(&count_file).unwrap().lines().count(),
        1,
        "surface executable must be invoked exactly once across concurrent threads"
    );
}
