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
    let _second_delivery_id = schedule_and_fire_due_resume_timer(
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
        Some(vec![trigger_delivery_id]),
        "session.attach must hand off ONLY the triggering detached resume delivery"
    );

    // Normal live wake.claim claims ONLY the triggering delivery (not the older unread backlog).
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
    assert_eq!(claim.delivery_ids, vec![trigger_delivery_id]);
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
    assert!(tmux_calls.contains("[-S] [/tmp/tmux-1000/default] [new-window] [-t] [dev:]"));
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
}
