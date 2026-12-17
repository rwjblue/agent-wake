use agent_wake::config::{BoundCallerConfig, CallerContext, ProfileConfig};
use agent_wake::error::ErrorCode;
use agent_wake::model::{
    DaemonPhase, ExpireSpec, Policy, ResumeGrantState, SCHEMA_VERSION, ScheduleSpec,
    ScheduleTimerInput, SessionRef, StoreHealth, TimerPayloadInput, TimerState,
};
use agent_wake::paths::ProfilePaths;
use agent_wake::scheduler::{self, RunOptions};
use agent_wake::store::{self, InboxQuery};
use agent_wake::timers::{self, TimerListQuery};
use agent_wake::wire;
use chrono::{DateTime, Duration, Utc};
use rusqlite::Connection;
use serde_json::{Map, Value};
use std::fs;
use std::process::Command;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration as StdDuration, Instant};
use tempfile::TempDir;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_agent-wake")
}

fn ts(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
}

fn sample_session(id: &str) -> SessionRef {
    SessionRef {
        harness: "pi".into(),
        host_profile: "default".into(),
        session_id: id.into(),
    }
}

fn sample_timer_input(
    request_id: &str,
    consumer_id: &str,
    pinned_session_ref: Option<SessionRef>,
    schedule_spec: ScheduleSpec,
    policy: Policy,
) -> ScheduleTimerInput {
    ScheduleTimerInput {
        request_id: request_id.into(),
        consumer_id: consumer_id.into(),
        pinned_session_ref,
        schedule_spec,
        grace_seconds: 900,
        expire_spec: ExpireSpec::None,
        allow_late_open_wake: false,
        requested_policy: policy,
        payload: TimerPayloadInput {
            kind: "reminder".into(),
            subject_ref: "deploy:prod".into(),
            summary: "Recheck deployment health".into(),
            details: Map::new(),
        },
    }
}

fn run_cli_json(state_dir: &std::path::Path, profile: &str, args: &[&str]) -> (bool, Value) {
    let output = Command::new(bin())
        .arg("--state-dir")
        .arg(state_dir)
        .arg("--profile")
        .arg(profile)
        .arg("--json")
        .args(args)
        .output()
        .expect("spawn agent-wake");
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    let val: Value = serde_json::from_str(&stdout).unwrap_or_else(|e| {
        panic!(
            "CLI --json did not emit valid JSON: {}\nstdout: {}\nstderr: {}",
            e, stdout, stderr
        )
    });
    (output.status.success(), val)
}

#[test]
fn schedule_relative_absolute_deadlines_validation_and_shell_rejection() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("tester")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    // Uninitialized reads create zero files.
    let list_uninit = timers::list(&paths, &op, &TimerListQuery::default()).unwrap();
    assert_eq!(list_uninit.store_health, Some(StoreHealth::Uninitialized));
    assert_eq!(list_uninit.timers.unwrap().len(), 0);
    let sched_uninit = scheduler::status(&paths).unwrap();
    assert_eq!(sched_uninit.daemon_phase, DaemonPhase::Offline);
    assert!(!sched_uninit.lock_held);
    assert!(!paths.profile_dir.exists());

    // 4-hour relative delay.
    let rel_in = sample_timer_input(
        "req-rel-4h",
        "inbox:ops",
        None,
        ScheduleSpec::Relative {
            delay_seconds: 14_400,
        },
        Policy::WakeIfOpen,
    );
    let rel = timers::schedule(&paths, &op, &rel_in, t0).unwrap();
    assert_eq!(rel.fire_at, "2026-12-15T22:00:00Z");
    assert_eq!(rel.grace_until, "2026-12-15T22:15:00Z");
    assert_eq!(rel.expires_at, None);
    assert_eq!(rel.state, TimerState::Scheduled);
    assert!(!rel.duplicate);

    // Absolute deadline with explicit non-UTC offset (-05:00 -> UTC).
    let abs_in = ScheduleTimerInput {
        expire_spec: ExpireSpec::Absolute("2026-12-16T00:00:00-05:00".into()),
        ..sample_timer_input(
            "req-abs-tz",
            "inbox:ops",
            None,
            ScheduleSpec::Absolute {
                fire_at: "2026-12-15T17:00:00-05:00".into(),
            },
            Policy::Notify,
        )
    };
    let abs = timers::schedule(&paths, &op, &abs_in, t0).unwrap();
    assert_eq!(abs.fire_at, "2026-12-15T22:00:00Z");
    assert_eq!(abs.grace_until, "2026-12-15T22:15:00Z");
    assert_eq!(abs.expires_at.as_deref(), Some("2026-12-16T05:00:00Z"));

    // Reject negative delay.
    let neg = sample_timer_input(
        "req-neg",
        "inbox:ops",
        None,
        ScheduleSpec::Relative { delay_seconds: -5 },
        Policy::InboxOnly,
    );
    assert_eq!(
        timers::schedule(&paths, &op, &neg, t0).unwrap_err().code,
        ErrorCode::InvalidDeadline
    );

    // Reject missing timezone offset & invalid calendar date.
    for bad_ts in [
        "2026-12-15T22:00:00",
        "2026-02-30T10:00:00Z",
        "not-a-timestamp",
    ] {
        let bad = sample_timer_input(
            "req-bad-ts",
            "inbox:ops",
            None,
            ScheduleSpec::Absolute {
                fire_at: bad_ts.into(),
            },
            Policy::InboxOnly,
        );
        assert_eq!(
            timers::schedule(&paths, &op, &bad, t0).unwrap_err().code,
            ErrorCode::InvalidDeadline,
            "expected invalid_deadline for {}",
            bad_ts
        );
    }

    // Reject past absolute fire_at for a new timer.
    let past = sample_timer_input(
        "req-past",
        "inbox:ops",
        None,
        ScheduleSpec::Absolute {
            fire_at: "2026-12-15T17:59:59Z".into(),
        },
        Policy::InboxOnly,
    );
    assert_eq!(
        timers::schedule(&paths, &op, &past, t0).unwrap_err().code,
        ErrorCode::InvalidDeadline
    );

    // Reject expires_at < grace_until.
    let bad_order = ScheduleTimerInput {
        grace_seconds: 900,
        expire_spec: ExpireSpec::RelativeSeconds(600),
        ..sample_timer_input(
            "req-bad-order",
            "inbox:ops",
            None,
            ScheduleSpec::Relative { delay_seconds: 60 },
            Policy::InboxOnly,
        )
    };
    assert_eq!(
        timers::schedule(&paths, &op, &bad_order, t0)
            .unwrap_err()
            .code,
        ErrorCode::InvalidDeadline
    );

    // Reject forbidden shell-command fields at top-level, in payload, and in payload.details.
    for raw in [
        r#"{"protocol_version":1,"op":"timers.schedule","wake_profile":"default","request_id":"r1","consumer_id":"inbox:ops","schedule_spec":{"kind":"relative","delay_seconds":60},"policy":"inbox_only","command":"rm -rf /","payload":{"kind":"reminder","subject_ref":"s","summary":"hi"}}"#,
        r#"{"protocol_version":1,"op":"timers.schedule","wake_profile":"default","request_id":"r2","consumer_id":"inbox:ops","schedule_spec":{"kind":"relative","delay_seconds":60},"policy":"inbox_only","payload":{"kind":"reminder","subject_ref":"s","summary":"hi","shell":"bash -c echo"}}"#,
        r#"{"protocol_version":1,"op":"timers.schedule","wake_profile":"default","request_id":"r3","consumer_id":"inbox:ops","schedule_spec":{"kind":"relative","delay_seconds":60},"policy":"inbox_only","payload":{"kind":"reminder","subject_ref":"s","summary":"hi","details":{"exec":"/bin/sh"}}}"#,
    ] {
        let (resp, ok) = wire::dispatch_cli_direct_bytes(raw.as_bytes(), &paths, &op, t0);
        assert!(!ok, "expected rejection for {}", raw);
        assert_eq!(resp["error"]["code"], "invalid_payload");
    }
}

#[test]
fn idempotent_request_id_retry_after_clock_advance_and_conflict() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("tester")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    let input = sample_timer_input(
        "sched:idempotent-1",
        "inbox:ops",
        None,
        ScheduleSpec::Relative {
            delay_seconds: 14_400,
        },
        Policy::WakeIfOpen,
    );
    let r1 = timers::schedule(&paths, &op, &input, t0).unwrap();
    assert!(!r1.duplicate);

    // Retry 45 seconds later with identical original relative delay_seconds: must return original
    // timer_id, occurrence_id, and original fire_at (NOT recomputed +45s) with duplicate: true.
    let r2 = timers::schedule(&paths, &op, &input, t0 + Duration::seconds(45)).unwrap();
    assert!(r2.duplicate);
    assert_eq!(r2.timer_id, r1.timer_id);
    assert_eq!(r2.occurrence_id, r1.occurrence_id);
    assert_eq!(r2.fire_at, r1.fire_at);

    // Same request_id with changed delay_seconds -> idempotency_conflict.
    let mut conflict = input.clone();
    conflict.schedule_spec = ScheduleSpec::Relative {
        delay_seconds: 14_401,
    };
    let err = timers::schedule(&paths, &op, &conflict, t0 + Duration::seconds(60)).unwrap_err();
    assert_eq!(err.code, ErrorCode::IdempotencyConflict);

    // Same request_id with changed policy -> idempotency_conflict.
    let mut conflict_pol = input;
    conflict_pol.requested_policy = Policy::InboxOnly;
    let err2 =
        timers::schedule(&paths, &op, &conflict_pol, t0 + Duration::seconds(60)).unwrap_err();
    assert_eq!(err2.code, ErrorCode::IdempotencyConflict);
}

#[test]
fn authority_boundaries_resume_grants_and_session_isolation() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("operator")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    let producer = CallerContext::RegisteredProducer {
        name: "ci-bot".into(),
        producer_namespace: "ci-bot".into(),
        policy_ceiling: Policy::WakeIfOpen,
        allowed_consumers: vec!["inbox:ops".into()],
        allow_read: true,
    };

    // Registered producer cannot schedule or read or cancel timers.
    let prod_wake = sample_timer_input(
        "prod-1",
        "inbox:ops",
        None,
        ScheduleSpec::Relative { delay_seconds: 60 },
        Policy::WakeIfOpen,
    );
    assert_eq!(
        timers::schedule(&paths, &producer, &prod_wake, t0)
            .unwrap_err()
            .code,
        ErrorCode::ConsumerUnauthorized
    );
    let prod_resume = sample_timer_input(
        "prod-2",
        "inbox:ops",
        Some(sample_session("sess-a")),
        ScheduleSpec::Relative { delay_seconds: 60 },
        Policy::ResumeIfClosed,
    );
    assert_eq!(
        timers::schedule(&paths, &producer, &prod_resume, t0)
            .unwrap_err()
            .code,
        ErrorCode::ResumeUnauthorized
    );
    assert_eq!(
        timers::list(&paths, &producer, &TimerListQuery::default())
            .unwrap_err()
            .code,
        ErrorCode::ConsumerUnauthorized
    );

    // Operator requesting resume_if_closed with pinned_session_ref: null -> resume_unsupported.
    let op_resume_null = sample_timer_input(
        "op-resume-null",
        "inbox:ops",
        None,
        ScheduleSpec::Relative { delay_seconds: 60 },
        Policy::ResumeIfClosed,
    );
    assert_eq!(
        timers::schedule(&paths, &op, &op_resume_null, t0)
            .unwrap_err()
            .code,
        ErrorCode::ResumeUnsupported
    );

    // Bound session caller without allow_resume_grants: allowed wake_if_open for own session,
    // forbidden from resume_if_closed and forbidden from foreign session_ref.
    let sr_a = sample_session("sess-a");
    let sr_b = sample_session("sess-b");
    let bound_a = CallerContext::bound_direct(
        "pi:shared-consumer",
        Some(sr_a.clone()),
        None,
        Policy::WakeIfOpen,
    )
    .unwrap();
    let bound_b = CallerContext::bound_direct(
        "pi:shared-consumer",
        Some(sr_b.clone()),
        None,
        Policy::WakeIfOpen,
    )
    .unwrap();

    let a_ok = timers::schedule(
        &paths,
        &bound_a,
        &sample_timer_input(
            "bound-a-1",
            "pi:shared-consumer",
            Some(sr_a.clone()),
            ScheduleSpec::Relative { delay_seconds: 120 },
            Policy::WakeIfOpen,
        ),
        t0,
    )
    .unwrap();
    assert_eq!(a_ok.resume_grant_id, None);

    // Foreign session_ref fails with session_mismatch.
    assert_eq!(
        timers::schedule(
            &paths,
            &bound_a,
            &sample_timer_input(
                "bound-a-foreign",
                "pi:shared-consumer",
                Some(sr_b.clone()),
                ScheduleSpec::Relative { delay_seconds: 120 },
                Policy::WakeIfOpen,
            ),
            t0,
        )
        .unwrap_err()
        .code,
        ErrorCode::SessionMismatch
    );

    // resume_if_closed without allow_resume_grants fails with resume_unauthorized.
    assert_eq!(
        timers::schedule(
            &paths,
            &bound_a,
            &sample_timer_input(
                "bound-a-resume-denied",
                "pi:shared-consumer",
                Some(sr_a.clone()),
                ScheduleSpec::Relative { delay_seconds: 120 },
                Policy::ResumeIfClosed,
            ),
            t0,
        )
        .unwrap_err()
        .code,
        ErrorCode::ResumeUnauthorized
    );

    // Bound caller WITH allow_resume_grants: true via local ProfileConfig can mint a bounded grant
    // for its own session only (requires policy_ceiling: wake_if_open).
    let mut cfg = ProfileConfig::default();
    cfg.bound_callers.insert(
        "pi-a-resume".into(),
        BoundCallerConfig {
            consumer_id: "pi:shared-consumer".into(),
            producer_namespace: None,
            policy_ceiling: Policy::WakeIfOpen,
            session_ref: Some(sr_a.clone()),
            allow_resume_grants: true,
        },
    );
    cfg.validate().unwrap();
    let bound_a_resume = CallerContext::from_bound_caller_config(&cfg, "pi-a-resume").unwrap();
    let granted = timers::schedule(
        &paths,
        &bound_a_resume,
        &sample_timer_input(
            "bound-a-resume-ok",
            "pi:shared-consumer",
            Some(sr_a.clone()),
            ScheduleSpec::Relative { delay_seconds: 300 },
            Policy::ResumeIfClosed,
        ),
        t0,
    )
    .unwrap();
    assert!(
        granted
            .resume_grant_id
            .as_deref()
            .unwrap()
            .starts_with("rg_")
    );

    // Peer session B on the same consumer cannot see or cancel session A's pinned timers.
    let list_b = timers::list(&paths, &bound_b, &TimerListQuery::default()).unwrap();
    assert_eq!(list_b.timers.unwrap().len(), 0);
    assert_eq!(
        timers::show(&paths, &bound_b, &a_ok.timer_id, None)
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        timers::cancel(
            &paths,
            &bound_b,
            &a_ok.store_incarnation_id,
            &a_ok.timer_id,
            t0 + Duration::seconds(10),
        )
        .unwrap_err()
        .code,
        ErrorCode::NotFound
    );

    // Session A can see its own timers and cancel them.
    let list_a = timers::list(&paths, &bound_a, &TimerListQuery::default()).unwrap();
    assert_eq!(list_a.timers.unwrap().len(), 2);
}

#[test]
fn clock_jumps_inclusive_boundaries_late_downgrade_and_expiry() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("op")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    // 1. Exact fire_at boundary + backward clock jump before & after fire.
    let t_exact = timers::schedule(
        &paths,
        &op,
        &sample_timer_input(
            "exact-1",
            "inbox:exact",
            None,
            ScheduleSpec::Relative { delay_seconds: 60 },
            Policy::WakeIfOpen,
        ),
        t0,
    )
    .unwrap();
    let fire_at = ts(&t_exact.fire_at);

    // Backward jump before fire_at -> nothing fires.
    let tick_back = scheduler::tick_due_timers(&paths, t0 - Duration::hours(2)).unwrap();
    assert!(tick_back.fired.is_empty());

    // 1ms before fire_at -> still not due.
    let tick_before =
        scheduler::tick_due_timers(&paths, fire_at - Duration::milliseconds(1)).unwrap();
    assert!(tick_before.fired.is_empty());

    // Exactly at fire_at -> fires once with requested policy.
    let tick_at = scheduler::tick_due_timers(&paths, fire_at).unwrap();
    assert_eq!(tick_at.fired.len(), 1);
    assert_eq!(tick_at.fired[0].effective_policy, Policy::WakeIfOpen);
    assert_eq!(tick_at.fired[0].downgrade_reason, None);

    // Backward jump after fire, then forward jump again -> never re-fires!
    assert!(
        scheduler::tick_due_timers(&paths, t0)
            .unwrap()
            .fired
            .is_empty()
    );
    assert!(
        scheduler::tick_due_timers(&paths, fire_at + Duration::hours(1))
            .unwrap()
            .fired
            .is_empty()
    );

    // 2. Exact grace_until boundary (now == grace_until -> still within grace).
    let sr = sample_session("sess-grace");
    let t_grace_edge = timers::schedule(
        &paths,
        &op,
        &ScheduleTimerInput {
            grace_seconds: 900,
            expire_spec: ExpireSpec::RelativeSeconds(3600),
            ..sample_timer_input(
                "grace-edge",
                "pi:grace",
                Some(sr.clone()),
                ScheduleSpec::Relative { delay_seconds: 60 },
                Policy::ResumeIfClosed,
            )
        },
        t0,
    )
    .unwrap();
    let grace_until = ts(&t_grace_edge.grace_until);
    let tick_grace = scheduler::tick_due_timers(&paths, grace_until).unwrap();
    assert_eq!(tick_grace.fired.len(), 1);
    assert_eq!(tick_grace.fired[0].effective_policy, Policy::ResumeIfClosed);
    assert_eq!(tick_grace.fired[0].downgrade_reason, None);
    let d_grace = timers::show(&paths, &op, &t_grace_edge.timer_id, None)
        .unwrap()
        .timer
        .unwrap();
    assert_eq!(d_grace.resume_grant_state, Some(ResumeGrantState::Active));

    // 3. 1ms past grace_until -> downgraded to notify + grant revoked.
    let t_late = timers::schedule(
        &paths,
        &op,
        &ScheduleTimerInput {
            grace_seconds: 900,
            expire_spec: ExpireSpec::RelativeSeconds(3600),
            ..sample_timer_input(
                "late-1ms",
                "pi:late",
                Some(sr.clone()),
                ScheduleSpec::Relative { delay_seconds: 60 },
                Policy::ResumeIfClosed,
            )
        },
        t0,
    )
    .unwrap();
    let tick_late =
        scheduler::tick_due_timers(&paths, ts(&t_late.grace_until) + Duration::milliseconds(1))
            .unwrap();
    assert_eq!(tick_late.fired.len(), 1);
    assert_eq!(tick_late.fired[0].effective_policy, Policy::Notify);
    assert_eq!(
        tick_late.fired[0].downgrade_reason.as_deref(),
        Some("late_beyond_grace")
    );
    let d_late = timers::show(&paths, &op, &t_late.timer_id, None)
        .unwrap()
        .timer
        .unwrap();
    assert_eq!(d_late.resume_grant_state, Some(ResumeGrantState::Revoked));

    // 4. allow_late_open_wake: true downgrades resume_if_closed -> wake_if_open (never resumes closed)
    //    and revokes resume_grant_id.
    let t_late_open = timers::schedule(
        &paths,
        &op,
        &ScheduleTimerInput {
            grace_seconds: 60,
            allow_late_open_wake: true,
            ..sample_timer_input(
                "late-open-wake",
                "pi:late-open",
                Some(sr.clone()),
                ScheduleSpec::Relative { delay_seconds: 60 },
                Policy::ResumeIfClosed,
            )
        },
        t0,
    )
    .unwrap();
    let tick_late_open =
        scheduler::tick_due_timers(&paths, ts(&t_late_open.grace_until) + Duration::seconds(5))
            .unwrap();
    assert_eq!(tick_late_open.fired.len(), 1);
    assert_eq!(tick_late_open.fired[0].effective_policy, Policy::WakeIfOpen);
    assert_eq!(
        tick_late_open.fired[0].downgrade_reason.as_deref(),
        Some("late_beyond_grace")
    );
    assert_eq!(
        timers::show(&paths, &op, &t_late_open.timer_id, None)
            .unwrap()
            .timer
            .unwrap()
            .resume_grant_state,
        Some(ResumeGrantState::Revoked)
    );

    // 5. Exact expires_at boundary (now == expires_at still fires late; now == expires_at + 1ms expires with 0 deliveries).
    let t_exp_at = timers::schedule(
        &paths,
        &op,
        &ScheduleTimerInput {
            grace_seconds: 60,
            expire_spec: ExpireSpec::RelativeSeconds(120),
            ..sample_timer_input(
                "exp-exact",
                "pi:exp-exact",
                Some(sr.clone()),
                ScheduleSpec::Relative { delay_seconds: 60 },
                Policy::ResumeIfClosed,
            )
        },
        t0,
    )
    .unwrap();
    let exp_at = ts(t_exp_at.expires_at.as_deref().unwrap());
    let tick_exp_eq = scheduler::tick_due_timers(&paths, exp_at).unwrap();
    assert_eq!(tick_exp_eq.fired.len(), 1);
    assert_eq!(tick_exp_eq.expired.len(), 0);

    let t_exp_over = timers::schedule(
        &paths,
        &op,
        &ScheduleTimerInput {
            grace_seconds: 60,
            expire_spec: ExpireSpec::RelativeSeconds(120),
            ..sample_timer_input(
                "exp-over",
                "pi:exp-over",
                Some(sr),
                ScheduleSpec::Relative { delay_seconds: 60 },
                Policy::ResumeIfClosed,
            )
        },
        t0,
    )
    .unwrap();
    let exp_over = ts(t_exp_over.expires_at.as_deref().unwrap());
    let tick_exp_gt =
        scheduler::tick_due_timers(&paths, exp_over + Duration::milliseconds(1)).unwrap();
    assert_eq!(tick_exp_gt.fired.len(), 0);
    assert_eq!(tick_exp_gt.expired.len(), 1);
    assert_eq!(tick_exp_gt.expired[0].timer_id, t_exp_over.timer_id);
    let d_exp = timers::show(&paths, &op, &t_exp_over.timer_id, None)
        .unwrap()
        .timer
        .unwrap();
    assert_eq!(d_exp.state, TimerState::Expired);
    assert_eq!(d_exp.delivery_id, None);
    assert_eq!(d_exp.resume_grant_state, Some(ResumeGrantState::Revoked));
    let inbox_exp = store::inbox(&paths, &op, &InboxQuery::new("pi:exp-over")).unwrap();
    assert!(inbox_exp.deliveries.unwrap().is_empty());

    // 6. expires_at: null never expires even 30 days late (fires downgraded).
    let t_no_exp = timers::schedule(
        &paths,
        &op,
        &sample_timer_input(
            "no-exp",
            "inbox:no-exp",
            None,
            ScheduleSpec::Relative { delay_seconds: 60 },
            Policy::WakeIfOpen,
        ),
        t0,
    )
    .unwrap();
    let tick_30d = scheduler::tick_due_timers(&paths, t0 + Duration::days(30)).unwrap();
    assert_eq!(tick_30d.fired.len(), 1);
    assert_eq!(tick_30d.fired[0].timer_id, t_no_exp.timer_id);
    assert_eq!(tick_30d.fired[0].effective_policy, Policy::Notify);
    assert_eq!(
        tick_30d.fired[0].downgrade_reason.as_deref(),
        Some("late_beyond_grace")
    );
}

#[test]
fn simultaneous_deadlines_cancel_before_fire_and_cancel_vs_fire_races() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("op")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    // 1. Simultaneous deadlines (3 timers at exact same fire_at).
    let mut ids = Vec::new();
    for i in 0..3 {
        let r = timers::schedule(
            &paths,
            &op,
            &sample_timer_input(
                &format!("simul-{}", i),
                "inbox:simul",
                None,
                ScheduleSpec::Absolute {
                    fire_at: "2026-12-15T19:00:00Z".into(),
                },
                Policy::InboxOnly,
            ),
            t0,
        )
        .unwrap();
        ids.push(r.timer_id);
    }
    let tick = scheduler::tick_due_timers(&paths, ts("2026-12-15T19:00:00Z")).unwrap();
    assert_eq!(tick.fired.len(), 3);
    assert_eq!(
        store::inbox(&paths, &op, &InboxQuery::new("inbox:simul"))
            .unwrap()
            .deliveries
            .unwrap()
            .len(),
        3
    );

    // 2. Cancel before dispatch + wrong store_incarnation_id guard.
    let t_cancel = timers::schedule(
        &paths,
        &op,
        &sample_timer_input(
            "cancel-before",
            "inbox:cancel",
            Some(sample_session("sess-c")),
            ScheduleSpec::Relative { delay_seconds: 300 },
            Policy::ResumeIfClosed,
        ),
        t0,
    )
    .unwrap();
    assert_eq!(
        timers::cancel(
            &paths,
            &op,
            "store_wrong_incarnation",
            &t_cancel.timer_id,
            t0 + Duration::seconds(10),
        )
        .unwrap_err()
        .code,
        ErrorCode::StoreIdentityMismatch
    );
    let canceled = timers::cancel(
        &paths,
        &op,
        &t_cancel.store_incarnation_id,
        &t_cancel.timer_id,
        t0 + Duration::seconds(10),
    )
    .unwrap();
    assert_eq!(canceled.state, TimerState::Canceled);
    let d_can = timers::show(&paths, &op, &t_cancel.timer_id, None)
        .unwrap()
        .timer
        .unwrap();
    assert_eq!(d_can.resume_grant_state, Some(ResumeGrantState::Revoked));
    // Re-canceling returns timer_already_settled.
    let recancel = timers::cancel(
        &paths,
        &op,
        &t_cancel.store_incarnation_id,
        &t_cancel.timer_id,
        t0 + Duration::seconds(15),
    )
    .unwrap_err();
    assert_eq!(recancel.code, ErrorCode::TimerAlreadySettled);
    // Tick past fire_at emits zero deliveries.
    let tick_after_cancel =
        scheduler::tick_due_timers(&paths, t0 + Duration::seconds(400)).unwrap();
    assert!(tick_after_cancel.fired.is_empty());
    assert!(
        store::inbox(&paths, &op, &InboxQuery::new("inbox:cancel"))
            .unwrap()
            .deliveries
            .unwrap()
            .is_empty()
    );

    // 3. Deterministic cancel-wins race during dispatch (via before_settle hook).
    let t_race_c = timers::schedule(
        &paths,
        &op,
        &sample_timer_input(
            "race-cancel-wins",
            "inbox:race-c",
            None,
            ScheduleSpec::Relative { delay_seconds: 60 },
            Policy::WakeIfOpen,
        ),
        t0,
    )
    .unwrap();
    let tick_race_c = scheduler::tick_due_timers_with_before_settle_hook(
        &paths,
        t0 + Duration::seconds(60),
        |tid| {
            assert_eq!(tid, t_race_c.timer_id);
            timers::cancel(
                &paths,
                &op,
                &t_race_c.store_incarnation_id,
                tid,
                t0 + Duration::seconds(60),
            )?;
            Ok(())
        },
    )
    .unwrap();
    assert!(tick_race_c.fired.is_empty());
    assert!(
        store::inbox(&paths, &op, &InboxQuery::new("inbox:race-c"))
            .unwrap()
            .deliveries
            .unwrap()
            .is_empty()
    );

    // 4. Fire-wins race -> cancel receives timer_already_settled with exact delivery_id.
    let t_race_f = timers::schedule(
        &paths,
        &op,
        &sample_timer_input(
            "race-fire-wins",
            "inbox:race-f",
            None,
            ScheduleSpec::Relative { delay_seconds: 60 },
            Policy::WakeIfOpen,
        ),
        t0,
    )
    .unwrap();
    let tick_race_f = scheduler::tick_due_timers(&paths, t0 + Duration::seconds(60)).unwrap();
    assert_eq!(tick_race_f.fired.len(), 1);
    let fired_delivery_id = tick_race_f.fired[0].delivery_id;
    let cancel_late = timers::cancel(
        &paths,
        &op,
        &t_race_f.store_incarnation_id,
        &t_race_f.timer_id,
        t0 + Duration::seconds(60),
    )
    .unwrap_err();
    assert_eq!(cancel_late.code, ErrorCode::TimerAlreadySettled);
    let details = cancel_late.details.unwrap();
    assert_eq!(details["state"], "fired");
    assert_eq!(details["delivery_id"], fired_delivery_id);

    // 5. Real multi-threaded cancel vs fire race: exactly one wins, invariants hold.
    for i in 0..8 {
        let t_mt = timers::schedule(
            &paths,
            &op,
            &sample_timer_input(
                &format!("mt-race-{}", i),
                &format!("inbox:mt-{}", i),
                None,
                ScheduleSpec::Relative { delay_seconds: 60 },
                Policy::WakeIfOpen,
            ),
            t0,
        )
        .unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let p1 = paths.clone();
        let p2 = paths.clone();
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);
        let inc = t_mt.store_incarnation_id.clone();
        let tid = t_mt.timer_id.clone();
        let op2 = op.clone();

        let h_fire = thread::spawn(move || {
            b1.wait();
            scheduler::tick_due_timers(&p1, t0 + Duration::seconds(60)).unwrap()
        });
        let h_cancel = thread::spawn(move || {
            b2.wait();
            timers::cancel(&p2, &op2, &inc, &tid, t0 + Duration::seconds(60))
        });

        let fire_res = h_fire.join().unwrap();
        let cancel_res = h_cancel.join().unwrap();
        let deliveries = store::inbox(&paths, &op, &InboxQuery::new(format!("inbox:mt-{}", i)))
            .unwrap()
            .deliveries
            .unwrap();
        match cancel_res {
            Ok(_) => {
                assert!(fire_res.fired.is_empty());
                assert!(deliveries.is_empty());
            }
            Err(e) => {
                assert_eq!(e.code, ErrorCode::TimerAlreadySettled);
                assert_eq!(fire_res.fired.len(), 1);
                assert_eq!(deliveries.len(), 1);
                assert_eq!(
                    e.details.unwrap()["delivery_id"].as_u64(),
                    Some(deliveries[0].delivery_id)
                );
            }
        }
    }
}

#[test]
fn two_scheduler_contenders_lock_exclusion_and_concurrent_tick_once_only() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("op")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    // 1. Two concurrent tick_due_timers contenders -> exactly 1 delivery, 0 duplicates.
    let sched = timers::schedule(
        &paths,
        &op,
        &sample_timer_input(
            "contend-tick",
            "inbox:contend",
            None,
            ScheduleSpec::Relative { delay_seconds: 60 },
            Policy::WakeIfOpen,
        ),
        t0,
    )
    .unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let p = paths.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            scheduler::tick_due_timers(&p, t0 + Duration::seconds(60)).unwrap()
        }));
    }
    let r1 = handles.remove(0).join().unwrap();
    let r2 = handles.remove(0).join().unwrap();
    assert_eq!(r1.fired.len() + r2.fired.len(), 1);
    let deliveries = store::inbox(&paths, &op, &InboxQuery::new("inbox:contend"))
        .unwrap()
        .deliveries
        .unwrap();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(
        deliveries[0].occurrence_id.as_deref(),
        Some(sched.occurrence_id.as_str())
    );

    // 2. Exclusive scheduler.lock blocks a second scheduler contender with lease_held_by_other.
    let lock_guard = paths.try_acquire_scheduler_lock().unwrap().unwrap();
    let err = scheduler::run_foreground(
        &paths,
        RunOptions {
            poll_interval_ms: 50,
            max_runtime_ms: Some(100),
        },
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::LeaseHeldByOther);
    drop(lock_guard);
}

#[test]
fn schema_v1_to_v2_migration_preserves_incarnation_and_deliveries_and_restore_revokes_grants() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "legacy").unwrap();
    let op = CallerContext::local_operator(Some("op")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    // Construct a genuine schema v1 SQLite store (no timers or resume_grants tables).
    paths.ensure_private_dirs().unwrap();
    {
        let conn = Connection::open(&paths.db_path).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.execute_batch(
            r#"
CREATE TABLE store_meta (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    schema_version INTEGER NOT NULL,
    store_incarnation_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    dedupe_retained_since TEXT NOT NULL
);
CREATE TABLE sequences (
    name TEXT PRIMARY KEY,
    last_value INTEGER NOT NULL
);
CREATE TABLE deliveries (
    delivery_id INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    consumer_id TEXT NOT NULL,
    producer_namespace TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    canonical_sha256 TEXT NOT NULL,
    requested_policy TEXT NOT NULL,
    effective_policy TEXT NOT NULL,
    quarantine_reason TEXT NULL,
    downgrade_reason TEXT NULL,
    target_kind TEXT NOT NULL,
    pinned_harness TEXT NULL,
    pinned_host_profile TEXT NULL,
    pinned_session_id TEXT NULL,
    occurrence_id TEXT NULL,
    wake_status TEXT NOT NULL,
    kind TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    occurred_at_unix_ms INTEGER NOT NULL,
    subject_ref TEXT NOT NULL,
    summary TEXT NOT NULL,
    details_json TEXT NOT NULL,
    accepted_at TEXT NOT NULL,
    accepted_at_unix_ms INTEGER NOT NULL,
    acked_at TEXT NULL,
    UNIQUE (producer_namespace, idempotency_key, consumer_id)
);
CREATE TABLE dedupe_receipts (
    producer_namespace TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    consumer_id TEXT NOT NULL,
    canonical_sha256 TEXT NOT NULL,
    delivery_id INTEGER NOT NULL,
    event_id TEXT NOT NULL,
    requested_policy TEXT NOT NULL,
    effective_policy TEXT NOT NULL,
    quarantine_reason TEXT NULL,
    occurred_at_unix_ms INTEGER NOT NULL,
    accepted_at TEXT NOT NULL,
    accepted_at_unix_ms INTEGER NOT NULL,
    PRIMARY KEY (producer_namespace, idempotency_key, consumer_id)
);
CREATE TABLE consumer_cursors (
    consumer_id TEXT PRIMARY KEY,
    high_water_delivery_id INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
INSERT INTO store_meta VALUES (
    1, 1, 'store_v1_preserved_incarnation',
    '2026-12-15T18:00:00Z', '2026-11-15T18:00:00Z'
);
INSERT INTO sequences VALUES ('delivery_id', 1);
INSERT INTO consumer_cursors VALUES ('inbox:legacy', 1, '2026-12-15T18:00:00Z');
INSERT INTO deliveries VALUES (
    1, 'evt_legacy_1', 'inbox:legacy', 'local-operator',
    'legacy-ev-1', '0000000000000000000000000000000000000000000000000000000000000000',
    'inbox_only', 'inbox_only', NULL, NULL,
    'consumer', NULL, NULL, NULL, NULL, 'not_eligible',
    'notice', '2026-12-15T18:00:00Z', 1765821600000,
    's1', 'from v1', '{}', '2026-12-15T18:00:00Z', 1765821600000, NULL
);
PRAGMA user_version = 1;
"#,
        )
        .unwrap();
    }

    // Read-only commands MUST NOT migrate v1 -> v2!
    let list_v1 = timers::list(&paths, &op, &TimerListQuery::default()).unwrap();
    assert_eq!(list_v1.timers.unwrap().len(), 0);
    let snap_v1 = store::snapshot(&paths, &op, "inbox:legacy", None).unwrap();
    assert_eq!(snap_v1.unread_count, Some(1));
    assert_eq!(snap_v1.active_timers, Some(0));
    let st_v1 = store::status(&paths, &op).unwrap();
    assert_eq!(st_v1.schema_version, Some(Some(1)));
    assert_eq!(
        st_v1
            .store_incarnation_id
            .as_ref()
            .and_then(|o| o.as_deref()),
        Some("store_v1_preserved_incarnation")
    );

    // Scheduling a timer triggers automatic v1 -> v2 migration preserving incarnation & deliveries.
    let sched = timers::schedule(
        &paths,
        &op,
        &sample_timer_input(
            "first-v2-timer",
            "inbox:legacy",
            Some(sample_session("sess-v2")),
            ScheduleSpec::Relative { delay_seconds: 120 },
            Policy::ResumeIfClosed,
        ),
        t0,
    )
    .unwrap();
    assert_eq!(sched.store_incarnation_id, "store_v1_preserved_incarnation");
    let st_v2 = store::status(&paths, &op).unwrap();
    assert_eq!(st_v2.schema_version, Some(Some(SCHEMA_VERSION)));
    assert_eq!(st_v2.active_timers, Some(1));
    assert_eq!(
        store::inbox(&paths, &op, &InboxQuery::new("inbox:legacy"))
            .unwrap()
            .deliveries
            .unwrap()
            .len(),
        1
    );

    // Backup & restore rotates store_incarnation_id and revokes active resume_grants.
    let backup_path = tmp.path().join("legacy-backup.sqlite");
    store::backup_store(&paths, &backup_path).unwrap();
    let restored = store::restore_store(&paths, &backup_path).unwrap();
    assert_ne!(
        restored.store_incarnation_id,
        "store_v1_preserved_incarnation"
    );
    let detail_after_restore = timers::show(&paths, &op, &sched.timer_id, None)
        .unwrap()
        .timer
        .unwrap();
    assert_eq!(
        detail_after_restore.resume_grant_state,
        Some(ResumeGrantState::Revoked)
    );
}

#[test]
fn cli_e2e_durable_reminder_survives_exit_restart_recovery_and_cancel() {
    let tmp = TempDir::new().unwrap();
    let state_dir = tmp.path();
    let profile = "e2e-timers";

    // 1. Start resident scheduler in background.
    let (ok, started) = run_cli_json(
        state_dir,
        profile,
        &["scheduler", "start", "--poll-interval-ms", "50"],
    );
    assert!(ok, "scheduler start failed: {}", started);
    assert_eq!(started["daemon_phase"], "ready");
    let pid1 = started["pid"].as_u64().unwrap() as u32;

    // Starting a second scheduler must fail with lease_held_by_other.
    let (ok_dup, dup_err) = run_cli_json(state_dir, profile, &["scheduler", "start"]);
    assert!(!ok_dup);
    assert_eq!(dup_err["error"]["code"], "lease_held_by_other");

    // 2. Schedule a 1-second reminder and let the scheduling CLI exit.
    let (ok, sched1) = run_cli_json(
        state_dir,
        profile,
        &[
            "timers",
            "schedule",
            "--consumer",
            "inbox:e2e",
            "--in",
            "1s",
            "--subject-ref",
            "deploy:e2e-1",
            "--summary",
            "Check deployment after 1s",
        ],
    );
    assert!(ok, "timers schedule failed: {}", sched1);
    let tmr1 = sched1["timer_id"].as_str().unwrap().to_string();
    let inc = sched1["store_incarnation_id"].as_str().unwrap().to_string();

    // Immediately after CLI exits, reminder is listed in timers list.
    let (ok, listed) = run_cli_json(state_dir, profile, &["timers", "list"]);
    assert!(ok, "timers list failed: {}", listed);
    assert!(
        listed["timers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["timer_id"] == tmr1)
    );

    // 3. Wait (with no agent running) for the scheduler to fire tmr1 into the local inbox.
    let wait_deadline = Instant::now() + StdDuration::from_secs(6);
    let mut fired_deliveries = Vec::new();
    while Instant::now() < wait_deadline {
        let (ok, inbox) = run_cli_json(
            state_dir,
            profile,
            &["events", "inbox", "--consumer", "inbox:e2e"],
        );
        assert!(ok);
        let list = inbox["deliveries"].as_array().unwrap();
        if !list.is_empty() {
            fired_deliveries = list.clone();
            break;
        }
        thread::sleep(StdDuration::from_millis(50));
    }
    assert_eq!(fired_deliveries.len(), 1, "expected exactly 1 fired event");
    assert_eq!(
        fired_deliveries[0]["producer_namespace"],
        "agent-wake:scheduler"
    );
    assert_eq!(fired_deliveries[0]["subject_ref"], "deploy:e2e-1");

    // Rerunning scheduler tick must not duplicate the delivery.
    let (ok, tick_rerun) = run_cli_json(state_dir, profile, &["scheduler", "tick"]);
    assert!(ok);
    assert!(tick_rerun["fired"].as_array().unwrap().is_empty());
    let (_, inbox_after_rerun) = run_cli_json(
        state_dir,
        profile,
        &["events", "inbox", "--consumer", "inbox:e2e"],
    );
    assert_eq!(inbox_after_rerun["deliveries"].as_array().unwrap().len(), 1);

    // 4. Simulate SIGKILL crash of the scheduler, verify status reports offline, schedule a 1s
    //    reminder while offline, wait until past due, then restart scheduler and verify recovery.
    #[cfg(unix)]
    unsafe {
        libc::kill(pid1 as libc::pid_t, libc::SIGKILL);
    }
    let paths = ProfilePaths::resolve(Some(state_dir), profile).unwrap();
    let kill_deadline = Instant::now() + StdDuration::from_secs(3);
    while paths.is_scheduler_lock_held().unwrap() && Instant::now() < kill_deadline {
        thread::sleep(StdDuration::from_millis(20));
    }
    let (ok, crashed_status) = run_cli_json(state_dir, profile, &["scheduler", "status"]);
    assert!(ok);
    assert_eq!(crashed_status["lock_held"], false);
    assert_eq!(crashed_status["daemon_phase"], "offline");

    let (ok, sched2) = run_cli_json(
        state_dir,
        profile,
        &[
            "timers",
            "schedule",
            "--consumer",
            "inbox:e2e",
            "--in",
            "1s",
            "--subject-ref",
            "deploy:e2e-recovery",
            "--summary",
            "Recover after scheduler restart",
        ],
    );
    assert!(ok, "schedule while offline failed: {}", sched2);
    thread::sleep(StdDuration::from_millis(1200));

    // Restart scheduler -> startup recovery fires sched2 immediately without duplicating sched1.
    let (ok, restarted) = run_cli_json(
        state_dir,
        profile,
        &["scheduler", "start", "--poll-interval-ms", "50"],
    );
    assert!(ok, "scheduler restart failed: {}", restarted);

    let rec_deadline = Instant::now() + StdDuration::from_secs(5);
    let mut rec_count = 0usize;
    while Instant::now() < rec_deadline {
        let (_, inbox) = run_cli_json(
            state_dir,
            profile,
            &["events", "inbox", "--consumer", "inbox:e2e"],
        );
        rec_count = inbox["deliveries"].as_array().unwrap().len();
        if rec_count == 2 {
            break;
        }
        thread::sleep(StdDuration::from_millis(50));
    }
    assert_eq!(
        rec_count, 2,
        "expected recovery to emit exactly 1 new event (total 2)"
    );

    // 5. Schedule a 2s reminder, cancel it immediately, wait past due, confirm it never fires.
    let (ok, sched3) = run_cli_json(
        state_dir,
        profile,
        &[
            "timers",
            "schedule",
            "--consumer",
            "inbox:e2e",
            "--in",
            "2s",
            "--subject-ref",
            "deploy:e2e-canceled",
            "--summary",
            "Should never fire",
        ],
    );
    assert!(ok);
    let tmr3 = sched3["timer_id"].as_str().unwrap();

    let (ok, canceled3) = run_cli_json(
        state_dir,
        profile,
        &[
            "timers",
            "cancel",
            "--expected-store-incarnation",
            &inc,
            tmr3,
        ],
    );
    assert!(ok, "timers cancel failed: {}", canceled3);
    assert_eq!(canceled3["state"], "canceled");

    thread::sleep(StdDuration::from_millis(2300));
    let (_, inbox_final) = run_cli_json(
        state_dir,
        profile,
        &["events", "inbox", "--consumer", "inbox:e2e"],
    );
    assert_eq!(inbox_final["deliveries"].as_array().unwrap().len(), 2);

    // 6. Cleanly stop background scheduler.
    let (ok, stopped) = run_cli_json(state_dir, profile, &["scheduler", "stop"]);
    assert!(ok, "scheduler stop failed: {}", stopped);
    assert_eq!(stopped["stopped"], true);
    assert_eq!(stopped["daemon_phase"], "offline");

    // Verify scheduler.log stays private 0o600 if created.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if paths.scheduler_log_path.exists() {
            let mode = fs::metadata(&paths.scheduler_log_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
    }
}

#[test]
fn review_fixes_codex_idempotency_millisecond_precision_and_year_bounds() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("tester")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    // Codex #1: relative timer + absolute expires_at retried after wall clock advances past
    // (expires_at - delay - grace) must still return duplicate: true with original receipt.
    let input = ScheduleTimerInput {
        grace_seconds: 600,
        expire_spec: ExpireSpec::Absolute("2026-12-15T18:20:00Z".into()),
        ..sample_timer_input(
            "codex-rel-abs-exp",
            "inbox:codex",
            None,
            ScheduleSpec::Relative { delay_seconds: 300 },
            Policy::WakeIfOpen,
        )
    };
    let r1 = timers::schedule(&paths, &op, &input, t0).unwrap();
    assert!(!r1.duplicate);
    assert_eq!(r1.fire_at, "2026-12-15T18:05:00Z");
    assert_eq!(r1.grace_until, "2026-12-15T18:15:00Z");
    assert_eq!(r1.expires_at.as_deref(), Some("2026-12-15T18:20:00Z"));
    // Advance 10 minutes so recomputed grace_until would be 18:25 > 18:20 expires_at!
    let r2 = timers::schedule(&paths, &op, &input, t0 + Duration::minutes(10)).unwrap();
    assert!(r2.duplicate);
    assert_eq!(r2.timer_id, r1.timer_id);
    assert_eq!(r2.fire_at, r1.fire_at);
    assert_eq!(r2.grace_until, r1.grace_until);

    // Codex #2: fractional millisecond deadlines preserve millisecond precision in storage & output.
    let frac = ScheduleTimerInput {
        grace_seconds: 10,
        expire_spec: ExpireSpec::Absolute("2026-12-15T18:01:30.250Z".into()),
        ..sample_timer_input(
            "codex-ms",
            "inbox:codex-ms",
            None,
            ScheduleSpec::Absolute {
                fire_at: "2026-12-15T18:01:00.750Z".into(),
            },
            Policy::InboxOnly,
        )
    };
    let ms_rec = timers::schedule(&paths, &op, &frac, t0).unwrap();
    assert_eq!(ms_rec.fire_at, "2026-12-15T18:01:00.750Z");
    assert_eq!(ms_rec.grace_until, "2026-12-15T18:01:10.750Z");
    assert_eq!(
        ms_rec.expires_at.as_deref(),
        Some("2026-12-15T18:01:30.250Z")
    );
    // Does not fire at .749Z, fires at .750Z.
    assert!(
        scheduler::tick_due_timers(&paths, ts("2026-12-15T18:01:00.749Z"))
            .unwrap()
            .fired
            .is_empty()
    );
    assert_eq!(
        scheduler::tick_due_timers(&paths, ts("2026-12-15T18:01:00.750Z"))
            .unwrap()
            .fired
            .len(),
        1
    );

    // Opus #12 + #17: reject RFC 3339 year > 9999 overflow on grace_until and leap-second :60.
    let y9999 = ScheduleTimerInput {
        grace_seconds: 900,
        ..sample_timer_input(
            "y9999",
            "inbox:codex",
            None,
            ScheduleSpec::Absolute {
                fire_at: "9999-12-31T23:59:59Z".into(),
            },
            Policy::InboxOnly,
        )
    };
    assert_eq!(
        timers::schedule(&paths, &op, &y9999, t0).unwrap_err().code,
        ErrorCode::InvalidDeadline
    );
    let leap = sample_timer_input(
        "leap-sec",
        "inbox:codex",
        None,
        ScheduleSpec::Absolute {
            fire_at: "2026-12-31T23:59:60Z".into(),
        },
        Policy::InboxOnly,
    );
    assert_eq!(
        timers::schedule(&paths, &op, &leap, t0).unwrap_err().code,
        ErrorCode::InvalidDeadline
    );

    // Opus #20: nested forbidden command field inside details object / array rejected.
    for raw in [
        r#"{"protocol_version":1,"op":"timers.schedule","wake_profile":"default","request_id":"nested-1","consumer_id":"inbox:ops","schedule_spec":{"kind":"relative","delay_seconds":60},"policy":"inbox_only","payload":{"kind":"reminder","subject_ref":"s","summary":"hi","details":{"nested":{"command":"ls"}}}}"#,
        r#"{"protocol_version":1,"op":"timers.schedule","wake_profile":"default","request_id":"nested-2","consumer_id":"inbox:ops","schedule_spec":{"kind":"relative","delay_seconds":60},"policy":"inbox_only","payload":{"kind":"reminder","subject_ref":"s","summary":"hi","details":{"items":[{"script":"echo hi"}]}}}"#,
    ] {
        let (resp, ok) = wire::dispatch_cli_direct_bytes(raw.as_bytes(), &paths, &op, t0);
        assert!(!ok, "expected rejection for {}", raw);
        assert_eq!(resp["error"]["code"], "invalid_payload");
    }
}

#[test]
fn review_fixes_wire_auto_pin_policy_ceiling_cancel_scoping_and_paging() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("op")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    let sr_a = sample_session("sess-a");
    let sr_b = sample_session("sess-b");
    let bound_a = CallerContext::bound_direct(
        "pi:shared",
        Some(sr_a.clone()),
        Some("agent-a"),
        Policy::WakeIfOpen,
    )
    .unwrap();
    let bound_b =
        CallerContext::bound_direct("pi:shared", Some(sr_b), Some("agent-b"), Policy::WakeIfOpen)
            .unwrap();

    // Opus #2: wire timers.schedule omitting pinned_session_ref auto-pins for session-bound caller.
    let raw_auto = r#"{"protocol_version":1,"op":"timers.schedule","wake_profile":"default","request_id":"wire-autopin","consumer_id":"pi:shared","schedule_spec":{"kind":"relative","delay_seconds":60},"policy":"wake_if_open","payload":{"kind":"reminder","subject_ref":"s","summary":"auto-pinned"}}"#;
    let (resp_auto, ok) =
        wire::dispatch_cli_direct_bytes(raw_auto.as_bytes(), &paths, &bound_a, t0);
    assert!(ok, "auto-pin failed: {}", resp_auto);
    assert_eq!(resp_auto["pinned_session_ref"]["session_id"], "sess-a");

    // Explicit "pinned_session_ref": null opts out to consumer-wide timer.
    let raw_null = r#"{"protocol_version":1,"op":"timers.schedule","wake_profile":"default","request_id":"wire-consumer-wide","consumer_id":"pi:shared","pinned_session_ref":null,"schedule_spec":{"kind":"relative","delay_seconds":60},"policy":"wake_if_open","payload":{"kind":"reminder","subject_ref":"s","summary":"consumer-wide"}}"#;
    let (resp_null, ok) =
        wire::dispatch_cli_direct_bytes(raw_null.as_bytes(), &paths, &bound_a, t0);
    assert!(ok, "explicit null opt-out failed: {}", resp_null);
    assert!(resp_null["pinned_session_ref"].is_null());
    let wide_tid = resp_null["timer_id"].as_str().unwrap().to_string();
    let inc = resp_null["store_incarnation_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Opus #14: another bound session cannot cancel bound_a's consumer-wide timer, nor an
    // operator-scheduled consumer-wide timer on the same consumer.
    assert_eq!(
        timers::cancel(&paths, &bound_b, &inc, &wide_tid, t0 + Duration::seconds(5))
            .unwrap_err()
            .code,
        ErrorCode::ConsumerUnauthorized
    );
    let op_wide = timers::schedule(
        &paths,
        &op,
        &sample_timer_input(
            "op-wide",
            "pi:shared",
            None,
            ScheduleSpec::Relative { delay_seconds: 120 },
            Policy::Notify,
        ),
        t0,
    )
    .unwrap();
    assert_eq!(
        timers::cancel(
            &paths,
            &bound_a,
            &inc,
            &op_wide.timer_id,
            t0 + Duration::seconds(5)
        )
        .unwrap_err()
        .code,
        ErrorCode::ConsumerUnauthorized
    );
    // bound_a CAN cancel the consumer-wide timer it scheduled itself.
    timers::cancel(&paths, &bound_a, &inc, &wide_tid, t0 + Duration::seconds(5)).unwrap();

    // Codex #3 (4955579991): slash/colon characters inside bound session_ref components must not
    // collide principals, request_id scopes, or consumer-wide cancel ownership.
    let slash_1 = CallerContext::bound_direct(
        "pi:shared",
        Some(SessionRef {
            harness: "pi".into(),
            host_profile: "work/a".into(),
            session_id: "b".into(),
        }),
        Some("ns"),
        Policy::WakeIfOpen,
    )
    .unwrap();
    let slash_2 = CallerContext::bound_direct(
        "pi:shared",
        Some(SessionRef {
            harness: "pi".into(),
            host_profile: "work".into(),
            session_id: "a/b".into(),
        }),
        Some("ns"),
        Policy::WakeIfOpen,
    )
    .unwrap();
    assert_ne!(slash_1.caller_principal(), slash_2.caller_principal());
    let s1_wide = timers::schedule(
        &paths,
        &slash_1,
        &sample_timer_input(
            "shared-req-id",
            "pi:shared",
            None,
            ScheduleSpec::Relative { delay_seconds: 120 },
            Policy::WakeIfOpen,
        ),
        t0,
    )
    .unwrap();
    let s2_wide = timers::schedule(
        &paths,
        &slash_2,
        &sample_timer_input(
            "shared-req-id",
            "pi:shared",
            None,
            ScheduleSpec::Relative { delay_seconds: 240 },
            Policy::WakeIfOpen,
        ),
        t0,
    )
    .unwrap();
    assert_ne!(s1_wide.timer_id, s2_wide.timer_id);
    assert_eq!(
        timers::cancel(
            &paths,
            &slash_2,
            &inc,
            &s1_wide.timer_id,
            t0 + Duration::seconds(5)
        )
        .unwrap_err()
        .code,
        ErrorCode::ConsumerUnauthorized
    );

    // Opus #10: allow_resume_grants: true with policy_ceiling < wake_if_open is rejected.
    let mut bad_cfg = ProfileConfig::default();
    bad_cfg.bound_callers.insert(
        "bad-bound".into(),
        BoundCallerConfig {
            consumer_id: "pi:shared".into(),
            producer_namespace: None,
            policy_ceiling: Policy::InboxOnly,
            session_ref: Some(sr_a),
            allow_resume_grants: true,
        },
    );
    assert_eq!(
        bad_cfg.validate().unwrap_err().code,
        ErrorCode::InvalidPayload
    );

    // Opus #9: timers.list keyset pagination across pages.
    for i in 0..5 {
        timers::schedule(
            &paths,
            &op,
            &sample_timer_input(
                &format!("page-{}", i),
                "inbox:paging",
                None,
                ScheduleSpec::Relative {
                    delay_seconds: 60 + i * 10,
                },
                Policy::InboxOnly,
            ),
            t0,
        )
        .unwrap();
    }
    let mut seen = Vec::new();
    let mut cursor: Option<(String, String)> = None;
    loop {
        let (after_fire_at, after_timer_id) = match cursor {
            Some((ref fa, ref tid)) => (Some(fa.clone()), Some(tid.clone())),
            None => (None, None),
        };
        let q = TimerListQuery {
            consumer_id: Some("inbox:paging".into()),
            limit: 2,
            after_fire_at,
            after_timer_id,
            ..Default::default()
        };
        let page = timers::list(&paths, &op, &q).unwrap();
        for item in page.timers.unwrap() {
            seen.push(item.timer_id);
        }
        if page.has_more == Some(true) {
            cursor = Some((
                page.next_after_fire_at.unwrap(),
                page.next_after_timer_id.unwrap(),
            ));
        } else {
            assert!(page.next_after_fire_at.is_none());
            break;
        }
    }
    assert_eq!(seen.len(), 5);
}

#[test]
fn review_fixes_corrupt_row_isolation_restore_downgrade_and_lock_contention() {
    let tmp = TempDir::new().unwrap();
    let paths = ProfilePaths::resolve(Some(tmp.path()), "default").unwrap();
    let op = CallerContext::local_operator(Some("op")).unwrap();
    let t0 = ts("2026-12-15T18:00:00Z");

    // Opus #1: concurrent read-only is_scheduler_lock_held() probes must not cause
    // try_acquire_scheduler_lock() to return None.
    paths.ensure_private_dirs().unwrap();
    let stop_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut probers = Vec::new();
    for _ in 0..4 {
        let p = paths.clone();
        let sf = Arc::clone(&stop_flag);
        probers.push(thread::spawn(move || {
            while !sf.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = p.is_scheduler_lock_held();
            }
        }));
    }
    for _ in 0..10 {
        let guard = paths
            .try_acquire_scheduler_lock()
            .unwrap()
            .expect("exclusive lock must not lose to transient shared read probes");
        drop(guard);
    }
    stop_flag.store(true, std::sync::atomic::Ordering::Relaxed);
    for h in probers {
        h.join().unwrap();
    }

    // Opus #3: single corrupt timers row is isolated in TickResult.errors while healthy timer
    // behind it still fires cleanly.
    let bad_row = timers::schedule(
        &paths,
        &op,
        &sample_timer_input(
            "bad-row",
            "inbox:iso",
            None,
            ScheduleSpec::Relative { delay_seconds: 10 },
            Policy::InboxOnly,
        ),
        t0,
    )
    .unwrap();
    let good_row = timers::schedule(
        &paths,
        &op,
        &sample_timer_input(
            "good-row",
            "inbox:iso",
            None,
            ScheduleSpec::Relative { delay_seconds: 20 },
            Policy::InboxOnly,
        ),
        t0,
    )
    .unwrap();
    {
        let conn = Connection::open(&paths.db_path).unwrap();
        conn.execute(
            "UPDATE timers SET payload_details_json = '[1, 2]' WHERE timer_id = ?1",
            rusqlite::params![bad_row.timer_id],
        )
        .unwrap();
    }
    let tick = scheduler::tick_due_timers(&paths, t0 + Duration::seconds(30)).unwrap();
    assert_eq!(tick.fired.len(), 1);
    assert_eq!(tick.fired[0].timer_id, good_row.timer_id);
    assert_eq!(tick.errors.len(), 1);
    assert_eq!(tick.errors[0].timer_id, bad_row.timer_id);

    // Opus #8: firing a restored timer whose grant was revoked downgrades to wake_if_open with
    // downgrade_reason: "resume_grant_revoked".
    let tmp_res = TempDir::new().unwrap();
    let paths_res = ProfilePaths::resolve(Some(tmp_res.path()), "restore-test").unwrap();
    let t_res = timers::schedule(
        &paths_res,
        &op,
        &sample_timer_input(
            "restore-resume",
            "pi:res",
            Some(sample_session("sess-r")),
            ScheduleSpec::Relative { delay_seconds: 60 },
            Policy::ResumeIfClosed,
        ),
        t0,
    )
    .unwrap();
    let bkp = tmp_res.path().join("bkp.sqlite");
    store::backup_store(&paths_res, &bkp).unwrap();
    store::restore_store(&paths_res, &bkp).unwrap();
    let tick_res = scheduler::tick_due_timers(&paths_res, t0 + Duration::seconds(60)).unwrap();
    assert_eq!(tick_res.fired.len(), 1);
    assert_eq!(tick_res.fired[0].timer_id, t_res.timer_id);
    assert_eq!(tick_res.fired[0].effective_policy, Policy::WakeIfOpen);
    assert_eq!(
        tick_res.fired[0].downgrade_reason.as_deref(),
        Some("resume_grant_revoked")
    );
}

#[test]
fn review_fixes_long_state_dir_sigterm_and_concurrent_scheduler_start() {
    // Opus #4: state dir path > 110 bytes (exceeding SUN_LEN so wake.sock cannot bind) must still
    // shut down promptly on SIGTERM instead of blocking for poll_interval_ms.
    let tmp = TempDir::new().unwrap();
    let deep = tmp
        .path()
        .join("aaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .join("bbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        .join("cccccccccccccccccccccccccccc")
        .join("dddddddddddddddddddddddddddd");
    fs::create_dir_all(&deep).unwrap();
    let (ok, started) = run_cli_json(
        &deep,
        "longpath",
        &["scheduler", "start", "--poll-interval-ms", "20000"],
    );
    assert!(ok, "start on long path failed: {}", started);
    let t_stop = Instant::now();
    let (ok_stop, stopped) = run_cli_json(&deep, "longpath", &["scheduler", "stop"]);
    assert!(ok_stop, "stop on long path failed: {}", stopped);
    assert!(
        t_stop.elapsed() < StdDuration::from_secs(3),
        "SIGTERM should interrupt fallback sleep promptly, took {:?}",
        t_stop.elapsed()
    );

    // Opus #6: two concurrent `scheduler start` calls produce exactly 1 success and 1 failure.
    let tmp_start = TempDir::new().unwrap();
    let sd = tmp_start.path().to_path_buf();
    let barrier = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let p = sd.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            run_cli_json(&p, "race-start", &["scheduler", "start"])
        }));
    }
    let r1 = handles.remove(0).join().unwrap();
    let r2 = handles.remove(0).join().unwrap();
    let successes = [r1.0, r2.0].into_iter().filter(|&ok| ok).count();
    assert_eq!(
        successes, 1,
        "expected exactly 1 winner, got r1={:?}, r2={:?}",
        r1, r2
    );
    let loser = if r1.0 { r2.1 } else { r1.1 };
    assert_eq!(loser["error"]["code"], "lease_held_by_other");
    let (ok_stop, _) = run_cli_json(&sd, "race-start", &["scheduler", "stop"]);
    assert!(ok_stop);

    // Opus #18: mismatched timers.cancel on a v1 store fails with store_identity_mismatch without
    // migrating user_version to 2.
    let tmp_v1 = TempDir::new().unwrap();
    let paths_v1 = ProfilePaths::resolve(Some(tmp_v1.path()), "v1only").unwrap();
    paths_v1.ensure_private_dirs().unwrap();
    {
        let conn = Connection::open(&paths_v1.db_path).unwrap();
        conn.execute_batch(
            r#"
CREATE TABLE store_meta (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    schema_version INTEGER NOT NULL,
    store_incarnation_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    dedupe_retained_since TEXT NOT NULL
);
INSERT INTO store_meta VALUES (1, 1, 'store_v1_untouched', '2026-12-15T18:00:00Z', '2026-11-15T18:00:00Z');
PRAGMA user_version = 1;
"#,
        )
        .unwrap();
    }
    let op = CallerContext::local_operator(Some("op")).unwrap();
    let err = timers::cancel(
        &paths_v1,
        &op,
        "store_wrong",
        "tmr_nonexistent",
        ts("2026-12-15T18:01:00Z"),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::StoreIdentityMismatch);
    let conn = Connection::open(&paths_v1.db_path).unwrap();
    let ver: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ver, 1, "mismatched cancel must not migrate v1 store to v2");
}

#[cfg(unix)]
#[test]
fn scheduler_start_closes_inherited_fds_and_self_pipe_stops_promptly() {
    use std::os::unix::process::CommandExt;

    // 1. Spawn `agent-wake scheduler start` with an inherited extra pipe write-end FD (>= 3).
    // The detached `scheduler run` daemon must close all inherited FDs >= 3 so the parent's pipe
    // reaches immediate EOF once `scheduler start` exits while the daemon remains alive.
    let tmp = TempDir::new().unwrap();
    let mut fds = [-1 as libc::c_int; 2];
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    let read_fd = fds[0];
    let write_fd = fds[1];
    assert!(write_fd >= 3);
    // Keep FD_CLOEXEC set in the test process so parallel tests cannot inherit write_fd;
    // clear FD_CLOEXEC only inside this child's pre_exec so only `scheduler start` inherits it.
    unsafe {
        assert_eq!(libc::fcntl(read_fd, libc::F_SETFD, libc::FD_CLOEXEC), 0);
        assert_eq!(libc::fcntl(write_fd, libc::F_SETFD, libc::FD_CLOEXEC), 0);
    }

    let mut cmd = Command::new(bin());
    cmd.arg("--state-dir")
        .arg(tmp.path())
        .arg("--profile")
        .arg("fdcheck")
        .arg("scheduler")
        .arg("start")
        .arg("--json");
    unsafe {
        cmd.pre_exec(move || {
            if libc::fcntl(write_fd, libc::F_SETFD, 0) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let output = cmd.output().expect("spawn agent-wake scheduler start");
    unsafe {
        libc::close(write_fd);
    }
    assert!(
        output.status.success(),
        "scheduler start failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let started: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(started["ok"], true);
    assert_eq!(started["started"], true);

    // Wait up to 2s for read_fd to become readable/HUP (immediate EOF when daemon closed it).
    let mut pfd = libc::pollfd {
        fd: read_fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let poll_ret = unsafe { libc::poll(&mut pfd, 1, 2_000) };
    let mut buf = [0u8; 8];
    let read_ret = if poll_ret > 0 {
        unsafe { libc::read(read_fd, buf.as_mut_ptr().cast(), buf.len()) }
    } else {
        -1
    };
    unsafe {
        libc::close(read_fd);
    }

    // Confirm the background daemon is still alive before stopping it.
    let (ok_status, status_val) = run_cli_json(tmp.path(), "fdcheck", &["scheduler", "status"]);
    let (ok_stop, stopped_val) = run_cli_json(tmp.path(), "fdcheck", &["scheduler", "stop"]);
    assert!(
        poll_ret > 0 && read_ret == 0,
        "inherited pipe did not reach immediate EOF (poll_ret={}, revents={}, read_ret={}); daemon leaked FD >= 3",
        poll_ret,
        pfd.revents,
        read_ret
    );
    assert!(ok_status, "scheduler status failed: {}", status_val);
    assert_eq!(status_val["lock_held"], true);
    assert_eq!(status_val["daemon_phase"], "ready");
    assert!(ok_stop, "scheduler stop failed: {}", stopped_val);
    assert_eq!(stopped_val["stopped"], true);

    // 2. Repeated immediate start/stop cycles on a long state_dir (> SUN_LEN, no wake.sock)
    // exercise the stop self-pipe so SIGTERM arriving before or during poll never stalls.
    let tmp_long = TempDir::new().unwrap();
    let deep = tmp_long
        .path()
        .join("aaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        .join("bbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        .join("cccccccccccccccccccccccccccc")
        .join("dddddddddddddddddddddddddddd");
    fs::create_dir_all(&deep).unwrap();
    for cycle in 0..5 {
        let (ok_s, s_val) = run_cli_json(
            &deep,
            "selfpipe",
            &["scheduler", "start", "--poll-interval-ms", "20000"],
        );
        assert!(ok_s, "cycle {} start failed: {}", cycle, s_val);
        let t_stop = Instant::now();
        let (ok_e, e_val) = run_cli_json(&deep, "selfpipe", &["scheduler", "stop"]);
        assert!(ok_e, "cycle {} stop failed: {}", cycle, e_val);
        assert!(
            t_stop.elapsed() < StdDuration::from_secs(3),
            "cycle {} stop stalled for {:?}",
            cycle,
            t_stop.elapsed()
        );
    }
}
