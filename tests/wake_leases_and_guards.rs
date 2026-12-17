use agent_wake::adapter::{
    AdapterWakeResult, Clock, FakeClock, FakeHost, HostSubmitOutcome, WakeAdapter,
};
use agent_wake::config::CallerContext;
use agent_wake::error::ErrorCode;
use agent_wake::model::{
    AttachMode, AttemptState, Capabilities, ClearStopSource, ConfirmationCorrelation, EventInput,
    ExpireSpec, LocalReadiness, ObservedEvidence, Policy, PublishInput, RecoverDisposition,
    SCHEMA_VERSION, ScheduleSpec, ScheduleTimerInput, SessionAttachRequest, SessionDetachRequest,
    SessionHeartbeatRequest, SessionLeaseRole, SessionRebindRequest, SessionRef, SurfaceVisibility,
    TargetScope, TimerPayloadInput, TurnOutcome, WakeClaimRequest, WakeConfirmRequest,
    WakeMarkDispatchingRequest, WakeRecoverRequest, WakeReleaseUnsentRequest, WakeReportOutcome,
    WakeReportRequest, WakeStatus,
};
use agent_wake::paths::ProfilePaths;
use agent_wake::store::{self, InboxQuery};
use agent_wake::timers::{self, TimerListQuery};
use agent_wake::wake::{
    self, DiagnosticsQuery, create_resume_handoff, session_attach, session_clear_stop,
    session_detach, session_heartbeat, session_rebind, wake_claim, wake_confirm, wake_diagnostics,
    wake_mark_dispatching, wake_recover, wake_release_unsent, wake_report,
};
use chrono::{DateTime, Duration, TimeZone, Utc};
use serde_json::Map;
use tempfile::TempDir;

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 16, 12, 0, 0).unwrap()
}

fn make_paths(tmp: &TempDir) -> ProfilePaths {
    ProfilePaths::resolve(Some(tmp.path()), "default").unwrap()
}

fn session_ref(id: &str) -> SessionRef {
    SessionRef {
        harness: "fake-host".to_string(),
        host_profile: "default".to_string(),
        session_id: id.to_string(),
    }
}

fn publish_event(
    paths: &ProfilePaths,
    consumer_id: &str,
    key: &str,
    summary: &str,
    target_scope: TargetScope,
    occurrence_id: Option<String>,
    now: DateTime<Utc>,
) -> u64 {
    let input = PublishInput {
        idempotency_key: key.to_string(),
        consumer_id: consumer_id.to_string(),
        requested_policy: Policy::WakeIfOpen,
        event: EventInput {
            kind: "ci.completed".to_string(),
            occurred_at: now.to_rfc3339(),
            subject_ref: format!("opaque:{key}"),
            summary: summary.to_string(),
            details: Map::new(),
        },
        target_scope,
        occurrence_id,
    };
    let resp = store::publish(
        paths,
        &CallerContext::local_operator(None).unwrap(),
        &input,
        now,
    )
    .unwrap();
    resp.delivery_id
}

#[test]
fn two_views_same_session_owner_standby_failover_and_stale_epoch_fencing() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let sr = session_ref("sess_multi_view");
    let consumer = "fake:sess_multi_view";
    let caller = CallerContext::bound_adapter(
        "fake-host",
        Some(vec![consumer.to_string()]),
        Some(sr.clone()),
    )
    .unwrap();

    let (mut view_a, attach_a) = WakeAdapter::attach(
        paths.clone(),
        caller.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(30),
    )
    .unwrap();
    assert_eq!(attach_a.session_lease, SessionLeaseRole::Owner);
    assert_eq!(attach_a.owner_epoch, 1);

    let (mut view_b, attach_b) = WakeAdapter::attach(
        paths.clone(),
        caller.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(30),
    )
    .unwrap();
    assert_eq!(attach_b.session_lease, SessionLeaseRole::Standby);
    // Standby attach must NOT bump owner_epoch while view A is healthy.
    assert_eq!(attach_b.owner_epoch, 1);

    // Publish delivery after both views attached.
    let d1 = publish_event(
        &paths,
        consumer,
        "evt-1",
        "CI failed on PR #42",
        TargetScope::Consumer,
        None,
        clock.now(),
    );

    // View B (standby) is denied duplicate wake delivery and cannot steal a live lease.
    let err_claim = view_b.try_wake(consumer, None, None).unwrap_err();
    assert_eq!(err_claim.code, ErrorCode::LeaseHeldByOther);
    assert!(view_b.host.submissions.is_empty());

    let err_hb = view_b.heartbeat(true, Some(30)).unwrap_err();
    assert_eq!(err_hb.code, ErrorCode::LeaseHeldByOther);

    // View A (owner) wakes delivery #1 cleanly; delivery stays unacked (acked_at = None).
    let res_a = view_a.try_wake(consumer, None, None).unwrap();
    assert_eq!(
        res_a,
        AdapterWakeResult::ConfirmedAndSettled {
            attempt_id: view_a.host.submissions[0].attempt_id.clone(),
            delivery_ids: vec![d1],
            turn_outcome: TurnOutcome::Completed,
            unread_count: 1,
        }
    );
    let d1_det = store::show(
        &paths,
        &CallerContext::local_operator(None).unwrap(),
        consumer,
        d1,
    )
    .unwrap()
    .delivery
    .unwrap();
    assert_eq!(d1_det.wake_status, WakeStatus::Confirmed);
    assert!(d1_det.acked_at.is_none());

    // View B heartbeats at t+20s (staying alive) while View A stops heartbeating.
    clock.advance(Duration::seconds(20));
    let hb_b = view_b.heartbeat(false, Some(30)).unwrap();
    assert_eq!(hb_b.session_lease, SessionLeaseRole::Standby);

    // Publish d2, then advance past View A's 30s lease expiry (to t+35s).
    let d2 = publish_event(
        &paths,
        consumer,
        "evt-2",
        "Second build passed",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    clock.advance(Duration::seconds(15));

    // View B claims ownership -> promoted to owner at owner_epoch = 2.
    let promo = view_b.heartbeat(true, Some(30)).unwrap();
    assert_eq!(promo.session_lease, SessionLeaseRole::Owner);
    assert_eq!(promo.owner_epoch, 2);

    // Stale View A (still holding owner_epoch = 1) is fenced with stale_owner_epoch.
    let stale_err = view_a.try_wake(consumer, None, None).unwrap_err();
    assert_eq!(stale_err.code, ErrorCode::StaleOwnerEpoch);
    assert_eq!(view_a.host.submissions.len(), 1);

    // View B receives pending delivery d2 (and NOT already-confirmed d1!).
    let res_b = view_b.try_wake(consumer, None, None).unwrap();
    match res_b {
        AdapterWakeResult::ConfirmedAndSettled { delivery_ids, .. } => {
            assert_eq!(delivery_ids, vec![d2]);
        }
        other => panic!("expected ConfirmedAndSettled for view B, got {other:?}"),
    }
    assert_eq!(view_b.host.submissions.len(), 1);
    assert_eq!(view_b.host.submissions[0].delivery_ids, vec![d2]);
}

#[test]
fn guards_busy_draft_stop_draft_blind_visibility_and_burst_coalescing() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let sr = session_ref("sess_guards");
    let consumer = "fake:sess_guards";
    let caller = CallerContext::bound_adapter(
        "fake-host",
        Some(vec![consumer.to_string()]),
        Some(sr.clone()),
    )
    .unwrap();

    let (mut adapter, _) = WakeAdapter::attach(
        paths.clone(),
        caller.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();

    // Publish a burst of 3 deliveries while the host is busy / has a draft.
    let d1 = publish_event(
        &paths,
        consumer,
        "burst-1",
        "SECRET_UNTRUSTED_SUMMARY_1",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let d2 = publish_event(
        &paths,
        consumer,
        "burst-2",
        "SECRET_UNTRUSTED_SUMMARY_2",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let d3 = publish_event(
        &paths,
        consumer,
        "burst-3",
        "SECRET_UNTRUSTED_SUMMARY_3",
        TargetScope::Consumer,
        None,
        clock.now(),
    );

    // 1. Busy guard defers wake cleanly and leaves all 3 deliveries pending.
    adapter.host.snapshot.local_readiness = LocalReadiness::Busy;
    adapter.host.snapshot.guard_reason = Some("turn_in_progress".to_string());
    let r_busy = adapter.try_wake(consumer, None, None).unwrap();
    assert_eq!(
        r_busy,
        AdapterWakeResult::Deferred {
            reason: "turn_in_progress".to_string()
        }
    );
    assert!(adapter.host.submissions.is_empty());

    // 2. Draft guard also defers via server-side wake.claim when readiness is updated via heartbeat.
    adapter.host.snapshot.local_readiness = LocalReadiness::Draft;
    adapter.host.snapshot.guard_reason = Some("composer_has_draft".to_string());
    adapter.heartbeat(false, Some(60)).unwrap();
    let claim_draft = wake_claim(
        &paths,
        &caller,
        &WakeClaimRequest {
            expected_store_incarnation_id: adapter.store_incarnation_id.clone(),
            attachment_id: adapter.attachment_id.clone(),
            binding_revision: adapter.binding_revision,
            owner_epoch: adapter.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(!claim_draft.claimed);
    assert_eq!(claim_draft.deferred, Some(true));
    assert_eq!(
        claim_draft.defer_reason.as_deref(),
        Some("composer_has_draft")
    );

    // 3. Background tab visibility defers even when local_readiness is Ready.
    adapter.host.snapshot.local_readiness = LocalReadiness::Ready;
    adapter.host.snapshot.guard_reason = None;
    adapter.host.snapshot.surface_visibility = SurfaceVisibility::BackgroundTab;
    adapter.heartbeat(false, Some(60)).unwrap();
    let r_bg = adapter.try_wake(consumer, None, None).unwrap();
    assert_eq!(
        r_bg,
        AdapterWakeResult::Deferred {
            reason: "surface_background_tab".to_string()
        }
    );

    // 4. Stop pause persists across detach + standby failover and blocks wake.claim.
    adapter.host.snapshot.surface_visibility = SurfaceVisibility::ActiveView;
    adapter.heartbeat(false, Some(60)).unwrap();
    adapter.stop(Some("user_hit_escape")).unwrap();
    let stop_err = adapter.try_wake(consumer, None, None).unwrap_err();
    assert_eq!(stop_err.code, ErrorCode::SessionStopped);

    // Standby view opens, old view detaches, standby becomes owner -> still stopped!
    let (mut view_b, _) = WakeAdapter::attach(
        paths.clone(),
        caller.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    adapter.detach(Some("closed".to_string())).unwrap();
    let promo = view_b.heartbeat(true, Some(60)).unwrap();
    assert!(promo.session_stopped);
    assert_eq!(
        view_b.try_wake(consumer, None, None).unwrap_err().code,
        ErrorCode::SessionStopped
    );

    // Non-operator cannot use OperatorClear; HumanTurn clears stop.
    assert_eq!(
        view_b
            .clear_stop(ClearStopSource::OperatorClear)
            .unwrap_err()
            .code,
        ErrorCode::ConsumerUnauthorized
    );
    view_b.clear_stop(ClearStopSource::HumanTurn).unwrap();

    // Note: view_b attached AFTER d1..d3 so its ordinary baseline was 3; let's test burst
    // coalescing with a fresh burst d4..d5 arriving after view_b attached, while view_b was busy.
    let d4 = publish_event(
        &paths,
        consumer,
        "burst-4",
        "UNTRUSTED_4",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let d5 = publish_event(
        &paths,
        consumer,
        "burst-5",
        "UNTRUSTED_5",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let res = view_b.try_wake(consumer, None, None).unwrap();
    match res {
        AdapterWakeResult::ConfirmedAndSettled {
            delivery_ids,
            unread_count,
            ..
        } => {
            assert_eq!(delivery_ids, vec![d4, d5]);
            assert_eq!(unread_count, 5); // d1..d5 all unread!
        }
        other => panic!("expected coalesced ConfirmedAndSettled, got {other:?}"),
    }
    let notice = &view_b.host.submissions[0].notice_text;
    assert!(!notice.contains("UNTRUSTED_4"));
    assert!(!notice.contains("UNTRUSTED_5"));
    assert!(notice.contains(&d4.to_string()));
    assert!(notice.contains(&d5.to_string()));

    // 5. D2 draft-blind policy: plain default capabilities are passive; interactive view without
    //    draft_detection defers by default; self-declared headless_owned also defers until the
    //    local operator explicitly configures a wake surface policy in config.json.
    let sr_blind = session_ref("sess_draft_blind");
    let c_blind = "fake:sess_draft_blind";
    let mut blind_host = FakeHost::ready(&sr_blind.session_id);
    blind_host.capabilities.draft_detection = false;
    let (mut blind_adapter, _) = WakeAdapter::attach(
        paths.clone(),
        CallerContext::local_operator(None).unwrap(),
        sr_blind.clone(),
        vec![c_blind.to_string()],
        blind_host,
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    publish_event(
        &paths,
        c_blind,
        "blind-1",
        "test",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    assert_eq!(
        blind_adapter.try_wake(c_blind, None, None).unwrap(),
        AdapterWakeResult::Deferred {
            reason: "draft_detection_unavailable".to_string()
        }
    );
    // Self-declared headless_owned without operator config MUST still fail closed.
    blind_adapter.host.snapshot.surface_visibility = SurfaceVisibility::HeadlessOwned;
    blind_adapter.heartbeat(false, Some(60)).unwrap();
    assert_eq!(
        blind_adapter.try_wake(c_blind, None, None).unwrap(),
        AdapterWakeResult::Deferred {
            reason: "surface_headless_owned_unconfigured".to_string()
        }
    );
    // Explicit operator config for (harness, host_profile, surface_mode) permits headless_owned wake.
    let mut cfg = agent_wake::config::ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.wake_surface_policies
        .push(agent_wake::config::WakeSurfacePolicyConfig {
            harness: sr_blind.harness.clone(),
            host_profile: sr_blind.host_profile.clone(),
            surface_mode: "interactive_tui".to_string(),
            allow_wake_without_draft_guard: false,
            allow_headless_owned: true,
        });
    cfg.save_private(&paths).unwrap();
    assert!(matches!(
        blind_adapter.try_wake(c_blind, None, None).unwrap(),
        AdapterWakeResult::ConfirmedAndSettled { .. }
    ));

    // All original deliveries d1..d3 remain unread and pending (never dropped or auto-acked).
    let inbox = store::inbox(
        &paths,
        &CallerContext::local_operator(None).unwrap(),
        &InboxQuery {
            consumer_id: consumer.to_string(),
            after_cursor: 0,
            up_to_cursor: None,
            limit: 50,
            include_acked: false,
        },
    )
    .unwrap();
    let pending_ids: Vec<u64> = inbox
        .deliveries
        .unwrap()
        .iter()
        .filter(|d| d.wake_status == WakeStatus::Pending)
        .map(|d| d.delivery_id)
        .collect();
    assert_eq!(pending_ids, vec![d1, d2, d3]);
}

#[test]
fn mid_flight_invalidation_post_await_revalidation_and_rebind_fencing() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let sr = session_ref("sess_reval");
    let consumer = "fake:sess_reval";
    let caller = CallerContext::bound_adapter(
        "fake-host",
        Some(vec![consumer.to_string(), "fake:other".to_string()]),
        Some(sr.clone()),
    )
    .unwrap();

    let (mut adapter, _) = WakeAdapter::attach(
        paths.clone(),
        caller.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();

    let d1 = publish_event(
        &paths,
        consumer,
        "reval-1",
        "Build done",
        TargetScope::Consumer,
        None,
        clock.now(),
    );

    // Simulate user starting a draft AFTER wake.mark_dispatching returns and BEFORE host submit.
    adapter.host.post_mark_readiness_override = Some((
        LocalReadiness::Draft,
        Some("user_typed_mid_flight".to_string()),
    ));
    let res = adapter.try_wake(consumer, None, None).unwrap();
    assert!(matches!(
        res,
        AdapterWakeResult::ReleasedUnsent { ref reason, ref delivery_ids, .. }
            if reason == "user_typed_mid_flight" && delivery_ids == &vec![d1]
    ));
    // Zero host submissions occurred!
    assert!(adapter.host.submissions.is_empty());
    let show = store::show(
        &paths,
        &CallerContext::local_operator(None).unwrap(),
        consumer,
        d1,
    )
    .unwrap()
    .delivery
    .unwrap();
    assert_eq!(show.wake_status, WakeStatus::Pending);

    // Simulate host switching session_id mid-flight -> also released unsent!
    adapter.host.snapshot.local_readiness = LocalReadiness::Ready;
    adapter.host.snapshot.guard_reason = None;
    adapter.host.post_mark_session_id_override = Some("sess_forked_child".to_string());
    let res2 = adapter.try_wake(consumer, None, None).unwrap();
    assert!(matches!(
        res2,
        AdapterWakeResult::ReleasedUnsent { ref reason, .. } if reason == "session_changed_mid_flight"
    ));
    assert!(adapter.host.submissions.is_empty());

    // Restore session_id and verify rebind fences stale binding_revision.
    adapter.host.snapshot.session_id = sr.session_id.clone();
    let stale_rev = adapter.binding_revision;
    let rebind = adapter
        .rebind(vec!["fake:other".to_string()], false)
        .unwrap();
    assert_eq!(rebind.binding_revision, stale_rev + 1);

    // Call with old binding_revision fails with StaleBindingRevision.
    let err = wake_claim(
        &paths,
        &caller,
        &WakeClaimRequest {
            expected_store_incarnation_id: adapter.store_incarnation_id.clone(),
            attachment_id: adapter.attachment_id.clone(),
            binding_revision: stale_rev,
            owner_epoch: adapter.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::StaleBindingRevision);

    // Destructive rebind with requires_reopen = true blocks further wake.claim even at new revision.
    adapter.rebind(vec![consumer.to_string()], true).unwrap();
    let err_reopen = adapter.try_wake(consumer, None, None).unwrap_err();
    assert_eq!(err_reopen.code, ErrorCode::StaleBindingRevision);
}

#[test]
fn crash_matrix_before_send_after_dispatching_after_admitted_after_confirmed_and_operator_recovery()
{
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let sr = session_ref("sess_crash");
    let consumer = "fake:sess_crash";
    let op_caller = CallerContext::local_operator(None).unwrap();
    let adapter_caller = CallerContext::bound_adapter(
        "fake-host",
        Some(vec![consumer.to_string()]),
        Some(sr.clone()),
    )
    .unwrap();

    let (mut view_a, _) = WakeAdapter::attach(
        paths.clone(),
        adapter_caller.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(30),
    )
    .unwrap();

    // Case 1: Crash while in `claimed` (before mark_dispatching) -> claim TTL expires cleanly to pending.
    let d1 = publish_event(
        &paths,
        consumer,
        "crash-1",
        "before send",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let claim1 = wake_claim(
        &paths,
        &adapter_caller,
        &WakeClaimRequest {
            expected_store_incarnation_id: view_a.store_incarnation_id.clone(),
            attachment_id: view_a.attachment_id.clone(),
            binding_revision: view_a.binding_revision,
            owner_epoch: view_a.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: Some(10),
        },
        clock.now(),
    )
    .unwrap();
    assert!(claim1.claimed);
    clock.advance(Duration::seconds(11));
    // Re-claiming succeeds without interrupted recovery because dispatch intent was never persisted!
    view_a.heartbeat(false, Some(30)).unwrap();
    let claim1_retry = wake_claim(
        &paths,
        &adapter_caller,
        &WakeClaimRequest {
            expected_store_incarnation_id: view_a.store_incarnation_id.clone(),
            attachment_id: view_a.attachment_id.clone(),
            binding_revision: view_a.binding_revision,
            owner_epoch: view_a.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: Some(15),
        },
        clock.now(),
    )
    .unwrap();
    assert!(claim1_retry.claimed);
    assert_eq!(claim1_retry.delivery_ids, vec![d1]);
    // Release claim1_retry so we can test Case 2 via adapter.try_wake.
    wake::wake_release_unsent(
        &paths,
        &adapter_caller,
        &agent_wake::model::WakeReleaseUnsentRequest {
            expected_store_incarnation_id: view_a.store_incarnation_id.clone(),
            attempt_id: claim1_retry.attempt_id.unwrap(),
            attachment_id: view_a.attachment_id.clone(),
            binding_revision: view_a.binding_revision,
            owner_epoch: view_a.owner_epoch,
            reason: "reset_for_case_2".to_string(),
        },
        clock.now(),
    )
    .unwrap();

    // Case 2: Crash immediately after `wake.mark_dispatching` -> lease expires -> `interrupted`.
    view_a.host.crash_after_mark_dispatching = true;
    assert_eq!(
        view_a.try_wake(consumer, None, None).unwrap_err().code,
        ErrorCode::ServiceUnavailable
    );
    clock.advance(Duration::seconds(35)); // Lease expires -> sweeps dispatching attempt to interrupted!

    // New view attaches as owner; any wake.claim MUST fail closed with wake_interrupted_recovery_required.
    let (mut view_b, attach_b) = WakeAdapter::attach(
        paths.clone(),
        adapter_caller.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(30),
    )
    .unwrap();
    assert_eq!(attach_b.session_lease, SessionLeaseRole::Owner);

    let err_int = view_b.try_wake(consumer, None, None).unwrap_err();
    assert_eq!(err_int.code, ErrorCode::WakeInterruptedRecoveryRequired);
    let int_attempt_id = err_int.details.as_ref().unwrap()["interrupted_attempt_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Non-operator adapter cannot run wake.recover.
    let err_unauth = wake_recover(
        &paths,
        &adapter_caller,
        &WakeRecoverRequest {
            expected_store_incarnation_id: view_b.store_incarnation_id.clone(),
            consumer_id: consumer.to_string(),
            attempt_id: int_attempt_id.clone(),
            disposition: RecoverDisposition::Retry,
            verified_old_sender_stopped: true,
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(err_unauth.code, ErrorCode::ConsumerUnauthorized);

    // Operator retry without verified_old_sender_stopped fails closed.
    let err_unverified = wake_recover(
        &paths,
        &op_caller,
        &WakeRecoverRequest {
            expected_store_incarnation_id: view_b.store_incarnation_id.clone(),
            consumer_id: consumer.to_string(),
            attempt_id: int_attempt_id.clone(),
            disposition: RecoverDisposition::Retry,
            verified_old_sender_stopped: false,
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(err_unverified.code, ErrorCode::InvalidPayload);

    // Operator verified retry returns d1 to pending.
    let rec_retry = wake_recover(
        &paths,
        &op_caller,
        &WakeRecoverRequest {
            expected_store_incarnation_id: view_b.store_incarnation_id.clone(),
            consumer_id: consumer.to_string(),
            attempt_id: int_attempt_id,
            disposition: RecoverDisposition::Retry,
            verified_old_sender_stopped: true,
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(rec_retry.requeued_delivery_ids, Some(vec![d1]));
    // Verify the single-use retry exemption actually allows view_b (whose baseline >= d1) to retry d1!
    view_b.host.next_outcome = HostSubmitOutcome::Confirmed {
        observed_evidence: ObservedEvidence::PayloadMarkerObserved,
        host_turn_id: Some("turn_retried_d1".to_string()),
        turn_outcome: TurnOutcome::Completed,
        include_wake_nonce: true,
    };
    let retried = view_b.try_wake(consumer, None, None).unwrap();
    match retried {
        AdapterWakeResult::ConfirmedAndSettled { delivery_ids, .. } => {
            assert_eq!(delivery_ids, vec![d1])
        }
        other => panic!("expected retried d1 to confirm, got {other:?}"),
    }

    // Case 3: Crash after `admitted` -> lease expires -> `interrupted` -> operator `dismiss` -> `suppressed_unconfirmed`.
    let d2 = publish_event(
        &paths,
        consumer,
        "crash-2",
        "after admitted",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    view_b.host.next_outcome = HostSubmitOutcome::CrashAfterAdmitted {
        host_ref: Some("req_admitted_1".to_string()),
    };
    let adm = view_b.try_wake(consumer, None, None).unwrap();
    let adm_attempt_id = match adm {
        AdapterWakeResult::AdmittedCrashed {
            attempt_id,
            delivery_ids,
        } => {
            assert_eq!(delivery_ids, vec![d2]);
            attempt_id
        }
        other => panic!("expected AdmittedCrashed, got {other:?}"),
    };
    clock.advance(Duration::seconds(35));
    let rec_dismiss = wake_recover(
        &paths,
        &op_caller,
        &WakeRecoverRequest {
            expected_store_incarnation_id: view_b.store_incarnation_id.clone(),
            consumer_id: consumer.to_string(),
            attempt_id: adm_attempt_id,
            disposition: RecoverDisposition::Dismiss,
            verified_old_sender_stopped: false,
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(rec_dismiss.suppressed_delivery_ids, Some(vec![d2]));
    let show_d2 = store::show(&paths, &op_caller, consumer, d2)
        .unwrap()
        .delivery
        .unwrap();
    assert_eq!(show_d2.wake_status, WakeStatus::SuppressedUnconfirmed);
    assert!(show_d2.acked_at.is_none());

    // Case 4: Crash after `confirmed` (before `turn_settled`) -> stays `confirmed`, `turn_outcome: unknown`, no replay!
    let (mut view_c, _) = WakeAdapter::attach(
        paths.clone(),
        adapter_caller.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(30),
    )
    .unwrap();
    let d3 = publish_event(
        &paths,
        consumer,
        "crash-3",
        "after confirmed",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    view_c.host.next_outcome = HostSubmitOutcome::CrashAfterConfirmed {
        observed_evidence: ObservedEvidence::PayloadMarkerObserved,
        host_turn_id: Some("turn_c_3".to_string()),
    };
    assert!(matches!(
        view_c.try_wake(consumer, None, None).unwrap(),
        AdapterWakeResult::ConfirmedUnsettled { .. }
    ));
    clock.advance(Duration::seconds(35));

    // Attach view_d (sweeps expired view_c lease -> persists turn_outcome = unknown on confirmed attempt).
    let (mut view_d, _) = WakeAdapter::attach(
        paths.clone(),
        adapter_caller,
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(30),
    )
    .unwrap();
    let diag = wake_diagnostics(
        &paths,
        &op_caller,
        &DiagnosticsQuery {
            consumer_id: Some(consumer.to_string()),
            session_ref: Some(sr.clone()),
            limit: Some(50),
        },
        clock.now(),
    )
    .unwrap();
    assert!(diag.sessions[0].interrupted_attempts.is_empty());
    let last_conf = diag.sessions[0].last_confirmation.as_ref().unwrap();
    assert_eq!(last_conf.delivery_ids, vec![d3]);
    assert_eq!(last_conf.turn_outcome, Some(TurnOutcome::Unknown));

    // Case 5: Turn settled before confirmation (Codex Scenario C) -> unconfirmed + suppressed_unconfirmed.
    let d4 = publish_event(
        &paths,
        consumer,
        "crash-4",
        "codex dropped",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    view_d.host.next_outcome = HostSubmitOutcome::TurnSettledUnconfirmed {
        host_ref: Some("q_4".to_string()),
        turn_outcome: TurnOutcome::Completed,
        reason: "wake_nonce_not_observed".to_string(),
    };
    assert!(matches!(
        view_d.try_wake(consumer, None, None).unwrap(),
        AdapterWakeResult::Unconfirmed { .. }
    ));
    let show_d4 = store::show(&paths, &op_caller, consumer, d4)
        .unwrap()
        .delivery
        .unwrap();
    assert_eq!(show_d4.wake_status, WakeStatus::SuppressedUnconfirmed);
    assert!(show_d4.acked_at.is_none());
}

#[test]
fn ordinary_reopen_backlog_suppression_reconnect_continuity_and_resume_handoff() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let sr = session_ref("sess_lifecycle");
    let consumer = "fake:sess_lifecycle";
    let op = CallerContext::local_operator(None).unwrap();

    // Pre-existing backlog before any view attaches.
    let d_backlog = publish_event(
        &paths,
        consumer,
        "backlog-1",
        "Old unread alert",
        TargetScope::Consumer,
        None,
        clock.now(),
    );

    // Ordinary reopen sets wake_baseline_id = cursor (= d_backlog): MUST NOT wake backlog!
    let (mut view, attach1) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(30),
    )
    .unwrap();
    assert_eq!(attach1.baselines[consumer].wake_baseline_id, d_backlog);
    assert_eq!(attach1.baselines[consumer].unread_count, 1);
    assert_eq!(attach1.baselines[consumer].new_unread_count, 0);
    assert_eq!(
        view.try_wake(consumer, None, None).unwrap(),
        AdapterWakeResult::NoWork
    );

    // Event arrives while disconnected (e.g. daemon restart / brief disconnect before lease expiry).
    let d_missed = publish_event(
        &paths,
        consumer,
        "missed-2",
        "New alert during disconnect",
        TargetScope::Consumer,
        None,
        clock.now(),
    );

    // Reconnect using continuity_token preserves wake_baseline_id (= d_backlog) and bumps binding_revision!
    let (mut reconnected, attach2) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        FakeHost::ready(&sr.session_id),
        clock.clone(),
        AttachMode::Reconnect,
        Some(view.continuity_token.clone()),
        None,
        Some(30),
    )
    .unwrap();
    assert_eq!(attach2.attachment_id, attach1.attachment_id);
    assert_eq!(attach2.binding_revision, 2);
    assert_eq!(attach2.owner_epoch, 1);
    assert_eq!(attach2.baselines[consumer].wake_baseline_id, d_backlog);
    assert_eq!(attach2.baselines[consumer].new_unread_count, 1);

    // Reconnected view wakes ONLY d_missed (never replaying d_backlog).
    match reconnected.try_wake(consumer, None, None).unwrap() {
        AdapterWakeResult::ConfirmedAndSettled { delivery_ids, .. } => {
            assert_eq!(delivery_ids, vec![d_missed]);
        }
        other => panic!("expected ConfirmedAndSettled for d_missed, got {other:?}"),
    }

    // Detach view so session is closed, then publish another backlog item + a real resume_if_closed timer.
    reconnected.detach(Some("closing".to_string())).unwrap();
    let _d_backlog2 = publish_event(
        &paths,
        consumer,
        "backlog-3",
        "Unrelated closed backlog",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    // A plain wake_if_open occurrence with no resume_grant MUST fail with ResumeUnauthorized.
    let _d_plain_occ = publish_event(
        &paths,
        consumer,
        "plain-occ-no-grant",
        "No resume grant",
        TargetScope::Session(sr.clone()),
        Some("occ_no_grant".to_string()),
        clock.now(),
    );
    assert_eq!(
        create_resume_handoff(
            &paths,
            &op,
            &reconnected.store_incarnation_id,
            "lnch_fake",
            consumer,
            "occ_no_grant",
            &sr,
            Some(60),
            clock.now(),
        )
        .unwrap_err()
        .code,
        ErrorCode::ResumeUnauthorized
    );

    // Schedule and fire a genuine resume_if_closed timer so a real active resume_grant is minted.
    let scheduled = timers::schedule(
        &paths,
        &op,
        &ScheduleTimerInput {
            request_id: "req-resume-handoff-1".to_string(),
            consumer_id: consumer.to_string(),
            pinned_session_ref: Some(sr.clone()),
            schedule_spec: ScheduleSpec::Relative { delay_seconds: 10 },
            grace_seconds: 60,
            expire_spec: ExpireSpec::None,
            allow_late_open_wake: false,
            requested_policy: Policy::ResumeIfClosed,
            payload: TimerPayloadInput {
                kind: "reminder".to_string(),
                subject_ref: "opaque:deploy-1".to_string(),
                summary: "Deployment check due".to_string(),
                details: Map::new(),
            },
        },
        clock.now(),
    )
    .unwrap();
    clock.advance(Duration::seconds(10));
    let tick = agent_wake::scheduler::tick_due_timers(&paths, clock.now()).unwrap();
    assert_eq!(tick.fired.len(), 1);
    let d_occ = tick.fired[0].delivery_id;
    let occ_id = scheduled.occurrence_id.clone();

    // Calling create_resume_handoff past grace_until (t + 61s) fails with ResumeUnauthorized.
    assert_eq!(
        create_resume_handoff(
            &paths,
            &op,
            &reconnected.store_incarnation_id,
            "lnch_fake",
            consumer,
            &occ_id,
            &sr,
            Some(60),
            clock.now() + Duration::seconds(61),
        )
        .unwrap_err()
        .code,
        ErrorCode::ResumeUnauthorized
    );

    // Within grace_until, create_resume_handoff succeeds and consumes the single-use grant.
    let seed = create_resume_handoff(
        &paths,
        &op,
        &reconnected.store_incarnation_id,
        "lnch_fake",
        consumer,
        &occ_id,
        &sr,
        Some(60),
        clock.now(),
    )
    .unwrap();
    assert_eq!(seed.delivery_ids, vec![d_occ]);

    // Child process attaches with resume_handoff -> receives handoff_attempt_id and baseline = cursor.
    let child_attach = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(reconnected.store_incarnation_id.clone()),
            session_ref: sr.clone(),
            consumer_ids: vec![consumer.to_string()],
            attach_mode: AttachMode::ResumeHandoff,
            continuity_token: None,
            handoff_token: Some(seed.handoff_token.clone()),
            surface_mode: "headless_cli".to_string(),
            surface_visibility: SurfaceVisibility::HeadlessOwned,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(
        child_attach.handoff_attempt_id.as_deref(),
        Some(seed.attempt_id.as_str())
    );
    assert_eq!(child_attach.session_lease, SessionLeaseRole::Owner);
    assert_eq!(child_attach.owner_epoch, seed.owner_epoch);

    // Replaying the same single-use handoff_token fails closed with StaleAttempt.
    let replay_err = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(reconnected.store_incarnation_id.clone()),
            session_ref: sr.clone(),
            consumer_ids: vec![consumer.to_string()],
            attach_mode: AttachMode::ResumeHandoff,
            continuity_token: None,
            handoff_token: Some(seed.handoff_token),
            surface_mode: "headless_cli".to_string(),
            surface_visibility: SurfaceVisibility::HeadlessOwned,
            capabilities: Capabilities::default(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(replay_err.code, ErrorCode::StaleAttempt);

    // Confirm handed-off attempt directly; unrelated _d_backlog2 stays pending and is not woken.
    let conf = wake_confirm(
        &paths,
        &op,
        &WakeConfirmRequest {
            expected_store_incarnation_id: reconnected.store_incarnation_id.clone(),
            attempt_id: seed.attempt_id,
            attachment_id: child_attach.attachment_id.clone(),
            binding_revision: child_attach.binding_revision,
            owner_epoch: child_attach.owner_epoch,
            observed_evidence: ObservedEvidence::PayloadMarkerObserved,
            correlation: ConfirmationCorrelation {
                session_id: sr.session_id.clone(),
                wake_nonce: Some(seed.wake_nonce),
                host_turn_id: Some("turn_resume_1".to_string()),
            },
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(conf.confirmed_delivery_ids, vec![d_occ]);
    // Unrelated backlog delivery was NOT woken by the resume handoff.
    let claim_after = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: reconnected.store_incarnation_id,
            attachment_id: child_attach.attachment_id,
            binding_revision: child_attach.binding_revision,
            owner_epoch: child_attach.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(!claim_after.claimed);
}

#[test]
fn shared_inbox_session_isolation_diagnostics_redaction_and_restore_clears_leases() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let op = CallerContext::local_operator(None).unwrap();

    let sr_a = session_ref("sess_A");
    let sr_b = session_ref("sess_B");
    let shared_consumer = "inbox:shared-team";

    let (mut adapter_a, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr_a.clone(),
        vec![shared_consumer.to_string()],
        FakeHost::ready(&sr_a.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    let (mut adapter_b, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr_b.clone(),
        vec![shared_consumer.to_string()],
        FakeHost::ready(&sr_b.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();

    // Publish one delivery pinned to session B and one pinned to session A with secret untrusted text.
    let secret_str = "TOP_SECRET_UNTRUSTED_PAYLOAD_MARKER_999";
    let d_b = publish_event(
        &paths,
        shared_consumer,
        "pin-b",
        secret_str,
        TargetScope::Session(sr_b.clone()),
        Some("occ_for_b".to_string()),
        clock.now(),
    );
    let d_a = publish_event(
        &paths,
        shared_consumer,
        "pin-a",
        secret_str,
        TargetScope::Session(sr_a.clone()),
        Some("occ_for_a".to_string()),
        clock.now(),
    );

    // Session A explicitly trying to claim session B's occurrence -> SessionMismatch!
    assert_eq!(
        adapter_a
            .try_wake(shared_consumer, Some("occ_for_b".to_string()), None)
            .unwrap_err()
            .code,
        ErrorCode::SessionMismatch
    );

    // Session A ordinary claim sweeps ONLY d_a (never d_b).
    match adapter_a.try_wake(shared_consumer, None, None).unwrap() {
        AdapterWakeResult::ConfirmedAndSettled { delivery_ids, .. } => {
            assert_eq!(delivery_ids, vec![d_a]);
        }
        other => panic!("expected d_a for session A, got {other:?}"),
    }
    // Session B ordinary claim sweeps ONLY d_b.
    match adapter_b.try_wake(shared_consumer, None, None).unwrap() {
        AdapterWakeResult::ConfirmedAndSettled { delivery_ids, .. } => {
            assert_eq!(delivery_ids, vec![d_b]);
        }
        other => panic!("expected d_b for session B, got {other:?}"),
    }

    // Diagnostics output must never leak untrusted summary/details/subject_ref strings.
    let diag = wake_diagnostics(
        &paths,
        &op,
        &DiagnosticsQuery {
            consumer_id: None,
            session_ref: None,
            limit: Some(50),
        },
        clock.now(),
    )
    .unwrap();
    let diag_json = serde_json::to_string(&diag).unwrap();
    assert!(!diag_json.contains(secret_str));
    assert_eq!(diag.sessions.len(), 2);

    // Verify schema version is 3, and backup+restore clears live leases and rotates incarnation.
    let st = store::status(&paths, &op).unwrap();
    assert_eq!(st.schema_version, Some(Some(SCHEMA_VERSION)));
    let backup_path = tmp.path().join("backup.sqlite3");
    store::backup_store(&paths, &backup_path).unwrap();
    let restored = store::restore_store(&paths, &backup_path).unwrap();
    assert_ne!(
        restored.store_incarnation_id,
        adapter_a.store_incarnation_id
    );

    // After restore, stale store_incarnation_id is rejected and live owner leases were cleared.
    let err_inc = session_heartbeat(
        &paths,
        &op,
        &SessionHeartbeatRequest {
            expected_store_incarnation_id: adapter_a.store_incarnation_id.clone(),
            attachment_id: adapter_a.attachment_id.clone(),
            binding_revision: adapter_a.binding_revision,
            owner_epoch: adapter_a.owner_epoch,
            request_ownership: false,
            local_readiness: None,
            guard_reason: None,
            surface_visibility: None,
            lease_ttl_seconds: Some(30),
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(err_inc.code, ErrorCode::StoreIdentityMismatch);

    let diag_after = wake_diagnostics(
        &paths,
        &op,
        &DiagnosticsQuery {
            consumer_id: None,
            session_ref: None,
            limit: Some(50),
        },
        clock.now(),
    )
    .unwrap();
    assert!(
        diag_after
            .sessions
            .iter()
            .all(|s| s.owner_attachment_id.is_none() && s.active_attachments.is_empty())
    );

    // Silence unused imports check if any.
    let _ = (
        session_detach,
        SessionDetachRequest {
            expected_store_incarnation_id: restored.store_incarnation_id,
            attachment_id: "att_unused".to_string(),
            binding_revision: 1,
            owner_epoch: 1,
            reason: None,
        },
    );
}

#[test]
fn codex_review_regressions_occurrence_baseline_restore_reconcile_diag_allowlist_and_slot_release()
{
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let op = CallerContext::local_operator(None).unwrap();

    // 1. Explicit occurrence_id on ordinary_reopen MUST respect wake_baseline_id (no historical backlog wake).
    let sr_occ = session_ref("sess_occ_baseline");
    let c_occ = "fake:sess_occ_baseline";
    let _d_old = publish_event(
        &paths,
        c_occ,
        "old-occ-1",
        "Historical timer fired while closed",
        TargetScope::Session(sr_occ.clone()),
        Some("occ_historical_1".to_string()),
        clock.now(),
    );
    let (mut att_occ, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr_occ.clone(),
        vec![c_occ.to_string()],
        FakeHost::ready(&sr_occ.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    assert_eq!(
        att_occ
            .try_wake(c_occ, Some("occ_historical_1".to_string()), None)
            .unwrap(),
        AdapterWakeResult::NoWork
    );
    assert!(att_occ.host.submissions.is_empty());

    // 2. Restore reconciles backup-captured in-flight attempts (`dispatching` -> `interrupted`, `claimed` -> `deferred`).
    let sr_rest = session_ref("sess_restore_inflight");
    let c_rest = "fake:sess_restore_inflight";
    let (att_rest, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr_rest.clone(),
        vec![c_rest.to_string()],
        FakeHost::ready(&sr_rest.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    let d_disp = publish_event(
        &paths,
        c_rest,
        "restore-disp-1",
        "In flight during backup",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let cl = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: att_rest.store_incarnation_id.clone(),
            attachment_id: att_rest.attachment_id.clone(),
            binding_revision: att_rest.binding_revision,
            owner_epoch: att_rest.owner_epoch,
            consumer_id: c_rest.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: Some(30),
        },
        clock.now(),
    )
    .unwrap();
    let disp_attempt_id = cl.attempt_id.unwrap();
    wake::wake_mark_dispatching(
        &paths,
        &op,
        &agent_wake::model::WakeMarkDispatchingRequest {
            expected_store_incarnation_id: att_rest.store_incarnation_id.clone(),
            attempt_id: disp_attempt_id.clone(),
            attachment_id: att_rest.attachment_id.clone(),
            binding_revision: att_rest.binding_revision,
            owner_epoch: att_rest.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();

    // Backup & restore while attempt is `dispatching`.
    let bpath = tmp.path().join("inflight-backup.sqlite3");
    store::backup_store(&paths, &bpath).unwrap();
    let restored = store::restore_store(&paths, &bpath).unwrap();

    // New attachment MUST see `wake_interrupted_recovery_required` (NOT wedged `in_flight_attempt`)
    // and operator `wake.recover` MUST succeed!
    let (mut att_after, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr_rest.clone(),
        vec![c_rest.to_string()],
        FakeHost::ready(&sr_rest.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    assert_eq!(
        att_after.try_wake(c_rest, None, None).unwrap_err().code,
        ErrorCode::WakeInterruptedRecoveryRequired
    );
    let rec = wake_recover(
        &paths,
        &op,
        &WakeRecoverRequest {
            expected_store_incarnation_id: restored.store_incarnation_id,
            consumer_id: c_rest.to_string(),
            attempt_id: disp_attempt_id,
            disposition: RecoverDisposition::Retry,
            verified_old_sender_stopped: true,
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(rec.requeued_delivery_ids, Some(vec![d_disp]));

    // 3. BoundAdapter consumer allowlist applies to sessions, attachments, attempts, and suppressions.
    let sr_a = session_ref("sess_allow_a");
    let sr_b = session_ref("sess_allow_b");
    let c_a = "fake:allow-a";
    let c_b = "fake:allow-b";
    let (mut ad_a, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr_a.clone(),
        vec![c_a.to_string()],
        FakeHost::ready(&sr_a.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    let (mut ad_b, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr_b.clone(),
        vec![c_b.to_string()],
        FakeHost::ready(&sr_b.session_id),
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    publish_event(
        &paths,
        c_a,
        "allow-a-1",
        "A",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    publish_event(
        &paths,
        c_b,
        "allow-b-1",
        "B",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    ad_a.host.snapshot.local_readiness = LocalReadiness::Busy;
    ad_b.host.snapshot.local_readiness = LocalReadiness::Busy;
    let _ = ad_a.try_wake(c_a, None, None).unwrap();
    let _ = ad_b.try_wake(c_b, None, None).unwrap();

    // Adapter scoped strictly to consumer A (same harness, no session_ref bound).
    let restricted_caller =
        CallerContext::bound_adapter("fake-host", Some(vec![c_a.to_string()]), None).unwrap();
    let diag = wake_diagnostics(
        &paths,
        &restricted_caller,
        &DiagnosticsQuery {
            consumer_id: None,
            session_ref: None,
            limit: Some(50),
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(diag.sessions.len(), 1);
    assert_eq!(diag.sessions[0].session_ref, sr_a);
    assert!(diag.pending_work.iter().all(|p| p.consumer_id == c_a));
    assert!(
        diag.suppressed_attempts
            .iter()
            .all(|s| s.consumer_id == c_a)
    );
    assert!(!diag.suppressed_attempts.is_empty());

    // 4. Local slot reservation is ALWAYS released on `submit_wake` error exit.
    ad_a.host.snapshot.local_readiness = LocalReadiness::Ready;
    ad_a.host.fail_next_submit = true;
    assert_eq!(
        ad_a.try_wake(c_a, None, None).unwrap_err().code,
        ErrorCode::ServiceUnavailable
    );
    assert!(ad_a.host.reserved_attempt_id.is_none());
    assert!(!ad_a.host.snapshot.local_reservation_held);

    // 5. BoundAdapter consumer allowlist is enforced by `timers.list` and `timers.show`
    //    even when `consumer_id` is omitted.
    let timer_a = timers::schedule(
        &paths,
        &op,
        &ScheduleTimerInput {
            request_id: "req-timer-allow-a".to_string(),
            consumer_id: c_a.to_string(),
            pinned_session_ref: None,
            schedule_spec: ScheduleSpec::Relative { delay_seconds: 60 },
            grace_seconds: 60,
            expire_spec: ExpireSpec::None,
            allow_late_open_wake: false,
            requested_policy: Policy::WakeIfOpen,
            payload: TimerPayloadInput {
                kind: "reminder".to_string(),
                subject_ref: "sub-a".to_string(),
                summary: "Timer A".to_string(),
                details: Map::new(),
            },
        },
        clock.now(),
    )
    .unwrap();
    let timer_b = timers::schedule(
        &paths,
        &op,
        &ScheduleTimerInput {
            request_id: "req-timer-allow-b".to_string(),
            consumer_id: c_b.to_string(),
            pinned_session_ref: None,
            schedule_spec: ScheduleSpec::Relative { delay_seconds: 60 },
            grace_seconds: 60,
            expire_spec: ExpireSpec::None,
            allow_late_open_wake: false,
            requested_policy: Policy::WakeIfOpen,
            payload: TimerPayloadInput {
                kind: "reminder".to_string(),
                subject_ref: "sub-b".to_string(),
                summary: "Timer B secret".to_string(),
                details: Map::new(),
            },
        },
        clock.now(),
    )
    .unwrap();
    let listed = timers::list(
        &paths,
        &restricted_caller,
        &TimerListQuery {
            consumer_id: None,
            ..TimerListQuery::default()
        },
    )
    .unwrap();
    let listed_timers = listed.timers.unwrap();
    assert_eq!(listed_timers.len(), 1);
    assert_eq!(listed_timers[0].timer_id, timer_a.timer_id);
    assert_eq!(listed_timers[0].consumer_id, c_a);

    assert_eq!(
        timers::show(&paths, &restricted_caller, &timer_a.timer_id, None)
            .unwrap()
            .timer
            .unwrap()
            .timer_id,
        timer_a.timer_id
    );
    assert_eq!(
        timers::show(&paths, &restricted_caller, &timer_b.timer_id, None)
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
}

#[test]
fn opus_review_regressions_rebind_timeout_retry_ack_restore_and_suppressions() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let op = CallerContext::local_operator(None).unwrap();
    let init = store::init_store(&paths, clock.now()).unwrap();
    let inc = init.store_incarnation_id;

    // 1. Finding #11: confirmation_threshold = HostEnqueueAccepted is rejected on attach.
    let sr = session_ref("s-opus");
    let consumer = "fake:s-opus";
    let mut weak_caps = Capabilities::interactive_wake_capable();
    weak_caps.confirmation_threshold = ObservedEvidence::HostEnqueueAccepted;
    let weak_err = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr.clone(),
            consumer_ids: vec![consumer.to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: weak_caps,
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(weak_err.code, ErrorCode::InvalidPayload);

    // 2. Finding #17: session_clear_stop on a nonexistent session returns NotFound.
    let missing_clear = session_clear_stop(
        &paths,
        &op,
        &inc,
        &session_ref("does-not-exist"),
        ClearStopSource::OperatorClear,
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(missing_clear.code, ErrorCode::NotFound);

    // 3. Finding #2: session.rebind reconciles & fences in-flight attempts.
    let att = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr.clone(),
            consumer_ids: vec![consumer.to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    let d1 = publish_event(
        &paths,
        consumer,
        "k-rebind-1",
        "Rebind test",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let claim1 = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att.attachment_id.clone(),
            binding_revision: att.binding_revision,
            owner_epoch: att.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(claim1.claimed);
    let aid1 = claim1.attempt_id.unwrap();
    let nonce1 = claim1.wake_nonce.unwrap();
    wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid1.clone(),
            attachment_id: att.attachment_id.clone(),
            binding_revision: att.binding_revision,
            owner_epoch: att.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();

    // Rebind attachment removing `consumer` (or with requires_reopen=true) while aid1 is dispatching!
    let reb = session_rebind(
        &paths,
        &op,
        &SessionRebindRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att.attachment_id.clone(),
            binding_revision: att.binding_revision,
            owner_epoch: att.owner_epoch,
            consumer_ids: vec![consumer.to_string()],
            requires_reopen: true,
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(reb.binding_revision, 2);

    // Attempt aid1 MUST be reconciled to interrupted, and even confirming with the NEW binding_revision
    // is fenced with StaleBindingRevision!
    let stale_rev_err = wake_confirm(
        &paths,
        &op,
        &WakeConfirmRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid1.clone(),
            attachment_id: att.attachment_id.clone(),
            binding_revision: reb.binding_revision,
            owner_epoch: att.owner_epoch,
            observed_evidence: ObservedEvidence::HostTurnStarted,
            correlation: ConfirmationCorrelation {
                session_id: sr.session_id.clone(),
                wake_nonce: Some(nonce1),
                host_turn_id: Some("t-stale".to_string()),
            },
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(stale_rev_err.code, ErrorCode::StaleBindingRevision);

    // Rebind without requires_reopen back to `consumer` clears requires_reopen so wake_claim checks
    // the interrupted gate directly!
    let reb_clear = session_rebind(
        &paths,
        &op,
        &SessionRebindRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att.attachment_id.clone(),
            binding_revision: reb.binding_revision,
            owner_epoch: att.owner_epoch,
            consumer_ids: vec![consumer.to_string()],
            requires_reopen: false,
        },
        clock.now(),
    )
    .unwrap();
    let blocked_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att.attachment_id.clone(),
            binding_revision: reb_clear.binding_revision,
            owner_epoch: att.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(
        blocked_claim.code,
        ErrorCode::WakeInterruptedRecoveryRequired
    );

    // 4. Finding #7 & Opus N1: wake_recover(Retry) grants a single-use exemption consumed at
    //    `wake_mark_dispatching` (NOT at `wake_claim`), so unsent release preserves the operator retry!
    session_detach(
        &paths,
        &op,
        &SessionDetachRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att.attachment_id.clone(),
            binding_revision: reb_clear.binding_revision,
            owner_epoch: att.owner_epoch,
            reason: None,
        },
        clock.now(),
    )
    .unwrap();
    let att2 = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr.clone(),
            consumer_ids: vec![consumer.to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    assert!(att2.baselines[consumer].wake_baseline_id >= d1);

    let rec = wake_recover(
        &paths,
        &op,
        &WakeRecoverRequest {
            expected_store_incarnation_id: inc.clone(),
            consumer_id: consumer.to_string(),
            attempt_id: aid1.clone(),
            disposition: RecoverDisposition::Retry,
            verified_old_sender_stopped: true,
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(rec.state, AttemptState::RecoveredRetried);
    assert_eq!(rec.requeued_delivery_ids, Some(vec![d1]));

    // First claim succeeds for d1 despite d1 <= wake_baseline_id!
    let retry_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(retry_claim.claimed);
    assert_eq!(retry_claim.delivery_ids, vec![d1]);

    // Release unsent BEFORE mark_dispatching -> retry exemption is PRESERVED (Opus N1)!
    wake_release_unsent(
        &paths,
        &op,
        &WakeReleaseUnsentRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: retry_claim.attempt_id.unwrap(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            reason: "release_before_dispatch".to_string(),
        },
        clock.now(),
    )
    .unwrap();
    let second_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(second_claim.claimed);
    assert_eq!(second_claim.delivery_ids, vec![d1]);
    // Releasing unsent AFTER `wake_mark_dispatching` (proven unsent post-await revalidation failure)
    // MUST still preserve the retry exemption (Codex P2 4956846504), so a third claim succeeds!
    let second_aid = second_claim.attempt_id.unwrap();
    wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: second_aid.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();
    wake_release_unsent(
        &paths,
        &op,
        &WakeReleaseUnsentRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: second_aid,
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            reason: "release_after_dispatch_intent".to_string(),
        },
        clock.now(),
    )
    .unwrap();
    let third_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(third_claim.claimed);
    assert_eq!(third_claim.delivery_ids, vec![d1]);
    // Once submitted (`wake_report(Admitted)`), the retry exemption IS consumed!
    let third_aid = third_claim.attempt_id.unwrap();
    let third_nonce = third_claim.wake_nonce.unwrap();
    wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: third_aid.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();
    wake_report(
        &paths,
        &op,
        &WakeReportRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: third_aid.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            outcome: WakeReportOutcome::Admitted,
            observed_evidence: Some(ObservedEvidence::HostEnqueueAccepted),
            host_ref: None,
            error_code: None,
            reason: None,
            stop_session: false,
        },
        clock.now(),
    )
    .unwrap();
    wake_confirm(
        &paths,
        &op,
        &WakeConfirmRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: third_aid,
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            observed_evidence: ObservedEvidence::PayloadMarkerObserved,
            correlation: ConfirmationCorrelation {
                session_id: sr.session_id.clone(),
                wake_nonce: Some(third_nonce),
                host_turn_id: Some("t-retry-ok".to_string()),
            },
        },
        clock.now(),
    )
    .unwrap();
    let fourth_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(!fourth_claim.claimed);

    // 5. Finding #9: ACK between wake_claim and wake_mark_dispatching drops the attempt cleanly
    //    and returns still-unacked batch siblings to pending.
    let d_ack = publish_event(
        &paths,
        consumer,
        "k-ack-race-1",
        "Acked before dispatch",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let d_keep = publish_event(
        &paths,
        consumer,
        "k-ack-race-2",
        "Still pending sibling",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let batch_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(batch_claim.delivery_ids, vec![d_ack, d_keep]);
    store::ack(&paths, &op, &inc, consumer, &[d_ack], clock.now()).unwrap();
    let md = wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: batch_claim.attempt_id.unwrap(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(md.state, AttemptState::Dropped);
    assert_eq!(md.reason.as_deref(), Some("acked_before_dispatch"));

    let keep_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(keep_claim.claimed);
    assert_eq!(keep_claim.delivery_ids, vec![d_keep]);
    let keep_aid = keep_claim.attempt_id.unwrap();
    let keep_nonce = keep_claim.wake_nonce.unwrap();

    // 6. Finding #4: Service-side confirmation/dispatch timeout while attachment stays alive!
    wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: keep_aid.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();
    wake_report(
        &paths,
        &op,
        &WakeReportRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: keep_aid.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            outcome: WakeReportOutcome::Admitted,
            observed_evidence: Some(ObservedEvidence::HostEnqueueAccepted),
            host_ref: None,
            error_code: None,
            reason: None,
            stop_session: false,
        },
        clock.now(),
    )
    .unwrap();

    // Heartbeat past default confirmation_timeout_seconds (120s) while keeping att2 alive!
    for step in [50, 50, 30] {
        clock.advance(Duration::seconds(step));
        session_heartbeat(
            &paths,
            &op,
            &SessionHeartbeatRequest {
                expected_store_incarnation_id: inc.clone(),
                attachment_id: att2.attachment_id.clone(),
                binding_revision: att2.binding_revision,
                owner_epoch: att2.owner_epoch,
                local_readiness: Some(LocalReadiness::Ready),
                guard_reason: None,
                surface_visibility: None,
                request_ownership: false,
                lease_ttl_seconds: Some(60),
            },
            clock.now(),
        )
        .unwrap();
    }
    let late_conf = wake_confirm(
        &paths,
        &op,
        &WakeConfirmRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: keep_aid.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            observed_evidence: ObservedEvidence::HostTurnStarted,
            correlation: ConfirmationCorrelation {
                session_id: sr.session_id.clone(),
                wake_nonce: Some(keep_nonce),
                host_turn_id: Some("too-late".to_string()),
            },
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(late_conf.code, ErrorCode::StaleAttempt);

    // Next publish & claim on the same alive attachment works, then Dispatching times out -> Interrupted!
    let d_timeout_dispatch = publish_event(
        &paths,
        consumer,
        "k-dispatch-to",
        "Dispatch timeout",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let dt_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(dt_claim.claimed);
    assert_eq!(dt_claim.delivery_ids, vec![d_timeout_dispatch]);
    let dt_aid = dt_claim.attempt_id.unwrap();
    wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: dt_aid.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();
    for step in [50, 50, 30] {
        clock.advance(Duration::seconds(step));
        session_heartbeat(
            &paths,
            &op,
            &SessionHeartbeatRequest {
                expected_store_incarnation_id: inc.clone(),
                attachment_id: att2.attachment_id.clone(),
                binding_revision: att2.binding_revision,
                owner_epoch: att2.owner_epoch,
                local_readiness: Some(LocalReadiness::Ready),
                guard_reason: None,
                surface_visibility: None,
                request_ownership: false,
                lease_ttl_seconds: Some(60),
            },
            clock.now(),
        )
        .unwrap();
    }
    let after_dispatch_to = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(
        after_dispatch_to.code,
        ErrorCode::WakeInterruptedRecoveryRequired
    );
    wake_recover(
        &paths,
        &op,
        &WakeRecoverRequest {
            expected_store_incarnation_id: inc.clone(),
            consumer_id: consumer.to_string(),
            attempt_id: dt_aid,
            disposition: RecoverDisposition::Dismiss,
            verified_old_sender_stopped: true,
        },
        clock.now(),
    )
    .unwrap();

    // 7. Finding #3: wake_suppressions coalesces repeated tuples (incrementing repeat_count),
    //    and prune_dedupe cleans old rows!
    session_heartbeat(
        &paths,
        &op,
        &SessionHeartbeatRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            local_readiness: Some(LocalReadiness::Busy),
            guard_reason: Some("turn_active".to_string()),
            surface_visibility: None,
            request_ownership: false,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    let _d_sup = publish_event(
        &paths,
        consumer,
        "k-sup-coalesce",
        "Suppressed",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    for _ in 0..5 {
        let def = wake_claim(
            &paths,
            &op,
            &WakeClaimRequest {
                expected_store_incarnation_id: inc.clone(),
                attachment_id: att2.attachment_id.clone(),
                binding_revision: att2.binding_revision,
                owner_epoch: att2.owner_epoch,
                consumer_id: consumer.to_string(),
                occurrence_id: None,
                local_readiness: None,
                guard_reason: None,
                claim_ttl_seconds: None,
            },
            clock.now(),
        )
        .unwrap();
        assert!(!def.claimed);
        assert_eq!(def.defer_reason.as_deref(), Some("turn_active"));
    }
    let diag = wake_diagnostics(
        &paths,
        &op,
        &DiagnosticsQuery {
            consumer_id: Some(consumer.to_string()),
            session_ref: Some(sr.clone()),
            limit: Some(10),
        },
        clock.now(),
    )
    .unwrap();
    let busy_rows: Vec<_> = diag
        .suppressed_attempts
        .iter()
        .filter(|s| s.reason == "turn_active")
        .collect();
    assert_eq!(
        busy_rows.len(),
        1,
        "repeated suppressions must coalesce into 1 row"
    );
    assert_eq!(busy_rows[0].repeat_count, 5);

    // Advance clock past dedupe retention (30 days) and prune -> old suppressions pruned!
    clock.advance(Duration::days(35));
    store::prune_dedupe(&paths, 30, false, clock.now()).unwrap();
    let diag_after_prune = wake_diagnostics(
        &paths,
        &op,
        &DiagnosticsQuery {
            consumer_id: Some(consumer.to_string()),
            session_ref: Some(sr.clone()),
            limit: Some(10),
        },
        clock.now(),
    )
    .unwrap();
    assert!(
        diag_after_prune.suppressed_attempts.is_empty(),
        "prune_dedupe must prune expired wake_suppressions rows"
    );

    // 8. Finding #16 & #18: restore_store clears stale wake_status on already-ACKed deliveries
    //    and populates settled_at on all terminal attempts.
    let att3 = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr.clone(),
            consumer_ids: vec![consumer.to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    let d_rst = publish_event(
        &paths,
        consumer,
        "k-restore-acked",
        "Restore acked",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let c_rst = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: att3.binding_revision,
            owner_epoch: att3.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(c_rst.claimed);
    store::ack(&paths, &op, &inc, consumer, &[d_rst], clock.now()).unwrap();
    let backup_path = tmp.path().join("backup-acked.sqlite");
    store::backup_store(&paths, &backup_path).unwrap();
    let restored_dir = TempDir::new().unwrap();
    let restored_paths = make_paths(&restored_dir);
    store::restore_store(&restored_paths, &backup_path).unwrap();

    let conn = rusqlite::Connection::open(&restored_paths.db_path).unwrap();
    let wake_status: String = conn
        .query_row(
            "SELECT wake_status FROM deliveries WHERE delivery_id = ?1",
            [d_rst as i64],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        wake_status, "not_eligible",
        "already-ACKed claimed delivery must not remain stuck in wake_status='claimed' after restore"
    );
    let missing_settled: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM wake_attempts WHERE state NOT IN ('claimed', 'dispatching', 'admitted') AND settled_at IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        missing_settled, 0,
        "every terminal wake_attempt must have settled_at populated"
    );
}

#[test]
fn finding6_reconnect_race_with_new_event_and_v2_to_v3_migration() {
    // Part A: Reconnect with replayed IDs racing concurrent publish of a new event.
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let op = CallerContext::local_operator(None).unwrap();
    let init = store::init_store(&paths, clock.now()).unwrap();
    let inc = init.store_incarnation_id;
    let sr = session_ref("s-reconn-race");
    let consumer = "fake:s-reconn-race";

    let att1 = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr.clone(),
            consumer_ids: vec![consumer.to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(10),
        },
        clock.now(),
    )
    .unwrap();
    let d_old = publish_event(
        &paths,
        consumer,
        "k-old-before-reconn",
        "Old event",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let old_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att1.attachment_id.clone(),
            binding_revision: att1.binding_revision,
            owner_epoch: att1.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    let old_aid = old_claim.attempt_id.unwrap();
    let old_nonce = old_claim.wake_nonce.unwrap();
    wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: old_aid.clone(),
            attachment_id: att1.attachment_id.clone(),
            binding_revision: att1.binding_revision,
            owner_epoch: att1.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();
    wake_confirm(
        &paths,
        &op,
        &WakeConfirmRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: old_aid,
            attachment_id: att1.attachment_id.clone(),
            binding_revision: att1.binding_revision,
            owner_epoch: att1.owner_epoch,
            observed_evidence: ObservedEvidence::PayloadMarkerObserved,
            correlation: ConfirmationCorrelation {
                session_id: sr.session_id.clone(),
                wake_nonce: Some(old_nonce),
                host_turn_id: Some("t-old".to_string()),
            },
        },
        clock.now(),
    )
    .unwrap();

    // Expire att1, then race reconnect (continuity_token) against publishing a new event.
    clock.advance(Duration::seconds(15));
    let now_race = clock.now();
    let (att2, d_new) = std::thread::scope(|s| {
        let p_reconn = paths.clone();
        let sr_reconn = sr.clone();
        let inc_reconn = inc.clone();
        let token = att1.continuity_token.clone();
        let h_reconn = s.spawn(move || {
            session_attach(
                &p_reconn,
                &CallerContext::local_operator(None).unwrap(),
                &SessionAttachRequest {
                    expected_store_incarnation_id: Some(inc_reconn),
                    session_ref: sr_reconn,
                    consumer_ids: vec![consumer.to_string()],
                    attach_mode: AttachMode::Reconnect,
                    continuity_token: Some(token),
                    handoff_token: None,
                    surface_mode: "interactive_tui".to_string(),
                    surface_visibility: SurfaceVisibility::ActiveView,
                    capabilities: Capabilities::interactive_wake_capable(),
                    local_readiness: LocalReadiness::Ready,
                    guard_reason: None,
                    lease_ttl_seconds: Some(60),
                },
                now_race,
            )
            .unwrap()
        });
        let p_pub = paths.clone();
        let h_pub = s.spawn(move || {
            publish_event(
                &p_pub,
                consumer,
                "k-new-during-reconn",
                "New event during reconnect",
                TargetScope::Consumer,
                None,
                now_race,
            )
        });
        (h_reconn.join().unwrap(), h_pub.join().unwrap())
    });
    assert_eq!(att2.session_lease, SessionLeaseRole::Owner);
    assert!(d_new > d_old);
    let race_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att2.attachment_id.clone(),
            binding_revision: att2.binding_revision,
            owner_epoch: att2.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(race_claim.claimed);
    assert_eq!(race_claim.delivery_ids, vec![d_new]);

    // Part B: Genuine schema v2 -> v3 migration test (Finding #6 & #8).
    // Seed an authentic schema v2 SQLite DB with deliveries and timers, then verify:
    // 1. Read-only status & wake_diagnostics leave user_version == 2.
    // 2. Write with mismatched expected_store_incarnation_id fails closed and leaves user_version == 2.
    // 3. First valid wake write op (session_clear_stop) migrates cleanly to v3, preserving
    //    store_incarnation_id, deliveries, and timers.
    let v2_tmp = TempDir::new().unwrap();
    let v2_paths = make_paths(&v2_tmp);
    let v2_init = store::init_store(&v2_paths, clock.now()).unwrap();
    let v2_inc = v2_init.store_incarnation_id;
    let d_v2 = publish_event(
        &v2_paths,
        "fake:v2",
        "k-v2-legacy",
        "Legacy v2 delivery",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let t_v2 = timers::schedule(
        &v2_paths,
        &op,
        &ScheduleTimerInput {
            request_id: "req-v2-legacy".to_string(),
            consumer_id: "fake:v2".to_string(),
            pinned_session_ref: None,
            schedule_spec: ScheduleSpec::Relative { delay_seconds: 600 },
            grace_seconds: 60,
            expire_spec: ExpireSpec::None,
            requested_policy: Policy::WakeIfOpen,
            allow_late_open_wake: false,
            payload: TimerPayloadInput {
                kind: "timer.fired".to_string(),
                subject_ref: "opaque:v2-timer".to_string(),
                summary: "Legacy v2 timer".to_string(),
                details: Map::new(),
            },
        },
        clock.now(),
    )
    .unwrap();
    // Downgrade the fresh DB cleanly to authentic schema v2 by dropping v3 tables and setting version = 2.
    {
        let conn = rusqlite::Connection::open(&v2_paths.db_path).unwrap();
        conn.execute_batch(
            "
            DROP TABLE wake_retry_exemptions;
            DROP TABLE wake_suppressions;
            DROP TABLE wake_handoffs;
            DROP TABLE wake_attempt_deliveries;
            DROP TABLE wake_attempts;
            DROP TABLE attachment_baselines;
            DROP TABLE attachments;
            DROP TABLE session_leases;
            UPDATE store_meta SET schema_version = 2 WHERE singleton = 1;
            PRAGMA user_version = 2;
            ",
        )
        .unwrap();
    }

    // 1. Read-only status & wake_diagnostics must NOT mutate schema v2!
    let st_v2 = store::status(&v2_paths, &op).unwrap();
    assert_eq!(st_v2.schema_version, Some(Some(2)));
    assert_eq!(st_v2.store_incarnation_id, Some(Some(v2_inc.clone())));
    let diag_v2 =
        wake_diagnostics(&v2_paths, &op, &DiagnosticsQuery::default(), clock.now()).unwrap();
    assert_eq!(diag_v2.store_incarnation_id, Some(Some(v2_inc.clone())));
    assert!(diag_v2.sessions.is_empty());
    let uv_after_ro: i64 = rusqlite::Connection::open(&v2_paths.db_path)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(uv_after_ro, 2);

    // 2. Write with mismatched incarnation must fail closed and NOT mutate schema v2!
    let bad_inc_err = session_clear_stop(
        &v2_paths,
        &op,
        "01940000-0000-7000-8000-999999999999",
        &session_ref("v2"),
        ClearStopSource::OperatorClear,
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(bad_inc_err.code, ErrorCode::StoreIdentityMismatch);
    let uv_after_bad: i64 = rusqlite::Connection::open(&v2_paths.db_path)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(uv_after_bad, 2);

    // 3. Valid wake write op migrates cleanly to v3 while preserving incarnation, deliveries, and timers!
    let clear_missing = session_clear_stop(
        &v2_paths,
        &op,
        &v2_inc,
        &session_ref("v2"),
        ClearStopSource::OperatorClear,
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(clear_missing.code, ErrorCode::NotFound);

    let uv_after_write: i64 = rusqlite::Connection::open(&v2_paths.db_path)
        .unwrap()
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(uv_after_write, SCHEMA_VERSION as i64);

    let st_v3 = store::status(&v2_paths, &op).unwrap();
    assert_eq!(st_v3.schema_version, Some(Some(SCHEMA_VERSION)));
    assert_eq!(st_v3.store_incarnation_id, Some(Some(v2_inc)));
    let inbox_v3 = store::inbox(
        &v2_paths,
        &op,
        &InboxQuery {
            consumer_id: "fake:v2".to_string(),
            after_cursor: 0,
            up_to_cursor: None,
            limit: 10,
            include_acked: false,
        },
    )
    .unwrap();
    let deliveries_v3 = inbox_v3.deliveries.unwrap();
    assert_eq!(deliveries_v3.len(), 1);
    assert_eq!(deliveries_v3[0].delivery_id, d_v2);
    let timer_v3 = timers::show(&v2_paths, &op, &t_v2.timer_id, None).unwrap();
    assert_eq!(timer_v3.timer.unwrap().timer_id, t_v2.timer_id);
}

#[test]
fn codex_round2_regressions_reconnect_inflight_draft_optin_timer_deadline_and_session_scope() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let op = CallerContext::local_operator(None).unwrap();
    let init = store::init_store(&paths, clock.now()).unwrap();
    let inc = init.store_incarnation_id;

    // 1. Uninterrupted transport reconnect re-anchors in-flight admitted attempts to new binding_revision.
    let sr1 = session_ref("s-codex-reconn");
    let c1 = "fake:s-codex-reconn";
    let att1 = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr1.clone(),
            consumer_ids: vec![c1.to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    let d1 = publish_event(
        &paths,
        c1,
        "k-codex-reconn",
        "Reconnect inflight",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let cl1 = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att1.attachment_id.clone(),
            binding_revision: att1.binding_revision,
            owner_epoch: att1.owner_epoch,
            consumer_id: c1.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    let aid1 = cl1.attempt_id.unwrap();
    let nonce1 = cl1.wake_nonce.unwrap();
    wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid1.clone(),
            attachment_id: att1.attachment_id.clone(),
            binding_revision: att1.binding_revision,
            owner_epoch: att1.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();
    wake_report(
        &paths,
        &op,
        &WakeReportRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid1.clone(),
            attachment_id: att1.attachment_id.clone(),
            binding_revision: att1.binding_revision,
            owner_epoch: att1.owner_epoch,
            outcome: WakeReportOutcome::Admitted,
            observed_evidence: Some(ObservedEvidence::HostEnqueueAccepted),
            host_ref: None,
            error_code: None,
            reason: None,
            stop_session: false,
        },
        clock.now(),
    )
    .unwrap();

    // Reconnect BEFORE lease expires -> binding_revision advances to 2 and healthy admitted attempt confirms!
    clock.advance(Duration::seconds(5));
    let reconn = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr1.clone(),
            consumer_ids: vec![c1.to_string()],
            attach_mode: AttachMode::Reconnect,
            continuity_token: Some(att1.continuity_token),
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(reconn.binding_revision, 2);
    assert_eq!(reconn.owner_epoch, att1.owner_epoch);
    let conf = wake_confirm(
        &paths,
        &op,
        &WakeConfirmRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid1,
            attachment_id: reconn.attachment_id,
            binding_revision: reconn.binding_revision,
            owner_epoch: reconn.owner_epoch,
            observed_evidence: ObservedEvidence::PayloadMarkerObserved,
            correlation: ConfirmationCorrelation {
                session_id: sr1.session_id.clone(),
                wake_nonce: Some(nonce1),
                host_turn_id: Some("t-reconn-ok".to_string()),
            },
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(conf.confirmed_delivery_ids, vec![d1]);

    // 2. WakeAdapter honors operator `allow_wake_without_draft_guard` for DraftUnknown readiness!
    let sr2 = session_ref("s-codex-draft");
    let c2 = "fake:s-codex-draft";
    let mut host = FakeHost::ready(&sr2.session_id);
    host.capabilities.draft_detection = false;
    host.snapshot.local_readiness = LocalReadiness::DraftUnknown;
    let (mut adapter, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr2.clone(),
        vec![c2.to_string()],
        host,
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    let d2 = publish_event(
        &paths,
        c2,
        "k-codex-draft",
        "Draft opt-in test",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    // Without operator policy -> adapter defers cleanly.
    match adapter.try_wake(c2, None, None).unwrap() {
        AdapterWakeResult::Deferred { .. } => {}
        other => panic!("expected deferred without policy, got {other:?}"),
    }
    // Operator enables allow_wake_without_draft_guard for this surface -> adapter wakes & confirms!
    let mut cfg = agent_wake::config::ProfileConfig::load_optional(&paths.config_path).unwrap();
    cfg.wake_surface_policies
        .push(agent_wake::config::WakeSurfacePolicyConfig {
            harness: sr2.harness.clone(),
            host_profile: sr2.host_profile.clone(),
            surface_mode: "interactive_tui".to_string(),
            allow_wake_without_draft_guard: true,
            allow_headless_owned: false,
        });
    cfg.save_private(&paths).unwrap();
    match adapter.try_wake(c2, None, None).unwrap() {
        AdapterWakeResult::ConfirmedAndSettled { delivery_ids, .. } => {
            assert_eq!(delivery_ids, vec![d2]);
        }
        other => panic!("expected confirmed with draft-blind policy, got {other:?}"),
    }

    // 3. Deferred timer delivery past `grace_until` (allow_late_open_wake = false) is NOT woken late;
    //    it is downgraded to `not_eligible` and preserved unread in inbox.
    let sr3 = session_ref("s-codex-timer");
    let c3 = "fake:s-codex-timer";
    let att3 = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr3.clone(),
            consumer_ids: vec![c3.to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(600),
        },
        clock.now(),
    )
    .unwrap();
    let _t = timers::schedule(
        &paths,
        &op,
        &ScheduleTimerInput {
            request_id: "req-codex-late-grace".to_string(),
            consumer_id: c3.to_string(),
            pinned_session_ref: Some(sr3.clone()),
            schedule_spec: ScheduleSpec::Relative { delay_seconds: 10 },
            grace_seconds: 30,
            expire_spec: ExpireSpec::None,
            requested_policy: Policy::WakeIfOpen,
            allow_late_open_wake: false,
            payload: TimerPayloadInput {
                kind: "reminder".to_string(),
                subject_ref: "opaque:late-grace".to_string(),
                summary: "Time-sensitive check".to_string(),
                details: Map::new(),
            },
        },
        clock.now(),
    )
    .unwrap();
    // Fire timer on time at t + 10s (grace_until = t + 40s), then advance to t + 100s (past grace)!
    clock.advance(Duration::seconds(10));
    let tick = agent_wake::scheduler::tick_due_timers(&paths, clock.now()).unwrap();
    assert_eq!(tick.fired.len(), 1);
    let timer_did = tick.fired[0].delivery_id;
    clock.advance(Duration::seconds(90));

    let late_claim = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: att3.binding_revision,
            owner_epoch: att3.owner_epoch,
            consumer_id: c3.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(
        !late_claim.claimed,
        "past-grace timer delivery must not wake late"
    );
    let inbox3 = store::inbox(
        &paths,
        &op,
        &InboxQuery {
            consumer_id: c3.to_string(),
            after_cursor: 0,
            up_to_cursor: None,
            limit: 10,
            include_acked: false,
        },
    )
    .unwrap();
    let dels3 = inbox3.deliveries.unwrap();
    assert_eq!(dels3.len(), 1);
    assert_eq!(dels3[0].delivery_id, timer_did);
    assert_eq!(dels3[0].wake_status, WakeStatus::NotEligible);

    // 4. Consumer-restricted BoundAdapter without fixed session_ref cannot stop/clear_stop
    //    another consumer's session in the same harness!
    let adapter_a =
        CallerContext::bound_adapter("fake-host", Some(vec![c1.to_string()]), None).unwrap();
    let stop_other_err =
        wake::session_stop(&paths, &adapter_a, &inc, &sr3, Some("cross"), clock.now()).unwrap_err();
    assert_eq!(stop_other_err.code, ErrorCode::ConsumerUnauthorized);

    // Operator stops sr3, then adapter_a cannot clear_stop on sr3 either!
    wake::session_stop(&paths, &op, &inc, &sr3, Some("op_stop"), clock.now()).unwrap();
    let clear_other_err = session_clear_stop(
        &paths,
        &adapter_a,
        &inc,
        &sr3,
        ClearStopSource::HumanTurn,
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(clear_other_err.code, ErrorCode::ConsumerUnauthorized);

    // Adapter A CAN still stop & clear_stop its OWN consumer's session sr1!
    wake::session_stop(
        &paths,
        &adapter_a,
        &inc,
        &sr1,
        Some("own_stop"),
        clock.now(),
    )
    .unwrap();
    session_clear_stop(
        &paths,
        &adapter_a,
        &inc,
        &sr1,
        ClearStopSource::HumanTurn,
        clock.now(),
    )
    .unwrap();

    // Opus N4: Consumer-restricted BoundAdapter without fixed session_ref is also denied
    // session_heartbeat and session_detach on another consumer's session (sr3)!
    let hb_other_err = session_heartbeat(
        &paths,
        &adapter_a,
        &SessionHeartbeatRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: att3.binding_revision,
            owner_epoch: att3.owner_epoch,
            local_readiness: Some(LocalReadiness::Busy),
            guard_reason: Some("cross".to_string()),
            surface_visibility: None,
            request_ownership: false,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(hb_other_err.code, ErrorCode::ConsumerUnauthorized);

    let detach_other_err = session_detach(
        &paths,
        &adapter_a,
        &SessionDetachRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: att3.binding_revision,
            owner_epoch: att3.owner_epoch,
            reason: None,
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(detach_other_err.code, ErrorCode::ConsumerUnauthorized);

    // Opus N2: Rebind that ADDS a second consumer ([c3] -> [c3, c1]) without requires_reopen
    // keeps c3's healthy admitted attempt confirmable at the new binding_revision!
    session_clear_stop(
        &paths,
        &op,
        &inc,
        &sr3,
        ClearStopSource::OperatorClear,
        clock.now(),
    )
    .unwrap();
    let d3_keep = publish_event(
        &paths,
        c3,
        "k-rebind-keep",
        "Keep admitted across consumer add",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let cl3 = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: att3.binding_revision,
            owner_epoch: att3.owner_epoch,
            consumer_id: c3.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    let aid3 = cl3.attempt_id.unwrap();
    let nonce3 = cl3.wake_nonce.unwrap();
    wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid3.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: att3.binding_revision,
            owner_epoch: att3.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();
    wake_report(
        &paths,
        &op,
        &WakeReportRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid3.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: att3.binding_revision,
            owner_epoch: att3.owner_epoch,
            outcome: WakeReportOutcome::Admitted,
            observed_evidence: Some(ObservedEvidence::HostEnqueueAccepted),
            host_ref: None,
            error_code: None,
            reason: None,
            stop_session: false,
        },
        clock.now(),
    )
    .unwrap();
    let reb_add = session_rebind(
        &paths,
        &op,
        &SessionRebindRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: att3.binding_revision,
            owner_epoch: att3.owner_epoch,
            consumer_ids: vec![c3.to_string(), c1.to_string()],
            requires_reopen: false,
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(reb_add.binding_revision, 2);

    // Codex P1 (4956846495): A BoundAdapter restricted to `[c1]` MUST be denied `session_rebind`
    // on `att3` (currently bound to `[c3, c1]`) even when requesting only `[c1]`, because it
    // lacks authority over the existing consumer `c3` being removed!
    let rebind_unauth_err = session_rebind(
        &paths,
        &adapter_a,
        &SessionRebindRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: reb_add.binding_revision,
            owner_epoch: att3.owner_epoch,
            consumer_ids: vec![c1.to_string()],
            requires_reopen: false,
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(rebind_unauth_err.code, ErrorCode::ConsumerUnauthorized);

    let conf3 = wake_confirm(
        &paths,
        &op,
        &WakeConfirmRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid3.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: reb_add.binding_revision,
            owner_epoch: att3.owner_epoch,
            observed_evidence: ObservedEvidence::PayloadMarkerObserved,
            correlation: ConfirmationCorrelation {
                session_id: sr3.session_id.clone(),
                wake_nonce: Some(nonce3),
                host_turn_id: Some("t-rebind-keep".to_string()),
            },
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(conf3.confirmed_delivery_ids, vec![d3_keep]);

    // Codex P2 (4960111748): Rebinding again while `aid3` is `confirmed` with `turn_outcome IS NULL`
    // (retaining `c3`, `requires_reopen=false`) MUST also re-anchor `aid3` to revision 3 so
    // `wake_turn_settled` succeeds (and persists `session_stopped` on Aborted)!
    let reb_after_confirm = session_rebind(
        &paths,
        &op,
        &SessionRebindRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att3.attachment_id.clone(),
            binding_revision: reb_add.binding_revision,
            owner_epoch: att3.owner_epoch,
            consumer_ids: vec![c3.to_string(), c1.to_string()],
            requires_reopen: false,
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(reb_after_confirm.binding_revision, 3);
    let settled3 = wake::wake_turn_settled(
        &paths,
        &op,
        &agent_wake::model::WakeTurnSettledRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid3,
            attachment_id: att3.attachment_id.clone(),
            binding_revision: reb_after_confirm.binding_revision,
            owner_epoch: att3.owner_epoch,
            turn_outcome: TurnOutcome::Aborted,
            reason: Some("aborted_after_rebind".to_string()),
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(settled3.turn_outcome, TurnOutcome::Aborted);
    let hb_stopped = session_heartbeat(
        &paths,
        &op,
        &SessionHeartbeatRequest {
            expected_store_incarnation_id: inc,
            attachment_id: att3.attachment_id,
            binding_revision: reb_after_confirm.binding_revision,
            owner_epoch: att3.owner_epoch,
            local_readiness: None,
            guard_reason: None,
            surface_visibility: None,
            request_ownership: false,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    assert!(hb_stopped.session_stopped);
}

#[test]
fn codex_p1_adapter_revalidates_durable_stop_and_lease_guards_before_host_submit() {
    use agent_wake::adapter::{HostSnapshot, HostSubmission, WakeHost};
    use agent_wake::error::Result;

    struct HookHost<F: FnMut() -> Result<()>> {
        inner: FakeHost,
        hook: Option<F>,
    }
    impl<F: FnMut() -> Result<()>> WakeHost for HookHost<F> {
        fn capabilities(&self) -> Capabilities {
            self.inner.capabilities()
        }
        fn surface_mode(&self) -> &str {
            self.inner.surface_mode()
        }
        fn snapshot(&self) -> HostSnapshot {
            self.inner.snapshot()
        }
        fn on_after_mark_dispatching(&mut self) -> Result<()> {
            if let Some(mut f) = self.hook.take() {
                f()?;
            }
            Ok(())
        }
        fn submit_wake(&mut self, submission: HostSubmission) -> Result<HostSubmitOutcome> {
            self.inner.submit_wake(submission)
        }
    }

    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let op = CallerContext::local_operator(None).unwrap();
    let sr = session_ref("s-durable-reval");
    let consumer = "fake:durable-reval";

    // Case 1: External `session_stop` during `on_after_mark_dispatching` while host snapshot stays Ready
    // MUST release unsent and submit ZERO wakes to the host!
    let stop_paths = paths.clone();
    let stop_sr = sr.clone();
    let stop_clock = clock.clone();
    let inc_cell = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let inc_for_stop = inc_cell.clone();
    let host1 = HookHost {
        inner: FakeHost::ready(&sr.session_id),
        hook: Some(move || {
            let inc = inc_for_stop.lock().unwrap().clone();
            wake::session_stop(
                &stop_paths,
                &CallerContext::local_operator(None).unwrap(),
                &inc,
                &stop_sr,
                Some("external_stop_mid_flight"),
                stop_clock.now(),
            )?;
            Ok(())
        }),
    };
    let (mut ad1, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        host1,
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    *inc_cell.lock().unwrap() = ad1.store_incarnation_id.clone();

    let d1 = publish_event(
        &paths,
        consumer,
        "k-dur-reval-stop",
        "Stop mid-flight",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    match ad1.try_wake(consumer, None, None).unwrap() {
        AdapterWakeResult::ReleasedUnsent {
            reason,
            delivery_ids,
            ..
        } => {
            assert_eq!(reason, "session_stopped_mid_flight");
            assert_eq!(delivery_ids, vec![d1]);
        }
        other => panic!("expected ReleasedUnsent on mid-flight session_stop, got {other:?}"),
    }
    assert_eq!(
        ad1.host.inner.submissions.len(),
        0,
        "host submit_wake MUST NOT run after durable session_stop"
    );

    // Clear stop and detach cleanly before Case 2.
    let inc = ad1.store_incarnation_id.clone();
    session_clear_stop(
        &paths,
        &op,
        &inc,
        &sr,
        ClearStopSource::OperatorClear,
        clock.now(),
    )
    .unwrap();
    ad1.detach(None).unwrap();

    // Case 2: Owner lease expires during `on_after_mark_dispatching` while host snapshot stays Ready
    // MUST fail closed with StaleOwnerEpoch/StaleBindingRevision and submit ZERO wakes to the host!
    let adv_clock = clock.clone();
    let host2 = HookHost {
        inner: FakeHost::ready(&sr.session_id),
        hook: Some(move || {
            adv_clock.advance(Duration::seconds(61));
            Ok(())
        }),
    };
    let (mut ad2, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        host2,
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();
    publish_event(
        &paths,
        consumer,
        "k-dur-reval-lease",
        "Lease expiry mid-flight",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    let err = ad2.try_wake(consumer, None, None).unwrap_err();
    assert!(
        matches!(
            err.code,
            ErrorCode::StaleOwnerEpoch | ErrorCode::StaleBindingRevision | ErrorCode::StaleAttempt
        ),
        "expected fencing error after lease expiry mid-flight, got {:?}",
        err.code
    );
    assert_eq!(
        ad2.host.inner.submissions.len(),
        0,
        "host submit_wake MUST NOT run after durable lease expiry"
    );

    // Codex P2 (4960166790): A session-unbound BoundAgent (`session_ref: None`) MUST NOT bypass
    // VisibilityScope::ConsumerOnly in `wake_diagnostics` by passing an arbitrary `session_ref` filter!
    let pinned_id = publish_event(
        &paths,
        consumer,
        "k-pinned-secret",
        "Pinned to sr",
        TargetScope::Session(sr.clone()),
        None,
        clock.now(),
    );
    let unbound_agent =
        CallerContext::bound_direct(consumer, None, None, Policy::WakeIfOpen).unwrap();
    let diag_err = wake_diagnostics(
        &paths,
        &unbound_agent,
        &DiagnosticsQuery {
            consumer_id: Some(consumer.to_string()),
            session_ref: Some(sr.clone()),
            limit: None,
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(diag_err.code, ErrorCode::SessionMismatch);

    // With session_ref: None, the session-unbound BoundAgent succeeds but MUST NOT see `pinned_id`
    // in pending_work, in_flight_attempt, interrupted_attempts, last_confirmation, OR suppressed_attempts!
    // Attach a ready owner on sr, confirm a wake for pinned_id (and also trigger a suppression on pinned_id)
    // to prove NONE of the attempt sections leak pinned_id to `unbound_agent`.
    let sr_pin = session_ref("s-diag-pin-isolation");
    let att_pin = session_attach(
        &paths,
        &op,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr_pin.clone(),
            consumer_ids: vec![consumer.to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Busy,
            guard_reason: Some("busy_pin".to_string()),
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    let pinned_id2 = publish_event(
        &paths,
        consumer,
        "k-pinned-secret-2",
        "Pinned to sr_pin",
        TargetScope::Session(sr_pin.clone()),
        None,
        clock.now(),
    );
    // Busy claim records a suppression containing pinned_id2.
    let busy_def = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att_pin.attachment_id.clone(),
            binding_revision: att_pin.binding_revision,
            owner_epoch: att_pin.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(!busy_def.claimed);

    // Become ready, claim + confirm pinned_id2 -> populates last_confirmation with pinned_id2.
    session_heartbeat(
        &paths,
        &op,
        &SessionHeartbeatRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att_pin.attachment_id.clone(),
            binding_revision: att_pin.binding_revision,
            owner_epoch: att_pin.owner_epoch,
            local_readiness: Some(LocalReadiness::Ready),
            guard_reason: None,
            surface_visibility: None,
            request_ownership: false,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    let cl_pin = wake_claim(
        &paths,
        &op,
        &WakeClaimRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att_pin.attachment_id.clone(),
            binding_revision: att_pin.binding_revision,
            owner_epoch: att_pin.owner_epoch,
            consumer_id: consumer.to_string(),
            occurrence_id: None,
            local_readiness: None,
            guard_reason: None,
            claim_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap();
    assert_eq!(cl_pin.delivery_ids, vec![pinned_id2]);
    let aid_pin = cl_pin.attempt_id.unwrap();
    let nonce_pin = cl_pin.wake_nonce.unwrap();
    wake_mark_dispatching(
        &paths,
        &op,
        &WakeMarkDispatchingRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid_pin.clone(),
            attachment_id: att_pin.attachment_id.clone(),
            binding_revision: att_pin.binding_revision,
            owner_epoch: att_pin.owner_epoch,
        },
        clock.now(),
    )
    .unwrap();
    wake_confirm(
        &paths,
        &op,
        &WakeConfirmRequest {
            expected_store_incarnation_id: inc.clone(),
            attempt_id: aid_pin,
            attachment_id: att_pin.attachment_id,
            binding_revision: att_pin.binding_revision,
            owner_epoch: att_pin.owner_epoch,
            observed_evidence: ObservedEvidence::PayloadMarkerObserved,
            correlation: ConfirmationCorrelation {
                session_id: sr_pin.session_id.clone(),
                wake_nonce: Some(nonce_pin),
                host_turn_id: Some("t-pin".to_string()),
            },
        },
        clock.now(),
    )
    .unwrap();

    let diag_ok = wake_diagnostics(
        &paths,
        &unbound_agent,
        &DiagnosticsQuery {
            consumer_id: Some(consumer.to_string()),
            session_ref: None,
            limit: None,
        },
        clock.now(),
    )
    .unwrap();
    assert!(
        diag_ok.pending_work.iter().all(|pw| {
            !pw.pending_delivery_ids.contains(&pinned_id)
                && !pw.pending_delivery_ids.contains(&pinned_id2)
        }),
        "session-unbound BoundAgent must not see session-pinned delivery in pending_work"
    );
    for s in &diag_ok.sessions {
        if let Some(a) = &s.in_flight_attempt {
            assert!(!a.delivery_ids.contains(&pinned_id) && !a.delivery_ids.contains(&pinned_id2));
        }
        for a in &s.interrupted_attempts {
            assert!(!a.delivery_ids.contains(&pinned_id) && !a.delivery_ids.contains(&pinned_id2));
        }
        if let Some(c) = &s.last_confirmation {
            assert!(!c.delivery_ids.contains(&pinned_id) && !c.delivery_ids.contains(&pinned_id2));
        }
    }
    for sup in &diag_ok.suppressed_attempts {
        assert!(!sup.delivery_ids.contains(&pinned_id) && !sup.delivery_ids.contains(&pinned_id2));
    }

    // Codex P2 (4964984531 + 7d37a25): Both unfiltered AND session-filtered diagnostics for a
    // session-unbound BoundAdapter (`session_ref: None`) MUST preserve ConsumerOnly delivery
    // visibility and exclude session-pinned delivery IDs across pending_work and all attempt sections!
    let unbound_adapter = CallerContext::BoundAdapter {
        harness: "fake-host".to_string(),
        allowed_consumers: Some(vec![consumer.to_string()]),
        session_ref: None,
    };
    for sf in [None, Some(sr_pin.clone()), Some(sr.clone())] {
        let diag_adapter = wake_diagnostics(
            &paths,
            &unbound_adapter,
            &DiagnosticsQuery {
                consumer_id: None,
                session_ref: sf,
                limit: None,
            },
            clock.now(),
        )
        .unwrap();
        assert!(diag_adapter.pending_work.iter().all(|pw| {
            !pw.pending_delivery_ids.contains(&pinned_id)
                && !pw.pending_delivery_ids.contains(&pinned_id2)
        }));
        for s in &diag_adapter.sessions {
            if let Some(a) = &s.in_flight_attempt {
                assert!(
                    !a.delivery_ids.contains(&pinned_id) && !a.delivery_ids.contains(&pinned_id2)
                );
            }
            for a in &s.interrupted_attempts {
                assert!(
                    !a.delivery_ids.contains(&pinned_id) && !a.delivery_ids.contains(&pinned_id2)
                );
            }
            if let Some(c) = &s.last_confirmation {
                assert!(
                    !c.delivery_ids.contains(&pinned_id) && !c.delivery_ids.contains(&pinned_id2)
                );
            }
        }
        for sup in &diag_adapter.suppressed_attempts {
            assert!(
                !sup.delivery_ids.contains(&pinned_id) && !sup.delivery_ids.contains(&pinned_id2)
            );
        }
    }

    // Codex P2 (4960237357): Two views on the SAME session bound to different consumers A and B
    // via separately restricted BoundAdapters MUST each be able to heartbeat and detach their OWN
    // attachment without the other standby view blocking them!
    let sr_shared = session_ref("s-two-adapters-same-session");
    let adapter_only_a = CallerContext::BoundAdapter {
        harness: "fake-host".to_string(),
        allowed_consumers: Some(vec!["fake:ca".to_string()]),
        session_ref: None,
    };
    let adapter_only_b = CallerContext::BoundAdapter {
        harness: "fake-host".to_string(),
        allowed_consumers: Some(vec!["fake:cb".to_string()]),
        session_ref: None,
    };
    let att_a = session_attach(
        &paths,
        &adapter_only_a,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr_shared.clone(),
            consumer_ids: vec!["fake:ca".to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    let att_b = session_attach(
        &paths,
        &adapter_only_b,
        &SessionAttachRequest {
            expected_store_incarnation_id: Some(inc.clone()),
            session_ref: sr_shared,
            consumer_ids: vec!["fake:cb".to_string()],
            attach_mode: AttachMode::OrdinaryReopen,
            continuity_token: None,
            handoff_token: None,
            surface_mode: "interactive_tui".to_string(),
            surface_visibility: SurfaceVisibility::ActiveView,
            capabilities: Capabilities::interactive_wake_capable(),
            local_readiness: LocalReadiness::Ready,
            guard_reason: None,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    // Owner A can still heartbeat its own attachment despite standby B being attached!
    session_heartbeat(
        &paths,
        &adapter_only_a,
        &SessionHeartbeatRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att_a.attachment_id.clone(),
            binding_revision: att_a.binding_revision,
            owner_epoch: att_a.owner_epoch,
            local_readiness: Some(LocalReadiness::Ready),
            guard_reason: None,
            surface_visibility: None,
            request_ownership: false,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap();
    // Adapter A is still denied heartbeating B's attachment!
    let cross_hb_err = session_heartbeat(
        &paths,
        &adapter_only_a,
        &SessionHeartbeatRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att_b.attachment_id.clone(),
            binding_revision: att_b.binding_revision,
            owner_epoch: att_b.owner_epoch,
            local_readiness: Some(LocalReadiness::Busy),
            guard_reason: None,
            surface_visibility: None,
            request_ownership: false,
            lease_ttl_seconds: Some(60),
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(cross_hb_err.code, ErrorCode::ConsumerUnauthorized);
    // And each adapter can detach its own attachment cleanly.
    session_detach(
        &paths,
        &adapter_only_b,
        &SessionDetachRequest {
            expected_store_incarnation_id: inc.clone(),
            attachment_id: att_b.attachment_id,
            binding_revision: att_b.binding_revision,
            owner_epoch: att_b.owner_epoch,
            reason: None,
        },
        clock.now(),
    )
    .unwrap();
    session_detach(
        &paths,
        &adapter_only_a,
        &SessionDetachRequest {
            expected_store_incarnation_id: inc,
            attachment_id: att_a.attachment_id,
            binding_revision: att_a.binding_revision,
            owner_epoch: att_a.owner_epoch,
            reason: None,
        },
        clock.now(),
    )
    .unwrap();
}

#[test]
fn p0_long_host_profile_surface_policy_and_post_await_headless_guard() {
    let tmp = TempDir::new().unwrap();
    let paths = make_paths(&tmp);
    let clock = FakeClock::new(t0());
    let op = CallerContext::local_operator(Some("op")).unwrap();
    let consumer = "fake:p0-hardening";

    // 1. WakeSurfacePolicyConfig.host_profile accepts up to 256 bytes (matching SessionRef)
    // and still rejects 257 bytes.
    let long_profile = "/Users/alice/workspace/clients/opencode/custom-profiles/workstation-primary/opencode-session-store.sqlite3";
    assert!(long_profile.len() > 64 && long_profile.len() <= 256);

    let mut cfg = agent_wake::config::ProfileConfig::default();
    cfg.wake_surface_policies
        .push(agent_wake::config::WakeSurfacePolicyConfig {
            harness: "fake-host".to_string(),
            host_profile: long_profile.to_string(),
            surface_mode: "interactive_tui".to_string(),
            allow_wake_without_draft_guard: true,
            allow_headless_owned: false,
        });
    cfg.wake_surface_policies
        .push(agent_wake::config::WakeSurfacePolicyConfig {
            harness: "fake-host".to_string(),
            host_profile: "x".repeat(256),
            surface_mode: "interactive_tui".to_string(),
            allow_wake_without_draft_guard: false,
            allow_headless_owned: false,
        });
    cfg.save_private(&paths).unwrap();

    let mut too_long_cfg = agent_wake::config::ProfileConfig::default();
    too_long_cfg
        .wake_surface_policies
        .push(agent_wake::config::WakeSurfacePolicyConfig {
            harness: "fake-host".to_string(),
            host_profile: "x".repeat(257),
            surface_mode: "interactive_tui".to_string(),
            allow_wake_without_draft_guard: false,
            allow_headless_owned: false,
        });
    assert_eq!(
        too_long_cfg.validate().unwrap_err().code,
        ErrorCode::InvalidPayload
    );

    // Attach a draft-blind host with the > 64-byte host_profile and verify the policy takes effect.
    let sr = SessionRef {
        harness: "fake-host".to_string(),
        host_profile: long_profile.to_string(),
        session_id: "sess-long-profile".to_string(),
    };
    let mut host = FakeHost::ready(&sr.session_id);
    host.capabilities.draft_detection = false;
    let (mut adapter, _) = WakeAdapter::attach(
        paths.clone(),
        op.clone(),
        sr.clone(),
        vec![consumer.to_string()],
        host,
        clock.clone(),
        AttachMode::OrdinaryReopen,
        None,
        None,
        Some(60),
    )
    .unwrap();

    let d1 = publish_event(
        &paths,
        consumer,
        "p0-long-profile-1",
        "wake with >64-byte host_profile policy",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    assert!(matches!(
        adapter.try_wake(consumer, None, None).unwrap(),
        AdapterWakeResult::ConfirmedAndSettled { .. }
    ));
    assert_eq!(adapter.host.submissions.len(), 1);
    store::ack(
        &paths,
        &op,
        &adapter.store_incarnation_id,
        consumer,
        &[d1],
        clock.now(),
    )
    .unwrap();

    // 2. Post-await revalidation must reject a mid-flight transition to SurfaceVisibility::HeadlessOwned
    // when allow_headless_owned is false, releasing unsent without calling submit_wake.
    let d2 = publish_event(
        &paths,
        consumer,
        "p0-headless-guard-1",
        "mid-flight transition to headless_owned",
        TargetScope::Consumer,
        None,
        clock.now(),
    );
    adapter.host.post_mark_visibility_override = Some(SurfaceVisibility::HeadlessOwned);
    let res = adapter.try_wake(consumer, None, None).unwrap();
    assert_eq!(
        res,
        AdapterWakeResult::ReleasedUnsent {
            attempt_id: match &res {
                AdapterWakeResult::ReleasedUnsent { attempt_id, .. } => attempt_id.clone(),
                other => panic!("expected ReleasedUnsent, got {:?}", other),
            },
            reason: "surface_headless_owned_unconfigured".to_string(),
            delivery_ids: vec![d2],
        }
    );
    assert_eq!(
        adapter.host.submissions.len(),
        1,
        "must not submit wake after mid-flight transition to HeadlessOwned when allow_headless_owned is false"
    );
    let shown = store::show(&paths, &op, consumer, d2)
        .unwrap()
        .delivery
        .unwrap();
    assert_eq!(shown.wake_status, WakeStatus::Pending);

    // 3. Once allow_headless_owned is explicitly enabled for this surface, the same mid-flight
    // transition to HeadlessOwned is permitted and reaches submit_wake.
    let mut cfg_allow =
        agent_wake::config::ProfileConfig::load_optional(&paths.config_path).unwrap();
    for p in &mut cfg_allow.wake_surface_policies {
        if p.host_profile == long_profile {
            p.allow_headless_owned = true;
        }
    }
    cfg_allow.save_private(&paths).unwrap();
    adapter.host.snapshot.surface_visibility = SurfaceVisibility::ActiveView;
    adapter.host.post_mark_visibility_override = Some(SurfaceVisibility::HeadlessOwned);
    assert!(matches!(
        adapter.try_wake(consumer, None, None).unwrap(),
        AdapterWakeResult::ConfirmedAndSettled { .. }
    ));
    assert_eq!(adapter.host.submissions.len(), 2);

    // 4. Mismatched incarnation on a v2 store in wake/session open path fails closed without
    // mutating user_version (preserving non-mutating check under single-open fast path).
    let tmp_v2 = TempDir::new().unwrap();
    let paths_v2 = ProfilePaths::resolve(Some(tmp_v2.path()), "v2only").unwrap();
    paths_v2.ensure_private_dirs().unwrap();
    {
        let conn = rusqlite::Connection::open(&paths_v2.db_path).unwrap();
        conn.execute_batch(
            r#"
CREATE TABLE store_meta (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    schema_version INTEGER NOT NULL,
    store_incarnation_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    dedupe_retained_since TEXT NOT NULL
);
INSERT INTO store_meta VALUES (1, 2, 'store_v2_untouched', '2026-12-16T12:00:00Z', '2026-11-16T12:00:00Z');
PRAGMA user_version = 2;
"#,
        )
        .unwrap();
    }
    let err = session_heartbeat(
        &paths_v2,
        &op,
        &SessionHeartbeatRequest {
            expected_store_incarnation_id: "store_wrong".to_string(),
            attachment_id: "att_missing".to_string(),
            binding_revision: 1,
            owner_epoch: 1,
            local_readiness: None,
            guard_reason: None,
            surface_visibility: None,
            request_ownership: false,
            lease_ttl_seconds: None,
        },
        clock.now(),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::StoreIdentityMismatch);
    let conn = rusqlite::Connection::open(&paths_v2.db_path).unwrap();
    let ver: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ver, 2, "mismatched wake op must not migrate v2 store to v3");
}
