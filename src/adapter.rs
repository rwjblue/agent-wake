use chrono::{DateTime, Duration, Utc};
use std::sync::{Arc, Mutex};

use crate::config::CallerContext;
use crate::error::{ApiError, ErrorCode, Result};
use crate::model::{
    AttachMode, AttemptState, Capabilities, ClearStopSource, ConfirmationCorrelation,
    LocalReadiness, ObservedEvidence, SessionAttachRequest, SessionAttachResponse,
    SessionDetachRequest, SessionDetachResponse, SessionHeartbeatRequest, SessionHeartbeatResponse,
    SessionLeaseRole, SessionRebindRequest, SessionRebindResponse, SessionRef, SurfaceVisibility,
    TurnOutcome, WakeClaimRequest, WakeConfirmRequest, WakeDeferRequest,
    WakeMarkDispatchingRequest, WakeReleaseUnsentRequest, WakeReportOutcome, WakeReportRequest,
    WakeTurnSettledRequest,
};
use crate::paths::ProfilePaths;
use crate::wake::{
    session_attach, session_clear_stop, session_detach, session_heartbeat, session_rebind,
    session_stop, wake_claim, wake_confirm, wake_defer, wake_mark_dispatching, wake_release_unsent,
    wake_report, wake_turn_settled, wake_verify_dispatching_guards,
};

/// Deterministic clock abstraction for host-neutral lease, claim, and guard testing.
pub trait Clock: Send + Sync {
    fn now(&self) -> DateTime<Utc>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

#[derive(Debug, Clone)]
pub struct FakeClock {
    current: Arc<Mutex<DateTime<Utc>>>,
}

impl FakeClock {
    pub fn new(initial: DateTime<Utc>) -> Self {
        Self {
            current: Arc::new(Mutex::new(initial)),
        }
    }

    pub fn advance(&self, delta: Duration) -> DateTime<Utc> {
        let mut guard = self.current.lock().expect("FakeClock poisoned");
        *guard += delta;
        *guard
    }

    pub fn set(&self, t: DateTime<Utc>) {
        let mut guard = self.current.lock().expect("FakeClock poisoned");
        *guard = t;
    }
}

impl Clock for FakeClock {
    fn now(&self) -> DateTime<Utc> {
        *self.current.lock().expect("FakeClock poisoned")
    }
}

/// Live local host snapshot inspected synchronously before and after every await boundary
/// (`docs/protocol.md` §5.3).
#[derive(Debug, Clone)]
pub struct HostSnapshot {
    pub session_id: String,
    pub surface_visibility: SurfaceVisibility,
    pub local_readiness: LocalReadiness,
    pub guard_reason: Option<String>,
    pub user_stopped: bool,
    pub local_reservation_held: bool,
}

/// Recorded crossing of a host's submit boundary (used by tests to prove zero duplicate or
/// unguarded submissions).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostSubmission {
    pub attempt_id: String,
    pub consumer_id: String,
    pub wake_nonce: String,
    pub delivery_ids: Vec<u64>,
    pub notice_text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostSubmitOutcome {
    Confirmed {
        observed_evidence: ObservedEvidence,
        host_turn_id: Option<String>,
        turn_outcome: TurnOutcome,
        include_wake_nonce: bool,
    },
    /// Host admitted the submission, then crashed before confirmation.
    CrashAfterAdmitted { host_ref: Option<String> },
    /// Host accepted the submission, confirmed it, then crashed before turn settlement.
    CrashAfterConfirmed {
        observed_evidence: ObservedEvidence,
        host_turn_id: Option<String>,
    },
    /// Host admitted the submission, then turn settled without ever observing confirmation
    /// evidence (e.g., Codex Scenario C where input was dropped by compaction/truncation).
    TurnSettledUnconfirmed {
        host_ref: Option<String>,
        turn_outcome: TurnOutcome,
        reason: String,
    },
    /// Host dropped the message before starting a turn (safe to return deliveries to `pending`).
    Dropped {
        error_code: String,
        reason: String,
        stop_session: bool,
    },
    /// Terminal host failure.
    Failed { error_code: String, reason: String },
}

/// Host-neutral boundary implemented by real harness adapters and `FakeHost`.
/// Contains zero harness-specific APIs.
pub trait WakeHost {
    fn capabilities(&self) -> Capabilities;
    fn surface_mode(&self) -> &str;
    fn snapshot(&self) -> HostSnapshot;

    /// Optional hook fired right after `wake.mark_dispatching` returns and immediately BEFORE
    /// synchronous post-await revalidation (lets tests inject mid-flight state changes or crashes).
    fn on_after_mark_dispatching(&mut self) -> Result<()> {
        Ok(())
    }

    fn reserve_local_slot(&mut self, _attempt_id: &str) -> Result<bool> {
        Ok(true)
    }

    fn release_local_slot(&mut self, _attempt_id: &str) {}

    fn submit_wake(&mut self, submission: HostSubmission) -> Result<HostSubmitOutcome>;
}

/// Fault-injectable in-memory host for deterministic protocol & concurrency tests.
#[derive(Debug, Clone)]
pub struct FakeHost {
    pub capabilities: Capabilities,
    pub surface_mode: String,
    pub snapshot: HostSnapshot,
    pub next_outcome: HostSubmitOutcome,
    pub post_mark_readiness_override: Option<(LocalReadiness, Option<String>)>,
    pub post_mark_session_id_override: Option<String>,
    pub post_mark_visibility_override: Option<SurfaceVisibility>,
    pub crash_after_mark_dispatching: bool,
    pub fail_next_submit: bool,
    pub submissions: Vec<HostSubmission>,
    pub reserved_attempt_id: Option<String>,
}

impl FakeHost {
    pub fn ready(session_id: impl Into<String>) -> Self {
        Self {
            capabilities: Capabilities::interactive_wake_capable(),
            surface_mode: "interactive_tui".to_string(),
            snapshot: HostSnapshot {
                session_id: session_id.into(),
                surface_visibility: SurfaceVisibility::ActiveView,
                local_readiness: LocalReadiness::Ready,
                guard_reason: None,
                user_stopped: false,
                local_reservation_held: false,
            },
            next_outcome: HostSubmitOutcome::Confirmed {
                observed_evidence: ObservedEvidence::PayloadMarkerObserved,
                host_turn_id: Some("turn_fake_1".to_string()),
                turn_outcome: TurnOutcome::Completed,
                include_wake_nonce: true,
            },
            post_mark_readiness_override: None,
            post_mark_session_id_override: None,
            post_mark_visibility_override: None,
            crash_after_mark_dispatching: false,
            fail_next_submit: false,
            submissions: Vec::new(),
            reserved_attempt_id: None,
        }
    }
}

impl WakeHost for FakeHost {
    fn capabilities(&self) -> Capabilities {
        self.capabilities.clone()
    }

    fn surface_mode(&self) -> &str {
        &self.surface_mode
    }

    fn snapshot(&self) -> HostSnapshot {
        self.snapshot.clone()
    }

    fn on_after_mark_dispatching(&mut self) -> Result<()> {
        if let Some((lr, reason)) = self.post_mark_readiness_override.take() {
            self.snapshot.local_readiness = lr;
            self.snapshot.guard_reason = reason;
        }
        if let Some(new_sid) = self.post_mark_session_id_override.take() {
            self.snapshot.session_id = new_sid;
        }
        if let Some(new_vis) = self.post_mark_visibility_override.take() {
            self.snapshot.surface_visibility = new_vis;
        }
        if self.crash_after_mark_dispatching {
            return Err(ApiError::new(
                ErrorCode::ServiceUnavailable,
                "Simulated adapter crash immediately after wake.mark_dispatching.",
            ));
        }
        Ok(())
    }

    fn reserve_local_slot(&mut self, attempt_id: &str) -> Result<bool> {
        if self.reserved_attempt_id.is_some() {
            return Ok(false);
        }
        self.reserved_attempt_id = Some(attempt_id.to_string());
        self.snapshot.local_reservation_held = true;
        Ok(true)
    }

    fn release_local_slot(&mut self, attempt_id: &str) {
        if self.reserved_attempt_id.as_deref() == Some(attempt_id) {
            self.reserved_attempt_id = None;
            self.snapshot.local_reservation_held = false;
        }
    }

    fn submit_wake(&mut self, submission: HostSubmission) -> Result<HostSubmitOutcome> {
        if self.fail_next_submit {
            self.fail_next_submit = false;
            return Err(ApiError::new(
                ErrorCode::ServiceUnavailable,
                "Simulated host submit_wake transport error.",
            ));
        }
        self.submissions.push(submission);
        Ok(self.next_outcome.clone())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdapterWakeResult {
    NoWork,
    Deferred {
        reason: String,
    },
    ReleasedUnsent {
        attempt_id: String,
        reason: String,
        delivery_ids: Vec<u64>,
    },
    ConfirmedAndSettled {
        attempt_id: String,
        delivery_ids: Vec<u64>,
        turn_outcome: TurnOutcome,
        unread_count: u64,
    },
    ConfirmedUnsettled {
        attempt_id: String,
        delivery_ids: Vec<u64>,
    },
    AdmittedCrashed {
        attempt_id: String,
        delivery_ids: Vec<u64>,
    },
    Unconfirmed {
        attempt_id: String,
        delivery_ids: Vec<u64>,
    },
    Dropped {
        attempt_id: String,
        delivery_ids: Vec<u64>,
    },
    Failed {
        attempt_id: String,
        delivery_ids: Vec<u64>,
    },
}

/// Host-neutral session adapter wrapping the exact §5.3 zero-TOCTOU wake protocol.
pub struct WakeAdapter<H: WakeHost, C: Clock> {
    pub paths: ProfilePaths,
    pub caller: CallerContext,
    pub session_ref: SessionRef,
    pub consumer_ids: Vec<String>,
    pub host: H,
    pub clock: C,
    pub store_incarnation_id: String,
    pub attachment_id: String,
    pub binding_revision: u64,
    pub owner_epoch: u64,
    pub continuity_token: String,
    pub role: SessionLeaseRole,
    pub session_stopped: bool,
}

impl<H: WakeHost, C: Clock> WakeAdapter<H, C> {
    #[allow(clippy::too_many_arguments)]
    pub fn attach(
        paths: ProfilePaths,
        caller: CallerContext,
        session_ref: SessionRef,
        consumer_ids: Vec<String>,
        host: H,
        clock: C,
        attach_mode: AttachMode,
        continuity_token: Option<String>,
        handoff_token: Option<String>,
        lease_ttl_seconds: Option<u64>,
    ) -> Result<(Self, SessionAttachResponse)> {
        let snap = host.snapshot();
        let req = SessionAttachRequest {
            expected_store_incarnation_id: None,
            session_ref: session_ref.clone(),
            consumer_ids: consumer_ids.clone(),
            attach_mode,
            continuity_token,
            handoff_token,
            surface_mode: host.surface_mode().to_string(),
            surface_visibility: snap.surface_visibility,
            capabilities: host.capabilities(),
            local_readiness: snap.local_readiness,
            guard_reason: snap.guard_reason,
            lease_ttl_seconds,
        };
        let resp = session_attach(&paths, &caller, &req, clock.now())?;
        let adapter = Self {
            paths,
            caller,
            session_ref,
            consumer_ids,
            host,
            clock,
            store_incarnation_id: resp.store_incarnation_id.clone(),
            attachment_id: resp.attachment_id.clone(),
            binding_revision: resp.binding_revision,
            owner_epoch: resp.owner_epoch,
            continuity_token: resp.continuity_token.clone(),
            role: resp.session_lease,
            session_stopped: resp.session_stopped,
        };
        Ok((adapter, resp))
    }

    pub fn heartbeat(
        &mut self,
        request_ownership: bool,
        lease_ttl_seconds: Option<u64>,
    ) -> Result<SessionHeartbeatResponse> {
        let snap = self.host.snapshot();
        let req = SessionHeartbeatRequest {
            expected_store_incarnation_id: self.store_incarnation_id.clone(),
            attachment_id: self.attachment_id.clone(),
            binding_revision: self.binding_revision,
            owner_epoch: self.owner_epoch,
            request_ownership,
            local_readiness: Some(snap.local_readiness),
            guard_reason: snap.guard_reason,
            surface_visibility: Some(snap.surface_visibility),
            lease_ttl_seconds,
        };
        let resp = session_heartbeat(&self.paths, &self.caller, &req, self.clock.now())?;
        self.owner_epoch = resp.owner_epoch;
        self.role = resp.session_lease;
        self.session_stopped = resp.session_stopped;
        Ok(resp)
    }

    pub fn rebind(
        &mut self,
        consumer_ids: Vec<String>,
        requires_reopen: bool,
    ) -> Result<SessionRebindResponse> {
        let req = SessionRebindRequest {
            expected_store_incarnation_id: self.store_incarnation_id.clone(),
            attachment_id: self.attachment_id.clone(),
            binding_revision: self.binding_revision,
            owner_epoch: self.owner_epoch,
            consumer_ids: consumer_ids.clone(),
            requires_reopen,
        };
        let resp = session_rebind(&self.paths, &self.caller, &req, self.clock.now())?;
        self.binding_revision = resp.binding_revision;
        self.owner_epoch = resp.owner_epoch;
        self.role = resp.session_lease;
        self.consumer_ids = consumer_ids;
        Ok(resp)
    }

    pub fn detach(&mut self, reason: Option<String>) -> Result<SessionDetachResponse> {
        let req = SessionDetachRequest {
            expected_store_incarnation_id: self.store_incarnation_id.clone(),
            attachment_id: self.attachment_id.clone(),
            binding_revision: self.binding_revision,
            owner_epoch: self.owner_epoch,
            reason,
        };
        session_detach(&self.paths, &self.caller, &req, self.clock.now())
    }

    pub fn stop(&mut self, reason: Option<&str>) -> Result<()> {
        session_stop(
            &self.paths,
            &self.caller,
            &self.store_incarnation_id,
            &self.session_ref,
            reason,
            self.clock.now(),
        )?;
        self.session_stopped = true;
        Ok(())
    }

    pub fn clear_stop(&mut self, source: ClearStopSource) -> Result<()> {
        session_clear_stop(
            &self.paths,
            &self.caller,
            &self.store_incarnation_id,
            &self.session_ref,
            source,
            self.clock.now(),
        )?;
        self.session_stopped = false;
        Ok(())
    }

    /// Executes the exact §5.3 single-flight, zero-TOCTOU wake protocol. Never ACKs deliveries.
    pub fn try_wake(
        &mut self,
        consumer_id: &str,
        occurrence_id: Option<String>,
        claim_ttl_seconds: Option<u64>,
    ) -> Result<AdapterWakeResult> {
        let pre = self.host.snapshot();
        if pre.user_stopped {
            self.stop(Some("user_stopped"))?;
            return Err(ApiError::new(
                ErrorCode::SessionStopped,
                "Host snapshot indicates session was stopped by user.",
            ));
        }
        let pre_policy = crate::config::ProfileConfig::load_optional(&self.paths.config_path)?
            .wake_surface_policy(
                &self.session_ref.harness,
                &self.session_ref.host_profile,
                self.host.surface_mode(),
            )
            .cloned();
        let pre_allow_draft_blind = pre_policy
            .as_ref()
            .is_some_and(|p| p.allow_wake_without_draft_guard);
        let pre_readiness_ok = pre.local_readiness == LocalReadiness::Ready
            || (pre.local_readiness == LocalReadiness::DraftUnknown && pre_allow_draft_blind);
        if !pre_readiness_ok {
            let reason = pre
                .guard_reason
                .unwrap_or_else(|| pre.local_readiness.as_str().to_string());
            wake_defer(
                &self.paths,
                &self.caller,
                &WakeDeferRequest {
                    expected_store_incarnation_id: self.store_incarnation_id.clone(),
                    attachment_id: self.attachment_id.clone(),
                    binding_revision: self.binding_revision,
                    owner_epoch: self.owner_epoch,
                    consumer_id: consumer_id.to_string(),
                    reason: reason.clone(),
                },
                self.clock.now(),
            )?;
            return Ok(AdapterWakeResult::Deferred { reason });
        }

        let claim = wake_claim(
            &self.paths,
            &self.caller,
            &WakeClaimRequest {
                expected_store_incarnation_id: self.store_incarnation_id.clone(),
                attachment_id: self.attachment_id.clone(),
                binding_revision: self.binding_revision,
                owner_epoch: self.owner_epoch,
                consumer_id: consumer_id.to_string(),
                occurrence_id,
                local_readiness: Some(pre.local_readiness),
                guard_reason: pre.guard_reason,
                claim_ttl_seconds,
            },
            self.clock.now(),
        )?;

        if !claim.claimed {
            if claim.deferred == Some(true) {
                return Ok(AdapterWakeResult::Deferred {
                    reason: claim.defer_reason.unwrap_or_else(|| "deferred".to_string()),
                });
            }
            return Ok(AdapterWakeResult::NoWork);
        }

        let attempt_id = claim.attempt_id.expect("claimed response has attempt_id");
        let wake_nonce = claim.wake_nonce.expect("claimed response has wake_nonce");
        let notice_text = claim.notice_text.expect("claimed response has notice_text");
        let delivery_ids = claim.delivery_ids;

        if !self.host.reserve_local_slot(&attempt_id)? {
            wake_release_unsent(
                &self.paths,
                &self.caller,
                &WakeReleaseUnsentRequest {
                    expected_store_incarnation_id: self.store_incarnation_id.clone(),
                    attempt_id: attempt_id.clone(),
                    attachment_id: self.attachment_id.clone(),
                    binding_revision: self.binding_revision,
                    owner_epoch: self.owner_epoch,
                    reason: "local_slot_busy".to_string(),
                },
                self.clock.now(),
            )?;
            return Ok(AdapterWakeResult::ReleasedUnsent {
                attempt_id,
                reason: "local_slot_busy".to_string(),
                delivery_ids,
            });
        }

        // Durable dispatch intent BEFORE host submission.
        let md = match wake_mark_dispatching(
            &self.paths,
            &self.caller,
            &WakeMarkDispatchingRequest {
                expected_store_incarnation_id: self.store_incarnation_id.clone(),
                attempt_id: attempt_id.clone(),
                attachment_id: self.attachment_id.clone(),
                binding_revision: self.binding_revision,
                owner_epoch: self.owner_epoch,
            },
            self.clock.now(),
        ) {
            Ok(resp) => resp,
            Err(err) => {
                self.host.release_local_slot(&attempt_id);
                return Err(err);
            }
        };
        if md.state != AttemptState::Dispatching {
            self.host.release_local_slot(&attempt_id);
            return Ok(AdapterWakeResult::ReleasedUnsent {
                attempt_id,
                delivery_ids,
                reason: md
                    .reason
                    .unwrap_or_else(|| "dropped_before_dispatch".to_string()),
            });
        }

        if let Err(err) = self.host.on_after_mark_dispatching() {
            self.host.release_local_slot(&attempt_id);
            return Err(err);
        }

        // Synchronous post-await revalidation immediately before crossing host submit boundary.
        let post = self.host.snapshot();
        let post_policy = crate::config::ProfileConfig::load_optional(&self.paths.config_path)?
            .wake_surface_policy(
                &self.session_ref.harness,
                &self.session_ref.host_profile,
                self.host.surface_mode(),
            )
            .cloned();
        let post_allow_draft_blind = post_policy
            .as_ref()
            .is_some_and(|p| p.allow_wake_without_draft_guard);
        let post_allow_headless = post_policy.as_ref().is_some_and(|p| p.allow_headless_owned);
        let post_visibility_ok = match post.surface_visibility {
            SurfaceVisibility::ActiveView => true,
            SurfaceVisibility::HeadlessOwned => post_allow_headless,
            SurfaceVisibility::BackgroundTab | SurfaceVisibility::ServerOnly => false,
        };
        let post_readiness_ok = post.local_readiness == LocalReadiness::Ready
            || (post.local_readiness == LocalReadiness::DraftUnknown && post_allow_draft_blind);
        let invalid_reason = if post.session_id != self.session_ref.session_id {
            Some("session_changed_mid_flight".to_string())
        } else if post.user_stopped {
            Some("user_stopped_mid_flight".to_string())
        } else if !post_visibility_ok {
            Some(
                if post.surface_visibility == SurfaceVisibility::HeadlessOwned {
                    "surface_headless_owned_unconfigured".to_string()
                } else {
                    format!("surface_{}", post.surface_visibility.as_str())
                },
            )
        } else if !post_readiness_ok {
            Some(
                post.guard_reason
                    .unwrap_or_else(|| post.local_readiness.as_str().to_string()),
            )
        } else {
            None
        };

        if let Some(reason) = invalid_reason {
            self.host.release_local_slot(&attempt_id);
            wake_release_unsent(
                &self.paths,
                &self.caller,
                &WakeReleaseUnsentRequest {
                    expected_store_incarnation_id: self.store_incarnation_id.clone(),
                    attempt_id: attempt_id.clone(),
                    attachment_id: self.attachment_id.clone(),
                    binding_revision: self.binding_revision,
                    owner_epoch: self.owner_epoch,
                    reason: reason.clone(),
                },
                self.clock.now(),
            )?;
            if post.user_stopped {
                let _ = self.stop(Some(&reason));
            }
            return Ok(AdapterWakeResult::ReleasedUnsent {
                attempt_id,
                reason,
                delivery_ids,
            });
        }

        // Revalidate durable session_stopped, owner lease, binding_revision, owner_epoch, and
        // dispatching attempt state immediately before crossing the host submit boundary.
        match wake_verify_dispatching_guards(
            &self.paths,
            &self.caller,
            &WakeMarkDispatchingRequest {
                expected_store_incarnation_id: self.store_incarnation_id.clone(),
                attempt_id: attempt_id.clone(),
                attachment_id: self.attachment_id.clone(),
                binding_revision: self.binding_revision,
                owner_epoch: self.owner_epoch,
            },
            self.clock.now(),
        ) {
            Ok(None) => {}
            Ok(Some(reason)) => {
                self.host.release_local_slot(&attempt_id);
                wake_release_unsent(
                    &self.paths,
                    &self.caller,
                    &WakeReleaseUnsentRequest {
                        expected_store_incarnation_id: self.store_incarnation_id.clone(),
                        attempt_id: attempt_id.clone(),
                        attachment_id: self.attachment_id.clone(),
                        binding_revision: self.binding_revision,
                        owner_epoch: self.owner_epoch,
                        reason: reason.clone(),
                    },
                    self.clock.now(),
                )?;
                return Ok(AdapterWakeResult::ReleasedUnsent {
                    attempt_id,
                    reason,
                    delivery_ids,
                });
            }
            Err(err) => {
                self.host.release_local_slot(&attempt_id);
                return Err(err);
            }
        }

        let submit_res = self.host.submit_wake(HostSubmission {
            attempt_id: attempt_id.clone(),
            consumer_id: consumer_id.to_string(),
            wake_nonce: wake_nonce.clone(),
            delivery_ids: delivery_ids.clone(),
            notice_text,
        });
        self.host.release_local_slot(&attempt_id);
        let outcome = submit_res?;

        match outcome {
            HostSubmitOutcome::Confirmed {
                observed_evidence,
                host_turn_id,
                turn_outcome,
                include_wake_nonce,
            } => {
                wake_report(
                    &self.paths,
                    &self.caller,
                    &WakeReportRequest {
                        expected_store_incarnation_id: self.store_incarnation_id.clone(),
                        attempt_id: attempt_id.clone(),
                        attachment_id: self.attachment_id.clone(),
                        binding_revision: self.binding_revision,
                        owner_epoch: self.owner_epoch,
                        outcome: WakeReportOutcome::Admitted,
                        observed_evidence: Some(ObservedEvidence::HostEnqueueAccepted),
                        host_ref: host_turn_id.clone(),
                        error_code: None,
                        reason: None,
                        stop_session: false,
                    },
                    self.clock.now(),
                )?;
                wake_confirm(
                    &self.paths,
                    &self.caller,
                    &WakeConfirmRequest {
                        expected_store_incarnation_id: self.store_incarnation_id.clone(),
                        attempt_id: attempt_id.clone(),
                        attachment_id: self.attachment_id.clone(),
                        binding_revision: self.binding_revision,
                        owner_epoch: self.owner_epoch,
                        observed_evidence,
                        correlation: ConfirmationCorrelation {
                            session_id: self.session_ref.session_id.clone(),
                            wake_nonce: if include_wake_nonce {
                                Some(wake_nonce)
                            } else {
                                None
                            },
                            host_turn_id,
                        },
                    },
                    self.clock.now(),
                )?;
                let settled = wake_turn_settled(
                    &self.paths,
                    &self.caller,
                    &WakeTurnSettledRequest {
                        expected_store_incarnation_id: self.store_incarnation_id.clone(),
                        attempt_id: attempt_id.clone(),
                        attachment_id: self.attachment_id.clone(),
                        binding_revision: self.binding_revision,
                        owner_epoch: self.owner_epoch,
                        turn_outcome,
                        reason: None,
                    },
                    self.clock.now(),
                )?;
                Ok(AdapterWakeResult::ConfirmedAndSettled {
                    attempt_id,
                    delivery_ids,
                    turn_outcome,
                    unread_count: settled.unread_count,
                })
            }
            HostSubmitOutcome::CrashAfterAdmitted { host_ref } => {
                wake_report(
                    &self.paths,
                    &self.caller,
                    &WakeReportRequest {
                        expected_store_incarnation_id: self.store_incarnation_id.clone(),
                        attempt_id: attempt_id.clone(),
                        attachment_id: self.attachment_id.clone(),
                        binding_revision: self.binding_revision,
                        owner_epoch: self.owner_epoch,
                        outcome: WakeReportOutcome::Admitted,
                        observed_evidence: Some(ObservedEvidence::HostEnqueueAccepted),
                        host_ref,
                        error_code: None,
                        reason: None,
                        stop_session: false,
                    },
                    self.clock.now(),
                )?;
                Ok(AdapterWakeResult::AdmittedCrashed {
                    attempt_id,
                    delivery_ids,
                })
            }
            HostSubmitOutcome::CrashAfterConfirmed {
                observed_evidence,
                host_turn_id,
            } => {
                wake_confirm(
                    &self.paths,
                    &self.caller,
                    &WakeConfirmRequest {
                        expected_store_incarnation_id: self.store_incarnation_id.clone(),
                        attempt_id: attempt_id.clone(),
                        attachment_id: self.attachment_id.clone(),
                        binding_revision: self.binding_revision,
                        owner_epoch: self.owner_epoch,
                        observed_evidence,
                        correlation: ConfirmationCorrelation {
                            session_id: self.session_ref.session_id.clone(),
                            wake_nonce: Some(wake_nonce),
                            host_turn_id,
                        },
                    },
                    self.clock.now(),
                )?;
                Ok(AdapterWakeResult::ConfirmedUnsettled {
                    attempt_id,
                    delivery_ids,
                })
            }
            HostSubmitOutcome::TurnSettledUnconfirmed {
                host_ref,
                turn_outcome,
                reason,
            } => {
                wake_report(
                    &self.paths,
                    &self.caller,
                    &WakeReportRequest {
                        expected_store_incarnation_id: self.store_incarnation_id.clone(),
                        attempt_id: attempt_id.clone(),
                        attachment_id: self.attachment_id.clone(),
                        binding_revision: self.binding_revision,
                        owner_epoch: self.owner_epoch,
                        outcome: WakeReportOutcome::Admitted,
                        observed_evidence: Some(ObservedEvidence::HostEnqueueAccepted),
                        host_ref,
                        error_code: None,
                        reason: None,
                        stop_session: false,
                    },
                    self.clock.now(),
                )?;
                wake_turn_settled(
                    &self.paths,
                    &self.caller,
                    &WakeTurnSettledRequest {
                        expected_store_incarnation_id: self.store_incarnation_id.clone(),
                        attempt_id: attempt_id.clone(),
                        attachment_id: self.attachment_id.clone(),
                        binding_revision: self.binding_revision,
                        owner_epoch: self.owner_epoch,
                        turn_outcome,
                        reason: Some(reason),
                    },
                    self.clock.now(),
                )?;
                Ok(AdapterWakeResult::Unconfirmed {
                    attempt_id,
                    delivery_ids,
                })
            }
            HostSubmitOutcome::Dropped {
                error_code,
                reason,
                stop_session,
            } => {
                wake_report(
                    &self.paths,
                    &self.caller,
                    &WakeReportRequest {
                        expected_store_incarnation_id: self.store_incarnation_id.clone(),
                        attempt_id: attempt_id.clone(),
                        attachment_id: self.attachment_id.clone(),
                        binding_revision: self.binding_revision,
                        owner_epoch: self.owner_epoch,
                        outcome: WakeReportOutcome::Dropped,
                        observed_evidence: None,
                        host_ref: None,
                        error_code: Some(error_code),
                        reason: Some(reason),
                        stop_session,
                    },
                    self.clock.now(),
                )?;
                Ok(AdapterWakeResult::Dropped {
                    attempt_id,
                    delivery_ids,
                })
            }
            HostSubmitOutcome::Failed { error_code, reason } => {
                wake_report(
                    &self.paths,
                    &self.caller,
                    &WakeReportRequest {
                        expected_store_incarnation_id: self.store_incarnation_id.clone(),
                        attempt_id: attempt_id.clone(),
                        attachment_id: self.attachment_id.clone(),
                        binding_revision: self.binding_revision,
                        owner_epoch: self.owner_epoch,
                        outcome: WakeReportOutcome::Failed,
                        observed_evidence: None,
                        host_ref: None,
                        error_code: Some(error_code),
                        reason: Some(reason),
                        stop_session: false,
                    },
                    self.clock.now(),
                )?;
                Ok(AdapterWakeResult::Failed {
                    attempt_id,
                    delivery_ids,
                })
            }
        }
    }
}
