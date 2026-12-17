import assert from "node:assert/strict";
import { test } from "node:test";
import {
  eventually,
  FixtureProducer,
  type ObservedEvidence,
} from "./fixture-producer.ts";

export interface ObservedWakeSubmission {
  text: string;
  asUser?: boolean;
  dropped?: boolean;
}

export interface ConformanceView {
  /** Current session ID owned/observed by this view. */
  readonly sessionId: string;
  /** Current consumer ID (`<harness>:<sessionId>`). */
  readonly consumerId: string;
  /** All wake submissions attempted by this view so far. */
  readonly wakeSubmissions: ReadonlyArray<ObservedWakeSubmission>;
  /** Advance or trigger one poll/heartbeat/dispatch cycle. */
  poll(): Promise<void>;
  /** Set composer draft text (or trigger a draft-read error when `error` is true). */
  setDraft(text: string, opts?: { error?: boolean }): void;
  /** Set host waiting/approval state (`idle`, `busy`, or `waiting`). */
  setHostStatus(status: "idle" | "busy" | "waiting", waitingFor?: string): void;
  /** Trigger a user Stop / Escape interruption on this view. */
  triggerStop(): Promise<void>;
  /** Simulate an explicit human-authored turn clearing Stop. */
  sendHumanTurn(text: string): Promise<void>;
  /** Simulate the next wake submission being dropped by the host (e.g. post-Stop drop). */
  failNextSubmitWithDrop(reason: string): void;
  /** Simulate an in-process or reopened fork/branch producing a new session ID. */
  forkSession(newSessionId: string): Promise<void>;
  /** Reconnect this view (exercising `continuity_token` when supported). */
  reconnect(): Promise<void>;
  /** Schedule a due one-shot reminder through the client's native tool/command surface. */
  scheduleReminder(opts: { delaySeconds: number; summary: string; subjectRef?: string }): Promise<{ timerId: string }>;
  /** Acknowledge specific delivery IDs through the client's native tool/command surface. */
  ackDeliveries(deliveryIds: number[]): Promise<void>;
  /** Detach and tear down this view cleanly. */
  close(): Promise<void>;
}

export interface ConformanceHarness {
  readonly harnessName: string;
  readonly clientVersion: string;
  readonly expectedConfirmationThreshold: ObservedEvidence;
  /** Open an interactive view bound to `sessionId` against the fixture producer's store. */
  openView(
    producer: FixtureProducer,
    opts: { sessionId: string; leaseTtlSeconds?: number },
  ): Promise<ConformanceView>;
  /** Clean up any harness-wide scratch resources. */
  dispose?(): Promise<void> | void;
}

/**
 * Registers the shared 10-scenario AW-16 client conformance suite against any native or fake
 * Agent Wake client harness, driving the unchanged `agent-wake` core binary via `FixtureProducer`.
 */
export function registerConformanceSuite(
  suiteLabel: string,
  createHarness: () => Promise<ConformanceHarness> | ConformanceHarness,
): void {
  test(`[conformance:${suiteLabel}] 1. setup, attach, baseline non-wake, and clean teardown`, async () => {
    const producer = FixtureProducer.create();
    const harness = await createHarness();
    try {
      const sessionId = "sess-baseline";
      const consumerId = `${harness.harnessName}:${sessionId}`;
      // Pre-existing backlog before the view attaches must NOT auto-wake on ordinary_reopen.
      const pre = producer.publishExternal(consumerId, {
        summary: "Pre-existing backlog before attach",
        policy: "wake_if_open",
      });

      const view = await harness.openView(producer, { sessionId });
      await view.poll();

      assert.equal(view.consumerId, consumerId);
      assert.equal(view.wakeSubmissions.length, 0, "pre-existing backlog must not auto-wake on attach");

      const diag = producer.diagnostics(consumerId);
      assert.equal(diag.sessions.length, 1);
      assert.ok(diag.sessions[0].owner_attachment_id, "view must hold owner lease");

      const deliveries = producer.listDeliveries(consumerId);
      const found = deliveries.find((d) => d.delivery_id === pre.delivery_id);
      assert.ok(found);
      assert.equal(found.acked_at, null, "backlog must remain unread");

      await view.close();
      const afterClose = producer.diagnostics(consumerId);
      assert.equal(afterClose.sessions[0]?.owner_attachment_id ?? null, null, "teardown releases lease");
    } finally {
      await harness.dispose?.();
      producer.cleanup();
    }
  });

  test(`[conformance:${suiteLabel}] 2. recipient identity preserved across resume and isolated on fork/branch`, async () => {
    const producer = FixtureProducer.create();
    const harness = await createHarness();
    try {
      const origId = "sess-orig";
      const forkId = "sess-fork";
      const origConsumer = `${harness.harnessName}:${origId}`;
      const forkConsumer = `${harness.harnessName}:${forkId}`;

      const view = await harness.openView(producer, { sessionId: origId });
      await view.poll();
      assert.equal(view.consumerId, origConsumer);

      // Reopen same session preserves consumer identity.
      await view.close();
      const resumed = await harness.openView(producer, { sessionId: origId });
      await resumed.poll();
      assert.equal(resumed.consumerId, origConsumer);

      // Fork/branch produces a distinct session_id and consumer_id without touching original inbox.
      await resumed.forkSession(forkId);
      await resumed.poll();
      assert.equal(resumed.sessionId, forkId);
      assert.equal(resumed.consumerId, forkConsumer);

      const origEvent = producer.publishExternal(origConsumer, { summary: "Original chat event" });
      const forkEvent = producer.publishExternal(forkConsumer, { summary: "Forked chat event" });

      await eventually(async () => {
        await resumed.poll();
        const deliveries = producer.listDeliveries(forkConsumer);
        return deliveries.find((d) => d.delivery_id === forkEvent.delivery_id && d.wake_status === "confirmed");
      });

      const origDeliveries = producer.listDeliveries(origConsumer);
      const untouched = origDeliveries.find((d) => d.delivery_id === origEvent.delivery_id);
      assert.ok(untouched);
      assert.equal(untouched.wake_status, "pending", "forked view must never wake original session's inbox");

      await resumed.close();
    } finally {
      await harness.dispose?.();
      producer.cleanup();
    }
  });

  test(`[conformance:${suiteLabel}] 3. fresh external event while idle wakes once, confirms, and never auto-ACKs`, async () => {
    const producer = FixtureProducer.create();
    const harness = await createHarness();
    try {
      const view = await harness.openView(producer, { sessionId: "sess-idle-ext" });
      await view.poll();

      const pub = producer.publishExternal(view.consumerId, {
        summary: "CI completed on PR #42",
        subjectRef: "repo/pr#42",
        policy: "wake_if_open",
      });
      assert.equal(pub.producer_namespace, producer.producerNamespace);

      await eventually(async () => {
        await view.poll();
        const d = producer.listDeliveries(view.consumerId).find((row) => row.delivery_id === pub.delivery_id);
        return d?.wake_status === "confirmed" ? d : null;
      });

      // Poll again to prove no duplicate wake fires.
      await view.poll();
      await view.poll();

      assert.equal(view.wakeSubmissions.length, 1, "due external event must trigger exactly one wake");
      assert.notEqual(view.wakeSubmissions[0].asUser, true, "wake submission must remain attributed, never asUser");

      const d = producer.listDeliveries(view.consumerId).find((row) => row.delivery_id === pub.delivery_id)!;
      assert.equal(d.wake_status, "confirmed");
      assert.equal(d.acked_at, null, "host confirmation must NEVER set acked_at");

      await view.close();
    } finally {
      await harness.dispose?.();
      producer.cleanup();
    }
  });

  test(`[conformance:${suiteLabel}] 4. scheduled one-shot timer wakes separately from external publisher`, async () => {
    const producer = FixtureProducer.create();
    const harness = await createHarness();
    try {
      const view = await harness.openView(producer, { sessionId: "sess-timer" });
      await view.poll();

      const { timerId } = await view.scheduleReminder({
        delaySeconds: 0,
        summary: "Check deployment health",
        subjectRef: "deploy/check",
      });
      assert.ok(timerId.length > 0);

      const tick = producer.tickScheduler();
      assert.equal(tick.fired.length, 1, "scheduler tick must fire the scheduled one-shot timer");

      const timerDelivery = await eventually(async () => {
        await view.poll();
        const deliveries = producer.listDeliveries(view.consumerId);
        return deliveries.find(
          (row) => row.producer_namespace === "agent-wake:scheduler" && row.wake_status === "confirmed",
        );
      });

      assert.equal(timerDelivery.producer_namespace, "agent-wake:scheduler");
      assert.equal(timerDelivery.acked_at, null, "timer wake must remain unread until manual ACK");
      assert.equal(view.wakeSubmissions.length, 1);

      await view.close();
    } finally {
      await harness.dispose?.();
      producer.cleanup();
    }
  });

  test(`[conformance:${suiteLabel}] 5. manual ACK is strictly separate from wake confirmation`, async () => {
    const producer = FixtureProducer.create();
    const harness = await createHarness();
    try {
      const view = await harness.openView(producer, { sessionId: "sess-ack" });
      await view.poll();

      const pub = producer.publishExternal(view.consumerId, { summary: "Needs explicit ACK" });

      await eventually(async () => {
        await view.poll();
        const d = producer.listDeliveries(view.consumerId).find((row) => row.delivery_id === pub.delivery_id);
        return d?.wake_status === "confirmed" ? d : null;
      });

      assert.equal(producer.snapshot(view.consumerId).unread_count, 1);

      await view.ackDeliveries([pub.delivery_id]);
      const dAfter = producer.listDeliveries(view.consumerId).find((row) => row.delivery_id === pub.delivery_id)!;
      assert.ok(dAfter.acked_at !== null, "manual ACK must set acked_at");
      assert.equal(producer.snapshot(view.consumerId).unread_count, 0);

      await view.close();
    } finally {
      await harness.dispose?.();
      producer.cleanup();
    }
  });

  test(`[conformance:${suiteLabel}] 6. competing owner views deliver once and promote standby after detach`, async () => {
    const producer = FixtureProducer.create();
    const harness = await createHarness();
    try {
      const sessionId = "sess-compete";
      const view1 = await harness.openView(producer, { sessionId });
      await view1.poll();

      const view2 = await harness.openView(producer, { sessionId });
      await view2.poll();

      const diag = producer.diagnostics(view1.consumerId);
      assert.equal(diag.sessions[0].active_attachments.length, 2);
      const roles = diag.sessions[0].active_attachments.map((a) => a.role).sort();
      assert.deepEqual(roles, ["owner", "standby"]);

      // First event: only owner wakes.
      const ev1 = producer.publishExternal(view1.consumerId, { summary: "Single owner event 1" });
      await eventually(async () => {
        await view1.poll();
        await view2.poll();
        const d = producer.listDeliveries(view1.consumerId).find((row) => row.delivery_id === ev1.delivery_id);
        return d?.wake_status === "confirmed" ? d : null;
      });
      assert.equal(view1.wakeSubmissions.length + view2.wakeSubmissions.length, 1, "two views must emit only one wake");

      // Owner detaches -> standby promotes and delivers event 2.
      await view1.close();
      await view2.poll();

      const ev2 = producer.publishExternal(view2.consumerId, { summary: "Promoted standby event 2" });
      await eventually(async () => {
        await view2.poll();
        const d = producer.listDeliveries(view2.consumerId).find((row) => row.delivery_id === ev2.delivery_id);
        return d?.wake_status === "confirmed" ? d : null;
      });
      assert.equal(view2.wakeSubmissions.length, 1, "promoted standby must deliver event 2");

      await view2.close();
    } finally {
      await harness.dispose?.();
      producer.cleanup();
    }
  });

  test(`[conformance:${suiteLabel}] 7. draft, fail-closed draft error, and waiting/approval gates defer cleanly`, async () => {
    const producer = FixtureProducer.create();
    const harness = await createHarness();
    try {
      const view = await harness.openView(producer, { sessionId: "sess-gates" });
      await view.poll();

      const ev = producer.publishExternal(view.consumerId, { summary: "Deferred behind local gates" });

      // 1. Non-empty composer draft defers.
      view.setDraft("typing reply...");
      await view.poll();
      assert.equal(view.wakeSubmissions.length, 0, "non-empty draft must defer wake");

      // 2. Draft read failure fails closed.
      view.setDraft("", { error: true });
      await view.poll();
      assert.equal(view.wakeSubmissions.length, 0, "draft read failure must fail closed");

      // 3. Pending approval / waiting state defers.
      view.setDraft("");
      view.setHostStatus("waiting", "permission prompt");
      await view.poll();
      assert.equal(view.wakeSubmissions.length, 0, "waiting approval must defer wake");

      const stillPending = producer.listDeliveries(view.consumerId).find((d) => d.delivery_id === ev.delivery_id)!;
      assert.equal(stillPending.wake_status, "pending");
      assert.equal(stillPending.acked_at, null);

      // 4. Clearing all gates lets the pending delivery wake once.
      view.setHostStatus("idle");
      await eventually(async () => {
        await view.poll();
        const d = producer.listDeliveries(view.consumerId).find((row) => row.delivery_id === ev.delivery_id);
        return d?.wake_status === "confirmed" ? d : null;
      });
      assert.equal(view.wakeSubmissions.length, 1);

      await view.close();
    } finally {
      await harness.dispose?.();
      producer.cleanup();
    }
  });

  test(`[conformance:${suiteLabel}] 8. Stop gate, reconnect preservation, and human-turn recovery`, async () => {
    const producer = FixtureProducer.create();
    const harness = await createHarness();
    try {
      const view = await harness.openView(producer, { sessionId: "sess-stop" });
      await view.poll();

      await view.triggerStop();
      await eventually(() => {
        const d = producer.diagnostics(view.consumerId);
        return d.sessions[0]?.session_stopped === true;
      });

      const ev = producer.publishExternal(view.consumerId, { summary: "Arrived while stopped" });
      await view.poll();
      assert.equal(view.wakeSubmissions.length, 0, "stopped session must not auto-wake");

      // Reconnect preserves session_stopped without clearing it.
      await view.reconnect();
      await view.poll();
      assert.equal(view.wakeSubmissions.length, 0, "reconnect must preserve session_stopped gate");
      assert.equal(producer.diagnostics(view.consumerId).sessions[0]?.session_stopped, true);

      // Human-authored turn clears Stop and allows fresh events to wake again.
      await view.sendHumanTurn("resume work");
      await eventually(() => producer.diagnostics(view.consumerId).sessions[0]?.session_stopped === false);

      const evAfter = producer.publishExternal(view.consumerId, { summary: "Arrived after human turn resumed" });
      await eventually(async () => {
        await view.poll();
        const d = producer.listDeliveries(view.consumerId).find((row) => row.delivery_id === evAfter.delivery_id);
        return d?.wake_status === "confirmed" ? d : null;
      });
      assert.ok(view.wakeSubmissions.length >= 1, "resumed session must deliver fresh events");
      assert.equal(producer.diagnostics(view.consumerId).sessions[0]?.session_stopped, false);

      await view.close();
    } finally {
      await harness.dispose?.();
      producer.cleanup();
    }
  });

  test(`[conformance:${suiteLabel}] 9. strongest confirmation evidence and non-confirmation on dropped/failed submit`, async () => {
    const producer = FixtureProducer.create();
    const harness = await createHarness();
    try {
      const view = await harness.openView(producer, { sessionId: "sess-confirm" });
      await view.poll();

      // First: host drops or rejects submission -> must NOT confirm or ACK.
      view.failNextSubmitWithDrop("the session was stopped and nobody has sent input since");
      const ev = producer.publishExternal(view.consumerId, { summary: "Dropped or rejected submit" });

      await eventually(async () => {
        await view.poll();
        return view.wakeSubmissions.some((s) => s.dropped);
      });

      const afterDrop = producer.listDeliveries(view.consumerId).find((d) => d.delivery_id === ev.delivery_id)!;
      assert.notEqual(afterDrop.wake_status, "confirmed", "dropped/failed submit must never mark delivery confirmed");
      assert.ok(
        afterDrop.wake_status === "pending" || afterDrop.wake_status === "failed_terminal",
        `expected pending or failed_terminal after drop/failure, got ${afterDrop.wake_status}`,
      );
      assert.equal(afterDrop.acked_at, null);

      // Clear any Stop gate via human turn, then verify a fresh event confirms with strongest evidence.
      await view.sendHumanTurn("go ahead");
      const ev2 = producer.publishExternal(view.consumerId, { summary: "Confirmed with strongest evidence" });
      await eventually(async () => {
        await view.poll();
        const d = producer.listDeliveries(view.consumerId).find((row) => row.delivery_id === ev2.delivery_id);
        return d?.wake_status === "confirmed" ? d : null;
      });

      const confirmedSub = view.wakeSubmissions.find((s) => !s.dropped);
      assert.ok(confirmedSub, "expected a confirmed submission");

      const diag = producer.diagnostics(view.consumerId);
      const sessionDiag = diag.sessions.find((s) => s.session_ref.session_id === view.sessionId);
      assert.ok(sessionDiag?.last_confirmation, "expected wake diagnostics to record last_confirmation for the session");
      assert.ok(
        sessionDiag.last_confirmation.delivery_ids.includes(ev2.delivery_id),
        `expected last_confirmation.delivery_ids to include ${ev2.delivery_id}, got ${JSON.stringify(sessionDiag.last_confirmation.delivery_ids)}`,
      );
      assert.equal(
        sessionDiag.last_confirmation.observed_evidence,
        harness.expectedConfirmationThreshold,
        `expected core-recorded observed_evidence ${harness.expectedConfirmationThreshold}, got ${sessionDiag.last_confirmation.observed_evidence}`,
      );

      await view.close();
    } finally {
      await harness.dispose?.();
      producer.cleanup();
    }
  });

  test(`[conformance:${suiteLabel}] 10. unsupported closed-session resume leaves pending notice unread without new chat`, async () => {
    const producer = FixtureProducer.create();
    const harness = await createHarness();
    try {
      const sessionId = "sess-closed";
      const view = await harness.openView(producer, { sessionId });
      await view.poll();
      const consumerId = view.consumerId;
      await view.close();

      // Schedule and fire an operator-authorized resume_if_closed timer while no view is open.
      producer.scheduleClosedResumeTimer({
        consumerId,
        harness: harness.harnessName,
        sessionId,
        summary: "Arrived while chat was closed",
      });
      const tick = producer.tickScheduler();
      assert.equal(tick.fired.length, 1, "due closed-session timer must fire into durable inbox");

      const diag = producer.diagnostics(consumerId);
      assert.equal(diag.sessions[0]?.owner_attachment_id ?? null, null, "no new chat should be attached");

      const deliveries = producer.listDeliveries(consumerId);
      const pending = deliveries.find((d) => d.producer_namespace === "agent-wake:scheduler");
      assert.ok(pending, "expected durable delivery for closed-session timer");
      assert.equal(pending.effective_policy, "resume_if_closed");
      assert.equal(pending.acked_at, null, "closed-session notice must remain durably unread");
      assert.equal(pending.wake_status, "pending", "closed-session notice must remain pending without silent loss");
    } finally {
      await harness.dispose?.();
      producer.cleanup();
    }
  });
}
