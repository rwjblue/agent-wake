import {
  registerConformanceSuite,
  type ConformanceHarness,
  type ConformanceView,
  type ObservedWakeSubmission,
} from "./contract.ts";
import {
  runAgentWakeJson,
  type FixtureProducer,
  type ObservedEvidence,
} from "./fixture-producer.ts";

class FakeConformanceView implements ConformanceView {
  private readonly producer: FixtureProducer;
  private readonly harnessName: string;
  private readonly hostProfile = "default";
  private readonly leaseTtlSeconds: number;
  private currentSessionId: string;
  private storeIncarnationId: string | null = null;
  private continuityToken: string | null = null;
  private attachment: {
    attachment_id: string;
    binding_revision: number;
    owner_epoch: number;
    session_lease: "owner" | "standby";
    session_stopped: boolean;
  } | null = null;
  private draftText = "";
  private draftError = false;
  private hostStatus: "idle" | "busy" | "waiting" = "idle";
  private waitingFor?: string;
  private stopped = false;
  private pendingDropReason: string | null = null;
  private closed = false;
  private turnSeq = 0;
  readonly wakeSubmissions: ObservedWakeSubmission[] = [];

  constructor(
    producer: FixtureProducer,
    harnessName: string,
    sessionId: string,
    leaseTtlSeconds = 30,
  ) {
    this.producer = producer;
    this.harnessName = harnessName;
    this.currentSessionId = sessionId;
    this.leaseTtlSeconds = leaseTtlSeconds;
  }

  get sessionId(): string {
    return this.currentSessionId;
  }

  get consumerId(): string {
    return `${this.harnessName}:${this.currentSessionId}`;
  }

  private getReadiness(): { state: string; guardReason?: string } {
    if (this.hostStatus === "waiting") return { state: "waiting_approval", guardReason: this.waitingFor ?? "approval" };
    if (this.hostStatus === "busy") return { state: "busy", guardReason: "busy" };
    if (this.draftError) return { state: "draft_unknown", guardReason: "draft_read_error" };
    if (this.draftText.length > 0) return { state: "draft", guardReason: "draft" };
    return { state: "ready" };
  }

  private async attach(mode: "ordinary_reopen" | "reconnect"): Promise<void> {
    const r = this.getReadiness();
    const args = [
      "session",
      "attach",
      "--harness",
      this.harnessName,
      "--host-profile",
      this.hostProfile,
      "--session-id",
      this.currentSessionId,
      "--consumer",
      this.consumerId,
      "--attach-mode",
      mode,
      "--surface-mode",
      "interactive_tui",
      "--surface-visibility",
      "active_view",
      "--local-readiness",
      r.state,
      "--lease-ttl",
      String(this.leaseTtlSeconds),
      "--same-chat-wake",
      "--draft-detection",
      "--confirmation-threshold",
      "host_turn_started",
    ];
    if (mode === "reconnect" && this.storeIncarnationId) {
      args.push("--expected-incarnation", this.storeIncarnationId);
    }
    if (mode === "reconnect" && this.continuityToken) {
      args.push("--continuity-token", this.continuityToken);
    }
    if (r.guardReason) args.push("--guard-reason", r.guardReason);
    const resp = await runAgentWakeJson(this.producer.stateDir, args);
    this.storeIncarnationId = String(resp.store_incarnation_id);
    this.continuityToken = String(resp.continuity_token);
    this.attachment = {
      attachment_id: String(resp.attachment_id),
      binding_revision: Number(resp.binding_revision),
      owner_epoch: Number(resp.owner_epoch),
      session_lease: String(resp.session_lease) as "owner" | "standby",
      session_stopped: Boolean(resp.session_stopped),
    };
    this.stopped = Boolean(resp.session_stopped);
  }

  async poll(): Promise<void> {
    if (this.closed) return;
    const r = this.getReadiness();
    if (!this.attachment) {
      await this.attach(this.continuityToken ? "reconnect" : "ordinary_reopen");
    } else {
      const baseArgs = [
        "session",
        "heartbeat",
        "--expected-incarnation",
        this.storeIncarnationId!,
        "--attachment-id",
        this.attachment.attachment_id,
        "--binding-revision",
        String(this.attachment.binding_revision),
        "--owner-epoch",
        String(this.attachment.owner_epoch),
        "--local-readiness",
        r.state,
        "--surface-visibility",
        "active_view",
        "--lease-ttl",
        String(this.leaseTtlSeconds),
      ];
      if (r.guardReason) baseArgs.push("--guard-reason", r.guardReason);
      let hb: Record<string, unknown>;
      if (this.attachment.session_lease === "standby") {
        try {
          hb = await runAgentWakeJson(this.producer.stateDir, [...baseArgs, "--request-ownership"]);
        } catch (err) {
          if (err instanceof Error && err.message.includes("lease_held_by_other")) {
            hb = await runAgentWakeJson(this.producer.stateDir, baseArgs);
          } else {
            throw err;
          }
        }
      } else {
        hb = await runAgentWakeJson(this.producer.stateDir, baseArgs);
      }
      this.attachment = {
        attachment_id: String(hb.attachment_id),
        binding_revision: Number(hb.binding_revision),
        owner_epoch: Number(hb.owner_epoch),
        session_lease: String(hb.session_lease) as "owner" | "standby",
        session_stopped: Boolean(hb.session_stopped),
      };
      this.stopped = Boolean(hb.session_stopped);
    }

    if (!this.attachment || this.attachment.session_lease !== "owner") return;
    if (this.stopped) return;
    if (r.state !== "ready") {
      await runAgentWakeJson(this.producer.stateDir, [
        "wake",
        "defer",
        "--expected-incarnation",
        this.storeIncarnationId!,
        "--attachment-id",
        this.attachment.attachment_id,
        "--binding-revision",
        String(this.attachment.binding_revision),
        "--owner-epoch",
        String(this.attachment.owner_epoch),
        "--consumer",
        this.consumerId,
        "--reason",
        r.guardReason ?? r.state,
      ]);
      return;
    }

    const claim = await runAgentWakeJson(this.producer.stateDir, [
      "wake",
      "claim",
      "--expected-incarnation",
      this.storeIncarnationId!,
      "--attachment-id",
      this.attachment.attachment_id,
      "--binding-revision",
      String(this.attachment.binding_revision),
      "--owner-epoch",
      String(this.attachment.owner_epoch),
      "--consumer",
      this.consumerId,
      "--local-readiness",
      "ready",
    ]);
    if (!claim.claimed) return;

    const attemptId = String(claim.attempt_id);
    const wakeNonce = String(claim.wake_nonce);
    const noticeText = String(claim.notice_text ?? "Agent Wake notice");

    await runAgentWakeJson(this.producer.stateDir, [
      "wake",
      "mark-dispatching",
      "--expected-incarnation",
      this.storeIncarnationId!,
      "--attempt-id",
      attemptId,
      "--attachment-id",
      this.attachment.attachment_id,
      "--binding-revision",
      String(this.attachment.binding_revision),
      "--owner-epoch",
      String(this.attachment.owner_epoch),
    ]);

    if (this.pendingDropReason) {
      const reason = this.pendingDropReason;
      this.pendingDropReason = null;
      const isStopDrop = /stopped/i.test(reason);
      if (isStopDrop) this.stopped = true;
      this.wakeSubmissions.push({ text: noticeText, asUser: false, dropped: true });
      const reportArgs = [
        "wake",
        "report",
        "--expected-incarnation",
        this.storeIncarnationId!,
        "--attempt-id",
        attemptId,
        "--attachment-id",
        this.attachment.attachment_id,
        "--binding-revision",
        String(this.attachment.binding_revision),
        "--owner-epoch",
        String(this.attachment.owner_epoch),
        "--outcome",
        "dropped",
        "--reason",
        reason,
      ];
      if (isStopDrop) reportArgs.push("--stop-session");
      await runAgentWakeJson(this.producer.stateDir, reportArgs);
      return;
    }

    this.turnSeq += 1;
    const turnId = `fake-turn-${this.turnSeq}`;
    const evidence: ObservedEvidence = "host_turn_started";
    this.wakeSubmissions.push({ text: noticeText, asUser: false, dropped: false });

    await runAgentWakeJson(this.producer.stateDir, [
      "wake",
      "confirm",
      "--expected-incarnation",
      this.storeIncarnationId!,
      "--attempt-id",
      attemptId,
      "--attachment-id",
      this.attachment.attachment_id,
      "--binding-revision",
      String(this.attachment.binding_revision),
      "--owner-epoch",
      String(this.attachment.owner_epoch),
      "--observed-evidence",
      evidence,
      "--session-id",
      this.currentSessionId,
      "--wake-nonce",
      wakeNonce,
      "--host-turn-id",
      turnId,
    ]);

    await runAgentWakeJson(this.producer.stateDir, [
      "wake",
      "turn-settled",
      "--expected-incarnation",
      this.storeIncarnationId!,
      "--attempt-id",
      attemptId,
      "--attachment-id",
      this.attachment.attachment_id,
      "--binding-revision",
      String(this.attachment.binding_revision),
      "--owner-epoch",
      String(this.attachment.owner_epoch),
      "--turn-outcome",
      "completed",
      "--reason",
      "answer",
    ]);
  }

  setDraft(text: string, opts?: { error?: boolean }): void {
    this.draftText = text;
    this.draftError = Boolean(opts?.error);
  }

  setHostStatus(status: "idle" | "busy" | "waiting", waitingFor?: string): void {
    this.hostStatus = status;
    this.waitingFor = waitingFor;
  }

  async triggerStop(): Promise<void> {
    this.stopped = true;
    if (this.storeIncarnationId) {
      await runAgentWakeJson(this.producer.stateDir, [
        "session",
        "stop",
        "--expected-incarnation",
        this.storeIncarnationId,
        "--harness",
        this.harnessName,
        "--host-profile",
        this.hostProfile,
        "--session-id",
        this.currentSessionId,
        "--reason",
        "user_stop",
      ]);
    }
  }

  async sendHumanTurn(_text: string): Promise<void> {
    this.stopped = false;
    if (this.storeIncarnationId) {
      await runAgentWakeJson(this.producer.stateDir, [
        "session",
        "clear-stop",
        "--expected-incarnation",
        this.storeIncarnationId,
        "--harness",
        this.harnessName,
        "--host-profile",
        this.hostProfile,
        "--session-id",
        this.currentSessionId,
        "--source",
        "human_turn",
      ]);
    }
  }

  failNextSubmitWithDrop(reason: string): void {
    this.pendingDropReason = reason;
  }

  async forkSession(newSessionId: string): Promise<void> {
    await this.detachOnly("session_forked");
    this.currentSessionId = newSessionId;
    this.continuityToken = null;
    this.stopped = false;
    await this.attach("ordinary_reopen");
  }

  async reconnect(): Promise<void> {
    this.attachment = null;
    await this.attach("reconnect");
  }

  async scheduleReminder(opts: {
    delaySeconds: number;
    summary: string;
    subjectRef?: string;
  }): Promise<{ timerId: string }> {
    const resp = await runAgentWakeJson(
      this.producer.stateDir,
      [
        "timers",
        "schedule",
        "--delay-seconds",
        String(opts.delaySeconds),
        "--subject-ref",
        opts.subjectRef ?? "reminder",
        "--summary",
        opts.summary,
        "--policy",
        "wake_if_open",
      ],
      {
        extraArgs: [
          "--as-bound-consumer",
          this.consumerId,
          "--bound-harness",
          this.harnessName,
          "--bound-host-profile",
          this.hostProfile,
          "--bound-session-id",
          this.currentSessionId,
        ],
      },
    );
    return { timerId: String(resp.timer_id) };
  }

  async ackDeliveries(deliveryIds: number[]): Promise<void> {
    const inc = this.storeIncarnationId ?? this.producer.storeIncarnationId;
    await runAgentWakeJson(
      this.producer.stateDir,
      [
        "events",
        "ack",
        "--expected-store-incarnation",
        inc,
        ...deliveryIds.map(String),
      ],
      {
        extraArgs: [
          "--as-bound-consumer",
          this.consumerId,
          "--bound-harness",
          this.harnessName,
          "--bound-host-profile",
          this.hostProfile,
          "--bound-session-id",
          this.currentSessionId,
        ],
      },
    );
  }

  private async detachOnly(reason: string): Promise<void> {
    if (!this.attachment || !this.storeIncarnationId) return;
    const att = this.attachment;
    this.attachment = null;
    await runAgentWakeJson(this.producer.stateDir, [
      "session",
      "detach",
      "--expected-incarnation",
      this.storeIncarnationId,
      "--attachment-id",
      att.attachment_id,
      "--binding-revision",
      String(att.binding_revision),
      "--owner-epoch",
      String(att.owner_epoch),
      "--reason",
      reason,
    ]);
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.detachOnly("session_end");
  }
}

function createFakeHarness(): ConformanceHarness {
  return {
    harnessName: "fake-harness",
    clientVersion: "conformance-ref-1.0",
    expectedConfirmationThreshold: "host_turn_started",
    async openView(producer, opts) {
      const view = new FakeConformanceView(
        producer,
        "fake-harness",
        opts.sessionId,
        opts.leaseTtlSeconds ?? 30,
      );
      await view.poll();
      return view;
    },
  };
}

registerConformanceSuite("fake-harness", createFakeHarness);
