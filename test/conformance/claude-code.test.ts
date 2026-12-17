import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import test from "node:test";
import { pathToFileURL } from "node:url";
import { resolve } from "node:path";
import {
  registerConformanceSuite,
  type ConformanceHarness,
  type ConformanceView,
  type ObservedWakeSubmission,
} from "./contract.ts";
import {
  buildCleanEnv,
  ensureAgentWakeBinary,
  eventually,
  FixtureProducer,
  REPO_ROOT,
} from "./fixture-producer.ts";

type ModHook = (ctx: unknown, event: Record<string, unknown>, next: (ev: Record<string, unknown>) => unknown) => unknown;
type ModRegister = (on: (event: string, filterOrHook: Record<string, unknown> | ModHook, hook?: ModHook) => { catch: (fn: ModHook) => void }) => void;

const registerModPath = resolve(REPO_ROOT, "packages/claude-code/hooks/register.js");
const { register } = (await import(pathToFileURL(registerModPath).href)) as { register: ModRegister };

interface SharedModStore {
  entries: Map<string, { value: unknown; version: number }>;
  nextVersion: number;
}

function createSharedModStore(): SharedModStore {
  return { entries: new Map(), nextVersion: 1 };
}

class ClaudeCodeModView implements ConformanceView {
  private readonly sharedStore: SharedModStore;
  private readonly envMap: Record<string, string>;
  private readonly hooks = new Map<string, Array<{ filter?: Record<string, unknown>; fn: ModHook }>>();
  private readonly scheduledEvery = new Set<() => Promise<void> | void>();
  private readonly scheduledAfter: Array<() => Promise<void> | void> = [];
  private currentSessionId: string;
  private draftText = "";
  private draftError = false;
  private hostStatus: "idle" | "busy" | "waiting" = "idle";
  private waitingFor?: string;
  private pendingDropReason: string | null = null;
  private nowMs = Date.now();
  private turnSeq = 0;
  private inFlightRuns = 0;
  private readonly ctx: Record<string, unknown>;
  readonly wakeSubmissions: ObservedWakeSubmission[] = [];
  onBeforeProcessRun?: (argv: string[]) => Promise<void> | void;
  interceptProcessRun?: (argv: string[]) => { exitCode: number; stdout: string; stderr: string } | null;

  constructor(
    producer: FixtureProducer,
    sharedStore: SharedModStore,
    sessionId: string,
    leaseTtlSeconds = 30,
  ) {
    this.sharedStore = sharedStore;
    this.currentSessionId = sessionId;
    this.envMap = {
      AGENT_WAKE_BIN: ensureAgentWakeBinary(),
      AGENT_WAKE_STATE_DIR: producer.stateDir,
      AGENT_WAKE_PROFILE: producer.profile,
      AGENT_WAKE_HOST_PROFILE: "default",
      AGENT_WAKE_CLAUDE_POLL_MS: "5000",
      AGENT_WAKE_CLAUDE_LEASE_TTL: String(leaseTtlSeconds),
    };

    this.ctx = {
      env: {
        get: async (name: string) => this.envMap[name],
      },
      clock: {
        now: async () => this.nowMs,
        after: (_ms: number, fn: () => Promise<void> | void) => {
          this.scheduledAfter.push(fn);
          return {
            cancel: () => {
              const i = this.scheduledAfter.indexOf(fn);
              if (i >= 0) this.scheduledAfter.splice(i, 1);
            },
          };
        },
        every: (_ms: number, fn: () => Promise<void> | void) => {
          this.scheduledEvery.add(fn);
          return {
            cancel: () => {
              this.scheduledEvery.delete(fn);
            },
          };
        },
      },
      session: {
        id: async () => this.currentSessionId,
        info: async () => ({
          state: {
            status: this.hostStatus,
            ...(this.waitingFor ? { waitingFor: this.waitingFor } : {}),
          },
        }),
      },
      prompt: {
        read: async () => {
          if (this.draftError) throw new Error("composer read unavailable");
          return { text: this.draftText, cursor: this.draftText.length };
        },
        submit: async (payload: { text: string; asUser?: boolean }) => {
          this.inFlightRuns += 1;
          try {
            if (this.pendingDropReason) {
              const drop = this.pendingDropReason;
              this.pendingDropReason = null;
              this.wakeSubmissions.push({ text: payload.text, asUser: payload.asUser, dropped: true });
              return { drop };
            }

            // Mirror observed Claude Code 2.1.348 idle turn ordering:
            // turn.start -> submit.resolved -> turn.step -> turn.complete.
            this.turnSeq += 1;
            const turnId = `cc-turn-${this.turnSeq}`;
            this.wakeSubmissions.push({
              text: payload.text,
              asUser: payload.asUser,
              dropped: false,
            });

            await this.emit("turn.start", {
              turnId,
              text: `The agent-wake plugin sent a message:\n${payload.text}\n\nThis is how Claude Code surfaces a prompt a plugin submits between turns — it starts this turn in the user's place. Address the message above.`,
            });
            const resolved = { text: payload.text, origin: { kind: "plugin", name: "agent-wake" } };

            // Drive turn.step and turn.complete right after submit resolves.
            this.inFlightRuns += 1;
            queueMicrotask(() => {
              void (async () => {
                try {
                  await this.emitGenerator("turn.step", { turnId, index: 0, model: "claude-test", messageCount: 1 });
                  await this.emit("turn.complete", {
                    turnId,
                    reason: "answer",
                    answer: "Handled.",
                    durationMs: 12,
                    isAborted: false,
                  });
                } finally {
                  this.inFlightRuns -= 1;
                }
              })();
            });

            return resolved;
          } finally {
            this.inFlightRuns -= 1;
          }
        },
      },
      store: {
        get: async (key: string, opts?: { isVersioned?: boolean }) => {
          const entry = this.sharedStore.entries.get(key);
          if (opts?.isVersioned) {
            return entry ? { value: entry.value, version: entry.version } : { version: 0 };
          }
          return entry?.value;
        },
        set: async (key: string, value: unknown, opts?: { ifVersion?: number }) => {
          const existing = this.sharedStore.entries.get(key);
          const curVer = existing?.version ?? 0;
          if (opts?.ifVersion !== undefined && opts.ifVersion !== curVer) {
            return { isSet: false, version: curVer };
          }
          const nextVer = this.sharedStore.nextVersion++;
          this.sharedStore.entries.set(key, { value, version: nextVer });
          return { isSet: true, version: nextVer };
        },
      },
      ui: {
        status: () => undefined,
      },
      command: {
        register: async () => undefined,
      },
      tool: {
        register: async () => undefined,
      },
      process: {
        run: async (argv: string[], init?: { cwd?: string; timeoutMs?: number }) => {
          this.inFlightRuns += 1;
          try {
            if (this.onBeforeProcessRun) {
              await this.onBeforeProcessRun(argv);
            }
            if (this.interceptProcessRun) {
              const intercepted = this.interceptProcessRun(argv);
              if (intercepted) {
                return {
                  ...intercepted,
                  isStdoutTruncated: false,
                  isStderrTruncated: false,
                };
              }
            }
            return await new Promise((resolveRun, rejectRun) => {
              const [cmd, ...args] = argv;
              execFile(
                cmd,
                args,
                {
                  cwd: init?.cwd ?? "/",
                  timeout: init?.timeoutMs ?? 15_000,
                  encoding: "utf8",
                  maxBuffer: 4 * 1024 * 1024,
                  env: buildCleanEnv(),
                },
                (err, stdout, stderr) => {
                  if (err && typeof (err as NodeJS.ErrnoException).code === "string" && (err as NodeJS.ErrnoException).code === "ENOENT") {
                    rejectRun(err);
                    return;
                  }
                  const exitCode =
                    err && typeof (err as { status?: number; code?: unknown }).code === "number"
                      ? ((err as unknown as { code: number }).code)
                      : err
                        ? 1
                        : 0;
                  resolveRun({
                    exitCode,
                    stdout: stdout ?? "",
                    stderr: stderr ?? "",
                    isStdoutTruncated: false,
                    isStderrTruncated: false,
                  });
                },
              );
            });
          } finally {
            this.inFlightRuns -= 1;
          }
        },
      },
    };

    register((event, filterOrHook, maybeHook) => {
      const hasFilter = typeof maybeHook === "function";
      const fn = (hasFilter ? maybeHook : filterOrHook) as ModHook;
      const filter = hasFilter ? (filterOrHook as Record<string, unknown>) : undefined;
      const list = this.hooks.get(event) ?? [];
      list.push({ filter, fn });
      this.hooks.set(event, list);
      return { catch: () => undefined };
    });
  }

  get sessionId(): string {
    return this.currentSessionId;
  }

  get consumerId(): string {
    return `claude-code:${this.currentSessionId}`;
  }

  private matchesFilter(filter: Record<string, unknown> | undefined, event: Record<string, unknown>): boolean {
    if (!filter) return true;
    return Object.entries(filter).every(([k, v]) => event[k] === v);
  }

  private async emit(name: string, event: Record<string, unknown>, baseAnswer?: Record<string, unknown>): Promise<Record<string, unknown>> {
    const handlers = (this.hooks.get(name) ?? []).filter((h) => this.matchesFilter(h.filter, event));
    let idx = 0;
    const next = async (ev: Record<string, unknown>): Promise<Record<string, unknown>> => {
      if (idx >= handlers.length) return baseAnswer ?? ev;
      const h = handlers[idx++];
      return (await h.fn(this.ctx, ev, next)) as Record<string, unknown>;
    };
    return next(event);
  }

  private async emitGenerator(name: string, event: Record<string, unknown>): Promise<unknown> {
    const handlers = (this.hooks.get(name) ?? []).filter((h) => this.matchesFilter(h.filter, event));
    if (handlers.length === 0) return { turnId: event.turnId, stopReason: "end_turn" };
    const gen = handlers[0].fn(
      this.ctx,
      event,
      async function* () {
        yield { kind: "text", index: 0, text: "ok" };
        return { turnId: event.turnId, stopReason: "end_turn", answer: "ok", toolUses: [], usage: null };
      } as unknown as (ev: Record<string, unknown>) => unknown,
    ) as AsyncGenerator<unknown, unknown, unknown>;
    let step = await gen.next();
    while (!step.done) step = await gen.next();
    return step.value;
  }

  async start(): Promise<void> {
    await this.emit("session.start", { surface: "terminal", isInteractive: true, cwd: "/work" }, { cwd: "/work" });
    await this.drainAfterTimers();
    await this.waitForIdle();
  }

  private async drainAfterTimers(): Promise<void> {
    while (this.scheduledAfter.length > 0) {
      const fns = this.scheduledAfter.splice(0, this.scheduledAfter.length);
      for (const fn of fns) {
        await fn();
      }
    }
  }

  private async waitForIdle(timeoutMs = 10_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    let quietTicks = 0;
    while (Date.now() < deadline) {
      if (this.scheduledAfter.length > 0) {
        await this.drainAfterTimers();
        quietTicks = 0;
        continue;
      }
      if (this.inFlightRuns > 0) {
        quietTicks = 0;
        await new Promise<void>((r) => setTimeout(r, 10));
        continue;
      }
      quietTicks += 1;
      if (quietTicks >= 3) return;
      await new Promise<void>((r) => setTimeout(r, 10));
    }
  }

  async poll(): Promise<void> {
    await this.waitForIdle();
    this.nowMs = Math.max(this.nowMs + 5_000, Date.now() + 5_000);
    await this.drainAfterTimers();
    for (const fn of [...this.scheduledEvery]) {
      await fn();
    }
    await this.waitForIdle();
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
    await this.emit("session.stop", { isTurnRunning: false, source: "user", via: "terminal" });
    await new Promise<void>((r) => setTimeout(r, 60));
  }

  async sendHumanTurn(text: string): Promise<void> {
    await this.emit("prompt.submit", { text, origin: { kind: "composer" } }, { text });
    await new Promise<void>((r) => setTimeout(r, 80));
  }

  failNextSubmitWithDrop(reason: string): void {
    this.pendingDropReason = reason;
  }

  async forkSession(newSessionId: string): Promise<void> {
    const oldId = this.currentSessionId;
    await this.emit("session.end", { reason: "resume", sessionId: oldId });
    this.currentSessionId = newSessionId;
    await this.emit("session.load", { hasMessages: true }, { id: newSessionId });
    await this.drainAfterTimers();
  }

  async reconnect(): Promise<void> {
    // Emit same-session session.load without detaching so register.js reconnects via continuity_token.
    await this.emit("session.load", { id: this.currentSessionId, hasMessages: true }, { id: this.currentSessionId });
    await this.drainAfterTimers();
  }

  async scheduleReminder(opts: {
    delaySeconds: number;
    summary: string;
    subjectRef?: string;
  }): Promise<{ timerId: string }> {
    const res = await this.emit("tool.call", {
      tool: "mcp__agent-wake__schedule",
      delay_seconds: opts.delaySeconds,
      summary: opts.summary,
      subject_ref: opts.subjectRef ?? "reminder",
      policy: "wake_if_open",
    });
    const parsed = JSON.parse(String(res.result)) as { timer_id: string };
    return { timerId: parsed.timer_id };
  }

  async ackDeliveries(deliveryIds: number[]): Promise<void> {
    await this.emit("tool.call", {
      tool: "mcp__agent-wake__ack",
      delivery_ids: deliveryIds,
    });
  }

  async close(): Promise<void> {
    await this.emit("session.end", { reason: "prompt_input_exit", sessionId: this.currentSessionId });
  }
}

function createClaudeCodeHarness(): ConformanceHarness {
  const sharedStore = createSharedModStore();
  return {
    harnessName: "claude-code",
    clientVersion: "2.1.348",
    expectedConfirmationThreshold: "host_turn_started",
    async openView(producer, opts) {
      const view = new ClaudeCodeModView(
        producer,
        sharedStore,
        opts.sessionId,
        opts.leaseTtlSeconds ?? 30,
      );
      await view.start();
      return view;
    },
  };
}

registerConformanceSuite("claude-code-mod", createClaudeCodeHarness);

test("[conformance:claude-code-mod] fences final session check when /branch rebinds during mark-dispatching", async () => {
  const producer = FixtureProducer.create("aw16-cc-rebind-race-");
  try {
    const oldSessionId = "cc-rebind-old";
    const newSessionId = "cc-rebind-new";
    const oldConsumer = `claude-code:${oldSessionId}`;
    producer.allowConsumer(oldConsumer);
    producer.allowConsumer(`claude-code:${newSessionId}`);

    const sharedStore = createSharedModStore();
    const view = new ClaudeCodeModView(producer, sharedStore, oldSessionId, 30);
    await view.start();
    await view.poll();

    let triggeredRebind = false;
    view.onBeforeProcessRun = async (argv) => {
      if (!triggeredRebind && argv.includes("mark-dispatching")) {
        triggeredRebind = true;
        await view.forkSession(newSessionId);
      }
    };

    const pub = producer.publishExternal(oldConsumer, {
      idempotencyKey: "rebind-race-1",
      policy: "wake_if_open",
      summary: "Old session event racing with /branch",
    });

    await view.poll();
    await view.poll();

    assert.equal(triggeredRebind, true, "expected rebind to fire during mark-dispatching");
    assert.equal(
      view.wakeSubmissions.length,
      0,
      "old session wake must never be submitted into the newly branched session",
    );

    const row = producer.listDeliveries(oldConsumer, true).find((d) => d.delivery_id === pub.delivery_id);
    assert.equal(row?.acked_at, null);
    assert.notEqual(row?.wake_status, "confirmed");

    await view.close();
  } finally {
    producer.cleanup();
  }
});

test("[conformance:claude-code-mod] recovers stale_binding_revision and retries transient wake confirm failure against real core", async () => {
  const producer = FixtureProducer.create("aw16-cc-stale-confirm-");
  try {
    const sessionId = "cc-recover-1";
    const consumerId = `claude-code:${sessionId}`;
    producer.allowConsumer(consumerId);

    const sharedStore = createSharedModStore();
    const view = new ClaudeCodeModView(producer, sharedStore, sessionId, 30);
    await view.start();
    await view.poll();

    // Force a real core stale_binding_revision by externally detaching the active attachment.
    const diagBefore = producer.diagnostics(consumerId);
    const activeSession = diagBefore.sessions.find((s) => s.session_ref.session_id === sessionId);
    assert.ok(activeSession?.owner_attachment_id, "expected active owner attachment");

    const { runAgentWakeJsonSync } = await import("./fixture-producer.ts");
    runAgentWakeJsonSync(
      producer.stateDir,
      [
        "session",
        "detach",
        "--expected-incarnation",
        producer.storeIncarnationId,
        "--attachment-id",
        activeSession.owner_attachment_id,
        "--binding-revision",
        "1",
        "--owner-epoch",
        String(activeSession.owner_epoch),
        "--reason",
        "simulate_expired_lease",
      ],
      { profile: producer.profile },
    );

    // Fail the first wake confirm transiently so turn.step / turn.complete must retry it.
    let confirmAttempts = 0;
    view.interceptProcessRun = (argv) => {
      if (argv.includes("wake") && argv.includes("confirm")) {
        confirmAttempts += 1;
        if (confirmAttempts === 1) {
          return {
            exitCode: 1,
            stdout: JSON.stringify({
              protocol_version: 1,
              ok: false,
              error: { code: "service_unavailable", message: "transient busy", retryable: true },
            }),
            stderr: "",
          };
        }
      }
      return null;
    };

    // Next poll hits real stale_binding_revision, re-attaches automatically, and becomes owner again.
    await eventually(async () => {
      await view.poll();
      const diagRecovered = producer.diagnostics(consumerId);
      const recoveredSession = diagRecovered.sessions.find((s) => s.session_ref.session_id === sessionId);
      return recoveredSession?.owner_attachment_id ? recoveredSession : null;
    });

    // Publish an event after recovery -> first confirm fails transiently, retry confirms cleanly.
    const pub = producer.publishExternal(consumerId, {
      idempotencyKey: "stale-confirm-retry-1",
      policy: "wake_if_open",
      summary: "Event after stale lease recovery",
    });

    const row = await eventually(async () => {
      await view.poll();
      if (confirmAttempts < 2) return null;
      const found = producer.listDeliveries(consumerId, true).find((d) => d.delivery_id === pub.delivery_id);
      return found?.wake_status === "confirmed" ? found : null;
    });
    assert.ok(confirmAttempts >= 2, `expected confirmation retry, got ${confirmAttempts} attempt(s)`);
    assert.equal(row.wake_status, "confirmed", "expected retried confirmation to confirm delivery instead of suppressed_unconfirmed");
    assert.equal(row.acked_at, null);

    await view.close();
  } finally {
    producer.cleanup();
  }
});

test("[conformance:claude-code-mod] fires due scheduled reminder via offline-scheduler fallback without running daemon", async () => {
  const producer = FixtureProducer.create("aw16-cc-offline-sched-");
  try {
    const sessionId = "cc-offline-timer";
    const consumerId = `claude-code:${sessionId}`;

    const sharedStore = createSharedModStore();
    const view = new ClaudeCodeModView(producer, sharedStore, sessionId, 30);
    await view.start();
    await view.poll();

    // Schedule a 0-second reminder and intentionally do NOT run `scheduler start` or `producer.tickScheduler()`.
    await view.scheduleReminder({
      delaySeconds: 0,
      summary: "Offline-scheduler fallback reminder",
      subjectRef: "timer/offline-fallback",
    });

    const timerRow = await eventually(async () => {
      await view.poll();
      const rows = producer.listDeliveries(consumerId, true);
      const found = rows.find((d) => d.subject_ref === "timer/offline-fallback");
      return found?.wake_status === "confirmed" ? found : null;
    });
    assert.ok(timerRow, "expected plugin pollTick to fire due reminder without a running scheduler daemon");
    assert.equal(timerRow.producer_namespace, "agent-wake:scheduler");
    assert.equal(timerRow.wake_status, "confirmed");
    assert.equal(timerRow.acked_at, null);
    assert.equal(view.wakeSubmissions.length, 1);

    await view.close();
  } finally {
    producer.cleanup();
  }
});
