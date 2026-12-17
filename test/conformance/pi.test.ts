import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import {
  createAgentSession,
  DefaultResourceLoader,
  SessionManager,
  SettingsManager,
  type ExtensionAPI,
  type ExtensionFactory,
  type ExtensionUIContext,
} from "@earendil-works/pi-coding-agent";
import piAgentWakeExtension from "../../packages/pi/index.ts";
import { WAKE_NOTICE_TYPE } from "../../packages/pi/guards.ts";
import { startMockProvider, type MockProvider } from "../pi/mock-provider.ts";
import {
  registerConformanceSuite,
  type ConformanceHarness,
  type ConformanceView,
  type ObservedWakeSubmission,
} from "./contract.ts";
import {
  ensureAgentWakeBinary,
  eventually,
  type FixtureProducer,
} from "./fixture-producer.ts";

function ensureSavedSessionFile(sessionDir: string, workDir: string, sessionId: string): string {
  const filePath = join(sessionDir, `${sessionId}.jsonl`);
  const now = new Date().toISOString();
  const header = { type: "session", version: 3, id: sessionId, timestamp: now, cwd: workDir };
  const userMsg = {
    type: "message",
    id: `${sessionId}-m1`,
    parentId: null,
    timestamp: now,
    message: { role: "user", content: [{ type: "text", text: "seed" }], timestamp: Date.now() },
  };
  const assistantMsg = {
    type: "message",
    id: `${sessionId}-m2`,
    parentId: `${sessionId}-m1`,
    timestamp: now,
    message: {
      role: "assistant",
      content: [{ type: "text", text: "ready" }],
      api: "openai-completions",
      provider: "mock",
      model: "mock-model",
      usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
      stopReason: "stop",
      timestamp: Date.now(),
    },
  };
  writeFileSync(filePath, `${JSON.stringify(header)}\n${JSON.stringify(userMsg)}\n${JSON.stringify(assistantMsg)}\n`);
  return filePath;
}

class PiConformanceView implements ConformanceView {
  private readonly producer: FixtureProducer;
  private readonly rootDir: string;
  private readonly agentDir: string;
  private readonly sessionDir: string;
  private readonly workDir: string;
  private readonly provider: MockProvider;
  private currentSessionId: string;
  private session!: Awaited<ReturnType<typeof createAgentSession>>["session"];
  private draftText = "";
  private draftError = false;
  private waitingActive = false;
  private pendingDropReason: string | null = null;
  private registeredTools = new Map<string, { execute: (...args: unknown[]) => Promise<{ content?: Array<{ text?: string }> }> }>();
  private registeredCommands = new Map<string, { handler: (args: string, ctx: unknown) => Promise<void> }>();
  private capturedCtx: unknown;
  private closed = false;
  readonly wakeSubmissions: ObservedWakeSubmission[] = [];

  constructor(
    producer: FixtureProducer,
    provider: MockProvider,
    rootDir: string,
    sessionId: string,
  ) {
    this.producer = producer;
    this.provider = provider;
    this.rootDir = rootDir;
    this.agentDir = join(rootDir, "agent");
    this.sessionDir = join(rootDir, "sessions");
    this.workDir = join(rootDir, "work");
    this.currentSessionId = sessionId;
    for (const d of [this.agentDir, this.sessionDir, this.workDir]) {
      mkdirSync(d, { recursive: true });
    }
    writeFileSync(join(this.agentDir, "models.json"), JSON.stringify(provider.modelsConfig(), null, 2));
  }

  get sessionId(): string {
    return this.currentSessionId;
  }

  get consumerId(): string {
    return `pi:${this.currentSessionId}`;
  }

  private buildUiContext(): ExtensionUIContext {
    return {
      select: async () => undefined,
      confirm: async () => false,
      input: async () => undefined,
      editor: async () => undefined,
      notify: () => undefined,
      onTerminalInput: () => () => undefined,
      setStatus: () => undefined,
      setWorkingMessage: () => undefined,
      setWorkingVisible: () => undefined,
      setWorkingIndicator: () => undefined,
      setHiddenThinkingLabel: () => undefined,
      setWidget: () => undefined,
      setFooter: () => undefined,
      setHeader: () => undefined,
      setTitle: () => undefined,
      custom: async () => undefined,
      pasteToEditor: (t: string) => {
        this.draftText += t;
      },
      setEditorText: (t: string) => {
        this.draftText = t;
      },
      getEditorText: () => {
        if (this.draftError) throw new Error("editor unavailable");
        return this.draftText;
      },
      addAutocompleteProvider: () => undefined,
      setEditorComponent: () => undefined,
      get theme() {
        return undefined as never;
      },
      getAllThemes: () => [],
      getTheme: () => undefined,
      setTheme: () => ({ success: false, error: "noop" }),
      getToolsExpanded: () => false,
      setToolsExpanded: () => undefined,
    } as unknown as ExtensionUIContext;
  }

  async open(): Promise<void> {
    const sessionFile = ensureSavedSessionFile(this.sessionDir, this.workDir, this.currentSessionId);
    const sm = SessionManager.open(sessionFile);
    await this.mountSessionManager(sm);
  }

  private async mountSessionManager(sm: SessionManager): Promise<void> {
    this.registeredTools.clear();
    this.registeredCommands.clear();
    const self = this;

    const wrappedExtension: ExtensionFactory = (pi: ExtensionAPI) => {
      const origSendMessage = pi.sendMessage.bind(pi);
      const origRegisterTool = pi.registerTool.bind(pi);
      const origRegisterCommand = pi.registerCommand.bind(pi);

      const proxy = new Proxy(pi, {
        get(target, prop, receiver) {
          if (prop === "sendMessage") {
            return (msg: { customType?: string; content?: string }, opts?: unknown) => {
              if (msg?.customType === WAKE_NOTICE_TYPE) {
                if (self.pendingDropReason) {
                  const reason = self.pendingDropReason;
                  self.pendingDropReason = null;
                  self.wakeSubmissions.push({
                    text: String(msg.content ?? ""),
                    asUser: false,
                    dropped: true,
                  });
                  throw new Error(reason);
                }
                self.wakeSubmissions.push({
                  text: String(msg.content ?? ""),
                  asUser: false,
                  dropped: false,
                });
              }
              return origSendMessage(msg as never, opts as never);
            };
          }
          if (prop === "registerTool") {
            return (def: { name: string; execute: (...args: unknown[]) => Promise<{ content?: Array<{ text?: string }> }> }) => {
              self.registeredTools.set(def.name, def);
              return origRegisterTool(def as never);
            };
          }
          if (prop === "registerCommand") {
            return (name: string, def: { handler: (args: string, ctx: unknown) => Promise<void> }) => {
              self.registeredCommands.set(name, def);
              return origRegisterCommand(name, def as never);
            };
          }
          const val = Reflect.get(target, prop, receiver);
          return typeof val === "function" ? val.bind(target) : val;
        },
      });

      piAgentWakeExtension(proxy);
      pi.on("session_start", (_ev, ctx) => {
        self.capturedCtx = ctx;
      });
    };

    const loader = new DefaultResourceLoader({
      cwd: this.workDir,
      agentDir: this.agentDir,
      settingsManager: SettingsManager.inMemory(),
      extensionFactories: [wrappedExtension],
      noExtensions: true,
      noSkills: true,
      noPromptTemplates: true,
      noThemes: true,
      noContextFiles: true,
    });
    await loader.reload();

    const { session } = await createAgentSession({
      cwd: this.workDir,
      agentDir: this.agentDir,
      sessionManager: sm,
      settingsManager: SettingsManager.inMemory(),
      resourceLoader: loader,
    });
    this.session = session;
    await session.bindExtensions({
      mode: "tui",
      uiContext: this.buildUiContext(),
    });

    // Wait for Pi extension's initial async attach to land in the core store.
    await eventually(() => {
      const diag = this.producer.diagnostics(this.consumerId);
      return diag.sessions.some((s) => s.active_attachments.length > 0);
    }, 5_000, 25);
  }

  async poll(): Promise<void> {
    if (this.closed) return;
    // Pi runs its own real poll timer (`AGENT_WAKE_PI_POLL_MS = 40`); give it enough time
    // to execute heartbeat, claim, dispatch, provider round-trip, confirm, and turn-settled.
    await sleep(160);
  }

  setDraft(text: string, opts?: { error?: boolean }): void {
    this.draftText = text;
    this.draftError = Boolean(opts?.error);
  }

  setHostStatus(status: "idle" | "busy" | "waiting"): void {
    const wantWaiting = status === "waiting" || status === "busy";
    if (wantWaiting && !this.waitingActive) {
      this.waitingActive = true;
      void this.session.extensionRunner?.emit({
        type: "ui_prompt_start",
        reason: "ui_prompt",
        kind: "confirm",
      });
    } else if (!wantWaiting && this.waitingActive) {
      this.waitingActive = false;
      void this.session.extensionRunner?.emit({
        type: "ui_prompt_end",
        reason: "ui_prompt",
        kind: "confirm",
      });
    }
  }

  async triggerStop(): Promise<void> {
    const cmd = this.registeredCommands.get("agent-wake");
    if (!cmd) throw new Error("agent-wake command not registered");
    await cmd.handler("stop", this.capturedCtx);
  }

  async sendHumanTurn(text: string): Promise<void> {
    await this.session.prompt(text);
    await sleep(80);
  }

  failNextSubmitWithDrop(reason: string): void {
    this.pendingDropReason = reason;
  }

  async forkSession(newSessionId: string): Promise<void> {
    await this.teardownSession();
    this.currentSessionId = newSessionId;
    const forkFile = ensureSavedSessionFile(this.sessionDir, this.workDir, newSessionId);
    const sm = SessionManager.open(forkFile);
    await this.mountSessionManager(sm);
  }

  async reconnect(): Promise<void> {
    // Re-open the same session file without clearing session_stopped.
    await this.teardownSession();
    const file = join(this.sessionDir, `${this.currentSessionId}.jsonl`);
    await this.mountSessionManager(SessionManager.open(file));
  }

  async scheduleReminder(opts: {
    delaySeconds: number;
    summary: string;
    subjectRef?: string;
  }): Promise<{ timerId: string }> {
    const tool = this.registeredTools.get("agent_wake_schedule");
    if (!tool) throw new Error("agent_wake_schedule tool not registered");
    const res = await tool.execute(
      "call-sched",
      {
        delay_seconds: opts.delaySeconds,
        summary: opts.summary,
        subject_ref: opts.subjectRef ?? "reminder",
        policy: "wake_if_open",
      },
      new AbortController().signal,
      () => undefined,
      this.capturedCtx,
    );
    const text = res.content?.[0]?.text ?? "";
    const match = text.match(/tmr_[A-Za-z0-9_-]+/);
    if (!match) {
      const parsed = JSON.parse(text) as { timer_id?: string };
      if (!parsed.timer_id) throw new Error(`Missing timer_id in schedule result: ${text}`);
      return { timerId: parsed.timer_id };
    }
    return { timerId: match[0] };
  }

  async ackDeliveries(deliveryIds: number[]): Promise<void> {
    const tool = this.registeredTools.get("agent_wake_ack");
    if (!tool) throw new Error("agent_wake_ack tool not registered");
    await tool.execute(
      "call-ack",
      { delivery_ids: deliveryIds },
      new AbortController().signal,
      () => undefined,
      this.capturedCtx,
    );
  }

  private async teardownSession(): Promise<void> {
    if (!this.session) return;
    try {
      await this.session.extensionRunner?.emit({ type: "session_shutdown", reason: "quit" });
    } catch {
      // Ignore already-disposed runner.
    }
    this.session.dispose();
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.teardownSession();
  }
}

async function createPiHarness(): Promise<ConformanceHarness> {
  const provider = await startMockProvider();
  const scratchRoot = mkdtempSync(join(tmpdir(), "aw-conformance-pi-"));
  const savedEnv = new Map<string, string | undefined>();
  const envKeys = [
    "AGENT_WAKE_BIN",
    "AGENT_WAKE_STATE_DIR",
    "AGENT_WAKE_PROFILE",
    "AGENT_WAKE_PI_HOST_PROFILE",
    "AGENT_WAKE_PI_POLL_MS",
    "AGENT_WAKE_PI_LEASE_TTL_SECONDS",
  ];
  for (const k of envKeys) savedEnv.set(k, process.env[k]);

  return {
    harnessName: "pi",
    clientVersion: "@earendil-works/pi-coding-agent@1.10.0",
    expectedConfirmationThreshold: "payload_marker_observed",
    async openView(producer, opts) {
      process.env.AGENT_WAKE_BIN = ensureAgentWakeBinary();
      process.env.AGENT_WAKE_STATE_DIR = producer.stateDir;
      process.env.AGENT_WAKE_PROFILE = producer.profile;
      process.env.AGENT_WAKE_PI_HOST_PROFILE = "default";
      process.env.AGENT_WAKE_PI_POLL_MS = "40";
      process.env.AGENT_WAKE_PI_LEASE_TTL_SECONDS = String(opts.leaseTtlSeconds ?? 30);

      const view = new PiConformanceView(producer, provider, scratchRoot, opts.sessionId);
      await view.open();
      return view;
    },
    async dispose() {
      for (const [k, v] of savedEnv.entries()) {
        if (v === undefined) delete process.env[k];
        else process.env[k] = v;
      }
      await provider.close();
      rmSync(scratchRoot, { recursive: true, force: true });
    },
  };
}

registerConformanceSuite("pi", createPiHarness);
