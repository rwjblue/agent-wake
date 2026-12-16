import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import {
  createAgentSession,
  DefaultResourceLoader,
  SessionManager,
  SettingsManager,
} from "@earendil-works/pi-coding-agent";
import { startMockProvider } from "./mock-provider.mjs";
import {
  isExclusiveSqliteLockHeld,
  openInboxStore,
  sessionLiveLockPath,
  tryAcquireExclusiveSqliteLock,
} from "./synthetic-inbox.mjs";
import { createWakeProbeExtension } from "./wake-extension.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const piBin = resolve(here, "node_modules/.bin/pi");
const wakeExtPath = resolve(here, "wake-extension.mjs");
const crashWorkerPath = resolve(here, "crash-worker.mjs");

function makeSandbox(t, prefix = "aw-pi-probe-") {
  const root = mkdtempSync(join(tmpdir(), prefix));
  const agentDir = join(root, "agent");
  const sessionDir = join(root, "sessions");
  const workDir = join(root, "work");
  const otherDir = join(root, "other-work");
  const stateDir = join(root, "wake-state");
  for (const dir of [agentDir, sessionDir, workDir, otherDir, stateDir]) {
    mkdirSync(dir, { recursive: true });
  }
  t.after(() => rmSync(root, { recursive: true, force: true }));
  return { root, agentDir, sessionDir, workDir, otherDir, stateDir };
}

function writeModels(agentDir, provider) {
  writeFileSync(join(agentDir, "models.json"), JSON.stringify(provider.modelsConfig(), null, 2));
}

function readJsonl(filePath) {
  return readFileSync(filePath, "utf8")
    .trim()
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line));
}

function wakeArtifactPaths(stateDir, consumer) {
  const stem = `pi-wake-${createHash("sha256").update(consumer).digest("hex")}`;
  return {
    lease: join(stateDir, `${stem}.sqlite3`),
    cursor: join(stateDir, `${stem}.cursor`),
    pending: join(stateDir, `${stem}.pending`),
  };
}

async function eventually(predicate, timeoutMs = 6000, intervalMs = 25) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await predicate();
    if (val) return val;
    await sleep(intervalMs);
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

function runPiCli(args, options = {}) {
  return new Promise((resolvePromise, reject) => {
    const child = spawn(piBin, args, {
      cwd: options.cwd,
      env: { ...process.env, ...options.env },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => {
      stdout += d;
    });
    child.stderr.on("data", (d) => {
      stderr += d;
    });
    child.on("error", reject);
    child.on("exit", (code, signal) => resolvePromise({ code, signal, stdout, stderr }));
  });
}

function makeUiHarness() {
  let editorText = "";
  const statuses = new Map();
  const notifications = [];
  let pendingConfirm = undefined;

  const uiContext = {
    select: async () => undefined,
    confirm: (title, message) =>
      new Promise((resolveConfirm) => {
        pendingConfirm = { title, message, resolve: resolveConfirm };
      }),
    input: async () => undefined,
    editor: async () => undefined,
    notify: (msg, level = "info") => notifications.push({ msg, level }),
    onTerminalInput: () => () => {},
    setStatus: (key, text) => statuses.set(key, text),
    setWorkingMessage: () => {},
    setHiddenThinkingLabel: () => {},
    setWidget: () => {},
    setFooter: () => {},
    setHeader: () => {},
    setTitle: () => {},
    custom: async () => undefined,
    pasteToEditor: (text) => {
      editorText += text;
    },
    setEditorText: (text) => {
      editorText = text;
    },
    getEditorText: () => editorText,
    setEditorComponent: () => {},
    get theme() {
      return undefined;
    },
    getAllThemes: () => [],
    getTheme: () => undefined,
    setTheme: () => ({ success: false, error: "noop" }),
    getToolsExpanded: () => false,
    setToolsExpanded: () => {},
  };

  return {
    uiContext,
    statuses,
    notifications,
    getEditorText: () => editorText,
    setEditorText: (text) => {
      editorText = text;
    },
    getPendingConfirm: () => pendingConfirm,
    resolveConfirm: (answer) => {
      const current = pendingConfirm;
      pendingConfirm = undefined;
      current?.resolve(answer);
    },
  };
}

async function openSdkSession({
  cwd,
  agentDir,
  sessionManager,
  extraExtensions = [],
  beforeWakeExtensions = [],
  wakeOptions,
}) {
  const traces = [];
  const wake = createWakeProbeExtension({
    pollMs: 30,
    bindOnSessionStart: true,
    ...wakeOptions,
    onTrace: (entry) => traces.push(entry),
  });
  const loader = new DefaultResourceLoader({
    cwd,
    agentDir,
    settingsManager: SettingsManager.inMemory(),
    extensionFactories: [...beforeWakeExtensions, wake.factory, ...extraExtensions],
    noExtensions: true,
    noSkills: true,
    noPromptTemplates: true,
    noThemes: true,
    noContextFiles: true,
  });
  await loader.reload();

  const { session } = await createAgentSession({
    cwd,
    agentDir,
    sessionManager,
    settingsManager: SettingsManager.inMemory(),
    resourceLoader: loader,
  });

  const ui = makeUiHarness();
  await session.bindExtensions({
    mode: "tui",
    uiContext: ui.uiContext,
  });

  return {
    session,
    ui,
    traces,
    wake,
    dispose() {
      wake.controller.detach();
      session.dispose();
      wake.controller.closeStore();
    },
  };
}

test("1. Live interactive Pi TUI (PTY) and SDK sessions A/B: external event wakes only A without keystrokes", async (t) => {
  const provider = await startMockProvider();
  t.after(() => provider.close());
  const sb = makeSandbox(t);
  writeModels(sb.agentDir, provider);
  const store = openInboxStore(sb.stateDir);
  t.after(() => store.close());

  // Create two saved sessions A and B in the same --session-dir via real `pi -p`.
  const baseArgs = [
    "--agent-dir", sb.agentDir,
    "--session-dir", sb.sessionDir,
    "--provider", "mock",
    "--model", "mock-model",
    "--no-extensions", "--no-skills", "--no-mcp", "--no-themes", "--no-context-files", "--offline",
    "-p", "--mode", "json",
  ];
  const resA = await runPiCli([...baseArgs, "Seed session A"], { cwd: sb.workDir });
  assert.equal(resA.code, 0, resA.stderr);
  const resB = await runPiCli([...baseArgs, "Seed session B"], { cwd: sb.workDir });
  assert.equal(resB.code, 0, resB.stderr);

  const files = readdirSync(sb.sessionDir)
    .filter((f) => f.endsWith(".jsonl"))
    .map((f) => join(sb.sessionDir, f));
  assert.equal(files.length, 2);
  const sessionAFile = files.find((f) => readFileSync(f, "utf8").includes("Seed session A"));
  const sessionBFile = files.find((f) => readFileSync(f, "utf8").includes("Seed session B"));
  const idA = readJsonl(sessionAFile)[0].id;
  const idB = readJsonl(sessionBFile)[0].id;
  const rawBBefore = readFileSync(sessionBFile, "utf8");

  // Launch REAL interactive Pi TUI on session A inside a Python PTY (ZERO keystrokes sent).
  const traceFile = join(sb.root, "tui-trace.jsonl");
  const pyPty = `
import os, pty, select, subprocess, sys, time
master, slave = pty.openpty()
proc = subprocess.Popen(sys.argv[1:], stdin=slave, stdout=slave, stderr=slave, close_fds=True, env={**os.environ, "TERM": "xterm-256color"})
os.close(slave)
deadline = time.time() + 12
while proc.poll() is None and time.time() < deadline:
    r, _, _ = select.select([master], [], [], 0.05)
    if r:
        try: os.read(master, 4096)
        except OSError: break
if proc.poll() is None:
    proc.terminate()
    try: proc.wait(timeout=3)
    except subprocess.TimeoutExpired: proc.kill()
os.close(master)
sys.exit(proc.returncode or 0)
`;

  const tui = spawn(
    "python3",
    [
      "-c", pyPty,
      piBin,
      "--agent-dir", sb.agentDir,
      "--session-dir", sb.sessionDir,
      "--session", idA,
      "--provider", "mock",
      "--model", "mock-model",
      "--no-extensions", "-e", wakeExtPath,
      "--no-skills", "--no-mcp", "--no-themes", "--no-context-files", "--offline",
    ],
    {
      cwd: sb.workDir,
      env: {
        ...process.env,
        AGENT_WAKE_STATE_DIR: sb.stateDir,
        AGENT_WAKE_TRACE_FILE: traceFile,
        AGENT_WAKE_POLL_MS: "40",
      },
      stdio: "ignore",
    },
  );
  t.after(() => tui.kill("SIGTERM"));

  await eventually(() => existsSync(traceFile) && readFileSync(traceFile, "utf8").includes('"baseline_established"'));

  const marker = "WAKE-MARKER-TUI-A1";
  const reqCountBefore = provider.requests.length;
  store.publish(`pi:${idA}`, marker, { source: "synthetic-timer" });

  await eventually(() => readFileSync(traceFile, "utf8").includes('"agent_settled"'));
  tui.kill("SIGTERM");
  await new Promise((r) => tui.once("exit", r));

  const traceEntries = readJsonl(traceFile);
  assert.ok(traceEntries.some((e) => e.event === "bound" && e.mode === "tui" && e.sessionId === idA));
  assert.ok(traceEntries.some((e) => e.event === "before_agent_start" && e.messageType === "custom"));
  assert.ok(traceEntries.some((e) => e.event === "before_provider_request" && e.hasRef === true));
  assert.ok(traceEntries.some((e) => e.event === "after_provider_response" && e.status === 200));
  assert.ok(traceEntries.some((e) => e.event === "wake_confirmed_durable"));

  assert.equal(provider.requests.length, reqCountBefore + 1);
  const wakeReqText = JSON.stringify(provider.requests.at(-1).lastMessage);
  assert.ok(wakeReqText.includes(marker), "provider request should include unique marker");
  assert.ok(wakeReqText.includes("Wake reference:"), "provider request should include transient wake reference");

  const entriesA = readJsonl(sessionAFile);
  const wakeEntry = entriesA.find((e) => e.type === "custom_message" && e.customType === "agent-wake-probe");
  assert.ok(wakeEntry, "session A JSONL should contain custom_message wake entry");
  assert.ok(String(wakeEntry.content).includes(marker));
  assert.ok(!String(wakeEntry.content).includes("Wake reference:"), "transient reference must not be persisted");
  assert.equal(entriesA.at(-1).type, "message");
  assert.equal(entriesA.at(-1).message.role, "assistant");

  // Session B must remain completely untouched.
  assert.equal(readFileSync(sessionBFile, "utf8"), rawBBefore);
  assert.notEqual(idA, idB);

  // Also verify simultaneous open A & B SDK sessions in the same directory: only A wakes.
  const openA = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: SessionManager.open(sessionAFile),
    wakeOptions: { stateDir: sb.stateDir },
  });
  const openB = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: SessionManager.open(sessionBFile),
    wakeOptions: { stateDir: sb.stateDir },
  });
  t.after(() => {
    openA.dispose();
    openB.dispose();
  });

  await eventually(() => openA.traces.some((e) => e.event === "baseline_established"));
  await eventually(() => openB.traces.some((e) => e.event === "baseline_established"));
  const beforeSdkReqs = provider.requests.length;
  store.publish(`pi:${idA}`, "WAKE-MARKER-SDK-A2");
  await eventually(() => openA.traces.some((e) => e.event === "agent_settled"));
  await sleep(120);
  assert.equal(provider.requests.length, beforeSdkReqs + 1);
  assert.equal(openB.traces.filter((e) => e.event === "wake_dispatching").length, 0);
  assert.equal(readFileSync(sessionBFile, "utf8"), rawBBefore);
});

test("2. Safety gates: editor draft, pending approval dialog, cancellation/abort, and reopen/reconnect", async (t) => {
  const provider = await startMockProvider();
  t.after(() => provider.close());
  const sb = makeSandbox(t);
  writeModels(sb.agentDir, provider);
  const store = openInboxStore(sb.stateDir);
  t.after(() => store.close());

  const sm = SessionManager.create(sb.workDir, sb.sessionDir);
  const inst = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: sm,
    wakeOptions: { stateDir: sb.stateDir },
  });
  t.after(() => inst.dispose());

  // Seed saved session on disk (Pi defers file creation until first user/assistant message).
  assert.equal(existsSync(sm.getSessionFile()), false, "fresh Pi session must not exist on disk before first turn");
  await inst.session.prompt("Initial saved message");
  const sessionFile = sm.getSessionFile();
  const sessionId = sm.getSessionId();
  assert.equal(existsSync(sessionFile), true, "session file created after first user message");
  await eventually(() => inst.traces.some((e) => e.event === "baseline_established"));

  // 2a. Editor draft blocks wake and is never overwritten.
  inst.ui.setEditorText("half-typed human draft");
  const reqsBeforeDraft = provider.requests.length;
  store.publish(`pi:${sessionId}`, "MARKER-DRAFT-GATE");
  await eventually(() => inst.traces.some((e) => e.event === "wake_deferred" && e.editorLen > 0));
  await sleep(100);
  assert.equal(provider.requests.length, reqsBeforeDraft, "no wake while editor has draft");
  assert.equal(inst.ui.getEditorText(), "half-typed human draft", "editor draft untouched");

  // Clearing draft allows wake to fire.
  inst.ui.setEditorText("");
  await eventually(() => provider.requests.length === reqsBeforeDraft + 1);
  await eventually(() => inst.traces.filter((e) => e.event === "agent_settled").length >= 2);

  // 2b. Pending UI approval dialog (ctx.ui.confirm -> real ExtensionRunner ui_prompt_start/end).
  const reqsBeforeDialog = provider.requests.length;
  const confirmPromise = inst.wake.controller.binding.ctx.ui.confirm("Approve?", "Deploy to prod?");
  await eventually(() => inst.traces.some((e) => e.event === "ui_prompt_start" && e.kind === "confirm"));
  store.publish(`pi:${sessionId}`, "MARKER-DIALOG-GATE");
  await eventually(() => inst.traces.some((e) => e.event === "wake_deferred" && e.prompts > 0));
  await sleep(100);
  assert.equal(provider.requests.length, reqsBeforeDialog, "no wake while confirmation dialog is open");

  inst.ui.resolveConfirm(false);
  assert.equal(await confirmPromise, false);
  await eventually(() => inst.traces.some((e) => e.event === "ui_prompt_end"));
  await eventually(() => provider.requests.length === reqsBeforeDialog + 1);
  await eventually(() => inst.traces.filter((e) => e.event === "agent_settled").length >= 3);

  // 2c. Cancellation / abort pauses wakes until next user prompt.
  provider.setDelay(400);
  const promptPromise = inst.session.prompt("Long running turn to abort");
  await sleep(60);
  await inst.session.abort();
  await promptPromise;
  provider.setDelay(0);
  await eventually(() => inst.traces.some((e) => e.event === "agent_settled" && e.aborted === true));
  await inst.wake.controller.triggerRefresh();

  const reqsWhileStopped = provider.requests.length;
  store.publish(`pi:${sessionId}`, "MARKER-WHILE-STOPPED");
  await eventually(() => inst.traces.some((e) => e.event === "wake_deferred" && e.stopped === "aborted"));
  await sleep(100);
  assert.equal(provider.requests.length, reqsWhileStopped, "no wake while stopped after abort");

  // A new user prompt clears stopped without replaying the stopped-window backlog.
  await inst.session.prompt("User resumes conversation");
  await sleep(120);
  assert.equal(provider.requests.length, reqsWhileStopped + 1, "stopped-window delivery must not auto-replay");

  // A genuinely new event after user resumes wakes cleanly.
  store.publish(`pi:${sessionId}`, "MARKER-AFTER-RESUME");
  await eventually(() => provider.requests.length === reqsWhileStopped + 2);
  await eventually(() => inst.traces.at(-1)?.event === "agent_settled");

  // 2d. Reopen / reconnect: unread backlog shown passively without starting a turn; fresh event wakes.
  inst.dispose();
  store.publish(`pi:${sessionId}`, "MARKER-BACKLOG-WHILE-CLOSED");
  const reqsBeforeReopen = provider.requests.length;

  const reopened = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: SessionManager.open(sessionFile),
    wakeOptions: { stateDir: sb.stateDir },
  });
  t.after(() => reopened.dispose());

  await eventually(() => reopened.traces.some((e) => e.event === "baseline_established"));
  assert.equal(reopened.session.sessionManager.getSessionId(), sessionId);
  assert.ok(reopened.ui.statuses.get("agent-wake-probe")?.includes("unread"));
  await sleep(120);
  assert.equal(provider.requests.length, reqsBeforeReopen, "reopen must not auto-wake for pre-existing backlog");

  store.publish(`pi:${sessionId}`, "MARKER-FRESH-AFTER-REOPEN");
  await eventually(() => provider.requests.length === reqsBeforeReopen + 1);
  assert.ok(JSON.stringify(provider.requests.at(-1).lastMessage).includes("MARKER-FRESH-AFTER-REOPEN"));

  // 2e. Alerts `requiresReopen` consumer-switch fence must survive `/reload` (same SessionManager),
  //     blocking both wakes and registered tools until the chat is closed and reopened.
  const switchedConsumer = "logical:switched-after-reopen";
  reopened.wake.controller.switchConsumer(switchedConsumer);
  await eventually(() => reopened.traces.some((e) => e.event === "consumer_switched_fenced"));
  assert.equal(reopened.wake.controller.binding.requiresReopen, true);
  assert.ok(reopened.ui.statuses.get("agent-wake-probe")?.includes("close and reopen"));

  // Registered `wake_inbox` tool must fail closed while requiresReopen is set.
  provider.enqueueResponses([
    { toolCalls: [{ id: "call_reopen_fence_1", name: "wake_inbox", arguments: {} }] },
    { text: "Tool rejected as expected" },
  ]);
  await reopened.session.prompt("Try calling wake_inbox while fenced");
  const fencedToolMsg = provider.requests.at(-1).messages.find((m) => m.role === "tool");
  assert.ok(fencedToolMsg, "tool error result should be returned to model");
  assert.match(JSON.stringify(fencedToolMsg), /Close and reopen the chat before using wake tools/);

  // Real Pi `/reload` reuses the exact same SessionManager -> requiresReopen must remain true!
  await reopened.session.reload();
  await eventually(
    () => reopened.traces.some((e) => e.event === "bound" && e.consumer === switchedConsumer && e.requiresReopen === true),
  );
  assert.equal(reopened.wake.controller.binding.requiresReopen, true, "requiresReopen must survive session.reload()");

  // Neither a new user prompt nor new deliveries may lift requiresReopen in the same runtime,
  // and registered tools must remain fenced after reload too.
  const reqsAfterReload = provider.requests.length;
  provider.enqueueResponses([
    { toolCalls: [{ id: "call_reopen_fence_after_reload", name: "wake_inbox", arguments: {} }] },
    { text: "Tool still rejected after reload" },
  ]);
  await reopened.session.prompt("User prompt after reload must not clear requiresReopen");
  assert.equal(reopened.wake.controller.binding.requiresReopen, true);
  const postReloadToolMsg = provider.requests.at(-1).messages.find((m) => m.role === "tool");
  assert.ok(postReloadToolMsg, "post-reload tool error result should be returned to model");
  assert.match(JSON.stringify(postReloadToolMsg), /Close and reopen the chat before using wake tools/);
  const reqsAfterReloadPrompt = provider.requests.length;
  store.publish(switchedConsumer, "MARKER-BLOCKED-AFTER-RELOAD");
  await eventually(
    () => reopened.traces.some((e) => e.event === "wake_deferred" && e.requiresReopen === true),
  );
  await sleep(100);
  assert.equal(provider.requests.length, reqsAfterReloadPrompt, "no wake may fire while requiresReopen persists through reload");
  assert.equal(reqsAfterReloadPrompt, reqsAfterReload + 2);
  reopened.dispose();

  // Closing and reopening with a fresh SessionManager lifts the fence cleanly.
  const freshAfterReopen = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: SessionManager.open(sessionFile),
    wakeOptions: { stateDir: sb.stateDir },
  });
  t.after(() => freshAfterReopen.dispose());
  await eventually(() => freshAfterReopen.traces.some((e) => e.event === "baseline_established"));
  assert.equal(freshAfterReopen.wake.controller.binding.consumer, switchedConsumer);
  assert.equal(freshAfterReopen.wake.controller.binding.requiresReopen, false);
  const reqsBeforeFreshSwitch = provider.requests.length;
  store.publish(switchedConsumer, "MARKER-AFTER-REOPEN-LIFTS-FENCE");
  await eventually(() => provider.requests.length === reqsBeforeFreshSwitch + 1);
  assert.ok(JSON.stringify(provider.requests.at(-1).lastMessage).includes("MARKER-AFTER-REOPEN-LIFTS-FENCE"));
});

test("3. Two views of one saved session and fork identity/isolation", async (t) => {
  const provider = await startMockProvider();
  t.after(() => provider.close());
  const sb = makeSandbox(t);
  writeModels(sb.agentDir, provider);
  const store = openInboxStore(sb.stateDir);
  t.after(() => store.close());

  // Seed session A with a persisted custom consumer entry and one wake turn.
  const smSeed = SessionManager.create(sb.workDir, sb.sessionDir);
  const seed = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: smSeed,
    wakeOptions: { stateDir: sb.stateDir },
  });
  await seed.session.prompt("Seed before two views and fork");
  const sessionFileA = smSeed.getSessionFile();
  const idA = smSeed.getSessionId();
  seed.wake.controller.persistConsumer("logical:shared-chat");
  seed.dispose();

  // Open two views on the exact same saved session file & logical consumer.
  const view1 = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: SessionManager.open(sessionFileA),
    wakeOptions: { stateDir: sb.stateDir, pollMs: 25, beforeSendDelayMs: 40 },
  });
  const view2 = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: SessionManager.open(sessionFileA),
    wakeOptions: { stateDir: sb.stateDir, pollMs: 25, beforeSendDelayMs: 40 },
  });
  t.after(() => {
    view1.dispose();
    view2.dispose();
  });

  await eventually(() => view1.traces.some((e) => e.event === "baseline_established"));
  await eventually(() => view2.traces.some((e) => e.event === "baseline_established"));
  assert.equal(view1.wake.controller.binding.consumer, "logical:shared-chat");
  assert.equal(view2.wake.controller.binding.consumer, "logical:shared-chat");

  const reqsBeforeTwoView = provider.requests.length;
  store.publish("logical:shared-chat", "MARKER-TWO-VIEW-1");
  await eventually(
    () =>
      view1.traces.some((e) => e.event === "wake_confirmed_durable") ||
      view2.traces.some((e) => e.event === "wake_confirmed_durable"),
  );
  await sleep(150);
  assert.equal(provider.requests.length, reqsBeforeTwoView + 1, "only ONE view may wake for a delivery");

  // Make whichever view won busy via an editor draft; the other view must take over for the next delivery.
  const winner = view1.traces.some((e) => e.event === "wake_confirmed_durable") ? view1 : view2;
  const standby = winner === view1 ? view2 : view1;
  winner.ui.setEditorText("busy drafting");
  store.publish("logical:shared-chat", "MARKER-TWO-VIEW-FAILOVER");
  await eventually(() => standby.traces.some((e) => e.event === "wake_confirmed_durable"));
  assert.equal(provider.requests.length, reqsBeforeTwoView + 2);

  view1.dispose();
  view2.dispose();

  // Fork A -> F via SessionManager.forkFrom (same mechanism as `pi --fork`).
  const smFork = SessionManager.forkFrom(sessionFileA, sb.workDir, sb.sessionDir);
  const idF = smFork.getSessionId();
  const sessionFileF = smFork.getSessionFile();
  assert.notEqual(idF, idA, "fork must receive a new session ID");
  assert.notEqual(sessionFileF, sessionFileA, "fork must write a new JSONL file");

  const forkEntries = readJsonl(sessionFileF);
  assert.equal(forkEntries[0].parentSession, sessionFileA, "fork header points to parent session file");
  assert.ok(
    forkEntries.some((e) => e.type === "custom" && e.customType === "agent-wake-probe:consumer" && e.data?.id === idA),
    "Pi copies parent custom entries into fork verbatim",
  );
  assert.ok(
    forkEntries.some((e) => e.type === "custom_message" && e.customType === "agent-wake-probe"),
    "Pi copies parent custom_message wake notices into fork verbatim",
  );

  const forkInst = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: smFork,
    wakeOptions: { stateDir: sb.stateDir },
  });
  t.after(() => forkInst.dispose());
  await eventually(() => forkInst.traces.some((e) => e.event === "baseline_established"));

  // Fork must NOT inherit parent's consumer binding (because persisted data.id === idA !== idF).
  assert.equal(forkInst.wake.controller.binding.consumer, `pi:${idF}`);

  // Publishing to parent's consumer must NOT wake fork.
  const reqsBeforeFork = provider.requests.length;
  store.publish("logical:shared-chat", "MARKER-FOR-PARENT-ONLY");
  await sleep(120);
  assert.equal(provider.requests.length, reqsBeforeFork, "fork must not wake on parent consumer");

  // Sending a user prompt in fork must filter out parent's copied wake custom_message from LLM context.
  await forkInst.session.prompt("Question in fork");
  assert.equal(provider.requests.length, reqsBeforeFork + 1);
  const forkReqBody = JSON.stringify(provider.requests.at(-1).messages);
  assert.ok(!forkReqBody.includes("MARKER-TWO-VIEW-1"), "parent wake notices must be stripped from fork context");

  // Also verify CLI `pi --fork <exact-id>` produces a new session ID with parentSession pointing to sessionFileA.
  const cliFork = await runPiCli(
    [
      "--agent-dir", sb.agentDir,
      "--session-dir", sb.sessionDir,
      "--provider", "mock",
      "--model", "mock-model",
      "--no-extensions", "--no-skills", "--no-mcp", "--no-themes", "--no-context-files", "--offline",
      "--fork", idA,
      "-p", "--mode", "json", "CLI fork turn",
    ],
    { cwd: sb.workDir },
  );
  assert.equal(cliFork.code, 0, cliFork.stderr);
  const cliForkHeader = JSON.parse(cliFork.stdout.trim().split("\n")[0]);
  assert.notEqual(cliForkHeader.id, idA);
  assert.equal(cliForkHeader.parentSession, sessionFileA);

  // 3c. Pi `/tree` in-file branch exception: `SessionManager.branch()` moves `leafId` inside the
  //     exact same `.jsonl` file while PRESERVING `sessionId` and `sessionFile` (unlike `/fork`).
  const smTree = SessionManager.open(sessionFileA);
  const firstUserEntry = smTree.getEntries().find((e) => e.type === "message" && e.message?.role === "user");
  assert.ok(firstUserEntry, "session A should have an initial user entry to branch from");
  const leafBeforeBranch = smTree.getLeafId();
  smTree.branch(firstUserEntry.id);
  assert.equal(smTree.getSessionId(), idA, "/tree branch must preserve sessionId");
  assert.equal(smTree.getSessionFile(), sessionFileA, "/tree branch must preserve sessionFile");
  assert.equal(smTree.getLeafId(), firstUserEntry.id, "/tree branch moves leafId in place");
  assert.notEqual(leafBeforeBranch, firstUserEntry.id);
});

test("4. User typing during claim and earlier-extension async input handler race", async (t) => {
  const provider = await startMockProvider();
  t.after(() => provider.close());
  const sb = makeSandbox(t);
  writeModels(sb.agentDir, provider);
  const store = openInboxStore(sb.stateDir);
  t.after(() => store.close());

  // 4a. Typing appears during claim delay -> wake aborts before sendMessage.
  const sm1 = SessionManager.create(sb.workDir, sb.sessionDir);
  const inst1 = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: sm1,
    wakeOptions: { stateDir: sb.stateDir, pollMs: 25, beforeSendDelayMs: 120 },
  });
  t.after(() => inst1.dispose());
  await inst1.session.prompt("Seed 4a");
  const id1 = sm1.getSessionId();
  await eventually(() => inst1.traces.some((e) => e.event === "baseline_established"));

  const reqsBefore4a = provider.requests.length;
  store.publish(`pi:${id1}`, "MARKER-TYPING-DURING-CLAIM");
  // Wait briefly so lease is acquired and beforeSendDelayMs is underway, then type into editor.
  await sleep(70);
  inst1.ui.setEditorText("started typing mid-claim");
  await eventually(() => inst1.traces.some((e) => e.event === "wake_aborted_during_claim"));
  await sleep(120);
  assert.equal(provider.requests.length, reqsBefore4a, "wake aborted when editor draft appeared during claim");
  assert.equal(inst1.ui.getEditorText(), "started typing mid-claim");
  inst1.dispose();

  // 4b. Earlier-extension async input handler race: Pi is still idle while earlier extension awaits!
  let releaseEarlierInput;
  let earlierInputEntered;
  const earlierInputEnteredPromise = new Promise((r) => {
    earlierInputEntered = r;
  });
  const earlierExt = (pi) => {
    pi.on("input", async () => {
      earlierInputEntered();
      await new Promise((r) => {
        releaseEarlierInput = r;
      });
      return { action: "continue" };
    });
  };

  const sm2 = SessionManager.create(sb.workDir, sb.sessionDir);
  const inst2 = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: sm2,
    beforeWakeExtensions: [earlierExt],
    wakeOptions: { stateDir: sb.stateDir, pollMs: 25 },
  });
  t.after(() => inst2.dispose());

  // Seed without triggering the earlier input block by releasing immediately on first prompt.
  const firstPrompt = inst2.session.prompt("Seed 4b");
  await earlierInputEnteredPromise;
  releaseEarlierInput();
  await firstPrompt;
  const id2 = sm2.getSessionId();
  await eventually(() => inst2.traces.some((e) => e.event === "baseline_established"));

  // Now start a second user prompt whose earlier input handler suspends.
  let enteredSecond;
  const enteredSecondPromise = new Promise((r) => {
    enteredSecond = r;
  });
  earlierInputEntered = enteredSecond;

  provider.setDelay(250);
  const userPromptPromise = inst2.session.prompt("Human prompt racing wake");
  await enteredSecondPromise;

  // Prove the exact race condition: Pi still reports isIdle() === true and Wake has NOT seen `input`!
  assert.equal(inst2.session.isIdle, true, "Pi reports isIdle() === true during async input hook");
  assert.equal(inst2.wake.controller.binding.inputPreflight, false, "Wake has not yet observed input");

  // External event arrives during that window and starts a wake run.
  store.publish(`pi:${id2}`, "MARKER-INPUT-RACE");
  await eventually(() => inst2.traces.some((e) => e.event === "wake_dispatching"));
  await eventually(() => inst2.session.isIdle === false);

  // Earlier extension finishes: Pi now sees isStreaming === true and rejects the human prompt (no streamingBehavior)!
  releaseEarlierInput();
  await assert.rejects(
    userPromptPromise,
    /Agent is already processing\. Specify streamingBehavior/,
    "human prompt rejected when wake starts during an earlier extension's async input handler",
  );
  provider.setDelay(0);
  await inst2.session.waitForIdle();
});

test("5. Second extension requesting a wake via Symbol.for('pi.idle-wake.v1')", async (t) => {
  const provider = await startMockProvider();
  t.after(() => provider.close());
  const sb = makeSandbox(t);
  writeModels(sb.agentDir, provider);
  const store = openInboxStore(sb.stateDir);
  t.after(() => store.close());

  const sm = SessionManager.create(sb.workDir, sb.sessionDir);
  const inst = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: sm,
    wakeOptions: { stateDir: sb.stateDir, pollMs: 25 },
  });
  t.after(() => inst.dispose());
  await inst.session.prompt("Seed 5");
  const sessionId = sm.getSessionId();
  await eventually(() => inst.traces.some((e) => e.event === "baseline_established"));

  // Simulate a second extension (e.g. pi-subagents) holding an active pi.idle-wake.v1 reservation.
  const sym = Symbol.for("pi.idle-wake.v1");
  const reservations = globalThis[sym];
  assert.ok(reservations instanceof WeakMap);
  const reservation = { sessionId, sentAt: Date.now() };
  reservations.set(sm, reservation);

  const reqsBefore = provider.requests.length;
  store.publish(`pi:${sessionId}`, "MARKER-COORDINATED-WAKE");
  await eventually(() => inst.traces.some((e) => e.event === "wake_dispatching" && e.triggerTurn === false));
  await sleep(120);
  assert.equal(provider.requests.length, reqsBefore, "must downgrade to passive notice while reservation is fresh");

  // Simulate the other extension's reservation expiring (>10s) without starting a turn.
  reservation.sentAt = Date.now() - 11_000;
  await eventually(() => inst.traces.some((e) => e.event === "wake_dispatching" && e.triggerTurn === true));
  await eventually(() => provider.requests.length === reqsBefore + 1);
  await eventually(() => inst.traces.some((e) => e.event === "wake_confirmed_durable"));
});

test("6. Context transform dropping the notice: accepted != confirmed, unconfirmed suppresses replay", async (t) => {
  const provider = await startMockProvider();
  t.after(() => provider.close());
  const sb = makeSandbox(t);
  writeModels(sb.agentDir, provider);
  const store = openInboxStore(sb.stateDir);
  t.after(() => store.close());

  const dropperExt = (pi) => {
    pi.on("context", (event) => ({
      messages: event.messages.filter((m) => !(m.role === "custom" && m.customType === "agent-wake-probe")),
    }));
  };

  const sm = SessionManager.create(sb.workDir, sb.sessionDir);
  const inst = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: sm,
    extraExtensions: [dropperExt],
    wakeOptions: { stateDir: sb.stateDir, pollMs: 25 },
  });
  await inst.session.prompt("Seed 6");
  const sessionFile = sm.getSessionFile();
  const sessionId = sm.getSessionId();
  const consumer = `pi:${sessionId}`;
  const paths = wakeArtifactPaths(sb.stateDir, consumer);
  await eventually(() => inst.traces.some((e) => e.event === "baseline_established"));

  const reqsBefore = provider.requests.length;
  const cursor1 = store.publish(consumer, "MARKER-DROPPED-IN-CONTEXT");
  await eventually(() => inst.traces.some((e) => e.event === "wake_unconfirmed_recorded"));

  // Message WAS accepted by Pi and a provider request WAS sent, yet the notice was absent at before_provider_request!
  assert.ok(inst.traces.some((e) => e.event === "wake_message_accepted"));
  assert.ok(inst.traces.some((e) => e.event === "before_provider_request" && e.hasRef === false));
  assert.equal(provider.requests.length, reqsBefore + 1);
  assert.ok(!JSON.stringify(provider.requests.at(-1).messages).includes("MARKER-DROPPED-IN-CONTEXT"));

  // Durable state: no confirmed cursor file, pending file records `unconfirmed <dev:ino> <cursor1>`.
  assert.equal(existsSync(paths.cursor), false);
  assert.match(readFileSync(paths.pending, "utf8").trim(), new RegExp(`^unconfirmed \\d+:\\d+ ${cursor1}$`));
  assert.ok(inst.ui.notifications.some((n) => n.level === "warning" && n.msg.includes("could not confirm")));
  inst.dispose();

  // Reopen WITHOUT dropper: cursor1 must NOT be replayed, but a newer cursor2 MUST wake and confirm.
  const reopened = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: SessionManager.open(sessionFile),
    wakeOptions: { stateDir: sb.stateDir, pollMs: 25 },
  });
  t.after(() => reopened.dispose());
  await eventually(() => reopened.traces.some((e) => e.event === "baseline_established"));
  await sleep(120);
  assert.equal(provider.requests.length, reqsBefore + 1, "unconfirmed cursor1 must not replay on reopen");

  const cursor2 = store.publish(consumer, "MARKER-AFTER-UNCONFIRMED");
  await eventually(() => reopened.traces.some((e) => e.event === "wake_confirmed_durable"));
  assert.equal(provider.requests.length, reqsBefore + 2);
  assert.equal(existsSync(paths.pending), false, "confirmed wake clears pending file");
  assert.match(readFileSync(paths.cursor, "utf8").trim(), new RegExp(`^\\d+:\\d+ ${cursor2}$`));
  reopened.dispose();

  // 6b. Later `before_provider_request` handler rewriting the payload AFTER the wake extension's
  //     `before_provider_request` already confirmed `hasRef: true`: proves hook-order ceiling.
  const laterRewriterExt = (pi) => {
    pi.on("before_provider_request", (event) => {
      const payload = event.payload;
      if (!payload || !Array.isArray(payload.messages)) return undefined;
      return {
        ...payload,
        messages: payload.messages.filter(
          (m) => !JSON.stringify(m).includes("MARKER-STRIPPED-BY-LATER-BPR"),
        ),
      };
    });
  };
  const smRewrite = SessionManager.open(sessionFile);
  const rewrittenInst = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: smRewrite,
    extraExtensions: [laterRewriterExt],
    wakeOptions: { stateDir: sb.stateDir, pollMs: 25 },
  });
  t.after(() => rewrittenInst.dispose());
  await eventually(() => rewrittenInst.traces.some((e) => e.event === "baseline_established"));

  const reqsBeforeRewrite = provider.requests.length;
  const cursor3 = store.publish(consumer, "MARKER-STRIPPED-BY-LATER-BPR");
  await eventually(() => rewrittenInst.traces.some((e) => e.event === "agent_settled"));
  assert.equal(provider.requests.length, reqsBeforeRewrite + 1);

  // Wake extension ran earlier in the before_provider_request chain, so it falsely saw hasRef: true
  // and advanced `.cursor`, even though the actual wire request omitted the wake notice!
  assert.ok(rewrittenInst.traces.some((e) => e.event === "before_provider_request" && e.hasRef === true));
  assert.ok(rewrittenInst.traces.some((e) => e.event === "wake_confirmed_durable" && e.cursor === cursor3));
  const wirePayload = JSON.stringify(provider.requests.at(-1).messages);
  assert.equal(
    wirePayload.includes("MARKER-STRIPPED-BY-LATER-BPR"),
    false,
    "later before_provider_request handler stripped the notice after earlier hook confirmed",
  );
  assert.equal(
    wirePayload.includes("Wake reference:"),
    false,
    "later before_provider_request handler stripped the transient wake reference too",
  );
});

test("7. Crash (SIGKILL) between submission and confirmation: surviving evidence and fail-closed recovery", async (t) => {
  const provider = await startMockProvider();
  t.after(() => provider.close());
  const sb = makeSandbox(t);
  writeModels(sb.agentDir, provider);
  const store = openInboxStore(sb.stateDir);
  t.after(() => store.close());

  // Seed a saved session first.
  const seed = await runPiCli(
    [
      "--agent-dir", sb.agentDir,
      "--session-dir", sb.sessionDir,
      "--provider", "mock",
      "--model", "mock-model",
      "--no-extensions", "--no-skills", "--no-mcp", "--no-themes", "--no-context-files", "--offline",
      "-p", "Seed before crash test",
    ],
    { cwd: sb.workDir },
  );
  assert.equal(seed.code, 0, seed.stderr);
  const sessionFile = join(
    sb.sessionDir,
    readdirSync(sb.sessionDir).find((f) => f.endsWith(".jsonl")),
  );
  const sessionId = readJsonl(sessionFile)[0].id;
  const consumer = `pi:${sessionId}`;
  const paths = wakeArtifactPaths(sb.stateDir, consumer);
  const traceFile = join(sb.root, "crash-trace.jsonl");

  const worker = spawn(process.execPath, [crashWorkerPath], {
    env: {
      ...process.env,
      AGENT_DIR: sb.agentDir,
      SESSION_FILE: sessionFile,
      WORK_DIR: sb.workDir,
      AGENT_WAKE_STATE_DIR: sb.stateDir,
      AGENT_WAKE_TRACE_FILE: traceFile,
    },
    stdio: "ignore",
  });

  await eventually(() => existsSync(join(sb.stateDir, "crash-worker.ready")));
  const reqsBeforeCrash = provider.requests.length;
  const crashedCursor = store.publish(consumer, "MARKER-CRASH-WINDOW");

  const exitInfo = await new Promise((resolveExit) =>
    worker.once("exit", (code, signal) => resolveExit({ code, signal })),
  );
  assert.equal(exitInfo.signal, "SIGKILL", "child must die abruptly via SIGKILL mid-wake");

  // Evidence surviving the crash:
  // 1. OS released the SQLite EXCLUSIVE lease automatically.
  const leaseProbe = tryAcquireExclusiveSqliteLock(paths.lease);
  assert.ok(leaseProbe, "OS must release SQLite EXCLUSIVE lease immediately on SIGKILL");
  leaseProbe.release();

  // 2. Pending file remains stuck in `starting <dev:ino> <cursor>`.
  assert.equal(existsSync(paths.pending), true);
  assert.match(readFileSync(paths.pending, "utf8").trim(), new RegExp(`^starting \\d+:\\d+ ${crashedCursor}$`));

  // 3. Cursor file was never written; no provider request left the process.
  assert.equal(existsSync(paths.cursor), false);
  assert.equal(provider.requests.length, reqsBeforeCrash);

  // 4. A reopened session fails closed rather than replaying.
  const recovered = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: SessionManager.open(sessionFile),
    wakeOptions: { stateDir: sb.stateDir, pollMs: 25 },
  });
  t.after(() => recovered.dispose());
  await eventually(() => recovered.traces.some((e) => e.event === "baseline_established"));
  // Publish another event so the reopened session attempts to claim the lease and sees `starting`.
  store.publish(consumer, "MARKER-AFTER-CRASH");
  await eventually(() => recovered.traces.some((e) => e.event === "wake_interrupted_blocked"));
  await sleep(100);
  assert.equal(provider.requests.length, reqsBeforeCrash, "interrupted starting marker must fail closed without replay");
});

test("8. Pull, passive notice, and next-turn context surfaces", async (t) => {
  const provider = await startMockProvider();
  t.after(() => provider.close());
  const sb = makeSandbox(t);
  writeModels(sb.agentDir, provider);
  const store = openInboxStore(sb.stateDir);
  t.after(() => store.close());

  const sm = SessionManager.create(sb.workDir, sb.sessionDir);
  let injectBeforeStart = false;
  const beforeStartExt = (pi) => {
    pi.on("before_agent_start", (event) => {
      if (event.messageType === "user" && injectBeforeStart) {
        injectBeforeStart = false;
        return {
          message: {
            customType: "agent-wake-probe:before-start",
            content: "BEFORE-AGENT-START-CONTEXT-1",
            display: false,
          },
        };
      }
    });
  };
  const inst = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: sm,
    extraExtensions: [beforeStartExt],
    wakeOptions: { stateDir: sb.stateDir, pollMs: 60_000 }, // Manual refresh for deterministic surface test
  });
  await inst.session.prompt("Seed 8");
  const sessionFile = sm.getSessionFile();
  const sessionId = sm.getSessionId();
  const consumer = `pi:${sessionId}`;

  // 8a. Pull via registered Pi extension tools (`wake_inbox` and `wake_ack`) invoked by real model turns:
  //     reading via `wake_inbox` must NOT implicitly ACK; calling `wake_ack` marks the delivery read.
  const id1 = store.publish(consumer, "MARKER-PULL-1");
  provider.enqueueResponses([
    { toolCalls: [{ id: "call_pull_1", name: "wake_inbox", arguments: {} }] },
    { text: "Read inbox without acking" },
  ]);
  await inst.session.prompt("Check wake_inbox without acknowledging");
  assert.ok(
    inst.traces.some((e) => e.event === "tool_executed" && e.tool === "wake_inbox" && e.count === 1),
    "Pi must execute registered wake_inbox extension tool",
  );
  const inboxToolMsg = provider.requests.at(-1).messages.find((m) => m.role === "tool");
  assert.ok(inboxToolMsg && JSON.stringify(inboxToolMsg).includes("MARKER-PULL-1"));
  assert.equal(store.snapshot(consumer).unread, 1, "invoking wake_inbox must not implicitly ack");

  provider.enqueueResponses([
    { toolCalls: [{ id: "call_ack_1", name: "wake_ack", arguments: { ids: [id1] } }] },
    { text: "Acknowledged delivery" },
  ]);
  await inst.session.prompt("Acknowledge delivery via wake_ack");
  assert.ok(
    inst.traces.some(
      (e) => e.event === "tool_executed" && e.tool === "wake_ack" && JSON.stringify(e.acked) === JSON.stringify([id1]),
    ),
    "Pi must execute registered wake_ack extension tool",
  );
  assert.equal(store.snapshot(consumer).unread, 0, "invoking wake_ack must mark delivery read");

  // 8b. Passive notice: triggerTurn: false appends to JSONL without starting a turn.
  const reqsBeforePassive = provider.requests.length;
  inst.wake.controller.sendPassive("PASSIVE-NOTICE-1");
  await sleep(80);
  assert.equal(provider.requests.length, reqsBeforePassive, "passive notice must not start a turn");
  assert.ok(
    readJsonl(sessionFile).some((e) => e.type === "custom_message" && e.content === "PASSIVE-NOTICE-1"),
    "triggerTurn: false custom message is persisted to JSONL",
  );

  // 8c. Next-turn context: deliverAs: 'nextTurn' stays in memory (no turn, not persisted yet),
  //     and is injected into the next user-initiated turn's provider request.
  const reqsBeforeNext = provider.requests.length;
  inst.wake.controller.sendNextTurn("NEXT-TURN-CONTEXT-1");
  await sleep(80);
  assert.equal(provider.requests.length, reqsBeforeNext, "nextTurn must not start a turn");
  assert.equal(
    readFileSync(sessionFile, "utf8").includes("NEXT-TURN-CONTEXT-1"),
    false,
    "nextTurn message is NOT persisted until the next run starts",
  );
  await inst.session.prompt("Human starts next turn");
  assert.equal(provider.requests.length, reqsBeforeNext + 1);
  assert.ok(
    JSON.stringify(provider.requests.at(-1).messages).includes("NEXT-TURN-CONTEXT-1"),
    "nextTurn context delivered alongside next user prompt",
  );

  // Also verify `before_agent_start` returning `{ message }` injects context on the next user turn.
  injectBeforeStart = true;
  await inst.session.prompt("Human starts another turn");
  assert.equal(provider.requests.length, reqsBeforeNext + 2);
  assert.ok(
    JSON.stringify(provider.requests.at(-1).messages).includes("BEFORE-AGENT-START-CONTEXT-1"),
    "before_agent_start message injected into next user turn",
  );

  // Ephemerality check: a queued nextTurn message is lost if Pi exits before the next user turn.
  inst.wake.controller.sendNextTurn("NEXT-TURN-LOST-ON-EXIT");
  inst.dispose();
  assert.equal(
    readFileSync(sessionFile, "utf8").includes("NEXT-TURN-LOST-ON-EXIT"),
    false,
    "unconsumed nextTurn message is lost on exit",
  );
});

test("9. Closed-session resume (pi --session <exact-id>) and second-writer hazard outside tmux", async (t) => {
  const provider = await startMockProvider();
  t.after(() => provider.close());
  const sb = makeSandbox(t);
  writeModels(sb.agentDir, provider);

  const common = [
    "--agent-dir", sb.agentDir,
    "--session-dir", sb.sessionDir,
    "--provider", "mock",
    "--model", "mock-model",
    "--no-extensions", "--no-skills", "--no-mcp", "--no-themes", "--no-context-files", "--offline",
  ];

  // Create two closed sessions A and B in one directory.
  assert.equal((await runPiCli([...common, "-p", "Closed session A initial"], { cwd: sb.workDir })).code, 0);
  assert.equal((await runPiCli([...common, "-p", "Closed session B initial"], { cwd: sb.workDir })).code, 0);
  const files = readdirSync(sb.sessionDir)
    .filter((f) => f.endsWith(".jsonl"))
    .map((f) => join(sb.sessionDir, f));
  const fileA = files.find((f) => readFileSync(f, "utf8").includes("Closed session A initial"));
  const fileB = files.find((f) => readFileSync(f, "utf8").includes("Closed session B initial"));
  const idA = readJsonl(fileA)[0].id;
  const rawBBefore = readFileSync(fileB, "utf8");

  // 9a. Exact closed-session resume via `pi --session <exact-id>` from the session's cwd.
  const resumeMarker = "CLOSED-RESUME-MARKER-1";
  const resumed = await runPiCli(
    [...common, "--session", idA, "-p", "--mode", "json", resumeMarker],
    { cwd: sb.workDir },
  );
  assert.equal(resumed.code, 0, resumed.stderr);
  const resumedHeader = JSON.parse(resumed.stdout.trim().split("\n")[0]);
  assert.equal(resumedHeader.id, idA, "resumed session keeps exact ID");
  const lastReq = provider.requests.at(-1);
  assert.ok(JSON.stringify(lastReq.messages).includes("Closed session A initial"), "prior A history sent to provider");
  assert.ok(JSON.stringify(lastReq.messages).includes(resumeMarker), "resume marker sent to provider");
  assert.equal(readFileSync(fileB, "utf8"), rawBBefore, "session B untouched by resuming A");

  // 9b. Cross-cwd `--session <exact-id>` prompts for fork on stderr and aborts with exit 0 on non-interactive EOF.
  const crossCwdById = await runPiCli(
    [...common, "--session", idA, "-p", "SHOULD-NOT-RUN"],
    { cwd: sb.otherDir },
  );
  assert.equal(crossCwdById.code, 0);
  const crossCwdCombined = `${crossCwdById.stdout}\n${crossCwdById.stderr}`;
  assert.match(crossCwdCombined, /Session found in different project:/);
  assert.match(crossCwdCombined, /Fork this session into current directory\?/);
  assert.equal(readFileSync(fileA, "utf8").includes("SHOULD-NOT-RUN"), false);

  // 9c. Cross-cwd `--session <exact-file-path>` opens A directly without prompting.
  const crossCwdByPath = await runPiCli(
    [...common, "--session", fileA, "-p", "CROSS-CWD-BY-PATH-MARKER"],
    { cwd: sb.otherDir },
  );
  assert.equal(crossCwdByPath.code, 0, crossCwdByPath.stderr);
  assert.ok(readFileSync(fileA, "utf8").includes("CROSS-CWD-BY-PATH-MARKER"));

  // 9d. `--session-id <missing-id>` silently creates a new session (unsafe for strict resume).
  const missingId = "11111111-2222-4333-8444-555555555555";
  const createdMissing = await runPiCli(
    [...common, "--session-id", missingId, "-p", "Created unexpectedly"],
    { cwd: sb.workDir },
  );
  assert.equal(createdMissing.code, 0);
  assert.match(createdMissing.stderr, /creating a new session with that id/i);

  // 9e. Second-writer hazard outside any terminal multiplexer (plain RPC background process):
  //     1) Pi holds NO open fd on fileA while idle (lsof / /proc/<pid>/fd cannot detect it).
  //     2) Launching `pi --session <idA>` concurrently succeeds with NO lock error and causes a silent tree fork!
  const rpc1 = spawn(piBin, [...common, "--mode", "rpc", "--session", idA], {
    cwd: sb.workDir,
    stdio: ["pipe", "pipe", "pipe"],
  });
  t.after(() => rpc1.kill("SIGTERM"));
  let rpc1Out = "";
  rpc1.stdout.on("data", (d) => {
    rpc1Out += d;
  });
  rpc1.stdin.write(`${JSON.stringify({ id: "s1", type: "get_state" })}\n`);
  await eventually(() => rpc1Out.includes('"id":"s1"'));

  // Check Linux /proc/<pid>/fd: confirm Pi holds NO open descriptor on fileA while idle.
  if (existsSync(`/proc/${rpc1.pid}/fd`)) {
    const openTargets = readdirSync(`/proc/${rpc1.pid}/fd`)
      .map((fd) => {
        try {
          return readlinkSync(`/proc/${rpc1.pid}/fd/${fd}`);
        } catch {
          return "";
        }
      })
      .filter(Boolean);
    assert.equal(
      openTargets.some((target) => target === fileA),
      false,
      "Pi does NOT keep session .jsonl fd open while idle",
    );
  }

  // Concurrent second writer opens the exact same session file A with zero error.
  const writer2 = await runPiCli([...common, "--session", idA, "-p", "CONCURRENT-WRITER-2"], {
    cwd: sb.workDir,
  });
  assert.equal(writer2.code, 0, "Pi lacks session file locking so second writer succeeds");

  // Process 1 (still holding stale in-memory leafId) now appends a turn -> silent tree fork inside fileA!
  rpc1.stdin.write(`${JSON.stringify({ id: "p1", type: "prompt", message: "CONCURRENT-WRITER-1" })}\n`);
  await eventually(() => rpc1Out.includes('"type":"agent_settled"'));
  rpc1.kill("SIGTERM");
  await new Promise((r) => rpc1.once("exit", r));

  const entriesAfterCollision = readJsonl(fileA);
  const w1User = entriesAfterCollision.find(
    (e) => e.type === "message" && e.message?.role === "user" && JSON.stringify(e.message).includes("CONCURRENT-WRITER-1"),
  );
  const w2User = entriesAfterCollision.find(
    (e) => e.type === "message" && e.message?.role === "user" && JSON.stringify(e.message).includes("CONCURRENT-WRITER-2"),
  );
  assert.ok(w1User && w2User, "both concurrent writers appended to the same JSONL file");
  assert.equal(
    w1User.parentId,
    w2User.parentId,
    "concurrent writers share the same stale parentId, creating a silent fork inside the session file",
  );

  // 9f. Unsaved -> first save: brand-new session does NOT hold live lock before its first turn
  //     creates the JSONL file, then lazily acquires the live-session lock immediately upon first save.
  const smFresh = SessionManager.create(sb.workDir, sb.sessionDir);
  const freshFile = smFresh.getSessionFile();
  const freshLiveLock = sessionLiveLockPath(sb.stateDir, freshFile);
  assert.equal(existsSync(freshFile), false);
  const freshInst = await openSdkSession({
    cwd: sb.workDir,
    agentDir: sb.agentDir,
    sessionManager: smFresh,
    wakeOptions: { stateDir: sb.stateDir, holdLiveLock: true, liveLockMode: "shared", pollMs: 60_000 },
  });
  t.after(() => freshInst.dispose());
  assert.equal(existsSync(freshFile), false);
  assert.equal(isExclusiveSqliteLockHeld(freshLiveLock), false, "unsaved session holds no live lock yet");

  await freshInst.session.prompt("First turn materializes session file");
  assert.equal(existsSync(freshFile), true);
  assert.ok(
    freshInst.traces.some((e) => e.event === "live_lock_result" && e.mode === "shared" && e.acquired === true),
    "lazy ensureLiveLock acquires live lock on first save",
  );
  assert.equal(isExclusiveSqliteLockHeld(freshLiveLock), true, "saved session now blocks launcher BEGIN EXCLUSIVE");
  freshInst.dispose();
  assert.equal(isExclusiveSqliteLockHeld(freshLiveLock), false, "dispose releases live lock");

  // Helper to spawn a real interactive Pi TUI process in a PTY outside tmux.
  const pyPty = `
import os, pty, select, signal, subprocess, sys, time
master, slave = pty.openpty()
proc = subprocess.Popen(sys.argv[1:], stdin=slave, stdout=slave, stderr=slave, close_fds=True, env={**os.environ, "TERM": "xterm-256color"})
os.close(slave)
stop_sig = [None]
def handle_term(signum, _frame):
    stop_sig[0] = signal.SIGKILL if signum == signal.SIGUSR1 else signal.SIGTERM
signal.signal(signal.SIGTERM, handle_term)
signal.signal(signal.SIGUSR1, handle_term)
deadline = time.time() + 12
while proc.poll() is None and time.time() < deadline and stop_sig[0] is None:
    r, _, _ = select.select([master], [], [], 0.05)
    if r:
        try: os.read(master, 4096)
        except OSError: break
if proc.poll() is None:
    if stop_sig[0] == signal.SIGKILL:
        proc.kill()
    else:
        proc.terminate()
    try: proc.wait(timeout=3)
    except subprocess.TimeoutExpired: proc.kill()
os.close(master)
`;
  const spawnProtectedTui = (sessionFile, traceFile, extraEnv = {}) => {
    const child = spawn(
      "python3",
      [
        "-c", pyPty,
        piBin,
        "--agent-dir", sb.agentDir,
        "--session-dir", sb.sessionDir,
        "--session", sessionFile,
        "--provider", "mock",
        "--model", "mock-model",
        "--no-extensions", "-e", wakeExtPath,
        "--no-skills", "--no-mcp", "--no-themes", "--no-context-files", "--offline",
      ],
      {
        cwd: sb.workDir,
        env: {
          ...process.env,
          AGENT_WAKE_STATE_DIR: sb.stateDir,
          AGENT_WAKE_TRACE_FILE: traceFile,
          AGENT_WAKE_LIVE_LOCK: "1",
          AGENT_WAKE_POLL_MS: "40",
          ...extraEnv,
        },
        stdio: "ignore",
      },
    );
    t.after(() => child.kill("SIGTERM"));
    return child;
  };

  const store = openInboxStore(sb.stateDir);
  t.after(() => store.close());
  const idB = readJsonl(fileB)[0].id;
  const liveLockB = sessionLiveLockPath(sb.stateDir, fileB);
  assert.equal(isExclusiveSqliteLockHeld(liveLockB), false);

  // 9g. Negative control (single-holder EXCLUSIVE live lock):
  //     View 1 acquires EXCLUSIVE; View 2 fails lock acquisition (wakes fenced via liveLockFailed);
  //     when View 1 (the sole lock holder) exits while View 2 still lives, the lock reads FREE!
  const exTrace1 = join(sb.root, "livelock-ex-1.jsonl");
  const exTrace2 = join(sb.root, "livelock-ex-2.jsonl");
  const exView1 = spawnProtectedTui(fileB, exTrace1, { AGENT_WAKE_LIVE_LOCK_MODE: "exclusive" });
  await eventually(() => existsSync(exTrace1) && readFileSync(exTrace1, "utf8").includes('"live_lock_result"'));
  assert.ok(readJsonl(exTrace1).some((e) => e.event === "live_lock_result" && e.mode === "exclusive" && e.acquired === true));
  assert.equal(isExclusiveSqliteLockHeld(liveLockB), true);

  const exView2 = spawnProtectedTui(fileB, exTrace2, { AGENT_WAKE_LIVE_LOCK_MODE: "exclusive" });
  await eventually(() => existsSync(exTrace2) && readFileSync(exTrace2, "utf8").includes('"baseline_established"'));
  assert.ok(
    readJsonl(exTrace2).some((e) => e.event === "live_lock_result" && e.mode === "exclusive" && e.acquired === false),
    "second view fails to acquire single-holder exclusive live lock",
  );

  // View 1 exits while View 2 stays alive: single-holder exclusive lock drops to FREE!
  exView1.kill("SIGTERM");
  await new Promise((r) => exView1.once("exit", r));
  await eventually(() => !isExclusiveSqliteLockHeld(liveLockB));
  assert.equal(exView2.exitCode, null, "View 2 is STILL alive while exclusive lock now reads free!");
  assert.equal(
    isExclusiveSqliteLockHeld(liveLockB),
    false,
    "single-holder exclusive lock cannot protect a surviving second view after the lock holder exits",
  );
  // View 2's wakes remain fenced because liveLockFailed was set when it failed acquisition.
  store.publish(`pi:${idB}`, "MARKER-FENCED-FAILED-LOCK");
  await eventually(() => readFileSync(exTrace2, "utf8").includes('"liveLockFailed":true'));
  exView2.kill("SIGTERM");
  await new Promise((r) => exView2.once("exit", r));

  // 9h. Multi-view SQLite DELETE-mode SHARED live-session lock across two separate Pi TUI processes:
  //     Both views hold SHARED; View 1 dying via SIGKILL leaves View 2's SHARED lock blocking launcher
  //     BEGIN EXCLUSIVE until View 2 also exits; and launcher holding EXCLUSIVE fences a late view.
  const shTrace1 = join(sb.root, "livelock-sh-1.jsonl");
  const shTrace2 = join(sb.root, "livelock-sh-2.jsonl");
  const shView1 = spawnProtectedTui(fileB, shTrace1, { AGENT_WAKE_LIVE_LOCK_MODE: "shared" });
  await eventually(() => existsSync(shTrace1) && readFileSync(shTrace1, "utf8").includes('"live_lock_result"'));
  assert.ok(readJsonl(shTrace1).some((e) => e.event === "live_lock_result" && e.mode === "shared" && e.acquired === true));
  assert.equal(isExclusiveSqliteLockHeld(liveLockB), true);

  const shView2 = spawnProtectedTui(fileB, shTrace2, { AGENT_WAKE_LIVE_LOCK_MODE: "shared" });
  await eventually(() => existsSync(shTrace2) && readFileSync(shTrace2, "utf8").includes('"live_lock_result"'));
  assert.ok(readJsonl(shTrace2).some((e) => e.event === "live_lock_result" && e.mode === "shared" && e.acquired === true));
  assert.equal(isExclusiveSqliteLockHeld(liveLockB), true);

  // Kill View 1's Pi process abruptly via SIGKILL (via SIGUSR1 to PTY wrapper) while View 2 stays alive:
  // View 2's SHARED lock MUST keep blocking launcher BEGIN EXCLUSIVE!
  shView1.kill("SIGUSR1");
  await new Promise((r) => shView1.once("exit", r));
  await sleep(100);
  assert.equal(shView2.exitCode, null, "View 2 remains alive");
  assert.equal(
    isExclusiveSqliteLockHeld(liveLockB),
    true,
    "View 2's SHARED lock keeps blocking launcher BEGIN EXCLUSIVE after View 1 dies",
  );

  shView2.kill("SIGTERM");
  await new Promise((r) => shView2.once("exit", r));
  await eventually(() => !isExclusiveSqliteLockHeld(liveLockB));

  // Reverse contention: launcher holds BEGIN EXCLUSIVE first -> newly opening Pi TUI fails SHARED
  // acquisition and fences wakes.
  const launcherLease = tryAcquireExclusiveSqliteLock(liveLockB);
  assert.ok(launcherLease, "launcher acquires exclusive lock once all live views exit");
  t.after(() => launcherLease.release());
  const lateTrace = join(sb.root, "livelock-sh-late.jsonl");
  const lateView = spawnProtectedTui(fileB, lateTrace, { AGENT_WAKE_LIVE_LOCK_MODE: "shared" });
  await eventually(() => existsSync(lateTrace) && readFileSync(lateTrace, "utf8").includes('"baseline_established"'));
  assert.ok(
    readJsonl(lateTrace).some((e) => e.event === "live_lock_result" && e.mode === "shared" && e.acquired === false),
    "late Pi view fails SHARED lock while launcher holds BEGIN EXCLUSIVE",
  );
  store.publish(`pi:${idB}`, "MARKER-FENCED-LAUNCHER-HELD");
  await eventually(() => readFileSync(lateTrace, "utf8").includes('"liveLockFailed":true'));
  lateView.kill("SIGTERM");
  await new Promise((r) => lateView.once("exit", r));
  launcherLease.release();
});
