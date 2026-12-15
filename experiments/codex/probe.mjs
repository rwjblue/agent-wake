#!/usr/bin/env node
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { startMockResponsesServer } from "./mock-responses.mjs";
import { connectUnixAppServer, spawnStdioAppServer } from "./ws-rpc.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const CODEX_BIN = process.env.CODEX_BIN || "codex";
const KEEP_TMP = process.argv.includes("--keep");

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitForFile(filePath, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fs.existsSync(filePath)) return;
    await sleep(50);
  }
  throw new Error(`Timed out waiting for file: ${filePath}`);
}

async function waitForCondition(predicate, timeoutMs = 15_000, label = "condition") {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await predicate();
    if (val) return val;
    await sleep(100);
  }
  throw new Error(`Timed out waiting for ${label}`);
}

function runCmd(bin, args, opts = {}) {
  return new Promise((resolve) => {
    const proc = spawn(bin, args, {
      cwd: opts.cwd,
      env: opts.env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    proc.stdout.on("data", (d) => (stdout += d.toString("utf8")));
    proc.stderr.on("data", (d) => (stderr += d.toString("utf8")));
    const timer = setTimeout(() => {
      proc.kill("SIGKILL");
    }, opts.timeoutMs ?? 20_000);
    proc.on("close", (code, signal) => {
      clearTimeout(timer);
      resolve({ code, signal, stdout, stderr });
    });
  });
}

function initDisposableGitWorkspace(dir) {
  fs.mkdirSync(dir, { recursive: true });
  execFileSync("git", ["init", "-q", "-b", "main"], { cwd: dir });
  execFileSync("git", ["config", "user.email", "probe@example.test"], { cwd: dir });
  execFileSync("git", ["config", "user.name", "Probe"], { cwd: dir });
  fs.writeFileSync(path.join(dir, "README.md"), "# disposable probe workspace\n");
  execFileSync("git", ["add", "README.md"], { cwd: dir });
  execFileSync("git", ["commit", "-q", "-m", "init"], { cwd: dir });
}

function writeConfigToml(codexHome, baseUrl, extra = "") {
  fs.mkdirSync(codexHome, { recursive: true });
  const toml = `
model = "mock-model"
model_provider = "mock_provider"
approval_policy = "on-request"
sandbox_mode = "read-only"
check_for_update_on_startup = false
${extra}

[features]
enable_request_compression = false

[model_providers.mock_provider]
name = "Local Mock Responses Provider"
base_url = "${baseUrl}"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = false
request_max_retries = 0
stream_max_retries = 0
`.trimStart();
  fs.writeFileSync(path.join(codexHome, "config.toml"), toml);
}

function makeEnv(codexHome, extra = {}) {
  const env = { ...process.env, CODEX_HOME: codexHome, NO_COLOR: "1", ...extra };
  delete env.OPENAI_API_KEY;
  delete env.CODEX_API_KEY;
  return env;
}

async function startUnixAppServer(codexHome, workspace, extraArgs = []) {
  const sockPath = path.join(codexHome, "app-server-control", "app-server-control.sock");
  const env = makeEnv(codexHome);
  const proc = spawn(CODEX_BIN, ["app-server", "--listen", "unix://", ...extraArgs], {
    cwd: workspace,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stderr = "";
  proc.stderr.on("data", (d) => (stderr += d.toString("utf8")));
  await waitForFile(sockPath, 15_000);
  await sleep(100);
  return {
    proc,
    sockPath,
    getStderr: () => stderr,
    async stop() {
      if (proc.exitCode === null) {
        proc.kill("SIGTERM");
        await Promise.race([
          new Promise((r) => proc.once("exit", r)),
          sleep(3_000).then(() => {
            if (proc.exitCode === null) proc.kill("SIGKILL");
          }),
        ]);
      }
      if (fs.existsSync(sockPath)) {
        try {
          fs.unlinkSync(sockPath);
        } catch {}
      }
    },
  };
}

async function waitTurnCompleted(client, threadId, fromIdx, timeoutMs = 15_000) {
  return await client.waitForNotification(
    (m) => m.method === "turn/completed" && m.params?.threadId === threadId,
    timeoutMs,
    fromIdx,
  );
}

async function runProbe1And2And3(rootDir, mock) {
  const codexHome = path.join(rootDir, "h1");
  const workspace = path.join(rootDir, "ws1");
  initDisposableGitWorkspace(workspace);
  writeConfigToml(codexHome, mock.baseUrl, "thread_unload_delay_secs = 2\n");
  const env = makeEnv(codexHome);
  const out = {};

  let server = await startUnixAppServer(codexHome, workspace);
  let c1 = null;
  let c2 = null;
  try {
    // Client 1 simulates an interactive human TUI (requiredHumanApproval: true).
    c1 = await connectUnixAppServer(server.sockPath);
    const init1 = await c1.initialize({ name: "codex-tui", requiredHumanApproval: true, experimentalApi: true });
    out.initialize = {
      codexHomeMatches: init1.codexHome === codexHome,
      platformOs: init1.platformOs,
      socketPath: "app-server-control/app-server-control.sock",
    };
    assert.equal(out.initialize.codexHomeMatches, true);

    // Save sessions A and B in the same workspace directory
    const startA = await c1.request("thread/start", { cwd: workspace, approvalPolicy: "on-request", sandbox: "read-only" });
    const startB = await c1.request("thread/start", { cwd: workspace, approvalPolicy: "on-request", sandbox: "read-only" });
    const threadA = startA.thread.id;
    const threadB = startB.thread.id;

    let idx = c1.notifications.length;
    await c1.request("turn/start", { threadId: threadA, input: [{ type: "text", text: "SEED_A" }] });
    const seedADone = await waitTurnCompleted(c1, threadA, idx);
    assert.equal(seedADone.msg.params?.turn?.status, "completed");

    idx = c1.notifications.length;
    await c1.request("turn/start", { threadId: threadB, input: [{ type: "text", text: "SEED_B" }] });
    const seedBDone = await waitTurnCompleted(c1, threadB, idx);
    assert.equal(seedBDone.msg.params?.turn?.status, "completed");

    const filesInHome = fs.readdirSync(codexHome);
    out.abSaved = {
      threadA,
      threadB,
      distinctIds: threadA !== threadB,
      sameWorkspace: true,
      persistedEntries: filesInHome.filter((f) => f.startsWith("state_") || f === "sessions" || f === "app-server-control"),
    };
    assert.equal(out.abSaved.distinctIds, true);

    // 1A: Target idle A from outside using stock `codex queue` while daemon is running
    const reqsBeforeQueue = mock.requests.length;
    const notifBeforeQueue = c1.notifications.length;
    const qRes = await runCmd(CODEX_BIN, ["queue", "--thread", threadA, "--message", "WAKE_MARKER_QUEUE_A1"], {
      cwd: workspace,
      env,
    });
    const qDone = await waitTurnCompleted(c1, threadA, notifBeforeQueue);
    const reqsAfterQueue = mock.requests.slice(reqsBeforeQueue);
    const bNotifsDuringQueue = c1.notifications
      .slice(notifBeforeQueue)
      .filter((n) => n.msg.params?.threadId === threadB);

    out.externalQueueWakeIdleA = {
      cliExitCode: qRes.code,
      cliStdout: qRes.stdout.trim(),
      cliStderr: qRes.stderr.trim(),
      turnStatus: qDone.msg.params?.turn?.status,
      turnId: qDone.msg.params?.turn?.id,
      modelRequestsSent: reqsAfterQueue.length,
      markerInModelRequest: reqsAfterQueue.some((r) => r.lastUser === "WAKE_MARKER_QUEUE_A1"),
      c1SawTurnStartedForA: c1.notifications
        .slice(notifBeforeQueue)
        .some((n) => n.msg.method === "turn/started" && n.msg.params?.threadId === threadA),
      threadBNotifications: bNotifsDuringQueue.length,
    };
    assert.equal(out.externalQueueWakeIdleA.cliExitCode, 0);
    assert.equal(out.externalQueueWakeIdleA.turnStatus, "completed");
    assert.equal(out.externalQueueWakeIdleA.markerInModelRequest, true);
    assert.equal(out.externalQueueWakeIdleA.threadBNotifications, 0);

    // 1B: External adapter client (requiredHumanApproval MUST stay false!) calling `turn/start` on idle A
    c2 = await connectUnixAppServer(server.sockPath);
    await c2.initialize({ name: "agent-wake-ext", requiredHumanApproval: false, experimentalApi: true });

    // Check experimentalApi gating on thread/queue/add using a 3rd stable-only client
    const cStable = await connectUnixAppServer(server.sockPath);
    await cStable.initialize({ name: "stable-only", requiredHumanApproval: false, experimentalApi: false });
    let stableQueueError = null;
    try {
      await cStable.request("thread/queue/add", {
        threadId: threadA,
        input: [{ type: "text", text: "SHOULD_FAIL" }],
        clientUserMessageId: "stable-check-1",
      });
    } catch (e) {
      stableQueueError = e.rpcError ?? { message: e.message };
    }
    cStable.close();
    assert.equal(stableQueueError?.code, -32600);

    const notifBeforeTurnStart = c1.notifications.length;
    const reqsBeforeTurnStart = mock.requests.length;
    const extTurnStartResp = await c2.request("turn/start", {
      threadId: threadA,
      input: [{ type: "text", text: "WAKE_MARKER_TURN_A2" }],
    });
    const extTurnDone = await waitTurnCompleted(c1, threadA, notifBeforeTurnStart);
    const bNotifsDuringTurn = c1.notifications
      .slice(notifBeforeTurnStart)
      .filter((n) => n.msg.params?.threadId === threadB);

    out.externalTurnStartIdleA = {
      adapterRequiredHumanApproval: false,
      stableClientQueueAddError: stableQueueError,
      turnStartReturnedId: extTurnStartResp.turn.id,
      turnStartReturnedStatus: extTurnStartResp.turn.status,
      c1ObservedCompletedTurnId: extTurnDone.msg.params?.turn?.id,
      c1ObservedCompletedStatus: extTurnDone.msg.params?.turn?.status,
      c2ReceivedTurnNotifsWithoutSubscribing: c2.notifications.filter(
        (n) => n.msg.method === "turn/started" || n.msg.method === "turn/completed",
      ).length,
      markerInModelRequest: mock.requests
        .slice(reqsBeforeTurnStart)
        .some((r) => r.lastUser === "WAKE_MARKER_TURN_A2"),
      threadBNotifications: bNotifsDuringTurn.length,
    };
    assert.equal(out.externalTurnStartIdleA.c1ObservedCompletedStatus, "completed");
    assert.equal(out.externalTurnStartIdleA.markerInModelRequest, true);
    assert.equal(out.externalTurnStartIdleA.threadBNotifications, 0);

    // 1C: Identity on resume vs fork
    const resumedA = await c1.request("thread/resume", { threadId: threadA });
    const forkedA = await c1.request("thread/fork", { threadId: threadA });
    out.identity = {
      originalId: threadA,
      resumedId: resumedA.thread.id,
      resumePreservesId: resumedA.thread.id === threadA,
      forkedId: forkedA.thread.id,
      forkChangesId: forkedA.thread.id !== threadA,
      forkedFromId: forkedA.thread.forkedFromId ?? null,
    };
    assert.equal(out.identity.resumePreservesId, true);
    assert.equal(out.identity.forkChangesId, true);
    assert.equal(out.identity.forkedFromId, threadA);
    await c1.request("thread/unsubscribe", { threadId: forkedA.thread.id });

    // 2A: Busy turn concurrency — queue vs turn/start steer vs duplicate clientUserMessageId
    // Require exact matched markers in provider requests AND turn status === "completed" (not just any turn/completed).
    const notifBusy = c1.notifications.length;
    const reqsBeforeBusy = mock.requests.length;
    const slowResp = await c1.request("turn/start", {
      threadId: threadA,
      input: [{ type: "text", text: "SLOW_HOLD_BUSY" }],
    });
    await c1.waitForNotification(
      (m) => m.method === "turn/started" && m.params?.threadId === threadA,
      10_000,
      notifBusy,
    );
    await waitForCondition(
      () => mock.requests.slice(reqsBeforeBusy).some((r) => r.lastUser === "SLOW_HOLD_BUSY"),
      10_000,
      "SLOW_HOLD_BUSY provider request",
    );

    const q1 = await c2.request("thread/queue/add", {
      threadId: threadA,
      input: [{ type: "text", text: "QUEUED_WHILE_BUSY_MARKER_2A" }],
      clientUserMessageId: "dup-id-1",
    });
    const q2Dup = await c2.request("thread/queue/add", {
      threadId: threadA,
      input: [{ type: "text", text: "QUEUED_WHILE_BUSY_MARKER_2A" }],
      clientUserMessageId: "dup-id-1",
    });
    const qList = await c2.request("thread/queue/list", { threadId: threadA });
    await c2.request("thread/queue/delete", {
      threadId: threadA,
      queuedSubmissionId: q2Dup.queuedSubmission.id,
    });

    // External turn/start while busy steers the active turn (proves idle-read-then-turn/start is NOT atomic!)
    const steerViaTurnStart = await c2.request("turn/start", {
      threadId: threadA,
      input: [{ type: "text", text: "STEER_WHILE_BUSY_MARKER_2A" }],
    });

    mock.releaseSlow();
    const slowDone = await c1.waitForNotification(
      (m) =>
        m.method === "turn/completed" &&
        m.params?.threadId === threadA &&
        m.params?.turn?.id === slowResp.turn.id,
      15_000,
      notifBusy,
    );
    const queuedTurnDone = await c1.waitForNotification(
      (m) =>
        m.method === "turn/completed" &&
        m.params?.threadId === threadA &&
        m.params?.turn?.id !== slowResp.turn.id &&
        m.params?.turn?.status === "completed",
      15_000,
      notifBusy,
    );
    const busyReqs = mock.requests.slice(reqsBeforeBusy);
    const slowMarkerMatched = busyReqs.some((r) => r.lastUser === "SLOW_HOLD_BUSY");
    const steerMarkerMatched = busyReqs.some((r) => r.userTexts.includes("STEER_WHILE_BUSY_MARKER_2A"));
    const queuedMarkerMatched = busyReqs.some((r) => r.lastUser === "QUEUED_WHILE_BUSY_MARKER_2A");
    const qListAfter = await c2.request("thread/queue/list", { threadId: threadA });

    out.busyConcurrency = {
      slowTurnId: slowResp.turn.id,
      turnStartWhileBusyReturnedId: steerViaTurnStart.turn.id,
      turnStartSteeredActiveTurn: steerViaTurnStart.turn.id === slowResp.turn.id,
      duplicateClientMessageIdCreatedTwoItems:
        qList.data.length === 2 && q1.queuedSubmission.id !== q2Dup.queuedSubmission.id,
      slowTurnStatus: slowDone.msg.params?.turn?.status,
      slowMarkerMatched,
      steerMarkerMatched,
      queuedTurnId: queuedTurnDone.msg.params?.turn?.id,
      queuedItemDispatchedAsNewTurn: queuedTurnDone.msg.params?.turn?.id !== slowResp.turn.id,
      queuedTurnStatus: queuedTurnDone.msg.params?.turn?.status,
      queuedMarkerMatched,
      queueEmptyAfterDrain: qListAfter.data.length === 0,
    };
    assert.equal(out.busyConcurrency.turnStartSteeredActiveTurn, true);
    assert.equal(out.busyConcurrency.duplicateClientMessageIdCreatedTwoItems, true);
    assert.equal(out.busyConcurrency.slowTurnStatus, "completed");
    assert.equal(out.busyConcurrency.slowMarkerMatched, true);
    assert.equal(out.busyConcurrency.queuedItemDispatchedAsNewTurn, true);
    assert.equal(out.busyConcurrency.queuedTurnStatus, "completed");
    assert.equal(out.busyConcurrency.queuedMarkerMatched, true);
    assert.equal(out.busyConcurrency.queueEmptyAfterDrain, true);

    // 2B: Cancellation / Stop (`turn/interrupt`) suppresses auto-dispatch of subsequent queued wakes!
    const notifInt = c1.notifications.length;
    const reqsBeforeIntStart = mock.requests.length;
    const intStart = await c1.request("turn/start", {
      threadId: threadA,
      input: [{ type: "text", text: "SLOW_HOLD_INTERRUPT" }],
    });
    await waitForCondition(
      () => mock.requests.slice(reqsBeforeIntStart).some((r) => r.lastUser === "SLOW_HOLD_INTERRUPT"),
      10_000,
      "SLOW_HOLD_INTERRUPT provider request",
    );
    await c1.request("turn/interrupt", { threadId: threadA, turnId: intStart.turn.id });
    const intDone = await waitTurnCompleted(c1, threadA, notifInt);

    const reqsBeforeAfterIntQueue = mock.requests.length;
    const afterIntAdded = await c2.request("thread/queue/add", {
      threadId: threadA,
      input: [{ type: "text", text: "QUEUED_AFTER_INTERRUPT_MARKER" }],
      clientUserMessageId: "after-int-1",
    });
    await sleep(1_500);
    const qListAfterInt = await c2.request("thread/queue/list", { threadId: threadA });
    const reqsDuringInterruptHold = mock.requests.length - reqsBeforeAfterIntQueue;

    // Now explicitly start the held item via thread/queue/start
    const notifExplicitStart = c1.notifications.length;
    const reqsBeforeExplicitStart = mock.requests.length;
    const explicitStarted = await c2.request("thread/queue/start", {
      threadId: threadA,
      queuedSubmissionId: afterIntAdded.queuedSubmission.id,
    });
    const explicitDone = await waitTurnCompleted(c1, threadA, notifExplicitStart);
    const explicitMarkerMatched = mock.requests
      .slice(reqsBeforeExplicitStart)
      .some((r) => r.lastUser === "QUEUED_AFTER_INTERRUPT_MARKER");

    out.interruptBehavior = {
      interruptedTurnStatus: intDone.msg.params?.turn?.status,
      queuedItemRemainedHeldAfterInterrupt: qListAfterInt.data.length === 1,
      modelRequestsDuringInterruptHold: reqsDuringInterruptHold,
      explicitQueueStartDispatchedTurnId: explicitStarted.turn.id,
      explicitQueueStartStatus: explicitDone.msg.params?.turn?.status,
      explicitMarkerMatched,
    };
    assert.equal(out.interruptBehavior.interruptedTurnStatus, "interrupted");
    assert.equal(out.interruptBehavior.queuedItemRemainedHeldAfterInterrupt, true);
    assert.equal(out.interruptBehavior.modelRequestsDuringInterruptHold, 0);
    assert.equal(out.interruptBehavior.explicitQueueStartStatus, "completed");
    assert.equal(out.interruptBehavior.explicitMarkerMatched, true);

    // 2C: Pending approval with two subscribed clients + external queue waiting behind approval
    await c2.request("thread/resume", { threadId: threadA });
    const c1ReqBefore = c1.serverRequests.length;
    const c2ReqBefore = c2.serverRequests.length;
    const notifApproval = c1.notifications.length;
    const reqsBeforeApproval = mock.requests.length;
    const appStart = await c1.request("turn/start", {
      threadId: threadA,
      input: [{ type: "text", text: "TRIGGER_APPROVAL_DUAL" }],
    });
    const c1AppReq = await c1.waitForServerRequest(
      (m) => m.method === "item/commandExecution/requestApproval" && m.params?.threadId === threadA,
      10_000,
      c1ReqBefore,
    );
    await sleep(150);
    const c2SawApproval = c2.serverRequests
      .slice(c2ReqBefore)
      .some((r) => r.msg.method === "item/commandExecution/requestApproval" && r.msg.params?.threadId === threadA);

    const c2NotifBeforeResolve = c2.notifications.length;
    await runCmd(CODEX_BIN, ["queue", "--thread", threadA, "--message", "WAKE_DURING_APPROVAL_MARKER"], {
      cwd: workspace,
      env,
    });
    await sleep(300);
    const queueWhilePending = await c2.request("thread/queue/list", { threadId: threadA });

    c1.respond(c1AppReq.msg.id, { decision: "decline" });
    const c2SawResolved = await c2
      .waitForNotification(
        (m) => m.method === "serverRequest/resolved" && m.params?.requestId === c1AppReq.msg.id,
        5_000,
        c2NotifBeforeResolve,
      )
      .then(() => true)
      .catch(() => false);
    const appTurnDone = await c1.waitForNotification(
      (m) =>
        m.method === "turn/completed" &&
        m.params?.threadId === threadA &&
        m.params?.turn?.id === appStart.turn.id,
      15_000,
      notifApproval,
    );
    const postApprovalQueuedDone = await c1.waitForNotification(
      (m) =>
        m.method === "turn/completed" &&
        m.params?.threadId === threadA &&
        m.params?.turn?.id !== appStart.turn.id &&
        m.params?.turn?.status === "completed",
      15_000,
      notifApproval,
    );
    const postApprovalMarkerMatched = mock.requests
      .slice(reqsBeforeApproval)
      .some((r) => r.lastUser === "WAKE_DURING_APPROVAL_MARKER");

    out.pendingApprovalDualClient = {
      approvalKind: c1AppReq.msg.params?.kind ?? null,
      c1ReceivedApproval: true,
      c2AlsoReceivedApproval: c2SawApproval,
      c2ReceivedServerRequestResolved: c2SawResolved,
      externalWakeHeldWhileApprovalPending: queueWhilePending.data.length === 1,
      approvalTurnStatus: appTurnDone.msg.params?.turn?.status,
      postApprovalWakeDispatchedAsNewTurn: postApprovalQueuedDone.msg.params?.turn?.id !== appStart.turn.id,
      postApprovalWakeStatus: postApprovalQueuedDone.msg.params?.turn?.status,
      postApprovalMarkerMatched,
    };
    assert.equal(out.pendingApprovalDualClient.c2ReceivedServerRequestResolved, true);
    assert.equal(out.pendingApprovalDualClient.externalWakeHeldWhileApprovalPending, true);
    assert.equal(out.pendingApprovalDualClient.postApprovalWakeStatus, "completed");
    assert.equal(out.pendingApprovalDualClient.postApprovalMarkerMatched, true);

    // 2D: Zero-subscriber disconnect + approval park + reconnect replay
    c1.close();
    c2.close();
    c1 = null;
    c2 = null;
    const c3 = await connectUnixAppServer(server.sockPath);
    await c3.initialize({ name: "headless-wake", requiredHumanApproval: false, experimentalApi: true });
    await c3.request("turn/start", {
      threadId: threadA,
      input: [{ type: "text", text: "TRIGGER_APPROVAL_ZERO_SUB" }],
    });
    c3.close();
    await sleep(500);

    c1 = await connectUnixAppServer(server.sockPath);
    await c1.initialize({ name: "codex-tui", requiredHumanApproval: true, experimentalApi: true });
    const reconnectedResume = await c1.request("thread/resume", { threadId: threadA });
    const replayedApproval = await c1
      .waitForServerRequest(
        (m) => m.method === "item/commandExecution/requestApproval" && m.params?.threadId === threadA,
        5_000,
        0,
      )
      .catch(() => null);
    let replayedTurnDone = null;
    if (replayedApproval) {
      c1.respond(replayedApproval.msg.id, { decision: "decline" });
      replayedTurnDone = await waitTurnCompleted(c1, threadA, 0);
    }
    out.disconnectReconnectApprovalReplay = {
      threadStatusOnReconnect: reconnectedResume.thread.status,
      pendingApprovalReplayedOnResume: Boolean(replayedApproval),
      resolvedAfterReconnectStatus: replayedTurnDone?.msg?.params?.turn?.status ?? null,
    };
    assert.equal(out.disconnectReconnectApprovalReplay.pendingApprovalReplayedOnResume, true);
    assert.equal(out.disconnectReconnectApprovalReplay.resolvedAfterReconnectStatus, "completed");

    // 2E (B8): Detach / unsubscribe before send — a loaded thread outlives unsubscribe!
    // Unsubscribe C1 (the only subscriber), verify A remains loaded during thread_unload_delay_secs,
    // and verify an external wake sent immediately after detach still executes with 0 UI subscribers.
    c2 = await connectUnixAppServer(server.sockPath);
    await c2.initialize({ name: "agent-wake-ext", requiredHumanApproval: false, experimentalApi: true });
    await c1.request("thread/unsubscribe", { threadId: threadA });
    const statusRightAfterUnsubscribe = (
      await c2.request("thread/read", { threadId: threadA, includeTurns: false })
    ).thread.status;

    const reqsBeforePostDetach = mock.requests.length;
    await c2.request("thread/queue/add", {
      threadId: threadA,
      input: [{ type: "text", text: "WAKE_AFTER_DETACH_BEFORE_UNLOAD" }],
      clientUserMessageId: "post-detach-1",
    });
    await waitForCondition(
      () =>
        mock.requests
          .slice(reqsBeforePostDetach)
          .some((r) => r.lastUser === "WAKE_AFTER_DETACH_BEFORE_UNLOAD"),
      10_000,
      "WAKE_AFTER_DETACH_BEFORE_UNLOAD provider request",
    );
    // Wait for thread_unload_delay_secs (2s) to elapse with 0 subscribers and observe status
    await sleep(3_000);
    const statusAfterUnloadDelay = (
      await c2.request("thread/read", { threadId: threadA, includeTurns: false })
    ).thread.status;

    out.detachBeforeSend = {
      statusRightAfterUnsubscribe,
      threadOutlivedUnsubscribe: statusRightAfterUnsubscribe?.type !== "notLoaded",
      wakeExecutedWithZeroSubscribers: mock.requests
        .slice(reqsBeforePostDetach)
        .some((r) => r.lastUser === "WAKE_AFTER_DETACH_BEFORE_UNLOAD"),
      statusAfterUnloadDelay,
    };
    assert.equal(out.detachBeforeSend.threadOutlivedUnsubscribe, true);
    assert.equal(out.detachBeforeSend.wakeExecutedWithZeroSubscribers, true);

    // 3A (B8): Cold `codex queue --resume` with NO daemon running + subsequent reopen!
    // Proves `codex queue --resume` does NOT start a daemon when none is running; instead it warns,
    // exits 0, sends 0 model requests, parks the message in SQLite, and a later reopen (`thread/resume`)
    // automatically drains that parked message!
    c1.close();
    c2.close();
    c1 = null;
    c2 = null;
    await server.stop();
    const sockPath = path.join(codexHome, "app-server-control", "app-server-control.sock");
    assert.equal(fs.existsSync(sockPath), false);

    const reqsBeforeColdNoDaemon = mock.requests.length;
    const coldNoDaemonRes = await runCmd(
      CODEX_BIN,
      ["queue", "--thread", threadA, "--message", "COLD_NO_DAEMON_RESUME_MARKER", "--resume"],
      { cwd: workspace, env },
    );
    await sleep(500);
    const daemonStartedByColdQueueResume = fs.existsSync(sockPath);
    const reqsDuringColdNoDaemon = mock.requests.length - reqsBeforeColdNoDaemon;

    // Now start an app-server (still unloaded) and confirm the item is parked in SQLite
    server = await startUnixAppServer(codexHome, workspace);
    c2 = await connectUnixAppServer(server.sockPath);
    await c2.initialize({ name: "agent-wake-ext", requiredHumanApproval: false, experimentalApi: true });
    const statusBeforeReopen = (
      await c2.request("thread/read", { threadId: threadA, includeTurns: false })
    ).thread.status;
    const parkedQueueBeforeReopen = await c2.request("thread/queue/list", { threadId: threadA });

    // Simulate a later human/client reopen (`thread/resume`) -> observe parked item auto-draining!
    c1 = await connectUnixAppServer(server.sockPath);
    await c1.initialize({ name: "codex-tui", requiredHumanApproval: true, experimentalApi: true });
    const notifBeforeReopen = c1.notifications.length;
    await c1.request("thread/resume", { threadId: threadA });
    const reopenDrainDone = await waitTurnCompleted(c1, threadA, notifBeforeReopen);
    const parkedItemDrainedOnReopen = mock.requests
      .slice(reqsBeforeColdNoDaemon)
      .some((r) => r.lastUser === "COLD_NO_DAEMON_RESUME_MARKER");
    const queueAfterReopen = await c2.request("thread/queue/list", { threadId: threadA });

    out.coldQueueResumeNoDaemon = {
      cliExitCode: coldNoDaemonRes.code,
      daemonStartedByColdQueueResume,
      stderrWarnedNeedDaemonOrRemote: coldNoDaemonRes.stderr.includes(
        "start a local daemon or specify a server with --remote",
      ),
      modelRequestsBeforeServerStart: reqsDuringColdNoDaemon,
      statusBeforeReopen,
      parkedCountBeforeReopen: parkedQueueBeforeReopen.data.length,
      parkedItemDrainedOnReopen,
      reopenTurnStatus: reopenDrainDone.msg.params?.turn?.status,
      remainingQueueAfterReopen: queueAfterReopen.data.length,
    };
    assert.equal(out.coldQueueResumeNoDaemon.cliExitCode, 0);
    assert.equal(out.coldQueueResumeNoDaemon.daemonStartedByColdQueueResume, false);
    assert.equal(out.coldQueueResumeNoDaemon.stderrWarnedNeedDaemonOrRemote, true);
    assert.equal(out.coldQueueResumeNoDaemon.modelRequestsBeforeServerStart, 0);
    assert.equal(out.coldQueueResumeNoDaemon.parkedCountBeforeReopen, 1);
    assert.equal(out.coldQueueResumeNoDaemon.parkedItemDrainedOnReopen, true);
    assert.equal(out.coldQueueResumeNoDaemon.reopenTurnStatus, "completed");
    assert.equal(out.coldQueueResumeNoDaemon.remainingQueueAfterReopen, 0);

    // 3B (B8): Running daemon closed-session resume with NON-EMPTY queue hazard!
    // Restart daemon so A is guaranteed NotLoaded, park an unrelated prior item, and prove that
    // `codex queue --resume` (or `thread/resume`) drains BOTH the unrelated item and the new item.
    c1.close();
    c2.close();
    c1 = null;
    c2 = null;
    await server.stop();
    server = await startUnixAppServer(codexHome, workspace);

    c2 = await connectUnixAppServer(server.sockPath);
    await c2.initialize({ name: "agent-wake-ext", requiredHumanApproval: false, experimentalApi: true });

    const readClosed = await c2.request("thread/read", { threadId: threadA, includeTurns: false });
    let turnStartUnloadedErr = null;
    try {
      await c2.request("turn/start", {
        threadId: threadA,
        input: [{ type: "text", text: "UNLOADED_TURN_START" }],
      });
    } catch (e) {
      turnStartUnloadedErr = e.rpcError ?? { message: e.message };
    }

    const reqsBeforeClosedQueue = mock.requests.length;
    const closedQueueNoResume = await runCmd(
      CODEX_BIN,
      ["queue", "--thread", threadA, "--message", "UNRELATED_PRIOR_QUEUED_MARKER"],
      { cwd: workspace, env },
    );
    await sleep(500);
    const readAfterNoResume = await c2.request("thread/read", { threadId: threadA, includeTurns: false });
    const queueListClosed = await c2.request("thread/queue/list", { threadId: threadA });
    const reqsAfterClosedNoResume = mock.requests.length - reqsBeforeClosedQueue;

    const closedQueueWithResume = await runCmd(
      CODEX_BIN,
      ["queue", "--thread", threadA, "--message", "AUTHORIZED_RESUME_WAKE_MARKER", "--resume"],
      { cwd: workspace, env },
    );
    await waitForCondition(
      () =>
        mock.requests.some((r) => r.lastUser === "UNRELATED_PRIOR_QUEUED_MARKER") &&
        mock.requests.some((r) => r.lastUser === "AUTHORIZED_RESUME_WAKE_MARKER"),
      15_000,
      "both closed-session queued items drained",
    );
    const readAfterResume = await c2.request("thread/read", { threadId: threadA, includeTurns: false });
    const queueListAfterResume = await c2.request("thread/queue/list", { threadId: threadA });

    out.closedSessionDaemonNonEmptyQueue = {
      initialClosedStatus: readClosed.thread.status,
      turnStartWhileUnloadedError: turnStartUnloadedErr,
      queueWithoutResumeExit: closedQueueNoResume.code,
      statusAfterQueueWithoutResume: readAfterNoResume.thread.status,
      modelRequestsAfterQueueWithoutResume: reqsAfterClosedNoResume,
      queuedCountWhileClosed: queueListClosed.data.length,
      queueWithResumeExit: closedQueueWithResume.code,
      drainedUnrelatedPriorItem: mock.requests.some((r) => r.lastUser === "UNRELATED_PRIOR_QUEUED_MARKER"),
      drainedAuthorizedResumeItem: mock.requests.some((r) => r.lastUser === "AUTHORIZED_RESUME_WAKE_MARKER"),
      statusAfterQueueWithResume: readAfterResume.thread.status,
      remainingQueueAfterResume: queueListAfterResume.data.length,
    };
    assert.equal(out.closedSessionDaemonNonEmptyQueue.turnStartWhileUnloadedError?.code, -32600);
    assert.equal(out.closedSessionDaemonNonEmptyQueue.modelRequestsAfterQueueWithoutResume, 0);
    assert.equal(out.closedSessionDaemonNonEmptyQueue.queuedCountWhileClosed, 1);
    assert.equal(out.closedSessionDaemonNonEmptyQueue.drainedUnrelatedPriorItem, true);
    assert.equal(out.closedSessionDaemonNonEmptyQueue.drainedAuthorizedResumeItem, true);
    assert.equal(out.closedSessionDaemonNonEmptyQueue.remainingQueueAfterResume, 0);

    // 3C (B8): Interrupted thread + unload/restart + reopen with parked item!
    // Check whether an Interrupted hold survives daemon restart + thread/resume reopen.
    c1 = await connectUnixAppServer(server.sockPath);
    await c1.initialize({ name: "codex-tui", requiredHumanApproval: true, experimentalApi: true });
    await c1.request("thread/resume", { threadId: threadA });
    const notifInt2 = c1.notifications.length;
    const reqsBeforeInt2 = mock.requests.length;
    const int2Start = await c1.request("turn/start", {
      threadId: threadA,
      input: [{ type: "text", text: "SLOW_HOLD_INTERRUPT_REOPEN" }],
    });
    await waitForCondition(
      () => mock.requests.slice(reqsBeforeInt2).some((r) => r.lastUser === "SLOW_HOLD_INTERRUPT_REOPEN"),
      10_000,
      "SLOW_HOLD_INTERRUPT_REOPEN provider request",
    );
    await c1.request("turn/interrupt", { threadId: threadA, turnId: int2Start.turn.id });
    const int2Done = await waitTurnCompleted(c1, threadA, notifInt2);
    assert.equal(int2Done.msg.params?.turn?.status, "interrupted");

    const reqsBeforeParkedInt = mock.requests.length;
    await c2.request("thread/queue/add", {
      threadId: threadA,
      input: [{ type: "text", text: "QUEUED_WHILE_INTERRUPTED_PRE_REOPEN" }],
      clientUserMessageId: "int-pre-reopen-1",
    });
    await sleep(1_000);
    const reqsWhileStillInterrupted = mock.requests.length - reqsBeforeParkedInt;

    // Restart server (unloads in-memory AgentStatus::Interrupted) and reopen via thread/resume
    c1.close();
    c2.close();
    c1 = null;
    c2 = null;
    await server.stop();
    server = await startUnixAppServer(codexHome, workspace);

    c1 = await connectUnixAppServer(server.sockPath);
    await c1.initialize({ name: "codex-tui", requiredHumanApproval: true, experimentalApi: true });
    c2 = await connectUnixAppServer(server.sockPath);
    await c2.initialize({ name: "agent-wake-ext", requiredHumanApproval: false, experimentalApi: true });
    const notifIntReopen = c1.notifications.length;
    const intReopenRes = await c1.request("thread/resume", { threadId: threadA });
    const intReopenDrained = await waitForCondition(
      () =>
        mock.requests
          .slice(reqsBeforeParkedInt)
          .some((r) => r.lastUser === "QUEUED_WHILE_INTERRUPTED_PRE_REOPEN"),
      3_000,
      "interrupted parked item on reopen",
    )
      .then(() => true)
      .catch(() => false);
    let intReopenTurnStatus = null;
    if (intReopenDrained) {
      const done = await waitTurnCompleted(c1, threadA, notifIntReopen);
      intReopenTurnStatus = done.msg.params?.turn?.status ?? null;
    }
    const queueAfterIntReopen = await c2.request("thread/queue/list", { threadId: threadA });
    for (const item of queueAfterIntReopen.data) {
      await c2.request("thread/queue/delete", {
        threadId: threadA,
        queuedSubmissionId: item.id,
      });
    }
    out.interruptedReopenBehavior = {
      modelRequestsWhileLoadedInterrupted: reqsWhileStillInterrupted,
      statusReportedOnReopen: intReopenRes.thread.status,
      parkedItemAutoDrainedAfterRestartAndResume: intReopenDrained,
      queueRemainingAfterInterruptedReopen: queueAfterIntReopen.data.length,
      reopenTurnStatus: intReopenTurnStatus,
    };
    assert.equal(out.interruptedReopenBehavior.modelRequestsWhileLoadedInterrupted, 0);
    assert.equal(out.interruptedReopenBehavior.parkedItemAutoDrainedAfterRestartAndResume, false);
    assert.equal(out.interruptedReopenBehavior.queueRemainingAfterInterruptedReopen, 1);

    // 3D: Stop daemon before testing standalone `codex exec resume` and `codex exec fork`
    c1.close();
    c2.close();
    c1 = null;
    c2 = null;
    await server.stop();

    const execResumeRes = await runCmd(
      CODEX_BIN,
      ["exec", "resume", threadA, "EXEC_RESUME_MARKER", "--json"],
      { cwd: workspace, env },
    );
    const execResumeEvents = execResumeRes.stdout
      .trim()
      .split("\n")
      .filter(Boolean)
      .map((l) => {
        try {
          return JSON.parse(l);
        } catch {
          return { raw: l };
        }
      });
    const execResumedThreadId = execResumeEvents.find((e) => e.type === "thread.started")?.thread_id ?? null;

    const execApprovalRes = await runCmd(
      CODEX_BIN,
      ["exec", "resume", threadA, "TRIGGER_APPROVAL_EXEC", "--json"],
      { cwd: workspace, env },
    );

    const execForkRes = await runCmd(
      CODEX_BIN,
      ["exec", "fork", threadA, "EXEC_FORK_MARKER", "--json"],
      { cwd: workspace, env },
    );
    const execForkEvents = execForkRes.stdout
      .trim()
      .split("\n")
      .filter(Boolean)
      .map((l) => {
        try {
          return JSON.parse(l);
        } catch {
          return { raw: l };
        }
      });
    const execForkedThreadId = execForkEvents.find((e) => e.type === "thread.started")?.thread_id ?? null;

    out.closedSessionExec = {
      execResumeExit: execResumeRes.code,
      execResumedThreadId,
      execResumePreservedId: execResumedThreadId === threadA,
      execResumeMarkerSent: mock.requests.some((r) => r.lastUser === "EXEC_RESUME_MARKER"),
      execApprovalExit: execApprovalRes.code,
      execApprovalWarnedHumanApproval: execApprovalRes.stderr.includes("immediately rejects approval requests"),
      execForkExit: execForkRes.code,
      execForkedThreadId,
      execForkCreatedNewId: Boolean(execForkedThreadId && execForkedThreadId !== threadA),
      threadBStillUntouched: mock.requests.filter((r) => r.userTexts.includes("SEED_B")).length === 1,
    };
    assert.equal(out.closedSessionExec.execResumePreservedId, true);
    assert.equal(out.closedSessionExec.execResumeMarkerSent, true);
    assert.equal(out.closedSessionExec.execApprovalWarnedHumanApproval, true);
    assert.equal(out.closedSessionExec.execForkCreatedNewId, true);
    assert.equal(out.closedSessionExec.threadBStillUntouched, true);
  } finally {
    c1?.close();
    c2?.close();
    await server.stop();
  }
  return out;
}

async function runProbe4HooksNotifyMcp(rootDir, mock) {
  const codexHome = path.join(rootDir, "h4");
  const workspace = path.join(rootDir, "ws4");
  initDisposableGitWorkspace(workspace);

  const hookLog = path.join(rootDir, "hooks.jsonl");
  const notifyLog = path.join(rootDir, "notify.jsonl");
  const mcpTrigger = path.join(rootDir, "mcp-push.trigger");
  const mcpLog = path.join(rootDir, "mcp.jsonl");
  const stopFlag = path.join(rootDir, "stop-once.flag");

  const hookScript = path.join(rootDir, "hook.mjs");
  fs.writeFileSync(
    hookScript,
    `#!/usr/bin/env node
import fs from "node:fs";
const input = JSON.parse(fs.readFileSync(0, "utf8"));
fs.appendFileSync(${JSON.stringify(hookLog)}, JSON.stringify({ atMs: Date.now(), event: input.hook_event_name, sessionId: input.session_id, prompt: input.prompt ?? null }) + "\\n");
if (input.hook_event_name === "SessionStart") {
  process.stdout.write(JSON.stringify({ hookSpecificOutput: { hookEventName: "SessionStart", additionalContext: "HOOK_SESSION_START_CTX" } }));
} else if (input.hook_event_name === "UserPromptSubmit") {
  if (String(input.prompt || "").includes("BLOCK_IN_HOOK")) {
    process.stdout.write(JSON.stringify({ decision: "block", reason: "Blocked by synthetic UserPromptSubmit hook" }));
  } else {
    process.stdout.write(JSON.stringify({ hookSpecificOutput: { hookEventName: "UserPromptSubmit", additionalContext: "HOOK_NEXT_TURN_CTX" } }));
  }
} else if (input.hook_event_name === "Stop") {
  if (!fs.existsSync(${JSON.stringify(stopFlag)}) && String(input.last_assistant_message || "").includes("TRIGGER_STOP_BLOCK")) {
    fs.writeFileSync(${JSON.stringify(stopFlag)}, "1");
    process.stdout.write(JSON.stringify({ decision: "block", reason: "STOP_HOOK_CONTINUE_ONCE" }));
  } else {
    process.stdout.write(JSON.stringify({}));
  }
} else {
  process.stdout.write(JSON.stringify({}));
}
`,
    { mode: 0o755 },
  );

  const notifyScript = path.join(rootDir, "notify.mjs");
  fs.writeFileSync(
    notifyScript,
    `#!/usr/bin/env node
import fs from "node:fs";
fs.appendFileSync(${JSON.stringify(notifyLog)}, JSON.stringify({ atMs: Date.now(), argv: process.argv.slice(2) }) + "\\n");
`,
    { mode: 0o755 },
  );

  const mcpServerPath = path.join(__dirname, "mock-mcp.mjs");
  const extraToml = `
notify = ["${process.execPath}", "${notifyScript}"]

[mcp_servers.wake_probe]
command = "${process.execPath}"
args = ["${mcpServerPath}"]
[mcp_servers.wake_probe.env]
AW_MCP_TRIGGER_FILE = "${mcpTrigger}"
AW_MCP_LOG_FILE = "${mcpLog}"
`;
  writeConfigToml(codexHome, mock.baseUrl, extraToml);

  const hooksJson = {
    hooks: {
      SessionStart: [{ hooks: [{ type: "command", command: `${process.execPath} ${hookScript}` }] }],
      UserPromptSubmit: [{ hooks: [{ type: "command", command: `${process.execPath} ${hookScript}` }] }],
      PreModelRequest: [{ hooks: [{ type: "command", command: `${process.execPath} ${hookScript}` }] }],
      Stop: [{ hooks: [{ type: "command", command: `${process.execPath} ${hookScript}` }] }],
    },
  };
  fs.writeFileSync(path.join(codexHome, "hooks.json"), JSON.stringify(hooksJson, null, 2));

  const env = makeEnv(codexHome);
  const stdioMcp = spawnStdioAppServer(CODEX_BIN, env, workspace);
  const out = {};
  try {
    await stdioMcp.client.initialize({ name: "probe-mcp", requiredHumanApproval: false, experimentalApi: true });

    // 4D-pre (B19): Verify untrusted hooks are strictly blocked BEFORE trust-hash persistence
    // (no --dangerously-bypass-hook-trust anywhere in this probe).
    const hooksBeforeTrust = await stdioMcp.client.request("hooks/list", { cwds: [workspace] });
    const rawHooks = hooksBeforeTrust.data?.[0]?.hooks ?? [];
    const untrustedCountBefore = rawHooks.filter((h) => h.trustStatus === "untrusted").length;

    const started = await stdioMcp.client.request("thread/start", {
      cwd: workspace,
      sandbox: "read-only",
      approvalPolicy: "never",
    });
    const tid = started.thread.id;

    // 4A: MCP pull works (also acts as untrusted-hook negative control: 0 hooks should run yet)
    const reqBeforePull = mock.requests.length;
    const notifBeforePull = stdioMcp.client.notifications.length;
    await stdioMcp.client.request("turn/start", {
      threadId: tid,
      input: [{ type: "text", text: "CALL_MCP_PULL" }],
    });
    const pullDone = await waitTurnCompleted(stdioMcp.client, tid, notifBeforePull);
    const pullReqs = mock.requests.slice(reqBeforePull);
    const hooksFiredWhileUntrusted = fs.existsSync(hookLog)
      ? fs.readFileSync(hookLog, "utf8").trim().split("\n").filter(Boolean).length
      : 0;

    // 4B: Unsolicited MCP push notifications while idle do NOT wake the thread
    const reqBeforePush = mock.requests.length;
    const notifBeforePush = stdioMcp.client.notifications.length;
    fs.writeFileSync(mcpTrigger, "MCP_PUSH_MARKER_999");
    await sleep(2_000);
    const reqsDuringPush = mock.requests.slice(reqBeforePush);
    const notifsDuringPush = stdioMcp.client.notifications.slice(notifBeforePush);
    const mcpEvents = fs.existsSync(mcpLog)
      ? fs.readFileSync(mcpLog, "utf8").trim().split("\n").filter(Boolean).map((l) => JSON.parse(l))
      : [];
    const notifyEvents = fs.existsSync(notifyLog)
      ? fs.readFileSync(notifyLog, "utf8").trim().split("\n").filter(Boolean).map((l) => JSON.parse(l))
      : [];

    // 4C: Message accepted vs request started (HTTP 500 failure after turn/start acceptance)
    const notifBefore500 = stdioMcp.client.notifications.length;
    const reqBefore500 = mock.requests.length;
    const fail500Accepted = await stdioMcp.client.request("turn/start", {
      threadId: tid,
      input: [{ type: "text", text: "FAIL_HTTP_500" }],
    });
    const fail500Done = await waitTurnCompleted(stdioMcp.client, tid, notifBefore500);
    const fail500Notifs = stdioMcp.client.notifications.slice(notifBefore500).map((n) => n.msg.method);

    out.mcpAndNotify = {
      mcpPullTurnStatus: pullDone.msg.params?.turn?.status,
      mcpPullModelRequests: pullReqs.length,
      mcpPullToolsAdvertised: pullReqs[0]?.toolNames ?? [],
      mcpToolCalled: mcpEvents.some((e) => e.method === "tools/call"),
      mcpUnsolicitedNotificationsEmitted: mcpEvents.some((e) => e.event === "emitted_unsolicited_notifications"),
      modelRequestsAfterUnsolicitedMcpPush: reqsDuringPush.length,
      appServerNotificationsAfterUnsolicitedMcpPush: notifsDuringPush.length,
      notifsDuringPushMethods: notifsDuringPush.map((n) => n.msg.method),
      legacyNotifyInvocations: notifyEvents.length,
      legacyNotifyPayloadType: notifyEvents[0]?.argv?.[0] ? JSON.parse(notifyEvents[0].argv[0]).type : null,
      http500TurnAcceptedId: fail500Accepted.turn.id,
      http500TurnAcceptedStatus: fail500Accepted.turn.status,
      http500TurnCompletedStatus: fail500Done.msg.params?.turn?.status,
      http500ModelRequests: mock.requests.length - reqBefore500,
      http500NotificationSequence: fail500Notifs,
    };
    assert.equal(out.mcpAndNotify.mcpPullTurnStatus, "completed");
    assert.equal(out.mcpAndNotify.mcpToolCalled, true);
    assert.equal(out.mcpAndNotify.mcpUnsolicitedNotificationsEmitted, true);
    assert.equal(out.mcpAndNotify.modelRequestsAfterUnsolicitedMcpPush, 0);
    assert.equal(out.mcpAndNotify.appServerNotificationsAfterUnsolicitedMcpPush, 0);
    assert.equal(out.mcpAndNotify.legacyNotifyPayloadType, "agent-turn-complete");
    assert.equal(out.mcpAndNotify.http500TurnAcceptedStatus, "inProgress");
    assert.equal(out.mcpAndNotify.http500TurnCompletedStatus, "failed");

    // 4D (B19): Persist real hook trust hashes via documented `config/batchWrite` (`hooks.state`),
    // matching the exact RPC used by Codex TUI `/hooks` (`codex-rs/tui/src/hooks_rpc.rs:64-98`),
    // WITHOUT `--dangerously-bypass-hook-trust`.
    const trustMap = {};
    for (const h of rawHooks) {
      trustMap[h.key] = { trusted_hash: h.currentHash };
    }
    await stdioMcp.client.request("config/batchWrite", {
      edits: [
        {
          keyPath: "hooks.state",
          value: trustMap,
          mergeStrategy: "upsert",
        },
      ],
      reloadUserConfig: true,
    });
    const hooksAfterTrust = await stdioMcp.client.request("hooks/list", { cwds: [workspace] });
    const trustedCountAfter = (hooksAfterTrust.data?.[0]?.hooks ?? []).filter(
      (h) => h.trustStatus === "trusted",
    ).length;

    // Start a fresh thread on the SAME normal (non-bypass) app-server now that hooks are trusted
    const startedTrusted = await stdioMcp.client.request("thread/start", {
      cwd: workspace,
      sandbox: "read-only",
      approvalPolicy: "never",
    });
    const trustedTid = startedTrusted.thread.id;

    // Normal turn: verify SessionStart + UserPromptSubmit context injection
    const reqBeforeHookNormal = mock.requests.length;
    const notifBeforeHookNormal = stdioMcp.client.notifications.length;
    await stdioMcp.client.request("turn/start", {
      threadId: trustedTid,
      input: [{ type: "text", text: "HOOK_TRUSTED_NORMAL_TURN" }],
    });
    const hookNormalDone = await waitTurnCompleted(stdioMcp.client, trustedTid, notifBeforeHookNormal);
    const normalHookReqs = mock.requests.slice(reqBeforeHookNormal);

    // Blocked turn: verify UserPromptSubmit decision:"block" aborts with 0 model HTTP requests
    const reqBeforeHookBlock = mock.requests.length;
    const notifBeforeHookBlock = stdioMcp.client.notifications.length;
    await stdioMcp.client.request("turn/start", {
      threadId: trustedTid,
      input: [{ type: "text", text: "BLOCK_IN_HOOK" }],
    });
    const hookBlockedDone = await waitTurnCompleted(stdioMcp.client, trustedTid, notifBeforeHookBlock);
    const reqsDuringBlockedTurn = mock.requests.length - reqBeforeHookBlock;

    // Stop block: verify Stop decision:"block" continues an already-active turn (2 model requests)
    const reqBeforeStopBlock = mock.requests.length;
    const notifBeforeStopBlock = stdioMcp.client.notifications.length;
    await stdioMcp.client.request("turn/start", {
      threadId: trustedTid,
      input: [{ type: "text", text: "TRIGGER_STOP_BLOCK" }],
    });
    const hookStopBlockDone = await waitTurnCompleted(stdioMcp.client, trustedTid, notifBeforeStopBlock);
    const stopBlockReqs = mock.requests.slice(reqBeforeStopBlock);

    const hookEvents = fs.existsSync(hookLog)
      ? fs.readFileSync(hookLog, "utf8").trim().split("\n").filter(Boolean).map((l) => JSON.parse(l))
      : [];

    out.hooks = {
      trustMechanism: "config/batchWrite hooks.state trusted_hash (no --dangerously-bypass-hook-trust)",
      untrustedCountBefore,
      hooksFiredWhileUntrusted,
      trustedCountAfter,
      normalTurnStatus: hookNormalDone.msg.params?.turn?.status,
      sessionStartInjectedInDeveloperContext: normalHookReqs.some((r) =>
        r.developerTexts.some((t) => t.includes("HOOK_SESSION_START_CTX")),
      ),
      userPromptSubmitInjectedInDeveloperContext: normalHookReqs.some((r) =>
        r.developerTexts.some((t) => t.includes("HOOK_NEXT_TURN_CTX")),
      ),
      blockedPromptTurnStatus: hookBlockedDone.msg.params?.turn?.status,
      modelRequestsWhenUserPromptSubmitBlocked: reqsDuringBlockedTurn,
      stopBlockTurnStatus: hookStopBlockDone.msg.params?.turn?.status,
      stopBlockModelRequests: stopBlockReqs.length,
      stopBlockContinuedActiveTurn: stopBlockReqs.some((r) =>
        r.userTexts.some((t) => t.includes("STOP_HOOK_CONTINUE_ONCE")),
      ),
      observedHookEventNames: [...new Set(hookEvents.map((e) => e.event))],
    };
    assert.equal(out.hooks.untrustedCountBefore, 4);
    assert.equal(out.hooks.hooksFiredWhileUntrusted, 0);
    assert.equal(out.hooks.trustedCountAfter, 4);
    assert.equal(out.hooks.sessionStartInjectedInDeveloperContext, true);
    assert.equal(out.hooks.userPromptSubmitInjectedInDeveloperContext, true);
    assert.equal(out.hooks.modelRequestsWhenUserPromptSubmitBlocked, 0);
    assert.equal(out.hooks.stopBlockModelRequests, 2);
    assert.equal(out.hooks.stopBlockContinuedActiveTurn, true);
  } finally {
    stdioMcp.client.close();
    await new Promise((r) => stdioMcp.proc.once("exit", r));
  }

  return out;
}

async function main() {
  const versionRes = await runCmd(CODEX_BIN, ["--version"]);
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "aw-cdx-"));
  const mock = await startMockResponsesServer();
  const report = {
    codexVersion: versionRes.stdout.trim(),
    nodeVersion: process.version,
    platform: `${os.platform()} ${os.release()} ${os.arch()}`,
    tempRoot: KEEP_TMP ? rootDir : "<cleaned>",
  };
  try {
    report.probe1_2_3 = await runProbe1And2And3(rootDir, mock);
    report.probe4 = await runProbe4HooksNotifyMcp(rootDir, mock);
    console.log(JSON.stringify(report, null, 2));
  } finally {
    await mock.close();
    if (!KEEP_TMP) {
      fs.rmSync(rootDir, { recursive: true, force: true });
    }
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
