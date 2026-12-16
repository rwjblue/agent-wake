#!/usr/bin/env node
/**
 * Repeatable live Electron Desktop probe for OpenCode Desktop v2.5.1.
 *
 * Launches the real OpenCode Desktop binary on an X11 display (`DISPLAY=:1` by
 * default on Linux) inside a disposable mktemp HOME/XDG profile with our local
 * mock LLM and hybrid `./plugin` (`server.ts` + `rpc.ts` + `gui-experimental.cjs`).
 *
 * Exercises live Desktop window behavior without synthetic keystrokes:
 *   D1: Stock Desktop loads `./gui-experimental` in Electron main + renderer;
 *       spawns/adopts `opencode-cli serve --service` (`service.json`).
 *   D2: Sessions A and B open in tabs; focus B; compare ungated server wake
 *       (updates A live over SSE while B stays focused) vs lease-gated wake
 *       (suppressed while B focused, delivered once A is focused).
 *   D3: Composer draft isolation (`drafts.sqlite` / SolidJS composer): GUI
 *       plugin sees draft text while server does not; gated wake defers on
 *       draft; ungated server wake preserves or affects draft text.
 *   D4: Live pending permission & Stop/interrupt visibility in Desktop renderer
 *       (`server.data.session.permission.list`, `session.execution.interrupted`).
 *   D5: Passive notification (`ctx.attention.notify`) and toast (`ctx.toast.show`).
 *   D6: Two Desktop windows open simultaneously; confirm single lease owner,
 *       no duplicate delivery across windows.
 *   D7: Close all Desktop windows with default `keepServiceRunning=true`:
 *       observe Electron exit while `opencode-cli serve --service` stays alive;
 *       verify ungated vs lease-gated delivery while 0 windows exist; relaunch
 *       Desktop with `opencode://session/<A>` deep link and verify server
 *       re-adoption, session routing, and transcript sync.
 *   D8: Attach OpenCode TUI (`opencode attach` / `opencode`) to the same
 *       `service.json` background server alongside Desktop to verify shared
 *       server adoption.
 *
 * Usage:
 *   DISPLAY=:1 OPENCODE_DESKTOP_BIN=/path/to/ai.opencode \
 *     node experiments/opencode-desktop/probe-desktop.mjs
 */

import { spawn } from "node:child_process";
import fs from "node:fs";
import fsp from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { startMockLlm } from "./mock-llm.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PLUGIN_DIR = path.join(__dirname, "plugin");
const DESKTOP_BIN = process.env.OPENCODE_DESKTOP_BIN;
const DISPLAY = process.env.DISPLAY || ":1";

if (!DESKTOP_BIN) {
  console.error("Set OPENCODE_DESKTOP_BIN to the OpenCode Desktop executable (e.g. /opt/OpenCode/ai.opencode).");
  process.exit(2);
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, { timeoutMs = 25_000, intervalMs = 150, label = "condition" } = {}) {
  const deadline = Date.now() + timeoutMs;
  let lastErr;
  while (Date.now() < deadline) {
    try {
      const val = await fn();
      if (val) return val;
    } catch (err) {
      lastErr = err;
    }
    await sleep(intervalMs);
  }
  throw new Error(`Timed out waiting for ${label}${lastErr ? `: ${lastErr.message}` : ""}`);
}

async function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, "127.0.0.1", () => {
      const port = srv.address().port;
      srv.close(() => resolve(port));
    });
    srv.on("error", reject);
  });
}

function isPidAlive(pid) {
  if (!pid) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

function makeServerClient(baseUrl, password) {
  const auth = `Basic ${Buffer.from(`opencode:${password}`).toString("base64")}`;
  async function req(method, pathname, body) {
    const headers = { accept: "application/json", authorization: auth };
    if (body !== undefined) headers["content-type"] = "application/json";
    let res;
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        res = await fetch(`${baseUrl}${pathname}`, {
          method,
          headers,
          body: body !== undefined ? JSON.stringify(body) : undefined,
        });
        break;
      } catch (err) {
        if (attempt === 0 && err?.cause?.code === "ECONNRESET") continue;
        throw err;
      }
    }
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = text;
    }
    return { status: res.status, ok: res.ok, body: json };
  }
  return { req };
}

function makeControlClient(port) {
  const base = `http://127.0.0.1:${port}`;
  return {
    status: async () => {
      const res = await fetch(`${base}/status`);
      return res.json();
    },
    windowCmd: async (action, args = {}, windowId) => {
      const res = await fetch(`${base}/window-cmd`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ action, args, ...(windowId !== undefined ? { windowId } : {}) }),
      });
      return { status: res.status, body: await res.json() };
    },
    blurAllWindows: async () => {
      const res = await fetch(`${base}/blur-all-windows`, { method: "POST" });
      return res.json();
    },
    newWindow: async () => {
      const res = await fetch(`${base}/new-window`, { method: "POST" });
      return res.json();
    },
    closeAllWindows: async () => {
      const res = await fetch(`${base}/close-all-windows`, { method: "POST" });
      return res.json();
    },
  };
}

async function waitIdle(client, sessionID, timeoutMs = 15_000) {
  return waitFor(
    async () => !(sessionID in ((await client.req("GET", "/api/session/active")).body?.data ?? {})),
    { timeoutMs, intervalMs: 120, label: `session ${sessionID} idle` },
  );
}

function launchDesktop(env, extraArgs = []) {
  const args = ["--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage", ...extraArgs];
  const proc = spawn(DESKTOP_BIN, args, { env, stdio: ["ignore", "pipe", "pipe"] });
  let output = "";
  proc.stdout.on("data", (d) => (output += d.toString()));
  proc.stderr.on("data", (d) => (output += d.toString()));
  return { proc, output: () => output };
}

async function main() {
  const scratch = await fsp.mkdtemp(path.join(os.tmpdir(), "agent-wake-oc-desktop-"));
  const homeDir = path.join(scratch, "home");
  const configDir = path.join(scratch, "config");
  const dataDir = path.join(scratch, "data");
  const stateDir = path.join(scratch, "state");
  const cacheDir = path.join(scratch, "cache");
  const workspaceDir = path.join(scratch, "workspace");

  for (const d of [homeDir, path.join(configDir, "opencode"), dataDir, stateDir, cacheDir, workspaceDir]) {
    await fsp.mkdir(d, { recursive: true });
  }

  const mock = await startMockLlm();
  const controlPort = await freePort();

  await fsp.writeFile(
    path.join(configDir, "opencode", "opencode.json"),
    JSON.stringify(
      {
        model: "mock/test-model",
        update: "disable",
        share: "disabled",
        permissions: [{ action: "shell", resource: "*", effect: "ask" }],
        providers: {
          mock: {
            name: "Local Mock",
            package: "@opencode/ai/providers/openai-compatible",
            settings: { baseURL: mock.baseUrl, apiKey: "mock-key" },
            models: { "test-model": { name: "Test Model", capabilities: { tools: true } } },
          },
        },
        plugins: [PLUGIN_DIR],
      },
      null,
      2,
    ),
  );

  const xauth = process.env.XAUTHORITY || path.join(os.homedir(), ".Xauthority");
  const env = {
    PATH: process.env.PATH,
    DISPLAY,
    ...(fs.existsSync(xauth) ? { XAUTHORITY: xauth } : {}),
    ...(process.env.DBUS_SESSION_BUS_ADDRESS ? { DBUS_SESSION_BUS_ADDRESS: process.env.DBUS_SESSION_BUS_ADDRESS } : {}),
    HOME: homeDir,
    XDG_CONFIG_HOME: configDir,
    XDG_DATA_HOME: dataDir,
    XDG_STATE_HOME: stateDir,
    XDG_CACHE_HOME: cacheDir,
    OPENCODE_WAKE_PROBE_CONTROL_PORT: String(controlPort),
  };

  const ctrl = makeControlClient(controlPort);
  const serviceFile = path.join(stateDir, "opencode", "service.json");
  const results = { meta: { display: DISPLAY, desktopBin: DESKTOP_BIN }, tests: {} };
  let desktop1 = null;
  let desktop2 = null;
  let servicePid = null;

  try {
    // D1: Launch stock Electron Desktop and wait for background service + GUI plugin main + renderer ready.
    desktop1 = launchDesktop(env);

    const svcInfo = await waitFor(
      async () => {
        if (!fs.existsSync(serviceFile)) return null;
        const parsed = JSON.parse(await fsp.readFile(serviceFile, "utf8"));
        if (!parsed.url || !parsed.password || !parsed.pid) return null;
        return parsed;
      },
      { timeoutMs: 30_000, label: "Desktop service.json creation" },
    );
    servicePid = svcInfo.pid;
    const server = makeServerClient(svcInfo.url, svcInfo.password);

    const initialCtrl = await waitFor(
      async () => {
        const st = await ctrl.status().catch(() => null);
        if (!st || !st.openWindows?.length || !st.windowStates?.length) return null;
        return st;
      },
      { timeoutMs: 35_000, label: "Desktop GUI plugin main+renderer ready" },
    );
    const primaryWinId = initialCtrl.openWindows[0].id;

    results.meta.app = initialCtrl.app;
    results.meta.serviceVersion = svcInfo.version;
    results.tests.D1_desktopPluginBoot = {
      serviceSpawnedByDesktop: true,
      servicePid,
      sameMachineSidecar: initialCtrl.sidecar?.sameMachine ?? null,
      openWindowsCount: initialCtrl.openWindows.length,
      rendererReportsCount: initialCtrl.windowStates.length,
      lifecycleEvents: initialCtrl.lifecycleEvents,
    };

    // Create two saved sessions A and B in one workspace and settle both.
    const createA = await server.req("POST", "/api/session", {
      title: "Desktop Session A",
      location: { directory: workspaceDir },
      model: { providerID: "mock", id: "test-model" },
    });
    const createB = await server.req("POST", "/api/session", {
      title: "Desktop Session B",
      location: { directory: workspaceDir },
      model: { providerID: "mock", id: "test-model" },
    });
    const sessionA = createA.body?.data?.id;
    const sessionB = createB.body?.data?.id;
    if (!sessionA || !sessionB) throw new Error("Failed creating Desktop test sessions");

    await server.req("POST", `/api/session/${sessionA}/prompt`, { text: "Desktop init A MARKER:DESK_INIT_A" });
    await waitIdle(server, sessionA);
    await server.req("POST", `/api/session/${sessionB}/prompt`, { text: "Desktop init B MARKER:DESK_INIT_B" });
    await waitIdle(server, sessionB);

    // D2: Open A and B as real Desktop tabs; leave B focused; test ungated vs lease-gated wake targeting A.
    await ctrl.windowCmd("open_tab", { sessionID: sessionA, directory: workspaceDir }, primaryWinId);
    await waitFor(
      async () => (await ctrl.windowCmd("snapshot", {}, primaryWinId)).body?.routedSession === sessionA,
      { timeoutMs: 12_000, label: "Desktop routed to sessionA" },
    );
    await ctrl.windowCmd("open_tab", { sessionID: sessionB, directory: workspaceDir }, primaryWinId);
    await waitFor(
      async () => (await ctrl.windowCmd("snapshot", {}, primaryWinId)).body?.routedSession === sessionB,
      { timeoutMs: 12_000, label: "Desktop routed to sessionB" },
    );
    // Ensure heartbeats have settled on B and left A.
    await ctrl.windowCmd("heartbeat", {}, primaryWinId);
    await sleep(300);

    const snapBeforeD2 = (await ctrl.windowCmd("snapshot", {}, primaryWinId)).body;
    const rpcStateOnB = (await server.req("POST", "/api/rpc/wake-probe/state", { input: {} })).body?.output;

    // 2a: Lease-gated wake targeting A while Desktop is focused on B -> MUST be suppressed!
    const gatedWhileOnB = await server.req("POST", "/api/rpc/wake-probe/deliver", {
      input: { sessionID: sessionA, text: "Gated wake A while B focused MARKER:D2_GATED_ON_B", mode: "gated" },
    });

    // 2b: Ungated server synthetic wake targeting A while Desktop is focused on B -> wakes A live over SSE!
    const snapAForCountBefore = (await ctrl.windowCmd("snapshot", { sessionID: sessionA }, primaryWinId)).body;
    const llmBeforeD2Ungated = mock.requests.length;
    const ungatedWhileOnB = await server.req("POST", "/api/rpc/wake-probe/deliver", {
      input: {
        sessionID: sessionA,
        text: "Ungated wake A while B focused MARKER:D2_UNGATED_ON_B",
        description: "Ungated external wake",
        mode: "ungated",
      },
    });
    await waitFor(() => mock.requests.length > llmBeforeD2Ungated, { label: "D2 ungated LLM call" });
    await waitIdle(server, sessionA);
    await sleep(400);
    const snapAAfterUngated = (await ctrl.windowCmd("snapshot", { sessionID: sessionA }, primaryWinId)).body;
    const snapBAfterUngated = (await ctrl.windowCmd("snapshot", {}, primaryWinId)).body;

    // 2c: Focus A tab -> lease-gated wake targeting A MUST now succeed!
    await ctrl.windowCmd("open_tab", { sessionID: sessionA, directory: workspaceDir }, primaryWinId);
    await waitFor(
      async () => (await ctrl.windowCmd("snapshot", {}, primaryWinId)).body?.routedSession === sessionA,
      { timeoutMs: 12_000, label: "Desktop switched back to sessionA" },
    );
    await ctrl.windowCmd("heartbeat", {}, primaryWinId);
    const llmBeforeD2Gated = mock.requests.length;
    const gatedWhileOnA = await server.req("POST", "/api/rpc/wake-probe/deliver", {
      input: {
        sessionID: sessionA,
        text: "Gated wake A while A focused MARKER:D2_GATED_ON_A",
        description: "Lease-gated external wake",
        mode: "gated",
      },
    });
    await waitFor(() => mock.requests.length > llmBeforeD2Gated, { label: "D2 gated LLM call" });
    await waitIdle(server, sessionA);
    await sleep(300);
    const snapAAfterGated = (await ctrl.windowCmd("snapshot", { sessionID: sessionA }, primaryWinId)).body;

    results.tests.D2_twoSessionsFocusAndGating = {
      sessionA,
      sessionB,
      tabsOpenOnDesktop: snapBeforeD2.tabs?.length ?? 0,
      routedWhileOnB: snapBeforeD2.routedSession,
      leasesWhileOnB: rpcStateOnB?.leases ?? [],
      gatedTargetingAWhileOnB: gatedWhileOnB.body?.output,
      ungatedTargetingAWhileOnB: ungatedWhileOnB.body?.output,
      desktopRemainedOnBDuringUngatedWakeA: snapBAfterUngated.routedSession === sessionB,
      desktopLiveStoreUpdatedSessionAWhileOnB:
        (snapAAfterUngated.messageCount ?? 0) > (snapAForCountBefore.messageCount ?? 0),
      gatedTargetingAWhileOnA: gatedWhileOnA.body?.output,
      desktopSawGatedWakeOnA: (snapAAfterGated.messageCount ?? 0) > (snapAAfterUngated.messageCount ?? 0),
    };

    // D3: Composer draft isolation — set draft in Desktop composer on session A.
    const draftString = "Unsent user draft in Desktop composer";
    await ctrl.windowCmd("set_draft", { text: draftString }, primaryWinId);
    await sleep(250);
    await ctrl.windowCmd("heartbeat", {}, primaryWinId);
    const snapWithDraft = (await ctrl.windowCmd("snapshot", {}, primaryWinId)).body;
    const serverInboxWithDraft = (await server.req("GET", `/api/session/${sessionA}/inbox`)).body?.data ?? [];

    // Gated wake MUST defer while draft is present.
    const gatedWithDraft = await server.req("POST", "/api/rpc/wake-probe/deliver", {
      input: { sessionID: sessionA, text: "MARKER:D3_GATED_DRAFT", mode: "gated" },
    });
    // Ungated server wake while draft is present -> verify whether composer draft survives intact!
    const llmBeforeD3 = mock.requests.length;
    await server.req("POST", `/api/session/${sessionA}/synthetic`, {
      text: "Ungated wake during draft MARKER:D3_UNGATED_DRAFT",
      delivery: "queue",
      resume: true,
    });
    await waitFor(() => mock.requests.length > llmBeforeD3, { label: "D3 ungated wake during draft" });
    await waitIdle(server, sessionA);
    await sleep(300);
    const snapAfterUngatedDraft = (await ctrl.windowCmd("snapshot", {}, primaryWinId)).body;
    // Clear draft afterwards.
    await ctrl.windowCmd("set_draft", { text: "" }, primaryWinId);
    await ctrl.windowCmd("heartbeat", {}, primaryWinId);

    results.tests.D3_composerDraftIsolation = {
      guiSawDraftText: snapWithDraft.draftText === draftString,
      serverInboxVisibleCountWhileDrafting: serverInboxWithDraft.length,
      gatedWakeBlockedByDraft: gatedWithDraft.body?.output,
      draftPreservedAfterUngatedServerWake: snapAfterUngatedDraft.draftText === draftString,
      draftTextAfterUngatedWake: snapAfterUngatedDraft.draftText,
    };

    // D4: Live Desktop visibility of pending permission & Stop/interrupt.
    await server.req("POST", `/api/session/${sessionA}/prompt`, {
      text: "Desktop permission check [ASK_PERMISSION] MARKER:D4_PERM",
    });
    const snapDuringPerm = await waitFor(
      async () => {
        const s = (await ctrl.windowCmd("snapshot", {}, primaryWinId)).body;
        return s?.pendingPermissions?.length > 0 ? s : null;
      },
      { timeoutMs: 12_000, label: "Desktop renderer seeing pending permission" },
    );
    const permId = snapDuringPerm.pendingPermissions[0].id;
    await server.req("POST", `/api/session/${sessionA}/permission/${permId}/reply`, { decision: "reject" });
    await waitIdle(server, sessionA);
    await sleep(300);
    const snapAfterPermReject = (await ctrl.windowCmd("snapshot", {}, primaryWinId)).body;

    results.tests.D4_desktopPermissionAndStopVisibility = {
      rendererSawPendingPermission: snapDuringPerm.pendingPermissions.length > 0,
      rendererIdleFlagDuringPerm: snapDuringPerm.idle,
      rendererSawInterruptEventOnReject: snapAfterPermReject.interruptEvents?.length > 0,
      interruptEventsObserved: snapAfterPermReject.interruptEvents,
    };

    // D5: Passive notification (`ctx.attention.notify`) + in-app toast (`ctx.toast.show`).
    const notifyWhileFocused = await ctrl.windowCmd(
      "notify",
      {
        title: "Agent Wake Probe",
        message: "Passive notification while focused",
        session: sessionA,
        id: "wake-probe-notif-focused",
      },
      primaryWinId,
    );
    const blurRes = await ctrl.blurAllWindows();
    await sleep(200);
    const notifyWhileUnfocused = await ctrl.windowCmd(
      "notify",
      {
        title: "Agent Wake Probe",
        message: "Passive notification while unfocused",
        session: sessionA,
        id: "wake-probe-notif-unfocused",
      },
      primaryWinId,
    );
    const toastRes = await ctrl.windowCmd(
      "toast",
      { title: "Agent Wake Toast", description: "In-app toast probe" },
      primaryWinId,
    );
    results.tests.D5_passiveNotifyAndToast = {
      focusedNotifyBody: notifyWhileFocused.body,
      focusedWindowAfterBlur: blurRes.focusedWindowId,
      unfocusedNotifyBody: notifyWhileUnfocused.body,
      toastStatus: toastRes.status,
      toastBody: toastRes.body,
    };

    // D6: Second Desktop window -> verify multi-window lease ownership & single delivery.
    const newWinRes = await ctrl.newWindow();
    let secondWinId = null;
    if (newWinRes.triggered) {
      const st2 = await waitFor(
        async () => {
          const st = await ctrl.status();
          return st.openWindows.length >= 2 && st.windowStates.length >= 2 ? st : null;
        },
        { timeoutMs: 15_000, label: "second Desktop window renderer ready" },
      ).catch(() => null);
      if (st2) {
        secondWinId = st2.openWindows.find((w) => w.id !== primaryWinId)?.id ?? null;
        if (secondWinId) {
          await ctrl.windowCmd("open_tab", { sessionID: sessionA, directory: workspaceDir }, secondWinId);
          await waitFor(
            async () => (await ctrl.windowCmd("snapshot", {}, secondWinId)).body?.routedSession === sessionA,
            { timeoutMs: 12_000, label: "second window routed to sessionA" },
          );
          await ctrl.windowCmd("heartbeat", {}, primaryWinId);
          await ctrl.windowCmd("heartbeat", {}, secondWinId);
        }
      }
    }
    const rpcStateTwoWin = (await server.req("POST", "/api/rpc/wake-probe/state", { input: {} })).body?.output;
    const llmBeforeD6 = mock.requests.length;
    // Fire two concurrent gated delivery requests with the same idempotency ID while both Desktop windows view A.
    const [twoWinDeliver1, twoWinDeliver2] = await Promise.all([
      server.req("POST", "/api/rpc/wake-probe/deliver", {
        input: {
          sessionID: sessionA,
          id: "msg_01WAKEPROBEDESK00000000006",
          text: "Two window concurrent delivery MARKER:D6_TWO_WIN",
          mode: "gated",
        },
      }),
      server.req("POST", "/api/rpc/wake-probe/deliver", {
        input: {
          sessionID: sessionA,
          id: "msg_01WAKEPROBEDESK00000000006",
          text: "Two window concurrent delivery MARKER:D6_TWO_WIN",
          mode: "gated",
        },
      }),
    ]);
    if (twoWinDeliver1.body?.output?.admitted || twoWinDeliver2.body?.output?.admitted) {
      await waitFor(() => mock.requests.length > llmBeforeD6, { label: "D6 LLM call" });
      await waitIdle(server, sessionA);
      await sleep(300);
    }
    results.tests.D6_multiWindow = {
      newWindowTriggered: newWinRes.triggered,
      secondWindowId: secondWinId,
      leasesWithTwoWindowsOnA: rpcStateTwoWin?.leases ?? [],
      concurrentDeliverResults: [twoWinDeliver1.body?.output, twoWinDeliver2.body?.output],
      llmCallsMade: mock.requests.length - llmBeforeD6,
      jointDesktopTuiRaceExercised: false,
    };

    // D7: Close all Desktop windows with default keepServiceRunning=true -> observe Electron exit vs live server!
    // Pre-mark the first-quit background notice as acknowledged? Or observe what happens on closeAllWindows!
    await ctrl.closeAllWindows().catch(() => null);
    const electronExitedAfterClose = await waitFor(
      () => desktop1.proc.exitCode !== null,
      { timeoutMs: 10_000, label: "Electron exit after closing all windows" },
    )
      .then(() => true)
      .catch(() => false);
    const exitCodeAfterClose = desktop1.proc.exitCode;
    // If Electron held quit for the first-time background notice dialog, terminate Electron cleanly to test 0-window state.
    let heldByBackgroundNotice = false;
    if (!electronExitedAfterClose) {
      heldByBackgroundNotice = true;
      desktop1.proc.kill("SIGTERM");
      await waitFor(() => desktop1.proc.exitCode !== null, { timeoutMs: 8_000, label: "Electron SIGTERM" }).catch(() => {
        desktop1.proc.kill("SIGKILL");
      });
    }
    await sleep(500);
    const serverAliveAfterDesktopExit = isPidAlive(servicePid);
    const serverInfoAfterExit = await server.req("GET", "/api/info").catch(() => ({ ok: false }));

    // While 0 Desktop windows exist (and after lease TTL or explicit close):
    // Test ungated wake while Desktop is closed -> server executes turn cleanly!
    const llmBeforeD7 = mock.requests.length;
    const wakeWhileDesktopClosed = await server.req("POST", `/api/session/${sessionA}/synthetic`, {
      id: "msg_01WAKEPROBEDESK00000000007",
      text: "Wake while Desktop app is closed MARKER:D7_WHILE_CLOSED",
      description: "Wake while Desktop closed",
      delivery: "queue",
      resume: true,
    });
    await waitFor(() => mock.requests.length > llmBeforeD7, { label: "D7 wake while Desktop closed" });
    await waitIdle(server, sessionA);

    // Relaunch Desktop with `opencode://session/<sessionA>` deep link -> confirm server re-adoption & transcript sync!
    desktop2 = launchDesktop(env, [`opencode://session/${sessionA}`]);
    const relaunchedCtrl = await waitFor(
      async () => {
        const st = await ctrl.status().catch(() => null);
        if (!st || !st.openWindows?.length || !st.windowStates?.length) return null;
        return st;
      },
      { timeoutMs: 35_000, label: "relaunched Desktop ready" },
    );
    const winAfterRelaunch = relaunchedCtrl.openWindows[0].id;
    const snapAfterRelaunch = await waitFor(
      async () => {
        const s = (await ctrl.windowCmd("snapshot", { sessionID: sessionA, syncSessionID: sessionA }, winAfterRelaunch))
          .body;
        if (!s || s.routedSession !== sessionA) return null;
        if (!String(s.lastAssistantText ?? "").includes("D7_WHILE_CLOSED")) return null;
        return s;
      },
      { timeoutMs: 15_000, label: "relaunched Desktop routed via deep link and synced transcript" },
    ).catch(async () => (await ctrl.windowCmd("snapshot", { sessionID: sessionA }, winAfterRelaunch)).body);

    const svcInfoAfterRelaunch = JSON.parse(await fsp.readFile(serviceFile, "utf8"));
    results.tests.D7_windowCloseAndDeepLinkRelaunch = {
      electronExitedImmediatelyOnLastWindowClose: electronExitedAfterClose,
      exitCodeAfterClose,
      heldByFirstQuitBackgroundNotice: heldByBackgroundNotice,
      backgroundServiceSurvivedDesktopExit: serverAliveAfterDesktopExit,
      backgroundServiceHttpOkAfterDesktopExit: Boolean(serverInfoAfterExit.ok),
      wakeWhileDesktopClosedStatus: wakeWhileDesktopClosed.status,
      relaunchedAdoptedSameServicePid: svcInfoAfterRelaunch.pid === servicePid,
      deepLinkRoutedToSessionA: snapAfterRelaunch?.routedSession === sessionA,
      relaunchedUiSawClosedWakeTranscript: String(snapAfterRelaunch?.lastAssistantText ?? "").includes(
        "D7_WHILE_CLOSED",
      ),
      relaunchedLastAssistantText: snapAfterRelaunch?.lastAssistantText ?? "",
      relaunchedTrailingMessageType: snapAfterRelaunch?.lastMessage?.type ?? null,
    };

    // D8: Verify `opencode` CLI/TUI shares the same `service.json` background server as Desktop.
    const cliBin = process.env.OPENCODE_BIN;
    if (cliBin && fs.existsSync(cliBin)) {
      const listOut = await new Promise((resolve) => {
        const p = spawn(cliBin, ["session", "list"], {
          cwd: workspaceDir,
          env,
          stdio: ["ignore", "pipe", "pipe"],
        });
        let out = "";
        p.stdout.on("data", (d) => (out += d.toString()));
        p.stderr.on("data", (d) => (out += d.toString()));
        p.on("exit", (code) => resolve({ code, out }));
      });
      const svcInfoAfterCli = JSON.parse(await fsp.readFile(serviceFile, "utf8"));
      results.tests.D8_sharedServiceWithCli = {
        cliExitCode: listOut.code,
        cliSawDesktopSessions: listOut.out.includes(sessionA) && listOut.out.includes(sessionB),
        sameServicePid: svcInfoAfterCli.pid === servicePid,
        serviceId: svcInfoAfterCli.id ?? null,
        liveTuiAttachedAndRaced: false,
      };
    }

    console.log(JSON.stringify(results, null, 2));
  } catch (err) {
    console.error("Partial desktop results:", JSON.stringify(results, null, 2));
    if (desktop1) console.error("desktop1 output tail:", desktop1.output().slice(-1500));
    if (desktop2) console.error("desktop2 output tail:", desktop2.output().slice(-1500));
    throw err;
  } finally {
    for (const d of [desktop1, desktop2]) {
      if (d && d.proc.exitCode === null) {
        d.proc.kill("SIGTERM");
        await sleep(300);
        if (d.proc.exitCode === null) d.proc.kill("SIGKILL");
      }
    }
    if (servicePid && isPidAlive(servicePid)) {
      try {
        process.kill(servicePid, "SIGTERM");
      } catch {}
      await sleep(400);
      if (isPidAlive(servicePid)) {
        try {
          process.kill(servicePid, "SIGKILL");
        } catch {}
      }
    }
    await mock.close();
    await fsp.rm(scratch, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
