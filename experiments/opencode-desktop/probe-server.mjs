#!/usr/bin/env node
/**
 * Repeatable headless server + plugin probe for OpenCode v2.5.1.
 *
 * Uses a disposable mktemp HOME/XDG profile, a localhost mock OpenAI-compatible
 * LLM server (zero credentials, zero spend), and the hybrid probe plugin under
 * `./plugin`. Verifies server-side session delivery, attribution, next-turn
 * context (`resume: false`), idempotency, pending permission interaction,
 * Stop/interrupt interaction, closed-session resume across full server restart,
 * fork identity, and view-lease concurrency.
 *
 * Usage:
 *   OPENCODE_BIN=/path/to/opencode node experiments/opencode-desktop/probe-server.mjs
 */

import { spawn } from "node:child_process";
import fs from "node:fs";
import fsp from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { startMockLlm } from "./mock-llm.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PLUGIN_DIR = path.join(__dirname, "plugin");
const OPENCODE_BIN = process.env.OPENCODE_BIN || "opencode";

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, { timeoutMs = 15_000, intervalMs = 100, label = "condition" } = {}) {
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

function makeClient(baseUrl, password) {
  const auth = password
    ? `Basic ${Buffer.from(`opencode:${password}`).toString("base64")}`
    : undefined;

  async function req(method, pathname, body) {
    const headers = { accept: "application/json" };
    if (auth) headers.authorization = auth;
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

  function subscribeSse(events) {
    const controller = new AbortController();
    const headers = { accept: "text/event-stream" };
    if (auth) headers.authorization = auth;
    const task = (async () => {
      try {
        const res = await fetch(`${baseUrl}/api/event`, {
          headers,
          signal: controller.signal,
        });
        if (!res.ok || !res.body) return;
        const reader = res.body.getReader();
        const dec = new TextDecoder();
        let buf = "";
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += dec.decode(value, { stream: true });
          const frames = buf.split("\n\n");
          buf = frames.pop() ?? "";
          for (const frame of frames) {
            const dataLine = frame
              .split("\n")
              .filter((l) => l.startsWith("data:"))
              .map((l) => l.slice(5).trim())
              .join("\n");
            if (!dataLine) continue;
            try {
              const parsed = JSON.parse(dataLine);
              events.push({ at: Date.now(), type: parsed.type, sessionID: parsed.data?.sessionID, data: parsed.data });
            } catch {}
          }
        }
      } catch {}
    })();
    return {
      stop: () => controller.abort(),
      task,
    };
  }

  return { req, subscribeSse };
}

async function startService(env, stateDir, logPrefix) {
  const proc = spawn(OPENCODE_BIN, ["serve", "--service"], {
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  proc.stdout.on("data", (d) => (output += d.toString()));
  proc.stderr.on("data", (d) => (output += d.toString()));

  const serviceFile = path.join(stateDir, "opencode", "service.json");
  const info = await waitFor(
    async () => {
      if (proc.exitCode !== null) {
        throw new Error(`opencode serve exited early (${proc.exitCode}): ${output.slice(0, 800)}`);
      }
      if (!fs.existsSync(serviceFile)) return null;
      const raw = await fsp.readFile(serviceFile, "utf8");
      const parsed = JSON.parse(raw);
      if (parsed.pid !== proc.pid || !parsed.url || !parsed.password) return null;
      const res = await fetch(`${parsed.url}/api/info`, {
        headers: {
          authorization: `Basic ${Buffer.from(`opencode:${parsed.password}`).toString("base64")}`,
          connection: "close",
        },
      }).catch(() => null);
      if (!res || !res.ok) return null;
      return parsed;
    },
    { timeoutMs: 20_000, label: `${logPrefix} service.json readiness` },
  );

  return {
    proc,
    info,
    stderr: () => output,
    stop: async () => {
      if (proc.exitCode === null) {
        proc.kill("SIGTERM");
        await waitFor(() => proc.exitCode !== null, { timeoutMs: 8_000, label: "server SIGTERM" }).catch(() => {
          proc.kill("SIGKILL");
        });
      }
    },
  };
}

async function waitIdle(client, sessionID, timeoutMs = 15_000) {
  return waitFor(
    async () => {
      const res = await client.req("GET", "/api/session/active");
      const active = res.body?.data ?? {};
      return !(sessionID in active);
    },
    { timeoutMs, intervalMs: 100, label: `session ${sessionID} idle` },
  );
}

async function main() {
  const scratch = await fsp.mkdtemp(path.join(os.tmpdir(), "agent-wake-oc-server-"));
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
  const config = {
    model: "mock/test-model",
    update: "disable",
    share: "disabled",
    permissions: [{ action: "shell", resource: "*", effect: "ask" }],
    providers: {
      mock: {
        name: "Local Mock",
        package: "@opencode/ai/providers/openai-compatible",
        settings: {
          baseURL: mock.baseUrl,
          apiKey: "mock-key",
        },
        models: {
          "test-model": {
            name: "Test Model",
            capabilities: { tools: true },
          },
        },
      },
    },
    plugins: [PLUGIN_DIR],
  };

  await fsp.writeFile(
    path.join(configDir, "opencode", "opencode.json"),
    JSON.stringify(config, null, 2),
  );

  const env = {
    PATH: process.env.PATH,
    HOME: homeDir,
    XDG_CONFIG_HOME: configDir,
    XDG_DATA_HOME: dataDir,
    XDG_STATE_HOME: stateDir,
    XDG_CACHE_HOME: cacheDir,
  };

  const results = { meta: { opencodeBin: OPENCODE_BIN, scratch: "<redacted>" }, tests: {} };
  let svc1;
  let svc2;
  let sse;

  try {
    svc1 = await startService(env, stateDir, "initial");
    const client = makeClient(svc1.info.url, svc1.info.password);
    const sseEvents = [];
    sse = client.subscribeSse(sseEvents);

    const infoRes = await client.req("GET", "/api/info");
    const wakeProbeEntry = await waitFor(
      async () => {
        const res = await client.req("GET", "/api/plugin");
        return (res.body?.data ?? []).find((p) => p.id === "wake-probe" && p.state?.status === "active") ?? null;
      },
      { timeoutMs: 10_000, label: "wake-probe plugin activation" },
    );
    const guiRes = await client.req("GET", "/api/plugin/gui?id=wake-probe");
    results.meta.serverVersion = infoRes.body?.version ?? svc1.info.version;
    results.meta.servicePid = svc1.info.pid;
    results.meta.serviceId = svc1.info.id ?? null;
    results.tests.pluginDiscovery = {
      wakeProbeListed: wakeProbeEntry,
      guiBundleStatus: guiRes.status,
      guiBundleBytes: guiRes.body?.data?.code?.length ?? 0,
    };

    // T1: Create two saved conversations A and B in one workspace; settle both; send synthetic wake to A.
    const createA = await client.req("POST", "/api/session", {
      title: "Session A",
      location: { directory: workspaceDir },
      model: { providerID: "mock", id: "test-model" },
    });
    const createB = await client.req("POST", "/api/session", {
      title: "Session B",
      location: { directory: workspaceDir },
      model: { providerID: "mock", id: "test-model" },
    });
    const sessionA = createA.body?.data?.id;
    const sessionB = createB.body?.data?.id;
    if (!sessionA || !sessionB) {
      throw new Error(`Failed creating sessions: A=${JSON.stringify(createA)} B=${JSON.stringify(createB)}`);
    }

    await client.req("POST", `/api/session/${sessionA}/prompt`, { text: "Hello from A MARKER:INIT_A" });
    await waitIdle(client, sessionA);
    await client.req("POST", `/api/session/${sessionB}/prompt`, { text: "Hello from B MARKER:INIT_B" });
    await waitIdle(client, sessionB);

    const llmBeforeT1 = mock.requests.length;
    const msgBeforeB = (await client.req("GET", `/api/session/${sessionB}/message`)).body?.data?.length ?? 0;

    const wakeT1 = await client.req("POST", `/api/session/${sessionA}/synthetic`, {
      id: "msg_01WAKEPROBE00000000000001",
      text: "External event arrived MARKER:EXT_WAKE_A1",
      description: "Agent Wake synthetic event",
      delivery: "queue",
      resume: true,
    });
    await waitFor(() => mock.requests.length > llmBeforeT1, { label: "T1 LLM request" });
    await waitIdle(client, sessionA);

    const msgsA1 = (await client.req("GET", `/api/session/${sessionA}/message`)).body?.data ?? [];
    const msgsB1 = (await client.req("GET", `/api/session/${sessionB}/message`)).body?.data ?? [];
    const t1Llm = mock.requests[llmBeforeT1];
    const t1SyntheticWireMsg = (t1Llm?.messages ?? []).find((m) => m.text.includes("EXT_WAKE_A1"));
    const synthMsgA1 = msgsA1.find((m) => m.type === "synthetic" && String(m.text ?? "").includes("EXT_WAKE_A1"));
    results.tests.T1_sameChatIdleWake = {
      httpStatus: wakeT1.status,
      sessionA,
      sessionB,
      llmStarted: Boolean(t1Llm),
      llmSawPriorHistoryA: t1Llm?.allUserTexts?.some((t) => t.includes("INIT_A")) ?? false,
      llmSawMarker: t1Llm?.latestUserText?.includes("EXT_WAKE_A1") ?? false,
      providerWireRoleForSynthetic: t1SyntheticWireMsg?.role ?? null,
      transcriptHasSyntheticType: Boolean(synthMsgA1),
      syntheticDescription: synthMsgA1?.description ?? null,
      sessionBUntouched: msgsB1.length === msgBeforeB,
      sseEventsForA: sseEvents
        .filter((e) => e.sessionID === sessionA)
        .map((e) => e.type)
        .slice(-12),
    };

    // T2: Next-turn context (`resume: false` with `queue` vs `steer`, and durable instruction entry).
    // Measure primary provider requests, same-request co-occurrence of both markers, provider wire role,
    // and clean idle boundary (empty inbox, inactive session, trailing idle marker, no extra turns after settle).
    const idleCountABeforeT2 = msgsA1.filter((m) => m.type === "idle").length;
    const llmBeforeT2 = mock.requests.length;
    const queuedNextTurn = await client.req("POST", `/api/session/${sessionA}/synthetic`, {
      id: "msg_01WAKEPROBE00000000000002",
      text: "Deferred context MARKER:NEXT_TURN_QUEUE",
      description: "Deferred context (queue)",
      delivery: "queue",
      resume: false,
    });
    const instPut = await client.req(
      "PUT",
      `/api/experimental/session/${sessionA}/instructions/entries/agent-wake-pending`,
      { value: { pending: ["MARKER:INST_ENTRY_CTX"] } },
    );
    await sleep(600);
    const inboxAfterDeferred = (await client.req("GET", `/api/session/${sessionA}/inbox`)).body?.data ?? [];
    const llmAfterDeferred = mock.requests.length;

    await client.req("POST", `/api/session/${sessionA}/prompt`, { text: "User follow-up MARKER:USER_FOLLOWUP" });
    await waitFor(() => mock.requests.length > llmBeforeT2, { label: "T2 follow-up LLM request" });
    await waitIdle(client, sessionA);
    await sleep(500);
    const t2Reqs = mock.requests.slice(llmBeforeT2);
    const t2PrimaryReqs = t2Reqs.filter((r) =>
      (r.messages ?? []).some((m) => m.text.includes("USER_FOLLOWUP") || m.text.includes("NEXT_TURN_QUEUE")),
    );
    const t2FirstRaw = JSON.stringify(t2PrimaryReqs[0]?.messages ?? []);
    const t2AllTexts = t2PrimaryReqs.flatMap((r) => r.allUserTexts);
    const t2LatestTexts = t2PrimaryReqs.map((r) => r.latestUserText);
    const t2MsgsAfter = (await client.req("GET", `/api/session/${sessionA}/message`)).body?.data ?? [];
    const t2InboxAfter = (await client.req("GET", `/api/session/${sessionA}/inbox`)).body?.data ?? [];
    const t2ActiveAfter = (await client.req("GET", "/api/session/active")).body?.data ?? {};
    const t2QueueWireMsg = t2PrimaryReqs
      .flatMap((r) => r.messages ?? [])
      .find((m) => m.text.includes("NEXT_TURN_QUEUE"));
    const t2QueueTail = t2MsgsAfter[0] ?? null; // GET /message returns newest-first in v2.5.1

    // Also test `delivery: "steer", resume: false` on Session B to verify single primary request + clean idle boundary.
    const msgsBBeforeT2Steer = (await client.req("GET", `/api/session/${sessionB}/message`)).body?.data ?? [];
    const idleCountBBeforeT2 = msgsBBeforeT2Steer.filter((m) => m.type === "idle").length;
    const llmBeforeT2Steer = mock.requests.length;
    const steerNextTurn = await client.req("POST", `/api/session/${sessionB}/synthetic`, {
      id: "msg_01WAKEPROBE0000000000002B",
      text: "Deferred steer context MARKER:NEXT_TURN_STEER",
      description: "Deferred context (steer)",
      delivery: "steer",
      resume: false,
    });
    await sleep(500);
    const steerInboxWhileDeferred = (await client.req("GET", `/api/session/${sessionB}/inbox`)).body?.data ?? [];
    const steerStayedIdle = mock.requests.length === llmBeforeT2Steer;
    await client.req("POST", `/api/session/${sessionB}/prompt`, { text: "User follow-up B MARKER:USER_FOLLOWUP_B" });
    await waitFor(() => mock.requests.length > llmBeforeT2Steer, { label: "T2 steer follow-up" });
    await waitIdle(client, sessionB);
    await sleep(500);
    const t2SteerReqs = mock.requests.slice(llmBeforeT2Steer);
    const t2SteerPrimaryReqs = t2SteerReqs.filter((r) =>
      (r.messages ?? []).some((m) => m.text.includes("USER_FOLLOWUP_B") || m.text.includes("NEXT_TURN_STEER")),
    );
    const t2SteerMsgsAfter = (await client.req("GET", `/api/session/${sessionB}/message`)).body?.data ?? [];
    const t2SteerInboxAfter = (await client.req("GET", `/api/session/${sessionB}/inbox`)).body?.data ?? [];
    const t2SteerActiveAfter = (await client.req("GET", "/api/session/active")).body?.data ?? {};
    const t2SteerWireMsg = t2SteerPrimaryReqs
      .flatMap((r) => r.messages ?? [])
      .find((m) => m.text.includes("NEXT_TURN_STEER"));
    const t2SteerTail = t2SteerMsgsAfter[0] ?? null;

    results.tests.T2_nextTurnContext = {
      queueResumeFalse: {
        httpStatus: queuedNextTurn.status,
        stayedIdleNoLlmCall: llmAfterDeferred === llmBeforeT2,
        inboxCountWhileDeferred: inboxAfterDeferred.length,
        totalProviderRequestsAfterFollowUp: t2Reqs.length,
        primaryProviderRequests: t2PrimaryReqs.length,
        bothMarkersInSameRequest: t2PrimaryReqs.some(
          (r) =>
            r.allUserTexts.some((t) => t.includes("NEXT_TURN_QUEUE")) &&
            r.allUserTexts.some((t) => t.includes("USER_FOLLOWUP")),
        ),
        bothMarkersInFirstPrimaryRequest:
          Boolean(t2PrimaryReqs[0]) &&
          t2PrimaryReqs[0].allUserTexts.some((t) => t.includes("NEXT_TURN_QUEUE")) &&
          t2PrimaryReqs[0].allUserTexts.some((t) => t.includes("USER_FOLLOWUP")),
        syntheticProviderWireRole: t2QueueWireMsg?.role ?? null,
        latestUserTextsPerPrimaryCall: t2LatestTexts,
        idleBoundariesAdded: t2MsgsAfter.filter((m) => m.type === "idle").length - idleCountABeforeT2,
        cleanIdleBoundaryAfterSettle:
          t2InboxAfter.length === 0 &&
          !(sessionA in t2ActiveAfter) &&
          t2QueueTail?.type === "idle" &&
          t2QueueTail?.outcome === "succeeded",
        deliveredAcrossFollowUp:
          t2AllTexts.some((t) => t.includes("NEXT_TURN_QUEUE")) &&
          t2AllTexts.some((t) => t.includes("USER_FOLLOWUP")),
      },
      instructionEntry: {
        putStatus: instPut.status,
        injectedIntoFirstUserTurn: t2FirstRaw.includes("INST_ENTRY_CTX"),
      },
      steerResumeFalse: {
        httpStatus: steerNextTurn.status,
        stayedIdleNoLlmCall: steerStayedIdle,
        inboxCountWhileDeferred: steerInboxWhileDeferred.length,
        totalProviderRequestsAfterFollowUp: t2SteerReqs.length,
        primaryProviderRequests: t2SteerPrimaryReqs.length,
        bothMarkersInSameRequest:
          t2SteerPrimaryReqs.length === 1 &&
          t2SteerPrimaryReqs[0].allUserTexts.some((t) => t.includes("NEXT_TURN_STEER")) &&
          t2SteerPrimaryReqs[0].allUserTexts.some((t) => t.includes("USER_FOLLOWUP_B")),
        syntheticProviderWireRole: t2SteerWireMsg?.role ?? null,
        latestUserTextsPerPrimaryCall: t2SteerPrimaryReqs.map((r) => r.latestUserText),
        idleBoundariesAdded: t2SteerMsgsAfter.filter((m) => m.type === "idle").length - idleCountBBeforeT2,
        cleanIdleBoundaryAfterSettle:
          t2SteerInboxAfter.length === 0 &&
          !(sessionB in t2SteerActiveAfter) &&
          t2SteerTail?.type === "idle" &&
          t2SteerTail?.outcome === "succeeded",
      },
    };

    // T3: Idempotency (`id` retry on same session vs cross-session 409 Conflict).
    const llmBeforeT3 = mock.requests.length;
    const retrySameSession = await client.req("POST", `/api/session/${sessionA}/synthetic`, {
      id: "msg_01WAKEPROBE00000000000001",
      text: "External event arrived MARKER:EXT_WAKE_A1",
      description: "Agent Wake synthetic event",
      delivery: "queue",
      resume: true,
    });
    await sleep(500);
    const reuseOtherSession = await client.req("POST", `/api/session/${sessionB}/synthetic`, {
      id: "msg_01WAKEPROBE00000000000001",
      text: "Cross-session collision attempt",
      delivery: "queue",
    });
    results.tests.T3_idempotency = {
      sameSessionRetryStatus: retrySameSession.status,
      duplicateLlmCallTriggered: mock.requests.length !== llmBeforeT3,
      crossSessionReuseStatus: reuseOtherSession.status,
    };

    // T4: Pending approval / permission interaction.
    await client.req("POST", `/api/session/${sessionA}/prompt`, {
      text: "Run permission check [ASK_PERMISSION] MARKER:PERM_BASE",
    });
    const pendingPerm = await waitFor(
      async () => {
        const res = await client.req("GET", `/api/session/${sessionA}/permission`);
        const list = res.body?.data ?? [];
        return list.length > 0 ? list[0] : null;
      },
      { timeoutMs: 12_000, label: "pending permission request" },
    );

    const llmDuringPerm = mock.requests.length;
    const queueDuringPerm = await client.req("POST", `/api/session/${sessionA}/synthetic`, {
      id: "msg_01WAKEPROBE00000000000004",
      text: "Event during pending approval MARKER:DURING_PERM_QUEUE",
      description: "Queued during permission",
      delivery: "queue",
      resume: true,
    });
    await sleep(600);
    const inboxDuringPerm = (await client.req("GET", `/api/session/${sessionA}/inbox`)).body?.data ?? [];
    const permStillPending = (await client.req("GET", `/api/session/${sessionA}/permission`)).body?.data ?? [];
    const llmAfterQueueDuringPerm = mock.requests.length;

    // Reject the permission and observe whether queued synthetic item drains after the turn settles.
    const rejectRes = await client.req(
      "POST",
      `/api/session/${sessionA}/permission/${pendingPerm.id}/reply`,
      { decision: "reject" },
    );
    await waitIdle(client, sessionA, 15_000);
    const msgsAfterPerm = (await client.req("GET", `/api/session/${sessionA}/message`)).body?.data ?? [];
    const inboxAfterPerm = (await client.req("GET", `/api/session/${sessionA}/inbox`)).body?.data ?? [];
    // T4b: Pending permission approved (`decision: "once"`) -> verify queued synthetic DOES drain after allow!
    // Clean up any leftover inbox item from T4 reject before T4b.
    for (const item of inboxAfterPerm) {
      await client.req("DELETE", `/api/session/${sessionA}/inbox/${item.id}`);
    }
    await client.req("POST", `/api/session/${sessionA}/prompt`, {
      text: "Run second permission check [ASK_PERMISSION] MARKER:PERM_ALLOW_BASE",
    });
    const pendingPerm2 = await waitFor(
      async () => {
        const res = await client.req("GET", `/api/session/${sessionA}/permission`);
        const list = res.body?.data ?? [];
        return list.length > 0 ? list[0] : null;
      },
      { timeoutMs: 12_000, label: "second pending permission request" },
    );
    await client.req("POST", `/api/session/${sessionA}/synthetic`, {
      id: "msg_01WAKEPROBE0000000000004B",
      text: "Event during pending approval allow MARKER:DURING_PERM_ALLOW",
      description: "Queued during permission (allow)",
      delivery: "queue",
      resume: true,
    });
    const allowRes = await client.req(
      "POST",
      `/api/session/${sessionA}/permission/${pendingPerm2.id}/reply`,
      { decision: "once" },
    );
    await waitIdle(client, sessionA, 15_000);
    const msgsAfterAllow = (await client.req("GET", `/api/session/${sessionA}/message`)).body?.data ?? [];
    const inboxAfterAllow = (await client.req("GET", `/api/session/${sessionA}/inbox`)).body?.data ?? [];
    results.tests.T4_pendingPermission = {
      permissionRequestID: pendingPerm.id,
      permissionAction: pendingPerm.action,
      queueDuringPermStatus: queueDuringPerm.status,
      bypassedPermission: permStillPending.length === 0 || llmAfterQueueDuringPerm !== llmDuringPerm,
      queuedInInboxWhilePending: inboxDuringPerm.some((i) => i.id === "msg_01WAKEPROBE00000000000004"),
      rejectStatus: rejectRes.status,
      drainedAfterReject: msgsAfterPerm.some((m) => String(m.text ?? "").includes("DURING_PERM_QUEUE")),
      inboxRemainingAfterReject: inboxAfterPerm.length,
      allowOnceStatus: allowRes.status,
      drainedAfterAllowOnce: msgsAfterAllow.some((m) => String(m.text ?? "").includes("DURING_PERM_ALLOW")),
      inboxRemainingAfterAllowOnce: inboxAfterAllow.length,
    };

    // T5: Stop / interrupt interaction.
    await client.req("POST", `/api/session/${sessionA}/prompt`, {
      text: "Long running turn [SLOW:8000] MARKER:SLOW_STOP",
    });
    await waitFor(
      async () => sessionA in ((await client.req("GET", "/api/session/active")).body?.data ?? {}),
      { timeoutMs: 10_000, label: "sessionA running" },
    );
    await sleep(300);
    // Enqueue a synthetic message while running, then trigger Stop (interrupt).
    await client.req("POST", `/api/session/${sessionA}/synthetic`, {
      id: "msg_01WAKEPROBE00000000000005",
      text: "Queued before Stop MARKER:BEFORE_STOP",
      delivery: "queue",
      resume: true,
    });
    const stopRes = await client.req("POST", `/api/session/${sessionA}/interrupt`);
    await waitIdle(client, sessionA, 10_000);
    await sleep(600);
    const inboxAfterStop = (await client.req("GET", `/api/session/${sessionA}/inbox`)).body?.data ?? [];
    const msgsAfterStop = (await client.req("GET", `/api/session/${sessionA}/message`)).body?.data ?? [];
    const stopEvents = sseEvents
      .filter((e) => e.sessionID === sessionA && e.type === "session.execution.interrupted")
      .map((e) => e.data?.reason);
    results.tests.T5_stopInterrupt = {
      interruptResponse: stopRes.body,
      interruptReasonsObserved: stopEvents,
      queuedBeforeStopAutoStartedAfterStop: msgsAfterStop.some((m) => String(m.text ?? "").includes("BEFORE_STOP")),
      queuedBeforeStopStillInInbox: inboxAfterStop.some((i) => i.id === "msg_01WAKEPROBE00000000000005"),
    };
    // Clean up pending inbox item if still parked so T6 starts clean.
    for (const item of inboxAfterStop) {
      await client.req("DELETE", `/api/session/${sessionA}/inbox/${item.id}`);
    }

    // T6: Closed-session resume across full background server restart.
    sse.stop();
    await svc1.stop();
    svc1 = null;

    svc2 = await startService(env, stateDir, "restarted");
    const client2 = makeClient(svc2.info.url, svc2.info.password);
    const llmBeforeT6 = mock.requests.length;
    const resumeAfterRestart = await client2.req("POST", `/api/session/${sessionA}/synthetic`, {
      id: "msg_01WAKEPROBE00000000000006",
      text: "Wake after full server restart MARKER:POST_RESTART_A",
      description: "Closed-session resume",
      delivery: "queue",
      resume: true,
    });
    await waitFor(() => mock.requests.length > llmBeforeT6, { label: "T6 post-restart LLM request" });
    await waitIdle(client2, sessionA);
    const t6Llm = mock.requests[llmBeforeT6];
    const sessionsAfterRestart = (await client2.req("GET", "/api/session")).body?.data ?? [];
    results.tests.T6_closedSessionResume = {
      oldServerPid: results.meta.servicePid,
      newServerPid: svc2.info.pid,
      samePid: svc2.info.pid === results.meta.servicePid,
      serviceIdBeforeRestart: results.meta.serviceId,
      serviceIdAfterRestart: svc2.info.id ?? null,
      sameServiceIdAcrossRestart: (svc2.info.id ?? null) === results.meta.serviceId,
      httpStatus: resumeAfterRestart.status,
      llmSawPreRestartHistory: t6Llm?.allUserTexts?.some((t) => t.includes("INIT_A")) ?? false,
      llmSawPostRestartMarker: t6Llm?.latestUserText?.includes("POST_RESTART_A") ?? false,
      totalSessionsCount: sessionsAfterRestart.length,
    };

    // T7: Fork identity change.
    const forkRes = await client2.req("POST", `/api/session/${sessionA}/fork`, {});
    const forkedID = forkRes.body?.data?.id ?? null;
    results.tests.T7_forkIdentity = {
      httpStatus: forkRes.status,
      originalSessionID: sessionA,
      forkedSessionID: forkedID,
      distinctID: Boolean(forkedID && forkedID !== sessionA),
    };

    // T8: Server-plugin RPC lease gating & concurrency (two views, selection change mid-delivery, detach).
    await waitFor(
      async () => {
        const res = await client2.req("GET", "/api/plugin");
        return (res.body?.data ?? []).find((p) => p.id === "wake-probe" && p.state?.status === "active") ?? null;
      },
      { timeoutMs: 10_000, label: "svc2 wake-probe activation" },
    );
    const noLease = await client2.req("POST", "/api/rpc/wake-probe/deliver", {
      input: { sessionID: sessionA, text: "MARKER:NO_LEASE", mode: "gated" },
    });
    const hb1 = await client2.req("POST", "/api/rpc/wake-probe/heartbeat", {
      input: { sessionID: sessionA, view: "view-desktop-1", surface: "desktop-electron", idle: true, hasDraft: false, leave: false },
    });
    const hb2 = await client2.req("POST", "/api/rpc/wake-probe/heartbeat", {
      input: { sessionID: sessionA, view: "view-tui-2", surface: "tui", idle: true, hasDraft: false, leave: false },
    });
    // Start a delayed gated delivery while view-desktop-1 leaves mid-flight.
    const delayedDeliver = client2.req("POST", "/api/rpc/wake-probe/deliver", {
      input: { sessionID: sessionA, text: "MARKER:RACE_LEAVE", mode: "gated", delayMs: 400 },
    });
    await sleep(100);
    await client2.req("POST", "/api/rpc/wake-probe/heartbeat", {
      input: { sessionID: sessionA, view: "view-desktop-1", surface: "desktop-electron", idle: true, hasDraft: false, leave: true },
    });
    const raceResult = await delayedDeliver;
    results.tests.T8_rpcLeaseConcurrency = {
      gatedWithoutLease: noLease.body,
      firstViewClaim: hb1.body,
      secondCompetingViewClaim: hb2.body,
      deliverCancelledWhenSelectionChangedMidFlight: raceResult.body,
    };

    // T9: Pull capability via server-plugin tool (`wake_probe_pull`) — and Location-scoping check!
    const homeStateBeforePull = await client2.req("POST", "/api/rpc/wake-probe/state", { input: {} });
    await client2.req("POST", `/api/session/${sessionA}/prompt`, {
      text: "Check pending wake events [PULL_TOOL] MARKER:PULL_CHECK",
    });
    await waitIdle(client2, sessionA, 15_000);
    const homeStateAfterPull = await client2.req("POST", "/api/rpc/wake-probe/state", { input: {} });
    const msgsAfterPull = (await client2.req("GET", `/api/session/${sessionA}/message`)).body?.data ?? [];
    const pullToolCall = msgsAfterPull
      .filter((m) => m.type === "assistant")
      .flatMap((m) => m.content ?? [])
      .find((c) => c.type === "tool" && c.name === "wake_probe_pull");
    const pullToolText = pullToolCall?.state?.content?.[0]?.text ?? "";
    let pullToolParsed = null;
    try {
      pullToolParsed = pullToolText ? JSON.parse(pullToolText) : null;
    } catch {}
    results.tests.T9_pullTool = {
      toolStatus: pullToolCall?.state?.status ?? null,
      toolOutput: pullToolParsed,
      toolExecuted: pullToolCall?.state?.status === "completed" && (pullToolParsed?.pullReads ?? 0) >= 1,
      homeLocationPullReadsBefore: homeStateBeforePull.body?.output?.pullReads ?? null,
      homeLocationPullReadsAfter: homeStateAfterPull.body?.output?.pullReads ?? null,
      serverPluginIsPerLocationInstance:
        (pullToolParsed?.pullReads ?? 0) >= 1 && (homeStateAfterPull.body?.output?.pullReads ?? 0) === 0,
    };

    console.log(JSON.stringify(results, null, 2));
  } catch (err) {
    console.error("Partial results:", JSON.stringify(results, null, 2));
    if (svc1) console.error("svc1 stderr:", svc1.stderr().slice(-1000));
    if (svc2) console.error("svc2 stderr:", svc2.stderr().slice(-1000));
    throw err;
  } finally {
    sse?.stop();
    if (svc1) await svc1.stop();
    if (svc2) await svc2.stop();
    await mock.close();
    await fsp.rm(scratch, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
