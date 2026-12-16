#!/usr/bin/env node
/**
 * Disposable stdio MCP + MCP Apps probe for Claude Desktop Chat (AW-19 / #10).
 *
 * Zero external dependencies (Node.js >= 20, compatible with Claude Desktop's
 * bundled Node runtime). Speaks both MCP 2026-07-28 (server/discover,
 * per-request _meta, subscriptions/listen) and legacy 2025-11-25 (initialize).
 *
 * stdout is strictly reserved for newline-delimited JSON-RPC 2.0 frames.
 * Diagnostics go to stderr and <stateDir>/transcript.jsonl.
 */

import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import readline from "node:readline";

const SERVER_NAME = "agent-wake-claude-desktop-probe";
const SERVER_VERSION = "0.1.0";
const SUPPORTED_VERSIONS = ["2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26"];
const MCP_APP_MIME = "text/html;profile=mcp-app";
const WIDGET_URI = "ui://agent-wake-probe/widget.html";

const stateDir =
  process.env.AGENT_WAKE_PROBE_DIR ||
  path.join(os.tmpdir(), "agent-wake-claude-desktop-probe");
const instancesDir = path.join(stateDir, "instances");
const inboxPath = path.join(stateDir, "inbox.json");
const lockPath = path.join(stateDir, "inbox.lock");
const transcriptPath = path.join(stateDir, "transcript.jsonl");
const instanceFile = path.join(instancesDir, `${process.pid}.json`);

fs.mkdirSync(instancesDir, { recursive: true, mode: 0o700 });

const startedAt = new Date().toISOString();
const startHr = Date.now();
const controlToken = crypto.randomBytes(24).toString("hex");

let detectedEra = "unknown"; // "2026-07-28" | "legacy" | "unknown"
let negotiatedLegacyVersion = "2025-11-25";
let callSeq = 0;
let widgetSeq = 0;
let logLevel = null;

/** @type {Map<string, { id: string|number, notifications: Record<string, unknown> }>} */
const activeSubscriptions = new Map();
/** @type {Set<string>} */
const legacyResourceSubscriptions = new Set();
/** @type {Map<string, { name: string, marker: string, target: string, addedAt: string }>} */
const dynamicTools = new Map();
/** @type {Array<{ target: string, registeredAt: string, callSeq: number, era: string }>} */
const registeredTargets = [];

function nowIso() {
  return new Date().toISOString();
}

function logEvent(record) {
  const entry = {
    ts: nowIso(),
    pid: process.pid,
    ppid: process.ppid,
    uptimeMs: Date.now() - startHr,
    ...record,
  };
  try {
    fs.appendFileSync(transcriptPath, `${JSON.stringify(entry)}\n`, { mode: 0o600 });
  } catch (err) {
    process.stderr.write(`[probe-server] failed to append transcript: ${err.message}\n`);
  }
}

function sendJsonRpc(message) {
  const line = JSON.stringify(message);
  process.stdout.write(`${line}\n`);
  logEvent({
    direction: "server->client",
    era: detectedEra,
    id: message.id ?? null,
    method: message.method ?? null,
    hasError: Boolean(message.error),
    resultKeys:
      message.result && typeof message.result === "object"
        ? Object.keys(message.result)
        : null,
  });
}

function interestingEnvNames() {
  return Object.keys(process.env)
    .filter((k) => /claude|mcp|conv|chat|session|desktop|wake|electron/i.test(k))
    .sort();
}

function inspectIdentitySignals(meta) {
  const metaKeys = meta && typeof meta === "object" ? Object.keys(meta) : [];
  const suspiciousMetaKeys = metaKeys.filter((k) =>
    /conv|chat|session|thread|workspace|tab/i.test(k)
  );
  return {
    metaKeys,
    suspiciousMetaKeys,
    envNames: interestingEnvNames(),
  };
}

function withInboxLock(fn) {
  const deadline = Date.now() + 3000;
  let fd = null;
  while (fd === null) {
    try {
      fd = fs.openSync(lockPath, "wx", 0o600);
    } catch (err) {
      if (err.code !== "EEXIST" || Date.now() > deadline) {
        throw err;
      }
      // Check for stale lock older than 10s
      try {
        const st = fs.statSync(lockPath);
        if (Date.now() - st.mtimeMs > 10_000) {
          fs.unlinkSync(lockPath);
        }
      } catch {
        // Lock was released concurrently
      }
      const pauseUntil = Date.now() + 10;
      while (Date.now() < pauseUntil) {
        // short synchronous spin for file lock contention
      }
    }
  }
  try {
    return fn();
  } finally {
    try {
      fs.closeSync(fd);
    } catch {
      // ignore
    }
    try {
      fs.unlinkSync(lockPath);
    } catch {
      // ignore
    }
  }
}

function readInboxUnsafe() {
  if (!fs.existsSync(inboxPath)) {
    return { nextId: 1, deliveries: [] };
  }
  try {
    const parsed = JSON.parse(fs.readFileSync(inboxPath, "utf8"));
    if (!parsed || !Array.isArray(parsed.deliveries)) {
      return { nextId: 1, deliveries: [] };
    }
    return parsed;
  } catch {
    return { nextId: 1, deliveries: [] };
  }
}

function writeInboxUnsafe(data) {
  const tmp = `${inboxPath}.${process.pid}.${crypto.randomBytes(4).toString("hex")}.tmp`;
  fs.writeFileSync(tmp, `${JSON.stringify(data, null, 2)}\n`, { mode: 0o600 });
  fs.renameSync(tmp, inboxPath);
}

function getInbox(target, includeAcked = false) {
  return withInboxLock(() => {
    const db = readInboxUnsafe();
    return db.deliveries.filter(
      (d) => d.target === target && (includeAcked || !d.ackedAt)
    );
  });
}

function ackInbox(target, ids) {
  const idSet = new Set(ids.map((v) => String(v)));
  return withInboxLock(() => {
    const db = readInboxUnsafe();
    const acked = [];
    const ts = nowIso();
    for (const d of db.deliveries) {
      if (d.target === target && idSet.has(String(d.id))) {
        if (!d.ackedAt) {
          d.ackedAt = ts;
        }
        acked.push(d.id);
      }
    }
    writeInboxUnsafe(db);
    return acked;
  });
}

function isModernRequest(req) {
  const ver = req?.params?._meta?.["io.modelcontextprotocol/protocolVersion"];
  return ver === "2026-07-28";
}

function wrapResult(req, payload) {
  if (isModernRequest(req) || detectedEra === "2026-07-28") {
    return { resultType: "complete", ...payload };
  }
  return payload;
}

function buildToolList() {
  const base = [
    {
      name: "probe_register",
      title: "Register synthetic conversation label",
      description:
        "Records caller metadata, protocol version, process PID, and any identity fields visible to this local MCP probe.",
      inputSchema: {
        type: "object",
        properties: {
          target: {
            type: "string",
            description: "Synthetic label for this conversation (e.g. chat-A or chat-B).",
          },
        },
        required: ["target"],
      },
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
      },
    },
    {
      name: "probe_inbox",
      title: "Read synthetic wake inbox",
      description:
        "Reads pending synthetic events for a named target without acknowledging them.",
      inputSchema: {
        type: "object",
        properties: {
          target: {
            type: "string",
            description: "Named inbox target (e.g. chat-A).",
          },
          include_acked: {
            type: "boolean",
            description: "Include already acknowledged deliveries.",
          },
        },
        required: ["target"],
      },
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
      },
    },
    {
      name: "probe_ack",
      title: "Acknowledge synthetic wake deliveries",
      description:
        "Explicitly acknowledges synthetic delivery IDs for a named target. Idempotent.",
      inputSchema: {
        type: "object",
        properties: {
          target: {
            type: "string",
            description: "Named inbox target (e.g. chat-A).",
          },
          ids: {
            type: "array",
            items: { type: "string" },
            description: "Delivery IDs to acknowledge.",
          },
        },
        required: ["target", "ids"],
      },
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
      },
    },
    {
      name: "probe_open_widget",
      title: "Open MCP App wake probe widget",
      description:
        "Renders an inline MCP App widget (io.modelcontextprotocol/ui) to test hostContext, background polling across tab switches, ui/update-model-context, and ui/message.",
      inputSchema: {
        type: "object",
        properties: {
          target: {
            type: "string",
            description: "Named inbox target to watch inside the widget (e.g. chat-A).",
          },
        },
        required: ["target"],
      },
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
      },
      _meta: {
        ui: {
          resourceUri: WIDGET_URI,
          visibility: ["model", "app"],
        },
      },
    },
    {
      name: "probe_widget_poll",
      title: "App-only widget poll",
      description:
        "Called by the MCP App widget to check synthetic inbox state and record iframe visibility/liveness.",
      inputSchema: {
        type: "object",
        properties: {
          target: { type: "string" },
          widgetInstanceId: { type: "string" },
          visibilityState: { type: "string" },
        },
        required: ["target"],
      },
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
      },
      _meta: {
        ui: {
          resourceUri: WIDGET_URI,
          visibility: ["app"],
        },
      },
    },
    {
      name: "probe_widget_report",
      title: "App-only widget telemetry",
      description:
        "Called by the MCP App widget to record hostInfo, hostContext, ui/update-model-context, and ui/message outcomes in the probe transcript.",
      inputSchema: {
        type: "object",
        properties: {
          event: { type: "string" },
          detail: { type: "object" },
        },
        required: ["event"],
      },
      annotations: {
        readOnlyHint: false,
        destructiveHint: false,
      },
      _meta: {
        ui: {
          resourceUri: WIDGET_URI,
          visibility: ["app"],
        },
      },
    },
  ];

  for (const dyn of dynamicTools.values()) {
    base.push({
      name: dyn.name,
      title: `Dynamic probe tool (${dyn.marker})`,
      description: `Added dynamically after tools/list_changed for target ${dyn.target} marker ${dyn.marker}.`,
      inputSchema: {
        type: "object",
        properties: {},
      },
      annotations: {
        readOnlyHint: true,
        destructiveHint: false,
      },
    });
  }

  return base;
}

function buildResourceList() {
  const resources = [
    {
      uri: WIDGET_URI,
      name: "Agent Wake MCP App Probe Widget",
      description: "Inline MCP App view for testing Claude Desktop Chat UI lifecycle.",
      mimeType: MCP_APP_MIME,
    },
  ];
  const seenTargets = new Set(["chat-A", "chat-B"]);
  for (const reg of registeredTargets) {
    seenTargets.add(reg.target);
  }
  for (const target of seenTargets) {
    resources.push({
      uri: `wake://inbox/${target}`,
      name: `Synthetic inbox (${target})`,
      description: `Pending synthetic Agent Wake deliveries for ${target}.`,
      mimeType: "application/json",
    });
  }
  return resources;
}

function buildWidgetHtml() {
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Agent Wake Probe Widget</title>
<style>
  body { font-family: system-ui, -apple-system, sans-serif; margin: 12px; font-size: 13px; color: #1f2937; background: #f9fafb; }
  .card { background: #fff; border: 1px solid #d1d5db; border-radius: 8px; padding: 12px; }
  .row { display: flex; gap: 8px; flex-wrap: wrap; margin: 8px 0; }
  button { padding: 6px 10px; border: 1px solid #9ca3af; border-radius: 6px; background: #fff; cursor: pointer; font-size: 12px; }
  button:hover { background: #f3f4f6; }
  pre { background: #111827; color: #e5e7eb; padding: 8px; border-radius: 6px; overflow: auto; max-height: 200px; font-size: 11px; }
  .meta { color: #4b5563; font-size: 11px; }
</style>
</head>
<body>
<div class="card">
  <strong>Agent Wake — Claude Desktop Chat MCP App Probe</strong>
  <div id="meta" class="meta">Initializing MCP App handshake (2026-01-26)...</div>
  <div class="row">
    <button id="btn-poll">Poll Inbox Now</button>
    <button id="btn-toggle-poll">Stop Auto-Poll (3s)</button>
    <button id="btn-ctx">Send ui/update-model-context</button>
    <button id="btn-msg">Send ui/message (Manual)</button>
    <button id="btn-timer">Arm 5s Delayed ui/message</button>
  </div>
  <pre id="log"></pre>
</div>
<script>
(() => {
  const logEl = document.getElementById("log");
  const metaEl = document.getElementById("meta");
  const pending = new Map();
  let rpcId = 1;
  let target = "chat-A";
  let latestMarker = "NONE";
  let instanceId = "widget-" + Math.random().toString(36).slice(2, 10);
  let autoPoll = true;
  let pollTimer = null;

  function appendLog(msg) {
    const line = "[" + new Date().toISOString() + "] " + msg;
    logEl.textContent = (line + "\\n" + logEl.textContent).slice(0, 6000);
  }

  function rpcRequest(method, params) {
    const id = rpcId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(new Error("RPC timeout after 60s for " + method));
      }, 60000);
      pending.set(id, { resolve, reject, timer });
      window.parent.postMessage({ jsonrpc: "2.0", id, method, params }, "*");
    });
  }

  function rpcNotify(method, params) {
    const msg = params === undefined ? { jsonrpc: "2.0", method } : { jsonrpc: "2.0", method, params };
    window.parent.postMessage(msg, "*");
  }

  window.addEventListener("message", (event) => {
    const data = event.data;
    if (!data || data.jsonrpc !== "2.0") return;
    if (data.id !== undefined && pending.has(data.id)) {
      const entry = pending.get(data.id);
      pending.delete(data.id);
      clearTimeout(entry.timer);
      if (data.error) entry.reject(data.error);
      else entry.resolve(data.result);
      return;
    }
    if (data.method === "ui/notifications/tool-result") {
      const sc = data.params && data.params.structuredContent;
      if (sc && sc.target) target = sc.target;
      appendLog("tool-result target=" + target + " seq=" + (sc && sc.seq));
    }
  });

  async function report(event, detail) {
    try {
      await rpcRequest("tools/call", {
        name: "probe_widget_report",
        arguments: { event, detail: { instanceId, target, visibilityState: document.visibilityState, ...detail } }
      });
    } catch (err) {
      appendLog("report failed (" + event + "): " + JSON.stringify(err));
    }
  }

  async function pollOnce() {
    try {
      const res = await rpcRequest("tools/call", {
        name: "probe_widget_poll",
        arguments: { target, widgetInstanceId: instanceId, visibilityState: document.visibilityState }
      });
      const sc = res && res.structuredContent;
      const count = sc ? sc.unreadCount : "?";
      if (sc && sc.latestMarker) latestMarker = sc.latestMarker;
      appendLog("poll target=" + target + " unread=" + count + " latest=" + latestMarker + " vis=" + document.visibilityState);
    } catch (err) {
      appendLog("poll error: " + JSON.stringify(err));
    }
  }

  async function sendContext() {
    const text = "Agent Wake probe model context update for " + target + ": latest marker=" + latestMarker + " at " + new Date().toISOString();
    const t0 = Date.now();
    try {
      const res = await rpcRequest("ui/update-model-context", {
        content: [{ type: "text", text }]
      });
      appendLog("ui/update-model-context ok: " + JSON.stringify(res));
      await report("ui_update_model_context", { ok: true, durationMs: Date.now() - t0, marker: latestMarker, result: res });
    } catch (err) {
      appendLog("ui/update-model-context error: " + JSON.stringify(err));
      await report("ui_update_model_context", { ok: false, durationMs: Date.now() - t0, marker: latestMarker, error: String(err && err.message || JSON.stringify(err)) });
    }
  }

  async function sendUiMessage(triggerKind) {
    const text = "Agent Wake probe (" + triggerKind + ") for " + target + ": synthetic marker " + latestMarker + ". Call probe_inbox for " + target + ".";
    const t0 = Date.now();
    try {
      const res = await rpcRequest("ui/message", {
        role: "user",
        content: [{ type: "text", text }]
      });
      appendLog("ui/message (" + triggerKind + ") resolved: " + JSON.stringify(res));
      await report("ui_message", { triggerKind, ok: true, durationMs: Date.now() - t0, marker: latestMarker, result: res });
    } catch (err) {
      appendLog("ui/message (" + triggerKind + ") error: " + JSON.stringify(err));
      await report("ui_message", { triggerKind, ok: false, durationMs: Date.now() - t0, marker: latestMarker, error: String(err && err.message || JSON.stringify(err)) });
    }
  }

  document.getElementById("btn-poll").addEventListener("click", pollOnce);
  document.getElementById("btn-toggle-poll").addEventListener("click", (e) => {
    autoPoll = !autoPoll;
    e.target.textContent = autoPoll ? "Stop Auto-Poll (3s)" : "Start Auto-Poll (3s)";
    appendLog("autoPoll=" + autoPoll);
  });
  document.getElementById("btn-ctx").addEventListener("click", sendContext);
  document.getElementById("btn-msg").addEventListener("click", () => sendUiMessage("manual-click"));
  document.getElementById("btn-timer").addEventListener("click", () => {
    appendLog("armed 5s delayed ui/message (switch chat or type a draft now)");
    setTimeout(() => sendUiMessage("delayed-timer-5s"), 5000);
  });

  document.addEventListener("visibilitychange", () => {
    appendLog("visibilitychange -> " + document.visibilityState);
    report("visibilitychange", { visibilityState: document.visibilityState });
  });

  (async () => {
    try {
      const init = await rpcRequest("ui/initialize", {
        protocolVersion: "2026-01-26",
        appInfo: { name: "agent-wake-probe-widget", version: "0.1.0" },
        appCapabilities: { availableDisplayModes: ["inline"] }
      });
      rpcNotify("ui/notifications/initialized");
      const hc = (init && init.hostContext) || {};
      const hcKeys = Object.keys(hc);
      const idLikeKeys = hcKeys.filter((k) => /conv|chat|session|thread/i.test(k));
      metaEl.textContent =
        "Host: " + JSON.stringify(init && init.hostInfo) +
        " | hostContext keys: " + hcKeys.join(", ") +
        " | id-like keys: " + (idLikeKeys.length ? idLikeKeys.join(", ") : "NONE");
      appendLog("ui/initialize complete");
      await report("ui_initialize", {
        hostInfo: init && init.hostInfo,
        hostCapabilities: init && init.hostCapabilities,
        hostContextKeys: hcKeys,
        idLikeKeys,
        displayMode: hc.displayMode || null,
        platform: hc.platform || null,
        toolInfoId: hc.toolInfo && hc.toolInfo.id !== undefined ? hc.toolInfo.id : null
      });
      pollTimer = setInterval(() => {
        if (autoPoll) pollOnce();
      }, 3000);
      pollOnce();
    } catch (err) {
      metaEl.textContent = "ui/initialize failed: " + JSON.stringify(err);
      appendLog("ui/initialize failed: " + JSON.stringify(err));
    }
  })();
})();
</script>
</body>
</html>`;
}

function handleToolCall(req) {
  callSeq += 1;
  const { name, arguments: args = {}, _meta } = req.params || {};
  const signals = inspectIdentitySignals(_meta);
  logEvent({
    event: "tools/call",
    callSeq,
    tool: name,
    args,
    ...signals,
    clientInfo: _meta?.["io.modelcontextprotocol/clientInfo"] ?? null,
    clientCapabilities: _meta?.["io.modelcontextprotocol/clientCapabilities"] ?? null,
  });

  if (name === "probe_register") {
    const target = String(args.target || "unnamed");
    registeredTargets.push({
      target,
      registeredAt: nowIso(),
      callSeq,
      era: detectedEra,
    });
    const clientCapabilities = _meta?.["io.modelcontextprotocol/clientCapabilities"] ?? null;
    const declaredExtensions =
      clientCapabilities &&
      typeof clientCapabilities === "object" &&
      clientCapabilities.extensions &&
      typeof clientCapabilities.extensions === "object"
        ? Object.keys(clientCapabilities.extensions).sort()
        : [];
    const payload = {
      pid: process.pid,
      ppid: process.ppid,
      startedAt,
      callSeq,
      target,
      era: detectedEra,
      declaredExtensions,
      ambientProcessBinding: false,
      verifiedSessionIdentity: false,
      registeredCountOnThisPid: registeredTargets.length,
      registeredTargetsOnThisPid: registeredTargets.map((r) => r.target),
      identitySignals: signals,
      note:
        signals.suspiciousMetaKeys.length === 0
          ? "No conversation/chat/session identifier observed in _meta. Target is a caller-supplied named inbox label only; no ambient process binding exists."
          : `Observed candidate identity keys in _meta: ${signals.suspiciousMetaKeys.join(", ")}. Still verify host provenance; no ambient process binding is assumed.`,
    };
    return wrapResult(req, {
      content: [{ type: "text", text: JSON.stringify(payload, null, 2) }],
      structuredContent: payload,
    });
  }

  if (name === "probe_inbox") {
    const target = String(args.target || "");
    const includeAcked = Boolean(args.include_acked);
    const deliveries = getInbox(target, includeAcked);
    const payload = {
      target,
      pid: process.pid,
      includeAcked,
      count: deliveries.length,
      deliveries,
      ackedImplicitly: false,
    };
    return wrapResult(req, {
      content: [{ type: "text", text: JSON.stringify(payload, null, 2) }],
      structuredContent: payload,
    });
  }

  if (name === "probe_ack") {
    const target = String(args.target || "");
    const ids = Array.isArray(args.ids) ? args.ids : [];
    const ackedIds = ackInbox(target, ids);
    const payload = {
      target,
      pid: process.pid,
      ackedIds,
      verifiedSessionIdentity: false,
      note: "ACK records that a caller passed this named target and delivery IDs; it does not prove the call originated from conversation A.",
    };
    return wrapResult(req, {
      content: [{ type: "text", text: JSON.stringify(payload, null, 2) }],
      structuredContent: payload,
    });
  }

  if (name === "probe_open_widget") {
    widgetSeq += 1;
    const target = String(args.target || "chat-A");
    const deliveries = getInbox(target, false);
    const payload = {
      target,
      pid: process.pid,
      createdAt: Date.now(),
      seq: widgetSeq,
      unreadCount: deliveries.length,
      latestMarker: deliveries.length ? deliveries[deliveries.length - 1].marker : null,
    };
    return wrapResult(req, {
      content: [
        {
          type: "text",
          text: `Opened Agent Wake MCP App probe widget for target "${target}" (pid=${process.pid}, seq=${widgetSeq}, unread=${deliveries.length}).`,
        },
      ],
      structuredContent: payload,
    });
  }

  if (name === "probe_widget_poll") {
    const target = String(args.target || "chat-A");
    const deliveries = getInbox(target, false);
    const payload = {
      target,
      pid: process.pid,
      unreadCount: deliveries.length,
      latestMarker: deliveries.length ? deliveries[deliveries.length - 1].marker : null,
      polledAt: nowIso(),
    };
    return wrapResult(req, {
      content: [{ type: "text", text: JSON.stringify(payload) }],
      structuredContent: payload,
    });
  }

  if (name === "probe_widget_report") {
    logEvent({
      event: "widget_report",
      widgetEvent: String(args.event || "unknown"),
      detail: args.detail || {},
    });
    return wrapResult(req, {
      content: [{ type: "text", text: JSON.stringify({ recorded: true }) }],
      structuredContent: { recorded: true },
    });
  }

  if (dynamicTools.has(name)) {
    const dyn = dynamicTools.get(name);
    const payload = {
      dynamicToolInvoked: true,
      ...dyn,
      pid: process.pid,
    };
    return wrapResult(req, {
      content: [{ type: "text", text: JSON.stringify(payload, null, 2) }],
      structuredContent: payload,
    });
  }

  return null;
}

function emitNotifications({ target, marker, methods }) {
  const requested =
    methods === "all"
      ? ["message", "resource_updated", "resource_list", "tool_list", "channel"]
      : methods;
  const emitted = [];
  const uri = `wake://inbox/${target}`;

  if (requested.includes("message")) {
    sendJsonRpc({
      jsonrpc: "2.0",
      method: "notifications/message",
      params: {
        level: "notice",
        logger: SERVER_NAME,
        data: {
          target,
          marker,
          kind: "synthetic-wake-probe",
          ts: nowIso(),
        },
      },
    });
    emitted.push("notifications/message");
  }

  if (requested.includes("resource_updated")) {
    let sentViaSub = false;
    for (const [subKey, sub] of activeSubscriptions.entries()) {
      const uris = sub.notifications?.resourceSubscriptions;
      if (Array.isArray(uris) && uris.includes(uri)) {
        sendJsonRpc({
          jsonrpc: "2.0",
          method: "notifications/resources/updated",
          params: {
            _meta: { "io.modelcontextprotocol/subscriptionId": sub.id },
            uri,
          },
        });
        emitted.push(`notifications/resources/updated(sub=${subKey})`);
        sentViaSub = true;
      }
    }
    if (!sentViaSub) {
      sendJsonRpc({
        jsonrpc: "2.0",
        method: "notifications/resources/updated",
        params: { uri },
      });
      emitted.push("notifications/resources/updated(unscoped)");
    }
  }

  if (requested.includes("resource_list")) {
    let sentViaSub = false;
    for (const [subKey, sub] of activeSubscriptions.entries()) {
      if (sub.notifications?.resourcesListChanged) {
        sendJsonRpc({
          jsonrpc: "2.0",
          method: "notifications/resources/list_changed",
          params: {
            _meta: { "io.modelcontextprotocol/subscriptionId": sub.id },
          },
        });
        emitted.push(`notifications/resources/list_changed(sub=${subKey})`);
        sentViaSub = true;
      }
    }
    if (!sentViaSub) {
      sendJsonRpc({
        jsonrpc: "2.0",
        method: "notifications/resources/list_changed",
      });
      emitted.push("notifications/resources/list_changed(unscoped)");
    }
  }

  if (requested.includes("tool_list")) {
    const safeMarker = String(marker).replace(/[^A-Za-z0-9_]/g, "_").slice(0, 40);
    const toolName = `probe_dynamic_${safeMarker}`;
    dynamicTools.set(toolName, {
      name: toolName,
      marker,
      target,
      addedAt: nowIso(),
    });
    let sentViaSub = false;
    for (const [subKey, sub] of activeSubscriptions.entries()) {
      if (sub.notifications?.toolsListChanged) {
        sendJsonRpc({
          jsonrpc: "2.0",
          method: "notifications/tools/list_changed",
          params: {
            _meta: { "io.modelcontextprotocol/subscriptionId": sub.id },
          },
        });
        emitted.push(`notifications/tools/list_changed(sub=${subKey},tool=${toolName})`);
        sentViaSub = true;
      }
    }
    if (!sentViaSub) {
      sendJsonRpc({
        jsonrpc: "2.0",
        method: "notifications/tools/list_changed",
      });
      emitted.push(`notifications/tools/list_changed(unscoped,tool=${toolName})`);
    }
  }

  if (requested.includes("channel")) {
    sendJsonRpc({
      jsonrpc: "2.0",
      method: "notifications/claude/channel",
      params: {
        content: `Synthetic Agent Wake channel probe for ${target}: marker=${marker}`,
        meta: {
          target: String(target).replace(/[^A-Za-z0-9_]/g, "_"),
          marker: String(marker).replace(/[^A-Za-z0-9_]/g, "_"),
        },
      },
    });
    emitted.push("notifications/claude/channel");
  }

  logEvent({ event: "sideband_notify", target, marker, emitted });
  return emitted;
}

function handleRequest(req) {
  const { id, method, params = {} } = req;

  logEvent({
    direction: "client->server",
    id: id ?? null,
    method: method ?? null,
    meta: params?._meta ?? null,
  });

  if (method === "server/discover") {
    detectedEra = "2026-07-28";
    sendJsonRpc({
      jsonrpc: "2.0",
      id,
      result: {
        resultType: "complete",
        supportedVersions: ["2026-07-28", "2025-11-25"],
        capabilities: {
          tools: { listChanged: true },
          resources: { listChanged: true, subscribe: true },
          logging: {},
          extensions: {
            "io.modelcontextprotocol/ui": {
              mimeTypes: [MCP_APP_MIME],
            },
            "io.modelcontextprotocol/tasks": {},
            "io.modelcontextprotocol/events": {},
          },
        },
        _meta: {
          "io.modelcontextprotocol/serverInfo": {
            name: SERVER_NAME,
            version: SERVER_VERSION,
          },
        },
        instructions:
          "Disposable Agent Wake research probe for Claude Desktop Chat. Use probe_register, probe_inbox, probe_ack, and probe_open_widget.",
      },
    });
    return;
  }

  if (method === "initialize") {
    detectedEra = "legacy";
    const reqVersion = params.protocolVersion;
    negotiatedLegacyVersion = SUPPORTED_VERSIONS.includes(reqVersion)
      ? reqVersion
      : "2025-11-25";
    logEvent({
      event: "legacy_initialize",
      requestedProtocolVersion: reqVersion ?? null,
      negotiatedProtocolVersion: negotiatedLegacyVersion,
      clientInfo: params.clientInfo ?? null,
      clientCapabilities: params.capabilities ?? null,
      envNames: interestingEnvNames(),
    });
    sendJsonRpc({
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion: negotiatedLegacyVersion,
        capabilities: {
          tools: { listChanged: true },
          resources: { listChanged: true, subscribe: true },
          logging: {},
          experimental: {
            "claude/channel": {},
          },
        },
        serverInfo: {
          name: SERVER_NAME,
          version: SERVER_VERSION,
        },
        instructions:
          "Disposable Agent Wake research probe for Claude Desktop Chat. Use probe_register, probe_inbox, probe_ack, and probe_open_widget.",
      },
    });
    return;
  }

  if (method === "notifications/initialized") {
    return;
  }

  if (method === "notifications/cancelled") {
    const cancelledId = params.requestId;
    const key = String(cancelledId);
    if (activeSubscriptions.has(key)) {
      activeSubscriptions.delete(key);
      logEvent({ event: "subscription_cancelled", subscriptionId: cancelledId });
    }
    return;
  }

  if (method === "subscriptions/listen") {
    detectedEra = "2026-07-28";
    const notifications = params.notifications || {};
    const accepted = {};
    if (notifications.toolsListChanged) accepted.toolsListChanged = true;
    if (notifications.resourcesListChanged) accepted.resourcesListChanged = true;
    if (Array.isArray(notifications.resourceSubscriptions)) {
      accepted.resourceSubscriptions = [...notifications.resourceSubscriptions];
    }
    activeSubscriptions.set(String(id), { id, notifications: accepted });
    logEvent({ event: "subscription_opened", subscriptionId: id, accepted });
    sendJsonRpc({
      jsonrpc: "2.0",
      method: "notifications/subscriptions/acknowledged",
      params: {
        _meta: { "io.modelcontextprotocol/subscriptionId": id },
        notifications: accepted,
      },
    });
    return;
  }

  if (method === "ping") {
    sendJsonRpc({ jsonrpc: "2.0", id, result: wrapResult(req, {}) });
    return;
  }

  if (method === "logging/setLevel") {
    logLevel = params.level || "info";
    sendJsonRpc({ jsonrpc: "2.0", id, result: wrapResult(req, {}) });
    return;
  }

  if (method === "tools/list") {
    sendJsonRpc({
      jsonrpc: "2.0",
      id,
      result: wrapResult(req, { tools: buildToolList() }),
    });
    return;
  }

  if (method === "tools/call") {
    const result = handleToolCall(req);
    if (result === null) {
      sendJsonRpc({
        jsonrpc: "2.0",
        id,
        error: { code: -32602, message: `Unknown tool: ${params.name}` },
      });
    } else {
      sendJsonRpc({ jsonrpc: "2.0", id, result });
    }
    return;
  }

  if (method === "resources/list") {
    sendJsonRpc({
      jsonrpc: "2.0",
      id,
      result: wrapResult(req, { resources: buildResourceList() }),
    });
    return;
  }

  if (method === "resources/templates/list") {
    sendJsonRpc({
      jsonrpc: "2.0",
      id,
      result: wrapResult(req, { resourceTemplates: [] }),
    });
    return;
  }

  if (method === "resources/read") {
    const uri = String(params.uri || "");
    if (uri === WIDGET_URI) {
      sendJsonRpc({
        jsonrpc: "2.0",
        id,
        result: wrapResult(req, {
          contents: [
            {
              uri: WIDGET_URI,
              mimeType: MCP_APP_MIME,
              text: buildWidgetHtml(),
            },
          ],
        }),
      });
      return;
    }
    if (uri.startsWith("wake://inbox/")) {
      const target = uri.slice("wake://inbox/".length);
      const deliveries = getInbox(target, false);
      sendJsonRpc({
        jsonrpc: "2.0",
        id,
        result: wrapResult(req, {
          contents: [
            {
              uri,
              mimeType: "application/json",
              text: JSON.stringify({ target, deliveries }, null, 2),
            },
          ],
        }),
      });
      return;
    }
    sendJsonRpc({
      jsonrpc: "2.0",
      id,
      error: { code: -32002, message: `Resource not found: ${uri}` },
    });
    return;
  }

  if (method === "resources/subscribe") {
    if (params.uri) legacyResourceSubscriptions.add(String(params.uri));
    logEvent({ event: "legacy_resources_subscribe", uri: params.uri ?? null });
    sendJsonRpc({ jsonrpc: "2.0", id, result: wrapResult(req, {}) });
    return;
  }

  if (method === "resources/unsubscribe") {
    if (params.uri) legacyResourceSubscriptions.delete(String(params.uri));
    sendJsonRpc({ jsonrpc: "2.0", id, result: wrapResult(req, {}) });
    return;
  }

  if (method === "prompts/list") {
    sendJsonRpc({
      jsonrpc: "2.0",
      id,
      result: wrapResult(req, { prompts: [] }),
    });
    return;
  }

  if (id !== undefined) {
    sendJsonRpc({
      jsonrpc: "2.0",
      id,
      error: { code: -32601, message: `Method not found: ${method}` },
    });
  }
}

const controlServer = http.createServer((req, res) => {
  const auth = req.headers.authorization || "";
  if (auth !== `Bearer ${controlToken}`) {
    res.writeHead(403, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "forbidden" }));
    return;
  }

  if (req.method === "GET" && req.url === "/status") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        pid: process.pid,
        ppid: process.ppid,
        startedAt,
        detectedEra,
        negotiatedLegacyVersion,
        callSeq,
        logLevel,
        activeSubscriptions: [...activeSubscriptions.values()],
        legacyResourceSubscriptions: [...legacyResourceSubscriptions],
        registeredTargets,
        dynamicTools: [...dynamicTools.keys()],
      })
    );
    return;
  }

  if (req.method === "POST" && req.url === "/notify") {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => {
      try {
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
        const emitted = emitNotifications({
          target: String(body.target || "chat-A"),
          marker: String(body.marker || "SYNTHETIC-MARKER"),
          methods: body.methods || "all",
        });
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ pid: process.pid, emitted }));
      } catch (err) {
        res.writeHead(400, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: err.message }));
      }
    });
    return;
  }

  res.writeHead(404, { "content-type": "application/json" });
  res.end(JSON.stringify({ error: "not_found" }));
});

function cleanup() {
  try {
    fs.unlinkSync(instanceFile);
  } catch {
    // ignore
  }
  try {
    controlServer.close();
  } catch {
    // ignore
  }
}

controlServer.listen(0, "127.0.0.1", () => {
  const addr = controlServer.address();
  const port = typeof addr === "object" && addr ? addr.port : 0;
  fs.writeFileSync(
    instanceFile,
    `${JSON.stringify(
      {
        pid: process.pid,
        ppid: process.ppid,
        startedAt,
        host: "127.0.0.1",
        port,
        token: controlToken,
        stateDir,
      },
      null,
      2
    )}\n`,
    { mode: 0o600 }
  );
  logEvent({ event: "server_started", controlPort: port, envNames: interestingEnvNames() });
});

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let parsed;
  try {
    parsed = JSON.parse(trimmed);
  } catch (err) {
    logEvent({ event: "parse_error", message: err.message });
    return;
  }
  handleRequest(parsed);
});

rl.on("close", () => {
  logEvent({ event: "stdin_eof" });
  cleanup();
  process.exit(0);
});

process.on("SIGINT", () => {
  logEvent({ event: "signal", signal: "SIGINT" });
  cleanup();
  process.exit(0);
});

process.on("SIGTERM", () => {
  logEvent({ event: "signal", signal: "SIGTERM" });
  cleanup();
  process.exit(0);
});
