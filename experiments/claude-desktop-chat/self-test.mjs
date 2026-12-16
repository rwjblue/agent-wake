#!/usr/bin/env node
/**
 * Offline protocol & broadcast negative-control self-test for the Claude
 * Desktop Chat MCP probe.
 *
 * Runs completely locally with zero network calls and no Claude Desktop GUI.
 * IMPORTANT: This harness supplies synthetic caller labels ("chat-A", "chat-B")
 * directly; it verifies named-inbox pull/ACK and broadcast notification wire
 * behavior, NOT delivery to a host-verified conversation.
 *
 * Verifies:
 *   1. MCP 2025-11-25 legacy handshake + named-inbox pull without implicit ACK + explicit ACK + idempotency
 *   2. Absence of ambient process binding and absence of session-A proof on ACK
 *   3. Broadcast negative control: multi-process fan-out without --pid, --pid filtering, no-recipient (0 live PIDs), and per-method individual notifications
 *   4. MCP 2026-07-28 modern handshake (server/discover + subscriptions/listen + correlated notifications + cancellation)
 *   5. MCP App widget resource (text/html;profile=mcp-app), app-only tool visibility, clean EOF shutdown, and stdout protocol hygiene
 */

import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import readline from "node:readline";
import test from "node:test";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const serverScript = path.join(__dirname, "probe-server.mjs");
const triggerScript = path.join(__dirname, "trigger.mjs");

function makeTempDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), "aw-claude-desktop-probe-test-"));
}

function spawnProbe(stateDir) {
  const child = spawn(process.execPath, [serverScript], {
    env: { ...process.env, AGENT_WAKE_PROBE_DIR: stateDir },
    stdio: ["pipe", "pipe", "pipe"],
  });

  const frames = [];
  const waiters = [];
  const stderrChunks = [];

  child.stderr.on("data", (chunk) => stderrChunks.push(chunk.toString("utf8")));

  const rl = readline.createInterface({ input: child.stdout, crlfDelay: Infinity });
  rl.on("line", (line) => {
    // Strictly assert every stdout line is valid JSON-RPC 2.0 (stdout hygiene)
    const parsed = JSON.parse(line);
    assert.equal(parsed.jsonrpc, "2.0", `non-JSON-RPC frame on stdout: ${line}`);
    frames.push(parsed);
    for (let i = waiters.length - 1; i >= 0; i--) {
      if (waiters[i].pred(parsed)) {
        const w = waiters.splice(i, 1)[0];
        clearTimeout(w.timer);
        w.resolve(parsed);
      }
    }
  });

  function waitFor(pred, label = "frame", timeoutMs = 4000) {
    const existing = frames.find(pred);
    if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(`Timed out waiting for ${label}; saw ${frames.length} frames`));
      }, timeoutMs);
      waiters.push({ pred, resolve, timer });
    });
  }

  function send(msg) {
    child.stdin.write(`${JSON.stringify(msg)}\n`);
  }

  async function waitForControlReady() {
    const instDir = path.join(stateDir, "instances");
    const deadline = Date.now() + 3000;
    while (Date.now() < deadline) {
      if (fs.existsSync(path.join(instDir, `${child.pid}.json`))) return;
      await new Promise((r) => setTimeout(r, 25));
    }
    throw new Error("Control instance file did not appear in time");
  }

  async function close() {
    child.stdin.end();
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("Server did not exit on EOF")), 3000);
      child.once("exit", (code) => {
        clearTimeout(timer);
        assert.equal(code, 0, `expected exit 0, got ${code}; stderr=${stderrChunks.join("")}`);
        resolve();
      });
    });
  }

  return { child, frames, send, waitFor, waitForControlReady, close };
}

function runTrigger(stateDir, args) {
  const out = execFileSync(process.execPath, [triggerScript, ...args, "--dir", stateDir], {
    encoding: "utf8",
  });
  return JSON.parse(out);
}

test("MCP 2025-11-25 named-inbox pull/ACK, no ambient process binding, and per-method broadcast notifications", async () => {
  const dir = makeTempDir();
  try {
    // Publish before the MCP server starts (durable across closed session)
    const pub1 = runTrigger(dir, ["publish", "--target", "chat-A", "--marker", "WAKE-001"]);
    assert.equal(pub1.duplicate, false);
    assert.equal(pub1.delivery.id, "evt-1");

    // Duplicate publish with same default idempotency key does not duplicate
    const pubDup = runTrigger(dir, ["publish", "--target", "chat-A", "--marker", "WAKE-001"]);
    assert.equal(pubDup.duplicate, true);
    assert.equal(pubDup.delivery.id, "evt-1");

    const probe = spawnProbe(dir);
    await probe.waitForControlReady();

    probe.send({
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: "2025-11-25",
        clientInfo: { name: "synthetic-test-client", version: "0.0.1" },
        capabilities: {},
      },
    });
    const initRes = await probe.waitFor((f) => f.id === 1, "initialize");
    assert.equal(initRes.result.protocolVersion, "2025-11-25");
    assert.equal(initRes.result.capabilities.tools.listChanged, true);
    probe.send({ jsonrpc: "2.0", method: "notifications/initialized" });

    // Register two distinct logical conversations over the same stdio PID
    probe.send({
      jsonrpc: "2.0",
      id: 2,
      method: "tools/call",
      params: { name: "probe_register", arguments: { target: "chat-A" } },
    });
    const regA = await probe.waitFor((f) => f.id === 2, "register A");
    probe.send({
      jsonrpc: "2.0",
      id: 3,
      method: "tools/call",
      params: { name: "probe_register", arguments: { target: "chat-B" } },
    });
    const regB = await probe.waitFor((f) => f.id === 3, "register B");

    assert.equal(regA.result.structuredContent.pid, regB.result.structuredContent.pid);
    assert.equal(regA.result.structuredContent.ambientProcessBinding, false);
    assert.equal(regA.result.structuredContent.verifiedSessionIdentity, false);
    assert.deepEqual(regA.result.structuredContent.identitySignals.suspiciousMetaKeys, []);
    assert.deepEqual(regB.result.structuredContent.registeredTargetsOnThisPid, ["chat-A", "chat-B"]);

    // Pull inbox for chat-A twice: reading must NOT implicitly ACK
    probe.send({
      jsonrpc: "2.0",
      id: 4,
      method: "tools/call",
      params: { name: "probe_inbox", arguments: { target: "chat-A" } },
    });
    const inbox1 = await probe.waitFor((f) => f.id === 4, "inbox 1");
    assert.equal(inbox1.result.structuredContent.count, 1);
    assert.equal(inbox1.result.structuredContent.ackedImplicitly, false);

    probe.send({
      jsonrpc: "2.0",
      id: 5,
      method: "tools/call",
      params: { name: "probe_inbox", arguments: { target: "chat-A" } },
    });
    const inbox2 = await probe.waitFor((f) => f.id === 5, "inbox 2");
    assert.equal(inbox2.result.structuredContent.count, 1);

    // chat-B inbox stays isolated
    probe.send({
      jsonrpc: "2.0",
      id: 6,
      method: "tools/call",
      params: { name: "probe_inbox", arguments: { target: "chat-B" } },
    });
    const inboxB = await probe.waitFor((f) => f.id === 6, "inbox B");
    assert.equal(inboxB.result.structuredContent.count, 0);

    // Explicit ACK clears named inbox, without proving the call originated from session A
    probe.send({
      jsonrpc: "2.0",
      id: 7,
      method: "tools/call",
      params: { name: "probe_ack", arguments: { target: "chat-A", ids: ["evt-1"] } },
    });
    const ackRes = await probe.waitFor((f) => f.id === 7, "ack");
    assert.deepEqual(ackRes.result.structuredContent.ackedIds, ["evt-1"]);
    assert.equal(ackRes.result.structuredContent.verifiedSessionIdentity, false);

    probe.send({
      jsonrpc: "2.0",
      id: 8,
      method: "tools/call",
      params: { name: "probe_inbox", arguments: { target: "chat-A" } },
    });
    const inboxAfterAck = await probe.waitFor((f) => f.id === 8, "inbox after ack");
    assert.equal(inboxAfterAck.result.structuredContent.count, 0);

    // Emit each individual notification method separately (broadcast negative control)
    const perMethodCases = [
      ["message", "WAKE-MSG", (f) => f.method === "notifications/message" && f.params.data.marker === "WAKE-MSG"],
      ["resource_updated", "WAKE-RES-UPD", (f) => f.method === "notifications/resources/updated" && f.params.uri === "wake://inbox/chat-A"],
      ["resource_list", "WAKE-RES-LIST", (f) => f.method === "notifications/resources/list_changed"],
      ["tool_list", "WAKE-TOOL-LIST", (f) => f.method === "notifications/tools/list_changed"],
      ["channel", "WAKE-CHAN", (f) => f.method === "notifications/claude/channel" && f.params.meta.marker === "WAKE_CHAN"],
    ];
    for (const [methodKey, marker, pred] of perMethodCases) {
      const res = runTrigger(dir, [
        "notify",
        "--target",
        "chat-A",
        "--marker",
        marker,
        "--methods",
        methodKey,
      ]);
      assert.equal(res.dispatchScope, "broadcast-all-instances");
      assert.equal(res.liveInstanceCount, 1);
      assert.equal(res.ambientProcessBinding, false);
      assert.equal(res.notifications[0].ok, true);
      await probe.waitFor(pred, `individual method ${methodKey}`);
    }

    // Verify dynamic tool from tool_list appeared in tools/list
    probe.send({ jsonrpc: "2.0", id: 9, method: "tools/list", params: {} });
    const toolsRes = await probe.waitFor((f) => f.id === 9, "tools/list");
    assert.ok(toolsRes.result.tools.some((t) => t.name === "probe_dynamic_WAKE_TOOL_LIST"));

    // Verify MCP App widget resource has spec MIME type and 2026-01-26 handshake
    probe.send({
      jsonrpc: "2.0",
      id: 10,
      method: "resources/read",
      params: { uri: "ui://agent-wake-probe/widget.html" },
    });
    const widgetRes = await probe.waitFor((f) => f.id === 10, "widget resource");
    assert.equal(widgetRes.result.contents[0].mimeType, "text/html;profile=mcp-app");
    assert.match(widgetRes.result.contents[0].text, /ui\/initialize/);
    assert.match(widgetRes.result.contents[0].text, /ui\/update-model-context/);
    assert.match(widgetRes.result.contents[0].text, /ui\/message/);

    await probe.close();
    assert.equal(fs.existsSync(path.join(dir, "instances", `${probe.child.pid}.json`)), false);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("MCP 2026-07-28 modern lifecycle: server/discover, subscriptions/listen correlation, cancellation", async () => {
  const dir = makeTempDir();
  try {
    const probe = spawnProbe(dir);
    await probe.waitForControlReady();

    const meta2026 = {
      "io.modelcontextprotocol/protocolVersion": "2026-07-28",
      "io.modelcontextprotocol/clientInfo": { name: "synthetic-2026-client", version: "1.0.0" },
      "io.modelcontextprotocol/clientCapabilities": {
        extensions: { "io.modelcontextprotocol/ui": { mimeTypes: ["text/html;profile=mcp-app"] } },
      },
    };

    probe.send({
      jsonrpc: "2.0",
      id: "disc-1",
      method: "server/discover",
      params: { _meta: meta2026 },
    });
    const disc = await probe.waitFor((f) => f.id === "disc-1", "server/discover");
    assert.equal(disc.result.resultType, "complete");
    assert.ok(disc.result.supportedVersions.includes("2026-07-28"));
    assert.ok(disc.result.capabilities.extensions["io.modelcontextprotocol/ui"]);
    assert.ok(disc.result.capabilities.extensions["io.modelcontextprotocol/tasks"]);
    assert.ok(disc.result.capabilities.extensions["io.modelcontextprotocol/events"]);

    // Open a 2026-07-28 subscriptions/listen stream
    probe.send({
      jsonrpc: "2.0",
      id: "sub-42",
      method: "subscriptions/listen",
      params: {
        _meta: meta2026,
        notifications: {
          toolsListChanged: true,
          resourceSubscriptions: ["wake://inbox/chat-A"],
        },
      },
    });
    const ack = await probe.waitFor(
      (f) => f.method === "notifications/subscriptions/acknowledged",
      "subscriptions acknowledged"
    );
    assert.equal(ack.params._meta["io.modelcontextprotocol/subscriptionId"], "sub-42");

    // Emit correlated notifications via sideband trigger
    runTrigger(dir, [
      "notify",
      "--target",
      "chat-A",
      "--marker",
      "WAKE-2026",
      "--methods",
      "resource_updated,tool_list",
    ]);

    const resUpd = await probe.waitFor(
      (f) => f.method === "notifications/resources/updated",
      "correlated resource updated"
    );
    assert.equal(resUpd.params._meta["io.modelcontextprotocol/subscriptionId"], "sub-42");

    const toolChg = await probe.waitFor(
      (f) => f.method === "notifications/tools/list_changed",
      "correlated tools list_changed"
    );
    assert.equal(toolChg.params._meta["io.modelcontextprotocol/subscriptionId"], "sub-42");

    // Cancel subscription and verify status reflects 0 active subscriptions
    probe.send({
      jsonrpc: "2.0",
      method: "notifications/cancelled",
      params: { requestId: "sub-42", reason: "test-complete" },
    });
    // Wait briefly via a ping round-trip so cancellation is processed before status check
    probe.send({ jsonrpc: "2.0", id: "ping-1", method: "ping", params: { _meta: meta2026 } });
    await probe.waitFor((f) => f.id === "ping-1", "ping");

    const status = runTrigger(dir, ["status"]);
    assert.equal(status.liveInstances.length, 1);
    assert.equal(status.liveInstances[0].status.activeSubscriptions.length, 0);

    // Exercise MCP App widget tools, inbox resource read, and log sanitization
    probe.send({
      jsonrpc: "2.0",
      id: "w-1",
      method: "tools/call",
      params: { _meta: meta2026, name: "probe_open_widget", arguments: { target: "chat-A" } },
    });
    const wOpen = await probe.waitFor((f) => f.id === "w-1", "probe_open_widget");
    assert.equal(wOpen.result.resultType, "complete");
    assert.equal(wOpen.result.structuredContent.target, "chat-A");
    assert.equal(wOpen.result.structuredContent.seq, 1);

    probe.send({
      jsonrpc: "2.0",
      id: "w-2",
      method: "tools/call",
      params: {
        _meta: meta2026,
        name: "probe_widget_poll",
        arguments: { target: "chat-A", widgetInstanceId: "w-inst-1", visibilityState: "visible" },
      },
    });
    const wPoll = await probe.waitFor((f) => f.id === "w-2", "probe_widget_poll");
    assert.equal(wPoll.result.structuredContent.unreadCount, 1);
    assert.equal(wPoll.result.structuredContent.latestMarker, "WAKE-2026");

    probe.send({
      jsonrpc: "2.0",
      id: "w-3",
      method: "tools/call",
      params: {
        _meta: meta2026,
        name: "probe_widget_report",
        arguments: { event: "ui_initialize", detail: { hostContextKeys: ["theme", "displayMode"] } },
      },
    });
    const wRep = await probe.waitFor((f) => f.id === "w-3", "probe_widget_report");
    assert.equal(wRep.result.structuredContent.recorded, true);

    probe.send({
      jsonrpc: "2.0",
      id: "r-1",
      method: "resources/read",
      params: { _meta: meta2026, uri: "wake://inbox/chat-A" },
    });
    const rInbox = await probe.waitFor((f) => f.id === "r-1", "resources/read inbox");
    const rBody = JSON.parse(rInbox.result.contents[0].text);
    assert.equal(rBody.deliveries.length, 1);
    assert.equal(rBody.deliveries[0].marker, "WAKE-2026");

    const sanitizedPath = path.join(dir, "sanitized.jsonl");
    execFileSync(
      process.execPath,
      [triggerScript, "sanitize", "--dir", dir, "--out", sanitizedPath],
      { encoding: "utf8" }
    );
    const sanitizedText = fs.readFileSync(sanitizedPath, "utf8");
    assert.ok(sanitizedText.includes('"widgetEvent":"ui_initialize"'));
    assert.equal(sanitizedText.includes(os.homedir()), false);

    await probe.close();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("Broadcast negative control: multi-PID fan-out, --pid filter, cross-process ACK without session-A proof, and 0-PID no-recipient fallback", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "agent-wake-probe-bcast-"));
  const probeA = spawnProbe(dir);
  const probeB = spawnProbe(dir);
  try {
    // Initialize both processes independently
    for (const [label, proc] of [
      ["chat-A", probeA],
      ["chat-B", probeB],
    ]) {
      proc.send({
        jsonrpc: "2.0",
        id: 1,
        method: "initialize",
        params: {
          protocolVersion: "2025-11-25",
          capabilities: {},
          clientInfo: { name: `test-${label}`, version: "0.0.1" },
        },
      });
      await proc.waitFor((f) => f.id === 1, `init ${label}`);
      proc.send({ jsonrpc: "2.0", method: "notifications/initialized" });
      proc.send({
        jsonrpc: "2.0",
        id: 2,
        method: "tools/call",
        params: { name: "probe_register", arguments: { target: label } },
      });
      await proc.waitFor((f) => f.id === 2, `register ${label}`);
    }

    const pidA = probeA.child.pid;
    const pidB = probeB.child.pid;
    assert.notEqual(pidA, pidB);

    // 1. Without --pid, trigger.mjs fans out to ALL live probe processes (broadcast negative control)
    const bcast = runTrigger(dir, [
      "notify",
      "--target",
      "chat-A",
      "--marker",
      "BCAST-ALL",
      "--methods",
      "message",
    ]);
    assert.equal(bcast.dispatchScope, "broadcast-all-instances");
    assert.equal(bcast.liveInstanceCount, 2);
    assert.deepEqual([...bcast.targetPids].sort((a, b) => a - b), [pidA, pidB].sort((a, b) => a - b));
    await probeA.waitFor(
      (f) => f.method === "notifications/message" && f.params.data.marker === "BCAST-ALL",
      "probeA broadcast receive"
    );
    await probeB.waitFor(
      (f) => f.method === "notifications/message" && f.params.data.marker === "BCAST-ALL",
      "probeB broadcast receive"
    );

    // 2. With --pid, trigger.mjs narrows fan-out to one PID only (still no verified conversation binding)
    const filtered = runTrigger(dir, [
      "notify",
      "--target",
      "chat-A",
      "--marker",
      "BCAST-PIDA",
      "--methods",
      "message",
      "--pid",
      String(pidA),
    ]);
    assert.equal(filtered.dispatchScope, "pid-filtered");
    assert.equal(filtered.liveInstanceCount, 1);
    assert.deepEqual(filtered.targetPids, [pidA]);
    await probeA.waitFor(
      (f) => f.method === "notifications/message" && f.params.data.marker === "BCAST-PIDA",
      "probeA pid-filtered receive"
    );

    // 3. No proof an ACK came from session A: probeB (registered only as chat-B) can pull and ACK chat-A
    probeB.send({
      jsonrpc: "2.0",
      id: 3,
      method: "tools/call",
      params: { name: "probe_inbox", arguments: { target: "chat-A" } },
    });
    const stolenRead = await probeB.waitFor((f) => f.id === 3, "probeB reads chat-A");
    assert.equal(stolenRead.result.structuredContent.count, 2);
    const stolenIds = stolenRead.result.structuredContent.deliveries.map((d) => d.id);

    probeB.send({
      jsonrpc: "2.0",
      id: 4,
      method: "tools/call",
      params: { name: "probe_ack", arguments: { target: "chat-A", ids: stolenIds } },
    });
    const stolenAck = await probeB.waitFor((f) => f.id === 4, "probeB acks chat-A");
    assert.deepEqual(stolenAck.result.structuredContent.ackedIds, stolenIds);
    assert.equal(stolenAck.result.structuredContent.verifiedSessionIdentity, false);

    // 4. Close both live processes: notify reports no-live-instances while durable named-inbox pull still works
    await probeA.close();
    await probeB.close();

    const noRecip = runTrigger(dir, [
      "notify",
      "--target",
      "chat-A",
      "--marker",
      "OFFLINE-FALLBACK",
      "--methods",
      "message",
    ]);
    assert.equal(noRecip.dispatchScope, "no-live-instances");
    assert.equal(noRecip.liveInstanceCount, 0);
    assert.deepEqual(noRecip.targetPids, []);
    assert.deepEqual(noRecip.notifications, []);

    // Safe fallback: a later explicit named-inbox pull retrieves the queued event
    const probeLater = spawnProbe(dir);
    try {
      probeLater.send({
        jsonrpc: "2.0",
        id: 1,
        method: "initialize",
        params: {
          protocolVersion: "2025-11-25",
          capabilities: {},
          clientInfo: { name: "test-later", version: "0.0.1" },
        },
      });
      await probeLater.waitFor((f) => f.id === 1, "init later");
      probeLater.send({ jsonrpc: "2.0", method: "notifications/initialized" });
      probeLater.send({
        jsonrpc: "2.0",
        id: 2,
        method: "tools/call",
        params: { name: "probe_inbox", arguments: { target: "chat-A" } },
      });
      const laterInbox = await probeLater.waitFor((f) => f.id === 2, "later named pull");
      assert.equal(laterInbox.result.structuredContent.count, 1);
      assert.equal(laterInbox.result.structuredContent.deliveries[0].marker, "OFFLINE-FALLBACK");
      await probeLater.close();
    } finally {
      if (!probeLater.child.killed) probeLater.child.kill("SIGTERM");
    }
  } finally {
    if (!probeA.child.killed) probeA.child.kill("SIGTERM");
    if (!probeB.child.killed) probeB.child.kill("SIGTERM");
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
