#!/usr/bin/env node
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import http from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import readline from "node:readline";
import { fileURLToPath } from "node:url";
import {
  canonicalJson,
  decodeWebhookSecret,
  deriveSubscriptionId,
  isPublicIp,
  signStandardWebhook,
} from "./plugin-package/scripts/probe-server.mjs";

const probeDir = path.dirname(fileURLToPath(import.meta.url));
const serverScript = path.join(probeDir, "plugin-package/scripts/probe-server.mjs");

function verifySignature(secret, headers, rawBody) {
  const id = headers["webhook-id"];
  const ts = headers["webhook-timestamp"];
  const sigHeader = headers["webhook-signature"];
  assert.ok(id && ts && sigHeader, "Missing Standard Webhooks headers");
  const expected = signStandardWebhook(secret, id, ts, Buffer.from(rawBody, "utf8"));
  const candidates = sigHeader.split(" ");
  assert.ok(candidates.includes(expected), `Signature mismatch: expected ${expected} in ${sigHeader}`);
}

async function runStdioProbeTest() {
  const stateDir = mkdtempSync(path.join(tmpdir(), "aw17-stdio-test-"));
  const child = spawn(process.execPath, [serverScript, "--transport", "stdio", "--state-dir", stateDir], {
    stdio: ["pipe", "pipe", "pipe"],
  });
  const rl = readline.createInterface({ input: child.stdout, crlfDelay: Infinity });
  const incoming = [];
  const waiters = [];
  rl.on("line", (line) => {
    const msg = JSON.parse(line);
    if (waiters.length) waiters.shift()(msg);
    else incoming.push(msg);
  });
  const nextMessage = () =>
    incoming.length
      ? Promise.resolve(incoming.shift())
      : new Promise((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error("Timed out waiting for stdio message")), 5000);
          waiters.push((msg) => {
            clearTimeout(timer);
            resolve(msg);
          });
        });
  const call = async (msg) => {
    child.stdin.write(`${JSON.stringify(msg)}\n`);
    return await nextMessage();
  };

  try {
    const init = await call({
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: { protocolVersion: "2025-03-26", capabilities: {}, clientInfo: { name: "aw17-test", version: "1.0" } },
    });
    assert.equal(init.result.protocolVersion, "2025-03-26");
    assert.deepEqual(init.result.capabilities.events, {});

    child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" })}\n`);

    const metaA = await call({
      jsonrpc: "2.0",
      id: 2,
      method: "tools/call",
      params: {
        name: "wake_probe_inspect_meta",
        arguments: {},
        _meta: { "openai/session": "sess_A", "openai/subject": "subj_1" },
      },
    });
    assert.equal(metaA.result.structuredContent["openai/session"], "sess_A");
    assert.equal(typeof metaA.result.structuredContent.serverPid, "number");
    assert.ok(metaA.result.structuredContent.auditPath.endsWith("wire-audit.jsonl"));

    const pub = await call({
      jsonrpc: "2.0",
      id: 3,
      method: "tools/call",
      params: {
        name: "wake_probe_publish",
        arguments: { consumer: "openai-session:sess_A", marker: "AW17-MARKER-A1", eventId: "evt_a1" },
      },
    });
    assert.equal(pub.result.structuredContent.duplicate, false);

    const pub2 = await call({
      jsonrpc: "2.0",
      id: 30,
      method: "tools/call",
      params: {
        name: "wake_probe_publish",
        arguments: { consumer: "openai-session:sess_A", marker: "AW17-MARKER-A2", eventId: "evt_a2" },
      },
    });
    assert.equal(pub2.result.structuredContent.duplicate, false);

    // Chat B reads its own bound inbox and must see zero events targeted to A.
    const readB = await call({
      jsonrpc: "2.0",
      id: 4,
      method: "tools/call",
      params: {
        name: "wake_inbox_read",
        arguments: {},
        _meta: { "openai/session": "sess_B" },
      },
    });
    assert.equal(readB.result.structuredContent.unreadCount, 0);

    // Chat B MUST NOT override its bound session by supplying Chat A's consumer explicitly.
    const readBMismatch = await call({
      jsonrpc: "2.0",
      id: 41,
      method: "tools/call",
      params: {
        name: "wake_inbox_read",
        arguments: { consumer: "openai-session:sess_A" },
        _meta: { "openai/session": "sess_B" },
      },
    });
    assert.equal(readBMismatch.error.code, -32602);
    assert.equal(readBMismatch.error.data.boundConsumer, "openai-session:sess_B");
    assert.equal(readBMismatch.error.data.requestedConsumer, "openai-session:sess_A");

    // Chat B MUST NOT acknowledge Chat A's event by supplying a mismatching consumer argument.
    const ackBMismatch = await call({
      jsonrpc: "2.0",
      id: 42,
      method: "tools/call",
      params: {
        name: "wake_inbox_ack",
        arguments: { consumer: "openai-session:sess_A", eventIds: ["evt_a1"] },
        _meta: { "openai/session": "sess_B" },
      },
    });
    assert.equal(ackBMismatch.error.code, -32602);
    assert.equal(ackBMismatch.error.data.boundConsumer, "openai-session:sess_B");
    assert.equal(ackBMismatch.error.data.requestedConsumer, "openai-session:sess_A");

    // Reading A's bound inbox (both omitted and matching consumer) must NOT implicitly acknowledge.
    const readA1 = await call({
      jsonrpc: "2.0",
      id: 5,
      method: "tools/call",
      params: { name: "wake_inbox_read", arguments: {}, _meta: { "openai/session": "sess_A" } },
    });
    const readA2 = await call({
      jsonrpc: "2.0",
      id: 6,
      method: "tools/call",
      params: {
        name: "wake_inbox_read",
        arguments: { consumer: "openai-session:sess_A" },
        _meta: { "openai/session": "sess_A" },
      },
    });
    assert.equal(readA1.result.structuredContent.unreadCount, 2);
    assert.equal(readA2.result.structuredContent.unreadCount, 2);
    assert.equal(readA2.result.structuredContent.items[0].marker, "AW17-MARKER-A1");

    // Bound ACK works with omitted consumer and with matching consumer.
    const ack1 = await call({
      jsonrpc: "2.0",
      id: 7,
      method: "tools/call",
      params: {
        name: "wake_inbox_ack",
        arguments: { eventIds: ["evt_a1"] },
        _meta: { "openai/session": "sess_A" },
      },
    });
    assert.deepEqual(ack1.result.structuredContent.acked, ["evt_a1"]);

    const ack2 = await call({
      jsonrpc: "2.0",
      id: 71,
      method: "tools/call",
      params: {
        name: "wake_inbox_ack",
        arguments: { consumer: "openai-session:sess_A", eventIds: ["evt_a2"] },
        _meta: { "openai/session": "sess_A" },
      },
    });
    assert.deepEqual(ack2.result.structuredContent.acked, ["evt_a2"]);

    const readA3 = await call({
      jsonrpc: "2.0",
      id: 8,
      method: "tools/call",
      params: { name: "wake_inbox_read", arguments: {}, _meta: { "openai/session": "sess_A" } },
    });
    assert.equal(readA3.result.structuredContent.unreadCount, 0);

    // Verify SIGUSR1 emits unsolicited server-initiated notifications on stdout.
    child.kill("SIGUSR1");
    const n1 = await nextMessage();
    const n2 = await nextMessage();
    assert.equal(n1.method, "notifications/resources/updated");
    assert.equal(n2.method, "notifications/message");

    return {
      ok: true,
      syntheticOnly: true,
      checked: [
        "stdio-initialize",
        "bound-session-read-and-ack",
        "bound-consumer-mismatch-rejected",
        "read-without-ack",
        "explicit-ack",
        "unsolicited-stdio-notifications",
      ],
    };
  } finally {
    rl.close();
    child.kill("SIGTERM");
    rmSync(stateDir, { recursive: true, force: true });
  }
}

async function startHttpProbe(stateDir, extraArgs = []) {
  const child = spawn(
    process.execPath,
    [serverScript, "--transport", "http", "--host", "127.0.0.1", "--port", "0", "--state-dir", stateDir, ...extraArgs],
    { stdio: ["ignore", "pipe", "pipe"] }
  );
  const readyLine = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("Timed out starting HTTP probe")), 5000);
    let buf = "";
    child.stderr.on("data", (chunk) => {
      buf += chunk.toString("utf8");
      const idx = buf.indexOf("\n");
      if (idx !== -1) {
        clearTimeout(timer);
        resolve(JSON.parse(buf.slice(0, idx)));
      }
    });
    child.once("exit", (code) => {
      clearTimeout(timer);
      reject(new Error(`HTTP probe exited early with code ${code}: ${buf}`));
    });
  });
  return { child, ...readyLine };
}

async function rpcPost(url, body, headers = {}) {
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...headers },
    body: JSON.stringify(body),
  });
  return { status: res.status, json: await res.json() };
}

async function runHttpEventsProbeTest() {
  const stateDir = mkdtempSync(path.join(tmpdir(), "aw17-http-test-"));
  const secret1 = `whsec_${randomBytes(32).toString("base64")}`;
  const secret2 = `whsec_${randomBytes(32).toString("base64")}`;
  assert.equal(decodeWebhookSecret(secret1).length, 32);

  // Mock OpenAI webhook receiver on loopback.
  const received = [];
  let receiverMode = "accept"; // accept | bad_challenge | gone_410
  let activeSecret = secret1;

  const receiver = http.createServer((req, res) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => {
      const rawBody = Buffer.concat(chunks).toString("utf8");
      const parsed = JSON.parse(rawBody);
      verifySignature(activeSecret, req.headers, rawBody);
      received.push({ headers: req.headers, body: parsed });

      if (parsed.type === "verification") {
        if (receiverMode === "bad_challenge") {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(JSON.stringify({ challenge: "wrong-nonce" }));
          return;
        }
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ challenge: parsed.challenge }));
        return;
      }

      if (receiverMode === "gone_410") {
        res.writeHead(410, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "stale" }));
        return;
      }

      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ accepted: true }));
    });
  });

  await new Promise((resolve) => receiver.listen(0, "127.0.0.1", resolve));
  const receiverUrl = `http://127.0.0.1:${receiver.address().port}/mcp-events/callback_A`;

  // 1. Default SSRF protection MUST reject loopback/HTTP callbacks.
  const strictState = mkdtempSync(path.join(tmpdir(), "aw17-ssrf-test-"));
  const strictSrv = await startHttpProbe(strictState);
  try {
    const blocked = await rpcPost(strictSrv.url, {
      jsonrpc: "2.0",
      id: 1,
      method: "events/subscribe",
      params: {
        name: "agent_wake.event",
        arguments: { consumer: "chat-A" },
        delivery: { mode: "webhook", url: receiverUrl, secret: secret1 },
        cursor: null,
      },
    });
    assert.equal(blocked.json.error.code, -32015);
    assert.equal(blocked.json.error.data.reason, "invalid_url");

    const blockedHttpsLoopback = await rpcPost(strictSrv.url, {
      jsonrpc: "2.0",
      id: 2,
      method: "events/subscribe",
      params: {
        name: "agent_wake.event",
        arguments: { consumer: "chat-A" },
        delivery: { mode: "webhook", url: "https://127.0.0.1:4443/hook", secret: secret1 },
        cursor: null,
      },
    });
    assert.equal(blockedHttpsLoopback.json.error.code, -32015);
    assert.equal(blockedHttpsLoopback.json.error.data.reason, "non_public_address");
  } finally {
    strictSrv.child.kill("SIGTERM");
    rmSync(strictState, { recursive: true, force: true });
  }

  // 2. Full MCP Events lifecycle with loopback callback enabled for local self-test.
  let srv = await startHttpProbe(stateDir, ["--allow-loopback-callback"]);
  try {
    // Check MCP 2.0 server/discover capability advertisement.
    const discover = await rpcPost(
      srv.url,
      { jsonrpc: "2.0", id: 1, method: "server/discover", params: {} },
      { "Mcp-Protocol-Version": "2026-07-28" }
    );
    assert.equal(discover.json.result.resultType, "complete");
    assert.deepEqual(discover.json.result.capabilities.events, {});
    assert.deepEqual(discover.json.result.capabilities.extensions["io.modelcontextprotocol/events"], {});

    const listed = await rpcPost(srv.url, { jsonrpc: "2.0", id: 2, method: "events/list", params: {} });
    assert.equal(listed.json.result.events[0].name, "agent_wake.event");
    assert.deepEqual(listed.json.result.events[0].delivery, ["webhook"]);

    // Bad verification challenge must fail with -32015 challenge_failed.
    receiverMode = "bad_challenge";
    const badSub = await rpcPost(srv.url, {
      jsonrpc: "2.0",
      id: 3,
      method: "events/subscribe",
      params: {
        name: "agent_wake.event",
        arguments: { consumer: "chat-A" },
        delivery: { mode: "webhook", url: receiverUrl, secret: secret1 },
        cursor: null,
      },
    });
    assert.equal(badSub.json.error.code, -32015);
    assert.equal(badSub.json.error.data.reason, "challenge_failed");

    // Valid challenge activates deterministic subscription.
    receiverMode = "accept";
    const sub1 = await rpcPost(srv.url, {
      jsonrpc: "2.0",
      id: 4,
      method: "events/subscribe",
      params: {
        name: "agent_wake.event",
        arguments: { consumer: "chat-A" },
        delivery: { mode: "webhook", url: receiverUrl, secret: secret1 },
        cursor: null,
        ttlMs: null,
      },
    });
    const subId = sub1.json.result.id;
    assert.equal(subId, deriveSubscriptionId("local-probe", receiverUrl, "agent_wake.event", { consumer: "chat-A" }));
    assert.equal(sub1.json.result.refreshBefore, null);

    // Restart server and prove durable no-expiry subscription survives restart without losing events.
    srv.child.kill("SIGTERM");
    await new Promise((resolve) => srv.child.once("exit", resolve));
    srv = await startHttpProbe(stateDir, ["--allow-loopback-callback"]);

    // Publish event targeting chat-A from outside the app via local /probe/publish.
    const pubA = await fetch(srv.publishUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ consumer: "chat-A", marker: "AW17-WEBHOOK-MARKER-1", eventId: "evt_wh_1" }),
    });
    const pubAJson = await pubA.json();
    assert.equal(pubAJson.deliveries.length, 1);
    assert.equal(pubAJson.deliveries[0].accepted, true);
    assert.equal(pubAJson.deliveries[0].subscriptionId, subId);

    const lastDelivery = received[received.length - 1];
    assert.equal(lastDelivery.headers["webhook-id"], "evt_wh_1");
    assert.equal(lastDelivery.headers["x-mcp-subscription-id"], subId);
    assert.equal(lastDelivery.body.data.marker, "AW17-WEBHOOK-MARKER-1");

    // HTTP 2xx webhook receipt acknowledges transport receipt only; it MUST NOT mark the event read or ACKed.
    const unreadAfterWebhook = await rpcPost(srv.url, {
      jsonrpc: "2.0",
      id: 49,
      method: "tools/call",
      params: { name: "wake_inbox_read", arguments: { consumer: "chat-A" } },
    });
    assert.equal(unreadAfterWebhook.json.result.structuredContent.unreadCount, 1);
    assert.equal(unreadAfterWebhook.json.result.structuredContent.items[0].eventId, "evt_wh_1");
    assert.equal(unreadAfterWebhook.json.result.structuredContent.items[0].ackedAt, null);

    // Publish event targeting chat-B: chat-A's subscription MUST NOT receive it.
    const countBeforeB = received.length;
    const pubB = await fetch(srv.publishUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ consumer: "chat-B", marker: "AW17-WEBHOOK-MARKER-B" }),
    });
    const pubBJson = await pubB.json();
    assert.equal(pubBJson.deliveries.length, 0);
    assert.equal(received.length, countBeforeB);

    // Refresh with rotated secret dual-signs under both new and old secrets.
    const refresh = await rpcPost(srv.url, {
      jsonrpc: "2.0",
      id: 5,
      method: "events/subscribe",
      params: {
        name: "agent_wake.event",
        arguments: { consumer: "chat-A" },
        delivery: { mode: "webhook", url: receiverUrl, secret: secret2 },
        cursor: "1",
      },
    });
    assert.equal(refresh.json.result.id, subId);
    assert.ok(refresh.json.result.refreshBefore !== null);
    activeSecret = secret2;

    const pubRotated = await fetch(srv.publishUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ consumer: "chat-A", marker: "AW17-ROTATED-SECRET", eventId: "evt_rot_1" }),
    });
    const pubRotatedJson = await pubRotated.json();
    assert.equal(pubRotatedJson.deliveries[0].accepted, true);
    const rotDelivery = received[received.length - 1];
    const rotRaw = JSON.stringify(rotDelivery.body);
    verifySignature(secret1, rotDelivery.headers, rotRaw);
    verifySignature(secret2, rotDelivery.headers, rotRaw);

    // Payloads exceeding 256 KiB must be rejected locally without hitting the callback.
    const countBeforeHuge = received.length;
    const pubHuge = await fetch(srv.publishUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ consumer: "chat-A", marker: "x".repeat(260 * 1024), eventId: "evt_huge" }),
    });
    const pubHugeJson = await pubHuge.json();
    assert.equal(pubHugeJson.deliveries[0].status, 413);
    assert.equal(pubHugeJson.deliveries[0].reason, "payload_too_large");
    assert.equal(pubHugeJson.deliveries[0].retryable, false);
    assert.equal(received.length, countBeforeHuge);

    // 410 Gone must be treated as non-retryable.
    receiverMode = "gone_410";
    const pub410 = await fetch(srv.publishUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ consumer: "chat-A", marker: "AW17-410-TEST", eventId: "evt_410" }),
    });
    const pub410Json = await pub410.json();
    assert.equal(pub410Json.deliveries[0].status, 410);
    assert.equal(pub410Json.deliveries[0].retryable, false);

    // Unsubscribe stops further delivery.
    receiverMode = "accept";
    const unsub = await rpcPost(srv.url, {
      jsonrpc: "2.0",
      id: 6,
      method: "events/unsubscribe",
      params: {
        name: "agent_wake.event",
        arguments: { consumer: "chat-A" },
        delivery: { mode: "webhook", url: receiverUrl },
      },
    });
    assert.deepEqual(unsub.json.result, {});
    const pubAfterUnsub = await fetch(srv.publishUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ consumer: "chat-A", marker: "AW17-AFTER-UNSUB" }),
    });
    const pubAfterUnsubJson = await pubAfterUnsub.json();
    assert.equal(pubAfterUnsubJson.deliveries.length, 0);

    return {
      ok: true,
      syntheticOnly: true,
      checked: [
        "ssrf-loopback-rejection",
        "mcp-2.0-server-discover",
        "events-list",
        "verification-challenge-failure-32015",
        "verification-challenge-success",
        "restart-persistence",
        "standard-webhooks-v1-signature",
        "webhook-2xx-does-not-ack",
        "consumer-isolation-A-vs-B",
        "secret-rotation-dual-signing",
        "payload-256kib-limit",
        "http-410-non-retryable",
        "events-unsubscribe",
      ],
    };
  } finally {
    srv.child.kill("SIGTERM");
    receiver.close();
    rmSync(stateDir, { recursive: true, force: true });
  }
}

async function runCliBoundConsumerTest() {
  const stateDir = mkdtempSync(path.join(tmpdir(), "aw17-bound-test-"));
  const srv = await startHttpProbe(stateDir, ["--bound-consumer", "chat-A"]);
  try {
    const pub = await fetch(srv.publishUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ consumer: "chat-A", marker: "AW17-BOUND-1", eventId: "evt_bound_1" }),
    });
    assert.equal(pub.status, 200);

    const boundRead = await rpcPost(srv.url, {
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: { name: "wake_inbox_read", arguments: {} },
    });
    assert.equal(boundRead.json.result.structuredContent.unreadCount, 1);

    const mismatchRead = await rpcPost(srv.url, {
      jsonrpc: "2.0",
      id: 2,
      method: "tools/call",
      params: { name: "wake_inbox_read", arguments: { consumer: "chat-B" } },
    });
    assert.equal(mismatchRead.json.error.code, -32602);

    const mismatchAck = await rpcPost(srv.url, {
      jsonrpc: "2.0",
      id: 3,
      method: "tools/call",
      params: { name: "wake_inbox_ack", arguments: { consumer: "chat-B", eventIds: ["evt_bound_1"] } },
    });
    assert.equal(mismatchAck.json.error.code, -32602);

    const boundAck = await rpcPost(srv.url, {
      jsonrpc: "2.0",
      id: 4,
      method: "tools/call",
      params: { name: "wake_inbox_ack", arguments: { eventIds: ["evt_bound_1"] } },
    });
    assert.deepEqual(boundAck.json.result.structuredContent.acked, ["evt_bound_1"]);

    return {
      ok: true,
      syntheticOnly: true,
      checked: ["cli-bound-read", "cli-bound-read-mismatch-rejected", "cli-bound-ack-mismatch-rejected", "cli-bound-ack"],
    };
  } finally {
    srv.child.kill("SIGTERM");
    rmSync(stateDir, { recursive: true, force: true });
  }
}

function runStaticChecks() {
  assert.equal(canonicalJson({ b: 1, a: 2 }), '{"a":2,"b":1}');
  assert.equal(isPublicIp("127.0.0.1"), false);
  assert.equal(isPublicIp("10.0.0.1"), false);
  assert.equal(isPublicIp("192.168.1.5"), false);
  assert.equal(isPublicIp("::1"), false);
  assert.equal(isPublicIp("::ffff:127.0.0.1"), false);
  assert.equal(isPublicIp("fc00::1"), false);
  assert.equal(isPublicIp("fe80::1"), false);
  assert.equal(isPublicIp("2001:db8::1"), false);
  assert.equal(isPublicIp("93.184.216.34"), true);

  // Selected manifest field checks only — does NOT prove ChatGPT Desktop plugin installability.
  const pluginJson = JSON.parse(readFileSync(path.join(probeDir, "plugin-package/plugin.json"), "utf8"));
  const mcpJson = JSON.parse(readFileSync(path.join(probeDir, "plugin-package/mcp.json"), "utf8"));
  const marketplaceJson = JSON.parse(
    readFileSync(path.join(probeDir, "plugin-package/marketplace.example.json"), "utf8")
  );
  assert.equal(pluginJson.extensions["com.openai"].requires_local_executor, true);
  assert.equal(mcpJson.mcpServers["agent-wake-probe"].type, "stdio");
  assert.ok(mcpJson.mcpServers["agent-wake-probe"].args[0].includes("${PLUGIN_ROOT}"));
  assert.equal(marketplaceJson.plugins[0].name, pluginJson.name);
  return {
    ok: true,
    syntheticOnly: true,
    manifestCheckScope: "selected-fields-only-not-installability",
    checked: ["canonical-json", "ssrf-ip-classifier", "plugin-manifest-selected-fields-only"],
  };
}

const results = {
  scope: "synthetic-offline-only",
  liveDesktopVerified: false,
  staticChecks: runStaticChecks(),
  stdioProbe: await runStdioProbeTest(),
  cliBoundConsumerProbe: await runCliBoundConsumerTest(),
  httpEventsProbe: await runHttpEventsProbeTest(),
};
console.log(JSON.stringify(results, null, 2));
