#!/usr/bin/env node
/**
 * Out-of-band trigger & inspection CLI for the Claude Desktop Chat MCP probe.
 *
 * Named-inbox / broadcast negative-control tool:
 * - `publish` writes to a caller-named inbox (not a verified conversation ID).
 * - `notify` broadcasts sideband MCP notifications to ALL live probe-server.mjs
 *   processes unless `--pid <pid>` is passed; even with `--pid`, a shared PID
 *   multiplexes conversations and carries no ambient process-to-chat binding.
 *
 * Commands:
 *   publish  --target <name> --marker <id> [--idempotency-key <key>] [--dir <stateDir>]
 *   notify   --target <name> --marker <id> [--methods all|message,resource_updated,resource_list,tool_list,channel] [--pid <pid>] [--dir <stateDir>]
 *   status   [--dir <stateDir>]
 *   sanitize [--dir <stateDir>] [--out <file>]
 */

import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

function parseArgs(argv) {
  const [cmd, ...rest] = argv;
  const opts = {};
  for (let i = 0; i < rest.length; i++) {
    const arg = rest[i];
    if (arg.startsWith("--")) {
      const key = arg.slice(2);
      const next = rest[i + 1];
      if (!next || next.startsWith("--")) {
        opts[key] = true;
      } else {
        opts[key] = next;
        i += 1;
      }
    }
  }
  return { cmd, opts };
}

function getStateDir(opts) {
  return (
    opts.dir ||
    process.env.AGENT_WAKE_PROBE_DIR ||
    path.join(os.tmpdir(), "agent-wake-claude-desktop-probe")
  );
}

function withInboxLock(stateDir, fn) {
  fs.mkdirSync(stateDir, { recursive: true, mode: 0o700 });
  const lockPath = path.join(stateDir, "inbox.lock");
  const deadline = Date.now() + 3000;
  let fd = null;
  while (fd === null) {
    try {
      fd = fs.openSync(lockPath, "wx", 0o600);
    } catch (err) {
      if (err.code !== "EEXIST" || Date.now() > deadline) throw err;
      try {
        const st = fs.statSync(lockPath);
        if (Date.now() - st.mtimeMs > 10_000) fs.unlinkSync(lockPath);
      } catch {
        // ignore
      }
      const pauseUntil = Date.now() + 10;
      while (Date.now() < pauseUntil) {
        // short spin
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

function publishEvent(stateDir, { target, marker, idempotencyKey }) {
  const inboxPath = path.join(stateDir, "inbox.json");
  return withInboxLock(stateDir, () => {
    let db = { nextId: 1, deliveries: [] };
    if (fs.existsSync(inboxPath)) {
      db = JSON.parse(fs.readFileSync(inboxPath, "utf8"));
    }
    const key = idempotencyKey || `${target}:${marker}`;
    const existing = db.deliveries.find((d) => d.idempotencyKey === key);
    if (existing) {
      return { duplicate: true, delivery: existing };
    }
    const delivery = {
      id: `evt-${db.nextId++}`,
      target,
      marker,
      idempotencyKey: key,
      publishedAt: new Date().toISOString(),
      ackedAt: null,
    };
    db.deliveries.push(delivery);
    const tmp = `${inboxPath}.${process.pid}.${crypto.randomBytes(4).toString("hex")}.tmp`;
    fs.writeFileSync(tmp, `${JSON.stringify(db, null, 2)}\n`, { mode: 0o600 });
    fs.renameSync(tmp, inboxPath);
    return { duplicate: false, delivery };
  });
}

function listInstances(stateDir) {
  const dir = path.join(stateDir, "instances");
  if (!fs.existsSync(dir)) return [];
  const results = [];
  for (const name of fs.readdirSync(dir)) {
    if (!name.endsWith(".json")) continue;
    try {
      results.push(JSON.parse(fs.readFileSync(path.join(dir, name), "utf8")));
    } catch {
      // ignore corrupt/stale file
    }
  }
  return results;
}

function controlRequest(inst, method, urlPath, body) {
  return new Promise((resolve, reject) => {
    const payload = body ? JSON.stringify(body) : null;
    const req = http.request(
      {
        hostname: inst.host,
        port: inst.port,
        path: urlPath,
        method,
        headers: {
          authorization: `Bearer ${inst.token}`,
          ...(payload
            ? {
                "content-type": "application/json",
                "content-length": Buffer.byteLength(payload),
              }
            : {}),
        },
        timeout: 3000,
      },
      (res) => {
        const chunks = [];
        res.on("data", (c) => chunks.push(c));
        res.on("end", () => {
          const text = Buffer.concat(chunks).toString("utf8");
          try {
            resolve({ status: res.statusCode, body: JSON.parse(text) });
          } catch {
            resolve({ status: res.statusCode, body: text });
          }
        });
      }
    );
    req.on("error", reject);
    req.on("timeout", () => req.destroy(new Error("control request timed out")));
    if (payload) req.write(payload);
    req.end();
  });
}

function sanitizeText(raw) {
  const home = os.homedir();
  const user = os.userInfo().username;
  let out = raw;
  if (home) out = out.split(home).join("<HOME>");
  if (user && user.length >= 2) {
    const escaped = user.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    out = out.replace(new RegExp(`\\b${escaped}\\b`, "g"), "<USER>");
  }
  return out;
}

async function main() {
  const { cmd, opts } = parseArgs(process.argv.slice(2));
  const stateDir = getStateDir(opts);

  if (cmd === "publish") {
    if (!opts.target || !opts.marker) {
      console.error("Usage: trigger.mjs publish --target <name> --marker <id> [--idempotency-key <key>]");
      process.exit(2);
    }
    const res = publishEvent(stateDir, {
      target: String(opts.target),
      marker: String(opts.marker),
      idempotencyKey: opts["idempotency-key"] ? String(opts["idempotency-key"]) : undefined,
    });
    console.log(JSON.stringify(res, null, 2));
    return;
  }

  if (cmd === "notify") {
    if (!opts.target || !opts.marker) {
      console.error(
        "Usage: trigger.mjs notify --target <name> --marker <id> [--methods all|message,resource_updated,resource_list,tool_list,channel] [--pid <pid>]"
      );
      process.exit(2);
    }
    const pub = publishEvent(stateDir, {
      target: String(opts.target),
      marker: String(opts.marker),
      idempotencyKey: opts["idempotency-key"] ? String(opts["idempotency-key"]) : undefined,
    });
    const methods =
      !opts.methods || opts.methods === "all"
        ? "all"
        : String(opts.methods)
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean);
    const instances = listInstances(stateDir).filter(
      (i) => !opts.pid || String(i.pid) === String(opts.pid)
    );
    const dispatchScope =
      instances.length === 0
        ? "no-live-instances"
        : opts.pid
          ? "pid-filtered"
          : "broadcast-all-instances";
    const deliveries = [];
    for (const inst of instances) {
      try {
        const resp = await controlRequest(inst, "POST", "/notify", {
          target: String(opts.target),
          marker: String(opts.marker),
          methods,
        });
        deliveries.push({ pid: inst.pid, ok: resp.status === 200, response: resp.body });
      } catch (err) {
        deliveries.push({ pid: inst.pid, ok: false, error: err.message });
      }
    }
    console.log(
      JSON.stringify(
        {
          published: pub,
          dispatchScope,
          targetPids: instances.map((i) => i.pid),
          liveInstanceCount: instances.length,
          ambientProcessBinding: false,
          notifications: deliveries,
        },
        null,
        2
      )
    );
    return;
  }

  if (cmd === "status") {
    const inboxPath = path.join(stateDir, "inbox.json");
    const inbox = fs.existsSync(inboxPath)
      ? JSON.parse(fs.readFileSync(inboxPath, "utf8"))
      : { deliveries: [] };
    const instances = listInstances(stateDir);
    const live = [];
    for (const inst of instances) {
      try {
        const resp = await controlRequest(inst, "GET", "/status");
        live.push({ pid: inst.pid, reachable: true, status: resp.body });
      } catch (err) {
        live.push({ pid: inst.pid, reachable: false, error: err.message });
      }
    }
    console.log(
      JSON.stringify(
        {
          stateDir,
          liveInstances: live,
          totalDeliveries: inbox.deliveries.length,
          unreadDeliveries: inbox.deliveries.filter((d) => !d.ackedAt).length,
        },
        null,
        2
      )
    );
    return;
  }

  if (cmd === "sanitize") {
    const transcriptPath = path.join(stateDir, "transcript.jsonl");
    if (!fs.existsSync(transcriptPath)) {
      console.error(`No transcript found at ${transcriptPath}`);
      process.exit(1);
    }
    const sanitized = sanitizeText(fs.readFileSync(transcriptPath, "utf8"));
    if (opts.out) {
      fs.writeFileSync(String(opts.out), sanitized, { mode: 0o600 });
      console.log(`Wrote sanitized transcript to ${opts.out}`);
    } else {
      process.stdout.write(sanitized);
    }
    return;
  }

  console.error("Commands: publish | notify | status | sanitize");
  process.exit(2);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
