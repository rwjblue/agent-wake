#!/usr/bin/env node
import fs from "node:fs";
import readline from "node:readline";

const markerFile = process.env.AW_MCP_TRIGGER_FILE || "";
const logFile = process.env.AW_MCP_LOG_FILE || "";

function log(entry) {
  if (!logFile) return;
  fs.appendFileSync(logFile, `${JSON.stringify({ atMs: Date.now(), ...entry })}\n`);
}

function send(msg) {
  process.stdout.write(`${JSON.stringify(msg)}\n`);
}

const rl = readline.createInterface({ input: process.stdin });

let emittedPush = false;
if (markerFile) {
  const timer = setInterval(() => {
    if (emittedPush) return;
    if (fs.existsSync(markerFile)) {
      emittedPush = true;
      const marker = fs.readFileSync(markerFile, "utf8").trim();
      send({
        jsonrpc: "2.0",
        method: "notifications/message",
        params: { level: "notice", logger: "agent-wake-probe", data: `UNSOLICITED_MCP_LOG:${marker}` },
      });
      send({
        jsonrpc: "2.0",
        method: "notifications/resources/updated",
        params: { uri: `wake://inbox/${marker}` },
      });
      send({
        jsonrpc: "2.0",
        method: "notifications/tools/list_changed",
        params: {},
      });
      log({ event: "emitted_unsolicited_notifications", marker });
    }
  }, 150);
  timer.unref();
}

rl.on("line", (line) => {
  if (!line.trim()) return;
  let req;
  try {
    req = JSON.parse(line);
  } catch {
    return;
  }
  log({ event: "received", method: req.method, id: req.id ?? null });

  if (req.method === "initialize") {
    send({
      jsonrpc: "2.0",
      id: req.id,
      result: {
        protocolVersion: req.params?.protocolVersion || "2024-11-05",
        capabilities: {
          tools: { listChanged: true },
          resources: { subscribe: true, listChanged: true },
          logging: {},
        },
        serverInfo: { name: "agent-wake-mock-mcp", version: "0.1.0" },
      },
    });
    return;
  }

  if (req.method === "notifications/initialized") return;

  if (req.method === "tools/list") {
    send({
      jsonrpc: "2.0",
      id: req.id,
      result: {
        tools: [
          {
            name: "wake_inbox_read",
            description: "Read synthetic Agent Wake inbox items on demand.",
            inputSchema: { type: "object", properties: {}, additionalProperties: false },
            annotations: {
              readOnlyHint: true,
              destructiveHint: false,
              idempotentHint: true,
              openWorldHint: false,
            },
          },
        ],
      },
    });
    return;
  }

  if (req.method === "tools/call" && req.params?.name === "wake_inbox_read") {
    send({
      jsonrpc: "2.0",
      id: req.id,
      result: {
        content: [{ type: "text", text: JSON.stringify({ items: [{ id: "evt_mcp_1", marker: "MCP_PULL_OK" }] }) }],
      },
    });
    return;
  }

  if (req.method === "resources/list") {
    send({ jsonrpc: "2.0", id: req.id, result: { resources: [] } });
    return;
  }

  if (req.method === "prompts/list") {
    send({ jsonrpc: "2.0", id: req.id, result: { prompts: [] } });
    return;
  }

  if (req.id !== undefined) {
    send({ jsonrpc: "2.0", id: req.id, result: {} });
  }
});
