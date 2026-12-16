import http from "node:http";
import zlib from "node:zlib";

function sseEvent(obj) {
  return `event: ${obj.type}\ndata: ${JSON.stringify(obj)}\n\n`;
}

function extractUserTexts(body) {
  const texts = [];
  const input = Array.isArray(body?.input) ? body.input : [];
  for (const item of input) {
    if (item?.type === "message" && item?.role === "user" && Array.isArray(item.content)) {
      for (const part of item.content) {
        if (typeof part?.text === "string") texts.push(part.text);
      }
    }
  }
  return texts;
}

function extractDeveloperTexts(body) {
  const texts = [];
  const input = Array.isArray(body?.input) ? body.input : [];
  for (const item of input) {
    if (item?.type === "message" && item?.role === "developer" && Array.isArray(item.content)) {
      for (const part of item.content) {
        if (typeof part?.text === "string") texts.push(part.text);
      }
    }
  }
  return texts;
}

function hasFunctionCallOutput(body, callId) {
  const input = Array.isArray(body?.input) ? body.input : [];
  return input.some((item) => item?.type === "function_call_output" && item?.call_id === callId);
}

function findAvailableShellToolName(body) {
  const tools = Array.isArray(body?.tools) ? body.tools : [];
  const names = tools.map((t) => t?.name).filter(Boolean);
  for (const candidate of ["exec_command", "shell_command", "shell", "local_shell"]) {
    if (names.includes(candidate)) return candidate;
  }
  return names[0] ?? "exec_command";
}

function findMcpTool(body, suffix) {
  const tools = Array.isArray(body?.tools) ? body.tools : [];
  for (const t of tools) {
    if (typeof t?.name === "string" && t.name.endsWith(suffix)) {
      return { namespace: null, name: t.name };
    }
    if (t?.type === "namespace" && Array.isArray(t.tools)) {
      for (const nested of t.tools) {
        if (typeof nested?.name === "string" && nested.name.endsWith(suffix)) {
          return { namespace: t.name, name: nested.name };
        }
      }
    }
  }
  return null;
}

export async function startMockResponsesServer() {
  const requests = [];
  let seq = 0;
  let slowHold = null;

  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    let raw = Buffer.concat(chunks);
    const encoding = String(req.headers["content-encoding"] || "").toLowerCase();
    if (encoding === "zstd" && typeof zlib.zstdDecompressSync === "function") {
      raw = zlib.zstdDecompressSync(raw);
    } else if (encoding === "gzip") {
      raw = zlib.gunzipSync(raw);
    }

    if (req.method === "GET" && req.url?.includes("/models")) {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ models: [] }));
      return;
    }

    if (req.method !== "POST" || !req.url?.endsWith("/responses")) {
      res.writeHead(404, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { message: `unexpected ${req.method} ${req.url}` } }));
      return;
    }

    let body = {};
    try {
      body = JSON.parse(raw.toString("utf8"));
    } catch {
      body = {};
    }

    seq += 1;
    const respId = `resp_mock_${seq}`;
    const userTexts = extractUserTexts(body);
    const developerTexts = extractDeveloperTexts(body);
    const lastUser = userTexts[userTexts.length - 1] ?? "";
    const sessionHeader = req.headers["session_id"] || req.headers["x-codex-session-id"] || null;
    const turnMetaHeader = req.headers["x-codex-turn-metadata"] || null;

    const record = {
      seq,
      atMs: Date.now(),
      path: req.url,
      model: body?.model ?? null,
      sessionHeader,
      turnMetaHeader,
      userTexts,
      lastUser,
      developerTextCount: developerTexts.length,
      developerTexts,
      toolNames: Array.isArray(body?.tools) ? body.tools.map((t) => t?.name).filter(Boolean) : [],
      aborted: false,
    };
    requests.push(record);

    req.on("close", () => {
      if (!res.writableEnded) record.aborted = true;
    });

    if (lastUser.includes("FAIL_HTTP_500")) {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { message: "synthetic provider 500", type: "server_error" } }));
      return;
    }

    res.writeHead(200, {
      "content-type": "text/event-stream",
      "cache-control": "no-cache",
      connection: "keep-alive",
    });
    res.write(sseEvent({ type: "response.created", response: { id: respId } }));

    if (lastUser.includes("SLOW_HOLD")) {
      const release = new Promise((resolve) => {
        slowHold = resolve;
      });
      await Promise.race([
        release,
        new Promise((resolve) => req.once("close", resolve)),
        new Promise((resolve) => setTimeout(resolve, 15_000)),
      ]);
      if (res.writableEnded || req.destroyed) return;
      res.write(
        sseEvent({
          type: "response.output_item.done",
          item: {
            type: "message",
            role: "assistant",
            id: `msg_${seq}`,
            content: [{ type: "output_text", text: `SLOW_DONE:${lastUser}` }],
          },
        }),
      );
      res.write(
        sseEvent({
          type: "response.completed",
          response: {
            id: respId,
            usage: { input_tokens: 1, input_tokens_details: null, output_tokens: 1, output_tokens_details: null, total_tokens: 2 },
          },
        }),
      );
      res.end();
      return;
    }

    const approvalMatch = lastUser.match(/TRIGGER_APPROVAL(?:_[A-Z0-9_]+)?/);
    const approvalCallId = approvalMatch ? `call_${approvalMatch[0].toLowerCase()}` : null;
    if (approvalCallId && !hasFunctionCallOutput(body, approvalCallId)) {
      const toolName = findAvailableShellToolName(body);
      const args =
        toolName === "exec_command"
          ? JSON.stringify({
              cmd: "echo approval-probe-ran",
              sandbox_permissions: "require_escalated",
              justification: "Probe requires human approval outside sandbox",
            })
          : JSON.stringify({
              command: ["sh", "-c", "echo approval-probe-ran"],
              sandbox_permissions: "require_escalated",
              justification: "Probe requires human approval outside sandbox",
            });
      res.write(
        sseEvent({
          type: "response.output_item.done",
          item: {
            type: "function_call",
            call_id: approvalCallId,
            name: toolName,
            arguments: args,
          },
        }),
      );
      res.write(
        sseEvent({
          type: "response.completed",
          response: {
            id: respId,
            usage: { input_tokens: 1, input_tokens_details: null, output_tokens: 1, output_tokens_details: null, total_tokens: 2 },
          },
        }),
      );
      res.end();
      return;
    }

    if (lastUser.includes("CALL_MCP_PULL") && !hasFunctionCallOutput(body, "call_mcp_pull_1")) {
      const mcpTool = findMcpTool(body, "wake_inbox_read");
      if (mcpTool) {
        const item = {
          type: "function_call",
          call_id: "call_mcp_pull_1",
          name: mcpTool.name,
          arguments: JSON.stringify({}),
        };
        if (mcpTool.namespace) item.namespace = mcpTool.namespace;
        res.write(sseEvent({ type: "response.output_item.done", item }));
        res.write(
          sseEvent({
            type: "response.completed",
            response: {
              id: respId,
              usage: { input_tokens: 1, input_tokens_details: null, output_tokens: 1, output_tokens_details: null, total_tokens: 2 },
            },
          }),
        );
        res.end();
        return;
      }
    }

    const reply = `ACK:${lastUser}`;
    res.write(
      sseEvent({
        type: "response.output_item.done",
        item: {
          type: "message",
          role: "assistant",
          id: `msg_${seq}`,
          content: [{ type: "output_text", text: reply }],
        },
      }),
    );
    res.write(
      sseEvent({
        type: "response.completed",
        response: {
          id: respId,
          usage: { input_tokens: 1, input_tokens_details: null, output_tokens: 1, output_tokens_details: null, total_tokens: 2 },
        },
      }),
    );
    res.end();
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  return {
    baseUrl: `http://127.0.0.1:${port}/v1`,
    port,
    requests,
    releaseSlow() {
      if (slowHold) {
        const fn = slowHold;
        slowHold = null;
        fn();
      }
    },
    async close() {
      this.releaseSlow();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}
