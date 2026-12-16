import { createServer } from "node:http";

/**
 * Minimal local OpenAI-compatible SSE mock provider for OpenCode v2 probes.
 * Zero credentials, zero spend, deterministic replies, controllable delay & tool calls.
 */
export async function startMockProvider() {
  const requests = [];
  let mode = "ok"; // "ok" | "hold" | "bash_tool_once"
  let holdResolvers = [];

  const server = createServer((req, res) => {
    let raw = "";
    req.on("data", (chunk) => {
      raw += chunk;
    });
    req.on("end", async () => {
      const body = raw ? JSON.parse(raw) : null;
      const messages = Array.isArray(body?.messages) ? body.messages : [];
      const last = messages.at(-1);
      const isTitle =
        typeof last?.content === "string" && last.content.includes("Reply with only the title.");

      const extractText = (content) =>
        typeof content === "string"
          ? content
          : Array.isArray(content)
            ? content.map((p) => p?.text || "").join("")
            : "";

      const record = {
        index: requests.length + 1,
        ts: Date.now(),
        method: req.method,
        url: req.url,
        sessionHeader: req.headers["x-opencode-session-id"] || null,
        isTitle,
        messageCount: messages.length,
        lastRole: last?.role ?? null,
        lastText: extractText(last?.content),
        allRoles: messages.map((m) => m.role),
        allMessages: messages.map((m) => ({ role: m.role, text: extractText(m.content) })),
        toolNames: Array.isArray(body.tools) ? body.tools.map((t) => t?.function?.name).filter(Boolean) : [],
      };
      requests.push(record);

      // Never block auxiliary title generation requests.
      if (!isTitle && mode === "hold") {
        await new Promise((resolve) => {
          holdResolvers.push(resolve);
        });
      }

      const id = `chatcmpl-probe-${record.index}`;
      res.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-cache",
        connection: "keep-alive",
      });

      if (isTitle) {
        writeChunk(res, id, { role: "assistant", content: `Probe Session ${record.index}` }, null);
        writeChunk(res, id, {}, "stop", true);
        res.write("data: [DONE]\n\n");
        res.end();
        return;
      }

      if (mode === "shell_tool_once" && last?.role !== "tool") {
        mode = "ok";
        // Emit a shell tool call; with permission "ask" this triggers a pending approval prompt.
        writeChunk(
          res,
          id,
          {
            role: "assistant",
            tool_calls: [
              {
                index: 0,
                id: `call_probe_${record.index}`,
                type: "function",
                function: { name: "shell", arguments: JSON.stringify({ command: "echo PROBE_TOOL_OK" }) },
              },
            ],
          },
          null,
        );
        writeChunk(res, id, {}, "tool_calls", true);
        res.write("data: [DONE]\n\n");
        res.end();
        return;
      }

      const reply = `PROBE_ACK_${record.index}`;
      writeChunk(res, id, { role: "assistant", content: reply }, null);
      writeChunk(res, id, {}, "stop", true);
      res.write("data: [DONE]\n\n");
      res.end();
    });
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();

  return {
    port,
    baseURL: `http://127.0.0.1:${port}/v1`,
    requests,
    primaryRequests: () => requests.filter((r) => !r.isTitle),
    setMode(nextMode) {
      mode = nextMode;
    },
    releaseHold() {
      const pending = holdResolvers.splice(0);
      for (const resolve of pending) resolve();
    },
    close: () => new Promise((resolve) => server.close(() => resolve())),
  };
}

function writeChunk(res, id, delta, finish_reason, withUsage = false) {
  const payload = {
    id,
    object: "chat.completion.chunk",
    created: 1700000000,
    model: "mock-model",
    choices: [{ index: 0, delta, finish_reason }],
  };
  if (withUsage) {
    payload.usage = { prompt_tokens: 12, completion_tokens: 4, total_tokens: 16 };
  }
  res.write(`data: ${JSON.stringify(payload)}\n\n`);
}
