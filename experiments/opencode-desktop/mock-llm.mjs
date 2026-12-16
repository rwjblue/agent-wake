import http from "node:http";

/**
 * Localhost-only OpenAI-compatible mock LLM server for deterministic, zero-spend
 * OpenCode experiments. Records every request and supports programmable behaviors
 * triggered by markers in the latest message:
 *   - `[ASK_PERMISSION]` -> emits a `shell` tool call to trigger a real pending permission
 *   - `[SLOW:<ms>]`      -> streams chunks over `<ms>` milliseconds so Stop/interrupt can race it
 *   - otherwise          -> replies with `MOCK_ACK:<latest marker or user text>`
 */
export async function startMockLlm(options = {}) {
  const host = options.host ?? "127.0.0.1";
  const port = options.port ?? 0;
  const requests = [];

  function extractText(content) {
    if (typeof content === "string") return content;
    if (Array.isArray(content)) {
      return content
        .map((part) => (typeof part === "string" ? part : part?.text ?? ""))
        .join("\n");
    }
    return "";
  }

  function findLatestPromptText(messages) {
    for (let i = messages.length - 1; i >= 0; i--) {
      const m = messages[i];
      if (m.role === "user") {
        return extractText(m.content);
      }
    }
    return "";
  }

  function hasToolResultAfterLastUser(messages) {
    for (let i = messages.length - 1; i >= 0; i--) {
      if (messages[i].role === "tool") return true;
      if (messages[i].role === "user") return false;
    }
    return false;
  }

  function sendSseChunk(res, obj) {
    res.write(`data: ${JSON.stringify(obj)}\n\n`);
  }

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url ?? "/", `http://${host}`);

    if (req.method === "GET" && url.pathname.endsWith("/models")) {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          object: "list",
          data: [{ id: "test-model", object: "model", created: 1700000000, owned_by: "mock" }],
        }),
      );
      return;
    }

    if (req.method === "POST" && url.pathname.endsWith("/chat/completions")) {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const raw = Buffer.concat(chunks).toString("utf8");
      let body;
      try {
        body = JSON.parse(raw);
      } catch {
        res.writeHead(400, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: "invalid json" }));
        return;
      }

      const messages = Array.isArray(body.messages) ? body.messages : [];
      const latestUserText = findLatestPromptText(messages);
      const afterTool = hasToolResultAfterLastUser(messages);
      const allUserTexts = messages
        .filter((m) => m.role === "user")
        .map((m) => extractText(m.content));
      const messageSummaries = messages.map((m) => ({
        role: String(m.role ?? ""),
        text: extractText(m.content),
      }));

      const record = {
        index: requests.length + 1,
        at: Date.now(),
        model: body.model,
        stream: Boolean(body.stream),
        messageCount: messages.length,
        roles: messages.map((m) => m.role),
        messages: messageSummaries,
        latestUserText,
        allUserTexts,
        afterTool,
        aborted: false,
      };
      requests.push(record);

      const id = `chatcmpl-mock-${record.index}`;
      const created = Math.floor(Date.now() / 1000);
      const model = body.model ?? "test-model";

      const askTool = !afterTool && latestUserText.includes("[ASK_PERMISSION]");
      const pullTool = !afterTool && latestUserText.includes("[PULL_TOOL]");
      const slowMatch = latestUserText.match(/\[SLOW:(\d+)\]/);
      const slowMs = !afterTool && slowMatch ? Math.min(Number(slowMatch[1]), 30_000) : 0;

      if (body.stream) {
        res.writeHead(200, {
          "content-type": "text/event-stream",
          "cache-control": "no-cache",
          connection: "keep-alive",
        });

        let closed = false;
        req.on("close", () => {
          if (!res.writableEnded) {
            closed = true;
            record.aborted = true;
          }
        });

        if (askTool || pullTool) {
          const toolName = pullTool
            ? "wake_probe_pull"
            : (body.tools ?? []).find((t) =>
                ["shell", "bash"].includes(t?.function?.name),
              )?.function?.name ?? "shell";
          const toolArgs = pullTool
            ? {}
            : {
                command: "echo wake-permission-probe",
                description: "Permission gate probe",
              };
          sendSseChunk(res, {
            id,
            object: "chat.completion.chunk",
            created,
            model,
            choices: [
              {
                index: 0,
                delta: {
                  role: "assistant",
                  content: null,
                  tool_calls: [
                    {
                      index: 0,
                      id: `call_mock_${record.index}`,
                      type: "function",
                      function: {
                        name: toolName,
                        arguments: JSON.stringify(toolArgs),
                      },
                    },
                  ],
                },
                finish_reason: null,
              },
            ],
          });
          sendSseChunk(res, {
            id,
            object: "chat.completion.chunk",
            created,
            model,
            choices: [{ index: 0, delta: {}, finish_reason: "tool_calls" }],
          });
          res.write("data: [DONE]\n\n");
          res.end();
          return;
        }

        const markerMatch = latestUserText.match(/MARKER:[A-Za-z0-9_:-]+/);
        const replyText = afterTool
          ? `MOCK_TOOL_DONE:${markerMatch ? markerMatch[0] : "ok"}`
          : `MOCK_ACK:${markerMatch ? markerMatch[0] : latestUserText.slice(0, 80)}`;

        sendSseChunk(res, {
          id,
          object: "chat.completion.chunk",
          created,
          model,
          choices: [{ index: 0, delta: { role: "assistant", content: "" }, finish_reason: null }],
        });

        if (slowMs > 0) {
          const steps = 10;
          const stepMs = Math.max(50, Math.floor(slowMs / steps));
          for (let s = 0; s < steps; s++) {
            await new Promise((r) => setTimeout(r, stepMs));
            if (closed || res.destroyed) return;
            sendSseChunk(res, {
              id,
              object: "chat.completion.chunk",
              created,
              model,
              choices: [
                {
                  index: 0,
                  delta: { content: s === 0 ? `${replyText} ` : "." },
                  finish_reason: null,
                },
              ],
            });
          }
        } else {
          sendSseChunk(res, {
            id,
            object: "chat.completion.chunk",
            created,
            model,
            choices: [{ index: 0, delta: { content: replyText }, finish_reason: null }],
          });
        }

        if (closed || res.destroyed) return;
        sendSseChunk(res, {
          id,
          object: "chat.completion.chunk",
          created,
          model,
          choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
          usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
        });
        res.write("data: [DONE]\n\n");
        res.end();
        return;
      }

      const markerMatch = latestUserText.match(/MARKER:[A-Za-z0-9_:-]+/);
      const replyText = `MOCK_ACK:${markerMatch ? markerMatch[0] : latestUserText.slice(0, 80)}`;
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          id,
          object: "chat.completion",
          created,
          model,
          choices: [
            {
              index: 0,
              message: { role: "assistant", content: replyText },
              finish_reason: "stop",
            },
          ],
          usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
        }),
      );
      return;
    }

    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: `unhandled ${req.method} ${url.pathname}` }));
  });

  await new Promise((resolve) => server.listen(port, host, resolve));
  const address = server.address();
  const baseUrl = `http://${host}:${address.port}/v1`;

  return {
    baseUrl,
    port: address.port,
    requests,
    close: () => new Promise((resolve) => server.close(resolve)),
  };
}
