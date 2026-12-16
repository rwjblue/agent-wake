import http from "node:http";

/**
 * Minimal local loopback OpenAI-completions SSE server for zero-credential,
 * zero-spend Pi runtime probes. Records sanitized request summaries only.
 */
export async function startMockProvider(options = {}) {
  const requests = [];
  let delayMs = options.delayMs ?? 0;
  let statusCode = options.statusCode ?? 200;
  let nextHandler = undefined;
  const scriptedResponses = [];

  const server = http.createServer((req, res) => {
    let raw = "";
    req.on("data", (chunk) => {
      raw += chunk;
    });
    req.on("end", async () => {
      let parsed = {};
      try {
        parsed = JSON.parse(raw);
      } catch {
        parsed = { raw };
      }

      const seq = requests.length + 1;
      const messages = Array.isArray(parsed.messages) ? parsed.messages : [];
      const record = {
        seq,
        url: req.url,
        model: parsed.model,
        messageCount: messages.length,
        lastMessage: messages.at(-1),
        messages,
      };
      requests.push(record);

      if (nextHandler) {
        const handler = nextHandler;
        nextHandler = undefined;
        await handler(record, req, res);
        return;
      }

      if (delayMs > 0) {
        const closed = new Promise((resolve) => res.once("close", () => resolve("closed")));
        const timer = new Promise((resolve) => setTimeout(() => resolve("done"), delayMs));
        const outcome = await Promise.race([closed, timer]);
        if (outcome === "closed" || res.destroyed) return;
      }

      if (statusCode !== 200) {
        res.writeHead(statusCode, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: { message: `mock error ${statusCode}` } }));
        return;
      }

      const scripted = scriptedResponses.length > 0 ? scriptedResponses.shift() : undefined;
      const responseSpec = typeof scripted === "function" ? scripted(record) : scripted;

      res.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-cache",
      });
      const id = `chatcmpl-mock-${seq}`;

      if (responseSpec?.toolCalls?.length) {
        const toolCalls = responseSpec.toolCalls.map((tc, index) => ({
          index,
          id: tc.id ?? `call_mock_${seq}_${index}`,
          type: "function",
          function: {
            name: tc.name,
            arguments: typeof tc.arguments === "string" ? tc.arguments : JSON.stringify(tc.arguments ?? {}),
          },
        }));
        const chunk1 = {
          id,
          object: "chat.completion.chunk",
          created: 1700000000,
          model: parsed.model ?? "mock-model",
          choices: [{ index: 0, delta: { role: "assistant", tool_calls: toolCalls }, finish_reason: null }],
        };
        const chunk2 = {
          id,
          object: "chat.completion.chunk",
          created: 1700000000,
          model: parsed.model ?? "mock-model",
          choices: [{ index: 0, delta: {}, finish_reason: "tool_calls" }],
          usage: { prompt_tokens: 10, completion_tokens: 6, total_tokens: 16 },
        };
        res.write(`data: ${JSON.stringify(chunk1)}\n\n`);
        res.write(`data: ${JSON.stringify(chunk2)}\n\n`);
        res.write("data: [DONE]\n\n");
        res.end();
        return;
      }

      const replyText = responseSpec?.text ?? `MOCK-REPLY-${seq}`;
      const chunk1 = {
        id,
        object: "chat.completion.chunk",
        created: 1700000000,
        model: parsed.model ?? "mock-model",
        choices: [{ index: 0, delta: { role: "assistant", content: replyText }, finish_reason: null }],
      };
      const chunk2 = {
        id,
        object: "chat.completion.chunk",
        created: 1700000000,
        model: parsed.model ?? "mock-model",
        choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
        usage: { prompt_tokens: 10, completion_tokens: 4, total_tokens: 14 },
      };
      res.write(`data: ${JSON.stringify(chunk1)}\n\n`);
      res.write(`data: ${JSON.stringify(chunk2)}\n\n`);
      res.write("data: [DONE]\n\n");
      res.end();
    });
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  const baseUrl = `http://127.0.0.1:${address.port}/v1`;

  return {
    baseUrl,
    port: address.port,
    requests,
    setDelay(ms) {
      delayMs = ms;
    },
    setStatus(code) {
      statusCode = code;
    },
    onNextRequest(fn) {
      nextHandler = fn;
    },
    enqueueResponses(specs) {
      scriptedResponses.push(...specs);
    },
    modelsConfig() {
      return {
        providers: {
          mock: {
            baseUrl,
            api: "openai-completions",
            apiKey: "dummy-local-key",
            models: [{ id: "mock-model" }],
          },
        },
      };
    },
    async close() {
      server.closeAllConnections?.();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}
