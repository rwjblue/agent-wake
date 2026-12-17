import http from "node:http";
import type { AddressInfo } from "node:net";

export interface MockToolCallSpec {
  id?: string;
  name: string;
  arguments?: Record<string, unknown> | string;
}

export interface MockResponseSpec {
  text?: string;
  toolCalls?: MockToolCallSpec[];
}

export interface MockRequestRecord {
  seq: number;
  url: string | undefined;
  model: unknown;
  messageCount: number;
  lastMessage: unknown;
  messages: unknown[];
}

export interface MockProvider {
  baseUrl: string;
  port: number;
  requests: MockRequestRecord[];
  setDelay(ms: number): void;
  setStatus(code: number): void;
  enqueueResponses(specs: Array<MockResponseSpec | ((record: MockRequestRecord) => MockResponseSpec)>): void;
  modelsConfig(): Record<string, unknown>;
  close(): Promise<void>;
}

export async function startMockProvider(options: { delayMs?: number; statusCode?: number } = {}): Promise<MockProvider> {
  const requests: MockRequestRecord[] = [];
  let delayMs = options.delayMs ?? 0;
  let statusCode = options.statusCode ?? 200;
  const scriptedResponses: Array<MockResponseSpec | ((record: MockRequestRecord) => MockResponseSpec)> = [];

  const server = http.createServer((req, res) => {
    let raw = "";
    req.on("data", (chunk: Buffer | string) => {
      raw += chunk;
    });
    req.on("end", async () => {
      let parsed: Record<string, unknown> = {};
      try {
        parsed = JSON.parse(raw) as Record<string, unknown>;
      } catch {
        parsed = { raw };
      }

      const seq = requests.length + 1;
      const messages = Array.isArray(parsed.messages) ? parsed.messages : [];
      const record: MockRequestRecord = {
        seq,
        url: req.url,
        model: parsed.model,
        messageCount: messages.length,
        lastMessage: messages.at(-1),
        messages,
      };
      requests.push(record);

      if (delayMs > 0) {
        const closed = new Promise<string>((resolve) => res.once("close", () => resolve("closed")));
        const timer = new Promise<string>((resolve) => setTimeout(() => resolve("done"), delayMs));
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
            arguments:
              typeof tc.arguments === "string"
                ? tc.arguments
                : JSON.stringify(tc.arguments ?? {}),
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

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const address = server.address() as AddressInfo;
  const baseUrl = `http://127.0.0.1:${address.port}/v1`;

  return {
    baseUrl,
    port: address.port,
    requests,
    setDelay(ms: number) {
      delayMs = ms;
    },
    setStatus(code: number) {
      statusCode = code;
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
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
