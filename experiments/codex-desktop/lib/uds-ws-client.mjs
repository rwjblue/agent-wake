import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';

export function resolveCodexBin() {
  return process.env.CODEX_BIN || 'codex';
}

export function createDisposableHome(prefix = 'agent-wake-codex-probe-') {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  const workdir = path.join(dir, 'workspace');
  fs.mkdirSync(workdir, { recursive: true });
  return {
    codexHome: dir,
    workdir,
    cleanup() {
      fs.rmSync(dir, { recursive: true, force: true });
    },
  };
}

export function writeMockProviderConfig(codexHome, baseUrl, extraConfig = '') {
  const config = `
model_provider = "mock_local"
model = "mock-codex-model"
approval_policy = "never"
sandbox_mode = "read-only"

[model_providers.mock_local]
name = "Local Mock Responses API"
base_url = "${baseUrl}"
env_key = "MOCK_OPENAI_API_KEY"
wire_api = "responses"
${extraConfig}
`.trimStart();
  fs.writeFileSync(path.join(codexHome, 'config.toml'), config, 'utf8');
}

export async function startMockResponsesServer() {
  const receivedRequests = [];
  let responsePlan = [];
  let reqCounter = 0;

  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const rawBody = Buffer.concat(chunks).toString('utf8');
    let jsonBody = null;
    try {
      jsonBody = rawBody ? JSON.parse(rawBody) : null;
    } catch {
      jsonBody = null;
    }

    const idx = ++reqCounter;
    const entry = {
      index: idx,
      method: req.method,
      url: req.url,
      headers: {
        turnMetadata: req.headers['x-codex-turn-metadata'] || null,
      },
      body: jsonBody,
      receivedAt: new Date().toISOString(),
    };
    receivedRequests.push(entry);

    const isResponsesPost = req.method === 'POST' && req.url && req.url.includes('/responses');
    const plan =
      isResponsesPost && responsePlan.length > 0
        ? responsePlan.shift()
        : { text: `mock-reply-${idx}` };

    if (plan.status && plan.status >= 400) {
      res.writeHead(plan.status, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          error: {
            message: plan.errorMessage || `Simulated HTTP ${plan.status}`,
            type: 'server_error',
          },
        }),
      );
      return;
    }

    res.writeHead(200, {
      'content-type': 'text/event-stream',
      'cache-control': 'no-cache',
      connection: 'keep-alive',
    });

    const respId = `resp_mock_${idx}`;
    const itemId = `msg_mock_${idx}`;
    const text = plan.text ?? `mock-reply-${idx}`;

    const writeEvent = (payload) => {
      res.write(`data: ${JSON.stringify(payload)}\n\n`);
    };

    writeEvent({
      type: 'response.created',
      response: { id: respId, object: 'response', status: 'in_progress', output: [] },
    });

    if (plan.onCreated) {
      plan.onCreated(entry);
    }

    if (plan.holdPromise) {
      await plan.holdPromise;
    }

    const messageItem = {
      id: itemId,
      type: 'message',
      role: 'assistant',
      status: 'completed',
      content: [{ type: 'output_text', text, annotations: [] }],
    };

    writeEvent({
      type: 'response.output_item.added',
      output_index: 0,
      item: { ...messageItem, status: 'in_progress', content: [] },
    });
    writeEvent({
      type: 'response.output_text.delta',
      item_id: itemId,
      output_index: 0,
      content_index: 0,
      delta: text,
    });
    writeEvent({
      type: 'response.output_item.done',
      output_index: 0,
      item: messageItem,
    });
    writeEvent({
      type: 'response.completed',
      response: {
        id: respId,
        object: 'response',
        status: 'completed',
        output: [messageItem],
        usage: {
          input_tokens: 10,
          output_tokens: 5,
          total_tokens: 15,
        },
      },
    });
    res.end();
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();

  return {
    baseUrl: `http://127.0.0.1:${port}/v1`,
    receivedRequests,
    enqueuePlan(plan) {
      responsePlan.push(plan);
    },
    async close() {
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

export async function waitForSocket(socketPath, timeoutMs = 10000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (fs.existsSync(socketPath)) {
      try {
        await new Promise((resolve, reject) => {
          const s = net.createConnection(socketPath, () => {
            s.destroy();
            resolve();
          });
          s.on('error', reject);
        });
        return;
      } catch {
        // retry until listening
      }
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`Timed out waiting for socket ${socketPath}`);
}

export function findResponsesRequestWithMarker(receivedRequests, marker, sinceIndex = 0) {
  for (let i = sinceIndex; i < receivedRequests.length; i++) {
    const req = receivedRequests[i];
    if (req.method !== 'POST' || !req.url || !req.url.includes('/responses')) continue;
    const serializedInput = JSON.stringify(req.body?.input || []);
    if (!serializedInput.includes(marker)) continue;
    let turnMetadata = null;
    if (req.headers?.turnMetadata) {
      try {
        turnMetadata = JSON.parse(req.headers.turnMetadata);
      } catch {
        turnMetadata = null;
      }
    }
    return { request: req, turnMetadata };
  }
  return null;
}

export function spawnAppServer({
  codexBin,
  codexHome,
  socketPath = null,
  listenUrl = null,
  cwd,
  globalArgs = [],
  extraArgs = [],
}) {
  const stderr = [];
  const effectiveListen = listenUrl ?? `unix://${socketPath}`;
  const child = spawn(
    codexBin,
    [...globalArgs, 'app-server', ...extraArgs, '--listen', effectiveListen],
    {
    cwd,
    env: {
      ...process.env,
      CODEX_HOME: codexHome,
      MOCK_OPENAI_API_KEY: 'sk-mock-local-zero-spend',
      NO_COLOR: '1',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  child.stderr.on('data', (d) => stderr.push(d.toString('utf8')));
  child.stdout.on('data', (d) => stderr.push(d.toString('utf8')));

  return {
    child,
    getLogs: () => stderr.join(''),
    async stop() {
      if (child.exitCode !== null) return;
      child.kill('SIGTERM');
      await new Promise((resolve) => {
        const timer = setTimeout(() => {
          try {
            child.kill('SIGKILL');
          } catch {
            // ignore
          }
          resolve();
        }, 3000);
        child.once('exit', () => {
          clearTimeout(timer);
          resolve();
        });
      });
    },
  };
}

function encodeWsTextFrame(text) {
  const payload = Buffer.from(text, 'utf8');
  const mask = crypto.randomBytes(4);
  let header;
  if (payload.length < 126) {
    header = Buffer.alloc(6);
    header[0] = 0x81; // FIN + text frame
    header[1] = 0x80 | payload.length;
    mask.copy(header, 2);
  } else if (payload.length < 65536) {
    header = Buffer.alloc(8);
    header[0] = 0x81;
    header[1] = 0x80 | 126;
    header.writeUInt16BE(payload.length, 2);
    mask.copy(header, 4);
  } else {
    header = Buffer.alloc(14);
    header[0] = 0x81;
    header[1] = 0x80 | 127;
    header.writeBigUInt64BE(BigInt(payload.length), 2);
    mask.copy(header, 10);
  }
  const masked = Buffer.alloc(payload.length);
  for (let i = 0; i < payload.length; i++) {
    masked[i] = payload[i] ^ mask[i & 3];
  }
  return Buffer.concat([header, masked]);
}

function encodeWsPongFrame(payload) {
  const mask = crypto.randomBytes(4);
  const header = Buffer.alloc(6);
  header[0] = 0x8a; // FIN + pong
  header[1] = 0x80 | payload.length;
  mask.copy(header, 2);
  const masked = Buffer.alloc(payload.length);
  for (let i = 0; i < payload.length; i++) {
    masked[i] = payload[i] ^ mask[i & 3];
  }
  return Buffer.concat([header, masked]);
}

export class UdsWsJsonRpcClient {
  constructor(socketPath) {
    this.socketPath = socketPath;
    this.socket = null;
    this.nextId = 1;
    this.pending = new Map();
    this.notifications = [];
    this.waiters = [];
    this.buffer = Buffer.alloc(0);
    this.closed = false;
  }

  async connect() {
    const key = crypto.randomBytes(16).toString('base64');
    await new Promise((resolve, reject) => {
      const sock = net.createConnection(this.socketPath);
      this.socket = sock;
      let upgraded = false;
      let handshakeBuf = Buffer.alloc(0);

      const onData = (chunk) => {
        if (!upgraded) {
          handshakeBuf = Buffer.concat([handshakeBuf, chunk]);
          const sep = handshakeBuf.indexOf('\r\n\r\n');
          if (sep === -1) return;
          const headerText = handshakeBuf.subarray(0, sep).toString('utf8');
          if (!headerText.startsWith('HTTP/1.1 101')) {
            reject(new Error(`WebSocket upgrade failed: ${headerText.split('\r\n')[0]}`));
            sock.destroy();
            return;
          }
          upgraded = true;
          const remainder = handshakeBuf.subarray(sep + 4);
          handshakeBuf = Buffer.alloc(0);
          if (remainder.length > 0) this._onWsBytes(remainder);
          resolve();
          return;
        }
        this._onWsBytes(chunk);
      };

      sock.on('data', onData);
      sock.on('error', (err) => {
        if (!upgraded) reject(err);
      });
      sock.on('close', () => {
        this.closed = true;
        for (const [, p] of this.pending) {
          p.reject(new Error('WebSocket closed before response'));
        }
        this.pending.clear();
      });

      sock.on('connect', () => {
        const req = [
          'GET / HTTP/1.1',
          'Host: localhost',
          'Upgrade: websocket',
          'Connection: Upgrade',
          `Sec-WebSocket-Key: ${key}`,
          'Sec-WebSocket-Version: 13',
          '',
          '',
        ].join('\r\n');
        sock.write(req);
      });
    });
  }

  _onWsBytes(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    while (this.buffer.length >= 2) {
      const b0 = this.buffer[0];
      const b1 = this.buffer[1];
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let payloadLen = b1 & 0x7f;
      let offset = 2;

      if (payloadLen === 126) {
        if (this.buffer.length < 4) return;
        payloadLen = this.buffer.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (this.buffer.length < 10) return;
        payloadLen = Number(this.buffer.readBigUInt64BE(2));
        offset = 10;
      }

      const maskLen = masked ? 4 : 0;
      if (this.buffer.length < offset + maskLen + payloadLen) return;

      let payload = this.buffer.subarray(offset + maskLen, offset + maskLen + payloadLen);
      if (masked) {
        const mask = this.buffer.subarray(offset, offset + 4);
        const unmasked = Buffer.alloc(payloadLen);
        for (let i = 0; i < payloadLen; i++) unmasked[i] = payload[i] ^ mask[i & 3];
        payload = unmasked;
      }
      this.buffer = this.buffer.subarray(offset + maskLen + payloadLen);

      if (opcode === 0x9) {
        // ping -> pong
        this.socket.write(encodeWsPongFrame(payload));
        continue;
      }
      if (opcode === 0x8) {
        this.socket.end();
        return;
      }
      if (opcode === 0x1) {
        const msg = JSON.parse(payload.toString('utf8'));
        this._handleMessage(msg);
      }
    }
  }

  _handleMessage(msg) {
    if (Object.prototype.hasOwnProperty.call(msg, 'id') && !msg.method) {
      const waiter = this.pending.get(msg.id);
      if (waiter) {
        this.pending.delete(msg.id);
        if (msg.error) waiter.reject(Object.assign(new Error(msg.error.message), { rpcError: msg.error }));
        else waiter.resolve(msg.result);
      }
      return;
    }

    const entry = { receivedAt: Date.now(), msg };
    this.notifications.push(entry);
    for (let i = this.waiters.length - 1; i >= 0; i--) {
      const w = this.waiters[i];
      if (w.predicate(entry)) {
        this.waiters.splice(i, 1);
        clearTimeout(w.timer);
        w.resolve(entry);
      }
    }
  }

  request(method, params = undefined, timeoutMs = 15000) {
    const id = this.nextId++;
    const payload = params === undefined ? { id, method } : { id, method, params };
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`RPC timeout for ${method} (id=${id})`));
      }, timeoutMs);
      this.pending.set(id, {
        resolve: (v) => {
          clearTimeout(timer);
          resolve(v);
        },
        reject: (e) => {
          clearTimeout(timer);
          reject(e);
        },
      });
      this.socket.write(encodeWsTextFrame(JSON.stringify(payload)));
    });
  }

  notify(method, params = undefined) {
    const payload = params === undefined ? { method } : { method, params };
    this.socket.write(encodeWsTextFrame(JSON.stringify(payload)));
  }

  async initialize({
    name,
    version = '0.1.0',
    experimentalApi = true,
    requiredHumanApproval = false,
  }) {
    const capabilities = experimentalApi
      ? { experimentalApi: true, requiredHumanApproval }
      : { experimentalApi: false };
    const result = await this.request('initialize', {
      clientInfo: { name, version },
      capabilities,
    });
    this.notify('initialized');
    return result;
  }

  waitForNotification(predicate, timeoutMs = 15000, sinceIndex = 0) {
    for (let i = sinceIndex; i < this.notifications.length; i++) {
      if (predicate(this.notifications[i])) {
        return Promise.resolve(this.notifications[i]);
      }
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = this.waiters.findIndex((w) => w.timer === timer);
        if (idx !== -1) this.waiters.splice(idx, 1);
        reject(new Error(`Timed out waiting for notification after ${timeoutMs}ms`));
      }, timeoutMs);
      this.waiters.push({ predicate, resolve, timer });
    });
  }

  close() {
    if (this.socket && !this.socket.destroyed) {
      this.socket.destroy();
    }
  }
}
