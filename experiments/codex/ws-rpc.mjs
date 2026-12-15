import crypto from "node:crypto";
import net from "node:net";
import { spawn } from "node:child_process";
import readline from "node:readline";

const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

function encodeClientFrame(opcode, payloadBuf) {
  const len = payloadBuf.length;
  const maskKey = crypto.randomBytes(4);
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = 0x80 | len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 0x80 | 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 0x80 | 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  const masked = Buffer.alloc(len);
  for (let i = 0; i < len; i += 1) {
    masked[i] = payloadBuf[i] ^ maskKey[i & 3];
  }
  return Buffer.concat([header, maskKey, masked]);
}

class RawWebSocket {
  constructor(socket, initialBuffer) {
    this.socket = socket;
    this.buf = initialBuffer;
    this.fragments = [];
    this.onMessage = null;
    this.onClose = null;
    this.closed = false;

    socket.on("data", (chunk) => {
      this.buf = Buffer.concat([this.buf, chunk]);
      this.#drain();
    });
    socket.on("close", () => {
      this.closed = true;
      this.onClose?.();
    });
    socket.on("error", () => {
      this.closed = true;
      this.onClose?.();
    });
    if (this.buf.length > 0) this.#drain();
  }

  sendText(text) {
    if (this.closed) throw new Error("websocket closed");
    this.socket.write(encodeClientFrame(0x1, Buffer.from(text, "utf8")));
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    try {
      this.socket.write(encodeClientFrame(0x8, Buffer.alloc(0)));
    } catch {
      // ignore
    }
    this.socket.end();
  }

  #drain() {
    while (this.buf.length >= 2) {
      const b0 = this.buf[0];
      const b1 = this.buf[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (this.buf.length < 4) return;
        len = this.buf.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (this.buf.length < 10) return;
        len = Number(this.buf.readBigUInt64BE(2));
        offset = 10;
      }
      const maskLen = masked ? 4 : 0;
      if (this.buf.length < offset + maskLen + len) return;
      let payload = this.buf.subarray(offset + maskLen, offset + maskLen + len);
      if (masked) {
        const key = this.buf.subarray(offset, offset + 4);
        const copy = Buffer.alloc(len);
        for (let i = 0; i < len; i += 1) copy[i] = payload[i] ^ key[i & 3];
        payload = copy;
      } else {
        payload = Buffer.from(payload);
      }
      this.buf = this.buf.subarray(offset + maskLen + len);

      if (opcode === 0x8) {
        this.close();
        return;
      }
      if (opcode === 0x9) {
        this.socket.write(encodeClientFrame(0xa, payload));
        continue;
      }
      if (opcode === 0xa) continue;
      if (opcode === 0x1 || opcode === 0x0) {
        this.fragments.push(payload);
        if (fin) {
          const full = Buffer.concat(this.fragments).toString("utf8");
          this.fragments = [];
          this.onMessage?.(full);
        }
      }
    }
  }
}

async function connectRawWebSocket(connectOpts, hostHeader = "localhost", path = "/") {
  const key = crypto.randomBytes(16).toString("base64");
  const expectedAccept = crypto
    .createHash("sha1")
    .update(key + WS_GUID)
    .digest("base64");

  return await new Promise((resolve, reject) => {
    const socket = net.createConnection(connectOpts);
    let headBuf = Buffer.alloc(0);
    const onError = (err) => reject(err);
    socket.once("error", onError);
    socket.once("connect", () => {
      const req = [
        `GET ${path} HTTP/1.1`,
        `Host: ${hostHeader}`,
        "Upgrade: websocket",
        "Connection: Upgrade",
        `Sec-WebSocket-Key: ${key}`,
        "Sec-WebSocket-Version: 13",
        "",
        "",
      ].join("\r\n");
      socket.write(req);
    });
    const onData = (chunk) => {
      headBuf = Buffer.concat([headBuf, chunk]);
      const idx = headBuf.indexOf("\r\n\r\n");
      if (idx === -1) return;
      socket.off("data", onData);
      socket.off("error", onError);
      const headerText = headBuf.subarray(0, idx).toString("utf8");
      const rest = headBuf.subarray(idx + 4);
      const firstLine = headerText.split("\r\n")[0] || "";
      if (!firstLine.includes("101")) {
        socket.destroy();
        reject(new Error(`WebSocket upgrade failed: ${firstLine}`));
        return;
      }
      if (!headerText.includes(expectedAccept)) {
        socket.destroy();
        reject(new Error("WebSocket Sec-WebSocket-Accept mismatch"));
        return;
      }
      resolve(new RawWebSocket(socket, rest));
    };
    socket.on("data", onData);
  });
}

export class AppServerRpcClient {
  constructor(sendLine, closeFn) {
    this._sendLine = sendLine;
    this._closeFn = closeFn;
    this._nextId = 1;
    this._pending = new Map();
    this.notifications = [];
    this.serverRequests = [];
    this._waiters = [];
    this.closed = false;
  }

  _handleMessage(raw) {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }
    const stamped = { atMs: Date.now(), msg };
    if (msg.id !== undefined && msg.method !== undefined) {
      this.serverRequests.push(stamped);
      this._notifyWaiters();
      return;
    }
    if (msg.id !== undefined) {
      const entry = this._pending.get(msg.id);
      if (entry) {
        this._pending.delete(msg.id);
        if (msg.error) entry.reject(Object.assign(new Error(msg.error.message || "RPC error"), { rpcError: msg.error }));
        else entry.resolve(msg.result);
      }
      return;
    }
    if (msg.method !== undefined) {
      this.notifications.push(stamped);
      this._notifyWaiters();
    }
  }

  _handleClose() {
    this.closed = true;
    for (const entry of this._pending.values()) {
      entry.reject(new Error("RPC connection closed"));
    }
    this._pending.clear();
    this._notifyWaiters();
  }

  _notifyWaiters() {
    const remaining = [];
    for (const waiter of this._waiters) {
      if (waiter.check()) waiter.resolve();
      else remaining.push(waiter);
    }
    this._waiters = remaining;
  }

  request(method, params = {}, timeoutMs = 15_000) {
    const id = this._nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this._pending.delete(id);
        reject(new Error(`RPC timeout after ${timeoutMs}ms: ${method}`));
      }, timeoutMs);
      this._pending.set(id, {
        resolve: (v) => {
          clearTimeout(timer);
          resolve(v);
        },
        reject: (e) => {
          clearTimeout(timer);
          reject(e);
        },
      });
      this._sendLine(JSON.stringify({ method, id, params }));
    });
  }

  notify(method, params = {}) {
    this._sendLine(JSON.stringify({ method, params }));
  }

  respond(id, result) {
    this._sendLine(JSON.stringify({ id, result }));
  }

  async initialize({
    name = "agent-wake-probe",
    title = "Agent Wake Probe",
    version = "0.1.0",
    experimentalApi = true,
    requiredHumanApproval = false,
  } = {}) {
    const result = await this.request("initialize", {
      clientInfo: { name, title, version },
      capabilities: {
        experimentalApi,
        requiredHumanApproval,
      },
    });
    this.notify("initialized", {});
    return result;
  }

  async waitForNotification(predicate, timeoutMs = 15_000, fromIndex = 0) {
    const find = () => {
      for (let i = fromIndex; i < this.notifications.length; i += 1) {
        if (predicate(this.notifications[i].msg, i)) return this.notifications[i];
      }
      return null;
    };
    const immediate = find();
    if (immediate) return immediate;
    return await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Timed out waiting for notification (${timeoutMs}ms)`)), timeoutMs);
      this._waiters.push({
        check: () => {
          const hit = find();
          if (!hit) return false;
          clearTimeout(timer);
          resolve(hit);
          return true;
        },
        resolve: () => {},
      });
    });
  }

  async waitForServerRequest(predicate, timeoutMs = 15_000, fromIndex = 0) {
    const find = () => {
      for (let i = fromIndex; i < this.serverRequests.length; i += 1) {
        if (predicate(this.serverRequests[i].msg, i)) return this.serverRequests[i];
      }
      return null;
    };
    const immediate = find();
    if (immediate) return immediate;
    return await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Timed out waiting for server request (${timeoutMs}ms)`)), timeoutMs);
      this._waiters.push({
        check: () => {
          const hit = find();
          if (!hit) return false;
          clearTimeout(timer);
          resolve(hit);
          return true;
        },
        resolve: () => {},
      });
    });
  }

  close() {
    this._closeFn();
  }
}

export async function connectUnixAppServer(socketPath) {
  const ws = await connectRawWebSocket({ path: socketPath }, "localhost", "/");
  const client = new AppServerRpcClient(
    (line) => ws.sendText(line),
    () => ws.close(),
  );
  ws.onMessage = (text) => client._handleMessage(text);
  ws.onClose = () => client._handleClose();
  return client;
}

export async function connectTcpAppServer(host, port) {
  const ws = await connectRawWebSocket({ host, port }, `${host}:${port}`, "/");
  const client = new AppServerRpcClient(
    (line) => ws.sendText(line),
    () => ws.close(),
  );
  ws.onMessage = (text) => client._handleMessage(text);
  ws.onClose = () => client._handleClose();
  return client;
}

export function spawnStdioAppServer(codexBin, env, cwd) {
  const proc = spawn(codexBin, ["app-server", "--listen", "stdio://"], {
    cwd,
    env,
    stdio: ["pipe", "pipe", "pipe"],
  });
  const stderr = [];
  proc.stderr.on("data", (d) => stderr.push(d.toString("utf8")));
  const rl = readline.createInterface({ input: proc.stdout });
  const client = new AppServerRpcClient(
    (line) => proc.stdin.write(`${line}\n`),
    () => {
      try {
        proc.stdin.end();
      } catch {
        // ignore
      }
      proc.kill("SIGTERM");
    },
  );
  rl.on("line", (line) => client._handleMessage(line));
  proc.on("exit", () => client._handleClose());
  return { client, proc, stderr };
}
