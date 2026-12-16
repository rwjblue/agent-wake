import { spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
export const pluginDir = path.resolve(here, "..", "plugin");
export const ptyHelper = path.resolve(here, "pty-tui.py");

export function resolveOpenCodeBin() {
  if (process.env.OPENCODE_BIN) return process.env.OPENCODE_BIN;
  const candidate = path.join(os.homedir(), ".opencode", "bin", "opencode");
  if (existsSync(candidate)) return candidate;
  return "opencode";
}

export function createProfile(prefix, providerBaseURL, extraConfig = {}) {
  const root = mkdtempSync(path.join(os.tmpdir(), prefix));
  const home = path.join(root, "home");
  const configRoot = path.join(root, "config");
  const opencodeConfigDir = path.join(configRoot, "opencode");
  const workDir = path.join(root, "work");
  const tracePath = path.join(root, "trace.jsonl");
  mkdirSync(home, { recursive: true });
  mkdirSync(opencodeConfigDir, { recursive: true });
  mkdirSync(workDir, { recursive: true });

  const config = {
    model: "mock-local/mock-model",
    plugins: [pluginDir],
    providers: {
      "mock-local": {
        package: "@opencode/ai/providers/openai-compatible",
        settings: { baseURL: providerBaseURL, apiKey: "mock-key-not-a-secret" },
        models: {
          "mock-model": { name: "Mock Local Model" },
        },
      },
    },
    ...extraConfig,
  };
  writeFileSync(path.join(opencodeConfigDir, "opencode.json"), JSON.stringify(config, null, 2));

  const password = "probe-disposable-password";
  const env = {
    ...process.env,
    HOME: home,
    XDG_CONFIG_HOME: configRoot,
    XDG_DATA_HOME: path.join(root, "data"),
    XDG_STATE_HOME: path.join(root, "state"),
    XDG_CACHE_HOME: path.join(root, "cache"),
    OPENCODE_PASSWORD: password,
    AW_PROBE_TRACE: tracePath,
  };

  return {
    root,
    home,
    workDir,
    tracePath,
    password,
    authHeader: "Basic " + Buffer.from(`opencode:${password}`).toString("base64"),
    env,
    readTrace() {
      if (!existsSync(tracePath)) return [];
      return readFileSync(tracePath, "utf8")
        .trim()
        .split("\n")
        .filter(Boolean)
        .map((line) => JSON.parse(line));
    },
    cleanup() {
      rmSync(root, { recursive: true, force: true });
    },
  };
}

export async function startServer(profile, port, extraEnv = {}) {
  const bin = resolveOpenCodeBin();
  const proc = spawn(bin, ["serve", "--hostname", "127.0.0.1", "--port", String(port)], {
    cwd: profile.workDir,
    env: { ...profile.env, ...extraEnv },
  });
  let stderr = "";
  proc.stderr.on("data", (d) => {
    stderr += d;
  });
  const baseUrl = `http://127.0.0.1:${port}`;
  for (let i = 0; i < 80; i++) {
    try {
      const r = await fetch(`${baseUrl}/api/info`, {
        headers: { authorization: profile.authHeader },
      });
      if (r.ok) {
        return {
          baseUrl,
          port,
          proc,
          getStderr: () => stderr,
          async api(method, apiPath, body) {
            const res = await fetch(`${baseUrl}${apiPath}`, {
              method,
              headers: {
                authorization: profile.authHeader,
                "x-opencode-directory": profile.workDir,
                ...(body !== undefined ? { "content-type": "application/json" } : {}),
              },
              body: body !== undefined ? JSON.stringify(body) : undefined,
            });
            const text = await res.text();
            let json;
            try {
              json = text ? JSON.parse(text) : null;
            } catch {
              json = text;
            }
            return { status: res.status, ok: res.ok, json };
          },
          async rpc(method, input) {
            return this.api("POST", `/api/rpc/aw-probe/${method}`, { input });
          },
          async stop() {
            if (proc.exitCode === null) {
              proc.kill("SIGTERM");
              await new Promise((r) => proc.once("close", r));
            }
          },
        };
      }
    } catch {}
    await new Promise((r) => setTimeout(r, 100));
  }
  proc.kill("SIGKILL");
  throw new Error(`OpenCode server failed to start on port ${port}: ${stderr}`);
}

export async function waitFor(fn, timeoutMs = 10_000, intervalMs = 50, label = "condition") {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await fn();
    if (value) return value;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
}

export async function waitForSessionIdle(server, sessionID, minIdleMs = 0) {
  return waitFor(
    async () => {
      const r = await server.api("GET", `/api/session/${sessionID}`);
      if (!r.ok) return false;
      const t = r.json?.data?.time;
      if (!t || typeof t.idle !== "number") return false;
      if (t.busy !== undefined && t.idle < t.busy) return false;
      if (t.idle <= minIdleMs) return false;
      return r.json.data;
    },
    10_000,
    50,
    `session ${sessionID} idle > ${minIdleMs}`,
  );
}
