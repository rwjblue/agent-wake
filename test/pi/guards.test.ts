import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { closeSync, existsSync, mkdtempSync, openSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test } from "node:test";
import {
  classifyWakeTurnOutcome,
  computeNextRefreshDelayMs,
  consumerIdForSession,
  formatForkExplanation,
  formatStopControlHint,
  formatTransientWakeContent,
  formatUnsavedSessionGuidance,
  hostProfileForSessionFile,
  parseRelativeDurationSeconds,
  parseScheduleArg,
  parseWakeNoticeDetails,
  payloadContainsNonce,
  readEditorDraft,
  sanitizeTerminalText,
} from "../../packages/pi/guards.ts";
import {
  AgentWakeClient,
  AgentWakeError,
  buildChildEnv,
  clientConfigFromEnv,
  detectTerminalSurface,
} from "../../packages/pi/client.ts";
import {
  PiSessionSharedLock,
  exclusionKeyForSessionFile,
  verifyInheritedFlockFd,
} from "../../packages/pi/lock.ts";

test("consumerIdForSession preserves valid UUIDs and hashes unsafe IDs", () => {
  assert.equal(
    consumerIdForSession("550e8400-e29b-41d4-a716-446655440000"),
    "pi:550e8400-e29b-41d4-a716-446655440000",
  );
  const hashed = consumerIdForSession("unsafe/session id with spaces");
  assert.match(hashed, /^pi:sha256:[0-9a-f]{32}$/);
});

test("hostProfileForSessionFile is deterministic per canonical parent directory", () => {
  const a = hostProfileForSessionFile("/tmp/aw-test-dir-a/session-1.jsonl");
  const b = hostProfileForSessionFile("/tmp/aw-test-dir-a/session-2.jsonl");
  const c = hostProfileForSessionFile("/tmp/aw-test-dir-b/session-1.jsonl");
  assert.equal(a, b);
  assert.notEqual(a, c);
  assert.match(a, /^pi-dir:[0-9a-f]{24}$/);
});

test("parseRelativeDurationSeconds and parseScheduleArg parse relative and RFC 3339 inputs", () => {
  assert.equal(parseRelativeDurationSeconds("0s"), 0);
  assert.equal(parseRelativeDurationSeconds("5s"), 5);
  assert.equal(parseRelativeDurationSeconds("1h30m"), 5400);
  assert.equal(parseRelativeDurationSeconds("-5s"), undefined);
  assert.equal(parseRelativeDurationSeconds("5"), undefined);

  assert.deepEqual(parseScheduleArg("15m"), { kind: "relative", delay_seconds: 900 });
  assert.deepEqual(parseScheduleArg("2026-12-17T18:00:00Z"), {
    kind: "absolute",
    fire_at: "2026-12-17T18:00:00Z",
  });
  assert.equal(parseScheduleArg("2026-12-17T18:00:00"), undefined);
  assert.equal(parseScheduleArg("not-a-time"), undefined);
});

test("payloadContainsNonce detects wake_nonce across provider payload shapes and handles cycles", () => {
  const nonce = "wn_abc123456789";
  const tagged = formatTransientWakeContent("Agent Wake notice", nonce);

  assert.equal(payloadContainsNonce({ messages: [{ role: "user", content: tagged }] }, nonce), true);
  assert.equal(
    payloadContainsNonce(
      { input: [{ role: "user", content: [{ type: "input_text", text: tagged }] }] },
      nonce,
    ),
    true,
  );
  assert.equal(
    payloadContainsNonce({ contents: [{ parts: [{ text: tagged }] }] }, nonce),
    true,
  );
  assert.equal(
    payloadContainsNonce({ context: { messages: [{ content: [{ type: "text", text: tagged }] }] } }, nonce),
    true,
  );
  assert.equal(
    payloadContainsNonce({ messages: [{ role: "user", content: "unrelated prompt" }] }, nonce),
    false,
  );

  const cyclic: Record<string, unknown> = { messages: [] };
  (cyclic.messages as unknown[]).push(cyclic);
  assert.equal(payloadContainsNonce(cyclic, nonce), false);

  // Long chat histories must not exhaust the scan budget before reaching the trailing wake notice.
  const longHistory = Array.from({ length: 20_000 }, (_, i) => ({
    role: "user",
    content: [{ type: "text", text: `history-${i}` }],
  }));
  longHistory.push({
    role: "user",
    content: [{ type: "text", text: tagged }],
  });
  assert.equal(payloadContainsNonce({ messages: longHistory }, nonce), true);
});

test("readEditorDraft fails closed when getEditorText throws or returns non-string", () => {
  assert.deepEqual(readEditorDraft({ getEditorText: () => "" }), { ok: true, text: "" });
  assert.deepEqual(readEditorDraft({ getEditorText: () => "draft" }), { ok: true, text: "draft" });
  assert.deepEqual(
    readEditorDraft({
      getEditorText: () => {
        throw new Error("editor unavailable");
      },
    }),
    { ok: false },
  );
  assert.deepEqual(
    readEditorDraft({
      getEditorText: () => undefined as unknown as string,
    }),
    { ok: false },
  );
});

test("parseWakeNoticeDetails validates v1 notice metadata strictly", () => {
  assert.deepEqual(
    parseWakeNoticeDetails({
      version: 1,
      attemptId: "att_1",
      consumerId: "pi:abc",
      sessionId: "abc",
      deliveryIds: [1, 2],
    }),
    {
      version: 1,
      attemptId: "att_1",
      consumerId: "pi:abc",
      sessionId: "abc",
      deliveryIds: [1, 2],
    },
  );
  assert.equal(parseWakeNoticeDetails({ version: 2, attemptId: "att_1" }), undefined);
  assert.equal(
    parseWakeNoticeDetails({
      version: 1,
      attemptId: "att_1",
      consumerId: "pi:abc",
      sessionId: "abc",
      deliveryIds: [],
    }),
    undefined,
  );
});

test("unsaved, fork, and stop explanations are clear and actionable", () => {
  assert.match(
    formatUnsavedSessionGuidance({ kind: "unsaved_memory", sessionId: "s1" }),
    /--no-session/,
  );
  assert.match(
    formatUnsavedSessionGuidance({
      kind: "unsaved_pending",
      sessionId: "s2",
      sessionFile: "/tmp/s2.jsonl",
    }),
    /first message/,
  );
  assert.match(formatForkExplanation(), /Forked sessions/);
  assert.match(formatStopControlHint(), /\/agent-wake stop/);
});

test("sanitizeTerminalText strips ANSI/OSC escapes, controls, newlines, and truncates", () => {
  const nasty = "ok\u001b]52;c;cHduZWQ=\u0007\u001b[2J\u001b[Hspoofed\u202e line\nsecond\tline";
  const cleaned = sanitizeTerminalText(nasty, 200);
  assert.equal(cleaned.includes("\u001b"), false);
  assert.equal(cleaned.includes("\u0007"), false);
  assert.equal(cleaned.includes("\n"), false);
  assert.equal(cleaned.includes("\u202e"), false);
  assert.equal(cleaned, "ok spoofed line second line");

  const truncated = sanitizeTerminalText("a".repeat(50), 10);
  assert.equal(truncated.length, 10);
  assert.ok(truncated.endsWith("…"));
});

test("buildChildEnv scrubs inherited caller-identity env vars", () => {
  const env = buildChildEnv({
    PATH: "/usr/bin",
    AGENT_WAKE_STATE_DIR: "/tmp/state",
    AGENT_WAKE_AS_PRODUCER: "p",
    AGENT_WAKE_AS_BOUND_CALLER: "portable-mcp",
    AGENT_WAKE_AS_BOUND_ADAPTER: "a",
    AGENT_WAKE_BOUND_CONSUMER: "c",
    AGENT_WAKE_BOUND_HARNESS: "pi",
    AGENT_WAKE_BOUND_HOST_PROFILE: "hp",
    AGENT_WAKE_BOUND_SESSION_ID: "sid",
    AGENT_WAKE_RESUME_HANDOFF_TOKEN: "ho_secret",
    AGENT_WAKE_RESUME_ATTEMPT_ID: "attm_1",
    AGENT_WAKE_RESUME_TARGET_SESSION_ID: "sid",
    AGENT_WAKE_RESUME_EXCLUSION_KEY: "pi:key",
    AGENT_WAKE_RESUME_LOCK_HELD: "1",
  });
  assert.equal(env.PATH, "/usr/bin");
  assert.equal(env.AGENT_WAKE_STATE_DIR, "/tmp/state");
  for (const key of [
    "AGENT_WAKE_AS_PRODUCER",
    "AGENT_WAKE_AS_BOUND_CALLER",
    "AGENT_WAKE_AS_BOUND_ADAPTER",
    "AGENT_WAKE_BOUND_CONSUMER",
    "AGENT_WAKE_BOUND_HARNESS",
    "AGENT_WAKE_BOUND_HOST_PROFILE",
    "AGENT_WAKE_BOUND_SESSION_ID",
    "AGENT_WAKE_RESUME_HANDOFF_TOKEN",
    "AGENT_WAKE_RESUME_ATTEMPT_ID",
    "AGENT_WAKE_RESUME_TARGET_SESSION_ID",
    "AGENT_WAKE_RESUME_EXCLUSION_KEY",
    "AGENT_WAKE_RESUME_LOCK_HELD",
  ]) {
    assert.equal(key in env, false, `expected ${key} to be scrubbed`);
  }
});

test("AgentWakeClient rejects relative AGENT_WAKE_BIN paths", async () => {
  const client = new AgentWakeClient({ bin: "./relative/agent-wake", profile: "default" });
  await assert.rejects(
    () => client.schedulerStatus(),
    (err: unknown) => err instanceof AgentWakeError && err.code === "invalid_config",
  );
});

test("AgentWakeClient handles child stdin EPIPE cleanly when subprocess exits immediately", async () => {
  const falseBin = ["/bin/false", "/usr/bin/false"].find((p) => existsSync(p));
  assert.ok(falseBin, "expected /bin/false or /usr/bin/false to exist");
  const failClient = new AgentWakeClient({ bin: falseBin, profile: "default" });
  await assert.rejects(
    () => failClient.snapshot("pi:test-epipe"),
    (err: unknown) => err instanceof AgentWakeError && err.code === "cli_exec_failed",
  );
});

test("AgentWakeClient and clientConfigFromEnv resolve relative stateDir against launch cwd", () => {
  const direct = new AgentWakeClient({ bin: "agent-wake", stateDir: ".wake-state-direct", profile: "default" });
  assert.equal(direct.config.stateDir, resolve(".wake-state-direct"));

  const prev = process.env.AGENT_WAKE_STATE_DIR;
  try {
    process.env.AGENT_WAKE_STATE_DIR = ".wake-state-env";
    const cfg = clientConfigFromEnv();
    assert.equal(cfg.stateDir, resolve(".wake-state-env"));
  } finally {
    if (prev === undefined) delete process.env.AGENT_WAKE_STATE_DIR;
    else process.env.AGENT_WAKE_STATE_DIR = prev;
  }
});

test("computeNextRefreshDelayMs caps idle backoff and long poll intervals at heartbeat deadline", () => {
  const now = 10_000;
  // Default 1s poll + 15s lease (5s heartbeat) uses gentle 3s idle backoff.
  assert.equal(
    computeNextRefreshDelayMs({
      pollMs: 1_000,
      explicitPollMs: false,
      heartbeatIntervalMs: 5_000,
      hasAttachment: true,
      lastHeartbeatAt: now,
      now,
      unreadCount: 0,
      activeTimersCount: 0,
      hasInFlightAttempt: false,
      hasLastError: false,
      sessionLease: "owner",
    }),
    3_000,
  );

  // Short 2s lease (666ms heartbeat) caps default idle backoff so the lease never expires.
  assert.equal(
    computeNextRefreshDelayMs({
      pollMs: 1_000,
      explicitPollMs: false,
      heartbeatIntervalMs: 666,
      hasAttachment: true,
      lastHeartbeatAt: now,
      now,
      unreadCount: 0,
      activeTimersCount: 0,
      hasInFlightAttempt: false,
      hasLastError: false,
      sessionLease: "owner",
    }),
    666,
  );

  // Explicit 30s poll interval with default 15s lease (5s heartbeat) is capped at remaining heartbeat window.
  assert.equal(
    computeNextRefreshDelayMs({
      pollMs: 30_000,
      explicitPollMs: true,
      heartbeatIntervalMs: 5_000,
      hasAttachment: true,
      lastHeartbeatAt: now - 1_200,
      now,
      unreadCount: 0,
      activeTimersCount: 0,
      hasInFlightAttempt: true,
      hasLastError: false,
      sessionLease: "owner",
    }),
    3_800,
  );
});

test("classifyWakeTurnOutcome distinguishes completed, failed, aborted, and unknown turns", () => {
  assert.equal(classifyWakeTurnOutcome({ aborted: true, lastHttpStatus: 200 }), "aborted");
  assert.equal(
    classifyWakeTurnOutcome({ aborted: false, lastAssistantStopReason: "aborted" }),
    "aborted",
  );
  assert.equal(
    classifyWakeTurnOutcome({ aborted: false, lastHttpStatus: 401, lastAssistantStopReason: "error" }),
    "failed",
  );
  assert.equal(
    classifyWakeTurnOutcome({ aborted: false, lastAssistantHasError: true }),
    "failed",
  );
  assert.equal(
    classifyWakeTurnOutcome({ aborted: false, lastHttpStatus: 500 }),
    "failed",
  );
  assert.equal(
    classifyWakeTurnOutcome({ aborted: false, lastHttpStatus: 200, lastAssistantStopReason: "stop" }),
    "completed",
  );
  assert.equal(classifyWakeTurnOutcome({ aborted: false }), "unknown");
});

test("PiSessionSharedLock supports concurrent multi-view SHARED holders and releases cleanly", () => {
  const dir = mkdtempSync(join(tmpdir(), "aw-pi-lock-test-"));
  try {
    const fakeSession = join(dir, "session.jsonl");
    writeFileSync(fakeSession, "{}\n");
    const key = exclusionKeyForSessionFile(fakeSession, "sess-123");
    assert.ok(key.startsWith("pi:"));
    assert.ok(key.endsWith(":sess-123"));

    const lock1 = PiSessionSharedLock.tryAcquire(dir, key);
    assert.equal(lock1.acquired, true);
    assert.ok(lock1.lock?.held);

    const lock2 = PiSessionSharedLock.tryAcquire(dir, key);
    assert.equal(lock2.acquired, true);
    assert.ok(lock2.lock?.held);

    lock1.lock?.release();
    assert.equal(lock1.lock?.held, false);
    assert.equal(lock2.lock?.held, true);

    lock2.lock?.release();
    assert.equal(lock2.lock?.held, false);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("verifyInheritedFlockFd accepts an open regular file fd and rejects closed or invalid fds", () => {
  assert.equal(verifyInheritedFlockFd(-1).valid, false);
  assert.equal(verifyInheritedFlockFd(2).valid, false);
  assert.equal(verifyInheritedFlockFd(99999).valid, false);

  const dir = mkdtempSync(join(tmpdir(), "aw-pi-flock-fd-test-"));
  try {
    const lockFile = join(dir, "writer.flock");
    writeFileSync(lockFile, "");
    const fd = openSync(lockFile, "r+");
    try {
      assert.equal(verifyInheritedFlockFd(fd).valid, true);
    } finally {
      closeSync(fd);
    }
    assert.equal(verifyInheritedFlockFd(fd).valid, false);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("detectTerminalSurface detects Rex, tmux, Zellij, Ghostty, and respects priority", () => {
  assert.equal(detectTerminalSurface({}), undefined);

  assert.deepEqual(
    detectTerminalSurface({
      REX_SESSION: "sess-abc",
      REX_BLOCK: "blk-1",
      REX_SERVER: "http://127.0.0.1:8123",
      TMUX: "/tmp/tmux-1000/default,123,0",
    }),
    {
      surface_kind: "rex",
      surface_context: {
        session_id: "sess-abc",
        block_id: "blk-1",
        server: "http://127.0.0.1:8123",
      },
    },
  );

  assert.deepEqual(
    detectTerminalSurface(
      {
        TMUX: "/tmp/tmux-1000/default,123,0",
        TMUX_PANE: "%4",
      },
      {
        resolveTmuxSession: ({ socketPath, paneId }) => {
          assert.equal(socketPath, "/tmp/tmux-1000/default");
          assert.equal(paneId, "%4");
          return { session_id: "$2", session_name: "dev" };
        },
      },
    ),
    {
      surface_kind: "tmux",
      surface_context: {
        socket_path: "/tmp/tmux-1000/default",
        pane_id: "%4",
        session_id: "$2",
        session_name: "dev",
      },
    },
  );

  // Even if TMUX_SESSION is absent and tmux query fails, socket_path and pane_id are still captured cleanly.
  assert.deepEqual(
    detectTerminalSurface(
      {
        TMUX: "/tmp/nonexistent-tmux-socket-aw,123,0",
        TMUX_PANE: "%4",
      },
      {
        resolveTmuxSession: () => undefined,
      },
    ),
    {
      surface_kind: "tmux",
      surface_context: {
        socket_path: "/tmp/nonexistent-tmux-socket-aw",
        pane_id: "%4",
      },
    },
  );

  assert.deepEqual(
    detectTerminalSurface({
      ZELLIJ_SESSION_NAME: "work",
      ZELLIJ_PANE_ID: "3",
    }),
    {
      surface_kind: "zellij",
      surface_context: {
        session_name: "work",
        pane_id: "3",
      },
    },
  );

  assert.deepEqual(
    detectTerminalSurface({
      TERM_PROGRAM: "ghostty",
    }),
    {
      surface_kind: "ghostty",
      surface_context: {
        term_program: "ghostty",
      },
    },
  );
});

test("detectTerminalSurface queries live tmux session_id and session_name without TMUX_SESSION", (t) => {
  const probe = spawnSync("tmux", ["-V"], { encoding: "utf8" });
  if (probe.status !== 0) {
    t.skip("tmux not available on PATH");
    return;
  }

  const dir = mkdtempSync(join(tmpdir(), "aw-pi-tmux-"));
  const socketPath = join(dir, "tmux.sock");
  const cleanEnv = { ...process.env };
  delete cleanEnv.TMUX;
  delete cleanEnv.TMUX_PANE;
  try {
    execFileSync("tmux", ["-u", "-S", socketPath, "new-session", "-d", "-s", "café work", "sleep 30"], {
      env: cleanEnv,
    });
    const paneId = execFileSync("tmux", ["-u", "-S", socketPath, "list-panes", "-t", "=café work", "-F", "#{pane_id}"], {
      env: cleanEnv,
      encoding: "utf8",
    }).trim();
    const expectedSessionId = execFileSync(
      "tmux",
      ["-u", "-S", socketPath, "display-message", "-p", "-t", paneId, "#{session_id}"],
      { env: cleanEnv, encoding: "utf8" },
    ).trim();

    const detected = detectTerminalSurface({
      TMUX: `${socketPath},12345,0`,
      TMUX_PANE: paneId,
    });
    assert.deepEqual(detected, {
      surface_kind: "tmux",
      surface_context: {
        socket_path: socketPath,
        pane_id: paneId,
        session_id: expectedSessionId,
        session_name: "café work",
      },
    });
  } finally {
    try {
      execFileSync("tmux", ["-S", socketPath, "kill-server"], { env: cleanEnv, stdio: "ignore" });
    } catch {
      // ignore
    }
    rmSync(dir, { recursive: true, force: true });
  }
});
