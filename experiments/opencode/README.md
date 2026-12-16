# OpenCode Terminal UI Verification Probes (AW-04)

Minimal, repeatable, zero-credential probes for verifying Agent Wake capabilities against a real OpenCode v2 binary (`opencode v2.5.1`) using disposable XDG profiles, a local OpenAI-compatible SSE mock provider, and Python stdlib PTYs.

## Prerequisites

- OpenCode v2 CLI installed (verified with `opencode v2.5.1` via `curl -fsSL https://opencode.ai/v2/install | bash -s -- --no-modify-path`).
  - Override binary path with `OPENCODE_BIN=/path/to/opencode` if not at `~/.opencode/bin/opencode` or on `PATH`.
- Node.js 22+ (`node --version`).
- Python 3 with stdlib `pty`, `fcntl`, `termios` (Linux/macOS) for `probe-tui.mjs`.

No real LLM API keys, credentials, or external provider network calls are used.

## Layout

- `plugin/` — Dual-entry local OpenCode v2 plugin (`./server`, `./tui`, `./rpc`) with zero `node_modules` dependencies:
  - `src/rpc.ts` — Typed RPC schema (`heartbeat` and test-only `admin` control).
  - `src/server.ts` — View lease table with monotonic generation guards, async claim gate, `ctx.storage` dedup, `ctx.session.synthetic`, server bus + `context`/`model.request`/`http.request`/`fork` hooks, and `aw_probe_inbox` pull tool.
  - `src/tui.tsx` — Live TUI route binding (`ctx.ui.router.current()`), family + `"global"` permission/form idle gating, `prompt.footer.status` slot, `toast.show`, interrupt/reconnect handlers, and runtime check for draft/editor APIs.
- `lib/mock-provider.mjs` — Local OpenAI-compatible SSE mock server (`ok`, `hold`, and `shell_tool_once` modes).
- `lib/pty-tui.py` — Minimal PTY driver for spawning real interactive `opencode` TUI processes and injecting prompt input.
- `lib/harness.mjs` — Disposable XDG profile creator (`mkdtempSync` in `/tmp`), `opencode serve` lifecycle helper, and HTTP/RPC client.
- `probe-server.mjs` — Server API, session A/B isolation, transcript attribution vs provider `role: "user"`, idempotency/409 conflict, `queue + resume: false` vs `steer + resume: false` primary request counting and marker merging, `delivery: "queue"` while busy, staged revert accepted-not-started, host confirmation hook chain, `time.viewed` watermark, fork identity + metadata copy, server restart persistence, and `opencode run --session` closed-session resume (+ nonexistent ID hazard).
- `probe-tui.mjs` — Interactive PTY TUI tests: API surface check, two-view single-owner deduplication (TUI-to-TUI only), route switch mid-claim abort without storage poisoning, expired lease takeover + durable generation floors after all leases expire, optional Test 4 PTY human-draft simulation fixture (skipped with `--no-pty-input`), pending permission deferral + upstream interrupt cache-staleness repro + resync preserving the session-scoped Stop fence until an explicit human turn, server restart reconnect + `ctx.storage` restart dedup, and unattended server vs live TUI distinction.

## Running the Probes

```bash
node experiments/opencode/probe-server.mjs
node experiments/opencode/probe-tui.mjs --no-pty-input   # strict zero-PTY-input run
node experiments/opencode/probe-tui.mjs                  # includes Test 4 PTY human-draft fixture
```

> **Fixture vs wake transport:** The wake transport and route switches never send terminal keystrokes. Test 4 in `probe-tui.mjs` writes to PTY stdin solely to simulate a human typing an unsubmitted draft and pressing Enter afterward; pass `--no-pty-input` for strict zero-PTY-input execution.

Both scripts print structured JSON summaries to stdout and exit `0` only if all assertions pass.

## Teardown

Each probe creates its own disposable directory under `/tmp/aw-oc-server-*` or `/tmp/aw-oc-tui-*` (`HOME`, `XDG_*`, SQLite DB, config, trace file) and deletes it in a `finally` block after stopping all spawned `opencode` and mock-provider processes. No state is written to the user's real OpenCode profile or repository working tree.
