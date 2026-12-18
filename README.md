# Agent Wake

Harness-independent, local-first durable inbox and event delivery service for AI coding agents.

- **Protocol contract:** [`docs/protocol.md`](docs/protocol.md) (`protocol_version: 1`)
- **Portable timer scheduler:** [`docs/scheduler.md`](docs/scheduler.md)
- **Portable skill & local stdio MCP server:** [`docs/mcp.md`](docs/mcp.md) · [`skills/agent-wake/SKILL.md`](skills/agent-wake/SKILL.md)
- **Native Pi extension package:** [`packages/pi/README.md`](packages/pi/README.md) (`@rwjblue/pi-agent-wake`)
- **Native Claude Code CLI plugin:** [`packages/claude-code/README.md`](packages/claude-code/README.md)
- **Cross-client conformance suite:** [`docs/conformance.md`](docs/conformance.md) (`test/conformance/`)
- **Client capability matrix:** [`docs/capabilities.md`](docs/capabilities.md)
- **Protocol wire fixtures:** [`fixtures/protocol/README.md`](fixtures/protocol/README.md)
- **Changelog:** [`CHANGELOG.md`](CHANGELOG.md)

## Requirements

- Rust `1.100.1` (`rust-toolchain.toml` / `mise.toml`; bundles SQLite via `rusqlite`).
- Node.js `>= 22.19.0` (pinned at `22.24.0` in `mise.toml`) for the native Pi extension package (`packages/pi`).
- Install pinned tooling with `mise install` (or `rustup`).

## Five-Command Walkthrough (Disposable State)

No resident daemon, model, vendor login, or GitHub dependency is required. Every CLI command executes short SQLite transactions (`WAL`, `BEGIN IMMEDIATE`) against a private `0o700` state directory.

```bash
export AGENT_WAKE_STATE_DIR="$(mktemp -d)"

# 1. Publish an event via stdin (producer exits immediately after durable commit)
cat <<'EOF' | cargo run --quiet -- --producer deploy-watcher events publish --stdin --json
{
  "consumer_id": "inbox:ops",
  "idempotency_key": "deploy:staging-v42",
  "policy": "wake_if_open",
  "event": {
    "kind": "rollout_complete",
    "occurred_at": "2026-12-15T21:10:00Z",
    "subject_ref": "deploy:staging-v42",
    "summary": "Staging rollout completed",
    "details": { "revision": "v42", "external_ref": "opaque:rollout-42" }
  }
}
EOF

# 2. Read-only snapshot & oldest-first inbox list in an unrelated process (never ACKs)
cargo run --quiet -- events snapshot --consumer inbox:ops --json
cargo run --quiet -- events list --consumer inbox:ops --json

# 3. Inspect full metadata and untrusted event payload (still unread)
cargo run --quiet -- events show --consumer inbox:ops 1 --json

# 4. Explicitly acknowledge delivery #1 fenced by store_incarnation_id
STORE_INC="$(cargo run --quiet -- events snapshot --consumer inbox:ops --json | sed -n 's/.*"store_incarnation_id":"\([^"]*\)".*/\1/p')"
cargo run --quiet -- events ack --consumer inbox:ops --expected-store-incarnation "$STORE_INC" 1 --json

# 5. Verify unread_count is 0 while cursor remains 1 (never regresses)
cargo run --quiet -- events snapshot --consumer inbox:ops --json
```

Remove the disposable directory when finished: `rm -rf "$AGENT_WAKE_STATE_DIR"`.

## Durable One-Shot Reminders Walkthrough (Disposable State)

Schedule reminders that survive CLI exit without keeping an agent or model running, using a single per-profile scheduler process (`docs/scheduler.md`):

```bash
export AGENT_WAKE_STATE_DIR="$(mktemp -d)"

# 1. Start the portable per-profile scheduler in the background
cargo run --quiet -- scheduler start --json

# 2. Schedule a short one-shot reminder; the scheduling CLI exits immediately
SCHED_JSON="$(cargo run --quiet -- timers schedule \
  --consumer inbox:ops \
  --in 2s \
  --subject-ref deploy:prod-us-east \
  --summary "Recheck deployment health" \
  --json)"
echo "$SCHED_JSON"

# 3. Reminder stays durably listed after the scheduling CLI exits
cargo run --quiet -- timers list --json

# 4. After 2s (no agent running), the scheduler emits one unread event into inbox:ops
sleep 3
cargo run --quiet -- events inbox --consumer inbox:ops --json

# 5. Schedule and cancel a pending reminder before it fires
STORE_INC="$(cargo run --quiet -- events snapshot --consumer inbox:ops --json | sed -n 's/.*"store_incarnation_id":"\([^"]*\)".*/\1/p')"
CANCEL_ID="$(cargo run --quiet -- timers schedule --consumer inbox:ops --in 30s --subject-ref ops:tmp --summary "Temporary reminder" --json | sed -n 's/.*"timer_id":"\([^"]*\)".*/\1/p')"
cargo run --quiet -- timers cancel --expected-store-incarnation "$STORE_INC" "$CANCEL_ID" --json

# 6. Stop the background scheduler and remove the disposable state directory
cargo run --quiet -- scheduler stop --json
rm -rf "$AGENT_WAKE_STATE_DIR"
```

## Closed-Session Resume (Operator Setup)

When you schedule an operator-authorized reminder with `--policy resume_if_closed` (or `/agent-wake schedule --resume ...`), Agent Wake can reopen the exact saved conversation once if you have closed it—and defer safely whenever that conversation is still open, busy, locked by another view, stopped, archived, missing, rate-limited, or past its grace window.

Two launcher modes are supported:

- **`supervised` (default):** runs a headless single-turn child (e.g. `pi --mode rpc --session '{session_path}'` with `--stdin-mode keep_open`) under a continuous OS writer lock until the wake turn confirms and exits.
- **`detached` (interactive):** opens a real interactive terminal tab/window via a pluggable terminal surface adapter (`rex`, `tmux`, `zellij`, `ghostty`, or `custom`), returns immediately, waits up to `--attach-timeout-seconds` (default `60`) for the reopened chat to attach via the normal live handshake, delivers the triggering wake once, and leaves the tab open for you.

### Detached Interactive Surface Recipes

Native Pi and Claude Code adapters automatically capture your terminal surface context (`REX_SESSION`, `TMUX`, `ZELLIJ_SESSION_NAME`, `TERM_PROGRAM=ghostty`) when registering a session. Pick the surface you use and configure a detached launcher once:

```bash
CLAUDE_BIN="$(command -v claude)"   # or PI_BIN="$(command -v pi)"

# Rex — opens a new Rex window in the captured session (falls back to default if stale)
agent-wake config set-resume-launcher claude-rex \
  --harness claude-code \
  --mode detached \
  --surface rex \
  --attach-timeout-seconds 60 \
  --executable "$CLAUDE_BIN" \
  --arg --resume --arg '{session_id}'

# tmux — opens a new window in the captured tmux session (falls back if session gone)
agent-wake config set-resume-launcher claude-tmux \
  --harness claude-code \
  --mode detached \
  --surface tmux \
  --executable "$CLAUDE_BIN" \
  --arg --resume --arg '{session_id}'

# Zellij — opens a new tab in the captured Zellij session and runs the agent in-place
agent-wake config set-resume-launcher claude-zellij \
  --harness claude-code \
  --mode detached \
  --surface zellij \
  --executable "$CLAUDE_BIN" \
  --arg --resume --arg '{session_id}'

# Ghostty — opens a new Ghostty window in the session workspace
# (Linux uses `ghostty +new-window`; macOS uses `/usr/bin/open -na Ghostty.app --args ...`)
agent-wake config set-resume-launcher claude-ghostty \
  --harness claude-code \
  --mode detached \
  --surface ghostty \
  --executable "$CLAUDE_BIN" \
  --arg --resume --arg '{session_id}'

# Custom — plugs in WezTerm, iTerm2, Kitty, or any script reading JSON v1 on stdin:
#   { protocol_version: 1, surface_kind, cwd, title, argv, env, surface_context }
agent-wake config set-resume-launcher claude-wezterm \
  --harness claude-code \
  --mode detached \
  --surface custom \
  --surface-executable /abs/path/to/open-wezterm-tab.sh \
  --executable "$CLAUDE_BIN" \
  --arg --resume --arg '{session_id}'
```

For Pi, use `--harness pi --executable "$(command -v pi)" --arg --session --arg '{session_path}'` (plus `-e /abs/path/to/@rwjblue/pi-agent-wake` if not installed globally).

1. **Configure a local launcher** for your harness with `agent-wake config set-resume-launcher` (see the detached recipes above, or [`packages/pi/README.md`](packages/pi/README.md#closed-session-resume-setup) for supervised headless Pi RPC).
2. **Register saved sessions** (native Pi and Claude Code adapters register automatically when you open a saved chat; inspect with `agent-wake resume list` and `agent-wake resume pending`).
3. **Run the profile scheduler** (`agent-wake scheduler start`), or invoke `agent-wake resume run` for a one-shot pass.
4. **Inspect or recover failures:** Detached surface launch failures and attach timeouts leave the delivery unread (`pending`) and record clear diagnostics in `agent-wake wake diagnostics` without stranding an `interrupted` attempt. For supervised headless launches that crash or time out before confirmation, inspect with `agent-wake wake diagnostics` and resolve with `agent-wake wake recover --attempt-id <id> --action dismiss` (or `--action retry --verified-old-sender-stopped`).

See [`docs/protocol.md`](docs/protocol.md) §6.4 for the closed-session resume contract, detached surface adapter interface, and single-writer exclusion rules.

## Portable Skill and Local Stdio MCP Server

Harnesses with no native wake plugin can share the exact same SQLite inbox and scheduler via the portable skill ([`skills/agent-wake/SKILL.md`](skills/agent-wake/SKILL.md)) and the bound stdio MCP server (`agent-wake mcp`):

```bash
export AGENT_WAKE_STATE_DIR="$(mktemp -d)"
cat <<'EOF' | cargo run --quiet -- --as-bound-consumer inbox:ops mcp
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"demo","version":"1.0"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/list"}
EOF
rm -rf "$AGENT_WAKE_STATE_DIR"
```

See [`docs/mcp.md`](docs/mcp.md) for the shortest working end-to-end MCP ↔ CLI example, launch-time identity binding, and which capabilities (passive notifications, next-turn injection, idle-model wake, closed-session resume) require a native harness adapter. For native session adapters and D2 surface policies, operators can configure scoped adapters and draft-blind/headless opt-ins locally with `agent-wake config set-bound-adapter` (invoked via `--as-bound-adapter` / `AGENT_WAKE_AS_BOUND_ADAPTER`) and `agent-wake config set-wake-surface-policy`.

Exit codes: `0` on success (`--help`/`--version` included), `1` on any argument or typed protocol error (with a single `protocol_version: 1` JSON object on stdout when `--json` or `wire` is used; `mcp` keeps stdout strictly JSON-RPC 2.0 and writes startup diagnostics to stderr). Run `agent-wake status --check` to execute an explicit `PRAGMA quick_check` integrity scan on an existing store.

## Local Checks

Run the same single check command that CI executes:

```bash
./scripts/check.sh
# or with mise:
mise run check
```

This runs:
- `cargo fmt --all -- --check`
- `cargo clippy --locked --all-targets -- -D warnings`
- `cargo test --locked`
- `cargo build --locked`
- `npm run typecheck`
- `npm run build:pi`
- `npm run verify:pi`
- `npm run test:pi`
- `npm run test:conformance`
