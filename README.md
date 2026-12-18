# Agent Wake

A local-first inbox and reminder service that lets coding agents wake up for future events—without keeping a model running, injecting fake keystrokes, or depending on a specific agent harness.

Agent Wake stores events and one-shot reminders in a private local SQLite database on your machine. Scripts, CI watchers, or reminders you schedule inside a chat can drop events into an inbox and exit immediately. When an event arrives, a native adapter wakes the exact open idle chat safely—or, if you explicitly opt in, reopens a closed chat in a fresh terminal tab or headless turn.

---

## Why Agent Wake?

- **Remind a chat later without burning tokens:** Tell your chat *"recheck this deploy in 4 hours"* and close your laptop or walk away. A tiny local scheduler tracks the deadline with zero model turns running while you wait.
- **Wake a chat from any local script or watcher:** CI checks finish, a build completes, or a PR review lands—your script runs one `agent-wake events publish` command and exits.
- **Work across harnesses:** Native adapters ship for **Pi** and **Claude Code CLI**, and any other agent harness can share the same inbox and timers over **MCP** or the **CLI**.
- **Safe by default:**
  - **No terminal keystroke injection.** Wakes go through each harness's native API, never synthetic terminal input.
  - **Never interrupts you.** Automatic wakes wait if you are typing a draft, answering a permission prompt, running a turn, or paused with Stop/Escape.
  - **No stale backlog replay.** Events that arrive while a chat is closed stay unread in the inbox; reopening the chat shows them passively instead of firing old wakes.
  - **Untrusted data stays data.** Wake notices carry only opaque IDs; the agent reads event payloads through its inbox tool and follows only your existing instructions.
  - **Reading never auto-acknowledges.** Waking or listing deliveries does not mark them handled—the agent or user explicitly acknowledges each delivery when done.

---

## How the Pieces Fit Together

```text
  One-shot reminders (scheduler)  ──┐
                                    ├──▶  Local SQLite Inbox  ──▶  Live chat adapter (Pi / Claude Code)
  Custom scripts & CI watchers    ──┘     (per wake profile)       or portable MCP / CLI pull
                                                 │
                                                 └──▶  Optional closed-session resume
                                                       • Detached interactive terminal tab
                                                       • Supervised single-turn headless run
```

1. **Local inbox (`agent-wake events ...`):** Stores deliveries per consumer (a specific chat or a shared inbox like `inbox:ops`). Duplicate publishes deduplicate safely, and every delivery stays unread until explicitly acknowledged.
2. **One-shot timers (`agent-wake timers ...` + `agent-wake scheduler`):** Durable reminders that survive process restarts and laptop sleep. A single lightweight scheduler process per profile fires due reminders into the inbox.
3. **Live adapters & portable access:** Native adapters for [Pi](packages/pi/README.md) and [Claude Code](packages/claude-code/README.md) attach to open chats and deliver wakes only when it is safe. Harnesses without a native adapter can read/acknowledge the inbox and schedule timers via [the portable skill and stdio MCP server](docs/mcp.md).
4. **Optional closed-session resume:** Only when you explicitly schedule a reminder with `--policy resume_if_closed` (or `/agent-wake schedule --resume ...`) and configure a local launcher will Agent Wake reopen a closed chat—either popping open an interactive terminal tab (**detached mode**) or running one background turn (**supervised mode**).

---

## Choose Your Setup

Install `agent-wake` onto your `PATH` from this checkout with `cargo install --locked --path .` (or run `cargo build --locked` and point `AGENT_WAKE_BIN` at `"$PWD/target/debug/agent-wake"`):

- **Using Pi:** Install [`@rwjblue/pi-agent-wake`](packages/pi/README.md) for session-scoped tools (`agent_wake_*`), `/agent-wake` commands, live idle wakes, and closed-session resume.
- **Using Claude Code CLI:** Load the [native Claude Code plugin](packages/claude-code/README.md) for `mcp__agent-wake__*` tools, `/agent-wake` commands, live idle wakes, and detached closed-tab resume.
- **Using any other agent (MCP or CLI):** Attach `agent-wake mcp` and [`skills/agent-wake/SKILL.md`](skills/agent-wake/SKILL.md) for explicit inbox pull, acknowledgment, and durable timers — see [`docs/mcp.md`](docs/mcp.md).

---

## Quickstart (Disposable State)

Try the core inbox and timer workflows in a temporary directory without touching your personal profile or needing any API keys or background daemon.

### 1. Five-Command Inbox Walkthrough (Custom Event Producer)

Any local script can publish structured events and exit. Consumers read and acknowledge them independently:

```bash
export AGENT_WAKE_STATE_DIR="$(mktemp -d)"

# 1. Publish an event via stdin (producer exits immediately after saving)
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

# 2. Check unread count and list deliveries oldest-first (read-only; never acknowledges)
cargo run --quiet -- events snapshot --consumer inbox:ops --json
cargo run --quiet -- events list --consumer inbox:ops --json

# 3. Inspect full metadata and untrusted payload for delivery #1 (still unread)
cargo run --quiet -- events show --consumer inbox:ops 1 --json

# 4. Explicitly acknowledge delivery #1 once handled
STORE_INC="$(cargo run --quiet -- events snapshot --consumer inbox:ops --json | sed -n 's/.*"store_incarnation_id":"\([^"]*\)".*/\1/p')"
cargo run --quiet -- events ack --consumer inbox:ops --expected-store-incarnation "$STORE_INC" 1 --json

# 5. Confirm unread_count is now 0
cargo run --quiet -- events snapshot --consumer inbox:ops --json
rm -rf "$AGENT_WAKE_STATE_DIR"
```

### 2. Durable One-Shot Reminder Walkthrough

Schedule a reminder that fires even after the scheduling command exits, without keeping an agent running:

```bash
export AGENT_WAKE_STATE_DIR="$(mktemp -d)"

# 1. Start the lightweight per-profile scheduler in the background
cargo run --quiet -- scheduler start --json

# 2. Schedule a reminder 2 seconds from now; the CLI exits immediately
cargo run --quiet -- timers schedule \
  --consumer inbox:ops \
  --in 2s \
  --subject-ref deploy:prod-us-east \
  --summary "Recheck deployment health" \
  --json

# 3. Confirm the reminder is saved
cargo run --quiet -- timers list --json

# 4. After 2s, the scheduler delivers one unread event into inbox:ops
sleep 3
cargo run --quiet -- events list --consumer inbox:ops --json

# 5. Schedule and cancel a pending reminder before it fires
STORE_INC="$(cargo run --quiet -- events snapshot --consumer inbox:ops --json | sed -n 's/.*"store_incarnation_id":"\([^"]*\)".*/\1/p')"
CANCEL_ID="$(cargo run --quiet -- timers schedule --consumer inbox:ops --in 30s --subject-ref ops:tmp --summary "Temporary reminder" --json | sed -n 's/.*"timer_id":"\([^"]*\)".*/\1/p')"
cargo run --quiet -- timers cancel --expected-store-incarnation "$STORE_INC" "$CANCEL_ID" --json

# 6. Stop the scheduler and remove the disposable directory
cargo run --quiet -- scheduler stop --json
rm -rf "$AGENT_WAKE_STATE_DIR"
```

### 3. Portable Stdio MCP Quick Check

Any MCP-capable harness can connect to the same local inbox and timers with launch-bound consumer scope (see [`docs/mcp.md`](docs/mcp.md) for the full end-to-end walkthrough and host config snippet):

```bash
export AGENT_WAKE_STATE_DIR="$(mktemp -d)"
cat <<'EOF' | cargo run --quiet -- --as-bound-consumer inbox:ops mcp
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"demo","version":"1.0"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/list"}
EOF
rm -rf "$AGENT_WAKE_STATE_DIR"
```

---

## Reopening Closed Chats

When you schedule an operator-authorized reminder with `--policy resume_if_closed` (or `/agent-wake schedule --resume ...`), Agent Wake can reopen that exact saved conversation once if you have closed it—and safely defers whenever the conversation is still open, busy, paused with Stop, archived, missing, rate-limited, or past its grace window.

Choose between two launcher modes:

| Mode | Best For | How It Works |
| --- | --- | --- |
| **`detached` (interactive tab)** | Everyday terminal workflows | Opens a new tab or window via a terminal surface adapter (`rex`, `tmux`, `zellij`, `ghostty`, or `custom`), waits for the reopened chat to attach, delivers the triggering reminder (plus any same-session reminders that came due while the tab was opening) once, and leaves the tab open for you. |
| **`supervised` (headless, default)** | Unattended background checks | Runs a single-turn headless process (such as `pi --mode rpc`) under a continuous single-writer lock until the wake turn confirms, then exits cleanly. |

### Detached Interactive Surface Recipes

Native Pi and Claude Code adapters automatically capture your terminal surface context when you open a saved chat. Configure a detached launcher once for your terminal:

```bash
CLAUDE_BIN="$(command -v claude)"   # For Pi: PI_BIN="$(command -v pi)"

# Rex — opens a new window in the captured session (falls back to default if stale)
# Tip: pass --surface-executable /abs/path/to/rex if `rex` is not on the scheduler's PATH.
agent-wake config set-resume-launcher claude-rex \
  --harness claude-code \
  --mode detached \
  --surface rex \
  --attach-timeout-seconds 60 \
  --executable "$CLAUDE_BIN" \
  --arg --resume --arg '{session_id}'

# tmux — opens a new window in the captured tmux session (falls back if gone)
agent-wake config set-resume-launcher claude-tmux \
  --harness claude-code \
  --mode detached \
  --surface tmux \
  --executable "$CLAUDE_BIN" \
  --arg --resume --arg '{session_id}'

# Zellij — opens a new tab in the captured Zellij session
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

# Custom — plug in WezTerm, iTerm2, Kitty, or any script reading JSON v1 on stdin
# (See docs/protocol.md §6.4 for the exact stdin schema; detach background GUI stdio with
# `setsid ... </dev/null >/dev/null 2>&1 &` so it does not keep an extra `/dev/null` drain alive.)
agent-wake config set-resume-launcher claude-wezterm \
  --harness claude-code \
  --mode detached \
  --surface custom \
  --surface-executable /abs/path/to/open-wezterm-tab.sh \
  --executable "$CLAUDE_BIN" \
  --arg --resume --arg '{session_id}'
```

For **Pi**, swap `--harness claude-code` and the `--arg` flags for:
`--harness pi --executable "$(command -v pi)" --arg --session --arg '{session_path}'` (plus `--arg -e --arg /abs/path/to/@rwjblue/pi-agent-wake` if not installed globally). See [`packages/pi/README.md`](packages/pi/README.md#closed-session-resume-setup) for both detached and supervised headless Pi recipes.

> **Security note:** In detached mode, static `--env KEY=VALUE` flags are passed on the terminal command line (`env K=V` or `tmux -e K=V`), so do not store secrets in launcher `--env`.

**Operating closed-session resume:**

1. Configure your launcher once with `agent-wake config set-resume-launcher`.
2. Open a saved chat in Pi or Claude Code (the adapter registers it automatically; inspect with `agent-wake resume list` and `agent-wake resume pending`).
3. Start the profile scheduler (`agent-wake scheduler start`) or run a one-shot pass (`agent-wake resume run`).
4. Inspect failures or timeouts with `agent-wake wake diagnostics`. Detached surface failures leave deliveries unread without blocking future wakes; if a *supervised* headless turn crashes or times out before confirmation, resolve it with:
   ```bash
   agent-wake wake recover \
     --expected-incarnation <store_incarnation_id> \
     --consumer <consumer_id> \
     --attempt-id <attempt_id> \
     --disposition dismiss   # or: --disposition retry --verified-old-sender-stopped
   ```

---

## Documentation Map

### User & Package Guides (Start Here)

| Guide | What It Covers |
| --- | --- |
| [`packages/pi/README.md`](packages/pi/README.md) | Native Pi extension (`@rwjblue/pi-agent-wake`): install, tools, `/agent-wake` commands, detached & supervised resume setup |
| [`packages/claude-code/README.md`](packages/claude-code/README.md) | Native Claude Code CLI plugin: install, tools, `/agent-wake` commands, detached resume setup, surface limits |
| [`docs/mcp.md`](docs/mcp.md) | Portable stdio MCP server (`agent-wake mcp`), launch-time identity binding, CLI/wire/MCP parity, capability boundaries |
| [`skills/agent-wake/SKILL.md`](skills/agent-wake/SKILL.md) | Portable agent skill for harnesses using MCP or CLI without a native plugin |
| [`CHANGELOG.md`](CHANGELOG.md) | Release history and notable changes |

### Protocol, Architecture & Conformance References (Implementers & Agents)

| Reference | What It Covers |
| --- | --- |
| [`docs/protocol.md`](docs/protocol.md) | Frozen v1 delivery contract (`protocol_version: 1`, SQLite schema v5): identity model, wire ops, leases, fencing, recovery, closed-session resume, and caller authority |
| [`docs/scheduler.md`](docs/scheduler.md) | Per-profile timer scheduler internals, `scheduler.lock` election, atomic settlement, grace/expiry, crash recovery, and `launchd`/`systemd` supervision |
| [`docs/capabilities.md`](docs/capabilities.md) | Cross-client capability & evidence matrix across audited CLI and desktop harnesses, plus the cross-client hazard ledger |
| [`docs/conformance.md`](docs/conformance.md) | Shared 10-scenario cross-client conformance suite (`test/conformance/`), client selection rationale, and upstream capability gaps |
| [`fixtures/protocol/README.md`](fixtures/protocol/README.md) | Machine-readable v1 wire examples and end-to-end replay traces (`fixtures/protocol/*.json`) |

---

## Requirements & Local Checks

- **Rust `1.100.1`** (`rust-toolchain.toml` / `mise.toml`; bundles SQLite via `rusqlite`).
- **Node.js `>= 22.19.0`** (pinned at `22.24.0` in `mise.toml`) for the Pi extension and conformance tests.
- Install pinned toolchains with `mise install` (or `rustup`), and install the `agent-wake` CLI onto `PATH` with `cargo install --locked --path .` (or build locally with `cargo build --locked` and set `AGENT_WAKE_BIN="$PWD/target/debug/agent-wake"`).

Run the exact check suite executed in CI:

```bash
./scripts/check.sh
# or with mise:
mise run check
```

This runs `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets -- -D warnings`, `cargo test --locked`, `cargo build --locked`, `npm run typecheck`, `npm run build:pi`, `npm run verify:pi`, `npm run test:pi`, and `npm run test:conformance`.

CLI conventions: commands exit `0` on success (`--help`/`--version` included) and `1` on errors (emitting one `protocol_version: 1` JSON object on stdout when `--json` or `wire` is used; `mcp` keeps stdout strictly JSON-RPC 2.0). Run `agent-wake status --check` to run an explicit SQLite `PRAGMA quick_check` integrity scan on an existing store.
