# Agent Wake for Claude Code

Native Claude Code CLI plugin (Mod) for [Agent Wake](../../README.md).

When a scheduled reminder or external event arrives for an open, idle Claude Code terminal chat, this plugin safely starts a turn through Claude Code's native plugin API—without injecting keystrokes and without interrupting you while you are typing, answering a permission dialog, or paused with Stop. Waking a chat never acknowledges inbox deliveries; Claude or the operator acknowledges handled items explicitly.

## Requirements

- **Claude Code CLI:** `@anthropic-ai/claude-code >= 2.1.348` (verified on `2.1.348`, interactive terminal mode)
- **Agent Wake binary:** `agent-wake` on `PATH` or an absolute path in `AGENT_WAKE_BIN` (relative paths are rejected)

## Setup and Teardown

Initialize a local profile once (or set `AGENT_WAKE_STATE_DIR` to a temporary directory for testing):

```sh
agent-wake init
# Optional: start the background scheduler so reminders also fire while Claude Code is closed.
# While an interactive chat is open, the plugin automatically ticks due reminders if no scheduler is running.
agent-wake scheduler start
```

Launch Claude Code with the plugin loaded from this checkout:

```sh
AGENT_WAKE_BIN="$PWD/target/debug/agent-wake" \
  claude --plugin-dir "$PWD/packages/claude-code"
```

Or install from a local checkout via Claude Code's marketplace commands:

```text
/plugin marketplace add /absolute/path/to/agent-wake
/plugin install agent-wake@agent-wake
```

To tear down cleanly, exit Claude Code (`/exit`, which detaches the session lease), uninstall or omit `--plugin-dir`, and remove any disposable `AGENT_WAKE_STATE_DIR`.

## Controls

Each interactive terminal session binds to its own session-scoped inbox (`claude-code:<session_id>`).

### Slash Commands (`/agent-wake`)

All slash commands render display-only output without waking the model:

- `/agent-wake status` — show session binding, lease role, unread count, and store health.
- `/agent-wake inbox [delivery_id]` — list unread deliveries or inspect one delivery's full details (never acknowledges).
- `/agent-wake ack <delivery_id...> | --all` — explicitly acknowledge handled deliveries.
- `/agent-wake schedule [--resume] <delay|rfc3339> <summary>` — schedule a one-shot reminder pinned to this chat (add `--resume` to allow reopening this tab if closed).
- `/agent-wake timers [--all]` — list scheduled (or all) reminders for this chat.
- `/agent-wake cancel <timer_id>` — cancel a scheduled reminder.
- `/agent-wake stop` / `/agent-wake resume` — pause or resume automatic wakes for this chat.
- `/agent-wake recover <attempt_id> <dismiss|retry> [--verified-old-sender-stopped]` — resolve an interrupted wake attempt.
- `/agent-wake scheduler [status|start|stop|tick]` — inspect or control the local timer scheduler.

### Agent Tools (Scoped to This Chat)

Every tool call runs strictly bound to the active Claude Code session:

- `mcp__agent-wake__inbox` — list unread (or all) deliveries, or inspect one `delivery_id` (never acknowledges).
- `mcp__agent-wake__ack` — explicitly acknowledge handled `delivery_ids`.
- `mcp__agent-wake__schedule` — schedule a one-shot reminder pinned to this chat.
- `mcp__agent-wake__timers` — list reminders for this chat.
- `mcp__agent-wake__cancel` — cancel a scheduled reminder.

## Closed-Session Interactive Resume

By default, deliveries that arrive while Claude Code is closed stay unread in your inbox and never launch a process—the live plugin itself never spawns tabs or background runs (`closed_session_resume: false`).

If you want `/agent-wake schedule --resume ...` reminders to reopen a closed Claude Code chat in a fresh terminal tab, configure a **detached launcher** once and run the local scheduler. Opening an interactive Claude Code chat with this plugin loaded automatically registers your workspace and terminal surface context (`rex`, `tmux`, `zellij`, or `ghostty`).

```sh
CLAUDE_BIN="$(command -v claude)"

# Replace --surface rex with tmux, zellij, ghostty, or custom (+ --surface-executable).
# Tip: pass --surface-executable /abs/path/to/rex if `rex` is not on the scheduler's PATH.
agent-wake config set-resume-launcher claude-interactive \
  --harness claude-code \
  --mode detached \
  --surface rex \
  --attach-timeout-seconds 60 \
  --executable "$CLAUDE_BIN" \
  --arg --resume \
  --arg '{session_id}' \
  --arg --plugin-dir \
  --arg /abs/path/to/agent-wake/packages/claude-code

agent-wake scheduler start
```

Then schedule a closed-session reminder from inside your Claude Code chat:

```text
/agent-wake schedule --resume 4h Recheck deployment health
```

Close the tab when you're done. When the reminder fires, Agent Wake opens a new terminal tab for that chat, hands off the wake as soon as the plugin attaches, delivers the reminder (plus any same-session reminders that came due while the tab was opening) once, and leaves the tab open. (In detached mode, launcher `--env` values travel on command argv, so avoid putting secrets in `--env`.)

**Ownership boundary:** Interactive sessions running with this plugin are coordinated through live Agent Wake session leases. Unmanaged Claude Code CLI processes launched without this plugin (or Claude Desktop Code sharing `~/.claude`) sit outside that managed boundary.

## Safety & Surface Limitations

- **Interactive terminal only:** Headless (`claude -p`), non-terminal, Claude Desktop, and IDE sessions intentionally do not mount a live wake receiver so wakes never fire on draft-blind surfaces.
- **Session switches and branches:** `/branch`, `/resume`, and `/clear` rebind cleanly on `session.load`. Branching or clearing gets a fresh `session_id` and isolated inbox consumer.
- **Fail-closed guards:** Wakes defer whenever the session is not `idle` (`busy`, `waiting` on a permission prompt, or unknown), whenever the composer has unsent text or fails to read, or after Escape/Stop until you send a human prompt or run `/agent-wake resume`.
- **Passive status only (`notify_next_turn: false`):** Unread counts appear in passive status rather than injecting context into your next prompt.
- **Organization policy:** Managed setting `allowManagedModsOnly: true` blocks user-sideloaded (`--plugin-dir`) plugins unless installed as an organization mod.

For the full capability matrix, confirmation evidence details (`host_turn_started`), and conformance scenarios, see [`docs/conformance.md`](../../docs/conformance.md) and [`docs/protocol.md`](../../docs/protocol.md).

## Environment Variables

| Variable | Purpose | Default |
| --- | --- | --- |
| `AGENT_WAKE_BIN` | Absolute path to `agent-wake` binary (or bare `agent-wake`) | `agent-wake` |
| `AGENT_WAKE_STATE_DIR` | Private Agent Wake state root | `agent-wake` default |
| `AGENT_WAKE_PROFILE` | Agent Wake profile name | `default` |
| `AGENT_WAKE_HOST_PROFILE` | Host profile token in `session_ref` | `default` |
| `AGENT_WAKE_AS_BOUND_ADAPTER` | Optional configured bound-adapter profile name | unset (local operator) |
| `AGENT_WAKE_CLAUDE_POLL_MS` | Poll & lease-heartbeat interval (`100..60000` ms) | `5000` |
| `AGENT_WAKE_CLAUDE_LEASE_TTL` | Session lease TTL in seconds (`5..300`) | `45` |

## Local Verification

```sh
claude plugin validate --strict packages/claude-code
claude plugin test packages/claude-code
npm run test:conformance
```
