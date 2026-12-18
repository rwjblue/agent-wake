# Agent Wake for Claude Code

Native Claude Code CLI plugin (Mod) for the local [Agent Wake](../../README.md)
inbox and one-shot timer service.

When fresh events or due reminders arrive for an open, interactive Claude Code
terminal chat, the plugin claims a fenced wake from `agent-wake`, checks local
safety gates (idle state, empty composer draft, no permission dialog, no Stop
pause), and starts an attributed turn via `$.prompt.submit({ text })`. Waking a
chat never acknowledges inbox deliveries; Claude or the operator explicitly
acknowledges handled deliveries via `mcp__agent-wake__ack` or `/agent-wake ack`.

## Requirements and verified version

- **Verified host:** `@anthropic-ai/claude-code@2.1.348` (interactive terminal TUI)
- **Minimum manifest engine:** `>=2.1.348`
- **Agent Wake binary:** `agent-wake` on `PATH` or an absolute path in
  `AGENT_WAKE_BIN` (relative paths are rejected)

## Setup and teardown

Initialize a local profile once (or use a disposable `--state-dir` for testing):

```sh
agent-wake init
# Optional: start the background scheduler if you also want reminders to fire while Claude Code is closed.
# While an interactive Claude Code session is open, the plugin automatically ticks due reminders when no daemon is running.
agent-wake scheduler start
```

Launch Claude Code with the plugin loaded from this checkout:

```sh
AGENT_WAKE_BIN="$PWD/target/debug/agent-wake" \
  claude --plugin-dir "$PWD/packages/claude-code"
```

Or install from a pinned local checkout via Claude Code's marketplace commands:

```text
/plugin marketplace add /absolute/path/to/agent-wake
/plugin install agent-wake@agent-wake
```

To tear down cleanly, exit Claude Code (`/exit`, which runs `session.end` and
detaches the session lease), uninstall or omit `--plugin-dir`, and remove any
disposable `AGENT_WAKE_STATE_DIR` directory.

## Environment variables

| Variable | Purpose | Default |
|---|---|---|
| `AGENT_WAKE_BIN` | Absolute path to `agent-wake` binary (or bare `agent-wake`) | `agent-wake` |
| `AGENT_WAKE_STATE_DIR` | Private Agent Wake state root | `agent-wake` default |
| `AGENT_WAKE_PROFILE` | Agent Wake profile name | `default` |
| `AGENT_WAKE_HOST_PROFILE` | Host profile token in `SessionRef` | `default` |
| `AGENT_WAKE_AS_BOUND_ADAPTER` | Optional configured bound-adapter profile name | unset (local operator) |
| `AGENT_WAKE_CLAUDE_POLL_MS` | Poll & lease-heartbeat interval (`100..60000` ms) | `5000` |
| `AGENT_WAKE_CLAUDE_LEASE_TTL` | Session lease TTL in seconds (`5..300`) | `45` |

## Native tools and slash commands

Each interactive terminal session binds to consumer `claude-code:<session_id>`
and session reference `claude-code/<host_profile>/<session_id>`.

- **Model tools (strictly scoped via `--as-bound-consumer`):**
  - `mcp__agent-wake__inbox` — list unread (or all) deliveries or inspect one `delivery_id` (never ACKs)
  - `mcp__agent-wake__ack` — explicitly acknowledge handled `delivery_ids`
  - `mcp__agent-wake__schedule` — schedule a one-shot reminder pinned to this chat
  - `mcp__agent-wake__timers` — list reminders for this chat
  - `mcp__agent-wake__cancel` — cancel a scheduled reminder
- **Operator slash command (`/agent-wake`, display-only output):**
  - `/agent-wake status`
  - `/agent-wake inbox [delivery_id]`
  - `/agent-wake ack <delivery_id...> | --all`
  - `/agent-wake schedule [--resume] <delay|rfc3339> <summary>`
  - `/agent-wake timers [--all]`
  - `/agent-wake cancel <timer_id>`
  - `/agent-wake stop` / `/agent-wake resume`
  - `/agent-wake recover <attempt_id> <dismiss|retry> [--verified-old-sender-stopped]`
  - `/agent-wake scheduler [status|start|stop|tick]`

## Closed-Session Interactive Resume

When you start an interactive Claude Code terminal chat with this plugin loaded, the plugin automatically registers your session workspace and terminal surface context (`rex`, `tmux`, `zellij`, or `ghostty`) with `agent-wake resume register`.

Configure a detached launcher once for your terminal surface (replace `rex` with `tmux`, `zellij`, `ghostty`, or `custom --surface-executable /abs/path/to/script`):

```sh
CLAUDE_BIN="$(command -v claude)"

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

Close your tab when you're done. When the reminder fires, Agent Wake reopens your chat in a new terminal tab, hands off the wake as soon as the plugin attaches, delivers the reminder once, and leaves the tab open. **Boundary:** interactive sessions running with this plugin are protected by live `session_leases`; unmanaged Claude Code CLI processes launched without the plugin (or Claude Desktop Code sharing `~/.claude`) remain outside the managed ownership boundary.

## Surface-specific capabilities and limitations

- **Capabilities declared:** `pull: true`, `same_chat_wake: true`,
  `draft_detection: true`, `closed_session_resume: false`,
  `notify_next_turn: false`, `confirmation_threshold: "host_turn_started"`.
- **Interactive terminal only:** Headless (`claude -p`), non-terminal, Desktop,
  and IDE sessions do not mount a live wake receiver.
- **Session transitions:** `/branch`, `/resume`, and `/clear` rebind cleanly via
  `session.load` without relying on `classic.*` (which `sec-default@builtin`
  skips on Team/Enterprise logins). Branching or clearing allocates a new
  `session_id` and `claude-code:<new_session_id>` consumer.
- **Fail-closed guards:** Wakes defer whenever `$.session.info().state.status`
  is missing or not `'idle'` (`busy`, `waiting` for a permission prompt, or
  unknown), whenever `$.prompt.read()` reports a non-empty draft or throws
  (`draft_unknown`), or after Escape/Stop (`session.stop` or
  `{ drop: "...stopped..." }`) until a human composer prompt or
  `/agent-wake resume` clears Stop.
- **Organization policy:** Managed setting `allowManagedModsOnly: true` blocks
  user-sideloaded (`--plugin-dir`) mods unless installed as an organization mod.
- **Closed-session resume:** Not performed by this live Mod (`closed_session_resume: false`).
  Deliveries that arrive while the chat is closed stay durably unread in the
  inbox without spawning an unintended chat.

## Local verification

```sh
claude plugin validate --strict packages/claude-code
claude plugin test packages/claude-code
npm run test:conformance
```
