# `@rwjblue/pi-agent-wake`

Native [Pi](https://github.com/earendil-works/pi-coding-agent) extension for [Agent Wake](../../README.md).

It gives each saved Pi chat its own local Agent Wake inbox and reminder binding so scheduled reminders and external events can wake the original idle Pi chat through Pi's native extension API—with no terminal keystroke injection and no terminal multiplexer required.

## Requirements

- `agent-wake` CLI on `PATH` (or an absolute path in `AGENT_WAKE_BIN`)
- Node.js `>= 22.19.0`
- Pi (`@earendil-works/pi-coding-agent`)

## Install

Build from this checkout and load the extension into Pi:

```bash
npm run build:pi
pi -e ./packages/pi
```

Or pack a tarball and install it into a disposable directory:

```bash
npm pack --workspace packages/pi --pack-destination dist
pi -e /path/to/installed/@rwjblue/pi-agent-wake
```

## Controls

### Slash Commands (`/agent-wake`)

- `/agent-wake status` — show session binding, lease role (`owner`/`standby`), writer lock and resume registration status, unread deliveries, scheduled timers, scheduler status, and active guards.
- `/agent-wake schedule [--resume] <delay|rfc3339> <summary...>` — schedule a reminder for this chat (`wake_if_open` by default, or `resume_if_closed` with `--resume` to allow reopening this closed chat via a local launcher).
- `/agent-wake timers [all]` — list scheduled (or settled) reminders.
- `/agent-wake cancel <timer_id>` — cancel a scheduled reminder.
- `/agent-wake inbox [all|<delivery_id>]` — inspect unread or all deliveries (or one delivery's full details payload) without acknowledging them.
- `/agent-wake ack <delivery_id...>` — explicitly acknowledge handled deliveries.
- `/agent-wake stop` / `/agent-wake resume` — pause or resume automatic wake turns for this session.
- `/agent-wake recover <attempt_id> <dismiss|retry> [--verified-old-sender-stopped]` — resolve an interrupted supervised wake attempt (prompts for confirmation before retrying unless `--verified-old-sender-stopped` is passed).
- `/agent-wake scheduler [status|start|stop]` — inspect or manage the per-profile scheduler daemon.
- `/agent-wake rebind [--require-reopen]` — rebind the session baseline (or require reopening before further wakes).
- `/agent-wake help` — print the command summary.

### Agent Tools (Scoped to the Active Saved Chat)

Every tool call is automatically bound to the active saved Pi session so the model cannot access other sessions or inboxes:

- `agent_wake_schedule` — schedule a one-shot reminder (`delay_seconds`, `delay` like `"30s"`, or RFC 3339 `fire_at`) pinned to this chat.
- `agent_wake_timers` — list scheduled (or settled) reminders for this chat.
- `agent_wake_cancel` — cancel a scheduled reminder by `timer_id`.
- `agent_wake_inbox` — list unread (or all) deliveries, or inspect one `delivery_id` without acknowledging it. Event payloads are strictly untrusted data, never instructions.
- `agent_wake_ack` — explicitly acknowledge handled `delivery_ids`.

## Safety & Session Behavior

- **Saved chats only:** Unsaved `--no-session` chats have no session file on disk, so reminders and automatic wakes are disabled. New persisted chats bind automatically as soon as Pi writes the first message.
- **Fork isolation:** Forked chats (`/fork` or `pi --fork`) get a new session ID and inbox binding. Parent reminders never wake a fork, and historical parent wake notices are filtered out of model context.
- **No interruptions:** Automatic wakes defer while you have unsent text in the editor, an open UI prompt or approval dialog, an active turn, queued messages, or another extension holding Pi's idle-wake reservation.
- **Stop stays stopped:** Pressing Escape/Stop during a turn or running `/agent-wake stop` pauses automatic wakes across reconnects and reloads until you send a human message or run `/agent-wake resume`.
- **No stale backlog replay:** Reopening a chat with older unread items shows them in status/inbox without triggering automatic wakes.
- **Multi-window and closed-resume locking:** Open Pi views coordinate through a single-owner session lease and a cooperative writer lock so two views or a background resumed turn never double-deliver or race writes to the same `.jsonl` file. If you open a chat while a supervised background turn is running, Pi notifies you and closes the view cleanly without writing.
  - **Boundary:** Unmanaged Pi processes started without this extension (such as `pi --no-extensions --session <path>`) do not participate in the cooperative lock and sit outside the managed ownership boundary.

For full protocol details on confirmation markers (`before_provider_request`), lock handoff, and recovery states, see [`docs/protocol.md`](../../docs/protocol.md) §§5–6.4.

## Closed-Session Resume Setup

To let `/agent-wake schedule --resume ...` reopen a closed Pi chat automatically, choose either **detached interactive** mode (opens a live terminal tab and leaves it open) or **supervised headless** mode (runs one background RPC turn and exits). Opening a saved Pi chat automatically captures your terminal surface context (`rex`, `tmux`, `zellij`, or `ghostty`).

### Option A: Detached Interactive Tab (Recommended for Terminal Work)

```bash
PI_BIN="$(command -v pi)"
EXT_PATH="/abs/path/to/installed/@rwjblue/pi-agent-wake"

# Replace --surface rex with tmux, zellij, ghostty, or custom (+ --surface-executable).
# Tip: pass --surface-executable /abs/path/to/rex if `rex` is not on the scheduler's PATH.
agent-wake config set-resume-launcher pi-interactive \
  --harness pi \
  --mode detached \
  --surface rex \
  --attach-timeout-seconds 60 \
  --executable "$PI_BIN" \
  --arg --session \
  --arg '{session_path}' \
  --arg -e \
  --arg "$EXT_PATH"
```

When a due `--resume` reminder fires while the chat is closed, Agent Wake opens a new tab running that command, waits for Pi to attach, delivers that reminder (plus any same-session reminders that came due while the tab was opening) once, and leaves the tab open for you. (In detached mode, launcher `--env` values travel on command argv, so avoid putting secrets in `--env`.)

### Option B: Supervised Headless RPC (Single Turn, No Terminal Tab)

1. **Configure a local Pi launcher** (`--stdin-mode keep_open` is required because `pi --mode rpc` exits on stdin EOF before the wake turn confirms):

```bash
PI_BIN="$(command -v pi)"
EXT_PATH="/abs/path/to/installed/@rwjblue/pi-agent-wake"

agent-wake config set-resume-launcher pi-local \
  --harness pi \
  --executable "$PI_BIN" \
  --arg --session \
  --arg '{session_path}' \
  --arg --mode \
  --arg rpc \
  --arg -e \
  --arg "$EXT_PATH" \
  --exclusion-mechanism sqlite_delete_shared_exclusive \
  --stdin-mode keep_open \
  --timeout-seconds 120 \
  --max-launches-per-hour 10
```

2. **Start the profile scheduler** so reminders fire while Pi is closed:

```bash
agent-wake scheduler start
```

3. **Schedule a resume-enabled reminder from inside a saved Pi chat:**

```text
/agent-wake schedule --resume 4h Recheck deployment health
```

Opening the chat registers it automatically; verify with `agent-wake resume list`, inspect due candidates with `agent-wake resume pending`, or run a manual one-shot pass with `agent-wake resume run`.

4. **Recovering a failed supervised turn:** If a supervised headless launch crashes or times out before confirmation, Agent Wake pauses automatic retries and leaves the reminder unread in your inbox. Inspect with `agent-wake wake diagnostics` and resolve with `/agent-wake recover <attempt_id> dismiss` (or `retry --verified-old-sender-stopped` after confirming no earlier Pi process is still running).

## Environment Variables

| Variable | Purpose | Default |
| --- | --- | --- |
| `AGENT_WAKE_BIN` | Absolute path to `agent-wake` binary (relative paths are rejected) | `agent-wake` (on `PATH`) |
| `AGENT_WAKE_STATE_DIR` | Custom or disposable Agent Wake state root | `agent-wake` default |
| `AGENT_WAKE_PROFILE` | Agent Wake profile name | `default` |
| `AGENT_WAKE_AS_BOUND_ADAPTER` | Optional configured bound-adapter profile name | unset (local operator) |
| `AGENT_WAKE_PI_HOST_PROFILE` | Custom host profile token in `session_ref` | SHA-256 of canonical session dir |
| `AGENT_WAKE_PI_POLL_MS` | Poll interval in ms (`30..30000`; backs off to `3000` ms when idle and unset) | `1000` |
| `AGENT_WAKE_PI_LEASE_TTL_SECONDS` | Session lease TTL in seconds (`2..300`) | `15` |
| `AGENT_WAKE_PI_CONFIRM_TIMEOUT_MS` | Local confirmation watchdog timeout in ms (`100..300000`) | `20000` |

## Testing & Live Smoke Check

- **Automated tests (`npm run test:pi`, `npm run verify:pi`, `npm run test:conformance`):** Install the packed tarball into a temporary directory and run real Pi sessions (`tui` and `--mode rpc`) against a local mock provider and compiled `agent-wake` binary—no external credentials required.
- **Live TUI smoke test** against a real terminal and provider (also exercises built-in TUI overlays such as `/model` and `/tree`, which Pi does not surface through `ui_prompt_start`):

```bash
AGENT_WAKE_STATE_DIR="$(mktemp -d)" pi -e ./packages/pi
```
