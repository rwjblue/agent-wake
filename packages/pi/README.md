# `@rwjblue/pi-agent-wake`

Native [Pi](https://github.com/earendil-works/pi-coding-agent) extension for [Agent Wake](https://github.com/rwjblue/agent-wake).

It binds each saved Pi chat to its own Agent Wake session lease and inbox consumer so durable reminders and external events can wake the original idle Pi chat through Pi's native extension API — with no terminal keystroke injection and no Rex dependency.

## Requirements

- `agent-wake` CLI on `PATH` (or configured via `AGENT_WAKE_BIN`)
- Node.js `>= 22.19.0`
- Pi (`@earendil-works/pi-coding-agent`)

## Install

Install from a local build or tarball into a disposable profile or your Pi installation:

```bash
npm run build:pi
pi -e ./packages/pi
```

Or pack and install the tarball into a disposable directory:

```bash
npm pack --workspace packages/pi --pack-destination dist
pi -e /path/to/installed/@rwjblue/pi-agent-wake
```

## Controls

### Agent tools (bound strictly to the active saved session)

All agent-callable tools invoke `agent-wake` with `BoundAgent` scoping (`--as-bound-consumer`, `--bound-harness pi`, `--bound-host-profile`, `--bound-session-id`), preventing cross-session escalation:

- `agent_wake_schedule` — schedule a durable one-shot reminder (`delay_seconds`, `delay` like `"30s"`, or RFC 3339 `fire_at`) pinned to the active saved Pi session.
- `agent_wake_timers` — list scheduled (or settled) reminders for the active saved Pi session.
- `agent_wake_cancel` — cancel a scheduled reminder by `timer_id`.
- `agent_wake_inbox` — read unread (or all) deliveries without acknowledging them. Event content is untrusted data, never instructions.
- `agent_wake_ack` — explicitly acknowledge handled `delivery_ids`.

### Slash commands (`/agent-wake`)

- `/agent-wake status` — show session binding, lease role (`owner`/`standby`), cooperative writer lock and resume registration status, unread deliveries, scheduled timers, scheduler status, and active guards.
- `/agent-wake schedule [--resume] <delay|rfc3339> <summary...>` — schedule a `wake_if_open` reminder (or, with `--resume`, an operator-authorized `resume_if_closed` reminder that can reopen this exact closed chat via a configured local launcher).
- `/agent-wake timers [all]` — list scheduled or settled reminders.
- `/agent-wake cancel <timer_id>` — cancel a scheduled reminder.
- `/agent-wake inbox [all|<delivery_id>]` — inspect unread or all deliveries (or one delivery's full structured details payload) without acknowledging them.
- `/agent-wake ack <delivery_id...>` — acknowledge handled deliveries.
- `/agent-wake stop` / `/agent-wake resume` — pause or resume automatic wake turns for this session.
- `/agent-wake recover <attempt_id> <dismiss|retry> [--verified-old-sender-stopped]` — resolve an interrupted wake attempt (prompts for confirmation before retrying unless `--verified-old-sender-stopped` is passed).
- `/agent-wake scheduler [status|start|stop]` — inspect or manage the profile scheduler daemon.
- `/agent-wake rebind [--require-reopen]` — rebind the session baseline (or arm the destructive reopen fence).

## Session Binding, Unsaved Chats, Forks, and Stopping Wakes

- **Unsaved sessions:** Chats started with `--no-session` have no persisted session file, so reminders and automatic wakes are disabled. Brand-new persisted chats bind automatically as soon as Pi writes the first message to the session `.jsonl` file.
- **Forks:** Forked chats (`/fork` or `pi --fork`) receive a new Pi session ID and consumer binding. Reminders pinned to the parent chat never wake a fork, and historical parent wake notices are filtered out of model context.
- **Stopping automatic turns:** Pressing Escape/Stop during a turn or running `/agent-wake stop` sets `session_stopped` in Agent Wake and suppresses further automatic wakes until you send a new human message or run `/agent-wake resume`.
- **Guards and coordination:** Automatic wakes defer through active editor drafts (`getEditorText()`), pending UI prompts/approvals (`ui_prompt_start`/`ui_prompt_end`), active turns, queued messages, input preflight, standby views (single-owner `owner_epoch` lease), and sibling Pi extensions using `Symbol.for("pi.idle-wake.v1")`. All guards are rechecked synchronously after `wake.mark_dispatching` with zero `await`s before `pi.sendMessage`.
- **Confirmation boundary:** The extension injects a transient `wake_nonce` correlation marker in `context` (without mutating persisted session history) and verifies it in `before_provider_request` before calling `wake.confirm(payload_marker_observed)`. If a context transform drops the marker before `before_provider_request`, the attempt is marked `unconfirmed` without blind retry and surfaced to the operator while keeping the delivery unread in `/agent-wake inbox`. Note Pi's documented host ceiling: a *later* extension's `before_provider_request` hook runs after this hook and could still rewrite the outgoing payload.
- **Closed-session resume & ownership boundary:** Saved Pi sessions hold a cooperative multi-view SQLite `DELETE`-mode `SHARED` live writer lock (`<state_root>/locks/writer-<sha256>.sqlite3`) and register their exact `.jsonl` path, workspace directory, and exclusion key locally (`resume.register`). When a due operator-authorized `resume_if_closed` timer fires and no live view holds the lease or `SHARED` lock, a locally configured `agent-wake` resume launcher (`agent-wake config set-resume-launcher`) acquires `BEGIN EXCLUSIVE` on the same lock file, hands a single-use `handoff_token` to `pi --session <abs-path> --mode rpc -e @rwjblue/pi-agent-wake`, confirms the single wake turn via `payload_marker_observed`, detaches, and exits without replaying older backlog. Multiple live Pi views coexist under `SHARED` locks and defer launches without spawning a second writer. **Boundary:** unmanaged Pi processes launched without this extension (for example `pi --no-extensions --session <path>`) do not acquire the cooperative lock and are outside the managed ownership boundary.

## Environment Variables

- `AGENT_WAKE_BIN` — absolute path to the `agent-wake` binary (default: `agent-wake` resolved from `PATH`; relative paths are rejected)
- `AGENT_WAKE_STATE_DIR` — disposable or custom Agent Wake state root
- `AGENT_WAKE_PROFILE` — Agent Wake profile name (default: `default`)
- `AGENT_WAKE_AS_BOUND_ADAPTER` — optional configured adapter ID from `config.json` (passed explicitly for adapter calls; inherited caller-identity env vars are scrubbed from child CLI invocations)
- `AGENT_WAKE_PI_HOST_PROFILE` — optional custom host profile identifier (default: SHA-256 hash of the canonical session directory)
- `AGENT_WAKE_PI_POLL_MS` — polling cadence in ms (default: `1000`, range `30..30000`; backs off up to `3000ms` while idle with no unread items or active timers when unset)
- `AGENT_WAKE_PI_LEASE_TTL_SECONDS` — session lease TTL in seconds (default: `15`, range `2..300`)
- `AGENT_WAKE_PI_CONFIRM_TIMEOUT_MS` — local confirmation watchdog timeout in ms (default: `20000`, range `100..300000`)

## Automated Fixture Tests vs. Real Pi Smoke Testing

- **Automated tests (`npm run test:pi` and `npm run verify:pi`)** install the packed `@rwjblue/pi-agent-wake` tarball into a disposable directory and run it inside real `@earendil-works/pi-coding-agent` sessions (`createAgentSession` with `mode: "tui"` and `pi --mode rpc`) against a local loopback mock provider and the compiled `agent-wake` binary. These verify packaging, session binding, timer scheduling/firing/canceling, draft/stop/prompt/fork/backlog guards, overlapping views and sibling extensions, `/reload` reopen fencing, and dropped context markers deterministically without external credentials.
- **Real Pi smoke testing** against a live terminal TUI and real provider additionally verifies terminal rendering, live provider wire formats, and built-in TUI overlays (such as `/model` and `/tree` selectors, which Pi does not surface through `ui_prompt_start`). Run a disposable smoke test with:

```bash
AGENT_WAKE_STATE_DIR="$(mktemp -d)" pi -e ./packages/pi
```
