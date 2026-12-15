# AW-03: Claude Code CLI Wake Capability Investigation

**Scope:** Stock **Claude Code CLI** terminal client only (`@anthropic-ai/claude-code`), **verified strictly on tested build `2.1.348`** (commit `e8a32e25ef37`). Neither Claude Desktop Chat nor its Code tab inherits these findings. Official documentation states Mods were introduced in `>=2.1.287`, which is **documented only** — do not infer verified wake behavior across untested `>=2.1.287` releases without running the probe on the target build.

## Headline verdict

1. **Same-chat idle wake (live terminal session):** **Supported (`observed` on `2.1.348`)** via **Claude Code CLI Mods** (plugin worker-thread JS/TS function hooks declared in `hooks/hooks.json` `"modules": [...]` — distinct from shell **Settings Hooks** in `.claude/settings.json`). A Mod polling or receiving events from a background callback (`$.clock.every`) can start one attributed turn in an exact saved conversation after it goes idle via `$.prompt.submit({ text })` — without keystroke injection, transcript edits, permission bypass, user impersonation, or picking the latest conversation.
   - **Strongest guardrails (`observed` on `2.1.348`):** Re-check `$.session.id()`, `$.session.info().state?.status === 'idle'` (excludes `busy` and `waiting` such as `waitingFor: "permission prompt"`), and `$.prompt.read().text.length === 0` (fail-closed if `$.prompt.read()` errors) immediately before calling `$.prompt.submit({ text })`, and rebind on `session.load` (not just `session.start`) so `/branch`, `/resume`, and `/clear` do not leave the watcher detached.
   - **Alternative live surfaces:**
     - **Channels (`notifications/claude/channel`)** is **documented only / `unknown` live** without real Anthropic auth and GrowthBook feature flags; in our unauthenticated loopback test Claude Code connected to the stdio MCP server and silently logged `Channel notifications skipped: channels feature is not currently available` with zero error back to the server.
     - **Settings Hooks (`asyncRewake: true` exiting with code 2)** **can (`observed` on `2.1.348`)** wake an idle interactive session — challenging the common assumption that settings hooks can never wake an idle session — but it is unsuitable as a primary wake transport because it has finite timeouts, re-triggers `Stop` loops unless carefully gated, lacks draft/state guards, and frames deliveries as `"Stop hook blocking error"`.
2. **Exact closed-session resume:** **Supported (`observed` on `2.1.348`)** via `claude -p --resume <session_id> "<prompt>"` (headless one-shot) and `claude --bg --resume <session_id> "<prompt>"` (background daemon, attachable with `claude attach <short-id>`). Both preserve the exact `session_id` UUID and reject unknown UUIDs (`exit 1`, zero provider requests). Note that `claude --bg --resume` exiting `0` (`backgrounded · <short-id>`) reports **daemon startup only**, **not** turn start or completion.
   - **Critical concurrency hazard (`observed` on `2.1.348`):** Claude Code has **no single-writer lock** on session `.jsonl` transcripts. Two concurrent `claude -p --resume <id>` runs both succeed, append sibling `parentUuid` chains into the same `.jsonl`, and silently orphan the earlier concurrent branch from subsequent linear history. Single-writer lease enforcement is mandatory before issuing any closed-session resume.
3. **Host confirmation vs inbox ACK (`wake.confirm` != `acked_at`):** Host turn/step/provider signals (`submit.resolved`, `turn.start`, `turn.step` begin, `turn.complete`, and `claude -p --resume --output-format json` result) advance **`wake.confirm` / duplicate-suppression state only** — they **never** set `acked_at` or mark an inbox delivery read. Only an explicit consumer/model/operator `events.ack` sets `acked_at`.

---

## Environment, versions, and primary sources

### Disposable test environment

- **Host OS / arch:** Linux `6.12.115+` (`x86_64`)
- **Node.js / npm:** `v22.24.0` / `10.9.9`
- **Terminal multiplexer:** `tmux` (used strictly for automated test-fixture operator simulation — see [Keystroke boundary disclosure](#test-fixture-keystroke-boundary))
- **Installed Claude Code CLI:** `@anthropic-ai/claude-code@2.1.348` installed into a disposable prefix (`/tmp/claude-install`, `npm --prefix /tmp/claude-install install --no-save @anthropic-ai/claude-code@2.1.348`)
  - `claude --version`: `2.1.348 (Claude Code)` (binary build commit `e8a32e25ef37`, `builtAt: 2026-12-15T04:08:40Z`; npm `stable` tag `2.1.345`, `latest` tag `2.1.348`)
- **Anthropic account / spend boundary:** No live Anthropic login (`claude auth status` -> `loggedIn: false`, `authMethod: "none"`). All live CLI experiments ran against a disposable `CLAUDE_CONFIG_DIR` and a local loopback mock `/v1/messages` SSE server (`experiments/claude-code/scripts/mock-anthropic-api.mjs`) with a fake API key and `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1`. Zero credentials used; zero API spend incurred.

### Primary sources & revisions examined

- **Existing Claude adapter draft (lead only — not merged or depended on):** [`rwjblue/agent-pr-alerts#9`](https://github.com/rwjblue/agent-pr-alerts/pull/9) ("Wake saved Claude Code chats for PR feedback"), head branch `rwjblue/pr-alerts-claude-code`, examined at commit **`51864781f6a77886fc85ad0534b557581ccb5cf3f3fb1d06cbc19c975f574121`** (base `a92214b049f346566e7d8f9d4131505c29dd8a5d5c4b112365225e3d728dd0fd`).
- **Upstream Claude Code source & types:** `anthropics/claude-code` `main` at commit **`423b0af50385d0ad9dbe50a1bed290556f005a77`**:
  - Mods TypeScript API definitions (`claude-code.d.ts`, 25,944 lines) — diffed directly against the `.claude-plugin/types/claude-code/index.d.ts` emitted locally by installed `2.1.348` (matching except for one JSDoc comment line in `AgentLimits`).
  - Built-in security mod `sec-default@builtin` (`cc-plugin-sec-default` register module, 879 lines) — inspected to verify exact Team/Enterprise/managed-policy hook blocking behavior.
- **Official Claude Code documentation (fetched 2026-12-15):**
  - Mods: [Overview](https://code.claude.com/docs/en/plugins/mods), [API](https://code.claude.com/docs/en/plugins/mods/api), [Events](https://code.claude.com/docs/en/plugins/mods/events), [Reference](https://code.claude.com/docs/en/plugins/mods/reference), [Test](https://code.claude.com/docs/en/plugins/mods/test), [Admin](https://code.claude.com/docs/en/plugins/mods/admin), [Troubleshoot](https://code.claude.com/docs/en/plugins/mods/troubleshoot)
  - Channels: [Channels](https://code.claude.com/docs/en/channels), [Channels reference](https://code.claude.com/docs/en/channels-reference)
  - Hooks, CLI, and Sessions: [Hooks](https://code.claude.com/docs/en/hooks), [CLI reference](https://code.claude.com/docs/en/cli-reference), [Sessions](https://code.claude.com/docs/en/sessions)

### Architectural distinction: CLI Mods vs Settings Hooks

Claude Code exposes two completely different extension mechanisms that share the word "hooks":
- **Claude Code CLI Mods (Function Hooks):** Plugin ES modules listed under `hooks/hooks.json` (`"modules": ["./register.js"]`). They execute persistently inside a sandboxed worker thread in the Claude Code process with no Node/timer globals, interacting solely through the typed `$` host API (`$.clock`, `$.session`, `$.prompt`, `$.store`, `$.ui`, `$.process`, `$.fs`, `$.http`). They are validated statically (`claude plugin validate`), testable offline (`claude plugin test`), and governed by `sec-default@builtin` and `allowManagedModsOnly`.
- **Settings Hooks:** Short-lived external command/HTTP/prompt hooks configured in `.claude/settings.json` / `~/.claude/settings.json` under `"hooks": { "SessionStart": [...], "UserPromptSubmit": [...], "Stop": [...], "Notification": [...] }`. They are spawned per event with JSON on stdin, have no `$` API, no composer-draft read, and no persistent in-process session state.

---

## Capability findings by surface

Status labels follow AW-03 strictly: **`observed`** (verified experimentally on **tested `2.1.348` only**), **`documented only`** (stated in official docs or upstream source, not verified live), **`unsupported`** (surface cannot perform the capability), or **`unknown`** (requires live Anthropic auth/org policy outside this VM).

### 1. Claude Code CLI Mods (Function Hooks — verified on `2.1.348`; `>=2.1.287` documented only)

Primary recommended surface for live interactive terminal sessions on tested builds.

| Capability | Status | Evidence & exact behavior | Strongest safe fallback |
|---|---|---|---|
| **Pull** | **observed** | Mods can register slash commands (`$.command.register` / `command.run`) and model tools (`$.tool.register` / `tool.run`), or run external commands via `$.process.run` / `$.http`. Verified on `2.1.348` in `wake-probe` (`command.run`) and PR #9 (`claude plugin test` passed 2/2). | MCP tool or shell CLI invoked by user/model. |
| **Passive notice** | **observed** | `$.ui.status(text)` renders a persistent status-bar notice without starting a turn (observed live on `2.1.348`: `⚠ wake-exp: deferred: draft (22 chars)` and `⚠ wake-exp: deferred: waiting`). `$.ui.toast(...)` and `$.ui.notify(...)` are **documented only** in `index.d.ts`. | Settings `Notification` hook or terminal OSC/bell. |
| **Next-turn context** | **documented only** | `prompt.context` / `prompt.attachment` / `prompt.section` hooks attach context to the next user turn, **but** `sec-default@builtin` skips user-tier hooks on all `prompt.*` context events on Team/Enterprise or managed machines. | Settings `UserPromptSubmit` hook (`additionalContext`, **observed**). |
| **Same-chat idle wake** | **observed** | `$.prompt.submit({ text })` from a `$.clock.every` callback starts an attributed turn in an idle interactive session (`origin: { kind: "plugin", name }`), framing the model input as `"The <name> plugin sent a message:\n...\n\nThis is how Claude Code surfaces a prompt a plugin submits between turns — it starts this turn in the user's place. Address the message above."` Verified live on `2.1.348` with two saved sessions A and B in one directory: A's unique marker appeared in the correlated `turnId` and mock `/v1/messages` request carrying A's prior history; B's `.jsonl` SHA-256 hash was unchanged and B received zero provider requests. | Passive notice (`$.ui.status`) + next-turn `UserPromptSubmit` context when blocked by policy or Escape. |
| **Exact closed-session resume** | **unsupported** (in-process) | A Mod only runs inside a live Claude Code process; `$.session.send({ to: { sessionId }, text })` to an exited session returned `{ isDelivered: false, reason: "no live session on this machine has id ..." }` (**observed**). | External launcher invoking `claude -p --resume <id>` or `claude --bg --resume <id>` (**observed**). |
| **Host confirmation** | **observed** | `$.prompt.submit()` does **not** resolve on enqueue; when queued behind a busy turn or permission dialog, it remains pending and resolves only when dequeued to start its turn (within ~1–2ms of `turn.start`) or resolves `{ drop: "<reason>" }` if dropped. Still precedes `turn.step` (which itself precedes the HTTP `POST /v1/messages` request). Pairing `submit.resolved` (no `drop`) with correlated `turnId` in `turn.start` / `turn.step` begin / `turn.complete` records observed host progression for **`wake.confirm` / suppression only** (never `acked_at`). | Record observed evidence level (`submit_resolved` vs `turn_step_begin` vs `turn_complete`) in `wake.confirm` without setting `acked_at`. |

**Additional Mod invariants observed on `2.1.348`:**
- **Re-entrancy deadlock guard (`observed`):** Calling `$.prompt.submit()` synchronously inside a `command.run` hook is rejected by the engine (`"called from a command.run hook, it would wait on the turn this hook is holding; submit from a later event (turn.complete) (host check)"`). Submissions must come from a background callback (`$.clock.*`) or post-turn event (`turn.complete`, `session.state`).
- **Self-hook invisibility (`observed`):** A Mod's own `$.prompt.submit()` does **not** invoke its own `on('prompt.submit')` listener (only `origin.kind === 'composer'` and `origin.kind === 'peer'` entered our `prompt.submit` hook).
- **Peer wake (`$.session.send`, `observed`):** Works between two live local sessions over `/tmp/cc-socks/<pid>.sock`. The target receives `session.receive`, queues it while busy, and auto-submits it when idle wrapped in `<cross-session-message ...>` with anti-permission-laundering instructions. Fails cleanly for exited sessions.

---

### 2. Claude Code Channels (`notifications/claude/channel`, Research Preview)

An MCP stdio server declaring `capabilities: { experimental: { 'claude/channel': {} } }` that pushes events via JSON-RPC notification `notifications/claude/channel`.

| Capability | Status | Evidence & exact behavior | Strongest safe fallback |
|---|---|---|---|
| **Pull** | **observed** (MCP handshake) | Standard MCP tools exposed on the same server (`tools/list` observed on `2.1.348`). | Plain MCP server without channels. |
| **Passive notice** | **unsupported** | Channel notifications are designed to inject `<channel source="...">` turns, not status-bar-only notices. | Mod `$.ui.status` or Settings `Notification` hook. |
| **Next-turn context** | **unsupported** | No next-turn-only attachment mode; notifications push immediately when allowed. | Settings `UserPromptSubmit` hook. |
| **Same-chat idle wake** | **unknown** (live delivery) / **documented only** | Official docs describe pushing `<channel source="...">` into an open interactive session. **Observed negative/gating result on `2.1.348`:** Without live Anthropic auth + GrowthBook feature flag fetch, Claude Code connects to `wake-chan` over stdio, receives `notifications/claude/channel`, and silently drops it (`[DEBUG] MCP server "wake-chan": Channel notifications skipped: channels feature is not currently available`). Also requires per-session CLI opt-in (`--channels plugin:<name>@<marketplace>` or interactive-only `--dangerously-load-development-channels`) and `channelsEnabled: true` + `allowedChannelPlugins` on Team/Enterprise. Not supported on Bedrock/Vertex/Foundry. | Claude Code CLI Mod (`$.prompt.submit`). |
| **Exact closed-session resume** | **unsupported** | Channels only push into an already-running interactive session; `-p` mode with `--dangerously-load-development-channels` exited `0` without activating channel delivery (**observed**). | `claude -p --resume <id>` / `claude --bg --resume <id>`. |
| **Host confirmation** | **unsupported** (`observed` negative) | JSON-RPC notifications (`notifications/claude/channel`) have no `id` and return no response. When feature-gated or dropped, the MCP server receives **zero error or acknowledgement** (**observed**). | Mod `$.prompt.submit()` + correlated `turn.step` / `turn.complete` (`wake.confirm`). |

**Challenged assumption (`observed` on `2.1.348`):** Documentation does not advertise session-ID injection into MCP servers, so it is commonly assumed a Channel MCP server cannot identify the host session. On `2.1.348`, Claude Code **did** pass `CLAUDE_CODE_SESSION_ID` and `CLAUDE_PROJECT_DIR` (along with internal `CLAUDE_CODE_MESSAGING_SOCKET` / `CLAUDE_CODE_MESSAGING_TOKEN`) in the spawned stdio MCP server's environment. However, that environment variable is frozen at MCP process spawn and is not a documented contract for tracking in-process `/branch`, `/resume`, or `/clear` transitions.

---

### 3. Settings Hooks (`.claude/settings.json` / `~/.claude/settings.json`)

External shell/HTTP/prompt hooks configured in settings JSON (distinct from CLI Mods).

| Capability | Status | Evidence & exact behavior | Strongest safe fallback |
|---|---|---|---|
| **Pull** | **unsupported** | Hooks react to Claude Code lifecycle events; they do not expose user/model pull tools. | MCP tool or Mod slash command. |
| **Passive notice** | **documented only** | `Notification` hook runs shell commands (e.g. desktop/terminal alerts) on attention events without starting a turn. `SessionStart` / `UserPromptSubmit` / `Stop` observed receiving JSON payloads including `session_id`, `transcript_path`, `cwd`, `prompt_id`, `permission_mode`. | Mod `$.ui.status`. |
| **Next-turn context** | **observed** | `UserPromptSubmit` returning `{"hookSpecificOutput":{"hookEventName":"UserPromptSubmit","additionalContext":"..."}}` injected `UserPromptSubmit hook additional context: INJECTED_NEXT_TURN_CONTEXT_MARKER` directly into the `/v1/messages` request payload on the next turn. | Mod `$.ui.status` + explicit pull. |
| **Same-chat idle wake** | **observed** (via `asyncRewake: true`, **not recommended**) | **Challenged assumption:** Ordinary `UserPromptSubmit` and synchronous `Stop` hooks cannot wake an idle session. However, a `Stop` command hook configured with `"asyncRewake": true` that waited 2s after the session went idle and exited with code `2` **did wake the idle interactive session** and triggered a new `/v1/messages` request (`HOOK_REPLY_2`). **Why it is unsuitable as a primary wake mechanism:** (1) bounded by finite hook `timeout` (cannot act as a permanent daemon without re-arming), (2) observed triggering an infinite `Stop` -> `asyncRewake` -> wake -> `Stop` loop (`HOOK_REPLY_2` -> `HOOK_REPLY_3`) unless explicitly suppressed via `stop_hook_active` / state files, (3) no `$.prompt.read()` draft check or permission-wait awareness, and (4) injects error-shaped framing (`<task-notification><summary>Stop hook feedback</summary></task-notification><system-reminder>Stop hook blocking error from command "Stop": ...</system-reminder>`). | Claude Code CLI Mod (`$.prompt.submit`) for live wake; `UserPromptSubmit` for next-turn context. |
| **Exact closed-session resume** | **unsupported** | Settings hooks only execute inside an active Claude Code process. | `claude -p --resume <id>` / `claude --bg --resume <id>`. |
| **Host confirmation** | **unsupported** | `asyncRewake` exit code 2 is fire-and-forget; the exited child process receives no confirmation of whether a model request ran. | Mod `$.prompt.submit()` + correlated `turn.step` (`wake.confirm`). |

---

### 4. CLI Resume & Background Daemon (`claude -p --resume`, `claude --bg --resume`, `claude --resume`)

Primary surface for reopening an exited conversation by exact `session_id`.

| Capability | Status | Evidence & exact behavior | Strongest safe fallback |
|---|---|---|---|
| **Pull** | **unsupported** (transport only) | Launches or resumes a session; pull happens via tools inside the session. | CLI/MCP pull. |
| **Passive notice** | **unsupported** | Resuming with a prompt immediately runs a turn. | External OS notification / inbox listing. |
| **Next-turn context** | **documented only** | `--append-system-prompt` can supply extra system instructions on resume. | Settings `UserPromptSubmit`. |
| **Same-chat idle wake** | **unsupported / unsafe** (`observed` hazard) | Running `claude -p --resume <id>` while an interactive process already holds `<id>` does **not** wake the open TUI and **corrupts linear history** by creating a competing `parentUuid` branch in the same `.jsonl` file (**observed**). | Live Mod `$.prompt.submit` when a live lease exists; resume only when no live owner holds `<id>`. |
| **Exact closed-session resume** | **observed** | Both `claude -p --resume <ID> "<prompt>" --output-format json` and `claude --bg --resume <ID> "<prompt>"` resumed the exact saved `session_id`, appended to `<ID>.jsonl`, and left sibling session B's `.jsonl` byte-identical with zero B provider requests. Nonexistent UUID failed cleanly with exit code `1` (`No conversation found with session ID: ...`) and zero provider requests. `claude --bg --resume` printed `backgrounded · <short-id>` with `claude attach`, `claude logs`, and `claude stop` controls. | Interactive `claude --resume <ID>` prompt printed for the user when headless execution is disallowed. |
| **Host confirmation** | **observed** (`-p` only; **`--bg` startup is NOT completion**) | `claude -p --resume <ID> --output-format json` returns structured JSON (`session_id`, `is_error`, `stop_reason`, `usage`, `permission_denials`, `result`) only after the turn finishes — usable for **`wake.confirm` / suppression only** (never `acked_at`). By contrast, **`claude --bg --resume` exiting `0` confirms background daemon startup only, not turn start, model request dispatch, or turn completion**; callers must not treat `--bg` exit `0` as host confirmation or completion. | Use `claude -p --resume --output-format json` (or stream-json) when synchronous `wake.confirm` evidence is required; keep inbox unread until explicit `events.ack`. |

---

### 5. MCP Tools / Slash Commands (Explicit Pull)

| Capability | Status | Evidence & exact behavior | Strongest safe fallback |
|---|---|---|---|
| **Pull** | **observed** | User or model explicitly invokes an MCP tool or Mod slash command (`command.run` / `tools/list` observed on `2.1.348`). | N/A — this is the universal baseline fallback. |
| **Passive notice / Next-turn context / Idle wake / Closed resume / Host confirmation** | **unsupported** | Plain MCP request-response tools are pull-only and cannot initiate turns or deliver unsolicited notices. | Pair with Mod (live) + CLI resume (closed). |

---

## Session identity across resume, fork, branch, and clear

Session transcripts are stored per working directory at `$CLAUDE_CONFIG_DIR/projects/<cwd-slug>/<session_id>.jsonl` where `<session_id>` is a UUID. All transitions below were **observed live on `2.1.348`**:

| Operation | `session_id` result | Exact Mod events observed (in order) | Transcript effect |
|---|---|---|---|
| Initial start (`claude`) | New UUID `A` | `classic.SessionStart(source: "startup")` -> `session.start` | Creates `A.jsonl` on first turn |
| Closed headless resume (`claude -p --resume A`) | **Preserved (`A`)** | Fresh process `session.start` | Appends to `A.jsonl`; `B.jsonl` untouched |
| Closed background resume (`claude --bg --resume A`) | **Preserved (`A`)** | Fresh background daemon process (startup != completion) | Appends to `A.jsonl`; attachable via `claude attach` |
| Headless fork (`claude -p --resume A --fork-session`) | **Changed (new UUID `F`)** | Fresh process `session.start` | Creates `F.jsonl`; `A.jsonl` untouched |
| In-process `/branch` | **Changed (new UUID `A2`)** | `session.state(busy)` -> `session.load` (`hasMessages: true`, no `id`) -> `session.end(reason: "resume", sessionId: A)` -> `classic.SessionStart(source: "fork", session_id: A2)` -> `session.load` resolves `{ id: A2 }` -> `session.state(idle)`. **`session.start` does NOT re-fire.** | Creates `A2.jsonl`; `A.jsonl` untouched |
| In-process `/resume A` | **Restored (`A`)** | `session.state(busy)` -> `session.load(id: A)` -> `session.end(reason: "resume", sessionId: A2)` -> `classic.SessionStart(source: "resume", session_id: A)` -> `session.load` resolves `{ id: A }` -> `session.state(idle)`. **`session.start` does NOT re-fire.** | Rebinds live process to `A.jsonl`; existing `$.clock.every` timer keeps running and successfully woke `A` afterward |
| In-process `/clear` | **Changed (new UUID `C`)** | `session.state(busy)` -> `session.load(messages: [])` -> `session.end(reason: "clear", sessionId: A)` -> `classic.SessionStart(source: "clear", session_id: C)` -> `session.load` resolves `{ id: C }` -> `session.state(idle)`. **`session.start` does NOT re-fire.** | Fresh conversation `C` |
| Process exit (`/exit`) | Ended | `session.end(reason: "prompt_input_exit", sessionId: ...)` | Process exits cleanly |

**Two critical identity rules proven by these traces:**
1. **Rebind on `session.load`, never on `classic.SessionStart` or `session.start` alone:** `session.start` only fires once per process, and `classic.SessionStart` is skipped for user-tier mods when `sec-default@builtin` is seated. Hooking `session.load` (reading `res.id` after `await next(e)`) works across `/branch`, `/resume`, and `/clear` and is **not** blocked by `sec-default@builtin`. Also note `/branch` emits `session.end` with `reason: "resume"` (not `"fork"`), so `session.end` must **not** permanently tear down the watcher unless `reason` is a terminal exit (`prompt_input_exit`, `logout`, `unload`).
2. **Re-check `await $.session.id()`, `$.session.info()`, and `$.prompt.read()` immediately before `$.prompt.submit()` on every path:** Because `$.clock.every` and async I/O callbacks can span a `/branch`, `/resume`, `/clear`, or newly typed draft even with zero artificial delay, the adapter must re-verify session identity, idle state, and an empty composer (failing closed if `$.prompt.read()` throws) right before submitting. Both zero-delay unit checks (`wake-probe.test.ts`) and live race checks (`run-live-probes.mjs`) verify these gates.

---

## Host confirmation: accepted/queued vs turn started vs model request started vs inbox ACK

Our live traces on `2.1.348` reveal a strict four-stage boundary:

1. **Idle submission (`t1-idle-wake`, observed timestamps in ms):**
   - `T+0ms`: `submit.calling` (`state: { status: "idle" }`)
   - `T+14ms`: `session.state` -> `busy`
   - `T+19ms`: `turn.start` (`turnId` allocated; attributed plugin wrapper already applied)
   - `T+21ms`: **`submit.resolved`** (`{ text, origin: { kind: "plugin", name: "wake-exp" } }`)
   - `T+22ms`: `turn.step.begin` (`index: 0, model: "claude-opus-5-5"`)
   - `T+27ms`: HTTP `POST /v1/messages?beta=true` received by mock API server
   - `T+99ms`: `turn.step.end` (`stopReason: "end_turn"`) -> `T+101ms`: `turn.complete` -> `T+109ms`: `session.state` -> `idle`

2. **Busy / queued submission (`t2b-clean-queued`, observed):**
   - `T+0ms`: `submit.calling` while a 7-second slow turn is running (`state: { status: "busy" }`).
   - **The promise does NOT resolve when queued.** It stays pending for the entire 7 seconds while the active turn finishes.
   - `T+6970ms`: Active turn finishes (`turn.complete` -> `session.state: idle`).
   - `T+6972ms`: **`submit.resolved`** (`{ text, origin: { kind: "plugin", name } }`) fires as the prompt is dequeued.
   - `T+6973ms`: `turn.start` -> `T+6974ms`: `session.state: busy` -> `T+6976ms`: `turn.step.begin`.

3. **Cancelled while queued (`t4-busy-queued` / `t5a-queued-before-esc`, observed):**
   - When the user pressed Escape during the busy turn, both pending `$.prompt.submit()` promises resolved with **`{ drop: "the prompt was removed from the queue before it ran" }`**. No `turn.start` or `/v1/messages` request occurred.

**Takeaway for delivery guarantees (aligned with AW-07):**
- **`submit.resolved` without `drop`** proves the host dequeued the prompt and initiated a turn — **not** that the model API request was sent or succeeded.
- **`turn.step.begin`** (correlated by `turnId` from `turn.start` matching the wake nonce/marker) precedes the HTTP `POST /v1/messages` call by several milliseconds, so it is a pre-provider step hook, not universal proof of provider receipt; **`turn.complete` (`isAborted: false`)** reports host turn settlement.
- **None of these signals ever set `acked_at`:** `{ drop }` means known unsent (release/defer without confirming). Correlated `submit.resolved` / `turn.step.begin` / `turn.complete` (or `claude -p --resume --output-format json` completion) advance **`wake.confirm` / duplicate-suppression state only**. The underlying inbox item remains **unread (`acked_at = null`)** until the consumer/model/operator explicitly calls `events.ack`. If the process crashes after a successful turn and before explicit ACK, the delivery stays unread without silent wake replay.

---

## Failure modes, concurrency, and policy restrictions

### Composer draft, permission waits, and Escape cancellation (`observed` on `2.1.348`)

| Scenario | Observed behavior on `2.1.348` | Adapter policy |
|---|---|---|
| **User typing a draft in composer** | `$.prompt.read()` returned `{ text: "unsent user draft text", cursor: 22 }`. Guarded submit cleanly deferred and updated status bar (`deferred: draft (22 chars)`). **Notable finding:** even an *unguarded* `$.prompt.submit()` did **not** clobber or clear the user's draft (`beforeBox` and `afterBox` both stayed `"unsent user draft text"` after the woken turn completed). | Gate on the **final** `$.prompt.read()` right before submit (`text.length === 0`, fail-closed if `$.prompt.read()` throws) so incoming wakes never scroll the viewport or race with the user pressing Enter; surface passive notice via `$.ui.status`. |
| **Pending permission approval dialog** | `Write` outside cwd triggered the interactive permission dialog and transitioned `session.state` to `{ status: "waiting", waitingFor: "permission prompt" }`. Guarded submit (`status === 'idle'`) deferred cleanly (`deferred: waiting`). Unguarded `$.prompt.submit()` queued without dismissing, corrupting, or auto-approving the dialog, and ran only after the user approved and the turn went idle. | Always defer when `status !== 'idle'` (both `busy` and `waiting`). Never bypass or auto-approve permissions. |
| **User presses Escape / Stop** | `session.stop` fired (`isTurnRunning: true, source: "user", via: "terminal"`). Queued plugin prompts resolved `{ drop: "the prompt was removed from the queue before it ran" }`. Claude Code restored the aborted user prompt into the composer. Subsequent `$.prompt.submit()` (even when `status === 'idle'`) immediately resolved `{ drop: "the session was stopped and nobody has sent input since" }`. After the user sent a new prompt and it completed, subsequent `$.prompt.submit()` succeeded again. | Treat post-Escape `{ drop }` as a session-scoped user Stop: do **not** record `wake.confirm`, do **not** set `acked_at`, do **not** busy-loop retries; back off until explicit human input resumes, and show passive status notice. |

### Concurrency and multi-view safety (`observed` on `2.1.348`)

1. **Concurrent `--resume` silently drops turns from linear history:** We launched two `claude -p --resume <S1_ID>` processes simultaneously (`VIEW-1` and `VIEW-2`), and then a second concurrent pair (`CAS-1` and `CAS-2`). All four exited `0` with the same `session_id`, appending sibling `user` nodes with identical `parentUuid` into `S1_ID.jsonl`. On a subsequent `claude -p --resume <S1_ID>` inspecting the exact `messages[]` sent to `/v1/messages`, **only `VIEW-2` and `CAS-2` were present — both `VIEW-1` and `CAS-1` had vanished from the linear conversation history.**
2. **Cross-process atomic leasing via `$.store` CAS (`observed`):** Two concurrent processes racing on `$.store.get(key, { isVersioned: true })` and `$.store.set(key, val, { ifVersion })` resolved atomically:
   - Missing key returns **`{ version: 0 }`** (a truthy object with `value: undefined`, not `null`).
   - Winner (`c1`) received `{ isSet: true, version: 202775776711558 }`; loser (`c2`) received `{ isSet: false, version: 202775776711558 }`. Both read back `{ value: { owner: "c1" }, version: 202775776711558 }`.
   - **Design implication:** Multiple open terminal views of the same `session_id` (or a live TUI plus an external closed-session resume daemon) **must** coordinate through a single-owner lease (held continuously by the active writer, never a point-in-time free check) so at most one writer can submit to or resume a `session_id` at a time. Note that an unmanaged human `claude --resume <id>` outside Agent Wake's launcher does not consult Agent Wake's lease; closed-session resume remains opt-in and unsafe when unmanaged writers can open the same history.

### Closed-session `-p --resume` / `--bg --resume` caveats (`observed` + `documented only`)

- Passing `--resume <id>` in `-p` mode does **not** automatically reload `--plugin-dir`, `--mcp-config`, or `--settings` from the original session; the launcher must re-pass any required plugin/config flags.
- Per official docs, interactive `claude --resume <id>` restores the session's permission mode (except `bypassPermissions`), whereas `claude -p --resume <id>` starts in default headless permissions (in our test on `2.1.348`, `--permission-mode dontAsk` returned `is_error: false` cleanly without blocking on an interactive prompt). Closed-session wake launchers must explicitly configure safe non-interactive permissions (`--permission-mode dontAsk` plus scoped `--allowedTools`, or user opt-in policy) and must **never** default to `bypassPermissions`.
- `claude --bg --resume <id>` returns exit `0` immediately after spawning the background daemon (`backgrounded · <short-id>`). That exit code confirms **startup only**, not turn execution or completion; use `claude -p --resume <id> --output-format json` when synchronous completion/result observation is required.

### Policy and enterprise restrictions (`documented only` from upstream `sec-default` source `423b0af5` + docs)

| Policy / flag | Effect on CLI Mods | Effect on Channels | Effect on Settings Hooks |
|---|---|---|---|
| `sec-default@builtin` (auto-seats on Team/Enterprise `/login` or managed settings) | **Allows** `session.start`, `session.load`, `session.end`, `session.state`, `session.stop`, `$.session.info()`, `$.prompt.read()`, `$.prompt.submit()`, `turn.start`, `turn.step`, `turn.complete`, `$.store.*`, `$.clock.*`, `$.process.run`, `$.http.*`. **Blocks/skips** user-tier `classic.*`, `prompt.section`/`context`/`attachment`/`compose`, `skill.prompt`, `settings.read`, `session.compact`, `session.info` interception, and `$.session.identity()`. | N/A | N/A |
| `allowManagedModsOnly: true` (managed settings) | **Blocks all user/sideloaded (`--plugin-dir`) mods.** Only admin-managed mods load. | Unaffected (controlled separately). | Unaffected (controlled separately). |
| `channelsEnabled` / `allowedChannelPlugins` (managed settings) | Unaffected. | Team/Enterprise defaults channels **off** until admin enables `channelsEnabled: true`; custom/dev channels blocked unless explicitly allowlisted. | Unaffected. |
| `disableAllHooks: true`, `--bare`, `--safe-mode`, `disableSideloadFlags` | Disables user mods and/or `--plugin-dir`. | `--bare` skips MCP/plugins unless explicitly passed. | Disables settings hooks. |

---

## Review of existing draft: `rwjblue/agent-pr-alerts#9`

Examined at commit **`51864781f6a77886fc85ad0534b557581ccb5cf3f3fb1d06cbc19c975f574121`** (not merged, rebased, or depended on).

- **Verified working on `2.1.348`:** Both `claude plugin validate --strict` and `claude plugin test` passed (2/2 tests) cleanly offline. PR #9 correctly uses attributed `$.prompt.submit({ text })` (never `asUser: true`), skips non-interactive sessions (`!e.isInteractive`), and scopes state by `claude:<session_id>`.
- **Five concrete defects / gaps found by our experiments:**
  1. **Permanent detachment on `/branch`, `/resume`, or `/clear`:** PR #9 binds its watcher in `session.start` and clears `binding = null` in `session.end`. Because `session.start` never re-fires after in-process `/branch`, `/resume`, or `/clear` (**observed**), any of those commands permanently disables PR #9's wake loop for the rest of the process lifetime. **Fix:** rebind in `session.load` after `await next(e)` and only tear down on terminal `session.end` reasons (`prompt_input_exit`, `logout`, `unload`).
  2. **Missing composer draft guard:** PR #9 checks `info.state?.status === 'idle'` but never checks `$.prompt.read()`. While Claude Code preserves the draft buffer, waking while the user is actively typing still shifts the terminal viewport and races with Enter. **Fix:** gate on the final `$.prompt.read()` right before submit (fail-closed on read errors) and show a passive `$.ui.status` hint.
  3. **Premature suppression & silent drop swallowing:** PR #9 advances its in-memory cursor *before* `$.prompt.submit()` resolves and swallows errors/drops. If the session was stopped by Escape (`{ drop: "the session was stopped..." }`) or the prompt is removed from queue, the wake is silently skipped. **Fix:** inspect `{ drop }` from `$.prompt.submit()`, record `wake.confirm` / duplicate-suppression only after correlated non-dropped host progression (`submit.resolved` / `turn.step` begin / `turn.complete`) — without ever setting `acked_at` — and pause retries after Escape until user input resumes.
  4. **No cross-process single-owner lease:** If two terminals open the same `session_id` (or an external closed-session resume runs), both instances can poll and attempt wakes concurrently. **Fix:** coordinate via versioned `$.store.set(..., { ifVersion })` CAS locally and Agent Wake service lease ownership.
  5. **Tight coupling to `agent-pr-alerts` CLI:** PR #9 shells out to `agent-pr-alerts` directly (`$.process.run`). In Agent Wake's architecture, the Claude Code adapter should speak the generic Agent Wake local API/CLI contract so `agent-pr-alerts` (and any other producer) sits above Agent Wake.

---

## Responsibility split: generic Agent Wake service vs Claude Code CLI adapter

| Responsibility | Owner | Rationale |
|---|---|---|
| Event ingestion, producer subscriptions, deduplication, idempotency keys | **Generic Agent Wake service** | Harness-agnostic; identical across Claude Code, Codex, Pi, Cursor, etc. |
| Durable per-conversation inbox, `wake.confirm` / suppression state, and explicit `events.ack` (`acked_at`) | **Generic Agent Wake service** | Prevents message loss across crashes, Escape drops, and restarts while keeping wake confirmation strictly separate from explicit ACK. |
| Canonical conversation registry & single-writer lease table (`session_id` -> live owner epoch/lease TTL vs closed) | **Generic Agent Wake service** | Required to prevent the observed concurrent-`--resume` transcript history loss and multi-view races. |
| Closed-session fallback policy (whether a conversation opts into headless resume vs live-only vs passive notice) | **Generic Agent Wake service** | User/project policy shared across harnesses. |
| Mod lifecycle binding (`session.start` + `session.load` rebind + terminal `session.end` lease release) | **Claude Code CLI adapter** | Specific to Claude Code's in-process `/branch`/`/resume`/`/clear` event model and `sec-default` boundaries. |
| Live readiness gating (final pre-submit `$.session.id()` + `$.session.info().state.status === 'idle'` + fail-closed `$.prompt.read().text.length === 0`) | **Claude Code CLI adapter** | Specific to Claude Code's Mod `$` API and composer/permission-dialog states. |
| Attributed turn submission (`$.prompt.submit({ text })`), Escape `{ drop }` backoff, correlated `turn.start`/`turn.step`/`turn.complete` reporting to `wake.confirm` (never `acked_at`), passive `$.ui.status` notices | **Claude Code CLI adapter** | Specific to Claude Code's prompt framing, confirmation ordering, and Escape refusal semantics. |
| Closed-session launcher (`claude -p --resume <id>` / `claude --bg --resume <id>` with safe `--permission-mode` and flag replay) | **Claude Code CLI adapter** | Specific to Claude Code CLI flags, `.jsonl` session paths, and headless permission defaults. |

---

## Sanitized traces, reproducible probes, and keystroke boundary

All probes live under [`experiments/claude-code/`](../../experiments/claude-code/). No real transcripts, account identifiers, or credentials are included.

### Test-fixture keystroke boundary

AW-03 specifies never sending keystrokes as a wake mechanism. In our probes:
- **Wake transport (strictly zero keystrokes):** Every live idle wake goes exclusively through the Mod background callback (`$.clock.every`) -> `$.prompt.submit({ text })`. No keystrokes are ever used to deliver or trigger a wake.
- **Automated `tmux` fixture setup (`run-live-probes.mjs`):** The interactive `tmux` section calls `simulateHumanOperatorInFixture()` (`tmux send-keys`) **solely to simulate human operator setup and control** (typing seed prompts for A and B, typing a draft mid-race, and entering `/branch`, `/resume`, `/clear`). Because the automated runner sends terminal input for fixture setup, it does **not** claim strict zero-keystroke manual compliance (`strictZeroKeystrokeManualCompliance: false` in its JSON output). Strict zero-keystroke verification requires a human operator to type those setup prompts and slash commands manually in two terminals while writing trigger files into `$WAKE_PROBE_TRIGGER_DIR/<session_id>.json` (steps in `experiments/claude-code/README.md`).

### Automated verification commands (zero credentials, zero spend)

```bash
# 1. Offline CLI Mod validation & unit tests (7/7 pass on Claude Code 2.1.348; zero keystrokes)
claude plugin validate --strict experiments/claude-code/mod
claude plugin test experiments/claude-code/mod

# 2. Disposable local-loopback live probes (exits 1 if any assertion fails; skips reported explicitly)
node experiments/claude-code/scripts/run-live-probes.mjs --claude "$(command -v claude)"
```

Separate step-by-step repeat instructions for the remaining local-loopback traces (permission dialog wait, busy queue + Escape cancellation drops, `$.session.send` live vs closed, concurrent `--resume` sibling-branch history loss + `$.store` CAS, `claude --bg --resume`, Settings Hooks `UserPromptSubmit` / `asyncRewake`, and unauthenticated Channels negative control) are documented in [`experiments/claude-code/README.md`](../../experiments/claude-code/README.md).

### Sanitized trace excerpts (observed on `2.1.348`)

**1. Attributed idle wake & confirmation ordering (timestamps relative to call):**
```json
{"dt_ms":0,"event":"submit.calling","triggerId":"t1-idle-wake","state":{"status":"idle"},"beforeBox":{"text":"","cursor":0}}
{"dt_ms":14,"event":"session.state","status":"busy"}
{"dt_ms":19,"event":"turn.start","text":"The wake-exp plugin sent a message:\nExternal event for A: WAKE-IDLE-A1\n\nThis is how Claude Code surfaces a prompt a plugin submits between turns — it starts this turn in the user's place. Address the message above."}
{"dt_ms":21,"event":"submit.resolved","triggerId":"t1-idle-wake","res":{"text":"External event for A: WAKE-IDLE-A1","origin":{"kind":"plugin","name":"wake-exp"}}}
{"dt_ms":22,"event":"turn.step.begin","index":0,"model":"claude-opus-5-5"}
{"dt_ms":27,"event":"mock_api.post_messages","lastUserPreview":"The wake-exp plugin sent a message:\nExternal event for A: WAKE-IDLE-A1..."}
{"dt_ms":101,"event":"turn.complete","reason":"answer","isAborted":false}
{"dt_ms":109,"event":"session.state","status":"idle"}
```

**2. Permission dialog waiting state & Escape cancellation drops (separate repeat steps in `experiments/claude-code/README.md`):**
```json
{"event":"session.state","status":"waiting","waitingFor":"permission prompt"}
{"event":"trigger.deferred","triggerId":"p2-guarded","reason":"not_idle","state":{"status":"waiting","waitingFor":"permission prompt"}}
{"event":"session.stop","isTurnRunning":true,"source":"user","via":"terminal"}
{"event":"submit.resolved","triggerId":"t4-busy-queued","res":{"drop":"the prompt was removed from the queue before it ran"}}
{"event":"submit.resolved","triggerId":"t5b-after-esc","res":{"drop":"the session was stopped and nobody has sent input since"}}
```

**3. In-process `/branch` -> `/resume` -> `/clear` (`session.start` absent):**
```json
{"event":"session.load.before","hasMessages":true,"messageCount":14}
{"event":"session.end","reason":"resume","sessionId":"<ID_A>"}
{"event":"classic.SessionStart","source":"fork","session_id":"<ID_BRANCH>"}
{"event":"session.load.after","res":{"id":"<ID_BRANCH>"}}
{"event":"session.load.before","targetId":"<ID_A>","hasMessages":false}
{"event":"session.end","reason":"resume","sessionId":"<ID_BRANCH>"}
{"event":"classic.SessionStart","source":"resume","session_id":"<ID_A>"}
{"event":"session.load.after","res":{"id":"<ID_A>"}}
{"event":"session.load.before","hasMessages":true,"messageCount":0}
{"event":"session.end","reason":"clear","sessionId":"<ID_A>"}
{"event":"classic.SessionStart","source":"clear","session_id":"<ID_CLEAR>"}
{"event":"session.load.after","res":{"id":"<ID_CLEAR>"}}
```

**4. Concurrent `--resume` sibling-branch history loss & `$.store` CAS (separate repeat steps in `experiments/claude-code/README.md`):**
```text
# Two concurrent `claude -p --resume <S1>` runs both parented on the same UUID:
parentUuid=50db45da -> user "Concurrent write from VIEW-1" -> assistant "OK#2"
parentUuid=50db45da -> user "Concurrent write from VIEW-2" -> assistant "OK#3"
# Subsequent resume sent only linear tail to /v1/messages (VIEW-1 & CAS-1 vanished):
user: Seed session S1 -> user: Concurrent write from VIEW-2 -> user: CAS-2 -> user: CHECK_LINEAR_HISTORY

# Cross-process $.store.set(..., { ifVersion: 0 }):
c1 -> {"isSet":true,"version":202775776711558}
c2 -> {"isSet":false,"version":202775776711558}
```

**5. Channels unauthenticated feature-gate failure (silent drop):**
```text
[DEBUG] MCP server "wake-chan": Successfully connected (transport: stdio) in 35ms
[DEBUG] MCP server "wake-chan": Channel notifications skipped: channels feature is not currently available
```

---

## Manual live-host verification (items requiring real Anthropic auth, isolated profile, and approved spend)

Run the steps in [`experiments/claude-code/README.md`](../../experiments/claude-code/README.md) on a host with an authenticated Anthropic account, an isolated profile, and approved spend to settle the two remaining `unknown` / `documented only` boundaries:

1. **Channels live push (`notifications/claude/channel`):** Start an authenticated interactive session with `claude --dangerously-load-development-channels server:wake-chan-probe` using `experiments/claude-code/scripts/channel-probe-server.mjs`, accept the dev-channel dialog, trigger a push while idle, and record: (a) whether `<channel source="wake-chan-probe">` starts a turn, (b) behavior with an active composer draft, permission dialog, and post-Escape state, and (c) whether `CLAUDE_CODE_SESSION_ID` stays stale after `/branch` or `/clear`.
2. **Team/Enterprise `sec-default@builtin` & `allowManagedModsOnly`:** Launch `claude --plugin-dir experiments/claude-code/mod --debug-file /tmp/aw03-policy.log` under a real Team/Enterprise `/login` and confirm: (a) whether managed settings block sideloaded mods, and (b) when mods are permitted, that `session.load`, `session.state`, `prompt.read`, and `prompt.submit` execute while `classic.*` hooks are skipped.

### Teardown

- Automated runner (`run-live-probes.mjs`) deletes its temporary `CLAUDE_CONFIG_DIR`, stops its loopback mock API server, and kills its `tmux` sessions in a `finally` block.
- If a disposable CLI install was created in `/tmp/claude-install`, remove it with `rm -rf /tmp/claude-install`.
- If `claude --bg` was exercised manually, stop any backgrounded sessions via `claude stop <short-id>` and verify no `bg-pty-host` daemon lingers for the disposable config dir.

---

## Paste-ready implementation issue

```markdown
Title: Implement Claude Code CLI adapter (Mod live wake + leased closed-session resume)

## Goal
Build the stock Claude Code CLI adapter for Agent Wake on top of the shared Agent Wake service contract (blocked on AW-07 / #17), supporting:
1. Live same-chat idle wake via a Claude Code CLI Mod (verified on `2.1.348`; require live-build verification before enabling on other versions rather than inferring all `>=2.1.287`).
2. Optional exact closed-session resume via `claude -p --resume <session_id>` (or `claude --bg --resume <session_id>` only with separate completion tracking, since `--bg` exit `0` confirms daemon startup only) when no live session owns the lease.
3. Safe degradation to passive status-bar notices, `UserPromptSubmit` Settings Hook next-turn context, and explicit pull when CLI Mods are blocked by org policy (`allowManagedModsOnly`) or the session is paused by Escape.

Based on the AW-03 investigation (`docs/clients/claude-code.md`, verified on Claude Code `2.1.348`).

## Scope & Requirements

### 1. Live CLI Mod plugin (`packages/claude-code/` or equivalent)
- Register on `session.start` (interactive terminal sessions only; no-op when `!e.isInteractive`) **and** rebind on `session.load` (post-`await next(e)`) so `/branch`, `/resume`, and `/clear` keep tracking the active `session_id` even when `sec-default@builtin` skips `classic.*` hooks.
- Release the live lease only on terminal `session.end` reasons (`prompt_input_exit`, `logout`, `unload`), not on in-process `resume` or `clear`.
- Enforce single-owner live delivery per `session_id` via versioned `$.store.set(key, val, { ifVersion })` CAS (accounting for `{ version: 0 }` on missing keys) and Agent Wake service lease registration.
- Immediately before calling `$.prompt.submit({ text })` on every submission path:
  - Re-verify `await $.session.id()` still matches both the bound session and the targeted conversation ID.
  - Re-verify `$.session.info().state?.status === 'idle'` (defer on `busy` and `waiting`, including `waitingFor: "permission prompt"`).
  - Re-verify `(await $.prompt.read()).text.length === 0`, failing closed if `$.prompt.read()` errors (defer with `$.ui.status(...)` notice when the user has an unsent draft or the draft cannot be read).
  - Submit attributed prompts only (never set `asUser: true`; never call `$.prompt.submit` synchronously from `command.run`).
- Host confirmation (`wake.confirm` / suppression) — **never `acked_at`**:
  - Inspect `{ drop }` returned by `$.prompt.submit()`; on drop (including post-Escape `"the session was stopped and nobody has sent input since"` or queue removal), leave the wake unconfirmed (do not record `wake.confirm` or `acked_at`) and pause retries until explicit user input resumes (`prompt.submit` / `turn.complete`).
  - Advance `wake.confirm` / duplicate-suppression state only after correlated non-dropped `submit.resolved` + `turn.start` / `turn.step` begin (or `turn.complete`), recording the exact observed evidence level per AW-07. **Never set `acked_at`** from any Mod hook, `submit.resolved`, `turn.step`, or `turn.complete` signal; only explicit consumer/model/operator `events.ack` sets `acked_at`.
- Expose explicit pull command/tool (e.g. inbox/status + explicit `events.ack`) and passive `$.ui.status` count for deferred deliveries.

### 2. Closed-session resume launcher (opt-in per conversation)
- Refuse to invoke `claude -p --resume <session_id>` or `claude --bg --resume <session_id>` unless the Agent Wake service holds a continuous exclusive history lock/lease for `<session_id>` (prevents the observed concurrent-resume sibling-branch history loss in `<id>.jsonl`).
- Fail closed on nonexistent session IDs (`exit 1`, zero provider requests); never fall back to `--continue` or latest-session heuristics.
- Explicitly configure safe non-interactive permissions (`--permission-mode dontAsk` + configured allowlist) and replay required `--plugin-dir` / `--settings` flags; never default to `bypassPermissions`.
- Parse `claude -p --resume --output-format json` (`session_id`, `is_error`, `stop_reason`, `permission_denials`) to report `wake.confirm` / duplicate-suppression evidence only — **never set `acked_at`**. Do not treat `claude --bg --resume` exit `0` as turn start or completion.

### 3. Fallback & policy resilience
- Document/detect `allowManagedModsOnly`, `disableAllHooks`, `--bare`, and `--safe-mode`; degrade cleanly to Settings Hook `UserPromptSubmit` `additionalContext` (next-turn context) and explicit pull without dropping queued events.
- Do not depend on Channels (`notifications/claude/channel`) as a primary transport while it remains feature-flag gated, lacks delivery confirmation, and excludes Bedrock/Vertex/Foundry.

## Acceptance Criteria
- `claude plugin validate --strict` and `claude plugin test` pass in CI with zero credentials/network.
- Automated tests cover: A/B session isolation (including zero B provider requests and byte-identical B transcript), `/branch` -> `/resume` -> `/clear` rebinding, permission-wait deferral, final pre-submit composer-draft gating + fail-closed `prompt.read` error handling, zero-delay and delayed session-switch aborts, Escape `{ drop }` backoff + recovery, correlated `turnId` `wake.confirm` suppression **without setting `acked_at`** (including crash after successful turn before explicit ACK: item remains unread with no silent replay), cross-process `$.store` CAS lease contention, and closed-session single-writer resume locking.
- Manual verification checklist completed on an authenticated host with an isolated profile and approved spend (including a Team/Enterprise `sec-default@builtin` session).
```
