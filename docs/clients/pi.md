# Pi (`@earendil-works/pi-coding-agent`) Capability Investigation (AW-01)

**Issue:** [rwjblue/agent-wake#6](https://github.com/rwjblue/agent-wake/issues/6)  
**Target host:** `@earendil-works/pi-coding-agent` `1.10.0` (MIT), upstream [`earendil-works/pi@v1.10.0`](https://github.com/earendil-works/pi/tree/23b38e60d3506a7fefc2b31db65e680f4d7a8350) (`23b38e60d3506a7fefc2b31db65e680f4d7a8350`)  
**Reference implementation:** [`rwjblue/agent-pr-alerts@0.3.1` (`packages/pi`)](https://github.com/rwjblue/agent-pr-alerts/tree/e041741dca49856134e522d592e56bd84dc63a229562060136ffb6d454b3fb28/packages/pi) (`e041741dca49856134e522d592e56bd84dc63a229562060136ffb6d454b3fb28`, built against `@earendil-works/pi-coding-agent@1.8.0`)  
**Repeatable probe:** [`experiments/pi/`](../../experiments/pi/)

---

## Executive Summary

1. **Can an external event start one turn in the exact saved Pi conversation after it has gone idle, without taking over the user's editor?**  
   **Yes — Observed on the exercised mock-provider TUI/SDK surfaces, with explicit host limits.** A Pi extension loaded inside an interactive Pi session (`ctx.mode === "tui"`) can observe an external durable inbox, enforce editor/dialog/idle/abort/reopen safety gates (`canWake`), acquire a cross-process OS-released SQLite `BEGIN EXCLUSIVE` wake lease, coordinate opportunistically with sibling extensions via `Symbol.for("pi.idle-wake.v1")`, inject an attributed custom message via `pi.sendMessage(..., { triggerTurn: true, deliverAs: "followUp" })`, and verify presence at its own `before_provider_request` hook without touching the user's editor or injecting keystrokes. Four real host-side limits were observed in Pi `1.10.0`:
   - **Earlier-extension async `input`-handler race (Probe 4b):** If another extension loaded *before* the wake extension awaits inside an async `input` handler, Pi still reports `ctx.isIdle() === true` while the human's submission is suspended; a wake starting in that window causes Pi to reject the human's prompt (`Agent is already processing. Specify streamingBehavior ('steer' or 'followUp') to queue the message.`).
   - **Built-in TUI selector blind spots (source-verified):** Pi's built-in TUI selectors (`/model`, `/resume`, `/tree`, `/settings`, `/fork`, `/login` via `InteractiveMode.showSelector`) do **not** emit `ui_prompt_start` / `ui_prompt_end` — only extension dialogs wrapped by `ExtensionRunner.wrapUIPromptContext` do.
   - **Sibling reservation limits (`Symbol.for("pi.idle-wake.v1")`, Probe 5 + source):** In-process `globalThis` `WeakMap` only (no cross-process protection), purely opt-in/voluntary (arbitrary extensions bypass it), governed by a 10 s wall-clock TTL rather than a durable turn fence, and its `{ triggerTurn: false }` downgrade still persists a `custom_message` to JSONL without guaranteeing the reserving extension starts a turn.
   - **Hook-order confirmation ceiling (`before_provider_request`, Probe 6b):** Because Pi executes `before_provider_request` handlers in extension load order, a *later* extension's `before_provider_request` handler can strip or rewrite the wake notice after the wake extension already saw `hasRef: true` and wrote `.cursor`.
2. **Separately, can we reopen that exact conversation after it exits?**  
   **Yes, with critical concurrency caveats — Observed.** `pi --session <exact-id>` (from the session's `cwd`) or `pi --session <abs-path-to-jsonl>` (from any `cwd`) reopens the exact saved session with its original UUID and history, leaving sibling sessions in the same directory untouched. **Negative results observed:**
   - Pi's `SessionManager` implements **no file locking** on session `.jsonl` files and closes the file descriptor after every write (`appendFileSync`), so an idle open Pi process holds **zero open fds** on its `.jsonl` file (`/proc/<pid>/fd` verified empty). Launching `pi --session <exact-id>` while another Pi instance already has that session open succeeds without error and causes a **silent in-file tree fork** (two sibling user entries sharing the same stale `parentId`).
   - A **single-holder `BEGIN EXCLUSIVE` cooperative live lock is unsafe for multi-view sessions (Probe 9g):** when View 2 opens an already-locked session, its lock attempt fails; if View 1 (the sole lock holder) then exits while View 2 stays alive, the lock reads **free** while View 2 is still running.
   - A **multi-view SQLite `DELETE`-mode `SHARED` live lock** held by every live Pi process (acquired lazily on `unsaved → first save`, Probe 9f) paired with a resume launcher acquiring `BEGIN EXCLUSIVE` on the **same lock file** survives View 1 dying via `SIGKILL` while View 2 lives, and blocks/fences a late Pi view while a cold-resume launcher holds `BEGIN EXCLUSIVE` (Probe 9h). However, `--no-extensions` instances do not participate, so complete exclusion still requires an **upstream Pi `SessionManager` advisory lock**.

---

## Environment, Versions, and Primary Sources

### Verification Environment

| Item | Observed Value |
| --- | --- |
| OS / Kernel | Ubuntu 24.04.5 LTS (Noble), `Linux 6.12.115+ #1 SMP PREEMPT_DYNAMIC x86_64` |
| Node.js / npm | `v22.24.0` / `10.9.9` |
| Python (PTY runner for live TUI probe) | `python3` stdlib `pty.openpty()` |
| Pi package under test | `@earendil-works/pi-coding-agent@1.10.0` (installed via `npm ci` in `experiments/pi/`) |
| Provider endpoint used in probes | Local loopback OpenAI-completions SSE server (`http://127.0.0.1:<ephemeral>/v1`) via disposable `--agent-dir/models.json`; zero credentials, zero spend |

### Installation and Execution

```bash
cd experiments/pi
npm ci
npm run probe
```

All 9 probe suites execute end-to-end against real `@earendil-works/pi-coding-agent@1.10.0` (both live `pi` CLI / PTY TUI / RPC / print subprocesses and in-process `createAgentSession` runtimes) in ~12.7 s and remove their disposable temp directories automatically on teardown (`t.after`).

### Primary Sources Inspected

- **Pi upstream (`earendil-works/pi@23b38e60d3506a7fefc2b31db65e680f4d7a8350`, tag `v1.10.0`):**
  - `packages/coding-agent/src/core/agent-session.ts` — `isIdle` (L1576), `_startRun`/`_prepareRun` (L2004–2108), `prompt` & `_promptPreflightCount` (L2224–2309), `sendCustomMessage` (L2547–2609), `pendingMessageCount` (L2668), `_emitAgentSettled` (L1166–1187), `reload` (L3159–3195 in compiled dist; session reload preserving `sessionManager`), `navigateTree` (L4215)
  - `packages/coding-agent/src/core/session-manager.ts` — `_hasConversation` & `_persist` (L1194–1218), `branch` (L1618), `createBranchedSession` (L1671–1787), `forkFrom` (L1852–1908), `findById` (L1916–1934), `listAll` (L1969–2047)
  - `packages/coding-agent/src/core/extensions/runner.ts` — `wrapUIPromptContext` / `withUIPrompt` (L582–627), `emitContext` & `context_with_system` (L1318–1379), `emitBeforeProviderRequest` (L1381–1410)
  - `packages/coding-agent/src/core/extensions/types.ts` — `ExtensionMode`, `ExtensionContext` (L354–397), `ContextEvent`, `ContextWithSystemEvent`, `BeforeProviderRequestEvent`, `AfterProviderResponseEvent`, `BeforeAgentStartEvent` (L930–1008)
  - `packages/coding-agent/src/core/messages.ts` — `convertToLlm` dropping `CustomMessage.details` and `customType` (L157–178)
  - `packages/coding-agent/src/core/sdk.ts` — `onPayload` (`before_provider_request`), `onResponse` (`after_provider_response`), `transformContext` (`emitContext`) (L374–433)
  - `packages/coding-agent/src/main.ts` — `resolveSessionPath` (L294–325), `createSessionManager` (`--fork`, `--session`, `--session-id`) (L400–491)
  - `packages/coding-agent/src/modes/interactive/interactive-mode.ts` — `mode: "tui"`, `getEditorText` (L2918), `showSelector` (L5222), `showTreeSelector` (L5898, L5993)
  - `packages/coding-agent/src/modes/rpc/rpc-mode.ts` — `mode: "rpc"` (L340)
  - `packages/coding-agent/docs/extensions.md`, `docs/sessions.md`, `docs/models.md`, `docs/sdk.md`
  - `packages/ai/src/api/*.ts` — `onPayload` / `onResponse` call sites across OpenAI, Anthropic, Google, Bedrock, Mistral, and `json-request.ts`
- **Reference implementation (`rwjblue/agent-pr-alerts@e041741dca49856134e522d592e56bd84dc63a229562060136ffb6d454b3fb28`, tag `v0.3.1`):**
  - `packages/pi/index.ts` (including `SessionConsumerHistory` / `requiresReopen` fence at L59, L149–158, L323–335, L385, L545, L951–973), `packages/pi/client.ts`, `packages/pi/recognize.ts`, `packages/pi/README.md`, `packages/pi/package.json`
  - `docs/architecture.md`, `test/pi.test.ts`

---

## Capability Findings by Surface

Per the Agent Wake contract, each capability is reported separately with its exact evidence level (**observed**, **documented only**, **unsupported**, or **unknown**) and narrowed strictly to the surfaces exercised.

| Surface | Status | Mechanism in Pi `1.10.0` | Exact Scope Exercised vs Not Exercised | Key Limitations / Caveats | Strongest Safe Fallback |
| --- | --- | --- | --- | --- | --- |
| **1. Pull** | **Observed** (extension tools); **Documented only** (slash commands, CLI via `bash`, MCP) | Registered Pi extension tools (`pi.registerTool`: `wake_inbox`, `wake_ack`) invoked via model tool-calling turns. Slash commands (`pi.registerCommand`), CLI via `bash`, and MCP tools are documented in Pi `1.10.0`. | **Exercised (Probe 8a & 2e):** Real model turns emitting OpenAI tool calls to `wake_inbox` and `wake_ack`, executing Pi's tool runner, returning `tool` role results, proving read does not implicitly ACK, ACK marks read, and `requiresReopen` blocks tool calls through `/reload`. **Not exercised:** slash commands, external CLI via `bash`, or MCP servers. | Requires an active model turn (for extension/MCP/bash tools) or explicit human slash command. Read and ACK stay cleanly separated. | Registered extension tools or portable CLI/MCP tool invocation from any mode (`tui`, `rpc`, `print`, `json`). |
| **2. Passive notice** | **Observed** (`setStatus`/`notify`, `triggerTurn: false`); **Documented only** (`appendEntry` + custom renderer) | `ctx.ui.setStatus(key, text)`, `ctx.ui.notify(msg, level)`, `ctx.ui.setWidget(...)` (zero transcript or context mutation); or `pi.sendMessage(..., { triggerTurn: false })` (appends `custom_message` to JSONL without starting a turn). | **Exercised (Probes 2, 5, 6, 8b):** `setStatus`, `notify`, and `sendMessage({ triggerTurn: false })` in SDK/PTY sessions. **Not exercised:** `pi.appendEntry()` + `pi.registerEntryRenderer()` TUI rendering. | `setStatus`/`notify` require `ctx.hasUI` (`tui`/`rpc`); no-ops in `print`/`json`. `sendMessage({ triggerTurn: false })` **persists to JSONL and enters future LLM context** unless filtered by a `context` hook. | `ctx.ui.setStatus` + `ctx.ui.notify` for zero-context unread badges; `pi.appendEntry` if durable transcript-only visibility is needed. |
| **3. Next-turn context** | **Observed** | (a) `pi.sendMessage(..., { deliverAs: "nextTurn" })` queues in `_pendingNextTurnMessages` (in-memory only); (b) `pi.on("before_agent_start")` returning `{ message }` injects on the next turn; (c) `pi.sendMessage(..., { triggerTurn: false })` persists immediately and enters context on the next turn. | **Exercised (Probe 8c):** `deliverAs: "nextTurn"` delivery on next user turn + loss on exit; `before_agent_start` `{ message }` injection on next user turn. | `deliverAs: "nextTurn"` is **ephemeral**: observed lost if Pi exits before the next user prompt. `before_agent_start` re-reading from the durable Agent Wake inbox avoids loss on exit. | Re-query durable inbox snapshot inside `before_agent_start` (when `messageType === "user"`) and return `{ message }` — survives exit/reopen without double-persisting stale notices. |
| **4. Same-chat idle wake** | **Observed** (loopback mock provider in PTY TUI & SDK) | Extension calls `pi.sendMessage({ customType, content, display: true, details }, { triggerTurn: true, deliverAs: "followUp" })` inside a saved `ctx.mode === "tui"` session when `canWake` passes and SQLite `BEGIN EXCLUSIVE` lease is held. | **Exercised (Probes 1–7):** Live interactive `pi` CLI TUI (`ctx.mode === "tui"` in PTY, zero keystrokes) and SDK sessions against loopback OpenAI-completions SSE mock provider; editor draft, `ctx.ui.confirm`, `abort()`, reopen, `requiresReopen` through `/reload`, two-view SQLite lease + failover, fork isolation, mid-claim typing, async `input` race, sibling reservation, context drop, later `before_provider_request` rewrite, and `SIGKILL` crash. **Not exercised:** real external LLM providers or real desktop terminal emulators. | (1) No built-in Pi IPC/daemon socket — requires extension loaded inside the running Pi process. (2) **Built-in TUI selector blind spots:** `/model`, `/tree`, `/resume`, `/settings`, `/fork`, `/login` do **not** emit `ui_prompt_start`. (3) **Async `input`-handler race (Probe 4b):** an earlier extension awaiting inside `input` leaves `ctx.isIdle() === true` and causes Pi to reject the human's prompt if wake fires in that window. (4) **Sibling reservation limits:** `Symbol.for("pi.idle-wake.v1")` is in-process, opt-in, 10 s TTL-based, and its `{ triggerTurn: false }` downgrade still persists `custom_message`. (5) `ctx.hasPendingMessages()` omits extension-queued custom messages. | Defer wake to **passive notice** (`setStatus`/`notify`) + **pull** (`wake_inbox`) whenever `canWake` fails, `requiresReopen` or `liveLockFailed` is set, another extension holds `pi.idle-wake.v1`, or an interrupted `.pending` marker exists. |
| **5. Exact closed-session resume** | **Observed** (with negative concurrency results) | `pi --session <exact-id>` (from session `cwd`, with `--session-dir` if custom) or `pi --session <abs-path-to-jsonl>` (from any `cwd`), in `-p`, `--mode json`, `--mode rpc`, or interactive TUI. Preserves exact `sessionId` and history; sibling sessions untouched. | **Exercised (Probe 9a–9h):** Exact ID resume, cross-cwd ID vs abs-path, `--session-id <missing>`, `/proc/<pid>/fd` check, concurrent RPC + CLI silent tree fork, `unsaved → first save` lazy live-lock acquisition, single-holder `exclusive` live-lock failure/release hazard across two PTY TUI processes, and multi-view `SHARED` vs launcher `BEGIN EXCLUSIVE` across two PTY TUI processes (including `SIGKILL` of View 1 while View 2 lives and launcher-held contention fencing a late view). | (1) **No native lock (observed):** `SessionManager` holds no open fd while idle (`/proc/<pid>/fd` verified) and performs no file locking; concurrent `pi --session <id>` succeeds silently and creates an in-file tree fork. (2) **Single-holder exclusive live lock fails multi-view (observed, Probe 9g):** View 2 fails acquisition and, once View 1 exits, the lock reads free while View 2 is still alive. (3) **Cooperative multi-view `SHARED` lock limits:** protects cooperating extension-loaded OS processes (Probe 9h), **not** `--no-extensions` instances, and POSIX `fcntl` byte-range locks are per-process (cannot independently isolate two views inside one Node process). (4) **CLI traps (observed):** cross-cwd `--session <id>` with closed stdin prompts to fork on stderr and **exits `0` silently**; `--session-id <missing>` silently **creates a new session**; `--session <arg>` falls back to prefix matching (`id.startsWith(arg)`). | Require explicit opt-in resume authorization; acquire `BEGIN EXCLUSIVE` on the session's SQLite `DELETE`-mode live-session lock file (failing closed on `SQLITE_BUSY`, while all cooperating live views hold `SHARED`); pass the exact **absolute `.jsonl` path**; keep unattended resume disabled wherever `--no-extensions` or unmanaged writers can coexist until upstream Pi adds native locking. |
| **6. Host confirmation** | **Observed** (with negative hook-order ceiling & partial transport coverage) | (a) Transiently tag the wake notice in `context` with `Wake reference: <uuid>` (not persisted to JSONL) and inspect `event.payload` in `before_provider_request`. (b) Pi `1.10.0` also provides `after_provider_response` (`status`, `headers`) for HTTP transports. | **Exercised (Probes 1, 6a, 6b):** `before_provider_request` confirming normal wakes, catching `context`-hook drops (`unconfirmed`), and proving the **later `before_provider_request` rewrite** blind spot (Probe 6b); `after_provider_response` HTTP 200 on local loopback HTTP SSE server. **Not exercised:** WebSocket transports or real remote provider payloads. | (1) `pi.sendMessage()` returning **does not confirm delivery** (Probe 6a). (2) **Hook-order ceiling (observed, Probe 6b):** `before_provider_request` runs in extension load order, so a *later* extension's `before_provider_request` handler can strip or rewrite the wake notice after our handler already observed `hasRef: true` and wrote `.cursor` — leaving the actual HTTP payload without the marker or wake reference. (3) `after_provider_response` is **documented unsupported** for WebSocket transports (including failed WS connects) and mid-SSE stream errors (`docs/extensions.md:895-897`). | Record `before_provider_request` observation honestly as "marker present at this extension's `before_provider_request` hook" (not universal proof of wire delivery across later payload-rewriting extensions); record `unconfirmed` on miss and fail closed on `starting` crash markers; treat `after_provider_response` as optional diagnostic telemetry where supported. |
| **Live real-provider / real desktop terminal rendering** | **Unknown** (in Linux cloud VM) | Same Pi runtime (`1.10.0`), but real OAuth/API providers and macOS/desktop terminal emulators (Ghostty, iTerm2, Terminal.app) were not exercised here. | **Not exercised** in this headless Linux cloud VM. | No approved provider credentials/spend and no desktop terminal emulator available in VM. | Run the manual local verification steps in [Local Verification Needed](#local-verification-for-unverified-surfaces). |

---

## Known Host Races, Blind Spots, and Coordination Limits

Every item below should be treated as a real Pi `1.10.0` adapter constraint (and surfaced in the cross-client capability matrix and delivery contract):

1. **Earlier-extension async `input`-handler race (Observed — Probe 4b):**  
   In `AgentSession.prompt()` (`agent-session.ts:2224-2309`), Pi runs all extension `input` handlers *before* setting `isStreaming = true`. While an extension loaded earlier than the wake extension awaits inside an `input` handler, `ctx.isIdle()` remains `true` and the wake extension has not yet seen `input`. If an idle wake calls `pi.sendMessage(..., { triggerTurn: true })` during that suspension, Pi starts the wake run first and then rejects the human's resumed prompt with `Agent is already processing. Specify streamingBehavior ('steer' or 'followUp') to queue the message.`. Pi `1.10.0` tracks `_promptPreflightCount` internally (`agent-session.ts:2229`) but does not expose it on `ExtensionContext`.
2. **Built-in TUI selector blind spots (Source-verified — `interactive-mode.ts:5222`, `runner.ts:582-627`):**  
   `ExtensionRunner.wrapUIPromptContext()` emits `ui_prompt_start` / `ui_prompt_end` only for extension-initiated UI prompts (`ctx.ui.confirm`, `select`, `input`, `editor`, `custom` — verified for `confirm` in Probe 2b). Pi's built-in interactive selectors (`/model`, `/tree`, `/resume`, `/settings`, `/fork`, `/login`) call `InteractiveMode.showSelector()` directly and do **not** emit `ui_prompt_start` / `ui_prompt_end`. An extension gating idle wakes cannot distinguish "idle with empty editor" from "user navigating a built-in selector with empty editor."
3. **Limits of `Symbol.for("pi.idle-wake.v1")` sibling reservation (Observed — Probe 5 + source):**  
   - **Process-local only:** backed by a `globalThis` `WeakMap` keyed by `ctx.sessionManager`; provides zero coordination across separate Pi OS processes (two views of one session require the cross-process SQLite lease).
   - **Voluntary / opt-in:** only extensions that explicitly check and update `Symbol.for("pi.idle-wake.v1")` participate; any other Pi extension calling `pi.sendMessage(..., { triggerTurn: true })` bypasses it silently.
   - **10 s wall-clock TTL heuristic, not a durable lock:** if the reserving extension takes >10 s before `agent_start` fires, the second extension upgrades to `{ triggerTurn: true }` and can still race or double-trigger.
   - **Downgrade side effect:** downgrading to `{ triggerTurn: false }` still appends a `custom_message` into JSONL (and future LLM context unless filtered) without guaranteeing the reserving extension actually starts a turn.
4. **Later `before_provider_request` payload rewrite blind spot (Observed — Probe 6b):**  
   `ExtensionRunner.emitBeforeProviderRequest()` (`runner.ts:1381-1410`) invokes handlers sequentially in extension load order, passing each handler's returned payload to the next. If an extension loaded *after* the wake extension strips or rewrites the wake message inside `before_provider_request`, the wake extension has already observed `hasRef: true` and durably advanced `.cursor`, even though the wire HTTP request omits the notice.
5. **Runtime consumer-switch `requiresReopen` fence through `/reload` (Observed — Probe 2e + `agent-pr-alerts/packages/pi/index.ts:149-158,323-335,385,545,951-973`):**  
   Because Pi's `/reload` (`AgentSession.reload()`) invalidates the old `ExtensionRunner`, re-instantiates extensions, and emits `session_start { reason: "reload" }` + `resources_discover` while **reusing the exact same `SessionManager` instance**, an extension that fences runtime inbox/consumer switches (`requiresReopen: true`) **must** persist that fence in a `SessionManager`-keyed `WeakMap` on `globalThis`. Otherwise `/reload` would silently lift the fence inside the same runtime (even while earlier hooks or transcript context still belong to the prior consumer). Probe 2e verifies that both wakes and registered tools (`wake_inbox`/`wake_ack`) stay blocked through `session.reload()` and subsequent user prompts until the user closes and reopens the chat with a fresh `SessionManager`.

---

## Reference Trace: `agent-pr-alerts@0.3.1` from `events snapshot` to Provider Boundary

Tracing one fresh delivery in [`packages/pi/index.ts`](https://github.com/rwjblue/agent-pr-alerts/blob/e041741dca49856134e522d592e56bd84dc63a229562060136ffb6d454b3fb28/packages/pi/index.ts) from inbox read to the provider boundary reveals **four distinct stages** and **why each guard exists**:

```text
Stage 0: Poll & Baseline (index.ts:670-740)
  1. checkedProfile() -> CLI `doctor --json --state-dir-only` -> verifyProfileDirectory()
     checks raw stateDir & realpathSync.native(stateDir) dev:ino identity.
  2. readSnapshot(after = wakeAfter(b)) -> CLI `events snapshot --after <id>`
     (single read-only SQLite transaction; never starts a poller; returns `{ updating: true }`
     during daemon upgrades).
  3. First snapshot sets `b.cursor ??= row.cursor` (baseline only — never replays backlog).
  4. If `row.new_unread === 0` or `row.paused` or `b.stopped`, release any lease and schedule.

Stage 1: Eligibility & Exclusive Lease Claim (index.ts:544-548, 740-818)
  5. canWake(b) checks ALL 9 conditions:
       !b.requiresReopen && !b.awaitingSettlement && !promptPreflight && !b.prompts &&
       !!b.ctx.model && b.ctx.isIdle() && !b.ctx.hasPendingMessages() &&
       b.ctx.ui.getEditorText().length === 0 &&
       (b.lastWake === undefined || Date.now() - b.lastWake >= wakeIntervalMs)
     (`requiresReopen` is stored in a global SessionManager-keyed WeakMap so it survives `/reload`.)
  6. claim() verifies `existsSync(sessionFile)` (saved chat on disk), opens dedicated
     `pi-wake-<sha256(consumer)>.sqlite3` (NEVER locks the inbox DB), and runs:
       `PRAGMA busy_timeout = 0; BEGIN EXCLUSIVE`
     SQLITE_BUSY (errcode 5) -> another view owns the wake; back off cleanly.
  7. Under the lease, read `pi-wake-<sha256>.pending`:
       - stale identity (different `dev:ino` inbox DB) -> unlink under lease.
       - `interrupted` or `phase === "starting"` -> release lease, warn user, FAIL CLOSED.
       - `phase === "unconfirmed"` -> set `b.attemptedCursor = record.cursor`.
     Advance `b.cursor = Math.max(b.cursor, readWakeCursor(files.cursor, identity))`,
     and reschedule immediately (`schedule(b, 0)`) to re-read snapshot under the lease.
  8. (GitHub-only in PR Alerts) acknowledgeSelfComments() suppresses own `gh pr comment` echoes.
  9. Re-run checkedProfile() + readSnapshot() + canWake() under the lease to close
     TOCTOU windows from concurrent manual ACKs or typing during claim.

Stage 2: Multi-Extension Coordination & Durable `starting` Intent (index.ts:819-849)
 10. Check `globalThis[Symbol.for("pi.idle-wake.v1")]` WeakMap keyed by `ctx.sessionManager`:
       - If another extension set `reservation.sentAt` within `10_000 ms`, downgrade to
         `triggerTurn = false` (passive notice only).
       - Otherwise `triggerTurn = true` and claim `reservation.sentAt = now`.
 11. Write `starting <dev:ino> <cursor>\n` to `.pending` (`wx` if new, atomic `.tmp` + rename
     if replacing an `unconfirmed` marker).
 12. Call `pi.sendMessage({ customType, content: wakeText, display: true, details: { id, consumer } },
       triggerTurn ? { triggerTurn: true, deliverAs: "followUp" } : { triggerTurn: false })`.
     >>> BOUNDARY A: MESSAGE ACCEPTED BY PI <<<
     (Pi appends `custom_message` to SessionManager and calls `_startRun({ messageType: "custom" })`.
      At this point the wake is NOT confirmed!)

Stage 3: Transient Tagging & Provider-Boundary Confirmation (index.ts:1059-1097)
 13. `before_agent_start` fires with `messageType: "custom"`; `agent_start` sets
     `b.awaitingSettlement = true` and clears the idle reservation.
 14. `context` hook runs:
       - Strips stale/other-consumer wake notices from history (critical for forks & resumes).
       - Finds the active `pendingWake.id`, marks `candidate.inContext = true`, and replaces
         ONLY this transient copy's content with `${wakeText}\nPR alert reference: ${id}`
         (because `convertToLlm` in `messages.ts:171-178` drops `details` and `customType`).
       - If the pending wake notice is missing from `event.messages`, releases the lease.
 15. Pi runs any later `context` hooks, `context_with_system` hooks, `convertToLlm`, and
     provider payload serialization, then fires `before_provider_request`.
 16. `before_provider_request` runs `requestIncludesWake(payload, candidate.id)` across
     bounded message arrays (`messages`, `input`, `contents`, `context.messages`):
       - If FOUND:
         >>> BOUNDARY B: OBSERVED IN THIS EXTENSION'S `before_provider_request` HOOK <<<
         Set `lease.admittedCursor = candidate.cursor`, atomically write
         `<dev:ino> <cursor>\n` to `.cursor`, unlink `.pending`, release SQLite lease.
         (Caveat — Probe 6b: a *later* `before_provider_request` handler can still rewrite
          the payload before bytes hit the socket.)
       - If NOT FOUND (e.g. a later `context` transform dropped it):
         On `agent_settled` (or next lease release), `finishWake()` sees
         `marker.triggerTurn && lease.admittedCursor === undefined` and atomically writes
         `unconfirmed <dev:ino> <cursor>\n` to `.pending`, warns the user once, and releases
         the lease (suppressing replay of that cursor while allowing `cursor + 1` to wake).
 17. (Optional in Pi 1.10.0) `after_provider_response` fires with HTTP `status` and `headers`
     before stream consumption (HTTP transports only).
     >>> BOUNDARY C: PROVIDER HTTP RESPONSE RECEIVED <<<
 18. `agent_settled` fires (`aborted: boolean`): clears `awaitingSettlement`, clears
     `admittedWakeId`; if `aborted`, sets `stopped = "aborted"` and pauses wakes until the
     next user prompt (`before_agent_start { messageType: "user" }`).
     >>> BOUNDARY D: TURN SETTLED <<<
```

### Distinguishing "Message Accepted" vs "Hook Observed" vs "Response Received"

| Milestone | Pi Signal | What It Proves | What It Does **Not** Prove |
| --- | --- | --- | --- |
| **Message accepted** | `pi.sendMessage()` returns without throwing; `custom_message` appended to JSONL | Pi accepted the custom message and queued or began `_startRun` | Does **not** prove the notice survived `context`/`context_with_system` transforms, auth validation, or compaction (verified in Probe 6a) |
| **Prepared payload observed at `before_provider_request`** | `before_provider_request` payload contains transient `Wake reference: <uuid>` | The notice survived all `context` / `context_with_system` hooks, `convertToLlm`, and provider serialization up to this extension's `before_provider_request` handler | Does **not** prove a *later* `before_provider_request` handler left the payload intact (verified negative in Probe 6b), nor that the remote provider accepted the HTTP request |
| **Provider response received** | `after_provider_response` (`status` 2xx) in Pi `1.10.0` | Remote HTTP endpoint returned status headers | Unsupported on WebSocket transports and does not catch mid-SSE stream errors |
| **Turn settled** | `agent_settled` (`aborted: false`) | Pi's run loop (including retries/compaction/follow-ups) finished and returned to idle | Does **not** mean the agent acknowledged inbox deliveries (reading/waking/ACKing remain separate) |

---

## Session Identity: Unsaved, Resume, Reload, Branch (`/tree` Exception), and Fork

Verified directly in `packages/coding-agent/src/core/session-manager.ts`, `agent-session.ts`, and observed in Probes 2, 3, and 9:

| Lifecycle Action | `getSessionId()` | `getSessionFile()` | `header.parentSession` | Persisted `custom` & `custom_message` Entries | Adapter Implication |
| --- | --- | --- | --- | --- | --- |
| **Brand-new session before first message** | Fresh UUID | Path assigned, **file does NOT exist on disk** (`_hasConversation()` L1194) | `undefined` | Held in memory only | Must require `existsSync(sessionFile)` before claiming wake leases or registering durable bindings, and must **lazily acquire the live-session lock on first save** (`unsaved → first save`, observed in Probes 2 and 9f). |
| **Resume (`pi --session`, `/resume`, `SessionManager.open`)** | **Preserved** (exact UUID from JSONL header) | **Preserved** (exact `.jsonl`) | Unchanged | Loaded from file | Same default address `pi:<sessionId>`; reopen establishes baseline without replaying unread backlog (Probe 2d). |
| **Hot reload (`/reload`, `AgentSession.reload()`)** | **Preserved** | **Preserved** (`sessionManager` instance **reused**) | Unchanged | Preserved | `session_shutdown` -> `session_start { reason: "reload" }` -> `resources_discover`. Extension **must** preserve the `requiresReopen` consumer-switch fence in a `SessionManager`-keyed `WeakMap` across `/reload` so reload cannot bypass the fence (Probe 2e). |
| **In-file tree branch (`/tree`, `navigateTree` -> `SessionManager.branch()`) — Pi Exception** | **Preserved** (does **not** mint a new ID!) | **Preserved** (same `.jsonl`, `leafId` moves in place) | Unchanged | Retained in tree; active branch projection changes | **Pi `/tree` branch exception (observed in Probe 3c):** Unlike clients or protocol rules assuming "branch mints a new session ID," Pi's `/tree` (`agent-session.ts:4215`, `session-manager.ts:1618`) keeps the exact `sessionId` and `.jsonl` file. Only `/fork` / `pi --fork` / `createBranchedSession` mint a new session ID. |
| **Fork (`SessionManager.forkFrom`, `createBranchedSession`, `pi --fork`, `/fork`, `/clone`)** | **Changes** (brand-new UUID) | **Changes** (new `.jsonl` file) | Points to parent's `.jsonl` path | **Copied verbatim into the new file** (including parent's `custom` consumer entries and `custom_message` wake notices!) | Adapter **must** stamp `{ id: sessionId }` on persisted `custom` consumer entries and ignore entries whose `id !== currentSessionId`, AND filter historical `custom_message` wake notices by `details.consumer` in `context` (both verified in Probe 3). |

---

## Responsibility Split: GitHub vs Generic Agent Wake Service vs Pi Adapter

| Responsibility | Belongs In | Rationale |
| --- | --- | --- |
| GitHub target parsing (`owner/repo#N`, commit SHAs, `--merge-commit`), `gh pr create` / MCP auto-watch recognition (`recognize.ts`), self-authored `gh pr comment` echo suppression, GitHub event labels & body hydration | **GitHub producer (`agent-pr-alerts`)** | 100% GitHub-specific; Agent Wake must never depend on GitHub or `agent-pr-alerts`. |
| Durable per-consumer SQLite inbox, monotonic delivery IDs, read-only `snapshot --after <cursor>` (with `{ updating: true }` during service maintenance), paged `inbox --after`, explicit `ack` (separate from read/wake), one-shot timers (AW-09), cross-client wake-claim/ownership leases & durable wake cursor/attempt protocol (AW-10), logical consumer routing (`pi:<id>`, `project:<slug>`) | **Generic Agent Wake service (`agent-wake`)** | Shared across Pi, OpenCode, Claude Code, Codex, and portable MCP/skill consumers. Notice that in `agent-pr-alerts@0.3.1`, the SQLite lease (`pi-wake-*.sqlite3`), `.pending`, and `.cursor` files live in the Pi adapter only because `agent-pr-alerts` had no generic wake-ownership protocol yet — AW-10 should move wake-lease ownership and attempt/confirmation state into the generic Agent Wake service (keeping OS-released lock semantics on crash). |
| `ctx.mode === "tui"` binding (`session_start` → `resources_discover`), `canWake` host gates (`isIdle`, `hasPendingMessages`, `getEditorText`, `ui_prompt_start`/`end`, `agent_settled` abort stop, `input` preflight tracking, `requiresReopen` fence persisted across `/reload`, `liveLockFailed` fence), `Symbol.for("pi.idle-wake.v1")` opportunistic sibling-extension coordination, `pi.sendMessage(..., { triggerTurn: true, deliverAs: "followUp" })`, transient `context` tagging & fork-safe notice filtering, `before_provider_request` (+ optional `after_provider_response`) observation, fork-safe `{ id: sessionId }` consumer entry persistence, cooperative OS-released **multi-view SQLite `SHARED` live-session lock** (`session-live-*.sqlite3`, acquired lazily on first save), and Pi CLI closed-session resume launcher (`pi --session <abs-path>` holding `BEGIN EXCLUSIVE` on the same lock file) | **Pi-specific adapter (`agent-wake` Pi package)** | Tightly coupled to `@earendil-works/pi-coding-agent` extension hooks, `SessionManager` tree/fork/reload semantics, and Pi TUI editor/dialog lifecycle. |

### Challenging an Assumption from `agent-pr-alerts@0.3.1`

In `agent-pr-alerts@0.3.1`, the Pi extension writes its own `pi-wake-<sha256>.{sqlite3,cursor,pending}` files directly inside `agent-pr-alerts`'s profile state directory (`packages/pi/index.ts:415-422`), coupling the Pi extension to `agent-pr-alerts`'s filesystem layout (`watch.sqlite3`, symlink redirection checks, profile directory `dev:ino`).  
For **Agent Wake**, the Pi adapter should **not** reach into the service's private database directory to manufacture ad-hoc sidecar files. Instead, the generic Agent Wake service (AW-08/AW-10) should expose first-class wake-claim / confirm / unconfirmed-attempt / live-session-lock primitives (backed by OS-released locks or short-lived leases owned by the Agent Wake service), leaving the Pi adapter responsible solely for Pi's in-process safety gates, `pi.sendMessage`, `context`, and `before_provider_request`.

---

## Licensing Check (Before Proposing Code Reuse)

| Repository / Package | License Status (Verified 2026-12-15) | Code Reuse Implication |
| --- | --- | --- |
| [`rwjblue/agent-pr-alerts`](https://github.com/rwjblue/agent-pr-alerts) (`e041741d...`) | **Unlicensed** — no `LICENSE` file in repo, no `"license"` field in `Cargo.toml`, `package.json`, or `packages/pi/package.json`; GitHub API returns `license: null`. | Same copyright owner (`rwjblue`) as `agent-wake`, so Robert can relicense or port his own code, **but** no verbatim code copy should be published or redistributed under an OSI license until explicit `LICENSE` files and package `"license"` fields are added to both `agent-pr-alerts` and `agent-wake`. |
| [`rwjblue/agent-wake`](https://github.com/rwjblue/agent-wake) (`7206279`) | **Unlicensed** (`license: null`, no `LICENSE` file yet). | Add an explicit repository `LICENSE` before publishing adapters or packages. |
| [`@earendil-works/pi-coding-agent@1.10.0`](https://www.npmjs.com/package/@earendil-works/pi-coding-agent) (`earendil-works/pi@v1.10.0`) & `typebox@1.3.27` | **MIT** (verified via `npm view` and `package-lock.json`). | Permissive; safe to depend on as peer/dev dependencies with standard MIT attribution. |

---

## Experimental Evidence & Sanitized Traces

All 9 probes in [`experiments/pi/probe.test.mjs`](../../experiments/pi/probe.test.mjs) passed against real `@earendil-works/pi-coding-agent@1.10.0` (`9/9 pass`, ~`12.7 s`):

| Probe | Scenario Tested | Result | Key Observed Evidence |
| --- | --- | --- | --- |
| **1** | Sessions A & B saved in one `--session-dir`; external synthetic event targets A (`WAKE-MARKER-TUI-A1`) in both **live interactive Pi TUI (`ctx.mode === "tui"`) in a PTY** (zero keystrokes) and simultaneous SDK sessions | **Observed pass** | A ran one attributed turn (`before_agent_start { messageType: "custom" }`), observed `Wake reference:` in `before_provider_request`, received HTTP 200 in `after_provider_response`, appended untagged `custom_message` + `assistant` to A's JSONL; B remained byte-for-byte identical. |
| **2** | Editor draft, pending `ctx.ui.confirm` dialog, `session.abort()` cancellation, close/reopen reconnect, and Alerts `requiresReopen` consumer-switch fence through real `session.reload()` | **Observed pass** | Draft blocked wake & stayed intact; `ctx.ui.confirm` emitted real `ui_prompt_start`/`ui_prompt_end` and blocked wake until resolved; `abort()` fired `agent_settled { aborted: true }`, paused wakes through stopped-window arrivals without replaying them on user resume; reopen preserved `sessionId`, showed unread status passively without replay, and woke on fresh post-reopen event; runtime consumer switch set `requiresReopen: true`, fenced wakes and rejected registered `wake_inbox` tool calls **both before and after `session.reload()`** (and after a subsequent user prompt), lifting only after close + reopen with a fresh `SessionManager`. |
| **3** | Two views of one saved session, fork (`SessionManager.forkFrom` & `pi --fork <id>`), and `/tree` branch (`SessionManager.branch()`) | **Observed pass** | SQLite `BEGIN EXCLUSIVE` allowed exactly 1 view to wake (`SQLITE_BUSY` on contender); making the winner busy failed over to View 2. Both `forkFrom` and `pi --fork` minted a new UUID & `parentSession`, copied parent `custom` and `custom_message` entries verbatim, and the adapter's `{ id }` scoping + `context` filter isolated the fork. `SessionManager.branch()` (`/tree`) moved `leafId` in-place while **preserving** `sessionId` and `sessionFile`. |
| **4** | User typing during claim + earlier-extension async `input` handler race | **Observed pass** (reproduces host race) | Mid-claim draft aborted wake before `sendMessage`. Suspending an earlier extension's `input` handler left `session.isIdle === true` while wake started, reproducing Pi's exact rejection: `Agent is already processing. Specify streamingBehavior ('steer' or 'followUp') to queue the message.` |
| **5** | Second extension holding `Symbol.for("pi.idle-wake.v1")` reservation | **Observed pass** | Wake downgraded to `{ triggerTurn: false }` (0 HTTP requests) while reservation was fresh (`< 10 s`), then upgraded to `{ triggerTurn: true }` after expiry (`> 10 s`) and confirmed durably. |
| **6** | (6a) Later `context` transform drops the notice; (6b) later `before_provider_request` handler strips the notice after wake confirmation | **Observed pass** (proves both distinction & hook-order ceiling) | (6a) `pi.sendMessage` succeeded (`wake_message_accepted`), JSONL persisted `custom_message`, and a provider request ran **without** the marker; `before_provider_request` reported `hasRef: false`, `.cursor` stayed unwritten, `.pending` recorded `unconfirmed <dev:ino> <cursor>`, reopen did not replay cursor 1, and cursor 2 woke cleanly. (6b) A *later* `before_provider_request` handler stripped the notice after our earlier handler already saw `hasRef: true` and wrote `.cursor`, proving the actual wire request omitted both marker and `Wake reference:`. |
| **7** | `SIGKILL` crash between `starting` marker/`sendMessage` and `before_provider_request` | **Observed pass** | Child died via `SIGKILL`; OS immediately released the SQLite `EXCLUSIVE` lock; `.pending` survived as `starting <dev:ino> <cursor>`; `.cursor` stayed absent; reopened session detected `starting` and failed closed (`wake_interrupted_blocked`) without replaying. |
| **8** | Pull via **registered Pi extension tools** (`wake_inbox` / `wake_ack` invoked by model turns), passive notice (`triggerTurn: false`), and next-turn context (`deliverAs: "nextTurn"` & `before_agent_start`) | **Observed pass** | Real model tool call executed registered `wake_inbox` (`tool_executed`, unread remained `1`); subsequent model tool call executed registered `wake_ack` (`acked: [id1]`, unread became `0`). `triggerTurn: false` persisted without starting a turn; `deliverAs: "nextTurn"` injected into the next user turn without persisting beforehand and was **lost on exit** if unconsumed; `before_agent_start` `{ message }` injected on the next user turn. |
| **9** | Closed-session resume (`pi --session <exact-id>`, cross-cwd, `--session-id <missing>`), second-writer hazard outside tmux, `unsaved → first save`, single-holder exclusive lock failure/exit hazard, and multi-view `SHARED` live-session lock | **Observed pass** (proves hazards & mitigation) | `pi --session <idA>` kept exact `idA` & history (B untouched); cross-cwd `--session <idA>` with closed stdin printed fork prompt to stderr and **exited `0` silently**; cross-cwd `--session <abs-path>` succeeded; `--session-id <missing>` created a new session; `/proc/<pid>/fd` confirmed idle Pi holds **no open fd** on `.jsonl`; concurrent `pi --session <idA>` succeeded and produced two user entries with **identical `parentId`** (silent in-file fork). (9f) Unsaved session acquired live lock lazily on first save. (9g) Under single-holder `exclusive` lock, View 2 failed acquisition (wakes fenced via `liveLockFailed`), and when View 1 exited while View 2 still lived, the lock read **free**. (9h) Under multi-view SQLite `DELETE`-mode `SHARED` lock across two separate Pi TUI processes, both held `SHARED`, View 1's `SIGKILL` left View 2 still blocking launcher `BEGIN EXCLUSIVE`, lock cleared only after View 2 exited, and launcher-held `BEGIN EXCLUSIVE` caused a late Pi view to fail acquisition and fence wakes. |

### Sanitized Live Interactive TUI Wake Trace (Probe 1)

Captured verbatim from a live `pi` `1.10.0` TUI process (`ctx.mode === "tui"`) running in a PTY with zero keystrokes and sanitized temp paths:

```json
{"dtMs":0,"event":"bound","sessionId":"01a27bd3-92a2-720a-bb50-27f803815db5","consumer":"pi:01a27bd3-92a2-720a-bb50-27f803815db5","mode":"tui","sessionFile":"<tmp>/sessions/<id>.jsonl"}
{"dtMs":1,"event":"baseline_established","sessionId":"01a27bd3-92a2-720a-bb50-27f803815db5","consumer":"pi:01a27bd3-92a2-720a-bb50-27f803815db5","cursor":0,"unread":0}
{"dtMs":53,"event":"wake_dispatching","sessionId":"01a27bd3-92a2-720a-bb50-27f803815db5","consumer":"pi:01a27bd3-92a2-720a-bb50-27f803815db5","wakeId":"61381a9e-8884-41c5-a0c6-ed8a8f76cc71","cursor":1,"marker":"WAKE-MARKER-TUI-TRACE","triggerTurn":true}
{"dtMs":53,"event":"wake_message_accepted","sessionId":"01a27bd3-92a2-720a-bb50-27f803815db5","consumer":"pi:01a27bd3-92a2-720a-bb50-27f803815db5","wakeId":"61381a9e-8884-41c5-a0c6-ed8a8f76cc71","triggerTurn":true}
{"dtMs":54,"event":"before_agent_start","sessionId":"01a27bd3-92a2-720a-bb50-27f803815db5","messageType":"custom"}
{"dtMs":56,"event":"agent_start","sessionId":"01a27bd3-92a2-720a-bb50-27f803815db5"}
{"dtMs":81,"event":"before_provider_request","sessionId":"01a27bd3-92a2-720a-bb50-27f803815db5","hasCandidate":true,"inContext":true,"hasRef":true}
{"dtMs":81,"event":"wake_confirmed_durable","sessionId":"01a27bd3-92a2-720a-bb50-27f803815db5","consumer":"pi:01a27bd3-92a2-720a-bb50-27f803815db5","cursor":1}
{"dtMs":104,"event":"after_provider_response","sessionId":"01a27bd3-92a2-720a-bb50-27f803815db5","status":200}
{"dtMs":108,"event":"agent_settled","sessionId":"01a27bd3-92a2-720a-bb50-27f803815db5","aborted":false}
```

Resulting session A JSONL entry chain (sanitized — IDs and types only, no transcript content):

```json
{"type":"session","id":"01a27bd3-92a2-720a-bb50-27f803815db5"}
{"type":"model_change","id":"bf257fef","parentId":null}
{"type":"thinking_level_change","id":"37d58dbe","parentId":"bf257fef"}
{"type":"message","id":"0c11e015","parentId":"37d58dbe","role":"system"}
{"type":"message","id":"961c24e6","parentId":"0c11e015","role":"user"}
{"type":"message","id":"a4ac3375","parentId":"961c24e6","role":"assistant"}
{"type":"message","id":"83072a87","parentId":"a4ac3375","role":"system"}
{"type":"custom_message","id":"db8f2006","parentId":"83072a87","customType":"agent-wake-probe"}
{"type":"message","id":"c33f4ab0","parentId":"db8f2006","role":"assistant"}
```

### Teardown

All probe sandboxes live under `os.tmpdir()` (`aw-pi-probe-*`) and are deleted automatically in `t.after(...)`. To remove installed probe dependencies:

```bash
rm -rf experiments/pi/node_modules
```

---

## Local Verification for Unverified Surfaces

The following behaviors are marked **unknown** in this headless Linux cloud VM and should be checked once on a developer workstation before shipping AW-11/AW-12:

1. **Real provider transports (Anthropic Messages, OpenAI Responses / Codex WebSocket, Google Gemini):** Verify `before_provider_request` payload inspection (`messages` / `input` / `contents` / `context.messages`) matches real serialized payloads (especially incremental WebSocket/thread providers where `docs/extensions.md:881` notes only newly added messages may appear in `event.payload`).
   ```bash
   # Use a disposable --session-dir and --agent-dir (or explicit provider key)
   TMP=$(mktemp -d)
   AGENT_WAKE_STATE_DIR="$TMP/state" AGENT_WAKE_TRACE_FILE="$TMP/trace.jsonl" \
     pi --session-dir "$TMP/sessions" -e ./experiments/pi/wake-extension.mjs
   # 1. Send one prompt so Pi creates the session JSONL, note the session ID via /session.
   # 2. In a second terminal, publish a synthetic event into "$TMP/state/inbox.sqlite3"
   #    for consumer "pi:<sessionId>" while leaving the Pi TUI idle.
   # 3. Inspect "$TMP/trace.jsonl" for before_provider_request { hasRef: true } and
   #    after_provider_response, and verify the TUI renders the custom message without
   #    disturbing terminal focus or editor state.
   rm -rf "$TMP"
   ```
2. **Built-in TUI selector UX during wake:** Open `/model` or `/tree` with an empty editor in a real terminal emulator while a wake event arrives, confirming whether Pi's selector remains usable or is disrupted until Pi emits `ui_prompt_start` for built-in selectors.

---

## Paste-Ready Implementation Issue (Pi Native Adapter)

```markdown
### Title
Implement Pi native Agent Wake adapter (open-chat idle wake + guarded closed-session resume)

### Context
AW-01 (`docs/clients/pi.md`, `experiments/pi/`) experimentally verified that `@earendil-works/pi-coding-agent` (`>=1.10.0`) supports attributed same-chat idle wakes via `pi.sendMessage(..., { triggerTurn: true, deliverAs: "followUp" })` observed at `before_provider_request`, as well as exact closed-session resume via `pi --session <abs-path>` when all cooperating live Pi processes hold a multi-view SQLite `DELETE`-mode `SHARED` live-session lock and the launcher acquires `BEGIN EXCLUSIVE` on the same lock file.

Depends on: AW-07 (delivery contract), AW-08 (durable inbox), AW-09 (one-shot timers), AW-10 (generic wake ownership/leases).

### Scope
1. **Pi extension (`packages/pi`):**
   - Bind on `session_start` → `resources_discover` in `ctx.mode === "tui"` only once `existsSync(ctx.sessionManager.getSessionFile())` is true (and acquire the live-session lock lazily on `unsaved → first save`).
   - Default consumer `pi:<sessionId>`; support fork-safe persisted logical consumers (`pi.appendEntry` stamped with `{ id: sessionId }`, ignoring entries where `data.id !== currentSessionId`) and runtime consumer switching fenced behind `requiresReopen: true` stored in a `SessionManager`-keyed `WeakMap` so the fence survives `/reload` for both wakes and tools until close/reopen. Note that Pi's `/tree` (`SessionManager.branch()`) preserves `sessionId` and `sessionFile` rather than minting a new session ID.
   - Hold a cooperative OS-released SQLite `DELETE`-mode `SHARED` live-session lock keyed by canonical session file path from first save until `session_shutdown` / process exit so closed-session resume can detect all live cooperating Pi processes outside tmux (surviving the first view exiting while another view lives). If lock acquisition fails (e.g., a cold-resume launcher holds `BEGIN EXCLUSIVE`), fence wakes (`liveLockFailed`) and notify the user rather than binding unprotected.
   - Enforce `canWake` gates: saved file exists, `!requiresReopen`, `!liveLockFailed`, `ctx.model` set, `ctx.isIdle()`, `!ctx.hasPendingMessages()`, `ctx.ui.getEditorText().length === 0`, `prompts === 0` (`ui_prompt_start`/`ui_prompt_end`), `!awaitingSettlement`, no active `input` preflight, not `stopped === "aborted"` (cleared on next `before_agent_start { messageType: "user" }`), and wake rate limit.
   - Coordinate opportunistically with sibling extensions via `Symbol.for("pi.idle-wake.v1")` (`10_000 ms` window; downgrade to `{ triggerTurn: false }` when another extension holds a fresh reservation), documenting its in-process/opt-in/TTL limits.
   - Use AW-10's generic wake-claim lease and durable `starting` / `confirmed` / `unconfirmed` handoff protocol (never reaching into another producer's private SQLite directory).
   - Tag the wake notice transiently in `context` with a unique reference (stripping stale/other-consumer notices so forks and resumes stay clean) and record `before_provider_request` observation honestly (noting later `before_provider_request` handlers can still rewrite the payload, and recording `after_provider_response` HTTP status as diagnostic telemetry where supported).
   - Expose pull tools (`agent_wake_inbox`, `agent_wake_ack`, timer/schedule tools) and `/agent-wake` commands cleanly separated from wake delivery, fenced by `requiresReopen`.
2. **Closed-session resume launcher (for AW-12):**
   - Only run when the timer/event carries explicit resume authorization.
   - Fail closed (leave event in inbox) if the target `.jsonl` file does not exist or `BEGIN EXCLUSIVE` on the session's SQLite live-session lock file returns `SQLITE_BUSY` (holding `BEGIN EXCLUSIVE` across launch until handoff/exit). Refuse unattended resume wherever `--no-extensions` or unmanaged Pi writers are permitted until upstream Pi adds native session locking.
   - Launch `pi --session <exact-abs-jsonl-path>` (never `--session-id`, and never bare `--session <id>` from an unverified `cwd` where non-interactive stdin silently exits `0`).
   - Verify the resumed session header ID matches the target UUID in `--mode json` / `--mode rpc` output.
3. **Licensing prerequisite:**
   - Add an explicit `LICENSE` file and `"license"` metadata to `rwjblue/agent-wake` (and `rwjblue/agent-pr-alerts` before porting any code from `packages/pi`).

### Acceptance Criteria
- All 9 scenarios in `experiments/pi/probe.test.mjs` (including registered tool invocation/ACK, `requiresReopen` through `/reload`, `/tree` branch preservation, later `before_provider_request` rewrite awareness, `unsaved → first save`, and multi-view `SHARED` vs launcher `BEGIN EXCLUSIVE` lock semantics) pass against the production Pi adapter + Agent Wake service.
- End-to-end one-shot timer test: idle open Pi chat A wakes without touching editor or sibling chat B; closed chat A with explicit resume permission reopens exact session A and refuses to spawn a second writer if any cooperating view of chat A is open outside tmux.
- Live verification checklist completed against at least one real HTTP provider and one WebSocket/incremental provider.
```

---

## Paste-Ready Upstream Pi Feature Request

```markdown
### Title
Expose advisory session-file locking, built-in selector prompt events, and input-preflight state to extensions

### Motivation
Building safe external wake and closed-session resume adapters (`agent-wake`) against `@earendil-works/pi-coding-agent@1.10.0` surfaced three host-level gaps verified experimentally:

1. **No advisory lock on open session files (`SessionManager`):** `SessionManager._persist()` writes via `openSync`/`appendFileSync` and closes the fd immediately, so an idle Pi instance holds no open fd on its `.jsonl` file. Running `pi --session <id>` while another Pi process (outside tmux) has that session open succeeds without error and causes both processes to append sibling entries sharing the same stale `parentId` (a silent tree fork). An opt-in or default OS-released advisory lock (e.g. `flock`/SQLite shared-vs-exclusive lock, matching `proper-lockfile` used in `auth-storage.ts` and `settings-manager.ts`)—plus a CLI flag like `--fail-if-open`—would prevent silent two-writer corruption even when `--no-extensions` is used.
2. **Built-in TUI selectors do not emit `ui_prompt_start` / `ui_prompt_end`:** `ExtensionRunner.wrapUIPromptContext()` emits `ui_prompt_start`/`ui_prompt_end` for extension dialogs, but `InteractiveMode.showSelector()` (`/model`, `/tree`, `/resume`, `/settings`, `/fork`) does not. Extensions gating idle background turns cannot tell when a user is navigating a built-in selector.
3. **Async `input` handler preflight visibility:** While an earlier extension awaits inside an `input` handler, `ctx.isIdle()` remains `true` and later extensions have not yet observed `input`. Exposing `ctx.hasPendingInput()` (reflecting `AgentSession._promptPreflightCount > 0`) on `ExtensionContext` would eliminate the load-order race where a background `pi.sendMessage(..., { triggerTurn: true })` causes Pi to reject the user's in-flight prompt.
```
