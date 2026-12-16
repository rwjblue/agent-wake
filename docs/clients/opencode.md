# OpenCode Terminal UI Client Investigation (AW-04)

Investigation for [rwjblue/agent-wake#15](https://github.com/rwjblue/agent-wake/issues/15) (part of research epic [#2](https://github.com/rwjblue/agent-wake/issues/2) and roadmap [#1](https://github.com/rwjblue/agent-wake/issues/1)).

This report is scoped strictly to the **OpenCode terminal UI** (the full interactive `opencode` TUI and CLI against OpenCode v2). It does not conflate OpenCode terminal UI with the OpenCode desktop app (`./gui-experimental`), web UI, or `opencode mini`.

## Executive Summary

OpenCode v2 (`opencode v2.5.1`) provides a **first-class, host-native same-chat idle wake path** for the full terminal UI via a dual-entry local or package plugin (`./server`, `./tui`, `./rpc`) backed by synthetic inbox delivery (`ctx.session.synthetic` / `POST /api/session/:sessionID/synthetic`) and SQLite-backed plugin storage (`ctx.storage`). In OpenCode's transcript and UI, synthetic messages are typed and attributed (`type: "synthetic"`, `description`, `metadata`); **on the LLM provider wire, however, OpenCode lowers `type: "synthetic"` to `role: "user"`** (stripping `metadata`), so synthetic wake notices must remain opaque, static, clearly framed text rather than raw untrusted external content.

Six concrete constraints and hazards were experimentally verified and must shape the Agent Wake adapter:

1. **No server-side open-view registry:** OpenCode's server does not track which session a terminal currently displays. `session.time.viewed` is only a monotonic read-watermark (`<= time.idle`) for unread badges that persists across client disconnects and restarts. Visibility-gated wake **requires** the TUI plugin (`ctx.ui.router.current()`).
2. **`resume: false` behaves differently under `queue` vs `steer` (prefer passive badge by default):** Parking a synthetic message with `delivery: "queue", resume: false` stays idle while parked, **but triggers 2 primary provider requests** when the next user prompt arrives (Request 1 runs the user prompt alone; Request 2 runs an extra chained turn for the parked synthetic item). Only `delivery: "steer", resume: false` merges into **1 single primary provider request** containing both markers (both with provider `role: "user"`). Because `queue + resume:false` adds an extra turn and `steer + resume:false` injects a `role: "user"` message into the user's turn, prefer passive badges (`prompt.footer.status` + toast) over a blanket `resume: false` fallback.
3. **No prompt draft/editor API in TUI plugins (negative result):** `@opencode/plugin/tui/context` exposes no API to inspect whether the user has typed an unsubmitted draft in the prompt box (`hasDraftApi: false` verified live). A wake can therefore start a new turn while the user is mid-composition. Because `ctx.session.synthetic` enters through the server inbox rather than the prompt widget, unsubmitted editor text survived in our PTY human-draft fixture—but a surviving draft does not make an automated turn nondisruptive, so draft-blind environments should default passive or gate auto-wake behind explicit opt-in.
4. **Accepted != Started:** `POST /api/session/:sessionID/synthetic` returning `200 OK` confirms durable inbox admission only—not that a model turn started. With a staged revert, `synthetic` returns `200 OK` and starts zero provider requests. Confirming turn start requires observing OpenCode's server lifecycle events and primary-request hooks (`session.execution.started`, `session.inbox.delivered`, `hook("context")`, `hook("model.request")`, `hook("http.request")` with `kind === "primary"`).
5. **Upstream v2.5.1 stale TUI permission cache after interrupt (bug discovered experimentally) + Stop boundary:** Interrupting a session (`POST /api/session/:sessionID/interrupt`) while a tool awaits permission deletes the request from the server map (`packages/core/src/permission.ts:370-374`) without emitting `permission.replied`. The TUI Solid store (`ctx.data.session.permission.list(id)`) remains permanently stale (`idle: false`) until reconnect or explicit `ctx.data.session.permission.invalidate(id)` + `sync(id)`. Crucially, **permission-cache resync must not clear a user Stop fence**: the adapter must hold a session-scoped Stop fence across resync until an explicit human user turn or restart clears it.
6. **Closed-session resume, fork, and identity hazards:** `opencode --session <id>` and `opencode run --session <id>` resume an exact saved `ses_...` session, **but silently create a brand-new session with `<id>` if `<id>` does not exist**. `session.fork` allocates a new `ses_...` ID with `parentID: null` and `fork.sessionID = <original>`, **and copies `session.metadata` verbatim**—so consumer bindings must be keyed by `(SQLite store/profile, session.id)` rather than `session.metadata` or mutable `Location` (`session.location.directory` is routing metadata, not immutable history identity). Also note: our multi-view lease tests prove **TUI-to-TUI** ownership against one `opencode serve` instance, **not** a live joint **OpenCode Desktop + Terminal UI** race (unverified here).

---

## Test Environment, Versions, and Primary Sources

### Tested Runtime & Machine

| Field | Value |
| --- | --- |
| Date tested | 2026-12-15 – 2026-12-16 |
| OS / Kernel | Ubuntu 24.04.5 LTS (`Linux 6.12.115+ x86_64`) |
| OpenCode binary | `opencode v2.5.1` (`/home/ubuntu/.opencode/bin/opencode`) |
| Install command | `curl -fsSL https://opencode.ai/v2/install \| bash -s -- --no-modify-path` |
| Upstream source revision | [`anomalyco/opencode` tag `v2.5.1` (`d98c6c183c72d0f9aa66108721b2a27c04936df2`)](https://github.com/anomalyco/opencode/tree/d98c6c183c72d0f9aa66108721b2a27c04936df2) |
| Node.js / Python | Node `v22.24.0`, Python 3 (`pty`, `fcntl`, `termios`) |
| Provider used in probes | Local zero-credential OpenAI-compatible SSE mock (`@opencode/ai/providers/openai-compatible`) |
| Lead PR audited | [`rwjblue/agent-pr-alerts#10`](https://github.com/rwjblue/agent-pr-alerts/pull/10) at commit [`82d4202f2ed20a78bef5066be7e346c1772e28f5c4947d762efccadf417aa1da`](https://github.com/rwjblue/agent-pr-alerts/pull/10/commits/82d4202f2ed20a78bef5066be7e346c1772e28f5c4947d762efccadf417aa1da) (targeted OpenCode `2.4.5`) |

> **OpenCode major-line note:** OpenCode currently has two distinct plugin lines: **v1** (`opencode-ai` / `@opencode-ai/plugin` `1.x`, installed from `https://opencode.ai/install`) and **v2** (`@opencode/plugin` `2.x`, installed from `https://opencode.ai/v2/install`, served at [`https://opencode.ai/docs/plugins/`](https://opencode.ai/docs/plugins/)). The dual-entry `./tui` + `./rpc` + `ctx.session.synthetic` APIs verified here are **v2-only**; v1 does not have these interfaces and is out of scope for the v2 adapter.

### Primary Upstream Source Citations (`v2.5.1` / `d98c6c183c72`)

- Synthetic delivery & inbox semantics:
  - [`packages/core/src/session/synthetic.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session/synthetic.ts) (admission, idempotent replay, `409 ConflictError`, `resume: false`, and `revert` guard skipping `wake(sessionID)`)
  - [`packages/core/src/session/inbox.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session/inbox.ts) (`delivery: "steer" | "queue"`, `retireWakes` on interrupt)
  - [`packages/core/src/session/to-llm-message.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session/to-llm-message.ts) (lowering `type: "synthetic"` to `role: "user"` with `content: message.text`)
  - [`packages/core/src/session/model-request.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session/model-request.ts) (hook ordering: `context` on `kind === "primary"`, `model.request`, `http.request`, `http.response`; stripping `metadata` before provider send)
- Session lifecycle, identity, and `time.viewed`:
  - [`packages/core/src/session/session.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session/session.ts) (`view` watermark clamped to `time.idle`, `interrupt`, `move`)
  - [`packages/core/src/session.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session.ts) and [`packages/core/src/session/projector.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session/projector.ts) (`fork` allocates new `ses_...`, sets `parent_id: null`, writes `fork: { sessionID, boundary }`, copies `metadata` & `permissions`)
  - [`packages/core/src/session/execution.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session/execution.ts) (`interrupt` calls `SessionInbox.retireWakes(db, sessionID)`)
- Permission interruption & TUI cache:
  - [`packages/core/src/permission.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/permission.ts) (lines 370–374: `Effect.ensuring` deletes `pending` entry on fiber interruption without publishing `permission.replied`)
  - [`packages/client/src/solid/data.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/client/src/solid/data.ts) (lines 1518–1526 & 2321–2349: `permission.list` only removes entries on `permission.replied`, exposes `invalidate`/`sync`)
- TUI plugin API, routes, blockers, prompt drafts, tabs, and `mini`:
  - [`packages/tui/src/routes/session/index.tsx`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/tui/src/routes/session/index.tsx) (lines 220–243: prompt blockers aggregate `family(id)` permissions/forms plus `"global"` forms)
  - [`packages/tui/src/component/prompt/draft-stash.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/tui/src/component/prompt/draft-stash.ts) (prompt drafts are private to the TUI prompt component)
  - [`packages/cli/src/commands/handlers/default.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/cli/src/commands/handlers/default.ts) and [`packages/cli/src/session-target.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/cli/src/session-target.ts) (`--session <id>` silently uses nonexistent IDs for a new session)
  - [`packages/tui/src/mini/`](https://github.com/anomalyco/opencode/tree/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/tui/src/mini) (`opencode mini` has no TUI plugin host)
- Server plugin storage & auth:
  - [`packages/core/src/plugin/host.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/plugin/host.ts) (SQLite-backed `ctx.storage` namespaced per plugin ID)
  - [`packages/cli/src/server-process.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/cli/src/server-process.ts) (HTTP Basic auth `opencode:<password>`, `OPENCODE_PASSWORD`)

---

## Capability Matrix (OpenCode Terminal UI, v2.5.1)

Each capability is graded strictly as **Observed** (verified live in our disposable probes), **Documented only** (confirmed in upstream source/docs, not executed end-to-end), **Unsupported** (confirmed absent or impossible in v2.5.1), or **Unknown**.

| Capability | Status | Evidence Grade | Mechanism in OpenCode v2 TUI | Strongest Safe Fallback |
| --- | --- | --- | --- | --- |
| **1. Pull** | Supported | **Observed** | Server plugin registers custom tools via `ctx.tool.transform((editor) => editor.add(...))` using Effect `Schema` (`aw_probe_inbox` verified advertised in provider request `tools`). MCP servers and CLI tools via `shell` are also available (**Documented only**). | Direct CLI invocation via built-in `shell` tool (`OPENCODE_SESSION_ID` env var is exposed to `shell` tool calls per `packages/core/src/tool/plugin/shell.ts:62`). |
| **2. Passive notice** | Supported | **Observed** (full TUI); **Unsupported** (`opencode mini`) | TUI plugin renders persistent status via `ctx.ui.slot({ append: "prompt.footer.status" })` and transient session-scoped notifications via `ctx.ui.toast.show({ ..., sessionID })`. Preferred default whenever wake is blocked, paused, or draft-blind. | Pull tool when running in `opencode mini` or non-interactive CLI. |
| **3. Next-turn context** | Supported with mode caveat (not default fallback) | **Observed** (`steer` vs `queue` with `resume: false`) | `delivery: "steer", resume: false` parks silently while idle and merges into **1 single primary provider request** on the next user turn (stored as `type: "synthetic"` in transcript, lowered to `role: "user"` on provider wire). **`delivery: "queue", resume: false` is NOT single-turn next-turn context:** it triggers **2 primary provider requests** (user prompt first, then an extra chained turn for the parked synthetic item). `ctx.session.hook("context", ...)` and `/api/experimental/session/:id/instructions/entries` also exist (**Documented only**). | **Prefer passive badge** (`prompt.footer.status` + toast) + explicit pull tool over blanket `resume: false`; use `steer + resume: false` only when merged `role: "user"` injection on the next human turn is explicitly desired and verified idle. |
| **4. Same-chat idle wake** | Supported (with draft caveat; TUI-to-TUI lease verified, live Desktop + TUI joint race **Unknown**) | **Observed** (full TUI); **Unsupported** (`opencode mini`, unattended server without TUI); **Unknown** (simultaneous Desktop + TUI competition) | TUI plugin binds active route (`ctx.ui.router.current()`), gates on session-family + `"global"` blockers, session-scoped Stop fence, and base keymap mode, heartbeats typed RPC to server plugin, which holds a single-owner monotonic-epoch/generation lease (retaining per-view generation floors across expiry and `leave`) and admits `ctx.session.synthetic({ id, delivery: "queue", resume: true })` (transcript `type: "synthetic"`, provider wire `role: "user"`). | **Passive notice** (`prompt.footer.status` + toast) whenever the view is not owned, not idle, stopped by user, draft-blind policy defaults passive, or in `opencode mini`. |
| **5. Exact closed-session resume** | Supported (with missing-ID guard required) | **Observed** (`opencode --session <id> --server <url>` and `opencode run --standalone --session <id>`) | Session IDs (`ses_...`) persist in SQLite (`XDG_DATA_HOME`). Interactive resume: `opencode --session <id>`. Headless resume: `opencode run --session <id> "<prompt>"`. Live-server headless wake: `POST /api/session/:id/synthetic`. **Caller must check `GET /api/session/:id` first** because `--session <missing>` creates a brand-new session with that ID. | Verify existence via `GET /api/session/:id` (or `opencode session list`) and fail closed with a clear error instead of launching a blank session. |
| **6. Host confirmation (accepted vs started)** | Supported | **Observed** | Server plugin correlates deterministic `messageID` across `session.inbox.enqueued` → `session.execution.started` → `session.inbox.delivered` → `ctx.session.hook("context")` (sees `metadata` + `id`) → `ctx.session.hook("model.request")` (`kind === "primary"`) → `ctx.session.hook("http.request")` (`kind === "primary"`). | Treat `ctx.session.synthetic` `200 OK` as **accepted** only; do not mark a wake **started** until primary `context`/`http.request` (or `session.inbox.delivered` + `session.step.started`) fires, and surface `session.execution.failed` / staged-revert deferrals explicitly. |

---

## Experimental Evidence & Reproducible Probes

All claims graded **Observed** above were verified live against `opencode v2.5.1` using zero-credential disposable profiles under `experiments/opencode/`:

```bash
node experiments/opencode/probe-server.mjs
node experiments/opencode/probe-tui.mjs --no-pty-input   # strict zero-PTY-input run (no terminal keystrokes anywhere)
node experiments/opencode/probe-tui.mjs                  # includes Test 4 PTY human-draft simulation fixture
```

> **No-keystroke compliance note:** The wake transport and programmatic route control (`ctx.session.synthetic`, typed plugin RPC, `ctx.ui.router.navigate`) **never send terminal keystrokes**. In `probe-tui.mjs` Test 4 only, the default run writes a simulated human draft string and `\r` to PTY stdin via `lib/pty-tui.py` strictly as **test fixture setup** because OpenCode v2 exposes no programmatic prompt-editor API. Because that fixture drives PTY input outside strict no-keystroke test constraints, `--no-pty-input` skips Test 4 so the full wake/lease/permission/Stop/reconnect suite runs with zero PTY writes, and Test 4's draft-preservation observation is explicitly tagged `fixtureInputMethod: "pty_keystroke_human_simulation_only"` (reproducible manually by typing in a real terminal).

### Summary of Observed Probe Results

#### Server & CLI Probe (`experiments/opencode/probe-server.mjs`)

1. **Dual-entry local plugin loading (zero `node_modules`):** `GET /api/plugin?directory=<workDir>` reported `id: "aw-probe"`, `status: "active"`, `features: { server: true, tui: true, rpc: true }`.
2. **Pull tool advertisement:** Plugin-registered `aw_probe_inbox` (`ctx.tool.transform` with Effect `Schema.Struct({})` and `options: { codemode: false }`) appeared in `body.tools` sent to the mock provider (`pullToolAdvertisedToModel: true`).
3. **Session A/B isolation & attribution vs provider role:** Sending `POST /api/session/<A>/synthetic` with `delivery: "queue"`, `description: "Agent Wake Probe"`, and `metadata` stored a `type: "synthetic"` message in Session A's transcript/UI, **lowered it to `role: "user"` on the provider wire** with `x-opencode-session-id: <A>` (stripping `metadata`), and left Session B's message list and provider request count completely untouched (`sessionBUntouched: true`).
4. **Idempotency & conflict on deterministic `msg_...` IDs:** Replaying the same `id` against Session A returned `200 OK` without duplicating the message; reusing that `id` against Session B returned `409 Conflict` (`_tag: "ConflictError"`).
5. **Next-turn context (`resume: false`) — `queue` vs `steer`:** Tested both modes from a verified clean idle boundary (empty inbox) while counting exact primary provider requests and inspecting every message in `body.messages`:
   - **`delivery: "queue", resume: false`:** Accepted `200 OK`, stayed idle while parked (`0` requests), **then triggered `2` primary provider requests** after the next user prompt (`firstRequestHadBothMarkers: false`, `triggeredExtraTurn: true`). Request 1 carried only the user prompt; Request 2 ran an extra chained turn carrying the parked synthetic message (`synthProviderRole: "user"`).
   - **`delivery: "steer", resume: false`:** Accepted `200 OK`, stayed idle while parked (`0` requests), and merged into **`1` single primary provider request** on the next user prompt (`firstRequestHadBothMarkers: true`, `triggeredExtraTurn: false`) containing both the synthetic marker (`synthProviderRole: "user"`, stored in transcript as `type: "synthetic"`) and the user prompt (`userProviderRole: "user"`), ending at a clean idle boundary (`inbox.length === 0`).
6. **Non-steering queue during busy turn (`delivery: "queue"`):** While Turn 1 was held open at the mock provider, a queued synthetic wake stayed parked in `session_inbox` (`delivery: "queue"`). Releasing Turn 1 produced **2 distinct primary provider turns**—Turn 1 never contained the wake marker, and Turn 2 delivered the queued synthetic wake cleanly after Turn 1 finished.
7. **Accepted != Started (staged revert):** Staging a revert (`POST /api/session/<A>/revert/stage`) caused `POST /api/session/<A>/synthetic` with `resume: true` to return `200 OK` and park in `session_inbox`, while starting **0 provider requests** (`providerRequestsStarted: 0`).
8. **Host confirmation chain:** For the delivered wake `msg_...`, the server plugin observed all six stages in order: `bus.session.inbox.enqueued` → `bus.session.execution.started` → `bus.session.inbox.delivered` → `hook.context` (matching `wakeMessages[].id` via `metadata`) → `hook.model.request` (`kind: "primary"`) → `hook.http.request` (`kind: "primary"`).
9. **`time.viewed` is not a live-view signal:** `POST /api/session/<A>/view` set `time.viewed === time.idle` with zero TUI connected, and the timestamp persisted unchanged across a full server restart.
10. **Fork identity & metadata copy hazard:** `POST /api/session/<A>/fork` returned a new `ses_...` ID (`idChanged: true`), `parentID: null`, `fork.sessionID: <A>`, fired `hook.fork`, and **copied `metadata.customTag = "origin-A"` verbatim** from Session A to the fork.
11. **Server restart persistence:** Stopping and restarting `opencode serve` against the same `XDG_DATA_HOME` preserved Session A's exact `ses_...` ID, transcript history (including the synthetic message), and `time.viewed`.
12. **Closed-session resume & nonexistent-ID hazard:** After stopping `opencode serve`, `opencode run --standalone --session <A>` resumed Session A with prior history included (`resumedExactSessionHeader: true`, `priorHistoryIncludedInProviderRequest: true`, `sessionBTouched: false`). Passing a nonexistent `--session ses_probe_missing_000000000001` exited `0` and **created a brand-new session with that caller-supplied ID** (`nonexistentSessionCreatedNewWithCallerID: true`).

#### Real Interactive TUI PTY Probe (`experiments/opencode/probe-tui.mjs`)

1. **TUI plugin API surface:** Inspected live inside real `opencode --server <url> --session <A>` PTYs:
   - `ctx.ui` keys: `["dialog", "toast", "format", "router", "panel", "tabs", "model", "slot"]`.
   - `ctx.data.session` keys: `["list", "get", "missing", "forget", "creating", "remember", "setStatus", "root", "family", "evict", "cost", "status", "active", "input", "pending", "create", "compact", "sequence", "prompt", "sync", "invalidate", "message", "permission", "form", "title"]`.
   - `tabsEnabled: true`, `hasDraftApi: false`.
2. **Two TUI views on the same session (TUI-to-TUI only):** View 1 acquired the lease on Session A; View 2 received `owned_by_other_view` without bumping View 1's `ownerEpoch`. Enqueueing a wake produced **exactly 1 server submission and 1 provider request**, with Session B untouched. *(Does not test a live Desktop + TUI race; joint Desktop + TUI contention remains unverified here.)*
3. **View switch during gated async claim & unpoisoned storage:** Holding the server claim asynchronously while navigating View 1 from Session A to Session B via `ctx.ui.router.navigate` released View 1's lease on A, acquired a lease on B, and caused the in-flight claim on A to abort (`claim.aborted_lost_lease`) with **0 provider requests**. Because `ctx.storage` persists admission only **after** `ctx.session.synthetic` succeeds (with no async write between the final `stillLive()` check and host admission), navigating View 1 back to A delivered the marker cleanly with `storagePoisonedAfterAbortedClaim: false`.
4. **Expired lease takeover & durable generation floors (including after all leases expire):**
   - Stale generation rejected while active owner holds lease (`staleGenerationRejectedWhileActive: true`).
   - Expiring `view-expiry-a` allowed `view-expiry-b` to take over and bump `ownerEpoch` (`takeoverAfterExpiryOwned: true`, `takeoverBumpedOwnerEpoch: true`); `view-expiry-a` at its old generation was rejected (`stale_generation`).
   - After expiring `view-expiry-b` as well so **zero active leases existed**, delayed stale heartbeats from **both** `view-expiry-a`, `view-expiry-b`, and previously left `view1` were still rejected with `stale_generation` because the server retains per-`(sessionID, view)` generation floors independently of active leases.
5. **User prompt draft during wake (PTY human-input fixture; skipped under `--no-pty-input`):** Using PTY stdin solely to simulate a human typing `USER_UNSUBMITTED_DRAFT_999` (wake transport never sends keystrokes), the API wake fired while the draft was present (`tuiPluginCanDetectDraft: false`, `wakeFiredWhileDraftTyped: true`), and sending `\r` afterward submitted `USER_UNSUBMITTED_DRAFT_999` verbatim to the mock provider (`draftPreservedInPromptEditor: true`).
6. **Pending permission approval, interrupt, upstream v2.5.1 cache bug, and Stop fence across resync:**
   - With `permissions: [{ action: "shell", resource: "*", effect: "ask" }]`, triggering a `shell` tool call created a pending permission (`per_...`). The TUI reported `hasPendingPermissions: true`, `idle: false`, and deferred the wake (`0` provider requests while pending).
   - Calling `POST /api/session/<A>/interrupt` emitted `session.execution.interrupted` to the TUI, engaged the session-scoped Stop fence on both TUI and server, and settled `session.outcome === "interrupted"`.
   - **Observed upstream bug:** `GET /api/session/<A>/permission` returned `[]` (`serverPermsAfterInterrupt: 0`), yet the TUI's `ctx.data.session.permission.list(<A>)` still returned the old request (`tuiPermissionCacheStaleAfterInterrupt: true`).
   - **Observed workaround + Stop boundary:** Calling `ctx.data.session.permission.invalidate(id)` + `ctx.data.session.permission.sync(id)` across `sessionFamilyIDs` cleared the stale TUI permission cache (`permissionCacheClearedByResync: true`), **and did NOT drain the deferred wake** (`wokeAfterResyncWithoutHumanRestart: false`) because the session-scoped Stop fence remained active. Only an explicit human prompt (`POST /api/session/<A>/prompt`) cleared the Stop fence and allowed subsequent wakes to proceed (`wokeAfterExplicitHumanRestart: true`).
7. **Server restart & TUI reconnect + SQLite `ctx.storage` dedup:** Stopping and restarting `opencode serve` on the same port while View 1 stayed open caused View 1 to emit `tui.event.server.connected` and re-acquire its lease cleanly. Re-enqueueing an already-delivered marker (`M1`) after restart was deduplicated by SQLite-backed `ctx.storage` (`storageDedupSurvivedRestart: true`, `0` provider requests), while a fresh marker (`M5`) woke Session A cleanly. *(Note: this verifies SQLite `ctx.storage` persistence across same-store restart, not a changed external Agent Wake `service_id`.)*
8. **Unattended live server vs open TUI view:** After detaching all TUI views and letting the lease expire, enqueueing a wake through the plugin produced **0 turns** (`pluginWokeWithoutTuiView: false`). In contrast, calling `POST /api/session/<A>/synthetic` directly against the unattended server immediately started a turn with zero TUI attached (`directServerApiRunsWithoutTui: true`).

---

## Audit of `rwjblue/agent-pr-alerts#10` Lead

Audited commit [`82d4202f2ed2`](https://github.com/rwjblue/agent-pr-alerts/pull/10/commits/82d4202f2ed20a78bef5066be7e346c1772e28f5c4947d762efccadf417aa1da) (targeting OpenCode `2.4.5`) against `v2.5.1` (`d98c6c183c72`):

### What Holds Up Well

- Dual-entry plugin packaging (`.`, `./server`, `./tui`, `./rpc`) with runtime-provided `@opencode/plugin` / `@opentui/*` modules loads cleanly in `v2.5.1` with zero `node_modules`.
- Active-route binding via `ctx.ui.router.current()` + server-side view lease table is the right architectural mechanism because OpenCode has no server-side live-view registry.
- Using `ctx.session.synthetic` with `delivery: "queue"` and deterministic `msg_...` IDs plus SQLite `ctx.storage` dedup is sound and confirmed idempotent.
- Using `prompt.footer.status` slot + session-scoped `toast.show` gives clean passive notice.

### Gaps & Bugs Identified in the PR #10 Lead

1. **Incomplete blocker aggregation:** PR #10 checks `permission.list(sessionID)` and `form.list(sessionID, location)` only for the root `sessionID`. OpenCode's own session route (`packages/tui/src/routes/session/index.tsx:220-243`) aggregates permissions and forms across `ctx.data.session.family(sessionID)` (descendant subagents) **plus** `form.list("global", ctx.location)`. Missing those allows a wake while a subagent approval or global form is blocking the user.
2. **Vulnerable to the v2.5.1 interrupted-permission cache wedge:** Because PR #10 relies solely on `ctx.data.session.permission.list(id)` and does not invalidate/resync permissions on `session.execution.interrupted` (nor cross-check server-side `ctx.permission.list`), interrupting a pending permission permanently wedges auto-wake on that session until reconnect.
3. **No monotonic lease generation guard:** PR #10 keys leases by `{ view, until, checking }` without a monotonic generation counter, leaving a window for reordered `leave` calls or stale retries after rapid route switches / reconnects.
4. **Treats `ctx.session.synthetic` return as complete confirmation:** PR #10 does not distinguish inbox admission (`200 OK`) from primary turn start (`hook("context")` / `hook("http.request", kind === "primary")`), and does not guard against a staged `session.revert` (where `synthetic` returns `200 OK` without waking).
5. **No explicit handling of prompt drafts, session tabs, forks, or `opencode mini`:** PR #10 does not document the absence of a TUI prompt-draft API, does not state a policy for background `ctx.ui.tabs`, does not listen to `ctx.session.hook("fork")`, and does not note that `opencode mini` never loads TUI plugins.

---

## Lifecycle, Session Identity, Concurrency, and Failure Modes

### Session Identity Matrix

| Transition | Observed `ses_...` ID Behavior | Evidence | Adapter Requirement |
| --- | --- | --- | --- |
| TUI or `opencode serve` restart | Same `ses_...` ID preserved in SQLite (`XDG_DATA_HOME`) | **Observed** | Safe to key durable consumer registration and history exclusion by `(OpenCode SQLite store/profile, session.id)`. |
| `session.move` (`POST /api/session/:id/move`) | Same `ses_...` ID preserved; `session.location.directory` updated | **Documented only** (`packages/core/src/session/session.ts`) | Treat `Location` (`directory` / `workspaceID`) as **mutable routing metadata**, never immutable history identity. Validate routing on heartbeat and handle readers attached on a stale `Location` without treating a moved session as a different history. |
| `session.fork` (`POST /api/session/:id/fork`) | **New `ses_...` ID**, `parentID: null`, `fork: { sessionID: originalID, boundary }`, `hook("fork")` fires, **`session.metadata` copied verbatim** | **Observed** | **Never trust `session.metadata` alone as a consumer binding.** Key bindings by `session.id` in Agent Wake / `ctx.storage`; decide explicitly on `hook("fork")` whether forks start detached (recommended default) or inherit subscriptions. |
| Subagent / child session | Separate `ses_...` ID with non-null `parentID` | **Documented only** (`packages/schema/src/session.ts`) | Reject `session.parentID !== undefined` as wake targets; only root interactive sessions should own wakes, while still aggregating `family(id)` for permission/form blockers. |
| Archived session | `session.time.archived !== undefined` | **Documented only** | Reject archived sessions from lease acquisition and wake admission. |
| Closed-session `--session <missing>` | Silently creates a **new** session with caller's ID | **Observed** (`opencode run --session <missing>`) | Always verify `GET /api/session/:id` exists before attempting closed-session resume. |

### Failure Modes & Edge Cases

- **Two TUI views attached to the same session (vs Desktop + TUI):** Only one view holds the server-side lease (`views.get(sessionID)`) with a monotonic `ownerEpoch` that increments only on ownership acquisition/transfer (never when a standby view checks in). Per-`(sessionID, view)` generation floors are retained across lease expiry and `leave` so delayed stale heartbeats stay fenced even when no lease is active. Admission is persisted in `ctx.storage` only **after** `ctx.session.synthetic` succeeds (no async write between final `stillLive()` and host admission), preventing a lost lease from poisoning `already_admitted` without sending. **Scope caveat:** our probe proves TUI-to-TUI exclusivity on one `opencode serve` instance; simultaneous **OpenCode Desktop + Terminal UI** competition has **not** been race-tested here and remains unverified until joint Desktop + TUI testing runs.
- **Background session tabs (`ctx.ui.tabs`):** Enabled by default in `v2.5.1`. A session open in a background tab is in `ctx.ui.tabs.list()` but is **not** `ctx.ui.router.current()`. Recommended default: only the **displayed active route** (`router.current()`) qualifies for same-chat idle wake; background tabs should receive passive badge/toast notice until focused, unless the user explicitly opts into background-tab waking.
- **User actively typing a draft:** Because OpenCode v2.5.1 exposes no TUI prompt-draft API, the adapter cannot pause wakes on a dirty editor. Although `ctx.session.synthetic` preserves the text in the editor, running an automated turn mid-composition can still change workspace/conversation state under the user's feet. Mitigation: default passive (badge/toast) unless the user opts into draft-blind auto-wake per profile/mode, always use `delivery: "queue"` (never `"steer"`) with opaque static notice text (since OpenCode lowers `type: "synthetic"` to provider `role: "user"`), and file an upstream OpenCode feature request for `ctx.ui.prompt.hasDraft()`.
- **Pending permission or form (including subagents & global):** Always gate `idle` on `family(sessionID)` permissions, `family(sessionID)` forms, `"global"` location forms, `status === "idle"`, `pending.list(id).length === 0`, and `keymap.mode.current() === "base"`. On `session.execution.interrupted`, call `ctx.data.session.permission.invalidate(id)` + `sync(id)` across `family(id)` **and** verify `ctx.permission.list({ sessionID })` server-side before submitting `synthetic`—while keeping the **session-scoped Stop fence** active so permission resync alone never triggers an auto-wake.
- **User cancellation (`session.interrupt`):** OpenCode emits `session.execution.interrupted` and calls `SessionInbox.retireWakes(db, sessionID)` (`wake_on_restart = false` on queued inbox items—they remain parked rather than deleted). The adapter must enforce a session-scoped Stop fence across permission resyncs and standby takeovers, keeping new events passive until an explicit human user turn or operator resume clears Stop.
- **Staged revert:** `session.revert` is non-null. Server-side re-check MUST reject wake admission while `session.revert` is set so wakes are not swallowed into `200 OK` limbo without starting a turn.
- **Server restart / TUI reconnect:** TUI emits `server.connected`. Re-binding with a fresh monotonic generation prevents stale in-flight heartbeats from racing the new lease, and SQLite-backed `ctx.storage` (keyed by external Agent Wake delivery/event ID, never an in-memory sequence number) prevents duplicate synthetic messages across restarts.
- **`opencode mini`:** No TUI plugin host exists in `packages/tui/src/mini/`. Same-chat view-gated wake and passive TUI slots are **unsupported** in `opencode mini`; only server-side pull tools and `resume: false` / headless server wakes work there.

---

## Responsibility Boundary: Generic Agent Wake Service vs OpenCode TUI Adapter

| Responsibility | Generic Agent Wake Service | OpenCode TUI Adapter (`./server` + `./tui` + `./rpc`) |
| --- | --- | --- |
| Event storage, subscription routing, consumer registry, durable cursor/ack state | **Owns** | Never stores source-of-truth event queues; calls Agent Wake APIs to peek/claim/ack/nack. |
| Event/delivery ID generation for idempotency | **Owns** (globally unique `deliveryId` / `eventId`) | Derives deterministic OpenCode `msg_<hash(sessionID, deliveryId)>` and caches admission in SQLite `ctx.storage`. |
| Delivery policy (wake vs passive-only vs next-turn context, cooldown after interrupt, retry backoff, quiet hours) | **Owns** | Enforces policy decisions returned by Agent Wake; supplies harness signals (`viewOwned`, `idle`, `interrupted`, `tabState`). |
| Live displayed-session detection & multi-view lease arbitration | Does **not** know TUI internals | **Owns** via TUI `ctx.ui.router.current()` heartbeats + server plugin single-owner monotonic-generation lease table. |
| Harness blocker detection (busy turn, subagent permissions, global/family forms, staged revert, keymap mode) | Generic readiness state only | **Owns** OpenCode-specific checks + `v2.5.1` interrupt permission-cache resync workaround. |
| Wake admission & attribution | Supplies canonical wake payload/summary | **Owns** `ctx.session.synthetic({ id, text, description, metadata, delivery: "queue", resume })` and `aw_*` pull tools (`ctx.tool.transform`). |
| Host confirmation (`accepted` vs `started` vs `failed`) | Tracks delivery state machine | **Owns** correlating `messageID` through `session.inbox.delivered` + `hook("context")` + primary `hook("http.request")` / `session.execution.failed` and reporting confirmation back to Agent Wake. |
| Passive UI notice | Provides unread count & summaries | **Owns** `prompt.footer.status` slot and session-scoped `toast.show`. |
| Closed-session resume command / existence guard | Initiates resume when policy requests it | **Owns** verifying `GET /api/session/:id` exists before invoking `opencode --session <id>` or `opencode run --session <id>`. |

---

## Sanitized Traces & Teardown

- Both probes ran against isolated `/tmp/aw-oc-server-*` and `/tmp/aw-oc-tui-*` XDG profiles with a disposable local password (`probe-disposable-password`), a placeholder mock key (`mock-key-not-a-secret`), and synthetic prompt markers (`WAKE_MARKER_SERVER_A1`, `TUI_WAKE_TWO_VIEWS_M1`, etc.).
- No real user transcripts, repositories, or API credentials were accessed or recorded.
- Both probes tear down all spawned `opencode` server/TUI processes, close the local mock HTTP server, and recursively remove their `/tmp/aw-oc-*` profile directories in `finally` blocks.

### Local Verification Notes

Everything graded **Observed** in this report was executed live on Linux in this VM (`opencode v2.5.1` binary, `opencode serve`, interactive `opencode` TUI inside Python PTYs, and `opencode run --standalone`). Not exercised here: (1) native macOS terminal visual rendering of `prompt.footer.status` and toast layout, (2) manual human typing without the PTY fixture in Test 4, and (3) simultaneous live **OpenCode Desktop + Terminal UI** contention on the same session. Re-run locally via:

```bash
node experiments/opencode/probe-server.mjs
node experiments/opencode/probe-tui.mjs --no-pty-input
node experiments/opencode/probe-tui.mjs
```

---

## Paste-Ready Implementation Issue (OpenCode Terminal UI Adapter)

```markdown
### Title
Implement OpenCode v2 Terminal UI adapter plugin for Agent Wake

### Context
Based on AW-04 (`docs/clients/opencode.md`), OpenCode v2 (`>= 2.5.1`) supports pull tools, passive notice (preferred default fallback), merged next-turn injection (`delivery: "steer", resume: false`, with `role: "user"` provider-wire caveat), same-chat idle wake (`delivery: "queue", resume: true`), host-confirmed turn start, and exact closed-session resume via a dual-entry plugin (`./server`, `./tui`, `./rpc`).

### Scope
Build the OpenCode v2 adapter package (`@agent-wake/opencode` or equivalent) targeting the full OpenCode v2 TUI (explicitly excluding OpenCode v1, desktop `./gui-experimental`, and `opencode mini`):

1. **Dual-entry plugin (`./server`, `./tui`, `./rpc`):**
   - TUI entry binds `ctx.ui.router.current()` (active displayed session only by default; expose optional config for background `ctx.ui.tabs`), renders unread/status badge in `prompt.footer.status`, and emits session-scoped `ctx.ui.toast.show` notices.
   - Server entry enforces a single-owner view lease table keyed by `sessionID` with separate monotonic `ownerEpoch` (bumped only on ownership transfer, never on standby check-in) and retained per-`(sessionID, view)` generation floors across expiry and `leave`, rejecting non-root (`parentID`), archived, wrong-location, and stale-generation calls.
2. **Accurate blocker gating, Stop fence, & v2.5.1 workaround:**
   - Gate TUI `idle` on `status === "idle"`, `pending.list(id).length === 0`, `keymap.mode.current() === "base"`, permissions across `ctx.data.session.family(id)`, and forms across `family(id)` plus `"global"`.
   - Enforce a session-scoped Stop fence on `session.execution.interrupted` (cleared only by an explicit human user turn or operator resume). On interrupt, invalidate and resync `ctx.data.session.permission` across `family(id)` (working around upstream v2.5.1 not emitting `permission.replied` on fiber interrupt) **without** clearing Stop, and cross-check server-side `ctx.permission.list` + `!session.revert` immediately before admission.
3. **Attributed delivery, idempotency, and confirmation:**
   - Admit wakes via `ctx.session.synthetic({ id, text, description, metadata, delivery: "queue", resume: true })` using opaque static notice text (since OpenCode lowers `type: "synthetic"` to provider `role: "user"`) and deterministic `msg_<hash(sessionID, agentWakeDeliveryId)>` IDs. Persist admission in SQLite `ctx.storage` only **after** `ctx.session.synthetic` succeeds (no async write between the final lease check and submission).
   - Prefer passive badge over blanket `resume: false`; never use `delivery: "queue", resume: false` as single-turn next-turn context (it triggers a second primary provider turn).
   - Correlate `session.inbox.enqueued` / `session.inbox.delivered` / `hook("context")` / `hook("http.request", kind === "primary")` / `session.execution.failed` to report `accepted`, `started`, and `failed` states back to Agent Wake (never auto-ACK from hooks).
4. **Pull tools & identity safety:**
   - Register Agent Wake pull/list/ack tools via `ctx.tool.transform` using Effect `Schema`.
   - Key consumer bindings and history exclusion by `(SQLite store/profile, session.id)`—treat `Location` (`session.location.directory`) as mutable routing metadata and never trust `session.metadata` alone because `session.fork` copies `metadata` verbatim; handle `ctx.session.hook("fork")` cleanly (default: forks start unbound).
   - Provide a closed-session resume helper that verifies `GET /api/session/:id` exists before invoking `opencode --session <id>` or `opencode run --session <id>`.
5. **Automated tests:**
   - Reuse the local mock-provider + PTY test harness pattern from `experiments/opencode/` in CI (`--no-pty-input` for strict zero-PTY-input CI) to cover two-view ownership, mid-claim view switch without storage poisoning, expired/stale generation floors after all leases expire, pending permissions + interrupt resync preserving Stop, `queue` vs `steer` `resume: false`, staged revert deferral, fork isolation, and server reconnect; add a separate joint Desktop + TUI contention test before claiming cross-surface single-wake guarantees.
```

---

## Upstream OpenCode Feature Requests & Bug Reports

Two focused upstream requests to `anomalyco/opencode` would close the remaining safety gaps discovered in this investigation:

1. **Feature request — Expose prompt editor dirty/draft state on `@opencode/plugin/tui/context`:**
   - **Problem:** TUI plugins have no way to tell whether the user currently has unsubmitted text in the prompt input (`packages/tui/src/component/prompt/draft-stash.ts` is internal). Although `ctx.session.synthetic` preserves the draft text, starting an automated turn while the user is actively composing can still mutate workspace state mid-thought.
   - **Proposed API:** Read-only reactive accessor on `ctx.ui` (e.g., `ctx.ui.prompt.hasDraft(sessionID?: string): boolean` or `ctx.ui.prompt.dirty(): boolean`)—no need to expose draft text content, only a boolean dirty/non-empty signal.
2. **Bug report — `Permission.assert` drops pending permissions on session interrupt without publishing `permission.replied`:**
   - **Location:** `packages/core/src/permission.ts:370-374` (`v2.5.1`, commit `d98c6c183c72`).
   - **Repro:** Trigger a tool call gated by `effect: "ask"`, then call `POST /api/session/:id/interrupt`. `Effect.ensuring` deletes the entry from the server's `pending` map without emitting `permission.replied` (or a cancellation event), leaving `ctx.data.session.permission.list(id)` in connected TUI clients permanently stale until reconnect or manual `permission.invalidate` + `sync`.
   - **Expected:** Emit `permission.replied` (`reply: "reject"`) or a dedicated `permission.cancelled` bus event when fiber interruption removes an unresolved permission request.
