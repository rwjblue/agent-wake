# OpenCode Desktop App — External Wake Feasibility (`AW-21`)

Research report for [issue #16](https://github.com/rwjblue/agent-wake/issues/16) (part of [research epic #2](https://github.com/rwjblue/agent-wake/issues/2) and [roadmap #1](https://github.com/rwjblue/agent-wake/issues/1)).

## Verdict Summary

**Yes — OpenCode Desktop can be woken locally by external events in the same session, and can resume a closed session cleanly, with two major architectural caveats:**

1. **Raw server-side wake works out of the box** against Desktop's local background service (`opencode-cli serve --service`, discovered via `$XDG_STATE_HOME/opencode/service.json`) using `POST /api/session/:sessionID/synthetic` (`resume: true` for immediate wake). Desktop updates live over SSE, preserves unsent composer drafts, respects pending permissions and Stop, survives Desktop exit by default (`keepServiceRunning = true`), and reopens the exact session with zero confirmation dialog via `opencode://session/<sessionID>`. For non-waking arrival, prefer a **passive badge / notification** over a blanket `resume: false` inbox pre-park (Section 4.3).
2. **Focus, draft, and open-window gating require a Desktop GUI plugin — and the Desktop GUI plugin layer is mid-rewrite upstream.** The OpenCode server has no active-viewer registry and cannot see Desktop's client-local composer drafts (`drafts.sqlite`). On shipped stable **`v2.5.1` (Electron)**, a local `./gui-experimental` CommonJS plugin loads cleanly in stock packaged Desktop (`main` + SolidJS renderer `setup`) and provides full window/tab/draft/permission/interrupt visibility for lease-gated wakes. However, upstream `dev` (`aca7662f`) has **rewritten Desktop from Electron to Rust/Rune** and replaced Electron `.cjs` GUI plugins with a new `plugin.toml` Psychoscript format (explicitly returning `404` for `.cjs`).

An OpenCode Desktop adapter for Agent Wake is **feasible locally today** via the stable server HTTP/SSE API + `opencode://session/<id>`, with an optional thin GUI presence plugin split by host generation (`v2.5.1` Electron CJS now, Rune Psychoscript once Rune ships stable).

---

## 1. Environment, Versions, and Primary Sources

### Tested client & runtime

| Item | Value |
| --- | --- |
| Investigation date | 2026-12-15 |
| Host OS / arch | Linux `6.12.115+` x86_64, Node `v22.24.0`, live X11 (`Xtigervnc` on `DISPLAY=:1`) |
| Shipped stable Desktop | **OpenCode Desktop `v2.5.1`** (`channel: "prod"`, `packaged: true`), Electron-based (`opencode-desktop-linux-amd64.deb`, bundled `opencode-cli v2.5.1`) |
| Shipped stable CLI/server | **`opencode v2.5.1`** (`opencode-linux-x64.tar.gz`) |
| Download verification | `https://opencode.ai/download` -> `https://opencode.ai/update/api/latest/desktop/opencode/opencode-desktop-linux-x86_64.AppImage` (`302` -> `2.5.1`) |
| Upstream stable commit | [`anomalyco/opencode@d98c6c183c72d0f9aa66108721b2a27c04936df2`](https://github.com/anomalyco/opencode/commit/d98c6c183c72d0f9aa66108721b2a27c04936df2) (tag `v2.5.1`, 2026-12-09) |
| Upstream `dev` commit inspected | [`anomalyco/opencode@aca7662f2013f0d5b35903e92aa25a2e4b261577`](https://github.com/anomalyco/opencode/commit/aca7662f2013f0d5b35903e92aa25a2e4b261577) (Rune rewrite, 2026-12-15; dev builds published as `OpenCode-Rune-0.0.0-dev-*`) |
| Prior lead inspected (TUI-only) | [`rwjblue/agent-pr-alerts#10`](https://github.com/rwjblue/agent-pr-alerts/pull/10) (`82d4202f2ed20a78bef5066be7e346c1772e28f5c4947d762efccadf417aa1da`) — targets OpenCode `2.4.5` **TUI** (`@opencode/plugin/tui`), explicitly states *"Desktop and remote servers are not supported"*. Used only as a lead, never as proof of Desktop behavior. |

### Primary source files cited

**Shipped stable `v2.5.1` (`d98c6c183c72d0f9aa66108721b2a27c04936df2`):**
- Desktop lifecycle & window close: [`packages/desktop/src/main/lifecycle/machine.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/desktop/src/main/lifecycle/machine.ts), [`packages/desktop/src/main/lifecycle/index.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/desktop/src/main/lifecycle/index.ts)
- Background service & `keepServiceRunning`: [`packages/desktop/src/main/sidecar/background-service.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/desktop/src/main/sidecar/background-service.ts), [`packages/desktop/src/main/sidecar/keep-running.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/desktop/src/main/sidecar/keep-running.ts)
- Desktop GUI plugin host (Electron main & renderer): [`packages/desktop/src/main/plugin/host.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/desktop/src/main/plugin/host.ts), [`packages/plugin/src/gui/host-apis.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/plugin/src/gui/host-apis.ts), [`packages/plugin/src/gui/context.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/plugin/src/gui/context.ts)
- Deep links (`opencode://session/<id>`): [`packages/app/src/shell/deep-links/machine.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/app/src/shell/deep-links/machine.ts)
- Server session, synthetic, inbox, permission, interrupt, and plugin APIs: [`packages/protocol/src/groups/session.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/protocol/src/groups/session.ts), [`packages/protocol/src/groups/permission.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/protocol/src/groups/permission.ts), [`packages/protocol/src/groups/plugin.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/protocol/src/groups/plugin.ts), [`packages/core/src/session/synthetic.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/session/synthetic.ts), [`packages/core/src/plugin/module.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/core/src/plugin/module.ts), [`packages/plugin/src/host.ts`](https://github.com/anomalyco/opencode/blob/d98c6c183c72d0f9aa66108721b2a27c04936df2/packages/plugin/src/host.ts)
- Official docs: [`opencode.ai/docs/build/plugins`](https://opencode.ai/docs/build/plugins), [`/plugins/gui`](https://opencode.ai/docs/build/plugins/gui), [`/plugins/server`](https://opencode.ai/docs/build/plugins/server), [`/plugins/rpc`](https://opencode.ai/docs/build/plugins/rpc)

**Upcoming `dev` Rune rewrite (`aca7662f2013f0d5b35903e92aa25a2e4b261577`):**
- Rust/Rune Desktop app & plugin host: [`packages/desktop/apps/desktop/src/plugin_host/runtime/sidecar/fetch.rs`](https://github.com/anomalyco/opencode/blob/aca7662f2013f0d5b35903e92aa25a2e4b261577/packages/desktop/apps/desktop/src/plugin_host/runtime/sidecar/fetch.rs), [`packages/server/src/handlers/plugin.ts`](https://github.com/anomalyco/opencode/blob/aca7662f2013f0d5b35903e92aa25a2e4b261577/packages/server/src/handlers/plugin.ts), [`crates/opencode-plugin-spec/docs/api.md`](https://github.com/anomalyco/opencode/blob/aca7662f2013f0d5b35903e92aa25a2e4b261577/crates/opencode-plugin-spec/docs/api.md), [`packages/desktop/apps/desktop/src/workspace/system/deep_links/session.rs`](https://github.com/anomalyco/opencode/blob/aca7662f2013f0d5b35903e92aa25a2e4b261577/packages/desktop/apps/desktop/src/workspace/system/deep_links/session.rs), [`packages/desktop/apps/desktop/src/workspace/windows/close.rs`](https://github.com/anomalyco/opencode/blob/aca7662f2013f0d5b35903e92aa25a2e4b261577/packages/desktop/apps/desktop/src/workspace/windows/close.rs)

---

## 2. Desktop Architecture & Relationship to the OpenCode Server

### Challenging an assumption in the issue: OpenCode Desktop is no longer Tauri

Issue #16 references Tauri as a possible desktop host. Source inspection shows OpenCode Desktop has moved through two post-Tauri generations:

| Generation | Status (Dec 2026) | Shell / UI | Local Server | GUI Plugin Format |
| --- | --- | --- | --- | --- |
| **v2.5.1 (Electron)** | **Shipped stable** on `opencode.ai/download` | Electron (`packages/desktop`) + SolidJS (`packages/app`) | Stages bundled `opencode-cli` and spawns/adopts `opencode-cli serve --service` via `service.json` | `./gui-experimental` prebuilt CommonJS bundle (`main` in Electron main + default `setup` in every renderer window) |
| **`dev` (Rune)** | **Unreleased `dev` branch** (`aca7662f`) | Native Rust app on Rune (`packages/desktop/apps/desktop`) | Local sidecar `opencode serve --service` | `plugin.toml` + Psychoscript JS directory; **returns `404` for legacy `.cjs`** |

### Shared background server (`service.json`) and window/app lifecycle

1. **Discovery & auth:** On startup, OpenCode Desktop `v2.5.1` checks `$XDG_STATE_HOME/opencode/service.json` (default `~/.local/state/opencode/service.json` on Linux, macOS/Windows platform state dirs) containing `{ id, version, url, pid, password }`. If a matching local service is alive, Desktop adopts it; otherwise it spawns its bundled `opencode-cli serve --service`, which tries `http://127.0.0.1:49374` first (falling back to an ephemeral loopback port) and requires HTTP Basic auth (`opencode:<password>`).
2. **Window close & app quit:**
   - `getKeepServiceRunning()` defaults to `true` (`packages/desktop/src/main/sidecar/keep-running.ts`).
   - **Observed on Linux (`D7`):** Closing the last window on a fresh profile triggers a one-time `"Keep running in the background?"` notice dialog (`createBackgroundNotice`) that holds quit (`heldByFirstQuitBackgroundNotice: true`). Once Electron exits, **`opencode-cli serve --service` stays alive and serves HTTP/SSE normally** (`backgroundServiceSurvivedDesktopExit: true`, `backgroundServiceHttpOkAfterDesktopExit: true`).
   - **Source-verified macOS vs Linux/Windows difference (`lifecycle/machine.ts`):** `quitsWhenAllWindowsClosed` is `platform !== "darwin"`. On macOS, closing the last window leaves Electron running with zero windows (Dock icon stays active); on Linux/Windows, closing the last window quits Electron (after the one-time notice), while the background service still outlives it unless the user disabled `keepServiceRunning`.
3. **Shared server with OpenCode CLI / TUI — NOT independent silos:**
   - **Observed (`D8`):** Running `opencode session list` inside the workspace directory while Desktop was open used the **exact same `service.json` PID** (`sameServicePid: true`) and listed both Desktop sessions (`cliSawDesktopSessions: true`).
   - **Consequence for Agent Wake:** OpenCode Desktop and OpenCode TUI are **different client surfaces** (TUI loads `@opencode/plugin/tui`; Desktop loads `./gui-experimental` and ignores TUI plugins), **yet they share one session store and one live server process**. An adapter that only tracks Desktop windows without coordinating with TUI (or vice versa) can race on a session viewed in the other surface.
4. **Remote servers attached in Desktop:**
   - **Source-verified (`packages/desktop/src/main/plugin/host.ts`, `fetch.rs` on `dev`):** Desktop only fetches and runs `./gui-experimental` plugins from its own local `"sidecar"` server (`sameMachine: true`), never from remote servers a user connects to.

### Per-Location (`directory`) server plugin scoping

- **Observed (`T9`):** OpenCode `v2.5.1` instantiates server plugins **once per active Location (`directory`)**, not once per server process. Calling `wake_probe_pull` from a session in `workspaceDir` incremented `pullReads` to `1` in `workspaceDir`'s plugin instance while `POST /api/rpc/wake-probe/state` against the server's default Location (`homeDir`) still read `0`.
- **Consequence:** A Desktop GUI plugin calling `ctx.client.rpc(...)` targets the server's default Location unless a `directory` is explicitly routed. Storing cross-workspace view leases in an in-memory map inside a per-Location OpenCode server plugin is brittle; **leases belong in the generic Agent Wake daemon** (or a single canonical Location).

---

## 3. Hook & Lifecycle Visibility Matrix

| Signal | Visible to Server (`opencode-cli serve`)? | Visible to Desktop GUI Plugin (`v2.5.1` `./gui-experimental`)? | Visible in Rune `dev` (`aca7662f`)? | Primary API / Source | Status |
| --- | --- | --- | --- | --- | --- |
| Open Desktop windows & open/close events | **No** | **Yes** (`main`) | **Yes** (`Windows`) | `ctx.windows.{list,focused,get,on("open"\|"close")}` | **Observed (`D1`, `D6`, `D7`)** |
| Focused Desktop window | **No** | **Yes** (`main`) | **Yes** (`Windows`) | `ctx.windows.focused()` | **Observed (`D1`, `D5`)** |
| Foreground / routed session per window | **No** (`POST /api/session/:id/view` only marks an idle transition viewed) | **Yes** (renderer) | **Yes** (`Sessions.Routed()`) | `ctx.sessions.current()` | **Observed (`D2`, `D6`, `D7`)** |
| Open tab strip | **No** | **Yes** (renderer) | **Yes** (`Tabs`) | `ctx.tabs.{list,open,focus,move,close}` | **Observed (`D2`)** |
| Unsent composer draft text & focus | **No** (stored client-side in `drafts.sqlite`, invisible to `/api/session/:id/inbox`) | **Yes** (renderer) | **Yes** (`Composer.{Text,Focused,Composing}`) | `ctx.screen.current()?.composer.{text,focused,setText}` | **Observed (`D3`)** |
| Session running / idle status | **Yes** | **Yes** (renderer) | **Yes** | `GET /api/session/active`, SSE `session.execution.*`, `sidecar.data.session.status(id)` | **Observed (`T1`, `D2`, `D4`)** |
| Pending permission / approval | **Yes** | **Yes** (renderer) | **Yes** | `GET /api/session/:id/permission`, `sidecar.data.session.permission.list(id)` | **Observed (`T4`, `D4`)** |
| Pending interactive form / question | **Yes** | **Yes** (renderer) | **Yes** | `GET /api/session/:id/form`, `sidecar.data.session.form.list(id)` | **Source-verified** |
| Queued / pending inbox items | **Yes** | **Yes** (renderer) | **Yes** | `GET /api/session/:id/inbox`, `sidecar.data.session.pending.list(id)` | **Observed (`T2`, `T4`, `T5`)** |
| User Stop / interrupt | **Yes** | **Yes** (renderer) | **Yes** | SSE `session.execution.interrupted` (`reason: "user"`) | **Observed (`T5`, `D4`)** |
| Staged revert (blocks auto-resume) | **Yes** | **Yes** | **Yes** | `Session.Info.revert`, `packages/core/src/session/synthetic.ts` | **Source-verified** |
| Session fork (new session ID) | **Yes** | **Yes** | **Yes** | `POST /api/session/:id/fork` returns new `ses_...` | **Observed (`T7`)** |

---

## 4. Capability Ratings (Reported Separately)

Every capability is rated independently using **Observed** (verified experimentally in this investigation), **Documented / source-verified**, **Unsupported**, or **Unknown**.

### 4.1 Pull (agent reads pending events on demand)
- **Rating:** **Observed (Supported)**
- **Mechanism:** Register a tool via a server plugin (`ctx.tool.transform` -> `editor.add({ name, input, options: { codemode: false }, execute })`) or an MCP server in `opencode.json`.
- **Evidence (`T9`):** Model invoked `wake_probe_pull` inside a normal turn; OpenCode executed the handler with `tool.sessionID` and returned `{ sessionID, pullReads: 1 }` (`toolStatus: "completed"`).
- **Caveat:** Remember per-Location plugin instantiation (`serverPluginIsPerLocationInstance: true`); the tool handler should read from the external Agent Wake daemon rather than plugin-local memory.

### 4.2 Passive notification (inform user without starting an LLM turn)
- **Rating:** **Observed for in-app toast; Documented / source-verified (partial) for OS notification banner**
- **Mechanism:**
  - **In-app toast:** `ctx.toast.show({ title, description, duration })` in `./gui-experimental` renderer — **Observed (`D5`, `shown: true`)**.
  - **OS notification with click-to-session:** `ctx.attention.notify({ title, message, session: { server, id }, id, sound })` in `./gui-experimental` renderer — cross-window deduplicated by `id`, suppresses banners when any Desktop window is focused, and focuses the app + opens `session` on click (`packages/app/src/shell/attention`).
- **Evidence & gap (`D5`):** Calling `ctx.attention.notify` while Desktop was focused returned `{ notification: false, sound: false }` as designed. In our Linux Xtigervnc VM without a D-Bus notification daemon (`Failed to connect to the bus`) and with a single X11 window refusing `w.blur()`, an unfocused OS banner click-to-focus could **not** be exercised end-to-end. Marked **unknown for real OS banner click-to-focus** pending local macOS/Windows/Linux-desktop verification (Section 10).
- **When Desktop is closed:** `ctx.attention.notify` is unavailable because no Electron process is running; Agent Wake core (or an OS-level notifier) must emit passive notifications when zero Desktop windows exist, with a click action invoking `opencode://session/<sessionID>`.

### 4.3 Next-turn context (attach event without starting a turn)
- **Rating:** **Observed (Mechanism verified with caveats — prefer passive badge over blanket `resume: false`)**
- **Recommended default for non-waking arrival:** Prefer a **passive badge / notification** (in-app toast/status badge or OS notification) plus pull-on-demand rather than a blanket `resume: false` recommendation. Pre-parking messages in OpenCode's host inbox sends them to the model at **`role: "user"`** on the next turn before the user reviews them, behaves differently under `queue` vs `steer`, and interacts with Stop/permission-reject inbox parking (`T4`, `T5`).
- **Observed `resume: false` behavior (`T2`, re-verified counting primary provider requests, same-request markers, provider wire role, and clean idle boundary):**
  - **`delivery: "steer", resume: false`:** Stayed idle (`stayedIdleNoLlmCall: true`, `inboxCountWhileDeferred: 1`). When the user sent a follow-up prompt, OpenCode issued **1** primary provider request (`totalProviderRequestsAfterFollowUp: 1`, `primaryProviderRequests: 1`) containing **both** the deferred synthetic marker and the user prompt (`bothMarkersInSameRequest: true`), sent the synthetic message at provider wire role **`role: "user"`**, and settled cleanly (`idleBoundariesAdded: 1`, `cleanIdleBoundaryAfterSettle: true`, empty inbox, inactive session, trailing `type: "idle", outcome: "succeeded"`).
  - **`delivery: "queue", resume: false`:** Stayed idle (`inboxCountWhileDeferred: 1`), **but** when the user sent a follow-up prompt, OpenCode issued **2** primary provider requests (`totalProviderRequestsAfterFollowUp: 2`, `primaryProviderRequests: 2`): the first saw only the user prompt (`bothMarkersInFirstPrimaryRequest: false`), and the second immediately ran the deferred synthetic (`role: "user"`) before emitting one trailing idle boundary (`idleBoundariesAdded: 1`, `cleanIdleBoundaryAfterSettle: true`). Do **not** use `queue + resume: false` expecting a single turn.
  - **Experimental `PUT /api/experimental/session/:id/instructions/entries/:key`:** Returned `204` and appeared in the first subsequent primary provider request (`injectedIntoFirstUserTurn: true`), but remains an `experimental` server route without compatibility guarantees.

### 4.4 Same-chat idle wake (start a turn in an existing Desktop session)
- **Rating:** **Observed (Supported on `v2.5.1`; GUI lease-gating requires a version-specific plugin)**
- **Mechanism:** `POST /api/session/:sessionID/synthetic` (or server plugin `ctx.session.synthetic(...)`) with `{ id, text, description, metadata, delivery: "queue", resume: true }`.
- **Attribution vs. provider wire role (critical distinction):**
  - **OpenCode transcript / UI attribution:** Stored with `type: "synthetic"` and short UI label `description` (`transcriptHasSyntheticType: true`, `syntheticDescription: "Agent Wake synthetic event"` in `T1`), distinguishing it visually in the transcript from a typed human message.
  - **LLM provider wire role:** Observed directly in the OpenAI-compatible `/chat/completions` payload as **`role: "user"`** (`providerWireRoleForSynthetic: "user"` in `T1`, `syntheticProviderWireRole: "user"` in `T2`). The model does **not** receive synthetic entries as a separate non-user/system trust role.
  - **Security consequence:** Keep synthetic wake notices **opaque and static** (fixed notification phrasing + opaque reference IDs only; never interpolate raw external PR bodies, comments, or untrusted text directly into the synthetic prompt) regardless of the `"synthetic"` transcript type.
- **Observed live Desktop behavior (`T1`, `D2`, `D3`, `D4`, `D6`):**
  - **Targeted delivery:** Waking Session A started an LLM turn with Session A's full prior history (`llmSawPriorHistoryA: true`, `llmSawMarker: true`) while leaving sibling Session B in the same workspace completely untouched (`sessionBUntouched: true`).
  - **Live UI update:** Even while Desktop was focused on Session B, an ungated server wake to Session A updated Session A's live SolidJS store over SSE (`desktopLiveStoreUpdatedSessionAWhileOnB: true`) without stealing focus from B (`desktopRemainedOnBDuringUngatedWakeA: true`).
  - **Lease-gated wake (`D2`, `D3`, `D6`):** With `./gui-experimental` heartbeating routed session + draft + idle state, a gated wake targeting Session A was **suppressed while B was focused** (`no_active_view_lease`), **suppressed while A had unsent composer text** (`composer_has_draft`), and **delivered once A was focused with an empty draft** (`admitted_under_lease`). With two Desktop windows open on A (`D6`), one window held the lease and two concurrent gated RPC calls sharing the same `id` produced **1** LLM call (`llmCallsMade: 1`) via server-side `id` idempotency; note that `D6` does **not** prove joint Desktop + TUI single-wake exclusion (Section 6).
  - **Draft safety even if ungated (`D3`):** An ungated server synthetic wake arriving while `"Unsent user draft in Desktop composer"` was in A's composer **did not overwrite or clear the user's draft** (`draftPreservedAfterUngatedServerWake: true`).
  - **Pending permission safety (`T4`, `D4`):** A synthetic wake arriving while a `shell` permission was pending **never bypassed the permission** (`bypassedPermission: false`), queued cleanly in `/api/session/:id/inbox`, drained automatically when the user replied `decision: "once"` (`drainedAfterAllowOnce: true`), and **stayed parked without auto-starting** when the user replied `decision: "reject"` (`drainedAfterReject: false`, `inboxRemainingAfterReject: 1`).
  - **Stop / interrupt safety (`T5`, `D4`):** Calling `POST /api/session/:id/interrupt` emitted `session.execution.interrupted` (`reason: "user"`) to both SSE and Desktop's renderer and **did not auto-start** a queued synthetic message (`queuedBeforeStopAutoStartedAfterStop: false`, `queuedBeforeStopStillInInbox: true`).
- **Caveat / negative result:** `./gui-experimental` in `v2.5.1` is explicitly experimental and **already broken on `dev` (`aca7662f`)** (Section 7).

### 4.5 Exact closed-session resume (wake after window close, app quit, or server restart)
- **Rating:** **Observed (Supported)**
- **Two distinct layers verified:**
  1. **Headless resume while Desktop is closed (`D7`) or after full server restart (`T6`):**
     - With default `keepServiceRunning = true`, closing Desktop leaves `opencode-cli serve --service` running; `POST /api/session/:id/synthetic` returns `200` and executes a turn against the exact saved session (`D7`).
     - After stopping `opencode serve --service` completely and launching a brand-new server PID (`samePid: false`), `POST /api/session/:id/synthetic` still resumed the exact `sessionID` from SQLite with full pre-restart history (`llmSawPreRestartHistory: true`, `llmSawPostRestartMarker: true`, `totalSessionsCount: 2` — no duplicate session created; `T6`).
  2. **Reopening the exact session in Desktop UI (`D7`):**
     - Launching Desktop with `opencode://session/<sessionID>` adopted the **exact same `service.json` PID** (`relaunchedAdoptedSameServicePid: true`), routed directly to Session A **without any confirmation dialog** (`deepLinkRoutedToSessionA: true`, matching `packages/app/src/shell/deep-links/machine.ts` where `session` deep links skip confirmation unlike `open-project` / `new-session`), and rendered the assistant reply written while Desktop was closed (`relaunchedUiSawClosedWakeTranscript: true`, `relaunchedLastAssistantText: "MOCK_ACK:MARKER:D7_WHILE_CLOSED"`).
- **Negative edge cases:**
  - If the user explicitly disabled `keepServiceRunning = false` and quit Desktop, no `service.json` server is listening until Desktop or `opencode serve --service` is started.
  - If the session has a staged revert (`session.revert`), `synthetic({ resume: true })` queues the item in inbox without starting execution (`packages/core/src/session/synthetic.ts`, source-verified).

### 4.6 Confirmation (ask user before taking an action / waking)
- **Rating:** **Documented / source-verified (not interactively clicked in automated probe)**
- **Mechanism:**
  - **Desktop UI modal (`v2.5.1`):** `ctx.dialogs.confirm(...)` in `./gui-experimental` (`packages/plugin/src/gui/host-apis.ts`), and `Dialog.Confirm` in Rune `dev` (`crates/opencode-plugin-spec/docs/api.md`).
  - **Server-backed form/permission prompts:** `POST /api/session/:id/permission` (`packages/protocol/src/groups/permission.ts`) and `POST /api/session/:id/form` (`packages/protocol/src/groups/session.ts`).
- **Gap:** Interactive human confirmation click flow was not driven in the automated probe (listed in Section 10 local verification).

---

## 5. Local-Only Feasibility

**100% local-only operation is verified (`T1`–`T9`, `D1`–`D8`):**
- **Transport:** Loopback HTTP + SSE to `url` in `$XDG_STATE_HOME/opencode/service.json` (`127.0.0.1:<port>`, Basic auth with the per-service random `password` stored locally in `service.json`).
- **Plugin installation:** Local directory path in `$XDG_CONFIG_HOME/opencode/opencode.json` (`plugins: ["/abs/path/to/plugin"]`). Note a real local-packaging detail discovered during probing: in `v2.5.1` (`packages/plugin/src/host.ts`), a local directory **without** `"exports"` in `package.json` resolves conventional root filenames (`server.ts`, `rpc.ts`, `gui-experimental.cjs`), whereas a local directory declaring `"exports"` requires self-referential package resolution that fails unless installed under `node_modules`.
- **Zero cloud relay, zero webhooks, zero extra provider credentials.**
- **Remote-server boundary:** If a user connects OpenCode Desktop to a remote OpenCode server, Desktop will **not** run `./gui-experimental` for that remote server (`sameMachine` sidecar only), though direct HTTP `POST /api/session/:id/synthetic` against that server still works if reachable.

---

## 6. Target Identity, Session Lifecycle, and Concurrency Guarantees

### Target identity vs. mutable routing metadata
Separate **immutable history identity** from **ephemeral service transport** and **mutable routing metadata**:

```text
Immutable history identity:  (opencode_data_dir / sqlite_store, session_id: "ses_...")
Ephemeral service transport: service.json { pid, id, url, password }   (changes across restarts)
Mutable routing metadata:    location_directory                        (can move; scopes plugins)
```

- **`session_id` (`ses_...`) + OpenCode data store** is the immutable history identity: it survives Desktop restarts, full server restarts (`T6`), and is shared between Desktop and `opencode` CLI (`D8`).
- **`service.json.id` is NOT stable across restarts (`T6`):** Observed empirically changing on server restart (`sameServiceIdAcrossRestart: false`, new UUID + new PID). Never derive an exclusion lock, binding key, or persistent target identity from `service.json.id` or `pid`.
- **`location_directory` is routing metadata, NOT immutable history identity:** A session can move across directories via `POST /api/session/:id/move`, and server plugins are instantiated per-Location (`T9`). Keep `location_directory` as mutable routing metadata only; address sessions via `session_id` and store identity.
- **Fork rule (`T7`):** `POST /api/session/:id/fork` creates a **new, distinct `ses_...` ID** (`distinctID: true`). Agent Wake bindings must stay pinned to the original `session_id` and must **never** auto-follow forks unless the user explicitly re-subscribes from the forked session.

### Duplicate-delivery & concurrency protection (and probe scope limits)
1. **Durable server-side idempotency (`T3`):** Passing a deterministic `SessionMessage.ID` (`msg_...`, derived from the Agent Wake event + binding ID) to `POST /api/session/:id/synthetic` guarantees at-most-once enqueueing across both `SessionInboxTable` and `SessionMessageTable`:
   - Re-sending the same `id` to the same session returns `200` with the original item and triggers **zero** duplicate LLM calls (`duplicateLlmCallTriggered: false`).
   - Reusing the same `id` on another session returns `409 Conflict` (`crossSessionReuseStatus: 409`).
2. **Separate view-lease evidence vs. unproven joint Desktop + TUI race (`T8`, `D6`, `D8`):**
   - **What was observed:** `T8` exercised single-server RPC lease claim, second competing claim rejection (`owned: false`), and mid-flight cancellation when the owner leaves (`lease_changed_during_delivery`). `D6` opened two live Electron Desktop windows on Session A, verified a single lease owner in `wake-probe`, and fired two concurrent gated RPC delivery calls with the same `id`, producing **1** LLM call (`llmCallsMade: 1`) via server-side `id` idempotency. `D8` verified via `opencode session list` that CLI and Desktop read the same `service.json` PID and session database (`sameServicePid: true`, `cliSawDesktopSessions: true`).
   - **What was NOT proven (do NOT treat as a joint single-wake proof):** Neither `probe-desktop.mjs` nor `probe-server.mjs` attached a live interactive OpenCode TUI to Desktop's `service.json` server and raced both surfaces concurrently (`jointDesktopTuiRaceExercised: false`, `liveTuiAttachedAndRaced: false`). Also untested here: delayed heartbeat after both views leave, cancellation during durable admission write, Stop surviving resync, and cross-Location readers. Full cross-surface single-wake exclusion must be verified in Agent Wake's joint lease harness (AW-10) before enabling simultaneous Desktop + TUI auto-wake.
3. **Post-Stop & post-reject cooldown (`T4`, `T5`):**
   - Because rejecting a permission or pressing Stop emits `session.execution.interrupted` (`reason: "user"`) and leaves queued inbox items parked, the adapter should treat `"user"` interrupts as a brief human-takeover cooldown (or hold auto-wake until the user's next turn) rather than immediately re-waking the session.

---

## 7. Responsibilities: Generic Agent Wake Core vs OpenCode Desktop Adapter

| Responsibility | Owner | Rationale |
| --- | --- | --- |
| Event source connectors (GitHub PRs, CI, timers, webhooks, etc.) | **Agent Wake Core** | Harness-agnostic; downstream tools like Agent PR Alerts feed events into Agent Wake. |
| Durable binding store (`event_filter -> target`), delivery log, retry/backoff, rate limits, global mute/quiet hours | **Agent Wake Core** | Shared across every client harness; survives server and Desktop restarts. |
| Cross-surface view-lease coordinator (Desktop windows + TUI + multi-Location workspaces) | **Agent Wake Core** | **Critical finding (`T9`, `D8`):** OpenCode server plugins are per-Location and Desktop/TUI share one `service.json` server, so leases must live outside any single OpenCode Location closure. |
| Deterministic delivery idempotency key generation | **Agent Wake Core** | Core mints one stable delivery key per `(event, binding)`; adapter maps it to OpenCode's `SessionMessage.ID` (`msg_...`). |
| Delivery policy state machine (wake now vs next-turn context vs notify-only vs hold on draft/Stop/permission) | **Agent Wake Core** (policy) + **Adapter** (signals) | Core owns user-configured rules; adapter supplies normalized surface signals (`focused`, `hasDraft`, `busy`, `pendingApproval`, `userInterrupted`). |
| `service.json` discovery, health check, Basic auth, and SSE subscription (`/api/event`) | **OpenCode Desktop Adapter** | OpenCode-specific loopback protocol. |
| Translating wake to `POST /api/session/:id/synthetic` (opaque static notice, `id`, `description`, `metadata`, `resume: true`; passive badge preferred over blanket `resume: false`) | **OpenCode Desktop Adapter** | OpenCode-specific payload & transcript attribution; model still receives synthetic items at `role: "user"`. |
| Desktop presence plugin (`./gui-experimental` CJS for Electron `v2.5.1`; Psychoscript `plugin.toml` for Rune) | **OpenCode Desktop Adapter** | Thin UI reporter only: `sessions.current()`, `composer.text()`, `windows.focused()`, `attention.notify()`, `toast.show()`. Zero business logic so the Electron -> Rune swap stays tiny. |
| Exact UI session reopen (`opencode://session/<id>`) and OS fallback notifications when Desktop is closed | **OpenCode Desktop Adapter** | Desktop-specific URI scheme and closed-app notification fallback. |

---

## 8. Negative Results & Upstream Risks

1. **Upstream Desktop rewrite breaks `./gui-experimental` (HIGH RISK):** On `anomalyco/opencode` `dev` (`aca7662f`), Desktop moved from Electron to Rust/Rune and `packages/server/src/handlers/plugin.ts` + `plugin_host/runtime/sidecar/fetch.rs` explicitly reject legacy `.cjs` GUI bundles with `404`, requiring a `plugin.toml` Psychoscript directory instead. **Implication:** Keep all policy, leasing, and delivery in Agent Wake core + the stable HTTP `/api/session/:id/synthetic` API, and keep the Desktop GUI plugin ultra-thin and optional (degrading cleanly to server-only wake/next-turn context if the GUI plugin is absent or incompatible).
2. **Server has zero viewer/focus or draft visibility:** Any external process calling `/api/session/:id/synthetic` directly cannot tell whether Desktop is open, which tab is focused, or whether the user is mid-sentence in `drafts.sqlite`.
3. **Permission rejection strands queued inbox items (`T4`):** Unlike `decision: "once"` (which drains queued synthetics), `decision: "reject"` interrupts execution as `"user"` and leaves queued synthetics in `/api/session/:id/inbox`.
4. **Synthetic messages reach the model as `role: "user"`, and `queue + resume: false` produces two LLM turns (`T1`, `T2`):** OpenCode labels synthetic messages `type: "synthetic"` in the transcript/UI, but serializes them as `role: "user"` to the OpenAI-compatible provider — keep notices opaque and static. For non-waking arrival, prefer a passive badge over blanket `resume: false` (`queue + resume: false` triggers 2 primary provider requests on the next user prompt).
5. **`service.json.id` is ephemeral across restarts (`T6`):** Both `pid` and `service.json.id` change when `opencode serve --service` restarts; never use `service.json.id` as a durable store/target identity.
6. **First-quit background notice dialog (`D7`):** On a fresh Desktop profile with default `keepServiceRunning = true`, closing the last window opens a modal notice that holds app exit until dismissed.
7. **Per-Location server plugins (`T9`):** A server plugin cannot act as a global server-wide singleton across workspaces without routing all RPCs to one fixed Location or delegating state to Agent Wake core.
8. **Local `package.json` `"exports"` trap (`v2.5.1`):** Adding `"exports"` to a local plugin directory without installing it into `node_modules` causes `Host.resolve` to fail silently during config scan; omit `"exports"` for local directory plugins or install as a proper package.

---

## 9. Sanitized Experimental Evidence & Reproduction

Full probe source, mock LLM, hybrid plugin, and teardown instructions live in [`experiments/opencode-desktop/`](../../experiments/opencode-desktop/README.md).

### Reproducible commands executed on 2026-12-16

```bash
# 1. Headless server + hybrid plugin probe (T1-T9) against OpenCode v2.5.1
OPENCODE_BIN=/tmp/opencode-v2.5.1-bin/opencode \
  node experiments/opencode-desktop/probe-server.mjs

# 2. Live packaged Electron Desktop probe (D1-D8) against OpenCode Desktop v2.5.1 on X11
DISPLAY=:1 \
OPENCODE_DESKTOP_BIN=/tmp/opencode-v2.5.1-desktop/opt/OpenCode/ai.opencode \
OPENCODE_BIN=/tmp/opencode-v2.5.1-bin/opencode \
  node experiments/opencode-desktop/probe-desktop.mjs
```

### Summary of observed results (sanitized)

| Test | Scenario | Observed Result |
| --- | --- | --- |
| `T1` | Idle wake to Session A with Session B in same workspace | `200`; LLM ran with A's history (`INIT_A`) and marker (`EXT_WAKE_A1`); transcript stored `type: "synthetic"` with `description`, while provider wire role was `role: "user"`; Session B untouched; full `session.execution.*` SSE sequence observed. |
| `T2` | Next-turn context (`resume: false`) | `steer` + `resume: false`: stayed idle, then merged both markers into **1** primary provider request (`role: "user"`, `bothMarkersInSameRequest: true`, `idleBoundariesAdded: 1`, `cleanIdleBoundaryAfterSettle: true`). `queue` + `resume: false`: stayed idle, then issued **2** primary provider requests (`bothMarkersInFirstPrimaryRequest: false`, `role: "user"`, `idleBoundariesAdded: 1`, `cleanIdleBoundaryAfterSettle: true`). Experimental `instructions/entries` `PUT` returned `204` (`injectedIntoFirstUserTurn: true`). |
| `T3` | `id` idempotency & cross-session collision | Same session retry -> `200` with `duplicateLlmCallTriggered: false`. Other session reuse -> `409 Conflict`. |
| `T4` | Synthetic wake during pending `shell` permission | Never bypassed permission (`bypassedPermission: false`); queued in inbox. `decision: "reject"` -> parked (`drainedAfterReject: false`). `decision: "once"` -> drained cleanly (`drainedAfterAllowOnce: true`). |
| `T5` | Synthetic wake + Stop (`POST .../interrupt`) | `interrupted: true`, `reason: "user"`; queued synthetic stayed parked in inbox (`queuedBeforeStopAutoStartedAfterStop: false`). |
| `T6` | Full server restart + resume Session A | New server PID (`samePid: false`) and **new `service.json.id`** (`sameServiceIdAcrossRestart: false`), `200`, LLM saw pre-restart `INIT_A` and `POST_RESTART_A`, `totalSessionsCount: 2`. |
| `T7` | Session fork | `200`, returned distinct `ses_...` (`distinctID: true`). |
| `T8` | RPC view-lease gating & mid-flight switch | Single-server RPC unit check: rejected without lease (`no_active_view_lease`); 1st view owned lease, 2nd view denied; leaving mid-delivery cancelled (`lease_changed_during_delivery`). |
| `T9` | Pull tool (`wake_probe_pull`) + Location scoping | Tool executed (`status: "completed"`, `pullReads: 1`) in `workspaceDir` while `homeDir` RPC still read `0` (`serverPluginIsPerLocationInstance: true`). |
| `D1` | Packaged Electron Desktop `v2.5.1` boot | Spawned `opencode-cli serve --service` (`sameMachineSidecar: true`), loaded `./gui-experimental` in Electron `main` + renderer (`openWindowsCount: 1`). |
| `D2` | Two Desktop tabs (A & B), focus B, gated vs ungated wake to A | Gated wake blocked (`no_active_view_lease`); ungated wake ran A and updated Desktop's live SolidJS store over SSE while staying on B; switching to A admitted gated wake (`admitted_under_lease`). |
| `D3` | Desktop composer draft isolation | GUI saw draft (`guiSawDraftText: true`), server inbox saw `0`; gated wake blocked (`composer_has_draft`); ungated wake preserved draft text verbatim. |
| `D4` | Live Desktop permission & Stop visibility | Renderer saw pending permission (`idle: false`) and `session.execution.interrupted` (`reason: "user"`) on reject. |
| `D5` | `ctx.attention.notify` & `ctx.toast.show` | Toast succeeded (`shown: true`); `attention.notify` returned `{ notification: false, sound: false }` while window focused (unfocused OS banner unverified on Linux VM without D-Bus). |
| `D6` | Two simultaneous Desktop windows on Session A | Second window opened (`secondWindowId: 2`), single lease owner (`windowId: 1`); two concurrent gated RPC calls sharing one `id` produced `llmCallsMade: 1` (via server `id` idempotency; `jointDesktopTuiRaceExercised: false`). |
| `D7` | Close all windows + wake while closed + `opencode://session/<A>` relaunch | First-quit background notice held initial close; after Electron exit, background service stayed alive and executed wake (`200`); deep-link relaunch adopted same PID, routed directly to Session A without confirmation, and displayed `MOCK_ACK:MARKER:D7_WHILE_CLOSED`. |
| `D8` | Shared `service.json` check with `opencode` CLI | `opencode session list` read the same PID (`sameServicePid: true`) and listed both Desktop sessions (`cliSawDesktopSessions: true`); **no live TUI was attached or raced** (`liveTuiAttachedAndRaced: false`). |

---

## 10. Local Manual Verification Checklist (OS-Specific & Interactive Gaps)

Everything testable on Linux X11 was verified live (`D1`–`D8`). Five platform-specific, interactive, or cross-surface behaviors remain **unknown / source-verified only** and should be checked locally on macOS/Windows (a small follow-up local verification issue **is warranted** before shipping a production Desktop adapter, especially to pair with re-testing Rune once it cuts a stable release):

1. **macOS last-window close vs Cmd+Q (`keepServiceRunning = true` & `false`):**
   - Open OpenCode Desktop `v2.5.1` on macOS, close the last window (`Cmd+W`), confirm Electron stays alive in the Dock and `./gui-experimental` `main(ctx)` remains running while `ctx.windows.list()` is empty.
   - Toggle `"Keep running in background"` off in Settings, quit (`Cmd+Q`), confirm `opencode-cli serve --service` exits, then invoke `open "opencode://session/<sessionID>"` to confirm cold launch + service startup + exact session reopen.
2. **Real OS notification banner & click-to-focus (`ctx.attention.notify`):**
   - With OpenCode Desktop unfocused (another app in front), trigger `ctx.attention.notify({ title, message, session: { server: "sidecar", id: sessionA }, id })`.
   - Confirm the OS notification center displays the banner (macOS Notification Center / Windows Action Center / Linux libnotify), and clicking it brings Desktop to front and focuses `sessionA`.
3. **Interactive confirmation modal (`ctx.dialogs.confirm`):**
   - Trigger a confirmation dialog from `./gui-experimental` and verify accept/cancel return values and focus restoration without disturbing composer drafts.
4. **OpenCode Rune (`dev`) re-verification upon first stable release:**
   - Re-run the probe architecture against the first stable Rune Desktop release using a `plugin.toml` Psychoscript plugin to verify `Sessions.Routed()`, `Composer.Text()`, `Notifications.Notify()`, and `opencode://session/<id>` match the `aca7662f` contract.
5. **Live concurrent Desktop + interactive TUI lease race (AW-10):**
   - Attach a live interactive OpenCode TUI to Desktop's `service.json` server viewing the same session and race both surfaces concurrently, including delayed heartbeats after both leave, cancellation during durable write, Stop through resync, and a reader on another Location.

---

## 11. Follow-Up Issue / Upstream Request (Paste-Ready)

### Proposed Agent Wake Follow-Up Issue

```markdown
Title: Implement OpenCode Desktop adapter (server HTTP/SSE + thin presence plugin) & run macOS/Rune verification

Context:
AW-21 (#16) verified that OpenCode Desktop v2.5.1 supports local same-chat idle wake (with
`type: "synthetic"` transcript attribution, delivered at provider `role: "user"` — keep notices
opaque and static), durable idempotency (`id`), closed-session resume across server restarts
(even when `service.json` `pid` and `id` change), and zero-confirmation UI reopen via
`opencode://session/<id>`. Prefer a passive badge over blanket `resume: false` for non-waking
arrival. The OpenCode server has no active-viewer or composer-draft visibility, server plugins
are instantiated per-Location (routing metadata only, not immutable history identity), live
Desktop + interactive TUI lease racing remains unverified, and upstream `dev` is migrating
Desktop from Electron (`./gui-experimental` CJS) to Rust/Rune (`plugin.toml` Psychoscript).

Scope:
1. Build the core OpenCode server transport in the adapter (`service.json` discovery, Basic auth,
   SSE `/api/event` tracking for execution/permission/interrupt states, `POST /api/session/:id/synthetic`,
   and `opencode://session/<id>` launcher).
2. Host cross-surface view leases (Desktop windows + TUI) in the Agent Wake daemon rather than
   inside a per-Location OpenCode server plugin.
3. Ship an optional, ultra-thin Desktop presence plugin reporting routed session, window focus,
   and composer draft state to the Agent Wake daemon (Electron `./gui-experimental` for v2.5.x;
   add Rune `plugin.toml` target once Rune reaches stable).
4. Complete the local macOS/Windows manual verification checklist in `docs/clients/opencode-desktop.md`
   (macOS last-window hide, OS notification click-to-focus, `ctx.dialogs.confirm`, `keepServiceRunning=false`).

References:
- Research report: `docs/clients/opencode-desktop.md`
- Repeatable probes: `experiments/opencode-desktop/`
- Closes follow-up from #16
```

### Optional Upstream Feature Request (`anomalyco/opencode`)

> **Stabilize a minimal client-presence / wake contract across Electron `v2.5.x` and Rune Desktop:** expose read-only active-window presence (or a stable cross-generation `sessions.routed` + `composer.hasDraft` + `attention.notify` hook) and document whether `POST /api/session/:id/synthetic` + `opencode://session/<id>` will remain contract-stable across the Electron-to-Rune Desktop transition.
