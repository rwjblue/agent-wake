# AW-20: Claude Desktop Code Tab Wake Investigation

**Tracking issue:** [rwjblue/agent-wake#11](https://github.com/rwjblue/agent-wake/issues/11)
**Epic / Roadmap:** [rwjblue/agent-wake#2](https://github.com/rwjblue/agent-wake/issues/2), [rwjblue/agent-wake#1](https://github.com/rwjblue/agent-wake/issues/1)
**Investigation date:** 2026-12-15
**Scope:** **Claude Desktop’s Code tab** only (local coding sessions primarily; SSH, WSL, and Cloud Code-tab environments separated explicitly). Ordinary Claude Desktop **Chat**, **Cowork**, and standalone **Claude Code CLI** are excluded except where contrasted to prevent conflation.

---

## Executive Verdict

- **No verified, production-safe same-chat idle wake exists today for Claude Desktop’s Code tab without live local verification against current Desktop builds.**
- **Strongest local-only candidate (Local Code-tab sessions only):** a **Claude Code Mod** (`hooks/hooks.json` `"modules"`) communicating with a local Agent Wake daemon over a Unix domain socket (`$.http.fetch` / `$.http.stream` with `socketPath`) or local files, using `$.session.id()` as the conversation address, `$.store` CAS for idempotency, and `$.prompt.submit` for idle wake — **blocked on live verification of open Desktop rendering/attachment bugs** ([`anthropics/claude-code#96336`](https://github.com/anthropics/claude-code/issues/96336), [`#108580`](https://github.com/anthropics/claude-code/issues/108580), [`#110277`](https://github.com/anthropics/claude-code/issues/110277)) and **composer-draft blindness** (`$.prompt.read()` returns `{ text: '', cursor: 0 }` on SDK hosts per `claude-code.d.ts`).
- **Unsupported / ruled out for Desktop Code tab:**
  - **Channels (`notifications/claude/channel`)**: CLI-only (`platforms.md`); silently dropped in Desktop’s `--input-format stream-json --output-format stream-json` runtime ([`#55896`](https://github.com/anthropics/claude-code/issues/55896), [`#110364`](https://github.com/anthropics/claude-code/issues/110364)).
  - **Exact closed-session resume + wake**: No supported mechanism reopens a closed Desktop Code-tab conversation and starts a wake turn. `claude --desktop --resume <id>` opens the UI only; `$.session.load` rejects outside the terminal; Desktop Scheduled Tasks always start fresh sessions; `claude -p --resume` risks transcript corruption if Desktop holds the session open.
  - **Non-local Code-tab environments**: Mods do not load in **WSL** sessions, Desktop does not copy user mod hooks to **SSH** remotes, and user/local-scope plugins do not load in **Cloud** sessions.
- **Environment constraint:** This investigation ran on a headless Linux x86_64 cloud VM without a GUI or Claude Desktop binary. Against `@anthropic-ai/claude-code@2.1.348`, `claude plugin validate --strict` **observed** the plugin manifest and static Mods loader rules, while `claude plugin test` ran an **offline callback simulation** of the probe’s hooks in [`experiments/claude-desktop-code/`](../../experiments/claude-desktop-code/) against synthetic mocks (not observed live Desktop pull/ACK, draft safety, cross-process dedup, or UI visibility). Live Desktop UI behavior (rendering, tab focus, composer draft preservation, pre-warmed spare sessions, relaunch) is marked **`unknown`** and requires one local verification pass on macOS/Windows/Linux. **A dedicated local verification issue is warranted** before any production adapter is built.

---

## Primary Sources & Environment

### Local Experimental Environment

- **Host OS:** Linux `6.12.115+` x86_64 (headless cloud VM; no Claude Desktop binary installed)
- **Node.js:** `v22.24.0`
- **Claude Code CLI (disposable `/tmp` install for offline probe verification):** `@anthropic-ai/claude-code@2.1.348` (`2.1.348 (Claude Code)`)
- **Reproducible commands executed on 2026-12-15:**
  ```bash
  claude plugin validate --strict experiments/claude-desktop-code
  claude plugin test experiments/claude-desktop-code
  node experiments/claude-desktop-code/scripts/send-wake.mjs send --dir /tmp/aw20-smoke --session sess-smoke-a --event-id evt-smoke-1 --text "smoke test"
  ```
  - `claude plugin validate --strict`: **PASS (observed)** (exit 0, 0 errors, 0 warnings on manifest and hooks module; revealed an undocumented static-analysis rule that `$` may only be passed to top-level or imported module functions, not nested closures inside `register(on)`).
  - `claude plugin test`: **PASS (offline callback simulation)** (`12 pass, 0 fail` in ~0.34s exercising the probe’s own hook callbacks against synthetic `claude-code/testing` mocks: Desktop SDK `session.start` + marker-correlated turns, A/B session isolation, busy/waiting deferral, draft deferral, unknown/malformed draft fail-closed, two concurrent contexts racing pre-submit `$.store` CAS, unrelated turn before `$.prompt.submit` resolves, mid-poll session switch releasing the reservation, Stop/drop fail-closed, `$.ui.notify` `no-surface` fallback, `next-turn-context`, and `desktop` `AbovePrompt` mount). Because `claude plugin test` substitutes in-memory mocks for Desktop’s process, filesystem, composer, and UI, these 12 tests validate the probe’s internal control flow only — they do **not** observe live pull/ACK, Desktop composer draft safety, cross-process deduplication, or Desktop UI visibility.

### Primary Documentation, Type Contracts, and Upstream Issues

| Source | Revision / Date | Key Facts Extracted |
|---|---|---|
| [`anthropics/claude-code` `mods/types/claude-code.d.ts`](https://github.com/anthropics/claude-code/blob/423b0af50385d0ad9dbe50a1bed290556f005a77/mods/types/claude-code.d.ts) | Commit `423b0af50385d0ad9dbe50a1bed290556f005a77` (25,944 lines, fetched 2026-12-15) | `SessionStartInput` (`surface: null`, `isInteractive: false` for SDK hosts), `SessionAttachInput`, `SessionInfo` / `SessionState`, `PromptBox` / `$.prompt.read()`, `$.prompt.submit()` / `PromptOrigin`, `$.session.load()`, `$.session.send()`, `$.ui.notify()` (`no-surface`), `$.http.fetch` / `$.http.stream` (`socketPath`), `EngineState.focus` (terminal-only). |
| [Claude Code on desktop](https://code.claude.com/docs/en/desktop) | Accessed 2026-12-15 | Bundled Claude Code runtime (separate version from CLI), shared `~/.claude/settings.json` / `.mcp.json` / hooks / plugins + `claude_desktop_config.json`, Local vs SSH vs WSL vs Cloud differences, `claude --desktop --resume <id>`, `--print` unavailable in Desktop. |
| [Mods overview](https://code.claude.com/docs/en/mods/overview), [API](https://code.claude.com/docs/en/mods/api), [Events](https://code.claude.com/docs/en/mods/events), [Reference](https://code.claude.com/docs/en/mods/reference), [Test](https://code.claude.com/docs/en/mods/test), [Admin](https://code.claude.com/docs/en/mods/admin) | Accessed 2026-12-15 | Desktop local mod support (bundled Claude Code >= 2.1.286), SSH does not copy user mod hooks, WSL has no plugins, `$.ui.notify` returns `no-surface` on Desktop, Stop/Esc `drop` strings, `allowManagedModsOnly` / `cc-plugin-sec-default`. |
| [Channels](https://code.claude.com/docs/en/channels), [Channels reference](https://code.claude.com/docs/en/channels-reference), [Platforms](https://code.claude.com/docs/en/platforms) | Accessed 2026-12-15 | Channels listed under CLI only ("Your machine (CLI)"), requires `--channels` / `--dangerously-load-development-channels`, Anthropic auth only. |
| [Cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) | Accessed 2026-12-15 | Per-session `CLAUDE_CODE_MESSAGING_SOCKET` + token; Desktop cannot display inbound approval dialog, so held messages expire at `dialogExpiry`. |
| [Desktop scheduled tasks](https://code.claude.com/docs/en/desktop-scheduled-tasks), [Sessions](https://code.claude.com/docs/en/sessions), [Deep links](https://code.claude.com/docs/en/deep-links), [Changelog](https://code.claude.com/docs/en/changelog) | Accessed 2026-12-15 (through v2.1.347) | Scheduled tasks always start fresh sessions; concurrent transcript writes corrupt/drop messages; `claude-cli://` targets terminal; v2.1.327–v2.1.347 Desktop fixes. |
| Upstream issues on `anthropics/claude-code` | Queried 2026-12-15 | Open: [`#96336`](https://github.com/anthropics/claude-code/issues/96336), [`#108580`](https://github.com/anthropics/claude-code/issues/108580), [`#110364`](https://github.com/anthropics/claude-code/issues/110364), [`#106118`](https://github.com/anthropics/claude-code/issues/106118), [`#110277`](https://github.com/anthropics/claude-code/issues/110277), [`#110567`](https://github.com/anthropics/claude-code/issues/110567), [`#111361`](https://github.com/anthropics/claude-code/issues/111361), [`#115694`](https://github.com/anthropics/claude-code/issues/115694), [`#110889`](https://github.com/anthropics/claude-code/issues/110889), [`#114349`](https://github.com/anthropics/claude-code/issues/114349), [`#116090`](https://github.com/anthropics/claude-code/issues/116090). Closed: [`#55896`](https://github.com/anthropics/claude-code/issues/55896), [`#87657`](https://github.com/anthropics/claude-code/issues/87657), [`#106846`](https://github.com/anthropics/claude-code/issues/106846). |
| Reference lead: `rwjblue/agent-pr-alerts` | Local checkout `/agent/repos/agent-pr-alerts` + [PR #9](https://github.com/rwjblue/agent-pr-alerts/pull/9) | Existing CLI mod draft explicitly excludes Desktop (`if (!e.isInteractive \|\| e.surface !== 'terminal') return next(e)`). |

---

## Surface Separation (Avoiding Conflation)

Claude Desktop’s Code tab is not a single runtime. Capabilities differ sharply across its environments and against adjacent Claude surfaces:

| Surface / Environment | Bundled Engine / Config | Mods (`hooks.json` `modules`) | Classic Settings Hooks | MCP Tools (Pull) | Channels (`notifications/claude/channel`) |
|---|---|---|---|---|---|
| **Code tab — Local** *(primary target)* | App-bundled Claude Code launched as Agent SDK (`CLAUDE_CODE_ENTRYPOINT=claude-desktop`, `stream-json`); reads `~/.claude/settings.json`, `.mcp.json`, and `claude_desktop_config.json` | **Documented** (bundled Claude Code >= 2.1.286); live UI rendering / spare-session loading has open bugs (`#96336`, `#108580`, `#110277`) | **Documented** (intermittent zero-hook bug reported historically in `#87657`; `UserPromptSubmit` confirmed on 2.1.330 in `#110364`) | **Documented** | **Unsupported** (CLI-only; silently dropped in `stream-json`, `#55896`, `#110364`) |
| **Code tab — SSH remote** | Remote Claude Code process (`--sdk-url` / remote) | **Unsupported for user mods** (`mods/overview.md`: Desktop does not copy user mod hooks to SSH remotes; Windows SSH UI also unattached in `#106846`) | Remote host’s settings | Remote + synced config | **Unsupported** |
| **Code tab — WSL** | WSL Claude Code process | **Unsupported** (`desktop.md`: plugins aren’t available in WSL sessions) | WSL settings | WSL config | **Unsupported** |
| **Code tab — Cloud** | Anthropic-hosted container | **Managed / claude.ai-synced only**; user/local mods do not load; drawings not available in every session | Synced/managed only | Connectors/synced | **Unsupported** |
| **Claude Desktop Chat / Cowork** *(out of scope)* | Separate product surfaces; Cowork uses claude.ai-synced config, not `~/.claude` | **Unsupported** | **Unsupported** | Desktop MCP (`claude_desktop_config.json`) | **Unsupported**; also not cross-session messaging peers (`#114349`) |
| **Standalone Claude Code CLI** *(out of scope — see AW-04 / AW-15)* | PATH-installed `claude` REPL (`surface: 'terminal'`, `isInteractive: true`) | Supported | Supported | Supported | Supported (research preview, `--channels`) |

---

## Capability Matrix (Local Claude Desktop Code Tab)

Status legend per [AW-20](https://github.com/rwjblue/agent-wake/issues/11):
- **observed**: experimentally executed and verified against a real target runtime/tool (here, only `claude plugin validate --strict` against CLI `2.1.348`’s manifest and static Mods loader).
- **offline callback simulation**: executed in `claude plugin test` against synthetic `claude-code/testing` mocks; exercises the probe’s own hook callbacks and state machine, **not** live Desktop pull/ACK, composer draft safety, cross-process dedup, or Desktop UI visibility.
- **documented only**: stated in official Anthropic docs or `claude-code.d.ts`, not run inside a live Claude Desktop GUI process here.
- **unsupported**: explicitly refused, absent, or broken by architecture in primary docs/contracts.
- **unknown**: depends on live Claude Desktop GUI behavior that cannot be executed on this headless Linux VM or has conflicting upstream bug reports.

| Capability | Primary Mechanism(s) | Offline Callback Simulation (`claude plugin test`, CLI `2.1.348`) | Status (Live Desktop Code Tab — Local) | Notes & Evidence |
|---|---|---|---|---|
| **1. Pull** | Local MCP server (`.mcp.json` or `claude_desktop_config.json`), or Mod slash command (`$.command.register` + `command.run`) | **offline callback simulation** (`/wake-probe-status` command registration callback mocked; full MCP pull and explicit `events.ack` not simulated) | **documented only** | Local Code tab loads both `.mcp.json` and `claude_desktop_config.json` (`desktop.md`). User or model explicitly invokes a tool/command to read pending Agent Wake events and explicitly run `events.ack`. Zero risk of unsolicited turns. |
| **2. Passive notification** | `$.ui.notify`, `$.ui.toast`, `$.ui.status`, `AbovePrompt` / `Pane` `ui.render`, classic `Notification` hook | **offline callback simulation** (mocked `$.ui.notify` `no-surface` fallback + mocked `desktop` `AbovePrompt` tree mount; does not verify Desktop GUI painting) | **unsupported** (`$.ui.notify` OS banner) / **unknown** (`toast`, `status`, `AbovePrompt`) | `mods/api.md` and `claude-code.d.ts` (L22828–22843) document `$.ui.notify` returning `{ isSent: false, reason: 'no-surface' }` on Desktop (though classic `Notification` hooks still fire with `plugin_notification`). `$.ui.status`/`AbovePrompt` are documented for Desktop but hit open regression `#108580` (`surfaces: []`, no `session.attach`) and `#106118` (no render before first message). |
| **3. Next-turn context** | Mod `prompt.submit` attaching `e.context`, or classic `UserPromptSubmit` / `SessionStart` returning `additionalContext` | **offline callback simulation** (`prompt.submit` callback attached `e.context` on mocked `origin: { kind: 'sdk' }`) | **documented only** (with third-party observation in `#110364`) | Injects pending wake summary into the model’s context on the user’s next manual prompt without starting an unsolicited turn. External reporter in `#110364` observed `UserPromptSubmit` reminder working on Desktop `6.28899.6` / Code `2.1.330.0`, while `#87657` documented intermittent hook-load failures on older builds. |
| **4. Same-chat idle wake** | **4a. Mod `$.prompt.submit`** (triggered by `$.clock.every` or `$.http.stream` over Unix socket) | **offline callback simulation** (mocked idle wake, busy/waiting/draft/unknown-draft/Stop deferral, pre-submit `$.store` CAS race, mid-poll session switch, and marker/`turnId` correlation; does not verify Desktop draft safety, cross-process dedup, or UI visibility) | **unknown** *(engine documented; UI rendering disputed between `#96336` and `#111361`)* | Engine runs the turn and appends to the exact session’s transcript, **but** open issue [`#96336`](https://github.com/anthropics/claude-code/issues/96336) reports that idle `$.prompt.submit` turns in Desktop render **nothing on screen** until the user manually sends a message (then render out of order). Conversely, [`#111361`](https://github.com/anthropics/claude-code/issues/111361) (Desktop `7.37095.0` / Code `2.1.331`) observed `$.clock.every` + `$.prompt.submit` rendering a `UserMessage` row. Must be verified locally. |
| | **4b. Channels (`notifications/claude/channel`)** | — | **unsupported** | CLI-only (`platforms.md`); Desktop provides no `--channels` opt-in UI and its `stream-json` mode silently drops `notifications/claude/channel` (`#55896`, `#110364`). |
| | **4c. Cross-session messaging (`CLAUDE_CODE_MESSAGING_SOCKET` / `$.session.send`)** | — | **unsupported for general external wake / degraded on Desktop** | Only reaches **currently running** sessions (`claude-code.d.ts` L18255), requires session-scoped `CLAUDE_CODE_MESSAGING_TOKEN`, and `cross-session-messaging.md` explicitly states: *"The Desktop app can't show the approval dialog, so a held message waits until the `dialogExpiry` deadline."* |
| | **4d. Desktop Local Scheduled Tasks** | — | **unsupported for same-chat wake** | `desktop-scheduled-tasks.md`: scheduled tasks always create a **fresh session**, never targeting an existing saved conversation. |
| **5. Exact closed-session resume** | `claude --desktop --resume <id>`, `$.session.load`, `claude -p --resume <id>`, `claude://` deep links | — | **unsupported** (resume + wake) / **documented only** (UI open only via `claude --desktop --resume <id>`) | `claude --desktop --resume <id>` opens the conversation in Desktop (refuses if already running elsewhere; takes no prompt to auto-submit). `$.session.load` explicitly rejects *"outside the terminal"* (`claude-code.d.ts` L4092). `claude -p --resume` runs outside Desktop and risks transcript corruption/dropped messages if Desktop holds the conversation (`sessions.md`). Closed conversations have no running Mod process. |
| **6. Confirmation (`wake.confirm`, never `acked_at`)** | `$.prompt.submit` return (`{ text }` vs `{ drop }`) + marker-correlated `turn.start` / `turn.complete` (`reason`, `isAborted`) | **offline callback simulation** (mocked `submitted` / `dropped` / `turn_started` / `turn_completed` receipts correlated by unique marker + `turnId`, ignoring unrelated turns) | **documented only** (engine-level `wake.confirm`) / **unsupported** (UI-visibility confirmation) | `$.prompt.submit` resolves once the prompt enters the queue/session, **not** when the turn completes (`claude-code.d.ts` L14335–14338). Marker-correlated `turn.start` and `turn.complete` can advance `wake.confirm` and duplicate suppression (`reason: 'answer' \| 'aborted' \| 'refusal' \| 'error'`), **never** inbox `acked_at`, and **no API confirms that the Desktop GUI actually painted the turn** (the exact failure mode of `#96336`). |

---

## Deep Technical Analysis

### 1. Local-Only Feasibility & Enterprise Policy Gates

A **strictly local-only** integration (zero third-party cloud relay, zero remote server) is architecturally possible for **Local Code-tab sessions**:
- **Transport without subprocess polling:** `claude-code.d.ts` (L5037–5094) reveals that Mods provide both `$.http.fetch(url, { socketPath })` and `$.http.stream(url, { socketPath, timeoutMs })` (up to 10-minute streams, 4 MiB body limit) directly over a **Unix domain socket**. Rather than spawning a subprocess every few seconds via `$.process.run` (as `agent-pr-alerts` PR #9 does), a Desktop Code-tab adapter can hold a local long-poll or NDJSON/SSE stream to the Agent Wake daemon over a local Unix socket (or localhost HTTP), with `$.clock.every` as a lightweight reconnect/fallback timer.
- **Enterprise / managed gates (`mods/admin.md`):**
  - `allowManagedModsOnly: true` blocks all user- and project-tier mods.
  - `allowManagedHooksOnly: true` or `disableAllHooks: true` blocks user hooks/mods.
  - `disableSideloadFlags: true` blocks `CLAUDE_CODE_PLUGIN_DIRS` / `--plugin-dir`.
  - Under managed settings or Team/Enterprise sign-in, the built-in `cc-plugin-sec-default` mod automatically restricts user-tier mods from `classic.*` and `settings.read` (it does **not** document blocking `$.prompt.submit` or `$.http.fetch`, though org web-fetch policies apply to `$.http.fetch`).

### 2. Why Desktop Behaves Differently From Claude Code CLI (Challenging Assumptions)

Inspecting `mods/types/claude-code.d.ts` and open Desktop issues challenges several assumptions carried over from CLI-oriented prototyping (such as `rwjblue/agent-pr-alerts#9`):

1. **`session.start` reports `surface: null` and `isInteractive: false` on Desktop:**
   `SessionStartInput` (`claude-code.d.ts` L18408–18424) explicitly defines `surface` as `null` and `isInteractive` as `false` for `"-p" runs or the SDK`. Desktop spawns its bundled Claude Code binary via the Agent SDK (`CLAUDE_CODE_ENTRYPOINT=claude-desktop`, `--input-format stream-json --output-format stream-json`). Consequently, the CLI mod filter in `agent-pr-alerts#9` (`if (!e.isInteractive || e.surface !== 'terminal') return next(e)`) **silently disables itself in Desktop Code-tab sessions**. Desktop only appears as `surface: 'desktop'` later when the GUI sends `ui_attach` (`session.attach`), which can happen after the first user prompt (`#106118`) or fail to happen at all in regression `#108580`.
2. **`$.prompt.read()` cannot be assumed to detect unsent Desktop drafts:**
   `claude-code.d.ts` (L4210–4218) states: *"Never rejects: `{ text: '', cursor: 0 }` where the session draws no box (a -p run, **an SDK host**) or none is mounted yet."* Because Desktop’s composer lives in the Electron UI rather than Claude Code’s Ink terminal REPL, `$.prompt.read()` is documented to return an empty string on SDK hosts. Until verified locally, an adapter **must treat Desktop composer draft protection as unverified/absent** — a major safety constraint against unsolicited wake!
3. **No active-conversation or Code-vs-Chat-tab visibility API exists:**
   `SessionInfo`, `SessionAttachInput`, and `EngineState.focus` (L7371–7375, explicitly *"terminal window ... `unknown` where there is none"*) expose **no** `isActiveTab`, `isFocusedConversation`, or `isCodeTabSelected` signal. A mod in Conversation A cannot tell whether the user is looking at Conversation A, Conversation B, or the Chat tab.
4. **Desktop user prompts and Desktop synthetic messages share `origin.kind === 'sdk'`:**
   In `anthropics/claude-code#115694` and `#110889`, Desktop sends both human-typed messages and its own internal `<side-sessions-event>` / side-session brief messages through the SDK channel with `origin: { kind: 'sdk' }`. Adapters resetting post-Stop latches on `origin.kind === 'sdk'` must account for this ambiguity (ideally gating on `next.origin.isByPerson` added in v2.1.333, or letting core’s own post-Stop `{ drop }` refusal remain authoritative).
5. **Cold-start and pre-warmed spare session hazards:**
   - In cold-spawned sessions (`#106118`), Desktop does not even map internal `local_...` to a CLI session UUID until the first user message is sent — so a brand-new 0-turn Code-tab conversation cannot be addressed before its first turn.
   - On Windows builds (`#110277`, Desktop `5.11492.5` / Code `2.1.325`), Code-tab conversations claimed from a **pre-warmed spare** silently skip user mods in `~/.claude/skills` until Desktop restarts.
   - Desktop pins its own bundled Claude Code release (`#116090`) and offers no user setting to upgrade it independently of Desktop app updates.

### 3. Target Identification, Concurrency, Lifecycle, and Duplicate-Delivery Prevention

- **Target identity:** Every live local Code-tab conversation has a unique `$.session.id()` UUID matching its local transcript file (`$.session.info().transcriptPath`), independent of workspace `cwd`. Two saved conversations A and B in the same repository have distinct `$.session.id()` values and run in separate bundled Claude Code child processes. **Never target by workspace path, window title, or "most recent conversation".**
- **Registration & liveness:** The adapter registers `{ sessionId, harness: 'claude-desktop-code', cwd, surfaces, entrypoint, startedAt }` with Agent Wake on `session.start` (updating on `session.attach` / `session.state`) and deregisters on `session.end` (1.5s budget per `claude-code.d.ts` L17357). Because process crashes or force-quits bypass `session.end`, Agent Wake must also enforce a **heartbeat / lease TTL** (or Unix-socket disconnect detection).
- **Concurrency & state transitions:**
  - `$.session.info().state` (and `session.state` events) distinguish `busy`, `waiting` (`waitingFor: 'permission prompt' | 'input needed' | ...`), and `idle`.
  - Default `$.prompt.submit({ text })` (`wait: true`) queues behind a running turn, while `wait: false` injects mid-turn. For safe Agent Wake delivery, the adapter should **not** submit while `busy` or `waiting` — leave the event leased/deferred in Agent Wake until `state.status === 'idle'`, avoiding piling wakes behind an open permission card or losing queued wakes if the user hits Stop.
  - Note v2.1.347 changelog fix: Desktop previously misreported `idle` while an auto-mode prompt was waiting — older bundled Desktop versions may still hit this!
- **Stop / Esc fail-closed semantics:**
  - When a user clicks Stop, `session.stop` fires (`via: 'client'`), and subsequent `$.prompt.submit` calls resolve with `{ drop: 'the session was stopped and nobody has sent input since' }` (`mods/api.md`). Any queued wake removed by Stop resolves `{ drop: 'the prompt was removed from the queue before it ran' }`.
  - When `$.prompt.submit` returns `{ drop }`, the adapter must release its pre-submit reservation (`phase: 'released'`), report a wake refusal/release (`wake.release(reason)`) rather than `wake.confirm`, and pause proactive wakes for that session until a new user turn completes.
- **Strict separation of `wake.confirm` / suppression vs inbox `acked_at`:**
  - **Hooks and notifications never set `acked_at`.** `$.prompt.submit`, `turn.start`, `turn.complete`, and passive notifications (`$.ui.notify` / `$.ui.toast` / `$.ui.status`) only advance **`wake.confirm`** and duplicate-suppression state (`queued → leased → wake_submitted → turn_started → turn_completed`, or `deferred` / `dropped` / `expired`).
  - **Inbox `acked_at` is strictly explicit:** only an explicit reader, model, or operator `events.ack` call sets `acked_at`. If a wake turn runs (or crashes mid-turn) before an explicit `events.ack`, `wake.confirm` / duplicate suppression prevents blind automatic replay, while the inbox event remains unacked (`acked_at: null`) so it can still be pulled or inspected on the next turn rather than silently disappearing.
- **Duplicate-delivery prevention, pre-submit CAS, draft/session safety, and turn correlation:**
  - Two-layer suppression:
    1. **Agent Wake service**: monotonic event IDs (`eventId`) + delivery leases with explicit `wake.confirm` / `wake.release` transitions (separate from inbox `events.ack`) + at-most-once proactive wake dispatch per `(sessionId, eventId)`.
    2. **Adapter (`$.store`)**: reserve a per-session claim (`wake:claim:<sessionId>`) via versioned CAS (`$.store.get(key, { isVersioned: true })` → `$.store.set(key, { phase: 'reserved', ... }, { ifVersion })`) **before** calling `$.prompt.submit`, so two concurrent contexts cannot both cross the submit boundary. Only proven non-submission (`{ drop }` or a mid-poll session switch detected before submit) transitions the claim to `released`; a thrown/ambiguous submit transitions the claim to `uncertain` so no silent automatic replay occurs.
  - **Fail-closed draft & session-switch guards:** Draft reads must distinguish `known_empty`, `known_present`, and `unknown` — any `$.prompt.read()` rejection or malformed `PromptBox` shape must fail closed (`deferred`, `reason: 'draft_unknown'`), never look empty. Re-check `$.session.id()` before reading the inbox and again after pre-submit CAS reservation so a mid-poll `/clear` or `/resume` session switch aborts before `$.prompt.submit` and releases the old session’s reservation cleanly.
  - **Strict turn correlation:** Tag each wake attempt with a unique per-attempt marker (`[aw20-wake:<eventId>:<nonce>]`), correlate `turn.start` only when `e.text` matches a pending marker (binding that attempt to `e.turnId`), and correlate `turn.complete` strictly by `turnId`. Never rely on a single mutable in-flight pointer that an unrelated human or side-session turn starting before `$.prompt.submit` resolves could hijack.
  - **Probe-only `asUser` warning (do not copy into production):** The disposable probe supports `--as-user` (`asUser: true` on `$.prompt.submit`) solely to compare Desktop UI rendering against plugin-attributed turns during manual testing. **Never copy `asUser` into a production adapter**: spoofing user origin forges human authorship, bypasses plugin-origin filtering/auditing, and undermines post-Stop human-input guards.

---

## Responsibility Split: Agent Wake Service vs Desktop Code Tab Adapter

To keep **Agent Wake** generic (with `agent-pr-alerts` and other producers depending on Agent Wake, never the reverse):

| Responsibility | Generic Agent Wake Service | Claude Desktop Code Tab Adapter (Mod) |
|---|---|---|
| **Event ingestion, normalization & retention** | Owns producer API (e.g., `agent-pr-alerts` publishes wake events with `eventId`, `targetSessionId`, `mode`, `summary`, `ttl`, `dedupeKey`) and explicit inbox `events.ack` (`acked_at`). | None; consumes normalized wake payloads only and never sets `acked_at`. |
| **Session registry & liveness leases** | Tracks registered targets (`sessionId`, `harness`, `capabilities`, `status`, heartbeat TTL / socket connection); fails closed when target is offline/expired. | Registers on `session.start`, updates capabilities on `session.attach` / `session.state`, deregisters on `session.end`, keeps socket/heartbeat alive. |
| **Wake delivery state machine & suppression** | Maintains `queued → leased → wake_submitted → turn_started → turn_completed` (or `deferred` / `dropped` / `expired`) via `wake.confirm` / `wake.release`; prevents duplicate proactive wake dispatch across retries without setting `acked_at`. | Reserves local `$.store` CAS per `sessionId` **before** `$.prompt.submit`; releases only on proven non-submission (`{ drop }` or pre-submit session switch), marks submit errors `uncertain` without replay, and correlates turns by per-attempt marker + `turnId`. |
| **Policy & fallback routing** | Decides policy per subscription (e.g., if `same-chat-wake` is unsupported/degraded or target is closed, fall back to `next-turn-context`, `pull`, or OS-level notification outside the harness). | Reports exact local capability flags (`canWake`, `canDetectDraft`, `hasSurface`) and executes the requested mode (`wake`, `next-turn-context`, `notify`). |
| **Harness-specific safety & execution** | None (no knowledge of Electron, `stream-json`, `$.prompt.submit`, or Desktop quirks). | Handles SDK-host startup (`surface: null`, `isInteractive: false`), checks `$.session.info().state`, fails closed on `$.prompt.read()` errors/unknown drafts, re-checks `$.session.id()` before submit, respects `session.stop` / `{ drop }`, keeps plugin origin (never `asUser`), streams over Unix socket (`$.http.stream`), correlates `turn.start` / `turn.complete`, and renders optional `AbovePrompt` / `$.ui.status` indicator. |

**Explicit non-goals (prohibited in both layers):**
- No simulated typing, OS accessibility/AppleScript UI driving, or focus-stealing window clicks.
- No direct JSONL transcript file edits (Desktop caches session state and `sessions.md` warns concurrent writes corrupt/drop messages).
- No "most recent chat" or workspace-only fallback routing.
- No setting inbox `acked_at` from Mod hooks (`prompt.submit`, `turn.start`, `turn.complete`) or passive notifications, and no copying probe-only `asUser` into a production adapter.

---

## Negative Results & Challenged Assumptions

1. **Assumption challenged — "Reuse the Claude Code CLI mod (`agent-pr-alerts#9`) on Desktop":** False without changes. PR #9 explicitly filters out `isInteractive === false || surface !== 'terminal'`, which excludes every Desktop Code-tab session at `session.start`. Even after removing that filter, Desktop has different `$.prompt.read()`, `$.ui.notify()`, `origin.kind`, and UI-rendering (`#96336`, `#108580`) semantics.
2. **Negative result — Channels on Desktop Code tab:** Documented CLI-only (`platforms.md`) and experimentally bisected upstream (`#55896`, `#110364`) as silently dropped in Desktop’s `stream-json` transport. Do not build a Channels adapter for Desktop Code tab.
3. **Negative result — `$.ui.notify()` for passive Desktop alerts:** Explicitly returns `{ isSent: false, reason: 'no-surface' }` on Desktop (`mods/api.md`, `claude-code.d.ts` L22835). Passive OS notifications must come from Agent Wake itself (or a classic `Notification` hook), not `$.ui.notify()`.
4. **Negative result — Cross-session messaging socket as a Desktop wake bridge:** Inbound peer messages requiring approval cannot display an approval dialog in Desktop (`cross-session-messaging.md`), so they silently time out; moreover, closed sessions have no listening socket.
5. **Negative result — Closed-session resume + wake:** Neither `claude --desktop --resume <id>`, `$.session.load`, `claude://` deep links, nor Desktop Scheduled Tasks can reopen a specific closed Code-tab conversation and execute a wake turn safely.
6. **Observed loader constraint:** `claude plugin validate --strict` (v2.1.348) rejects passing `$` to nested helper functions declared inside `register(on)` — all helpers taking `$` must be top-level module functions or imports.

---

## Repeatable Local Verification Plan & Separate Issue Recommendation

Because live Desktop GUI behavior cannot be observed in this Linux cloud VM, a repeatable local probe is checked into [`experiments/claude-desktop-code/`](../../experiments/claude-desktop-code/).

### Quick Local Run Summary (Full Step-by-Step in `experiments/claude-desktop-code/README.md`)

1. Run offline checks first:
   ```bash
   claude plugin validate --strict experiments/claude-desktop-code
   claude plugin test experiments/claude-desktop-code
   ```
2. Launch Claude Desktop against a disposable workspace and `AGENT_WAKE_PROBE_DIR` with `CLAUDE_CODE_PLUGIN_DIRS="$(pwd)/experiments/claude-desktop-code"`. Record OS, Claude Desktop build version, and bundled Claude Code version (`/status`).
3. Open **two saved local conversations A and B** in the same disposable workspace; run `/wake-probe-status` in both and verify two distinct `sessionId`s via `node experiments/claude-desktop-code/scripts/send-wake.mjs sessions`.
4. Execute the 8-case verification matrix in [`experiments/claude-desktop-code/README.md`](../../experiments/claude-desktop-code/README.md):
   - Cold/spare load & `AbovePrompt` rendering (`#106118`, `#108580`, `#110277`)
   - Focus B, target A (`#96336` live-render check — is the wake visible immediately without typing?)
   - Switch to ordinary **Chat** tab, target A
   - Type an unsent draft in A, target A (verify whether `$.prompt.read()` reports `draftLength > 0` or `0` and whether the draft survives)
   - Trigger a pending tool approval in A, target A (verify `deferred: session_waiting`)
   - Click **Stop** mid-turn in A, target A (verify fail-closed deferral/drop)
   - Test `--mode notify` (`no-surface` + fallback) and `--mode next-turn-context`
   - Quit Desktop, target A while closed, relaunch Desktop without clicking A, then click A (and separately test `claude --desktop --resume "$SESSION_A"`)
5. **Teardown:** Remove `AGENT_WAKE_PROBE_DIR` / `CLAUDE_CODE_PLUGIN_DIRS` from any temporary settings, restart Desktop, and run `node experiments/claude-desktop-code/scripts/send-wake.mjs clean` + `rm -rf "$AW20_WORKSPACE"`.

### Separate Local Verification Issue?

**Yes — warranted.** Opening a focused follow-up verification issue (below) cleanly separates this VM-completable architecture/contract investigation from the macOS/Windows/Linux desktop sign-off needed to resolve the `unknown` cells (`#96336` live visibility, `$.prompt.read()` draft visibility, `#108580` surface attachment, and `#110277` spare-session loading) before committing to a production adapter.

---

## Paste-Ready Follow-Up Issue

```markdown
### Title
AW-20b: Local verification & conditional adapter decision for Claude Desktop Code tab

### Context
The AW-20 investigation (`docs/clients/claude-desktop-code.md`, `experiments/claude-desktop-code/`) established that:
- Channels (`notifications/claude/channel`) are CLI-only and silently dropped in Desktop's `stream-json` mode (`anthropics/claude-code#55896`, `#110364`).
- Exact closed-session resume + wake has no supported Desktop API (`claude --desktop --resume <id>` opens UI only; `$.session.load` rejects outside terminal; Scheduled Tasks always start fresh sessions).
- The strongest local-only path for **Local Code-tab sessions** is a Claude Code Mod communicating with Agent Wake over a local Unix socket (`$.http.stream` / `$.http.fetch` with `socketPath`), keyed by `$.session.id()` with `$.store` CAS idempotency.
- However, live Desktop GUI behavior could not be observed in the Linux cloud VM, and upstream issues leave four critical questions unresolved on current Desktop builds:
  1. Does `$.prompt.submit` on an idle local Code-tab session render live on screen, or remain invisible until the user types (`anthropics/claude-code#96336` vs `#111361`)?
  2. Does `$.prompt.read()` return `{ text: '', cursor: 0 }` when the user has an unsent draft in Desktop's composer (as `claude-code.d.ts` documents for SDK hosts), and does `$.prompt.submit` clobber or preserve that draft?
  3. Does Desktop attach as `surface: 'desktop'` and render `AbovePrompt` / `$.ui.status` / `$.ui.toast` (`anthropics/claude-code#108580`, `#106118`), and do user mods load in pre-warmed spare sessions (`#110277`)?
  4. When Desktop relaunches, when does a previously saved conversation's engine process start?

### Acceptance Criteria
1. Run the repeatable local verification matrix in `experiments/claude-desktop-code/README.md` on a current macOS (and optionally Windows) Claude Desktop build using a disposable workspace and `AGENT_WAKE_PROBE_DIR`.
2. Record exact OS version, Claude Desktop version, bundled Claude Code version (`/status`), and sanitized outputs of `sessions`, `receipts`, and `events` into `docs/clients/claude-desktop-code.md`, upgrading the `unknown` cells to `observed` or `unsupported`.
3. Decide the implementation path based on observed evidence:
   - **If idle `$.prompt.submit` renders live and preserves unsent drafts:** open an implementation issue for a local Claude Desktop Code-tab Mod adapter using `$.http.stream(..., { socketPath })` against the generic Agent Wake daemon, scoped explicitly to Local Code-tab sessions (not SSH/WSL/Cloud).
   - **If `#96336` still hides idle turns or drafts cannot be protected:** scope the Desktop Code-tab adapter to **Pull (MCP) + Next-Turn Context (`prompt.submit` `e.context`) + Agent Wake OS notifications**, and file/upvote upstream requests on `anthropics/claude-code` for:
     - Live UI rendering of idle `$.prompt.submit` turns (`#96336`),
     - Reliable Desktop `ui_attach` / `session.attach` and spare-session mod loading (`#108580`, `#106118`, `#110277`),
     - Syncing Desktop composer draft state to `$.prompt.read()` (or a `hasDraft` guard on `$.prompt.submit`),
     - A supported API to resume and wake a specific closed local Desktop Code-tab conversation by session ID (or Desktop support for MCP Channels per `#110364`).
```
