# Codex CLI Wake Capabilities Investigation (AW-05)

**Issue:** [rwjblue/agent-wake#12](https://github.com/rwjblue/agent-wake/issues/12)  
**Scope:** Codex CLI only (`@openai/codex@0.177.4`, upstream release tag `rust-v0.177.4` at commit `50c90d2e9294930c2a5ee77eb106498f1e2a096e`). Codex Desktop (including `/app` writer handoff or separate source audits such as `709e721f`) and ChatGPT Desktop are explicitly out of scope.

---

## 1. Executive Summary

### Headline Verdict

The assumption that stock Codex CLI is an isolated single-process terminal loop with no external wake surface is **no longer true as of `codex-cli 0.177.4`**.

1. **Stock Codex CLI TUI runs against a shared local `app-server` daemon by default** (`daemon_auto_start` is `stable` and `true`, and `tui_app_server` is permanent). A plain `codex` invocation starts or attaches to `$CODEX_HOME/app-server-control/app-server-control.sock` speaking WebSocket JSON-RPC 2.0 over a Unix domain socket.
2. **Same-chat idle wake works on stock Codex CLI today**, via either:
   - a **direct `app-server` JSON-RPC connection** (`unix://`, `ws://`, or `stdio://`) attached to the shared daemon or an owned `codex app-server`, or
   - the first-party **`codex queue --thread <UUID> --message <TEXT>`** command.
3. **Closed-session resume requires a running `app-server` (or `--remote`) — `codex queue --resume` does NOT start a daemon.** When no daemon is running, `codex queue --resume` falls back to a short-lived embedded app-server, **parks the message in `state_5.sqlite`**, prints `Warning: message was queued, but could not resume thread <UUID>: start a local daemon or specify a server with --remote`, exits `0`, and sends `0` model requests; the parked message then auto-drains on a later unrelated `thread/resume` reopen (observed in Probe 3A). Exact closed-session resume executes immediately only when a daemon/server is already running (via `thread/resume` or `codex queue --resume`) or via standalone `codex exec resume <UUID>` (which immediately rejects human approval requests).
4. **Even `codex --no-daemon` (embedded TUI) wakes externally within ≤10 seconds** when `codex queue` writes to `state_5.sqlite`, because `QueuedItemService::watch_external_messages` polls SQLite `PRAGMA data_version` every 10 seconds for loaded threads (observed in Probe 5c).
5. **Hard safety prohibitions and protocol gaps** that any Agent Wake Codex adapter must enforce:
   - **NEVER park `wake_if_open` messages in a closed host queue:** writing to `queued_items` while a thread is `notLoaded` (or when no daemon is running) leaves an unguarded message in SQLite that auto-drains into an unsolicited model turn when the user later reopens the thread (Probe 3A).
   - **NEVER drain unrelated queued items on an authorized closed-session resume:** `thread/resume` and `codex queue --resume` auto-drain **all** items queued on that thread (Probe 3B). Before authorizing a closed-session resume, the adapter must check `thread/queue/list` and refuse (or require explicit operator disposition) if any pre-existing items are present.
   - **NEVER treat `thread/read` (`status === "idle"`) followed by `turn/start` as atomic:** between the read and `turn/start`, a human or another client can start a turn, and `turn/start` calls `start_or_steer_turn`, silently **steering** the active turn instead of rejecting (Probe 2A).
   - **A loaded thread outlives `thread/unsubscribe`:** after a TUI detaches, the thread stays `idle` (loaded) for `thread_unload_delay_secs` and will execute external wakes with **zero UI subscribers attached** (Probe 2E). `thread.status.type === "idle"` is therefore **not** proof that a live human view is currently open.
   - **No unsent-draft protection:** the server/daemon has no visibility into the TUI's local composer buffer. In our exploratory PTY fixture test (Probe 5b), external `codex queue` started a model turn immediately while unsent text sat in the composer (the TUI preserved the draft text intact rather than clobbering or auto-sending it, but the turn ran concurrently).
   - **Keep `requiredHumanApproval: false` on the adapter:** never advertise `requiredHumanApproval: true`, or Codex can route `HumanCommand` approvals to a headless adapter instead of a human UI.
   - **`thread/queue/*` is gated behind `experimentalApi`** (`-32600` for stable-only clients) and has **no server-side idempotency on `clientUserMessageId`** (`MAX_QUEUE_ITEMS = 100`).
   - **No external passive-notice API for stock TUI**, and **hooks, `notify`, MCP, and plugins cannot wake an idle thread**.

### Strongest Recommended Architecture

Use a **Codex `app-server` adapter** attaching to the shared local daemon control socket (`unix://$CODEX_HOME/app-server-control/app-server-control.sock`) — or an owned `codex app-server --listen unix://...` / `ws://...` for headless or `codex --remote` sessions — paired with:
- **Strict pre-dispatch checks & non-steering delivery:** initialize with `requiredHumanApproval: false` and `experimentalApi: true` (feature-detected). For `wake_if_open`, verify an attached live session (never park into `notLoaded` threads or an absent daemon). Prefer `thread/queue/add` on an already-loaded active/idle session (guarded by Agent Wake's single-flight lease and idempotency key) rather than non-atomic `thread/read`→`turn/start`. For authorized closed-session resume, start or target an owned/running `app-server`, inspect `thread/queue/list` first, refuse if non-empty, then `thread/resume` and dispatch.
- **Correlated host confirmation (not implicit ACK):** subscribe to `turn/started`, `item/started`, `error`, and `turn/completed`, and require matched turn/marker evidence and `status === "completed"` for wake confirmation/suppression. Never advance inbox `ACK` on host events or treat RPC acceptance / `codex queue` exit `0` as confirmation.
- **Pull & next-turn context fallbacks:** read-only (`annotations.readOnlyHint: true`) MCP tool for on-demand pull, and optional trusted `SessionStart` / `UserPromptSubmit` hooks (`hooks.state.<key>.trusted_hash`) for next-turn context injection when immediate unsolicited wake is undesirable.

---

## 2. Environment, Versions, and Primary Sources

### Experimental Environment

| Item | Value |
|---|---|
| OS / Kernel | `Linux 6.12.115+ x86_64` |
| Node.js / npm | `v22.24.0` / `10.9.9` |
| Python | `3.x` (stdlib `pty` for exploratory PTY TUI fixture probe) |
| Codex CLI binary | `@openai/codex@0.177.4` (`codex-cli 0.177.4`) |
| Upstream source snapshot | [`openai/codex` release tag `rust-v0.177.4`](https://github.com/openai/codex/tree/50c90d2e9294930c2a5ee77eb106498f1e2a096e), commit `50c90d2e9294930c2a5ee77eb106498f1e2a096e` (released `2026-12-12T21:59:07Z`) — binary and source audit both pinned to this release |
| Provider harness | Local `127.0.0.1` OpenAI Responses API SSE mock (`experiments/codex/mock-responses.mjs`, `requires_openai_auth = false`, zero credentials/spend) |

### Primary Documentation Checked

- [Codex App Server](https://developers.openai.com/codex/app-server/)
- [Codex Hooks](https://developers.openai.com/codex/hooks)
- [Codex Plugins](https://developers.openai.com/codex/plugins)

### Key Upstream Source Citations (`50c90d2e9294930c2a5ee77eb106498f1e2a096e`)

- **Default shared daemon & exclusions:** `codex-rs/tui/src/startup_orchestration.rs:663-779`, `codex-rs/app-server-transport/src/transport/mod.rs:56-73`, `codex-rs/tui/src/daemon_startup_tests.rs:380`
- **Stock `codex queue` CLI & embedded `--resume` refusal (never auto-starts daemon):** `codex-rs/tui/src/session_queue_commands.rs:34-155`, `codex-rs/tui/src/session_archive_commands.rs:227-297`
- **Queue protocol experimental gate:** `codex-rs/app-server-protocol/src/protocol/common.rs:675` (`#[experimental("thread/queue/add")]`)
- **Queue service, 10s SQLite watcher, `Interrupted` suppression, dispatch:** `codex-rs/ext/queue/src/service.rs:130-235`, `:304-327`, `:520-599`, `:645-675`
- **SQLite queue storage (no dedup, `MAX_QUEUE_ITEMS = 100`):** `codex-rs/state/src/runtime/queued_items.rs:36-107`, `codex-rs/state/src/lib.rs:127`
- **`turn/start` start-or-steer behavior:** `codex-rs/app-server/src/request_processors/turn_processor.rs:805-859`
- **Approval routing, `requiredHumanApproval`, reconnect replay:** `codex-rs/app-server/src/outgoing_message.rs:535-650`, `:1204-1207`, `codex-rs/app-server/src/request_processors/initialize_processor.rs:141`, `codex-rs/app-server/src/request_processors/thread_lifecycle.rs:1376`, `codex-rs/tui/src/app_server_connection.rs:35`
- **Hook trust RPC (`hooks/list`, `config/batchWrite` `hooks.state.<key>.trusted_hash`):** `codex-rs/tui/src/hooks_rpc.rs:31-106`, `codex-rs/app-server-protocol/src/protocol/common.rs:1005-1009`, `:1640-1645`
- **Backpressure overload error code:** `codex-rs/app-server/src/error_code.rs:7` (`OVERLOADED_ERROR_CODE = -32001`)
- **MCP notification handling & hosted-only event streams:** `codex-rs/rmcp-client/src/logging_client_handler.rs`, `codex-rs/app-server/src/request_processors/mcp_event_stream.rs:53`

---

## 3. Capability Matrix by Surface

Classification key:
- **observed** — verified experimentally in this VM against `codex-cli 0.177.4` (`50c90d2e`) on the local mock provider via strict zero-keystroke `experiments/codex/probe.mjs` (or noted explicitly where from the exploratory PTY fixture probe `experiments/codex/pty-tui-probe.py`).
- **documented only** — supported by official docs and/or upstream `50c90d2e` source inspection, not executed live in this VM.
- **unsupported** — verified absent or explicitly rejected in `codex-cli 0.177.4` source and/or experiment.
- **unknown** — cannot be established without live OpenAI-hosted backend / interactive human TUI `/hooks` review / non-Linux host.

| Surface | Pull | Passive notice | Next-turn context | Same-chat idle wake | Exact closed-session resume | Host confirmation | Strongest safe fallback |
|---|---|---|---|---|---|---|---|
| **Stock Codex CLI TUI (default `daemon_auto_start = true`)** | **observed** (MCP tool / shell CLI, Probe 4A) | **unsupported** (no external status/banner push RPC) | **observed** on `app-server` with persisted `hooks.state` trust hash (Probe 4D); interactive TUI `/hooks` UX **unknown** | **observed** (`codex queue` / daemon `unix://` RPC wakes live idle thread, Probes 1A–1B & 5a; *does not guard unsent draft*, exploratory PTY Probe 5b) | **observed** only while a daemon is already running (`thread/resume` or `codex queue --resume`, Probe 3B); **unsupported** via `codex queue --resume` when no daemon is running (Probe 3A) | **observed** (daemon `turn/started`, `item/started`, `turn/completed` with matched marker; *not* CLI exit code) | Attach adapter (`requiredHumanApproval: false`) to `$CODEX_HOME/app-server-control/app-server-control.sock`; never park `wake_if_open` when `notLoaded` |
| **Stock Codex CLI TUI (`--no-daemon` / daemon-excluded embedded mode)** | **observed** (MCP / shell) | **unsupported** | **observed** on trusted `app-server` (Probe 4D); interactive TUI `/hooks` UX **unknown** | **observed** (`codex queue` writes SQLite; TUI's `watch_external_messages` wakes idle thread within ≤10s, Probe 5c; *refused if a local daemon socket exists*) | **unsupported** via `codex queue --resume` (does **not** start a daemon; warns, exits `0`, parks in SQLite until later reopen, Probe 3A). Standalone `codex exec resume <ID>` works with human-approval rejection caveat (Probe 3D) | **unsupported** from external caller (no shared RPC stream to observe embedded turn events; only legacy `notify` / `Stop` hook on turn exit) | Avoid daemon-excluding flags (`-p`, non-feature `-c`, `--no-daemon`, `--dangerously-bypass-hook-trust`) or use `codex --remote` |
| **Stock CLI `codex queue` / `codex queue --resume`** | **unsupported** (write-only CLI) | **unsupported** | **unsupported** (injects a user turn, not hidden developer context) | **observed** (enqueues + wakes loaded idle thread; suppressed if `Interrupted`; does not steer busy turns, Probes 1A, 2A–2B) | **observed** ONLY when a daemon is already running or `--remote` is passed (drains **all** queued items on thread, Probe 3B). When no daemon is running, **unsupported**: does not start a daemon, warns, exits `0`, parks in SQLite (Probe 3A) | **unsupported** alone (exit `0` only means enqueued in SQLite — even when `--resume` failed with warning!) | Prefer direct `app-server` RPC with pre-flight `thread/read` + `thread/queue/list` checks and live notification subscription |
| **Stock CLI `codex exec` / `codex exec resume <ID>`** | **observed** (MCP / shell) | **unsupported** | **observed** when hooks are trusted via persisted `hooks.state` (Probe 4D) | **unsupported** (spawns a separate headless process; does not wake an existing live TUI) | **observed** (preserves exact thread UUID, Probe 3D; **caveat:** immediately rejects human approval requests) | **observed** (`--json` event stream on stdout + process exit code) | Use owned/daemon `thread/resume` when interactive approvals or live TUI sharing are needed; reserve `exec resume` for strictly non-interactive wakes |
| **Owned `codex app-server` (`unix://`, `ws://`, `stdio://`) + `codex --remote`** | **observed** (MCP / shell, Probe 4A) | **unsupported** in stock TUI; **documented only** in a custom UI client | **observed** (trusted hooks via `hooks/list` + `config/batchWrite`, Probe 4D) | **observed** (`thread/queue/add` [experimental] or `turn/start` [stable, **non-atomic** — can steer if busy]; full A/B isolation, Probes 1A–1B, 2A) | **observed** (`thread/resume` preserves exact UUID and replays parked `waitingOnApproval` requests; **must check `thread/queue/list` is empty first** so unrelated items are not drained, Probes 2D, 3B) | **observed** (`turn/started`, `item/started`, `error`, `turn/completed` with `status`, Probes 1A, 2A, 4C) | Primary integration target for managed headless wakes and `codex --remote` sessions |
| **Codex `hooks` (`~/.codex/hooks.json` / `.codex/hooks.json`)** | **observed** (trusted hook script can pull local Agent Wake inbox) | **unsupported** (no idle UI surface) | **observed** on `app-server` after persisting `hooks.state.<key>.trusted_hash` via `config/batchWrite` (Probe 4D, zero trust bypass); untrusted hooks verified blocked (`0` invocations); interactive TUI `/hooks` approval UX **unknown** | **unsupported** (strictly reactive; `Stop` with `decision: "block"` only continues an already-active turn, Probe 4D) | **unsupported** | **observed** (`PreModelRequest` / `Stop` fire on trusted turns; `UserPromptSubmit` block aborts before HTTP, Probe 4D) | Use for pull-on-next-turn context injection; require documented trust-hash setup (never `--dangerously-bypass-hook-trust`) |
| **Legacy `notify = [...]` (`config.toml`)** | **unsupported** | **unsupported** (outbound OS notifier only) | **unsupported** | **unsupported** | **unsupported** | **observed** (fires outbound with `type: "agent-turn-complete"` after turn finishes, Probe 4A) | Optional lightweight completion callback when no persistent `app-server` subscriber is running |
| **MCP servers (`config.toml`) & Plugins** | **observed** (agent calls `readOnlyHint: true` `mcp__<server>` tool on demand; unannotated tools require approval, Probe 4A) | **unsupported** | **unsupported** (no passive prompt injection; plugins can bundle hooks for next-turn context) | **unsupported** (unsolicited `notifications/message`, `resources/updated`, `tools/list_changed` yield `0` model requests and `0` app-server notifications, Probe 4B; `mcpServer/eventStream/start` is restricted to `CODEX_APPS_MCP_SERVER_NAME`) | **unsupported** | **unsupported** | Expose Agent Wake inbox as a read-only (`readOnlyHint: true`) MCP tool for pull mode; do not rely on MCP server push for idle wake |

---

## 4. Detailed Findings by Capability

### 4.1 Pull

- **Observed (Probe 4A, zero-keystroke):** Configured a local stdio MCP server (`experiments/codex/mock-mcp.mjs`) exposing `wake_inbox_read`. Codex advertised it as a namespaced tool (`mcp__wake_probe`) to the model and executed `tools/call` cleanly when invoked.
- **Permission nuance observed:** When `wake_inbox_read` lacked MCP `annotations` (`readOnlyHint: true, destructiveHint: false, openWorldHint: false`), Codex rejected the call under `approvalPolicy: "never"` with `MCP tool call requires approval, but approval policy is never`. Marking pull tools read-only (or configuring explicit `approval_mode = "approve"`) is required for frictionless autonomous pull.
- **Alternative:** A shell command / skill (`agent-wake inbox ...`) also works wherever command execution is allowed.

### 4.2 Passive Notice

- **Unsupported in stock Codex CLI TUI.** Neither the stable nor experimental `app-server` protocol exposes an RPC for an external service to display a passive unread badge, status-bar pill, or non-interrupting toast in an already-running `codex` TUI.
- **Prohibition:** Do **not** use `codex queue` without `--resume` as a "silent parking" substitute for passive notice: on an open idle thread it immediately wakes the model, and on a closed thread it parks a queued user turn in SQLite that auto-drains into an unsolicited turn on later reopen (Probe 3A).
- **Strongest safe fallback:** Pair passive out-of-band OS notifications (or terminal bell/desktop notify from Agent Wake) with trusted `UserPromptSubmit` / `SessionStart` hook injection so the next human-initiated turn sees pending items.

### 4.3 Next-Turn Context (Documented Trust Path vs Bypass Separation)

- **Observed on `app-server` with documented trust hash (Probe 4D, zero trust bypass):**
  1. Installed `SessionStart`, `UserPromptSubmit`, `PreModelRequest`, and `Stop` hooks in `$CODEX_HOME/hooks.json` without `--dangerously-bypass-hook-trust`.
  2. Verified via `hooks/list` that all 4 hooks reported `trustStatus: "untrusted"`, and ran a control turn confirming **`0` hook invocations** (`hooksFiredWhileUntrusted: 0`).
  3. Persisted `hooks.state.<key>.trusted_hash = currentHash` via stable `config/batchWrite` (`codex-rs/tui/src/hooks_rpc.rs:64-98`, the exact RPC invoked by Codex TUI `/hooks`). Verified `hooks/list` transitioned all 4 hooks to `trustStatus: "trusted"`.
  4. On a fresh thread in the **same normal (non-bypass) `app-server`**, both `SessionStart` and `UserPromptSubmit` injected `hookSpecificOutput.additionalContext` into `<developer>` messages sent to the mock Responses provider, `UserPromptSubmit` `{ decision: "block" }` aborted with `0` provider HTTP requests, and `Stop` `{ decision: "block" }` continued the active turn for a 2nd model request.
- **Scope boundary (B19):** We deliberately removed `--dangerously-bypass-hook-trust` from `probe.mjs` and do **not** promote any trust-bypassing execution as stock trusted TUI behavior (`--dangerously-bypass-hook-trust` also excludes the TUI from `daemon_auto_start` and forces embedded mode, `daemon_startup.rs:132`). While `config/batchWrite` exercises the exact persisted trust store used by `/hooks`, interactive human `/hooks` review UX inside a live stock `codex` TUI remains **unknown** and is listed as a manual operator check in Section 9.
- Hooks run synchronously in the turn/session path; a `UserPromptSubmit` hook must be fast and strictly fail-open if Agent Wake is unreachable.

### 4.4 Same-Chat Idle Wake

We tested three distinct paths on real `codex-cli 0.177.4`:

1. **Stock TUI default (`daemon_auto_start = true`) + external `codex queue` (Observed — Probe 1A & PTY Probe 5a):**
   - Plain `codex` automatically started the shared background daemon and bound `$CODEX_HOME/app-server-control/app-server-control.sock` (zero PTY keystrokes in Probe 5a).
   - External `codex queue --thread <A> --message <MARKER>` connected to that daemon, woke live idle thread `A`, sent 1 HTTP request containing `<MARKER>` to the provider, streamed `turn/started` + `turn/completed` (`status: "completed"`) to connected subscribers, and emitted **0 turns / 0 notifications** on sibling thread `B` in the same git workspace.
2. **Direct `app-server` Client 2 calling `turn/start` on shared daemon (Observed — Probe 1B):**
   - A second independent WebSocket client (`requiredHumanApproval: false`) connected to the same daemon socket and called stable `turn/start` on idle thread `A`.
   - Thread `A` executed the turn with matched marker `WAKE_MARKER_TURN_A2` (`status: "completed"`), streamed `turn/started` + `turn/completed` to Client 1 (subscribed), sent `0` turn notifications to unsubscribed Client 2, and sent `0` notifications to thread `B`.
   - **Important non-atomicity caveat:** `thread/read` (`idle`) followed by `turn/start` is **not atomic** — if a turn starts in between, `turn/start` **steers** the active turn (Probe 2A).
3. **Stock TUI with `--no-daemon` (embedded mode) + external `codex queue` (Observed — PTY Probe 5c, zero PTY keystrokes):**
   - With `codex --no-daemon`, no daemon socket was created.
   - Running `codex queue --thread <A> --message <MARKER>` wrote into `state_5.sqlite` via a short-lived embedded app-server.
   - The running embedded TUI's `QueuedItemService::watch_external_messages` loop (`codex-rs/ext/queue/src/service.rs:130-160`) detected the SQLite `PRAGMA data_version` change and woke idle thread `A` after **`9.17s`** (10-second `tokio::time::interval`).
   - **Exclusions:** `codex queue` refuses `--no-daemon` directly (`session_queue_commands.rs:40-44`) and refuses to write via an embedded app-server if a local daemon socket already exists (`session_queue_commands.rs:49-58`).

#### Unsent Composer Draft Behavior (Exploratory PTY Fixture Finding — Probe 5b)

> **Test-constraint note (B19):** Issue #12 prohibits keystroke-driven wake transports. In Probe 5b (`experiments/codex/pty-tui-probe.py`), the **wake transport itself is strictly zero-keystroke** (`codex queue` over the daemon Unix socket). However, the script writes terminal bytes (`UNSENT_USER_DRAFT_XYZ` and `\r`) to the PTY master solely as **fixture setup/control** to simulate a human operator typing an unsent draft and later submitting it. Because it injects PTY bytes for fixture control, we classify Probe 5b as an **exploratory PTY fixture test** (not a strict zero-keystroke compliance probe); Section 9 gives the manual operator check for strict verification.

In Probe 5b against stock `codex` TUI:
1. Seeded thread `A` and waited for idle.
2. Simulated a human typing `UNSENT_USER_DRAFT_XYZ` into the TUI composer without pressing Enter (verified `0` provider requests).
3. Triggered an external zero-keystroke wake via `codex queue --thread <A> --message EXTERNAL_WAKE_WITH_DRAFT`.
4. **Observed:**
   - `externalWakeRanImmediatelyDespiteDraft: true` — Codex **immediately started and completed** the external wake turn while unsent text sat in the composer. The daemon/server has no knowledge of local TUI composer state.
   - `draftAccidentlySentDuringWake: false` — The draft was **not** merged into or sent with the wake turn.
   - `draftPreservedAndSubmittedOnLaterEnter: true` — Pressing Enter afterward submitted the exact preserved text `UNSENT_USER_DRAFT_XYZ` as its own separate turn.

**Implication:** Because stock Codex TUI is draft-blind from the server side, an external wake adapter **cannot tell whether a human is mid-draft**. Default interactive sessions to passive / pull / next-turn hooks unless the user explicitly opts into draft-blind immediate wake for Codex.

#### Negative Results for Idle Wake

- **MCP unsolicited push (Observed — Probe 4B):** `mock-mcp.mjs` emitted `notifications/message`, `notifications/resources/updated`, and `notifications/tools/list_changed` while idle. Result: **`0` model requests** and **`0` app-server notifications**. In source (`codex-rs/rmcp-client/src/logging_client_handler.rs`), these are logged or bump a tool-list revision counter only. `mcpServer/eventStream/start` (`codex-rs/app-server/src/request_processors/mcp_event_stream.rs:53`) rejects every server name except `CODEX_APPS_MCP_SERVER_NAME`.
- **Hooks (Observed — Probe 4D):** `Stop` with `decision: "block"` caused a 2nd model request **only as continuation of an already-active turn**; no hook fires while idle.
- **Legacy `notify` (Observed — Probe 4A):** Strictly outbound after `agent-turn-complete`.
- **Plugins (Documented only):** Plugins bundle skills, MCP servers, and hooks; they introduce no background idle-wake primitive beyond those underlying surfaces.

### 4.5 Exact Closed-Session Resume & Cold-Queue Prohibitions

Closed-session behavior depends critically on **whether an `app-server` daemon is already running**:

1. **NO daemon running — `codex queue --resume` does NOT start a daemon (Observed — Probe 3A; source `session_archive_commands.rs:285-297`, `session_queue_commands.rs:84-90,146-151`):**
   - `codex queue` only probes for an existing `$CODEX_HOME/app-server-control/app-server-control.sock`; it never auto-starts a daemon.
   - With no daemon running, `codex queue --thread <A> --message COLD_NO_DAEMON_RESUME_MARKER --resume`:
     - fell back to an embedded app-server and persisted the item into `state_5.sqlite` (`parkedCountBeforeReopen: 1`),
     - printed `Warning: message was queued, but could not resume thread <A>: start a local daemon or specify a server with --remote` to stderr,
     - **still exited `0`**, created **no daemon socket** (`daemonStartedByColdQueueResume: false`), and sent **`0` model requests**.
   - When an `app-server` later started and a client called plain `thread/resume` (simulating a human reopening thread `A`), **`COLD_NO_DAEMON_RESUME_MARKER` automatically drained and executed as a live model turn** (`parkedItemDrainedOnReopen: true`, `reopenTurnStatus: "completed"`).
   - **Hard prohibition:** **NEVER park `wake_if_open` messages in a closed host queue** (via `codex queue` or `thread/queue/add` on an unloaded thread or absent daemon). Doing so silently turns a skipped `wake_if_open` attempt into a surprise unsolicited turn on future reopen.
2. **Daemon already running — `turn/start` fails when `notLoaded` (Observed — Probe 3B):**
   - Calling stable `turn/start` on an unloaded thread returns JSON-RPC `-32600: "thread not found: <UUID>"`.
3. **Daemon already running — `codex queue` without `--resume` parks silently (Observed — Probe 3B):**
   - Persists to `state_5.sqlite` (`queuedCountWhileClosed: 1`), leaves thread `notLoaded`, sends **`0` model requests**.
4. **Daemon already running — `codex queue --resume` / `thread/resume` drains ALL queued items (Observed — Probe 3B):**
   - With `UNRELATED_PRIOR_QUEUED_MARKER` already parked in `queued_items`, running `codex queue --thread <A> --message AUTHORIZED_RESUME_WAKE_MARKER --resume` resumed `A` on the daemon and drained **both** `UNRELATED_PRIOR_QUEUED_MARKER` (`drainedUnrelatedPriorItem: true`) and `AUTHORIZED_RESUME_WAKE_MARKER` (`drainedAuthorizedResumeItem: true`), leaving `B` untouched.
   - **Hard prohibition:** **NEVER drain unrelated items on an authorized closed-session resume.** Before calling `thread/resume` for an authorized closed-session wake, the adapter MUST inspect `thread/queue/list` and refuse (or require explicit operator disposition) if any queued items already exist on that thread.
5. **Owned `app-server` `thread/resume` + dispatch (Observed — Probes 1C, 2D, 3A–3B):**
   - When Agent Wake owns (or attaches to a running) `codex app-server`, `thread/resume` preserves exact UUID `A`, replays any parked `waitingOnApproval` requests, and streams full turn notifications.
6. **Standalone `codex exec resume <A> <PROMPT>` (Observed — Probe 3D):**
   - Resumes exact thread `A` without a running daemon, preserves thread ID `A`, and sends the prompt. **Critical caveat observed:** when the resumed turn triggers a command requiring approval, `codex exec` prints `Warning: codex exec immediately rejects approval requests` and cannot park/wait for interactive human approval.

### 4.6 Host Confirmation (Message Accepted vs Request Started; Distinct from ACK)

**Rules:**
1. Never treat `codex queue` exit `0` (which even returns `0` when `--resume` warns and fails to resume!), `thread/queue/add` success, or `turn/start` response `{ turn: { status: "inProgress" } }` as confirmation that the model turn started or succeeded.
2. Host confirmation updates Agent Wake **wake confirmation / duplicate suppression** state only — **never** implicitly advance inbox `ACK` (`acked_at`) on host turn events, hooks, or provider completions.

Experimental proof (Probes 4C & 4D):
- **Hook-blocked before HTTP (Probe 4D, trusted hook, no bypass):** `UserPromptSubmit` returning `{ decision: "block" }` aborted before any provider request (`modelRequestsWhenUserPromptSubmitBlocked: 0`).
- **`turn/start` returns `inProgress`, then fails on provider HTTP 500 (Probe 4C):**
  - RPC response returned `{ turn: { id: "<T>", status: "inProgress" } }`.
  - Observed notification sequence:
    `warning` → `thread/status/changed` (`active`) → `turn/started` → `item/started` → `item/completed` → `thread/status/changed` (`idle`) → `error` → `thread/readState/changed` → `turn/completed` (`status: "failed"`).

**Confirmation ladder for Codex (diagnostic / wake suppression only, never inbox ACK):**

| Stage | Signal | Meaning |
|---|---|---|
| Enqueued | `thread/queue/add` result (`queuedSubmission.id`) or `codex queue` exit `0` | Durable in `state_5.sqlite` only; thread may be `notLoaded`, busy, `Interrupted`, or have no running daemon. **Not confirmation.** |
| Host turn started | `turn/started` notification correlated to target `threadId` + `turn.id` | Turn entered core execution (may still fail on provider error or hook block). |
| Provider boundary crossed | Trusted `PreModelRequest` hook (if installed) or assistant/tool `item/started` correlated to turn | Request reached model pipeline. |
| Terminal turn settlement | `turn/completed` (`status: "completed" \| "failed" \| "interrupted"`) correlated to turn/marker | Authoritative host turn outcome for lease release / retry / dead-letter diagnostics. Does **not** ACK inbox items. |

---

## 5. Thread Identity, Persistence, and Isolation

All findings below were **observed** in Probes 1 and 3:

- **Identifier format:** UUIDv7 (`ThreadId`), e.g. `01a28002-184e-7ef1-b4f4-feb7d44f2c4a`.
- **Storage scope:** Scoped per `CODEX_HOME` directory (`state_5.sqlite` + `sessions/` JSONL rollouts + `app-server-control/app-server-control.sock`). Different `CODEX_HOME` paths are isolated.
- **Same-workspace multi-thread isolation:** Two saved threads (`A` and `B`) in the same git working tree maintained distinct UUIDs. Waking `A` via `codex queue`, `turn/start`, `codex queue --resume`, and `codex exec resume` produced **0 turns and 0 notifications** on `B`.
- **Identity across resume:**
  - `thread/resume({ threadId: A })` → `thread.id === A`.
  - `codex exec resume A ...` → `thread.started` with `thread_id === A`.
- **Identity across fork:**
  - `thread/fork({ threadId: A })` → new UUIDv7 (`forkedId !== A`) with `thread.forkedFromId === A`.
  - `codex exec fork A ...` → new UUIDv7 (`execForkedThreadId !== A`).
- **Implication for Agent Wake:** Key bindings by `(codex_home, thread_id)`. Do **not** auto-inherit wake bindings onto forked threads (`forkedFromId !== null`) unless explicitly opted in.

---

## 6. Concurrency, Detach, Approvals, Cancellation, and Failure Modes

### 6.1 Busy Thread Concurrency & Non-Atomicity (`turn/start` vs `thread/queue/add`)

| Mechanism | Behavior while thread is busy (Observed — Probe 2A) | Idempotency | Protocol stability |
|---|---|---|---|
| `turn/start` | Calls `thread.start_or_steer_turn` (`turn_processor.rs:805`) and **steers the active turn**, returning the **same** `turn.id` (verified with matched `SLOW_HOLD_BUSY` and `STEER_WHILE_BUSY_MARKER_2A` provider requests) | None (steers mid-turn) | **Stable** |
| `thread/queue/add` | Persists to SQLite `queued_items` without steering; auto-dispatches as a **new** `turn.id` with `status: "completed"` and exact matched marker `QUEUED_WHILE_BUSY_MARKER_2A` once the active turn completes (`turn_trigger: "queue"`) | **None** — verified two calls with identical `clientUserMessageId` created **2 separate queued items** (`queued_items.rs:96` mints a fresh UUIDv7 every insert) | **Experimental** (`requires experimentalApi capability`) |

- **Non-atomicity prohibition:** Because `turn/start` steers whenever a turn is active, **`thread/read` (`status === "idle"`) followed by `turn/start` is NOT atomic** and cannot prevent accidental steering under concurrent human/client input.
- **Queue capacity & delivery semantics (source-verified):** Hard cap of **`MAX_QUEUE_ITEMS = 100`** per thread (`codex-rs/state/src/lib.rs:127`, `queued_items.rs:93`). `QueuedItemService::dispatch_if_idle` (`service.rs:543-558`) deletes the SQLite row only **after** `start_turn_if_idle` returns `Started` (at-least-once across a crash in that window).

### 6.2 Loaded Thread Outliving Unsubscribe / Detach Before Send (Observed — Probe 2E)

- After Client 1 (the only subscriber) called `thread/unsubscribe` on thread `A` (with `thread_unload_delay_secs = 2`):
  - `thread/read` immediately reported `status: { "type": "idle" }` (`threadOutlivedUnsubscribe: true`).
  - An external `thread/queue/add` sent immediately after detach **executed as a live model turn with zero UI subscribers attached** (`wakeExecutedWithZeroSubscribers: true`).
  - Only after `thread_unload_delay_secs` elapsed with no activity did `thread/read` transition to `status: { "type": "notLoaded" }`.
- **Implication:** For `wake_if_open`, checking `thread.status.type === "idle"` on the daemon is **not sufficient** to prove a live human TUI is currently viewing the thread — a recently detached thread stays loaded and `idle` until `thread_unload_delay_secs` expires.

### 6.3 Cancellation / Interrupt Suppression & Reopen (Observed — Probes 2B & 3C)

- Calling `turn/interrupt` completes the active turn with `status: "interrupted"` and sets `AgentStatus::Interrupted`.
- While loaded and `Interrupted`, `QueuedItemService::wake_if_loaded` (`service.rs:586`) and `on_thread_idle` (`service.rs:660`) **suppress automatic queue dispatch** (`modelRequestsDuringInterruptHold: 0`, Probe 2B). Explicit `thread/queue/start` dispatched the held item with matched marker `QUEUED_AFTER_INTERRUPT_MARKER` and `status: "completed"`.
- **Across daemon restart + `thread/resume` reopen (Observed — Probe 3C):** When an interrupted thread with a parked item (`QUEUED_WHILE_INTERRUPTED_PRE_REOPEN`) was unloaded by a daemon restart and later reopened via `thread/resume`:
  - `thread/resume` reported `thread.status: { "type": "idle" }`, **yet auto-dispatch remained suppressed** (`parkedItemAutoDrainedAfterRestartAndResume: false`, `queueRemainingAfterInterruptedReopen: 1`; also confirmed over a 12-second window past the 10-second `watch_external_messages` interval).
  - **Implication:** `ThreadStatus` does **not** expose `Interrupted` as a distinct wire variant (`status.type` still reads `"idle"`), even though Codex's internal `AgentStatus::Interrupted` hold persists across reload. Agent Wake must track `turn/completed` (`status: "interrupted"`) explicitly and treat it as a human pause — never blindly call `thread/queue/start` to override a cancel.

### 6.4 Pending Approvals & Multi-Client Routing (Observed — Probes 2C & 2D)

- **Dual subscribed clients (Probe 2C):** Both subscribed clients (C1 and C2) received `item/commandExecution/requestApproval` (`kind: "command"`). Declining from C1 broadcast `serverRequest/resolved` to C2. External `codex queue` while approval was pending waited until the approval turn completed, then dispatched as a new turn with matched marker `WAKE_DURING_APPROVAL_MARKER` (`status: "completed"`).
- **Zero-subscriber disconnect / reconnect replay (Probe 2D):** A turn triggering command approval with 0 subscribers parked in `{ type: "active", activeFlags: ["waitingOnApproval"] }`. On reconnect + `thread/resume`, the server replayed the pending approval (`replay_requests_to_connection`, `outgoing_message.rs:643`), and resolving it completed cleanly.
- **Human-only approvals (`HumanCommand`, source-verified):** Requests flagged `requires_human_approval` (`outgoing_message.rs:1204-1207`) only route to connections initialized with `experimentalApi: true` AND `requiredHumanApproval: true` (`initialize_processor.rs:141`), which `codex-tui` sets (`tui/src/app_server_connection.rs:35`) and `codex exec` does not. **Agent Wake's adapter MUST ALWAYS keep `requiredHumanApproval: false`.**

### 6.5 Transport, Ownership, Backpressure, and Daemon Exclusions

- **Control socket path:** `$CODEX_HOME/app-server-control/app-server-control.sock` (`unix://` WebSocket JSON-RPC 2.0). Placing `CODEX_HOME` directly under `/tmp` emits a non-fatal stderr warning about PATH helper aliases; normal `CODEX_HOME` paths (e.g. `~/.codex`) do not.
- **TCP WebSocket (`codex app-server --listen ws://127.0.0.1:PORT`) + `codex --remote` (documented only / source-verified):** Supports `--ws-auth` bearer token auth and bounded queues returning JSON-RPC **`-32001` (`OVERLOADED_ERROR_CODE`)** (`error_code.rs:7`) under backpressure; clients should apply exponential backoff with jitter.
- **Daemon auto-start exclusions (source-verified, `startup_orchestration.rs:663-779`, `daemon_startup.rs:132`, `daemon_startup_tests.rs:380`):** Stock `codex` falls back to embedded mode (no shared control socket) when launched with `--no-daemon`, `-p`/`--profile`, non-feature `-c` overrides, `--strict-config`, `--dangerously-bypass-hook-trust`, `CODEX_EXEC_SERVER_URL`, WSL DrvFS `CODEX_HOME`, or elevated Windows shells.
- **Process ownership:**
  - **Stock CLI mode:** Codex owns the shared local daemon lifecycle; Agent Wake connects as an external client (`requiredHumanApproval: false`) and never kills the user's daemon.
  - **Owned headless / `codex --remote` mode:** Agent Wake (or a supervisor) owns `codex app-server --listen unix://...` (or `ws://...`), and interactive users attach with `codex --remote <ADDR>`.

---

## 7. Responsibility Split: Agent Wake Core vs Codex Adapter

| Responsibility | Generic Agent Wake Service | Codex Harness Adapter | Stock Codex CLI vs Owned `app-server` |
|---|---|---|---|
| **Event ingestion, routing, dedupe, rate-limits, quiet hours, retry/DLQ** | **Owns** | None | Agnostic |
| **Wake lease & idempotency key per `(target, event)`** | **Owns** (single in-flight wake lease per session) | Maps `(codex_home, thread_id)` to lease key; prevents duplicate `thread/queue/add` calls since Codex does not dedupe `clientUserMessageId` | Required for both |
| **Transport connection, JSON-RPC handshake, reconnect, `-32001` backoff** | None | **Owns** (`unix://` control socket discovery, optional `ws://` / `stdio://`, `experimentalApi` feature detection, **`requiredHumanApproval: false`**) | Stock CLI: attach to existing daemon socket; Owned: spawn & supervise `codex app-server` |
| **Admission policy & safety prohibitions** | Provides policy (`wake_if_open`, authorized closed resume, `respect_interrupt`) | **Owns** pre-dispatch guards: never park `wake_if_open` into `notLoaded` / absent daemon; inspect `thread/queue/list` before authorized `thread/resume` and refuse if non-empty; never treat `thread/read`→`turn/start` as atomic; respect `Interrupted` | Stock CLI `--no-daemon` has no external RPC inspection (cannot enforce `wake_if_open` safely without a daemon) |
| **Host confirmation (distinct from ACK)** | Tracks wake confirmation / suppression state (`enqueued` → `started` → `completed` / `failed`), never auto-ACKs inbox | **Owns** subscribing to `turn/started`, `item/started`, `error`, `turn/completed` and correlating target thread, turn ID, and marker | Requires persistent `app-server` subscription |
| **Approval routing** | None | Must keep `requiredHumanApproval: false`; surface `waitingOnApproval` to user/notifier | Stock TUI (`codex` / `codex --remote`) resolves approvals; `codex exec` rejects them |
| **Next-turn context & pull fallback** | Exposes local inbox API / CLI | Provides read-only (`readOnlyHint: true`) MCP tool and optional trusted `SessionStart`/`UserPromptSubmit` hook (`hooks.state` trust hash, never `--dangerously-bypass-hook-trust`) | Works across stock CLI and owned `app-server` |

---

## 8. Sanitized Experimental Traces & Reproducibility

All probes live in [`experiments/codex/`](../../experiments/codex/README.md), run with zero credentials and zero external network calls, enforce hard assertions, and clean up all temporary files and processes automatically.

### Commands Run

```bash
# Disposable install of codex-cli 0.177.4
mkdir -p /tmp/codex-bin
npm --prefix /tmp/codex-bin install --no-save @openai/codex@0.177.4

# Probes 1–4: strict zero-keystroke, documented hook-trust path (no --dangerously-bypass-hook-trust)
CODEX_BIN=/tmp/codex-bin/node_modules/.bin/codex node experiments/codex/probe.mjs

# Probe 5: exploratory PTY stock TUI probe (5b injects PTY bytes for human-draft fixture setup only)
CODEX_BIN=/tmp/codex-bin/node_modules/.bin/codex python3 experiments/codex/pty-tui-probe.py
```

### Sanitized Output — Probes 1–4 (`probe.mjs`, strict zero-keystroke)

```json
{
  "codexVersion": "codex-cli 0.177.4",
  "nodeVersion": "v22.24.0",
  "platform": "linux 6.12.115+ x64",
  "tempRoot": "<cleaned>",
  "probe1_2_3": {
    "initialize": {
      "codexHomeMatches": true,
      "platformOs": "linux",
      "socketPath": "app-server-control/app-server-control.sock"
    },
    "abSaved": {
      "distinctIds": true,
      "sameWorkspace": true,
      "persistedEntries": ["app-server-control", "sessions", "state_5.sqlite", "state_5.sqlite-shm", "state_5.sqlite-wal"]
    },
    "externalQueueWakeIdleA": {
      "cliExitCode": 0,
      "turnStatus": "completed",
      "modelRequestsSent": 1,
      "markerInModelRequest": true,
      "c1SawTurnStartedForA": true,
      "threadBNotifications": 0
    },
    "externalTurnStartIdleA": {
      "adapterRequiredHumanApproval": false,
      "stableClientQueueAddError": { "code": -32600, "message": "thread/queue/add requires experimentalApi capability" },
      "turnStartReturnedStatus": "inProgress",
      "c1ObservedCompletedStatus": "completed",
      "c2ReceivedTurnNotifsWithoutSubscribing": 0,
      "markerInModelRequest": true,
      "threadBNotifications": 0
    },
    "identity": {
      "resumePreservesId": true,
      "forkChangesId": true,
      "forkedFromIdMatchesOriginal": true
    },
    "busyConcurrency": {
      "turnStartSteeredActiveTurn": true,
      "duplicateClientMessageIdCreatedTwoItems": true,
      "slowTurnStatus": "completed",
      "slowMarkerMatched": true,
      "steerMarkerMatched": true,
      "queuedItemDispatchedAsNewTurn": true,
      "queuedTurnStatus": "completed",
      "queuedMarkerMatched": true,
      "queueEmptyAfterDrain": true
    },
    "interruptBehavior": {
      "interruptedTurnStatus": "interrupted",
      "queuedItemRemainedHeldAfterInterrupt": true,
      "modelRequestsDuringInterruptHold": 0,
      "explicitQueueStartStatus": "completed",
      "explicitMarkerMatched": true
    },
    "pendingApprovalDualClient": {
      "approvalKind": "command",
      "c1ReceivedApproval": true,
      "c2AlsoReceivedApproval": true,
      "c2ReceivedServerRequestResolved": true,
      "externalWakeHeldWhileApprovalPending": true,
      "approvalTurnStatus": "completed",
      "postApprovalWakeDispatchedAsNewTurn": true,
      "postApprovalWakeStatus": "completed",
      "postApprovalMarkerMatched": true
    },
    "disconnectReconnectApprovalReplay": {
      "threadStatusOnReconnect": { "type": "active", "activeFlags": ["waitingOnApproval"] },
      "pendingApprovalReplayedOnResume": true,
      "resolvedAfterReconnectStatus": "completed"
    },
    "detachBeforeSend": {
      "statusRightAfterUnsubscribe": { "type": "idle" },
      "threadOutlivedUnsubscribe": true,
      "wakeExecutedWithZeroSubscribers": true,
      "statusAfterUnloadDelay": { "type": "notLoaded" }
    },
    "coldQueueResumeNoDaemon": {
      "cliExitCode": 0,
      "daemonStartedByColdQueueResume": false,
      "stderrWarnedNeedDaemonOrRemote": true,
      "modelRequestsBeforeServerStart": 0,
      "statusBeforeReopen": { "type": "notLoaded" },
      "parkedCountBeforeReopen": 1,
      "parkedItemDrainedOnReopen": true,
      "reopenTurnStatus": "completed",
      "remainingQueueAfterReopen": 0
    },
    "closedSessionDaemonNonEmptyQueue": {
      "initialClosedStatus": { "type": "notLoaded" },
      "turnStartWhileUnloadedError": { "code": -32600, "message": "thread not found: <threadA>" },
      "queueWithoutResumeExit": 0,
      "statusAfterQueueWithoutResume": { "type": "notLoaded" },
      "modelRequestsAfterQueueWithoutResume": 0,
      "queuedCountWhileClosed": 1,
      "queueWithResumeExit": 0,
      "drainedUnrelatedPriorItem": true,
      "drainedAuthorizedResumeItem": true,
      "statusAfterQueueWithResume": { "type": "idle" },
      "remainingQueueAfterResume": 0
    },
    "interruptedReopenBehavior": {
      "modelRequestsWhileLoadedInterrupted": 0,
      "statusReportedOnReopen": { "type": "idle" },
      "parkedItemAutoDrainedAfterRestartAndResume": false,
      "queueRemainingAfterInterruptedReopen": 1,
      "reopenTurnStatus": null
    },
    "closedSessionExec": {
      "execResumeExit": 0,
      "execResumePreservedId": true,
      "execResumeMarkerSent": true,
      "execApprovalExit": 0,
      "execApprovalWarnedHumanApproval": true,
      "execForkExit": 0,
      "execForkCreatedNewId": true,
      "threadBStillUntouched": true
    }
  },
  "probe4": {
    "mcpAndNotify": {
      "mcpPullTurnStatus": "completed",
      "mcpPullModelRequests": 2,
      "mcpToolCalled": true,
      "mcpUnsolicitedNotificationsEmitted": true,
      "modelRequestsAfterUnsolicitedMcpPush": 0,
      "appServerNotificationsAfterUnsolicitedMcpPush": 0,
      "legacyNotifyInvocations": 1,
      "legacyNotifyPayloadType": "agent-turn-complete",
      "http500TurnAcceptedStatus": "inProgress",
      "http500TurnCompletedStatus": "failed",
      "http500ModelRequests": 1,
      "http500NotificationSequence": [
        "warning", "thread/status/changed", "turn/started", "item/started",
        "item/completed", "thread/status/changed", "error",
        "thread/readState/changed", "turn/completed"
      ]
    },
    "hooks": {
      "trustMechanism": "config/batchWrite hooks.state trusted_hash (no --dangerously-bypass-hook-trust)",
      "untrustedCountBefore": 4,
      "hooksFiredWhileUntrusted": 0,
      "trustedCountAfter": 4,
      "normalTurnStatus": "completed",
      "sessionStartInjectedInDeveloperContext": true,
      "userPromptSubmitInjectedInDeveloperContext": true,
      "blockedPromptTurnStatus": "completed",
      "modelRequestsWhenUserPromptSubmitBlocked": 0,
      "stopBlockTurnStatus": "completed",
      "stopBlockModelRequests": 2,
      "stopBlockContinuedActiveTurn": true,
      "observedHookEventNames": ["SessionStart", "UserPromptSubmit", "PreModelRequest", "Stop"]
    }
  }
}
```

### Sanitized Output — Probe 5 (`pty-tui-probe.py`, exploratory PTY fixture probe)

```json
{
  "stockDefaultTui": {
    "seedTurnCompleted": true,
    "daemonSocketAutoStarted": true,
    "tuiStillRunning": true
  },
  "unsentComposerDraft": {
    "queueExitCode": 0,
    "draftSentBeforeWake": false,
    "externalWakeRanImmediatelyDespiteDraft": true,
    "draftAccidentlySentDuringWake": false,
    "draftPreservedAndSubmittedOnLaterEnter": true,
    "draftSubmittedExactText": "UNSENT_USER_DRAFT_XYZ"
  },
  "embeddedNoDaemonSqliteWatch": {
    "seedTurnCompleted": true,
    "daemonSocketAbsent": true,
    "queueExitCode": 0,
    "embeddedTuiWokeViaSqliteWatcher": true,
    "elapsedSecondsToWake": 9.17
  }
}
```

---

## 9. Unknowns & Manual Local Verification Steps (Live Auth / Trusted TUI / Non-Linux)

The following behaviors remain **unknown** in this Linux cloud VM and require a live signed-in operator check (using an isolated disposable `CODEX_HOME` and approved minimal spend):

1. **Live OpenAI Responses WebSocket transport (`supports_websockets = true`) & ChatGPT/API auth retries:** Our mock provider used HTTP SSE (`supports_websockets = false`). Real-account auth refresh, remote ChatGPT thread sync (`Atlas` sessions), and server-side rate-limit retry notifications should be verified locally.
2. **Interactive stock TUI `/hooks` review & trust UX:** Probe 4D verified persisted `hooks.state.<key>.trusted_hash` via `config/batchWrite` on `app-server`, not the interactive TUI `/hooks` review prompt. Verify on a real local `codex` TUI that approving a hook in `/hooks` preserves `daemon_auto_start` and injects `additionalContext` on the next human turn.
3. **Strict no-keystroke manual draft check & live TUI visual UX:** Probe 5b injected PTY bytes to simulate human typing. Repeat manually in a real terminal (human types the draft, zero automated keystrokes) to confirm both draft preservation and visual redraw feel.
4. **macOS (`launchd`) / Windows daemon auto-start & named-pipe/socket permissions:** Verified on Linux Unix domain sockets only; `startup_orchestration.rs` has Windows-specific `DetachedLaunchRestricted` and WSL DrvFS fallback paths.

### Repeatable Local Operator Runbook (Isolated Profile, Approved Spend)

```bash
# 1. Create a disposable CODEX_HOME outside /tmp (avoids PATH-alias warning)
export TEST_CODEX_HOME="$HOME/.codex-aw-probe"
mkdir -p "$TEST_CODEX_HOME"
cp "$HOME/.codex/auth.json" "$TEST_CODEX_HOME/auth.json" 2>/dev/null || true

# 2. Terminal 1: start stock codex TUI in a disposable workspace
mkdir -p "$HOME/tmp-codex-wake-ws" && cd "$HOME/tmp-codex-wake-ws"
CODEX_HOME="$TEST_CODEX_HOME" codex
# -> Send a short message ("say hi"), note the thread ID from /status,
#    confirm "$TEST_CODEX_HOME/app-server-control/app-server-control.sock" exists,
#    optionally test /hooks trust approval on a sample hooks.json,
#    and manually type a partial unsent draft in the composer WITHOUT pressing Enter.

# 3. Terminal 2: externally wake the exact live thread (zero keystrokes) while the draft sits in the composer
CODEX_HOME="$TEST_CODEX_HOME" codex queue --thread "<THREAD_ID>" \
  --message "Reply with exactly EXTERNAL_WAKE_OK"
# -> Observe TUI rendering, verify draft remains intact, then manually press Enter to submit the draft.

# 4. Close Terminal 1's TUI, stop the daemon, and verify cold behavior (no daemon running):
CODEX_HOME="$TEST_CODEX_HOME" codex app-server daemon stop
# -> Confirm `codex queue --resume` warns ("start a local daemon or specify a server with --remote")
#    and does NOT start a daemon or send a request; then start an explicit server or daemon before resuming:
CODEX_HOME="$TEST_CODEX_HOME" codex app-server daemon start
CODEX_HOME="$TEST_CODEX_HOME" codex queue --thread "<THREAD_ID>" --resume \
  --message "Reply with exactly CLOSED_RESUME_OK"

# 5. Teardown (stop disposable daemon and remove disposable state)
CODEX_HOME="$TEST_CODEX_HOME" codex app-server daemon stop 2>/dev/null || true
rm -rf "$TEST_CODEX_HOME" "$HOME/tmp-codex-wake-ws"
```

---

## 10. Paste-Ready Implementation Issue

```markdown
### Title
Implement Codex CLI adapter over `codex app-server` (shared daemon + owned runtime)

### Summary
Build the Codex CLI harness adapter for Agent Wake based on AW-05 (`docs/clients/codex.md`, verified against `@openai/codex@0.177.4` / `openai/codex@50c90d2e`, tag `rust-v0.177.4`). Stock Codex CLI TUI auto-starts a shared local `app-server` daemon on `$CODEX_HOME/app-server-control/app-server-control.sock`, enabling same-chat idle wake, exact closed-session resume (when a server/daemon is running), and correlated turn-lifecycle confirmation without terminal keystroke injection.

### Scope

1. **Transport & Connection Manager**
   - Connect via WebSocket JSON-RPC 2.0 to:
     - Stock CLI shared daemon: `unix://$CODEX_HOME/app-server-control/app-server-control.sock`
     - Owned / remote `app-server`: configurable `unix://`, `ws://` (with `--ws-auth` bearer token support), or `stdio://`
   - Negotiate `initialize` with `experimentalApi: true` (for `thread/queue/*` capability detection) and **`requiredHumanApproval: false`** (invariant: never intercept human-only approval prompts).
   - Handle reconnects and `-32001` (`OVERLOADED_ERROR_CODE`) backpressure with exponential backoff + jitter.

2. **Thread Identity & State Inspection**
   - Key bindings by `(codex_home, thread_id)` (UUIDv7).
   - Inspect live state via `thread/read` and `thread/queue/list` before dispatching.
   - Track `turn/completed` (`status: "interrupted"`) explicitly because `ThreadStatus` reports `"idle"` even while `AgentStatus::Interrupted` suppresses auto-dispatch (including after restart/reopen).
   - Do **not** auto-inherit wake bindings onto forked threads (`forkedFromId !== null`) unless explicitly configured.

3. **Safe Wake & Closed-Session Resume Dispatch (Mandatory Prohibitions)**
   - Enforce single-flight lease and idempotency in Agent Wake / the adapter before dispatching (`thread/queue/add` does **not** deduplicate `clientUserMessageId` and caps at `MAX_QUEUE_ITEMS = 100`).
   - **Prohibition 1 — NEVER park `wake_if_open` messages in a closed host queue:** if no daemon socket is running, or `thread.status.type === "notLoaded"`, or no live UI view is confirmed attached (note that a loaded thread outlives `thread/unsubscribe` for `thread_unload_delay_secs`), fail/defer to passive — never call `thread/queue/add` or `codex queue`, because parked SQLite items auto-drain on future reopen.
   - **Prohibition 2 — NEVER drain unrelated queued items on authorized closed-session resume:** before calling `thread/resume` (or `codex queue --resume`) for an authorized closed-session wake, inspect `thread/queue/list`; if non-empty, refuse or require explicit operator disposition rather than resuming and draining unrelated items. Note also that `codex queue --resume` does **not** start a daemon when none is running — closed-session resume requires an already-running daemon or an owned `codex app-server` started by the launcher.
   - **Prohibition 3 — NEVER treat `thread/read` (`idle`) followed by `turn/start` as atomic:** `turn/start` calls `start_or_steer_turn` and silently steers an active turn if another turn starts in the race window. Prefer `thread/queue/add` on live loaded sessions (guarded by Agent Wake's lease) and never use `codex exec resume` when interactive approvals may be required.
   - **Interrupted pause respect:** never auto-call `thread/queue/start` on an interrupted thread without explicit user/policy override.

4. **Host Confirmation (Distinct from Inbox ACK)**
   - Subscribe to `thread/status/changed`, `turn/started`, `item/started`, `error`, `turn/completed`, and `serverRequest/resolved`.
   - Report distinct wake-confirmation states to Agent Wake (`enqueued`, `started`, `waiting_on_approval`, `completed`, `failed`, `interrupted`) using correlated thread ID, turn ID, and marker evidence. Never treat RPC acceptance or `codex queue` exit `0` as confirmation, and never advance inbox `ACK` (`acked_at`) on host events.

5. **Pull & Next-Turn Context Fallbacks**
   - Expose an optional read-only (`annotations.readOnlyHint = true`) MCP pull tool for on-demand inbox inspection without approval friction.
   - Provide an optional fail-open `SessionStart` / `UserPromptSubmit` hook configured through Codex's documented trust-hash mechanism (`hooks/list` + `hooks.state.<key>.trusted_hash`, never `--dangerously-bypass-hook-trust`) for users who prefer next-turn context over draft-blind immediate wake.

### Known Upstream Constraints to Document / Track
- Stock Codex TUI does not expose composer-draft state or active UI-subscriber count to `app-server`; external wakes start immediately while a user is mid-draft (the draft text is preserved, not clobbered) and during `thread_unload_delay_secs` after detach. Default interactive Codex sessions to passive/pull unless draft-blind immediate wake is explicitly enabled.
- `thread/queue/*` is currently `experimentalApi`-gated and lacks `clientUserMessageId` deduplication.

### Acceptance Criteria
- [ ] Unit + integration tests against `experiments/codex/mock-responses.mjs` covering: A/B isolation, idle wake with matched marker + `status === "completed"`, busy non-steering queue, duplicate-event idempotency, `Interrupted` pause respect (both loaded and across restart/reopen), detach-before-send guard, refusal to park `wake_if_open` when `notLoaded` or daemon absent, refusal to drain non-empty queue on authorized closed resume, provider HTTP 500 confirmation failure without advancing inbox ACK, and zero-subscriber `waitingOnApproval` detection.
- [ ] Verified `requiredHumanApproval` is always `false` on adapter connections.
- [ ] Verified trusted hooks run via documented `hooks.state` trust hash without `--dangerously-bypass-hook-trust`.
- [ ] Verified local teardown leaves no orphaned daemon processes or temporary sockets.
```
