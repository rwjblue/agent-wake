# Codex Desktop Coding Sessions — Wake & Delivery Investigation (AW-18)

**Issue:** [rwjblue/agent-wake#14](https://github.com/rwjblue/agent-wake/issues/14)
**Date:** December 16, 2026
**Investigation environment:** Headless Linux VM (`Linux 6.12.115+ x86_64`, Node `v22.24.0`, no GUI / no installed ChatGPT desktop app)
**Tested Codex release binary:** `codex-cli 0.177.4` (`@openai/codex@0.177.4`, tag `rust-v0.177.4` -> commit [`50c90d2e9294930c2a5ee77eb106498f1e2a096e`](https://github.com/openai/codex/commit/50c90d2e9294930c2a5ee77eb106498f1e2a096e))
**Audited upstream source (post-release snapshot):** [`openai/codex` @ `709e721fb1c718dc7c5d126693015fa08b3497b7`](https://github.com/openai/codex/tree/709e721fb1c718dc7c5d126693015fa08b3497b7)

> **Version & evidence labeling:** Runtime observations below come from standalone `codex app-server` and `codex queue` execution on the shipped `0.177.4` release binary (`50c90d2e`), **not** from the closed-source ChatGPT desktop app. Source citations come from the later `709e721f` upstream `main` audit and are labeled as source audit rather than live Desktop proof.

## Executive Summary

1. **Product identity changed in July 2026.** OpenAI unified the standalone Codex desktop app into the new **ChatGPT desktop app** (macOS, Windows, and Linux preview), where **Codex** is a distinct local coding workspace with separate thread history, worktrees, and local runtime — distinct from both stock Codex CLI and general ChatGPT desktop chat. The desktop shell is **closed-source**; its underlying coding server (`codex app-server`), CLI, and extensions are open-source in `openai/codex`.
2. **Stock Desktop has no documented public inbound event-wake API.** Event-triggered automations are explicitly documented as **web/mobile only** (unavailable in the ChatGPT desktop app, Codex CLI, or IDE extension). MCP notifications are log-only in `codex-rs/rmcp-client` (source audit `709e721f`; cannot wake an idle thread), background hooks are documented as unable to start a turn when idle, and `codex app-server` (`50c90d2e`) exposes no inbound thread-banner/toast RPC.
3. **Standalone-server cross-process discovery (`codex queue` + 10s SQLite watcher) — not live Desktop proof.** In the `0.177.4` (`50c90d2e`) binary and `709e721f` source audit, `codex app-server` installs `codex-queue-extension`, which persists queued messages to `$CODEX_HOME`'s SQLite store and runs a **10-second `PRAGMA data_version` watcher (`watch_external_messages`)**. In our **standalone-server test** (`probe-cross-process-queue.mjs`, **not** live ChatGPT Desktop), running `codex queue --thread <id> --message <marker>` against a shared `$CODEX_HOME` woke a loaded, idle thread inside a separate standalone `codex app-server` within ~10 seconds without touching its socket, verified by exact marker arrival on the mock provider and `turn/completed` (`status: "completed"`). **Because the ChatGPT desktop app is closed-source and unavailable on this headless Linux VM, live stock-Desktop behavior for `codex queue` (bundled runtime version, `$CODEX_HOME` sharing, live UI update, unsent composer draft safety, and CLI `/app` writer handoff) remains `unknown` / unverified on shipped Desktop and requires local manual verification.**
4. **Hard concurrency, queue-policy, and confirmation invariants proved experimentally (`0.177.4` / `50c90d2e`).**
   - **Never treat "check idle, then `turn/start`" as atomic:** calling `turn/start` on a busy thread **silently steers the active turn** (`start_or_steer_turn`, Probe 1B + `709e721f` source audit).
   - **Never park `wake_if_open` messages in a closed host queue:** without a local daemon, `codex queue --resume` exits `0` with a warning, leaves the thread `notLoaded`, and parks the message in SQLite so a later reopen (`thread/resume`) auto-dispatches it (Probe 2C). Furthermore, a loaded thread **outlives `thread/unsubscribe`** and still dispatches queued turns after the viewer detaches (Probe 1E).
   - **Never drain unrelated pre-existing queued items on an authorized resume:** both `thread/resume` (Probe 1E) and daemon-backed `codex queue --resume` (Probe 2D) automatically drain pre-existing SQLite queue items in order.
   - **Interrupted-thread hold persists across reopen while `thread/read` still reports `idle`:** after `turn/interrupt`, `thread/read` reports `{ type: "idle" }`, yet queued items do not auto-dispatch before or after a cold restart + `thread/resume` until a normal turn completes (Probe 2E).
   - **Keep `requiredHumanApproval` off:** headless external clients must keep `capabilities.requiredHumanApproval = false` and never claim `verification_owner` (Probe 3A + `709e721f` source audit).
   - **Separate `wake.confirm` / suppression from `acked_at`:** Codex's queue deletes the item on turn start before model completion (HTTP 400 leaves `0` queued items, Probe 2F). Host events (`turn/completed`, hooks, CLI exit codes) may **only** advance `wake.confirm` / duplicate suppression and must **never** set `acked_at`; only an explicit consumer `events.ack` call sets `acked_at`.
   - **Active-writer lock & untrusted hooks:** separate `codex app-server` processes cannot split-brain resume a live thread (`-32600: thread <id> already has an active writer`, Probe 2B). Non-managed hooks (`SessionStart`, `UserPromptSubmit`) are blocked by default (`trustStatus: "untrusted"`) until trusted by SHA-256 hash (Probe 3B/3C).
5. **Recommended near-term stance.** Treat **MCP pull** + **hash-trusted `SessionStart`/`UserPromptSubmit` hooks (next-turn context)** as the documented baseline for Codex desktop coding sessions, run the local manual verification runbook (§7) against live ChatGPT Desktop before enabling any automated wake, and request a supported local wake/attach contract upstream in `openai/codex`.

---

## 1. Product Identity & Scope Boundary

This report covers **Codex desktop coding sessions** inside OpenAI's desktop application — not stock Codex CLI sessions and not general ChatGPT desktop chat threads.

- **Unification & redirects (verified via HTTP `HEAD` / doc fetch on Dec 15, 2026):**
  - `https://developers.openai.com/codex/app/` responds `HTTP 308` -> `https://learn.chatgpt.com/docs/app` ("ChatGPT desktop app").
  - `https://developers.openai.com/codex/app-server/` responds `HTTP 308` -> `https://learn.chatgpt.com/docs/app-server` ("Codex App Server").
  - OpenAI originally shipped a standalone Codex app (macOS Feb 2, 2026; Windows Mar 4, 2026), unified it into the new ChatGPT desktop app in July 2026 (updating existing Codex app installs in-place per [Moving to the new ChatGPT desktop app](https://help.openai.com/en/articles/20001276-moving-to-the-new-chatgpt-desktop-app)), and added a Linux preview (`.deb`/`.rpm`/Arch) on August 11, 2026.
- **Stable bundle identity across Codex/ChatGPT rebranding (`709e721f` source audit):**
  - [`codex-rs/cli/src/desktop_app/mac.rs`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/cli/src/desktop_app/mac.rs) searches `/Applications` and `~/Applications` for `ChatGPT.app` and `Codex.app` matching `CFBundleIdentifier == "com.openai.codex"` and Apple Team ID `2DC432GLL2`.
  - [`codex-rs/cli/src/desktop_app/windows.rs`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/cli/src/desktop_app/windows.rs) matches `OpenAI.Codex_*!App` ("This package identity is stable across Codex- and ChatGPT-branded builds").
- **Workspace separation:** Inside the unified desktop app, **Codex** is a dedicated workspace with separate session history from ChatGPT Chat/Work, local Git worktrees, integrated terminals, and a local Codex runtime reading `~/.codex/config.toml` and trusted project `.codex/config.toml`.
- **Open-source boundary ([Open source in Codex](https://learn.chatgpt.com/docs/open-source)):** The ChatGPT desktop app UI/shell is **closed-source**. The open-source components in `openai/codex` are Codex CLI, Codex SDK, Codex App Server (`codex-rs/app-server`), Skills, Plugins, and extensions.

> **Evidence boundary rule:** A standalone `codex app-server` (`0.177.4` / `50c90d2e`) is **not** proof of control over stock ChatGPT Desktop, and a `709e721f` source audit is not proof of what the shipped closed-source Desktop bundle executes. Every verdict below separates **Stock ChatGPT Desktop (Codex workspace)** from **Standalone / Shared `codex app-server` (`0.177.4` / `50c90d2e`)**.

---

## 2. Capability Matrix

Status legend:
- **observed (`50c90d2e`)** — verified by live execution in `experiments/codex-desktop/` on standalone `codex-cli 0.177.4` (`50c90d2e`) against a mock Responses API provider (not live Desktop GUI).
- **documented only** — stated in primary OpenAI documentation or `709e721f` upstream source audit, not executed live in the closed-source desktop GUI.
- **unsupported** — explicitly ruled out by primary documentation, `709e721f` upstream source audit, or negative experimental result on `50c90d2e`.
- **unknown** — depends on closed-source ChatGPT Desktop GUI/bundle behavior that cannot be run in this headless Linux VM.

| Capability | Stock ChatGPT Desktop (Codex workspace) | Standalone / Shared `codex app-server` (`0.177.4` / `50c90d2e`) | Mechanism & Key Caveat |
|---|---|---|---|
| **1. Pull** (user or model explicitly checks inbox) | **documented only** | **observed (`50c90d2e`)** (MCP/CLI config shared) | Desktop Codex workspace shares `~/.codex/config.toml` & project `.codex/config.toml` for STDIO and Streamable HTTP MCP servers ([MCP docs](https://learn.chatgpt.com/docs/extend/mcp)). Pull-only: model calls an Agent Wake MCP tool or CLI command during a turn. |
| **2. Passive notification** (in-thread notice without a model turn) | **unsupported** (no inbound API) | **unsupported** (`0` inbound notify/banner RPCs in 194 `ClientRequest` methods, Probe 3A) | Built-in Desktop notifications (Settings, Activity bell, Pet) and `config.toml` `notify = [...]` are outbound only (`agent-turn-complete`). Schema probe 3A confirmed zero inbound banner/toast/notify client requests. |
| **3. Next-turn context** (inject context when user next sends a turn) | **documented only** (`Settings > Hooks` / plugin hooks) | **observed (`50c90d2e`)** (Probe 3C: `SessionStart` & `UserPromptSubmit` `additionalContext`; Probe 1C: `thread/inject_items` delivered on next turn) | Trusted `SessionStart` and `UserPromptSubmit` hooks inject `hookSpecificOutput.additionalContext` into model input. Non-managed hooks are blocked (`untrusted`) until trusted by SHA-256 hash (Probe 3B/3C). `thread/inject_items` appends passive context without starting a turn and delivers it on the next turn (Probe 1C) when connected to the owning `app-server`. |
| **4. Same-chat idle wake** (external event starts a turn on an existing idle thread) | **unknown** via `codex queue` SQLite watcher; **unsupported** via Automations, MCP push, or Hooks | **observed (`50c90d2e`)** via shared `unix://` `thread/queue/add` or `turn/start` (Probe 1A/1B) **and** standalone cross-process `codex queue` SQLite watcher in ~10s (Probe 2A) | Desktop event-triggered automations are explicitly unsupported ([Automations docs](https://learn.chatgpt.com/docs/automations)). In-chat scheduled tasks are time-polled only. MCP `LoggingClientHandler` (`709e721f` source audit) ignores server push notifications. Background hooks cannot start a turn when idle. Probe 2A is a **standalone-server test** (not live Desktop); live stock-Desktop behavior is **unknown** until verified locally. Never treat "check idle, then `turn/start`" as atomic (Probe 1B) and never park `wake_if_open` messages in a closed host queue (Probe 2C). |
| **5. Exact closed-session resume** (cold-wake exact `thread.id` after close/relaunch) | **unknown** (automatic cold wake unavailable without a shared daemon; reopen auto-dispatch unverified on shipped Desktop) | **observed (`50c90d2e`)**: no-daemon `codex queue --resume` warns & parks without waking (Probe 2C); local-daemon `codex queue --resume` cold-wakes exact `thread.id` & drains nonempty queue (Probe 2D); `thread/resume` drains persisted queue unless interrupted (Probes 1E, 2E) | Without a running local daemon, `codex queue --resume` exits `0`, warns (`start a local daemon or specify a server with --remote`), leaves the thread `notLoaded`, and parks the item in SQLite until a later `thread/resume` drains it (Probe 2C). With a local daemon at `app-server-control.sock`, `codex queue --resume` cold-wakes the thread and drains **all** persisted queue items (Probe 2D). Adapters must **never** park `wake_if_open` messages in a closed host queue and must **never** silently drain unrelated pre-existing queued items on an authorized resume. |
| **6. Delivery confirmation & suppression (`wake.confirm` vs `acked_at`)** | **unknown** (cannot trust `codex queue` exit code) | **observed negative (`50c90d2e`)** for queue durability on turn failure (Probe 2F: HTTP 400 leaves `0` queued items) | `QueuedItemService::dispatch_if_idle` (`709e721f` source audit) deletes the queued row when Core accepts turn start, *before* the model responds. Correlated host events (`turn/completed` with `status: "completed"` and matching `turn_id`/marker on a shared socket) may **only** advance **`wake.confirm` / duplicate suppression** — they must **never** set `acked_at`. Only an explicit consumer `events.ack` call sets `acked_at`. |

---

## 3. Primary-Source Findings & Negative Results

### 3.1 Official Desktop Extension & Automation Surfaces

1. **Scheduled tasks / Automations ([`learn.chatgpt.com/docs/automations`](https://learn.chatgpt.com/docs/automations)):**
   - Standalone scheduled tasks create a **new chat per run** (cannot wake an existing thread).
   - Scheduled tasks **inside an existing chat** return to the same thread with existing context, but run strictly on **time-based schedules** (minute-based, daily, weekly, RRULE) — periodic model polling, not external event delivery.
   - **Explicit documented negative result:** *"Event-triggered tasks are available in ChatGPT on the web and mobile. **They aren't available in the ChatGPT desktop app, Codex CLI, or the IDE extension.**"*
   - Scheduled tasks run unattended with `approval_policy = "never"` (when permitted) and require the computer powered on and the ChatGPT desktop app running for local projects.

2. **MCP Servers ([`learn.chatgpt.com/docs/extend/mcp`](https://learn.chatgpt.com/docs/extend/mcp)) & Push-Notification Negative Result:**
   - ChatGPT Desktop (Codex workspace), CLI, and IDE share `~/.codex/config.toml` and trusted-project `.codex/config.toml` for STDIO and Streamable HTTP MCP servers.
   - **Source-audit negative result (`709e721f`):** In [`codex-rs/rmcp-client/src/logging_client_handler.rs`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/rmcp-client/src/logging_client_handler.rs), `LoggingClientHandler` only calls `tracing::info!` on `on_resource_updated`, `on_resource_list_changed`, `on_tool_list_changed`, `on_prompt_list_changed`, and `on_logging_message`. Only `create_elicitation` interacts during an active call. An MCP server cannot push unsolicited wakes into an idle thread.
   - **Nuance (`mcpServer/event/stream/start`):** Probe 3A (`50c90d2e`) and [`codex-rs/app-server/tests/suite/v2/mcp_event_stream.rs`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/app-server/tests/suite/v2/mcp_event_stream.rs) (`709e721f` source audit) show an experimental client-initiated RPC `mcpServer/event/stream/start` that subscribes to SSE `events/stream` on ChatGPT Apps connectors (`codex_apps`, `Feature::Apps`) and forwards `mcpServer/event/stream/notification` to the requesting UI client. It is not a general local third-party MCP server wake mechanism for idle threads.

3. **Hooks & Plugin-Bundled Hooks ([`learn.chatgpt.com/docs/hooks`](https://learn.chatgpt.com/docs/hooks), [`developers.openai.com/plugins/build/plugins.md`](https://developers.openai.com/plugins/build/plugins.md)):**
   - Supported lifecycle events: `SessionStart`, `SessionEnd`, `UserPromptSubmit`, `PreToolUse`, `PermissionRequest`, `PostToolUse`, `PreModelRequest`, `PostModelRequest`, `PreCompact`, `PostCompact`, `SubagentStart`, `SubagentStop`, `Stop`, `Interrupt`.
   - `SessionStart` (`startup|resume|clear|compact|fork`) and `UserPromptSubmit` can return `hookSpecificOutput.additionalContext`, which Codex injects into model context on that turn (verified live on `50c90d2e` in Probe 3C).
   - Enabled plugins can bundle hooks (`hooks/hooks.json` or `.codex-plugin/plugin.json` `hooks`), reviewed in Desktop via **Review hooks** in the composer or **Settings > Hooks**.
   - **Explicit documented negative result for background hooks:** *"If no turn is active, Codex waits until the next user turn. **Finishing a background hook doesn't start a new turn.**"*
   - `Stop` hooks can return `{ "decision": "block", "reason": "..." }` to continue an *already-stopping* turn, not to wake an idle thread.
   - `SessionEnd` does **not** fire immediately when switching chats or calling `thread/unsubscribe`; it fires on archive/delete, normal close, or after 30 minutes idle with no connected client.
   - **Trust gate (verified on `50c90d2e` in Probe 3B/3C and in `709e721f` source [`codex-rs/hooks/src/config_rules.rs`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/hooks/src/config_rules.rs)):** Non-managed hooks default to `trustStatus: "untrusted"` and are silently skipped until trusted by exact SHA-256 hash in `[hooks.state."<key>"]` (or managed policy). Any edit to a hook or bundled plugin script invalidates the hash and requires re-approval.

4. **Desktop Notifications ([`learn.chatgpt.com/docs/notifications`](https://learn.chatgpt.com/docs/notifications), [`learn.chatgpt.com/docs/config-file/config-advanced`](https://learn.chatgpt.com/docs/config-file/config-advanced)):**
   - Outbound only (Desktop notifications, Activity bell, floating Pet, `config.toml` `notify = [...]` for `agent-turn-complete`). No inbound passive banner/toast API exists.

---

### 3.2 Codex App Server Topology, Private vs Shared Daemon, and `codex queue`

1. **Transports (`codex app-server --listen`, verified on `50c90d2e`):**
   - `stdio://` (default, JSONL)
   - `unix://` (`$CODEX_HOME/app-server-control/app-server-control.sock`) or `unix://PATH` — **RFC 6455 WebSocket framing over a Unix domain socket** (verified live in Probes 1–3)
   - `ws://IP:PORT` — TCP WebSocket (documented experimental/unsupported)
   - `off`

2. **Stock Desktop Process Topology vs Local Daemon (`app-server-control.sock`):**
   - `codex app-server daemon` manages a shared local daemon at `$CODEX_HOME/app-server-control/app-server-control.sock` (used by CLI TUI unless `--no-daemon`, SSH `codex app-server proxy`, and remote control).
   - Stock ChatGPT/Codex Desktop does **not** document a public local socket for third-party attachment; by default it spawns its own private `codex app-server` child process.
   - **Undocumented / internal override:** Open upstream issue [`openai/codex#31991`](https://github.com/openai/codex/issues/31991) discusses an internal env var `CODEX_APP_SERVER_USE_LOCAL_DAEMON=1` (absent from [official environment variable docs](https://learn.chatgpt.com/docs/config-file/environment-variables)) that directs Desktop to attach to `app-server-control.sock`. Because this env var is **undocumented and non-default**, Agent Wake must classify it as **unsupported** for stock Desktop and must not rely on it.

3. **The Durable User-Message Queue (`thread/queue/*`, `codex queue`, and `watch_external_messages`):**
   - Audited in `openai/codex@709e721f`: [`codex-rs/tui/src/session_queue_commands.rs`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/tui/src/session_queue_commands.rs), [`codex-rs/app-server/src/request_processors/thread_queue_processor.rs`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/app-server/src/request_processors/thread_queue_processor.rs), and [`codex-rs/ext/queue/src/service.rs`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/ext/queue/src/service.rs).
   - `codex-queue-extension` is unconditionally installed in `codex app-server` ([`codex-rs/app-server/src/extensions.rs:90-92`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/app-server/src/extensions.rs#L90-L92), `709e721f` source audit) and present in `0.177.4` (`50c90d2e`, Probe 3A).
   - `thread/queue/add` is gated behind `capabilities.experimentalApi: true` (observed on `50c90d2e` in Probe 1D).
   - `codex queue --thread <UUID|name> --message <TEXT> [--resume]` resolves active threads (explicitly including Atlas/ChatGPT desktop sessions via an empty source filter in `709e721f` `session_queue_commands.rs:115-116`), writes through the local daemon at `app-server-control.sock` when one is running (observed on `50c90d2e` in Probe 2D), or writes to SQLite via an ephemeral embedded server when no daemon is running — in which case `--resume` warns and does **not** start a daemon or load the thread (observed on `50c90d2e` in Probe 2C).
   - **Cross-process wake mechanism (`709e721f` `service.rs:130-283`, observed on standalone `50c90d2e` in Probe 2A/2E):** Every running `codex app-server` polls SQLite's `PRAGMA data_version` every **10 seconds** (`watch_external_messages`). When another process writes a queued submission for a thread currently loaded in memory:
     - It emits `thread/queue/changed` to subscribed UI clients.
     - If `thread.agent_status()` is **idle** (not `Running`, `Interrupted`, `Shutdown`, `NotFound`), it calls `wake_if_loaded(thread_id)` -> `dispatch_if_idle(thread_id)` -> `start_turn_if_idle(...)` with `turn_trigger: "queue"` (Probe 2A).
     - If `thread.agent_status()` is `Running`, it does **not** steer or interrupt the active turn; the thread's `on_thread_idle` lifecycle hook drains the queue once the active turn completes (Probe 1B).
     - If the thread was interrupted (`turn/interrupt`), auto-dispatch is suppressed — and Probe 2E (`50c90d2e`) proved this hold **persists across cold restart and reopen (`thread/resume`)** even though `thread/read` reports `status: { type: "idle" }`, clearing only after a subsequent normal turn completes.
     - If the thread is `notLoaded`, `watch_external_messages` ignores it, leaving the item durably in SQLite until the next `thread/resume`, when `on_thread_resume` / `on_thread_idle` drains it automatically (Probes 1E, 2C, 2D).
   - **Important caveat for stock Desktop:** Whether the current shipped closed-source ChatGPT Desktop bundle (a) embeds a `codex` runtime matching `0.177.4` (`50c90d2e`) / `709e721f`, (b) stores its threads in the same `$CODEX_HOME` SQLite database read by `codex queue`, (c) updates the open thread view cleanly when woken externally, and (d) avoids interfering with unsent composer draft text is **unverified / `unknown`** until tested locally (§7).

---

### 3.3 CLI-to-Desktop `/app` Handoff: Identity vs Ownership (Unverified on Shipped Desktop)

Audited in `openai/codex@709e721f` [`codex-rs/tui/src/app/history_ui.rs:152-163`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/tui/src/app/history_ui.rs#L152-L163):

```rust
pub(super) fn open_desktop_thread(&mut self, thread_id: ThreadId) {
    let url = format!("codex://threads/{thread_id}");
    if let Err(err) = open_desktop_thread_url(&url) {
        self.chat_widget
            .add_error_message(desktop_thread_open_error_message(&err));
        return;
    }
    self.chat_widget.add_info_message(
        DESKTOP_THREAD_OPENED_MESSAGE.to_string(),
        /*hint*/ None,
    );
}
```

- **Platform support (`709e721f` source audit):** macOS (`open codex://threads/<thread_id>`) and Windows (PowerShell `OpenAI.Codex` launch). Not supported on Linux (`cfg!(any(target_os = "macos", target_os = "windows"))`).
- **Identity preserved (`709e721f` source audit):** Uses the exact same `thread_id` UUIDv7 (`codex://threads/<thread_id>`).
- **Writer handoff is unverified on shipped Desktop:** In `709e721f` source, `/app` does **not** exit the CLI TUI and does **not** call `thread/unsubscribe`. Combined with Probe 2B's active-writer lock between two standalone `0.177.4` (`50c90d2e`) `app-server` processes (`thread <id> already has an active writer`), leaving a separate-process CLI open on that thread could contend with Desktop for writer ownership. **How the shipped closed-source ChatGPT desktop app actually handles or negotiates `/app` writer handoff is unverified** and must be checked locally (§7 step 5).

---

## 4. Experimental Evidence (Standalone `codex-cli 0.177.4` / `50c90d2e`, Not Live Desktop)

All probes live under [`experiments/codex-desktop/`](../../experiments/codex-desktop/), use zero-dependency Node.js 22+, bind `127.0.0.1:0` with a deterministic mock Responses API server, use a disposable `CODEX_HOME` per run, keep `capabilities.requiredHumanApproval = false` on every client handshake, spend `$0`, strictly assert synthetic marker delivery + `turn_id`/`turn_trigger` + `turn/completed` status (exiting non-zero on any failure), and clean up all temporary files and child processes on exit.

> **Scope reminder:** These probes verify standalone `codex app-server` and `codex queue` in release `0.177.4` (`50c90d2e`). They do **not** run or verify the closed-source ChatGPT desktop app.

### Probe 1 — Shared Standalone `codex app-server` over `unix://` (`probe-app-server-protocol.mjs`)

Command:
```bash
CODEX_BIN=/path/to/codex node experiments/codex-desktop/probe-app-server-protocol.mjs
```

Sanitized result (executed Dec 16, 2026 on `codex-cli 0.177.4` / `50c90d2e`, exit 0, `requiredHumanApproval: false`):

| Check | Observed Result |
|---|---|
| `1A_shared_server_idle_wake` | Thread created by Client A (`threadId == sessionId`, UUIDv7) is listed by Client B in both `thread/list` and `thread/loaded/list`. Client B calling `turn/start` with a unique marker woke the exact thread; Client A received `turn/started` and `turn/completed` (`status: "completed"`), and the exact marker reached `POST /v1/responses` with matching `turn_id`. |
| `1B_active_turn_concurrency` | While Turn 3 was held open on the mock SSE stream: (1) Client B calling `turn/start` **succeeded and returned Turn 3's exact `turnId` (`steeredActiveTurn: true`)**, confirming check-idle-then-`turn/start` is non-atomic and silently steers active turns; (2) Client B calling `thread/queue/add` queued cleanly (`queueCountWhileActive: 1`), emitted `thread/queue/changed` to Client A, and did not steer; (3) `thread/queue/start` rejected with `-32600: "thread already has an active or pending turn"`; (4) releasing Turn 3 auto-dispatched the queued marker as Turn 4 (`turn_trigger: "queue"`, `status: "completed"`, exact marker matched `turn_id`, `queueCountAfterDrain: 0`). |
| `1C_inject_items_without_waking` | `thread/inject_items` succeeded without emitting `turn/started` (`startedTurnDuringInject: false`), and a subsequent normal `turn/start` carried the exact injected passive marker into `POST /v1/responses` (`injectedMarkerReachedNextTurn: true`, `nextTurnStatus: "completed"`). |
| `1D_experimental_api_gate` | Client initialized with `experimentalApi: false` calling `thread/queue/add` was rejected with `-32600: "thread/queue/add requires experimentalApi capability"`. |
| `1E_detach_and_closed_nonempty_queue_resume` | **Detach before send:** `thread/unsubscribe` returned `"unsubscribed"` while **keeping the thread loaded in memory** (`remainedLoadedAfterUnsubscribe: true`, `status: { type: "idle" }`); a subsequent `thread/queue/add` from Client B still dispatched immediately on that retained thread while unsubscribed Client A missed the turn (`dispatchedAfterViewerUnsubscribe: true`, `unsubscribedViewerMissedTurn: true`). **Cold restart & nonempty queue drain:** after restarting `app-server`, `loadedAfterColdRestart: []` and `status: { type: "notLoaded" }`. Queueing an unrelated marker persisted 1 item without loading the thread (`loadedAfterColdQueue: []`); calling `thread/resume` restored the exact `threadId` and auto-drained that unrelated queued marker (`unrelatedQueuedMarkerDrainedOnResume: true`, `status: "completed"`, `queueCountAfterColdResume: 0`). |

### Probe 2 — Cross-Process Standalone `app-server` + `codex queue` (`probe-cross-process-queue.mjs`)

> **Standalone-server test (not live Desktop):** Exercises standalone `codex app-server` processes (`0.177.4` / `50c90d2e`) in no-daemon and local-daemon topologies.

Command:
```bash
CODEX_BIN=/path/to/codex node experiments/codex-desktop/probe-cross-process-queue.mjs
```

Sanitized result (executed Dec 16, 2026 on `codex-cli 0.177.4` / `50c90d2e`, exit 0, `requiredHumanApproval: false`):

| Check | Observed Result |
|---|---|
| `2A_no_daemon_external_codex_queue_wakes_standalone_server` | Standalone Server 1 (private socket `standalone-private-1.sock`, no daemon running) held Thread T loaded and idle. External `codex queue --thread <T> --message <unique-marker>` exited `0` without touching Server 1's socket. **9,946 ms later**, Server 1's `watch_external_messages` detected the SQLite change, emitted `thread/queue/changed`, and executed a turn whose mock `POST /v1/responses` carried the **exact unique marker**, `turn_trigger: "queue"`, matching `turn_id`, and `wokenTurnStatus: "completed"`. |
| `2B_separate_app_server_active_writer_lock` | While Server 1 held Thread T loaded, a second standalone `codex app-server` sharing the same `CODEX_HOME` attempted `thread/resume(T)` and failed with `-32600: "thread <T> already has an active writer"`. |
| `2C_no_daemon_closed_codex_queue_resume_and_reopen` | With Server 1 stopped and **no local daemon running**, `codex queue --thread <T> --message <unique-marker> --resume` exited `0`, persisted the item to SQLite, and warned on stderr: `Warning: message was queued, but could not resume thread <T>: start a local daemon or specify a server with --remote`. On Server 1 restart, Thread T remained `notLoaded` with `queuedCountPersistedOnDisk: 1`; later calling `thread/resume` auto-dispatched that exact parked marker (`status: "completed"`, `queueCountAfterReopen: 0`). |
| `2D_daemon_mode_codex_queue_resume_cold_wakes_and_drains_nonempty_queue` | With Thread T `notLoaded`, **1 pre-existing unrelated queued item on disk**, and a local daemon listening at `$CODEX_HOME/app-server-control/app-server-control.sock` (`--listen unix://`), running `codex queue --thread <T> --message <new-marker> --resume` (no `--remote` needed) exited `0` with no resume warning, loaded Thread T on the daemon, and **auto-drained both the pre-existing unrelated marker and the new marker** (`queueCountAfterDaemonDrain: 0`, `newResumeTurnTrigger: "queue"`). |
| `2E_interrupted_thread_holds_queue_across_reopen` | After `turn/interrupt` (`interruptedTurnStatus: "interrupted"`), `thread/read` still reported `{ type: "idle" }`, yet `thread/queue/add` did **not** auto-dispatch (`dispatchedWhileInterrupted: false`, `queueCountWhileInterrupted: 1`). After stopping/restarting the daemon and reopening Thread T via `thread/resume`, the hold **persisted across reopen** (`dispatchedOnInterruptedReopen: false`, `queueCountAfterInterruptedReopen: 1`). Sending a normal `turn/start` cleared the hold and immediately drained the held marker (`drainedAfterNextCompletedTurn: true`, `heldItemTurnStatusAfterClear: "completed"`, `queueCountAfterClear: 0`). |
| `2F_queue_delivery_guarantee_on_turn_failure` | With the mock server returning non-retryable HTTP `400` on `POST /v1/responses`, `thread/queue/add` dispatched the exact unique marker, the turn ended `status: "failed"`, and **`queueItemsRemainingAfterFailedTurn: 0`** — proving Codex's queue deletes the item before model completion and provides no retry/redelivery on turn failure. |

### Probe 3 — Protocol Surface & Hooks Trust (`probe-hooks-and-schema.mjs`)

Command:
```bash
CODEX_BIN=/path/to/codex node experiments/codex-desktop/probe-hooks-and-schema.mjs
```

Sanitized result (executed Dec 16, 2026 on `codex-cli 0.177.4` / `50c90d2e`, exit 0, `requiredHumanApproval: false`):

| Check | Observed Result |
|---|---|
| `3A_protocol_surface` | `194` `ClientRequest` methods, `88` `ServerNotification` methods. Present: `thread/queue/{add,delete,list,reorder,start,update}`, `turn/{start,steer,interrupt,settings/update}`, `thread/inject_items`, `mcpServer/event/stream/{start,stop}`, `thread/queue/changed`, and `InitializeCapabilities.requiredHumanApproval` (kept `false`). Absent: **zero** inbound banner/toast/notify client requests. |
| `3B_hooks_untrusted_default` | `hooks/list` discovered both `SessionStart` and `UserPromptSubmit` from `$CODEX_HOME/hooks.json` with `trustStatus: "untrusted"`. Zero hook notifications fired; neither unique `additionalContext` marker reached the mock model request (`false` / `false`). |
| `3C_hooks_trusted_by_hash` | After recording each hook's `currentHash` under `[hooks.state."<key>"]` in `$CODEX_HOME/config.toml`, `hooks/list` reported `trustStatus: "trusted"`, both hooks emitted `hook/started` and `hook/completed` (`status: "completed"`), and **both unique `additionalContext` markers reached the model input** (`true` / `true`). |

---

## 5. Failure Modes, Concurrency, Identity & Safety Analysis

| Dimension | Finding & Hard Adapter Invariant |
|---|---|
| **Local-only feasibility** | **Feasible without public internet or tunnels.** Local MCP servers (STDIO / localhost Streamable HTTP), local hooks (`$CODEX_HOME/hooks.json`), local SQLite queue (`codex queue`), and local UDS `app-server` all operate strictly on localhost. |
| **Target thread identity** | `thread.id` (UUIDv7) identifies a specific conversation; `thread.sessionId` identifies the root session tree (forks share `sessionId` but get a new `thread.id`). Bind Agent Wake targets to `thread.id` (and optionally workspace `cwd` / repo), never to mutable thread titles. |
| **Active-turn concurrency (non-atomic `turn/start`)** | **Never treat "check idle, then `turn/start`" as atomic, and do not use `turn/start` for external wakes.** Verified on `50c90d2e` (Probe 1B) and in `709e721f` [`turn_processor.rs:814`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/app-server/src/request_processors/turn_processor.rs#L814): `turn/start` calls `start_or_steer_turn` and silently steers an in-flight turn if the user starts one after an idle check. Use `thread/queue/add` (or `codex queue`) only when the thread is verified eligible, as it never steers an active turn. |
| **Prohibit parking `wake_if_open` in a closed host queue** | **Hard prohibition:** Never fall back to parking a `wake_if_open` message in Codex's SQLite queue when a thread is closed/`notLoaded` (or when no live open viewer is confirmed). Probe 2C (`50c90d2e`) proves `codex queue` / `thread/queue/add` persists items on disk that later auto-dispatch on manual reopen, turning a stale open-chat wake into an unwanted replay. Probe 1E also proves a loaded thread **outlives `thread/unsubscribe`** (30-minute idle eviction window), so `thread/loaded/list` alone does not prove a UI viewer is still attached. |
| **Prohibit draining unrelated queued items on resume** | **Hard prohibition:** Never blindly call `thread/resume` or daemon `codex queue --resume` when the host thread has pre-existing unrelated queued items. Probes 1E and 2D (`50c90d2e`) prove resume automatically drains all persisted queue items in FIFO order. Before any authorized closed-session resume, inspect `thread/queue/list` and refuse (or defer to human/pull) if unrelated items are present. |
| **Unsent user draft in composer** | **Unknown on closed-source ChatGPT Desktop.** `codex app-server` has no protocol field reporting whether a desktop composer box currently holds unsent user draft text. An external wake arriving via `codex queue` could start a turn while the user is mid-sentence in the composer. Default passive / pull-only until verified locally (§7). |
| **Pending approvals & `requiredHumanApproval`** | **Hard invariant: keep `requiredHumanApproval` off.** In `709e721f` [`codex-rs/app-server/src/outgoing_message.rs`](https://github.com/openai/codex/blob/709e721fb1c718dc7c5d126693015fa08b3497b7/codex-rs/app-server/src/outgoing_message.rs) and `50c90d2e` schema `InitializeCapabilities.requiredHumanApproval` (Probe 3A), server requests with `requires_human_approval` are routed only to connections opted into `human_approval_connections`, and `user_verification` has a single `verification_owner`. An external headless wake client must set `requiredHumanApproval: false` (or omit it) and must **never** claim `verification_owner`. Wakes that trigger gated tools on an unattended desktop thread will block waiting on Desktop's approval dialog unless policy permits read-only inspection. |
| **Interrupted / Stop state across reopen** | Observed on `50c90d2e` (Probe 2E) and audited in `709e721f` `service.rs:256-263, 660`: after `turn/interrupt`, `thread/read` still reports `status: { type: "idle" }`, yet auto-dispatch is suppressed — and that suppression **persists across cold restart and reopen (`thread/resume`)** until a subsequent normal turn completes. An adapter must not assume `status.type === "idle"` guarantees queue dispatch, and must not park messages into an interrupted thread's queue. |
| **Split-brain protection** | Observed on `50c90d2e` (Probe 2B): Codex prevents two separate `codex app-server` processes from simultaneously loading the same thread (`-32600: thread <id> already has an active writer`). External tools must never spawn a separate `app-server` to call `thread/resume` + `turn/start` on a live Desktop thread. |
| **Duplicate delivery, loss & `wake.confirm` vs `acked_at`** | `thread/queue/add` preserves `client_user_message_id` on `UserMessage.client_id`, which helps correlate deliveries, but Codex's queue does **not** guarantee at-least-once delivery across turn failures (Probe 2F: HTTP 400 leaves `0` items queued). Agent Wake must own idempotency keys, leasing, retry, **`wake.confirm` / suppression**, and separate explicit **`acked_at` (`events.ack`)**. Host events never set `acked_at`. |

---

## 6. Responsibility Split: Generic Agent Wake Service vs Codex Desktop Adapter

| Concern | Generic Agent Wake Service | Codex Desktop Adapter |
|---|---|---|
| **Durable inbox & event storage** | Owns durable pending/leased/confirmed/acked/dead-letter event store, coalescing, TTL, and retry policy. | Never treats Codex's SQLite queue as the source of truth (Probe 2F) and never parks `wake_if_open` messages in a closed host queue (Probe 2C). |
| **Wake suppression (`wake.confirm`) vs explicit read (`acked_at`)** | Keeps **wake delivery confirmation / duplicate suppression (`wake.confirm`)** strictly separate from **consumer event acknowledgment (`acked_at` via `events.ack`)**. A completed turn that crashes before `events.ack` leaves the event **unread** (`acked_at` unset) while suppressing duplicate wake replay. | Host turn observation (`turn/completed` with `status: "completed"` correlated by `turn_id` + marker on a shared socket) may **only** advance **`wake.confirm` / duplicate suppression** — **never** `acked_at`. No hook, provider response, `codex queue` exit code, or host notification ever sets `acked_at`. Only an explicit consumer `events.ack` call (via MCP tool or CLI) sets `acked_at`. |
| **Target routing & binding** | Stores generic `(session_ref, workspace_ref, policy)` bindings and event-to-target routing rules. | Resolves and binds Codex `thread.id` (UUIDv7) + `$CODEX_HOME` + project `cwd`. Keeps `requiredHumanApproval: false` and never claims `verification_owner`. |
| **Pull & explicit ACK surface** | Exposes standard read/list/`events.ack` API for pending events. | Provides MCP server config (`~/.codex/config.toml`) and concise prompt/tool wrappers so any Codex desktop turn can pull pending events and explicitly invoke `events.ack` (setting `acked_at`). |
| **Next-turn context surface** | Exposes fast, bounded "peek pending summary for target" query (low-latency, safe for synchronous hook timeout). | Ships `SessionStart` / `UserPromptSubmit` hook (bundled via plugin or `$CODEX_HOME/hooks.json`) returning bounded `hookSpecificOutput.additionalContext` and guides the user through one-time hash trust (`Settings > Hooks`). Hook runs never set `acked_at`. |
| **Experimental wake transport (gated)** | Decides *when* a target is eligible for wake (policy, rate limit, coalescing, quiet hours) and enforces `wake_if_open` vs authorized closed-resume policy. | Gated behind local Desktop verification (§7): if live Desktop passes, dispatches compact wake envelopes via the verified queue/attach contract — never using `turn/start`, never parking `wake_if_open` into a closed queue, never draining unrelated pre-existing queue items on an authorized resume, and instructing the model to pull and explicitly call `events.ack` via MCP. |

---

## 7. Local Manual Verification Runbook (Desktop App Required)

Because the closed-source ChatGPT desktop app cannot be installed or driven on this headless Linux VM, live desktop behaviors marked `unknown` in §2 (and CLI `/app` writer handoff in §3.3) must be verified locally on macOS, Windows, or Linux Desktop.

**Recommendation:** Open a dedicated follow-up **local verification issue** referencing #14 so an operator with the ChatGPT desktop app can run the 5 checks below and update the `unknown` cells in §2.

### Prerequisites & Safety

- Use a throwaway git repo (e.g., `/tmp/aw-desktop-test-repo`) and a disposable test thread inside the **Codex** workspace of the ChatGPT desktop app (do **not** test against active work threads).
- Record exact OS version, ChatGPT desktop app build version, and `codex --version` from CLI.
- No external webhooks or real PRs needed — use synthetic strings only.

### Verification Steps

1. **Inspect Desktop process topology and `$CODEX_HOME` sharing**
   - Launch the ChatGPT desktop app, open the **Codex** workspace, and create two throwaway threads in `/tmp/aw-desktop-test-repo`: **Thread A** (send `"Say only: ready-A"`) and **Thread B** (send `"Say only: ready-B"`).
   - Inspect running `codex` child processes and open Unix sockets:
     - macOS/Linux: `ps aux | grep -i codex` and `lsof -U | grep -i codex`
     - Verify whether Desktop spawned its own private `codex app-server` (and note its binary path and `--version`), whether `~/.codex/app-server-control/app-server-control.sock` exists, and whether Thread A and Thread B appear in `codex` thread storage under `~/.codex` (e.g., check `sqlite3 ~/.codex/state_*.sqlite "select id, title from threads order by updated_at desc limit 5;"` read-only).
   - **Record:** Desktop app version, bundled `codex app-server --version`, whether a shared daemon socket is used by default, and the exact UUIDv7 for Thread A and Thread B.

2. **Test same-chat idle wake via `codex queue` (Experiment 1)**
   - Keep **Thread A** open and idle in Desktop (and also test with **Thread B** open in the foreground while targeting **Thread A** in the background).
   - Run:
     ```bash
     codex queue --thread <THREAD_A_UUID> --message "Synthetic Agent Wake check #1: reply only with ACK-1."
     ```
   - Wait 15 seconds.
   - **Record:** Does Thread A wake automatically within ~10–15 seconds inside the Desktop UI? Does it stay on the exact same Thread A (`<THREAD_A_UUID>`), without touching Thread B? Does Desktop show a queued badge before dispatch?

3. **Test open-chat protections (composer draft, active turn, approval prompt, Stop)**
   - **3a (Unsent draft):** Type `"unfinished user draft text"` into Thread A's composer box **without pressing Send**. Run `codex queue --thread <THREAD_A_UUID> --message "Synthetic draft check: reply only with ACK-DRAFT."` and wait 15 seconds.
     - **Record:** Did the wake fire while draft text was present? Was the unsent draft text preserved, cleared, or merged?
   - **3b (Active turn):** Start a slow turn in Thread A (e.g., `"Run sleep 15 in shell then say done"`). While it is running, run `codex queue --thread <THREAD_A_UUID> --message "Synthetic busy check: reply only with ACK-BUSY."`.
     - **Record:** Did it queue cleanly without interrupting/steering the active turn, and dispatch after the active turn completed?
   - **3c (Pending approval):** Trigger an approval prompt in Thread A, leave it unanswered, and run `codex queue`.
     - **Record:** Did the queued message wait until approval was resolved, or break the prompt?
   - **3d (Stop/Interrupted + reopen):** Start a turn, click **Stop**, then run `codex queue`. Quit and relaunch Desktop, and reopen Thread A.
     - **Record:** Did Desktop hold the queued message without auto-dispatching both before and after relaunch (matching standalone Probe 2E)?

4. **Test closed-session / relaunch resume (Experiment 2)**
   - Fully quit the ChatGPT desktop app (`Cmd+Q` / Quit). Confirm no Desktop `codex app-server` remains running.
   - Run:
     ```bash
     codex queue --thread <THREAD_A_UUID> --message "Synthetic cold resume check: reply only with ACK-COLD." --resume
     ```
   - Record stdout/stderr (expect `--resume` warning if no local daemon is running).
   - Relaunch the ChatGPT desktop app, open **Codex**, and click **Thread A**.
   - **Record:** Did Thread A automatically dispatch `ACK-COLD` upon opening? Did Thread B remain untouched?

5. **Test CLI `/app` writer handoff, MCP pull, and trusted hooks**
   - From Codex CLI (`codex` in `/tmp/aw-desktop-test-repo`), run `/app`.
     - **Record:** Does Desktop open the same thread ID? What happens if you leave the CLI TUI open and try to send a turn in Desktop (does Desktop hit `already has an active writer`, negotiate handoff, or require closing the CLI)?
   - Add a synthetic `UserPromptSubmit` hook in `~/.codex/hooks.json`, approve it in Desktop (**Settings > Hooks** / **Review hooks**), send a turn in Thread A, and verify the `additionalContext` is visible to the model.
   - **Teardown:** Remove the test hook from `~/.codex/hooks.json`, delete Thread A/B in Desktop, and remove `/tmp/aw-desktop-test-repo`.

---

## 8. Recommended Follow-Ups

### 8.1 Paste-Ready Adapter Follow-Up (Supported Now + Verification Gate)

> **Title:** `Codex Desktop adapter: MCP pull + trusted next-turn hook baseline (and local codex queue verification)`
>
> **Scope:**
> 1. Implement the documented, local-only Codex Desktop baseline built on generic Agent Wake APIs:
>    - **Pull & explicit ACK:** MCP server tools (`events.list`, `events.show`, `events.ack`) configured via `~/.codex/config.toml` / project `.codex/config.toml`. Only explicit `events.ack` sets `acked_at`.
>    - **Next-turn context:** Bundled plugin `SessionStart` + `UserPromptSubmit` hooks querying Agent Wake for a compact pending-event summary for the active `thread.id` / workspace `cwd`, emitting `hookSpecificOutput.additionalContext` (with setup instructions for one-time hash trust in Desktop `Settings > Hooks`).
> 2. Before enabling automated idle wake, complete the local manual verification runbook in `docs/clients/codex-desktop.md` §7 against live ChatGPT Desktop (verifying `codex queue` 10s SQLite wake, bundled runtime parity, unsent composer draft safety, interrupted-thread hold, and `/app` writer handoff).
> 3. Enforce hard adapter invariants:
>    - Do **not** use `turn/start` or treat "check idle then `turn/start`" as atomic (silently steers active turns).
>    - Do **not** park `wake_if_open` messages in a closed host queue as a fallback, and do **not** drain unrelated pre-existing queued items on an authorized resume.
>    - Keep `capabilities.requiredHumanApproval = false` and never claim `verification_owner`.
>    - Do **not** rely on undocumented `CODEX_APP_SERVER_USE_LOCAL_DAEMON=1`.
>    - Advance only `wake.confirm` / duplicate suppression from correlated host turn events (`turn/completed` with `status: "completed"`); **never** set `acked_at` from host events, hooks, or `codex queue` exit `0` — require explicit `events.ack` from the consumer/model/user.

### 8.2 Paste-Ready Upstream Request (`openai/codex`)

> **Title:** `Supported local external-event wake contract for ChatGPT/Codex Desktop threads`
>
> **Summary:** Local developer tools (CI monitors, PR review watchers, local task runners) need a supported, safe way to notify or wake an existing local Codex desktop coding thread (`thread.id`) when an external event completes — without polling the model on a timer or spawning a duplicate thread.
>
> **Gaps observed in standalone `codex 0.177.4` (`50c90d2e`) / audited in `openai/codex@709e721f`:**
> 1. Event-triggered automations are web/mobile only and unavailable on Desktop/CLI/IDE.
> 2. Stock Desktop spawns a private `codex app-server` with no documented local attach contract (`CODEX_APP_SERVER_USE_LOCAL_DAEMON=1` in #31991 is undocumented/internal).
> 3. `thread/queue/*` + `codex queue` is still gated behind `experimentalApi`, relies on a 10s SQLite `data_version` poll across processes, cannot cold-wake an unloaded thread without a local daemon, drains unrelated pre-existing queued items on `thread/resume`, has no composer-draft safety check, hides post-interrupt hold behind `thread/read` `status: "idle"`, and deletes queued rows before turn completion (losing items on failed turns).
> 4. There is no inbound passive thread-notice RPC (to surface an event banner inside a specific Desktop thread without spending a model turn).
>
> **Requested primitives:**
> 1. Documented, supported local control contract for Desktop threads (either stabilized `codex queue` / `thread/queue/*` cross-process contract with guaranteed Desktop parity, or documented opt-in shared local `app-server` daemon).
> 2. Idle-only & composer-draft-safe wake mode (`wake_if_idle_and_no_draft`, never steering an active turn, never parking stale wakes on closed threads, and never clobbering unsent user input).
> 3. Optional inbound thread-scoped passive notice API (display a non-intrusive badge/banner on a target `thread.id` without triggering a model turn).
> 4. Clear delivery/completion semantics (keep or expose failure status for queued items until turn completion, or emit durable delivery receipts keyed by `client_user_message_id`).

---

## 9. Primary Sources Cited

- OpenAI docs — ChatGPT desktop app (redirect target of `developers.openai.com/codex/app/`): https://learn.chatgpt.com/docs/app
- OpenAI Help — Moving to the new ChatGPT desktop app: https://help.openai.com/en/articles/20001276-moving-to-the-new-chatgpt-desktop-app
- OpenAI docs — Open source in Codex: https://learn.chatgpt.com/docs/open-source
- OpenAI docs — Codex App Server (redirect target of `developers.openai.com/codex/app-server/`): https://learn.chatgpt.com/docs/app-server
- OpenAI docs — Automations / Scheduled tasks: https://learn.chatgpt.com/docs/automations
- OpenAI docs — Hooks: https://learn.chatgpt.com/docs/hooks
- OpenAI docs — Build plugins: https://developers.openai.com/plugins/build/plugins.md
- OpenAI docs — MCP: https://learn.chatgpt.com/docs/extend/mcp
- OpenAI docs — Notifications: https://learn.chatgpt.com/docs/notifications
- OpenAI docs — Advanced configuration: https://learn.chatgpt.com/docs/config-file/config-advanced
- OpenAI docs — Environment variables: https://learn.chatgpt.com/docs/config-file/environment-variables
- Upstream issue — Desktop & local daemon env var discussion: https://github.com/openai/codex/issues/31991
- Tested release binary: `codex-cli 0.177.4` (`@openai/codex@0.177.4`, tag `rust-v0.177.4` -> commit `50c90d2e9294930c2a5ee77eb106498f1e2a096e`)
- Audited upstream source (`openai/codex` @ `709e721fb1c718dc7c5d126693015fa08b3497b7`):
  - `codex-rs/cli/src/desktop_app/mac.rs` & `windows.rs` (desktop bundle identity)
  - `codex-rs/tui/src/app/history_ui.rs` (`open_desktop_thread` `/app` handoff)
  - `codex-rs/tui/src/session_queue_commands.rs` (`codex queue` CLI)
  - `codex-rs/app-server/src/request_processors/thread_queue_processor.rs` (`thread/queue/*` RPCs)
  - `codex-rs/ext/queue/src/service.rs` & `lib.rs` (`QueuedItemService`, 10s `watch_external_messages`, `dispatch_if_idle`, `ThreadLifecycleContributor`)
  - `codex-rs/app-server/src/extensions.rs` (unconditional `codex_queue_extension::install`)
  - `codex-rs/app-server/src/request_processors/turn_processor.rs` (`start_or_steer_turn`)
  - `codex-rs/app-server/src/outgoing_message.rs` (`human_approval_connections`, `verification_owner`)
  - `codex-rs/app-server/tests/suite/v2/thread_queue.rs` & `mcp_event_stream.rs`
  - `codex-rs/rmcp-client/src/logging_client_handler.rs` (log-only MCP notification handler)
  - `codex-rs/hooks/src/config_rules.rs` & `engine/discovery.rs` (`[hooks.state."<key>"]` trust hashes)
