# Antigravity Desktop App — Wake Capability Research (AW-06)

- **Tracking issue:** [`rwjblue/agent-wake#8`](https://github.com/rwjblue/agent-wake/issues/8) (part of [`#2`](https://github.com/rwjblue/agent-wake/issues/2) · [`#1`](https://github.com/rwjblue/agent-wake/issues/1))
- **Scope:** Original **Antigravity Desktop App** (`antigravity`, Electron hub build) only. No production adapter; no behavior inferred from the `agy` CLI. Shared cross-client comparison is left to AW-07 ([`#17`](https://github.com/rwjblue/agent-wake/issues/17)).
- **Date investigated:** December 15, 2026

## Executive Summary

**Yes — a custom Antigravity App sidecar can route an unscheduled external event to an arbitrary existing saved conversation by UUID without a polling model or UI automation, including after quitting and reopening the app.** That capability is *not* limited to automations reusing their own conversation or creating a new chat.

However, experimental probing against the real **Antigravity Desktop App v2.41.1** (`2.41.1-6030960702128128`, Linux x64) revealed **five critical operational and safety hazards** in the underlying `agentapi send-message` primitive that any adapter must mitigate, and **live signed-in LLM/UI behaviors remain unknown** because this remote Linux VM does not hold a signed-in Google account:

1. **Two distinct delivery modes with an attribution vs. validation tradeoff:**
   - Default `agentapi send-message [--title=...] <conversation_id> <content>` calls `LanguageServerService/SendAgentMessage` with `"sender": "system"` and sidecar `sourceMetadata`, **but silently returns exit code `0` for non-existent and deleted conversation UUIDs**, writing orphaned files under `~/.gemini/antigravity/brain/<uuid>/.system_generated/messages/`. On an empty 0-step conversation it wrote the message file without invoking the executor; on a conversation with at least one prior step (including after full App quit and relaunch), it loaded the trajectory from disk and invoked the agent executor.
   - `agentapi send-message --as-user [--model=...] <conversation_id> <content>` calls `LanguageServerService/SendUserCascadeMessage`, validates trajectory existence (`NotFound`, exit `1` for missing/deleted UUIDs), and invokes the executor immediately even on a 0-step conversation — **but impersonates the user (`"sender": "user"`), forbids `--title`, and reverts to the model the conversation *started* with** (not its latest model) whenever `--model` is omitted.
2. **No busy-turn queueing or atomic idle check:** `send-message` has no `--queue` or `--if-idle` flag (verified: `--queue` exits `1` with `flag provided but not defined: -queue`). Upstream [`google-antigravity/antigravity-cli#2397`](https://github.com/google-antigravity/antigravity-cli/issues/2397) documents that sending while a conversation is mid-turn injects into the active turn's execution rather than queueing after turn completion. An adapter must pre-check `product.v1.ConversationService/GetConversation` (`state.runState == "RUN_STATE_IDLE"`), which reduces — but cannot eliminate — a narrow TOCTOU window.
3. **Silent delivery to archived conversations:** Both default and `--as-user` returned exit `0`, wrote message payloads, and triggered execution against an archived conversation (`annotations.archived == true`) without rejecting or unarchiving it.
4. **No native delivery or completion confirmation:** Exit code `0` confirms only enqueueing (confirmed both experimentally and in the app's built-in `automation` skill `verifying_delivery.md`).
5. **Startup double-spawn hazard:** During Phase 2 relaunch testing, the sidecar manager spawned the same sidecar twice ~1 second apart across server startup/refresh. Without durable idempotency keys and a single-flight lock, a bridge can double-deliver on launch.

---

## Test Environment, Version & Primary Sources

### Tested Client Build & Requirements

| Item | Value |
| --- | --- |
| **Client** | Antigravity Desktop App (Electron `44.9.1`, language server `hub-2.41.1`) |
| **Version / Build** | `2.41.1` (`2.41.1-6030960702128128`, released December 15, 2026) |
| **Linux x64 artifact** | `https://storage.googleapis.com/antigravity-public/antigravity-hub/2.41.1-6030960702128128/linux-x64/Antigravity.tar.gz` |
| **Host OS (VM)** | Ubuntu 24.04.5 LTS (`Linux 6.12.115+ x86_64`), headless via `xvfb-run` |
| **Platform requirements** | macOS 13+, Windows 10+, Linux with `glibc >= 2.28` and `glibcxx >= 3.4.25` ([download page](https://antigravity.google/download)) |
| **Authentication in VM** | **None (disposable `HOME`, no Google sign-in).** Antigravity's `language_server` boots, exposes `ConversationService` and `agentapi`, starts enabled sidecars, persists SQLite/proto conversations across relaunch, and invokes the agent executor up to model/auth construction (`failed to construct executor: plan model not specified`) without sign-in. Actual LLM inference and signed-in desktop GUI interaction require a signed-in Google account and are marked **unknown** below. |

### Primary Sources Inspected (December 15, 2026)

**Official Antigravity documentation:**
- [Sidecars](https://antigravity.google/docs/sidecars) — global and plugin sidecar layout, `sidecar.json`, `config.json` enablement, runtime directories (`~/.gemini/antigravity/sidecar_data/<id>/{data,logs,events}`), `agentapi` on `PATH`, `"builtin": "schedule"`.
- [Plugins](https://antigravity.google/docs/plugins/), [Build Plugins](https://antigravity.google/docs/build-plugins), and [Plugin JSON Schema v1](https://antigravity.google/schemas/v1/plugin.json) — bundle layout (`skills/`, `agents/`, `rules/`, `mcp_config.json`, `hooks.json`, App-only `sidecars/`), `"disabled": true`, Agent Plugins 1.1.0 portable `hooks.json` (`v2.39.0+`).
- [Hooks](https://antigravity.google/docs/hooks) — `SessionStart`, `PreToolUse`, `PostToolUse`, `PreInvocation`, `PostInvocation`, `Stop` (plus `UserPromptSubmit` in Agent Plugins 1.1.0); common stdin fields (`conversationId`, `rootConversationId` in `v2.38.0+`, `transcriptPath`, `workspacePaths`, `cwd`, `modelName`); `injectSteps` and `PostToolUse.overwriteResult`; fail-open semantics.
- [Schedule command (`/schedule`)](https://antigravity.google/docs/commands/schedule/) — conversation-scoped `schedule` tool (`DurationSeconds` + `TimerCondition`, `CronExpression` + `MaxIterations` + `IsDaemon`).
- [Automation command (`/automation`)](https://antigravity.google/docs/commands/automation) — scheduled sidecars using `"builtin": "schedule"` + `agentapi new-conversation` (and `--reuse-conversation`, added in `v2.38.0`), unattended tool permissions.
- [Changelog](https://antigravity.google/docs/changelog/), [Permissions & Unattended Runs](https://antigravity.google/docs/learn/permissions-and-unattended-runs.md), [Projects](https://antigravity.google/docs/projects.md).

**Bundled v2.41.1 artifacts inspected directly from the extracted Linux x64 binary:**
- `resources/bin/language_server agentapi --help` (and per-subcommand `--help`).
- `~/.gemini/antigravity/builtin/skills/automation/SKILL.md` and `references/verifying_delivery.md` (explicitly confirms `--reuse-conversation` substitutes `agentapi send-message --as-user` targeting the automation's own latest unarchived conversation, confirms exit `0` is enqueue-only, and documents Linux sidecar sandbox fields).
- `~/.gemini/antigravity/builtin/skills/conversations/SKILL.md` (Connect HTTP+JSON spec for `product.v1.ConversationService`: `CreateConversation`, `ListConversations`, `GetConversation`, `UpdateConversation`, `DeleteConversation`; no `SendMessage` RPC).
- `~/.gemini/antigravity/builtin/skills/plugin/SKILL.md` (documents plugin auto-enablement vs `"disabled": true` and `customization://<dir>` links).
- `~/.gemini/antigravity/lib/node_modules/sidecar_sdk/index.mjs` (first-party `SidecarApp` wrapper around `ANTIGRAVITY_AGENTAPI_EXE`; exposes `sendMessage`, `newConversation`, `getConversationMetadata`, does not expose `--as-user`).

**Upstream issues (`google-antigravity/antigravity-cli`) and lead issue:**
- [`google-antigravity/antigravity-cli#2397`](https://github.com/google-antigravity/antigravity-cli/issues/2397) — `agentapi send-message` lacks `--queue`; sending while mid-turn injects into the active turn.
- [`google-antigravity/antigravity-cli#2402`](https://github.com/google-antigravity/antigravity-cli/issues/2402) — confirms macOS Desktop App `agentapi --help` matches Linux v2.41.1; `send-message --as-user "/compact"` sends literal text, not a slash command.
- [`google-antigravity/antigravity-cli#2012`](https://github.com/google-antigravity/antigravity-cli/issues/2012) — in-conversation `/schedule` (`IsDaemon: true`) is lost on app/server restart; automations cannot target an arbitrary existing conversation.
- [`google-antigravity/antigravity-cli#2000`](https://github.com/google-antigravity/antigravity-cli/issues/2000) — `product.v1.ConversationService` has no `SendMessage` RPC.
- [`google-antigravity/antigravity-cli#1712`](https://github.com/google-antigravity/antigravity-cli/issues/1712), [`#2252`](https://github.com/google-antigravity/antigravity-cli/issues/2252), [`#2308`](https://github.com/google-antigravity/antigravity-cli/issues/2308) — inter-conversation `send_message` tool cross-project restriction and idle-peer wake bugs (distinct from sidecar `agentapi`, though `SendAgentMessage` shares revival paths).
- [`rwjblue/agent-pr-alerts#49`](https://github.com/rwjblue/agent-pr-alerts/issues/49) (sidecar bridge proposal lead) and [`#45`](https://github.com/rwjblue/agent-pr-alerts/issues/45) (native plugin lead).

---

## Surface Comparison: Sidecars vs. Plugins vs. `/schedule` vs. `/automation`

| Mechanism | Trigger Model | Can target an arbitrary existing conversation? | Survives App quit & relaunch? | Requires a repeating/polling LLM prompt? | Suitability for Agent Wake |
| --- | --- | --- | --- | --- | --- |
| **Custom App Sidecar** (`sidecars/<name>/sidecar.json` with `command`) | Long-lived local process managed by `language_server`; receives `agentapi` on `PATH`, `ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN` | **Yes (observed)** — `agentapi send-message <uuid> <text>` targets any existing saved conversation UUID directly | **Yes (observed)** — sidecar restarts with the App and can address pre-existing saved UUIDs on demand | **No** — pure event-driven local bridge | **Primary wake transport** (with pre-flight `GetConversation` guard + idempotency ledger) |
| **Plugin Hooks, MCP & Skills** (`plugin.json`, `hooks.json`, `mcp_config.json`, `skills/`) | Synchronous turn/tool lifecycle hooks (`SessionStart`, `PreInvocation`, `PostInvocation`, `PreToolUse`, `PostToolUse`, `Stop`, `UserPromptSubmit`); on-demand MCP/skill calls | **No (cannot wake idle chats)** — only runs inside an active turn; provides `conversationId`/`rootConversationId` on stdin | **Yes** — plugin remains installed across restarts | **No** (hooks run on user turns; MCP is pull) | **Companion layer**: session registration, next-turn context injection, pull tools, and delivery/turn-completion acks |
| **In-Conversation `/schedule`** (`schedule` tool) | One-shot timer (`DurationSeconds` + `TimerCondition`) or cron (`CronExpression`, `IsDaemon`) inside one conversation | **No** — scoped strictly to the conversation that created it | **No (documented + observed restart notice + `#2012`)** — server restart emits `[Notice] All your subagents and background tasks have been stopped due to server restart` | **Yes** (polling cron burns LLM turns on empty checks) | **Not suitable** as wake transport; useful only as a control in local tests |
| **`/automation`** (`sidecar.json` with `"builtin": "schedule"` + `agentapi new-conversation`) | Cron schedule evaluated by the built-in scheduler | **No (documented)** — either starts a brand-new conversation each tick, or with `--reuse-conversation` (`v2.38.0+`) reuses **only that automation's own latest unarchived conversation** via `send-message --as-user` | **Yes** — sidecar config persists on disk | **Yes** (cron-driven, not unscheduled external push) | **Not suitable** for routing external events to arbitrary existing sessions |

**Direct answer to `#8`'s framing question:** Only a **custom command sidecar** (global or bundled in a plugin) can route an unscheduled external event to an arbitrary existing saved conversation without polling an LLM. `/automation` cannot target an arbitrary pre-existing conversation, `/schedule` cannot accept arbitrary external events and dies on app restart, and plugins without a sidecar can only pull or inject context on the next user turn.

---

## Verification of `agent-pr-alerts#49` Leads

Every concrete assumption in [`rwjblue/agent-pr-alerts#49`](https://github.com/rwjblue/agent-pr-alerts/issues/49) was tested directly against Antigravity Desktop App v2.41.1:

| Claim / Lead in `agent-pr-alerts#49` | Observed Result on Antigravity App v2.41.1 |
| --- | --- |
| Sidecar runs locally under App lifecycle and gets `agentapi` on `PATH` | **Confirmed (observed).** App writes `~/.gemini/antigravity/bin/agentapi` wrapping `resources/bin/language_server agentapi "$@"` and injects `ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN`, `ANTIGRAVITY_AGENTAPI_EXE`, `ANTIGRAVITY_SOURCE_METADATA`, and `ANTIGRAVITY_EXECUTABLE_DATA_DIR`. |
| `agentapi send-message <recipient_id> <content>` can target an arbitrary existing conversation UUID | **Confirmed with caveats (observed).** Works across saved conversations and after App quit/relaunch without creating a new chat. **Caveat 1:** on a 0-step empty conversation, default `send-message` queued `.system_generated/messages/<id>.json` without invoking the executor; on a `>=1`-step conversation, it invoked the executor. **Caveat 2:** silently returns exit `0` for missing and deleted UUIDs. |
| Attribution of `agentapi send-message` vs `--as-user` | **Diverged sharply (observed).** Default `send-message` sends `"sender": "system"` with optional `--title` and sidecar `sourceMetadata` (`LanguageServerService/SendAgentMessage`). `--as-user` sends `"sender": "user"`, **rejects `--title`** (`--title cannot be used with --as-user`), and defaults to the conversation's *initial* model unless `--model` is explicitly passed (`LanguageServerService/SendUserCascadeMessage`). |
| `agentapi send-message` validates target existence or busy state | **Refuted (observed).** Default `send-message` exits `0` on non-existent and deleted UUIDs and creates orphan `brain/<id>/.system_generated/messages/` dirs. Both modes deliver into `archived: true` conversations without error or unarchiving. Neither mode has `--queue` or `--if-idle` (`#2397`). |
| Sidecars are disabled by default until opted in via `config.json` | **Nuanced (observed).** True for **global** sidecars (`~/.gemini/config/sidecars/<id>/sidecar.json`) and for plugins setting `"disabled": true` in `plugin.json`. **False** for plain user plugins without `"disabled": true` (and without sidecar `inputs`/`agent_permissions`): `MIGRATION_ID_PLUGIN_ENABLEMENT` auto-enabled the plugin and started its sidecar on first boot. Plugins shipping a sidecar should set `"disabled": true` unless immediate activation is intended. |
| `projectId` in `config.json` is required for `agentapi new-conversation` | **Refuted (observed).** `agentapi new-conversation` succeeded (exit `0`, creating a conversation in `"outside-of-project"`) with no `projectId` in `config.json`. Setting a non-existent `projectId` caused `new-conversation` to fail with `NotFound`, while `send-message` (both modes) still succeeded against an existing conversation in `"outside-of-project"`. |
| `product.v1.ConversationService` can send messages directly | **Refuted (documented + `#2000`).** `ConversationService` supports `CreateConversation`, `ListConversations`, `GetConversation`, `UpdateConversation`, and `DeleteConversation` only; there is no `SendMessage` RPC. It *is* essential as the pre-flight inspection API (`GetConversation` -> existence, `annotations.archived`, `state.runState`). |

---

## Capability Matrix (Antigravity Desktop App v2.41.1)

Each capability is reported separately with its exact evidence status (**observed**, **documented only**, **unsupported**, or **unknown**):

| Capability | Status | Details & Evidence |
| --- | --- | --- |
| **Pull** (agent reads pending events on demand) | **Observed** (local RPC/CLI) / **Documented only** (MCP tool invocation during live LLM turn) | Plugins support `mcp_config.json`, `skills/`, and shell commands; `ConversationService` and local CLI/MCP endpoints are reachable over localhost. Live agent tool invocation inside a signed-in turn was not run without a Google account. |
| **Passive notification** (surface event in UI without starting a turn) | **Unsupported** (in `agentapi` / `ConversationService`) / **Documented only** (sidecar UI panel) | Neither `agentapi` nor `ConversationService` offers a non-waking toast/badge/banner RPC. Sidecars can render an embedded web panel via `sidecar_sdk` + `ANTIGRAVITY_SIDECAR_WEB_PORT` (documented only; not a conversation-inline passive notice). Note: default `send-message` on a 0-step conversation stayed passive, but on a `>=1`-step conversation it attempted executor revival. |
| **Next-turn context** (inject event context when user next sends a prompt) | **Documented only** | `hooks.json` supports `SessionStart`, `PreInvocation`, `PostInvocation` returning `injectSteps` (`systemMessage`/`userMessage`/`errorMessage`), `PostToolUse` returning `overwriteResult` (`v2.38.0+`), and Agent Plugins 1.1.0 `UserPromptSubmit` (`v2.39.0+`). Documented caveat: `injectSteps` remains in conversation history permanently, and hooks fail open on error. Not live-triggered in this VM because no signed-in user turn ran. |
| **Same-chat idle wake** (wake existing idle conversation A without disturbing B) | **Observed (IPC & executor dispatch)** / **Unknown (signed-in LLM turn & GUI)** | **Observed:** Both `send-message` (on `>=1`-step conv A) and `send-message --as-user` routed exclusively to A's UUID, left control B completely untouched (no `updateTime`, no `brain/<idB>/.system_generated/messages/`), wrote A's message file, advanced A's `state.updateTime`, and entered the executor up to `plan model not specified`. **Unknown:** signed-in LLM turn completion, visual attribution in the App UI, keeping UI focus on B, preserving an unsent draft in A, pending tool approval behavior, and active-turn `Stop` interaction. |
| **Exact closed-session resume** (target saved conversation A after App quit & relaunch) | **Observed (on-demand trajectory load & executor dispatch)** / **Unknown (signed-in LLM turn & GUI)** | **Observed:** After killing Antigravity completely and relaunching onto a new `language_server` port, `ListConversations` reconciled the exact 3 saved conversations (`A`, `B`, `D`; deleted `E` stayed absent). Both `send-message` and `send-message --as-user` targeted A's exact `trajectory_id`, loaded it on demand, created **zero** new conversations, left control B untouched, advanced A's `updateTime`, and invoked the executor. **Unknown:** full signed-in turn execution and UI state after relaunch. |
| **Confirmation** (proof that target received, accepted, or completed wake) | **Unsupported** (natively in `agentapi`) | **Observed & documented:** `agentapi send-message` exits `0` immediately on enqueue (and default mode exits `0` even for non-existent/deleted UUIDs). `verifying_delivery.md` explicitly states exit `0` is not proof of completion. Confirmation must be built by the adapter + Agent Wake via pre-flight `GetConversation` + explicit ack (e.g., `PostInvocation`/`Stop` hook or Agent Wake MCP ack tool, with `GetConversation` `runState`/`updateTime` observation as fallback). |

---

## Architecture, Identity, Concurrency & Failure Modes

### Is a Local-Only Integration Possible?

**Yes (observed).** Antigravity App's `language_server` listens on `localhost` (`http://$ANTIGRAVITY_LS_ADDRESS` for Connect HTTP+JSON and `h2c` gRPC for `agentapi`). No cloud relay, external webhook, or network-exposed socket is needed.

**Why a managed App sidecar is required instead of reading `daemon/hub_*.json`:**
In Experiment 6, an external non-sidecar process discovered `~/.gemini/antigravity/daemon/hub_<httpPort>.json` (undocumented internal file) and was able to call `ConversationService/CreateConversation` and default `language_server agentapi send-message`, **but**:
1. `send-message --as-user` failed pre-RPC (`--as-user can only be used by a sidecar, such as a scheduled automation`).
2. Language server logs printed `[LS Auth Telemetry] Scoped token RPC called: principal="sidecar" ... enforcement_enabled=false`, indicating scoped-token enforcement is instrumented and can be enabled in a future release.
3. Hard app termination left stale `daemon/hub_<port>.json` files on disk (observed directly after Phase 1: `hub_33583.json` remained alongside new port `43951`).

Therefore, the Antigravity Desktop adapter should run as an **App-managed plugin sidecar** communicating over local IPC (Unix domain socket / named pipe / loopback HTTP) with the local Agent Wake daemon.

### Target Identification

- **Primary routing key:** `conversationId` (UUID, e.g. `6d4e793c-9303-4472-a9b7-a21bb42fc428`). Immutable across App restarts and persisted in the local trajectory store.
- **Hierarchy guard:** `rootConversationId` (and `parentConversationId` / `nestingDepth` from `get-conversation-metadata` or `GetConversation`). Agent Wake bindings should record `rootConversationId` and refuse to bind ephemeral subagent child conversations (`nestingDepth > 0`) unless explicitly requested.
- **Context metadata (not sole key):** `projectId` (e.g. `"outside-of-project"` or a project ID) and `workspaceUris` — used for human-readable status, matching workspaces, and verifying the conversation still belongs to the expected repo.
- **How a conversation registers itself with Agent Wake:** Every agent shell receives `ANTIGRAVITY_CONVERSATION_ID` (and `ANTIGRAVITY_PROJECT_ID`), and every hook (`SessionStart`, `PreInvocation`, `Stop`, etc.) receives `conversationId`, `rootConversationId`, `workspacePaths`, and `cwd` on stdin. A companion plugin hook or MCP registration tool can register `(conversationId, rootConversationId, workspacePaths)` with Agent Wake without asking the user to copy UUIDs.

### Concurrency, Lifecycle Transitions & Failure Modes

| Condition | Observed / Documented Behavior | Required Adapter Mitigation |
| --- | --- | --- |
| **Target busy (`RUN_STATE_RUNNING` or `RUN_STATE_CANCELLING`)** | `agentapi send-message` has no `--queue` flag; upstream [`#2397`](https://github.com/google-antigravity/antigravity-cli/issues/2397) reports mid-turn injection steers the active execution. | Pre-check `GetConversation.state.runState == "RUN_STATE_IDLE"`. If busy, defer and retry with backoff (or wait for a `Stop`/`PostInvocation` hook signal from that conversation). Acknowledge the small remaining TOCTOU window until upstream adds `--queue` / `--if-idle`. |
| **Target deleted or unknown UUID** | Default `send-message` returns exit `0` and creates an orphan `brain/<uuid>/.system_generated/messages/` directory; `--as-user` returns exit `1` (`NotFound`). | Always pre-check `GetConversation` before calling `send-message`. On HTTP `404` (`not_found`), fail permanently and mark the Agent Wake target binding tombstoned/stale. |
| **Target archived (`annotations.archived == true`)** | Both default and `--as-user` return exit `0`, write messages, and invoke the executor without unarchiving. | Pre-check `annotations.archived`. Reject/park events for archived conversations by default (do not silently wake hidden chats). |
| **Target is a brand-new 0-step conversation** | Default `send-message` wrote `.system_generated/messages/<id>.json` without invoking the executor; `--as-user` invoked the executor. | Only bind/wake conversations after at least one turn (`SessionStart` / `PostInvocation`), or document the `--as-user` tradeoff if waking an empty chat is ever required. |
| **Attribution vs. `--as-user` model drift** | Default `send-message` gives honest `"sender": "system"` + `--title` + `sourceMetadata`, while `--as-user` spoofs `"sender": "user"`, forbids `--title`, and reverts to the conversation's *initial* model unless `--model` is passed. | Prefer **default `send-message`** if signed-in local verification confirms it reliably wakes an idle `>=1`-step conversation; treat `--as-user` only as an opt-in fallback and warn about attribution/model drift. |
| **Sidecar double-spawn on App launch/refresh** | Observed in Phase 2 (`sidecar.log`): sidecar started twice ~1s apart on relaunch, both executing before exit. | Enforce a single-flight lockfile/socket per sidecar data dir **and** durable per-`event_id` deduplication before calling `agentapi`. |
| **App not running** | Sidecar is stopped when the App is closed; `language_server` is down. | Agent Wake queues events durably; when the App reopens, the sidecar reconnects, drains due pending events (respecting TTL/coalescing), and resumes the exact saved `conversationId`. |
| **Unattended tool permissions** | Documented (`permissions-and-unattended-runs.md`): tools not pre-approved are auto-denied in unattended runs (or wait on approval in interactive chats). | Keep wake prompts read-only/triage-oriented by default, or rely on explicit user approval / documented `agent_permissions`. |
| **Linux sidecar sandboxing** | Built-in `automation` skill documents Linux sandboxing (`sandbox.read_only_paths`, `sandbox.read_write_paths`, `sandbox.allowed_http_hosts`). In our test runs `sidecar.log` reported `runs unsandboxed`, but future or hardened configs may restrict loopback HTTP/files. | Declare minimal `sandbox` allowances if packaging for sandboxed Linux environments, and surface clear startup diagnostics if loopback IPC to Agent Wake is blocked. |

### Avoiding Duplicate Delivery

Because `agentapi send-message` has **no idempotency key** and **no synchronous delivery confirmation**, duplicate prevention must combine four layers:

1. **Stable event key (`event_id` + `target_conversation_id`):** Assigned by Agent Wake (e.g., `(source, external_event_id, revision, conversation_id)`), with optional coalescing of superseded events while a target is busy or offline.
2. **Durable dispatch journal (write-ahead intent):** Record `dispatching` with a lease before invoking `agentapi send-message`, transition to `enqueued` on exit `0`, and never re-send an already `enqueued` event automatically across sidecar crashes/double-spawns without checking whether a turn started (`updateTime` advanced or hook ack arrived).
3. **Single-flight sidecar lock:** Only one bridge instance per App profile pulls from Agent Wake at a time (mitigating the observed startup double-spawn).
4. **Hook vs. sidecar coordination:** If both a `PreInvocation` hook (next-turn context) and the sidecar (idle wake) are enabled, both must consume from the **same** Agent Wake ledger so an event injected into a user-initiated turn is marked `delivered` and not re-sent by the sidecar.

### Responsibility Split: Generic Agent Wake Service vs. Antigravity Desktop Adapter

| Responsibility | Owner | Rationale |
| --- | --- | --- |
| Event ingestion, normalization, filtering, coalescing, TTL, quiet hours | **Generic Agent Wake service** | Harness-agnostic policy and scheduling. |
| Session registry (`target_id` <-> workspace/repo/branch/PR metadata), liveness & tombstoning | **Generic Agent Wake service** | Shared across all harnesses (Claude Code, Codex, Pi, Antigravity, etc.). |
| Durable delivery ledger, idempotency keys, retry/backoff, lease management, ack state machine (`pending` -> `enqueued` -> `confirmed` / `expired` / `stale`) | **Generic Agent Wake service** | Prevents duplicate delivery and unifies confirmation tracking across harnesses that lack native acks. |
| Packaging as an Antigravity plugin (`plugin.json` with `"disabled": true`, `sidecars/`, `hooks.json`, optional MCP/skill) | **Antigravity Desktop adapter** | Client-specific discovery, opt-in lifecycle, and `ANTIGRAVITY_*` env injection. |
| Single-flight sidecar daemon connecting local Agent Wake IPC to `ANTIGRAVITY_LS_ADDRESS` / `agentapi` | **Antigravity Desktop adapter** | Client-specific IPC, CSRF header, and startup double-spawn guard. |
| Pre-flight `product.v1.ConversationService/GetConversation` check (existence, `archived`, `runState == RUN_STATE_IDLE`, `rootConversationId`) | **Antigravity Desktop adapter** | Compensates for `agentapi`'s missing validation, silent exit `0`, and lack of `--queue`. |
| Formatting and invoking `agentapi send-message` (default vs opt-in `--as-user` + `--model`) | **Antigravity Desktop adapter** | Client-specific CLI flags and attribution rules. |
| Emitting session registration and turn-completion/idle signals from `SessionStart` / `PreInvocation` / `PostInvocation` / `Stop` hooks | **Antigravity Desktop adapter** | Provides the confirmation and idle-transition signals that `agentapi` does not return. |

---

## Sanitized Experimental Evidence

All experiments were executed on December 15, 2026 against Antigravity Desktop App `v2.41.1` (`2.41.1-6030960702128128`, Linux x64) inside fresh temporary `HOME` directories via [`experiments/antigravity-desktop/run-headless-probe.sh`](../../experiments/antigravity-desktop/run-headless-probe.sh). No live profile, credentials, or external paid APIs were touched.

### 1. Reproducible Command

```bash
mkdir -p /tmp/antigravity-app
curl -fsSL "https://storage.googleapis.com/antigravity-public/antigravity-hub/2.41.1-6030960702128128/linux-x64/Antigravity.tar.gz" \
  | tar -xz -C /tmp/antigravity-app

./experiments/antigravity-desktop/run-headless-probe.sh \
  --app-bin /tmp/antigravity-app/Antigravity-x64/antigravity
```

### 2. Observed `agentapi send-message` Help & Flag Validation

```text
Usage of send-message:
  -as-user
    	Send the message as the user rather than as an agent message. Only available to sidecars, such as a scheduled automation.
  -model string
    	With --as-user, the model to run the message on: a tier (flash_lite, flash, pro) or a concrete model ID from the available model catalog. A model ID that is not available runs on the flash tier. When omitted, the message runs on the model the conversation was started with, not necessarily the one its latest message used.
  -title string
    	Optional display title for the message. Not allowed with --as-user.
```

Observed error outputs (all `rc=1`):
- `--as-user --title=Nope`: `{"response": {}, "error": "--title cannot be used with --as-user"}`
- `--model=flash` (without `--as-user`): `{"response": {}, "error": "--model can only be used with --as-user"}`
- `--queue`: `{"response": {}, "error": "failed to parse args: flag provided but not defined: -queue"}`
- Non-sidecar process calling `--as-user`: `{"response": {}, "error": "--as-user can only be used by a sidecar, such as a scheduled automation"}`

### 3. Observed End-to-End Probe Summary (`run-headless-probe.sh`)

```json
{
  "ls_version": "hub-2.41.1",
  "controls": {
    "global_unlisted_sidecar_ran": false,
    "disabled_plugin_sidecar_ran": false,
    "total_sidecar_spawns_across_2_launches": 2
  },
  "flag_validation": {
    "as_user_plus_title_rc": 1,
    "model_without_as_user_rc": 1,
    "unknown_queue_flag_rc": 1
  },
  "phase1_routing": {
    "default_0step_rc": 0,
    "default_0step_updated_time": false,
    "as_user_rc": 0,
    "as_user_updated_time": true,
    "archived_default_rc": 0,
    "archived_as_user_rc": 0,
    "archived_still_true": true,
    "deleted_default_rc": 0,
    "deleted_as_user_rc": 1,
    "missing_default_rc": 0,
    "missing_as_user_rc": 1,
    "control_B_untouched": true
  },
  "phase2_post_relaunch": {
    "conversation_count_before": 3,
    "conversation_count_after": 3,
    "default_post_relaunch_rc": 0,
    "as_user_post_relaunch_rc": 0,
    "A_update_time_advanced_after_default": true,
    "A_update_time_advanced_after_as_user": true,
    "control_B_untouched": true,
    "control_B_messages_dir_created": false,
    "deleted_E_orphan_messages_dir_created": true,
    "missing_uuid_orphan_messages_dir_created": true,
    "server_restart_task_stop_notice_seen": true
  },
  "external_hub_control": {
    "hub_file_found": true,
    "ext_send_default_rc": 0,
    "ext_send_as_user_rc": 1,
    "ext_send_as_user_stdout": "{\n  \"response\": {},\n  \"error\": \"--as-user can only be used by a sidecar, such as a scheduled automation\"\n}"
  }
}
```

### 4. Key Sanitized Language-Server & Brain Artifacts Observed

- **Phase 2 post-relaunch `SendAgentMessage` on `>=1`-step conversation A** (LS log, sanitized):
  ```text
  Scoped token RPC called: principal="sidecar" procedure="/exa.language_server_pb.LanguageServerService/SendAgentMessage" enforcement_enabled=false
  failed to construct executor: plan model not specified; you must specify a valid model
  ```
  *(Proves default `send-message` revived the on-disk trajectory after full App restart and entered the executor.)*
- **Phase 2 post-relaunch `SendUserCascadeMessage` (`--as-user`) on conversation A** (LS log, sanitized):
  ```text
  SEND_USER_CASCADE_MESSAGE_LATENCY latency breakdown: map[... cascade_id:<idA> ... status:OK total_latency_ms:1 trajectory_id:<same_traj_id> user_prompt_submit_hooks_latency_ms:0]
  ```
- **Server-restart task termination message written into `brain/<idA>/.system_generated/messages/` on relaunch:**
  ```json
  {"sender":"system","priority":"MESSAGE_PRIORITY_LOW","hideFromUser":true,"content":"[Notice] All your subagents and background tasks have been stopped due to server restart..."}
  ```
- **Manual probe plugin smoke test (`manual-plugin` + `send-manual-event.sh`):** Confirmed `ready.json` startup, `outcome: "sent"` for both `default` and `as-user` on an idle conversation, and `outcome: "rejected_missing"` (HTTP `404` from `GetConversation`) preventing orphan directory creation on a non-existent UUID.

---

## Manual Local Verification Protocol (Signed-In Desktop App)

Because this remote VM cannot authenticate a Google account or render a signed-in GUI session, the behaviors below remain **unknown** until executed on a signed-in macOS, Windows, or Linux desktop using the bundled disposable plugin in [`experiments/antigravity-desktop/manual-plugin/`](../../experiments/antigravity-desktop/manual-plugin/).

**Recommendation on tracking:** **Open a separate local-verification follow-up issue** rather than blocking AW-07 ([`#17`](https://github.com/rwjblue/agent-wake/issues/17)). The architecture and IPC contract are already established; the manual run specifically settles whether default `send-message` can be the sole delivery mode (avoiding `--as-user` entirely) and confirms UI edge cases (drafts, approvals, Stop).

### Setup

1. Install the disposable probe plugin (`"disabled": true` by default) following [`experiments/antigravity-desktop/README.md#mode-2-manual-signed-in-desktop-probe-macos--linux--windows`](../../experiments/antigravity-desktop/README.md#mode-2-manual-signed-in-desktop-probe-macos--linux--windows) and enable **Agent Wake Desktop Probe** in Antigravity's **Customizations / Plugins** UI.
2. Open one disposable workspace folder and create two conversations: **A** (`Conv A — wake target`) and **B** (`Conv B — focus control`). Complete one short turn in each (e.g., `"Reply with OK"` and have A print `echo $ANTIGRAVITY_CONVERSATION_ID`) so both are saved `>=1`-step idle conversations.

### Checklist & Expected Evidence

| # | Scenario | Action | Evidence to Record |
| --- | --- | --- | --- |
| **M1** | **Idle wake (default mode) while focused on B** | Click **B** so B is focused. Run `./send-manual-event.sh <A_UUID> "WAKE_DEFAULT_01: reply with ACK_DEFAULT_01" default`. | Does A start and complete a real model turn? Does B stay focused and untouched? How is the message attributed in A's UI (system/sidecar title vs user bubble)? Which model ran? |
| **M2** | **Idle wake (`--as-user` comparison)** | Stay focused on B (optionally switch A's model first). Run `./send-manual-event.sh <A_UUID> "WAKE_USER_02: reply with ACK_USER_02" as-user`. | Does A render the prompt as a user bubble? If A's model was switched after turn 1, did `--as-user` without `--model` revert to A's initial model? |
| **M3** | **Unsent composer draft in A** | Click A, type `UNSENT_DRAFT_CHECK` into A's input box without pressing Enter, switch focus to B, and trigger M1 targeting A. | Switch back to A: is `UNSENT_DRAFT_CHECK` preserved untouched in A's composer? |
| **M4** | **Pending tool approval in A** | Start a command in A that pauses on a user approval prompt. While approval is pending, trigger M1 *without* `--force-busy`. | Record `run_state` reported by `bridge.py` (`deferred_busy` with `RUN_STATE_RUNNING`, or `RUN_STATE_IDLE`?). If `RUN_STATE_IDLE`, note whether sending breaks/dismisses the pending approval dialog. |
| **M5** | **Active turn & Stop in A** | Start a slow task in A (e.g., `sleep 20`), trigger `./send-manual-event.sh <A_UUID> "WAKE_BUSY_05" default` (expect `deferred_busy`), then test once with `--force-busy` and click **Stop**. | Verify whether `require_idle` cleanly defers while running, whether `--force-busy` injects mid-turn (confirming `#2397`), and whether `Stop` cancels cleanly without losing subsequent idle wakes. |
| **M6** | **`/schedule` control + full App quit & reopen** | Start a short one-shot or recurring `/schedule` timer in A as control. Quit Antigravity Desktop App completely, reopen it, focus B, and run M1 targeting A. | Confirm: (a) A's `/schedule` timer did **not** survive restart, (b) the sidecar restarted with the App, (c) M1 woke the **exact original conversation A** (not a new chat and not an automation's separate thread), and (d) B remained untouched. |

---

## Teardown Instructions

### Automated Headless Probe (Mode 1)
Temporary `HOME` directories created by `run-headless-probe.sh` are deleted automatically on exit (unless `--keep-home` was passed). Remove the downloaded Linux binary when finished:

```bash
rm -rf /tmp/antigravity-app
```

### Manual Signed-In Probe (Mode 2)
1. Disable **Agent Wake Desktop Probe** (`wake-probe`) in Antigravity's **Customizations / Plugins** UI (stops the sidecar live).
2. Delete the plugin directory and sidecar runtime state:

```bash
rm -rf \
  "${AGY_HOME:-$HOME}/.gemini/config/plugins/wake-probe" \
  "${AGY_HOME:-$HOME}/.gemini/antigravity/sidecar_data/wake-probe"
```

3. Delete test conversations A and B from Antigravity's sidebar.

---

## Paste-Ready Follow-Up Issues

### Follow-Up 1 — Agent Wake Adapter & Signed-In Verification (`rwjblue/agent-wake`)

```markdown
Title: Implement Antigravity Desktop App adapter (plugin sidecar + hooks + GetConversation guard)

## Context
Research in AW-06 (`docs/clients/antigravity-desktop.md`) confirmed on Antigravity Desktop App v2.41.1 that a custom plugin sidecar can route unscheduled external events to an arbitrary saved conversation by UUID (`agentapi send-message`), including across App quit and relaunch, without a polling LLM.

Before shipping a production adapter, complete the signed-in manual verification checklist (`M1`–`M6` in `docs/clients/antigravity-desktop.md`) to confirm default `agentapi send-message` live turn completion, UI attribution, composer draft safety, and pending-approval `runState`.

## Proposed Adapter Scope (Antigravity Desktop only)
1. **Plugin bundle (`plugin.json` with `"disabled": true`):**
   - **Sidecar bridge (`sidecars/agent-wake/sidecar.json`):** Single-flight local bridge connecting to the generic Agent Wake daemon over local IPC, using `ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN`, and `agentapi` on `PATH`.
   - **Pre-flight guard:** Call `product.v1.ConversationService/GetConversation` before every send; tombstone on `404`, reject/park on `annotations.archived == true`, and defer on `state.runState != "RUN_STATE_IDLE"`.
   - **Delivery mode:** Default to `agentapi send-message --title=... <conversationId> <content>` (system/sidecar attribution) pending `M1` confirmation; keep `--as-user` strictly opt-in due to user impersonation and initial-model drift.
   - **Lifecycle hooks (`hooks.json`):** Use `SessionStart` / `PreInvocation` / `Stop` to register `(conversationId, rootConversationId, workspacePaths)` with Agent Wake, drain next-turn context from the shared ledger (preventing double-delivery), and emit idle/completion confirmation signals.

## Acceptance Criteria
- Signed-in manual checklist `M1`–`M6` recorded with screenshots/transcripts and updated in `docs/clients/antigravity-desktop.md`.
- Adapter respects the generic Agent Wake contract defined in AW-07 (#17).
- Zero silent sends to deleted/missing/archived/busy conversations; duplicate sidecar startup does not double-deliver.
```

### Follow-Up 2 — Concrete Upstream Request (`google-antigravity/antigravity-cli`)

```markdown
Title: Sidecar `agentapi send-message`: validate target existence/archived state, add `--if-idle`/`--queue`, and add idempotency key

## Summary
Building a local event-wake sidecar for Antigravity Desktop App (`v2.41.1`, `2.41.1-6030960702128128`) revealed four gaps in `language_server agentapi send-message` (related to #2397, #2000, and #2012):

1. **Silent exit 0 + orphan directory on missing/deleted UUIDs (bug):** Default `agentapi send-message <unknown-or-deleted-uuid> <text>` (`SendAgentMessage`) returns exit code `0` and creates `~/.gemini/antigravity/brain/<uuid>/.system_generated/messages/<msg>.json` instead of returning `NotFound` like `--as-user` (`SendUserCascadeMessage`) does.
2. **Silent delivery into archived conversations:** Both default `send-message` and `send-message --as-user` exit `0` and trigger execution on conversations with `annotations.archived == true` without rejecting or unarchiving.
3. **No atomic idle guard or turn-boundary queue (`#2397`):** Sidecars must currently poll `ConversationService/GetConversation` for `RUN_STATE_IDLE` before calling `send-message`, leaving a TOCTOU race where a message can still inject into an active turn. Please add `--queue` (enqueue for after the current turn finishes) and/or `--if-idle` (return a structured `FailedPrecondition` / busy error when not `RUN_STATE_IDLE`).
4. **No idempotency key or delivery acknowledgement:** Because `send-message` exits `0` on enqueue and sidecars can restart or spawn concurrently on startup, an optional `--idempotency-key <key>` (deduplicated per recipient trajectory) plus a returned message/execution ID would allow reliable exactly-once delivery.

## Repro
Tested on Antigravity Desktop App `v2.41.1` (`linux-x64`) in a disposable `HOME` via a plugin sidecar:
- `agentapi send-message 00000000-0000-0000-0000-000000000000 "test"` -> exits `0`, logs `Failed to ensure trajectory ... loaded for reviving agent`, writes `brain/00000000-0000-0000-0000-000000000000/.system_generated/messages/<id>.json`.
- `agentapi send-message --as-user 00000000-0000-0000-0000-000000000000 "test"` -> exits `1` (`NotFound: trajectory not found`).
- `agentapi send-message --queue <id> "test"` -> exits `1` (`flag provided but not defined: -queue`).
```
