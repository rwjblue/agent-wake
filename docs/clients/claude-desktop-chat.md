# Claude Desktop Chat — Wake Capability Research (AW-19)

**Issue:** [rwjblue/agent-wake#10](https://github.com/rwjblue/agent-wake/issues/10)  
**Epic:** [rwjblue/agent-wake#2](https://github.com/rwjblue/agent-wake/issues/2) · [Roadmap (#1)](https://github.com/rwjblue/agent-wake/issues/1)  
**Investigated:** 2026-12-15  
**Scope:** Ordinary **Chat** conversations in **Claude Desktop**, strictly separate from Claude Desktop's **Code** tab ([AW-20](https://github.com/rwjblue/agent-wake/issues/11)), **Cowork** tasks, and the **Claude Code CLI** ([AW-03](https://github.com/rwjblue/agent-wake/issues/9)).

---

## Executive Verdict

- **Same-chat idle wake** and **exact closed-session resume** are **unsupported** for local integrations in Claude Desktop Chat. No documented local MCP notification, Desktop Extension (`.mcpb`) hook, MCP App API, or `claude://` deep link can autonomously start a model turn in a specific saved Chat conversation after a tool call has returned.
- **Explicitly named pull + manual ACK is the safe fallback** for local-only integration, via a stdio MCP server configured in `claude_desktop_config.json` or packaged as a `.mcpb` Desktop Extension.
- **No stable conversation identifier, no ambient process binding, and no proof an ACK came from session A.** Under MCP `2026-07-28`, stdio connections are explicitly stateless and may multiplex unrelated conversations over one subprocess; neither `tools/call._meta`, MCPB `manifest.json` variable substitutions, nor MCP Apps (`io.modelcontextprotocol/ui`) `hostContext` supplies a Claude Desktop Chat conversation UUID. A local server cannot bind a process PID to a chat or prove that an `ack` for named inbox `"chat-A"` originated from conversation A.
- **Live Claude Desktop runtime behavior is `unknown`** in this report because the investigation ran in a headless Linux cloud VM without Claude Desktop installed or a signed-in account. A runnable, self-tested **named-inbox + broadcast negative-control** probe (`experiments/claude-desktop-chat/`) and step-by-step local runbook are included, along with a paste-ready local verification issue below.

---

## Capability Summary

Status vocabulary per [#10](https://github.com/rwjblue/agent-wake/issues/10): **observed**, **documented only**, **unsupported**, **unknown**. Live Claude Desktop GUI execution was unavailable in this environment, so no live Desktop runtime behavior is marked **observed**.

| Capability | Status | Scope & Primary Basis | Live Desktop Status |
| --- | --- | --- | --- |
| **Pull** (explicit named-inbox read / schedule / ACK via tool call — **safe fallback**) | **documented only** | Local stdio MCP via `claude_desktop_config.json` or `.mcpb` Desktop Extension supports `tools/call` and `resources/read` ([local MCP docs](https://support.claude.com/en/articles/10949351-getting-started-with-local-mcp-servers-on-claude-desktop), [MCPB docs](https://claude.com/docs/connectors/building/mcpb)). Consumer must be explicitly named because MCP provides no conversation ID and no ambient process binding. | **unknown** (verify in Step 2 of runbook) |
| **Passive notification** (non-turn-starting in-app notice attributed to Chat A while Chat B is focused) | **unsupported** (via local MCP) / **documented only** (out-of-band OS notification + `claude://` jump link) | MCP has no chat-targeted UI notification method; Claude explicitly omits resource subscriptions and MCP Events ([connector docs](https://claude.com/docs/connectors/building)). An external local companion daemon can emit an OS notification linking to `claude://claude.ai/chat/{conversation-id}` only if the operator manually supplies the UUID ([deep links](https://support.claude.com/en/articles/14729294-open-claude-desktop-with-a-link)). | **unknown** (broadcast negative control per method in Step 3 & Step 4 iframe polling while B is focused) |
| **Next-turn context** (injecting fresh context automatically when the user next sends a prompt in Chat A) | **unsupported** (plain local stdio MCP) / **unknown** (via MCP Apps `ui/update-model-context`) | Plain local stdio MCP has no `UserPromptSubmit` hook in Chat and no reliable dynamic tool/resource refresh. MCP Apps (`io.modelcontextprotocol/ui`) defines `ui/update-model-context` ([ext-apps spec](https://github.com/modelcontextprotocol/ext-apps/blob/ceb8dba531b4b381f9167b850ee30c221c806e8f/specification/2026-01-26/apps.mdx)), but Anthropic's [instance supersession guide](https://claude.com/docs/connectors/building/mcp-apps/instance-supersession) describes model-context updates as data Claude reads "through a tool call, not with the user's message", and the mechanism only exists while a widget iframe is mounted in A. | **unknown** (verify in Step 4 of runbook) |
| **Same-chat idle wake** (starting a model turn in idle Chat A after a tool call has returned, without user interaction) | **unsupported** | MCP `2026-07-28` stdio forbids server-initiated requests; Claude omits resource subscriptions, sampling, and `io.modelcontextprotocol/events`; `notifications/claude/channel` is Claude Code CLI-only ([channels reference](https://code.claude.com/docs/en/channels-reference)). MCP Apps `ui/message` requires user agreement and forbids timer-driven sends ([send messages](https://claude.com/docs/connectors/building/mcp-apps/send-messages)). Remote-connector MCP Tasks (`io.modelcontextprotocol/tasks`) exclude `claude_desktop_config.json` servers ([Claude MCP tasks](https://code.claude.com/docs/en/mcp)) and only continue an already in-flight `tools/call`, not an idle chat. | **unknown** (broadcast negative control in Steps 3–4 of runbook) |
| **Exact closed-session resume** (reopening saved Chat A after app quit/relaunch and starting an attributed turn) | **unsupported** (turn start) / **documented only** (UI navigation only via `claude://`) | `claude://claude.ai/chat/{conversation-id}` launches Claude Desktop and opens the saved chat UUID ([deep links](https://support.claude.com/en/articles/14729294-open-claude-desktop-with-a-link)), but documents no prompt/send parameter, starts no turn, and falls back to the recent chats list if the ID is invalid (not fail-closed). Scheduled tasks always open a **new session** ([scheduled tasks](https://claude.com/docs/third-party/claude-desktop/scheduled-tasks)). | **unknown** (verify in Step 5 of runbook) |
| **Confirmation** (proving Chat A admitted the event into model context before ACK) | **unsupported** (for push/wake or session-A proof) / **documented only** (named-inbox pull-then-ACK) | No host wake-admission callback exists. Even for MCP Apps `ui/message`, Anthropic warns that a non-error response can arrive before the user agrees and must not be treated as proof Claude read the message ([send messages](https://claude.com/docs/connectors/building/mcp-apps/send-messages)). Explicit named-inbox pull (`inbox`) followed by a separate `ack` tool call is the safe fallback, but provides **no proof that the ACK came from session A** (any caller supplying that named target can read and ACK it). | **unknown** (verify in Steps 2 & 4 of runbook) |

---

## Environment & Primary Sources

### Remote Investigation Environment (Cloud VM)

- **OS / Kernel:** `Linux 6.12.115+ x86_64` (headless cloud VM)
- **Runtimes:** Node.js `v22.24.0`, Python `3.12.3`
- **Claude Desktop installed:** No (no GUI, no signed-in Anthropic account, no spend)
- **What was experimentally verified here:** The protocol probe (`experiments/claude-desktop-chat/probe-server.mjs`, `trigger.mjs`, `self-test.mjs`) was executed and verified offline against synthetic MCP `2025-11-25` and `2026-07-28` clients. Live Claude Desktop Chat behavior remains **unknown** until an operator runs the local runbook on macOS, Windows, or Linux Desktop.

### Pinned Primary Sources

1. **MCP Core Specification (`2026-07-28` and `2025-11-25`):**
   - Repo revision: [`modelcontextprotocol/modelcontextprotocol@583690ba`](https://github.com/modelcontextprotocol/modelcontextprotocol/commit/583690ba12fa3fd1c30a316495151226ac37f090) (`schema/2026-07-28/schema.ts`)
   - [Basic Overview & Statelessness (`2026-07-28`)](https://modelcontextprotocol.io/specification/2026-07-28/basic)
   - [stdio Transport (`2026-07-28`)](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/stdio)
   - [Discovery (`server/discover`, `2026-07-28`)](https://modelcontextprotocol.io/specification/2026-07-28/server/discover)
   - [Subscriptions (`subscriptions/listen`, `2026-07-28`)](https://modelcontextprotocol.io/specification/2026-07-28/basic/patterns/subscriptions)
   - [Connect to Local MCP Servers](https://modelcontextprotocol.io/docs/2026-07-28/develop/connect-local-servers)
2. **MCP Extensions Specifications:**
   - **MCP Apps (`io.modelcontextprotocol/ui`, `2026-01-26`):** [`modelcontextprotocol/ext-apps@ceb8dba5`](https://github.com/modelcontextprotocol/ext-apps/commit/ceb8dba531b4b381f9167b850ee30c221c806e8f) (`specification/2026-01-26/apps.mdx`, `src/app.ts`)
   - **MCP Tasks (`io.modelcontextprotocol/tasks`, `2026-07-28`):** [`modelcontextprotocol/ext-tasks@09781e83`](https://github.com/modelcontextprotocol/ext-tasks/commit/09781e83a0ff0367b7df591ceb21ad9562d0e229), [Tasks Specification](https://tasks.extensions.modelcontextprotocol.io/specification/2026-07-28/tasks)
   - **MCP Events (`io.modelcontextprotocol/events`, Beta / SEP-3415):** [`modelcontextprotocol/ext-events@537c03d0`](https://github.com/modelcontextprotocol/ext-events/commit/537c03d0815f422ce2b347651185164d53abbd32), [Events Overview](https://modelcontextprotocol.io/extensions/events/overview), [SEP-3415](https://modelcontextprotocol.io/seps/3415-events-extension)
   - **MCP Bundles / Desktop Extensions (`.mcpb`):** [`modelcontextprotocol/mcpb@d66d7328`](https://github.com/modelcontextprotocol/mcpb/commit/d66d732877559cc1bb2f3621803cfa7d04c3af7c) (`MANIFEST.md`, v0.3/v0.4)
3. **Anthropic Official Documentation (checked 2026-12-15):**
   - [Getting Started with Local MCP Servers on Claude Desktop](https://support.claude.com/en/articles/10949351-getting-started-with-local-mcp-servers-on-claude-desktop)
   - [Build a Desktop Extension with MCPB](https://claude.com/docs/connectors/building/mcpb)
   - [Build an MCP Server for Claude](https://claude.com/docs/connectors/building)
   - [Get Started with Custom Connectors Using Remote MCP](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp)
   - [Open Claude Desktop with a Link (`claude://`)](https://support.claude.com/en/articles/14729294-open-claude-desktop-with-a-link)
   - [Get Started with MCP Apps](https://claude.com/docs/connectors/building/mcp-apps/getting-started)
   - [Send Messages to Claude from Your MCP App](https://claude.com/docs/connectors/building/mcp-apps/send-messages)
   - [Supersede Older Widget Instances](https://claude.com/docs/connectors/building/mcp-apps/instance-supersession)
   - [Troubleshoot MCP Apps](https://claude.com/docs/connectors/building/mcp-apps/troubleshooting)
   - [Ask the User for Input with MCP Elicitation](https://claude.com/docs/connectors/building/elicitation)
   - [Connect Claude Code to Tools via MCP — MCP Tasks sections](https://code.claude.com/docs/en/mcp)
   - [Channels Reference (Claude Code CLI)](https://code.claude.com/docs/en/channels-reference)
   - [Decide What to Include in Your Plugin](https://claude.com/docs/connectors/building/what-to-build)
   - [Claude Cowork and Chat Are One Claude](https://support.claude.com/en/articles/16761823-claude-cowork-and-chat-are-one-claude)
   - [Scheduled Tasks in Claude Desktop (3P)](https://claude.com/docs/third-party/claude-desktop/scheduled-tasks)
   - [Configuration Reference (3P — `disableDeepLinkRegistration`)](https://claude.com/docs/third-party/claude-desktop/configuration)

### Secondary Community Leads (Corroborating Hypotheses, Not Primary Proof)

- [`modelcontextprotocol/modelcontextprotocol#823`](https://github.com/modelcontextprotocol/modelcontextprotocol/issues/823): Documents the multi-conversation stdio multiplexing hazard in Claude Desktop due to the absence of a conversation identifier in MCP.
- [`anthropics/claude-code#85908`](https://github.com/anthropics/claude-code/issues/85908): User measurement on Claude Desktop 1.26832.0 (Linux beta) reporting that `notifications/message` and `notifications/tools/list_changed` produced no host reaction, and that an MCP Apps frame rendered and polled `tools/call` but could not autonomously start a turn.
- [`anthropics/claude-ai-mcp#9`](https://github.com/anthropics/claude-ai-mcp/issues/9): Maintainer confirmation (`@localden`) that custom remote connectors intentionally reject `localhost`/`http://` because they connect from Anthropic's cloud servers, leaving local stdio via `claude_desktop_config.json` as the local path.
- [`anthropics/claude-ai-mcp#45`](https://github.com/anthropics/claude-ai-mcp/issues/45), [`#1182`](https://github.com/anthropics/claude-ai-mcp/issues/1182), [`#1219`](https://github.com/anthropics/claude-ai-mcp/issues/1219): Reports (and maintainer deduplication to `#960`) that Claude Desktop retains a stale model-facing tool cache even after `notifications/tools/list_changed`.
- [`anthropics/claude-ai-mcp#1216`](https://github.com/anthropics/claude-ai-mcp/issues/1216) & [`#1235`](https://github.com/anthropics/claude-ai-mcp/issues/1235): Startup-only reading of `claude_desktop_config.json` and macOS DarkWake reconnect timeout behavior.

---

## Interface & Mechanism Analysis

### 1. Is a Local-Only Integration Possible?

**Yes for pull; no for push/wake or cloud-only MCP extensions.**

Claude Desktop Chat exposes two local stdio installation paths:
1. **`claude_desktop_config.json`** — Manually configured `"mcpServers"` entries (`command`, `args`, `env`) at:
   - macOS: `~/Library/Application Support/Claude/claude_desktop_config.json`
   - Windows: `%APPDATA%\Claude\claude_desktop_config.json`
   - Linux: `~/.config/Claude/claude_desktop_config.json`
   - Stdio only; remote HTTP `url` entries are not supported in `claude_desktop_config.json`. Configuration is read only on app startup (full quit and relaunch required after edits).
2. **Desktop Extensions (`.mcpb`)** — Single-click zip bundles (`manifest.json` v0.3/v0.4 + local stdio server in `node`, `python`, `binary`, or `uv`) installed via **Settings > Desktop app > Manage (Extensions) > Advanced settings > Install Extension…** or drag-and-drop. Claude Desktop bundles a Node.js runtime on macOS and Windows and encrypts `"sensitive": true` `user_config` fields in the OS keychain. Note that Anthropic deprecated public directory submissions for `.mcpb`; `.mcpb` remains supported for private/local and Team/Enterprise distribution.

By contrast, **Custom Remote Connectors** connect from **Anthropic's cloud infrastructure** over public HTTPS on port 443 and explicitly reject `localhost` and private IPs ([remote MCP docs](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp)). Plugin-bundled local MCP servers run in Claude Code and local Cowork sessions, *not* ordinary Chat ([plugin docs](https://claude.com/docs/connectors/building/what-to-build)).

### 2. Target & Session Identity

**Claude Desktop Chat does not pass any stable conversation identifier to a local MCP server.**

| Layer | Identifier | Visible to Local MCP? | Suitable as Agent Wake Session Address? |
| --- | --- | --- | --- |
| Saved Chat conversation | UUID (`claude://claude.ai/chat/{uuid}`) | **No** | Only if manually copied by the operator out-of-band; unverifiable on inbound `tools/call` |
| Stdio subprocess / transport | OS `pid`, `stdin`/`stdout` pipe | Yes | **No** — MCP `2026-07-28` explicitly forbids treating a stdio process as a conversation boundary and allows multiplexing unrelated conversations on one pipe |
| Tool invocation | JSON-RPC `id`, `hostContext.toolInfo.id` | Yes | **No** — per-call only, vanishes when the tool call returns |
| MCPB `manifest.json` env | `${__dirname}`, `${HOME}`, `${user_config.KEY}` | Yes | **No** — installation-scoped, not per-conversation |
| MCP Apps `hostContext` | `toolInfo`, `theme`, `displayMode`, `platform`, etc. | Yes (in widget) | **No** — no `conversationId` field in `HostContext` (`ext-apps@ceb8dba5`) |

In `schema/2026-07-28/schema.ts` (`modelcontextprotocol/modelcontextprotocol@583690ba`), `RequestMetaObject` carries only `progressToken`, `io.modelcontextprotocol/protocolVersion`, `io.modelcontextprotocol/clientInfo`, `io.modelcontextprotocol/clientCapabilities`, and deprecated `io.modelcontextprotocol/logLevel`.

**Consequence for Agent Wake:** A Claude Desktop Chat adapter **cannot** establish ambient binding by process (`pid`), **cannot** auto-bind an immutable `harness + profile + saved-session-id` address from the host, and **cannot** prove that an `ack` call originated from session A rather than another chat sharing the server. It has only two honest options:
1. **Explicitly configured named-inbox pull (safe fallback, recommended for [AW-13](https://github.com/rwjblue/agent-wake/issues/23)):** bind a fixed consumer name in `claude_desktop_config.json` `env` or `.mcpb` `user_config` (e.g., `AGENT_WAKE_BOUND_CONSUMER=claude-desktop:work` or `AGENT_WAKE_AS_BOUND_CALLER=<name>`). Multiple chats share that logical inbox unless the operator creates separate named server entries, and ACK proves only that a caller with access to that named server acknowledged the delivery ID — not that a specific conversation UUID did.
2. **Per-chat opaque token in transcript** (weak): a `bind` tool mints a random consumer token that remains in Conversation A's transcript and is passed by the model on future `inbox`/`ack` calls. Because the token is unverified model input, a forked chat or copy-pasted prompt will inherit it, and the server still cannot verify which Chat window is calling.

### 3. What Can a Local Extension Do *After* Its Tool Call Returns?

Every documented post-call surface was audited separately:

1. **MCP Server-to-Client Notifications (`notifications/message`, `notifications/resources/updated`, `notifications/resources/list_changed`, `notifications/tools/list_changed`):**
   - In MCP `2026-07-28`, stdio servers MUST NOT initiate JSON-RPC requests and may only emit change notifications on an active `subscriptions/listen` stream opened by the client.
   - Anthropic explicitly states Claude does **not** support **resource subscriptions**, **sampling**, or **advanced/draft capabilities** (apart from beta file transfers and Skills over MCP).
   - None of these notifications carry a conversation target or define a turn-starting semantic.
   - Even `notifications/tools/list_changed` is reported to leave Claude Desktop's model-facing tool list stale without a restart or reconnect (`anthropics/claude-ai-mcp#1182`, `#1219`).
2. **Claude Code Channels (`notifications/claude/channel`):**
   - Documented exclusively for **Claude Code CLI** behind `--channels` / `--dangerously-load-development-channels` ([channels reference](https://code.claude.com/docs/en/channels-reference)). Not a Claude Desktop Chat mechanism.
3. **MCP Events Extension (`io.modelcontextprotocol/events`, SEP-3415, Beta):**
   - Standardizes `events/list`, `events/poll`, `events/stream`, and webhook `events/subscribe` on `2026-07-28+` so an agent runtime can react when upstream events occur.
   - **Unsupported** in Claude Desktop Chat today (excluded by Anthropic's connector docs). Our probe advertises `io.modelcontextprotocol/events` in `server/discover` so the local run empirically confirms whether Desktop declares it.
4. **MCP Tasks Extension (`io.modelcontextprotocol/tasks`, `2026-07-28`):**
   - **Excluded for local stdio:** Anthropic's [MCP tasks documentation](https://code.claude.com/docs/en/mcp) explicitly states: *"Server from `claude_desktop_config.json`: it doesn't get tasks"*.
   - **Cloud-only caveat:** Remote claude.ai HTTPS connectors on `2026-07-28` *can* return `resultType: "task"` in new chats in the Unified Claude experience (and *"When it completes or fails, Claude usually picks up the result unprompted, even in a session that stopped for inactivity"*, up to a 7-day limit).
   - **Why MCP Tasks still does not solve Agent Wake for Claude Desktop Chat:**
     - Requires a public HTTPS remote connector brokered through Anthropic's cloud (cannot be local-only).
     - Represents an **already in-flight `tools/call`** polled via `tasks/get`, not an unscheduled external event arriving at an idle chat after a tool call has returned.
     - Single-shot per open tool call, not guaranteed unprompted delivery (*"If a task's result hasn't arrived... send a message so Claude Code checks the task again"*), and omitted whenever a tool declares an MCP App view.
5. **MCP Apps (`io.modelcontextprotocol/ui`, `2026-01-26`):**
   - Supported in Claude Desktop Chat, including for local stdio servers in `claude_desktop_config.json` ([getting started](https://claude.com/docs/connectors/building/mcp-apps/getting-started)).
   - **Widget polling (`tools/call`):** While mounted in Chat A, a widget iframe can call app-only tools (`visibility: ["app"]`) without spending LLM tokens to refresh its own HTML DOM. Whether the iframe keeps running or suspends/unmounts when the user focuses Chat B is **unknown** until locally tested (Step 4).
   - **`ui/update-model-context`:** Designed by `ext-apps` to update model context for future turns without triggering a response. However, Anthropic's [instance supersession docs](https://claude.com/docs/connectors/building/mcp-apps/instance-supersession) note it provides data *"for Claude to read through a tool call, not with the user's message"*, and widgets lazy-mount on reopen only when scrolled into view. Local verification (Step 4) is needed to classify whether this delivers true next-turn context.
   - **`ui/message` (`app.sendMessage`):** Explicitly unsuitable for autonomous idle wake ([send messages](https://claude.com/docs/connectors/building/mcp-apps/send-messages)):
     - Requires user agreement (asks user to allow or places text in the message box with a caution banner).
     - Explicitly forbids timer-driven messages (*"send a message when the user acts, not on a timer, and don't retry in code"*) and rate-limits rapid sends.
     - Provides **no confirmation**: a non-error response can resolve before the user decides, and a 60s SDK timeout does not mean the message was rejected.
     - Protects existing user drafts unless the user agrees.
6. **Deep Links (`claude://` URL Scheme):**
   - `claude://claude.ai/chat/{conversation-id}` launches Claude Desktop if closed and opens that chat ([deep links](https://support.claude.com/en/articles/14729294-open-claude-desktop-with-a-link)).
   - Documents no `q` parameter on `/chat/{conversation-id}` (only on `/new`, `/code/new`, `/cowork/new`), does not auto-send a turn, steals window focus if invoked unprompted, can be disabled by MDM (`disableDeepLinkRegistration`), and falls back to the recent chats list on an invalid ID.
7. **Scheduled Tasks:**
   - Run saved prompts in a **new session** on each scheduled time ([scheduled tasks](https://claude.com/docs/third-party/claude-desktop/scheduled-tasks)), not in an existing saved conversation.

---

## Failure Modes, Concurrency, Lifecycle & Delivery Guarantees

| Dimension | Failure Modes & Constraints | Mitigation / Design Requirement |
| --- | --- | --- |
| **Concurrency (A & B open)** | One local stdio process may receive interleaved `tools/call` frames from Chat A and Chat B with no conversation ID. | Never keep mutable "current conversation" state in the stdio server. Require explicit bound consumer identity (`env`/`user_config`) or explicit target scoping. |
| **Chat forks / copied prompts** | Any transcript-carried consumer token is duplicated on fork or copy-paste, allowing two chats to read/ACK the same inbox. | Prefer a single explicitly configured named inbox per server entry (shared-consumer semantics per AW-07) and make shared-inbox ownership explicit to the operator. |
| **Multiple MCP App widgets** | Every tool call mounts a new iframe; old widgets stay mounted and can race on `ui/update-model-context` or `ui/message`. On reopen, widgets lazy-mount in scroll order. | If MCP Apps are ever added, use server-minted `{createdAt, seq}` + `BroadcastChannel` supersession ([Anthropic guide](https://claude.com/docs/connectors/building/mcp-apps/instance-supersession)). Note `ui.domain` is unavailable for local stdio servers. |
| **Composer draft / pending approval / Stop** | Unsolicited `claude://` invocation steals focus from Chat B; `ui/message` collides with drafts or gets declined; clicking Stop sends `notifications/cancelled` to an in-flight `tools/call`. | Never invoke `claude://` automatically in the background (only on explicit human click of an OS notification). Honor `notifications/cancelled` cleanly without ACKing unread events. |
| **Quit, relaunch & OS sleep** | `claude_desktop_config.json` is startup-only; OS sleep/DarkWake can time out stdio reconnects; closed app stops the stdio subprocess. | Persist all inbox events and timers in the independent Agent Wake daemon/store, never inside the stdio MCP process. Exit cleanly on `stdin` EOF so Desktop can restart the bridge cleanly. |
| **Tool limits** | Desktop enforces a **240 s** per-tool-call timeout and **~150,000 char** max tool result ([connector docs](https://claude.com/docs/connectors/building)). | Page inbox reads with bounded limits and opaque cursors; return compact summaries + `show(id)` for large bodies. |
| **Duplicate delivery** | Re-reading an inbox after crash/retry, duplicate producer publishes, or `ui/message` 60s timeout ambiguity. | **Idempotency keys on publish** (service deduplicates). **Read never ACKs**; require an explicit, idempotent `ack(ids)` tool call only after the model has handled the event. Never treat a notification write or `ui/message` resolution as confirmed delivery. |

---

## Service vs. Adapter Responsibility Boundary

| Responsibility | Owner | Rationale |
| --- | --- | --- |
| Durable inbox storage, one-shot timers, idempotency-key deduplication, cursor paging, manual ACK state | **Generic Agent Wake service** | Must survive Claude Desktop exit, crashes, and stdio subprocess restarts (`AW-08`, `AW-09`). |
| Delivery policy enforcement (refusing `same_chat_wake` / `closed_session_resume` when the target lacks support) | **Generic Agent Wake service** | Prevents silent fallback to a new chat or wrong session when a timer requests resume (`AW-07`, `AW-12`). |
| Untrusted event framing (opaque delivery IDs, data-not-instructions envelope) | **Generic Agent Wake service** | Consistent prompt-injection hygiene across every harness. |
| Stdio MCP transport bridge (`2026-07-28` + `2025-11-25` fallback) with strict stdout hygiene | **Portable MCP adapter (`AW-13`)** | Works identically in Claude Desktop Chat and any other MCP-capable client without a native plugin. |
| Trusted consumer binding from launch `env` / `.mcpb` `user_config` (disallowing arbitrary cross-consumer redirection via tool args) | **Claude Desktop Chat / MCP adapter** | Compensates for MCP's lack of a host-verified conversation ID. |
| `.mcpb` Desktop Extension packaging (`manifest.json`, bundled Node entry point, `user_config` UI) | **Claude Desktop adapter (optional)** | One-click install & OS-keychain secret storage specific to Claude Desktop. |
| Optional OS desktop notification containing a user-registered `claude://claude.ai/chat/{uuid}` link | **Optional local desktop notifier (outside MCP)** | Only fires on explicit opt-in; human click opens the saved chat without stealing focus or simulating input. |

---

## Assumptions Challenged & Negative Results

1. **Assumption challenged — "An MCP extension might still own Conversation A after its tool call returns":** Under MCP `2026-07-28`, a local stdio server *never* owns a conversation—not even during the tool call. Connections are stateless and may interleave calls from A and B over one process.
2. **Assumption challenged — "Chat is strictly separate from Cowork in current Claude Desktop":** Starting in late 2026, Anthropic rolled out **Unified Claude** merging Chat and Cowork into one Claude tab on Pro/Max/Ultra/Team/Enterprise ([help center](https://support.claude.com/en/articles/16761823-claude-cowork-and-chat-are-one-claude)). Local verification must record whether the test account is on legacy Chat or Unified Claude; however, Unified Claude still does **not** give local stdio MCP servers conversation IDs, MCP Tasks, or same-chat idle wake.
3. **Negative result — Cloud MCP Tasks & Elicitation do not transfer to local Desktop Chat:** Capability matrices listing "Tasks: Yes" or "Elicitation: Yes" for Claude Desktop refer to **remote HTTPS claude.ai connectors** on `2026-07-28`, not local `claude_desktop_config.json` stdio servers.
4. **Negative result — MCP Apps avoid model polling, not the wake gate:** An MCP App iframe can poll a local stdio server in JS without burning LLM tokens, but `ui/message` still gates turn submission on user agreement and forbids timer-driven sends.
5. **Negative result — Claude Code Channels do not apply to Chat:** `notifications/claude/channel` is a Claude Code CLI feature and must not be assumed available in Claude Desktop Chat.

---

## Repeatable Probe & Offline Self-Test Evidence

A self-contained, zero-dependency Node.js **named-inbox + broadcast negative-control** probe lives in [`experiments/claude-desktop-chat/`](../../experiments/claude-desktop-chat/README.md):

- `probe-server.mjs`: Dual-era stdio MCP server (`2026-07-28` + `2025-11-25`) + inline MCP App widget (`ui://agent-wake-probe/widget.html`) + authenticated loopback (`127.0.0.1`) sideband control server. Explicitly reports `ambientProcessBinding: false` on registration and `verifiedSessionIdentity: false` on registration and ACK.
- `trigger.mjs`: Out-of-band `publish`, `notify`, `status`, and `sanitize` CLI. By default `notify` fans out to **all** live probe PIDs (`dispatchScope: "broadcast-all-instances"`) unless `--pid` is given (`"pid-filtered"`), and reports `"no-live-instances"` when 0 PIDs are running.
- `self-test.mjs`: Automated offline protocol & broadcast negative-control suite. The harness supplies synthetic `chat-A`/`chat-B` labels itself; it verifies named-inbox pull/ACK, absence of ambient process binding, absence of session-A proof on ACK, multi-PID broadcast fan-out vs `--pid` filtering vs 0-PID no-recipient fallback, and individual per-method notification framing.

### Sanitized Self-Test Evidence (Executed 2026-12-16 in Linux Cloud VM)

Command:

```bash
node -v && node --test experiments/claude-desktop-chat/self-test.mjs
```

Observed output (proves named-inbox and broadcast negative-control protocol mechanics only; does **not** prove delivery to a verified conversation or live Claude Desktop Chat behavior):

```text
v22.24.0
TAP version 13
# Subtest: MCP 2025-11-25 named-inbox pull/ACK, no ambient process binding, and per-method broadcast notifications
ok 1 - MCP 2025-11-25 named-inbox pull/ACK, no ambient process binding, and per-method broadcast notifications
# Subtest: MCP 2026-07-28 modern lifecycle: server/discover, subscriptions/listen correlation, cancellation
ok 2 - MCP 2026-07-28 modern lifecycle: server/discover, subscriptions/listen correlation, cancellation
# Subtest: Broadcast negative control: multi-PID fan-out, --pid filter, cross-process ACK without session-A proof, and 0-PID no-recipient fallback
ok 3 - Broadcast negative control: multi-PID fan-out, --pid filter, cross-process ACK without session-A proof, and 0-PID no-recipient fallback
1..3
# tests 3
# pass 3
# fail 0
```

### Local Manual Verification & Teardown

Follow [`experiments/claude-desktop-chat/README.md`](../../experiments/claude-desktop-chat/README.md) Steps 0–6 on a machine with Claude Desktop installed:
- Back up `claude_desktop_config.json` before adding the disposable `agent-wake-probe` entry.
- Execute Steps 1–5 across two disposable saved chats **A** and **B**: identity/multiplexing (confirming no ambient process binding), named-inbox pull+ACK (safe fallback, noting no session-A ACK proof), **broadcast negative-control notifications per individual method** (`message`, `resource_updated`, `resource_list`, `tool_list`, `channel`) recording which processes and which chats refresh under shared PID, separate PIDs, and no-recipient (0 live PIDs) conditions, MCP App widget polling / `ui/update-model-context` / `ui/message` across idle/draft/focus-switch/Stop/relaunch, and `claude://claude.ai/chat/{uuid}` launch.
- Run `node experiments/claude-desktop-chat/trigger.mjs sanitize` before attaching transcript evidence.
- Restore `claude_desktop_config.json` from backup, delete `/tmp/agent-wake-claude-desktop-probe`, and quit/relaunch Claude Desktop.

---

## Paste-Ready Follow-Ups

### 1. Local Verification Follow-Up Issue (Recommended)

> **Title:** `AW-19a: Run local Desktop verification probe for Claude Desktop Chat`
>
> **Body:**  
> Complete live desktop verification for [AW-19 (#10)](https://github.com/rwjblue/agent-wake/issues/10) using `experiments/claude-desktop-chat/README.md` on a real Claude Desktop installation (macOS, Windows, or Linux Desktop).
>
> **Checklist**
> - Record exact OS, Claude Desktop version, plan tier, and account mode (legacy Chat vs Unified Claude).
> - Run Steps 1–5 of `experiments/claude-desktop-chat/README.md` with disposable chats A and B and synthetic markers.
> - Confirm whether local stdio negotiates `2026-07-28` (`server/discover`) or `2025-11-25` (`initialize`), whether A and B share one PID or use separate PIDs (with no ambient process binding), and whether any conversation ID appears in `_meta`, `env`, or MCP Apps `hostContext`.
> - Run the Step 3 **broadcast negative control** one method at a time (`message`, `resource_updated`, `resource_list`, `tool_list`, `channel`) plus the **no-recipient (0 live PIDs)** case, recording in the Step 3 table which processes and which chats refresh (no recipient / A / B / both) under shared PID vs separate PIDs.
> - Confirm live behavior of MCP App `ui/update-model-context` on the next user turn, MCP App `ui/message` across idle/draft/focus-switch/Stop/relaunch, and `claude://claude.ai/chat/{uuid}` launch.
> - Update `docs/clients/claude-desktop-chat.md` capability cells from **unknown** / **documented only** to **observed** or confirmed **unsupported**, attach sanitized transcript excerpts, and complete Step 6 teardown.

### 2. Strongest Supported Adapter Follow-Up (Targets AW-13)

> **Title:** `Claude Desktop Chat adapter: package AW-13 portable stdio MCP server as an optional .mcpb Desktop Extension`
>
> **Body:**  
> Based on [AW-19 (#10)](https://github.com/rwjblue/agent-wake/issues/10) (`docs/clients/claude-desktop-chat.md`), Claude Desktop Chat's safe local fallback is **explicitly named-inbox pull + manual ACK** via stdio MCP; it does **not** support ambient process binding, host-provided conversation IDs, proof that an ACK came from session A, same-chat idle wake, or closed-session resume.
>
> **Scope (after [AW-13](https://github.com/rwjblue/agent-wake/issues/23) lands):**
> - Reuse the AW-13 local stdio MCP server without adding a Claude-Desktop-specific daemon or queue.
> - Bind the logical consumer strictly from `claude_desktop_config.json` `env` or `.mcpb` `user_config` (never from untrusted tool arguments).
> - Advertise honest capabilities: `pull: true`, `passive_notification: false`, `same_chat_idle_wake: false`, `closed_session_resume: false`.
> - Provide an optional `.mcpb` (`manifest.json` v0.4) bundle for one-click Desktop installation targeting Claude Desktop's bundled Node runtime.
> - Optionally document an external OS-notification helper that opens a user-registered `claude://claude.ai/chat/{conversation-id}` link only on explicit human click.
> - Do **not** implement simulated typing, transcript edits, private APIs, or timer-driven `ui/message` workarounds.

### 3. Concrete Upstream Feature Request (Anthropic / MCP)

> **Title:** `Claude Desktop Chat: expose an opaque per-conversation ID to local stdio MCP servers and support opt-in io.modelcontextprotocol/events for idle wake`
>
> **Body:**  
> **Problem:** Local stdio MCP servers (configured via `claude_desktop_config.json` or `.mcpb`) running in Claude Desktop Chat face two structural blockers for local event-driven workflows (such as timers, local build/CI watchers, and inbox delivery):
> 1. **No conversation isolation:** A single stdio process can serve interleaved `tools/call` requests from multiple Chat conversations with no host-supplied opaque conversation identifier in `params._meta` (related: `modelcontextprotocol/modelcontextprotocol#823`). Servers cannot safely scope state or deliver results back to the originating chat.
> 2. **No post-call event delivery to an idle chat:** Local stdio servers have no supported way to notify or wake a specific idle Chat conversation after a tool call returns. Resource subscriptions and `io.modelcontextprotocol/events` (SEP-3415) are unsupported in Desktop Chat, `io.modelcontextprotocol/tasks` is unavailable to `claude_desktop_config.json` servers and only covers an already in-flight tool call, and MCP Apps `ui/message` is strictly user-gesture-driven and requires a mounted view.
>
> **Requested capabilities:**
> 1. Include a stable, host-generated, opaque per-conversation identifier (e.g., an opt-in namespaced `_meta` field or standardized MCP key) on `tools/call` requests from Claude Desktop Chat so local stdio servers can isolate per-chat state without relying on process lifetime.
> 2. Support `io.modelcontextprotocol/events` (`events/stream` over stdio) in Claude Desktop Chat with per-conversation subscription scoping and explicit user policy controls: passive unread badge/banner on the targeted chat by default, plus an opt-in, draft-safe, rate-limited "wake idle chat on event" permission with explicit attribution so external content remains untrusted data.
