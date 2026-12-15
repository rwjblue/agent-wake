# AW-17: ChatGPT Desktop Chat Wake Investigation

Investigation for [AW-17 (#13)](https://github.com/rwjblue/agent-wake/issues/13) under [Research epic (#2)](https://github.com/rwjblue/agent-wake/issues/2) and [Project Roadmap (#1)](https://github.com/rwjblue/agent-wake/issues/1).

## Executive summary

**Can an external event wake an ordinary ChatGPT desktop chat?**

- **Ordinary cloud-synced Chat (unsubscribed) & Local Work threads (pure local-only, no OpenAI cloud callback): Unsupported for idle wake and closed-session resume.** Local stdio MCP servers (desktop-only plugins or `~/.codex/config.toml`) run only in **Local Work** threads, not ordinary cloud-synced Chat conversations, and ChatGPT explicitly omits `events/poll` and `events/stream` from its MCP Events implementation. Desktop OS notifications, `codex://` deep links, local lifecycle hooks, and mounted MCP App widgets (`ui/message`, `ui/update-model-context`) either cannot start a turn when idle or cannot address an arbitrary saved conversation by ID.
- **Subscribed Cloud (`Work Cloud` + `MCP Events` webhook): Documented only for same-chat wake; does NOT satisfy exact-session policy; live desktop route `unknown`.** OpenAI documents first-party external event delivery via `events/list`, `events/subscribe`, and `events/unsubscribe` with Standard Webhooks (`whsec_`) HTTPS POST callbacks ("ChatGPT receives the event in the subscribed chat and follows the user's instructions for how to respond"). Pairing `MCP Events` with OpenAI's `Secure MCP Tunnel` (`openai/tunnel-client`) avoids exposing an inbound public port while remaining cloud-dependent (and any such remote relay must stay outside Agent Wake's local-first core). Even on paper, this path has strict limits: paid plans only, enterprise admin gating, 30/hour and 720/day event-triggered run caps, **transport-only HTTP `2xx` webhook receipt (strictly distinct from a model turn, human read, or inbox ACK)**, event batching/out-of-order delivery, and a documented **silent switch to a new chat** once the subscribed conversation hits the scheduled-task length limit. **A system allowed to switch chats at length limits does not satisfy Agent Wake's exact-session policy** (vendor behavior is `documented only`; live desktop route is `unknown`).
- **ChatGPT Classic (macOS / Windows): Unsupported for local-only wake and local stdio plugins**; cloud continuation inherits the same length-limit chat-switch disqualification, and live desktop behavior is `unknown`.
- **Live desktop verification status:** This investigation ran in a headless Linux cloud VM (`Ubuntu 24.04.5 LTS`, kernel `6.12.115+`, `Node.js v22.24.0`) without the ChatGPT desktop app, GUI session, authorized ChatGPT account, or OpenAI Platform tunnel credentials. [`experiments/chatgpt-desktop/verify-probe.mjs`](../../experiments/chatgpt-desktop/verify-probe.mjs) is a **synthetic-only** offline self-test of our own probe server and selected manifest fields (not ChatGPT Desktop plugin installability or live host behavior); all live ChatGPT desktop app behaviors remain **unknown** and require a short local desktop pass (runbook and follow-up issue draft below).

---

## Scope, client taxonomy, and challenged assumptions

### Client surfaces in scope (as of 2026-12-15)

| Surface | Platforms & versions documented | Execution & conversation model | In scope for AW-17? |
| --- | --- | --- | --- |
| **ChatGPT desktop app (unified, launched July 9, 2026) — ChatGPT view** | macOS 14+ (Apple Silicon / Intel), Windows 10 build 17763.0+ (x64/arm64), Linux preview (launched Aug 11, 2026: Ubuntu 24.04/26.04, Debian 13, Fedora 43/44, Arch; x64/ARM64) | Combines **Chat** and **Work** (rollout merging Chat + Work started Dec 14–15, 2026). Supports **Cloud** conversations (ordinary Chat synced across web/mobile/desktop, plus Work Cloud with optional local computer access on app `>= 26.929`) and **Local** conversations (Work Local threads staying on that computer). | **Yes** (primary target). Cloud and Local modes behave differently and are tracked separately below. |
| **ChatGPT Classic desktop app** | macOS 14+, Windows 10+ (previous desktop app renamed July 2026; macOS "Work with Apps" added in `v1.2025.057+`) | Cloud-synced ChatGPT conversations only; lacks unified Work Local / desktop-only plugin execution. | **Yes** (tracked separately as legacy desktop surface). |
| **Codex view in ChatGPT desktop app** | Same unified app binary | OpenAI explicitly documents: *"Codex has its own view and chat history."* | **No** — covered by [AW-18 (#14)](https://github.com/rwjblue/agent-wake/issues/14). |
| **Codex CLI & OpenAI Responses/Conversations API** | CLI / HTTP API | Terminal coding agent / direct API client. | **No** — Codex CLI is [AW-05 (#12)](https://github.com/rwjblue/agent-wake/issues/12). |

### Issue assumptions challenged by primary evidence

1. **Apps SDK rebranding:** Issue [#13](https://github.com/rwjblue/agent-wake/issues/13) references `developers.openai.com/apps-sdk/`. OpenAI has consolidated the Apps SDK under **Plugins** (`developers.openai.com/plugins/`), using the Agent Plugins 1.0.0 manifest (`plugin.json` + `mcp.json` + `skills/`) alongside MCP Apps UI extensions (`openai/mcp-extensions`, `modelcontextprotocol/ext-apps`).
2. **Local-only wake assumption:** A local-only plugin cannot wake an ordinary ChatGPT desktop chat. Desktop-only stdio MCP plugins are restricted to **local threads** (*"Users can mention them only in threads that run locally"*), and ChatGPT's MCP Events integration explicitly does **not** support `events/poll` or `events/stream` (the only SEP-3415 mode usable over stdio).
3. **Desktop creation discrepancy in OpenAI's own docs:** `developers.openai.com/plugins/build/mcp-events` states MCP Events works *"on the web or in the desktop app when the task runs in the cloud"*, whereas `help.openai.com/en/articles/10291617-scheduled-tasks-in-chatgpt` and `learn.chatgpt.com/docs/automations` state that event-triggered tasks can only be created and edited on **web and mobile** (desktop displays existing tasks). This contradiction cannot be resolved from docs alone and is marked `unknown` for live desktop testing.
4. **Notifications and deep links do not start turns:** ChatGPT desktop OS notifications, the Activity sidebar (`Cmd+Opt+U` / `Ctrl+Alt+U`), and the floating Pet indicator are host-emitted alerts for ChatGPT's own turns and tasks; there is no public plugin or local IPC API to trigger a native notification or start a turn from outside. Deep links use `codex://` (not `chatgpt://`), and `codex://threads/<thread-id>` only opens an existing local thread without starting a model turn.

---

## Capability matrix

Evidence labels follow AW-17 strictly:

- **observed** — verified by running a reproducible command in this environment.
- **documented only** — stated in primary OpenAI or MCP specifications retrieved on `2026-12-15`, not yet observed live in the ChatGPT desktop binary.
- **unsupported** — absent from or explicitly excluded by primary specifications.
- **unknown** — live ChatGPT desktop runtime behavior not testable in this headless Linux VM.

| Capability | Ordinary Chat (cloud-synced, unsubscribed) | Local Work thread (local-only stdio / hooks / deep links) | Subscribed Cloud (`Work Cloud` + `MCP Events` webhook, HTTPS or `Secure MCP Tunnel`) | ChatGPT Classic (macOS / Windows) | Probe / protocol evidence |
| --- | --- | --- | --- | --- | --- |
| **Pull** (model reads pending inbox via MCP tool without auto-ACK) | **documented only** via remote MCP connector / tunnel (Business/Enterprise/Edu web gating noted in Help Center); **unsupported** for local stdio | **documented only** via desktop-only local stdio MCP plugin (`requires_local_executor: true`) or `~/.codex/config.toml` | **documented only** via custom remote MCP server or `Secure MCP Tunnel` | **documented only** via remote MCP connector if enabled on account/workspace; **unsupported** for local stdio | Synthetic probe contract **observed** in `verify-probe.mjs` (`synthetic-only`; injects `_meta["openai/session"]`); live app **unknown** |
| **Passive notification** (external producer triggers human alert inside ChatGPT without starting a turn) | **unsupported** (no external ChatGPT notification API; Agent Wake must use OS notifications directly) | **unsupported** (same: host notifications cover ChatGPT's own turns/approvals only) | **unsupported** as a direct external push API (ChatGPT only emits OS/web/mobile alerts for its own turns, questions, approvals, or task runs) | **unsupported** | Primary docs (`learn.chatgpt.com/docs/notifications`) |
| **Next-turn context** (pending events injected on next human turn without idle wake) | **unsupported** without a mounted MCP App widget (`ui/update-model-context` is **documented only** while widget iframe stays mounted) | **documented only** via local lifecycle hooks (`UserPromptSubmit` / `SessionStart` / background hook `additionalContext`) or mounted widget (`ui/update-model-context`) | **documented only** only while an MCP App widget iframe remains mounted in the active thread (`ui/update-model-context`); **unsupported** once unmounted or closed | **unsupported** (no local lifecycle hooks; widget context requires mounted UI) | `learn.chatgpt.com/docs/hooks`; `openai/mcp-extensions@8ffe0f65`; live app **unknown** |
| **Same-chat idle wake** (external event starts an attributed turn in saved chat A while idle or while B has focus) | **unsupported** (no push API into an unsubscribed cloud Chat; `ui/message` targets only `"active"` or `"new"` as `role: "user"`) | **unsupported** (`events/stream` and `events/poll` unsupported; background hooks explicitly do not start turns; `codex://threads/<id>` only opens thread) | **documented only** via `MCP Events` webhook (`events/subscribe`); **unknown** live on desktop (focus-on-B, draft-in-A, pending approval, Stop, desktop creation discrepancy) | **unsupported** for local-only wake; cloud `MCP Events` routing into a Classic-synced chat is **documented only** / **unknown** live | Synthetic webhook handshake, signing, isolation, and SSRF **observed** in `verify-probe.mjs` (`synthetic-only`); live app **unknown** |
| **Exact closed-session resume** (wake exact saved chat A after desktop app quit without silently starting another chat) | **unsupported** (no external resume API) | **unsupported** (no local resume API; local desktop scheduled tasks require app running) | **unsupported** for Agent Wake's **exact-session policy**: vendor cloud continuation while desktop is closed is **documented only**, but *"Same chat for every run"* **silently moves to a new chat** at the scheduled-task length limit (does not satisfy exact-session policy); live route **unknown** | **unsupported** for exact-session policy (same documented silent chat-switch at length limit; no local resume API); live route **unknown** | `help.openai.com/en/articles/10291617`; `learn.chatgpt.com/docs/automations` |
| **Confirmation** (protocol proof of turn admission/completion and separate durable human/model ACK) | **unsupported** for turn-admission receipt; separate pull-vs-ACK MCP tools are **documented only** | **unsupported** for turn-admission receipt; separate pull-vs-ACK MCP tools are **documented only** | **unsupported** at the `MCP Events` webhook layer — **HTTP `2xx` confirms async webhook transport receipt only, strictly distinct from a model turn, human read, or inbox ACK**; separate `wake_inbox_ack` tool call is **documented only** as an app-layer pattern; live behavior **unknown** | **unsupported** at webhook layer; app-layer tool ACK **documented only** | `developers.openai.com/plugins/build/mcp-events`; synthetic read-without-ACK and `webhook-2xx-does-not-ack` **observed** in `verify-probe.mjs` |

---

## Detailed technical analysis

### 1. MCP Events: the only documented first-party external-event wake path

OpenAI's [MCP Events specification](https://developers.openai.com/plugins/build/mcp-events) is the only documented public interface where an external producer can push an event that starts a model turn in a previously subscribed ChatGPT conversation:

1. **Discovery:** The HTTP MCP server advertises `capabilities.events: {}` during `initialize` (MCP `2025-03-26` Streamable HTTP) or `server/discover` (MCP 2.0 `2026-07-28` HTTP) and implements `events/list`, `events/subscribe`, and `events/unsubscribe` on the same authenticated endpoint as `tools/call`.
2. **Subscription handshake (user-initiated in chat):** The user asks ChatGPT to monitor an event and states how to respond. ChatGPT calls `events/subscribe` with `{ name, arguments, delivery: { mode: "webhook", url: "https://...", secret: "whsec_..." }, cursor }` (plus optional `ttlMs`).
3. **Callback verification:** Before returning a subscription ID, the server validates `delivery.url` against SSRF rules (HTTPS only, no credentials/fragments, no redirects, every resolved DNS record must be a public IP) and sends a Standard Webhooks `v1,` HMAC-SHA256 signed POST `{"type":"verification","challenge":"<nonce>"}` with `X-MCP-Subscription-Id`. The callback must return HTTP `2xx` with `{"challenge":"<nonce>"}`, verified in constant time; failure returns JSON-RPC `-32015` (`CallbackEndpointError`).
4. **Deterministic subscription identity:** The server derives `id` deterministically from `(authenticated principal, delivery.url, name, canonical-JSON arguments)` so retries and TTL refreshes (`refreshBefore`) are idempotent upserts.
5. **Event push:** When an external event occurs, the server POSTs `{ eventId, name, timestamp, data, cursor }` (max **256 KiB**, 10 s timeout, no redirects) signed with Standard Webhooks headers (`webhook-id`, `webhook-timestamp`, `webhook-signature`, `X-MCP-Subscription-Id`).
6. **Asynchronous receipt only (not a turn or read):** ChatGPT returns HTTP `2xx` to acknowledge **asynchronous webhook transport receipt only** and processes the event asynchronously in the subscribed chat. A `2xx` response is strictly distinct from a model turn starting/completing, a human read, or an inbox ACK, and must never set `acked_at`.

#### Wire divergences between OpenAI's doc and upstream SEP-3415 Beta

Inspecting both OpenAI's live `mcp-events` documentation and [`modelcontextprotocol/ext-events` (`537c03d0815f422ce2b347651185164d53abbd32`)](https://github.com/modelcontextprotocol/ext-events/blob/537c03d0815f422ce2b347651185164d53abbd32/specification/beta/events/events.mdx) reveals three concrete protocol divergences an adapter must handle:

| Field / behavior | OpenAI `mcp-events` doc (`2026-12-15`) | Upstream SEP-3415 Beta (`537c03d0`) | Adapter implication |
| --- | --- | --- | --- |
| Capability key | `capabilities.events: {}` | `capabilities.extensions["io.modelcontextprotocol/events"]: {}` | Advertise `capabilities.events` (and `extensions` key on `2026-07-28` `server/discover`) until live wire traces confirm which key ChatGPT checks. |
| `webhook-id` header | *"The same value as the body's `eventId`."* | Explicitly forbids deriving `webhook-id` from `eventId`; requires per-attempt unique ID. | Follow OpenAI's `webhook-id === eventId` for ChatGPT endpoints; keep `eventId` stable across retries. |
| `events/unsubscribe` `delivery` shape | `{ "mode": "webhook", "url": "..." }` | `{ "url": "..." }` (no `mode` field). | Accept `delivery.url` whether or not `delivery.mode` is present (verified in `probe-server.mjs`). |

#### Pairing MCP Events with Secure MCP Tunnel (`openai/tunnel-client`)

A key architectural question for Agent Wake is whether a local workstation daemon can support `MCP Events` without opening an inbound public HTTPS port:

- [`openai/tunnel-client` (`243c92a90a150bb2623aaeb5bb4cb36fc1d223a5`)](https://github.com/openai/tunnel-client/blob/243c92a90a150bb2623aaeb5bb4cb36fc1d223a5/docs/protocol.md) connects **outbound-only** over HTTPS (`api.openai.com:443`, `/v1/tunnel/*`) using long-polling and forwards raw `command_type: "jsonrpc"` payloads transparently to a local HTTP or stdio MCP server.
- Because `MCP Events` delivery is also an **outbound** HTTPS POST from the server to OpenAI's `delivery.url`, combining `tunnel-client` (inbound JSON-RPC over outbound long-poll) with outbound webhook POSTs requires **zero inbound open ports**.
- **Constraints and unknowns:**
  - This is **not local-only** — it requires internet connectivity, OpenAI Platform org `tunnel_id` + runtime API key (`Tunnels Read + Use`), ChatGPT workspace association, and `Work Cloud` execution.
  - `tunnel-client` enforces a 120 s request deadline, 10 MiB envelope cap, 600 rpm limit, and a single active runtime instance for stdio MCP servers.
  - **Live compatibility is `unknown`:** `tunnel-client` forwards raw JSON-RPC transparently, so `events/list` and `events/subscribe` should pass through at the tunnel layer, but OpenAI's docs do not explicitly confirm whether ChatGPT enables `MCP Events` on tunnel-backed custom MCP plugins.

### 2. Local-only surfaces and negative results

Every local-only integration mechanism in ChatGPT Desktop fails AW-17's idle-wake and closed-session-resume requirements:

1. **Desktop-only local stdio MCP plugins (`plugin.json` + `mcp.json` / `~/.codex/config.toml`):**
   - Documented for personal (`~/.agents/plugins/marketplace.json`) and repo (`$REPO_ROOT/.agents/plugins/marketplace.json`) marketplaces, cached under `~/.codex/plugins/cache/<marketplace>/<plugin>/local/` with `requires_local_executor: true`.
   - OpenAI's [desktop-only plugins guide](https://developers.openai.com/plugins/deploy/desktop-only) explicitly restricts them to **local threads** (*"Users can mention them only in threads that run locally"*), excluding ordinary cloud-synced Chat conversations.
   - ChatGPT does not implement SEP-3415 `events/stream` or `events/poll`, and standard MCP server-initiated notifications (`notifications/resources/updated`, `notifications/tools/list_changed`, `notifications/message`) are not documented to trigger a model turn.
2. **In-chat scheduled tasks (compared directly against external event publish):**

| Dimension | In-chat scheduled task (`Same chat for every run`) | External event publish (`MCP Events`) |
| --- | --- | --- |
| Trigger | Time-based schedule (up to hourly on paid plans; minute intervals noted in Learn for follow-up loops; ±5 min jitter) | Outbound signed HTTPS webhook POST from Agent Wake adapter when an event actually arrives |
| Polling / idle cost | Polls on a fixed timer and consumes ChatGPT usage allowance even when reporting no update | Zero turns when idle |
| Plan & rate limits | Active task caps: 3 Free/Go, 5 Plus, 10 Business/Edu, 15 Pro/Enterprise | Paid plans only (no Free/Go/FedRAMP); Enterprise/Edu/Healthcare admin toggle required; **30/hour and 720/day** across all event-triggered tasks |
| Multi-event bursts | Next timer tick summarizes whatever is in inbox | Multiple close events may be **batched** into one run; events may arrive out of order |
| Exact-chat durability | **Silently switches to a new chat** when the conversation hits the scheduled-task length limit; local desktop tasks stop when app/computer is off | Same documented **silent switch to a new chat** on scheduled-task length limit; pauses on inactivity, pending approval, or chat archive/delete |

3. **MCP Apps UI widgets (`openai/mcp-extensions` & `modelcontextprotocol/ext-apps`):**
   - Inspecting [`openai/mcp-extensions` `docs/spec.md` (`8ffe0f651cf6118f666f6c3e76904b1d98a86ae9`)](https://github.com/openai/mcp-extensions/blob/8ffe0f651cf6118f666f6c3e76904b1d98a86ae9/docs/spec.md) and [`modelcontextprotocol/ext-apps` `specification/draft/apps.mdx` (`ceb8dba531b4b381f9167b850ee30c221c806e8f`)](https://github.com/modelcontextprotocol/ext-apps/blob/ceb8dba531b4b381f9167b850ee30c221c806e8f/specification/draft/apps.mdx) shows widgets can call `ui/update-model-context` (next-turn context only, replaces previous context) and `ui/message` (legacy `window.openai.sendFollowUpMessage`, with `target: "active" | "new"` and `send: true | false`).
   - **Why disqualified:** (a) `target` can only address `"active"` or `"new"`, never an explicit saved conversation ID — if focus moves to chat B, `"active"` targets the wrong chat; (b) requires a mounted iframe in the UI (dead when closed or scrolled/unmounted); (c) sends as `role: "user"`, breaking external-event attribution; (d) AW-17 explicitly disqualifies embedded widget updates.
4. **Deep links (`codex://`):**
   - ChatGPT Desktop retains the `codex://` URI scheme ([Commands reference](https://learn.chatgpt.com/docs/reference/commands)): `codex://threads/<thread-id>` opens an existing local thread; `codex://new?prompt=...` prefills a new local composer without sending. Neither starts a turn in an existing conversation.
   - Community workarounds (`codex://threads/wake/...`, private `codex app-server` `thread/queue/add`, or AppleScript/Accessibility UI automation) rely on undocumented private surfaces or simulated user input, are specific to Codex threads, and are disqualified by AW-17.
5. **Local lifecycle hooks (`learn.chatgpt.com/docs/hooks`):**
   - Run only when both orchestration and execution are local (after explicit user trust review; enterprise remote MCP hooks apply to Work Cloud with local computer access).
   - Hooks are strictly reactive (`SessionStart`, `UserPromptSubmit`, `PreToolUse`, `PostToolUse`, `Stop`, `Interrupt`, `SessionEnd`). The documentation states explicitly: *"If no turn is active, Codex waits until the next user turn. Finishing a background hook doesn't start a new turn."*
6. **ChatGPT Classic "Work with Apps" (macOS Accessibility API):**
   - Reads content from external macOS editor/terminal apps into ChatGPT; it is not an external-event write API into a specific ChatGPT conversation.

---

## Session identity, concurrency, lifecycle transitions, and failure modes

### Target conversation identity

ChatGPT exposes **two disjoint, non-interchangeable identifiers**, neither of which lets an external producer address an arbitrary saved conversation out-of-band:

1. **Tool-call correlation ID (`_meta["openai/session"]`):** Sent by ChatGPT on `tools/call` alongside `_meta["openai/subject"]` (anonymized user) and `_meta["openai/organization"]` (anonymized org). Useful for binding pull-inbox reads and ACKs between chat A and chat B — and when present, an adapter must treat it as an authoritative binding rather than allowing an explicit `consumer` argument to silently override it — but it is an anonymized opaque correlation token, not a push address, and is not documented to map to a `codex://threads/<thread-id>` deep link.
2. **MCP Events subscription handle `(principal, delivery.url, name, arguments)`:** Created only when the user explicitly establishes an event-triggered subscription from inside the target conversation. ChatGPT supplies an opaque per-subscription `delivery.url` and `whsec_` secret; the adapter binds that subscription ID to an Agent Wake logical consumer (`arguments.consumer`).

### Duplicate delivery avoidance and delivery guarantees

- **At-least-once webhook delivery; receipt is neither a turn nor a read/ACK:** An adapter must preserve the same `eventId` (and `webhook-id`) across retries while recomputing `webhook-timestamp` and `webhook-signature`. Because HTTP `2xx` confirms asynchronous webhook receipt only — never model turn admission, turn completion, human read, or inbox ACK — and ChatGPT may batch multiple events or deliver them out of order, **idempotency and `acked_at` transitions must live solely in Agent Wake's durable inbox plus an explicit `ack` tool**, never on webhook `2xx`.
- **Terminal rejections:** HTTP `410 Gone` (stale/invalid subscription) and `413 Payload Too Large` (>256 KiB) must be treated as non-retryable.
- **Secret rotation:** On `events/subscribe` refresh with a rotated `whsec_` secret, dual-sign with both new and previous secrets during transition (verified synthetically in `verify-probe.mjs`).
- **Unsupported control envelopes:** Because ChatGPT does not support SEP-3415 `gap` or `terminated` control notifications, missed events during server downtime or subscription expiry cannot be signaled via webhook control frames; the model must fall back to pulling the durable Agent Wake inbox via `wake_inbox_read`.

### Failure modes and lifecycle transitions

| Scenario / transition | Documented or expected behavior | Evidence status | Mitigation |
| --- | --- | --- | --- |
| **Focus is in chat B when event targets A** | `MCP Events` targets the subscribed chat A's callback URL; chat B should not receive A's marker. `ui/message` (`target: "active"`) would hit B (wrong chat). | Synthetic webhook isolation **observed** in probe; live ChatGPT desktop focus behavior **unknown** | Use per-consumer `MCP Events` subscription, never widget `ui/message`. |
| **Unsent composer draft in chat A** | Unknown whether an incoming `MCP Events` run preserves, clobbers, or queues behind a local unsent draft in the desktop composer. | **unknown** | Must be tested in manual Experiment 3a before relying on live desktop wake. |
| **Pending tool approval in chat A** | OpenAI docs state scheduled/event-triggered tasks **pause** if a run requires tool approval or confirmation. | **documented only**; live desktop behavior **unknown** | Keep wake inbox pull tools read-only (`readOnlyHint: true`) and never auto-ACK or mutate external state on wake. |
| **User clicks Stop / Interrupt during a wake turn** | Unknown whether Stop cancels only the current run or pauses future event-triggered runs; webhook `2xx` has already been returned. | **unknown** | Keep webhook `2xx` strictly separate from ACK; an interrupted turn leaves the event unacknowledged in Agent Wake. |
| **Conversation reaches scheduled-task length limit** | OpenAI docs explicitly state *"Same chat for every run"* **silently switches to a new chat** once the thread hits the scheduled-task length limit (including background tool steps). **A system allowed to switch chats at length limits does not satisfy Agent Wake's exact-session policy.** | Vendor behavior **documented only**; live desktop route **unknown** | Mark exact-session policy **unsupported** for ChatGPT Desktop; never advertise cloud continuation as exact closed-session resume. |
| **App quit & relaunch (closed session)** | Cloud tasks continue while desktop is closed and sync back on relaunch, subject to the silent length-limit chat switch above; local desktop tasks stop when app/computer is off. | Vendor behavior **documented only**; live desktop route **unknown** | Do not enable exact-session closed-resume mode; verify live relaunch behavior in Experiment 3d. |
| **Chat archived, deleted, locked, Voice, or GPT** | Scheduled/event-triggered tasks pause on archive/delete/inactivity and are unsupported in locked chats, Voice chats, and GPTs. | **documented only** | Surface subscription health and last-ACK timestamp in Agent Wake; allow user to re-subscribe in a fresh chat. |
| **Burst of events / rate limits** | Capped at **30/hour and 720/day** across all event-triggered tasks; close events may be batched into one run. | **documented only** | Coalesce wakes in Agent Wake per consumer with a short debounce/hint, while preserving every individual item in the durable inbox. |
| **Adapter process restart** | Unpersisted subscriptions lose callbacks until ChatGPT refreshes (`refreshBefore`). | Synthetic persistence across restart **observed** in `verify-probe.mjs` | Persist subscriptions durably on disk (atomic write) in the adapter. |
| **Untrusted event payload / prompt injection** | Event payloads come from external systems (PR comments, CI logs, webhooks) and could attempt to hijack instructions if treated as user commands. | Design invariant (aligned with `agent-pr-alerts` lead) | Frame wake payloads as untrusted data with explicit source attribution; never authorize writes or auto-ACK from payload text alone. |

---

## Responsibility boundary: Agent Wake core vs ChatGPT Desktop adapter

**Core boundary invariant:** Keep Agent Wake's core strictly **local-first**. Do **not** pull a remote webhook relay, public HTTPS callback server, or `openai/tunnel-client` dependency into the local-first Agent Wake core. Any cloud `MCP Events` relay or `Secure MCP Tunnel` supervision belongs exclusively in an optional external ChatGPT Desktop adapter.

| Responsibility | Generic Agent Wake service (local-first core) | ChatGPT Desktop adapter (optional external bridge) |
| --- | --- | --- |
| **Durable inbox & event storage** | Owns append-only event log, stable `eventId` / idempotency keys, sequence cursors, unread/ACK state, and consumer registry. | Never invents duplicate inbox semantics; delegates read/ACK to Agent Wake core. |
| **Read vs ACK separation & trust boundary** | Enforces read-without-ACK, explicit idempotent ACK, bound consumer scoping, source attribution, and untrusted-data framing. | Exposes read-only `inbox_read` and explicit `inbox_ack` MCP tools with accurate `readOnlyHint` annotations; enforces `_meta["openai/session"]` / configured consumer binding (rejecting mismatching explicit `consumer` arguments) and never treats webhook `2xx` as a turn, read, or ACK. |
| **Coalescing, timers, and retry accounting** | Owns one-shot timers, per-consumer wake coalescing (critical for ChatGPT's 30/hr & 720/day budget), and dead-letter / pending-unacked visibility. | Maps coalesced wake triggers into compact (<256 KiB) `MCP Events` webhook notifications referencing the durable inbox cursor. |
| **MCP transport, auth, and `MCP Events` remote relay** | Strictly local-first and harness-agnostic; contains **no** remote relay, Standard Webhooks logic, `_meta["openai/session"]` parsing, or `tunnel-client` code. | Implements Streamable HTTP/stdio MCP server, `_meta["openai/session"]` binding, `events/list|subscribe|unsubscribe`, Standard Webhooks `v1,` signing, SSRF IP validation, secret rotation, `410`/`413` handling, and optional `Secure MCP Tunnel` supervision. |
| **Fallback passive alerting** | Provides standard consumer wake/fallback hooks. | Emits local OS desktop notification when cloud `MCP Events` is unavailable (Free plan, ordinary unsubscribed Chat, Local Work thread, offline, or admin-disabled). |

---

## Experimental evidence (synthetic offline self-test only)

> **Scope note (`synthetic-only`):** `verify-probe.mjs` is an offline synthetic self-test of our own `probe-server.mjs` implementation and selected JSON fields in `plugin-package/`. It injects synthetic `_meta["openai/session"]` values directly over loopback/stdio and **does not** test ChatGPT Desktop plugin installability, host `_meta` injection, `Secure MCP Tunnel`, or live ChatGPT desktop behavior.

### Environment

- **OS / kernel:** `Ubuntu 24.04.5 LTS` (Noble), `Linux 6.12.115+ x86_64` (headless cloud VM)
- **Runtime:** `Node.js v22.24.0`
- **ChatGPT desktop binary:** Not installed (`chatgpt` / `codex` unavailable; no desktop GUI or authorized ChatGPT account)

### Reproducible command

```bash
node experiments/chatgpt-desktop/verify-probe.mjs
```

### Observed synthetic output (sanitized, `2026-12-16`)

```json
{
  "scope": "synthetic-offline-only",
  "liveDesktopVerified": false,
  "staticChecks": {
    "ok": true,
    "syntheticOnly": true,
    "manifestCheckScope": "selected-fields-only-not-installability",
    "checked": [
      "canonical-json",
      "ssrf-ip-classifier",
      "plugin-manifest-selected-fields-only"
    ]
  },
  "stdioProbe": {
    "ok": true,
    "syntheticOnly": true,
    "checked": [
      "stdio-initialize",
      "bound-session-read-and-ack",
      "bound-consumer-mismatch-rejected",
      "read-without-ack",
      "explicit-ack",
      "unsolicited-stdio-notifications"
    ]
  },
  "cliBoundConsumerProbe": {
    "ok": true,
    "syntheticOnly": true,
    "checked": [
      "cli-bound-read",
      "cli-bound-read-mismatch-rejected",
      "cli-bound-ack-mismatch-rejected",
      "cli-bound-ack"
    ]
  },
  "httpEventsProbe": {
    "ok": true,
    "syntheticOnly": true,
    "checked": [
      "ssrf-loopback-rejection",
      "mcp-2.0-server-discover",
      "events-list",
      "verification-challenge-failure-32015",
      "verification-challenge-success",
      "restart-persistence",
      "standard-webhooks-v1-signature",
      "webhook-2xx-does-not-ack",
      "consumer-isolation-A-vs-B",
      "secret-rotation-dual-signing",
      "payload-256kib-limit",
      "http-410-non-retryable",
      "events-unsubscribe"
    ]
  }
}
```

**What this synthetic test proves vs does not prove:**
- **Proves (`observed`, synthetic-only):** Our disposable probe server implements bound consumer enforcement (rejecting mismatching explicit `consumer` arguments on `wake_inbox_read` and `wake_inbox_ack` when bound via `_meta["openai/session"]` or `--bound-consumer`), separates read and HTTP `2xx` webhook receipt from explicit ACK (`webhook-2xx-does-not-ack`), satisfies selected static manifest field checks, and implements OpenAI's documented `MCP Events` Standard Webhooks (`v1,`) verification/delivery/SSRF/persistence contract offline with zero public port exposure.
- **Does NOT prove (`unknown`):** Whether `plugin-package/` actually installs or loads cleanly inside ChatGPT Desktop (installability is untested), whether ChatGPT Desktop populates `_meta["openai/session"]` on local stdio vs cloud MCP calls, whether desktop allows creating `MCP Events` subscriptions directly (or requires web/mobile creation), whether `Secure MCP Tunnel` passes `events/*` end-to-end in ChatGPT, or how ChatGPT Desktop handles focus-on-B, active drafts, pending approvals, Stop, app relaunch, and length-limit chat switching.

---

## Manual local verification runbook (macOS / Windows / Linux Desktop)

> **Safety rules:** Use a disposable state directory (`AGENT_WAKE_PROBE_DIR`), two newly created disposable chats (`AW17-Chat-A` and `AW17-Chat-B`), and **never** expose `probe-server.mjs` to the public internet. For the HTTP `MCP Events` test, use OpenAI's outbound-only `Secure MCP Tunnel` (`openai/tunnel-client`) rather than a public port.

### Experiment 1: Record environment and account gates

Record before running any probe:
1. App flavor (`ChatGPT` unified desktop app vs `ChatGPT Classic`), exact app version, and OS version.
2. Account plan (`Free`, `Plus`, `Pro`, `Business`, `Enterprise`, `Edu`) and workspace settings:
   - `Use plugins`, `Create plugins with MCPs`, `Allow event-triggered scheduled tasks` (Enterprise/Edu).
   - Whether `Work Cloud` and `Work Local` are enabled.

### Experiment 2: Local stdio MCP probe (pull, `_meta["openai/session"]`, unsolicited stdio notifications)

1. Create a disposable local state directory and copy `experiments/chatgpt-desktop/plugin-package/` into a disposable repo marketplace:

```bash
export AGENT_WAKE_PROBE_DIR="$(mktemp -d /tmp/aw17-probe-XXXXXX)"
export AW17_TEST_REPO="$(mktemp -d /tmp/aw17-repo-XXXXXX)"
mkdir -p "$AW17_TEST_REPO/.agents/plugins" "$AW17_TEST_REPO/plugins"
cp -R experiments/chatgpt-desktop/plugin-package "$AW17_TEST_REPO/plugins/agent-wake-chatgpt-probe"
cp experiments/chatgpt-desktop/plugin-package/marketplace.example.json "$AW17_TEST_REPO/.agents/plugins/marketplace.json"
```

2. Open `$AW17_TEST_REPO` in ChatGPT Desktop, install the disposable `Agent Wake Probe (AW-17)` plugin, and test **both** an ordinary cloud-synced Chat and a Local thread:
   - **Expected evidence (check ordinary Chat vs Local thread):** Confirm whether the stdio plugin can be mentioned in ordinary cloud Chat or only in Local threads.
   - In two disposable conversations `AW17-Chat-A` and `AW17-Chat-B`, ask each to call `wake_probe_inspect_meta`. Record the exact keys returned (especially whether `_meta["openai/session"]` is populated and differs between A and B), along with the returned `auditPath` and `serverPid` (note: GUI-launched apps do not inherit shell `AGENT_WAKE_PROBE_DIR`, so `probe-server.mjs` creates a temp dir automatically and reports its `auditPath`).
   - Inspect the returned `auditPath` (`wire-audit.jsonl`) to confirm whether ChatGPT ever invokes `events/list` over stdio.
   - Send `kill -USR1 <serverPid>` (macOS/Linux) while `AW17-Chat-A` is idle and `AW17-Chat-B` has focus.
   - **Expected evidence:** Confirm whether `notifications/resources/updated` and `notifications/message` start a turn or show any UI alert (expected: ignored).

### Experiment 3: Cloud-coordinated `MCP Events` probe vs in-chat scheduled task

Requires a paid ChatGPT account/workspace eligible for `MCP Events` and `Secure MCP Tunnel` (`openai/tunnel-client`), with **no** public inbound listener:

1. Start the loopback HTTP probe server:

```bash
node experiments/chatgpt-desktop/plugin-package/scripts/probe-server.mjs \
  --transport http \
  --host 127.0.0.1 \
  --port 18787 \
  --state-dir "$AGENT_WAKE_PROBE_DIR"
```

2. Connect an outbound-only `openai/tunnel-client` pointing to `http://127.0.0.1:18787/mcp` (per [Secure MCP Tunnel](https://developers.openai.com/api/docs/guides/secure-mcp-tunnels)) and register the custom MCP plugin in your disposable test workspace.
3. **Subscription creation check (resolves doc discrepancy):**
   - In `AW17-Chat-A` inside the **desktop app** (test both ordinary Chat and Work Cloud if still distinct), ask ChatGPT to subscribe to `agent_wake.event` for `consumer: "aw17-chat-A"` and print the exact `marker` when an event arrives.
   - Record whether `events/subscribe` arrives in `$AGENT_WAKE_PROBE_DIR/wire-audit.jsonl` from desktop directly, or only after creating the subscription on web/mobile.
4. **Wake isolation and lifecycle tests (record recipient, attribution, and turn start independently):**
   - Settle `AW17-Chat-A` and `AW17-Chat-B`; **focus `AW17-Chat-B`**.
   - Publish a unique marker targeting `aw17-chat-A` from outside the app:

```bash
curl -sS -X POST http://127.0.0.1:18787/probe/publish \
  -H 'Content-Type: application/json' \
  -d '{"consumer":"aw17-chat-A","marker":"AW17-LIVE-FOCUS-B-01"}'
```

   - Repeat with distinct markers while:
     - **(a) Active draft:** type unsent text in `AW17-Chat-A`'s composer without sending.
     - **(b) Pending approval:** leave a tool approval prompt open in `AW17-Chat-A`.
     - **(c) Stop/Interrupt:** click Stop mid-turn, then publish another marker to see if the task stays active or pauses.
     - **(d) Closed session:** fully quit ChatGPT Desktop (`Cmd+Q` / exit tray), publish a marker, wait 30 s, and relaunch ChatGPT Desktop — verify whether the marker landed in the **exact** `AW17-Chat-A` thread or opened a new chat.
5. **Compare against in-chat scheduled task:** Create a short disposable same-chat scheduled task in `AW17-Chat-B` that calls `wake_inbox_read` for `aw17-chat-B`. Compare latency, silent-tick usage, notification appearance, and chat attribution against `AW17-Chat-A`.

### Teardown

1. Cancel and delete the `AW17-Chat-A` event-triggered task and `AW17-Chat-B` scheduled task in ChatGPT Settings -> Schedules / Tasks, and delete both disposable chats.
2. Uninstall the disposable plugin (`Agent Wake Probe (AW-17)`), remove the custom MCP plugin / tunnel association, and clear any cached copy under `~/.codex/plugins/cache/aw17-disposable-probe/`.
3. Stop `probe-server.mjs` and `tunnel-client`, then remove temporary directories (including the parent temp dir of any `auditPath` reported by the GUI-launched stdio server):

```bash
rm -rf "$AGENT_WAKE_PROBE_DIR" "$AW17_TEST_REPO"
```

---

## Primary sources (retrieved 2026-12-15)

- **ChatGPT Desktop & unified app architecture:**
  - [Downloading the ChatGPT macOS app](https://help.openai.com/en/articles/9275200-downloading-the-chatgpt-macos-app)
  - [Using the ChatGPT Windows app](https://help.openai.com/en/articles/9982051-using-the-chatgpt-windows-app)
  - [ChatGPT desktop app for Linux](https://learn.chatgpt.com/docs/linux/linux-app)
  - [Moving to the new ChatGPT desktop app](https://help.openai.com/en/articles/20001276-moving-to-the-new-chatgpt-desktop-app)
  - [ChatGPT Work and Codex](https://help.openai.com/en/articles/20001275-chatgpt-work-and-codex)
  - [ChatGPT release notes](https://help.openai.com/en/articles/6825453-chatgpt-release-notes)
  - [Use ChatGPT](https://learn.chatgpt.com/docs/use-chatgpt)
- **Plugins, local MCP, and metadata:**
  - [Plugins in ChatGPT](https://help.openai.com/en/articles/20001256-plugins-in-chatgpt)
  - [Connecting custom MCP servers in ChatGPT](https://help.openai.com/en/articles/12584461-connecting-custom-mcp-servers-in-chatgpt)
  - [Package your plugin](https://developers.openai.com/plugins/build/plugins)
  - [Build an MCP server](https://developers.openai.com/plugins/build/mcp-server)
  - [Submit desktop-only plugins](https://developers.openai.com/plugins/deploy/desktop-only)
  - [Connect and test your plugin](https://developers.openai.com/plugins/deploy/connect-chatgpt)
  - [Plugins Reference (`_meta["openai/session"]`, `openai/subject`, `openai/organization`)](https://developers.openai.com/plugins/reference)
  - [Model Context Protocol (ChatGPT Learn)](https://learn.chatgpt.com/docs/extend/mcp)
- **MCP Events & Secure MCP Tunnel:**
  - [MCP Events – Plugins | OpenAI Developers](https://developers.openai.com/plugins/build/mcp-events)
  - [SEP-3415: Events Extension](https://modelcontextprotocol.io/seps/3415-events-extension)
  - [`modelcontextprotocol/ext-events` `specification/beta/events/events.mdx` at `537c03d0815f422ce2b347651185164d53abbd32`](https://github.com/modelcontextprotocol/ext-events/blob/537c03d0815f422ce2b347651185164d53abbd32/specification/beta/events/events.mdx)
  - [Secure MCP Tunnel](https://developers.openai.com/api/docs/guides/secure-mcp-tunnels)
  - [`openai/tunnel-client` `docs/protocol.md` at `243c92a90a150bb2623aaeb5bb4cb36fc1d223a5`](https://github.com/openai/tunnel-client/blob/243c92a90a150bb2623aaeb5bb4cb36fc1d223a5/docs/protocol.md)
- **Scheduled tasks, notifications, deep links, hooks, and MCP Apps UI:**
  - [Scheduled tasks in ChatGPT](https://help.openai.com/en/articles/10291617-scheduled-tasks-in-chatgpt)
  - [Automations (ChatGPT Learn)](https://learn.chatgpt.com/docs/automations)
  - [Notifications (ChatGPT Learn)](https://learn.chatgpt.com/docs/notifications)
  - [Commands & `codex://` deep links (ChatGPT Learn)](https://learn.chatgpt.com/docs/reference/commands)
  - [Hooks (ChatGPT Learn)](https://learn.chatgpt.com/docs/hooks)
  - [`openai/mcp-extensions` `docs/spec.md` at `8ffe0f651cf6118f666f6c3e76904b1d98a86ae9`](https://github.com/openai/mcp-extensions/blob/8ffe0f651cf6118f666f6c3e76904b1d98a86ae9/docs/spec.md)
  - [`modelcontextprotocol/ext-apps` `specification/draft/apps.mdx` at `ceb8dba531b4b381f9167b850ee30c221c806e8f`](https://github.com/modelcontextprotocol/ext-apps/blob/ceb8dba531b4b381f9167b850ee30c221c806e8f/specification/draft/apps.mdx)

---

## Recommendation: separate local verification issue

**Yes, a separate local verification issue is warranted.** Because all live ChatGPT desktop behaviors (desktop-created `MCP Events` subscriptions vs web-only creation, `Secure MCP Tunnel` compatibility with `events/*`, focus-on-B isolation, active composer drafts, pending approvals, Stop handling, and app quit/relaunch exact-chat continuity) remain `unknown` in a headless Linux cloud VM, tracking the manual desktop pass as a small standalone issue keeps [AW-17 (#13)](https://github.com/rwjblue/agent-wake/issues/13) and [AW-07 (#17)](https://github.com/rwjblue/agent-wake/issues/17) honest about evidence status until an operator with a local desktop app records live results.

---

## Paste-ready follow-up drafts

### Draft A: Local verification follow-up issue

```markdown
Title: AW-17a: Run live ChatGPT desktop verification probes for MCP pull and MCP Events

## Context

`docs/clients/chatgpt-desktop.md` and `experiments/chatgpt-desktop/` (from #13) ran synthetic-only offline checks of the MCP stdio and `MCP Events` webhook probe plus selected manifest fields, but plugin installability and all live ChatGPT desktop app behaviors remain `unknown` because cloud agents have no ChatGPT desktop binary or authorized account.

## Scope

Run Experiments 1–3 from `docs/clients/chatgpt-desktop.md` on a local macOS, Windows, or Linux machine with the unified ChatGPT desktop app installed and update the capability matrix in `docs/clients/chatgpt-desktop.md` from `unknown` to `observed` or `unsupported`:

- [ ] Confirm whether `experiments/chatgpt-desktop/plugin-package/` installs cleanly in ChatGPT Desktop, whether desktop-only stdio plugins work in ordinary cloud Chat vs Local Work threads only, and record exact `_meta` keys (`openai/session`, `openai/subject`, `openai/organization`).
- [ ] Confirm whether ChatGPT desktop ignores unsolicited stdio `notifications/resources/updated` and `notifications/message`.
- [ ] Confirm whether `events/subscribe` works through `openai/tunnel-client` (Secure MCP Tunnel) and whether event-triggered subscriptions can be created directly from the desktop app (resolving the discrepancy between `developers.openai.com/plugins/build/mcp-events` and `help.openai.com/en/articles/10291617`).
- [ ] Record live wake behavior for `AW17-Chat-A` when: `AW17-Chat-B` has focus, `AW17-Chat-A` has an unsent composer draft, `AW17-Chat-A` has a pending approval, Stop is clicked mid-turn, and the desktop app is quit and relaunched.
- [ ] Teardown all disposable plugins, tasks, tunnels, chats, and temp directories.
```

### Draft B: Strongest supported adapter + upstream OpenAI request

```markdown
Title: ChatGPT Desktop adapter: MCP inbox pull + optional cloud MCP Events bridge (blocked on AW-17a & AW-13)

## Context

Per `docs/clients/chatgpt-desktop.md` (#13), ChatGPT desktop chat has no local-only idle-wake API and does not satisfy Agent Wake's exact-session policy (cloud tasks silently switch to a new chat at the length limit). Keep Agent Wake's core strictly local-first — do not pull any remote webhook relay into core. The strongest supported external adapter built on top of the generic Agent Wake MCP surface (AW-13) is two-tier:

1. **Baseline (all plans / Local Work threads):** Expose Agent Wake's read-only inbox pull and explicit ACK MCP tools (`wake_inbox_read`, `wake_inbox_ack`) with enforced `_meta["openai/session"]` / consumer binding (never allowing mismatching `consumer` arguments to override a bound session) and local OS passive notification fallback.
2. **Optional external cloud-wake bridge (paid workspaces with `Work Cloud` + `MCP Events`):** Implement `events/list`, `events/subscribe`, and `events/unsubscribe` with Standard Webhooks (`v1,`) signing, SSRF validation, persisted subscription storage, per-consumer wake coalescing (respecting the 30/hr and 720/day budget), strict separation between `2xx` webhook receipt and turn/read/ACK state, and optional `openai/tunnel-client` integration so no public inbound port is required.

## Prerequisites

- Live desktop pass from AW-17a confirming `MCP Events` + `Secure MCP Tunnel` behavior and failure modes (drafts, Stop, relaunch).
- Generic Agent Wake durable inbox and MCP contract from AW-08 / AW-13.

## Upstream OpenAI feature requests (for true local-only & exact-chat wake)

1. **Support SEP-3415 `events/stream` (or `events/poll`) on local stdio MCP plugins** in ChatGPT Desktop so local workstation tools can wake a subscribed desktop conversation without cloud webhook routing or public/tunneled HTTP infrastructure.
2. **Exact-chat non-switching mode for event-triggered subscriptions:** Instead of silently moving *"Same chat for every run"* to a new conversation at the length limit, expose a strict mode that compacts or returns a typed delivery error (`chat_length_limit`) so external orchestrators never silently fork session context.
3. **Turn-admission and turn-completion confirmation:** Extend `MCP Events` beyond async `2xx` webhook receipt with a delivery status callback or queryable delivery state (`queued`, `started`, `paused_for_approval`, `interrupted`, `completed`).
4. **Attributed external-event message role:** Deliver external wakes with explicit untrusted-event attribution distinct from `role: "user"` (unlike MCP Apps `ui/message`), so models and policies can separate user instructions from external event data.
```
