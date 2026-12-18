# Second Native Client & Cross-Client Conformance Suite

**Status:** Shipped ([AW-16](https://github.com/rwjblue/agent-wake/issues/24))  
**Protocol specification:** [`docs/protocol.md`](protocol.md) (`protocol_version: 1`)  
**Capability ledger:** [`docs/capabilities.md`](capabilities.md)

---

## 1. Second Native Client Selection

### Selected Client: Claude Code CLI — Interactive Terminal Mode via CLI Mods (`packages/claude-code`)

**Verified build:** `@anthropic-ai/claude-code@2.1.348` (interactive terminal surface, `e.isInteractive === true && e.surface === "terminal"`).

Claude Code CLI Mods is the second shipped native client alongside Pi (`packages/pi`):

- **First non-Pi CLI surface with observed draft & approval guards:** `$.prompt.read()` exposes live unsent composer text (treated fail-closed on any read error), and `$.session.info().state?.status === 'idle'` reports busy/streaming and waiting-for-approval states before any wake is dispatched.
- **Attributed same-chat wake without keystroke injection:** `$.prompt.submit({ text })` (never `asUser: true`) injects an attributed between-turns plugin message into the active chat while respecting Escape / Stop via `session.stop` and `{ drop }`.
- **In-process session identity tracking:** `session.load` fires across `/branch`, `/resume`, and `/clear` (and is not blocked by `sec-default@builtin`), allowing the plugin to detach the old lease, isolate forked/switched chats, and rebind to the exact active session ID.
- **Zero core changes:** `packages/claude-code/hooks/register.js` speaks exclusively to the frozen `protocol_version: 1` `agent-wake --json` CLI (`src/` required zero host-specific branches or code changes).
- **Deterministic offline & live verification:** Supported by official `claude plugin validate --strict`, `claude plugin test`, a CI-safe conformance test harness (`test/conformance/claude-code.test.ts`), and a repeatable zero-credential loopback verifier (`scripts/verify-claude-code-live.mjs`).

### Rejected Alternatives (Why Not Second)

Each alternative from the Wave 1 capability audit was evaluated independently against Agent Wake's safety gates (draft detection, idle-only non-steering wake, Stop preservation, exact-session isolation, and deterministic verification in CI):

| Candidate | Audited Build | Why Deferred / Rejected as Second Native Client |
| --- | --- | --- |
| **OpenCode v2 Terminal UI** | `opencode v2.5.1` | Draft-blind (`hasDraftApi: false` verified live), provider wire maps synthetic wakes to `role: "user"`, `queue + resume: false` produces 2 primary turns instead of 1, and `v2.5.1` omits `permission.replied` on interrupt. Remains a strong third candidate once draft detection lands (or via explicit `config set-wake-surface-policy` draft-blind opt-in). |
| **Codex CLI** | `@openai/codex@0.177.4` | Draft-blind in TUI, `turn/start` is not atomic with idle checks (can steer an active turn), `thread/queue/add` is experimental and duplicates identical `clientUserMessageId`s, and no-daemon `queue --resume` silently parks in SQLite and auto-drains on reopen. |
| **Antigravity CLI (`agy`)** *(evaluated independently from Antigravity Desktop)* | `agy 1.5.32` | Stock unarmed TUI cannot be woken externally (`GetSidecars` HTTP 400, `SendMessage` HTTP 404, MCP push 0 wakes); `IsDaemon: true` FIFO/`AF_UNIX` waiter must be manually armed per session, dies on `/exit`, has no draft detection, and `presence/<uuid>.lock` is advisory-only and ignored by concurrent `-p` writers. |
| **Antigravity Desktop** *(evaluated independently from `agy`; distinct runtime & storage)* | `v2.41.1` | Distinct Electron app runtime and storage (`antigravity/brain/*`); headless Linux cannot execute signed-in LLM turns (`"failed to construct executor"`), `agentapi send-message` exits `0` on enqueue and on missing/archived UUIDs without turn confirmation, sidecars double-spawn at startup, and draft safety remains unverified (`Unknown`). |
| **Desktop / GUI Surfaces** (Claude Desktop Chat, Claude Desktop Code Tab, Codex Desktop, ChatGPT Desktop, OpenCode Desktop) | Various (`docs/capabilities.md`) | Either omit conversation identity / idle wake transports, cannot be verified live in headless Linux CI without a signed-in GUI desktop, or have unstable desktop plugin ABIs (e.g., OpenCode `v2.5.1` Electron `.cjs` returns `404` on `dev` Rune). |

---

## 2. Shared Fixture Producer & Conformance Suite

The reusable cross-client conformance suite lives under `test/conformance/`:

- **`test/conformance/fixture-producer.ts`** — Drives the real compiled `agent-wake` binary against an isolated disposable `--state-dir` (`init`, `config set-producer`, `events publish`, `events snapshot`, `events list`, `timers schedule`, `scheduler tick`, `wake diagnostics`).
- **`test/conformance/contract.ts`** — Registers the shared 10-scenario conformance contract (`registerConformanceSuite`) executed identically against every conforming client adapter.
- **Conformance targets run in CI (`npm run test:conformance` via `./scripts/check.sh` on Ubuntu and macOS):**
  1. `test/conformance/fake-harness.test.ts` — Reference host-neutral fake client (zero vendor dependencies).
  2. `test/conformance/pi.test.ts` — Native Pi extension (`packages/pi/index.ts`) running inside real `@earendil-works/pi-coding-agent@1.10.0` with `test/pi/mock-provider.ts`.
  3. `test/conformance/claude-code.test.ts` — Native Claude Code CLI Mod (`packages/claude-code/hooks/register.js`) running against the real `agent-wake` binary via a faithful offline Mod host shim.

### The 10 Conformance Scenarios

| # | Scenario | Fake Harness | Pi (`packages/pi`) | Claude Code (`packages/claude-code`) |
| --- | --- | --- | --- | --- |
| 1 | Setup, attach, baseline non-wake on preexisting unread backlog, clean detach | Pass | Pass | Pass |
| 2 | Recipient identity preserved across resume and isolated on fork/branch | Pass | Pass | Pass (`session.load`) |
| 3 | Fresh external `wake_if_open` event wakes once while idle, confirms, never auto-ACKs | Pass | Pass | Pass |
| 4 | Scheduled one-shot timer (`agent-wake:scheduler`) wakes separately from external publisher | Pass | Pass | Pass |
| 5 | Manual ACK strictly separate from wake confirmation (`acked_at` set only by bound `ack`) | Pass | Pass | Pass |
| 6 | Competing owner views deliver once and promote standby after owner detach | Pass | Pass | Pass (core lease + `$.store` CAS) |
| 7 | Draft text, fail-closed draft read error (`draft_unknown`), and waiting/approval deferral | Pass | Pass | Pass |
| 8 | Stop gate, reconnect preservation of `session_stopped`, and human-turn recovery | Pass | Pass | Pass (`session.stop` + `composer` turn) |
| 9 | Strongest confirmation evidence & non-confirmation on dropped/failed submit | `host_turn_started` | `payload_marker_observed` | `host_turn_started` (`turn.start` / `turn.step`) |
| 10 | Unsupported `resume_if_closed` timer fired after `view.close()` stays unread without creating a new chat (core-level durability & isolation check) | Pass | Pass | Pass |

### Surface-Specific Limitations (Claude Code CLI)

- **Confirmation evidence (`host_turn_started` vs `payload_marker_observed`):** Claude Code Mods do not expose raw outbound provider JSON payloads, so `packages/claude-code` reports `confirmation_threshold: "host_turn_started"` and confirms when the first top-level `turn.start` (or `turn.step` fallback) fires after `$.prompt.submit` resolves, passing the core-issued `wake_nonce`, `session_id`, and observed `host_turn_id` to `wake confirm`.
- **Passive notification only (`notify_next_turn: false`):** `prompt.context` is withheld by `sec-default@builtin` on Team/Enterprise accounts; the plugin displays passive status via `$.ui.status` and relies on explicit inbox reads (`mcp__agent-wake__inbox` or `/agent-wake inbox`).
- **Interactive terminal only:** Headless `-p` runs, Claude Desktop Code tab (`surface: null`), and SSH/WSL/Cloud surfaces are intentionally skipped so the plugin never wakes a draft-blind or non-terminal surface.
- **Closed-session resume (`closed_session_resume: false` on the live Mod):** The in-session plugin itself does not spawn processes or reopen chats; deliveries arriving while closed stay durably unread by default. Operators who want closed Claude Code tabs reopened interactively can opt in by configuring a `detached` terminal surface launcher (`agent-wake config set-resume-launcher --mode detached`) and scheduling with `/agent-wake schedule --resume` (see [`packages/claude-code/README.md`](../packages/claude-code/README.md#closed-session-interactive-resume)).
- **Enterprise `allowManagedModsOnly`:** Organizations enforcing managed-only Mods must install the plugin via managed settings rather than user `--plugin-dir` or personal marketplace install.

---

## 3. Running Setup, Offline Checks, and Live Loopback Verification

### CI / Local Automated Suite (Ubuntu & macOS, Zero Vendor Binaries Required)

```bash
# Build the unchanged agent-wake binary and run all Rust + Pi + conformance checks
./scripts/check.sh

# Or run just the cross-client conformance suite (34 tests across fake-harness, pi, claude-code)
cargo build --locked
npm run test:conformance
```

Every test creates its own temporary `--state-dir` under `os.tmpdir()` and deletes it in `finally` / `afterEach` hooks.

### Official Claude Code Plugin Validation & Mod Tests

Requires `@anthropic-ai/claude-code >= 2.1.348` (verified on `2.1.348`):

```bash
claude plugin validate --strict packages/claude-code
claude plugin test packages/claude-code
```

### Repeatable Live Claude Code E2E Verification (Zero Credentials, Zero Spend)

`scripts/verify-claude-code-live.mjs` launches the real interactive `claude` CLI in a disposable `tmux` session with a disposable `CLAUDE_CONFIG_DIR`, disposable `AGENT_WAKE_STATE_DIR`, and the local loopback mock Messages API (`experiments/claude-code/scripts/mock-anthropic-api.mjs`). It verifies live attach, attributed single-delivery wake, draft deferral and recovery, `/agent-wake stop` persistence and human-turn recovery, and clean `/exit` detach, then tears down the tmux session, mock server, and temp directory automatically:

```bash
cargo build --locked
node scripts/verify-claude-code-live.mjs --claude "$(which claude)"
```

---

## 4. Paste-Ready Follow-Up Issues for Missing Native Client Capabilities

The following issue bodies capture the exact host gaps observed across Wave 1 and AW-16 so each can be filed directly against the corresponding upstream client or tracked as a follow-up adapter issue without modifying `agent-wake` core.

### Issue 1: OpenCode v2 TUI — Composer Draft API & Interrupted Permission Resync

```markdown
Title: OpenCode v2 TUI: expose composer draft state and emit permission.replied on interrupt

Client & version: opencode v2.5.1 (Terminal UI)
Evidence: docs/clients/opencode.md, docs/capabilities.md, experiments/opencode/

Observed gaps:
1. TUI plugins have no API to read whether the operator currently has unsent text in the composer (`hasDraftApi: false`), forcing wake adapters to remain passive-by-default under draft-safety policy.
2. Interrupting a pending permission prompt in v2.5.1 omits a `permission.replied` event, leaving plugin caches thinking a permission prompt is still open unless manually resynced.
3. `ctx.session.synthetic({ delivery: "queue", resume: false })` triggers 2 primary provider requests (an extra chained turn) and maps synthetic messages to wire `role: "user"`.

Requested capability:
- Expose a read-only `composer.text()` (or boolean `hasDraft`) API on the TUI plugin context matching OpenCode Desktop.
- Emit a terminal permission-cleared event when an active turn/prompt is interrupted.
- Provide a single-turn, clearly attributed next-turn context injection primitive that does not trigger a second provider round-trip.

Once available:
Agent Wake can ship a native OpenCode adapter (`packages/opencode`) that passes all 10 scenarios in `test/conformance/contract.ts` without draft-blind opt-in or core changes.
```

### Issue 2: Codex CLI — Draft Visibility, Atomic Idle-Only `turn/start`, and Safe No-Daemon Resume

```markdown
Title: Codex CLI: add composer draft visibility, atomic idle-only turn/start, and fail-closed no-daemon resume

Client & version: @openai/codex 0.177.4 (Stock TUI & app-server)
Evidence: docs/clients/codex.md, docs/capabilities.md, experiments/codex/

Observed gaps:
1. Neither the TUI nor `app-server` exposes whether unsent draft text is present in the operator's composer.
2. `turn/start` is not atomic with idle checking and can steer an active turn if the operator submits concurrently.
3. `thread/queue/add` is experimental and duplicates messages with identical `clientUserMessageId`, while `--no-daemon` `codex queue --resume` prints a warning, parks the message in SQLite, exits 0, and auto-drains on later reopen.

Requested capability:
- Expose read-only composer draft state on the active TUI session status.
- Add an atomic `requireIdle: true` guard (and client idempotency key deduplication) to `turn/start` / `thread/queue/add` that fails cleanly instead of steering an active turn.
- Make `queue --resume` fail closed when no live daemon is attached instead of silently parking messages for later reopen.

Once available:
Agent Wake can ship a native Codex CLI adapter passing `test/conformance/contract.ts` with full draft and concurrency safety.
```

### Issue 3: Antigravity CLI (`agy`) — Native Idle Wake Hook, Draft Detection, and Writer Lock

```markdown
Title: Antigravity CLI (agy): expose native idle-wake hook, composer draft state, and enforced session lock

Client & version: agy 1.5.32 (Linux x64)
Evidence: docs/clients/agy.md, docs/capabilities.md, experiments/agy/

Observed gaps:
1. Stock unarmed interactive TUIs cannot be woken externally (`GetSidecars` HTTP 400, `SendMessage` HTTP 404, MCP push triggers 0 wakes); the only working idle wake (`IsDaemon: true` FIFO/AF_UNIX waiter) must be manually armed per chat and terminates on `/exit`.
2. Hooks and CLI status expose no composer draft state (wakes fire while the user is typing).
3. `presence/<uuid>.lock` is advisory-only and ignored by concurrent `agy -p --conversation <uuid>` writers and open TUIs alike.

Requested capability:
- Provide a first-class session plugin/hook API for attributed idle-only same-chat prompts that survives across turns without manual per-session daemon arming.
- Expose read-only composer draft state to pre-wake guards.
- Enforce mutual exclusion on `presence/<uuid>.lock` across interactive TUI and `-p --conversation` processes.

Once available:
Agent Wake can ship a native `agy` adapter passing `test/conformance/contract.ts` without manual waiter setup.
```

### Issue 4: Antigravity Desktop — Signed-In Verification, Turn Confirmation, and Strict Target Validation

```markdown
Title: Antigravity Desktop: reject missing/archived targets in agentapi send-message and expose turn confirmation + draft state

Client & version: Antigravity Desktop v2.41.1 (Managed Plugin Sidecar)
Evidence: docs/clients/antigravity-desktop.md, docs/capabilities.md, experiments/antigravity-desktop/

Observed gaps:
1. `agentapi send-message <uuid>` exits 0 on enqueue and even on missing, deleted, or archived UUIDs (creating orphan directories or waking archived conversations).
2. No native confirmation signal distinguishes a started/completed LLM turn from bare enqueue acceptance.
3. Composer draft visibility and signed-in live desktop execution (`M1`–`M6`) are unavailable in headless environments and unverified on desktop builds.

Requested capability:
- Fail closed (non-zero exit with typed error) when `send-message` targets a missing, deleted, or archived conversation or a busy/approval-waiting run state.
- Expose read-only composer draft state and a correlated turn-started/turn-completed event stream to managed sidecars.
- Avoid duplicate sidecar spawns during app startup.

Once available:
Agent Wake can validate `M1`–`M6` on a signed-in desktop host and register an Antigravity Desktop conformance runner.
```

### Issue 5: Claude Code CLI & SDK Hosts — Out-of-Terminal Draft Visibility and Provider-Payload Confirmation

```markdown
Title: Claude Code Mods: expose composer draft state on Desktop Code / SDK hosts and optional provider-request observation

Client & version: @anthropic-ai/claude-code 2.1.348
Evidence: docs/clients/claude-code.md, docs/clients/claude-desktop-code.md, packages/claude-code/

Observed gaps:
1. Outside the interactive terminal surface (e.g., Claude Desktop Code tab / SDK hosts), `$.prompt.read()` is documented to return `""`, forcing `packages/claude-code` to restrict same-chat waking strictly to `e.isInteractive && e.surface === "terminal"`.
2. Mod hooks observe `turn.start` and `turn.step` (`host_turn_started`), but cannot observe the final outbound provider request payload (`payload_marker_observed`), and `prompt.context` is withheld by `sec-default@builtin` on Team/Enterprise orgs.

Requested capability:
- Expose accurate live composer draft text via `$.prompt.read()` (or explicit `unsupported` error rather than empty string) on Desktop Code / SDK hosts so adapters can safely evaluate draft guards there.
- Optionally provide a read-only turn-payload observation hook (or opaque turn correlation ID returned directly from `$.prompt.submit`) so Mods can correlate submitted wakes with provider-request dispatch without scanning prompt text.
```
