# Antigravity CLI (`agy`) Capability Investigation

**Issue:** [rwjblue/agent-wake#7](https://github.com/rwjblue/agent-wake/issues/7) (AW-02) · **Epic:** [#2](https://github.com/rwjblue/agent-wake/issues/2) · **Roadmap:** [#1](https://github.com/rwjblue/agent-wake/issues/1)

## Headline Verdict (Split by Mode)

- **Mode 1 — Unarmed stock interactive `agy` TUI (external process):** **Unsupported** in stock `agy` `1.5.32` (and `1.5.31`). No public CLI verb, Unix socket, HTTP/gRPC discovery file, sidecar host, Agent Plugins 1.1.0 hook, or stdio MCP notification path can start a turn in an already-open interactive `agy` session from outside.
- **Mode 2 — Fixed in-session `schedule` timer (interactive `agy` TUI):** **Observed.** Built-in `schedule` wakes the exact saved Session A after a fixed delay via `<SYSTEM_MESSAGE>`, carrying Session A's prior history while leaving Session B untouched. Killed on `/exit`.
- **Mode 3 — Session-armed `IsDaemon: true` async waiter (interactive `agy` TUI):** **Observed (conditional).** An async `run_command` waiter (`IsDaemon: true`) armed inside Session A blocks outside the model with zero model polling; tested separately over both a **POSIX FIFO** and an **`AF_UNIX` Unix domain socket** with a randomized post-idle delay. When an external producer triggers the waiter and it exits, `agy` wakes exact Session A in ~30–45 ms via `<SYSTEM_MESSAGE>`, preserving Session A's prior history, leaving Session B untouched, and keeping `Stop.fullyIdle == true`. **Caveats:** requires explicit in-session arming/re-arming; killed on `/exit` (not auto-rearmed on resume); suppressed after an active-turn `Esc` interruption (`Interrupted · What should Antigravity CLI do instead?`); wakes even while the user has an unsent draft in the prompt box (though the draft is neither leaked nor clobbered).
- **Mode 4 — Closed-session headless CLI (`agy -p --conversation <uuid>`):** **Observed (unsafe without exclusive writer coordination).** Resumes the exact saved SQLite conversation, fails closed (`exit 1`) on unknown IDs, and leaves Session B untouched. **Critical concurrency hazard:** `~/.gemini/antigravity-cli/presence/<uuid>.lock` is **advisory-only** — headless `agy -p` ignores an already-held lock from either an open interactive TUI **or** another concurrent headless `-p` process. Writing via `-p` while an interactive TUI holds Session A silently succeeds without updating the TUI and is **silently overwritten** on the user's next TUI turn. Testing `flock(LOCK_EX | LOCK_NB)` on `presence/<uuid>.lock` only detects an interactive TUI open at that instant; a free TUI lock does **not** protect against a concurrent manual open or another headless `-p` / ACP writer that ignores `presence/<uuid>.lock`.
- **Mode 5 — Client-owned processes (`agy acp` and `agy --input-format stream-json --output-format stream-json`):** **Observed (separate runtime, not existing-CLI wake).** Both support sequential multi-turn prompting and verified post-resume history turns across process restarts, but require the caller to spawn and own the `agy` process rather than attaching to an already-open user TUI.

## Environment, Versions & Primary Sources

- **Host OS:** `Linux 6.12.115+ x86_64` (headless cloud VM; interactive TUI tested via Linux PTY `openpty`).
- **Binary:** Antigravity CLI `agy` `1.5.32` (updated from `1.5.31`; all 8 probe cases re-verified `8/8` on `1.5.32`, ELF 64-bit x86-64).
- **Distribution manifest:** `https://antigravity-cli-auto-updater-974169037036.us-central1.run.app/manifests/linux_amd64.json`
- **Archives verified:**
  - `1.5.32`: `https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.32-6473668667244544/linux-x64/cli_linux_x64.tar.gz` (manifest tarball SHA-512 `f6ad9a71eaedf44327e9923336b37f5d2a69d155ef885292c76de655cd70d0c4c29c9e0f5592bb7f6895125545`; extracted binary SHA-512 `9f2c0e222425df481c59ecbe309a4246842ff4d9fdc02be34f054337162abd982373dcaf6ff09acaa8f0ccb665724ca76a1e383b5c8c7ee9f3886096c2895793`).
  - `1.5.31` (initial discovery): `https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.31-6688508300099584/linux-x64/cli_linux_x64.tar.gz` (binary SHA-512 `b9ac5518d117a83a2e785a9d8e82f923a3b90fc2babf412fce90d374d82627a1b40e3b54896420e70b2cb2ecbdd92ba83f14b1400ca543d377da1ade3437bb9b`).
- **Primary documentation & bundled references:**
  - Install & BYO Gemini endpoint (`GOOGLE_GEMINI_BASE_URL` / `GEMINI_API_KEY`): <https://antigravity.google/docs/install/>
  - Plugins: <https://antigravity.google/docs/plugins/>
  - Hooks: <https://antigravity.google/docs/hooks/>
  - Conversation-scoped schedules: <https://antigravity.google/docs/commands/schedule/>
  - Bundled built-in docs extracted to `~/.gemini/antigravity-cli/builtin/`: `skills/agy-customizations/docs/hooks.md`, `skills/agy-customizations/docs/plugins.md`, `skills/conversations/SKILL.md`, `skills/automation/SKILL.md`.
- **Related prior leads (re-verified experimentally below):**
  - [rwjblue/agent-pr-alerts#45](https://github.com/rwjblue/agent-pr-alerts/issues/45) (Antigravity plugin proposal)
  - [rwjblue/agent-pr-alerts#47](https://github.com/rwjblue/agent-pr-alerts/issues/47) (turn-boundary hooks)
- **Repeatable zero-credential probe:** [`experiments/agy/run_probe.py`](../../experiments/agy/run_probe.py) + [`experiments/agy/mock_gemini.py`](../../experiments/agy/mock_gemini.py) (see [`experiments/agy/README.md`](../../experiments/agy/README.md)).

### Test Harness Boundary & Keystroke Disclosure

- **Wake transport (strictly zero keystrokes):** Every wake mechanism (`schedule`, POSIX FIFO waiter, `AF_UNIX` Unix domain socket waiter, `PreInvocation` hook, `--conversation <uuid>`, `stream-json`, `agy acp`) delivers events without sending keystrokes. Six of the eight probe cases (`closed_resume`, `hooks_and_plugins`, `passive_statusline`, `sidecar_and_mcp_negative`, `idle_wake_timer_and_external`, `confirmation_and_owned_protocols`) report `uses_pty_operator_input: false` and send zero PTY input.
- **Simulated-operator fixture control (outside strict zero-keystroke compliance):** Two interactive TUI cases (`draft_approval_cancel_exit` and `concurrency_and_fork`, marked `uses_pty_operator_input: true`) write simulated operator input (`_fixture_send_tui_input`, `Esc`, `Enter`) into the disposable test PTY strictly to simulate human actions (typing an unsent draft, triggering/canceling a permission prompt, submitting a conflicting TUI turn, running `/fork`, and running `/exit`). Because [AW-02](https://github.com/rwjblue/agent-wake/issues/7) states "never send keystrokes," these two automated cases are explicitly separated as simulated-operator fixture control rather than strict zero-keystroke runs; manual operator reproduction steps are provided under [Manual Local Verification](#manual-local-verification-unverified-boundaries).

## Capability Matrix by Mode

Evidence is strictly partitioned by mode. Confirmation observed in headless `stream-json` is **not** attributed to stock interactive TUI, and client-owned ACP / `stream-json` processes are kept in their own section below.

### Mode 1: Unarmed Stock Interactive `agy` TUI (External Process)

| Capability | Surface | Status | Experimental Evidence (`agy` `1.5.32`) | Strongest Safe Fallback |
| --- | --- | --- | --- | --- |
| **Pull** | Plugin skill / stdio MCP tool (`agy mcp add`) / `run_command` | **observed** (`uses_pty_operator_input: false`) | Registered stdio MCP server via `agy mcp add` and executed `run_command` tools cleanly (`sidecar_and_mcp_negative`, `hooks_and_plugins`). | N/A (supported directly). |
| **Passive notice (while idle)** | `settings.json` `statusLine` | **unsupported** (while idle); **observed** on CLI state transitions | In PTY TUI, `statusLine` ran 3 times during a turn and **0 times** over a 2.5 s idle window (`passive_statusline`). Only updates on UI/agent state transitions (throttled ~300 ms). | Render pending counts on next UI transition via `statusLine` + `PreInvocation` `metadata.user_markdown` on next human turn; OS/terminal notifications out-of-band. |
| **Next-turn context** | Native plugin `PreInvocation` hook (`injectSteps.systemMessage`) | **observed** (`uses_pty_operator_input: false`) | `PreInvocation` (`invocationNum == 0`) injected `HOOK_INJECTED_CONTEXT` into exact conversation model requests on both fresh and `--conversation` resumed turns (`hooks_and_plugins`). `Stop` `{"decision":"continue","reason":"..."}` also forces an end-of-turn continuation when guarded by `continuationActive == false`. | Pull via MCP/CLI tool if hooks are disabled by policy. |
| **Same-chat idle wake (external process)** | External CLI / socket / sidecar / MCP notification / Agent Plugins 1.1.0 hook | **unsupported** (`uses_pty_operator_input: false`) | No external IPC/discovery file; hooks lack `ANTIGRAVITY_LS_ADDRESS`/`ANTIGRAVITY_CSRF_TOKEN`; `GetSidecars` returns HTTP 400 (`sidecar manager not initialized`); `ConversationService/SendMessage` returns HTTP 404; stdio MCP `notifications/message` & `notifications/resources/updated` trigger 0 wakes even while `tools/list_changed` refreshes `tools/list` (`sidecar_and_mcp_negative`); Agent Plugins 1.1.0 `UserPromptSubmit` validates/installs but never fires (`hooks_and_plugins`). | Next-turn context via `PreInvocation` while open, or opt-in Mode 3 session-armed waiter. |
| **Host confirmation (stock interactive TUI)** | Native `PreInvocation` / `PostInvocation` / `Stop` hooks | **observed (hook plane only)** | Hooks observe `PreInvocation` injection (pre-request) and `Stop` (turn completion); unlike headless `stream-json`, stock interactive TUI does not emit a machine-readable stdout event stream. Never promote any hook signal to `acked_at`. | Advance `wake.confirm` / suppression only on correlated `PostInvocation` / `Stop` evidence; require explicit consumer `events.ack` for `acked_at`. |

### Mode 2: Fixed In-Session `schedule` Timer (Interactive `agy` TUI)

| Capability | Surface | Status | Experimental Evidence (`agy` `1.5.32`) | Strongest Safe Fallback |
| --- | --- | --- | --- | --- |
| **Same-chat idle wake (fixed delay)** | Built-in `schedule` tool (`/schedule`) | **observed** (`uses_pty_operator_input: false`) | On saved Session A (`--conversation <cid_a>`), `schedule(DurationSeconds=2)` finished Turn 1, sat idle with 0 model calls, then woke exact Session A after ~2.0 s via `<SYSTEM_MESSAGE>`, carrying `SESSION_A_PRIOR_HISTORY` while leaving Session B `.db` untouched (`idle_wake_timer_and_external`). Fixed delay only; killed on `/exit`. | Mode 3 session-armed waiter for unpredictable external events. |

### Mode 3: Session-Armed `IsDaemon: true` Async Waiter (Interactive `agy` TUI)

| Capability | Surface | Status | Experimental Evidence (`agy` `1.5.32`) | Strongest Safe Fallback |
| --- | --- | --- | --- | --- |
| **Same-chat idle wake (POSIX FIFO)** | Async `run_command` (`WaitMsBeforeAsync: 300`, `IsDaemon: true` / `false`) reading a POSIX FIFO | **observed (conditional)** (`uses_pty_operator_input: false`) | On saved Session A (`--conversation <cid_a>`), after a randomized post-idle delay (0.97 s for `IsDaemon: true`; 1.19 s for `IsDaemon: false`) with 0 idle model requests, writing to the FIFO woke exact Session A in ~30–34 ms via `<SYSTEM_MESSAGE>`, carrying `SESSION_A_PRIOR_HISTORY` with Session B untouched (`idle_wake_timer_and_external`). `IsDaemon: true` preserves `Stop.fullyIdle == true` and does not block headless `-p`. | `PreInvocation` next-turn context (no background process). |
| **Same-chat idle wake (`AF_UNIX` Unix domain socket)** | Async `run_command` (`WaitMsBeforeAsync: 300`, `IsDaemon: true`) accepting on an `AF_UNIX` socket | **observed (conditional)** (`uses_pty_operator_input: false`) | On saved Session A (`--conversation <cid_a>`), after a randomized post-idle delay (0.89 s) with 0 idle model requests, connecting and sending a payload on `wake.sock` woke exact Session A in ~45 ms via `<SYSTEM_MESSAGE>`, carrying `SESSION_A_PRIOR_HISTORY` with Session B untouched (`idle_wake_timer_and_external`). | POSIX FIFO waiter or `PreInvocation` next-turn context. |
| **Draft, approval, Stop, idle `Esc`, and `/exit` (`IsDaemon: true`)** | Interactive PTY TUI with `IsDaemon: true` FIFO waiter | **observed (simulated-operator PTY fixture)** (`uses_pty_operator_input: true`) | Unsent draft survives wake without leaking and submits cleanly on Enter; pending tool approval is not interrupted (`daemon_fifo_interrupted_approval: false`); active-turn `Esc` interruption suppresses a subsequent FIFO wake even though the daemon PID stays alive (`active_stop_suppressed_subsequent_fifo_wake: true`); idle `Esc` leaves daemon PID alive; `/exit` terminates daemon PID cleanly (`draft_approval_cancel_exit`). | Confirm operator scenarios manually in a real terminal (see Manual Local Verification). Because draft presence is invisible to the adapter, keep idle wake opt-in per profile/mode. |

### Mode 4: Closed-Session Headless CLI (`agy -p --conversation <uuid>`)

| Capability | Surface | Status | Experimental Evidence (`agy` `1.5.32`) | Strongest Safe Fallback |
| --- | --- | --- | --- | --- |
| **Exact closed-session resume** | `agy -p ... --conversation <uuid>` | **observed** (`uses_pty_operator_input: false`) | Unknown UUID fails closed (`exit 1`, `conversation "<id>" not found`). Existing Session A resumes with identical `conversation_id`, carries `SESSION_A_ORIGIN`, injects server-restart notice, and leaves Session B `.db` untouched (`closed_resume`). | Interactive `agy --conversation <uuid>` if headless permissions are too restrictive. |
| **Writer exclusion / lock safety** | `~/.gemini/antigravity-cli/presence/<uuid>.lock` (`flock`) | **unsupported (advisory-only; unsafe under concurrent writers)** (`uses_pty_operator_input: true` for TUI part) | Interactive TUI holds exclusive `flock`, and headless `-p` acquires `flock` while running, **yet headless `-p` ignores an already-held lock** from either an open interactive TUI (causing silent overwrite/loss on the next TUI turn) or another concurrent headless `-p` process (`concurrency_and_fork`). A free TUI lock at preflight does **not** protect against a concurrent manual open or another headless/ACP writer. | Refuse closed-session resume whenever `presence/<uuid>.lock` is held **and** keep unmanaged closed-session resume disabled by default unless a single external writer lease owns all headless/ACP launches for that store. |
| **Host confirmation (accepted vs model request started)** | Headless `--output-format stream-json` + exit codes | **observed (headless `stream-json` only)** (`uses_pty_operator_input: false`) | `PreInvocation` `terminationBehavior: "terminate"` emits `step_update user_input DONE` with **0 model requests** and exit `3`; HTTP 500 emits `AGY_ERROR` (`code_kind: "http"`) and exit `3` after **1 model request** (`confirmation_and_owned_protocols`). | Treat `user_input DONE` as *accepted only*; advance `wake.confirm` / suppression only on `step_update agent_response` / `result.status == "SUCCESS"` with `usage.total_tokens > 0` (or correlated `PostInvocation`). **Never** set `acked_at` from host confirmation. |

### Mode 5: Client-Owned Processes & Unverified Boundaries (Reported Separately)

These interfaces are **not** evidence of waking an existing stock interactive `agy` CLI session because the caller spawns and owns the `agy` server process:

| Mode / Surface | Status | Experimental Evidence (`agy` `1.5.32`) | Notes & Constraints |
| --- | --- | --- | --- |
| **Owned `agy acp --disable-telemetry`** | **observed** (`uses_pty_operator_input: false`) | Verified `initialize` (`protocolVersion: 1`), `authenticate("gemini-api-key")`, `session/new`, `session/prompt` (`ACP_TURN_1_ORIGIN`), `session/fork` (new UUID), `session/close`, `session/resume` + **post-resume `session/prompt`** (`ACP_TURN_2_POST_RESUME` carrying `ACP_TURN_1_ORIGIN`), and **fresh-process `agy acp` `session/resume` + `session/prompt`** (`ACP_TURN_3_FRESH_PROC` carrying both prior turns) (`confirmation_and_owned_protocols`). | Owns its own ACP process; cannot attach to an open user TUI and shares the same split-brain hazard if an interactive TUI holds `presence/<uuid>.lock`. |
| **Owned `agy --input-format stream-json --output-format stream-json`** | **observed** (`uses_pty_operator_input: false`) | Verified sequential interactive stdin/stdout streaming: `STREAM_TURN_1` -> `result` -> `STREAM_TURN_2` -> `result` under one `conversation_id`, followed by a **fresh `--conversation <cid>` `stream-json` process** executing `STREAM_TURN_3_POST_RESUME` carrying both prior turns (`confirmation_and_owned_protocols`). | Owns its own headless process; does not prove waking an existing user TUI. |
| **Remote Control (`agy --remote-control`)** | **unknown** (documented only) | CLI exposes `remote-control (start\|status\|stop)` and `--remote-control`, requiring Google OAuth and remote relay unavailable without credentials. | See Manual Local Verification. |
| **OS Sandbox (`--mode auto` / `--sandbox`)** | **unknown** | Mock tests ran under `request-review` with scoped `permissions.allow`; sandbox filesystem/FIFO/socket restrictions under `--mode auto` were not exercised. | See Manual Local Verification. |

## Detailed Technical Findings

### 1. Session Identity Across Resume, Subagents, and `/fork`

- **Storage layout:** Each conversation is persisted as an individual SQLite database at `~/.gemini/antigravity-cli/conversations/<uuid>.db`, indexed by `~/.gemini/antigravity-cli/conversation_summaries.db`. Hook payloads expose `conversationId`, `rootConversationId`, `cwd`, `workspacePaths`, and `transcriptPath` (`~/.gemini/antigravity-cli/brain/<uuid>/.system_generated/logs/transcript_full.jsonl`).
- **Resume (`--conversation <uuid>`):** Preserves the exact UUID. Unknown UUIDs fail closed with exit code `1` and never silently create a new conversation.
- **Fork (`/fork` and ACP `session/fork`):** Creates a **brand-new top-level peer UUID** copying prior steps. In `conversation_summaries.db`, the forked row has `parent_conversation_id = ''` and `nesting_depth = 0` (`concurrency_and_fork`). Turns sent after `/fork` never modify the original conversation's `.db` (`parent_conversation_id` / `rootConversationId` are reserved for subagents, not `/fork`).
- **Adapter implication:** An Agent Wake target binding keyed on `conversation_id` survives exit and exact-ID resume, and **automatically detaches** when a user runs `/fork` (the fork gets a new UUID that will not silently inherit the parent's target binding unless explicitly re-registered).

### 2. Concurrency, Advisory Presence Locks & Split-Brain Data Loss

- When an interactive `agy` TUI opens `<uuid>`, it creates and holds an exclusive POSIX `flock(LOCK_EX)` on `~/.gemini/antigravity-cli/presence/<uuid>.lock` (`concurrency_and_fork`).
- A second interactive `agy --conversation <uuid>` checks the lock and renders an explicit warning (`⚠ Conversation already open ... Use /fork to continue here separately.`).
- **Critical bug / failure mode (TUI vs headless):** Headless `agy -p ... --conversation <uuid>` **ignores** an already-held `presence/<uuid>.lock`. In `concurrency_and_fork`:
  1. Interactive Process 1 held Session A open (`flock` verified held).
  2. Headless Process 2 ran `agy -p "P2_CONCURRENT_HEADLESS" --conversation <A>`, exited `0`, and wrote to `<A>.db`.
  3. Process 1 received **no** live UI reload (`p1_live_updated: false`).
  4. Process 1 then submitted `"P1_INTERACTIVE_OVERWRITE"` from its stale in-memory state.
  5. Reopening `<A>` after Process 1 exited showed `SESSION_A_CONC` and `P1_INTERACTIVE_OVERWRITE` — **`P2_CONCURRENT_HEADLESS` was silently clobbered and permanently lost**.
- **Advisory lock limit (headless vs headless & TOCTOU):** In `concurrency_and_fork` Part B, headless writer `W1` acquired `flock(LOCK_EX)` on `presence/<cid_c>.lock` while running a 2.0 s tool call (`headless_w1_holds_advisory_flock: true`), **yet headless writer `W2` ignored `W1`'s lock and ran concurrently to exit `0` before `W1` finished** (`headless_w2_ran_concurrently_ignoring_lock: true`). Therefore:
  - Checking `flock(LOCK_EX | LOCK_NB)` on `presence/<uuid>.lock` prevents colliding with an interactive TUI already open at the instant of preflight.
  - **However, a free TUI lock is NOT exclusive writer ownership:** it does not protect against a manual TUI opening after preflight or against another headless `-p` or ACP writer that ignores `presence/<uuid>.lock`. Unmanaged closed-session resume must remain disabled by default unless an external single-writer lease serializes all automated writers and the user explicitly accepts the residual manual-open race.

### 3. Lifecycle Transitions, Edge Cases & `IsDaemon: true` Behavior

- **`SessionStart` does NOT fire on resume:** Native `SessionStart` fired once (`1`) on new conversation creation and **zero (`0`)** times when resuming with `--conversation <uuid>` (`hooks_and_plugins`). Any adapter relying on `SessionStart` to re-register state after restart will miss resumed sessions; use `PreInvocation` (`invocationNum == 0`) instead.
- **`IsDaemon: true` vs `IsDaemon: false` on async `run_command` waiters:**
  - With `IsDaemon: false`, Turn 1 ends with `Stop(fullyIdle: false)` and headless `agy -p` blocks until the command exits (3.06 s for a 2.5 s sleep).
  - With `IsDaemon: true`, Turn 1 ends with `Stop(fullyIdle: true)` and headless `agy -p` returns immediately (1.01 s), **yet in an interactive TUI, when the daemon exits on an external POSIX FIFO or `AF_UNIX` socket event, `agy` still automatically wakes the exact conversation** (~34–45 ms latency) with a `priority=MESSAGE_PRIORITY_HIGH` `<SYSTEM_MESSAGE>` (`idle_wake_timer_and_external`).
- **Unsent draft text during `IsDaemon: true` wake (`draft_approval_cancel_exit`):** When the user has typed unsent text in the TUI prompt box and the daemon FIFO waiter fires, `agy` wakes immediately **without** leaking the draft into the model request, and the user's draft survives intact in the input buffer and submits cleanly on Enter. Trade-off: the adapter cannot detect unsent BubbleTea input buffer text, so a wake turn still renders above the prompt while the user is composing; keep automatic idle wake opt-in per profile and mode.
- **Pending interactive tool approval with `IsDaemon: true` FIFO waiter (`draft_approval_cancel_exit`):** When an unapproved command shows `Requesting permission for: ...`, triggering the `IsDaemon: true` FIFO waiter does **not** interrupt or dismiss the approval prompt (`daemon_fifo_interrupted_approval: false`), and pressing `Esc` cancels without spuriously firing the wake.
- **Active-turn `Esc` interruption (`Stop` -> FIFO) on `IsDaemon: true` (`draft_approval_cancel_exit`):** Pressing `Esc` during an active turn displays `Interrupted · What should Antigravity CLI do instead?`. The `IsDaemon: true` waiter PID stays alive (`daemon_waiter_alive_after_active_stop: true`), **but when the FIFO subsequently fires, `agy` suppresses the automatic wake (`active_stop_suppressed_subsequent_fifo_wake: true`, 0 model requests)**. Critical adapter implication: waiter exit alone is **not** proof that a model turn started — the waiter consumed its one-shot trigger while `agy` was in an interrupted state, so the adapter must **never** advance `wake.confirm` or `acked_at` on waiter exit!
- **Idle `Esc` and `/exit` cleanup on `IsDaemon: true` (`draft_approval_cancel_exit`):** Pressing `Esc` while idle leaves the `IsDaemon: true` waiter PID alive (`daemon_waiter_alive_after_idle_esc: true`). Exiting via `/exit` terminates the `IsDaemon: true` child PID cleanly (`daemon_waiter_alive_after_exit: false`). On the next `--conversation <uuid>` resume after restart, `agy` injects `<SYSTEM_MESSAGE>[Notice] All your subagents and background tasks have been stopped due to server restart.` (`closed_resume`).
- **Internal `agentapi` / `ANTIGRAVITY_LS_ADDRESS` boundary:** Subprocesses spawned by `run_command` receive `ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN` (scoped to `principal="run_command"`), and `~/.gemini/antigravity-cli/bin/agentapi` on `PATH`. Native hooks do **not** receive those variables (`hook_has_ls_env: false`). Exfiltrating ephemeral LS credentials from inside `run_command` to call undocumented private RPCs (`LanguageServerService/SendUserCascadeMessage`) bypasses hook/permission boundaries and is excluded.

### 4. Reconciling Prior Leads & Documented Negative Results

Comparing against [agent-pr-alerts#45](https://github.com/rwjblue/agent-pr-alerts/issues/45) and [#47](https://github.com/rwjblue/agent-pr-alerts/issues/47):

1. **Sidecars are disabled in stock `agy`:** `SidecarManager` is never initialized in stock CLI (`GetSidecars` -> HTTP 400 `sidecar manager not initialized`).
2. **`PostToolUse` DOES include `result` in `1.5.31`/`1.5.32`:** `PostToolUse` stdin JSON carries the full `"result"` string (`hooks_and_plugins`).
3. **`SessionStart` is creation-only:** Contrary to `#47`, `SessionStart` never runs on `--conversation` resume.
4. **Agent Plugins 1.1.0 hooks are inert in stock `agy`:** `.antigravity-plugin/plugin.json` (`specVersion: "1.1.0"`) with `hooks/hooks.json` (`UserPromptSubmit`) passes `agy plugin validate` and `agy plugin install`, but executes **0 times** at runtime. Native Antigravity `plugin.json` + root `hooks.json` must be used today.
5. **Stdio MCP server notifications never wake idle chats:** `notifications/message` and `notifications/resources/updated` produce 0 model wakes even while the server pipe actively processes `notifications/tools/list_changed`.
6. **`ConversationService/SendMessage` does not exist:** `GetConversation` returns HTTP 200 inside `run_command`, while `SendMessage` returns HTTP 404.
7. **`statusLine` quirk:** Runs only on state transitions (never while idle) and emits `transcript_path` under `~/.gemini/antigravity/brain/...` rather than `~/.gemini/antigravity-cli/brain/...`.

## Responsibility Split: Agent Wake Core vs `agy` Adapter

**Strict ACK separation (B18):** Host confirmation signals (`PreInvocation` injection, `PostInvocation`, `Stop`, headless `stream-json` `step_update` / `result`) advance **`wake.confirm` / duplicate-wake suppression only** and **NEVER set `acked_at`**. Only an explicit consumer/agent ACK call (`events.ack`) sets `acked_at`. If a turn succeeds and the agent/process crashes before an explicit ACK, the delivery stays **unread** (`acked_at` unset) while `wake.confirm` suppression prevents automatic replay.

| Layer | Owns | Must NOT Own |
| --- | --- | --- |
| **Generic Agent Wake service** | Durable event store, per-target (`(harness, session_id)`) queues, idempotency & dedup keys, delivery leases, explicit `events.ack` (`acked_at`), separate `wake.confirm` / duplicate-wake suppression tracking, blocking `wait` endpoint (FIFO or `AF_UNIX` socket) for opt-in armed waiters, policy for open-vs-closed delivery. | Any `agy` file paths, SQLite schemas, `presence/*.lock` checks, `PreInvocation` JSON format, or `agy` CLI flags. |
| **`agy` adapter (native plugin + optional CLI launcher)** | Native plugin (`plugin.json`, `hooks.json`, skill): registers `(agy, conversationId)` on `PreInvocation(invocationNum==0)`; injects pending next-turn context via `injectSteps.systemMessage` (`metadata.user_markdown`) and records `accepted`; advances **`wake.confirm` / suppression only** (never `acked_at`) on correlated `PostInvocation` / `Stop` evidence; exposes an opt-in skill/command to arm an `IsDaemon: true` `run_command` waiter (FIFO or `AF_UNIX` socket) — never confirming or acking on waiter exit alone. Optional closed-session launcher (disabled by default): checks `flock(LOCK_EX \| LOCK_NB)` on `~/.gemini/antigravity-cli/presence/<id>.lock` plus an external single-writer lock, invokes `agy -p <wake-prompt> --conversation <id> --output-format stream-json` without bypassing permissions or guessing `--continue`, and advances **`wake.confirm` / suppression only** (never `acked_at`) on `step_update agent_response` / `result.status == "SUCCESS"` with `usage.total_tokens > 0`. | Event ingestion (GitHub PRs, CI, timers), cross-harness queueing, or setting `acked_at` from host hooks/results. |

## Sanitized Probe Trace & Teardown

Running `python3 experiments/agy/run_probe.py --agy /path/to/agy` on `agy` `1.5.32` (Linux `6.12.115+ x86_64`) passes `8/8` cases (`exit 0`, zero credentials or transcripts):

```json
{
  "agy_version": "1.5.32",
  "cases": {
    "closed_resume": {
      "passed": true,
      "mode": "closed_headless_cli",
      "uses_pty_operator_input": false,
      "unknown_id_rc": 1,
      "resumed_same_id": true,
      "session_b_untouched": true,
      "server_restart_notice_injected": true
    },
    "hooks_and_plugins": {
      "passed": true,
      "mode": "native_plugin_hooks",
      "uses_pty_operator_input": false,
      "session_start_on_new": 1,
      "session_start_on_resume": 0,
      "pre_invocation_injected": true,
      "post_tool_use_has_result": true,
      "stop_continuation_fired": true,
      "hook_has_ls_env": false,
      "agent_plugins_1_1_hook_fired": false
    },
    "passive_statusline": {
      "passed": true,
      "mode": "unarmed_stock_tui",
      "uses_pty_operator_input": false,
      "calls_during_turn": 3,
      "calls_during_idle_2_5s": 0
    },
    "sidecar_and_mcp_negative": {
      "passed": true,
      "mode": "unarmed_stock_tui",
      "uses_pty_operator_input": false,
      "get_sidecars_status": 400,
      "send_message_status": 404,
      "get_conversation_status": 200,
      "mcp_pipe_processed_list_changed": true,
      "mcp_idle_wake_reqs": 0
    },
    "idle_wake_timer_and_external": {
      "passed": true,
      "modes": ["fixed_in_session_schedule", "session_armed_fifo_waiter", "session_armed_unix_socket_waiter"],
      "uses_pty_operator_input": false,
      "timer_woke_with_session_a_history": true,
      "external_fifo": {
        "nondaemon": { "woke": true, "preserves_session_a_history": true, "isolated_from_session_b": true, "idle_delay_s": 1.19, "reqs_while_idle": 0, "initial_stop_fully_idle": false, "latency_ms": 29.7 },
        "daemon": { "woke": true, "preserves_session_a_history": true, "isolated_from_session_b": true, "idle_delay_s": 0.97, "reqs_while_idle": 0, "initial_stop_fully_idle": true, "latency_ms": 33.6 }
      },
      "external_unix_socket_daemon": { "woke": true, "preserves_session_a_history": true, "isolated_from_session_b": true, "idle_delay_s": 0.89, "reqs_while_idle": 0, "latency_ms": 44.6 },
      "headless_print_seconds": { "daemon": 1.01, "nondaemon": 3.06 },
      "session_b_untouched": true
    },
    "draft_approval_cancel_exit": {
      "passed": true,
      "mode": "session_armed_fifo_waiter_is_daemon_true",
      "uses_pty_operator_input": true,
      "draft_wake_fired": true,
      "draft_not_leaked": true,
      "draft_survived_enter": true,
      "approval_prompt_visible": true,
      "daemon_fifo_interrupted_approval": false,
      "active_stop_suppressed_subsequent_fifo_wake": true,
      "daemon_waiter_alive_after_active_stop": true,
      "daemon_waiter_alive_after_idle_esc": true,
      "daemon_waiter_alive_after_exit": false
    },
    "concurrency_and_fork": {
      "passed": true,
      "modes": ["unarmed_stock_tui", "closed_headless_cli"],
      "uses_pty_operator_input": true,
      "p1_holds_presence_flock": true,
      "second_tui_warned": true,
      "concurrent_headless_rc": 0,
      "p1_live_updated": false,
      "p2_turn_clobbered_by_p1": true,
      "headless_w1_holds_advisory_flock": true,
      "headless_w2_ran_concurrently_ignoring_lock": true,
      "fork_created_peer_uuid": true,
      "fork_isolated_from_origin": true
    },
    "confirmation_and_owned_protocols": {
      "passed": true,
      "modes": ["closed_headless_stream_json", "owned_stream_json", "owned_acp"],
      "uses_pty_operator_input": false,
      "blocked_hook_rc": 3,
      "blocked_hook_user_input_done": true,
      "blocked_hook_model_reqs": 0,
      "http500_rc": 3,
      "http500_model_reqs": 1,
      "stream_json_sequential_and_post_resume_history_ok": true,
      "acp_protocol_version": 1,
      "acp_post_resume_history_ok": true
    }
  }
}
```

**Teardown:** `run_probe.py` deletes every temporary `HOME`/workspace directory and terminates `mock_gemini.py` automatically on exit. Remove any disposable `agy` binary directory with `rm -rf "$AGY_DIR"`.

## Manual Local Verification (Unverified Boundaries)

The following checks should be run manually by a human operator (zero simulated PTY keystrokes, and covering live Google-account / OS-sandbox boundaries):

1. **Zero-keystroke operator confirmation of `draft_approval_cancel_exit` and `concurrency_and_fork`:** In a real terminal with a disposable `HOME`, open `agy --conversation <A>`, arm an `IsDaemon: true` FIFO/`AF_UNIX` waiter, manually type a draft (without pressing Enter) while triggering the external event from another terminal, manually trigger a permission prompt while triggering the FIFO, press `Esc` during an active turn and trigger the FIFO, and run `/fork` and `/exit` by hand.
2. **Google OAuth / Antigravity platform mode (`modelProvider: "antigravity"`):** Run `agy login` in a disposable `HOME` (with approved spend), install the native probe plugin, and confirm `PreInvocation` `injectSteps.systemMessage` and `IsDaemon: true` FIFO/`AF_UNIX` wake behave identically under the default OAuth provider.
3. **OS sandbox (`agy --mode auto`):** In a disposable workspace, arm an `IsDaemon: true` waiter connecting to a POSIX FIFO and an `AF_UNIX` socket under `XDG_RUNTIME_DIR` and verify whether `agy`'s OS sandbox blocks external FIFO/socket reads or requires explicit allowlist config.
4. **Terminal rendering of `metadata.user_markdown`:** Visually verify in a real terminal emulator how `PreInvocation`'s `metadata.user_markdown` notice renders above the assistant turn (including when an async waiter fires while typing a draft).
5. **Remote Control (`agy --remote-control`):** With a signed-in Google account, verify whether `agy remote-control` exposes any local control surface or strictly proxies through Google's remote tunnel.

## Paste-Ready Implementation Issue (Strongest Supported `agy` Adapter)

```markdown
Title: Implement Antigravity CLI (`agy`) adapter for Agent Wake

### Summary
Build the `agy` harness adapter on top of the Agent Wake core service using the
capabilities experimentally verified in `docs/clients/agy.md` (stock `agy` 1.5.32).

### Supported Delivery Modes (Priority Order)
1. **Next-turn context (default, always-on, zero background process):** Native
   `PreInvocation` hook (`invocationNum == 0`) leases pending events for
   `conversationId`, injects them via `injectSteps.systemMessage` (with concise
   `metadata.user_markdown`), and records `accepted`. A correlated `PostInvocation`
   (or `Stop`) hook advances `wake.confirm` / duplicate-wake suppression **only** —
   never set `acked_at` from any hook or provider result. Only an explicit agent/user
   `events.ack` call sets `acked_at`. Do **not** rely on `SessionStart` (does not fire
   on `--conversation` resume) or Agent Plugins 1.1.0 hooks (inert in stock `agy`).
2. **Opt-in same-chat idle wake (session-armed `IsDaemon: true` waiter):** Ship a
   native Antigravity plugin skill/command that arms an `IsDaemon: true` `run_command`
   running `agent-wake wait --harness agy --session "$ANTIGRAVITY_CONVERSATION_ID" --once`
   (backed by POSIX FIFO or `AF_UNIX` socket). When an event arrives, the waiter prints
   a bounded wake envelope and exits, triggering an automatic `<SYSTEM_MESSAGE>` turn
   in that exact conversation without polluting `Stop.fullyIdle` or blocking headless
   `-p`. Keep opt-in per profile and mode (unsent drafts are preserved, not leaked, but
   draft presence is invisible to the adapter). Never advance `wake.confirm` or
   `acked_at` on waiter exit alone — after an active-turn `Esc` interruption, `agy`
   suppresses the wake even when the waiter exits cleanly.
3. **Closed-session resume (disabled by default; opt-in only with writer serialization):**
   Attempt non-blocking `flock(LOCK_EX | LOCK_NB)` on
   `~/.gemini/antigravity-cli/presence/<conversation_id>.lock` **and** acquire an
   external Agent Wake single-writer lock for that conversation store.
   - If locked (`EWOULDBLOCK`): refuse `-p` resume (prevents silent split-brain clobber
     against an open interactive TUI) and leave events queued for `PreInvocation`
     next-turn delivery.
   - Note that a free `presence/<id>.lock` does **not** protect against concurrent
     headless `-p` / ACP writers or a manual TUI open after preflight (the lock is
     advisory-only in `agy`).
   - When authorized and unlocked: run
     `agy -p <prompt> --conversation <conversation_id> --output-format stream-json`
     preserving the user's configured permissions (never pass `--continue` or bypass
     permissions). Treat `step_update user_input DONE` as accepted only; advance
     `wake.confirm` / duplicate-wake suppression **only** after
     `step_update agent_response` / `result.status == "SUCCESS"` with
     `usage.total_tokens > 0`. **Never** set `acked_at` from `stream-json` step or
     result output.

### Acceptance Criteria
- Native plugin passes `agy plugin validate --strict --json` with zero errors/warnings.
- Resuming Session A preserves prior history and leaves Session B untouched; unknown
  IDs fail closed without creating a new conversation.
- Closed-session `-p` resume is blocked whenever `presence/<id>.lock` is held by an
  open interactive `agy` TUI, and remains disabled by default when writer exclusion
  cannot be guaranteed.
- Successful turn + crash before explicit `events.ack`: delivery remains unread
  (`acked_at` unset) while `wake.confirm` suppression prevents automatic replay.
- Forking via `/fork` produces a new `conversationId` that does not steal or receive
  events bound to the parent conversation ID.
- Automated tests run against `experiments/agy/mock_gemini.py` with zero credentials.
```

## Paste-Ready Upstream Feature Request (Antigravity CLI)

```markdown
Title: Support safe external turn injection and enforce presence lock in `agy -p --conversation`

### Context
External event orchestrators (e.g. CI/PR alert daemons, local task runners) want to wake
an exact idle `agy` CLI conversation when an external event arrives without sending
synthetic keystrokes, editing SQLite history, or polling via repeated model turns.

### Observed Gaps in `agy` 1.5.32
1. **No external wake surface for an open interactive conversation:** Sidecars are
   uninitialized in CLI (`GetSidecars` returns HTTP 400 `sidecar manager not initialized`),
   stdio MCP `notifications/*` do not trigger turns, and `agy` has no authenticated local
   IPC/CLI subcommand to enqueue a system/user message into an already-open conversation.
2. **Headless `-p --conversation <id>` ignores `presence/<id>.lock`:** Running
   `agy -p ... --conversation <id>` while an interactive TUI holds that conversation exits
   `0`, does not update the open TUI, and is silently overwritten on disk the next time
   the interactive TUI sends a message. Two concurrent headless `-p` processes also
   ignore each other's advisory `presence/<id>.lock`.
3. **`SessionStart` hook does not fire on `--conversation` resume:** Plugins cannot
   initialize or re-attach per-session resources on resumed conversations without hooking
   every `PreInvocation`.

### Requested Capabilities
1. Enforce `presence/<id>.lock` in `agy -p --conversation <id>` (and ACP
   `session/resume`) — fail closed with a distinct exit code when another instance holds
   the conversation, or safely proxy the message into the owning instance.
2. Add a first-class, permission-checked external delivery mechanism — e.g.
   `agy conversations send <id> --system-message ...` (or enabling plugin sidecars /
   event-driven wake hooks in stock CLI) that queues into an idle open conversation
   without clobbering user drafts or pending approvals, and returns distinct statuses for
   *queued/accepted* vs *turn started*.
3. Fire `SessionStart` (with a `resumed: true` flag) when resuming an existing
   conversation, or add a dedicated `SessionResume` hook event.
```
