# Pi Open-Chat Wake & Closed-Session Resume Probes (AW-01)

Minimal, self-contained, zero-credential probes against the real
`@earendil-works/pi-coding-agent` (`1.10.0`) runtime and `pi` CLI.

Every probe uses:
- A disposable temp directory (`--agent-dir`, `--session-dir`, wake state dir)
  automatically removed on test exit (`t.after`).
- A local loopback OpenAI-completions SSE mock server (`127.0.0.1` on an
  ephemeral port) configured via disposable `models.json` — no external API
  keys, no network calls outside loopback, and no token spend.
- A generic synthetic SQLite inbox (`synthetic-inbox.mjs`) with zero GitHub
  dependency.

## Prerequisites

- Node.js `>=22.19.0` (built-in `node:sqlite` and `node:test`)
- `python3` (standard library `pty` module, used to run real interactive `pi`
  TUI processes with `ctx.mode === "tui"` in a pseudo-terminal without sending
  keystrokes)

## Install and Run

```bash
cd experiments/pi
npm ci
npm run probe
```

## What Each Probe Verifies

1. **Live interactive Pi TUI (`ctx.mode === "tui"`) in PTY + simultaneous SDK
   sessions A and B**: publishes a synthetic event with a unique marker for A;
   verifies A wakes without keystrokes (`before_agent_start` with
   `messageType: "custom"`, transient `context` reference,
   `before_provider_request` confirmation, `after_provider_response` HTTP 200,
   durable `.cursor` checkpoint) while session B in the same `--session-dir`
   remains byte-for-byte untouched.
2. **Safety gates & `requiresReopen` fence through `/reload`**: editor draft
   (`getEditorText().length > 0`), pending UI approval dialog (`ctx.ui.confirm`
   emitting `ui_prompt_start` / `ui_prompt_end`), cancellation/abort
   (`agent_settled { aborted: true }`), reopen/reconnect (backlog shown
   passively without auto-wake; fresh event wakes), and runtime consumer switch
   setting `requiresReopen: true` — verifying both wakes and registered tools
   stay fenced across real `session.reload()` and subsequent user prompts until
   the chat is closed and reopened with a fresh `SessionManager`.
3. **Two views of one saved session, fork isolation, & `/tree` branch
   exception**: SQLite `BEGIN EXCLUSIVE` lease prevents double-wake across two
   views and fails over when one view is busy; `SessionManager.forkFrom` and
   `pi --fork <id>` create a new session ID and `parentSession` header while
   copying parent `custom` entries and `custom_message` wake notices (which the
   adapter must scope and filter); `SessionManager.branch()` (`/tree`) moves
   `leafId` in-place while preserving `sessionId` and `sessionFile`.
4. **User typing during claim & earlier-extension async `input` race**: draft
   typed mid-claim aborts wake before dispatch; reproduces the exact Pi race
   where an earlier extension's async `input` handler leaves `isIdle() === true`
   and causes Pi to reject the human prompt if a wake starts in that window.
5. **Multi-extension wake coordination (`Symbol.for("pi.idle-wake.v1")`)**:
   downgrades to `{ triggerTurn: false }` while another extension holds a
   fresh reservation, and upgrades to `{ triggerTurn: true }` after the 10 s
   window expires without a run starting.
6. **Context transform drop & later `before_provider_request` rewrite**:
   (6a) distinguishes *message accepted* (`pi.sendMessage` succeeds, JSONL
   updated, provider turn runs) from *wake confirmed*
   (`before_provider_request` observes absence of wake reference), records
   `unconfirmed` without advancing `.cursor`, suppresses replay on reopen, and
   still allows a newer cursor to wake; (6b) proves a *later* extension's
   `before_provider_request` handler can strip the notice after an earlier wake
   extension already confirmed `hasRef: true`, leaving the actual HTTP request
   without the marker or wake reference.
7. **Crash (`SIGKILL`) between submission and confirmation**: spawns a real
   child process that writes `starting`, calls `pi.sendMessage`, and dies via
   `SIGKILL` inside `before_agent_start`; verifies OS releases the SQLite
   `EXCLUSIVE` lock, `.pending` remains `starting`, `.cursor` does not advance,
   and a reopened session fails closed rather than replaying.
8. **Pull (registered extension tools), passive notice, and next-turn context**:
   verifies real model tool calls to registered `wake_inbox` (does not
   implicitly ACK) and `wake_ack` (explicitly marks read), `triggerTurn: false`,
   `deliverAs: "nextTurn"` (including loss on exit before the next user turn),
   and `before_agent_start` `{ message }` injection. Slash commands, CLI via
   `bash`, and MCP are not exercised here.
9. **Closed-session resume, second-writer hazard outside tmux, & live-session
   lock edge cases**: verifies `pi --session <exact-id>` preserves exact
   session ID and history while leaving session B untouched; documents
   cross-cwd `--session <id>` EOF silent exit-0 abort vs `--session <abs-path>`
   and `--session-id <missing>` creating a new session; verifies via
   `/proc/<pid>/fd` that idle Pi holds no open fd on `.jsonl` and reproduces a
   concurrent second writer causing a silent in-file tree fork (identical stale
   `parentId`); verifies (9f) `unsaved → first save` lazy live-lock
   acquisition, (9g) single-holder `exclusive` lock failing on View 2 (fencing
   wakes) and dropping to free when View 1 exits while View 2 still lives, and
   (9h) multi-view SQLite `DELETE`-mode `SHARED` live lock across two separate
   Pi TUI processes surviving View 1's `SIGKILL` while blocking launcher
   `BEGIN EXCLUSIVE` until View 2 exits (and fencing a late view when the
   launcher holds `BEGIN EXCLUSIVE`).

## Teardown

Each test removes its temporary directory automatically via `t.after`. To clean
up installed packages:

```bash
rm -rf experiments/pi/node_modules
```
