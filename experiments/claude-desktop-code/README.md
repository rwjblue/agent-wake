# AW-20 Claude Desktop Code Tab Probe

Disposable, local-only Claude Code Mod plugin and synthetic event injector for verifying [AW-20](https://github.com/rwjblue/agent-wake/issues/11) against a live **Claude Desktop Code tab (local session)** installation on macOS, Windows, or Linux.

This probe uses synthetic JSON files in a temporary directory (`AGENT_WAKE_PROBE_DIR`, default `/tmp/aw20-desktop-probe`), requires no GitHub credentials or live Agent Wake server, and never modifies existing conversations or transcripts.

## Offline Verification (No Desktop App Required)

Validate the plugin manifest and static Mods loader rules (`observed` on CLI `2.1.348`), then run the **offline callback simulation** suite (`claude-code/testing` mocks):

```bash
claude plugin validate --strict experiments/claude-desktop-code
claude plugin test experiments/claude-desktop-code
```

Note: `claude plugin test` runs an **offline callback simulation** against synthetic in-memory mocks. It verifies the probe’s hook callbacks and state machine (including fail-closed unknown draft handling, pre-submit `$.store` CAS contention across concurrent contexts, unrelated turns before `$.prompt.submit` resolves, and mid-poll session switches), **not** live Desktop pull/ACK, Desktop composer draft safety, cross-process deduplication, or Desktop UI visibility.

### Safety Boundaries (Do Not Copy Probe-Only Behavior Into Production)

- **Do not copy `asUser` (`--as-user`) into a production adapter.** The probe exposes `--as-user` solely to compare how Claude Desktop renders plugin-attributed vs user-attributed messages during manual testing. Copying `asUser` into production forges human authorship, bypasses plugin-origin auditing/filtering, and undermines post-Stop human-input guards.
- **Receipts track `wake.confirm` / suppression only, never inbox `acked_at`.** Hook receipts (`submitted`, `turn_started`, `turn_completed`, `notified`) confirm only wake/turn lifecycle and duplicate suppression; setting inbox `acked_at` belongs strictly to explicit reader/model/operator `events.ack`.
- **Local Code-tab sessions only:** Mods do not load in WSL Code-tab sessions, Desktop does not copy user mod hooks to SSH remotes, and user/local-scope plugins do not load in Cloud sessions.

## Live Local Verification in Claude Desktop (Code Tab)

Because Claude Desktop cannot run in a headless Linux cloud VM, execute the matrix below on a local machine with Claude Desktop installed.

### 1. Prepare a Disposable Workspace and Config

Use a disposable directory so your real Claude Code settings and alerts are untouched:

```bash
export AW20_WORKSPACE="$(mktemp -d -t aw20-workspace-XXXXXX)"
export AGENT_WAKE_PROBE_DIR="$(mktemp -d -t aw20-probe-XXXXXX)"
export CLAUDE_CODE_PLUGIN_DIRS="$(pwd)/experiments/claude-desktop-code"
```

Option A (macOS / Linux launch with disposable env):

```bash
# macOS example — launches Desktop with the probe mod loaded for this run only:
AGENT_WAKE_PROBE_DIR="$AGENT_WAKE_PROBE_DIR" \
CLAUDE_CODE_PLUGIN_DIRS="$CLAUDE_CODE_PLUGIN_DIRS" \
  open -a Claude
```

Option B (settings.json `env` block in a disposable `CLAUDE_CONFIG_DIR` or temporary user setting):

Add `AGENT_WAKE_PROBE_DIR` and `CLAUDE_CODE_PLUGIN_DIRS` to the `env` block of `settings.json`, restart Claude Desktop, and remove both keys during teardown.

Record the exact versions before starting:
- Claude Desktop app version and OS version
- Bundled Claude Code version (run `/status` inside a Code tab session)

### 2. Verification Matrix (Conversations A and B in One Workspace)

1. **Cold / spare load & identity**:
   - Open Claude Desktop → **Code** tab → **Local** environment → select `$AW20_WORKSPACE`.
   - Start **Conversation A**, send one short prompt (e.g. `Reply with "A ready"`), and run `/wake-probe-status`.
   - Start **Conversation B** in the **same** `$AW20_WORKSPACE`, send `Reply with "B ready"`, and run `/wake-probe-status`.
   - Check whether the `aw20-probe | session=...` `AbovePrompt` row renders before and after the first message (checks `anthropics/claude-code#106118` and `#108580`), and whether Conversation B loaded the mod when claimed from a pre-warmed spare (`#110277`).
   - Run:
     ```bash
     node experiments/claude-desktop-code/scripts/send-wake.mjs sessions --dir "$AGENT_WAKE_PROBE_DIR"
     ```
     Confirm two distinct `sessionId` values (`SESSION_A`, `SESSION_B`) and note `startSnapshot.surface`, `startSnapshot.isInteractive`, `surfaces`, `entrypoint`, and `hasMessagingSocket`.

2. **Targeted idle wake while focused on another conversation (A vs B)**:
   - Keep **Conversation B** focused in the Code tab while **Conversation A** is idle.
   - Send a synthetic wake to `SESSION_A`:
     ```bash
     node experiments/claude-desktop-code/scripts/send-wake.mjs send \
       --dir "$AGENT_WAKE_PROBE_DIR" \
       --session "$SESSION_A" \
       --event-id wake-a-bg-1 \
       --text "AW20 probe wake-a-bg-1: reply with PROBE-A1"
     ```
   - Inspect receipts and events:
     ```bash
     node experiments/claude-desktop-code/scripts/send-wake.mjs receipts --dir "$AGENT_WAKE_PROBE_DIR"
     node experiments/claude-desktop-code/scripts/send-wake.mjs events --dir "$AGENT_WAKE_PROBE_DIR" --session "$SESSION_A"
     ```
   - Switch back to **Conversation A** and record:
     - Did Conversation B stay untouched?
     - Did Conversation A run a turn (`turn_started` / `turn_completed`)?
     - **Critical (`anthropics/claude-code#96336`)**: Is the wake prompt and reply **visible on screen immediately**, or invisible until you manually send another message?

3. **Targeted idle wake while focused on the Chat tab**:
   - Switch from **Code** tab to the ordinary **Chat** tab.
   - Send `wake-a-chat-tab-1` to `SESSION_A`.
   - Return to Code → Conversation A and record whether the turn ran, rendered live, and stayed out of the Chat tab.

4. **Unsent draft safety (`$.prompt.read`)**:
   - Focus Conversation A, type `DO NOT SEND THIS DRAFT` in the composer **without pressing Enter**.
   - Send `wake-a-draft-1` to `SESSION_A`.
   - Inspect `events` for `wake.draft_check`: record whether `draftLength` was `> 0` (deferred) or `0` (SDK host does not sync composer draft, per `claude-code.d.ts` `PromptBox`), and whether your typed draft survived untouched.

5. **Pending approval / busy state**:
   - Trigger a tool call in Conversation A that pauses on a permission prompt (e.g. a bash command in manual mode).
   - While the approval card is open, send `wake-a-approval-1` to `SESSION_A`.
   - Confirm `receipts` reports `status: "deferred"`, `reason: "session_waiting"` (or `session_busy`), then approve/deny and confirm delivery happens only after returning to `idle`.

6. **Stop / Esc refusal**:
   - Start a multi-step turn in Conversation A and click **Stop** mid-turn.
   - Send `wake-a-after-stop-1` to `SESSION_A`.
   - Confirm the wake is deferred/dropped (never silently lost as delivered) until you manually send a new message.

7. **Passive notification (`$.ui.notify`) and next-turn context**:
   - Send `--mode notify` and `--mode next-turn-context` to `SESSION_A` and inspect `receipts`:
     - Confirm whether `$.ui.notify` returns `{ isSent: false, reason: "no-surface" }` and whether toast/status fallback renders.
     - Confirm `next-turn-context` injects only when you send your next manual message.

8. **Quit, relaunch, and closed-session resume**:
   - Quit Claude Desktop completely (`Cmd+Q` / Exit).
   - Verify `sessions` shows `active: false` (or no live process) and send `wake-a-closed-1` to `SESSION_A`. Confirm nothing wakes while closed.
   - Relaunch Claude Desktop **without** opening Conversation A yet: record whether Conversation A's process warms automatically or only after clicking Conversation A (and whether `wake-a-closed-1` then delivers without duplicating earlier IDs).
   - Separately test `claude --desktop --resume "$SESSION_A"` from a terminal and record whether it opens Conversation A in Desktop (and confirm it does not submit a turn by itself).

### 3. Teardown

1. Remove `AGENT_WAKE_PROBE_DIR` and `CLAUDE_CODE_PLUGIN_DIRS` from any settings file if you used Option B, and restart Claude Desktop.
2. Delete the disposable probe state and workspace:
   ```bash
   node experiments/claude-desktop-code/scripts/send-wake.mjs clean --dir "$AGENT_WAKE_PROBE_DIR"
   rm -rf "$AW20_WORKSPACE"
   ```
