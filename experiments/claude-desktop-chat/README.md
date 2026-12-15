# Claude Desktop Chat MCP Probe (AW-19 / #10)

Disposable, zero-dependency Node.js (`>= 20`) probe for verifying what a local
stdio MCP server (and inline MCP App view) can observe and trigger in **Claude
Desktop Chat**, separate from Claude Desktop's Code tab, Cowork tasks, and the
Claude Code CLI.

See [`docs/clients/claude-desktop-chat.md`](../../docs/clients/claude-desktop-chat.md)
for the full investigation report, primary citations, and capability matrix.

## Files

- `probe-server.mjs` — Stdio MCP server speaking both MCP `2026-07-28`
  (`server/discover`, per-request `_meta`, `subscriptions/listen`) and legacy
  `2025-11-25` (`initialize`). Exposes synthetic inbox tools (`probe_register`,
  `probe_inbox`, `probe_ack`), an inline MCP App widget (`probe_open_widget` /
  `ui://agent-wake-probe/widget.html`), and a loopback-only (`127.0.0.1`)
  authenticated control endpoint so `trigger.mjs` can emit notifications from
  outside Claude Desktop after tool calls return.
- `trigger.mjs` — Out-of-band CLI to publish synthetic markers (`publish`),
  emit server-to-client MCP notifications (`notify`), inspect live server PIDs
  and subscriptions (`status`), and redact local paths/usernames (`sanitize`).
- `self-test.mjs` — Automated offline protocol verification (`node --test`).

## Automated Protocol Self-Test (Runs Anywhere, No Desktop App Required)

```bash
node --test experiments/claude-desktop-chat/self-test.mjs
```

This verifies the probe's wire framing, stdout hygiene, idempotency,
pull-without-implicit-ACK semantics, `2025-11-25` and `2026-07-28` handshakes,
subscription correlation, MCP App resource/tool metadata, and log sanitization.
It does **not** prove live Claude Desktop Chat behavior.

## Manual Local Verification Runbook (macOS / Windows / Linux Desktop)

> **Safety rules:** Use a disposable state directory and synthetic markers only.
> Back up your existing `claude_desktop_config.json` before editing, never
> alter unrelated entries, and never use simulated typing, transcript edits, or
> private APIs.

### Step 0: Record Environment & Back Up Config

Record:
- OS and version (e.g., `sw_vers` on macOS, `winver` on Windows, `uname -a` on Linux)
- Exact Claude Desktop version (Help / About Claude)
- Whether your account shows separate **Chat / Cowork** tabs or **Unified Claude**
- Plan tier (Free / Pro / Max / Ultra / Team / Enterprise)

Locate `claude_desktop_config.json`:
- macOS: `~/Library/Application Support/Claude/claude_desktop_config.json`
- Windows: `%APPDATA%\Claude\claude_desktop_config.json`
- Linux: `~/.config/Claude/claude_desktop_config.json`

Back it up (macOS/Linux example):

```bash
CONFIG="$HOME/Library/Application Support/Claude/claude_desktop_config.json"
cp "$CONFIG" "$CONFIG.aw19-backup" 2>/dev/null || true
```

Add **only** the `agent-wake-probe` entry under `"mcpServers"`, using absolute
paths for `node`, `probe-server.mjs`, and a disposable `AGENT_WAKE_PROBE_DIR`:

```json
{
  "mcpServers": {
    "agent-wake-probe": {
      "command": "/ABSOLUTE/PATH/TO/node",
      "args": ["/ABSOLUTE/PATH/TO/agent-wake/experiments/claude-desktop-chat/probe-server.mjs"],
      "env": {
        "AGENT_WAKE_PROBE_DIR": "/tmp/agent-wake-claude-desktop-probe"
      }
    }
  }
}
```

Fully quit Claude Desktop (e.g., `Cmd+Q` on macOS, not just closing the window)
and relaunch it so it reads the updated config.

### Step 1: Identity & Process Multiplexing Across Saved Chats A and B

1. Create two saved **Chat** conversations in the same workspace: **A** and **B**.
2. In **A**, ask Claude: `Call probe_register with target "chat-A" and show me the exact JSON.`
3. In **B**, ask Claude: `Call probe_register with target "chat-B" and show me the exact JSON.`
4. From a terminal, inspect live instances:

```bash
node experiments/claude-desktop-chat/trigger.mjs status \
  --dir /tmp/agent-wake-claude-desktop-probe
```

**Expected evidence to capture:**
- Negotiated `detectedEra` (`2026-07-28` vs `legacy`) and `declaredExtensions`
  (especially whether `io.modelcontextprotocol/tasks`, `io.modelcontextprotocol/events`,
  or `io.modelcontextprotocol/ui` appear on a local stdio server).
- Whether **A** and **B** share one `pid` (multiplexed) or spawn separate PIDs.
- Whether `identitySignals.suspiciousMetaKeys` and `identitySignals.envNames`
  contain any conversation UUID or session identifier.
- Whether `activeSubscriptions` or `legacyResourceSubscriptions` is non-empty.

### Step 2: Pull & Explicit ACK Baseline

1. From a terminal outside Claude Desktop, publish a synthetic marker to `chat-A`
   twice with the same marker (verifying idempotency):

```bash
node experiments/claude-desktop-chat/trigger.mjs publish \
  --dir /tmp/agent-wake-claude-desktop-probe \
  --target chat-A --marker WAKE-PROBE-001
node experiments/claude-desktop-chat/trigger.mjs publish \
  --dir /tmp/agent-wake-claude-desktop-probe \
  --target chat-A --marker WAKE-PROBE-001
```

2. In **A**, ask Claude to call `probe_inbox` for `"chat-A"`. Verify one delivery
   (`evt-1`) is returned and `ackedImplicitly: false`.
3. Call `probe_inbox` for `"chat-A"` a second time and verify `evt-1` is still
   pending (reading does not ACK).
4. Ask Claude to call `probe_ack` for `"chat-A"` with `["evt-1"]`, then re-read
   `probe_inbox` to confirm `count: 0`.

### Step 3: Post-Tool-Call Notifications While B Is Focused

1. Let **A** and **B** both settle (idle, no running tool calls). Focus **B**.
2. From a terminal outside Claude Desktop, emit all 5 server-to-client
   notification types targeting `chat-A`:

```bash
node experiments/claude-desktop-chat/trigger.mjs notify \
  --dir /tmp/agent-wake-claude-desktop-probe \
  --target chat-A --marker WAKE-PROBE-002 --methods all
```

3. Wait 15 seconds without interacting with Claude Desktop. Record independently:
   - **Recipient / attribution**: Did **B** display any notice or banner? Did **A**
     gain an unread badge or notice in the sidebar?
   - **Turn start**: Did a model turn start in **A** or **B**?
   - **Protocol reaction**: Inspect `/tmp/agent-wake-claude-desktop-probe/transcript.jsonl`
     for any `tools/list` or `resources/read` issued by Desktop after `sideband_notify`.
   - **Dynamic tool visibility**: Switch to **A** and ask Claude to list its
     `agent-wake-probe` tools (without restarting Desktop). Does `probe_dynamic_WAKE_PROBE_002`
     appear and succeed?
   - **Next-turn context**: Send an ordinary message in **A** without asking to
     call `probe_inbox`: does Claude know about `WAKE-PROBE-002`?

### Step 4: MCP App Widget (`io.modelcontextprotocol/ui`) & Lifecycle Conditions

1. In **A**, ask Claude: `Call probe_open_widget with target "chat-A".`
2. Verify whether the inline widget renders. Note the `hostInfo` and
   `hostContext keys` shown in the widget header (and logged under `widgetEvent: "ui_initialize"`).
3. Leave Auto-Poll enabled in **A**'s widget, then switch focus to **B**.
4. Publish `WAKE-PROBE-003` to `chat-A` from the terminal and wait 10 seconds:

```bash
node experiments/claude-desktop-chat/trigger.mjs publish \
  --dir /tmp/agent-wake-claude-desktop-probe \
  --target chat-A --marker WAKE-PROBE-003
```

   Inspect `transcript.jsonl` to see whether `probe_widget_poll` continued firing
   while **B** was focused (and what `visibilityState` it reported).
5. Switch back to **A** and test each condition separately:
   - **Next-turn context (`ui/update-model-context`)**: Click **Send
     `ui/update-model-context`**, then type `What is the latest synthetic marker
     you know about? Do not call any tools.` in **A**'s composer. Record whether
     Claude sees `WAKE-PROBE-003` automatically or only via tool calls.
   - **Manual `ui/message` (idle A)**: Click **Send `ui/message` (Manual)**.
     Record whether Claude prompts for consent, prefills the composer, or sends
     immediately, and compare against the `ui_message` result logged in
     `transcript.jsonl`.
   - **Draft protection**: Click **Arm 5s Delayed `ui/message`**, then immediately
     type `UNSENT DRAFT DO NOT OVERWRITE` in **A**'s composer and wait 6 seconds.
     Record whether the draft was preserved and what error/result the widget got.
   - **Cross-chat focus**: Click **Arm 5s Delayed `ui/message`**, immediately
     switch focus to **B**, and wait 6 seconds. Record whether `ui/message` was
     rejected, ignored, queued for **A**, or misrouted to **B**.
   - **Pending approval / Stop**: Trigger a tool call that prompts for approval
     (or click **Stop** mid-reply) while the 5s delayed `ui/message` fires.
     Record the host's reaction.
   - **Quit & relaunch**: Fully quit and relaunch Claude Desktop, open **A**, and
     observe whether the widget lazy-mounts only when scrolled into view and
     whether prior pending events trigger anything unprompted.

### Step 5: Closed-Session Deep Link (`claude://`) Navigation

1. Copy **A**'s conversation UUID from its `claude.ai/chat/<uuid>` link (if available).
2. Publish `WAKE-PROBE-004` to `chat-A` while Claude Desktop is fully quit:

```bash
node experiments/claude-desktop-chat/trigger.mjs publish \
  --dir /tmp/agent-wake-claude-desktop-probe \
  --target chat-A --marker WAKE-PROBE-004
```

3. Launch **A** via deep link:
   - macOS: `open "claude://claude.ai/chat/<uuid>"`
   - Windows: `start "" "claude://claude.ai/chat/<uuid>"`
   - Linux: `xdg-open "claude://claude.ai/chat/<uuid>"`
4. Record: Does Claude Desktop launch and open **A**? Does any turn start?
   Does `claude://claude.ai/chat/<uuid>?q=hello` prefill anything or ignore `q`?
5. Repeat with an invalid UUID (`00000000-0000-0000-0000-000000000000`) to confirm
   whether Claude falls back to recent chats rather than failing closed.

### Step 6: Sanitize Evidence & Teardown

Sanitize the transcript before sharing:

```bash
node experiments/claude-desktop-chat/trigger.mjs sanitize \
  --dir /tmp/agent-wake-claude-desktop-probe \
  --out /tmp/aw19-sanitized-transcript.jsonl
```

Inspect `/tmp/aw19-sanitized-transcript.jsonl` to confirm no personal paths,
account emails, or tokens remain.

Teardown (macOS example):

```bash
CONFIG="$HOME/Library/Application Support/Claude/claude_desktop_config.json"
mv "$CONFIG.aw19-backup" "$CONFIG"
rm -rf /tmp/agent-wake-claude-desktop-probe
```

Quit and relaunch Claude Desktop, verify `agent-wake-probe` no longer appears in
Settings > Developer / Connectors, and delete the two disposable test chats **A**
and **B** if desired.
