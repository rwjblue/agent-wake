# Claude Code CLI Probes (AW-03)

Minimal, self-contained probes backing [docs/clients/claude-code.md](../../docs/clients/claude-code.md).
Every automated check uses a disposable `CLAUDE_CONFIG_DIR` and either the offline
Mod test kit or a local loopback mock Anthropic Messages API server — zero real
credentials and zero API spend. Verified on **Claude Code `2.1.348`** (build `e8a32e25ef37`);
do not infer verified behavior across untested `>=2.1.287` releases.

## Prerequisites

- Node.js 22+
- Stock Claude Code CLI (`@anthropic-ai/claude-code@2.1.348`)
- `tmux` (optional, for the automated interactive TUI fixture; pass `--skip-tmux` to run non-interactive checks only — skips are reported explicitly in JSON output)

Install a disposable CLI copy if you do not already have `claude` on `PATH`:

```bash
mkdir -p /tmp/claude-install
npm --prefix /tmp/claude-install install --no-save @anthropic-ai/claude-code@2.1.348
export CLAUDE_BIN=/tmp/claude-install/node_modules/.bin/claude
```

## 1. Offline CLI Mod validation & unit tests (no auth, no keystrokes, no network)

```bash
"${CLAUDE_BIN:-claude}" plugin validate --strict experiments/claude-code/mod
"${CLAUDE_BIN:-claude}" plugin test experiments/claude-code/mod
```

Exercises `wake-probe` (`hooks/register.js`, a **Claude Code CLI Mod** running in the plugin worker thread — distinct from shell **Settings Hooks** in `.claude/settings.json`): session bind, permission-wait deferral, composer-draft deferral, attributed submit + Escape `{ drop }` surfacing, zero-delay pre-submit `$.session.id()` recheck, final pre-submit draft gate, and fail-closed `$.prompt.read()` error handling.

## 2. Automated local-loopback live probes (disposable profile, zero spend)

```bash
node experiments/claude-code/scripts/run-live-probes.mjs --claude "${CLAUDE_BIN:-claude}"
```

Exits `0` only when **every** assertion passes (and exits `1` on any false check). Assertions cover:
- Offline `plugin validate --strict` and `plugin test` (7/7).
- Closed-session exact `--resume <id>` (marker correlated in mock `/v1/messages` to Session A's history, Session B `.jsonl` SHA-256 unchanged and zero B requests), `--fork-session`, and nonexistent UUID rejection (`exit != 0`, `No conversation found with session ID: ...`, zero mock provider requests).
- Interactive TUI same-chat idle wake (unique per-run marker correlated across `turn.start` -> `turnId` -> `turn.step.begin` -> `turn.complete` -> mock `/v1/messages` request containing Session A's seed and plugin attribution, with Session B `.jsonl` SHA-256 unchanged and zero B requests), live input-draft race at the final pre-submit gate, live `/branch` session-switch race abort, and `/branch` -> `/resume <A>` -> correlated wake -> `/clear` rebinding.

**Test-fixture keystroke boundary (B19):** The wake transport under test is strictly the Mod background callback (`$.clock.every`) -> `$.prompt.submit({ text })` (zero keystrokes). However, the automated `tmux` section uses `tmux send-keys` to simulate human operator fixture setup (seeding sessions A and B, typing a draft, invoking `/branch`, `/resume`, `/clear`). Because the automated runner sends terminal input for fixture setup, it does **not** claim strict zero-keystroke manual compliance. For strict zero-keystroke operator verification, launch two terminals manually with `--plugin-dir experiments/claude-code/mod`, type the seed/draft/slash commands yourself, and write trigger JSON files to `$WAKE_PROBE_TRIGGER_DIR/<session_id>.json`.

## 3. Separate repeat steps for additional local-loopback traces in the report

The additional traces quoted in `docs/clients/claude-code.md` can each be reproduced against `scripts/mock-anthropic-api.mjs` with a disposable `CLAUDE_CONFIG_DIR`:

1. **Permission-dialog waiting state (`waitingFor: "permission prompt"`):**
   - Start `mock-anthropic-api.mjs --port-file /tmp/aw03.port --log-file /tmp/aw03-api.jsonl --perm-target /tmp/aw03-outside.txt`.
   - Launch `claude --permission-mode default --plugin-dir experiments/claude-code/mod` pointing `ANTHROPIC_BASE_URL=http://127.0.0.1:$(cat /tmp/aw03.port)` and send `TRIGGER_WRITE_PERM`.
   - While the `Create file ../aw03-outside.txt` approval dialog is open, write a `submit_guarded` trigger to `$WAKE_PROBE_TRIGGER_DIR/<sid>.json` (confirm `trigger.deferred` with `waitingFor: "permission prompt"`), then optionally a `submit_raw` trigger (confirm the dialog stays intact and queues until approved).
2. **Busy-turn queuing, Escape drop, and recovery:**
   - Send `TRIGGER_SLOW_TURN` (the mock streams chunks every 1.2s). While busy, write a `submit_raw` trigger; either let the slow turn finish (observe `submit.resolved` only upon dequeue, ~1–2ms from `turn.start`) or press `Escape` (observe `session.stop`, `{ drop: "the prompt was removed from the queue before it ran" }`, then a second trigger resolving `{ drop: "the session was stopped and nobody has sent input since" }`, and recovery after a new user turn).
3. **Cross-session peer messaging (`$.session.send`) — live vs closed:**
   - With sessions A and B both open, write `{"id":"peer-1","action":"send_peer","targetSessionId":"<ID_A>","text":"PEER-MSG"}` to `$WAKE_PROBE_TRIGGER_DIR/<ID_B>.json` (observe `{ isDelivered: true }` and `<cross-session-message ...>` on A). Exit B and send from A to `<ID_B>` (observe `{ isDelivered: false, reason: "no live session on this machine has id ..." }`).
4. **Concurrent `--resume` history loss & cross-process `$.store` CAS:**
   - Create one saved session `S1` with `claude -p "Seed S1" --output-format json`.
   - Run two `claude -p --resume "$S1" "VIEW-1"` and `claude -p --resume "$S1" "VIEW-2"` commands in parallel (`& ... & wait`), then inspect `S1.jsonl` (`parentUuid` collision) and run a third `claude -p --resume "$S1" "CHECK"` while inspecting `api-requests.jsonl` (`userHistoryPreviews` omits the losing sibling branch).
   - To verify `$.store` CAS, run two concurrent processes triggering `{"action":"claim_lease"}` against the same `CLAUDE_CONFIG_DIR` and confirm one receives `{ isSet: true }` and the other `{ isSet: false }`.
5. **Background daemon resume (`claude --bg --resume <id>`):**
   - Run `claude --bg --resume "$S1" "WAKE-BG"` against the mock API. Note that exit `0` (`backgrounded · <short-id>`) reports **daemon launch only**, not turn start or completion; inspect `api-requests.jsonl` / `claude logs <short-id>` for actual turn progress, and tear down with `claude stop <short-id>` (plus checking no stray `bg-pty-host` process remains for the disposable `CLAUDE_CONFIG_DIR`).
6. **Settings Hooks (`UserPromptSubmit` & `Stop` `asyncRewake: true`) — distinct from CLI Mods:**
   - Configure `.claude/settings.json` with a `UserPromptSubmit` command echoing `{"hookSpecificOutput":{"hookEventName":"UserPromptSubmit","additionalContext":"MARKER"}}` and a `Stop` command hook with `"asyncRewake": true, "timeout": 10` that sleeps 2s and exits `2` with text on stderr.
   - Start `claude` against the mock API, send one turn, wait 3s after idle, and inspect `api-requests.jsonl` to confirm `additionalContext` on turn 1 and the error-framed rewake (`Stop hook blocking error`) plus `Stop` re-triggering loop on turn 2+.
7. **Channels unauthenticated negative control:**
   - Add `.mcp.json` pointing `"wake-chan"` at `node experiments/claude-code/scripts/channel-probe-server.mjs` with `CHANNEL_PROBE_LOG=/tmp/aw03-chan.jsonl` and `CHANNEL_PROBE_PUSH=/tmp/aw03-chan-push.txt`.
   - Launch `claude --dangerously-load-development-channels server:wake-chan --debug-file /tmp/aw03-chan-debug.log` with `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1`, write a line to `/tmp/aw03-chan-push.txt`, and verify `/tmp/aw03-chan-debug.log` records `Channel notifications skipped: channels feature is not currently available` while `channel-probe-server.mjs` receives no error reply.

## 4. Manual live-host verification (requires real Anthropic auth, isolated profile, and approved spend)

The items below cannot be verified without real credentials, GrowthBook feature flags, or a Team/Enterprise org policy and remain marked **unknown** or **documented only** in the report until run on an authenticated host with an isolated profile and approved spend:

1. **Channels (`notifications/claude/channel`) under live claude.ai / Console auth:**
   - Start Claude Code in a disposable working directory and isolated profile containing `.mcp.json` pointing at `experiments/claude-code/scripts/channel-probe-server.mjs`:
     ```bash
     CHANNEL_PROBE_LOG=/tmp/aw03-chan.jsonl \
     CHANNEL_PROBE_PUSH=/tmp/aw03-chan-push.txt \
     claude --dangerously-load-development-channels server:wake-chan-probe
     ```
   - Accept the development-channels confirmation dialog, let the session settle idle, then run `echo "WAKE-CHAN-LIVE-1" > /tmp/aw03-chan-push.txt`.
   - Record whether `<channel source="wake-chan-probe">` starts a turn while idle, how it behaves with a user draft, permission prompt, or Escape, and whether `CLAUDE_CODE_SESSION_ID` stays stale after `/branch` or `/clear`.
2. **Team/Enterprise `sec-default@builtin` & `allowManagedModsOnly`:**
   - On an authenticated Team/Enterprise account, launch `claude --plugin-dir experiments/claude-code/mod --debug-file /tmp/aw03-policy.log`.
   - Confirm whether `allowManagedModsOnly` blocks the sideloaded mod, and (when mods are allowed) confirm `session.load`, `session.state`, `prompt.read`, and `prompt.submit` still fire while `classic.*` hooks are skipped by `sec-default@builtin`.
3. **Teardown after manual checks:**
   - Remove `/tmp/aw03-*`, any disposable `.mcp.json`, and `/tmp/claude-install`.
