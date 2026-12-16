# Antigravity CLI (`agy`) Capability Probe

Repeatable, zero-credential, zero-spend probe suite backing [`docs/clients/agy.md`](../../docs/clients/agy.md).

## How it works

Each probe case creates a disposable temporary `HOME` and workspace directory (`mktemp -d`), starts [`mock_gemini.py`](./mock_gemini.py) on `127.0.0.1` with an ephemeral port, and runs stock `agy` using Antigravity CLI's documented BYO Gemini endpoint settings (`"modelProvider": "gemini"`, `GEMINI_API_KEY`, `GOOGLE_GEMINI_BASE_URL`).

Nothing touches your real `~/.gemini` directory, no credentials or model spend are required, no conversation SQLite files are edited, and all temporary directories and child processes are cleaned up on exit.

### Keystroke boundary (`uses_pty_operator_input`)

- **Wake transports never use keystrokes:** Every wake mechanism tested (`schedule`, POSIX FIFO waiter, `AF_UNIX` socket waiter, `PreInvocation` hook, `--conversation <uuid>`, `stream-json`, `agy acp`) delivers events without sending terminal input. Six of eight probe cases (`uses_pty_operator_input: false`) send zero PTY keystrokes at all.
- **Simulated-operator fixture control (`uses_pty_operator_input: true`):** Two interactive TUI cases (`draft_approval_cancel_exit` and `concurrency_and_fork`) write simulated human operator input (`_fixture_send_tui_input`, `Esc`, `Enter`) into the disposable test PTY strictly to set up operator scenarios (typing an unsent draft, triggering/canceling an approval prompt, running `/fork`, running `/exit`). Because [AW-02](https://github.com/rwjblue/agent-wake/issues/7) states "never send keystrokes," those two automated cases are explicitly marked as simulated-operator fixture control rather than strict zero-keystroke runs; manual operator reproduction steps are provided in [`docs/clients/agy.md`](../../docs/clients/agy.md).

## Prerequisites

- Python 3.10+ (standard library only)
- Stock `agy` binary (verified with `1.5.32` on Linux x86_64; earlier discovery also verified on `1.5.31`)

### Installing a disposable `agy` binary (Linux x86_64)

```bash
AGY_DIR="$(mktemp -d /tmp/agy-bin.XXXXXX)"
MANIFEST_URL="https://antigravity-cli-auto-updater-974169037036.us-central1.run.app/manifests/linux_amd64.json"
ARCHIVE_URL="$(curl -fsSL "$MANIFEST_URL" | python3 -c 'import json,sys; print(json.load(sys.stdin)["url"])')"
curl -fsSL "$ARCHIVE_URL" | tar -xz -C "$AGY_DIR"
"$AGY_DIR/agy" --version
```

## Running the probe

Run all 8 probe cases:

```bash
python3 experiments/agy/run_probe.py --agy "${AGY_DIR}/agy"
```

Run a single case:

```bash
python3 experiments/agy/run_probe.py --agy "${AGY_DIR}/agy" --case concurrency_and_fork
```

Available `--case` values:

| Case | PTY operator input | What it verifies |
| --- | --- | --- |
| `closed_resume` | `false` | Exact-ID `--conversation <id>` fail-closed on unknown ID, history carry-forward, Session B `.db` untouched, restart notice |
| `hooks_and_plugins` | `false` | Native plugin `validate --strict`, `SessionStart` new-only (not on resume), `PreInvocation` injection, `PostToolUse` `result`, `Stop` continuation, absence of LS/CSRF env vars in hooks, Agent Plugins 1.1.0 `UserPromptSubmit` non-execution |
| `passive_statusline` | `false` | Interactive PTY `statusLine` runs on transitions and fires 0 times while idle |
| `sidecar_and_mcp_negative` | `false` | `GetSidecars` HTTP 400 (`sidecar manager not initialized`), `ConversationService/SendMessage` HTTP 404, stdio MCP server `notifications/*` refreshes `tools/list` with 0 idle wakes |
| `idle_wake_timer_and_external` | `false` | Fixed in-session `schedule` timer + session-armed `run_command` waiters over **POSIX FIFO** (`IsDaemon: false` and `true`) and **`AF_UNIX` Unix domain socket** (`IsDaemon: true`) on saved Session A (prior history preserved, randomized post-idle delay, Session B untouched); headless `-p` blocking contrast |
| `draft_approval_cancel_exit` | `true` (fixture control) | With recommended `IsDaemon: true` FIFO waiter: unsent draft survives wake intact; pending tool approval not interrupted by FIFO wake; active-turn `Esc` interruption suppresses subsequent FIFO wake; idle `Esc` leaves daemon PID alive; `/exit` kills daemon PID |
| `concurrency_and_fork` | `true` (fixture control) | Interactive TUI holds advisory `presence/<id>.lock` (`flock`); second TUI warns `"Conversation already open"`; headless `-p` ignores lock and its turn is silently overwritten by the open TUI; two concurrent headless `-p` writers also ignore each other's advisory lock; `/fork` creates an isolated peer UUID |
| `confirmation_and_owned_protocols` | `false` | Headless `stream-json` `PreInvocation` terminate vs HTTP 500 distinguishing message accepted from model request started; separate client-owned sequential `stream-json` + post-resume history turn and `agy acp` same-process & fresh-process post-resume history turns |

## Teardown

`run_probe.py` removes every disposable `HOME` and stops its mock server automatically. To remove the disposable `agy` binary:

```bash
rm -rf "$AGY_DIR"
```

## Manual local checks (beyond headless mock-model scope)

See the "Manual Local Verification" section of [`docs/clients/agy.md`](../../docs/clients/agy.md) for manual operator checks (draft/approval/Stop/`/exit` without PTY keystrokes) and optional checks requiring a real Google account, OS sandbox (`--mode auto`), or visual terminal inspection of `metadata.user_markdown`.
