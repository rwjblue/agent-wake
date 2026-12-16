# Codex CLI Wake Probes

Repeatable, zero-spend experiments verifying the wake, resume, concurrency, approval, detach, hook-trust, MCP, and TUI draft behaviors of stock Codex CLI (`0.177.4`) against a local OpenAI Responses API SSE mock server.

All probes create disposable `CODEX_HOME` and temporary git workspace directories under `os.tmpdir()`, isolate state completely from your real `~/.codex`, shut down every spawned `codex` process/daemon in `finally` blocks, and delete all temporary directories on exit.

## Prerequisites

- Node.js `>= 22`
- Python 3 (stdlib only, for the exploratory PTY TUI probe)
- `codex` CLI binary (`@openai/codex@0.177.4` or newer) on `PATH` or specified via `CODEX_BIN`

Example disposable installation (does not touch global npm or `~/.codex`):

```bash
mkdir -p /tmp/codex-bin
npm --prefix /tmp/codex-bin install --no-save @openai/codex@0.177.4
```

## Compliance & Scope Distinction

- **`probe.mjs` (strict zero-keystroke, no trust-bypass suite):** Uses only documented CLI commands and `app-server` JSON-RPC (`unix://` and `stdio://`), never sends terminal keystrokes, keeps `requiredHumanApproval: false` on external adapter clients, and persists hook trust via the documented `hooks/list` + `config/batchWrite` (`hooks.state.<key>.trusted_hash`) RPC rather than `--dangerously-bypass-hook-trust`. All checks are enforced with hard assertions (`node:assert/strict`).
- **`pty-tui-probe.py` (exploratory PTY fixture probe):** Tests the interactive stock `codex` TUI over a PTY. The **wake transport** is strictly zero-keystroke (`codex queue`), and sub-probes 5a and 5c send zero PTY input. However, sub-probe 5b writes terminal bytes to the PTY master solely as **fixture setup/control** to simulate a human operator typing an unsent draft and later pressing Enter. Because it injects PTY input for fixture control, treat `pty-tui-probe.py` as an exploratory PTY fixture check rather than a strict no-keystroke compliance probe; see `docs/clients/codex.md` Section 9 for the manual operator check.

## Files

- `mock-responses.mjs` — Local `127.0.0.1:0` OpenAI Responses API SSE server supporting deterministic delay, shell approval tool calls, namespaced MCP tool calls, HTTP 500 error simulation, and request logging.
- `ws-rpc.mjs` — Minimal zero-dependency JSON-RPC 2.0 client over `stdio://`, TCP `ws://`, and Unix domain socket WebSockets (`unix://PATH`).
- `mock-mcp.mjs` — Minimal stdio MCP server exposing a read-only (`readOnlyHint: true`) `wake_inbox_read` tool and emitting unsolicited `notifications/message`, `notifications/resources/updated`, and `notifications/tools/list_changed` pushes on startup.
- `probe.mjs` — Automated zero-keystroke suite covering Probes 1–4:
  - 1A–1C: A/B thread isolation in the same workspace, external idle wake via `codex queue` and direct `turn/start`, `requiredHumanApproval: false`, `experimentalApi` gating on `thread/queue/add`, and identity across `thread/resume` vs `thread/fork` (`forkedFromId`)
  - 2A–2E: Busy concurrency (`turn/start` steering vs `thread/queue/add` queueing with matched markers and `status === "completed"`, duplicate `clientUserMessageId` non-idempotency), interrupt suppression (`turn/interrupt` → `thread/queue/start`), dual-subscriber approval broadcast + zero-subscriber reconnect replay, and detach/unsubscribe before send (`thread_unload_delay_secs` window)
  - 3A–3D: Cold `codex queue --resume` with **no daemon running** (verifies no daemon starts, stderr warning, exit `0`, SQLite parking, and auto-drain on later `thread/resume` reopen), running-daemon closed-session resume with non-empty queue (proves unrelated prior items also drain), interrupted thread across daemon restart + reopen, and `codex exec resume` / `codex exec fork` (including human approval rejection warning)
  - 4A–4D: MCP pull vs unsolicited push, legacy `notify`, provider HTTP 500 host confirmation, and untrusted-vs-trusted hooks via documented `hooks/list` + `config/batchWrite` (`hooks.state`) with no `--dangerously-bypass-hook-trust`
- `pty-tui-probe.py` — Exploratory PTY probe covering Probe 5 against the interactive `codex` TUI:
  - 5a: Default stock `codex` TUI `daemon_auto_start` and shared control socket creation (zero PTY keystrokes)
  - 5b: Unsent composer draft behavior during external `codex queue` wake (PTY fixture input simulates human drafting)
  - 5c: Embedded `codex --no-daemon` TUI wake via `codex queue` and the 10-second SQLite `watch_external_messages` loop (zero PTY keystrokes)

## Running the Probes

```bash
# Probes 1–4 (strict zero-keystroke, documented trusted hook path)
CODEX_BIN=/tmp/codex-bin/node_modules/.bin/codex node experiments/codex/probe.mjs

# Probe 5 (exploratory PTY stock TUI probe; 5b injects PTY bytes for human-draft fixture setup)
CODEX_BIN=/tmp/codex-bin/node_modules/.bin/codex python3 experiments/codex/pty-tui-probe.py
```

Both scripts print a structured, sanitized JSON summary to stdout and exit `0` only when all assertions pass.

## Teardown

Each script cleans up its own child processes, daemon sockets, and temp directories (`aw-cdx-*` / `aw-pty-*`) automatically. If you installed `@openai/codex` into a disposable prefix, remove it afterward:

```bash
rm -rf /tmp/codex-bin
```
