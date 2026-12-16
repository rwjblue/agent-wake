# Codex Desktop Protocol & Queue Probes

Repeatable, zero-spend local probes for standalone `codex app-server`, durable user-message queue (`thread/queue/*` and `codex queue`), and lifecycle hooks (`hooks/list`, `SessionStart`, `UserPromptSubmit`).

These probes exercise the open-source `codex` runtime (`codex-cli 0.177.4`, tag `rust-v0.177.4` -> commit `50c90d2e9294930c2a5ee77eb106498f1e2a096e`) against a disposable `CODEX_HOME` and an in-process mock Responses API server on `127.0.0.1`. They do **not** call OpenAI's API, do **not** spend tokens, do **not** touch `~/.codex`, and keep `capabilities.requiredHumanApproval = false` on every client handshake.

> **Scope boundary:** All three probes are **standalone `codex app-server` tests, not live ChatGPT Desktop tests**. Because the ChatGPT desktop app (Codex workspace) is closed-source, live desktop GUI behavior (process topology, bundled runtime parity, unsent composer drafts, approval dialogs, and `/app` writer handoff) must still be verified locally on macOS, Windows, or Linux Desktop using the manual runbook in [`../../docs/clients/codex-desktop.md`](../../docs/clients/codex-desktop.md).

Every probe strictly asserts exact synthetic marker delivery to the mock `POST /v1/responses` request body, `x-codex-turn-metadata` (`turn_id` / `turn_trigger`), and `turn/completed` status (`completed` or expected `failed`), exiting non-zero on any mismatch.

## Prerequisites

- Node.js 22+ (uses only built-in modules; no `npm install` required)
- `codex` binary on `PATH`, or set `CODEX_BIN=/path/to/codex` (tested with `@openai/codex@0.177.4`, commit `50c90d2e`)

## Running the Probes

### 1. Shared Standalone `app-server` Protocol Probe

Verifies multi-client `unix://` WebSocket attach (with `requiredHumanApproval: false`), cross-client idle wake via `turn/start`, active-turn steering hazard (`turn/start` vs `thread/queue/add` vs `thread/queue/start`), passive `thread/inject_items` verified on the next turn, the `experimentalApi` handshake gate, detach/`thread/unsubscribe` in-memory retention (proving a loaded thread outlives unsubscribe and still dispatches queued messages), and cold restart + nonempty queue auto-drain on `thread/resume`.

```bash
node experiments/codex-desktop/probe-app-server-protocol.mjs
```

### 2. Cross-Process Standalone `app-server` + `codex queue` Probe

Tests standalone `codex app-server` processes sharing only `$CODEX_HOME` on disk with an external `codex queue` producer (not live ChatGPT Desktop). Verifies:

- **2A (no daemon):** `codex queue --thread <id> --message <marker>` waking a loaded idle thread inside a separate standalone `codex app-server` via its ~10s SQLite `data_version` watcher (`watch_external_messages`), asserting exact marker arrival on the mock provider, `turn_trigger: "queue"`, `turn_id` match, and `status: "completed"`.
- **2B (writer lock):** Active-writer lock rejection (`thread <id> already has an active writer`) when a second standalone `codex app-server` attempts `thread/resume` on a thread held by the first server.
- **2C (no daemon, closed thread):** `codex queue --resume` failing to cold-wake without a local daemon (`start a local daemon or specify a server with --remote`), parking the message in SQLite, and draining that exact marker on later `thread/resume` (proving why `wake_if_open` messages must never be parked in a closed host queue).
- **2D (local daemon mode + nonempty queue reopen):** With a local daemon listening at `$CODEX_HOME/app-server-control/app-server-control.sock` (`--listen unix://`) and a pre-existing unrelated item on disk, `codex queue --resume` cold-wakes the `notLoaded` thread and drains both the pre-existing queued item and the new item (proving why an authorized resume must not silently drain unrelated pre-existing items).
- **2E (interrupted thread + reopen):** Interrupting an active turn (`turn/interrupt`) causes the thread to hold a queued item without auto-dispatching — even though `thread/read` still reports `status: { type: "idle" }` — and that hold persists across cold restart and reopen (`thread/resume`) until a subsequent completed turn clears it.
- **2F (delivery loss on failure):** Loss of the queued item when the dispatched turn fails permanently (HTTP 400).

```bash
node experiments/codex-desktop/probe-cross-process-queue.mjs
```

### 3. Protocol Surface & Hooks Trust Probe

Generates the binary's experimental JSON schemas (`codex app-server generate-json-schema --experimental`), verifies `InitializeCapabilities.requiredHumanApproval` and zero inbound notify/banner client RPCs, and verifies both the default untrusted hook block and hash-trusted `[hooks.state."<key>"]` `additionalContext` injection for `SessionStart` and `UserPromptSubmit`.

```bash
node experiments/codex-desktop/probe-hooks-and-schema.mjs
```

## Teardown

Each script creates a temporary directory via `fs.mkdtempSync` under the OS temp directory (`aw-codex-*`), binds `127.0.0.1:0` for its mock HTTP server, spawns child `codex` processes with `CODEX_HOME` pointed at that temp directory, and cleans up all child processes, sockets, and temp directories in a `finally` block. No persistent state is written to `$HOME`.
