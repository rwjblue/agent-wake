# Agent Wake Portable Skill and Local Stdio MCP Server

**Issue:** AW-13 ([`rwjblue/agent-wake#23`](https://github.com/rwjblue/agent-wake/issues/23))  
**Protocol contract:** [`docs/protocol.md`](protocol.md) §§2, 4, 6.3, 7, 8.7  
**Portable skill:** [`skills/agent-wake/SKILL.md`](../skills/agent-wake/SKILL.md)

Any AI coding harness without a native Agent Wake plugin can pull durable inbox deliveries and schedule/manage one-shot reminders through:

1. **The `agent-wake` CLI directly** — usable with zero MCP runtime;
2. **The portable skill** ([`skills/agent-wake/SKILL.md`](../skills/agent-wake/SKILL.md)) — teaches the four-step pull contract, untrusted-data boundary, and timer operations across MCP or CLI; and
3. **The local stdio MCP server (`agent-wake mcp`)** — exposes the exact same SQLite inbox store (`inbox.sqlite3`) and timer scheduler (`agent-wake scheduler`) over newline-delimited JSON-RPC 2.0 on stdin/stdout, with no MCP-specific queue.

---

## 1. Launch-Time Identity Binding and Stdout Guarantee

`agent-wake mcp` **always** runs under the `BoundAgent` authority tier ([`docs/protocol.md`](protocol.md) §7.3):

- **Explicit named inbox:**
  ```bash
  agent-wake --profile default --as-bound-consumer inbox:ops mcp
  ```
- **Trusted host integration with a saved session address:**
  ```bash
  agent-wake --profile default \
    --as-bound-consumer project:payments \
    --bound-harness pi \
    --bound-host-profile default \
    --bound-session-id 01a27bd3-92a2-720a-bb50-27f803815db5 \
    mcp
  ```
  (Equivalent environment variables: `AGENT_WAKE_STATE_DIR`, `AGENT_WAKE_PROFILE`, `AGENT_WAKE_BOUND_CONSUMER`, `AGENT_WAKE_BOUND_HARNESS`, `AGENT_WAKE_BOUND_HOST_PROFILE`, `AGENT_WAKE_BOUND_SESSION_ID`.)
- **Locally configured bound caller profile (`config.json`):**
  ```bash
  agent-wake --profile default config set-bound-caller desktop-ops --consumer inbox:ops
  agent-wake --profile default --as-bound-caller desktop-ops mcp
  ```
  (Equivalent environment variable: `AGENT_WAKE_AS_BOUND_CALLER`.)

> **Session environment variable guard:** Setting any of `AGENT_WAKE_BOUND_HARNESS`, `AGENT_WAKE_BOUND_HOST_PROFILE`, or `AGENT_WAKE_BOUND_SESSION_ID` requires all three plus `AGENT_WAKE_BOUND_CONSUMER` (or `--as-bound-consumer`). Partial or stray session env vars fail closed on every `agent-wake` CLI invocation rather than silently dropping session scope.

**Fail-closed startup, MCP lifecycle & framing invariants:**
- Speaks both MCP `2026-07-28` stateless discovery (`server/discover` and per-request `_meta["io.modelcontextprotocol/protocolVersion"]`) and legacy `initialize` (`2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05`).
- Launching `agent-wake mcp` without a bound caller/consumer—or with `--as-producer`—exits `1` immediately with `error [unbound_caller]: ...` on **stderr** and **0 bytes on stdout**.
- `stdout` is strictly newline-delimited JSON-RPC 2.0 protocol-only; diagnostics go to `stderr`.
- Ordinary MCP tool arguments cannot cross `wake_profile`, cross `consumer_id`, forge `actor_role`/`producer_namespace`, include shell command fields (`command`, `shell`, `exec`, `argv`, `script`, `cmd`), or redirect reminders to a different `session_ref`.
- Launch capability (`resume_if_closed`) is unavailable over portable MCP (`resume_unsupported`), even if a caller profile enables `allow_resume_grants` for a native adapter.

---

## 2. Shortest Working Manual Example (Isolated Profile, No Native Plugin)

This walkthrough uses a disposable state directory and zero native harness plugins. It schedules a reminder over stdio MCP, exits the MCP process, observes and fires it via the CLI, and reads + acknowledges the resulting delivery over a fresh MCP process.

```bash
export AGENT_WAKE_STATE_DIR="$(mktemp -d)"

# 1. Initialize an isolated profile and register a bound caller
agent-wake --profile demo config set-bound-caller portable-ops --consumer inbox:ops --json

# 2. Schedule a reminder over stdio MCP, then let the MCP process exit on EOF
cat <<'EOF' | agent-wake --profile demo --as-bound-caller portable-ops mcp
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"manual","version":"1.0"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/list"}
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"agent_wake_timers_schedule","arguments":{"request_id":"req:demo-1","schedule_spec":{"kind":"relative","delay_seconds":0},"policy":"inbox_only","payload":{"kind":"reminder","subject_ref":"deploy:staging","summary":"Recheck staging health"}}}}
{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"agent_wake_timers_list","arguments":{}}}
EOF

# 3. After the MCP process has exited, observe the timer and fire it via the CLI
agent-wake --profile demo timers list --json
agent-wake --profile demo scheduler tick --json
agent-wake --profile demo events list --consumer inbox:ops --json

# 4. Read and explicitly ACK the delivery over a new stdio MCP process
STORE_INC="$(agent-wake --profile demo events snapshot --consumer inbox:ops --json | sed -n 's/.*"store_incarnation_id":"\([^"]*\)".*/\1/p')"
cat <<EOF | agent-wake --profile demo --as-bound-caller portable-ops mcp
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"manual","version":"1.0"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"agent_wake_inbox_show","arguments":{"delivery_id":1}}}
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"agent_wake_inbox_ack","arguments":{"expected_store_incarnation_id":"${STORE_INC}","delivery_ids":[1]}}}
EOF

# 5. Confirm unread_count is now 0 via the CLI and clean up
agent-wake --profile demo events snapshot --consumer inbox:ops --json
rm -rf "$AGENT_WAKE_STATE_DIR"
```

### Installing Into an MCP Host + Isolated Skill Directory

Copy `skills/agent-wake/SKILL.md` into your harness's skills directory (for example `<isolated-profile>/skills/agent-wake/SKILL.md`) and point the host's MCP config at `agent-wake mcp`:

```json
{
  "mcpServers": {
    "agent-wake": {
      "command": "agent-wake",
      "args": [
        "--profile", "default",
        "--as-bound-consumer", "inbox:ops",
        "mcp"
      ]
    }
  }
}
```

For always-on reminder firing while no agent or MCP process is running, run one per-profile scheduler (`agent-wake --profile default scheduler run`, see [`docs/scheduler.md`](scheduler.md)).

---

## 3. Equivalent Operations Across CLI, Wire, and MCP

| Operation | CLI (`--json`) | Wire (`agent-wake wire`) | Stdio MCP (`tools/call`) |
| --- | --- | --- | --- |
| Scoped status & capabilities | `events snapshot` (consumer-scoped; CLI `status` is profile-wide) | `events.snapshot` (wire `status` is profile-wide) | `agent_wake_status` (consumer-scoped snapshot + binding + capabilities) |
| Inbox snapshot (no ACK) | `events snapshot` | `events.snapshot` | `agent_wake_inbox_snapshot` |
| Inbox list / page (no ACK) | `events list` (`events inbox`) | `events.inbox` (`events.list`) | `agent_wake_inbox_list` |
| Show one delivery (no ACK) | `events show <id>` | `events.show` | `agent_wake_inbox_show` |
| Explicit fenced ACK | `events ack --expected-store-incarnation <id> <ids...>` | `events.ack` | `agent_wake_inbox_ack` |
| Schedule one-shot reminder | `timers schedule` | `timers.schedule` | `agent_wake_timers_schedule` |
| List / page reminders | `timers list` | `timers.list` | `agent_wake_timers_list` |
| Show one reminder | `timers show <timer_id>` | `timers.show` | `agent_wake_timers_show` |
| Cancel reminder (fenced) | `timers cancel --expected-store-incarnation <id> <timer_id>` | `timers.cancel` | `agent_wake_timers_cancel` |

MCP tool responses return both `content: [{ "type": "text", "text": "<json>" }]` and `structuredContent` carrying the `protocol_version: 1` response object (with an added `untrusted_data_notice` on inbox/timer read tools, and bound-scope + capability metadata on `agent_wake_status`). For cross-transport idempotent timer scheduling with a shared `request_id`, pass `policy` explicitly (when omitted, both MCP and CLI default to `wake_if_open` capped at the caller's `policy_ceiling`). Domain, validation, scope, and store errors return `isError: true` with `{ "protocol_version": 1, "ok": false, "error": { "code", "retryable", "message", ... } }` and leave the MCP server running for subsequent requests.

---

## 4. Capability Boundaries: Portable Access vs. Native Harness Adapters

| Capability Dimension (`docs/protocol.md` §3.1) | Portable CLI + Skill + Stdio MCP (AW-13) | Requires Native Harness Adapter |
| --- | --- | --- |
| **Pull** (explicit snapshot, paged list, show, separate fenced ACK) | **Supported** | No |
| **Durable one-shot reminders** (schedule, list, show, cancel; fires via per-profile scheduler) | **Supported** (`inbox_only` / `notify` / `wake_if_open` data deliveries) | No |
| **Passive in-app notification** (status badge/toast while idle) | **Unavailable** (`notify_passive: false`) | **Yes** (or external OS notification companion) |
| **Next-turn context injection** (attaching unread summary on the user's next prompt) | **Unavailable** (`notify_next_turn: false`) | **Yes** (host hook/plugin; **does not count as waking an idle model**) |
| **Same-chat idle wake** (starting an attributed model turn in an idle open chat without user input) | **Unavailable** (`same_chat_wake: false`) | **Yes** (native adapter such as [`packages/pi`](../packages/pi/README.md) or [`packages/claude-code`](../packages/claude-code/README.md)) |
| **Closed-session resume** (`resume_if_closed` with operator grant and launcher) | **Unavailable** (`closed_session_resume: false`, fails closed with `resume_unsupported`) | **Yes** (configured local launcher; see [`docs/protocol.md` §6.4](protocol.md#64-safe-closed-session-resume--continuous-single-writer-exclusion-frozen-for-aw-12)) |

**Important distinction:** Making an inbox visible on the next human-authored turn (whether via a hook, prompt reminder, or manual pull) is **not** waking an idle model. True idle wake and closed-session resume strictly require a verified native harness adapter.
