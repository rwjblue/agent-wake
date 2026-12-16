# ChatGPT Desktop Chat Probe (AW-17)

Disposable local probe harness for [AW-17](https://github.com/rwjblue/agent-wake/issues/13) and [`docs/clients/chatgpt-desktop.md`](../../docs/clients/chatgpt-desktop.md).

## What is included

- `plugin-package/scripts/probe-server.mjs`: Zero-dependency Node.js 22+ MCP server supporting:
  - `--transport stdio`: local stdio MCP server with `_meta["openai/session"]` inspection, bound read-without-ACK inbox tools (rejecting mismatching explicit `consumer` arguments when bound by `_meta["openai/session"]` or `--bound-consumer`), and `SIGUSR1`-triggered unsolicited `notifications/resources/updated` + `notifications/message` emission.
  - `--transport http`: loopback-only Streamable HTTP MCP server (`/mcp`) implementing OpenAI's documented `MCP Events` webhook contract (`initialize`, `server/discover`, `events/list`, `events/subscribe`, `events/unsubscribe`, Standard Webhooks `v1,` HMAC-SHA256 verification and delivery, SSRF IP validation) plus a loopback-only `/probe/publish` trigger.
- `plugin-package/`: Self-contained disposable Agent Plugins 1.0.0 desktop-only local plugin package (`plugin.json`, `mcp.json`, `scripts/probe-server.mjs`, `skills/wake-probe/SKILL.md`, and `marketplace.example.json`).
- `verify-probe.mjs`: **Synthetic-only** offline self-test. Injects synthetic `_meta["openai/session"]` metadata into our own probe server, checks only selected JSON fields in `plugin-package/` manifests (not ChatGPT Desktop plugin installability), verifies bound consumer enforcement and that `2xx` webhook receipt does not ACK inbox rows, and never connects to ChatGPT or opens a public port.

## Run synthetic offline self-test

```bash
node experiments/chatgpt-desktop/verify-probe.mjs
```

## Run manual local desktop verification

Requires a local macOS (14+), Windows (10+), or supported Linux desktop with the ChatGPT desktop app installed and an authorized ChatGPT account. Do **not** expose `probe-server.mjs` to the public internet.

See **Manual local verification runbook** and **Teardown** in [`docs/clients/chatgpt-desktop.md`](../../docs/clients/chatgpt-desktop.md) for the exact step-by-step commands, disposable state directory setup, Experiments 1–3, expected evidence, and cleanup steps.
