# OpenCode Desktop Research Probes (`AW-21`)

Repeatable, zero-spend probes for [issue #16](https://github.com/rwjblue/agent-wake/issues/16) (`AW-21: OpenCode desktop app`) targeting **OpenCode Desktop `v2.5.1`** (Electron + bundled `opencode-cli serve --service`).

Every probe runs in a fresh `mktemp` profile (`HOME` and all `XDG_*` directories isolated) against a localhost OpenAI-compatible mock LLM (`mock-llm.mjs`), so it never touches your real OpenCode profile, credentials, or paid model APIs, and cleans up all processes and temporary files on exit.

## Layout

- `mock-llm.mjs` — Localhost OpenAI-compatible SSE/JSON mock LLM supporting deterministic markers (`MARKER:...`, `[ASK_PERMISSION]`, `[PULL_TOOL]`, `[SLOW:<ms>]`).
- `plugin/` — Hybrid local OpenCode plugin loaded via `opencode.json` (`plugins: ["<dir>"]`):
  - `server.ts` — Server plugin (`id: "wake-probe"`) implementing view leases, gated vs ungated `ctx.session.synthetic(...)` delivery, and a `wake_probe_pull` tool.
  - `rpc.ts` — Shared `@opencode/plugin/rpc` contract (`heartbeat`, `deliver`, `state`).
  - `gui-experimental.cjs` — Zero-build CommonJS `./gui-experimental` bundle for OpenCode Desktop `v2.5.1` (Electron `main` + SolidJS renderer `setup`). Exposes a loopback control server only when `OPENCODE_WAKE_PROBE_CONTROL_PORT` is set.
- `probe-server.mjs` — Headless server + plugin probe (`T1`–`T9`): same-chat idle wake (checking provider wire `role: "user"` vs transcript `type: "synthetic"`), next-turn context (`queue` vs `steer` with `resume: false`, counting primary provider requests, same-request markers, and clean idle boundaries, plus experimental instruction entries), `id` idempotency and `409` conflict, pending permission (`reject` vs `once`), Stop/interrupt, full server restart closed-session resume (verifying `service.json.id` and PID change across restarts), fork identity, single-server RPC lease unit checks, and pull tool + per-Location scoping.
- `probe-desktop.mjs` — Live Electron Desktop GUI probe (`D1`–`D8`): stock packaged Desktop plugin loading, two open tabs with focus switching (ungated vs lease-gated wake), composer draft isolation (`drafts.sqlite`), live permission and Stop visibility in renderer, `ctx.attention.notify` and `ctx.toast.show`, two concurrent Desktop windows with concurrent RPC delivery calls (single Desktop lease owner + server `id` idempotency; does not race a live TUI), closing all windows (`keepServiceRunning=true`) + wake while closed + `opencode://session/<id>` deep-link relaunch, and shared `service.json` PID/session visibility check via `opencode session list` (non-interactive CLI read, not a live TUI race).

## Prerequisites

- Node.js `>= 22`
- OpenCode CLI `v2.5.1` (`opencode-linux-x64.tar.gz` or installed `opencode`)
- OpenCode Desktop `v2.5.1` (e.g. extracted `opencode-desktop-linux-amd64.deb` at `/opt/OpenCode/ai.opencode`, AppImage, or macOS `.app`)
- For `probe-desktop.mjs` on Linux: an active X11 display (`DISPLAY`, e.g. `:1` or `xvfb-run -a`).

### Downloading `v2.5.1` into `/tmp` on Linux x86_64

```bash
mkdir -p /tmp/opencode-v2.5.1-bin /tmp/opencode-v2.5.1-desktop
curl -fsSL https://github.com/anomalyco/opencode/releases/download/v2.5.1/opencode-linux-x64.tar.gz \
  | tar -xz -C /tmp/opencode-v2.5.1-bin
curl -fsSL -o /tmp/opencode-desktop-2.5.1.deb \
  https://github.com/anomalyco/opencode/releases/download/v2.5.1/opencode-desktop-linux-amd64.deb
dpkg-deb -x /tmp/opencode-desktop-2.5.1.deb /tmp/opencode-v2.5.1-desktop
```

## Running the Probes

### 1. Headless server + plugin probe (`T1`–`T9`)

```bash
OPENCODE_BIN=/tmp/opencode-v2.5.1-bin/opencode \
  node experiments/opencode-desktop/probe-server.mjs
```

### 2. Live Electron Desktop probe (`D1`–`D8`)

```bash
DISPLAY=:1 \
OPENCODE_DESKTOP_BIN=/tmp/opencode-v2.5.1-desktop/opt/OpenCode/ai.opencode \
OPENCODE_BIN=/tmp/opencode-v2.5.1-bin/opencode \
  node experiments/opencode-desktop/probe-desktop.mjs
```

If running on a headless Linux box without an active X11 session, wrap the command with `xvfb-run -a`.

## Teardown & Cleanup

Both scripts trap `finally` to send `SIGTERM` (then `SIGKILL`) to any spawned Electron Desktop and `opencode-cli serve --service` processes and remove their `mktemp` scratch directories (`/tmp/agent-wake-oc-server-*`, `/tmp/agent-wake-oc-desktop-*`).

To verify nothing was left behind after an interrupted run:

```bash
pgrep -af 'ai\.opencode|opencode.*serve --service' || true
rm -rf /tmp/agent-wake-oc-server-* /tmp/agent-wake-oc-desktop-*
```

To remove the optional `/tmp` downloads:

```bash
rm -rf /tmp/opencode-v2.5.1-bin /tmp/opencode-v2.5.1-desktop /tmp/opencode-desktop-2.5.1.deb
```
