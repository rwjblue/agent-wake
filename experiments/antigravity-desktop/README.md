# Antigravity Desktop App Wake Probes

Repeatable, local-only probes supporting the engineering investigation in
[`docs/clients/antigravity-desktop.md`](../../docs/clients/antigravity-desktop.md).

## Safety

- **No live profile mutation:** The automated headless probe runs against fresh
  `mktemp -d` `HOME` directories and deletes them on exit.
- **Ships disabled:** The manual signed-in plugin sets `"disabled": true` in
  `plugin.json` so copying it never starts a background process until you
  explicitly enable it in Antigravity's Plugins UI or in a disposable profile.
- **No network listeners, simulated typing, or transcript edits:** All probes
  use Antigravity's documented sidecar IPC (`agentapi` and
  `product.v1.ConversationService`) and local files only.

---

## Mode 1: Automated Headless Probe (Linux x64, No Sign-In Required)

Verifies `language_server agentapi` CLI flags, global vs plugin sidecar default
enablement, routing to target conversation A (control B untouched), behavior on
missing/deleted/archived targets, exact saved-conversation targeting across full
App quit and relaunch, and non-sidecar `daemon/hub_*.json` behavior.

### Prerequisites

- Linux x64 with `python3` (3.10+) and `xvfb-run`
- Extracted Antigravity Desktop App binary (tested with v2.41.1,
  `2.41.1-6030960702128128`):

```bash
mkdir -p /tmp/antigravity-app
curl -fsSL "https://storage.googleapis.com/antigravity-public/antigravity-hub/2.41.1-6030960702128128/linux-x64/Antigravity.tar.gz" \
  | tar -xz -C /tmp/antigravity-app
```

### Run

```bash
chmod +x experiments/antigravity-desktop/run-headless-probe.sh
./experiments/antigravity-desktop/run-headless-probe.sh \
  --app-bin /tmp/antigravity-app/Antigravity-x64/antigravity
```

Pass `--keep-home` if you want to inspect the generated disposable `HOME`
directories (sidecar logs, `events/`, `brain/.system_generated/messages/`).

### Teardown (Mode 1)

Temporary `HOME` directories are removed automatically on exit unless
`--keep-home` was passed. To remove the downloaded app binary as well:

```bash
rm -rf /tmp/antigravity-app
```

---

## Mode 2: Manual Signed-In Desktop Probe (macOS / Linux / Windows)

Use this mode on a signed-in desktop machine to verify the live GUI and LLM
scenarios that cannot run without a Google account: UI focus staying on B while
waking A, attribution rendering, unsent composer draft preservation in A,
pending tool approval, active-turn `Stop`, and `/schedule` timer survival across
App quit and reopen.

### Install (disposable profile recommended)

If possible, test with a disposable profile (`HOME=/tmp/agy-manual-test` on
Linux/macOS) or copy the plugin into `~/.gemini/config/plugins/wake-probe` and
remove it during teardown:

```bash
mkdir -p "${AGY_HOME:-$HOME}/.gemini/config/plugins"
cp -R experiments/antigravity-desktop/manual-plugin \
  "${AGY_HOME:-$HOME}/.gemini/config/plugins/wake-probe"
```

Then open Antigravity Desktop App, go to **Customizations / Plugins**, and
enable **Agent Wake Desktop Probe** (`wake-probe`). Confirm the sidecar is up:

```bash
cat "${AGY_HOME:-$HOME}/.gemini/antigravity/sidecar_data/wake-probe/wake-bridge/data/ready.json"
```

### Trigger synthetic events

Find conversation A's UUID from the conversation's shell (`echo $ANTIGRAVITY_CONVERSATION_ID`)
or via the Conversations API (`ListConversations`), focus conversation **B**, and
enqueue a synthetic wake marker targeting **A**:

```bash
# Default sidecar message (sender: "system", titled)
./experiments/antigravity-desktop/send-manual-event.sh \
  "<CONV_A_UUID>" "WAKE_PROBE_DEFAULT_001" default

# User-attributed wake (sender: "user")
./experiments/antigravity-desktop/send-manual-event.sh \
  "<CONV_A_UUID>" "WAKE_PROBE_AS_USER_002" as-user

# Optional: test busy-turn injection (overrides preflight idle guard)
./experiments/antigravity-desktop/send-manual-event.sh \
  "<CONV_A_UUID>" "WAKE_PROBE_BUSY_003" default --force-busy
```

Follow the full checklist and expected evidence in
[`docs/clients/antigravity-desktop.md#manual-local-verification-protocol-signed-in-desktop-app`](../../docs/clients/antigravity-desktop.md#manual-local-verification-protocol-signed-in-desktop-app).

### Teardown (Mode 2)

1. Disable **Agent Wake Desktop Probe** (`wake-probe`) in Antigravity's
   **Customizations / Plugins** page (stops the sidecar live).
2. Remove the plugin and its runtime state:

```bash
rm -rf \
  "${AGY_HOME:-$HOME}/.gemini/config/plugins/wake-probe" \
  "${AGY_HOME:-$HOME}/.gemini/antigravity/sidecar_data/wake-probe"
```

3. Delete synthetic test conversations A and B from Antigravity's sidebar.
