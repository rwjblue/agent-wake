# Antigravity Desktop App Wake Probes

Repeatable, local-only probes supporting the engineering investigation in
[`docs/clients/antigravity-desktop.md`](../../docs/clients/antigravity-desktop.md).

## Safety

- **No live profile mutation:** The automated headless probe runs against a
  fresh `mktemp -d` `HOME` directory and deletes it on exit.
- **Ships disabled:** The manual signed-in plugin sets `"disabled": true` in
  `plugin.json` so copying it never starts a background process until you
  explicitly enable it inside an isolated profile.
- **Documented interfaces only:** Probes use only Antigravity's documented
  sidecar IPC (`sidecar.json`, `agentapi`, and `product.v1.ConversationService`
  from inside a managed sidecar). No private daemon discovery files, network
  listeners, simulated typing, or transcript edits are used.
- **Exploratory harness only:** Do **not** adopt `manual-plugin/sidecars/wake-bridge/bridge.py`
  as a production delivery loop; it is a one-shot manual verification harness,
  not an implementation of Agent Wake's durable store, lease, or ACK contract.

---

## Mode 1: Automated Headless Probe (Linux x64, No Sign-In Required)

Verifies `language_server agentapi` CLI flags, global vs plugin sidecar default
enablement, IPC routing to target conversation A (control B untouched), behavior
on missing/deleted/archived targets, and post-relaunch targeting of saved A
against an explicit post-restart pre-send baseline. Because no Google account is
signed in, executor invocation is attempted and stops at model construction;
signed-in LLM execution and GUI behavior are not exercised by this probe.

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
directory (sidecar logs, `events/`, `brain/.system_generated/messages/`).

### Teardown (Mode 1)

Temporary `HOME` directories are removed automatically on exit unless
`--keep-home` was passed. To remove the downloaded app binary as well:

```bash
rm -rf /tmp/antigravity-app
```

---

## Mode 2: Manual Signed-In Desktop Probe (macOS / Linux / Windows)

Use this mode on a signed-in desktop machine to verify the live GUI and LLM
scenarios that cannot run without a Google account: real model turn completion
correlated with a hook/request marker, UI focus staying on B while waking A,
attribution rendering, unsent composer draft preservation in A, pending tool
approval, active-turn `Stop`, sidecar restart/duplication with no deferred-row
replay, and `/schedule` timer survival across App quit and reopen.

### Prerequisites (required)

- **Isolated / disposable profile:** Run with a dedicated disposable profile
  (e.g., `AGY_HOME=/tmp/agy-manual-test` launched with `HOME="$AGY_HOME"` on
  macOS/Linux). Never run exploratory probes against your primary live profile.
- **Approved spend:** Signed-in turns invoke real hosted models; confirm spend
  is approved before running `M1`–`M8`.

### Install (isolated profile)

```bash
export AGY_HOME="/tmp/agy-manual-test"
mkdir -p "${AGY_HOME}/.gemini/config/plugins"
cp -R experiments/antigravity-desktop/manual-plugin \
  "${AGY_HOME}/.gemini/config/plugins/wake-probe"
```

Launch Antigravity Desktop App with `HOME="${AGY_HOME}"`, sign into the test
account, open **Customizations / Plugins**, and enable **Agent Wake Desktop
Probe** (`wake-probe`). Confirm the sidecar is up:

```bash
cat "${AGY_HOME}/.gemini/antigravity/sidecar_data/wake-probe/wake-bridge/data/ready.json"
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

# Manual operator-only negative check: bypass preflight idle guard to observe
# upstream #2397 mid-turn behavior (never enable in a production adapter)
./experiments/antigravity-desktop/send-manual-event.sh \
  "<CONV_A_UUID>" "WAKE_PROBE_BUSY_003" default --force-busy
```

The harness records `"outcome": "enqueued_unconfirmed"` (`"confirmed": false`) on
exit `0` — exit `0` only proves enqueueing, never model execution or explicit
ACK. Follow the full checklist and expected evidence in
[`docs/clients/antigravity-desktop.md#manual-local-verification-protocol-signed-in-desktop-app`](../../docs/clients/antigravity-desktop.md#manual-local-verification-protocol-signed-in-desktop-app).

### Teardown (Mode 2)

1. Disable **Agent Wake Desktop Probe** (`wake-probe`) in Antigravity's
   **Customizations / Plugins** page (stops the sidecar live) and quit the app.
2. Delete the isolated profile directory:

```bash
rm -rf "${AGY_HOME}"
```
