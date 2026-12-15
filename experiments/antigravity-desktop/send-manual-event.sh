#!/usr/bin/env bash
set -euo pipefail

# Enqueue a synthetic wake event for the manual-plugin sidecar (`wake-probe/wake-bridge`)
# and print the resulting record from results.jsonl.
#
# Usage:
#   ./send-manual-event.sh <conversation-uuid> <marker-text> [default|as-user] [--force-busy]
#
# Override the Antigravity home directory via AGY_HOME (defaults to $HOME).

if [[ $# -lt 2 ]]; then
  echo "usage: $0 <conversation-uuid> <marker-text> [default|as-user] [--force-busy]" >&2
  exit 2
fi

CONV_ID="$1"
MARKER="$2"
MODE="${3:-default}"
FORCE_BUSY="${4:-}"
AGY_HOME="${AGY_HOME:-$HOME}"

DATA_DIR="${AGY_HOME}/.gemini/antigravity/sidecar_data/wake-probe/wake-bridge/data"
QUEUE_FILE="${DATA_DIR}/queue.jsonl"
RESULTS_FILE="${DATA_DIR}/results.jsonl"

if [[ ! -d "${DATA_DIR}" ]]; then
  echo "error: sidecar data dir not found at ${DATA_DIR} (is wake-probe enabled and Antigravity running?)" >&2
  exit 1
fi

EVENT_ID="probe-$(date -u +%Y%m%dT%H%M%SZ)-$$"
REQUIRE_IDLE="true"
if [[ "${FORCE_BUSY}" == "--force-busy" ]]; then
  REQUIRE_IDLE="false"
fi

python3 - "${EVENT_ID}" "${CONV_ID}" "${MODE}" "${MARKER}" "${REQUIRE_IDLE}" "${QUEUE_FILE}" <<'PY'
import json, sys
event_id, conv_id, mode, marker, require_idle, queue_file = sys.argv[1:]
payload = {
    "id": event_id,
    "conversation_id": conv_id,
    "mode": mode,
    "content": marker,
    "require_idle": require_idle == "true",
    "allow_archived": False,
}
if mode == "default":
    payload["title"] = "Agent Wake Probe"
with open(queue_file, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(payload) + "\n")
print(f"enqueued {event_id} -> {conv_id} (mode={mode}, require_idle={payload['require_idle']})")
PY

for _ in $(seq 1 20); do
  if [[ -f "${RESULTS_FILE}" ]] && grep -q "\"id\": \"${EVENT_ID}\"" "${RESULTS_FILE}"; then
    grep "\"id\": \"${EVENT_ID}\"" "${RESULTS_FILE}" | tail -n 1
    exit 0
  fi
  sleep 0.5
done

echo "timed out waiting for result of ${EVENT_ID} in ${RESULTS_FILE}" >&2
exit 1
