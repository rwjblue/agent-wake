#!/usr/bin/env python3
"""Minimal local-only file-queue sidecar for manual Antigravity Desktop App testing.

Watches `$ANTIGRAVITY_EXECUTABLE_DATA_DIR/queue.jsonl` for appended JSON objects:
  {
    "id": "unique-event-id",
    "conversation_id": "<target-uuid>",
    "mode": "default" | "as-user",
    "content": "synthetic wake marker",
    "title": "Optional title (default mode only)",
    "model": "Optional tier or model id (as-user mode only)",
    "require_idle": true,
    "allow_archived": false
  }

Writes one result JSON line per processed event to `results.jsonl` and persists
processed event IDs in `seen.json` to prevent duplicate delivery across sidecar
restarts.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

DATA_DIR = Path(os.environ["ANTIGRAVITY_EXECUTABLE_DATA_DIR"])
LS_ADDR = os.environ["ANTIGRAVITY_LS_ADDRESS"]
CSRF = os.environ["ANTIGRAVITY_CSRF_TOKEN"]
AGENTAPI = shutil.which("agentapi") or os.environ.get("ANTIGRAVITY_AGENTAPI_EXE", "")

QUEUE_FILE = DATA_DIR / "queue.jsonl"
RESULTS_FILE = DATA_DIR / "results.jsonl"
SEEN_FILE = DATA_DIR / "seen.json"
READY_FILE = DATA_DIR / "ready.json"


def get_conversation(conversation_id: str) -> dict:
    req = urllib.request.Request(
        f"http://{LS_ADDR}/product.v1.ConversationService/GetConversation",
        data=json.dumps({"conversationId": conversation_id}).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": CSRF,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return {"status": resp.status, "body": json.loads(resp.read().decode("utf-8"))}
    except urllib.error.HTTPError as exc:
        return {"status": exc.code, "body": exc.read().decode("utf-8", errors="replace")}


def load_seen() -> set[str]:
    if not SEEN_FILE.exists():
        return set()
    try:
        return set(json.loads(SEEN_FILE.read_text(encoding="utf-8")))
    except (OSError, json.JSONDecodeError):
        return set()


def save_seen(seen: set[str]) -> None:
    tmp = SEEN_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(sorted(seen), indent=2), encoding="utf-8")
    tmp.replace(SEEN_FILE)


def append_result(record: dict) -> None:
    with RESULTS_FILE.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\n")


def handle_event(event: dict, seen: set[str]) -> None:
    event_id = str(event.get("id", "")).strip()
    conversation_id = str(event.get("conversation_id", "")).strip()
    mode = str(event.get("mode", "default")).strip()
    content = str(event.get("content", ""))
    require_idle = bool(event.get("require_idle", True))
    allow_archived = bool(event.get("allow_archived", False))

    base = {
        "ts": time.time(),
        "id": event_id,
        "conversation_id": conversation_id,
        "mode": mode,
    }
    if not event_id or not conversation_id:
        append_result({**base, "outcome": "rejected", "reason": "missing id or conversation_id"})
        return
    if event_id in seen:
        append_result({**base, "outcome": "skipped_duplicate"})
        return

    preflight = get_conversation(conversation_id)
    if preflight["status"] != 200 or not isinstance(preflight["body"], dict):
        append_result({**base, "outcome": "rejected_missing", "preflight": preflight})
        return

    conv = preflight["body"]
    archived = bool((conv.get("annotations") or {}).get("archived", False))
    run_state = (conv.get("state") or {}).get("runState", "UNKNOWN")

    if archived and not allow_archived:
        append_result({**base, "outcome": "rejected_archived", "run_state": run_state})
        return
    if require_idle and run_state != "RUN_STATE_IDLE":
        append_result({**base, "outcome": "deferred_busy", "run_state": run_state})
        return

    cmd = [AGENTAPI, "send-message"]
    if mode == "as-user":
        cmd.append("--as-user")
        if event.get("model"):
            cmd.append(f"--model={event['model']}")
    elif mode == "default":
        if event.get("title"):
            cmd.append(f"--title={event['title']}")
    else:
        append_result({**base, "outcome": "rejected", "reason": f"unknown mode: {mode}"})
        return
    cmd.extend([conversation_id, content])

    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
    if proc.returncode == 0:
        seen.add(event_id)
        save_seen(seen)
    append_result({
        **base,
        "outcome": "sent" if proc.returncode == 0 else "error",
        "run_state_before": run_state,
        "rc": proc.returncode,
        "stdout": proc.stdout.strip(),
        "stderr": proc.stderr.strip(),
    })


def main() -> int:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    QUEUE_FILE.touch(exist_ok=True)
    READY_FILE.write_text(json.dumps({
        "pid": os.getpid(),
        "ls_version": os.environ.get("ANTIGRAVITY_LS_VERSION"),
        "started_at": time.time(),
    }, indent=2), encoding="utf-8")

    seen = load_seen()
    offset = 0
    while True:
        try:
            with QUEUE_FILE.open("r", encoding="utf-8") as fh:
                fh.seek(offset)
                while True:
                    line = fh.readline()
                    if not line:
                        break
                    offset = fh.tell()
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError as exc:
                        append_result({"ts": time.time(), "outcome": "parse_error", "error": str(exc)})
                        continue
                    handle_event(event, seen)
        except OSError as exc:
            print(f"queue read error: {exc}", file=sys.stderr, flush=True)
        time.sleep(0.5)


if __name__ == "__main__":
    raise SystemExit(main())
