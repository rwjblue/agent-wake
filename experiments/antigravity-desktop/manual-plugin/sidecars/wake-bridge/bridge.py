#!/usr/bin/env python3
"""EXPLORATORY MANUAL TEST HARNESS ONLY — DO NOT ADOPT AS A PRODUCTION DELIVERY LOOP.

Minimal local-only file-queue sidecar for operator-driven Antigravity Desktop
App verification in an isolated profile with approved spend.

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

Safety & state semantics (harness only):
  - Holds an exclusive OS file lock (`bridge.lock`) so concurrent sidecar
    double-spawns exit cleanly instead of racing on `queue.jsonl`.
  - Persists the exact byte cursor in `cursor.json` after every processed line
    (including `deferred_busy` and `rejected_*`) so restarts never re-read from
    offset 0 or replay previously deferred rows.
  - Records write-ahead dispatch attempts in `dispatched.json` before invoking
    `agentapi`, and reports `enqueued_unconfirmed` (`confirmed: false`) on exit
    code 0: `agentapi` exit 0 never proves delivery, turn start, or explicit ACK.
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

try:
    import fcntl
except ImportError:  # Windows fallback
    fcntl = None  # type: ignore[assignment]

DATA_DIR = Path(os.environ["ANTIGRAVITY_EXECUTABLE_DATA_DIR"])
LS_ADDR = os.environ["ANTIGRAVITY_LS_ADDRESS"]
CSRF = os.environ["ANTIGRAVITY_CSRF_TOKEN"]
AGENTAPI = shutil.which("agentapi") or os.environ.get("ANTIGRAVITY_AGENTAPI_EXE", "")

LOCK_FILE = DATA_DIR / "bridge.lock"
QUEUE_FILE = DATA_DIR / "queue.jsonl"
CURSOR_FILE = DATA_DIR / "cursor.json"
RESULTS_FILE = DATA_DIR / "results.jsonl"
DISPATCHED_FILE = DATA_DIR / "dispatched.json"
READY_FILE = DATA_DIR / "ready.json"


def acquire_single_flight_lock():
    """Hold an exclusive lock for the lifetime of the bridge process."""
    fh = LOCK_FILE.open("a+", encoding="utf-8")
    if fcntl is not None:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            fh.close()
            return None
    fh.seek(0)
    fh.truncate()
    fh.write(f"{os.getpid()}\n")
    fh.flush()
    return fh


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


def load_json_dict(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def save_json_atomic(path: Path, data: dict) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")
    tmp.replace(path)


def load_cursor() -> int:
    file_size = QUEUE_FILE.stat().st_size if QUEUE_FILE.exists() else 0
    if not CURSOR_FILE.exists():
        # Fresh cursor: start at current EOF so pre-existing rows are not
        # replayed if cursor.json was removed, while a newly created empty file
        # starts at 0.
        save_json_atomic(CURSOR_FILE, {"offset": file_size})
        return file_size
    cur = load_json_dict(CURSOR_FILE)
    offset = int(cur.get("offset", file_size))
    if offset < 0 or offset > file_size:
        offset = file_size
        save_json_atomic(CURSOR_FILE, {"offset": offset})
    return offset


def save_cursor(offset: int) -> None:
    save_json_atomic(CURSOR_FILE, {"offset": offset})


def append_result(record: dict) -> None:
    with RESULTS_FILE.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\n")


def handle_event(event: dict, dispatched: dict) -> None:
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
        "confirmed": False,
    }
    if not event_id or not conversation_id:
        append_result({**base, "outcome": "rejected", "reason": "missing id or conversation_id"})
        return
    if event_id in dispatched:
        append_result({
            **base,
            "outcome": "skipped_duplicate_attempt",
            "prior_status": dispatched[event_id].get("status"),
        })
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

    # Write-ahead intent before crossing the host boundary so a crash or restart
    # never silently re-dispatches an uncertain attempt. Exit 0 records only
    # `enqueued_unconfirmed`, never delivery confirmation or explicit ACK.
    dispatched[event_id] = {"status": "attempt_started", "ts": time.time()}
    save_json_atomic(DISPATCHED_FILE, dispatched)

    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
    dispatched[event_id] = {
        "status": "enqueued_unconfirmed" if proc.returncode == 0 else "failed_rpc",
        "rc": proc.returncode,
        "ts": time.time(),
    }
    save_json_atomic(DISPATCHED_FILE, dispatched)

    append_result({
        **base,
        "outcome": "enqueued_unconfirmed" if proc.returncode == 0 else "error",
        "run_state_before": run_state,
        "rc": proc.returncode,
        "stdout": proc.stdout.strip(),
        "stderr": proc.stderr.strip(),
    })


def main() -> int:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    lock_fh = acquire_single_flight_lock()
    if lock_fh is None:
        print("another wake-bridge instance already holds bridge.lock; exiting", file=sys.stderr, flush=True)
        return 0

    QUEUE_FILE.touch(exist_ok=True)
    offset = load_cursor()
    dispatched = load_json_dict(DISPATCHED_FILE)

    READY_FILE.write_text(json.dumps({
        "pid": os.getpid(),
        "ls_version": os.environ.get("ANTIGRAVITY_LS_VERSION"),
        "started_at": time.time(),
        "cursor_offset": offset,
    }, indent=2), encoding="utf-8")

    try:
        while True:
            try:
                with QUEUE_FILE.open("r", encoding="utf-8") as fh:
                    fh.seek(offset)
                    while True:
                        line = fh.readline()
                        if not line:
                            break
                        next_offset = fh.tell()
                        raw = line.strip()
                        if raw:
                            try:
                                event = json.loads(raw)
                            except json.JSONDecodeError as exc:
                                append_result({"ts": time.time(), "outcome": "parse_error", "error": str(exc)})
                            else:
                                handle_event(event, dispatched)
                        # Persist cursor after every line (including deferred_busy
                        # and rejected_*) so restarts never replay prior rows.
                        offset = next_offset
                        save_cursor(offset)
            except OSError as exc:
                print(f"queue read error: {exc}", file=sys.stderr, flush=True)
            time.sleep(0.5)
    finally:
        lock_fh.close()


if __name__ == "__main__":
    raise SystemExit(main())
