#!/usr/bin/env python3
"""
Exploratory PTY fixture probe for stock interactive `codex` TUI.

IMPORTANT (B19 separation of fixture setup vs wake transport):
  - Issue #12 forbids keystroke-driven wake transports.
  - The wake transport exercised here is strictly zero-keystroke (`codex queue`
    over the daemon Unix socket / SQLite).
  - However, sub-probe 5b writes terminal bytes to the PTY master solely to
    simulate a human operator typing an unsent composer draft and later pressing
    Enter (test fixture setup/control). Because this script injects PTY input
    for fixture control, it is classified as an exploratory PTY fixture check
    rather than a strict zero-keystroke compliance probe; see `docs/clients/codex.md`
    Section 9 for the manual operator check and `experiments/codex/probe.mjs`
    for the strict zero-keystroke suite.

Sub-probes:
  5a) Default stock `codex` launch (`daemon_auto_start = true`) — checks whether
      stock `codex` auto-starts the shared background daemon socket under a
      disposable CODEX_HOME (zero PTY keystrokes).
  5b) Unsent composer draft (PTY fixture input simulates human typing) — types
      a draft into the live TUI composer without submitting, triggers an
      external `codex queue` wake on the exact active thread, verifies whether
      the wake runs immediately and whether the unsent draft remains intact in
      the composer afterward.
  5c) Embedded `--no-daemon` stock TUI — runs with no daemon socket, executes
      external `codex queue` against the saved thread UUID, and observes whether
      `QueuedItemService::watch_external_messages` (10s SQLite poll) wakes the
      idle embedded TUI thread (zero PTY keystrokes).
"""

import fcntl
import http.server
import json
import os
import pty
import select
import shutil
import signal
import sqlite3
import struct
import subprocess
import sys
import tempfile
import termios
import threading
import time
from pathlib import Path

CODEX_BIN = os.environ.get("CODEX_BIN", "codex")


class MockResponsesServer:
    def __init__(self):
        self.requests = []
        self._lock = threading.Lock()
        self._seq = 0
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_GET(self):
                if "/models" in self.path:
                    payload = json.dumps({"models": []}).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                else:
                    self.send_response(404)
                    self.end_headers()

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                try:
                    body = json.loads(raw.decode("utf-8"))
                except Exception:
                    body = {}
                user_texts = []
                for item in body.get("input", []):
                    if item.get("type") == "message" and item.get("role") == "user":
                        for part in item.get("content", []):
                            if isinstance(part.get("text"), str):
                                user_texts.append(part["text"])
                last_user = user_texts[-1] if user_texts else ""
                with parent._lock:
                    parent._seq += 1
                    seq = parent._seq
                    parent.requests.append(
                        {
                            "seq": seq,
                            "atMs": int(time.time() * 1000),
                            "lastUser": last_user,
                            "userTexts": user_texts,
                        }
                    )
                resp_id = f"resp_pty_{seq}"
                events = [
                    {"type": "response.created", "response": {"id": resp_id}},
                    {
                        "type": "response.output_item.done",
                        "item": {
                            "type": "message",
                            "role": "assistant",
                            "id": f"msg_pty_{seq}",
                            "content": [{"type": "output_text", "text": f"PTY_ACK:{last_user}"}],
                        },
                    },
                    {
                        "type": "response.completed",
                        "response": {
                            "id": resp_id,
                            "usage": {
                                "input_tokens": 1,
                                "input_tokens_details": None,
                                "output_tokens": 1,
                                "output_tokens_details": None,
                                "total_tokens": 2,
                            },
                        },
                    },
                ]
                sse = "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events).encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.end_headers()
                self.wfile.write(sse)
                self.wfile.flush()

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._server.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}/v1"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def snapshot(self):
        with self._lock:
            return list(self.requests)

    def wait_for_user_text(self, needle, timeout_s=15.0):
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            for r in self.snapshot():
                if needle in r["lastUser"]:
                    return r
            time.sleep(0.1)
        return None

    def close(self):
        self._server.shutdown()
        self._server.server_close()


def init_workspace(path: Path):
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=path, check=True)
    subprocess.run(["git", "config", "user.email", "probe@example.test"], cwd=path, check=True)
    subprocess.run(["git", "config", "user.name", "Probe"], cwd=path, check=True)
    (path / "README.md").write_text("# disposable pty workspace\n")
    subprocess.run(["git", "add", "README.md"], cwd=path, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=path, check=True)


def write_config(codex_home: Path, workspace: Path, base_url: str):
    codex_home.mkdir(parents=True, exist_ok=True)
    ws_str = str(workspace.resolve())
    toml = f"""
model = "mock-model"
model_provider = "mock_provider"
approval_policy = "on-request"
sandbox_mode = "read-only"
check_for_update_on_startup = false

[features]
enable_request_compression = false

[projects."{ws_str}"]
trust_level = "trusted"

[model_providers.mock_provider]
name = "Local Mock Responses Provider"
base_url = "{base_url}"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = false
request_max_retries = 0
stream_max_retries = 0
""".lstrip()
    (codex_home / "config.toml").write_text(toml)


def make_env(codex_home: Path):
    env = dict(os.environ)
    env["CODEX_HOME"] = str(codex_home)
    env["TERM"] = "xterm-256color"
    env.pop("OPENAI_API_KEY", None)
    env.pop("CODEX_API_KEY", None)
    return env


def latest_thread_id_from_sqlite(codex_home: Path):
    dbs = sorted(codex_home.glob("state_*.sqlite"))
    if not dbs:
        return None
    con = sqlite3.connect(f"file:{dbs[-1]}?mode=ro", uri=True)
    try:
        row = con.execute("SELECT id FROM threads ORDER BY created_at DESC LIMIT 1").fetchone()
        return row[0] if row else None
    finally:
        con.close()


class PtyProc:
    def __init__(self, args, cwd, env):
        master, slave = pty.openpty()
        winsize = struct.pack("HHHH", 40, 120, 0, 0)
        fcntl.ioctl(slave, termios.TIOCSWINSZ, winsize)
        self.master = master
        self.proc = subprocess.Popen(
            args,
            cwd=cwd,
            env=env,
            stdin=slave,
            stdout=slave,
            stderr=slave,
            start_new_session=True,
        )
        os.close(slave)
        self.output = bytearray()
        self._stop = False
        self._reader = threading.Thread(target=self._read_loop, daemon=True)
        self._reader.start()

    def _read_loop(self):
        while not self._stop:
            try:
                r, _, _ = select.select([self.master], [], [], 0.1)
                if not r:
                    continue
                chunk = os.read(self.master, 8192)
                if not chunk:
                    break
                self.output.extend(chunk)
                # Reply to DSR cursor position queries (`ESC [ 6 n`) so ratatui/crossterm doesn't stall
                if b"\x1b[6n" in chunk:
                    try:
                        os.write(self.master, b"\x1b[1;1R")
                    except OSError:
                        pass
            except OSError:
                break

    def write(self, data: bytes):
        os.write(self.master, data)

    def close(self):
        self._stop = True
        if self.proc.poll() is None:
            try:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
        try:
            os.close(self.master)
        except OSError:
            pass


def run_pty_probes():
    # Use a writable directory outside /tmp if possible? Wait: daemon works in /tmp too except PATH aliases warning.
    # Let's check using a short temp dir under /tmp AND check if daemon auto-starts!
    root = Path(tempfile.mkdtemp(prefix="aw-pty-"))
    mock = MockResponsesServer()
    results = {}
    try:
        # 5a + 5b: Default stock `codex` TUI launch (tests daemon_auto_start + unsent draft preservation!)
        home_default = root / "h_def"
        ws_default = root / "ws_def"
        init_workspace(ws_default)
        write_config(home_default, ws_default, mock.base_url)
        env_default = make_env(home_default)
        sock_default = home_default / "app-server-control" / "app-server-control.sock"

        tui_def = PtyProc([CODEX_BIN, "--no-alt-screen", "SEED_STOCK_DEFAULT"], ws_default, env_default)
        try:
            seed_req = mock.wait_for_user_text("SEED_STOCK_DEFAULT", timeout_s=20.0)
            time.sleep(0.8)
            daemon_auto_started = sock_default.exists()
            thread_a = latest_thread_id_from_sqlite(home_default)
            results["stockDefaultTui"] = {
                "seedTurnCompleted": seed_req is not None,
                "daemonSocketAutoStarted": daemon_auto_started,
                "threadId": thread_a,
                "tuiStillRunning": tui_def.proc.poll() is None,
            }

            if seed_req and thread_a:
                # 5b: Type an UNSENT draft into the TUI composer without pressing Enter
                tui_def.write(b"UNSENT_USER_DRAFT_XYZ")
                time.sleep(0.5)
                draft_sent_before_wake = any("UNSENT_USER_DRAFT_XYZ" in r["lastUser"] for r in mock.snapshot())

                # Trigger external wake via stock `codex queue`
                q = subprocess.run(
                    [CODEX_BIN, "queue", "--thread", thread_a, "--message", "EXTERNAL_WAKE_WITH_DRAFT"],
                    cwd=ws_default,
                    env=env_default,
                    capture_output=True,
                    text=True,
                    timeout=20,
                )
                wake_req = mock.wait_for_user_text("EXTERNAL_WAKE_WITH_DRAFT", timeout_s=15.0)
                time.sleep(0.6)
                draft_sent_during_wake = any("UNSENT_USER_DRAFT_XYZ" in r["lastUser"] for r in mock.snapshot())

                # Now press Enter to verify the unsent draft was preserved intact in the composer!
                tui_def.write(b"\r")
                draft_after_enter = mock.wait_for_user_text("UNSENT_USER_DRAFT_XYZ", timeout_s=10.0)
                results["unsentComposerDraft"] = {
                    "queueExitCode": q.returncode,
                    "queueStdout": q.stdout.strip(),
                    "draftSentBeforeWake": draft_sent_before_wake,
                    "externalWakeRanImmediatelyDespiteDraft": wake_req is not None,
                    "draftAccidentlySentDuringWake": draft_sent_during_wake,
                    "draftPreservedAndSubmittedOnLaterEnter": draft_after_enter is not None,
                    "draftSubmittedExactText": draft_after_enter["lastUser"] if draft_after_enter else None,
                }
        finally:
            tui_def.close()
            # Stop any auto-started managed daemon for h_def!
            subprocess.run(
                [CODEX_BIN, "app-server", "daemon", "stop"],
                cwd=ws_default,
                env=env_default,
                capture_output=True,
                timeout=15,
            )

        # 5c: Embedded `--no-daemon` stock TUI + external `codex queue` (10s SQLite watcher test!)
        home_nod = root / "h_nod"
        ws_nod = root / "ws_nod"
        init_workspace(ws_nod)
        write_config(home_nod, ws_nod, mock.base_url)
        env_nod = make_env(home_nod)
        sock_nod = home_nod / "app-server-control" / "app-server-control.sock"

        tui_nod = PtyProc(
            [CODEX_BIN, "--no-daemon", "--no-alt-screen", "SEED_EMBEDDED_NODAEMON"],
            ws_nod,
            env_nod,
        )
        try:
            seed_nod = mock.wait_for_user_text("SEED_EMBEDDED_NODAEMON", timeout_s=20.0)
            time.sleep(0.8)
            thread_nod = latest_thread_id_from_sqlite(home_nod)
            sock_absent = not sock_nod.exists()

            q_nod = None
            wake_nod = None
            elapsed_s = None
            if seed_nod and thread_nod:
                t0 = time.time()
                q_nod = subprocess.run(
                    [CODEX_BIN, "queue", "--thread", thread_nod, "--message", "EMBEDDED_SQLITE_WATCH_WAKE"],
                    cwd=ws_nod,
                    env=env_nod,
                    capture_output=True,
                    text=True,
                    timeout=20,
                )
                wake_nod = mock.wait_for_user_text("EMBEDDED_SQLITE_WATCH_WAKE", timeout_s=16.0)
                if wake_nod:
                    elapsed_s = round(time.time() - t0, 2)

            results["embeddedNoDaemonSqliteWatch"] = {
                "seedTurnCompleted": seed_nod is not None,
                "daemonSocketAbsent": sock_absent,
                "threadId": thread_nod,
                "queueExitCode": q_nod.returncode if q_nod else None,
                "queueStdout": q_nod.stdout.strip() if q_nod else None,
                "queueStderr": q_nod.stderr.strip() if q_nod else None,
                "embeddedTuiWokeViaSqliteWatcher": wake_nod is not None,
                "elapsedSecondsToWake": elapsed_s,
            }
        finally:
            tui_nod.close()

        print(json.dumps(results, indent=2))
        assert results["stockDefaultTui"]["seedTurnCompleted"] is True
        assert results["stockDefaultTui"]["daemonSocketAutoStarted"] is True
        assert results["unsentComposerDraft"]["draftSentBeforeWake"] is False
        assert results["unsentComposerDraft"]["externalWakeRanImmediatelyDespiteDraft"] is True
        assert results["unsentComposerDraft"]["draftAccidentlySentDuringWake"] is False
        assert results["unsentComposerDraft"]["draftPreservedAndSubmittedOnLaterEnter"] is True
        assert results["unsentComposerDraft"]["draftSubmittedExactText"] == "UNSENT_USER_DRAFT_XYZ"
        assert results["embeddedNoDaemonSqliteWatch"]["daemonSocketAbsent"] is True
        assert results["embeddedNoDaemonSqliteWatch"]["embeddedTuiWokeViaSqliteWatcher"] is True
    finally:
        mock.close()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    run_pty_probes()
