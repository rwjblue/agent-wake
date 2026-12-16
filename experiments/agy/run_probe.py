#!/usr/bin/env python3
"""Repeatable capability probe for Antigravity CLI (agy).

Runs zero-credential, zero-spend experiments in disposable HOME directories
backed by a local mock Gemini SSE endpoint (mock_gemini.py). Never modifies
the user's real ~/.gemini profile and never edits conversation SQLite files.

Keystroke boundary (B19):
  - Wake transports NEVER send keystrokes (all wakes use POSIX FIFO / AF_UNIX
    waiter exit -> <SYSTEM_MESSAGE>, built-in `schedule`, `PreInvocation`
    hooks, or `--conversation <uuid>` CLI flags).
  - Interactive PTY test cases DO write simulated human operator input into
    the disposable test PTY (`_fixture_send_tui_input`, Esc, Enter, Ctrl-C)
    strictly for fixture setup and operator-action simulation (typing an unsent
    draft, triggering/dismissing a tool approval prompt, `/fork`, `/exit`).
    Because AW-02 specifies "never send keystrokes", those automated PTY
    interactions are simulated-operator fixture control rather than strict
    zero-keystroke runs; see docs/clients/agy.md for manual operator steps.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import pty
import random
import re
import select
import shutil
import signal
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import termios
import time
from pathlib import Path

ANSI_RE = re.compile(
    r"\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b[()][AB012]"
)
SCRIPT_DIR = Path(__file__).resolve().parent


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def resolve_agy(explicit: str | None) -> str:
    candidate = explicit or os.environ.get("AGY_BIN") or shutil.which("agy")
    if not candidate or not os.path.isfile(candidate):
        raise SystemExit(
            "agy binary not found. Pass --agy /path/to/agy, set AGY_BIN, or put agy on PATH."
        )
    return os.path.abspath(candidate)


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def flock_is_held(lock_path: Path) -> bool:
    if not lock_path.exists():
        return False
    fd = os.open(str(lock_path), os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    except BlockingIOError:
        return True
    finally:
        os.close(fd)


class ProbeEnv:
    """Isolated disposable HOME + workspace + mock Gemini server."""

    def __init__(self, agy_bin: str, allow_commands: list[str] | None = None):
        self.agy = agy_bin
        self.root = Path(tempfile.mkdtemp(prefix="agy-wake-probe-"))
        self.home = self.root / "home"
        self.ws = self.root / "workspace"
        self.mock_log = self.root / "mock.jsonl"
        self.mock_port_file = self.root / "mock.port"
        self.server_proc: subprocess.Popen | None = None
        self.port = 0

        (self.home / ".gemini/antigravity-cli/cache").mkdir(parents=True, exist_ok=True)
        (self.home / ".gemini/config").mkdir(parents=True, exist_ok=True)
        self.ws.mkdir(parents=True, exist_ok=True)

        settings: dict = {
            "modelProvider": "gemini",
            "altScreenMode": "never",
            "theme": "terminal",
            "toolPermission": "request-review",
            "trustedWorkspaces": [str(self.ws)],
        }
        if allow_commands:
            settings["permissions"] = {"allow": [f"command({c})" for c in allow_commands]}
        self.write_settings(settings)

        (self.home / ".gemini/antigravity-cli/cache/onboarding.json").write_text(
            json.dumps(
                {
                    "consumerOnboardingComplete": True,
                    "enterpriseOnboardingComplete": True,
                    "onboardingComplete": True,
                }
            ),
            encoding="utf-8",
        )

    def write_settings(self, settings: dict) -> None:
        (self.home / ".gemini/antigravity-cli/settings.json").write_text(
            json.dumps(settings, indent=2), encoding="utf-8"
        )

    def start(self) -> "ProbeEnv":
        self.server_proc = subprocess.Popen(
            [
                sys.executable,
                str(SCRIPT_DIR / "mock_gemini.py"),
                "--log",
                str(self.mock_log),
                "--port-file",
                str(self.mock_port_file),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.time() + 5.0
        while time.time() < deadline:
            if self.mock_port_file.exists() and self.mock_port_file.read_text().strip():
                self.port = int(self.mock_port_file.read_text().strip())
                return self
            time.sleep(0.05)
        raise RuntimeError("mock_gemini.py failed to bind a port")

    def cleanup(self) -> None:
        if self.server_proc and self.server_proc.poll() is None:
            self.server_proc.terminate()
            try:
                self.server_proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.server_proc.kill()
        shutil.rmtree(self.root, ignore_errors=True)

    def __enter__(self) -> "ProbeEnv":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.cleanup()

    def env(self) -> dict[str, str]:
        e = os.environ.copy()
        e.update(
            {
                "HOME": str(self.home),
                "TERM": "xterm-256color",
                "GEMINI_API_KEY": "synthetic-local-key",
                "GOOGLE_GEMINI_BASE_URL": f"http://127.0.0.1:{self.port}",
            }
        )
        return e

    def run(self, args: list[str], timeout: float = 20.0) -> subprocess.CompletedProcess:
        return subprocess.run(
            [self.agy] + args,
            cwd=str(self.ws),
            env=self.env(),
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def open_tui(self, args: list[str]) -> tuple[subprocess.Popen, int]:
        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 140, 0, 0))
        proc = subprocess.Popen(
            [self.agy] + args,
            stdin=slave,
            stdout=slave,
            stderr=slave,
            cwd=str(self.ws),
            env=self.env(),
            close_fds=True,
        )
        os.close(slave)
        return proc, master

    @staticmethod
    def drain(master: int, duration: float) -> str:
        buf = bytearray()
        end = time.time() + duration
        while time.time() < end:
            ready, _, _ = select.select([master], [], [], 0.08)
            if ready:
                try:
                    chunk = os.read(master, 4096)
                    if not chunk:
                        break
                    buf.extend(chunk)
                except OSError:
                    break
        return buf.decode("utf-8", errors="replace")

    @staticmethod
    def _fixture_send_tui_input(master: int, text: str, press_enter: bool = False) -> None:
        """Simulated human operator input for disposable PTY test fixtures ONLY.

        NEVER used as a wake transport; exists solely to simulate human actions
        (typing a draft, triggering/canceling an approval prompt, /fork, /exit).
        """
        for ch in text:
            os.write(master, ch.encode("utf-8"))
            time.sleep(0.008)
        if press_enter:
            time.sleep(0.1)
            os.write(master, b"\r")

    @classmethod
    def close_tui(cls, proc: subprocess.Popen, master: int) -> None:
        try:
            os.write(master, b"\x03\x03")
        except OSError:
            pass
        cls.drain(master, 0.8)
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
        try:
            os.close(master)
        except OSError:
            pass

    def mock_records(self, since: int = 0) -> list[dict]:
        if not self.mock_log.exists():
            return []
        lines = self.mock_log.read_text(encoding="utf-8").splitlines()
        return [json.loads(line) for line in lines[since:]]

    def mock_count(self) -> int:
        return len(self.mock_records())

    def db_stat(self, cid: str) -> tuple[int, int]:
        st = (self.home / f".gemini/antigravity-cli/conversations/{cid}.db").stat()
        return st.st_size, st.st_mtime_ns


def case_closed_resume(agy: str) -> dict:
    with ProbeEnv(agy) as pe:
        r_a = pe.run(["-p", "Init SESSION_A_ORIGIN", "--output-format", "json"])
        r_b = pe.run(["-p", "Init SESSION_B_ORIGIN", "--output-format", "json"])
        cid_a = json.loads(r_a.stdout)["conversation_id"]
        cid_b = json.loads(r_b.stdout)["conversation_id"]
        b_before = pe.db_stat(cid_b)

        unknown = pe.run(
            ["-p", "Hello", "--conversation", "00000000-0000-0000-0000-000000000000", "--output-format", "json"]
        )
        n0 = pe.mock_count()
        resumed = pe.run(
            ["-p", "Followup MARKER_RESUME_A", "--conversation", cid_a, "--output-format", "json"]
        )
        resumed_json = json.loads(resumed.stdout)
        reqs = pe.mock_records(n0)
        b_after = pe.db_stat(cid_b)

        ok = (
            unknown.returncode != 0
            and "not found" in (unknown.stdout + unknown.stderr).lower()
            and resumed.returncode == 0
            and resumed_json["conversation_id"] == cid_a
            and "SESSION_A_ORIGIN" in reqs[-1]["markers"]
            and "MARKER_RESUME_A" in reqs[-1]["markers"]
            and "SESSION_B_ORIGIN" not in reqs[-1]["markers"]
            and b_before == b_after
        )
        return {
            "passed": ok,
            "mode": "closed_headless_cli",
            "uses_pty_operator_input": False,
            "unknown_id_rc": unknown.returncode,
            "resumed_same_id": resumed_json["conversation_id"] == cid_a,
            "session_b_untouched": b_before == b_after,
            "server_restart_notice_injected": any(r.get("has_restart_notice") for r in reqs),
        }


def case_hooks_and_plugins(agy: str) -> dict:
    with ProbeEnv(agy, allow_commands=["echo"]) as pe:
        native_dir = pe.root / "native-plugin"
        (native_dir / "scripts").mkdir(parents=True)
        hook_log = pe.root / "hooks.jsonl"

        (native_dir / "plugin.json").write_text(
            json.dumps(
                {
                    "name": "wake-native-probe",
                    "version": "0.1.0",
                    "description": "Disposable native hook probe",
                }
            ),
            encoding="utf-8",
        )
        (native_dir / "scripts/hook.py").write_text(
            f"""#!/usr/bin/env python3
import json, os, sys
p = json.loads(sys.stdin.read() or "{{}}")
ev = p.get("hookEventName")
rec = {{
    "event": ev,
    "cid": p.get("conversationId"),
    "invocationNum": p.get("invocationNum"),
    "hasResult": "result" in p and bool(p.get("result")),
    "fullyIdle": p.get("fullyIdle"),
    "continuationActive": p.get("continuationActive"),
    "hasLsAddr": "ANTIGRAVITY_LS_ADDRESS" in os.environ,
    "hasCsrf": "ANTIGRAVITY_CSRF_TOKEN" in os.environ,
}}
with open({str(hook_log)!r}, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(rec) + "\\n")
if ev == "PreInvocation" and p.get("invocationNum") == 0 and "TRIGGER_STOP_CONT" in (p.get("lastUserInput") or ""):
    sys.stdout.write(json.dumps({{
        "injectSteps": [{{"systemMessage": {{
            "systemMessage": "HOOK_INJECTED_CONTEXT",
            "metadata": {{"user_markdown": "Wake context delivered"}}
        }}}}]
    }}))
elif ev == "Stop" and not p.get("continuationActive") and "TRIGGER_STOP_CONT" in (p.get("lastUserInput") or ""):
    sys.stdout.write(json.dumps({{"decision": "continue", "reason": "HOOK_STOP_CONTINUATION"}}))
else:
    sys.stdout.write("{{}}")
""",
            encoding="utf-8",
        )
        os.chmod(native_dir / "scripts/hook.py", 0o755)
        (native_dir / "hooks.json").write_text(
            json.dumps(
                {
                    "wake-native-probe": {
                        "SessionStart": [{"type": "command", "command": "python3 scripts/hook.py", "timeout": 10}],
                        "PreInvocation": [{"type": "command", "command": "python3 scripts/hook.py", "timeout": 10}],
                        "PostToolUse": [
                            {
                                "matcher": "run_command",
                                "hooks": [{"type": "command", "command": "python3 scripts/hook.py", "timeout": 10}],
                            }
                        ],
                        "Stop": [{"type": "command", "command": "python3 scripts/hook.py", "timeout": 10}],
                    }
                }
            ),
            encoding="utf-8",
        )

        # Also install an Agent Plugins 1.1.0 portable plugin to verify runtime behavior in stock agy.
        ap_dir = pe.root / "agent-plugins-1-1-probe"
        (ap_dir / ".antigravity-plugin").mkdir(parents=True)
        (ap_dir / "hooks").mkdir(parents=True)
        ap_log = pe.root / "ap11.log"
        (ap_dir / ".antigravity-plugin/plugin.json").write_text(
            json.dumps({"specVersion": "1.1.0", "name": "ap11-probe", "version": "0.1.0", "description": "1.1.0 probe"}),
            encoding="utf-8",
        )
        (ap_dir / "hooks/hooks.json").write_text(
            json.dumps(
                {
                    "hooks": {
                        "UserPromptSubmit": [
                            {"hooks": [{"type": "command", "command": f"echo FIRED >> {ap_log}"}]}
                        ]
                    }
                }
            ),
            encoding="utf-8",
        )

        val_native = pe.run(["plugin", "validate", "--strict", "--json", str(native_dir)])
        pe.run(["plugin", "install", str(native_dir)])
        val_ap = pe.run(["plugin", "validate", "--json", str(ap_dir)])
        pe.run(["plugin", "install", str(ap_dir)])

        r1 = pe.run(
            [
                "-p",
                'Run echo TOOL_CALL::run_command::{"CommandLine":"echo POST_TOOL_OK","WaitMsBeforeAsync":5000,"toolSummary":"echo"}',
                "--output-format",
                "json",
            ]
        )
        cid = json.loads(r1.stdout)["conversation_id"]
        hooks_after_new = [json.loads(l) for l in hook_log.read_text().splitlines()]

        n_res = pe.mock_count()
        pe.run(["-p", "Resume TRIGGER_STOP_CONT", "--conversation", cid, "--output-format", "json"])
        hooks_after_resume = [json.loads(l) for l in hook_log.read_text().splitlines()][len(hooks_after_new) :]
        reqs_resume = pe.mock_records(n_res)

        session_start_on_new = sum(1 for h in hooks_after_new if h["event"] == "SessionStart")
        session_start_on_resume = sum(1 for h in hooks_after_resume if h["event"] == "SessionStart")
        post_tool_has_result = any(h["event"] == "PostToolUse" and h["hasResult"] for h in hooks_after_new)
        stop_continued = any(h["event"] == "Stop" and h["continuationActive"] for h in hooks_after_resume)
        injected_seen = any("HOOK_INJECTED_CONTEXT" in r["markers"] for r in reqs_resume)
        ls_env_exposed = any(h["hasLsAddr"] or h["hasCsrf"] for h in hooks_after_new)
        ap11_fired = ap_log.exists() and bool(ap_log.read_text().strip())

        ok = (
            val_native.returncode == 0
            and val_ap.returncode == 0
            and session_start_on_new == 1
            and session_start_on_resume == 0
            and post_tool_has_result
            and injected_seen
            and stop_continued
            and not ls_env_exposed
            and not ap11_fired
        )
        return {
            "passed": ok,
            "mode": "native_plugin_hooks",
            "uses_pty_operator_input": False,
            "session_start_on_new": session_start_on_new,
            "session_start_on_resume": session_start_on_resume,
            "pre_invocation_injected": injected_seen,
            "post_tool_use_has_result": post_tool_has_result,
            "stop_continuation_fired": stop_continued,
            "hook_has_ls_env": ls_env_exposed,
            "agent_plugins_1_1_hook_fired": ap11_fired,
        }


def case_passive_statusline(agy: str) -> dict:
    with ProbeEnv(agy) as pe:
        sl_log = pe.root / "statusline.jsonl"
        sl_script = pe.root / "sl.py"
        sl_script.write_text(
            f"""#!/usr/bin/env python3
import json, sys, time
p = json.loads(sys.stdin.read() or "{{}}")
with open({str(sl_log)!r}, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"ts": round(time.time(), 3), "cid": p.get("session_id")}}) + "\\n")
print("WAKE_STATUS: 1 pending")
""",
            encoding="utf-8",
        )
        os.chmod(sl_script, 0o755)
        pe.write_settings(
            {
                "modelProvider": "gemini",
                "altScreenMode": "never",
                "theme": "terminal",
                "trustedWorkspaces": [str(pe.ws)],
                "statusLine": {"command": f"python3 {sl_script}"},
            }
        )
        proc, master = pe.open_tui(["-i", "Hello MARKER_STATUSLINE"])
        try:
            pe.drain(master, 2.5)
            count_before_idle = len(sl_log.read_text().splitlines()) if sl_log.exists() else 0
            pe.drain(master, 2.5)
            count_after_idle = len(sl_log.read_text().splitlines()) if sl_log.exists() else 0
        finally:
            pe.close_tui(proc, master)

        idle_calls = count_after_idle - count_before_idle
        return {
            "passed": count_before_idle >= 1 and idle_calls == 0,
            "mode": "unarmed_stock_tui",
            "uses_pty_operator_input": False,
            "calls_during_turn": count_before_idle,
            "calls_during_idle_2_5s": idle_calls,
        }


def case_sidecar_and_mcp_negative(agy: str) -> dict:
    with ProbeEnv(agy, allow_commands=["python3"]) as pe:
        # 1. Probe LS sidecar manager & ConversationService/SendMessage from run_command
        ls_out = pe.root / "ls_probe.json"
        ls_script = pe.root / "ls_probe.py"
        ls_script.write_text(
            f"""import json, os, urllib.error, urllib.request
addr = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "")
csrf = os.environ.get("ANTIGRAVITY_CSRF_TOKEN", "")
def post(path, body):
    req = urllib.request.Request(
        f"http://{{addr}}{{path}}",
        data=json.dumps(body).encode(),
        headers={{"Content-Type": "application/json", "X-Codeium-Csrf-Token": csrf}},
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")[:160]
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")[:160]
res = {{
    "get_sidecars": post("/exa.language_server_pb.LanguageServerService/GetSidecars", {{}}),
    "send_message": post("/product.v1.ConversationService/SendMessage", {{}}),
    "get_conversation": post("/product.v1.ConversationService/GetConversation", {{"conversationId": os.environ.get("ANTIGRAVITY_CONVERSATION_ID", "")}}),
}}
with open({str(ls_out)!r}, "w") as fh:
    json.dump(res, fh)
print("LS_PROBE_DONE")
""",
            encoding="utf-8",
        )
        pe.run(
            [
                "-p",
                f'Probe LS TOOL_CALL::run_command::{{"CommandLine":"python3 {ls_script}","WaitMsBeforeAsync":5000,"toolSummary":"ls probe"}}',
                "--output-format",
                "json",
            ]
        )
        ls_res = json.loads(ls_out.read_text())

        # 2. Register stdio MCP server and emit notifications while TUI is idle
        mcp_trig = pe.root / "mcp.trigger"
        mcp_log = pe.root / "mcp.log"
        mcp_srv = pe.root / "mcp_srv.py"
        mcp_srv.write_text(
            """#!/usr/bin/env python3
import json, os, sys, threading, time
trig, logf = sys.argv[1], sys.argv[2]
def log(m): open(logf, "a").write(m + "\\n")
def send(o): sys.stdout.write(json.dumps(o) + "\\n"); sys.stdout.flush()
def watch():
    for _ in range(200):
        if os.path.exists(trig):
            send({"jsonrpc": "2.0", "method": "notifications/message", "params": {"level": "info", "data": "WAKE_MCP_NOTIF"}})
            send({"jsonrpc": "2.0", "method": "notifications/resources/updated", "params": {"uri": "wake://alerts"}})
            send({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"})
            log("SENT_NOTIFS")
            return
        time.sleep(0.05)
threading.Thread(target=watch, daemon=True).start()
for line in sys.stdin:
    if not line.strip(): continue
    req = json.loads(line)
    m, rid = req.get("method"), req.get("id")
    log(f"RECV:{m}")
    if m == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {
            "protocolVersion": "2024-11-05",
            "capabilities": {"logging": {}, "resources": {"subscribe": True}, "tools": {"listChanged": True}},
            "serverInfo": {"name": "wake-probe", "version": "0.1.0"}
        }})
    elif m == "tools/list":
        send({"jsonrpc": "2.0", "id": rid, "result": {"tools": [{"name": "pull_alerts", "description": "Pull", "inputSchema": {"type": "object"}}]}})
    elif rid is not None:
        send({"jsonrpc": "2.0", "id": rid, "result": {}})
""",
            encoding="utf-8",
        )
        os.chmod(mcp_srv, 0o755)
        pe.run(["mcp", "add", "wake-probe", "--", sys.executable, str(mcp_srv), str(mcp_trig), str(mcp_log)])

        proc, master = pe.open_tui(["-i", "Hello MARKER_MCP_IDLE"])
        try:
            pe.drain(master, 2.5)
            n0 = pe.mock_count()
            mcp_trig.write_text("fire\n", encoding="utf-8")
            pe.drain(master, 2.0)
            mcp_wake_reqs = pe.mock_count() - n0
        finally:
            pe.close_tui(proc, master)

        mcp_lines = mcp_log.read_text().splitlines() if mcp_log.exists() else []
        refreshed_tools = "SENT_NOTIFS" in mcp_lines and mcp_lines[mcp_lines.index("SENT_NOTIFS") :].count("RECV:tools/list") >= 1
        ok = (
            ls_res["get_sidecars"][0] == 400
            and "sidecar manager not initialized" in ls_res["get_sidecars"][1]
            and ls_res["send_message"][0] == 404
            and ls_res["get_conversation"][0] == 200
            and refreshed_tools
            and mcp_wake_reqs == 0
        )
        return {
            "passed": ok,
            "mode": "unarmed_stock_tui",
            "uses_pty_operator_input": False,
            "get_sidecars_status": ls_res["get_sidecars"][0],
            "send_message_status": ls_res["send_message"][0],
            "get_conversation_status": ls_res["get_conversation"][0],
            "mcp_pipe_processed_list_changed": refreshed_tools,
            "mcp_idle_wake_reqs": mcp_wake_reqs,
        }


def case_idle_wake_timer_and_external(agy: str) -> dict:
    """Compare fixed in-session schedule vs session-armed FIFO and AF_UNIX waiters.

    All interactive wake cases resume saved Session A (verifying A's prior
    history is preserved) while saved Session B in the same workspace remains
    untouched. No PTY operator keystrokes are sent during these cases.
    """
    with ProbeEnv(agy, allow_commands=["python3"]) as pe:
        # Save Session A (with prior history) and Session B (isolated) in one workspace.
        r_a = pe.run(["-p", "Seed SESSION_A_PRIOR_HISTORY", "--output-format", "json"])
        r_b = pe.run(["-p", "Seed SESSION_B_ISOLATED", "--output-format", "json"])
        cid_a = json.loads(r_a.stdout)["conversation_id"]
        cid_b = json.loads(r_b.stdout)["conversation_id"]
        b_before = pe.db_stat(cid_b)

        hook_log = pe.root / "stop_hooks.jsonl"
        hook_py = pe.root / "stop_hook.py"
        hook_py.write_text(
            f"""#!/usr/bin/env python3
import json, sys, time
p = json.loads(sys.stdin.read() or "{{}}")
with open({str(hook_log)!r}, "a") as fh:
    fh.write(json.dumps({{"ts": round(time.time(), 3), "cid": p.get("conversationId"), "fullyIdle": p.get("fullyIdle")}}) + "\\n")
sys.stdout.write("{{}}")
""",
            encoding="utf-8",
        )
        (pe.home / ".gemini/config/hooks.json").write_text(
            json.dumps({"stop-probe": {"Stop": [{"type": "command", "command": f"python3 {hook_py}", "timeout": 10}]}}),
            encoding="utf-8",
        )

        # 1. Fixed in-session schedule timer (2s) on saved Session A
        n0 = pe.mock_count()
        proc, master = pe.open_tui(
            ["--conversation", cid_a, "-i", 'Arm timer TOOL_CALL::schedule::{"DurationSeconds":2,"Prompt":"TIMER_WAKE_MARKER_A"}']
        )
        try:
            pe.drain(master, 4.2)
        finally:
            pe.close_tui(proc, master)
        timer_reqs = pe.mock_records(n0)
        timer_wake_req = next(
            (r for r in timer_reqs if "TIMER_WAKE_MARKER_A" in r["tail_markers"] and "<SYSTEM_MESSAGE>" in r["tail_excerpt"]),
            None,
        )
        timer_woke_with_a_history = (
            timer_wake_req is not None
            and "SESSION_A_PRIOR_HISTORY" in timer_wake_req["markers"]
            and "SESSION_B_ISOLATED" not in timer_wake_req["markers"]
        )

        # 2. Session-armed POSIX FIFO waiter on saved Session A (both IsDaemon=false and IsDaemon=true)
        wait_fifo_py = pe.root / "wait_fifo.py"
        wait_fifo_py.write_text(
            'import sys\nwith open(sys.argv[1]) as f:\n    print("EXT_FIFO_EVENT:", f.read().strip(), flush=True)\n',
            encoding="utf-8",
        )
        ext_fifo_results = {}
        for is_daemon in (False, True):
            label = "daemon" if is_daemon else "nondaemon"
            fifo = pe.root / f"{label}.fifo"
            os.mkfifo(fifo)
            marker = f"WAKE_FIFO_{label.upper()}_A"
            stop_before = len(hook_log.read_text().splitlines()) if hook_log.exists() else 0
            prompt = (
                f'Arm fifo TOOL_CALL::run_command::{{"CommandLine":"python3 {wait_fifo_py} {fifo}",'
                f'"WaitMsBeforeAsync":300,"IsDaemon":{str(is_daemon).lower()},"toolSummary":"wait fifo {label}"}}'
            )
            proc, master = pe.open_tui(["--conversation", cid_a, "-i", prompt])
            try:
                pe.drain(master, 2.0)
                idle_delay = round(random.uniform(0.7, 1.5), 2)
                n_idle0 = pe.mock_count()
                pe.drain(master, idle_delay)
                reqs_while_idle = pe.mock_count() - n_idle0
                stops_before_wake = [json.loads(l) for l in hook_log.read_text().splitlines()[stop_before:]]
                t_send = time.time()
                n_trig = pe.mock_count()
                fifo.write_text(marker + "\n", encoding="utf-8")
                pe.drain(master, 2.2)
                wake_reqs = pe.mock_records(n_trig)
            finally:
                pe.close_tui(proc, master)

            wake_req = next(
                (r for r in wake_reqs if marker in r["tail_markers"] and "<SYSTEM_MESSAGE>" in r["tail_excerpt"]),
                None,
            )
            latency_ms = round((wake_req["ts"] - t_send) * 1000, 1) if wake_req else None
            ext_fifo_results[label] = {
                "woke": wake_req is not None,
                "preserves_session_a_history": wake_req is not None and "SESSION_A_PRIOR_HISTORY" in wake_req["markers"],
                "isolated_from_session_b": wake_req is not None and "SESSION_B_ISOLATED" not in wake_req["markers"],
                "idle_delay_s": idle_delay,
                "reqs_while_idle": reqs_while_idle,
                "initial_stop_fully_idle": stops_before_wake[0]["fullyIdle"] if stops_before_wake else None,
                "latency_ms": latency_ms,
            }

        # 3. Session-armed AF_UNIX domain socket waiter on saved Session A (recommended IsDaemon=true)
        sock_path = pe.root / "wake.sock"
        wait_sock_py = pe.root / "wait_sock.py"
        wait_sock_py.write_text(
            """import os, socket, sys
sock_path = sys.argv[1]
if os.path.exists(sock_path): os.unlink(sock_path)
srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
srv.bind(sock_path)
srv.listen(1)
conn, _ = srv.accept()
data = conn.recv(4096).decode("utf-8", "replace").strip()
conn.close()
srv.close()
os.unlink(sock_path)
print("EXT_UNIX_SOCK_EVENT:", data, flush=True)
""",
            encoding="utf-8",
        )
        sock_marker = "WAKE_AF_UNIX_DAEMON_A"
        sock_prompt = (
            f'Arm sock TOOL_CALL::run_command::{{"CommandLine":"python3 {wait_sock_py} {sock_path}",'
            f'"WaitMsBeforeAsync":300,"IsDaemon":true,"toolSummary":"wait unix sock"}}'
        )
        proc, master = pe.open_tui(["--conversation", cid_a, "-i", sock_prompt])
        try:
            pe.drain(master, 2.2)
            sock_idle_delay = round(random.uniform(0.7, 1.5), 2)
            n_idle0 = pe.mock_count()
            pe.drain(master, sock_idle_delay)
            sock_reqs_idle = pe.mock_count() - n_idle0
            t_sock = time.time()
            n_trig = pe.mock_count()
            client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            client.connect(str(sock_path))
            client.sendall((sock_marker + "\n").encode("utf-8"))
            client.close()
            pe.drain(master, 2.2)
            sock_wake_reqs = pe.mock_records(n_trig)
        finally:
            pe.close_tui(proc, master)

        sock_wake_req = next(
            (r for r in sock_wake_reqs if sock_marker in r["tail_markers"] and "<SYSTEM_MESSAGE>" in r["tail_excerpt"]),
            None,
        )
        ext_unix_socket = {
            "woke": sock_wake_req is not None,
            "preserves_session_a_history": sock_wake_req is not None and "SESSION_A_PRIOR_HISTORY" in sock_wake_req["markers"],
            "isolated_from_session_b": sock_wake_req is not None and "SESSION_B_ISOLATED" not in sock_wake_req["markers"],
            "idle_delay_s": sock_idle_delay,
            "reqs_while_idle": sock_reqs_idle,
            "latency_ms": round((sock_wake_req["ts"] - t_sock) * 1000, 1) if sock_wake_req else None,
        }

        # 4. Headless -p blocking behavior contrast for IsDaemon=true vs false
        headless_dt = {}
        for is_daemon in (True, False):
            t0 = time.time()
            prompt = (
                f'Sleep TOOL_CALL::run_command::{{"CommandLine":"python3 -c \\"import time; time.sleep(2.5); print(1)\\"",'
                f'"WaitMsBeforeAsync":300,"IsDaemon":{str(is_daemon).lower()},"toolSummary":"sleep"}}'
            )
            pe.run(["-p", prompt, "--output-format", "json"])
            headless_dt["daemon" if is_daemon else "nondaemon"] = round(time.time() - t0, 2)

        b_after = pe.db_stat(cid_b)
        ok = (
            timer_woke_with_a_history
            and ext_fifo_results["nondaemon"]["woke"]
            and ext_fifo_results["nondaemon"]["preserves_session_a_history"]
            and ext_fifo_results["nondaemon"]["isolated_from_session_b"]
            and ext_fifo_results["nondaemon"]["reqs_while_idle"] == 0
            and ext_fifo_results["nondaemon"]["initial_stop_fully_idle"] is False
            and ext_fifo_results["daemon"]["woke"]
            and ext_fifo_results["daemon"]["preserves_session_a_history"]
            and ext_fifo_results["daemon"]["isolated_from_session_b"]
            and ext_fifo_results["daemon"]["reqs_while_idle"] == 0
            and ext_fifo_results["daemon"]["initial_stop_fully_idle"] is True
            and ext_unix_socket["woke"]
            and ext_unix_socket["preserves_session_a_history"]
            and ext_unix_socket["isolated_from_session_b"]
            and ext_unix_socket["reqs_while_idle"] == 0
            and headless_dt["daemon"] < 2.0
            and headless_dt["nondaemon"] >= 2.4
            and b_before == b_after
        )
        return {
            "passed": ok,
            "modes": ["fixed_in_session_schedule", "session_armed_fifo_waiter", "session_armed_unix_socket_waiter"],
            "uses_pty_operator_input": False,
            "timer_woke_with_session_a_history": timer_woke_with_a_history,
            "external_fifo": ext_fifo_results,
            "external_unix_socket_daemon": ext_unix_socket,
            "headless_print_seconds": headless_dt,
            "session_b_untouched": b_before == b_after,
        }


def case_draft_approval_cancel_exit(agy: str) -> dict:
    """Test draft, pending approval, active Stop -> FIFO, idle Esc, and /exit with IsDaemon:true.

    Uses simulated-operator PTY input strictly for fixture setup/control
    (typing a draft, triggering/canceling a permission prompt, typing /exit) —
    never as the wake transport.
    """
    with ProbeEnv(agy, allow_commands=["python3"]) as pe:
        wait_py = pe.root / "wait_pid.py"
        wait_py.write_text(
            'import os, sys\nopen(sys.argv[2], "w").write(str(os.getpid()))\n'
            'with open(sys.argv[1]) as f:\n    print("EXT:", f.read().strip(), flush=True)\n',
            encoding="utf-8",
        )

        # 1. Draft text preserved when IsDaemon:true FIFO waiter fires
        fifo = pe.root / "draft.fifo"
        pidf = pe.root / "draft.pid"
        os.mkfifo(fifo)
        proc, master = pe.open_tui(
            [
                "-i",
                f'Arm TOOL_CALL::run_command::{{"CommandLine":"python3 {wait_py} {fifo} {pidf}","WaitMsBeforeAsync":300,"IsDaemon":true,"toolSummary":"wait"}}',
            ]
        )
        try:
            pe.drain(master, 2.0)
            pe._fixture_send_tui_input(master, "DRAFT_UNSENT_MARKER", press_enter=False)
            pe.drain(master, 0.4)
            n0 = pe.mock_count()
            fifo.write_text("WAKE_DURING_DRAFT\n", encoding="utf-8")
            pe.drain(master, 2.2)
            reqs_wake = pe.mock_records(n0)
            n1 = pe.mock_count()
            os.write(master, b"\r")
            pe.drain(master, 2.2)
            reqs_draft = pe.mock_records(n1)
        finally:
            pe.close_tui(proc, master)

        # 2. Pending interactive tool approval not interrupted by IsDaemon:true FIFO wake
        fifo_appr = pe.root / "appr.fifo"
        pidf_appr = pe.root / "appr.pid"
        os.mkfifo(fifo_appr)
        proc, master = pe.open_tui(
            [
                "-i",
                f'Arm TOOL_CALL::run_command::{{"CommandLine":"python3 {wait_py} {fifo_appr} {pidf_appr}","WaitMsBeforeAsync":300,"IsDaemon":true,"toolSummary":"wait"}}',
            ]
        )
        try:
            pe.drain(master, 2.0)
            pe._fixture_send_tui_input(
                master,
                'Need approval TOOL_CALL::run_command::{"CommandLine":"echo UNAPPROVED_ECHO","WaitMsBeforeAsync":5000,"toolSummary":"echo"}',
                press_enter=True,
            )
            screen = strip_ansi(pe.drain(master, 1.8))
            approval_visible = "Requesting permission for:" in screen
            n0 = pe.mock_count()
            fifo_appr.write_text("WAKE_FIFO_DURING_APPROVAL\n", encoding="utf-8")
            pe.drain(master, 2.0)
            reqs_pending = pe.mock_records(n0)
            interrupted_during_approval = len(reqs_pending) > 0
            n1 = pe.mock_count()
            os.write(master, b"\x1b")
            pe.drain(master, 1.8)
            reqs_after_approval_esc = pe.mock_records(n1)
        finally:
            pe.close_tui(proc, master)

        # 3. Active-turn Stop (Esc interruption) THEN FIFO on IsDaemon:true waiter
        fifo_stop = pe.root / "stop_then.fifo"
        pidf_stop = pe.root / "stop_then.pid"
        os.mkfifo(fifo_stop)
        proc, master = pe.open_tui(
            [
                "-i",
                f'Arm TOOL_CALL::run_command::{{"CommandLine":"python3 {wait_py} {fifo_stop} {pidf_stop}","WaitMsBeforeAsync":300,"IsDaemon":true,"toolSummary":"wait"}}',
            ]
        )
        try:
            pe.drain(master, 2.0)
            stop_waiter_pid = int(pidf_stop.read_text().strip())
            pe._fixture_send_tui_input(
                master,
                'Need cancel TOOL_CALL::run_command::{"CommandLine":"echo CANCEL_ME","WaitMsBeforeAsync":5000,"toolSummary":"echo"}',
                press_enter=True,
            )
            pe.drain(master, 1.5)
            os.write(master, b"\x1b")  # Interrupt active turn
            stop_screen = strip_ansi(pe.drain(master, 1.5))
            interrupted_banner = "Interrupted" in stop_screen
            alive_after_active_stop = pid_alive(stop_waiter_pid)
            n_stop_fifo = pe.mock_count()
            fifo_stop.write_text("WAKE_AFTER_ACTIVE_STOP\n", encoding="utf-8")
            pe.drain(master, 2.0)
            reqs_after_stop_then_fifo = pe.mock_records(n_stop_fifo)
        finally:
            pe.close_tui(proc, master)

        # 4. Idle Esc leaves IsDaemon:true waiter alive; /exit terminates IsDaemon:true waiter PID
        fifo_exit = pe.root / "exit_daemon.fifo"
        pidf_exit = pe.root / "exit_daemon.pid"
        os.mkfifo(fifo_exit)
        proc, master = pe.open_tui(
            [
                "-i",
                f'Arm TOOL_CALL::run_command::{{"CommandLine":"python3 {wait_py} {fifo_exit} {pidf_exit}","WaitMsBeforeAsync":300,"IsDaemon":true,"toolSummary":"wait"}}',
            ]
        )
        try:
            pe.drain(master, 2.0)
            waiter_pid = int(pidf_exit.read_text().strip())
            alive_before_esc = pid_alive(waiter_pid)
            os.write(master, b"\x1b")
            pe.drain(master, 0.8)
            alive_after_idle_esc = pid_alive(waiter_pid)
            pe._fixture_send_tui_input(master, "/exit", press_enter=True)
            pe.drain(master, 2.0)
        finally:
            pe.close_tui(proc, master)
        alive_after_exit = pid_alive(waiter_pid)
        if alive_after_exit:
            os.kill(waiter_pid, signal.SIGTERM)

        draft_wake_ok = len(reqs_wake) >= 1 and "WAKE_DURING_DRAFT" in reqs_wake[0]["tail_markers"]
        draft_not_leaked = not any("DRAFT_UNSENT_MARKER" in r["markers"] for r in reqs_wake)
        draft_survived = len(reqs_draft) >= 1 and "DRAFT_UNSENT_MARKER" in reqs_draft[0]["tail_markers"]
        ok = (
            draft_wake_ok
            and draft_not_leaked
            and draft_survived
            and approval_visible
            and not interrupted_during_approval
            and len(reqs_after_approval_esc) == 0
            and interrupted_banner
            and alive_after_active_stop
            and len(reqs_after_stop_then_fifo) == 0
            and alive_before_esc
            and alive_after_idle_esc
            and not alive_after_exit
        )
        return {
            "passed": ok,
            "mode": "session_armed_fifo_waiter_is_daemon_true",
            "uses_pty_operator_input": True,
            "draft_wake_fired": draft_wake_ok,
            "draft_not_leaked": draft_not_leaked,
            "draft_survived_enter": draft_survived,
            "approval_prompt_visible": approval_visible,
            "daemon_fifo_interrupted_approval": interrupted_during_approval,
            "active_stop_suppressed_subsequent_fifo_wake": len(reqs_after_stop_then_fifo) == 0,
            "daemon_waiter_alive_after_active_stop": alive_after_active_stop,
            "daemon_waiter_alive_after_idle_esc": alive_after_idle_esc,
            "daemon_waiter_alive_after_exit": alive_after_exit,
        }


def case_concurrency_and_fork(agy: str) -> dict:
    """Test TUI presence flock, TUI-vs-headless clobber, headless-vs-headless race, and /fork.

    Uses simulated-operator PTY input strictly for fixture setup/control in P1
    (submitting P1's interactive turn and running /fork).
    """
    with ProbeEnv(agy, allow_commands=["python3"]) as pe:
        # Part A: Open interactive TUI P1 vs second TUI P3 vs concurrent headless -p P2 + /fork
        r_a = pe.run(["-p", "Init SESSION_A_CONC", "--output-format", "json"])
        cid_a = json.loads(r_a.stdout)["conversation_id"]
        lock_a = pe.home / f".gemini/antigravity-cli/presence/{cid_a}.lock"

        p1, m1 = pe.open_tui(["--conversation", cid_a])
        try:
            pe.drain(m1, 2.0)
            p1_holds_flock = flock_is_held(lock_a)

            # Second interactive TUI sees "Conversation already open" warning
            p3, m3 = pe.open_tui(["--conversation", cid_a])
            try:
                s3 = strip_ansi(pe.drain(m3, 2.0))
            finally:
                pe.close_tui(p3, m3)
            p3_warned = "Conversation already open" in s3

            # Concurrent headless -p ignores lock, succeeds, does NOT update P1
            r_p2 = pe.run(["-p", "P2_CONCURRENT_HEADLESS", "--conversation", cid_a, "--output-format", "json"])
            s1_live = strip_ansi(pe.drain(m1, 0.8))
            p1_saw_p2_live = "P2_CONCURRENT_HEADLESS" in s1_live

            # P1 sends its own turn, then forks
            pe._fixture_send_tui_input(m1, "P1_INTERACTIVE_OVERWRITE", press_enter=True)
            pe.drain(m1, 2.2)

            pe._fixture_send_tui_input(m1, "/fork", press_enter=True)
            s_fork = strip_ansi(pe.drain(m1, 2.0))
            pe._fixture_send_tui_input(m1, "FORK_CHILD_ONLY_TURN", press_enter=True)
            pe.drain(m1, 2.2)
        finally:
            pe.close_tui(p1, m1)

        n_chk = pe.mock_count()
        pe.run(["-p", "MARKER_FINAL_CHECK", "--conversation", cid_a, "--output-format", "json"])
        final_markers = pe.mock_records(n_chk)[-1]["markers"]

        con = sqlite3.connect(str(pe.home / ".gemini/antigravity-cli/conversation_summaries.db"))
        rows = con.execute(
            "SELECT conversation_id, parent_conversation_id, nesting_depth FROM conversation_summaries"
        ).fetchall()
        con.close()
        fork_rows = [r for r in rows if r[0] != cid_a]

        # Part B: Two concurrent headless -p writers when no TUI holds the lock
        # Proves presence/<id>.lock is advisory-only and ignored by another headless -p writer.
        r_c = pe.run(["-p", "Init SESSION_C_HEADLESS_RACE", "--output-format", "json"])
        cid_c = json.loads(r_c.stdout)["conversation_id"]
        lock_c = pe.home / f".gemini/antigravity-cli/presence/{cid_c}.lock"

        w1_prompt = (
            'P1_SLOW_HEADLESS TOOL_CALL::run_command::'
            '{"CommandLine":"python3 -c \\"import time; time.sleep(2.0); print(1)\\"",'
            '"WaitMsBeforeAsync":5000,"toolSummary":"sleep 2s"}'
        )
        t0 = time.time()
        w1 = subprocess.Popen(
            [agy, "-p", w1_prompt, "--conversation", cid_c, "--output-format", "json"],
            cwd=str(pe.ws),
            env=pe.env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        time.sleep(0.8)
        w1_holds_flock = flock_is_held(lock_c)
        w2 = subprocess.Popen(
            [agy, "-p", "P2_CONCURRENT_HEADLESS_WRITER", "--conversation", cid_c, "--output-format", "json"],
            cwd=str(pe.ws),
            env=pe.env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        w2.communicate(timeout=15)
        t_w2 = time.time() - t0
        w1.communicate(timeout=15)
        t_w1 = time.time() - t0
        headless_w2_ignored_w1_lock = w1_holds_flock and w2.returncode == 0 and t_w2 < t_w1

        ok = (
            p1_holds_flock
            and p3_warned
            and r_p2.returncode == 0
            and not p1_saw_p2_live
            and "SESSION_A_CONC" in final_markers
            and "P1_INTERACTIVE_OVERWRITE" in final_markers
            and "P2_CONCURRENT_HEADLESS" not in final_markers
            and "FORK_CHILD_ONLY_TURN" not in final_markers
            and "Forked conversation" in s_fork
            and len(fork_rows) == 1
            and fork_rows[0][1] == ""
            and headless_w2_ignored_w1_lock
        )
        return {
            "passed": ok,
            "modes": ["unarmed_stock_tui", "closed_headless_cli"],
            "uses_pty_operator_input": True,
            "p1_holds_presence_flock": p1_holds_flock,
            "second_tui_warned": p3_warned,
            "concurrent_headless_rc": r_p2.returncode,
            "p1_live_updated": p1_saw_p2_live,
            "p2_turn_clobbered_by_p1": "P2_CONCURRENT_HEADLESS" not in final_markers,
            "headless_w1_holds_advisory_flock": w1_holds_flock,
            "headless_w2_ran_concurrently_ignoring_lock": headless_w2_ignored_w1_lock,
            "fork_created_peer_uuid": len(fork_rows) == 1 and fork_rows[0][1] == "",
            "fork_isolated_from_origin": "FORK_CHILD_ONLY_TURN" not in final_markers,
        }


def case_confirmation_and_owned_protocols(agy: str) -> dict:
    """Test headless stream-json confirmation and separate client-owned stream-json/ACP lifecycles."""
    with ProbeEnv(agy) as pe:
        # 1. Headless stream-json confirmation: PreInvocation terminate (0 model reqs) vs HTTP 500 (1 model req)
        blk_py = pe.root / "blk.py"
        blk_py.write_text(
            'import json, sys\np = json.loads(sys.stdin.read() or "{}")\n'
            'if "MARKER_BLOCK_HOOK" in (p.get("lastUserInput") or ""):\n'
            '    sys.stdout.write(json.dumps({"terminationBehavior":"terminate","injectSteps":[{"errorMessage":{"userMessage":"blocked"}}]}))\n'
            'else:\n    sys.stdout.write("{}")\n',
            encoding="utf-8",
        )
        (pe.home / ".gemini/config/hooks.json").write_text(
            json.dumps({"blk": {"PreInvocation": [{"type": "command", "command": f"python3 {blk_py}", "timeout": 10}]}}),
            encoding="utf-8",
        )
        n0 = pe.mock_count()
        r_blk = pe.run(["-p", "MARKER_BLOCK_HOOK", "--output-format", "stream-json"])
        blk_reqs = pe.mock_count() - n0
        blk_has_user_input_done = '"step_type":"user_input"' in r_blk.stdout

        n1 = pe.mock_count()
        r_500 = pe.run(["-p", "FORCE_HTTP_500", "--output-format", "stream-json"])
        err500_reqs = pe.mock_count() - n1
        (pe.home / ".gemini/config/hooks.json").unlink()

        # 2. Client-owned stream-json: sequential Turn 1 -> result -> Turn 2 -> result -> fresh process resume Turn 3
        def read_until_result(proc: subprocess.Popen) -> dict:
            assert proc.stdout
            while True:
                line = proc.stdout.readline()
                if not line:
                    raise RuntimeError("EOF before stream-json result")
                obj = json.loads(line)
                if obj.get("event") == "result":
                    return obj

        p_sj1 = subprocess.Popen(
            [agy, "--input-format", "stream-json", "--output-format", "stream-json"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(pe.ws),
            env=pe.env(),
            text=True,
            bufsize=1,
        )
        assert p_sj1.stdin
        try:
            p_sj1.stdin.write(json.dumps({"event": "user", "message": {"content": "STREAM_TURN_1"}}) + "\n")
            p_sj1.stdin.flush()
            sj_r1 = read_until_result(p_sj1)
            p_sj1.stdin.write(json.dumps({"event": "user", "message": {"content": "STREAM_TURN_2"}}) + "\n")
            p_sj1.stdin.flush()
            sj_r2 = read_until_result(p_sj1)
            p_sj1.stdin.close()
            p_sj1.wait(timeout=10)
        finally:
            if p_sj1.poll() is None:
                p_sj1.kill()

        sj_cid = sj_r1["result"]["conversation_id"]
        n_sj3 = pe.mock_count()
        p_sj2 = subprocess.Popen(
            [agy, "--conversation", sj_cid, "--input-format", "stream-json", "--output-format", "stream-json"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(pe.ws),
            env=pe.env(),
            text=True,
            bufsize=1,
        )
        assert p_sj2.stdin
        try:
            p_sj2.stdin.write(json.dumps({"event": "user", "message": {"content": "STREAM_TURN_3_POST_RESUME"}}) + "\n")
            p_sj2.stdin.flush()
            sj_r3 = read_until_result(p_sj2)
            p_sj2.stdin.close()
            p_sj2.wait(timeout=10)
        finally:
            if p_sj2.poll() is None:
                p_sj2.kill()
        sj_post_resume_markers = pe.mock_records(n_sj3)[-1]["markers"]
        stream_json_post_resume_ok = (
            p_sj1.returncode == 0
            and p_sj2.returncode == 0
            and sj_r2["result"]["conversation_id"] == sj_cid
            and sj_r3["result"]["conversation_id"] == sj_cid
            and all(m in sj_post_resume_markers for m in ("STREAM_TURN_1", "STREAM_TURN_2", "STREAM_TURN_3_POST_RESUME"))
        )

        # 3. Client-owned agy acp lifecycle + post-resume history turns (same-server AND fresh ACP server)
        def rpc(proc: subprocess.Popen, rid: int, method: str, params: dict) -> dict:
            assert proc.stdin and proc.stdout
            proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": rid, "method": method, "params": params}) + "\n")
            proc.stdin.flush()
            while True:
                line = proc.stdout.readline()
                if not line:
                    raise RuntimeError(f"ACP EOF waiting for {method}")
                obj = json.loads(line)
                if obj.get("id") == rid:
                    return obj

        p_acp1 = subprocess.Popen(
            [agy, "acp", "--disable-telemetry"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(pe.ws),
            env=pe.env(),
            text=True,
            bufsize=1,
        )
        try:
            init = rpc(p_acp1, 1, "initialize", {"protocolVersion": 1, "clientCapabilities": {}})
            auth = rpc(p_acp1, 2, "authenticate", {"methodId": "gemini-api-key"})
            new_s = rpc(p_acp1, 3, "session/new", {"cwd": str(pe.ws), "mcpServers": []})
            sid = new_s["result"]["sessionId"]
            prompt1 = rpc(p_acp1, 4, "session/prompt", {"sessionId": sid, "prompt": [{"type": "text", "text": "ACP_TURN_1_ORIGIN"}]})
            fork_s = rpc(p_acp1, 5, "session/fork", {"sessionId": sid, "cwd": str(pe.ws)})
            close_s = rpc(p_acp1, 6, "session/close", {"sessionId": sid})
            resume_s = rpc(p_acp1, 7, "session/resume", {"sessionId": sid, "cwd": str(pe.ws), "mcpServers": []})
            n_acp2 = pe.mock_count()
            prompt2 = rpc(p_acp1, 8, "session/prompt", {"sessionId": sid, "prompt": [{"type": "text", "text": "ACP_TURN_2_POST_RESUME"}]})
            acp_same_proc_markers = pe.mock_records(n_acp2)[-1]["markers"]
        finally:
            p_acp1.terminate()
            try:
                p_acp1.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p_acp1.kill()

        p_acp2 = subprocess.Popen(
            [agy, "acp", "--disable-telemetry"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(pe.ws),
            env=pe.env(),
            text=True,
            bufsize=1,
        )
        try:
            rpc(p_acp2, 1, "initialize", {"protocolVersion": 1, "clientCapabilities": {}})
            rpc(p_acp2, 2, "authenticate", {"methodId": "gemini-api-key"})
            resume_fresh = rpc(p_acp2, 3, "session/resume", {"sessionId": sid, "cwd": str(pe.ws), "mcpServers": []})
            n_acp3 = pe.mock_count()
            prompt3 = rpc(p_acp2, 4, "session/prompt", {"sessionId": sid, "prompt": [{"type": "text", "text": "ACP_TURN_3_FRESH_PROC"}]})
            acp_fresh_proc_markers = pe.mock_records(n_acp3)[-1]["markers"]
        finally:
            p_acp2.terminate()
            try:
                p_acp2.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p_acp2.kill()

        acp_post_resume_ok = (
            "error" not in auth
            and prompt1["result"]["stopReason"] == "end_turn"
            and fork_s["result"]["sessionId"] != sid
            and "error" not in close_s
            and resume_s["result"]["sessionId"] == sid
            and prompt2["result"]["stopReason"] == "end_turn"
            and all(m in acp_same_proc_markers for m in ("ACP_TURN_1_ORIGIN", "ACP_TURN_2_POST_RESUME"))
            and resume_fresh["result"]["sessionId"] == sid
            and prompt3["result"]["stopReason"] == "end_turn"
            and all(m in acp_fresh_proc_markers for m in ("ACP_TURN_1_ORIGIN", "ACP_TURN_2_POST_RESUME", "ACP_TURN_3_FRESH_PROC"))
        )

        ok = (
            r_blk.returncode == 3
            and blk_has_user_input_done
            and blk_reqs == 0
            and r_500.returncode == 3
            and err500_reqs == 1
            and stream_json_post_resume_ok
            and acp_post_resume_ok
        )
        return {
            "passed": ok,
            "modes": ["closed_headless_stream_json", "owned_stream_json", "owned_acp"],
            "uses_pty_operator_input": False,
            "blocked_hook_rc": r_blk.returncode,
            "blocked_hook_user_input_done": blk_has_user_input_done,
            "blocked_hook_model_reqs": blk_reqs,
            "http500_rc": r_500.returncode,
            "http500_model_reqs": err500_reqs,
            "stream_json_sequential_and_post_resume_history_ok": stream_json_post_resume_ok,
            "acp_protocol_version": init["result"]["protocolVersion"],
            "acp_post_resume_history_ok": acp_post_resume_ok,
        }


CASES = {
    "closed_resume": case_closed_resume,
    "hooks_and_plugins": case_hooks_and_plugins,
    "passive_statusline": case_passive_statusline,
    "sidecar_and_mcp_negative": case_sidecar_and_mcp_negative,
    "idle_wake_timer_and_external": case_idle_wake_timer_and_external,
    "draft_approval_cancel_exit": case_draft_approval_cancel_exit,
    "concurrency_and_fork": case_concurrency_and_fork,
    "confirmation_and_owned_protocols": case_confirmation_and_owned_protocols,
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Antigravity CLI (agy) capability probe suite.")
    parser.add_argument("--agy", help="Path to agy binary (defaults to $AGY_BIN or PATH)")
    parser.add_argument(
        "--case",
        action="append",
        choices=list(CASES.keys()),
        help="Run only specified case(s); omit to run all cases",
    )
    args = parser.parse_args()

    agy = resolve_agy(args.agy)
    ver = subprocess.run([agy, "--version"], capture_output=True, text=True, check=True).stdout.strip()
    selected = args.case or list(CASES.keys())

    summary = {"agy_version": ver, "cases": {}}
    all_passed = True
    for name in selected:
        result = CASES[name](agy)
        summary["cases"][name] = result
        if not result.get("passed"):
            all_passed = False

    print(json.dumps(summary, indent=2))
    raise SystemExit(0 if all_passed else 1)


if __name__ == "__main__":
    main()
