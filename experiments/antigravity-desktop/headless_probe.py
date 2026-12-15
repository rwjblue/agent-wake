#!/usr/bin/env python3
"""Headless disposable-HOME probe for Antigravity Desktop App (Linux x64).

Exercises the real Antigravity Desktop App Electron binary + language_server in
an isolated temporary HOME directory without requiring Google sign-in or
touching the operator's real ~/.gemini directory.

Verified behaviors:
  - agentapi CLI flag surface and pre-RPC validation errors
  - global vs plugin sidecar enablement defaults
  - default `agentapi send-message` vs `--as-user` targeting:
      * idle target conversation A (control B untouched)
      * non-existent UUID
      * deleted conversation E
      * archived conversation D
  - full App quit and relaunch exact-conversation targeting of saved A
  - non-sidecar external client against daemon/hub_*.json (`--as-user` blocked)
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

SIDECAR_PROBE_CODE = r'''
import json
import os
import shutil
import subprocess
import time
import urllib.error
import urllib.request

data_dir = os.environ["ANTIGRAVITY_EXECUTABLE_DATA_DIR"]
ls_addr = os.environ["ANTIGRAVITY_LS_ADDRESS"]
csrf = os.environ["ANTIGRAVITY_CSRF_TOKEN"]
agentapi = shutil.which("agentapi")

# Single-flight lock: Antigravity App can spawn a sidecar twice during startup/auth
# refresh. Guard phase execution so the probe itself is deterministic while still
# recording every spawn in spawns.jsonl.
with open(os.path.join(data_dir, "spawns.jsonl"), "a", encoding="utf-8") as sf:
    sf.write(json.dumps({
        "ts": time.time(),
        "pid": os.getpid(),
        "ls_addr": ls_addr,
        "project_id": os.environ.get("ANTIGRAVITY_PROJECT_ID"),
    }) + "\n")

lock_path = os.path.join(data_dir, f"lock_{os.getppid()}_{ls_addr.replace(':', '_')}.lock")
try:
    fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    os.write(fd, str(os.getpid()).encode("utf-8"))
    os.close(fd)
except FileExistsError:
    raise SystemExit(0)

def conv_rpc(method, payload):
    req = urllib.request.Request(
        f"http://{ls_addr}/product.v1.ConversationService/{method}",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": csrf,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return {"status": resp.status, "body": json.loads(resp.read().decode("utf-8"))}
    except urllib.error.HTTPError as e:
        return {"status": e.code, "body": e.read().decode("utf-8", errors="replace")}

def run_agentapi(*args):
    p = subprocess.run([agentapi, *args], capture_output=True, text=True, timeout=10)
    return {"rc": p.returncode, "stdout": p.stdout.strip(), "stderr": p.stderr.strip()}

state_file = os.path.join(data_dir, "state.json")

if not os.path.exists(state_file):
    # Phase 1: create A (target), B (control), D (archived), E (deleted)
    rA = conv_rpc("CreateConversation", {"title": "Conv A (target)", "tags": ["wake-probe"]})
    rB = conv_rpc("CreateConversation", {"title": "Conv B (control)", "tags": ["wake-probe"]})
    rD = conv_rpc("CreateConversation", {"title": "Conv D (archived)", "tags": ["wake-probe"]})
    rE = conv_rpc("CreateConversation", {"title": "Conv E (deleted)", "tags": ["wake-probe"]})
    idA = rA["body"]["conversation"]["id"]
    idB = rB["body"]["conversation"]["id"]
    idD = rD["body"]["conversation"]["id"]
    idE = rE["body"]["conversation"]["id"]

    archD = conv_rpc("UpdateConversation", {"conversationId": idD, "annotations": {"archived": True}})
    delE = conv_rpc("DeleteConversation", {"conversationId": idE})

    out = {
        "phase": 1,
        "ls_version": os.environ.get("ANTIGRAVITY_LS_VERSION"),
        "ids": {"idA": idA, "idB": idB, "idD": idD, "idE": idE},
        "archive_D_status": archD["status"],
        "delete_E_status": delE["status"],
        "flag_err_as_user_with_title": run_agentapi("send-message", "--as-user", "--title=Nope", idA, "ERR"),
        "flag_err_model_without_as_user": run_agentapi("send-message", "--model=flash", idA, "ERR"),
        "flag_err_unknown_queue": run_agentapi("send-message", "--queue", idA, "ERR"),
        "send_A_default_0step": run_agentapi("send-message", "--title=WakeProbeDefault", idA, "MARKER_PHASE1_DEFAULT_A"),
        "get_A_after_default_0step": conv_rpc("GetConversation", {"conversationId": idA}),
        "send_A_as_user": run_agentapi("send-message", "--as-user", idA, "MARKER_PHASE1_AS_USER_A"),
        "get_A_after_as_user": conv_rpc("GetConversation", {"conversationId": idA}),
        "send_D_archived_default": run_agentapi("send-message", "--title=WakeArchived", idD, "MARKER_ARCHIVED_DEFAULT"),
        "send_D_archived_as_user": run_agentapi("send-message", "--as-user", idD, "MARKER_ARCHIVED_AS_USER"),
        "get_D_after_sends": conv_rpc("GetConversation", {"conversationId": idD}),
        "send_E_deleted_default": run_agentapi("send-message", "--title=WakeDeleted", idE, "MARKER_DELETED_DEFAULT"),
        "send_E_deleted_as_user": run_agentapi("send-message", "--as-user", idE, "MARKER_DELETED_AS_USER"),
        "send_missing_default": run_agentapi("send-message", "00000000-0000-0000-0000-000000000000", "MARKER_MISSING_DEFAULT"),
        "send_missing_as_user": run_agentapi("send-message", "--as-user", "00000000-0000-0000-0000-000000000000", "MARKER_MISSING_AS_USER"),
        "get_B_after_phase1": conv_rpc("GetConversation", {"conversationId": idB}),
    }
    with open(state_file, "w", encoding="utf-8") as f:
        json.dump(out["ids"], f, indent=2)
    with open(os.path.join(data_dir, "phase1.json"), "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
else:
    # Phase 2: post-relaunch exact-conversation targeting
    ids = json.load(open(state_file, encoding="utf-8"))
    idA = ids["idA"]
    idB = ids["idB"]
    out = {
        "phase": 2,
        "ids": ids,
        "list_before": conv_rpc("ListConversations", {"includeArchived": True, "pageSize": 50}),
        "meta_A": run_agentapi("get-conversation-metadata", idA),
        "send_A_default_post_relaunch": run_agentapi("send-message", "--title=WakePostRelaunch", idA, "MARKER_PHASE2_DEFAULT_A"),
        "get_A_after_default": conv_rpc("GetConversation", {"conversationId": idA}),
        "send_A_as_user_post_relaunch": run_agentapi("send-message", "--as-user", idA, "MARKER_PHASE2_AS_USER_A"),
        "get_A_after_as_user": conv_rpc("GetConversation", {"conversationId": idA}),
        "get_B_after_phase2": conv_rpc("GetConversation", {"conversationId": idB}),
        "list_after": conv_rpc("ListConversations", {"includeArchived": True, "pageSize": 50}),
    }
    with open(os.path.join(data_dir, "phase2.json"), "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
'''


def launch_and_wait(app_bin: Path, home: Path, wait_file: Path, timeout_s: float = 25.0) -> None:
    env = {
        **os.environ,
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(home / ".config"),
        "XDG_DATA_HOME": str(home / ".local/share"),
        "XDG_CACHE_HOME": str(home / ".cache"),
    }
    cmd = ["xvfb-run", "-a", str(app_bin), "--no-sandbox", "--disable-gpu"]
    proc = subprocess.Popen(
        cmd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    deadline = time.time() + timeout_s
    try:
        while time.time() < deadline:
            if wait_file.exists():
                time.sleep(1.5)
                break
            if proc.poll() is not None:
                break
            time.sleep(0.25)
    finally:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
        subprocess.run(["pkill", "-9", "-f", str(home)], stderr=subprocess.DEVNULL, check=False)
        time.sleep(0.5)


def run_external_control(app_bin: Path, ls_bin: Path, home: Path) -> dict:
    """Verify non-sidecar external client against daemon/hub_*.json."""
    env = {
        **os.environ,
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(home / ".config"),
        "XDG_DATA_HOME": str(home / ".local/share"),
        "XDG_CACHE_HOME": str(home / ".cache"),
    }
    proc = subprocess.Popen(
        ["xvfb-run", "-a", str(app_bin), "--no-sandbox", "--disable-gpu"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    result: dict = {"hub_file_found": False}
    try:
        deadline = time.time() + 15.0
        hub = None
        while time.time() < deadline:
            files = sorted(glob.glob(str(home / ".gemini/antigravity/daemon/hub_*.json")))
            if files:
                hub = json.loads(Path(files[-1]).read_text(encoding="utf-8"))
                break
            time.sleep(0.2)
        if hub:
            result["hub_file_found"] = True
            addr = f"localhost:{hub['httpPort']}"
            csrf = hub["csrfToken"]
            req = urllib.request.Request(
                f"http://{addr}/product.v1.ConversationService/CreateConversation",
                data=json.dumps({"title": "ExternalControl"}).encode("utf-8"),
                headers={
                    "Content-Type": "application/json",
                    "Connect-Protocol-Version": "1",
                    "x-antigravity-csrf-token": csrf,
                },
                method="POST",
            )
            created = json.loads(urllib.request.urlopen(req, timeout=5).read().decode("utf-8"))
            cid = created["conversation"]["id"]
            ext_env = {**env, "ANTIGRAVITY_LS_ADDRESS": addr, "ANTIGRAVITY_CSRF_TOKEN": csrf}
            r_def = subprocess.run(
                [str(ls_bin), "agentapi", "send-message", cid, "EXT_DEFAULT"],
                env=ext_env,
                capture_output=True,
                text=True,
                timeout=10,
            )
            r_usr = subprocess.run(
                [str(ls_bin), "agentapi", "send-message", "--as-user", cid, "EXT_AS_USER"],
                env=ext_env,
                capture_output=True,
                text=True,
                timeout=10,
            )
            result["ext_send_default_rc"] = r_def.returncode
            result["ext_send_as_user_rc"] = r_usr.returncode
            result["ext_send_as_user_stdout"] = r_usr.stdout.strip()
    finally:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
        subprocess.run(["pkill", "-9", "-f", str(home)], stderr=subprocess.DEVNULL, check=False)
    return result


def setup_disposable_home(home: Path) -> Path:
    # 1. Unlisted global sidecar (should NOT start)
    glob_sc = home / ".gemini/config/sidecars/global-unlisted"
    glob_sc.mkdir(parents=True, exist_ok=True)
    (glob_sc / "sidecar.json").write_text(json.dumps({
        "description": "Unlisted global sidecar control",
        "command": "python3",
        "args": ["-c", f"open({str(home / 'GLOBAL_UNLISTED_RAN')!r}, 'w').write('yes')"],
        "restart_policy": "never",
    }, indent=2), encoding="utf-8")

    # 2. Plugin with disabled: true (should NOT start)
    dis_plug = home / ".gemini/config/plugins/disabled-plug"
    (dis_plug / "sidecars/sc").mkdir(parents=True, exist_ok=True)
    (dis_plug / "plugin.json").write_text(json.dumps({
        "name": "disabled-plug",
        "disabled": True,
        "description": "Ships disabled control",
    }, indent=2), encoding="utf-8")
    (dis_plug / "sidecars/sc/sidecar.json").write_text(json.dumps({
        "description": "Disabled plugin sidecar control",
        "command": "python3",
        "args": ["-c", f"open({str(home / 'DISABLED_PLUG_RAN')!r}, 'w').write('yes')"],
        "restart_policy": "never",
    }, indent=2), encoding="utf-8")

    # 3. Active probe plugin
    plug = home / ".gemini/config/plugins/wake-probe"
    sc_dir = plug / "sidecars/probe"
    sc_dir.mkdir(parents=True, exist_ok=True)
    (plug / "plugin.json").write_text(json.dumps({
        "name": "wake-probe",
        "version": "0.0.1",
        "description": "Disposable headless wake probe",
    }, indent=2), encoding="utf-8")
    (sc_dir / "sidecar.json").write_text(json.dumps({
        "description": "Phase 1/2 routing probe",
        "command": "python3",
        "args": ["probe.py"],
        "restart_policy": "never",
    }, indent=2), encoding="utf-8")
    (sc_dir / "probe.py").write_text(SIDECAR_PROBE_CODE, encoding="utf-8")

    cfg = home / ".gemini/config/config.json"
    cfg.parent.mkdir(parents=True, exist_ok=True)
    cfg.write_text(json.dumps({
        "sidecars": {"wake-probe/probe": {"enabled": True}}
    }, indent=2), encoding="utf-8")

    return home / ".gemini/antigravity/sidecar_data/wake-probe/probe/data"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--app-bin",
        default=os.environ.get("ANTIGRAVITY_APP_BIN", ""),
        help="Path to the Antigravity Desktop App binary (or set ANTIGRAVITY_APP_BIN).",
    )
    parser.add_argument(
        "--keep-home",
        action="store_true",
        help="Keep the disposable temporary HOME directory for inspection after the run.",
    )
    args = parser.parse_args()

    if not args.app_bin:
        print("error: pass --app-bin or set ANTIGRAVITY_APP_BIN", file=sys.stderr)
        return 2

    app_bin = Path(args.app_bin).resolve()
    ls_bin = app_bin.parent / "resources/bin/language_server"
    if not app_bin.is_file() or not ls_bin.is_file():
        print(f"error: expected app binary ({app_bin}) and language_server ({ls_bin})", file=sys.stderr)
        return 2
    if shutil.which("xvfb-run") is None:
        print("error: xvfb-run is required on headless Linux", file=sys.stderr)
        return 2

    home = Path(tempfile.mkdtemp(prefix="agent-wake-agy-probe-"))
    ext_home = Path(tempfile.mkdtemp(prefix="agent-wake-agy-ext-"))
    try:
        data_dir = setup_disposable_home(home)

        # Phase 1
        launch_and_wait(app_bin, home, data_dir / "phase1.json")
        if not (data_dir / "phase1.json").is_file():
            print("error: Phase 1 did not produce phase1.json", file=sys.stderr)
            return 1
        p1 = json.loads((data_dir / "phase1.json").read_text(encoding="utf-8"))

        # Phase 2 (after full quit & relaunch)
        launch_and_wait(app_bin, home, data_dir / "phase2.json")
        if not (data_dir / "phase2.json").is_file():
            print("error: Phase 2 did not produce phase2.json", file=sys.stderr)
            return 1
        p2 = json.loads((data_dir / "phase2.json").read_text(encoding="utf-8"))

        # Check brain/.system_generated/messages for restart notice & orphaned dirs
        brain_dir = home / ".gemini/antigravity/brain"
        idA = p1["ids"]["idA"]
        idB = p1["ids"]["idB"]
        idE = p1["ids"]["idE"]
        a_msgs = sorted((brain_dir / idA / ".system_generated/messages").glob("*.json"))
        restart_notice_seen = any(
            "subagents and background tasks have been stopped due to server restart"
            in m.read_text(encoding="utf-8", errors="replace")
            for m in a_msgs
        )
        b_msgs_dir_exists = (brain_dir / idB / ".system_generated/messages").exists()
        e_orphan_exists = (brain_dir / idE / ".system_generated/messages").exists()
        missing_orphan_exists = (
            brain_dir / "00000000-0000-0000-0000-000000000000/.system_generated/messages"
        ).exists()

        # Phase 3: non-sidecar external control
        ext = run_external_control(app_bin, ls_bin, ext_home)

        spawns = [
            json.loads(line)
            for line in (data_dir / "spawns.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

        summary = {
            "ls_version": p1.get("ls_version"),
            "controls": {
                "global_unlisted_sidecar_ran": (home / "GLOBAL_UNLISTED_RAN").exists(),
                "disabled_plugin_sidecar_ran": (home / "DISABLED_PLUG_RAN").exists(),
                "total_sidecar_spawns_across_2_launches": len(spawns),
            },
            "flag_validation": {
                "as_user_plus_title_rc": p1["flag_err_as_user_with_title"]["rc"],
                "model_without_as_user_rc": p1["flag_err_model_without_as_user"]["rc"],
                "unknown_queue_flag_rc": p1["flag_err_unknown_queue"]["rc"],
            },
            "phase1_routing": {
                "default_0step_rc": p1["send_A_default_0step"]["rc"],
                "default_0step_updated_time": "updateTime" in p1["get_A_after_default_0step"]["body"].get("state", {}),
                "as_user_rc": p1["send_A_as_user"]["rc"],
                "as_user_updated_time": "updateTime" in p1["get_A_after_as_user"]["body"].get("state", {}),
                "archived_default_rc": p1["send_D_archived_default"]["rc"],
                "archived_as_user_rc": p1["send_D_archived_as_user"]["rc"],
                "archived_still_true": p1["get_D_after_sends"]["body"].get("annotations", {}).get("archived"),
                "deleted_default_rc": p1["send_E_deleted_default"]["rc"],
                "deleted_as_user_rc": p1["send_E_deleted_as_user"]["rc"],
                "missing_default_rc": p1["send_missing_default"]["rc"],
                "missing_as_user_rc": p1["send_missing_as_user"]["rc"],
                "control_B_untouched": "updateTime" not in p1["get_B_after_phase1"]["body"].get("state", {}),
            },
            "phase2_post_relaunch": {
                "conversation_count_before": len(p2["list_before"]["body"].get("conversations", [])),
                "conversation_count_after": len(p2["list_after"]["body"].get("conversations", [])),
                "default_post_relaunch_rc": p2["send_A_default_post_relaunch"]["rc"],
                "as_user_post_relaunch_rc": p2["send_A_as_user_post_relaunch"]["rc"],
                "A_update_time_advanced_after_default": (
                    p2["get_A_after_default"]["body"]["state"].get("updateTime")
                    != p1["get_A_after_as_user"]["body"]["state"].get("updateTime")
                ),
                "A_update_time_advanced_after_as_user": (
                    p2["get_A_after_as_user"]["body"]["state"].get("updateTime")
                    != p2["get_A_after_default"]["body"]["state"].get("updateTime")
                ),
                "control_B_untouched": "updateTime" not in p2["get_B_after_phase2"]["body"].get("state", {}),
                "control_B_messages_dir_created": b_msgs_dir_exists,
                "deleted_E_orphan_messages_dir_created": e_orphan_exists,
                "missing_uuid_orphan_messages_dir_created": missing_orphan_exists,
                "server_restart_task_stop_notice_seen": restart_notice_seen,
            },
            "external_hub_control": ext,
        }
        print(json.dumps(summary, indent=2))
        if args.keep_home:
            print(f"# kept disposable homes: {home} and {ext_home}", file=sys.stderr)
        return 0
    finally:
        if not args.keep_home:
            shutil.rmtree(home, ignore_errors=True)
            shutil.rmtree(ext_home, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
