#!/usr/bin/env python3
"""Minimal PTY wrapper for running a real interactive OpenCode TUI instance.

Used strictly for launching real TUI views in a headless Linux environment and,
in the draft-preservation probe only, simulating a human user typing into their
own prompt textarea. Never used to submit wake prompts.
"""
import fcntl
import json
import os
import pty
import select
import signal
import struct
import subprocess
import sys
import termios
import time

def main():
    cmd = sys.argv[1:]
    if not cmd:
        sys.exit("usage: pty-tui.py <opencode-bin> [args...]")

    output_log = os.environ.get("AW_PTY_LOG")
    type_after_file = os.environ.get("AW_PTY_TYPE_FILE")

    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 32, 110, 0, 0))

    proc = subprocess.Popen(
        cmd,
        stdin=slave,
        stdout=slave,
        stderr=slave,
        cwd=os.environ.get("AW_PTY_CWD", os.getcwd()),
        close_fds=True,
    )
    os.close(slave)

    stopping = False

    def handle_stop(signum, _frame):
        nonlocal stopping
        stopping = True
        try:
            proc.terminate()
        except ProcessLookupError:
            pass

    signal.signal(signal.SIGTERM, handle_stop)
    signal.signal(signal.SIGINT, handle_stop)

    total_bytes = 0
    chunks = []
    try:
        while True:
            if type_after_file and os.path.exists(type_after_file):
                try:
                    with open(type_after_file, "r", encoding="utf-8") as f:
                        payload = json.load(f)
                    os.unlink(type_after_file)
                    text = payload.get("text", "")
                    if text:
                        os.write(master, text.encode("utf-8"))
                except Exception:
                    pass

            r, _, _ = select.select([master], [], [], 0.05)
            if r:
                try:
                    data = os.read(master, 65536)
                    if not data:
                        break
                    total_bytes += len(data)
                    chunks.append(data)
                except OSError:
                    break

            if proc.poll() is not None:
                # Drain any remaining buffered bytes.
                for _ in range(5):
                    r2, _, _ = select.select([master], [], [], 0.05)
                    if not r2:
                        break
                    try:
                        data = os.read(master, 65536)
                        if not data:
                            break
                        total_bytes += len(data)
                        chunks.append(data)
                    except OSError:
                        break
                break
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=2)
        os.close(master)

    if output_log:
        with open(output_log, "wb") as f:
            f.write(b"".join(chunks))

    print(json.dumps({"exitCode": proc.returncode, "ptyBytes": total_bytes}))

if __name__ == "__main__":
    main()
