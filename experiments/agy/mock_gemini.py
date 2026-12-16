#!/usr/bin/env python3
"""Deterministic local mock Gemini SSE server for Antigravity CLI (agy) probes.

Uses agy's documented BYO Gemini endpoint configuration:
  - settings.json: {"modelProvider": "gemini"}
  - env: GEMINI_API_KEY=<synthetic> and GOOGLE_GEMINI_BASE_URL=http://127.0.0.1:<port>

Synthetic triggers recognized in the latest non-functionResponse content item:
  - FORCE_HTTP_500                       -> responds HTTP 500 JSON error
  - TOOL_CALL::<tool_name>::<json_args>  -> responds with a Gemini functionCall part
  - (otherwise)                          -> responds with text "MOCK_REPLY seq=<N>"
"""

from __future__ import annotations

import argparse
import json
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MARKER_RE = re.compile(r"\b(?:MARKER|WAKE|DRAFT|TIMER|STREAM|ACP|HOOK|P1|P2|FORK|SESSION)_[A-Z0-9_]+\b")
TOOL_CALL_RE = re.compile(r"TOOL_CALL::([a-zA-Z0-9_]+)::(\{.*\})")


def extract_content_texts(body: dict) -> list[tuple[str, str]]:
    items: list[tuple[str, str]] = []
    for content in body.get("contents", []):
        role = content.get("role", "")
        parts: list[str] = []
        for part in content.get("parts", []):
            if "text" in part:
                parts.append(part["text"])
            elif "functionResponse" in part:
                parts.append("FUNC_RESP:" + json.dumps(part["functionResponse"])[:240])
            elif "functionCall" in part:
                parts.append("FUNC_CALL:" + json.dumps(part["functionCall"])[:240])
        items.append((role, "\n".join(parts)))
    return items


def latest_user_request_text(items: list[tuple[str, str]]) -> str:
    """Return the latest user-turn text if no model/functionResponse turn follows it.

    On resumed conversations, agy appends a server-restart <SYSTEM_MESSAGE>
    after the user's <USER_REQUEST>. Looking past trailing <SYSTEM_MESSAGE>
    entries lets resumed turns trigger synthetic TOOL_CALL / FORCE_HTTP_500
    directives without re-triggering once a tool response has been recorded.
    """
    for role, text in reversed(items):
        if text.startswith("FUNC_RESP:") or role == "model":
            return ""
        if "<SYSTEM_MESSAGE>" in text and "<USER_REQUEST>" not in text:
            continue
        return text
    return ""


def make_handler(log_path: str):
    state = {"seq": 0}

    class MockGeminiHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b"{}"
            body = json.loads(raw.decode("utf-8"))

            state["seq"] += 1
            seq = state["seq"]
            items = extract_content_texts(body)
            all_text = "\n".join(text for _, text in items)
            tail_text = items[-1][1] if items else ""
            trigger_text = latest_user_request_text(items)
            markers = sorted(set(MARKER_RE.findall(all_text)))
            tail_markers = sorted(set(MARKER_RE.findall(tail_text)))

            record = {
                "seq": seq,
                "ts": round(time.time(), 3),
                "path": self.path,
                "num_contents": len(items),
                "markers": markers,
                "tail_markers": tail_markers,
                "has_restart_notice": "All your subagents and background tasks have been stopped due to server restart" in all_text,
                "tail_excerpt": tail_text[:320],
            }
            with open(log_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(record) + "\n")

            if "FORCE_HTTP_500" in trigger_text:
                err = json.dumps({"error": {"code": 500, "message": "synthetic mock 500", "status": "INTERNAL"}}).encode()
                self.send_response(500)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(err)))
                self.end_headers()
                self.wfile.write(err)
                return

            tool_match = TOOL_CALL_RE.search(trigger_text)
            if tool_match:
                tool_name = tool_match.group(1)
                tool_args = json.loads(tool_match.group(2))
                reply_part: dict = {"functionCall": {"name": tool_name, "args": tool_args}}
            else:
                marker_summary = ",".join(markers) if markers else "none"
                reply_part = {"text": f"MOCK_REPLY seq={seq} markers={marker_summary}\n"}

            chunk = {
                "candidates": [
                    {
                        "content": {"role": "model", "parts": [reply_part]},
                        "finishReason": "STOP",
                    }
                ],
                "usageMetadata": {
                    "promptTokenCount": 20 * seq,
                    "candidatesTokenCount": 10,
                    "totalTokenCount": 20 * seq + 10,
                },
            }
            payload = f"data: {json.dumps(chunk)}\n\n".encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    return MockGeminiHandler


def main() -> None:
    parser = argparse.ArgumentParser(description="Run local mock Gemini SSE server.")
    parser.add_argument("--log", required=True, help="JSONL request log path")
    parser.add_argument("--port-file", required=True, help="File to write bound TCP port")
    parser.add_argument("--port", type=int, default=0, help="TCP port (0 = ephemeral)")
    args = parser.parse_args()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(args.log))
    bound_port = server.server_address[1]
    with open(args.port_file, "w", encoding="utf-8") as fh:
        fh.write(f"{bound_port}\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
