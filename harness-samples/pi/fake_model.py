#!/usr/bin/env python3
"""Deterministic fake OpenAI-compatible chat-completions server for pi fixtures.

Stateless: the scripted answer is chosen from the request body alone.
  * a marker in the FIRST user message picks the scenario,
  * a marker in the LAST user message can override it (resume, branches),
  * the number of tool-result messages after the last user message picks
    the turn within the scenario.

Usage: python3 -I fake_model.py --port-file FILE [--log FILE]
Binds 127.0.0.1 on a free port and writes the port number to --port-file.
"""

import argparse
import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MODEL_ID = "taipe-fake-model"
LOG_PATH = None


def text_of(message):
    content = message.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(p.get("text", "") for p in content if isinstance(p, dict))
    return ""


def tool_call(index, name, arguments):
    return {
        "index": index,
        "id": f"call_taipe_{name}_{index}",
        "type": "function",
        "function": {"name": name, "arguments": json.dumps(arguments)},
    }


def plan(body):
    """Return (reasoning, prose, tool_calls) for a request body."""
    messages = body.get("messages", [])
    user_idx = [i for i, m in enumerate(messages) if m.get("role") == "user"]
    if not user_idx:
        return None, "taipe: no user message", []
    first = text_of(messages[user_idx[0]])
    last = text_of(messages[user_idx[-1]])
    turn = sum(1 for m in messages[user_idx[-1] :] if m.get("role") == "tool")

    if first.lstrip().startswith("<conversation>"):
        return None, "TAIPE synthetic summary of the conversation.", []

    if "TAIPE_CHILD" in first:
        if turn == 0:
            return (
                "Child reasoning: run the echo command.",
                "Child running the command.",
                [tool_call(0, "bash", {"command": "echo taipe-child-output"})],
            )
        return None, "Child report: the command printed taipe-child-output.", []

    if "TAIPE_RESUME" in last:
        return None, "Resume final prose: second prompt answered.", []
    if "TAIPE_BRANCH_A" in last:
        return None, "Branch A prose.", []
    if "TAIPE_BRANCH_B" in last:
        return None, "Branch B prose.", []
    if "TAIPE_BRANCH_C" in last:
        return None, "Branch C prose.", []
    if "TAIPE_AFTER" in last:
        return None, "Prose after the session operation.", []

    if "TAIPE_PLAIN" in first:
        return (
            "Plain reasoning: no tools are needed.",
            "Plain final prose.",
            [],
        )

    if "TAIPE_TOOLS" in first:
        if turn == 0:
            return (
                "Tools reasoning: run echo and read a missing file.",
                "Tools prose before the calls.",
                [
                    tool_call(0, "bash", {"command": "echo taipe-tool-output"}),
                    tool_call(1, "read", {"path": "taipe-missing-file.txt"}),
                ],
            )
        return None, "Tools final prose: one call worked, one failed.", []

    if "TAIPE_SUBAGENT" in first:
        if turn == 0:
            return (
                "Parent reasoning: delegate to a subagent.",
                "Parent prose before spawning the subagent.",
                [
                    tool_call(
                        0,
                        "subagent",
                        {
                            "agent": "worker",
                            "task": "TAIPE_CHILD run `echo taipe-child-output` and report back",
                        },
                    )
                ],
            )
        return None, "Parent final prose: the subagent reported back.", []

    if "TAIPE_BRANCH" in first or "TAIPE_EXTRAS" in first:
        return "Root reasoning.", "Root prose.", []

    return None, "taipe: unknown scenario", []


def chunk(delta, finish=None, usage=None):
    obj = {
        "id": "chatcmpl-taipe",
        "object": "chat.completion.chunk",
        "created": 0,
        "model": MODEL_ID,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
    }
    if usage is not None:
        obj["usage"] = usage
    return obj


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _json(self, status, obj):
        data = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.rstrip("/").endswith("/models"):
            self._json(200, {"object": "list", "data": [{"id": MODEL_ID, "object": "model"}]})
        else:
            self._json(200, {"ok": True})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length)
        try:
            body = json.loads(raw)
        except ValueError:
            self._json(400, {"error": {"message": "bad json"}})
            return
        if LOG_PATH:
            with open(LOG_PATH, "a", encoding="utf-8") as f:
                f.write(json.dumps({"path": self.path, "body": body}) + "\n")
        if not self.path.split("?")[0].endswith("/chat/completions"):
            self._json(404, {"error": {"message": "unknown path " + self.path}})
            return

        reasoning, prose, calls = plan(body)
        usage = {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
        chunks = [chunk({"role": "assistant", "content": ""})]
        if reasoning:
            chunks.append(chunk({"reasoning_content": reasoning}))
        if prose:
            chunks.append(chunk({"content": prose}))
        if calls:
            chunks.append(chunk({"tool_calls": calls}))
        chunks.append(chunk({}, finish="tool_calls" if calls else "stop", usage=usage))

        if body.get("stream"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            for c in chunks:
                self.wfile.write(b"data: " + json.dumps(c).encode() + b"\n\n")
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
            self.close_connection = True
        else:
            message = {"role": "assistant", "content": prose or ""}
            if reasoning:
                message["reasoning_content"] = reasoning
            if calls:
                message["tool_calls"] = [{k: v for k, v in c.items() if k != "index"} for c in calls]
            self._json(
                200,
                {
                    "id": "chatcmpl-taipe",
                    "object": "chat.completion",
                    "created": 0,
                    "model": MODEL_ID,
                    "choices": [
                        {
                            "index": 0,
                            "message": message,
                            "finish_reason": "tool_calls" if calls else "stop",
                        }
                    ],
                    "usage": usage,
                },
            )


def main():
    global LOG_PATH
    ap = argparse.ArgumentParser()
    ap.add_argument("--port-file", required=True)
    ap.add_argument("--log")
    args = ap.parse_args()
    LOG_PATH = args.log
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    with open(args.port_file, "w", encoding="utf-8") as f:
        f.write(str(server.server_address[1]))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    sys.exit(0)


if __name__ == "__main__":
    main()
