"""Fake OpenAI-compatible chat completions server for taipe fixtures.

Usage: python3 -I fake_model.py PORT_FILE
Binds a free port on 127.0.0.1, writes the port number to PORT_FILE and
serves until killed. The answer depends only on the request body: a marker
in the user messages picks the scenario, the number of tool-result
messages picks the turn.
"""

import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CREATED = 1767225600
USAGE = {"prompt_tokens": 11, "completion_tokens": 7, "total_tokens": 18}
CHILD = "TAIPE_CHILD"


def text_of(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return " ".join(p.get("text", "") for p in content if isinstance(p, dict))
    return ""


def call(call_id, name, args):
    return {
        "id": call_id,
        "type": "function",
        "function": {"name": name, "arguments": json.dumps(args, sort_keys=True)},
    }


def decide(body):
    msgs = body.get("messages", [])
    user = " ".join(text_of(m.get("content")) for m in msgs if m.get("role") == "user")
    turn = sum(1 for m in msgs if m.get("role") == "tool")
    if not body.get("tools"):
        return None, "taipe side-query answer", []
    if CHILD in user:
        if turn == 0:
            return (
                "taipe child reasoning: run the echo command",
                "taipe child prose: running the command",
                [
                    call(
                        "call_taipe_child_shell_1",
                        "run_shell_command",
                        {"command": "echo taipe-child-output", "description": "echo"},
                    )
                ],
            )
        return None, "taipe child final: the command printed taipe-child-output", []
    if "TAIPE_RESUME" in user:
        return None, "taipe resume prose: second prompt answered", []
    if "TAIPE_PLAIN" in user:
        return "taipe plain reasoning: no tools needed", "taipe plain prose: hello", []
    if "TAIPE_TOOLS" in user:
        if turn == 0:
            return (
                "taipe tools reasoning: run echo and read a missing file",
                "taipe tools prose: calling two tools",
                [
                    call(
                        "call_taipe_shell_1",
                        "run_shell_command",
                        {"command": "echo taipe-tool-output", "description": "echo"},
                    ),
                    call(
                        "call_taipe_fail_2",
                        "read_file",
                        {"file_path": "/nonexistent/taipe-missing-file.txt"},
                    ),
                ],
            )
        return None, "taipe tools final: one tool succeeded and one failed", []
    if "TAIPE_SUBAGENT" in user:
        if turn == 0:
            return (
                "taipe parent reasoning: delegate to a subagent",
                "taipe parent prose: spawning a subagent",
                [
                    call(
                        "call_taipe_agent_1",
                        "agent",
                        {
                            "description": "Run echo",
                            "prompt": CHILD
                            + " run `echo taipe-child-output` and report back",
                            "subagent_type": "general-purpose",
                            "run_in_background": False,
                        },
                    )
                ],
            )
        return None, "taipe parent final: the subagent reported back", []
    return None, "taipe default answer", []


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def send_json(self, obj):
        data = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.send_json(
            {"object": "list", "data": [{"id": "taipe-fake-model", "object": "model"}]}
        )

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        try:
            body = json.loads(raw)
        except ValueError:
            body = {}
        reasoning, text, calls = decide(body)
        model = body.get("model", "taipe-fake-model")
        finish = "tool_calls" if calls else "stop"
        if not body.get("stream"):
            msg = {"role": "assistant", "content": text}
            if reasoning:
                msg["reasoning_content"] = reasoning
            if calls:
                msg["tool_calls"] = calls
            self.send_json(
                {
                    "id": "chatcmpl-taipe-fake",
                    "object": "chat.completion",
                    "created": CREATED,
                    "model": model,
                    "choices": [{"index": 0, "message": msg, "finish_reason": finish}],
                    "usage": USAGE,
                }
            )
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()

        def chunk(delta, finish_reason=None, usage=False):
            obj = {
                "id": "chatcmpl-taipe-fake",
                "object": "chat.completion.chunk",
                "created": CREATED,
                "model": model,
                "choices": [
                    {"index": 0, "delta": delta, "finish_reason": finish_reason}
                ],
            }
            if usage:
                obj["usage"] = USAGE
            self.wfile.write(("data: " + json.dumps(obj) + "\n\n").encode())
            self.wfile.flush()

        chunk({"role": "assistant", "content": ""})
        if reasoning:
            chunk({"reasoning_content": reasoning})
        if text:
            chunk({"content": text})
        for i, c in enumerate(calls):
            chunk({"tool_calls": [dict(c, index=i)]})
        chunk({}, finish, True)
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()
        self.close_connection = True


if __name__ == "__main__":
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    with open(sys.argv[1], "w") as f:
        f.write(str(server.server_address[1]))
    server.serve_forever()
