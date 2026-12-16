"""Deterministic fake OpenAI Chat Completions server for taipe fixtures.

usage: python3 -I fake_model.py PORT_FILE [REQUEST_LOG]

Binds 127.0.0.1 on a free port, writes the port to PORT_FILE and serves
POST .../chat/completions. Stateless: the scenario comes from the first
TAIPE_* marker in the request's user messages, the turn from the count of
tool-result messages.
"""

import json
import re
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MARKER = re.compile(r"TAIPE_(PLAIN|TOOLS|SUBAGENT|CHILD|RESUME)")
REQUEST_LOG = open(sys.argv[2], "a") if len(sys.argv) > 2 else None


def text_of(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(p.get("text", "") for p in content if isinstance(p, dict))
    return ""


def call(index, call_id, name, args):
    return {
        "tool_calls": [
            {
                "index": index,
                "id": call_id,
                "type": "function",
                "function": {"name": name, "arguments": json.dumps(args)},
            }
        ]
    }


def plan(body):
    msgs = body.get("messages", [])
    users = [text_of(m.get("content")) for m in msgs if m.get("role") == "user"]
    tool_results = sum(1 for m in msgs if m.get("role") == "tool")
    markers = MARKER.findall("\n".join(users))
    if not body.get("tools") or not markers:
        return [{"content": "Taipe fixture"}], "stop"
    scenario = markers[0]
    if scenario == "PLAIN":
        return [
            {"reasoning_content": "taipe-reasoning: no tool is needed"},
            {"content": "taipe-plain-answer"},
        ], "stop"
    if scenario == "TOOLS":
        if tool_results == 0:
            return [
                {"reasoning_content": "taipe-reasoning: run echo, then read a missing file"},
                {"content": "taipe-prose-before-tools"},
                call(0, "call_taipe_echo", "Bash", {"command": "echo taipe-tool-output", "description": "echo"}),
                call(1, "call_taipe_fail", "Read", {"file_path": "/nonexistent/taipe-missing-file.txt"}),
            ], "tool_calls"
        if "RESUME" in markers:
            return [{"content": "taipe-resume-answer"}], "stop"
        return [{"content": "taipe-tools-final-answer"}], "stop"
    if scenario == "SUBAGENT":
        if tool_results == 0:
            return [
                {"reasoning_content": "taipe-reasoning: delegate to a subagent"},
                {"content": "taipe-prose-before-subagent"},
                call(
                    0,
                    "call_taipe_agent",
                    "Agent",
                    {
                        "description": "taipe child task",
                        "prompt": "TAIPE_CHILD run `echo taipe-child-output` and report back",
                        "subagent_type": "general-purpose",
                    },
                ),
            ], "tool_calls"
        return [{"content": "taipe-subagent-parent-final-answer"}], "stop"
    if scenario == "CHILD":
        if tool_results == 0:
            return [
                {"reasoning_content": "taipe-child-reasoning: run echo"},
                call(0, "call_taipe_child_echo", "Bash", {"command": "echo taipe-child-output", "description": "echo"}),
            ], "tool_calls"
        return [{"content": "taipe-child-final-answer: taipe-child-output"}], "stop"
    return [{"content": "taipe-resume-answer"}], "stop"


def merged(deltas):
    msg = {"role": "assistant", "content": ""}
    for delta in deltas:
        for key, value in delta.items():
            if key == "tool_calls":
                msg.setdefault("tool_calls", []).extend(value)
            else:
                msg[key] = msg.get(key, "") + value
    return msg


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def reply_json(self, obj):
        data = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.reply_json({"object": "list", "data": [{"id": "glm-fake", "object": "model"}]})

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("content-length", "0")))
        try:
            body = json.loads(raw)
        except ValueError:
            body = {}
        if REQUEST_LOG:
            REQUEST_LOG.write(json.dumps({"path": self.path, "body": body}) + "\n")
            REQUEST_LOG.flush()
        deltas, finish = plan(body)
        usage = {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120}
        base = {"id": "chatcmpl-taipe", "created": 0, "model": "glm-fake"}
        if not body.get("stream"):
            choice = {"index": 0, "message": merged(deltas), "finish_reason": finish}
            self.reply_json({**base, "object": "chat.completion", "choices": [choice], "usage": usage})
            return
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("connection", "close")
        self.end_headers()
        steps = [({"role": "assistant", "content": ""}, None)]
        steps += [(delta, None) for delta in deltas]
        steps.append(({}, finish))
        for delta, reason in steps:
            chunk = {
                **base,
                "object": "chat.completion.chunk",
                "choices": [{"index": 0, "delta": delta, "finish_reason": reason}],
            }
            if reason:
                chunk["usage"] = usage
            self.wfile.write(b"data: " + json.dumps(chunk).encode() + b"\n\n")
            self.wfile.flush()
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()
        self.close_connection = True


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[1], "w") as port_file:
    port_file.write(str(server.server_address[1]))
server.serve_forever()
