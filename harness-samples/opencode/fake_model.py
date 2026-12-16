#!/usr/bin/env python3
"""Deterministic fake OpenAI-compatible chat-completions server for OpenCode fixtures.

Stateless: the scripted answer is derived from the request body alone.
  scenario = the TAIPE_* marker in the last user message that carries one
  turn     = number of tool-result messages after that user message
  TAIPE_SUBAGENT also looks for a <background-result> user message, which the harness
  injects when the background subagent finishes.
A request without tools is a side request (title generation) and gets a fixed title.

Run:  python3 -I fake_model.py --port 0 --port-file PORTFILE [--log-dir DIR]
"""

import argparse
import json
import os
import re
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MARKER = re.compile(r"TAIPE_(PLAIN|TOOLS|SUBAGENT|CHILD|RESUME)")
MISSING_FILE = "/nonexistent/taipe-missing-file.txt"
CHILD_PROMPT = "TAIPE_CHILD Run the shell command `echo taipe-child-output` and report its output back."
USAGE = {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120}

LOG_DIR = None
LOG_LOCK = threading.Lock()
LOG_SEQ = [0]
CHUNK_DELAY = 0.0


def text_of(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(p.get("text", "") for p in content if isinstance(p, dict) and isinstance(p.get("text"), str))
    return ""


def classify(body):
    messages = body.get("messages") or []
    scenario, at = None, -1
    for i, m in enumerate(messages):
        if m.get("role") != "user":
            continue
        found = MARKER.findall(text_of(m.get("content")))
        if found:
            scenario, at = found[-1], i
    turn = sum(1 for m in messages[at + 1 :] if m.get("role") == "tool")
    return scenario, turn


def background_results(body):
    """Count the harness's <background-result> user messages (a finished background subagent)."""
    return sum(
        1
        for m in body.get("messages") or []
        if m.get("role") == "user" and "<background-result" in text_of(m.get("content"))
    )


def tool_names(body):
    return [t.get("function", {}).get("name") for t in body.get("tools") or []]


def pick(names, *candidates):
    for c in candidates:
        if c in names:
            return c
    return candidates[0]


def plan_for(body):
    """Return dict(reasoning=str|None, text=str|None, calls=[(id, name, args)])."""
    names = tool_names(body)
    scenario, turn = classify(body)
    if not names:
        return dict(reasoning=None, text="Taipe fixture %s" % (scenario or "session"), calls=[])
    shell = pick(names, "shell", "bash")
    read = pick(names, "read")
    sub = pick(names, "subagent", "task")
    if scenario == "PLAIN":
        return dict(
            reasoning="taipe-reasoning: the user wants a plain answer, no tools needed.",
            text="taipe-prose: this is the plain answer.",
            calls=[],
        )
    if scenario == "TOOLS":
        if turn == 0:
            return dict(
                reasoning="taipe-reasoning: run one shell command and read one missing file.",
                text="taipe-prose: running two tools now.",
                calls=[
                    (
                        "call_taipe_tools_1",
                        shell,
                        {"command": "echo taipe-tool-output", "description": "Print the taipe marker"},
                    ),
                    (
                        "call_taipe_tools_2",
                        read,
                        {"filePath": MISSING_FILE, "file_path": MISSING_FILE, "path": MISSING_FILE},
                    ),
                ],
            )
        return dict(reasoning=None, text="taipe-prose: tools finished; one succeeded and one failed.", calls=[])
    if scenario == "SUBAGENT":
        if turn == 0:
            return dict(
                reasoning="taipe-reasoning: delegate to a subagent.",
                text="taipe-prose: spawning a subagent.",
                calls=[
                    (
                        "call_taipe_subagent_1",
                        sub,
                        {
                            "description": "taipe child task",
                            "prompt": CHILD_PROMPT,
                            "subagent_type": "general",
                            "agent": "general",
                        },
                    )
                ],
            )
        if not background_results(body):
            return dict(reasoning=None, text="taipe-prose: waiting for the subagent.", calls=[])
        return dict(reasoning=None, text="taipe-prose: the subagent reported taipe-child-output.", calls=[])
    if scenario == "CHILD":
        if turn == 0:
            return dict(
                reasoning="taipe-reasoning: child runs the echo.",
                text=None,
                calls=[
                    (
                        "call_taipe_child_1",
                        shell,
                        {"command": "echo taipe-child-output", "description": "Print the child marker"},
                    )
                ],
            )
        return dict(reasoning=None, text="taipe-prose: child done, output was taipe-child-output.", calls=[])
    if scenario == "RESUME":
        return dict(
            reasoning=None, text="taipe-prose: resumed the session and answered the second prompt.", calls=[]
        )
    return dict(reasoning=None, text="taipe-prose: no scenario marker found.", calls=[])


def restrict_args(body, name, args):
    """Keep only the argument names the tool's JSON schema declares, when it declares any."""
    for t in body.get("tools") or []:
        fn = t.get("function", {})
        if fn.get("name") == name:
            props = (fn.get("parameters") or {}).get("properties")
            if isinstance(props, dict) and props:
                return {k: v for k, v in args.items() if k in props}
    return args


def encoded_args(body, name, args):
    return json.dumps(restrict_args(body, name, args), sort_keys=True)


def chunks(body, plan):
    model = body.get("model", "taipe-model")

    def chunk(delta, finish=None, usage=None):
        c = {
            "id": "chatcmpl-taipe",
            "object": "chat.completion.chunk",
            "created": 1700000000,
            "model": model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
        }
        if usage:
            c["usage"] = usage
        return c

    yield chunk({"role": "assistant", "content": ""})
    if plan["reasoning"]:
        r = plan["reasoning"]
        half = len(r) // 2
        yield chunk({"reasoning_content": r[:half]})
        yield chunk({"reasoning_content": r[half:]})
    if plan["text"]:
        t = plan["text"]
        half = len(t) // 2
        yield chunk({"content": t[:half]})
        yield chunk({"content": t[half:]})
    for i, (cid, name, args) in enumerate(plan["calls"]):
        a = encoded_args(body, name, args)
        half = len(a) // 2
        yield chunk(
            {
                "tool_calls": [
                    {"index": i, "id": cid, "type": "function", "function": {"name": name, "arguments": a[:half]}}
                ]
            }
        )
        yield chunk({"tool_calls": [{"index": i, "function": {"arguments": a[half:]}}]})
    yield chunk({}, finish="tool_calls" if plan["calls"] else "stop", usage=USAGE)


def whole(body, plan):
    msg = {"role": "assistant", "content": plan["text"] or ""}
    if plan["reasoning"]:
        msg["reasoning_content"] = plan["reasoning"]
    if plan["calls"]:
        msg["tool_calls"] = [
            {"id": cid, "type": "function", "function": {"name": n, "arguments": encoded_args(body, n, a)}}
            for cid, n, a in plan["calls"]
        ]
    return {
        "id": "chatcmpl-taipe",
        "object": "chat.completion",
        "created": 1700000000,
        "model": body.get("model", "taipe-model"),
        "choices": [{"index": 0, "message": msg, "finish_reason": "tool_calls" if plan["calls"] else "stop"}],
        "usage": USAGE,
    }


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        pass

    def _json(self, code, obj):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.rstrip("/").endswith("/models"):
            self._json(200, {"object": "list", "data": [{"id": "taipe-model", "object": "model"}]})
        else:
            self._json(404, {"error": {"message": "not found"}})

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        try:
            body = json.loads(raw)
        except ValueError:
            return self._json(400, {"error": {"message": "bad json"}})
        plan = plan_for(body)
        if LOG_DIR:
            with LOG_LOCK:
                LOG_SEQ[0] += 1
                n = LOG_SEQ[0]
            record = {
                "path": self.path,
                "classified": classify(body),
                "tools": tool_names(body),
                "plan": plan,
                "body": body,
            }
            with open(os.path.join(LOG_DIR, "req-%03d.json" % n), "w") as f:
                json.dump(record, f, indent=1)
        if not body.get("stream"):
            return self._json(200, whole(body, plan))
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        for c in chunks(body, plan):
            self.wfile.write(b"data: " + json.dumps(c).encode() + b"\n\n")
            self.wfile.flush()
            if CHUNK_DELAY:
                time.sleep(CHUNK_DELAY)
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()
        self.close_connection = True


def main():
    global LOG_DIR, CHUNK_DELAY
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=0)
    ap.add_argument("--port-file")
    ap.add_argument("--log-dir")
    ap.add_argument("--chunk-delay", type=float, default=0.0, help="seconds to sleep after each SSE chunk")
    args = ap.parse_args()
    CHUNK_DELAY = args.chunk_delay
    if args.log_dir:
        os.makedirs(args.log_dir, exist_ok=True)
        LOG_DIR = args.log_dir
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    port = srv.server_address[1]
    if args.port_file:
        with open(args.port_file + ".tmp", "w") as f:
            f.write(str(port))
        os.replace(args.port_file + ".tmp", args.port_file)
    print("fake model listening on 127.0.0.1:%d" % port, file=sys.stderr, flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
