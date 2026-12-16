"""Scripted stand-in for the OpenAI Responses API, for generating Codex CLI session fixtures.

Stateless and deterministic: the scenario is the marker in the latest user message that
carries one (the first user message of a fresh session), and the turn is the number of
tool outputs that follow that message in the request.

usage: python3 -I fake_model.py --port-file PATH [--port N] [--request-log PATH]
"""

import argparse
import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MARKERS = ("TAIPE_PLAIN", "TAIPE_TOOLS", "TAIPE_SUBAGENT", "TAIPE_CHILD", "TAIPE_RESUME")
OUTPUT_TYPES = ("function_call_output", "custom_tool_call_output")
UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
CHILD_PROMPT = "TAIPE_CHILD run `echo taipe-child-output` and report back"
REQUEST_LOG = None


def message_text(item):
    content = item.get("content")
    if isinstance(content, str):
        return content
    return "\n".join(
        part["text"]
        for part in content or []
        if isinstance(part, dict) and isinstance(part.get("text"), str)
    )


def classify(body):
    items = body.get("input") or []
    marker, index = None, -1
    for i, item in enumerate(items):
        if item.get("type", "message") != "message" or item.get("role") != "user":
            continue
        text = message_text(item)
        if text.lstrip().startswith("<"):
            continue
        for candidate in MARKERS:
            if candidate in text:
                marker, index = candidate, i
    outputs = [item for item in items[index + 1 :] if item.get("type") in OUTPUT_TYPES]
    return marker, outputs


def function_tools(body):
    tools = {}
    for tool in body.get("tools") or []:
        if tool.get("type") == "function" and tool.get("name"):
            tools[tool["name"]] = (None, tool)
        for nested in tool.get("tools") or []:
            if nested.get("name"):
                tools[nested["name"]] = (tool.get("name"), nested)
    return tools


def properties(tool):
    return (tool.get("parameters") or {}).get("properties") or {}


class Turn:
    def __init__(self, marker, turn):
        self.prefix = f"{(marker or 'none').lower()}_{turn}"
        self.items = []

    def _id(self, kind):
        return f"{kind}_{self.prefix}_{len(self.items)}"

    def reasoning(self, text):
        self.items.append(
            {
                "type": "reasoning",
                "id": self._id("rs"),
                "summary": [{"type": "summary_text", "text": text}],
                "encrypted_content": "TAIPE-SYNTHETIC-ENCRYPTED-REASONING-" + self._id("blob"),
            }
        )

    def prose(self, text, phase):
        self.items.append(
            {
                "type": "message",
                "id": self._id("msg"),
                "role": "assistant",
                "phase": phase,
                "content": [{"type": "output_text", "text": text, "annotations": []}],
            }
        )

    def call(self, name, arguments, namespace=None):
        item = {
            "type": "function_call",
            "id": self._id("fc"),
            "call_id": self._id("call"),
            "name": name,
            "arguments": json.dumps(arguments, sort_keys=True),
        }
        if namespace:
            item["namespace"] = namespace
        self.items.append(item)

    def shell(self, tools, command):
        if "exec_command" in tools:
            self.call("exec_command", {"cmd": command})
        elif "shell_command" in tools:
            self.call("shell_command", {"command": command})
        else:
            self.call("shell", {"command": ["bash", "-lc", command]})


def script(body):
    marker, outputs = classify(body)
    tools = function_tools(body)
    turn = Turn(marker, len(outputs))
    if marker == "TAIPE_PLAIN":
        turn.reasoning("**Taipe plain** Synthetic reasoning summary before answering.")
        turn.prose("Synthetic plain answer: taipe-plain-response.", "final_answer")
    elif marker == "TAIPE_TOOLS":
        if not outputs:
            turn.reasoning("**Taipe tools** Synthetic reasoning summary before two tool calls.")
            turn.prose("Synthetic commentary: running two tools.", "commentary")
            turn.shell(tools, "echo taipe-tool-output")
            turn.call("taipe_missing_tool", {"reason": "synthetic call that fails"})
        else:
            turn.prose("Synthetic final answer after tools: taipe-tools-response.", "final_answer")
    elif marker == "TAIPE_SUBAGENT":
        spawn = tools.get("spawn_agent")
        wait = tools.get("wait_agent") or tools.get("wait")
        if not outputs and spawn:
            namespace, tool = spawn
            arguments = {"message": CHILD_PROMPT}
            if "task_name" in properties(tool):
                arguments["task_name"] = "taipe_child"
            turn.reasoning("**Taipe subagent** Synthetic reasoning summary before delegating.")
            turn.call("spawn_agent", arguments, namespace)
        elif len(outputs) == 1 and wait:
            namespace, tool = wait
            arguments = {"timeout_ms": 30000}
            if "targets" in properties(tool):
                arguments["targets"] = UUID_RE.findall(json.dumps(outputs[0].get("output")))[:1]
            turn.call(tool["name"], arguments, namespace)
        else:
            turn.prose("Synthetic parent answer after subagent: taipe-subagent-response.", "final_answer")
    elif marker == "TAIPE_CHILD":
        if not outputs:
            turn.reasoning("**Taipe child** Synthetic child reasoning summary.")
            turn.shell(tools, "echo taipe-child-output")
        else:
            turn.prose("Synthetic child report: taipe-child-response.", "final_answer")
    elif marker == "TAIPE_RESUME":
        turn.prose("Synthetic answer to the resumed prompt: taipe-resume-response.", "final_answer")
    else:
        turn.prose("Synthetic fallback answer: taipe-fallback-response.", "final_answer")
    return turn


def sse(turn):
    response_id = f"resp_{turn.prefix}"
    events = [{"type": "response.created", "response": {"id": response_id}}]
    for index, item in enumerate(turn.items):
        events.append({"type": "response.output_item.added", "output_index": index, "item": item})
        events.append({"type": "response.output_item.done", "output_index": index, "item": item})
    events.append(
        {
            "type": "response.completed",
            "response": {
                "id": response_id,
                "usage": {
                    "input_tokens": 100,
                    "input_tokens_details": {"cached_tokens": 0},
                    "output_tokens": 20,
                    "output_tokens_details": {"reasoning_tokens": 5},
                    "total_tokens": 120,
                },
            },
        }
    )
    return "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events).encode()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def reply(self, content_type, payload):
        self.send_response(200)
        self.send_header("content-type", content_type)
        self.send_header("content-length", str(len(payload)))
        self.send_header("connection", "close")
        self.end_headers()
        self.wfile.write(payload)
        self.wfile.flush()
        self.close_connection = True

    def do_GET(self):
        self.reply("application/json", b'{"object":"list","data":[],"models":[]}')

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("content-length", "0")))
        try:
            body = json.loads(raw)
        except ValueError:
            body = {}
        if REQUEST_LOG:
            with open(REQUEST_LOG, "a") as log:
                log.write(json.dumps({"path": self.path, "body": body}) + "\n")
        if self.path.split("?")[0].rstrip("/").endswith("/responses"):
            self.reply("text/event-stream", sse(script(body)))
        else:
            self.reply("application/json", b"{}")


def main():
    global REQUEST_LOG
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--port-file", required=True)
    parser.add_argument("--request-log")
    args = parser.parse_args()
    REQUEST_LOG = args.request_log
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    with open(args.port_file, "w") as port_file:
        port_file.write(str(server.server_address[1]))
    server.serve_forever()


if __name__ == "__main__":
    main()
