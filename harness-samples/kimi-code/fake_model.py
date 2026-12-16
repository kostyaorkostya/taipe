import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

USAGE = {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120}


def text_of(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return " ".join(p.get("text", "") for p in content if isinstance(p, dict))
    return ""


def call(call_id, name, args):
    return {"id": call_id, "name": name, "args": args}


def plan(body):
    messages = body.get("messages", [])
    users = [text_of(m.get("content")) for m in messages if m.get("role") == "user"]
    first = users[0] if users else ""
    tool_results = sum(1 for m in messages if m.get("role") == "tool")
    if "TAIPE_CHILD" in first:
        if tool_results == 0:
            return {
                "id": "taipe-child-1",
                "reasoning": "Child reasoning: run the echo command.",
                "text": "Child prose: running the command.",
                "calls": [call("call_taipe_child_1", "Bash", {"command": "echo taipe-child-output"})],
            }
        return {"id": "taipe-child-2", "text": "Child final prose: the command printed taipe-child-output."}
    if "TAIPE_SUBAGENT" in first:
        if tool_results == 0:
            return {
                "id": "taipe-subagent-1",
                "reasoning": "Parent reasoning: delegate to a subagent.",
                "text": "Parent prose: spawning a subagent.",
                "calls": [
                    call(
                        "call_taipe_subagent_1",
                        "Agent",
                        {
                            "prompt": "TAIPE_CHILD run `echo taipe-child-output` and report back",
                            "description": "Run echo command",
                        },
                    )
                ],
            }
        return {"id": "taipe-subagent-2", "text": "Parent final prose: the subagent reported back."}
    if "TAIPE_TOOLS" in first:
        if any("TAIPE_RESUME" in u for u in users[1:]):
            return {"id": "taipe-resume-1", "text": "Resume prose: answering the second prompt."}
        if tool_results == 0:
            return {
                "id": "taipe-tools-1",
                "reasoning": "Tools reasoning: run echo and read a missing file.",
                "text": "Tools prose: calling two tools.",
                "calls": [
                    call("call_taipe_tools_1", "Bash", {"command": "echo taipe-tool-output"}),
                    call("call_taipe_tools_2", "Read", {"path": "taipe-missing-file.txt"}),
                ],
            }
        return {"id": "taipe-tools-2", "text": "Tools final prose: one call worked and one failed."}
    if "TAIPE_PLAIN" in first:
        return {
            "id": "taipe-plain-1",
            "reasoning": "Plain reasoning: no tools are needed.",
            "text": "Plain prose: hello from the fake model.",
        }
    return {"id": "taipe-other-1", "text": "Fallback prose."}


def halves(s):
    mid = len(s) // 2
    return [s[:mid], s[mid:]]


def chunks(body, p):
    def chunk(delta, finish=None, usage=None):
        c = {
            "id": "chatcmpl-" + p["id"],
            "object": "chat.completion.chunk",
            "created": 0,
            "model": body.get("model", "taipe-fake-model"),
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
        }
        if usage:
            c["usage"] = usage
        return c

    out = [chunk({"role": "assistant", "content": ""})]
    for piece in halves(p.get("reasoning", "")):
        if piece:
            out.append(chunk({"reasoning_content": piece}))
    for piece in halves(p.get("text", "")):
        if piece:
            out.append(chunk({"content": piece}))
    for index, c in enumerate(p.get("calls", [])):
        first, second = halves(json.dumps(c["args"]))
        out.append(
            chunk(
                {
                    "tool_calls": [
                        {
                            "index": index,
                            "id": c["id"],
                            "type": "function",
                            "function": {"name": c["name"], "arguments": first},
                        }
                    ]
                }
            )
        )
        out.append(chunk({"tool_calls": [{"index": index, "function": {"arguments": second}}]}))
    out.append(chunk({}, finish="tool_calls" if p.get("calls") else "stop", usage=USAGE))
    return out


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def send_json(self, code, obj):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.send_json(404, {"error": {"message": "not found"}})

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if not self.path.endswith("/chat/completions"):
            self.send_json(404, {"error": {"message": "not found"}})
            return
        body = json.loads(raw)
        p = plan(body)
        if not body.get("stream"):
            self.send_json(
                200,
                {
                    "id": "chatcmpl-" + p["id"],
                    "object": "chat.completion",
                    "created": 0,
                    "model": body.get("model", "taipe-fake-model"),
                    "choices": [
                        {
                            "index": 0,
                            "message": {"role": "assistant", "content": p.get("text", "")},
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": USAGE,
                },
            )
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        for c in chunks(body, p):
            self.wfile.write(b"data: " + json.dumps(c).encode() + b"\n\n")
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()
        self.close_connection = True


def main():
    port_file = sys.argv[1]
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    with open(port_file, "w") as f:
        f.write(str(server.server_address[1]))
    server.serve_forever()


if __name__ == "__main__":
    main()
