import json
import re
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def texts(content):
    return [part["text"] for part in content.get("parts", []) if "text" in part]


def call(name, **args):
    return {"functionCall": {"name": name, "args": args}}


def command(line, summary, wait=5000):
    return call(
        "run_command", CommandLine=line, toolSummary=summary, WaitMsBeforeAsync=wait
    )


def decide(request):
    contents = request.get("contents", [])
    first = "\n".join(texts(contents[0])) if contents else ""
    every = "\n".join(text for content in contents for text in texts(content))
    responses = sum(
        1
        for content in contents
        for part in content.get("parts", [])
        if "functionResponse" in part
    )
    if "TAIPE_RESUME" in every:
        return [{"text": "Resumed: the earlier turn ran two commands."}]
    if "TAIPE_PLAIN" in first:
        return [
            {"text": "A plain answer is enough.", "thought": True},
            {"text": "Plain answer without tools."},
        ]
    if "TAIPE_TOOLS" in first:
        if responses == 0:
            return [
                {"text": "Three tools at once, two of them failing.", "thought": True},
                {"text": "Running the tools now."},
                command("echo taipe-tool-output", "Echo"),
                command("cat /nonexistent/taipe-missing", "Read a missing file"),
                call("list_dir", DirectoryPath="/nonexistent", toolSummary="Unknown"),
            ]
        return [{"text": "One command printed taipe-tool-output; two calls failed."}]
    if "TAIPE_SUBAGENT" in first:
        if responses == 0:
            return [
                {"text": "Starting a subagent after an echo."},
                command("echo taipe-parent-output", "Parent echo"),
                call(
                    "invoke_subagent",
                    TypeName="research",
                    Role="Echo Researcher",
                    Prompt="TAIPE_CHILD: run echo and report back.",
                ),
            ]
        if "TAIPE_CHILD_REPORT" in every:
            return [{"text": "The subagent reported taipe-child-output."}]
        return [{"text": "Waiting for the subagent."}]
    if "TAIPE_CHILD" in first:
        parent = re.search(r"sender=([0-9a-f-]{36})", first)
        if responses == 0:
            return [
                {"text": "I am the subagent and will echo.", "thought": True},
                command("echo taipe-child-output", "Child echo"),
            ]
        if responses == 1:
            return [
                call(
                    "send_message",
                    Recipient=parent.group(1) if parent else "unknown",
                    Message="TAIPE_CHILD_REPORT: echo printed taipe-child-output.",
                )
            ]
        return [{"text": "Subagent finished."}]
    if "TAIPE_BACKGROUND" in first:
        if responses == 0:
            return [command("sleep 3; echo taipe-late-output", "Slow echo", wait=500)]
        return [{"text": "Started it in the background."}]
    if "TAIPE_BIG" in first:
        if responses == 0:
            return [command("seq 1 5000", "Long output")]
        return [{"text": "Printed five thousand lines."}]
    return [{"text": "Sample title"}]


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("content-length") or 0)
        try:
            request = json.loads(self.rfile.read(length))
        except ValueError:
            request = {}
        answer = {
            "candidates": [
                {
                    "content": {"role": "model", "parts": decide(request)},
                    "finishReason": "STOP",
                    "index": 0,
                }
            ],
            "usageMetadata": {
                "promptTokenCount": 100,
                "candidatesTokenCount": 20,
                "thoughtsTokenCount": 5,
                "totalTokenCount": 125,
            },
            "modelVersion": "fake",
        }
        self.send_response(200)
        if "alt=sse" in self.path:
            self.send_header("content-type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b"data: " + json.dumps(answer).encode() + b"\n\n")
        else:
            self.send_header("content-type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(answer).encode())

    def do_GET(self):
        self.send_response(404)
        self.end_headers()

    def log_message(self, format, *args):
        del format, args


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[1], "w") as port_file:
    port_file.write(str(server.server_address[1]))
server.serve_forever()
