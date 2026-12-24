import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def texts(message):
    content = message.get("content", "")
    if isinstance(content, str):
        return [content]
    return [block.get("text", "") for block in content if block.get("type") == "text"]


def results(messages):
    return sum(
        1
        for message in messages
        if isinstance(message.get("content"), list)
        for block in message["content"]
        if block.get("type") == "tool_result"
    )


def thinking(text):
    return {"type": "thinking", "thinking": text, "signature": "taipe-fake-signature"}


def text(words):
    return {"type": "text", "text": words}


def tool(call, name, **arguments):
    return {
        "type": "tool_use",
        "id": f"toolu_taipe_{call}",
        "name": name,
        "input": arguments,
    }


def decide(request):
    messages = request.get("messages", [])
    first = "\n".join(texts(messages[0])) if messages else ""
    every = "\n".join(
        words
        for message in messages
        if message.get("role") == "user"
        for words in texts(message)
    )
    done = results(messages)
    if not request.get("tools"):
        return "side", [text("Sample title")]
    if "TAIPE_RESUME" in every:
        return "resume", [text("Resumed: the earlier turn ran two commands.")]
    if "TAIPE_PLAIN" in first:
        return "plain", [
            thinking("A plain answer is enough."),
            text("Plain answer without tools."),
        ]
    if "TAIPE_TOOLS" in first:
        if done == 0:
            return "tools", [
                thinking("Three tools at once, two of them failing."),
                text("Running the tools now."),
                tool(
                    "echo", "Bash", command="echo taipe-tool-output", description="Echo"
                ),
                tool(
                    "cat",
                    "Bash",
                    command="cat /nonexistent/taipe-missing",
                    description="Read a missing file",
                ),
                tool("read", "Read", file_path="/nonexistent/taipe-missing-too"),
            ]
        return "tools-done", [
            text("One command printed taipe-tool-output; two calls failed.")
        ]
    if "TAIPE_CHILD" in first:
        if done == 0:
            return "child", [
                thinking("I am the subagent and will echo."),
                tool(
                    "child_echo",
                    "Bash",
                    command="echo taipe-child-output",
                    description="Child echo",
                ),
            ]
        return "child-done", [
            text("TAIPE_CHILD_REPORT: echo printed taipe-child-output.")
        ]
    if "TAIPE_SUBAGENT" in first:
        if done == 0:
            return "subagent", [
                text("Starting a subagent."),
                tool(
                    "agent",
                    "Agent",
                    description="Echo researcher",
                    prompt="TAIPE_CHILD: run echo and report back.",
                    subagent_type="general-purpose",
                    run_in_background=False,
                ),
            ]
        return "subagent-done", [text("The subagent reported taipe-child-output.")]
    return "other", [text("Nothing to do.")]


def message(name, request, content):
    return {
        "id": f"msg_taipe_{name}",
        "type": "message",
        "role": "assistant",
        "model": request.get("model", "taipe-fake-model"),
        "content": content,
        "stop_reason": "tool_use"
        if any(block["type"] == "tool_use" for block in content)
        else "end_turn",
        "stop_sequence": None,
        "usage": {"input_tokens": 100, "output_tokens": 20},
    }


def event(kind, **fields):
    return f"event: {kind}\ndata: {json.dumps({'type': kind, **fields})}\n\n".encode()


def stream(answer):
    head = dict(answer, content=[], stop_reason=None)
    yield event("message_start", message=head)
    for index, block in enumerate(answer["content"]):
        if block["type"] == "thinking":
            start = {"type": "thinking", "thinking": ""}
            deltas = [
                {"type": "thinking_delta", "thinking": block["thinking"]},
                {"type": "signature_delta", "signature": block["signature"]},
            ]
        elif block["type"] == "tool_use":
            start = dict(block, input={})
            deltas = [
                {"type": "input_json_delta", "partial_json": json.dumps(block["input"])}
            ]
        else:
            start = {"type": "text", "text": ""}
            deltas = [{"type": "text_delta", "text": block["text"]}]
        yield event("content_block_start", index=index, content_block=start)
        for delta in deltas:
            yield event("content_block_delta", index=index, delta=delta)
        yield event("content_block_stop", index=index)
    yield event(
        "message_delta",
        delta={"stop_reason": answer["stop_reason"], "stop_sequence": None},
        usage={"output_tokens": answer["usage"]["output_tokens"]},
    )
    yield event("message_stop")


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("content-length") or 0)
        try:
            request = json.loads(self.rfile.read(length))
        except ValueError:
            request = {}
        if "/count_tokens" in self.path:
            self.reply("application/json", json.dumps({"input_tokens": 100}).encode())
            return
        name, content = decide(request)
        answer = message(name, request, content)
        if request.get("stream"):
            self.reply("text/event-stream", b"".join(stream(answer)))
        else:
            self.reply("application/json", json.dumps(answer).encode())

    def reply(self, kind, body):
        self.send_response(200)
        self.send_header("content-type", kind)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.send_response(404)
        self.end_headers()

    def log_message(self, format, *args):
        del format, args


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[1], "w") as port_file:
    port_file.write(str(server.server_address[1]))
server.serve_forever()
