#!/usr/bin/env python3
"""Drive `pi --mode rpc` through a fixed list of steps (stdlib only).

Usage: python3 -I rpc_drive.py STEP [STEP ...] -- PI_COMMAND [ARGS ...]

Steps:
  prompt:TEXT   send a prompt and wait for the agent_settled event
  slash:TEXT    send an extension command as a prompt, wait for its response
  cmd:JSON      send a raw RPC command, wait for its response
"""

import json
import subprocess
import sys


def main():
    argv = sys.argv[1:]
    split = argv.index("--")
    steps, command = argv[:split], argv[split + 1 :]
    proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def send(obj):
        proc.stdin.write((json.dumps(obj) + "\n").encode())
        proc.stdin.flush()

    def wait(pred):
        while True:
            line = proc.stdout.readline()
            if not line:
                raise SystemExit("pi exited before the expected record")
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if rec.get("type") == "response" and rec.get("success") is False:
                raise SystemExit(f"rpc command failed: {line.decode().strip()}")
            if pred(rec):
                return rec

    for n, step in enumerate(steps):
        kind, _, arg = step.partition(":")
        rid = f"req-{n}"
        is_response = lambda r, rid=rid: r.get("type") == "response" and r.get("id") == rid
        if kind == "prompt":
            send({"id": rid, "type": "prompt", "message": arg})
            wait(lambda r: r.get("type") == "agent_settled")
        elif kind == "slash":
            send({"id": rid, "type": "prompt", "message": arg})
            wait(is_response)
        elif kind == "cmd":
            obj = json.loads(arg)
            obj["id"] = rid
            send(obj)
            wait(is_response)
        else:
            raise SystemExit(f"unknown step {step!r}")

    proc.stdin.close()
    proc.stdout.read()
    sys.exit(proc.wait())


if __name__ == "__main__":
    main()
