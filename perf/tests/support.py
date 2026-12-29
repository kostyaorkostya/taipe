import contextlib
import errno
import json
import os
import select
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import ClassVar

import pytest

WITHIN = 240
OUTPUT = 64 << 10
STOP_SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)


class Said:
    """What a process writes into a pipe, read as it comes, at most `OUTPUT` bytes. `write` is
    the end to hand the process."""

    def __init__(self) -> None:
        self.read, self.write = os.pipe()
        self.text = b""

    def wait_for(self, text: bytes, wait: float = 60) -> None:
        """Returns once the process has written `text`."""
        deadline = time.monotonic() + wait
        while text not in self.text:
            left = deadline - time.monotonic()
            assert left > 0, f"never said {text!r}: {self.text!r}"
            if select.select([self.read], [], [], left)[0]:
                chunk = os.read(self.read, 4096)
                assert chunk, f"ended without saying {text!r}: {self.text!r}"
                self.text = (self.text + chunk)[:OUTPUT]

    def rest(self) -> bytes:
        """Returns all it was written, once the process has closed its end."""
        deadline = time.monotonic() + WITHIN
        while select.select([self.read], [], [], max(deadline - time.monotonic(), 0))[0]:
            chunk = os.read(self.read, 4096)
            if not chunk:
                break
            self.text = (self.text + chunk)[:OUTPUT]
        os.close(self.read)
        return self.text


class MetricsPeer:
    """A metrics socket that answers each connection it is told to answer with the bytes given,
    and records what each asked."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.listener.bind(str(path))
        self.listener.listen(4)
        self.answering: list[threading.Thread] = []
        self.asked: list[bytes] = []

    def answer(self, answer: bytes) -> None:
        def once() -> None:
            peer, _ = self.listener.accept()
            with peer, contextlib.suppress(BrokenPipeError, ConnectionResetError):
                self.asked.append(peer.recv(4096))
                peer.sendall(answer)

        self.answering.append(threading.Thread(target=once, daemon=True))
        self.answering[-1].start()

    @staticmethod
    def ok(body: bytes) -> bytes:
        """Returns a Content-Length-framed 200 OK answer carrying `body`."""
        return b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s" % (
            len(body),
            body,
        )

    @staticmethod
    def chunked(body: bytes, chunk_size: int = 16376) -> bytes:
        """Returns an HTTP/1.1 Transfer-Encoding: chunked answer carrying `body`."""
        parts = [
            (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
                b"Transfer-Encoding: chunked\r\n"
                b"Connection: close\r\n\r\n"
            )
        ]
        for start in range(0, len(body), chunk_size):
            piece = body[start : start + chunk_size]
            parts.append(b"%x\r\n%s\r\n" % (len(piece), piece))
        parts.append(b"0\r\n\r\n")
        return b"".join(parts)

    def close(self) -> None:
        """Waits for every answer it was told to give, then stops listening."""
        for thread in self.answering:
            thread.join(WITHIN)
            assert not thread.is_alive(), "a connection the peer was to answer never came"
        self.listener.close()
        self.path.unlink(missing_ok=True)


def blocks_the_stop_signals(status: str) -> bool:
    """Tells whether the thread whose `/proc` status is `status` blocks SIGINT, SIGTERM and
    SIGHUP."""
    line = next(line for line in status.splitlines() if line.startswith("SigBlk:"))
    mask = int(line.split()[1], 16)
    return all(mask & 1 << (signum - 1) for signum in STOP_SIGNALS)


def other_threads(pid: int) -> list[str]:
    """Returns the `/proc` status of each thread of `pid` but its main thread."""
    tasks = Path(f"/proc/{pid}/task")
    return [(tasks / tid / "status").read_text() for tid in os.listdir(tasks) if int(tid) != pid]


def script(path: Path, body: str) -> Path:
    path.write_text(f"#!/bin/sh\n{body}\n")
    path.chmod(0o755)
    return path


def corpus(path: Path) -> Path:
    path.mkdir()
    (path / "manifest.json").write_text(
        json.dumps(
            {
                "root": "projects",
                "harness": "claude-code-cli",
                "transcripts": ["**/*.jsonl"],
                "write_once": ["**/subagents/*.meta.json", "**/tool-results/*.txt"],
                "origin": {"kind": "synthetic", "seed": 3, "bytes": 100},
                "bytes": 104,
                "lines": 2,
                "entries": 2,
                "sha256": "ab" * 32,
                "files": [],
            }
        )
    )
    return path


def fake_cgroup(
    path: Path, controllers: str = "cpuset cpu io memory pids", procs: str = ""
) -> Path:
    path.mkdir()
    (path / "cgroup.controllers").write_text(controllers + "\n")
    (path / "cgroup.procs").write_text(procs)
    return path


FAKE_SERVER = """\
import json, os, signal, socket, sys, threading, tomllib

signal.pthread_sigmask(signal.SIG_UNBLOCK, (signal.SIGINT, signal.SIGTERM, signal.SIGHUP))
fifos = os.environ.get("FAKE_FIFOS")
if fifos:
    with open(f"{fifos}/pids", "a") as pids:
        pids.write(f"{os.getpid()}\\n")


def hold(step):
    if fifos and os.path.exists(f"{fifos}/{step}.reached"):
        go = os.open(f"{fifos}/{step}.go", os.O_RDWR)
        with open(f"{fifos}/{step}.reached", "w") as reached:
            reached.write(str(os.getpid()))
        os.read(go, 1)


command = sys.argv[1]
if command == "--help":
    hold("help")
elif command == "admin":
    hold("admin")
    print(json.dumps({"id": "aa" * 16}))
    sys.exit(int(os.environ.get("FAKE_ADMIN_EXIT", "0")))
elif command == "run":
    def stop(signum, frame):
        hold("stop")
        if os.environ.get("FAKE_STOP_AGAIN"):
            again = "asked again to stop, killing the processes"
            report = {"role": "starter", "level": "WARN", "fields": {"message": again}}
            print(json.dumps(report), file=sys.stderr, flush=True)
        print("stopped cleanly", file=sys.stderr, flush=True)
        sys.exit(int(os.environ.get("FAKE_STOP_EXIT", "0")))

    signal.signal(signal.SIGTERM, signal.SIG_IGN if os.environ.get("FAKE_STOP_EXIT") == "never" else stop)
    with open(sys.argv[3], "rb") as config:
        metrics = tomllib.load(config)["listen"]["metrics"]
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(metrics)
    listener.listen(8)

    def scrapes():
        while True:
            peer, _ = listener.accept()
            with peer:
                peer.recv(4096)
                hold("scrape")
                peer.sendall(b"HTTP/1.1 200 OK\\r\\nContent-Length: 0\\r\\nConnection: close\\r\\n\\r\\n")

    threading.Thread(target=scrapes, daemon=True).start()
    starting = {"message": "starting", "ingest": "127.0.0.1:1", "query": "127.0.0.1:2"}
    print(json.dumps({"fields": starting}), file=sys.stderr, flush=True)
    if os.environ.get("FAKE_ERROR"):
        error = {"level": "ERROR", "fields": {"message": os.environ["FAKE_ERROR"]}}
        print(json.dumps(error), file=sys.stderr, flush=True)
    if fifos and os.path.exists(f"{fifos}/exit.reached"):
        hold("exit")
        sys.exit(int(os.environ.get("FAKE_EXIT", "0")))
    while True:
        signal.pause()
"""


def fake_server(path: Path) -> Path:
    """Writes a stand-in for a taipe binary. It answers `--help`, `admin` with an `id` and the
    status in `FAKE_ADMIN_EXIT`, and `status` with nothing. For `run` it reports `starting`, and
    then an error-level report with the message in `FAKE_ERROR` if set; it answers scrapes of its
    metrics socket with no metric, and exits on SIGTERM with the status in `FAKE_STOP_EXIT`, or
    never for `never`, having reported the starter's second request to stop if `FAKE_STOP_AGAIN`
    is set. It holds at each step a `Fifos` names, and at `exit` exits once let go, unasked,
    with the status in `FAKE_EXIT`, 0 by default."""
    path.write_text(f"#!{sys.executable}\n{FAKE_SERVER}")
    path.chmod(0o755)
    return path


FAKE_COLLECTOR = """\
import json, os, signal, sys

if sys.argv[1] == "--help":
    sys.exit(0)
signal.pthread_sigmask(signal.SIG_BLOCK, (signal.SIGTERM,))
fifos = os.environ.get("FAKE_FIFOS")
if fifos:
    with open(f"{fifos}/pids", "a") as pids:
        pids.write(f"{os.getpid()}\\n")
print(json.dumps({"fields": {"message": "connected"}}), file=sys.stderr, flush=True)
if fifos and os.path.exists(f"{fifos}/collect.reached"):
    with open(f"{fifos}/collect.reached", "w") as reached:
        reached.write(str(os.getpid()))
if "FAKE_COLLECTOR_EXIT" in os.environ:
    sys.exit(int(os.environ["FAKE_COLLECTOR_EXIT"]))
if os.environ.get("FAKE_COLLECTOR_STOP") == "never":
    while True:
        signal.pause()
signal.sigwait((signal.SIGTERM,))
if fifos and os.path.exists(f"{fifos}/unstop.reached"):
    go = os.open(f"{fifos}/unstop.go", os.O_RDWR)
    with open(f"{fifos}/unstop.reached", "w") as reached:
        reached.write(str(os.getpid()))
    os.read(go, 1)
print(json.dumps({"fields": {"message": "stopping"}}), file=sys.stderr, flush=True)
sys.exit(int(os.environ.get("FAKE_COLLECTOR_STOP", "0")))
"""


def fake_collector(path: Path) -> Path:
    """Writes a stand-in for the collector: it answers `--help`, and otherwise reports
    `connected` and exits with the status in `FAKE_COLLECTOR_EXIT`, or sends nothing until
    SIGTERM, then reports `stopping` and exits with the status in `FAKE_COLLECTOR_STOP`, 0 by
    default, or never stops for `never`; with a `Fifos` holding `unstop`, it holds there once
    asked to stop. It takes SIGTERM as the collector does, from
    the mask it is started with, which must block it. With a `Fifos` holding `collect`, it tells
    it has started there, without holding."""
    path.write_text(f"#!{sys.executable}\n{FAKE_COLLECTOR}")
    path.chmod(0o755)
    return path


FAKE_BENCH = """\
import json, os, signal, sys

if sys.argv[1] == "--help":
    sys.exit(0)
with open(os.environ["FAKE_BENCH_ARGS"], "w") as args:
    json.dump(sys.argv[1:], args)
with open(sys.argv[4], "w") as records:
    records.write(json.dumps({"line": 1}) + "\\n")
behaviour = os.environ.get("FAKE_BENCH", "0")
if behaviour == "never":
    print("driving", file=sys.stderr, flush=True)
    while True:
        signal.pause()
if behaviour != "0":
    print("drive failed", file=sys.stderr, flush=True)
sys.exit(int(behaviour))
"""


def fake_bench(path: Path) -> Path:
    """Writes a stand-in for `taipe-bench`: it answers `--help`, and otherwise writes its
    arguments to the file `FAKE_BENCH_ARGS` names and a record to the file its fourth argument
    names, then exits with the status in `FAKE_BENCH`, 0 by default, saying `drive failed` for
    any other, or for `never` says `driving` and runs until killed."""
    path.write_text(f"#!{sys.executable}\n{FAKE_BENCH}")
    path.chmod(0o755)
    return path


class Fifos:
    """Holds a fake server at the steps named, until the test lets each go."""

    def __init__(self, directory: Path, *steps: str) -> None:
        self.directory = directory
        directory.mkdir()
        for step in steps:
            os.mkfifo(directory / f"{step}.reached")
            os.mkfifo(directory / f"{step}.go")

    def reached(self, step: str, wait: float = 60) -> int:
        """Returns the pid of the fake server holding at `step`, once one does. It opens the fifo
        for writing too, so that the end of the previous step's write never reads as the end."""
        fd = os.open(self.directory / f"{step}.reached", os.O_RDWR | os.O_NONBLOCK)
        try:
            poller = select.poll()
            poller.register(fd, select.POLLIN)
            assert poller.poll(wait * 1000), f"the fake server never reached {step}"
            return int(os.read(fd, 32))
        finally:
            os.close(fd)

    def close(self) -> None:
        """Kills every fake server that ran with these fifos and still runs. One that has ended,
        but not been reaped yet, has an environment no one may read."""
        pids = self.directory / "pids"
        if not pids.exists():
            return
        mark = f"FAKE_FIFOS={self.directory}".encode()
        for pid in map(int, pids.read_text().split()):
            try:
                if mark in Path(f"/proc/{pid}/environ").read_bytes().split(b"\0"):
                    os.kill(pid, signal.SIGKILL)
            except (FileNotFoundError, PermissionError, ProcessLookupError):
                pass

    def go(self, step: str) -> None:
        try:
            fd = os.open(self.directory / f"{step}.go", os.O_WRONLY | os.O_NONBLOCK)
        except OSError as error:
            if error.errno != errno.ENXIO:
                raise
            return
        try:
            os.write(fd, b"g")
        finally:
            os.close(fd)


class PerfHarness:
    """The perf harness run as a process of its own. `kill_all` kills every one started."""

    started: ClassVar[list["PerfHarness"]] = []

    def __init__(
        self,
        scratch: Path,
        given: dict[str, Path],
        *extra: str,
        env: dict[str, str] | None = None,
        stderr: int = subprocess.STDOUT,
        wrapper: tuple[str, ...] = (),
    ) -> None:
        self.run_dir = scratch / "run"
        self.output = scratch / "output"
        with open(self.output, "wb") as out:
            self.process = subprocess.Popen(
                [*wrapper, sys.executable, "-m", "taipe_perf", "run", given["scenario"]]
                + ["--run-dir", self.run_dir, "--cgroup", given["cgroup"], *extra]
                + [f"--{name}={given[name]}" for name in ("server", "collector", "bench")],
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=stderr,
                env={**os.environ, **(env or {})},
            )
        PerfHarness.started.append(self)

    @classmethod
    def kill_all(cls) -> None:
        while cls.started:
            process = cls.started.pop().process
            process.kill()
            process.wait(WITHIN)

    def finish(self) -> tuple[int, str]:
        try:
            code = self.process.wait(WITHIN)
        finally:
            self.process.kill()
        with open(self.output, "rb") as said:
            return code, said.read(OUTPUT).decode(errors="replace")

    def state(self) -> dict:
        return json.loads((self.run_dir / "state.json").read_text())


FAKE_PERF = """\
case "$1" in
record) echo "$@" > "$FAKE_PERF_RECORDED"; [ -z "$FAKE_PERF_REFUSES" ] && exit 0; printf '%s\\nmore\\n' "$FAKE_PERF_REFUSES" >&2; exit 255 ;;
stat) echo "$FAKE_PERF_CYCLES,,cycles:u,1,100.00,," >&2 ;;
script) [ -z "$FAKE_SCRIPT_FAILS" ] && exec /bin/cat "$FAKE_SCRIPT"; echo "$FAKE_SCRIPT_FAILS" >&2; exit 1 ;;
esac
"""

FAKE_COLLAPSE = """\
echo "$@" > "$FAKE_HANDED.args"
/bin/cat > "$FAKE_HANDED"
printf '0-1:indexer;main;run 3\\n1-3:query-worker;search 2\\n1-3:indexer;write 1\\n'
"""


def fake_tools(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *names: str) -> Path:
    """Puts fakes of the recorder's tools named on a `PATH` of their own: `perf` keeps the
    arguments it last recorded with in `tools/recorded`, records when `FAKE_PERF_REFUSES` is
    empty, says `FAKE_PERF_CYCLES` cycles, and prints `FAKE_SCRIPT` as its
    script; the collapser keeps what it is handed in `FAKE_HANDED` and prints three stacks;
    `c++filt` passes them on; the flame graph is its arguments and its input."""
    bodies = {
        "perf": FAKE_PERF,
        "inferno-collapse-perf": FAKE_COLLAPSE,
        "c++filt": "exec /bin/cat",
        "inferno-flamegraph": 'echo "<svg $1 $2 $3>"; /bin/cat "$4"',
    }
    directory = tmp_path / "tools"
    directory.mkdir()
    for name in names or bodies:
        script(directory / name, bodies[name])
    monkeypatch.setenv("PATH", str(directory))
    for name in ("FAKE_PERF_REFUSES", "FAKE_SCRIPT_FAILS"):
        monkeypatch.setenv(name, "")
    monkeypatch.setenv("FAKE_PERF_CYCLES", "1234")
    monkeypatch.setenv("FAKE_PERF_RECORDED", str(directory / "recorded"))
    return directory
