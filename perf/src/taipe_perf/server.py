import json
import os
import queue
import signal
import subprocess
import threading
from collections.abc import Callable
from pathlib import Path
from typing import IO, Any, Self

from taipe_perf.cgroup import Cgroup
from taipe_perf.exit import Interrupted, RunFailed, Unusable, UsageError

type Report = dict[str, Any]


class Reports:
    """What a process writes on standard error, appended to a file as JSON objects as it comes.
    The reports `wanted` picks are handed on through `found`, then `None` once the process's
    standard error ends."""

    def __init__(
        self, stderr: IO[bytes], path: Path, wanted: Callable[[Report], bool] = lambda _: False
    ) -> None:
        self.found: queue.Queue[Report | None] = queue.Queue()
        self.last: Report | None = None
        self.pumping = threading.Thread(target=self.pump, args=(stderr, path, wanted), daemon=True)
        self.pumping.start()

    def pump(self, stderr: IO[bytes], path: Path, wanted: Callable[[Report], bool]) -> None:
        with open(path, "ab") as out:
            for line in stderr:
                report = self.parse(line)
                out.write(json.dumps(report).encode() + b"\n")
                out.flush()
                self.last = report
                if wanted(report):
                    self.found.put(report)
        self.found.put(None)

    def said(self) -> str:
        """Returns the last report, as `: <message>`, or nothing without one."""
        return f": {self.message(self.last)}" if self.last else ""

    @staticmethod
    def parse(line: bytes) -> Report:
        """Returns a line of a process's standard error as a report; a line that is not a JSON
        object, as a process writes when it fails before reading its configuration, as its `text`."""
        text = line.decode(errors="replace").rstrip("\n")
        try:
            report = json.loads(text)
        except ValueError:
            return {"text": text}
        return report if isinstance(report, dict) else {"text": text}

    @staticmethod
    def message(report: Report) -> str:
        fields = report.get("fields", {})
        if "message" not in fields:
            return report.get("text", json.dumps(report))
        error = fields.get("error")
        return f"{fields['message']}: {error}" if error else fields["message"]

    @staticmethod
    def start(command: list[str | Path], cgroup: Path) -> subprocess.Popen[bytes]:
        """Starts `command` in `cgroup` and in a session of its own, its standard error piped,
        without the descriptors or the journal a supervisor may have handed the perf harness."""
        environment = {
            name: value
            for name, value in os.environ.items()
            if not name.startswith("LISTEN_") and name != "JOURNAL_STREAM"
        }
        with Interrupted.spawning():
            return subprocess.Popen(
                Cgroup.entering(cgroup, command),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                env=environment,
                start_new_session=True,
            )


class Server:
    """A server started from its binary in a cgroup, its reports appended to a file as they come.

    The starter is started through `sh`, which moves itself into the cgroup and then becomes the
    starter, so that the starter takes over a cgroup holding no other process.
    """

    START_WAIT = 60.0
    STOP_WAIT = 60.0
    COMMAND_WAIT = 90.0

    def __init__(
        self, process: subprocess.Popen[bytes], binary: Path, admin: Path, reports: Path
    ) -> None:
        self.process = process
        self.binary = binary
        self.admin_socket = admin
        assert process.stderr is not None
        self.reports = Reports(
            process.stderr,
            reports,
            lambda report: report.get("fields", {}).get("message") == "starting",
        )

    @classmethod
    def start(cls, binary: Path, config: Path, cgroup: Path, admin: Path, reports: Path) -> Self:
        """Starts the starter in `cgroup` on `config`, appending each line it writes on standard
        error to `reports`, as JSON."""
        process = Reports.start([binary, "run", "--config", config], cgroup)
        return cls(process, binary, admin, reports)

    @classmethod
    def check(cls, binary: Path, config: Path) -> None:
        """Has `taipe-server status` read the configuration, which it checks as the starter does
        but for the key, before the run makes the server's cgroup or starts it.

        Raises `UsageError` with the server's refusal, `Unusable` when the check cannot run.
        """
        try:
            done = subprocess.run(
                [binary, "status", "--config", config],
                capture_output=True,
                timeout=cls.COMMAND_WAIT,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise Unusable(f"cannot check the server's configuration: {error}") from error
        said = done.stderr.decode(errors="replace").strip()
        if done.returncode == 1:
            raise UsageError(f"the server refuses the scenario's configuration: {said}")
        if done.returncode != 0:
            raise Unusable(f"cannot check the server's configuration: {said}")

    def started(self) -> Report:
        """Returns the starter's `starting` report, once it is made, which it makes once its
        sockets listen.

        Raises `RunFailed` when the server ends first or does not report it in time.
        """
        try:
            report = self.reports.found.get(timeout=self.START_WAIT)
        except queue.Empty:
            raise RunFailed("the server did not start in time") from None
        if report is None:
            code = self.process.wait()
            raise RunFailed(f"the server exited with {code} as it started{self.reports.said()}")
        return report

    def admin(self, *args: str) -> Any:
        """Runs `taipe-server admin` on the server's admin socket and returns what it prints.

        Raises `RunFailed` when the command fails.
        """
        command = [str(self.binary), "admin", "--socket", str(self.admin_socket), *args]
        try:
            done = subprocess.run(
                command, capture_output=True, timeout=self.COMMAND_WAIT, check=False
            )
        except subprocess.TimeoutExpired:
            raise RunFailed(f"`admin {' '.join(args)}` did not end in time") from None
        if done.returncode != 0:
            said = done.stderr.decode(errors="replace").strip()
            raise RunFailed(f"`admin {' '.join(args)}` failed: {said}")
        return json.loads(done.stdout)

    def stop(self) -> int:
        """Stops the server as its operator would, by SIGTERM, and returns the starter's exit
        status, or raises `RunFailed` when it does not exit in time."""
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
        try:
            code = self.process.wait(timeout=self.STOP_WAIT)
        except subprocess.TimeoutExpired:
            raise RunFailed("the server did not stop in time") from None
        self.reports.pumping.join(self.STOP_WAIT)
        return code
