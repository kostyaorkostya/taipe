import json
import os
import queue
import signal
import subprocess
import threading
from pathlib import Path
from typing import IO, Any, Self

from taipe_perf.exit import RunFailed, Unusable, UsageError

type Report = dict[str, Any]


class Server:
    """A server started from its binary in a cgroup, its reports appended to a file as they come.

    The starter is started through `sh`, which moves itself into the cgroup and then becomes the
    starter, so that the starter takes over a cgroup holding no other process.
    """

    START_WAIT = 60.0
    STOP_WAIT = 60.0
    ADMIN_WAIT = 90.0
    ENTER = 'echo 0 > "$1/cgroup.procs" && shift && exec "$@"'

    def __init__(self, process: subprocess.Popen[bytes], binary: Path, admin: Path) -> None:
        self.process = process
        self.binary = binary
        self.admin_socket = admin
        self.reported: queue.Queue[Report | None] = queue.Queue()
        self.pumping: threading.Thread | None = None
        self.last: Report | None = None

    @classmethod
    def start(cls, binary: Path, config: Path, cgroup: Path, admin: Path, reports: Path) -> Self:
        """Starts the starter in `cgroup` on `config`, appending each line it writes on standard
        error to `reports`, as JSON."""
        environment = {
            name: value
            for name, value in os.environ.items()
            if not name.startswith("LISTEN_") and name != "JOURNAL_STREAM"
        }
        process = subprocess.Popen(
            ["/bin/sh", "-c", cls.ENTER, "sh", cgroup, binary, "run", "--config", config],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=environment,
            start_new_session=True,
        )
        server = cls(process, binary, admin)
        assert process.stderr is not None
        server.pumping = threading.Thread(
            target=server.pump, args=(process.stderr, reports), daemon=True
        )
        server.pumping.start()
        return server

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
                timeout=cls.ADMIN_WAIT,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise Unusable(f"cannot check the server's configuration: {error}") from error
        said = done.stderr.decode(errors="replace").strip()
        if done.returncode == 1:
            raise UsageError(f"the server refuses the scenario's configuration: {said}")
        if done.returncode != 0:
            raise Unusable(f"cannot check the server's configuration: {said}")

    def pump(self, stderr: IO[bytes], reports: Path) -> None:
        with open(reports, "ab") as out:
            for line in stderr:
                report = Server.parse(line)
                out.write(json.dumps(report).encode() + b"\n")
                out.flush()
                self.last = report
                if report.get("fields", {}).get("message") == "starting":
                    self.reported.put(report)
        self.reported.put(None)

    def started(self) -> Report:
        """Returns the starter's `starting` report, once it is made, which it makes once its
        sockets listen.

        Raises `RunFailed` when the server ends first or does not report it in time.
        """
        try:
            report = self.reported.get(timeout=self.START_WAIT)
        except queue.Empty:
            raise RunFailed("the server did not start in time") from None
        if report is None:
            code = self.process.wait()
            said = f": {Server.message(self.last)}" if self.last else ""
            raise RunFailed(f"the server exited with {code} as it started{said}")
        return report

    def admin(self, *args: str) -> Any:
        """Runs `taipe-server admin` on the server's admin socket and returns what it prints.

        Raises `RunFailed` when the command fails.
        """
        command = [str(self.binary), "admin", "--socket", str(self.admin_socket), *args]
        try:
            done = subprocess.run(
                command, capture_output=True, timeout=self.ADMIN_WAIT, check=False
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
        if self.pumping is not None:
            self.pumping.join(self.STOP_WAIT)
        return code

    @staticmethod
    def parse(line: bytes) -> Report:
        """Returns a line of the server's standard error as a report; a line that is not a JSON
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
