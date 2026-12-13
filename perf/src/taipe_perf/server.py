import contextlib
import json
import os
import queue
import select
import signal
import subprocess
from pathlib import Path
from typing import Any, Self

from taipe_perf.cgroup import Cgroup
from taipe_perf.exit import RunFailed, Unusable, UsageError
from taipe_perf.reports import Report, Reports


class Server:
    """A server started from its binary in a cgroup, its reports appended to a file as they come.

    The starter is started through `sh`, which moves itself into the cgroup and then becomes the
    starter, so that the starter takes over a cgroup holding no other process. A recorded server
    is started under `perf record`, which stays outside the cgroup: `process` is then `perf`, and
    `starter_pidfd` a pidfd of the starter, which is signalled directly. `perf` exits with the
    starter's status once the starter has ended, unless `perf` itself fails: it then stops the
    starter with SIGTERM and exits with its own error. Only when the starter ended before its pid
    was known is `perf` signalled instead.
    """

    START_WAIT = 60.0
    STOP_WAIT = 60.0
    COMMAND_WAIT = 90.0
    AGAIN = "asked again to stop, killing the processes"

    def __init__(
        self,
        process: subprocess.Popen[bytes],
        binary: Path,
        admin: Path,
        reports: Path,
        starter_pidfd: int | None = None,
    ) -> None:
        self.process = process
        self.starter_pidfd = starter_pidfd
        self.binary = binary
        self.admin_socket = admin
        assert process.stderr is not None
        self.reports = Reports(
            process.stderr,
            reports,
            lambda report: report.get("fields", {}).get("message") == "starting",
        )

    @classmethod
    def start(
        cls,
        binary: Path,
        config: Path,
        cgroup: Path,
        admin: Path,
        reports: Path,
        recorder: list[str | Path] | None = None,
    ) -> Self:
        """Starts the starter in `cgroup` on `config`, under `recorder` when given, appending
        each line it writes on standard error to `reports`, as JSON."""
        command: list[str | Path] = [binary, "run", "--config", config]
        if recorder is None:
            return cls(Cgroup.start(cgroup, command), binary, admin, reports)
        process, starter_pidfd = Cgroup.start_under(cgroup, command, recorder)
        return cls(process, binary, admin, reports, starter_pidfd)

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

    @classmethod
    def topics(cls, binary: Path, config: Path) -> list[dict[str, Any]] | None:
        """Returns the `topic` records `taipe-server status` prints for the data directory of
        `config`, or `None` when it printed none because it could not run or read the control
        database. The other records are left out: a `stream` record names a path of the
        corpus."""
        try:
            done = subprocess.run(
                [binary, "status", "--config", config],
                capture_output=True,
                timeout=cls.COMMAND_WAIT,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            return None
        records = [json.loads(line) for line in done.stdout.splitlines() if line.strip()]
        if done.returncode != 0 and not records:
            return None
        return [record for record in records if record.get("kind") == "topic"]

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

    def asked_again(self) -> bool:
        """Tells whether the starter reported a second request to stop, in the reports read so
        far: the perf harness asks once, so its own was the second, and the first another's."""
        with open(self.reports.path, "rb") as reports:
            return any(Reports.message(Reports.parse(line)) == self.AGAIN for line in reports)

    def exited(self) -> bool:
        """Tells whether the starter has exited: under `perf record`, by its pidfd, since `perf`
        outlives it a little."""
        if self.starter_pidfd is None:
            return self.process.poll() is not None
        return bool(select.select([self.starter_pidfd], [], [], 0)[0])

    def stop(self) -> int:
        """Stops the server as its operator would, by SIGTERM, and returns the starter's exit
        status, or raises `RunFailed` when it does not exit in time. A recorded server's starter
        is then killed, and `perf` waited for, so that its recording is whole."""
        if self.process.poll() is None:
            if self.starter_pidfd is None:
                self.process.send_signal(signal.SIGTERM)
            else:
                with contextlib.suppress(ProcessLookupError):
                    signal.pidfd_send_signal(self.starter_pidfd, signal.SIGTERM)
        try:
            code = self.process.wait(timeout=self.STOP_WAIT)
        except subprocess.TimeoutExpired:
            if self.starter_pidfd is not None:
                with contextlib.suppress(ProcessLookupError):
                    signal.pidfd_send_signal(self.starter_pidfd, signal.SIGKILL)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    self.process.wait(timeout=self.STOP_WAIT)
            raise RunFailed("the server did not stop in time") from None
        finally:
            self.close()
        self.reports.pumping.join(self.STOP_WAIT)
        return code

    def close(self) -> None:
        if self.starter_pidfd is not None:
            os.close(self.starter_pidfd)
            self.starter_pidfd = None
