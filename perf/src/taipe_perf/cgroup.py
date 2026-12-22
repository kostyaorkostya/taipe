import os
import select
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Self

from taipe_perf.exit import Interrupted, RunFailed, Unusable


@dataclass(frozen=True)
class Cgroup:
    """The delegated cgroup a run is given, which the perf harness makes its children in."""

    path: Path

    CONTROLLERS = ("cpu", "memory", "io", "pids")
    SERVER = "server"
    COLLECTOR = "collector"
    DRIVER = "driver"
    CHILDREN = (DRIVER, COLLECTOR, SERVER)
    DELEGATED = "user.delegate"
    KILL_WAIT = 10.0
    ENTER = 'echo 0 > "$1/cgroup.procs" && shift && exec "$@" > /dev/null'
    TELL = 'echo 0 > "$1/cgroup.procs" && shift && echo $$ && exec "$@" > /dev/null'
    PID_LINE = 32

    @classmethod
    def entering(cls, cgroup: Path, command: list[str | Path]) -> list[str | Path]:
        """Returns `command` run through `sh`, which moves itself into `cgroup` and then becomes
        the command, so that the command's process is the first the cgroup holds."""
        return ["/bin/sh", "-c", cls.ENTER, "sh", cgroup, *command]

    @classmethod
    def given(cls, path: Path) -> Self:
        """Checks the cgroup at `path`: a cgroup v2 with the cpu, memory, io and pids
        controllers,
        holding no process and none of the children a run makes.

        Raises `Unusable` naming what it lacks.
        """
        path = path.absolute()
        try:
            controllers = (path / "cgroup.controllers").read_text().split()
            procs = (path / "cgroup.procs").read_text().split()
        except OSError as error:
            raise Unusable(f"{path} is not a cgroup v2: {error.strerror}") from error
        missing = [name for name in cls.CONTROLLERS if name not in controllers]
        if missing:
            raise Unusable(f"the cgroup {path} lacks the controllers {', '.join(missing)}")
        if procs:
            raise Unusable(f"the cgroup {path} holds processes")
        for name in cls.CHILDREN:
            if (path / name).exists():
                raise Unusable(f"the cgroup {path} already holds {name}")
        return cls(path)

    @classmethod
    def start(cls, cgroup: Path, command: list[str | Path]) -> subprocess.Popen[bytes]:
        """Starts `command` in `cgroup` and in a session of its own, its standard error piped,
        without the descriptors or the journal a service manager may have handed the perf
        harness. Returns once the process is in `cgroup`, or has ended: `sh` holds its standard
        output until it execs the command with standard output on `/dev/null`, so that a stop
        signal, which only the main thread takes, is taken only once killing the cgroup kills
        the process."""
        with Interrupted.spawning():
            process = cls.spawn(cls.entering(cgroup, command))
            assert process.stdout is not None
            with process.stdout:
                process.stdout.read()
        return process

    @classmethod
    def start_under(
        cls, cgroup: Path, command: list[str | Path], wrapper: list[str | Path]
    ) -> tuple[subprocess.Popen[bytes], int | None]:
        """Starts `command` in `cgroup` as `start` does, but as the child of `wrapper`, a command
        that runs the command it is given after it, such as `perf record --`, and stays outside
        `cgroup`. Returns the wrapper's process and a pidfd of the command's, once the command's
        process is in `cgroup`, or `None` for one that ended first."""
        with Interrupted.spawning():
            process = cls.spawn([*wrapper, "/bin/sh", "-c", cls.TELL, "sh", cgroup, *command])
            assert process.stdout is not None
            with process.stdout:
                told = process.stdout.readline(cls.PID_LINE)
        if not told:
            return process, None
        try:
            return process, os.pidfd_open(int(told))
        except ProcessLookupError:
            return process, None

    @staticmethod
    def spawn(command: list[str | Path]) -> subprocess.Popen[bytes]:
        environment = {
            name: value
            for name, value in os.environ.items()
            if not name.startswith("LISTEN_") and name != "JOURNAL_STREAM"
        }
        return subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=environment,
            start_new_session=True,
        )

    def child(self, name: str) -> Path:
        return self.path / name

    def make_children(self) -> None:
        """Makes a child for the server, the collector and the driver, with the controllers, and
        marks the server's delegated, as the starter requires.

        Raises `Unusable` for a cgroup the perf harness cannot write, having removed the children
        it made, which hold no process yet, and no other.
        """
        made: list[Path] = []
        try:
            (self.path / "cgroup.subtree_control").write_text(
                " ".join(f"+{name}" for name in self.CONTROLLERS)
            )
            for name in self.CHILDREN:
                self.child(name).mkdir()
                made.append(self.child(name))
            os.setxattr(self.child(self.SERVER), self.DELEGATED, b"1")
        except OSError as error:
            for child in reversed(made):
                child.rmdir()
            raise Unusable(f"cannot set up the cgroup {self.path}: {error}") from error

    def remove_children(self) -> None:
        """Kills what the children hold, the driver's first and the server's last, and removes
        them and everything below them. On this stop the driver dies before the server, so that a
        request the stop cuts is left without a record rather than recorded as failed.

        Raises `RunFailed` for the first child that does not empty in time, once it has killed
        and waited on every child.
        """
        stuck: list[RunFailed] = []
        for name in self.CHILDREN:
            child = self.child(name)
            if not child.exists():
                continue
            (child / "cgroup.kill").write_text("1")
            try:
                self.empty(child, self.KILL_WAIT)
            except RunFailed as error:
                stuck.append(error)
                continue
            for below, _, _ in sorted(os.walk(child), key=lambda walked: -len(walked[0])):
                os.rmdir(below)
        if stuck:
            raise stuck[0]

    @staticmethod
    def empty(cgroup: Path, wait: float) -> None:
        """Returns once the cgroup and those below it hold no process, waiting up to `wait` seconds
        on changes to its `cgroup.events`."""
        deadline = time.monotonic() + wait
        with open(cgroup / "cgroup.events", "rb", buffering=0) as events:
            poller = select.poll()
            poller.register(events, select.POLLPRI)
            while True:
                events.seek(0)
                if b"populated 0" in events.read():
                    return
                left = deadline - time.monotonic()
                if left <= 0:
                    raise RunFailed(f"the cgroup {cgroup} still holds processes")
                poller.poll(left * 1000)
