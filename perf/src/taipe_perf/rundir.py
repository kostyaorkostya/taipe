import fcntl
import json
import os
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, Self

from taipe_perf.exit import UsageError


class State(StrEnum):
    """How far a run went, as `state.json` says, and `cut_off` for a run whose perf harness
    is gone while it says `running`."""

    RUNNING = "running"
    COMPLETED = "completed"
    STOPPED_EARLY = "stopped_early"
    FAILED = "failed"
    CUT_OFF = "cut_off"


class Series:
    """A file of JSON lines a run appends to as it goes. Each line is written whole as it is
    recorded, unbuffered, so that the file holds every line recorded however the perf harness
    ends."""

    def __init__(self, path: Path) -> None:
        self.fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_CLOEXEC, 0o644)

    def append(self, record: dict[str, Any]) -> None:
        line = self.line(record).encode()
        while line:
            line = line[os.write(self.fd, line) :]

    @staticmethod
    def line(record: dict[str, Any]) -> str:
        """Returns `record` as a line of a series."""
        return json.dumps(record, separators=(",", ":")) + "\n"

    def close(self) -> None:
        os.close(self.fd)


@dataclass
class RunDirectory:
    """The directory a run writes what it records into.

    The perf harness holds a lock on it while the run goes on, which the kernel drops when the
    perf harness ends however it ends, so that a reader tells a run cut off from one running.
    `marker` is the last marker recorded, which the state names, and `error` the run's failure,
    which every state written after it names.
    """

    path: Path
    held: int
    marker: dict[str, Any] | None = None
    error: str | None = None

    MANIFEST = "manifest.json"
    STATE = "state.json"
    CONFIG = "server.toml"
    SERVER_REPORTS = "server.jsonl"
    COLLECTOR_CONFIG = "collector.toml"
    COLLECTOR_REPORTS = "collector.jsonl"
    MARKERS = "markers.jsonl"
    SAMPLES = "samples.jsonl"
    METRICS = "metrics.jsonl"
    STATUS = "status.jsonl"
    PLAN = "plan.jsonl"
    REQUESTS = "requests.jsonl"
    PIDS = "pids.jsonl"
    RECORDING = "perf.data"
    PROFILE = "profile"
    PROFILE_JSON = "profile/profile.json"

    @classmethod
    def make(cls, path: Path) -> Self:
        """Makes the directory, which must not exist.

        Raises `UsageError` for one that exists or cannot be made.
        """
        try:
            path.mkdir()
        except OSError as error:
            raise UsageError(f"cannot make the run directory {path}: {error.strerror}") from error
        held = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        fcntl.flock(held, fcntl.LOCK_EX)
        return cls(path.absolute(), held)

    def release(self) -> None:
        os.close(self.held)

    @classmethod
    def state_of(cls, path: Path) -> dict[str, Any]:
        """Returns what `state.json` in the run directory at `path` says, with the state
        `cut_off` when it is missing or says `running` and no perf harness holds the directory.
        The state is read again once the lock is found free, since a run writes its last state
        before it lets the lock go."""
        state = cls.written_state(path)
        if state["state"] != State.RUNNING or cls.held_by_a_run(path):
            return state
        state = cls.written_state(path)
        if state["state"] != State.RUNNING:
            return state
        return {**state, "state": State.CUT_OFF.value}

    @classmethod
    def written_state(cls, path: Path) -> dict[str, Any]:
        try:
            return json.loads((path / cls.STATE).read_text())
        except FileNotFoundError:
            return {"state": State.RUNNING.value}

    @staticmethod
    def held_by_a_run(path: Path) -> bool:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        finally:
            os.close(fd)
        return False

    @staticmethod
    def check(path: Path) -> None:
        """Raises `UsageError` unless a run directory can be made at `path`."""
        if path.exists() or path.is_symlink():
            raise UsageError(f"cannot make the run directory {path}: it exists")
        if not path.absolute().parent.is_dir():
            raise UsageError(f"cannot make the run directory {path}: its parent is no directory")

    def file(self, name: str) -> Path:
        return self.path / name

    def write_json(self, name: str, value: Any) -> None:
        """Writes `value` to the file `name` whole or not at all, replacing what it held."""
        self.write_whole(self.file(name), value)

    @staticmethod
    def write_whole(path: Path, value: Any) -> None:
        """Writes `value` as JSON to `path` whole or not at all, replacing what it held."""
        partial = path.with_name(f".{path.name}.partial")
        with open(partial, "w") as out:
            json.dump(value, out, indent=2)
            out.write("\n")
            out.flush()
            os.fsync(out.fileno())
        partial.replace(path)

    def write_state(self, state: State, **details: Any) -> None:
        failed = {"error": self.error} if self.error else {}
        self.write_json(
            self.STATE, {"state": state.value, "marker": self.marker, **failed, **details}
        )

    def fail(self, error: str) -> None:
        """Writes the state `running` naming `error` as the run's failure, so that the run is
        invalid however it ends; a run that had failed before keeps its first failure."""
        if self.error is None:
            self.error = error
            self.write_state(State.RUNNING)

    def series(self, name: str) -> Series:
        return Series(self.file(name))
