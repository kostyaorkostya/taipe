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


@dataclass(frozen=True)
class RunDirectory:
    """The directory a run writes what it records into.

    The perf harness holds a lock on it while the run goes on, which the kernel drops when the
    perf harness ends however it ends, so that a reader tells a run cut off from one running.
    """

    path: Path
    held: int

    MANIFEST = "manifest.json"
    STATE = "state.json"
    CONFIG = "server.toml"
    SERVER_REPORTS = "server.jsonl"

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
        partial = self.file(f".{name}.partial")
        with open(partial, "w") as out:
            json.dump(value, out, indent=2)
            out.write("\n")
            out.flush()
            os.fsync(out.fileno())
        partial.replace(self.file(name))

    def write_state(self, state: State, **details: Any) -> None:
        self.write_json(self.STATE, {"state": state.value, **details})
