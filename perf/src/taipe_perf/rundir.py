import json
import os
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, Self

from taipe_perf.exit import UsageError


class State(StrEnum):
    """How far a run went, as `state.json` says. A run whose perf harness died stays `running`."""

    RUNNING = "running"
    COMPLETED = "completed"
    STOPPED_EARLY = "stopped_early"
    FAILED = "failed"


@dataclass(frozen=True)
class RunDirectory:
    """The directory a run writes what it records into."""

    path: Path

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
        return cls(path.absolute())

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
        self.write_json(self.STATE, {"state": state.value, "marker": None, **details})
