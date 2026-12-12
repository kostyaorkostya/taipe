import hashlib
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

from taipe_perf.exit import Unusable


@dataclass(frozen=True)
class Binary:
    """A binary the perf harness is given, with the SHA-256 of its file."""

    path: Path
    sha256: str

    RUN_WAIT = 10.0

    @classmethod
    def given(cls, path: Path) -> Self:
        """Checks that `path` is a file that runs, by asking it for its usage.

        Raises `Unusable` for one that is missing or does not run.
        """
        path = path.absolute()
        try:
            with open(path, "rb") as file:
                sha256 = hashlib.file_digest(file, "sha256").hexdigest()
            done = subprocess.run(
                [path, "--help"], capture_output=True, timeout=cls.RUN_WAIT, check=False
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise Unusable(f"{path} does not run: {error}") from error
        if done.returncode != 0:
            raise Unusable(f"{path} does not run: `--help` exited with {done.returncode}")
        return cls(path, sha256)

    def to_json(self) -> dict[str, Any]:
        return {"path": str(self.path), "sha256": self.sha256}


@dataclass(frozen=True)
class Binaries:
    """The binaries a run is given."""

    server: Binary
    collector: Binary
    bench: Binary

    @classmethod
    def given(cls, server: Path, collector: Path, bench: Path) -> Self:
        return cls(Binary.given(server), Binary.given(collector), Binary.given(bench))

    def to_json(self) -> dict[str, Any]:
        return {
            "taipe-server": self.server.to_json(),
            "taipe-collector": self.collector.to_json(),
            "taipe-bench": self.bench.to_json(),
        }
