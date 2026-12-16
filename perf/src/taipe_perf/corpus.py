import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

from taipe_perf.exit import Unusable


@dataclass(frozen=True)
class Corpus:
    """A corpus directory, as `taipe-bench corpus` makes it, read through its manifest."""

    path: Path
    root: Path
    harness: str
    transcripts: list[str]
    write_once: list[str]
    sha256: str
    bytes: int
    entries: int
    origin: dict[str, Any]

    MANIFEST = "manifest.json"

    @classmethod
    def open(cls, path: Path) -> Self:
        """Reads the corpus directory at `path`.

        Raises `Unusable` for one without a readable manifest.
        """
        manifest = path / cls.MANIFEST
        try:
            table = json.loads(manifest.read_bytes())
            return cls(
                path=path,
                root=path / table["root"],
                harness=table["harness"],
                transcripts=table["transcripts"],
                write_once=table["write_once"],
                sha256=table["sha256"],
                bytes=table["bytes"],
                entries=table["entries"],
                origin=table["origin"],
            )
        except OSError as error:
            raise Unusable(
                f"cannot read the corpus's manifest {manifest}: {error.strerror}"
            ) from error
        except (ValueError, KeyError, TypeError) as error:
            raise Unusable(f"{manifest} is not a corpus's manifest: {error!r}") from error

    def to_json(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "sha256": self.sha256,
            "bytes": self.bytes,
            "entries": self.entries,
            "origin": self.origin,
        }
