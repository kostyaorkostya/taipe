import hashlib
import struct
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Self

from taipe_perf.exit import Unusable


@dataclass(frozen=True)
class Binary:
    """A binary the perf harness is given, with the SHA-256 of its file."""

    path: Path
    sha256: str

    RUN_WAIT = 10.0
    ELF = b"\x7fELF"
    ELF_HEAD = 64
    SYMTAB = 2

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

    def has_symbols(self) -> bool:
        """Tells whether the binary is an ELF file whose section headers list a symbol table,
        which `strip` removes."""
        with open(self.path, "rb") as file:
            return self.lists_symbols(file)

    @classmethod
    def lists_symbols(cls, file: BinaryIO) -> bool:
        """Tells whether `file`, read from its start, is an ELF file with a section of the type
        `SHT_SYMTAB`."""
        head = file.read(cls.ELF_HEAD)
        if len(head) < cls.ELF_HEAD or head[:4] != cls.ELF or head[4] not in (1, 2):
            return False
        order = "<" if head[5] == 1 else ">"
        if head[4] == 2:
            (offset,) = struct.unpack_from(f"{order}Q", head, 0x28)
            size, count = struct.unpack_from(f"{order}HH", head, 0x3A)
        else:
            (offset,) = struct.unpack_from(f"{order}I", head, 0x20)
            size, count = struct.unpack_from(f"{order}HH", head, 0x2E)
        file.seek(offset)
        headers = file.read(size * count)
        return any(
            struct.unpack_from(f"{order}I", headers, index * size + 4)[0] == cls.SYMTAB
            for index in range(count)
        )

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
