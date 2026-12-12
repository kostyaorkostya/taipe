import os
import platform
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Self


@dataclass(frozen=True)
class Mount:
    """The filesystem a path lies on, as `/proc/self/mountinfo` names it."""

    point: str
    filesystem: str
    device: str

    @classmethod
    def of(cls, path: Path, mountinfo: str) -> Self | None:
        """Returns the mount of `path` among those `mountinfo` lists: the deepest whose point
        holds it."""
        path = path.resolve()
        found: Self | None = None
        for line in mountinfo.splitlines():
            fields, _, rest = line.partition(" - ")
            point = unescape(fields.split()[4])
            if not path.is_relative_to(point):
                continue
            filesystem, device, *_ = rest.split()
            if found is None or len(point) >= len(found.point):
                found = cls(point, filesystem, unescape(device))
        return found


def unescape(field: str) -> str:
    """Undoes the octal escapes mountinfo writes for a space, a tab, a newline and a backslash."""
    return (
        field.replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
    )


@dataclass(frozen=True)
class Machine:
    """What a run's numbers depend on of the machine it ran on."""

    architecture: str
    cpu_model: str | None
    cores: int | None
    memory: int | None
    kernel: str

    @classmethod
    def probe(cls, proc: Path = Path("/proc")) -> Self:
        return cls(
            architecture=platform.machine(),
            cpu_model=cpu_model(read(proc / "cpuinfo")),
            cores=os.cpu_count(),
            memory=mem_total(read(proc / "meminfo")),
            kernel=platform.release(),
        )

    def to_json(self) -> dict[str, Any]:
        return asdict(self)


def read(path: Path) -> str:
    try:
        return path.read_text()
    except OSError:
        return ""


def cpu_model(cpuinfo: str) -> str | None:
    """Returns the first `model name` of `/proc/cpuinfo`, which aarch64 kernels do not write."""
    for line in cpuinfo.splitlines():
        name, _, value = line.partition(":")
        if name.strip() == "model name":
            return value.strip()
    return None


def mem_total(meminfo: str) -> int | None:
    """Returns `MemTotal` of `/proc/meminfo`, in bytes."""
    for line in meminfo.splitlines():
        name, _, value = line.partition(":")
        if name == "MemTotal":
            number, unit = value.split()
            return int(number) * (1024 if unit == "kB" else 1)
    return None
