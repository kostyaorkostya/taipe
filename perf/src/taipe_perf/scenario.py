import hashlib
import re
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

from taipe_perf.config import ServerConfig, Settings, Table
from taipe_perf.exit import UsageError


@dataclass(frozen=True)
class Scenario:
    """A scenario file, read and checked; its paths are absolute."""

    path: Path
    sha256: str
    table: Table
    settings: Settings
    corpus: Path
    data: Path

    SECTIONS = frozenset({"server", "corpus", "run"})
    SERVER = frozenset({"resources", "config"})
    CORPUS = frozenset({"path"})
    RUN = frozenset({"data"})

    @classmethod
    def load(cls, path: Path) -> Self:
        """Reads the scenario at `path`. A relative path in it is taken from the file's directory.

        Raises `UsageError` for a file that cannot be read or is not a scenario.
        """
        try:
            raw = path.read_bytes()
        except OSError as error:
            raise UsageError(f"cannot read the scenario {path}: {error.strerror}") from error
        try:
            table = tomllib.loads(raw.decode())
        except (UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
            raise UsageError(f"{path} is not TOML: {error}") from error
        try:
            return cls.parse(table, path.absolute(), hashlib.sha256(raw).hexdigest())
        except UsageError as error:
            raise UsageError(f"{path}: {error}") from error

    @classmethod
    def parse(cls, table: Table, path: Path, sha256: str) -> Self:
        Scenario.known(table, cls.SECTIONS, "")
        server = Scenario.section(table, "server")
        Scenario.known(server, cls.SERVER, "server.")
        corpus = Scenario.section(table, "corpus")
        Scenario.known(corpus, cls.CORPUS, "corpus.")
        run = Scenario.section(table, "run")
        Scenario.known(run, cls.RUN, "run.")
        if "path" not in corpus:
            raise UsageError("corpus.path is required")
        limits = Scenario.resources(Scenario.section(server, "resources", "server."))
        config = Scenario.section(server, "config", "server.")
        tables = [(tuple(name.split(".")), value) for name, value in config.items()]
        if limits:
            tables.append((("resources",), limits))
        settings = ServerConfig.settings(tables)
        corpus_path = Scenario.beside(path, Scenario.string(corpus["path"], "corpus.path"))
        if "data" not in run:
            raise UsageError(
                "run.data is required: the place, on the disk to measure, to make the data directory in"
            )
        return cls(
            path=path,
            sha256=sha256,
            table=table,
            settings=settings,
            corpus=corpus_path,
            data=Scenario.beside(path, Scenario.string(run["data"], "run.data")),
        )

    def to_json(self) -> dict[str, Any]:
        return {"path": str(self.path), "sha256": self.sha256, "table": self.table}

    @staticmethod
    def known(table: Table, keys: frozenset[str], prefix: str) -> None:
        for key in table:
            if key not in keys:
                raise UsageError(f"unknown key {prefix}{key}")

    @staticmethod
    def section(table: Table, name: str, prefix: str = "") -> Table:
        value = table.get(name, {})
        if not isinstance(value, dict):
            raise UsageError(f"{prefix}{name} is a table")
        return value

    @staticmethod
    def string(value: Any, key: str) -> str:
        if not isinstance(value, str) or not value:
            raise UsageError(f"{key} is a non-empty string")
        return value

    @staticmethod
    def beside(scenario: Path, path: str) -> Path:
        return (scenario.parent / Path(path).expanduser()).resolve()

    @staticmethod
    def resources(table: Table) -> Table:
        """Returns `server.resources` with each memory limit in bytes, the form the server reads."""
        converted: Table = {}
        for key, value in table.items():
            if key == "memory":
                converted[key] = size(value, "server.resources.memory")
            elif isinstance(value, dict):
                converted[key] = {
                    name: size(limit, f"server.resources.{key}.memory")
                    if name == "memory"
                    else limit
                    for name, limit in value.items()
                }
            else:
                converted[key] = value
        return converted


UNITS = {
    "": 1,
    "B": 1,
    "kB": 1000,
    "MB": 1000**2,
    "GB": 1000**3,
    "TB": 1000**4,
    "KiB": 1 << 10,
    "MiB": 1 << 20,
    "GiB": 1 << 30,
    "TiB": 1 << 40,
}
SIZE = re.compile(r"(\d+(?:\.\d+)?)\s*([A-Za-z]*)")


def size(value: Any, key: str) -> int:
    """Returns the bytes a size names: an integer, or a string such as `1GiB` or `200MB`."""
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    if isinstance(value, str) and (match := SIZE.fullmatch(value.strip())):
        number, unit = match.groups()
        if unit in UNITS and (bytes_ := int(float(number) * UNITS[unit])) > 0:
            return bytes_
    raise UsageError(
        f"{key} is a size above zero: bytes, or a number with one of the units "
        + ", ".join(unit for unit in UNITS if unit)
    )
