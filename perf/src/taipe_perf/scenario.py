import hashlib
import re
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar, Self

from taipe_perf.config import ServerConfig, Settings, Table
from taipe_perf.exit import UsageError
from taipe_perf.plan import Arrival, Mode, QueryLoad
from taipe_perf.tasks import After, AtRun, Completion, Elapsed, Ingested, Kind, Task, Trigger


@dataclass(frozen=True)
class Scenario:
    """A scenario file, read and checked; its paths are absolute."""

    path: Path
    sha256: str
    table: Table
    settings: Settings
    corpus: Path
    queries: Path | None
    data: Path
    tasks: tuple[Task, ...]
    stop_after: str | None
    no_progress: float

    SECTIONS = frozenset({"server", "corpus", "task", "run"})
    SERVER = frozenset({"resources", "config", "rules"})
    CORPUS = frozenset({"path", "queries"})
    TASK = frozenset({"name", "kind", "start"})
    QUERIES = frozenset(
        {"duration", "warmup", "arrival", "rate", "connection", "pool", "mix", "seed"}
    )
    RUN = frozenset({"data", "stop_after", "no_progress"})
    NO_PROGRESS = 120.0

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
        cls.known(table, cls.SECTIONS, "")
        server = cls.section(table, "server")
        cls.known(server, cls.SERVER, "server.")
        corpus = cls.section(table, "corpus")
        cls.known(corpus, cls.CORPUS, "corpus.")
        run = cls.section(table, "run")
        cls.known(run, cls.RUN, "run.")
        if "path" not in corpus:
            raise UsageError("corpus.path is required")
        limits = cls.resources(cls.section(server, "resources", "server."))
        config = cls.section(server, "config", "server.")
        tables = [(tuple(name.split(".")), value) for name, value in config.items()]
        if "rules" in server:
            rules = cls.rules(cls.beside(path, cls.string(server["rules"], "server.rules")))
            tables.append((("ingest", "worker", "rules"), rules))
        if limits:
            tables.append((("resources",), limits))
        settings = ServerConfig.settings(tables)
        corpus_path = cls.beside(path, cls.string(corpus["path"], "corpus.path"))
        if "data" not in run:
            raise UsageError(
                "run.data is required: the place, on the disk to measure, to make the data directory in"
            )
        tasks = cls.tasks_of(table.get("task", []))
        queries = corpus.get("queries")
        if queries is not None:
            queries = cls.beside(path, cls.string(queries, "corpus.queries"))
        elif any(task.kind is Kind.QUERIES for task in tasks):
            raise UsageError("corpus.queries is required for a queries task")
        stop_after = run.get("stop_after")
        if stop_after is not None:
            stop_after = cls.string(stop_after, "run.stop_after")
            if stop_after not in {*Completion, *(task.name for task in tasks)}:
                raise UsageError(
                    f"run.stop_after is ingest, index or a task's name, not {stop_after!r}"
                )
            if stop_after in Completion and not any(t.kind is Kind.COLLECTOR for t in tasks):
                raise UsageError(f"run.stop_after = {stop_after!r} needs a collector task")
        no_progress = run.get("no_progress")
        return cls(
            path=path,
            sha256=sha256,
            table=table,
            settings=settings,
            corpus=corpus_path,
            queries=queries,
            data=cls.beside(path, cls.string(run["data"], "run.data")),
            tasks=tasks,
            stop_after=stop_after,
            no_progress=cls.NO_PROGRESS
            if no_progress is None
            else cls.duration(no_progress, "run.no_progress"),
        )

    @classmethod
    def tasks_of(cls, value: Any) -> tuple[Task, ...]:
        if not isinstance(value, list) or not all(isinstance(task, dict) for task in value):
            raise UsageError("task is an array of tables")
        tasks: list[Task] = []
        for table in value:
            cls.known(table, cls.TASK | cls.QUERIES, "task.")
            name = cls.string(table.get("name"), "task.name")
            if name in Completion or name in (task.name for task in tasks):
                raise UsageError(f"task {name!r}: a task's name is its own, not ingest or index")
            try:
                kind = Kind(table.get("kind"))
            except ValueError:
                raise UsageError(
                    f"task {name!r}: kind is one of {', '.join(Kind)}, not {table.get('kind')!r}"
                ) from None
            if kind is Kind.COLLECTOR:
                cls.known(table, cls.TASK, f"task {name!r}: ")
            start = cls.trigger(table.get("start"), name)
            if kind is Kind.COLLECTOR:
                if not isinstance(start, AtRun | Elapsed):
                    raise UsageError(
                        f"task {name!r}: a collector task starts at the run's start or after a "
                        "set time"
                    )
                if any(task.kind is Kind.COLLECTOR for task in tasks):
                    raise UsageError(f"task {name!r}: a run has one collector task at most")
            load = None
            if kind is Kind.QUERIES:
                if any(task.kind is Kind.QUERIES for task in tasks):
                    raise UsageError(f"task {name!r}: a run has one queries task at most")
                load = cls.load_of(table, name)
            tasks.append(Task(name, kind, start, load))
        if not any(task.kind is Kind.COLLECTOR for task in tasks):
            for task in tasks:
                if isinstance(task.start, After | Ingested):
                    raise UsageError(
                        f"task {task.name!r}: a start on ingest or indexing needs a collector task"
                    )
        return tuple(tasks)

    @classmethod
    def load_of(cls, table: Table, task: str) -> QueryLoad:
        """Returns the load a queries task's table sets."""
        key = f"task {task!r}:"
        for required in ("duration", "arrival", "rate", "mix", "seed"):
            if required not in table:
                raise UsageError(f"{key} {required} is required for a queries task")
        duration = cls.duration(table["duration"], f"{key} duration")
        warmup = cls.duration(table["warmup"], f"{key} warmup") if "warmup" in table else 0.0
        if warmup >= duration:
            raise UsageError(f"{key} warmup is shorter than duration")
        try:
            arrival = Arrival(table["arrival"])
        except ValueError:
            raise UsageError(f"{key} arrival is constant or poisson") from None
        try:
            connection = Mode(table.get("connection", Mode.FRESH))
        except ValueError:
            raise UsageError(f"{key} connection is fresh or pooled") from None
        if "pool" in table and connection is not Mode.POOLED:
            raise UsageError(f'{key} pool is for connection = "pooled"')
        pool = table.get("pool", 1)
        if not isinstance(pool, int) or isinstance(pool, bool) or pool < 1:
            raise UsageError(f"{key} pool is a whole number above zero")
        mix = table["mix"]
        if not isinstance(mix, dict) or not mix:
            raise UsageError(f'{key} mix is a table of weights by tag, such as {{ "hits:0" = 1 }}')
        seed = table["seed"]
        if not isinstance(seed, int) or isinstance(seed, bool) or seed < 0:
            raise UsageError(f"{key} seed is a whole number, zero or above")
        return QueryLoad(
            duration=duration,
            warmup=warmup,
            arrival=arrival,
            rate=cls.positive(table["rate"], f"{key} rate"),
            connection=connection,
            pool=pool,
            mix=tuple((tag, cls.positive(w, f"{key} mix.{tag}")) for tag, w in mix.items()),
            seed=seed,
        )

    @staticmethod
    def positive(value: Any, key: str) -> float:
        """Returns a number above zero, as a float."""
        if isinstance(value, int | float) and not isinstance(value, bool) and value > 0:
            return float(value)
        raise UsageError(f"{key} is a number above zero")

    @staticmethod
    def trigger(value: Any, task: str) -> Trigger:
        """Returns the start a task's `start` names: `"run"`, `{ after = "ingest" }` or
        `"index"`, `{ ingested = <size> }`, or `{ elapsed = <duration> }`."""
        if value == "run":
            return AtRun()
        if isinstance(value, dict) and len(value) == 1:
            [(name, given)] = value.items()
            key = f"task {task!r}: start.{name}"
            if name == "after" and given in Completion:
                return After(Completion(given))
            if name == "ingested":
                return Ingested(Scenario.size(given, key))
            if name == "elapsed":
                return Elapsed(Scenario.duration(given, key))
        raise UsageError(
            f'task {task!r}: start is "run", {{ after = "ingest" }}, {{ after = "index" }}, '
            "{ ingested = <size> } or { elapsed = <duration> }"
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
    def rules(path: Path) -> list[Table]:
        """Returns the redaction rules in the file at `path`, an array of tables `rules`."""
        try:
            table = tomllib.loads(path.read_text())
        except OSError as error:
            raise UsageError(f"cannot read server.rules {path}: {error.strerror}") from error
        except (UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
            raise UsageError(f"server.rules {path} is not TOML: {error}") from error
        rules = table.get("rules")
        if (
            table.keys() != {"rules"}
            or not isinstance(rules, list)
            or not all(isinstance(rule, dict) for rule in rules)
        ):
            raise UsageError(f"server.rules {path} holds an array of tables rules and nothing else")
        return rules

    @staticmethod
    def resources(table: Table) -> Table:
        """Returns `server.resources` with each memory limit in bytes, the form the server reads."""
        converted: Table = {}
        for key, value in table.items():
            if key == "memory":
                converted[key] = Scenario.size(value, "server.resources.memory")
            elif isinstance(value, dict):
                converted[key] = {
                    name: Scenario.size(limit, f"server.resources.{key}.memory")
                    if name == "memory"
                    else limit
                    for name, limit in value.items()
                }
            else:
                converted[key] = value
        return converted

    UNITS: ClassVar[dict[str, int]] = {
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
    DURATION_UNITS: ClassVar[dict[str, float]] = {"ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0}
    DURATION = re.compile(r"(\d+(?:\.\d+)?)(ms|s|m|h)")

    @classmethod
    def size(cls, value: Any, key: str) -> int:
        """Returns the bytes a size names: an integer, or a string such as `1GiB` or `200MB`."""
        if isinstance(value, int) and not isinstance(value, bool) and value > 0:
            return value
        if isinstance(value, str) and (match := cls.SIZE.fullmatch(value.strip())):
            number, unit = match.groups()
            if unit in cls.UNITS and (bytes_ := int(float(number) * cls.UNITS[unit])) > 0:
                return bytes_
        raise UsageError(
            f"{key} is a size above zero: bytes, or a number with one of the units "
            + ", ".join(unit for unit in cls.UNITS if unit)
        )

    @classmethod
    def duration(cls, value: Any, key: str) -> float:
        """Returns the seconds a duration names, written as the server's are: `30s`, `250ms`,
        `2m`, `1h`."""
        if isinstance(value, str) and (match := cls.DURATION.fullmatch(value.strip())):
            number, unit = match.groups()
            if (seconds := float(number) * cls.DURATION_UNITS[unit]) > 0:
                return seconds
        raise UsageError(f"{key} is a duration above zero, such as 30s, 250ms, 2m or 1h")
