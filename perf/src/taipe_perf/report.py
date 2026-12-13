import itertools
import json
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar, Self

from taipe_perf.cgroup import Cgroup
from taipe_perf.exit import Exit, UsageError
from taipe_perf.live import Live
from taipe_perf.metrics import Metrics, Scrape
from taipe_perf.plan import SetQuery
from taipe_perf.reports import Reports
from taipe_perf.rundir import RunDirectory, State
from taipe_perf.scenario import Scenario
from taipe_perf.tasks import Completion, Kind, Marker, Progress

type Number = dict[str, Any]
type Record = dict[str, Any]


class NumberClass(StrEnum):
    """What a number of `report.json` depends on: the corpus, the queries and the code alone; the
    resources the run took; or how fast it went."""

    DETERMINISTIC = "deterministic"
    RESOURCE = "resource"
    TIMING = "timing"

    def of(self, value: float | None, unit: str) -> Number | None:
        """Returns `value` as a number of the report, with its unit and this class, or `None`
        for no value."""
        if value is None:
            return None
        return {"value": value, "unit": unit, "class": self.value}


class Check(StrEnum):
    PASSED = "passed"
    FAILED = "failed"
    NOT_MADE = "not_made"


@dataclass(frozen=True)
class Recorded:
    """What a run directory holds, as the report reads it. A last line of a series that does not
    parse, as a perf harness killed while it wrote it leaves, is left out."""

    path: Path
    manifest: Record
    state: Record
    markers: list[Record]
    samples: list[Record]
    after_stop: Record | None
    scrapes: dict[int, Metrics | None]
    server_events: list[Record] | None
    collector_events: list[Record] | None
    status: list[Record] | None
    plan: list[Record] | None
    requests: list[Record] | None
    profile: Record | None

    @classmethod
    def read(cls, path: Path) -> Self:
        """Reads the run directory at `path`.

        Raises `UsageError` for a directory without a manifest, or one whose run is still
        running.
        """
        try:
            manifest = json.loads((path / RunDirectory.MANIFEST).read_text())
        except (OSError, ValueError) as error:
            raise UsageError(f"{path} is not a run directory: {error}") from error
        state = RunDirectory.state_of(path)
        if state["state"] == State.RUNNING:
            raise UsageError(f"the run in {path} is still running")
        samples = cls.series(path / RunDirectory.SAMPLES) or []
        return cls(
            path=path,
            manifest=manifest,
            state=state,
            markers=cls.series(path / RunDirectory.MARKERS) or [],
            samples=[s for s in samples if not s.get("after_stop")],
            after_stop=next((s for s in samples if s.get("after_stop")), None),
            scrapes={
                scrape["tick"]: scrape.get("metrics")
                for scrape in cls.series(path / RunDirectory.METRICS) or []
            },
            server_events=cls.series(path / RunDirectory.SERVER_REPORTS),
            collector_events=cls.series(path / RunDirectory.COLLECTOR_REPORTS),
            status=cls.series(path / RunDirectory.STATUS),
            plan=cls.series(path / RunDirectory.PLAN),
            requests=cls.series(path / RunDirectory.REQUESTS),
            profile=cls.profiled(path / RunDirectory.PROFILE_JSON),
        )

    @staticmethod
    def profiled(path: Path) -> Record | None:
        """Returns what the profile of a recorded run says, or `None` when none was made or it
        cannot be read."""
        try:
            return json.loads(path.read_text())
        except (OSError, ValueError):
            return None

    @staticmethod
    def series(path: Path) -> list[Record] | None:
        """Returns the records of the series at `path`, or `None` when it was not written."""
        try:
            lines = path.read_bytes().splitlines()
        except FileNotFoundError:
            return None
        records = []
        for number, line in enumerate(lines, 1):
            try:
                records.append(json.loads(line))
            except ValueError:
                if number < len(lines):
                    raise
        return records

    def tasks(self) -> list[Record]:
        return self.manifest["scenario"]["table"].get("task", [])

    def backfills(self) -> list[str]:
        return [task["name"] for task in self.tasks() if task.get("kind") == Kind.COLLECTOR]

    def waits_on_indexing(self) -> bool:
        """Tells whether the scenario has the run stop at index complete."""
        return (
            self.manifest["scenario"]["table"].get("run", {}).get("stop_after") == Completion.INDEX
        )

    def querying(self) -> Record | None:
        """Returns the scenario's queries task, or `None` without one."""
        return next((t for t in self.tasks() if t.get("kind") == Kind.QUERIES), None)

    def marker(self, marker: str, task: str | None = None) -> Record | None:
        """Returns the first marker `marker` of `task`, or `None` when none was recorded."""
        return next((m for m in self.markers if m["marker"] == marker and m["task"] == task), None)

    def marked(self, marker: str) -> bool:
        return any(m["marker"] == marker for m in self.markers)

    def stopped(self) -> bool:
        return self.state["state"] in (State.STOPPED_EARLY, State.CUT_OFF)

    def failed(self) -> bool:
        """Tells whether the run failed: its state names an error, whatever state it ended in."""
        return self.state.get("error") is not None

    def at_marker(self) -> Record | None:
        """Returns the marker the run stopped at: its interrupt, or else its last marker."""
        stops = [m for m in self.markers if m["marker"] == Marker.INTERRUPT] or self.markers
        if not stops:
            return None
        return {key: stops[-1][key] for key in ("seq", "marker", "task", "tick")}

    def last_scrape(self) -> Metrics | None:
        scraped = [tick for tick, metrics in self.scrapes.items() if metrics is not None]
        return self.scrapes[max(scraped)] if scraped else None


class Database:
    """Names a file of the data directory by its tree and its own name, such as `logs/log.db`,
    so that the files of every topic add up and no topic is named."""

    @staticmethod
    def of(tree: str, path: str) -> str:
        return f"{tree}/{Path(path).name}"

    @classmethod
    def sizes(cls, data: dict[str, dict[str, int]]) -> dict[str, Number]:
        sizes: dict[str, int] = {}
        for tree, files in data.items():
            for path, size in files.items():
                name = cls.of(tree, path)
                sizes[name] = sizes.get(name, 0) + size
        return {
            name: NumberClass.RESOURCE.of(size, "bytes") for name, size in sorted(sizes.items())
        }

    @classmethod
    def tables(cls, tables: dict[str, dict[str, dict[str, int]]]) -> dict[str, dict[str, Number]]:
        totals: dict[str, dict[str, int]] = {}
        for tree, databases in tables.items():
            for path, sizes in databases.items():
                into = totals.setdefault(cls.of(tree, path), {})
                for table, size in sizes.items():
                    into[table] = into.get(table, 0) + size
        return {
            name: {
                table: NumberClass.RESOURCE.of(size, "bytes")
                for table, size in sorted(sizes.items())
            }
            for name, sizes in sorted(totals.items())
        }


class Percentiles:
    """The 50th, 90th and 99th percentiles of a list of seconds, by nearest rank, and its
    highest: the `p`th percentile of `n` values is the `ceil(p n / 100)`th smallest."""

    POINTS = (("p50", 50), ("p90", 90), ("p99", 99))

    @classmethod
    def of(cls, seconds: list[float]) -> dict[str, Number | None] | None:
        if not seconds:
            return None
        ordered = sorted(seconds)
        picked = {name: ordered[-(-len(ordered) * p // 100) - 1] for name, p in cls.POINTS}
        return {
            name: NumberClass.TIMING.of(value, "seconds")
            for name, value in (*picked.items(), ("max", ordered[-1]))
        }


@dataclass(frozen=True)
class Requests:
    """The requests of a run's queries task, as `requests.jsonl` records them.

    A request's times count from the driver's start, which follows the task's start marker,
    so the marker's time plus a request's time is at or before the moment it names on the
    run's clock. Latency counts from the request's planned time to its answer, service time
    from its sending; the percentiles take the requests answered with a page, but for those
    planned within the warm-up.
    """

    task: str
    start: Record
    plan: list[Record]
    records: list[Record]
    warmup: float
    rate: float
    queries: dict[int, SetQuery]

    ANSWERED = "answered"
    VALID = frozenset(
        {
            "found",
            "empty",
            "busy",
            "deadline",
            "unavailable",
            "closed",
            "turned_away",
            "failed",
            "ended",
        }
    )
    NOT_INDEXED = "not_indexed"

    @classmethod
    def of(cls, recorded: Recorded) -> Self | None:
        """Returns the requests of the run's queries task, or `None` when it has none or the
        task did not start."""
        task = recorded.querying()
        if task is None:
            return None
        start = recorded.marker(Marker.TASK_START, task["name"])
        if start is None:
            return None
        query_set = recorded.manifest["query_set"]
        return cls(
            task=task["name"],
            start=start,
            plan=recorded.plan or [],
            records=recorded.requests or [],
            warmup=Scenario.duration(task["warmup"], "warmup") if "warmup" in task else 0.0,
            rate=float(task["rate"]),
            queries={query["id"]: SetQuery.of(query) for query in query_set["queries"]},
        )

    @staticmethod
    def rate_of(times: list[float]) -> float | None:
        """Returns the requests a second that `times` hold from the first to the last, or `None`
        for fewer than two apart."""
        span = max(times, default=0.0) - min(times, default=0.0)
        return (len(times) - 1) / span if span > 0 else None

    def placed(self, line: Record) -> float:
        """Returns the time on the run's clock a plan line was planned for."""
        return self.start["time"] + line["at"]

    def line_of(self, record: Record) -> Record:
        """Returns the plan line a record carries out, by its number, whose time is the plan's
        own where the record's may differ in its last digit."""
        return self.plan[record["line"] - 1]

    @classmethod
    def outcome(cls, record: Record) -> str:
        """Returns what came of a request: `found` or `empty` for an answer with hits or
        without, else the driver's outcome, such as `busy`."""
        if record["outcome"] == cls.ANSWERED:
            return "found" if record["hits"] else "empty"
        return record["outcome"]

    def expected(self, record: Record) -> int:
        """Returns the hits a request's query set predicts for its first page."""
        return self.queries[record["query"]].first_page()

    def timed(self, planned: list[Record], records: list[Record]) -> Record | None:
        """Returns how many requests the plan lines `planned` hold and how many of them
        `records` records, and the latency and service time percentiles of `records`, overall
        and by the tags of their queries, or `None` for no plan line."""
        if not planned:
            return None
        measured = [r for r in records if r["outcome"] == self.ANSWERED and r["at"] >= self.warmup]

        def percentiles(of: list[Record]) -> Record:
            return {
                "answered": NumberClass.TIMING.of(len(of), "requests"),
                "latency": Percentiles.of([r["answered"] - r["at"] for r in of]),
                "service": Percentiles.of([r["answered"] - r["sent"] for r in of]),
            }

        tags: dict[str, list[Record]] = {}
        for record in measured:
            for tag in self.queries[record["query"]].tags:
                tags.setdefault(tag, []).append(record)
        return {
            "planned": NumberClass.TIMING.of(len(planned), "requests"),
            "recorded": NumberClass.TIMING.of(len(records), "requests"),
            **percentiles(measured),
            "tags": {tag: percentiles(of) for tag, of in sorted(tags.items())},
        }


class Cgroups:
    """Differences and highs of what samples read of a cgroup."""

    STALLS = ("cpu", "memory", "io")

    @staticmethod
    def cpu(reading: Record | None) -> int:
        return (reading or {}).get("cpu", {}).get("usage_usec", 0)

    @staticmethod
    def stall(reading: Record | None, kind: str) -> int:
        return (reading or {}).get("pressure", {}).get(kind, {}).get("some", 0)

    @classmethod
    def stalled(cls, start: Record | None, end: Record, kind: str) -> Number | None:
        """Returns the seconds stalled on `kind` between two readings, or `None` when the end's
        has no such pressure file, as a kernel without pressure stall information leaves."""
        if kind not in end.get("pressure", {}):
            return None
        return NumberClass.RESOURCE.of(
            (cls.stall(end, kind) - cls.stall(start, kind)) / 1e6, "seconds"
        )

    @staticmethod
    def events(reading: Record | None) -> dict[str, int]:
        return (reading or {}).get("memory_events", {})

    @classmethod
    def throttled(cls, start: Record, end: Record) -> Record:
        """Returns the periods and seconds a cgroup was throttled between two readings."""
        first, last = start.get("cpu", {}), end.get("cpu", {})
        return {
            "throttled_periods": NumberClass.RESOURCE.of(
                last.get("nr_throttled", 0) - first.get("nr_throttled", 0), "periods"
            ),
            "throttled_seconds": NumberClass.RESOURCE.of(
                (last.get("throttled_usec", 0) - first.get("throttled_usec", 0)) / 1e6, "seconds"
            ),
        }

    @classmethod
    def events_between(cls, start: Record | None, end: Record) -> dict[str, int]:
        """Returns how many of each memory event a cgroup had between two readings."""
        before = cls.events(start)
        return {name: count - before.get(name, 0) for name, count in cls.events(end).items()}

    @classmethod
    def process(
        cls, start: Record | None, end: Record, within: list[Record | None], seconds: float
    ) -> Record:
        """Returns a process's numbers over an interval: from the readings of its cgroup at the
        interval's start and end, and its highest memory among the readings `within` it."""
        cpu = (cls.cpu(end) - cls.cpu(start)) / 1e6
        memory = [reading.get("memory", {}) for reading in within if reading]
        return {
            "cpu_seconds": NumberClass.RESOURCE.of(cpu, "seconds"),
            "cores": NumberClass.RESOURCE.of(cpu / seconds if seconds else None, "cores"),
            "anon_bytes_max": NumberClass.RESOURCE.of(
                max((m.get("anon", 0) for m in memory), default=0), "bytes"
            ),
            "kernel_bytes_max": NumberClass.RESOURCE.of(
                max((m.get("kernel", 0) for m in memory), default=0), "bytes"
            ),
            "stall_seconds": {kind: cls.stalled(start, end, kind) for kind in cls.STALLS},
            "memory_events": {
                name: NumberClass.RESOURCE.of(count, "events")
                for name, count in cls.events_between(start, end).items()
            },
        }


class Intervals:
    """The intervals of a run: between each two ticks that hold a marker, and from the run's
    first sample and to its last where no marker is there. A request is in the interval its
    planned time falls in.

    An interval is partial where the run's stop or its failure may have cut it: the last, when
    its end holds the interrupt or no marker, or the run failed; and any with a request planned
    in it that has no record. A marker is decided from its sample before anything at its tick is
    stopped. On a stop the perf harness makes, the driver is killed before the server, so a
    request the stop cuts has no record. A run whose server the perf harness finds exited when
    it comes to ask it to stop fails: the server exited before it was asked, on its own or asked
    by another party. A run whose server's starter reports that request as a second one fails
    too: another party also asked the server to stop. A run stopped from outside the perf harness
    otherwise, as by a systemd scope's stop, a session's end or a shutdown, may end valid with
    an interval holding requests that stop cut.
    """

    SLOWEST = 3

    def __init__(self, recorded: Recorded) -> None:
        self.recorded = recorded
        self.samples = {sample["tick"]: sample for sample in recorded.samples}
        self.requests = Requests.of(recorded)
        cpus = recorded.manifest["config"].get("resources", {}).get("cpus")
        self.cpus = float(cpus) if cpus is not None else None

    def bounds(self) -> list[int]:
        if not self.samples:
            return []
        ticks = {min(self.samples), max(self.samples), *(m["tick"] for m in self.recorded.markers)}
        return sorted(tick for tick in ticks if tick in self.samples)

    def all(self) -> list[Record]:
        bounds = self.bounds()
        intervals = [self.interval(start, end) for start, end in itertools.pairwise(bounds)]
        for interval in intervals:
            queries = interval["queries"]
            if queries and queries["recorded"]["value"] < queries["planned"]["value"]:
                interval["partial"] = True
        if intervals:
            end = {marker["marker"] for marker in intervals[-1]["to"]["markers"]}
            if not end or Marker.INTERRUPT in end or self.recorded.failed():
                intervals[-1]["partial"] = True
        return intervals

    def bound(self, tick: int) -> Record:
        return {
            "tick": tick,
            "time": NumberClass.TIMING.of(self.samples[tick]["time"], "seconds"),
            "markers": [
                {"marker": m["marker"], "task": m["task"]}
                for m in self.recorded.markers
                if m["tick"] == tick
            ],
        }

    def interval(self, start: int, end: int) -> Record:
        first, last, seconds = self.span(start, end)
        within = [self.samples[tick] for tick in sorted(self.samples) if start <= tick <= end]
        queries = self.queries(start, end)
        processes = {
            name: Cgroups.process(
                first["processes"].get(name),
                reading,
                [sample["processes"].get(name) for sample in within],
                seconds,
            )
            for name, reading in sorted(last["processes"].items())
        }
        clients = {
            name: Cgroups.process(
                first["clients"].get(name),
                reading,
                [sample["clients"].get(name) for sample in within],
                seconds,
            )
            for name, reading in sorted(last["clients"].items())
        }
        used = sum(process["cpu_seconds"]["value"] for process in processes.values())
        for process in processes.values():
            share = process["cpu_seconds"]["value"] / used if used else None
            process["cpu_share"] = NumberClass.RESOURCE.of(share, "ratio")
        return {
            "from": self.bound(start),
            "to": self.bound(end),
            "partial": False,
            "seconds": NumberClass.TIMING.of(seconds, "seconds"),
            "tasks": sorted({task for sample in within[1:] for task in sample["tasks"]}),
            "processes": processes,
            "clients": clients,
            "server": self.server(start, end, seconds, within),
            "queries": queries,
            "profile": self.profile(start, end),
            "pointers": self.pointers(processes) | {"query_tags": self.slowest(queries)},
        }

    def profile(self, start: int, end: int) -> Record | None:
        """Returns, for each process the recording saw in the interval from `start` to `end`,
        its samples, its threads' time on and off CPU between their context switches, and its
        collapsed stacks and flame graph, or `None` without a profile."""
        if self.recorded.profile is None:
            return None
        made = next(
            (
                interval["processes"]
                for interval in self.recorded.profile["intervals"]
                if (interval["from"], interval["to"]) == (start, end)
            ),
            {},
        )
        return {
            name: {
                "samples": NumberClass.RESOURCE.of(process["samples"], "samples"),
                "on_cpu": NumberClass.RESOURCE.of(process["on_cpu"], "seconds"),
                "off_cpu": NumberClass.TIMING.of(process["off_cpu"], "seconds"),
                "folded": process["folded"],
                "flamegraph": process["flamegraph"],
            }
            for name, process in made.items()
        }

    def queries(self, start: int, end: int) -> Record | None:
        """Returns the requests planned within the interval from `start` to `end`, those of
        them recorded and their latencies, or `None` for none planned."""
        if self.requests is None:
            return None
        begin, until = self.samples[start]["time"], self.samples[end]["time"]

        def within(line: Record) -> bool:
            return begin <= self.requests.placed(line) < until

        requests = self.requests
        return requests.timed(
            [line for line in requests.plan if within(line)],
            [record for record in requests.records if within(requests.line_of(record))],
        )

    @classmethod
    def slowest(cls, queries: Record | None) -> list[str]:
        """Returns the `SLOWEST` tags with the highest 99th percentile of latency, the slowest
        first."""
        if queries is None:
            return []
        p99 = {
            tag: timed["latency"]["p99"]["value"]
            for tag, timed in queries["tags"].items()
            if timed["latency"]
        }
        return sorted(p99, key=lambda tag: -p99[tag])[: cls.SLOWEST]

    def server(self, start: int, end: int, seconds: float, within: list[Record]) -> Record:
        first, last = self.samples[start]["server"], self.samples[end]["server"]
        cpu = (Cgroups.cpu(last) - Cgroups.cpu(first)) / 1e6
        cores = cpu / seconds if seconds else None
        peaks = [s["server"].get("memory", {}).get("peak") for s in within if s["tick"] > start]
        peaks = [peak for peak in peaks if peak is not None]
        reset = [m["peak_reset"] for m in self.recorded.markers if m["tick"] == start]
        written = self.device(first, last, "wbytes")
        ingest = self.counted(start, end, seconds, Completion.INGEST)
        line_bytes = ingest["line_bytes"]["value"] if ingest else None
        return {
            "cpu_seconds": NumberClass.RESOURCE.of(cpu, "seconds"),
            "cores": NumberClass.RESOURCE.of(cores, "cores"),
            "cpus_limit": NumberClass.RESOURCE.of(self.cpus, "cores"),
            "of_limit": NumberClass.RESOURCE.of(
                cores / self.cpus if cores is not None and self.cpus else None, "ratio"
            ),
            **Cgroups.throttled(first, last),
            "peak_memory_bytes": NumberClass.RESOURCE.of(max(peaks, default=None), "bytes"),
            "peak_within_interval": bool(reset) and all(reset),
            "file_cache_bytes_max": NumberClass.RESOURCE.of(
                max((s["server"].get("memory", {}).get("file", 0) for s in within), default=0),
                "bytes",
            ),
            "stall_seconds": {kind: Cgroups.stalled(first, last, kind) for kind in Cgroups.STALLS},
            "ingest": ingest,
            "index": self.counted(start, end, seconds, Completion.INDEX),
            "device_bytes_written": NumberClass.RESOURCE.of(written, "bytes"),
            "device_bytes_read": NumberClass.RESOURCE.of(
                self.device(first, last, "rbytes"), "bytes"
            ),
            "write_amplification": NumberClass.RESOURCE.of(
                written / line_bytes if written is not None and line_bytes else None, "ratio"
            ),
            "file_bytes": Database.sizes(self.samples[end].get("data", {})),
        }

    @staticmethod
    def device(first: Record, last: Record, field: str) -> int | None:
        if "io" not in last:
            return None

        def total(reading: Record) -> int:
            return sum(device.get(field, 0) for device in reading.get("io", {}).values())

        return total(last) - total(first)

    COUNTERS: ClassVar[dict[Completion, tuple[tuple[str, str, str], ...]]] = {
        Completion.INGEST: (
            ("entries", Progress.INGESTED_ENTRIES, "entries"),
            ("line_bytes", Progress.INGESTED_LINE_BYTES, "bytes"),
        ),
        Completion.INDEX: (
            ("entries", Progress.INDEXED_ENTRIES, "entries"),
            ("line_bytes", "taipe_index_line_bytes_total", "bytes"),
            ("docs", "taipe_index_docs_total", "docs"),
            ("doc_text_bytes", "taipe_index_doc_text_bytes_total", "bytes"),
        ),
    }

    def counted(self, start: int, end: int, seconds: float, part: Completion) -> Record | None:
        """Returns what the ingest worker or the indexer counted over an interval, and its rate,
        from the scrapes at its start and end; `None` when one of them failed."""
        first, last = self.recorded.scrapes.get(start), self.recorded.scrapes.get(end)
        if first is None or last is None:
            return None
        counted: Record = {}
        for name, metric, unit in self.COUNTERS[part]:
            count = Scrape.total(last, metric) - Scrape.total(first, metric)
            counted[name] = NumberClass.TIMING.of(count, unit)
            counted[f"{name}_per_second"] = NumberClass.TIMING.of(
                count / seconds if seconds else None, f"{unit}/second"
            )
        return counted

    @staticmethod
    def pointers(processes: dict[str, Record]) -> Record:
        """Returns the process with the largest share of the CPU and the one stalled longest, or
        `None` for one where every process reads zero."""

        def top(score: dict[str, float]) -> str | None:
            name = max(score, key=lambda name: score[name], default=None)
            return name if name is not None and score[name] > 0 else None

        return {
            "cpu_share": top({n: p["cpu_seconds"]["value"] for n, p in processes.items()}),
            "stall": top(
                {
                    n: sum(stall["value"] for stall in p["stall_seconds"].values() if stall)
                    for n, p in processes.items()
                }
            ),
        }

    def span(self, start: int, end: int) -> tuple[Record, Record, float]:
        first, last = self.samples[start], self.samples[end]
        return first, last, last["time"] - first["time"]


class Validity:
    """The checks a run must pass to have measured anything, and what it states beside them."""

    SKIPPED = "skipping the entry, which failed the indexer twice"
    UNREAD = "`status` was not read after the server stopped"
    UNSTOPPED = "the server did not stop cleanly, so `status` was not read"
    STARTS = "taipe_starter_process_starts_total"
    COMPLETES: ClassVar[dict[Completion, Marker]] = {
        Completion.INGEST: Marker.INGEST,
        Completion.INDEX: Marker.INDEX,
    }
    UNHEALTHY = frozenset(
        {
            "restarting",
            "killed by a signal",
            "exited with a failure",
            "killed by the out-of-memory killer",
            "killed for a system call its sandbox does not allow; the kernel log names it",
            "killing under memory pressure",
            "the indexer stopped beating, killing it",
            "killing the processes still running past the stop timeout",
            "asked again to stop, killing the processes",
        }
    )
    COLLECTOR_PACE = 0.9
    ERROR = "ERROR"

    def __init__(self, recorded: Recorded, intervals: Intervals) -> None:
        self.recorded = recorded
        self.intervals = intervals

    def of(self) -> Record:
        checks = [
            self.measured(),
            self.run(),
            self.ingest(),
            self.index(),
            self.restarts(),
            self.skipped(),
            self.errors(),
            self.queries(),
            self.hits(),
        ]
        return {
            "valid": all(check["status"] != Check.FAILED for check in checks),
            "checks": checks,
            "load": self.load(),
            "query_load": self.query_load(),
            "limits": self.limits(),
        }

    @staticmethod
    def check(name: str, status: Check, detail: str, **numbers: Any) -> Record:
        return {"name": name, "status": status.value, "detail": detail, **numbers}

    def without_requests(self, name: str) -> Record | None:
        """Returns the check `name` of the queries task when it cannot be made: not made for a
        run without one, or whose task did not start, or that stopped before a request was
        recorded; failed for a run that recorded none otherwise."""
        requests = self.intervals.requests
        if self.recorded.querying() is None:
            return self.check(name, Check.NOT_MADE, "the run has no queries task")
        if requests is None:
            return self.check(name, Check.NOT_MADE, "the queries task did not start")
        if not requests.records and self.recorded.stopped():
            return self.check(name, Check.NOT_MADE, "the run stopped before a request was recorded")
        if not requests.records:
            return self.check(name, Check.FAILED, "the queries task recorded no request")
        return None

    def queries(self) -> Record:
        """States what came of the queries task's requests, and fails it when none was answered,
        or one came to an outcome no load causes: any but the answers and load outcomes of
        `Requests.VALID` and, before index complete, `not_indexed`."""
        if unmade := self.without_requests("queries"):
            return unmade
        requests = self.intervals.requests
        assert requests is not None
        counted: dict[str, int] = {}
        for record in requests.records:
            outcome = Requests.outcome(record)
            counted[outcome] = counted.get(outcome, 0) + 1
        total = len(requests.records)
        numbers = {
            "requests": NumberClass.TIMING.of(total, "requests"),
            "outcomes": {
                outcome: {
                    "requests": NumberClass.TIMING.of(count, "requests"),
                    "share": NumberClass.TIMING.of(count / total, "ratio"),
                }
                for outcome, count in sorted(counted.items())
            },
        }
        shares = ", ".join(f"{count} {outcome}" for outcome, count in sorted(counted.items()))
        answered = counted.get("found", 0) + counted.get("empty", 0)
        if not answered:
            detail = f"no request of {total} was answered: {shares}"
            return self.check("queries", Check.FAILED, detail, **numbers)
        after = self.after_index(requests)
        wrong = sorted(
            {
                Requests.outcome(r)
                for r in requests.records
                if Requests.outcome(r) not in Requests.VALID
                and (r["outcome"] != Requests.NOT_INDEXED or after(r))
            }
        )
        if wrong:
            detail = f"requests came to outcomes no load causes, {', '.join(wrong)}: {shares}"
            return self.check("queries", Check.FAILED, detail, **numbers)
        return self.check("queries", Check.PASSED, f"{total} requests: {shares}", **numbers)

    def after_index(self, requests: Requests) -> Callable[[Record], bool]:
        """Returns whether a request was sent after index complete: its task started after the
        marker, or it was sent, at the earliest, after the sample that follows the marker's,
        whose scrape found indexing complete before that sample was taken."""
        index = self.recorded.marker(Marker.INDEX)
        if index is None:
            return lambda _: False
        if requests.start["seq"] > index["seq"]:
            return lambda _: True
        later = [s["time"] for s in self.recorded.samples if s["tick"] > index["tick"]]
        if not later:
            return lambda _: False
        return lambda record: requests.start["time"] + record["sent"] >= later[0]

    def hits(self) -> Record:
        """Fails a run in which a request answered after index complete returned other hits
        than its query's record predicts for a first page, or one answered before returned
        more."""
        if unmade := self.without_requests("hits"):
            return unmade
        requests = self.intervals.requests
        assert requests is not None
        answered = [r for r in requests.records if r["outcome"] == Requests.ANSWERED]
        if not answered:
            return self.check("hits", Check.NOT_MADE, "no request was answered")
        after = self.after_index(requests)
        late = [r for r in answered if after(r)]
        early = [r for r in answered if not after(r)]
        differ = [r for r in late if r["hits"] != requests.expected(r)]
        over = [r for r in early if r["hits"] > requests.expected(r)]
        numbers = {
            "after_index": NumberClass.TIMING.of(len(late), "requests"),
            "before_index": NumberClass.TIMING.of(len(early), "requests"),
            "differing": NumberClass.DETERMINISTIC.of(len(differ), "requests"),
            "over": NumberClass.DETERMINISTIC.of(len(over), "requests"),
        }
        if differ or over:
            queries = sorted({r["query"] for r in differ + over})
            detail = (
                f"{len(differ)} of {len(late)} requests answered after index complete returned "
                f"other hits than their queries predict, and {len(over)} of {len(early)} before "
                f"it more; queries {', '.join(map(str, queries))}"
            )
            return self.check("hits", Check.FAILED, detail, **numbers)
        detail = (
            f"the {len(late)} requests answered after index complete returned the hits their "
            f"queries predict, and the {len(early)} before it no more"
        )
        return self.check("hits", Check.PASSED, detail, **numbers)

    def query_load(self) -> list[Record]:
        """States, for the queries task, the requests of the whole plan, whether or not the run
        reached them, and those the driver recorded, the rate asked, the rate of the plan, from
        its first line to its last, which Poisson arrivals leave near the rate asked, and the
        rate the sends achieved, the gap between latency and service time, which is how late a
        request was sent, and the driver's CPU use. For fresh connections a large gap means the
        driver, not the server, set the pace; for pooled ones the gap also holds the wait for one
        of the pool's connections, which a slow server makes long."""
        requests = self.intervals.requests
        ticks = self.intervals.samples
        if requests is None or not ticks:
            return []
        sent = [r["sent"] for r in requests.records]
        end = self.recorded.marker(Marker.TASK_END, requests.task)
        first, last, seconds = self.intervals.span(
            requests.start["tick"], end["tick"] if end else max(ticks)
        )
        cpu = (
            Cgroups.cpu(last["clients"].get(Cgroup.DRIVER))
            - Cgroups.cpu(first["clients"].get(Cgroup.DRIVER))
        ) / 1e6
        return [
            {
                "task": requests.task,
                "planned": NumberClass.DETERMINISTIC.of(len(requests.plan), "requests"),
                "recorded": NumberClass.TIMING.of(len(sent), "requests"),
                "rate_asked": NumberClass.TIMING.of(requests.rate, "requests/second"),
                "rate_planned": NumberClass.DETERMINISTIC.of(
                    Requests.rate_of([line["at"] for line in requests.plan]), "requests/second"
                ),
                "rate_achieved": NumberClass.TIMING.of(Requests.rate_of(sent), "requests/second"),
                "send_lag": Percentiles.of([r["sent"] - r["at"] for r in requests.records]),
                "driver_cores": NumberClass.RESOURCE.of(
                    cpu / seconds if seconds else None, "cores"
                ),
            }
        ]

    def measured(self) -> Record:
        """Fails a run that started no task, or has no interval after a task's start, which would
        otherwise pass every check it makes."""
        missing = []
        if not self.recorded.tasks():
            missing.append("the scenario has no task")
        elif self.recorded.backfills() and not self.recorded.manifest["corpus"]["entries"]:
            missing.append("the corpus gives no entries")
        started = [m["tick"] for m in self.recorded.markers if m["marker"] == Marker.TASK_START]
        if self.recorded.tasks() and not started:
            missing.append("the run started no task")
        elif started and not any(tick > min(started) for tick in self.intervals.bounds()):
            missing.append("the run has no interval after a task's start")
        if missing:
            return self.check("measured", Check.FAILED, "; ".join(missing))
        return self.check(
            "measured", Check.PASSED, "the run started a task and has an interval after its start"
        )

    def run(self) -> Record:
        state = self.recorded.state
        if self.recorded.failed():
            return self.check("run", Check.FAILED, f"the run failed: {state['error']}")
        return self.check("run", Check.PASSED, f"the run ended {state['state'].replace('_', ' ')}")

    def topics(self) -> list[Record] | None:
        if self.recorded.status is None:
            return None
        return [
            r for r in self.recorded.status if r.get("kind") == "topic" and r.get("state") == "live"
        ]

    def unread(self, completion: Completion) -> Record | None:
        """Returns the check of the end state for `completion` when it cannot be made: not
        made for a run stopped early before `completion` or without `status`, and failed for a
        run without `status` that was not stopped early, whose end state must be checked."""
        if self.recorded.stopped() and not self.recorded.marked(self.COMPLETES[completion]):
            return self.check(
                completion, Check.NOT_MADE, f"the run stopped before {completion} complete"
            )
        if self.recorded.status is None and self.recorded.stopped():
            return self.check(completion, Check.NOT_MADE, self.UNREAD)
        if self.recorded.status is None:
            detail = self.UNREAD if self.recorded.after_stop else self.UNSTOPPED
            return self.check(completion, Check.FAILED, detail)
        return None

    def ingest(self) -> Record:
        expected = self.recorded.manifest["corpus"]["entries"]
        if not self.recorded.backfills():
            return self.check(Completion.INGEST, Check.NOT_MADE, "the run backfills nothing")
        if unread := self.unread(Completion.INGEST):
            return unread
        topics = self.topics() or []
        unreadable = [t for t in topics if t.get("log_error") or t.get("log_end") is None]
        stored = sum(t["log_end"] for t in topics if t.get("log_end") is not None)
        numbers = {
            "stored": NumberClass.DETERMINISTIC.of(stored, "entries"),
            "expected": NumberClass.DETERMINISTIC.of(expected, "entries"),
        }
        if unreadable:
            return self.check(
                Completion.INGEST, Check.FAILED, "a topic's log could not be read", **numbers
            )
        if stored != expected:
            detail = f"{stored} entries stored, of the {expected} the corpus gives"
            return self.check(Completion.INGEST, Check.FAILED, detail, **numbers)
        detail = f"the {stored} entries the corpus gives are stored"
        return self.check(Completion.INGEST, Check.PASSED, detail, **numbers)

    def index(self) -> Record:
        if not self.recorded.waits_on_indexing() and not self.recorded.marked(Marker.INDEX):
            return self.check(
                Completion.INDEX, Check.NOT_MADE, "the run does not wait for indexing"
            )
        if unread := self.unread(Completion.INDEX):
            return unread
        topics = self.topics() or []
        position = sum(t.get("index_position") or 0 for t in topics)
        end = sum(t.get("log_end") or 0 for t in topics)
        numbers = {
            "index_position": NumberClass.DETERMINISTIC.of(position, "entries"),
            "log_end": NumberClass.DETERMINISTIC.of(end, "entries"),
        }
        if not topics:
            return self.check(Completion.INDEX, Check.FAILED, "no topic was read", **numbers)
        if any(t.get("index_error") or t.get("log_error") for t in topics):
            detail = "a topic's log or index could not be read"
            return self.check(Completion.INDEX, Check.FAILED, detail, **numbers)
        if any(t.get("index_position") != t.get("log_end") for t in topics):
            detail = f"the index position is {position} at the log end {end}"
            return self.check(Completion.INDEX, Check.FAILED, detail, **numbers)
        detail = f"the index position is the log end, {end}"
        return self.check(Completion.INDEX, Check.PASSED, detail, **numbers)

    @staticmethod
    def subject(event: Record) -> str:
        """Returns the process or the group a starter's event tells of, or the starter."""
        fields = event.get("fields", {})
        return fields.get("role") or fields.get("group") or "starter"

    def restarts(self) -> Record:
        """Fails a run whose last scrape counts a restart, a kill under memory pressure or a
        failed exit, whose processes' `oom_kill` events grew, or whose starter reported a kill, a
        failed exit or a group's restart at any time, those while the server stopped, after the
        last scrape, included."""
        metrics = self.recorded.last_scrape() or {}
        reported = sorted(
            {
                f"{self.subject(event)} {Reports.message(event)}"
                for event in self.recorded.server_events or []
                if Reports.message(event) in self.UNHEALTHY
            }
        )
        if self.STARTS not in metrics and not reported:
            return self.check("restarts", Check.NOT_MADE, "no scrape held the starter's metrics")
        restarted = {
            labels["process"] for labels, starts in metrics.get(self.STARTS, []) if starts > 1
        }
        killed = {
            labels["process"]
            for name in (
                "taipe_starter_memory_pressure_kills_total",
                "taipe_starter_process_exits_failed_total",
            )
            for labels, count in metrics.get(name, [])
            if count > 0
        }
        samples = self.recorded.samples
        killed |= {
            name
            for name, reading in (samples[-1]["processes"].items() if samples else ())
            if Cgroups.events(reading).get("oom_kill", 0)
            > Cgroups.events(samples[0]["processes"].get(name)).get("oom_kill", 0)
        }
        if restarted or killed or reported:
            detail = "; ".join(
                part
                for part in (
                    f"restarted: {', '.join(sorted(restarted))}" if restarted else "",
                    f"killed or failed: {', '.join(sorted(killed))}" if killed else "",
                    f"the starter reported: {', '.join(reported)}" if reported else "",
                )
                if part
            )
            return self.check("restarts", Check.FAILED, detail)
        return self.check("restarts", Check.PASSED, "no process restarted or was killed")

    def skipped(self) -> Record:
        events = self.recorded.server_events
        if events is None:
            return self.check("skipped", Check.NOT_MADE, "the server wrote no events")
        skipped = sum(Reports.message(event) == self.SKIPPED for event in events)
        if skipped:
            return self.check(
                "skipped",
                Check.FAILED,
                f"the indexer skipped {skipped} entries",
                entries=NumberClass.DETERMINISTIC.of(skipped, "entries"),
            )
        return self.check("skipped", Check.PASSED, "no entry was skipped")

    def errors(self) -> Record:
        found = {
            f"{name}: {Reports.message(event)}"
            for name, events in (
                ("server", self.recorded.server_events),
                ("collector", self.recorded.collector_events),
            )
            for event in events or []
            if event.get("level") == self.ERROR
        }
        if found:
            return self.check(
                "errors", Check.FAILED, "events at error level: " + "; ".join(sorted(found))
            )
        return self.check("errors", Check.PASSED, "no event is at error level")

    def load(self) -> list[Record]:
        """States, for each backfill, the collector's CPU use and the ingest front's busy
        refusals while it ran, and whether the collector set the pace: a full core and no
        refusal."""
        stated = []
        ticks = self.intervals.samples
        for task in self.recorded.backfills():
            marked = {m["marker"]: m["tick"] for m in self.recorded.markers if m["task"] == task}
            if Marker.TASK_START not in marked or not ticks:
                continue
            start, end = marked[Marker.TASK_START], marked.get(Marker.TASK_END, max(ticks))
            first, last, seconds = self.intervals.span(start, end)
            cpu = (
                Cgroups.cpu(last["clients"].get(Cgroup.COLLECTOR))
                - Cgroups.cpu(first["clients"].get(Cgroup.COLLECTOR))
            ) / 1e6
            cores = cpu / seconds if seconds else None
            scraped = [self.recorded.scrapes.get(start), self.recorded.scrapes.get(end)]
            busy = (
                self.busy(scraped[1]) - self.busy(scraped[0])
                if scraped[0] is not None and scraped[1] is not None
                else None
            )
            stated.append(
                {
                    "task": task,
                    "seconds": NumberClass.TIMING.of(seconds, "seconds"),
                    "collector_cores": NumberClass.RESOURCE.of(cores, "cores"),
                    "busy_refusals": NumberClass.TIMING.of(busy, "requests"),
                    "collector_set_the_pace": cores is not None
                    and cores >= self.COLLECTOR_PACE
                    and busy == 0,
                }
            )
        return stated

    @staticmethod
    def busy(metrics: Metrics) -> int:
        return int(
            sum(
                value
                for labels, value in metrics.get("taipe_ingest_requests_failed_total", [])
                if labels.get("reason") == "busy"
            )
        )

    def limits(self) -> Record | None:
        """States the server's CPU throttling and the memory events of the server and of each
        process over the whole run."""
        samples = self.recorded.samples
        if not samples:
            return None
        first, last = samples[0], samples[-1]
        grown = {
            "server": Cgroups.events_between(first["server"], last["server"]),
            **{
                name: Cgroups.events_between(first["processes"].get(name), reading)
                for name, reading in sorted(last["processes"].items())
            },
        }
        return {
            **Cgroups.throttled(first["server"], last["server"]),
            "memory_events": {
                name: {e: NumberClass.RESOURCE.of(n, "events") for e, n in counted.items() if n}
                for name, counted in grown.items()
                if name == "server" or any(counted.values())
            },
        }


class RunReport:
    """The report of a run: `report.json`, `report.txt` and `summary.md`, made from what its run
    directory holds, whether the run completed, was stopped early or cut off, or failed."""

    SCHEMA_VERSION = 1
    JSON = "report.json"
    TEXT = "report.txt"
    SUMMARY = "summary.md"
    NOT_CONTROLLED = (
        (
            "The collector and the driver have cgroups of their own but share the machine's CPUs "
            "with the server; on a small machine they compete."
        ),
        "The corpus may or may not be in the page cache when a backfill starts.",
        (
            "Markers are found by polling, so an interval's edges are good to about the sampling "
            f"period, {Live.EVERY:g} s."
        ),
        (
            "Device bytes, and so write amplification and the whole run's bytes written, sum "
            "every device in the server's cgroup's io.stat: a stacked device may count its bytes "
            "once for each layer, and swap-out and swap-in of the server's pages count too."
        ),
        "Device bytes written lag writeback, and leave out the filesystem's own journal.",
    )
    GENERATOR_GAPS = (
        (
            "The corpus is synthetic, and its generator has a closed vocabulary, no repeated "
            "content, no large lines, and writes one stream at a time."
        ),
    )

    @classmethod
    def of(cls, recorded: Recorded) -> Record:
        manifest = recorded.manifest
        intervals = Intervals(recorded)
        corpus = manifest["corpus"]
        return {
            "schema_version": cls.SCHEMA_VERSION,
            "binaries": {
                name: {"sha256": binary["sha256"]} for name, binary in manifest["binaries"].items()
            },
            "run": {
                "state": recorded.state["state"],
                "at_once": recorded.state.get("at_once", False),
                "error": recorded.state.get("error"),
                "at_marker": recorded.at_marker(),
                "profiled": manifest["profiled"],
                "scenario_sha256": manifest["scenario"]["sha256"],
                "corpus": {
                    "sha256": corpus["sha256"],
                    "origin": corpus["origin"]["kind"],
                    "entries": NumberClass.DETERMINISTIC.of(corpus["entries"], "entries"),
                    "bytes": NumberClass.DETERMINISTIC.of(corpus["bytes"], "bytes"),
                },
            },
            "validity": Validity(recorded, intervals).of(),
            "intervals": intervals.all(),
            "profile": cls.profile(recorded),
            "written": cls.written(recorded.samples),
            "disk": cls.disk(recorded.after_stop),
            "not_controlled": [
                *cls.NOT_CONTROLLED,
                *(cls.GENERATOR_GAPS if corpus["origin"]["kind"] == "synthetic" else ()),
            ],
        }

    @staticmethod
    def profile(recorded: Recorded) -> Record | None:
        """Returns whether the profile of a recorded run was made, and the samples of its
        recording it could not place in an interval and a process, or `None` for a run not
        recorded."""
        if not recorded.manifest["profiled"]:
            return None
        made = recorded.profile
        return {
            "made": made is not None,
            "unplaced_samples": NumberClass.RESOURCE.of(
                made["unplaced"] if made else None, "samples"
            ),
        }

    @staticmethod
    def written(samples: list[Record]) -> Number | None:
        """Returns the device bytes the server wrote from the run's first sample to its last,
        which leaves out what it wrote as it started and as it stopped."""
        if not samples:
            return None
        written = Intervals.device(samples[0]["server"], samples[-1]["server"], "wbytes")
        return NumberClass.RESOURCE.of(written, "bytes")

    @staticmethod
    def disk(after_stop: Record | None) -> Record | None:
        """Returns the size of each database and of its tables once the server stopped."""
        if after_stop is None:
            return None
        return {
            "file_bytes": Database.sizes(after_stop["data"]),
            "tables": Database.tables(after_stop["tables"]),
        }

    @staticmethod
    def failing(report: Record) -> list[str]:
        """Returns the names of the checks the run failed."""
        return [c["name"] for c in report["validity"]["checks"] if c["status"] == Check.FAILED]

    @staticmethod
    def exit(report: Record) -> Exit:
        """Returns the perf harness's exit status for the run `report` tells of."""
        if report["run"]["state"] in (State.STOPPED_EARLY, State.CUT_OFF):
            return Exit.STOPPED
        return Exit.VALID if report["validity"]["valid"] else Exit.INVALID

    @classmethod
    def write(cls, path: Path) -> Record:
        """Writes the report of the run directory at `path` into it, and returns it.

        Raises `UsageError` as `Recorded.read` does.
        """
        report = cls.of(Recorded.read(path))
        (path / cls.JSON).write_text(json.dumps(report, indent=2) + "\n")
        (path / cls.TEXT).write_text(Text.render(report))
        (path / cls.SUMMARY).write_text(Summary.render(report))
        return report

    @staticmethod
    def ran(report: Record) -> str:
        """Returns how the run ended, in words."""
        run = report["run"]
        marker = run["at_marker"]
        at = f" at marker {marker['seq']} ({Show.marker(marker)})" if marker else ""
        match run["state"]:
            case State.COMPLETED:
                return "completed"
            case State.STOPPED_EARLY if run["at_once"]:
                return f"stopped at once{at}"
            case State.STOPPED_EARLY:
                return f"stopped early{at}"
            case State.CUT_OFF:
                return f"cut off{at}: its perf harness ended without stopping it"
        return f"failed{at}: {run['error']}"


class Show:
    """Numbers and markers of a report as words."""

    @staticmethod
    def number(number: Number | None) -> str:
        if number is None:
            return "-"
        value, unit = number["value"], number["unit"]
        match unit:
            case "bytes" if value < 1e6:
                return f"{value / 1e3:.1f} kB"
            case "bytes":
                return f"{value / 1e6:.1f} MB"
            case "bytes/second":
                return f"{value / 1e6:.2f} MB/s"
            case "seconds":
                return f"{value:.3f} s"
            case "cores" | "ratio":
                return f"{value:.2f}"
            case "entries/second" | "docs/second":
                return f"{value:.0f}/s"
            case "requests/second":
                return f"{value:.2f}/s"
        return f"{value}"

    @classmethod
    def written(cls, written: Number | None) -> str:
        return (
            f"{cls.number(written)} of device bytes from the first sample to the last, without "
            "the server's start and stop"
        )

    @classmethod
    def profile(cls, profile: Record | None) -> str:
        if profile is None:
            return "not recorded"
        if not profile["made"]:
            return "recorded, but no profile was made"
        return (
            f"flame graphs of each process and interval under {RunDirectory.PROFILE}/; "
            f"{cls.number(profile['unplaced_samples'])} samples placed in no interval or process"
        )

    @staticmethod
    def share(number: Number | None) -> str:
        return "-" if number is None else f"{number['value']:.0%}"

    @staticmethod
    def marker(marker: Record) -> str:
        return f"{marker['marker']} {marker['task']}" if marker["task"] else marker["marker"]

    @classmethod
    def markers(cls, bound: Record) -> str:
        return ", ".join(cls.marker(m) for m in bound["markers"])

    @classmethod
    def bound(cls, bound: Record) -> str:
        markers = cls.markers(bound)
        return f"tick {bound['tick']} ({markers})" if markers else f"tick {bound['tick']}"

    @classmethod
    def interval(cls, number: int, interval: Record) -> str:
        partial = ", partial" if interval["partial"] else ""
        start, end = interval["from"], interval["to"]
        return (
            f"Interval {number}: {cls.bound(start)} at {cls.number(start['time'])} to "
            f"{cls.bound(end)} at {cls.number(end['time'])}, "
            f"{cls.number(interval['seconds'])}{partial}"
        )

    @classmethod
    def load(cls, load: Record) -> str:
        pace = (
            "the collector set the pace"
            if load["collector_set_the_pace"]
            else "the collector did not set the pace"
        )
        return (
            f"{load['task']}: the collector used {cls.number(load['collector_cores'])} cores over "
            f"{cls.number(load['seconds'])}, the ingest front refused "
            f"{cls.number(load['busy_refusals'])} requests as busy: {pace}"
        )

    @classmethod
    def query_load(cls, load: Record) -> str:
        lag = load["send_lag"]
        return (
            f"{load['task']}: {cls.number(load['recorded'])} of the plan's "
            f"{cls.number(load['planned'])} requests recorded, sent at "
            f"{cls.number(load['rate_achieved'])} of the {cls.number(load['rate_planned'])} "
            f"planned and the {cls.number(load['rate_asked'])} asked; sent late, the gap "
            f"between latency and service time, by {cls.points(lag)}; the driver used "
            f"{cls.number(load['driver_cores'])} cores"
        )

    @classmethod
    def points(cls, percentiles: Record | None) -> str:
        if percentiles is None:
            return "-"
        return ", ".join(f"{name} {cls.number(value)}" for name, value in percentiles.items())

    @classmethod
    def timed(cls, timed: Record) -> str:
        return (
            f"{cls.number(timed['answered'])} answered past the warm-up: latency "
            f"{cls.points(timed['latency'])}; service time {cls.points(timed['service'])}"
        )

    @classmethod
    def limits(cls, limits: Record | None) -> list[str]:
        if limits is None:
            return ["not sampled"]
        events = [
            f"{name} {event} {count['value']}"
            for name, counted in limits["memory_events"].items()
            for event, count in counted.items()
        ]
        return [
            (
                f"CPU throttled in {cls.number(limits['throttled_periods'])} periods, for "
                f"{cls.number(limits['throttled_seconds'])}"
            ),
            "memory events, the server's counting its processes': "
            + (", ".join(events) if events else "none"),
        ]

    @classmethod
    def counted(cls, name: str, counted: Record | None) -> str:
        if counted is None:
            return f"{name}: not scraped"
        return (
            f"{name}: {cls.number(counted['entries'])} entries, "
            f"{cls.number(counted['entries_per_second'])}; "
            f"{cls.number(counted['line_bytes'])} of line bytes, "
            f"{cls.number(counted['line_bytes_per_second'])}"
        )


class Text:
    """`report.txt`: every number of the report, as words."""

    COLUMNS = (
        "process",
        "cpu",
        "cores",
        "share",
        "anon max",
        "kernel max",
        "stall cpu",
        "stall mem",
        "stall io",
        "memory events",
    )

    @classmethod
    def render(cls, report: Record) -> str:
        lines = [f"taipe-perf report, schema {report['schema_version']}"]
        lines += [f"{name} sha256 {b['sha256']}" for name, b in report["binaries"].items()]
        corpus = report["run"]["corpus"]
        lines += [
            "",
            f"Run: {RunReport.ran(report)}",
            f"Profile: {Show.profile(report['profile'])}",
            (
                f"Corpus: {corpus['origin']}, sha256 {corpus['sha256']}, "
                f"{Show.number(corpus['entries'])} entries in {Show.number(corpus['bytes'])}"
            ),
        ]
        validity = report["validity"]
        lines += ["", f"Validity: {'valid' if validity['valid'] else 'invalid'}"]
        lines += [
            f"  {check['status'].replace('_', ' ')}: {check['name']}: {check['detail']}"
            for check in validity["checks"]
        ]
        lines += ["Load:"] + [f"  {Show.load(load)}" for load in validity["load"]]
        lines += [f"  {Show.query_load(load)}" for load in validity["query_load"]]
        lines += ["Limits:"] + [f"  {line}" for line in Show.limits(validity["limits"])]
        for number, interval in enumerate(report["intervals"], 1):
            lines += ["", Show.interval(number, interval), *cls.interval(interval)]
        lines += [
            "",
            f"Written: {Show.written(report['written'])}",
            "Disk after the server stopped:",
            *cls.disk(report["disk"]),
        ]
        lines += ["", "Not controlled:"] + [f"  {item}" for item in report["not_controlled"]]
        return "\n".join(lines) + "\n"

    @classmethod
    def interval(cls, interval: Record) -> list[str]:
        server = interval["server"]
        peak = (
            ""
            if server["peak_within_interval"]
            else " (since before the interval: the peak was not reset)"
        )
        lines = [
            f"  tasks: {', '.join(interval['tasks']) or 'none'}",
            (
                f"  server: CPU {Show.number(server['cpu_seconds'])}, "
                f"{Show.number(server['cores'])} cores, {Show.share(server['of_limit'])} of its "
                f"limit of {Show.number(server['cpus_limit'])}; throttled in "
                f"{Show.number(server['throttled_periods'])} periods, for "
                f"{Show.number(server['throttled_seconds'])}"
            ),
            (
                f"  server: peak memory {Show.number(server['peak_memory_bytes'])}{peak}, file cache "
                f"at most {Show.number(server['file_cache_bytes_max'])}; device bytes written "
                f"{Show.number(server['device_bytes_written'])}, read "
                f"{Show.number(server['device_bytes_read'])}; write amplification "
                f"{Show.number(server['write_amplification'])}"
            ),
            "  server: stalled "
            + ", ".join(f"{k} {Show.number(v)}" for k, v in server["stall_seconds"].items()),
            f"  {Show.counted('ingest', server['ingest'])}",
            f"  {Show.counted('index', server['index'])}",
        ]
        if server["index"] is not None:
            lines.append(
                f"  index: {Show.number(server['index']['docs'])} docs, "
                f"{Show.number(server['index']['docs_per_second'])}; "
                f"{Show.number(server['index']['doc_text_bytes'])} of doc text bytes, "
                f"{Show.number(server['index']['doc_text_bytes_per_second'])}"
            )
        lines.append(
            "  files: "
            + ", ".join(
                f"{name} {Show.number(size)}" for name, size in server["file_bytes"].items()
            )
        )
        rows = [cls.COLUMNS]
        for group in ("processes", "clients"):
            for name, process in interval[group].items():
                events = ", ".join(
                    f"{event} {count['value']}"
                    for event, count in process["memory_events"].items()
                    if count["value"]
                )
                rows.append(
                    (
                        name,
                        Show.number(process["cpu_seconds"]),
                        Show.number(process["cores"]),
                        Show.share(process.get("cpu_share")),
                        Show.number(process["anon_bytes_max"]),
                        Show.number(process["kernel_bytes_max"]),
                        *(Show.number(s) for s in process["stall_seconds"].values()),
                        events or "-",
                    )
                )
        widths = [max(len(row[i]) for row in rows) for i in range(len(cls.COLUMNS))]
        lines += [
            "  "
            + "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
            for row in rows
        ]
        if queries := interval["queries"]:
            lines.append(
                f"  queries: {Show.number(queries['planned'])} requests planned, "
                f"{Show.number(queries['recorded'])} of them recorded; " + Show.timed(queries)
            )
            lines += [f"    {tag}: {Show.timed(timed)}" for tag, timed in queries["tags"].items()]
        if (profile := interval["profile"]) is not None:
            lines += [
                f"  profile: {name}: {Show.number(process['samples'])} samples, on CPU "
                f"{Show.number(process['on_cpu'])}, off CPU {Show.number(process['off_cpu'])}"
                + (f", {process['flamegraph']}" if process["flamegraph"] else "")
                for name, process in profile.items()
            ] or ["  profile: no samples"]
        pointers = interval["pointers"]
        lines.append(
            f"  look at: the largest CPU share, {pointers['cpu_share'] or '-'}; the most stall, "
            f"{pointers['stall'] or '-'}; the slowest query tags, "
            f"{', '.join(pointers['query_tags']) or '-'}"
        )
        return lines

    @staticmethod
    def disk(disk: Record | None) -> list[str]:
        if disk is None:
            return ["  not measured"]
        lines = [f"  {name} {Show.number(size)}" for name, size in disk["file_bytes"].items()]
        for name, tables in disk["tables"].items():
            lines.append(f"  {name} by table, in the database's file, without what its WAL holds:")
            lines += [f"    {table} {Show.number(size)}" for table, size in tables.items()]
        return lines


class Summary:
    """`summary.md`: the run, its validity and the server's numbers of each interval, in
    Markdown, for a job's summary or a comment."""

    @classmethod
    def render(cls, report: Record) -> str:
        validity = report["validity"]
        lines = ["# taipe-perf run", ""]
        lines += [f"- `{name}` sha256 `{b['sha256']}`" for name, b in report["binaries"].items()]
        lines += [
            "",
            (
                f"Run: {RunReport.ran(report)}. "
                f"Validity: **{'valid' if validity['valid'] else 'invalid'}**."
            ),
            "",
            "| Check | Status | Detail |",
            "|---|---|---|",
        ]
        lines += [
            f"| {c['name']} | {c['status'].replace('_', ' ')} | {cls.cell(c['detail'])} |"
            for c in validity["checks"]
        ]
        if validity["load"]:
            lines += [""] + [f"- Load: {cls.cell(Show.load(load))}" for load in validity["load"]]
        lines += [
            f"- Query load: {cls.cell(Show.query_load(load))}" for load in validity["query_load"]
        ]
        lines += [""] + [f"- Limits: {line}" for line in Show.limits(validity["limits"])]
        lines.append(f"- Written: {Show.written(report['written'])}")
        if report["profile"] is not None:
            lines.append(f"- Profile: {Show.profile(report['profile'])}")
        if report["intervals"]:
            lines += [
                "",
                (
                    "| Interval | Seconds | Server cores | Peak memory | Ingest | Index "
                    "| Device written | Write amp. | Look at |"
                ),
                "|---|---|---|---|---|---|---|---|---|",
            ]
            for interval in report["intervals"]:
                server = interval["server"]
                partial = " (partial)" if interval["partial"] else ""
                peak = "" if server["peak_within_interval"] else " (not reset)"
                lines.append(
                    f"| {Show.bound(interval['from'])} to {Show.bound(interval['to'])}{partial} "
                    f"| {Show.number(interval['seconds'])} | {Show.number(server['cores'])} "
                    f"| {Show.number(server['peak_memory_bytes'])}{peak} "
                    f"| {cls.rate(server['ingest'])} | {cls.rate(server['index'])} "
                    f"| {Show.number(server['device_bytes_written'])} "
                    f"| {Show.number(server['write_amplification'])} "
                    f"| CPU: {interval['pointers']['cpu_share'] or '-'}, "
                    f"stall: {interval['pointers']['stall'] or '-'} |"
                )
        if any(interval["queries"] for interval in report["intervals"]):
            lines += [
                "",
                (
                    "| Interval | Planned | Recorded | Answered | Latency p50 | Latency p99 "
                    "| Service p50 | Service p99 | Slowest tags |"
                ),
                "|---|---|---|---|---|---|---|---|---|",
            ]
            for interval in report["intervals"]:
                if not (queries := interval["queries"]):
                    continue
                latency = queries["latency"] or {}
                service = queries["service"] or {}
                lines.append(
                    f"| {Show.bound(interval['from'])} to {Show.bound(interval['to'])} "
                    f"| {Show.number(queries['planned'])} | {Show.number(queries['recorded'])} "
                    f"| {Show.number(queries['answered'])} "
                    f"| {Show.number(latency.get('p50'))} | {Show.number(latency.get('p99'))} "
                    f"| {Show.number(service.get('p50'))} | {Show.number(service.get('p99'))} "
                    f"| {', '.join(interval['pointers']['query_tags']) or '-'} |"
                )
        lines += ["", "Not controlled:", ""] + [f"- {item}" for item in report["not_controlled"]]
        return "\n".join(lines) + "\n"

    @staticmethod
    def rate(counted: Record | None) -> str:
        if counted is None:
            return "-"
        return (
            f"{Show.number(counted['entries_per_second'])}, "
            f"{Show.number(counted['line_bytes_per_second'])}"
        )

    @staticmethod
    def cell(text: str) -> str:
        return text.replace("|", "\\|")
