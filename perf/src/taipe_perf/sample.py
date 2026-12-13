import contextlib
import os
import sqlite3
import urllib.parse
from pathlib import Path
from typing import Any

from taipe_perf.cgroup import Cgroup
from taipe_perf.clock import Clock
from taipe_perf.metrics import Scrape, ScrapeError
from taipe_perf.rundir import RunDirectory
from taipe_perf.tasks import Progress


class Reading:
    """What the cgroup files of a cgroup v2 say, as numbers. A file the kernel does not provide,
    or a cgroup gone, is left out."""

    PRESSURES = ("cpu", "memory", "io")
    PROCESS_MEMORY = ("anon", "kernel")
    SERVER_MEMORY = ("anon", "kernel", "file")

    @staticmethod
    def keyed(text: str) -> dict[str, int]:
        """Returns a flat keyed file, such as `cpu.stat` or `memory.events`: a key and a number
        a line."""
        return {key: int(value) for key, value in (line.split() for line in text.splitlines())}

    @staticmethod
    def pressure(text: str) -> dict[str, int]:
        """Returns the total stall time, in microseconds, of each line of a pressure file, such
        as `some avg10=0.00 avg60=0.00 avg300=0.00 total=123`."""
        totals = {}
        for line in text.splitlines():
            kind, *fields = line.split()
            totals[kind] = int(dict(field.split("=") for field in fields)["total"])
        return totals

    @staticmethod
    def io(text: str) -> dict[str, dict[str, int]]:
        """Returns `io.stat` by device: `8:0 rbytes=1 wbytes=2 ...` a line."""
        devices = {}
        for line in text.splitlines():
            device, *fields = line.split()
            devices[device] = {
                key: int(value) for key, value in (field.split("=") for field in fields)
            }
        return devices

    @staticmethod
    def read(cgroup: Path, name: str) -> str | None:
        try:
            return (cgroup / name).read_text()
        except FileNotFoundError:
            return None

    @classmethod
    def process(cls, cgroup: Path) -> dict[str, Any]:
        """Returns a process's CPU time, anonymous and kernel memory, memory events and pressure
        stall totals."""
        reading: dict[str, Any] = {}
        if (cpu := cls.read(cgroup, "cpu.stat")) is not None:
            reading["cpu"] = cls.keyed(cpu)
        if (memory := cls.read(cgroup, "memory.stat")) is not None:
            stat = cls.keyed(memory)
            reading["memory"] = {key: stat[key] for key in cls.PROCESS_MEMORY if key in stat}
        if (events := cls.read(cgroup, "memory.events")) is not None:
            reading["memory_events"] = cls.keyed(events)
        reading["pressure"] = cls.pressures(cgroup)
        return reading

    @classmethod
    def server(cls, cgroup: Path, delegated: Path, peak: int | None) -> dict[str, Any]:
        """Returns the server's CPU time and throttling, memory (with `peak`, as read), file
        cache, memory events and pressure stall totals from `cgroup`, and the bytes read and
        written per device from `delegated`, the cgroup above it, since the starter enables no
        io controller below its own."""
        reading = cls.process(cgroup)
        if (memory := cls.read(cgroup, "memory.stat")) is not None:
            stat = cls.keyed(memory)
            reading["memory"] = {key: stat[key] for key in cls.SERVER_MEMORY if key in stat}
        if (current := cls.read(cgroup, "memory.current")) is not None:
            reading.setdefault("memory", {})["current"] = int(current)
        if peak is not None:
            reading.setdefault("memory", {})["peak"] = peak
        if (io := cls.read(delegated, "io.stat")) is not None:
            reading["io"] = cls.io(io)
        return reading

    @staticmethod
    def pids(cgroup: Path) -> list[int]:
        """Returns the pids of the processes `cgroup` holds, none for a cgroup gone."""
        return [int(pid) for pid in (Reading.read(cgroup, "cgroup.procs") or "").split()]

    @classmethod
    def pressures(cls, cgroup: Path) -> dict[str, dict[str, int]]:
        return {
            name: cls.pressure(text)
            for name in cls.PRESSURES
            if (text := cls.read(cgroup, f"{name}.pressure")) is not None
        }


class DataDirectory:
    """The server's data directory, measured by tree: the size of each file, the databases and
    their WAL and shared-memory files."""

    TREES = ("logs", "indexes", "control")
    NOT_DATABASES = ("-wal", "-shm", "-journal")

    def __init__(self, path: Path) -> None:
        self.path = path

    def sizes(self) -> dict[str, dict[str, int]]:
        """Returns each file's size, by tree and path in the tree. A file removed as it is
        listed is left out."""
        sizes: dict[str, dict[str, int]] = {}
        for tree in self.TREES:
            files = sizes[tree] = {}
            for directory, _, names in os.walk(self.path / tree):
                for name in sorted(names):
                    path = Path(directory, name)
                    with contextlib.suppress(FileNotFoundError):
                        files[str(path.relative_to(self.path / tree))] = path.lstat().st_size
        return sizes

    def tables(self) -> dict[str, dict[str, dict[str, int]]]:
        """Returns the bytes each table and index takes in each database, by tree and path in the
        tree, from SQLite's `dbstat`, as the database's file holds them: what its WAL holds is in
        the WAL's size. Read once the server has stopped: a database is opened as immutable, so
        that reading it writes nothing, not even its shared-memory file."""
        tables: dict[str, dict[str, dict[str, int]]] = {}
        for tree, files in self.sizes().items():
            tables[tree] = {}
            for name in files:
                if name.endswith(self.NOT_DATABASES):
                    continue
                uri = "file:" + urllib.parse.quote(str(self.path / tree / name)) + "?immutable=1"
                with contextlib.closing(sqlite3.connect(uri, uri=True)) as database:
                    rows = database.execute("SELECT name, SUM(pgsize) FROM dbstat GROUP BY name")
                    tables[tree][name] = dict(rows.fetchall())
        return tables


class Sampler:
    """Samples a run: the cgroup of each of the server's processes, of the server as a whole, of
    the collector and of the driver; the size of the data directory's files; and every metric
    on the metrics socket. Each sample and scrape is a line of `samples.jsonl` and
    `metrics.jsonl`, tagged with its tick and the tasks active then.

    The server's cgroup is the one the starter puts the server's limits on, beneath the cgroup
    delegated to it, which gives only the bytes read and written; the starter's own is sampled as
    the process `starter`. The peak memory of the server is read through one descriptor of its
    `memory.peak`, which a write resets for that descriptor alone, so that a marker can reset it.

    For a recorded server it also records, in `pids.jsonl`, the pids each of the server's
    cgroups holds, with the monotonic time of the sample, so that a sample of the recording can
    be told to a process and an interval.
    """

    SERVER = Path("server", "server")
    STARTER = Path("server", "supervisor")

    def __init__(
        self,
        cgroup: Cgroup,
        data: Path,
        metrics: Path,
        run_dir: RunDirectory,
        clock: Clock,
        pids: bool = False,
    ) -> None:
        self.cgroup = cgroup
        self.data = DataDirectory(data)
        self.socket = metrics
        self.clock = clock
        self.samples = run_dir.series(RunDirectory.SAMPLES)
        self.metrics = run_dir.series(RunDirectory.METRICS)
        self.pids = run_dir.series(RunDirectory.PIDS) if pids else None
        self.peak: int | None = None
        self.resettable = False

    def take(self, tick: int, now: float, tasks: list[str]) -> Progress | None:
        """Samples the run and scrapes its metrics, and returns the counters of ingest and
        indexing the scrape read, or `None` when it read none."""
        server = self.cgroup.path / self.SERVER
        cgroups = {"starter": self.cgroup.path / self.STARTER}
        with contextlib.suppress(FileNotFoundError):
            for child in sorted(server.iterdir()):
                if child.is_dir():
                    cgroups[child.name] = child
        if self.pids:
            self.pids.append(
                {
                    "tick": tick,
                    "monotonic": self.clock.monotonic(),
                    "processes": {name: Reading.pids(path) for name, path in cgroups.items()},
                }
            )
        processes = {name: Reading.process(path) for name, path in cgroups.items()}
        record = {"tick": tick, "time": now, "wall": self.clock.wall(), "tasks": tasks}
        self.samples.append(
            record
            | {
                "server": Reading.server(
                    server, self.cgroup.child(Cgroup.SERVER), self.peak_memory()
                ),
                "processes": processes,
                "clients": {
                    name: Reading.process(self.cgroup.child(name))
                    for name in (Cgroup.COLLECTOR, Cgroup.DRIVER)
                },
                "data": self.data.sizes(),
            }
        )
        try:
            metrics = Scrape.parse(Scrape.fetch(self.socket))
        except (OSError, ScrapeError) as error:
            self.metrics.append(record | {"error": str(error)})
            return None
        self.metrics.append(record | {"metrics": metrics})
        return Progress.of(metrics)

    def peak_memory(self) -> int | None:
        if self.peak is None:
            path = self.cgroup.path / self.SERVER / "memory.peak"
            try:
                self.peak = os.open(path, os.O_RDWR | os.O_CLOEXEC)
                self.resettable = True
            except PermissionError:
                self.peak = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
            except FileNotFoundError:
                return None
        return int(os.pread(self.peak, 64, 0))

    def reset_peak(self) -> bool:
        """Resets the server's peak memory, as this sampler reads it, and returns whether the
        kernel could."""
        if self.peak is None or not self.resettable:
            return False
        try:
            os.pwrite(self.peak, b"reset\n", 0)
        except OSError:
            return False
        return True

    def after_stop(self, tick: int, now: float) -> None:
        """Records the data directory's sizes once more and each database's tables, once the
        server has stopped."""
        self.samples.append(
            {
                "tick": tick,
                "time": now,
                "wall": self.clock.wall(),
                "after_stop": True,
                "data": self.data.sizes(),
                "tables": self.data.tables(),
            }
        )

    def close(self) -> None:
        self.samples.close()
        self.metrics.close()
        if self.pids:
            self.pids.close()
        if self.peak is not None:
            os.close(self.peak)
