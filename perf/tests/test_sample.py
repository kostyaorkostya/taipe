import json
import sqlite3
from pathlib import Path

from support import MetricsPeer

from taipe_perf.cgroup import Cgroup
from taipe_perf.rundir import RunDirectory
from taipe_perf.sample import DataDirectory, Reading, Sampler
from taipe_perf.tasks import Progress

CPU_STAT = """usage_usec 635686
user_usec 412536
system_usec 223149
nice_usec 391838
nr_periods 40
nr_throttled 3
throttled_usec 1200
nr_bursts 0
burst_usec 0
"""
MEMORY_STAT = """anon 4096
file 1208320
kernel 135168
kernel_stack 0
pagetables 0
"""
MEMORY_EVENTS = "low 0\nhigh 0\nmax 2\noom 1\noom_kill 1\noom_group_kill 0\n"
PRESSURE = (
    "some avg10=0.00 avg60=0.00 avg300=0.00 total=1764\n"
    "full avg10=0.00 avg60=0.00 avg300=0.00 total=1031\n"
)
IO_STAT = (
    "254:0 rbytes=200704 wbytes=2812416 rios=2 wios=188 dbytes=0 dios=0\n"
    "8:16 rbytes=0 wbytes=512 rios=0 wios=1 dbytes=0 dios=0\n"
)


class FixedClock:
    def monotonic(self) -> float:
        return 0.0

    def wall(self) -> float:
        return 1.8e9

    def sleep(self, seconds: float) -> None:
        raise AssertionError("a sampler does not wait")


def test_a_flat_keyed_file_is_read_as_numbers() -> None:
    assert Reading.keyed(MEMORY_EVENTS) == {
        "low": 0,
        "high": 0,
        "max": 2,
        "oom": 1,
        "oom_kill": 1,
        "oom_group_kill": 0,
    }


def test_a_pressure_file_is_read_as_its_stall_totals() -> None:
    assert Reading.pressure(PRESSURE) == {"some": 1764, "full": 1031}
    assert Reading.pressure("some avg10=1.00 avg60=0.50 avg300=0.10 total=9\n") == {"some": 9}


def test_io_stat_is_read_by_device() -> None:
    assert Reading.io(IO_STAT) == {
        "254:0": {
            "rbytes": 200704,
            "wbytes": 2812416,
            "rios": 2,
            "wios": 188,
            "dbytes": 0,
            "dios": 0,
        },
        "8:16": {"rbytes": 0, "wbytes": 512, "rios": 0, "wios": 1, "dbytes": 0, "dios": 0},
    }
    assert Reading.io("") == {}


def cgroup(path: Path, *files: str) -> Path:
    path.mkdir(parents=True)
    texts = {
        "cpu.stat": CPU_STAT,
        "memory.stat": MEMORY_STAT,
        "memory.events": MEMORY_EVENTS,
        "memory.current": "1400000\n",
        "memory.peak": "2400000\n",
        "io.stat": IO_STAT,
        "cpu.pressure": PRESSURE,
        "memory.pressure": PRESSURE,
        "io.pressure": PRESSURE,
    }
    for name in files or texts:
        (path / name).write_text(texts[name])
    return path


SERVER_FILES = (
    "cpu.stat",
    "memory.stat",
    "memory.events",
    "memory.current",
    "memory.peak",
    "cpu.pressure",
    "memory.pressure",
    "io.pressure",
)


def test_a_process_is_read_as_its_cpu_its_own_memory_its_events_and_stalls(
    tmp_path: Path,
) -> None:
    assert Reading.process(cgroup(tmp_path / "indexer")) == {
        "cpu": Reading.keyed(CPU_STAT),
        "memory": {"anon": 4096, "kernel": 135168},
        "memory_events": Reading.keyed(MEMORY_EVENTS),
        "pressure": {name: {"some": 1764, "full": 1031} for name in ("cpu", "memory", "io")},
    }


def test_the_server_is_read_with_its_cache_peak_and_devices(tmp_path: Path) -> None:
    delegated = cgroup(tmp_path / "server", "io.stat")
    reading = Reading.server(cgroup(delegated / "server", *SERVER_FILES), delegated, 2400000)
    assert reading["cpu"]["nr_throttled"] == 3
    assert reading["cpu"]["throttled_usec"] == 1200
    assert reading["memory"] == {
        "anon": 4096,
        "kernel": 135168,
        "file": 1208320,
        "current": 1400000,
        "peak": 2400000,
    }
    assert reading["io"]["254:0"]["wbytes"] == 2812416
    assert set(reading["pressure"]) == {"cpu", "memory", "io"}


def test_a_file_the_kernel_does_not_provide_is_left_out(tmp_path: Path) -> None:
    assert Reading.process(cgroup(tmp_path / "old", "cpu.stat")) == {
        "cpu": Reading.keyed(CPU_STAT),
        "pressure": {},
    }
    assert Reading.server(tmp_path / "gone", tmp_path, None) == {"pressure": {}}


def database(path: Path, wal: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path)
    if wal:
        connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("CREATE TABLE entries (body)")
    connection.executemany("INSERT INTO entries VALUES (?)", [("x" * 3000,)] * 10)
    connection.commit()
    connection.close()


def test_the_data_directory_is_measured_by_tree_and_file(tmp_path: Path) -> None:
    data = tmp_path / "data"
    database(data / "logs" / "t1" / "log.db", wal=False)
    (data / "logs" / "t1" / "log.db-wal").write_bytes(b"w" * 100)
    (data / "logs" / "t1" / "log.db-shm").write_bytes(b"s" * 50)
    database(data / "control" / "registry" / "control.db", wal=False)
    (data / "tmp" / "indexer").mkdir(parents=True)
    (data / "tmp" / "indexer" / "spill").write_bytes(b"x")
    sizes = DataDirectory(data).sizes()
    assert sizes == {
        "logs": {
            "t1/log.db": (data / "logs" / "t1" / "log.db").stat().st_size,
            "t1/log.db-shm": 50,
            "t1/log.db-wal": 100,
        },
        "indexes": {},
        "control": {
            "registry/control.db": (data / "control" / "registry" / "control.db").stat().st_size
        },
    }
    tables = DataDirectory(data).tables()
    assert set(tables["logs"]) == {"t1/log.db"}
    assert set(tables["logs"]["t1/log.db"]) == {"sqlite_schema", "entries"}
    assert tables["logs"]["t1/log.db"]["entries"] >= 10 * 3000
    assert tables["indexes"] == {}


def test_a_database_is_measured_without_a_write(tmp_path: Path) -> None:
    data = tmp_path / "data"
    database(data / "indexes" / "t1" / "index.db", wal=True)
    before = {path: path.read_bytes() for path in (data / "indexes" / "t1").iterdir()}
    DataDirectory(data).tables()
    assert {path: path.read_bytes() for path in (data / "indexes" / "t1").iterdir()} == before


def test_a_sample_reads_each_cgroup_the_data_and_every_metric(
    tmp_path: Path, metrics_peer: MetricsPeer
) -> None:
    root = tmp_path / "cgroup"
    cgroup(root / "server", "io.stat")
    cgroup(root / "server" / "server", *SERVER_FILES)
    cgroup(root / "server" / "server" / "indexer")
    cgroup(root / "server" / "server" / "ingest-worker")
    cgroup(root / "server" / "supervisor")
    cgroup(root / "collector")
    cgroup(root / "driver")
    (root / "server" / "server" / "memory.peak").chmod(0o444)
    data = tmp_path / "data"
    database(data / "logs" / "t1" / "log.db", wal=False)
    run_dir = RunDirectory.make(tmp_path / "run")
    metrics_peer.answer(
        MetricsPeer.ok(
            b'taipe_ingest_entries_total{process="ingest-worker"} 40\n'
            b'taipe_ingest_line_bytes_total{process="ingest-worker"} 4000\n'
            b'taipe_index_entries_total{process="indexer"} 12\n'
        )
    )
    sampler = Sampler(Cgroup(root), data, metrics_peer.path, run_dir, FixedClock())
    assert sampler.take(3, 2.5, ["backfill"]) == Progress(40, 4000, 12)
    assert not sampler.reset_peak()
    metrics_peer.close()
    assert sampler.take(4, 3.5, []) is None
    sampler.after_stop(5, 4.0)
    sampler.close()
    samples = [json.loads(line) for line in run_dir.file("samples.jsonl").read_text().splitlines()]
    assert [(s["tick"], s["time"], s.get("tasks")) for s in samples] == [
        (3, 2.5, ["backfill"]),
        (4, 3.5, []),
        (5, 4.0, None),
    ]
    first = samples[0]
    assert first["wall"] == 1.8e9
    assert set(first["processes"]) == {"starter", "indexer", "ingest-worker"}
    assert first["processes"]["indexer"]["memory"] == {"anon": 4096, "kernel": 135168}
    assert first["server"]["memory"]["peak"] == 2400000
    assert first["server"]["memory"]["file"] == 1208320
    assert set(first["clients"]) == {"collector", "driver"}
    assert first["clients"]["collector"]["cpu"]["usage_usec"] == 635686
    assert set(first["data"]["logs"]) == {"t1/log.db"}
    assert samples[2]["after_stop"] is True
    assert samples[2]["tables"]["logs"]["t1/log.db"]["entries"] > 0
    scrapes = [json.loads(line) for line in run_dir.file("metrics.jsonl").read_text().splitlines()]
    assert scrapes[0]["tasks"] == ["backfill"]
    assert scrapes[0]["metrics"]["taipe_index_entries_total"] == [[{"process": "indexer"}, 12]]
    assert scrapes[1]["tick"] == 4
    assert "error" in scrapes[1]
    assert "metrics" not in scrapes[1]


def test_the_servers_peak_memory_is_reset_through_the_descriptor_it_is_read_by(
    tmp_path: Path,
) -> None:
    root = tmp_path / "cgroup"
    cgroup(root / "server" / "server", "memory.peak")
    run_dir = RunDirectory.make(tmp_path / "run")
    sampler = Sampler(
        Cgroup(root), tmp_path / "data", tmp_path / "none.sock", run_dir, FixedClock()
    )
    assert sampler.reset_peak() is False
    assert sampler.peak_memory() == 2400000
    assert sampler.reset_peak() is True
    assert (root / "server" / "server" / "memory.peak").read_text().startswith("reset")
    sampler.close()


class SteppingClock(FixedClock):
    def __init__(self) -> None:
        self.now = 100.0

    def monotonic(self) -> float:
        self.now += 0.5
        return self.now


def test_a_recorded_servers_sample_records_the_pids_of_each_of_its_cgroups(
    tmp_path: Path,
) -> None:
    root = tmp_path / "cgroup"
    cgroup(root / "server" / "server", *SERVER_FILES)
    (cgroup(root / "server" / "server" / "indexer") / "cgroup.procs").write_text("300\n301\n")
    (cgroup(root / "server" / "server" / "metrics") / "cgroup.procs").write_text("")
    (cgroup(root / "server" / "supervisor") / "cgroup.procs").write_text("200\n")
    run_dir = RunDirectory.make(tmp_path / "run")
    clock = SteppingClock()
    sampler = Sampler(Cgroup(root), tmp_path / "data", tmp_path / "none.sock", run_dir, clock, True)
    sampler.take(0, 0.0, [])
    (root / "server" / "server" / "indexer" / "cgroup.procs").write_text("301\n")
    sampler.take(1, 1.0, [])
    sampler.close()
    pids = [json.loads(line) for line in run_dir.file("pids.jsonl").read_text().splitlines()]
    assert pids == [
        {
            "tick": 0,
            "monotonic": 100.5,
            "processes": {"starter": [200], "indexer": [300, 301], "metrics": []},
        },
        {
            "tick": 1,
            "monotonic": 101.0,
            "processes": {"starter": [200], "indexer": [301], "metrics": []},
        },
    ]
    unrecorded = RunDirectory.make(tmp_path / "unrecorded")
    sampler = Sampler(Cgroup(root), tmp_path / "data", tmp_path / "none.sock", unrecorded, clock)
    sampler.take(0, 0.0, [])
    sampler.close()
    assert not unrecorded.file("pids.jsonl").exists()
