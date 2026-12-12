from pathlib import Path

import pytest

from taipe_perf.exit import UsageError
from taipe_perf.scenario import Scenario
from taipe_perf.tasks import After, AtRun, Completion, Elapsed, Ingested, Kind, Task


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "scenario.toml"
    path.write_text(text)
    return path


def test_a_scenario_reads_its_parts_and_takes_paths_from_its_directory(tmp_path: Path) -> None:
    path = write(
        tmp_path,
        """
[server]
resources.memory = "1GiB"
resources.cpus = 2
resources.indexer.memory = "256MiB"
resources.indexer.cpu_weight = 50
config."query.worker.lanes" = 3
config."ingest.front" = { max_in_flight = 8 }

[corpus]
path = "corpora/small"

[run]
data = "../disk"
""",
    )
    scenario = Scenario.load(path)
    assert scenario.path == path
    assert scenario.corpus == tmp_path / "corpora" / "small"
    assert scenario.data == tmp_path.parent / "disk"
    assert scenario.settings == {
        ("query", "worker", "lanes"): 3,
        ("ingest", "front", "max_in_flight"): 8,
        ("resources", "memory"): 1 << 30,
        ("resources", "cpus"): 2,
        ("resources", "indexer", "memory"): 256 << 20,
        ("resources", "indexer", "cpu_weight"): 50,
    }
    assert scenario.table["server"]["resources"]["memory"] == "1GiB"
    assert len(scenario.sha256) == 64


def test_a_scenario_without_server_settings_has_none(tmp_path: Path) -> None:
    scenario = Scenario.load(write(tmp_path, '[corpus]\npath = "/corpus"\n[run]\ndata = "/d"\n'))
    assert scenario.settings == {}
    assert scenario.data == Path("/d")
    assert scenario.corpus == Path("/corpus")


def test_a_scenario_that_names_no_place_for_the_data_is_refused(tmp_path: Path) -> None:
    with pytest.raises(UsageError, match=r"run\.data is required"):
        Scenario.load(write(tmp_path, '[corpus]\npath = "/corpus"\n'))


@pytest.mark.parametrize(
    ("text", "error"),
    [
        ('[corpus]\npath = "c"\n[tasks]\n', "unknown key tasks"),
        ('[corpus]\npath = "c"\nqueries = "q"\n', "unknown key corpus.queries"),
        ('[corpus]\npath = "c"\n[server]\nconfi = {}\n', "unknown key server.confi"),
        ('[corpus]\npath = "c"\n[run]\ndata = "/d"\nstop = "index"\n', "unknown key run.stop"),
        ("[corpus]\n", "corpus.path is required"),
        ("[corpus]\npath = 1\n", "corpus.path is a non-empty string"),
        ('corpus = "c"\n', "corpus is a table"),
        ('[corpus]\npath = "c"\n[run]\ndata = ""\n', "run.data is a non-empty string"),
        (
            '[corpus]\npath = "c"\n[server]\nconfig."listen.admin" = "/a"\n',
            "listen.admin is the perf harness's to set",
        ),
        (
            '[corpus]\npath = "c"\n[server]\nconfig.listen = { query = "[::]:1" }\n',
            "listen.query is the perf harness's to set",
        ),
        (
            '[corpus]\npath = "c"\n[server]\nconfig."starter.cgroups" = "off"\n',
            "starter.cgroups is the perf harness's to set",
        ),
        (
            '[corpus]\npath = "c"\n[server.config.starter]\n',
            "starter is the perf harness's to set",
        ),
        (
            '[corpus]\npath = "c"\n[server]\nconfig.data = "/d"\n',
            "data is the perf harness's to set",
        ),
        (
            '[corpus]\npath = "c"\n[server]\nconfig."log.format" = "auto"\n',
            "log.format is the perf harness's to set",
        ),
        (
            '[corpus]\npath="c"\n[server]\nconfig.indexer={poll="1s"}\nconfig."indexer.poll"="2s"\n',
            "indexer.poll is set twice",
        ),
        (
            '[corpus]\npath = "c"\n[server]\nconfig.chaos = "on"\nconfig."chaos.mode" = "on"\n',
            "chaos is set twice",
        ),
        (
            '[corpus]\npath = "c"\n[server]\nresources.cpus = 2\nconfig."resources.cpus" = 3\n',
            "resources.cpus is set twice",
        ),
        (
            '[corpus]\npath = "c"\n[server]\nconfig."chaos.seed" = 1979-05-27\n',
            "server: .* has no form in TOML",
        ),
        (
            '[corpus]\npath = "c"\n[server]\nresources.memory = "1 parsec"\n',
            "server.resources.memory is a size above zero",
        ),
        (
            '[corpus]\npath = "c"\n[server]\nresources.indexer.memory = 0\n',
            "server.resources.indexer.memory is a size above zero",
        ),
    ],
)
def test_a_scenario_that_is_wrong_is_refused_saying_why(
    tmp_path: Path, text: str, error: str
) -> None:
    path = write(tmp_path, text)
    with pytest.raises(UsageError, match=error) as refused:
        Scenario.load(path)
    assert str(refused.value).startswith(f"{path}: ")


def test_a_scenario_that_is_not_toml_or_missing_is_refused(tmp_path: Path) -> None:
    with pytest.raises(UsageError, match="is not TOML"):
        Scenario.load(write(tmp_path, "[corpus\n"))
    with pytest.raises(UsageError, match="cannot read the scenario"):
        Scenario.load(tmp_path / "missing.toml")


@pytest.mark.parametrize(
    ("value", "bytes_"),
    [
        (4096, 4096),
        ("4096", 4096),
        ("4096B", 4096),
        ("1KiB", 1024),
        ("1.5GiB", 3 << 29),
        ("2 TiB", 2 << 40),
        ("200MB", 200_000_000),
        ("1kB", 1000),
        ("3GB", 3_000_000_000),
        ("1TB", 10**12),
        ("1MiB", 1 << 20),
    ],
)
def test_a_size_is_read_in_bytes(value: object, bytes_: int) -> None:
    assert Scenario.size(value, "k") == bytes_


@pytest.mark.parametrize("value", [0, -1, True, 1.5, "", "0MB", "1 GiBs", "MB", "0.1B", "1e3"])
def test_a_size_that_names_no_bytes_is_refused(value: object) -> None:
    with pytest.raises(UsageError, match="k is a size above zero"):
        Scenario.size(value, "k")


def test_a_scenario_reads_its_tasks_and_when_the_run_stops(tmp_path: Path) -> None:
    text = """
[corpus]
path = "c"

[[task]]
name = "backfill"
kind = "collector"
start = { elapsed = "30s" }

[run]
data = "/d"
stop_after = "index"
no_progress = "90s"
"""
    scenario = Scenario.load(write(tmp_path, text))
    assert scenario.tasks == (Task("backfill", Kind.COLLECTOR, Elapsed(30.0)),)
    assert scenario.stop_after == "index"
    assert scenario.no_progress == 90.0
    assert Scenario.load(write(tmp_path, text.replace('"index"', '"backfill"'))).stop_after == (
        "backfill"
    )


def test_a_scenario_without_tasks_runs_none_and_stops_once_they_end(tmp_path: Path) -> None:
    scenario = Scenario.load(write(tmp_path, '[corpus]\npath = "c"\n[run]\ndata = "/d"\n'))
    assert scenario.tasks == ()
    assert scenario.stop_after is None
    assert scenario.no_progress == Scenario.NO_PROGRESS


@pytest.mark.parametrize(
    ("start", "trigger"),
    [
        ("run", AtRun()),
        ({"after": "ingest"}, After(Completion.INGEST)),
        ({"after": "index"}, After(Completion.INDEX)),
        ({"ingested": "100MB"}, Ingested(100_000_000)),
        ({"elapsed": "1.5m"}, Elapsed(90.0)),
    ],
)
def test_a_tasks_start_is_read_as_its_trigger(start: object, trigger: object) -> None:
    assert Scenario.trigger(start, "t") == trigger


TASKED = '[corpus]\npath = "c"\n[run]\ndata = "/d"\n'
COLLECTS = '[[task]]\nname = "a"\nkind = "collector"\n'


@pytest.mark.parametrize(
    ("tasks", "error"),
    [
        ("[task]\n", "task is an array of tables"),
        (COLLECTS + 'start = "run"\nwhen = 1\n', "unknown key task.when"),
        ('[[task]]\nkind = "collector"\nstart = "run"\n', "task.name is a non-empty string"),
        ('[[task]]\nname = "a"\nkind = "queries"\nstart = "run"\n', "kind is one of collector"),
        (COLLECTS + 'start = "now"\n', 'start is "run"'),
        (COLLECTS + 'start = { after = "search" }\n', 'start is "run"'),
        (COLLECTS + 'start = { elapsed = "1s", after = "index" }\n', 'start is "run"'),
        (COLLECTS + 'start = { elapsed = "soon" }\n', "start.elapsed is a duration above zero"),
        (COLLECTS + 'start = { ingested = "lots" }\n', "start.ingested is a size above zero"),
        (COLLECTS + 'start = { after = "ingest" }\n', "starts at the run's start or after a set"),
        (COLLECTS + 'start = { ingested = "1MB" }\n', "starts at the run's start or after a set"),
        (
            COLLECTS + 'start = "run"\n[[task]]\nname = "b"\nkind = "collector"\nstart = "run"\n',
            "one collector task at most",
        ),
        (COLLECTS + 'start = "run"\n' + COLLECTS + 'start = "run"\n', "a task's name is its own"),
        ('[[task]]\nname = "index"\nkind = "collector"\nstart = "run"\n', "not ingest or index"),
    ],
)
def test_a_task_that_is_wrong_is_refused_saying_why(tmp_path: Path, tasks: str, error: str) -> None:
    with pytest.raises(UsageError, match=error):
        Scenario.load(write(tmp_path, TASKED + tasks))


@pytest.mark.parametrize(
    ("run", "error"),
    [
        ('stop_after = "search"', "run.stop_after is ingest, index or a task's name"),
        ('stop_after = "index"', "needs a collector task"),
        ("stop_after = 1", "run.stop_after is a non-empty string"),
        ('no_progress = "0s"', "run.no_progress is a duration above zero"),
        ("no_progress = 30", "run.no_progress is a duration above zero"),
    ],
)
def test_when_a_run_stops_is_refused_when_wrong(tmp_path: Path, run: str, error: str) -> None:
    with pytest.raises(UsageError, match=error):
        Scenario.load(write(tmp_path, TASKED + run + "\n"))


@pytest.mark.parametrize(
    ("value", "seconds"), [("250ms", 0.25), ("30s", 30.0), ("2m", 120.0), ("1h", 3600.0)]
)
def test_a_duration_is_read_in_seconds(value: str, seconds: float) -> None:
    assert Scenario.duration(value, "d") == seconds
