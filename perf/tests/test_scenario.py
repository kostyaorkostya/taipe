from pathlib import Path

import pytest

from taipe_perf.exit import UsageError
from taipe_perf.plan import Arrival, Mode, QueryLoad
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
        ('[corpus]\npath = "c"\nquery = "q"\n', "unknown key corpus.query"),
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


def test_a_scenario_takes_its_redaction_rules_from_the_file_it_names(tmp_path: Path) -> None:
    (tmp_path / "rules.toml").write_text(
        '[[rules]]\nid = "a"\nregex = "aaa[0-9]{5}"\n[[rules]]\nid = "b"\nregex = "bbb.{5}"\n'
    )
    path = write(
        tmp_path, '[server]\nrules = "rules.toml"\n[corpus]\npath = "c"\n[run]\ndata = "/d"\n'
    )
    assert Scenario.load(path).settings == {
        ("ingest", "worker", "rules"): [
            {"id": "a", "regex": "aaa[0-9]{5}"},
            {"id": "b", "regex": "bbb.{5}"},
        ]
    }


@pytest.mark.parametrize(
    ("rules", "error"),
    [
        (None, "cannot read server.rules .*missing.toml"),
        ("[[rules]\n", "server.rules .* is not TOML"),
        ("rules = 1\n", "holds an array of tables rules and nothing else"),
        ("rules = [1]\n", "holds an array of tables rules and nothing else"),
        ('other = 1\n[[rules]]\nid = "a"\n', "holds an array of tables rules and nothing else"),
        ("", "holds an array of tables rules and nothing else"),
    ],
)
def test_a_scenario_whose_rules_file_holds_no_rules_is_refused(
    tmp_path: Path, rules: str | None, error: str
) -> None:
    name = "missing.toml"
    if rules is not None:
        name = "rules.toml"
        (tmp_path / name).write_text(rules)
    path = write(tmp_path, f'[server]\nrules = "{name}"\n[corpus]\npath = "c"\n')
    with pytest.raises(UsageError, match=error):
        Scenario.load(path)


def test_a_scenario_that_sets_rules_both_ways_is_refused(tmp_path: Path) -> None:
    (tmp_path / "rules.toml").write_text("rules = []\n")
    path = write(
        tmp_path,
        '[server]\nrules = "rules.toml"\nconfig."ingest.worker.rules" = []\n[corpus]\npath = "c"\n',
    )
    with pytest.raises(UsageError, match=r"ingest\.worker\.rules is set twice"):
        Scenario.load(path)


def test_the_scenarios_take_the_starter_rules() -> None:
    starter = Path(__file__).parents[2] / "crates" / "taipe-redact" / "rules.toml"
    for path in sorted((Path(__file__).parents[1] / "scenarios").glob("*.toml")):
        rules = Scenario.load(path).settings[("ingest", "worker", "rules")]
        assert rules == Scenario.rules(starter), path
        assert len(rules) > 1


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
        (
            '[[task]]\nname = "a"\nkind = "load"\nstart = "run"\n',
            "kind is one of collector, queries",
        ),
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


QUERIES = """
[[task]]
name = "search"
kind = "queries"
start = { after = "index" }
duration = "2m"
warmup = "10s"
arrival = "poisson"
rate = 20
connection = "pooled"
pool = 4
mix = { "hits:0" = 1, "hits:1-40" = 6.5, near-miss = 1 }
seed = 7
"""


def test_a_queries_task_reads_its_load_and_the_corpus_its_query_set(tmp_path: Path) -> None:
    text = (
        '[corpus]\npath = "c"\nqueries = "c/queries.jsonl"\n[run]\ndata = "/d"\n'
        'stop_after = "search"\n[[task]]\nname = "backfill"\nkind = "collector"\nstart = "run"\n'
        + QUERIES
    )
    scenario = Scenario.load(write(tmp_path, text))
    assert scenario.queries == tmp_path / "c" / "queries.jsonl"
    assert scenario.stop_after == "search"
    assert scenario.tasks[1] == Task(
        "search",
        Kind.QUERIES,
        After(Completion.INDEX),
        QueryLoad(
            duration=120.0,
            warmup=10.0,
            arrival=Arrival.POISSON,
            rate=20.0,
            connection=Mode.POOLED,
            pool=4,
            mix=(("hits:0", 1.0), ("hits:1-40", 6.5), ("near-miss", 1.0)),
            seed=7,
        ),
    )


def test_a_queries_task_connects_fresh_with_no_warmup_unless_told(tmp_path: Path) -> None:
    task = (
        '[[task]]\nname = "q"\nkind = "queries"\nstart = "run"\nduration = "1m"\n'
        'arrival = "constant"\nrate = 1.5\nmix = { absent = 1 }\nseed = 0\n'
    )
    scenario = Scenario.load(
        write(tmp_path, TASKED.replace("\n[run]", '\nqueries = "q"\n[run]') + task)
    )
    load = scenario.tasks[0].load
    assert load is not None
    assert (load.connection, load.pool, load.warmup, load.rate) == (Mode.FRESH, 1, 0.0, 1.5)


def queries_task(**keys: str) -> str:
    table = {
        "name": '"q"',
        "kind": '"queries"',
        "start": '"run"',
        "duration": '"1m"',
        "arrival": '"constant"',
        "rate": "10",
        "mix": "{ absent = 1 }",
        "seed": "1",
    }
    table |= keys
    return "[[task]]\n" + "".join(f"{k} = {v}\n" for k, v in table.items() if v)


@pytest.mark.parametrize(
    ("tasks", "error"),
    [
        (queries_task(duration=""), "duration is required for a queries task"),
        (queries_task(mix=""), "mix is required for a queries task"),
        (queries_task(seed=""), "seed is required for a queries task"),
        (queries_task(duration='"0s"'), "duration is a duration above zero"),
        (queries_task(warmup='"1m"'), "warmup is shorter than duration"),
        (queries_task(arrival='"bursty"'), "arrival is constant or poisson"),
        (queries_task(connection='"shared"'), "connection is fresh or pooled"),
        (queries_task(rate="0"), "rate is a number above zero"),
        (queries_task(rate='"fast"'), "rate is a number above zero"),
        (queries_task(pool="2"), 'pool is for connection = "pooled"'),
        (queries_task(connection='"pooled"', pool="0"), "pool is a whole number above zero"),
        (queries_task(mix="{}"), "mix is a table of weights by tag"),
        (queries_task(mix="{ absent = 0 }"), r"mix\.absent is a number above zero"),
        (queries_task(seed="-1"), "seed is a whole number, zero or above"),
        (queries_task(seed="true"), "seed is a whole number, zero or above"),
        (queries_task() + queries_task(name='"r"'), "one queries task at most"),
        (queries_task(start='{ after = "index" }'), "needs a collector task"),
        (queries_task(start='{ ingested = "1MB" }'), "needs a collector task"),
        (COLLECTS + 'start = "run"\nrate = 1\n', "unknown key task 'a': rate"),
    ],
)
def test_a_queries_task_that_is_wrong_is_refused_saying_why(
    tmp_path: Path, tasks: str, error: str
) -> None:
    corpus = TASKED.replace("\n[run]", '\nqueries = "q"\n[run]')
    with pytest.raises(UsageError, match=error):
        Scenario.load(write(tmp_path, corpus + tasks))


def test_a_queries_task_needs_a_query_set(tmp_path: Path) -> None:
    with pytest.raises(UsageError, match=r"corpus\.queries is required for a queries task"):
        Scenario.load(write(tmp_path, TASKED + queries_task()))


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
