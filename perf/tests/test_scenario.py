from pathlib import Path

import pytest

from taipe_perf.exit import UsageError
from taipe_perf.scenario import Scenario, size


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
        ('[corpus]\npath = "c"\n[run]\nstop_after = "index"\n', "unknown key run.stop_after"),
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
            "has no form in the server's configuration",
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
    assert size(value, "k") == bytes_


@pytest.mark.parametrize("value", [0, -1, True, 1.5, "", "0MB", "1 GiBs", "MB", "0.1B", "1e3"])
def test_a_size_that_names_no_bytes_is_refused(value: object) -> None:
    with pytest.raises(UsageError, match="k is a size above zero"):
        size(value, "k")
