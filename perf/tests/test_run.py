import hashlib
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from support import Fifos, PerfHarness, fake_collector, script

from taipe_perf.cgroup import Cgroup
from taipe_perf.exit import Exit
from taipe_perf.machine import Mount
from taipe_perf.profile import Recorder
from taipe_perf.run import Given, Run
from taipe_perf.rundir import RunDirectory
from taipe_perf.server import Server

CGROUP = os.environ.get("TAIPE_PERF_CGROUP")
BINARIES = os.environ.get("TAIPE_PERF_BINARIES")
WITHIN = 240
OUTPUT = 64 << 10

pytestmark = pytest.mark.skipif(
    not (CGROUP and BINARIES),
    reason="needs a delegated cgroup in TAIPE_PERF_CGROUP and the directory of the binaries in "
    "TAIPE_PERF_BINARIES",
)


def binary(name: str) -> Path:
    assert BINARIES
    return Path(BINARIES).absolute() / name


@pytest.fixture
def cgroup() -> Iterator[Path]:
    assert CGROUP
    path = Path(CGROUP)
    yield path
    left = [name for name in Cgroup.CHILDREN if (path / name).exists()]
    Cgroup(path).remove_children()
    assert not left, f"the run left {left} in its cgroup"


@pytest.fixture
def scratch() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix="taipe-perf-test-") as path:
        yield Path(path)


@pytest.fixture(scope="module")
def corpus() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix="taipe-perf-corpus-") as path:
        corpus = Path(path) / "small"
        subprocess.run(
            [
                binary("taipe-bench"),
                "corpus",
                "generate",
                corpus,
                "--seed",
                "1",
                "--bytes",
                "100000",
            ],
            check=True,
            timeout=60,
        )
        yield corpus


def run(
    scratch: Path,
    cgroup: Path,
    corpus: Path,
    *extra: str,
    server: Path | None = None,
    settings: str = 'resources.memory = "2GiB"',
    tasks: str = "",
    stop: str = "",
    queries: Path | None = None,
) -> tuple[int, str, Path]:
    scenario = scratch / "scenario.toml"
    query_set = f'queries = "{queries}"\n' if queries else ""
    scenario.write_text(
        f'[server]\n{settings}\n[corpus]\npath = "{corpus}"\n{query_set}{tasks}'
        f'[run]\ndata = "{scratch}"\n{stop}'
    )
    run_dir = scratch / "run"
    output = scratch / "output"
    with open(output, "wb") as out:
        done = subprocess.run(
            [sys.executable, "-m", "taipe_perf", "run", scenario, "--run-dir", run_dir]
            + ["--cgroup", cgroup, *extra]
            + [f"--{name}={binary(f'taipe-{name}')}" for name in ("server", "collector", "bench")]
            + ([f"--server={server}"] if server else []),
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=subprocess.STDOUT,
            timeout=WITHIN,
            check=False,
        )
    with open(output, "rb") as said:
        return done.returncode, said.read(OUTPUT).decode(errors="replace"), run_dir


def reports(run_dir: Path, *, complete_only: bool = False) -> list[dict]:
    with open(run_dir / "server.jsonl", "rb") as file:
        data = file.read(4 << 20)
    if complete_only:
        data = data.rpartition(b"\n")[0]
    return [json.loads(line) for line in data.splitlines()]


def messages(run_dir: Path, message: str, *, complete_only: bool = False) -> list[dict]:
    return [
        r
        for r in reports(run_dir, complete_only=complete_only)
        if r.get("fields", {}).get("message") == message
    ]


def test_a_run_starts_the_server_in_its_cgroup_and_stops_it_cleanly(
    scratch: Path, cgroup: Path, corpus: Path
) -> None:
    code, said, run_dir = run(scratch, cgroup, corpus)
    assert code == Exit.INVALID, said
    assert "invalid, failing measured" in said
    assert json.loads((run_dir / "state.json").read_text()) == {
        "state": "completed",
        "marker": None,
    }
    manifest = json.loads((run_dir / "manifest.json").read_text())
    for name in ("taipe-server", "taipe-collector", "taipe-bench"):
        digest = hashlib.sha256(binary(name).read_bytes()).hexdigest()
        assert manifest["binaries"][name] == {"path": str(binary(name)), "sha256": digest}
    assert manifest["config"]["starter"]["cgroups"] == "require"
    [build] = messages(run_dir, "build")
    assert build["fields"]["sha256"] == manifest["binaries"]["taipe-server"]["sha256"]
    [taken] = messages(run_dir, "running the processes in cgroups")
    assert taken["fields"]["cgroup"] == str(cgroup.absolute() / Cgroup.SERVER)
    assert len(messages(run_dir, "issued an identity")) == 2
    assert messages(run_dir, "stopped")
    data = Path(manifest["data"]["path"])
    assert data.parent == scratch
    assert not data.exists()
    mount = Mount.of(scratch, Path("/proc/self/mountinfo").read_text())
    assert manifest["data"] | {"path": None} == {
        "path": None,
        "filesystem": mount.filesystem,
        "device": mount.device,
    }
    assert manifest["machine"]["cores"] == os.cpu_count()
    assert manifest["machine"]["memory"] > 0
    [taken] = re.findall(r"the server's data took (\d+) bytes on disk", said)
    assert int(taken) > 0
    assert f"under {data}, removed after the run" in said


def test_a_kept_data_directory_holds_the_topic_and_identities_registered(
    scratch: Path, cgroup: Path, corpus: Path
) -> None:
    code, said, run_dir = run(scratch, cgroup, corpus, "--keep-data")
    assert code == Exit.INVALID, said
    data = Path(json.loads((run_dir / "manifest.json").read_text())["data"]["path"])
    status = subprocess.run(
        [binary("taipe-server"), "status", "--config", run_dir / "server.toml"],
        capture_output=True,
        timeout=WITHIN,
        check=True,
    )
    records = [json.loads(line) for line in status.stdout[:OUTPUT].splitlines()]
    [topic] = [r for r in records if r["kind"] == "topic"]
    assert (topic["name"], topic["state"]) == ("perf", "live")
    identities = {r["name"]: r["write_topic"] for r in records if r["kind"] == "identity"}
    assert identities == {"collector": topic["id"], "driver": None}
    issued = {}
    for name in ("collector", "driver"):
        credential = data / f"{name}.credential"
        assert stat.S_IMODE(credential.stat().st_mode) == 0o600
        issued[name] = json.loads(credential.read_text())["identity"]
        assert issued[name]["name"] == name
    assert (issued["collector"]["write_topic_name"], issued["collector"]["allowances"]) == (
        "perf",
        [],
    )
    assert issued["driver"]["write_topic"] is None
    assert [(a["topic_name"], a["capabilities"]) for a in issued["driver"]["allowances"]] == [
        ("perf", {"read": True, "search": True})
    ]


def test_a_server_that_fails_to_start_ends_the_run_invalid_and_leaves_nothing(
    scratch: Path, cgroup: Path, corpus: Path
) -> None:
    server = script(
        scratch / "taipe-server",
        "case $1 in --help | status) exit 0 ;; esac; echo refused >&2; exit 1",
    )
    code, said, run_dir = run(scratch, cgroup, corpus, server=server)
    assert code == Exit.INVALID, said
    assert "the server exited with 1 as it started: refused (see server.jsonl)" in said
    state = json.loads((run_dir / "state.json").read_text())
    assert state["state"] == "failed"
    assert "refused" in state["error"]
    assert reports(run_dir) == [{"text": "refused"}]
    data = Path(json.loads((run_dir / "manifest.json").read_text())["data"]["path"])
    assert not data.exists()


@pytest.mark.parametrize(
    ("settings", "refusal"),
    [
        ('config."query.worker.lane" = 2', "unknown field `lane`"),
        ('config."query.worker.lanes" = "two"', "query.worker.lanes"),
        ("resources.memory = 1000", "below the"),
    ],
)
def test_a_setting_the_server_refuses_is_a_usage_error_that_makes_nothing(
    scratch: Path, cgroup: Path, corpus: Path, settings: str, refusal: str
) -> None:
    code, said, run_dir = run(scratch, cgroup, corpus, settings=settings)
    assert code == Exit.USAGE, said
    assert "the server refuses the scenario's configuration" in said
    assert refusal in said
    assert not run_dir.exists()
    assert not list(scratch.glob("taipe-perf-*"))
    assert not [name for name in Cgroup.CHILDREN if (cgroup / name).exists()]


BACKFILL = '[[task]]\nname = "backfill"\nkind = "collector"\nstart = "run"\n'


def series(run_dir: Path, name: str) -> list[dict]:
    with open(run_dir / name, "rb") as file:
        return [json.loads(line) for line in file.read(64 << 20).splitlines()]


def series_of(scrape: dict, name: str) -> list:
    return scrape["metrics"][name]


def test_a_backfill_is_ingested_and_indexed_and_recorded_throughout(
    scratch: Path, cgroup: Path, corpus: Path
) -> None:
    code, said, run_dir = run(
        scratch, cgroup, corpus, tasks=BACKFILL, stop='stop_after = "index"\n'
    )
    assert code == Exit.VALID, said
    expected = json.loads((corpus / "manifest.json").read_text())["entries"]
    markers = series(run_dir, "markers.jsonl")
    names = [m["marker"] for m in markers]
    assert names[0] == "task-start"
    assert sorted(names) == ["index-complete", "ingest-complete", "task-end", "task-start"]
    assert names.index("ingest-complete") < names.index("task-end")
    assert names.index("ingest-complete") < names.index("index-complete")
    at = {m["marker"]: m["tick"] for m in markers}
    assert at["task-end"] == at["ingest-complete"] <= at["index-complete"]
    assert [m["seq"] for m in markers] == list(range(4))
    assert all(m["peak_reset"] for m in markers)
    state = json.loads((run_dir / "state.json").read_text())
    assert state == {"state": "completed", "marker": markers[-1]}
    [topic] = series(run_dir, "status.jsonl")
    assert (topic["log_end"], topic["index_position"]) == (expected, expected)
    report = json.loads((run_dir / "report.json").read_text())
    assert report["validity"]["valid"] is True
    assert {c["name"]: c["status"] for c in report["validity"]["checks"]} == dict.fromkeys(
        ("measured", "run", "ingest", "index", "restarts", "skipped", "errors"), "passed"
    ) | dict.fromkeys(("queries", "hits"), "not_made")
    assert [i["partial"] for i in report["intervals"]] == [False] * len(report["intervals"])
    assert report["intervals"][0]["server"]["ingest"]["entries"]["value"] == expected
    assert (run_dir / "report.txt").is_file()
    assert (run_dir / "summary.md").is_file()
    assert f"reported in {run_dir / 'report.txt'}: valid" in said

    scrapes = {s["tick"]: s for s in series(run_dir, "metrics.jsonl")}
    at_index = scrapes[at["index-complete"]]
    assert series_of(at_index, "taipe_ingest_entries_total") == [
        [{"process": "ingest-worker"}, expected]
    ]
    assert series_of(at_index, "taipe_index_entries_total") == [[{"process": "indexer"}, expected]]
    before = scrapes[at["task-start"]]
    assert series_of(before, "taipe_ingest_entries_total") == [[{"process": "ingest-worker"}, 0]]
    at_ingest = scrapes[at["ingest-complete"]]
    assert series_of(at_ingest, "taipe_ingest_entries_total")[0][1] == expected
    assert all(
        series_of(scrapes[tick], "taipe_ingest_entries_total")[0][1] < expected
        for tick in scrapes
        if tick < at["ingest-complete"]
    )

    samples = series(run_dir, "samples.jsonl")
    during = [s for s in samples if not s.get("after_stop")]
    assert [s["tick"] for s in during] == sorted(scrapes)
    assert during[0]["tasks"] == []
    assert any(s["tasks"] == ["backfill"] for s in during)
    last = during[-1]
    assert {"starter", "ingest-worker", "indexer", "query-worker", "metrics"} <= set(
        last["processes"]
    )
    assert [[{"process": "verifier"}, 0]] == [
        series
        for series in series_of(at_index, "taipe_starter_process_starts_total")
        if series[0]["process"] == "verifier"
    ]
    assert last["processes"]["ingest-worker"]["cpu"]["usage_usec"] > 0
    assert last["processes"]["indexer"]["memory"]["anon"] > 0
    assert last["clients"]["collector"]["cpu"]["usage_usec"] > 0
    assert last["server"]["memory"]["peak"] > 0
    assert "nr_throttled" in last["server"]["cpu"]
    assert last["server"]["io"]
    assert any(name.endswith("log.db") for name in last["data"]["logs"])
    [stopped] = [s for s in samples if s.get("after_stop")]
    [log] = [name for name in stopped["tables"]["logs"]]
    assert stopped["tables"]["logs"][log]["entries"] > 0
    assert set(stopped["tables"]) == {"logs", "indexes", "control"}

    manifest = json.loads((run_dir / "manifest.json").read_text())
    assert manifest["config"]["verifier"]["enabled"] is False
    assert manifest["steadied"]["collector.rescan"] == "1s"
    collector = [r.get("fields", {}).get("message") for r in series(run_dir, "collector.jsonl")]
    assert {"sandboxed", "connected", "stopping"} <= set(collector)
    assert f"the corpus's {expected} entries" in said
    assert not list(scratch.glob("taipe-perf-*"))


SEARCH = (
    '[[task]]\nname = "search"\nkind = "queries"\nstart = { after = "index" }\n'
    'duration = "2s"\nwarmup = "500ms"\narrival = "constant"\nrate = 10\n'
    'mix = { span = 3, "hits:0" = 1 }\nseed = 1\n'
)


def query_set(scratch: Path, cgroup: Path, corpus: Path) -> Path:
    """Returns the query set of `corpus`, drawn from the index a backfill kept."""
    (scratch / "index").mkdir()
    code, said, run_dir = run(
        scratch / "index",
        cgroup,
        corpus,
        "--keep-data",
        tasks=BACKFILL,
        stop='stop_after = "index"\n',
    )
    assert code == Exit.VALID, said
    Cgroup(cgroup).remove_children()
    data = Path(json.loads((run_dir / "manifest.json").read_text())["data"]["path"])
    [index] = (data / "data" / "indexes").glob("*/index.db")
    queries = scratch / "queries.jsonl"
    subprocess.run(
        [binary("taipe-bench"), "queries", index, queries, "--seed", "1", "--per-cell", "2"],
        check=True,
        capture_output=True,
        timeout=WITHIN,
    )
    return queries


def test_a_queries_task_carries_out_its_plan_after_indexing_and_is_reported(
    scratch: Path, cgroup: Path, corpus: Path
) -> None:
    queries = query_set(scratch, cgroup, corpus)
    (scratch / "search").mkdir()
    code, said, run_dir = run(
        scratch / "search",
        cgroup,
        corpus,
        tasks=BACKFILL + SEARCH,
        stop='stop_after = "search"\n',
        queries=queries,
    )
    assert code == Exit.VALID, said
    plan = series(run_dir, "plan.jsonl")
    assert [p["at"] for p in plan] == [n / 10 for n in range(20)]
    records = series(run_dir, "requests.jsonl")
    assert sorted(r["line"] for r in records) == list(range(1, 21))
    assert all(r["outcome"] == "answered" for r in records)
    markers = [(m["marker"], m["task"]) for m in series(run_dir, "markers.jsonl")]
    assert markers.index(("index-complete", None)) < markers.index(("task-start", "search"))
    assert markers[-1] == ("task-end", "search")
    report = json.loads((run_dir / "report.json").read_text())
    statuses = {c["name"]: c["status"] for c in report["validity"]["checks"]}
    assert (statuses["queries"], statuses["hits"]) == ("passed", "passed")
    [hits] = [c for c in report["validity"]["checks"] if c["name"] == "hits"]
    assert hits["after_index"]["value"] == 20
    timed = report["intervals"][-1]["queries"]
    assert (timed["planned"]["value"], timed["recorded"]["value"]) == (20, 20)
    assert timed["answered"]["value"] == 15
    assert timed["latency"]["p50"]["value"] > 0
    manifest = json.loads((run_dir / "manifest.json").read_text())
    assert manifest["query_set"]["path"] == str(queries)
    assert not list((scratch / "search").glob("taipe-perf-*"))


@pytest.fixture
def fifos(scratch: Path) -> Iterator[Fifos]:
    made = Fifos(scratch / "fifos", "collect")
    yield made
    PerfHarness.kill_all()
    made.close()


def test_an_interrupted_backfill_leaves_a_readable_run_directory(
    scratch: Path, cgroup: Path, corpus: Path, fifos: Fifos
) -> None:
    scenario = scratch / "scenario.toml"
    scenario.write_text(
        f'[corpus]\npath = "{corpus}"\n{BACKFILL}[run]\ndata = "{scratch}"\nstop_after = "index"\n'
    )
    perf_harness = PerfHarness(
        scratch,
        {
            "scenario": scenario,
            "cgroup": cgroup,
            "server": binary("taipe-server"),
            "collector": fake_collector(scratch / "taipe-collector"),
            "bench": binary("taipe-bench"),
        },
        env={"FAKE_FIFOS": str(fifos.directory)},
    )
    fifos.reached("collect")
    perf_harness.process.send_signal(signal.SIGINT)
    code, said = perf_harness.finish()
    assert code == Exit.STOPPED, said
    run_dir = perf_harness.run_dir
    markers = series(run_dir, "markers.jsonl")
    assert [(m["marker"], m["task"]) for m in markers] == [
        ("task-start", "backfill"),
        ("interrupt", None),
        ("task-end", "backfill"),
    ]
    assert RunDirectory.state_of(run_dir) == {"state": "stopped_early", "marker": markers[-1]}
    scrapes = series(run_dir, "metrics.jsonl")
    assert scrapes[-1]["tick"] == markers[1]["tick"]
    assert series_of(scrapes[-1], "taipe_ingest_entries_total") == [
        [{"process": "ingest-worker"}, 0]
    ]
    samples = series(run_dir, "samples.jsonl")
    assert samples[-2]["tick"] == markers[1]["tick"]
    assert samples[-2]["tasks"] == ["backfill"]
    assert "ingest-worker" in samples[-2]["processes"]
    assert samples[-1]["after_stop"] is True
    assert set(samples[-1]["tables"]) == {"logs", "indexes", "control"}
    assert messages(run_dir, "stopped")
    collector = [r["fields"]["message"] for r in series(run_dir, "collector.jsonl")]
    assert collector == ["connected", "stopping"]
    report = json.loads((run_dir / "report.json").read_text())
    checks = {c["name"]: c["status"] for c in report["validity"]["checks"]}
    assert (checks["ingest"], checks["index"]) == ("not_made", "not_made")
    assert report["intervals"][-1]["partial"] is True
    assert report["run"]["at_marker"]["marker"] == "interrupt"
    assert not list(scratch.glob("taipe-perf-*"))


def test_a_profiled_backfill_makes_flame_graphs_naming_the_servers_functions(
    scratch: Path, cgroup: Path, corpus: Path
) -> None:
    paranoid = Path("/proc/sys/kernel/perf_event_paranoid")
    if not all(shutil.which(tool) for tool in Recorder.TOOLS) or int(paranoid.read_text()) > 2:
        pytest.skip("needs perf, inferno and c++filt on PATH and perf_event_paranoid at most 2")
    code, said, run_dir = run(
        scratch, cgroup, corpus, "--profile", tasks=BACKFILL, stop='stop_after = "index"\n'
    )
    assert code == Exit.VALID, said
    assert f"flame graphs in {run_dir / 'profile'}" in said
    manifest = json.loads((run_dir / "manifest.json").read_text())
    assert manifest["profiled"] is True
    assert manifest["profile"]["symbols"] is True
    assert manifest["environment"]["perf"] is True
    [taken] = messages(run_dir, "running the processes in cgroups")
    assert taken["fields"]["cgroup"] == str(cgroup.absolute() / Cgroup.SERVER)
    pids = series(run_dir, "pids.jsonl")
    assert all(record["processes"]["indexer"] for record in pids)
    profile = json.loads((run_dir / "profile" / "profile.json").read_text())
    graphs = [
        process
        for interval in profile["intervals"]
        for process in interval["processes"].values()
        if process["flamegraph"]
    ]
    assert graphs
    times = [
        process for interval in profile["intervals"] for process in interval["processes"].values()
    ]
    assert any(process["on_cpu"] > 0 for process in times)
    assert any(process["off_cpu"] > 0 for process in times)
    folded = "".join((run_dir / process["folded"]).read_text() for process in graphs)
    assert "taipe_server::" in folded
    assert "_RNv" not in folded
    assert any("taipe_" in (run_dir / process["flamegraph"]).read_text() for process in graphs)
    report = json.loads((run_dir / "report.json").read_text())
    assert report["profile"]["made"] is True
    assert all(interval["profile"] is not None for interval in report["intervals"])


def reported(run_dir: Path, message: str, role: str | None = None) -> list[dict]:
    """Returns the server's reports of `message`, of `role` where given, once there is one."""
    deadline = time.monotonic() + WITHIN
    while True:
        found = [
            report
            for report in messages(run_dir, message, complete_only=True)
            if role is None or report["fields"].get("role") == role
        ]
        if found:
            return found
        assert time.monotonic() < deadline, f"the server never reported {message} {role}"
        os.sched_yield()


def test_the_starter_reports_a_second_request_to_stop_as_the_perf_harness_reads_it(
    scratch: Path, cgroup: Path, corpus: Path
) -> None:
    scenario = scratch / "scenario.toml"
    scenario.write_text(
        f'[server]\nresources.memory = "2GiB"\n[corpus]\npath = "{corpus}"\n'
        f'[run]\ndata = "{scratch}"\n'
    )
    given = Given(
        scenario=scenario,
        run_dir=scratch / "run",
        cgroup=cgroup,
        server=binary("taipe-server"),
        collector=binary("taipe-collector"),
        bench=binary("taipe-bench"),
        keep_data=False,
    )
    prepared = Run.prepare(given, os.urandom)
    try:
        server = Server.start(
            prepared.binaries.server.path,
            prepared.run_dir.file(RunDirectory.CONFIG),
            prepared.cgroup.child(Cgroup.SERVER),
            prepared.places.admin,
            prepared.run_dir.file(RunDirectory.SERVER_REPORTS),
        )
        server.started()
        [front] = reported(prepared.run_dir.path, "spawned", "ingest-front")
        # A stopped front holds the starter's stop open until its deadline, the drain timeout
        # plus 10 s, so `stop()`'s SIGTERM always lands as a second request.
        os.kill(front["fields"]["pid"], signal.SIGSTOP)
        server.process.send_signal(signal.SIGTERM)
        reported(prepared.run_dir.path, "stopping")
        assert not server.asked_again()
        assert server.stop() == 0
        assert server.asked_again()
    finally:
        assert prepared.clean_up() is None
        prepared.run_dir.release()
