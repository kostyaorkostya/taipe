import json
import os
import signal
import sys
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from support import (
    WITHIN,
    Fifos,
    PerfHarness,
    Said,
    blocks_the_stop_signals,
    corpus,
    fake_cgroup,
    fake_collector,
    fake_server,
    other_threads,
    script,
)

from taipe_perf.cgroup import Cgroup
from taipe_perf.cli import main
from taipe_perf.exit import Exit, RunFailed
from taipe_perf.rundir import RunDirectory
from taipe_perf.server import Server

CGROUP = os.environ.get("TAIPE_PERF_CGROUP")
needs_cgroup = pytest.mark.skipif(
    not CGROUP, reason="needs a delegated cgroup in TAIPE_PERF_CGROUP"
)


@pytest.fixture
def scratch() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix="taipe-perf-test-") as path:
        yield Path(path)
        PerfHarness.kill_all()


BACKFILL = '[[task]]\nname = "backfill"\nkind = "collector"\nstart = "run"\n'


def given(scratch: Path, cgroup: Path, tasks: str = "", run: str = "") -> dict[str, Path]:
    corpus(scratch / "corpus")
    scenario = scratch / "scenario.toml"
    scenario.write_text(f'[corpus]\npath = "corpus"\n{tasks}[run]\ndata = "{scratch}"\n{run}')
    server = fake_server(scratch / "taipe-server")
    return {
        "scenario": scenario,
        "cgroup": cgroup,
        "server": server,
        "collector": fake_collector(scratch / "taipe-collector"),
        "bench": server,
    }


@pytest.fixture
def hold(scratch: Path) -> Iterator[Callable[..., Fifos]]:
    made: list[Fifos] = []

    def fifos(*steps: str) -> Fifos:
        made.append(Fifos(scratch / "fifos", *steps))
        return made[-1]

    yield fifos
    PerfHarness.kill_all()
    for each in made:
        each.close()


@pytest.fixture
def cgroup() -> Iterator[Path]:
    assert CGROUP
    path = Path(CGROUP)
    yield path
    left = [name for name in Cgroup.CHILDREN if (path / name).exists()]
    Cgroup(path).remove_children()
    assert not left, f"the run left {left} in its cgroup"


def server_said(perf_harness: PerfHarness) -> list[dict]:
    lines = (perf_harness.run_dir / "server.jsonl").read_bytes()[: 1 << 20].splitlines()
    return [json.loads(line) for line in lines]


def data_directories(scratch: Path) -> list[Path]:
    return list(scratch.glob("taipe-perf-*"))


def test_an_interrupt_while_the_binaries_are_checked_makes_nothing(
    scratch: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("help")
    perf_harness = PerfHarness(
        scratch,
        given(scratch, fake_cgroup(scratch / "cgroup", "cpu memory io pids")),
        env={"FAKE_FIFOS": str(fifos.directory)},
    )
    fifos.reached("help")
    perf_harness.process.send_signal(signal.SIGINT)
    code, said = perf_harness.finish()
    assert code == Exit.STOPPED, said
    assert "stopped early" in said
    assert not perf_harness.run_dir.exists()
    assert not data_directories(scratch)


@needs_cgroup
@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM, signal.SIGHUP])
def test_an_interrupt_while_registering_stops_the_server_cleanly(
    scratch: Path, cgroup: Path, signum: int, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("admin")
    perf_harness = PerfHarness(
        scratch, given(scratch, cgroup), env={"FAKE_FIFOS": str(fifos.directory)}
    )
    fifos.reached("admin")
    perf_harness.process.send_signal(signum)
    code, said = perf_harness.finish()
    assert code == Exit.STOPPED, said
    assert perf_harness.state()["state"] == "stopped_early"
    assert {"text": "stopped cleanly"} in server_said(perf_harness)
    assert not data_directories(scratch)


@needs_cgroup
def test_an_interrupt_while_the_server_stops_waits_for_its_clean_stop(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("stop")
    perf_harness = PerfHarness(
        scratch, given(scratch, cgroup), env={"FAKE_FIFOS": str(fifos.directory)}
    )
    fifos.reached("stop")
    perf_harness.process.send_signal(signal.SIGINT)
    fifos.go("stop")
    code, said = perf_harness.finish()
    assert code == Exit.STOPPED, said
    assert perf_harness.state()["state"] == "stopped_early"
    assert {"text": "stopped cleanly"} in server_said(perf_harness)
    assert not data_directories(scratch)


def test_a_failed_cleanup_still_removes_the_data_directory_and_reports_the_first_failure(
    scratch: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = given(scratch, fake_cgroup(scratch / "cgroup", "cpu memory io pids"))
    run["server"] = script(scratch / "exits", "true")
    assert main(argv(scratch, run)) == Exit.INVALID
    said = capsys.readouterr().err
    assert "the server exited with 0 as it started" in said
    assert "cannot remove the cgroup's children" in said
    state = json.loads((scratch / "run" / "state.json").read_text())
    assert state["error"].startswith("the server exited with 0 as it started")
    assert not data_directories(scratch)


def test_a_run_whose_cleanup_fails_after_a_clean_stop_writes_that_failure(
    scratch: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = given(scratch, fake_cgroup(scratch / "cgroup", "cpu memory io pids"))
    assert main(argv(scratch, run)) == Exit.INVALID
    assert "cannot remove the cgroup's children" in capsys.readouterr().err
    state = json.loads((scratch / "run" / "state.json").read_text())
    assert state["state"] == "failed"
    assert state["error"].startswith("cannot remove the cgroup's children")
    assert not data_directories(scratch)


@needs_cgroup
def test_a_server_that_fails_and_does_not_stop_is_reported_by_its_first_failure(
    scratch: Path, cgroup: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(Server, "STOP_WAIT", 0.5)
    monkeypatch.setenv("FAKE_ADMIN_EXIT", "1")
    monkeypatch.setenv("FAKE_STOP_EXIT", "never")
    assert main(argv(scratch, given(scratch, cgroup))) == Exit.INVALID
    said = capsys.readouterr().err
    assert "`admin topic create perf` failed" in said
    assert "did not stop in time" not in said
    assert not data_directories(scratch)


def argv(scratch: Path, run: dict[str, Path]) -> list[str]:
    return [
        "run",
        str(run["scenario"]),
        "--run-dir",
        str(scratch / "run"),
        "--cgroup",
        str(run["cgroup"]),
        *(f"--{name}={run[name]}" for name in ("server", "collector", "bench")),
    ]


@needs_cgroup
def test_a_run_whose_perf_harness_was_killed_reads_as_cut_off(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("admin")
    perf_harness = PerfHarness(
        scratch, given(scratch, cgroup), env={"FAKE_FIFOS": str(fifos.directory)}
    )
    fifos.reached("admin")
    assert RunDirectory.state_of(perf_harness.run_dir)["state"] == "running"
    perf_harness.process.kill()
    perf_harness.finish()
    assert RunDirectory.state_of(perf_harness.run_dir)["state"] == "cut_off"
    Cgroup(cgroup).remove_children()


@needs_cgroup
def test_a_server_that_stops_with_a_failure_ends_the_run_invalid(
    scratch: Path, cgroup: Path
) -> None:
    perf_harness = PerfHarness(scratch, given(scratch, cgroup), env={"FAKE_STOP_EXIT": "3"})
    code, said = perf_harness.finish()
    assert code == Exit.INVALID, said
    assert perf_harness.state() == {
        "state": "failed",
        "marker": None,
        "error": "the server stopped with 3",
    }
    assert not data_directories(scratch)


def gone_pipe() -> int:
    read, write = os.pipe()
    os.close(read)
    return write


def hung_up_tty() -> int:
    master, slave = os.openpty()
    os.close(master)
    return slave


@needs_cgroup
@pytest.mark.parametrize("gone", [gone_pipe, hung_up_tty])
@pytest.mark.parametrize(("interrupt", "state"), [(False, "completed"), (True, "stopped_early")])
def test_a_run_whose_output_is_gone_ends_as_it_did_all_the_same(
    scratch: Path,
    cgroup: Path,
    hold: Callable[..., Fifos],
    gone: Callable[[], int],
    interrupt: bool,
    state: str,
) -> None:
    fifos = hold("admin") if interrupt else hold()
    stderr = gone()
    try:
        perf_harness = PerfHarness(
            scratch, given(scratch, cgroup), env={"FAKE_FIFOS": str(fifos.directory)}, stderr=stderr
        )
    finally:
        os.close(stderr)
    if interrupt:
        fifos.reached("admin")
        perf_harness.process.send_signal(signal.SIGHUP)
    code, _ = perf_harness.finish()
    assert code == (Exit.STOPPED if interrupt else Exit.INVALID), perf_harness.state()
    assert perf_harness.state() == {"state": state, "marker": None}
    assert not data_directories(scratch)


@needs_cgroup
def test_a_hangup_ignored_as_the_run_starts_stays_ignored(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("admin", "stop")
    perf_harness = PerfHarness(
        scratch,
        given(scratch, cgroup),
        env={"FAKE_FIFOS": str(fifos.directory)},
        wrapper=("nohup",),
    )
    for step in ["admin"] * 3 + ["stop"]:
        fifos.reached(step)
        perf_harness.process.send_signal(signal.SIGHUP)
        fifos.go(step)
    code, said = perf_harness.finish()
    assert code == Exit.INVALID, said
    assert "invalid, failing measured" in said
    assert perf_harness.state() == {"state": "completed", "marker": None}


def series(perf_harness: PerfHarness, name: str) -> list[dict]:
    return [json.loads(line) for line in (perf_harness.run_dir / name).read_text().splitlines()]


@needs_cgroup
@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM])
def test_the_same_signal_twice_while_a_scrape_waits_stops_the_run_at_once(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos], signum: int
) -> None:
    fifos = hold("scrape")
    said = Said()
    try:
        perf_harness = PerfHarness(
            scratch,
            given(scratch, cgroup, BACKFILL),
            env={"FAKE_FIFOS": str(fifos.directory)},
            stderr=said.write,
        )
    finally:
        os.close(said.write)
    fifos.reached("scrape")
    threads = other_threads(perf_harness.process.pid)
    assert threads
    assert all(blocks_the_stop_signals(thread) for thread in threads)
    perf_harness.process.send_signal(signum)
    said.wait_for(b"a second interrupt kills", wait=2)
    perf_harness.process.send_signal(signum)
    fifos.go("scrape")
    code, _ = perf_harness.finish()
    told = said.rest().decode()
    assert code == Exit.STOPPED, told
    assert "stopped at once" in told
    assert perf_harness.state()["at_once"] is True
    assert not [s for s in series(perf_harness, "samples.jsonl") if s.get("after_stop")]
    assert not (perf_harness.run_dir / "report.json").exists()
    assert not data_directories(scratch)


@needs_cgroup
def test_a_second_interrupt_kills_the_run_at_once_and_measures_nothing_more(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("collect", "stop")
    perf_harness = PerfHarness(
        scratch, given(scratch, cgroup, BACKFILL), env={"FAKE_FIFOS": str(fifos.directory)}
    )
    fifos.reached("collect")
    perf_harness.process.send_signal(signal.SIGINT)
    fifos.reached("stop")
    perf_harness.process.send_signal(signal.SIGTERM)
    code, said = perf_harness.finish()
    assert code == Exit.STOPPED, said
    assert "stopped at once" in said
    state = perf_harness.state()
    assert (state["state"], state["at_once"]) == ("stopped_early", True)
    assert [m["marker"] for m in series(perf_harness, "markers.jsonl")] == [
        "task-start",
        "interrupt",
        "task-end",
    ]
    assert state["marker"] == series(perf_harness, "markers.jsonl")[-1]
    assert {"text": "stopped cleanly"} not in server_said(perf_harness)
    assert not [s for s in series(perf_harness, "samples.jsonl") if s.get("after_stop")]
    assert not (perf_harness.run_dir / "report.json").exists()
    assert "the server's data took" not in said
    assert not data_directories(scratch)


@needs_cgroup
def test_a_run_that_makes_no_progress_is_stopped_in_order_and_ends_invalid(
    scratch: Path, cgroup: Path
) -> None:
    perf_harness = PerfHarness(scratch, given(scratch, cgroup, BACKFILL, 'no_progress = "1s"\n'))
    code, said = perf_harness.finish()
    assert code == Exit.INVALID, said
    state = perf_harness.state()
    assert state["state"] == "failed"
    assert state["error"] == "no progress toward ingest complete in 1 s"
    assert [m["marker"] for m in series(perf_harness, "markers.jsonl")] == [
        "task-start",
        "no-progress",
        "task-end",
    ]
    assert {"text": "stopped cleanly"} in server_said(perf_harness)
    collector = [r["fields"]["message"] for r in series(perf_harness, "collector.jsonl")]
    assert collector == ["connected", "stopping"]
    assert [s for s in series(perf_harness, "samples.jsonl") if s.get("after_stop")]
    report = json.loads((perf_harness.run_dir / "report.json").read_text())
    assert report["validity"]["valid"] is False
    assert "reported in" in said
    assert not data_directories(scratch)


@needs_cgroup
def test_a_completed_run_whose_server_reported_an_error_ends_invalid(
    scratch: Path, cgroup: Path
) -> None:
    perf_harness = PerfHarness(scratch, given(scratch, cgroup), env={"FAKE_ERROR": "it broke"})
    code, said = perf_harness.finish()
    assert code == Exit.INVALID, said
    assert perf_harness.state() == {"state": "completed", "marker": None}
    assert "invalid, failing measured, errors" in said
    report = json.loads((perf_harness.run_dir / "report.json").read_text())
    [errors] = [c for c in report["validity"]["checks"] if c["name"] == "errors"]
    assert (errors["status"], errors["detail"]) == (
        "failed",
        "events at error level: server: it broke",
    )
    assert not data_directories(scratch)


@needs_cgroup
@pytest.mark.parametrize(
    ("run", "env", "signals", "error"),
    [
        (
            'no_progress = "1s"\n',
            {},
            {"stop": (signal.SIGINT, signal.SIGTERM)},
            "no progress toward ingest complete in 1 s",
        ),
        (
            "",
            {"FAKE_COLLECTOR_STOP": "3"},
            {"collect": (signal.SIGINT,), "stop": (signal.SIGTERM,)},
            "the collector stopped with 3: stopping (see collector.jsonl)",
        ),
    ],
)
def test_a_run_that_failed_and_was_then_stopped_at_once_keeps_its_failure(
    scratch: Path,
    cgroup: Path,
    hold: Callable[..., Fifos],
    capfd: pytest.CaptureFixture[str],
    run: str,
    env: dict[str, str],
    signals: dict[str, tuple[int, ...]],
    error: str,
) -> None:
    fifos = hold(*signals)
    perf_harness = PerfHarness(
        scratch,
        given(scratch, cgroup, BACKFILL, run),
        env={"FAKE_FIFOS": str(fifos.directory), **env},
    )
    for step, sent in signals.items():
        fifos.reached(step)
        for signum in sent:
            perf_harness.process.send_signal(signum)
    code, said = perf_harness.finish()
    assert code == Exit.STOPPED, said
    assert "stopped at once" in said
    state = perf_harness.state()
    assert (state["state"], state["at_once"], state["error"]) == ("stopped_early", True, error)
    assert main(["report", str(perf_harness.run_dir)]) == Exit.STOPPED
    assert "invalid, failing run" in capfd.readouterr().err
    report = json.loads((perf_harness.run_dir / "report.json").read_text())
    [failed] = [c for c in report["validity"]["checks"] if c["name"] == "run"]
    assert (failed["status"], failed["detail"]) == ("failed", f"the run failed: {error}")


FAILED = {
    "line": 1,
    "at": 0.0,
    "query": 1,
    "connection": "fresh",
    "sent": 0.0,
    "connected": None,
    "answered": None,
    "outcome": "failed",
    "hits": None,
    "error": "connection refused",
}
WATCHING_BENCH = (
    f"FAILED = {FAILED!r}\n"
    + """\
import json, os, select, sys

if sys.argv[1] == "--help":
    sys.exit(0)
with open(os.environ["FAKE_SERVER_EVENTS"], "rb", buffering=0) as events:
    poller = select.poll()
    poller.register(events, select.POLLPRI)
    with open(f"{os.environ['FAKE_FIFOS']}/bench.reached", "w") as reached:
        reached.write(str(os.getpid()))
    while b"populated 0" not in events.read():
        poller.poll()
        events.seek(0)
with open(sys.argv[4], "a") as records:
    records.write(json.dumps(FAILED) + "\\n")
"""
)


def watching_bench(path: Path) -> Path:
    """Writes a stand-in for `taipe-bench` that tells a `Fifos` holding `bench` it has started,
    then records a failed request once the cgroup whose `cgroup.events` `FAKE_SERVER_EVENTS`
    names holds no process, as a driver would whose server is gone."""
    path.write_text(f"#!{sys.executable}\n{WATCHING_BENCH}")
    path.chmod(0o755)
    return path


def searching(scratch: Path, cgroup: Path, tasks: str = "") -> dict[str, Path]:
    """Returns what a run is given whose task `search`, beside `tasks`, sends queries from the
    run's start through `watching_bench`, which watches the server's cgroup."""
    run = given(scratch, cgroup)
    query = {"id": 1, "terms": ["x"], "exclude": [], "order": "relevance", "limit": 20}
    query |= {"tags": ["span"], "hits": 2, "candidates": 2}
    (scratch / "queries.jsonl").write_text(json.dumps(query) + "\n")
    run["scenario"].write_text(
        f'[corpus]\npath = "corpus"\nqueries = "queries.jsonl"\n[run]\ndata = "{scratch}"\n'
        f'{tasks}[[task]]\nname = "search"\nkind = "queries"\nstart = "run"\nduration = "1h"\n'
        'arrival = "constant"\nrate = 1\nmix = { span = 1 }\nseed = 1\n'
    )
    run["bench"] = watching_bench(scratch / "taipe-bench")
    return run


@needs_cgroup
def test_a_stop_at_once_during_the_tasks_kills_the_driver_before_the_server(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("scrape", "bench")
    run = searching(scratch, cgroup)
    said = Said()
    try:
        perf_harness = PerfHarness(
            scratch,
            run,
            env={
                "FAKE_FIFOS": str(fifos.directory),
                "FAKE_SERVER_EVENTS": str(cgroup / Cgroup.SERVER / "cgroup.events"),
            },
            stderr=said.write,
        )
    finally:
        os.close(said.write)
    fifos.reached("scrape")
    fifos.go("scrape")
    fifos.reached("bench")
    fifos.reached("scrape")
    perf_harness.process.send_signal(signal.SIGINT)
    said.wait_for(b"a second interrupt kills")
    perf_harness.process.send_signal(signal.SIGINT)
    fifos.go("scrape")
    code, _ = perf_harness.finish()
    told = said.rest().decode()
    assert code == Exit.STOPPED, told
    assert "stopped at once" in told
    assert perf_harness.state()["at_once"] is True
    assert not (perf_harness.run_dir / "requests.jsonl").exists()
    assert not data_directories(scratch)


@needs_cgroup
def test_a_server_that_stops_before_it_was_asked_to_fails_the_run_and_is_not_compared(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos], capsys: pytest.CaptureFixture[str]
) -> None:
    fifos = hold("bench", "exit")
    perf_harness = PerfHarness(
        scratch,
        searching(scratch, cgroup),
        env={
            "FAKE_FIFOS": str(fifos.directory),
            "FAKE_SERVER_EVENTS": str(cgroup / Cgroup.SERVER / "cgroup.events"),
            "FAKE_EXIT": "3",
        },
    )
    fifos.reached("bench")
    fifos.reached("exit")
    fifos.go("exit")
    code, said = perf_harness.finish()
    assert code == Exit.INVALID, said
    state = perf_harness.state()
    exited = "the server exited before the perf harness asked it to stop, with 3"
    assert (state["state"], state["error"]) == ("failed", exited)
    assert series(perf_harness, "requests.jsonl") == [FAILED]
    run_dir = str(perf_harness.run_dir)
    capsys.readouterr()
    assert main(["compare", run_dir, run_dir]) == Exit.USAGE
    assert capsys.readouterr().err == (
        f"taipe-perf: cannot compare: the run in {run_dir} is invalid, failing run, queries\n"
    )


@needs_cgroup
def test_children_that_do_not_empty_in_time_leave_the_others_killed_and_removed(
    cgroup: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    made = Cgroup(cgroup)
    made.make_children()
    server = Cgroup.start(made.child(Cgroup.SERVER), ["sleep", "600"])
    empty = Cgroup.empty

    def stuck(child: Path, wait: float) -> None:
        if child.name in (Cgroup.DRIVER, Cgroup.COLLECTOR):
            raise RunFailed(f"the cgroup {child} still holds processes")
        empty(child, wait)

    monkeypatch.setattr(Cgroup, "empty", staticmethod(stuck))
    with pytest.raises(RunFailed, match=f"the cgroup {made.child(Cgroup.DRIVER)} still holds"):
        made.remove_children()
    assert server.wait(WITHIN) == -signal.SIGKILL
    left = [name for name in Cgroup.CHILDREN if made.child(name).exists()]
    assert left == [Cgroup.DRIVER, Cgroup.COLLECTOR]
    monkeypatch.undo()
    made.remove_children()


@needs_cgroup
def test_a_server_stopped_from_outside_while_the_collector_stops_fails_the_run(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("bench", "unstop")
    perf_harness = PerfHarness(
        scratch,
        searching(scratch, cgroup, BACKFILL),
        env={
            "FAKE_FIFOS": str(fifos.directory),
            "FAKE_SERVER_EVENTS": str(cgroup / Cgroup.SERVER / "cgroup.events"),
        },
    )
    fifos.reached("bench")
    perf_harness.process.send_signal(signal.SIGINT)
    fifos.reached("unstop")
    [server] = (cgroup / Cgroup.SERVER / "cgroup.procs").read_text().split()
    os.kill(int(server), signal.SIGTERM)
    Cgroup.empty(cgroup / Cgroup.DRIVER, WITHIN)
    fifos.go("unstop")
    code, said = perf_harness.finish()
    assert code == Exit.INVALID, said
    state = perf_harness.state()
    exited = "the server exited before the perf harness asked it to stop, with 0"
    assert (state["state"], state["error"]) == ("failed", exited)
    assert series(perf_harness, "requests.jsonl") == [FAILED]


@needs_cgroup
def test_a_server_that_reports_a_second_request_to_stop_fails_the_run(
    scratch: Path, cgroup: Path
) -> None:
    perf_harness = PerfHarness(scratch, given(scratch, cgroup), env={"FAKE_STOP_AGAIN": "1"})
    code, said = perf_harness.finish()
    assert code == Exit.INVALID, said
    assert perf_harness.state() == {
        "state": "failed",
        "marker": None,
        "error": "another party also asked the server to stop",
    }
    assert {"text": "stopped cleanly"} in server_said(perf_harness)


LATE_STARTER = """\
import json, os, select, signal, sys, time

print(json.dumps({"fields": {"message": "starting"}}), file=sys.stderr, flush=True)
signal.sigwait((signal.SIGTERM,))
starter = os.pidfd_open(os.getpid())
if os.fork() == 0:
    select.select([starter], [], [])
    time.sleep(0.5)
    again = {"fields": {"message": "asked again to stop, killing the processes"}}
    print(json.dumps(again), file=sys.stderr, flush=True)
    os._exit(0)
sys.exit(0)
"""


def test_a_report_written_as_the_starter_exits_is_read_before_the_stop_returns(
    scratch: Path,
) -> None:
    starter = scratch / "taipe-server"
    starter.write_text(f"#!{sys.executable}\n{LATE_STARTER}")
    starter.chmod(0o755)
    (scratch / "server").mkdir()
    server = Server.start(
        starter,
        scratch / "server.toml",
        scratch / "server",
        scratch / "admin.sock",
        scratch / "server.jsonl",
    )
    server.started()
    assert server.stop() == 0
    assert server.asked_again()
