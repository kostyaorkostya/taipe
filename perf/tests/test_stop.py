import json
import os
import signal
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from support import (
    Fifos,
    Harness,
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
from taipe_perf.exit import Exit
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
        Harness.kill_all()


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
    Harness.kill_all()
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


def server_said(harness: Harness) -> list[dict]:
    lines = (harness.run_dir / "server.jsonl").read_bytes()[: 1 << 20].splitlines()
    return [json.loads(line) for line in lines]


def data_directories(scratch: Path) -> list[Path]:
    return list(scratch.glob("taipe-perf-*"))


def test_an_interrupt_while_the_binaries_are_checked_makes_nothing(
    scratch: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("help")
    harness = Harness(
        scratch,
        given(scratch, fake_cgroup(scratch / "cgroup", "cpu memory io")),
        env={"FAKE_FIFOS": str(fifos.directory)},
    )
    fifos.reached("help")
    harness.process.send_signal(signal.SIGINT)
    code, said = harness.finish()
    assert code == Exit.STOPPED, said
    assert "stopped early" in said
    assert not harness.run_dir.exists()
    assert not data_directories(scratch)


@needs_cgroup
@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM, signal.SIGHUP])
def test_an_interrupt_while_registering_stops_the_server_cleanly(
    scratch: Path, cgroup: Path, signum: int, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("admin")
    harness = Harness(scratch, given(scratch, cgroup), env={"FAKE_FIFOS": str(fifos.directory)})
    fifos.reached("admin")
    harness.process.send_signal(signum)
    code, said = harness.finish()
    assert code == Exit.STOPPED, said
    assert harness.state()["state"] == "stopped_early"
    assert {"text": "stopped cleanly"} in server_said(harness)
    assert not data_directories(scratch)


@needs_cgroup
def test_an_interrupt_while_the_server_stops_waits_for_its_clean_stop(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("stop")
    harness = Harness(scratch, given(scratch, cgroup), env={"FAKE_FIFOS": str(fifos.directory)})
    fifos.reached("stop")
    harness.process.send_signal(signal.SIGINT)
    fifos.go("stop")
    code, said = harness.finish()
    assert code == Exit.STOPPED, said
    assert harness.state()["state"] == "stopped_early"
    assert {"text": "stopped cleanly"} in server_said(harness)
    assert not data_directories(scratch)


def test_a_failed_cleanup_still_removes_the_data_directory_and_reports_the_first_failure(
    scratch: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    run = given(scratch, fake_cgroup(scratch / "cgroup", "cpu memory io"))
    run["server"] = script(scratch / "exits", "true")
    assert main(argv(scratch, run)) == Exit.INVALID
    said = capsys.readouterr().err
    assert "the server exited with 0 as it started" in said
    assert "cannot remove the cgroup's children" in said
    state = json.loads((scratch / "run" / "state.json").read_text())
    assert state["error"].startswith("the server exited with 0 as it started")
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
    harness = Harness(scratch, given(scratch, cgroup), env={"FAKE_FIFOS": str(fifos.directory)})
    fifos.reached("admin")
    assert RunDirectory.state_of(harness.run_dir)["state"] == "running"
    harness.process.kill()
    harness.finish()
    assert RunDirectory.state_of(harness.run_dir)["state"] == "cut_off"
    Cgroup(cgroup).remove_children()


@needs_cgroup
def test_a_server_that_stops_with_a_failure_ends_the_run_invalid(
    scratch: Path, cgroup: Path
) -> None:
    harness = Harness(scratch, given(scratch, cgroup), env={"FAKE_STOP_EXIT": "3"})
    code, said = harness.finish()
    assert code == Exit.INVALID, said
    assert harness.state() == {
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
        harness = Harness(
            scratch, given(scratch, cgroup), env={"FAKE_FIFOS": str(fifos.directory)}, stderr=stderr
        )
    finally:
        os.close(stderr)
    if interrupt:
        fifos.reached("admin")
        harness.process.send_signal(signal.SIGHUP)
    code, _ = harness.finish()
    assert code == (Exit.STOPPED if interrupt else Exit.INVALID), harness.state()
    assert harness.state() == {"state": state, "marker": None}
    assert not data_directories(scratch)


@needs_cgroup
def test_a_hangup_ignored_as_the_run_starts_stays_ignored(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("admin", "stop")
    harness = Harness(
        scratch,
        given(scratch, cgroup),
        env={"FAKE_FIFOS": str(fifos.directory)},
        wrapper=("nohup",),
    )
    for step in ["admin"] * 3 + ["stop"]:
        fifos.reached(step)
        harness.process.send_signal(signal.SIGHUP)
        fifos.go(step)
    code, said = harness.finish()
    assert code == Exit.INVALID, said
    assert "invalid, failing measured" in said
    assert harness.state() == {"state": "completed", "marker": None}


def series(harness: Harness, name: str) -> list[dict]:
    return [json.loads(line) for line in (harness.run_dir / name).read_text().splitlines()]


@needs_cgroup
@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM])
def test_the_same_signal_twice_while_a_scrape_waits_stops_the_run_at_once(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos], signum: int
) -> None:
    fifos = hold("scrape")
    said = Said()
    try:
        harness = Harness(
            scratch,
            given(scratch, cgroup, BACKFILL),
            env={"FAKE_FIFOS": str(fifos.directory)},
            stderr=said.write,
        )
    finally:
        os.close(said.write)
    fifos.reached("scrape")
    threads = other_threads(harness.process.pid)
    assert threads
    assert all(blocks_the_stop_signals(thread) for thread in threads)
    harness.process.send_signal(signum)
    said.wait_for(b"a second interrupt kills", wait=2)
    harness.process.send_signal(signum)
    fifos.go("scrape")
    code, _ = harness.finish()
    told = said.rest().decode()
    assert code == Exit.STOPPED, told
    assert "stopped at once" in told
    assert harness.state()["at_once"] is True
    assert not [s for s in series(harness, "samples.jsonl") if s.get("after_stop")]
    assert not (harness.run_dir / "report.json").exists()
    assert not data_directories(scratch)


@needs_cgroup
def test_a_second_interrupt_kills_the_run_at_once_and_measures_nothing_more(
    scratch: Path, cgroup: Path, hold: Callable[..., Fifos]
) -> None:
    fifos = hold("collect", "stop")
    harness = Harness(
        scratch, given(scratch, cgroup, BACKFILL), env={"FAKE_FIFOS": str(fifos.directory)}
    )
    fifos.reached("collect")
    harness.process.send_signal(signal.SIGINT)
    fifos.reached("stop")
    harness.process.send_signal(signal.SIGTERM)
    code, said = harness.finish()
    assert code == Exit.STOPPED, said
    assert "stopped at once" in said
    state = harness.state()
    assert (state["state"], state["at_once"]) == ("stopped_early", True)
    assert [m["marker"] for m in series(harness, "markers.jsonl")] == [
        "task-start",
        "interrupt",
        "task-end",
    ]
    assert state["marker"] == series(harness, "markers.jsonl")[-1]
    assert {"text": "stopped cleanly"} not in server_said(harness)
    assert not [s for s in series(harness, "samples.jsonl") if s.get("after_stop")]
    assert not (harness.run_dir / "report.json").exists()
    assert "the server's data took" not in said
    assert not data_directories(scratch)


@needs_cgroup
def test_a_run_that_makes_no_progress_is_stopped_in_order_and_ends_invalid(
    scratch: Path, cgroup: Path
) -> None:
    harness = Harness(scratch, given(scratch, cgroup, BACKFILL, 'no_progress = "1s"\n'))
    code, said = harness.finish()
    assert code == Exit.INVALID, said
    state = harness.state()
    assert state["state"] == "failed"
    assert state["error"] == "no progress toward ingest complete in 1 s"
    assert [m["marker"] for m in series(harness, "markers.jsonl")] == [
        "task-start",
        "no-progress",
        "task-end",
    ]
    assert {"text": "stopped cleanly"} in server_said(harness)
    collector = [r["fields"]["message"] for r in series(harness, "collector.jsonl")]
    assert collector == ["connected", "stopping"]
    assert [s for s in series(harness, "samples.jsonl") if s.get("after_stop")]
    report = json.loads((harness.run_dir / "report.json").read_text())
    assert report["validity"]["valid"] is False
    assert "reported in" in said
    assert not data_directories(scratch)


@needs_cgroup
def test_a_completed_run_whose_server_reported_an_error_ends_invalid(
    scratch: Path, cgroup: Path
) -> None:
    harness = Harness(scratch, given(scratch, cgroup), env={"FAKE_ERROR": "it broke"})
    code, said = harness.finish()
    assert code == Exit.INVALID, said
    assert harness.state() == {"state": "completed", "marker": None}
    assert "invalid, failing measured, errors" in said
    report = json.loads((harness.run_dir / "report.json").read_text())
    [errors] = [c for c in report["validity"]["checks"] if c["name"] == "errors"]
    assert (errors["status"], errors["detail"]) == (
        "failed",
        "reports at error level: server: it broke",
    )
    assert not data_directories(scratch)
