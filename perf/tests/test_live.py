import json
import os
import select
import signal
import tomllib
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from support import corpus, fake_bench, fake_collector

from taipe_perf.cgroup import Cgroup
from taipe_perf.collector import Collector
from taipe_perf.corpus import Corpus
from taipe_perf.exit import Interrupted, RunFailed
from taipe_perf.live import Live
from taipe_perf.rundir import RunDirectory, State
from taipe_perf.scenario import Scenario
from taipe_perf.tasks import Progress

STARTED = {"fields": {"message": "starting", "ingest": "127.0.0.1:7420", "query": "127.0.0.1:7421"}}
TOPIC = "aa" * 16


class Clock:
    """Advances only as the run waits; `interrupt_at` makes that wait raise as a stop signal
    would, and `meanwhile` is what happens while the run waits. A run that waits more than
    `BOUND` times fails the test."""

    BOUND = 1000

    def __init__(
        self, interrupt_at: int | None = None, meanwhile: Callable[[], object] = lambda: None
    ) -> None:
        self.now = 100.0
        self.waits = 0
        self.interrupt_at = interrupt_at
        self.meanwhile = meanwhile

    def monotonic(self) -> float:
        return self.now

    def wall(self) -> float:
        return 1.8e9 + self.now

    def sleep(self, seconds: float) -> None:
        self.waits += 1
        assert self.waits <= self.BOUND, f"the run did not end within {self.BOUND} waits"
        if self.waits == self.interrupt_at:
            raise Interrupted
        self.meanwhile()
        self.now += seconds


class Sampler:
    """Returns the progress it is given for each tick in turn, the last one from then on, and
    sends the perf harness SIGINT as it samples `interrupt_at`; `slow` is a clock, a tick and the
    seconds that tick's sample takes."""

    def __init__(
        self,
        *progress: Progress | None,
        interrupt_at: int | None = None,
        slow: tuple[Clock, int, float] | None = None,
    ) -> None:
        self.progress = list(progress)
        self.interrupt_at = interrupt_at
        self.slow = slow
        self.taken: list[tuple[int, float, list[str]]] = []
        self.resets: list[int] = []
        self.stopped: list[int] = []

    def take(self, tick: int, now: float, tasks: list[str]) -> Progress | None:
        self.taken.append((tick, now, tasks))
        if tick == self.interrupt_at:
            os.kill(os.getpid(), signal.SIGINT)
        if self.slow and tick == self.slow[1]:
            self.slow[0].now += self.slow[2]
        return self.progress.pop(0) if len(self.progress) > 1 else self.progress[0]

    def reset_peak(self) -> bool:
        self.resets.append(self.taken[-1][0])
        return True

    def after_stop(self, tick: int, now: float) -> None:
        self.stopped.append(tick)

    def close(self) -> None:
        pass


MADE: list[Live] = []


@pytest.fixture(autouse=True)
def collectors_killed() -> Iterator[None]:
    yield
    while MADE:
        made = MADE.pop()
        for process in (made.collector, made.driver):
            if process:
                process.process.kill()
                process.process.wait(60)


def live(
    tmp_path: Path,
    sampler: Sampler,
    clock: Clock,
    run: str = 'stop_after = "index"\nno_progress = "3s"',
    tasks: str = "",
) -> tuple[Live, RunDirectory, list[str]]:
    table = tomllib.loads(
        '[corpus]\npath = "c"\nqueries = "q.jsonl"\n'
        '[[task]]\nname = "backfill"\nkind = "collector"\nstart = "run"\n'
        f'{tasks}[run]\ndata = "/d"\n{run}\n'
    )
    scenario = Scenario.parse(table, tmp_path / "s.toml", "00" * 32)
    cgroup = tmp_path / "cgroup"
    for child in (Cgroup.COLLECTOR, Cgroup.DRIVER):
        (cgroup / child).mkdir(parents=True)
        (cgroup / child / "cgroup.procs").write_text("")
    run_dir = RunDirectory.make(tmp_path / "run")
    said: list[str] = []
    made = Live(
        scenario,
        Corpus.open(corpus(tmp_path / "c")),
        Cgroup(cgroup),
        run_dir,
        sampler,  # type: ignore[arg-type]
        fake_collector(tmp_path / "taipe-collector"),
        tmp_path / "collector.credential",
        fake_bench(tmp_path / "taipe-bench"),
        tmp_path / "driver.credential",
        clock,
        said.append,
    )
    MADE.append(made)
    return made, run_dir, said


def lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def markers(run_dir: Path) -> list[tuple[int, str, str | None, int, float]]:
    return [
        (m["seq"], m["marker"], m["task"], m["tick"], m["time"])
        for m in lines(run_dir / "markers.jsonl")
    ]


def test_a_backfill_is_marked_from_its_start_to_index_complete(tmp_path: Path) -> None:
    sampler = Sampler(
        Progress(0, 0, 0), Progress(1, 100, 0), Progress(2, 208, 1), Progress(2, 208, 2)
    )
    clock = Clock()
    run, run_dir, said = live(tmp_path, sampler, clock)
    run.carry_out(STARTED, TOPIC)
    assert markers(run_dir.path) == [
        (0, "task-start", "backfill", 0, 0.0),
        (1, "ingest-complete", None, 2, 2.0),
        (2, "task-end", "backfill", 2, 2.0),
        (3, "index-complete", None, 3, 3.0),
    ]
    assert lines(run_dir.path / "markers.jsonl")[1]["wall"] == 1.8e9 + 102.0
    assert sampler.taken == [
        (0, 0.0, []),
        (1, 1.0, ["backfill"]),
        (2, 2.0, ["backfill"]),
        (3, 3.0, []),
    ]
    assert sampler.resets == [0, 2, 3]
    state = json.loads((run_dir.path / "state.json").read_text())
    assert state["state"] == "running"
    assert state["marker"]["seq"] == 3
    assert run_dir.marker == lines(run_dir.path / "markers.jsonl")[-1]
    collector = tomllib.loads((run_dir.path / "collector.toml").read_text())
    assert collector == {
        "server": "127.0.0.1:7420",
        "credential": str(tmp_path / "collector.credential"),
        "rescan": "1s",
        "log": {"format": "json"},
        "root": [
            {
                "name": "corpus",
                "path": str(tmp_path / "c" / "projects"),
                "harness": "claude-code-cli",
                "transcripts": ["**/*.jsonl"],
                "write_once": ["**/subagents/*.meta.json", "**/tool-results/*.txt"],
            }
        ],
    }
    reported = [r["fields"]["message"] for r in lines(run_dir.path / "collector.jsonl")]
    assert reported == ["connected", "stopping"]
    assert run.collector is None
    assert said == [
        "running the tasks",
        "started the task backfill",
        "ended the task backfill",
    ]
    run.after_stop()
    assert sampler.stopped == [4]
    run.close()


def errors_at_markers(run: Live) -> list[tuple[str, str | None]]:
    """Returns, filled in as the run records each marker, the marker and the error `state.json`
    names just before the marker is appended."""
    seen: list[tuple[str, str | None]] = []
    append = run.markers.append

    def appending(marker: dict) -> None:
        state = run.run_dir.file(RunDirectory.STATE)
        error = json.loads(state.read_text()).get("error") if state.exists() else None
        seen.append((marker["marker"], error))
        append(marker)

    run.markers.append = appending  # type: ignore[method-assign]
    return seen


def test_a_run_that_makes_no_progress_ends_stalled_and_leaves_its_tasks_to_the_stop(
    tmp_path: Path,
) -> None:
    sampler = Sampler(Progress(0, 0, 0), None, Progress(0, 0, 0))
    run, run_dir, _ = live(tmp_path, sampler, Clock())
    seen = errors_at_markers(run)
    with pytest.raises(RunFailed, match="no progress toward ingest complete in 3 s"):
        run.carry_out(STARTED, TOPIC)
    stalled = "no progress toward ingest complete in 3 s"
    assert seen == [("task-start", None), ("no-progress", stalled), ("task-end", stalled)]
    assert markers(run_dir.path) == [
        (0, "task-start", "backfill", 0, 0.0),
        (1, "no-progress", None, 3, 3.0),
        (2, "task-end", "backfill", 3, 3.0),
    ]
    assert run.collector is not None
    run.stop_tasks()
    assert run.collector is None
    reported = [r["fields"]["message"] for r in lines(run_dir.path / "collector.jsonl")]
    assert reported == ["connected", "stopping"]
    run.close()


def test_a_run_whose_ingest_completed_without_indexing_names_what_it_waited_on(
    tmp_path: Path,
) -> None:
    sampler = Sampler(Progress(0, 0, 0), Progress(2, 208, 1))
    run, _, _ = live(tmp_path, sampler, Clock())
    with pytest.raises(RunFailed, match="no progress toward index complete in 3 s"):
        run.carry_out(STARTED, TOPIC)
    run.close()


def test_a_collector_that_exits_before_ingest_completes_fails_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_COLLECTOR_EXIT", "3")
    clock = Clock(meanwhile=lambda: run.collector and run.collector.process.wait(60))
    run, run_dir, _ = live(tmp_path, Sampler(Progress(0, 0, 0)), clock)
    seen = errors_at_markers(run)
    with pytest.raises(RunFailed, match="the collector exited with 3 before ingest completed"):
        run.carry_out(STARTED, TOPIC)
    assert seen[-1] == (
        "task-end",
        "the collector exited with 3 before ingest completed: connected (see collector.jsonl)",
    )
    assert [m[1:3] for m in markers(run_dir.path)] == [
        ("task-start", "backfill"),
        ("task-end", "backfill"),
    ]
    with pytest.raises(RunFailed, match="the collector stopped with 3"):
        run.stop_tasks()
    run.close()


def test_an_interrupt_is_marked_with_the_tasks_it_ends(tmp_path: Path) -> None:
    sampler = Sampler(Progress(0, 0, 0), Progress(1, 100, 0))
    run, run_dir, _ = live(tmp_path, sampler, Clock(interrupt_at=2))
    with pytest.raises(Interrupted):
        run.carry_out(STARTED, TOPIC)
    assert markers(run_dir.path) == [
        (0, "task-start", "backfill", 0, 0.0),
        (1, "interrupt", None, 2, 1.0),
        (2, "task-end", "backfill", 2, 1.0),
    ]
    assert sampler.taken[-1] == (2, 1.0, ["backfill"])
    assert run.collector is not None
    run.stop_tasks()
    run.after_stop()
    assert sampler.stopped == [3]
    run.close()


def test_the_completions_an_interrupts_scrape_reads_are_marked_before_it(tmp_path: Path) -> None:
    sampler = Sampler(Progress(0, 0, 0), Progress(2, 208, 0))
    run, run_dir, _ = live(tmp_path, sampler, Clock(interrupt_at=1))
    with pytest.raises(Interrupted):
        run.carry_out(STARTED, TOPIC)
    assert markers(run_dir.path) == [
        (0, "task-start", "backfill", 0, 0.0),
        (1, "ingest-complete", None, 1, 0.0),
        (2, "interrupt", None, 1, 0.0),
        (3, "task-end", "backfill", 1, 0.0),
    ]
    run.stop_tasks()
    run.close()


def test_an_interrupt_taken_in_the_tick_the_run_ends_is_marked(tmp_path: Path) -> None:
    sampler = Sampler(Progress(0, 0, 0), Progress(2, 208, 2), interrupt_at=1)
    with Interrupted.held():
        run, run_dir, _ = live(tmp_path, sampler, Clock())
        with pytest.raises(Interrupted):
            run.carry_out(STARTED, TOPIC)
    assert [m[1:4] for m in markers(run_dir.path)] == [
        ("task-start", "backfill", 0),
        ("ingest-complete", None, 1),
        ("index-complete", None, 1),
        ("task-end", "backfill", 1),
        ("interrupt", None, 2),
    ]
    run.stop_tasks()
    run.close()


def test_a_tick_that_overruns_is_followed_by_one_tick_at_once_and_then_one_a_second(
    tmp_path: Path,
) -> None:
    clock = Clock(interrupt_at=4)
    sampler = Sampler(Progress(0, 0, 0), slow=(clock, 1, 5.0))
    run, _, _ = live(tmp_path, sampler, clock, 'stop_after = "index"\nno_progress = "1h"')
    with pytest.raises(Interrupted):
        run.carry_out(STARTED, TOPIC)
    assert [now for _, now, _ in sampler.taken] == [0.0, 1.0, 6.0, 7.0, 7.0]
    run.stop_tasks()
    run.close()


def test_times_count_from_before_the_server_starts(tmp_path: Path) -> None:
    clock = Clock()
    sampler = Sampler(Progress(0, 0, 0), Progress(2, 208, 2))
    run, run_dir, _ = live(tmp_path, sampler, clock)
    clock.now += 7.0
    run.carry_out(STARTED, TOPIC)
    assert [now for _, now, _ in sampler.taken] == [7.0, 8.0]
    assert markers(run_dir.path)[0][4] == 7.0
    run.close()


def test_a_collector_that_stops_with_a_failure_fails_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_COLLECTOR_STOP", "4")
    run, _, _ = live(tmp_path, Sampler(Progress(0, 0, 0), Progress(2, 208, 0)), Clock())
    with pytest.raises(RunFailed, match="the collector stopped with 4"):
        run.carry_out(STARTED, TOPIC)
    run.close()


def test_a_collector_that_does_not_stop_in_time_fails_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_COLLECTOR_STOP", "never")
    monkeypatch.setattr(Collector, "STOP_WAIT", 0.2)
    started: list[Collector] = []
    clock = Clock(meanwhile=lambda: run.collector and started.append(run.collector))
    run, _, _ = live(tmp_path, Sampler(Progress(0, 0, 0), Progress(2, 208, 0)), clock)
    try:
        with pytest.raises(RunFailed, match="the collector did not stop in time"):
            run.carry_out(STARTED, TOPIC)
    finally:
        started[0].process.kill()
        started[0].process.wait(60)
    run.close()


SEARCH = (
    '[[task]]\nname = "search"\nkind = "queries"\nstart = { after = "index" }\nduration = "1s"\n'
    'arrival = "constant"\nrate = 1\nmix = { span = 1 }\nseed = 1\n'
)
SEARCHED = 'stop_after = "search"\nno_progress = "3s"'


def waits_for_the_driver(run: list[Live]) -> Clock:
    """Returns a clock that, as the run waits, waits for the driver started to exit."""
    return Clock(meanwhile=lambda: run[0].driver and run[0].driver.process.wait(60))


def test_a_queries_task_drives_its_plan_and_ends_once_the_driver_has(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_BENCH_ARGS", str(tmp_path / "args.json"))
    sampler = Sampler(Progress(0, 0, 0), Progress(2, 208, 2))
    made: list[Live] = []
    run, run_dir, said = live(tmp_path, sampler, waits_for_the_driver(made), SEARCHED, SEARCH)
    made.append(run)
    run.carry_out(STARTED, TOPIC)
    assert [m[1:4] for m in markers(run_dir.path)] == [
        ("task-start", "backfill", 0),
        ("ingest-complete", None, 1),
        ("index-complete", None, 1),
        ("task-end", "backfill", 1),
        ("task-start", "search", 1),
        ("task-end", "search", 2),
    ]
    assert json.loads((tmp_path / "args.json").read_text()) == [
        "drive",
        str(run_dir.path / "plan.jsonl"),
        str(tmp_path / "q.jsonl"),
        str(run_dir.path / "requests.jsonl"),
        "--server",
        "127.0.0.1:7421",
        "--credential",
        str(tmp_path / "driver.credential"),
        "--topic",
        TOPIC,
        "--pool",
        "1",
    ]
    assert (tmp_path / "cgroup" / "driver" / "cgroup.procs").read_text().strip() == "0"
    assert said[-2:] == ["started the task search", "ended the task search"]
    run.stop_tasks()
    assert run.driver is None
    run.close()


def test_a_driver_that_exits_with_a_failure_fails_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_BENCH_ARGS", str(tmp_path / "args.json"))
    monkeypatch.setenv("FAKE_BENCH", "3")
    sampler = Sampler(Progress(0, 0, 0), Progress(2, 208, 2))
    made: list[Live] = []
    run, run_dir, _ = live(tmp_path, sampler, waits_for_the_driver(made), SEARCHED, SEARCH)
    made.append(run)
    seen = errors_at_markers(run)
    with pytest.raises(RunFailed, match="the driver exited with 3: drive failed"):
        run.carry_out(STARTED, TOPIC)
    assert [m[1:3] for m in markers(run_dir.path)][-1] == ("task-end", "search")
    assert seen[-1] == ("task-end", "the driver exited with 3: drive failed")
    run.close()


def test_an_interrupt_kills_the_driver_and_keeps_what_it_recorded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_BENCH_ARGS", str(tmp_path / "args.json"))
    monkeypatch.setenv("FAKE_BENCH", "never")
    sampler = Sampler(Progress(0, 0, 0), Progress(2, 208, 2))
    driving: list[bytes] = []

    def wait_for_driving() -> None:
        if run.driver and not driving:
            stderr = run.driver.process.stderr
            assert stderr is not None
            assert select.select([stderr], [], [], 60)[0], "the driver never started driving"
            driving.append(stderr.readline())

    clock = Clock(interrupt_at=3, meanwhile=wait_for_driving)
    run, run_dir, _ = live(tmp_path, sampler, clock, SEARCHED, SEARCH)
    with pytest.raises(Interrupted):
        run.carry_out(STARTED, TOPIC)
    assert [m[1:3] for m in markers(run_dir.path)][-2:] == [
        ("interrupt", None),
        ("task-end", "search"),
    ]
    assert driving == [b"driving\n"]
    driver = run.driver
    assert driver is not None
    run.stop_tasks()
    assert run.driver is None
    assert driver.process.returncode == -signal.SIGKILL
    assert lines(run_dir.path / "requests.jsonl") == [{"line": 1}]
    run.close()


class Failing:
    """A task's process whose stop fails with `error`."""

    def __init__(self, error: str) -> None:
        self.error = error
        self.stopped = False

    def stop(self) -> None:
        self.stopped = True
        raise RunFailed(self.error)


def test_tasks_that_both_fail_to_stop_fail_the_run_by_the_collectors_failure(
    tmp_path: Path,
) -> None:
    run, _, _ = live(tmp_path, Sampler(Progress(0, 0, 0)), Clock())
    collector, driver = Failing("the collector stopped with 3"), Failing("the driver exited with 4")
    run.collector, run.driver = collector, driver  # type: ignore[assignment]
    with pytest.raises(RunFailed, match="the collector stopped with 3"):
        run.stop_tasks()
    assert driver.stopped
    assert (run.collector, run.driver) == (None, None)
    run.close()


def test_a_run_that_fails_twice_keeps_its_first_failure(tmp_path: Path) -> None:
    run_dir = RunDirectory.make(tmp_path / "run")
    run_dir.fail("the collector stopped with 3")
    run_dir.fail("the driver exited with 4")
    state = json.loads(run_dir.file(RunDirectory.STATE).read_text())
    assert (state["state"], state["error"]) == ("running", "the collector stopped with 3")
    run_dir.write_state(State.STOPPED_EARLY, at_once=True)
    state = json.loads(run_dir.file(RunDirectory.STATE).read_text())
    assert state == {
        "state": "stopped_early",
        "marker": None,
        "error": "the collector stopped with 3",
        "at_once": True,
    }
    run_dir.release()
