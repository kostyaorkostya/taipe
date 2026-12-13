from collections.abc import Callable
from pathlib import Path
from typing import NoReturn

from taipe_perf.cgroup import Cgroup
from taipe_perf.clock import Clock
from taipe_perf.collector import Collector
from taipe_perf.config import Toml
from taipe_perf.corpus import Corpus
from taipe_perf.driver import Driver
from taipe_perf.exit import Interrupted, RunFailed
from taipe_perf.reports import Report
from taipe_perf.rundir import RunDirectory, State
from taipe_perf.sample import Sampler
from taipe_perf.scenario import Scenario
from taipe_perf.tasks import Completion, Event, Kind, Marker, Progress, Schedule, Task


class Live:
    """A run under way: it samples every `EVERY` seconds, and once more at an interrupt, and
    starts and stops the tasks as its schedule says, a queries task's end being the driver's
    exit. A sample that runs late is followed by one at once, then by one every `EVERY` seconds.

    Each marker is a line of `markers.jsonl` naming by its `tick` the sample and scrape it was
    decided from, so the counters at a marker are those of that sample. The server's peak memory
    is reset as the markers decided from a sample are recorded, so that the peak a sample reads
    is the peak since the last marker.
    """

    EVERY = 1.0

    def __init__(
        self,
        scenario: Scenario,
        corpus: Corpus,
        cgroup: Cgroup,
        run_dir: RunDirectory,
        sampler: Sampler,
        collector: Path,
        credential: Path,
        bench: Path,
        driver_credential: Path,
        clock: Clock,
        say: Callable[[str], None],
    ) -> None:
        self.scenario = scenario
        self.corpus = corpus
        self.cgroup = cgroup
        self.run_dir = run_dir
        self.sampler = sampler
        self.clock = clock
        self.say = say
        self.origin = clock.monotonic()
        self.schedule = Schedule(
            scenario.tasks, corpus.entries, scenario.stop_after, scenario.no_progress
        )
        self.markers = run_dir.series(RunDirectory.MARKERS)
        self.recorded = 0
        self.tick = 0
        self.collector_binary = collector
        self.collector_credential = credential
        self.bench = bench
        self.driver_credential = driver_credential
        self.collector: Collector | None = None
        self.driver: Driver | None = None
        self.started: Report = {}
        self.topic = ""

    def now(self) -> float:
        return self.clock.monotonic() - self.origin

    def carry_out(self, started: Report, topic: str) -> None:
        """Runs the tasks until the schedule ends the run, `started` being the server's
        `starting` report and `topic` the id of the topic the tasks write and search.

        Raises `RunFailed` when the collector or the driver fails, or the run makes no progress,
        and `Interrupted` when a stop signal arrives, once it has recorded the marker of the
        interrupt.
        """
        self.started = started
        self.topic = topic
        self.say("running the tasks")
        due = self.clock.monotonic()
        while True:
            tick, now, progress = self.sample()
            if self.collector and (code := self.collector.exited()) is not None:
                self.fail(
                    RunFailed(
                        f"the collector exited with {code} before ingest completed"
                        + self.collector.said()
                    ),
                    self.schedule.abandon(),
                    tick,
                    now,
                )
            finished = []
            if self.driver and (code := self.driver.exited()) is not None:
                if code != 0:
                    self.fail(
                        RunFailed(f"the driver exited with {code}{self.driver.said()}"),
                        self.schedule.abandon(),
                        tick,
                        now,
                    )
                finished = [t.name for t in self.scenario.tasks if t.kind is Kind.QUERIES]
            events = self.schedule.step(now, progress, finished)
            if self.schedule.stalled:
                waited = "index" if Completion.INGEST in self.schedule.reached else "ingest"
                self.fail(
                    RunFailed(
                        f"no progress toward {waited} complete in {self.scenario.no_progress:g} s"
                    ),
                    events,
                    tick,
                    now,
                )
            self.record(events, tick, now)
            due = max(due + self.EVERY, self.clock.monotonic())
            try:
                with Interrupted.waiting():
                    if self.schedule.done:
                        return
                    self.clock.sleep(max(due - self.clock.monotonic(), 0.0))
            except Interrupted:
                tick, now, progress = self.sample()
                self.record(self.schedule.interrupt(now, progress), tick, now)
                raise

    def fail(self, failure: RunFailed, events: list[Event], tick: int, now: float) -> NoReturn:
        """Writes `failure` into the run's state, then records the events it leads to, and
        raises it: a run stopped at once or cut off from then on stays failed."""
        self.run_dir.fail(str(failure))
        self.record(events, tick, now)
        raise failure

    def sample(self) -> tuple[int, float, Progress | None]:
        """Samples the run at the next tick, and returns the tick, its time and the progress its
        scrape read."""
        tick, now = self.tick, self.now()
        progress = self.sampler.take(tick, now, self.schedule.active())
        self.tick += 1
        return tick, now, progress

    def record(self, events: list[Event], tick: int, now: float) -> None:
        """Records a marker for each event, at `tick`, and starts its task, or stops it unless
        the run has ended: `stop_tasks` then stops the tasks, as the run stops."""
        if not events:
            return
        reset = self.sampler.reset_peak()
        wall = self.clock.wall()
        for event in events:
            marker = {
                "seq": self.recorded,
                "marker": event.marker.value,
                "task": event.task.name if event.task else None,
                "tick": tick,
                "time": now,
                "wall": wall,
                "peak_reset": reset,
            }
            self.recorded += 1
            self.markers.append(marker)
            self.run_dir.marker = marker
            self.run_dir.write_state(State.RUNNING)
            if event.task and event.marker is Marker.TASK_START:
                self.start(event.task)
            elif event.task and event.marker is Marker.TASK_END:
                self.say(f"ended the task {event.task.name}")
                if not self.schedule.done:
                    self.end(event.task)

    def start(self, task: Task) -> None:
        if task.kind is Kind.COLLECTOR:
            config = self.run_dir.file(RunDirectory.COLLECTOR_CONFIG)
            config.write_text(
                Toml.render(
                    Collector.config(
                        self.started["fields"]["ingest"], self.collector_credential, self.corpus
                    )
                )
            )
            self.collector = Collector.start(
                self.collector_binary,
                config,
                self.cgroup.child(Cgroup.COLLECTOR),
                self.run_dir.file(RunDirectory.COLLECTOR_REPORTS),
            )
        elif task.kind is Kind.QUERIES:
            assert task.load is not None and self.scenario.queries is not None
            self.driver = Driver.start(
                self.bench,
                self.cgroup.child(Cgroup.DRIVER),
                self.run_dir.file(RunDirectory.PLAN),
                self.scenario.queries,
                self.run_dir.file(RunDirectory.REQUESTS),
                self.started["fields"]["query"],
                self.driver_credential,
                self.topic,
                task.load.pool,
            )
        self.say(f"started the task {task.name}")

    def end(self, task: Task) -> None:
        if task.kind is Kind.COLLECTOR and self.collector:
            collector, self.collector = self.collector, None
            collector.stop()
        elif task.kind is Kind.QUERIES and self.driver:
            driver, self.driver = self.driver, None
            driver.stop()

    def stop_tasks(self) -> None:
        """Stops the tasks still running, as the run stops: the collector in order, the driver
        at once.

        Raises `RunFailed` when one fails to stop, or the driver had failed: the collector's
        failure when both failed.
        """
        failure: RunFailed | None = None
        try:
            if self.collector:
                collector, self.collector = self.collector, None
                try:
                    collector.stop()
                except RunFailed as error:
                    failure = error
        finally:
            if self.driver:
                driver, self.driver = self.driver, None
                try:
                    driver.stop()
                except RunFailed as error:
                    failure = failure or error
        if failure:
            raise failure

    def after_stop(self) -> None:
        self.sampler.after_stop(self.tick, self.now())

    def close(self) -> None:
        self.markers.close()
        self.sampler.close()
