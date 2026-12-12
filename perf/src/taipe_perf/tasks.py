from dataclasses import dataclass
from enum import StrEnum
from typing import Self

from taipe_perf.metrics import Metrics, Scrape


class Completion(StrEnum):
    """What a run waits on: every entry the corpus gives stored, then indexed."""

    INGEST = "ingest"
    INDEX = "index"


@dataclass(frozen=True)
class Progress:
    """The ingest worker's and the indexer's counters, as one scrape read them."""

    ingested_entries: int
    ingested_line_bytes: int
    indexed_entries: int

    INGESTED_ENTRIES = "taipe_ingest_entries_total"
    INGESTED_LINE_BYTES = "taipe_ingest_line_bytes_total"
    INDEXED_ENTRIES = "taipe_index_entries_total"

    @classmethod
    def of(cls, metrics: Metrics) -> Self:
        return cls(
            ingested_entries=Scrape.total(metrics, cls.INGESTED_ENTRIES),
            ingested_line_bytes=Scrape.total(metrics, cls.INGESTED_LINE_BYTES),
            indexed_entries=Scrape.total(metrics, cls.INDEXED_ENTRIES),
        )


@dataclass(frozen=True)
class AtRun:
    """A task that starts as the run does."""

    def fires(self, now: float, progress: Progress, reached: set[Completion]) -> bool:
        return True


@dataclass(frozen=True)
class After:
    """A task that starts once ingest or indexing completes."""

    completion: Completion

    def fires(self, now: float, progress: Progress, reached: set[Completion]) -> bool:
        return self.completion in reached


@dataclass(frozen=True)
class Ingested:
    """A task that starts once the server has stored this many line bytes."""

    line_bytes: int

    def fires(self, now: float, progress: Progress, reached: set[Completion]) -> bool:
        return progress.ingested_line_bytes >= self.line_bytes


@dataclass(frozen=True)
class Elapsed:
    """A task that starts this many seconds after the run did."""

    seconds: float

    def fires(self, now: float, progress: Progress, reached: set[Completion]) -> bool:
        return now >= self.seconds


type Trigger = AtRun | After | Ingested | Elapsed


class Kind(StrEnum):
    """What a task runs. A collector task backfills the corpus and ends once ingest completes."""

    COLLECTOR = "collector"


@dataclass(frozen=True)
class Task:
    name: str
    kind: Kind
    start: Trigger


class Marker(StrEnum):
    TASK_START = "task-start"
    TASK_END = "task-end"
    INGEST = "ingest-complete"
    INDEX = "index-complete"
    INTERRUPT = "interrupt"
    NO_PROGRESS = "no-progress"


@dataclass(frozen=True)
class Event:
    """A marker the run records, with the task it is of; a task's start or end also has the task
    started or stopped."""

    marker: Marker
    task: Task | None = None


class Schedule:
    """Decides, from the time since the run started and the counters each scrape reads, when each
    task starts and ends, when ingest and indexing complete, and when the run ends.

    Ingest is complete once the entries the ingest worker committed reach the entries the corpus
    is expected to give, and indexing once the entries the indexer indexed do. The run ends at
    `stop_after`, a completion or a task's end, or, without one, once every task has ended. It
    ends stalled when, once a collector task has started, neither counter moves for
    `no_progress` seconds. A run that has not ended still waits on ingest or indexing, since a
    collector task ends at ingest complete and is the only kind of task.
    """

    def __init__(
        self, tasks: tuple[Task, ...], expected: int, stop_after: str | None, no_progress: float
    ) -> None:
        self.waiting = list(tasks)
        self.running: list[Task] = []
        self.expected = expected
        self.stop_after = stop_after
        self.no_progress = no_progress
        self.reached: set[Completion] = set()
        self.progress = Progress(0, 0, 0)
        self.progressed_at: float | None = None
        self.done = False
        self.stalled = False

    def active(self) -> list[str]:
        return [task.name for task in self.running]

    def step(self, now: float, progress: Progress | None) -> list[Event]:
        """Returns what happened by `now`, `progress` being what the latest scrape read, or
        `None` when it read nothing."""
        events = self.complete(now, progress)
        if Completion.INGEST in self.reached:
            for task in [task for task in self.running if task.kind is Kind.COLLECTOR]:
                events.append(self.end(task))
        if not self.done:
            for task in [
                t for t in self.waiting if t.start.fires(now, self.progress, self.reached)
            ]:
                self.waiting.remove(task)
                self.running.append(task)
                events.append(Event(Marker.TASK_START, task))
                if task.kind is Kind.COLLECTOR:
                    self.progressed_at = now
        if self.stop_after is None and not self.waiting and not self.running:
            self.done = True
        if (
            not self.done
            and self.progressed_at is not None
            and now - self.progressed_at >= self.no_progress
        ):
            events.append(Event(Marker.NO_PROGRESS))
            self.done = self.stalled = True
        if self.done:
            events.extend(self.end(task) for task in list(self.running))
        return events

    def complete(self, now: float, progress: Progress | None) -> list[Event]:
        """Returns the completions `progress` reaches."""
        events: list[Event] = []
        if progress is not None and progress != self.progress:
            self.progress = progress
            self.progressed_at = now
        for completion, count, marker in (
            (Completion.INGEST, self.progress.ingested_entries, Marker.INGEST),
            (Completion.INDEX, self.progress.indexed_entries, Marker.INDEX),
        ):
            if completion not in self.reached and count >= self.expected:
                self.reached.add(completion)
                events.append(Event(marker))
                self.done |= self.stop_after == completion
        return events

    def interrupt(self, now: float, progress: Progress | None) -> list[Event]:
        """Ends the run on an interrupt, and every task running, after the completions the
        interrupt's scrape reaches."""
        return [*self.complete(now, progress), Event(Marker.INTERRUPT), *self.abandon()]

    def abandon(self) -> list[Event]:
        """Ends the run and every task running."""
        self.done = True
        return [self.end(task) for task in list(self.running)]

    def end(self, task: Task) -> Event:
        self.running.remove(task)
        self.done |= self.stop_after == task.name
        return Event(Marker.TASK_END, task)
