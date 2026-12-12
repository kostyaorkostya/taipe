import pytest

from taipe_perf.tasks import (
    After,
    AtRun,
    Completion,
    Elapsed,
    Event,
    Ingested,
    Kind,
    Marker,
    Progress,
    Schedule,
    Task,
)

BACKFILL = Task("backfill", Kind.COLLECTOR, AtRun())


def at(ingested: int, indexed: int, line_bytes: int = 0) -> Progress:
    return Progress(
        ingested_entries=ingested, ingested_line_bytes=line_bytes, indexed_entries=indexed
    )


def test_a_backfill_starts_with_the_run_and_ends_once_ingest_completes() -> None:
    schedule = Schedule((BACKFILL,), 97, "index", 60.0)
    assert schedule.step(0.0, at(0, 0)) == [Event(Marker.TASK_START, BACKFILL)]
    assert schedule.active() == ["backfill"]
    assert schedule.step(1.0, at(50, 10)) == []
    assert schedule.step(2.0, at(97, 40)) == [
        Event(Marker.INGEST),
        Event(Marker.TASK_END, BACKFILL),
    ]
    assert schedule.active() == []
    assert not schedule.done
    assert schedule.step(3.0, at(97, 96)) == []
    assert schedule.step(4.0, at(97, 97)) == [Event(Marker.INDEX)]
    assert schedule.done
    assert not schedule.stalled


def test_ingest_and_indexing_that_complete_in_one_scrape_are_marked_in_order() -> None:
    schedule = Schedule((BACKFILL,), 97, "index", 60.0)
    schedule.step(0.0, at(0, 0))
    assert schedule.step(1.0, at(97, 97)) == [
        Event(Marker.INGEST),
        Event(Marker.INDEX),
        Event(Marker.TASK_END, BACKFILL),
    ]
    assert schedule.done


def test_counters_past_the_expected_entries_complete_too() -> None:
    schedule = Schedule((BACKFILL,), 10, "index", 60.0)
    schedule.step(0.0, at(0, 0))
    assert schedule.step(1.0, at(12, 11)) == [
        Event(Marker.INGEST),
        Event(Marker.INDEX),
        Event(Marker.TASK_END, BACKFILL),
    ]


def test_a_run_stopped_after_ingest_ends_with_its_completion() -> None:
    schedule = Schedule((BACKFILL,), 10, "ingest", 60.0)
    schedule.step(0.0, at(0, 0))
    assert schedule.step(1.0, at(10, 2)) == [
        Event(Marker.INGEST),
        Event(Marker.TASK_END, BACKFILL),
    ]
    assert schedule.done


def test_a_run_stopped_after_a_task_ends_with_that_task() -> None:
    schedule = Schedule((BACKFILL,), 10, "backfill", 60.0)
    schedule.step(0.0, at(0, 0))
    schedule.step(1.0, at(10, 2))
    assert schedule.done


def test_a_run_with_no_stop_ends_once_every_task_has_ended() -> None:
    schedule = Schedule((BACKFILL,), 10, None, 60.0)
    schedule.step(0.0, at(0, 0))
    assert not schedule.done
    schedule.step(1.0, at(10, 0))
    assert schedule.done


def test_a_run_without_tasks_ends_at_once() -> None:
    schedule = Schedule((), 10, None, 60.0)
    assert schedule.step(0.0, None) == []
    assert schedule.done


def test_a_corpus_that_gives_no_entries_completes_at_once() -> None:
    schedule = Schedule((BACKFILL,), 0, "index", 60.0)
    assert schedule.step(0.0, at(0, 0)) == [Event(Marker.INGEST), Event(Marker.INDEX)]
    assert schedule.done


def test_a_task_that_starts_after_a_set_time_waits_for_it() -> None:
    late = Task("late", Kind.COLLECTOR, Elapsed(30.0))
    schedule = Schedule((late,), 10, "index", 60.0)
    assert schedule.step(0.0, at(0, 0)) == []
    assert schedule.step(29.9, at(0, 0)) == []
    assert schedule.step(30.0, at(0, 0)) == [Event(Marker.TASK_START, late)]


def test_a_scrape_that_read_nothing_keeps_the_last_counters() -> None:
    schedule = Schedule((BACKFILL,), 10, "index", 60.0)
    schedule.step(0.0, at(0, 0))
    schedule.step(1.0, at(10, 4))
    assert schedule.step(2.0, None) == []
    assert schedule.progress == at(10, 4)


@pytest.mark.parametrize(
    ("trigger", "now", "progress", "reached", "fires"),
    [
        (AtRun(), 0.0, at(0, 0), set(), True),
        (After(Completion.INGEST), 9.0, at(9, 0), set(), False),
        (After(Completion.INGEST), 9.0, at(9, 0), {Completion.INGEST}, True),
        (After(Completion.INDEX), 9.0, at(9, 0), {Completion.INGEST}, False),
        (After(Completion.INDEX), 9.0, at(9, 9), {Completion.INGEST, Completion.INDEX}, True),
        (Ingested(1000), 9.0, at(9, 0, line_bytes=999), set(), False),
        (Ingested(1000), 9.0, at(9, 0, line_bytes=1000), set(), True),
        (Elapsed(10.0), 9.0, at(0, 0), set(), False),
        (Elapsed(10.0), 10.0, at(0, 0), set(), True),
    ],
)
def test_a_trigger_fires_once_its_condition_holds(
    trigger: AtRun | After | Ingested | Elapsed,
    now: float,
    progress: Progress,
    reached: set[Completion],
    fires: bool,
) -> None:
    assert trigger.fires(now, progress, reached) is fires


def test_a_run_whose_counters_stand_still_for_the_set_time_ends_stalled() -> None:
    schedule = Schedule((BACKFILL,), 10, "index", 5.0)
    schedule.step(0.0, at(0, 0))
    assert schedule.step(4.9, at(0, 0)) == []
    assert schedule.step(5.0, None) == [
        Event(Marker.NO_PROGRESS),
        Event(Marker.TASK_END, BACKFILL),
    ]
    assert schedule.done
    assert schedule.stalled


def test_each_move_of_a_counter_is_progress() -> None:
    schedule = Schedule((BACKFILL,), 10, "index", 5.0)
    schedule.step(0.0, at(0, 0))
    schedule.step(4.0, at(3, 0))
    assert schedule.step(8.0, at(3, 0)) == []
    schedule.step(8.5, at(3, 0, line_bytes=7))
    schedule.step(12.0, at(10, 1))
    assert schedule.step(16.9, at(10, 1)) == []
    assert schedule.step(17.0, at(10, 1)) == [Event(Marker.NO_PROGRESS)]
    assert schedule.stalled


def test_no_progress_is_counted_only_once_the_backfill_has_started() -> None:
    late = Task("late", Kind.COLLECTOR, Elapsed(100.0))
    schedule = Schedule((late,), 10, "index", 5.0)
    assert schedule.step(0.0, at(0, 0)) == []
    assert schedule.step(99.0, at(0, 0)) == []
    assert schedule.step(100.0, at(0, 0)) == [Event(Marker.TASK_START, late)]
    assert schedule.step(104.0, at(0, 0)) == []
    assert schedule.step(105.0, at(0, 0))[0] == Event(Marker.NO_PROGRESS)


def test_an_interrupt_is_marked_after_the_completions_its_scrape_reaches() -> None:
    schedule = Schedule((BACKFILL,), 10, "index", 60.0)
    schedule.step(0.0, at(0, 0))
    assert schedule.interrupt(1.0, at(10, 3)) == [
        Event(Marker.INGEST),
        Event(Marker.INTERRUPT),
        Event(Marker.TASK_END, BACKFILL),
    ]


def test_an_interrupt_ends_the_run_and_every_task_running() -> None:
    schedule = Schedule((BACKFILL,), 10, "index", 60.0)
    schedule.step(0.0, at(0, 0))
    assert schedule.interrupt(1.0, None) == [
        Event(Marker.INTERRUPT),
        Event(Marker.TASK_END, BACKFILL),
    ]
    assert schedule.done
    assert schedule.active() == []


SEARCH = Task("search", Kind.QUERIES, After(Completion.INDEX))


def test_a_queries_task_runs_until_its_work_is_told_finished() -> None:
    schedule = Schedule((BACKFILL, SEARCH), 10, "search", 5.0)
    schedule.step(0.0, at(0, 0))
    assert schedule.step(1.0, at(10, 10)) == [
        Event(Marker.INGEST),
        Event(Marker.INDEX),
        Event(Marker.TASK_END, BACKFILL),
        Event(Marker.TASK_START, SEARCH),
    ]
    assert schedule.step(2.0, at(10, 10), ["backfill"]) == []
    assert schedule.active() == ["search"]
    assert not schedule.done
    assert schedule.step(3.0, at(10, 10), ["search"]) == [Event(Marker.TASK_END, SEARCH)]
    assert schedule.done


def test_no_progress_is_not_counted_once_indexing_is_complete() -> None:
    schedule = Schedule((BACKFILL, SEARCH), 10, "search", 5.0)
    schedule.step(0.0, at(0, 0))
    schedule.step(1.0, at(10, 10))
    assert schedule.step(60.0, at(10, 10)) == []
    assert not schedule.stalled


def test_a_queries_task_during_ingest_leaves_no_progress_counted_until_index_complete() -> None:
    during = Task("search", Kind.QUERIES, AtRun())
    schedule = Schedule((BACKFILL, during), 10, None, 5.0)
    schedule.step(0.0, at(0, 0))
    schedule.step(1.0, at(10, 4))
    assert schedule.step(6.0, at(10, 4))[0] == Event(Marker.NO_PROGRESS)
    assert schedule.stalled


def test_a_run_with_no_stop_waits_for_its_queries_task_past_index_complete() -> None:
    schedule = Schedule((BACKFILL, SEARCH), 10, None, 5.0)
    schedule.step(0.0, at(0, 0))
    schedule.step(1.0, at(10, 10))
    assert not schedule.done
    assert schedule.step(2.0, None, ["search"]) == [Event(Marker.TASK_END, SEARCH)]
    assert schedule.done
