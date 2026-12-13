import json
import shutil
from pathlib import Path
from typing import Any

import pytest
from test_report import unclassed

from taipe_perf.report import Percentiles, Recorded, RunReport, Summary, Text

FIXTURES = Path(__file__).parent / "fixtures"

SEARCH = {
    "name": "search",
    "kind": "queries",
    "start": "run",
    "duration": "3s",
    "warmup": "1s",
    "arrival": "constant",
    "rate": 2,
    "mix": {"span": 1},
    "seed": 1,
}
QUERIES = [
    {"id": 1, "tags": ["span", "len:5-8", "hits:1-40"], "hits": 3, "limit": 20},
    {"id": 2, "tags": ["span", "len:9-16", "hits:41+"], "hits": 70, "limit": 40},
    {"id": 3, "tags": ["absent", "len:5-8", "hits:0"], "hits": 0, "limit": 20},
]


def marker(seq: int, name: str, task: str | None, tick: int) -> dict[str, Any]:
    return {
        "seq": seq,
        "marker": name,
        "task": task,
        "tick": tick,
        "time": float(tick),
        "wall": 1.8e9 + tick,
        "peak_reset": True,
    }


DURING = [
    marker(0, "task-start", "backfill", 0),
    marker(1, "task-start", "search", 0),
    marker(2, "ingest-complete", None, 2),
    marker(3, "index-complete", None, 2),
    marker(4, "task-end", "backfill", 2),
    marker(5, "task-end", "search", 3),
]
AFTER = [
    marker(0, "task-start", "backfill", 0),
    marker(1, "ingest-complete", None, 2),
    marker(2, "task-end", "backfill", 2),
    marker(3, "index-complete", None, 2),
    marker(4, "task-start", "search", 2),
    marker(5, "task-end", "search", 3),
]


def request(
    at: float,
    query: int,
    sent: float | None = None,
    answered: float | None = None,
    outcome: str = "answered",
    hits: int | None = None,
) -> dict[str, Any]:
    sent = at if sent is None else sent
    return {
        "line": 0,
        "at": at,
        "query": query,
        "connection": "fresh",
        "sent": sent,
        "connected": sent + 0.001,
        "answered": sent + 0.1 if answered is None else answered,
        "outcome": outcome,
        "hits": hits if outcome == "answered" else None,
        "error": None,
    }


def run_dir(
    tmp_path: Path,
    requests: list[dict[str, Any]] | None,
    markers: list[dict[str, Any]] = DURING,
    task: dict[str, Any] = SEARCH,
    state: str = "completed",
    unrecorded: tuple[float, ...] = (),
) -> Path:
    path = Path(shutil.copytree(FIXTURES / "complete", tmp_path / "run"))
    manifest = json.loads((path / "manifest.json").read_text())
    manifest["scenario"]["table"]["task"].append(task)
    manifest["scenario"]["table"]["corpus"]["queries"] = "queries.jsonl"
    manifest["query_set"] = {"path": "/q", "sha256": "cd" * 32, "queries": QUERIES}
    (path / "manifest.json").write_text(json.dumps(manifest))
    (path / "markers.jsonl").write_text("".join(json.dumps(m) + "\n" for m in markers))
    (path / "state.json").write_text(json.dumps({"state": state, "marker": markers[-1]}))
    if requests is not None:
        planned = [{"at": r["at"], "query": r["query"], "connection": "fresh"} for r in requests]
        planned += [{"at": at, "query": 1, "connection": "fresh"} for at in unrecorded]
        planned.sort(key=lambda line: line["at"])
        for record in requests:
            record["line"] = 1 + next(n for n, p in enumerate(planned) if p["at"] == record["at"])
        (path / "plan.jsonl").write_text("".join(json.dumps(p) + "\n" for p in planned))
        lines = "".join(json.dumps(r) + "\n" for r in requests)
        (path / "requests.jsonl").write_text(lines)
    return path


def report_of(path: Path) -> dict[str, Any]:
    return RunReport.of(Recorded.read(path))


def check(report: dict[str, Any], name: str) -> dict[str, Any]:
    [found] = [c for c in report["validity"]["checks"] if c["name"] == name]
    return found


def values(numbers: dict[str, Any] | None) -> dict[str, Any] | None:
    if numbers is None:
        return None
    return {name: number["value"] for name, number in numbers.items()}


@pytest.mark.parametrize(
    ("seconds", "expected"),
    [
        (
            [float(n) for n in range(100, 0, -1)],
            {"p50": 50.0, "p90": 90.0, "p99": 99.0, "max": 100.0},
        ),
        ([float(n) for n in range(1, 11)], {"p50": 5.0, "p90": 9.0, "p99": 10.0, "max": 10.0}),
        ([0.5], {"p50": 0.5, "p90": 0.5, "p99": 0.5, "max": 0.5}),
        ([0.3, 0.1], {"p50": 0.1, "p90": 0.3, "p99": 0.3, "max": 0.3}),
    ],
)
def test_percentiles_are_taken_by_nearest_rank(
    seconds: list[float], expected: dict[str, float]
) -> None:
    percentiles = Percentiles.of(seconds)
    assert values(percentiles) == expected
    assert percentiles is not None
    assert {p["class"] for p in percentiles.values()} == {"timing"}
    assert {p["unit"] for p in percentiles.values()} == {"seconds"}


def test_no_seconds_have_no_percentiles() -> None:
    assert Percentiles.of([]) is None


def test_latency_counts_from_the_planned_time_and_service_time_from_the_sending(
    tmp_path: Path,
) -> None:
    requests = [
        request(0.0, 1, answered=0.5, hits=3),
        request(1.0, 1, sent=1.25, answered=1.5, hits=3),
        request(1.5, 2, sent=1.5, answered=1.7, hits=40),
        request(2.5, 3, sent=2.6, answered=2.75, hits=0),
        request(2.6, 2, outcome="busy"),
        request(3.5, 1, answered=3.6, hits=3),
    ]
    first, second = report_of(run_dir(tmp_path, requests))["intervals"]
    queries = first["queries"]
    assert queries["planned"]["value"] == 3
    assert queries["recorded"]["value"] == 3
    assert queries["answered"]["value"] == 2
    assert values(queries["latency"]) == pytest.approx(
        {"p50": 0.2, "p90": 0.5, "p99": 0.5, "max": 0.5}
    )
    assert values(queries["service"]) == pytest.approx(
        {"p50": 0.2, "p90": 0.25, "p99": 0.25, "max": 0.25}
    )
    assert set(queries["tags"]) == {"span", "len:5-8", "len:9-16", "hits:1-40", "hits:41+"}
    assert values(queries["tags"]["len:9-16"]["latency"]) == pytest.approx(
        {"p50": 0.2, "p90": 0.2, "p99": 0.2, "max": 0.2}
    )
    assert queries["tags"]["span"]["answered"]["value"] == 2
    assert first["pointers"]["query_tags"] == ["hits:1-40", "len:5-8", "span"]
    assert second["queries"]["planned"]["value"] == 2
    assert values(second["queries"]["latency"]) == pytest.approx(
        {"p50": 0.25, "p90": 0.25, "p99": 0.25, "max": 0.25}
    )
    assert values(second["queries"]["service"]) == pytest.approx(
        {"p50": 0.15, "p90": 0.15, "p99": 0.15, "max": 0.15}
    )


def test_an_interval_without_requests_has_no_query_numbers(tmp_path: Path) -> None:
    intervals = report_of(run_dir(tmp_path, [request(2.5, 1, hits=3)]))["intervals"]
    assert intervals[0]["queries"] is None
    assert intervals[1]["queries"]["answered"]["value"] == 1


def test_a_run_without_a_queries_task_has_no_query_numbers(tmp_path: Path) -> None:
    path = Path(shutil.copytree(FIXTURES / "complete", tmp_path / "run"))
    report = report_of(path)
    assert [i["queries"] for i in report["intervals"]] == [None, None]
    assert report["validity"]["query_load"] == []
    assert check(report, "queries")["status"] == "not_made"
    assert check(report, "queries")["detail"] == "the run has no queries task"
    assert check(report, "hits")["detail"] == "the run has no queries task"


def test_what_came_of_each_request_is_stated_as_its_share(tmp_path: Path) -> None:
    requests = [
        request(0.0, 1, hits=3),
        request(0.5, 3, hits=0),
        request(1.0, 1, outcome="busy"),
        request(1.5, 2, outcome="deadline"),
        request(2.0, 2, outcome="closed"),
        request(2.5, 1, hits=3),
    ]
    report = report_of(run_dir(tmp_path, requests))
    queries = check(report, "queries")
    assert queries["status"] == "passed"
    assert queries["requests"]["value"] == 6
    assert {name: o["requests"]["value"] for name, o in queries["outcomes"].items()} == {
        "busy": 1,
        "closed": 1,
        "deadline": 1,
        "empty": 1,
        "found": 2,
    }
    assert queries["outcomes"]["found"]["share"]["value"] == pytest.approx(1 / 3)
    assert queries["detail"] == "6 requests: 1 busy, 1 closed, 1 deadline, 1 empty, 2 found"
    assert report["validity"]["valid"] is True


@pytest.mark.parametrize(
    ("outcomes", "detail"),
    [
        (["busy", "failed"], "no request of 2 was answered: 1 busy, 1 failed"),
        (
            ["answered", "denied"],
            "requests came to outcomes no load causes, denied: 1 denied, 1 found",
        ),
        (
            ["answered", "invalid", "stale", "ambiguous"],
            (
                "requests came to outcomes no load causes, ambiguous, invalid, stale: "
                "1 ambiguous, 1 found, 1 invalid, 1 stale"
            ),
        ),
    ],
)
def test_a_run_whose_requests_none_answered_or_some_came_to_no_load_outcome_is_invalid(
    tmp_path: Path, outcomes: list[str], detail: str
) -> None:
    requests = [request(0.5 * n, 1, outcome=o, hits=3) for n, o in enumerate(outcomes)]
    report = report_of(run_dir(tmp_path, requests))
    assert check(report, "queries")["status"] == "failed"
    assert check(report, "queries")["detail"] == detail
    assert report["validity"]["valid"] is False


def test_every_load_outcome_leaves_a_run_valid(tmp_path: Path) -> None:
    outcomes = [
        "answered",
        "busy",
        "deadline",
        "unavailable",
        "closed",
        "turned_away",
        "failed",
        "ended",
    ]
    requests = [request(0.25 * n, 1, outcome=o, hits=0) for n, o in enumerate(outcomes)]
    report = report_of(run_dir(tmp_path, requests))
    assert check(report, "queries")["status"] == "passed"
    assert report["validity"]["valid"] is True


def test_not_indexed_is_load_before_index_complete_and_wrong_after_it(tmp_path: Path) -> None:
    before = [request(0.5, 1, hits=3), request(1.0, 1, outcome="not_indexed")]
    report = report_of(run_dir(tmp_path / "before", before))
    assert check(report, "queries")["status"] == "passed"
    after = [request(0.5, 1, hits=3), request(2.5, 1, sent=3.0, outcome="not_indexed")]
    report = report_of(run_dir(tmp_path / "after", after))
    assert check(report, "queries")["status"] == "failed"
    assert check(report, "queries")["detail"].startswith(
        "requests came to outcomes no load causes, not_indexed:"
    )


def test_a_queries_task_that_never_started_is_not_checked(tmp_path: Path) -> None:
    markers = [m for m in DURING if m["task"] != "search"]
    report = report_of(run_dir(tmp_path, None, markers))
    for name in ("queries", "hits"):
        assert check(report, name)["status"] == "not_made"
        assert check(report, name)["detail"] == "the queries task did not start"
    assert report["validity"]["query_load"] == []


def test_a_run_that_recorded_no_request_fails_unless_it_stopped_early(tmp_path: Path) -> None:
    report = report_of(run_dir(tmp_path / "completed", None))
    assert check(report, "queries")["status"] == "failed"
    assert check(report, "queries")["detail"] == "the queries task recorded no request"
    assert check(report, "hits")["status"] == "failed"
    stopped = report_of(run_dir(tmp_path / "stopped", None, state="stopped_early"))
    assert check(stopped, "queries")["status"] == "not_made"
    assert check(stopped, "queries")["detail"] == "the run stopped before a request was recorded"


def test_requests_answered_after_index_complete_return_what_their_queries_predict(
    tmp_path: Path,
) -> None:
    requests = [request(0.5, 1, hits=3), request(1.0, 2, hits=40), request(1.5, 3, hits=0)]
    report = report_of(run_dir(tmp_path, requests, AFTER))
    hits = check(report, "hits")
    assert hits["status"] == "passed"
    assert values({k: hits[k] for k in ("after_index", "before_index", "differing", "over")}) == {
        "after_index": 3,
        "before_index": 0,
        "differing": 0,
        "over": 0,
    }
    assert hits["after_index"]["class"] == "timing"
    assert hits["before_index"]["class"] == "timing"
    assert hits["differing"]["class"] == "deterministic"
    assert hits["over"]["class"] == "deterministic"


@pytest.mark.parametrize(("query", "hits"), [(1, 2), (2, 70), (3, 1)])
def test_a_request_after_index_complete_with_other_hits_than_predicted_is_invalid(
    tmp_path: Path, query: int, hits: int
) -> None:
    requests = [request(0.5, 1, hits=3), request(1.0, query, hits=hits)]
    report = report_of(run_dir(tmp_path, requests, AFTER))
    found = check(report, "hits")
    assert found["status"] == "failed"
    assert found["differing"]["value"] == 1
    assert found["detail"].endswith(f"; queries {query}")
    assert report["validity"]["valid"] is False


def test_a_request_before_index_complete_may_return_fewer_hits_never_more(
    tmp_path: Path,
) -> None:
    fewer = [request(0.5, 1, hits=0), request(1.0, 2, hits=12)]
    report = report_of(run_dir(tmp_path / "fewer", fewer))
    assert check(report, "hits")["status"] == "passed"
    assert check(report, "hits")["before_index"]["value"] == 2
    more = [request(0.5, 1, hits=4)]
    report = report_of(run_dir(tmp_path / "more", more))
    assert check(report, "hits")["status"] == "failed"
    assert check(report, "hits")["over"]["value"] == 1


def test_a_request_is_after_index_complete_once_sent_past_the_sample_after_its_marker(
    tmp_path: Path,
) -> None:
    requests = [request(2.9, 1, sent=2.99, hits=2), request(3.0, 1, sent=3.0, hits=2)]
    found = check(report_of(run_dir(tmp_path, requests)), "hits")
    assert found["status"] == "failed"
    assert (found["before_index"]["value"], found["after_index"]["value"]) == (1, 1)
    assert found["differing"]["value"] == 1


def test_a_request_with_no_sample_after_index_complete_counts_as_before(tmp_path: Path) -> None:
    markers = [*DURING[:3], marker(3, "index-complete", None, 3), *DURING[4:]]
    found = check(report_of(run_dir(tmp_path, [request(2.9, 1, hits=1)], markers)), "hits")
    assert found["status"] == "passed"
    assert found["before_index"]["value"] == 1


def test_hits_are_not_checked_without_an_answer(tmp_path: Path) -> None:
    requests = [request(0.5, 1, outcome="busy")]
    found = check(report_of(run_dir(tmp_path, requests)), "hits")
    assert (found["status"], found["detail"]) == ("not_made", "no request was answered")


def test_the_query_load_states_the_rate_achieved_and_how_late_requests_were_sent(
    tmp_path: Path,
) -> None:
    requests = [
        request(0.0, 1, sent=0.01, hits=3),
        request(0.5, 1, sent=0.5, hits=3),
        request(1.0, 1, sent=1.4, hits=3),
        request(1.5, 1, sent=2.01, hits=3),
    ]
    [load] = report_of(run_dir(tmp_path, requests))["validity"]["query_load"]
    assert load["task"] == "search"
    assert load["planned"]["value"] == 4
    assert load["recorded"]["value"] == 4
    assert load["rate_asked"] == {"value": 2.0, "unit": "requests/second", "class": "timing"}
    assert load["rate_achieved"]["value"] == pytest.approx(1.5)
    assert load["rate_planned"]["value"] == pytest.approx(2.0)
    assert load["rate_planned"]["class"] == "deterministic"
    assert values(load["send_lag"]) == pytest.approx(
        {"p50": 0.01, "p90": 0.51, "p99": 0.51, "max": 0.51}
    )


def test_the_report_writes_the_query_numbers_as_words(tmp_path: Path) -> None:
    requests = [request(0.0, 1, hits=3), request(1.5, 2, hits=40), request(2.5, 1, hits=3)]
    report = report_of(run_dir(tmp_path, requests))
    text = Text.render(report)
    assert (
        "  search: 3 of the plan's 3 requests recorded, sent at 0.80/s of the 0.80/s planned "
        "and the 2.00/s asked"
    ) in text
    assert (
        "  queries: 2 requests planned, 2 of them recorded; 1 answered past the warm-up: "
        "latency p50 0.100 s"
    ) in text
    assert "    hits:41+: 1 answered past the warm-up" in text
    assert "the slowest query tags, hits:41+, len:9-16, span" in text
    summary = Summary.render(report)
    assert "- Query load: search: 3 of the plan's 3 requests recorded" in summary
    assert "| Interval | Planned | Recorded | Answered | Latency p50 |" in summary
    assert (
        "| 2 | 2 | 1 | 0.100 s | 0.100 s | 0.100 s | 0.100 s | hits:41+, len:9-16, span |"
        in summary
    )


def test_every_query_number_carries_a_class(
    tmp_path: Path,
) -> None:
    requests = [
        request(0.0, 1, hits=3),
        request(1.5, 2, outcome="busy"),
        request(2.5, 3, hits=0),
    ]
    report = report_of(run_dir(tmp_path, requests))
    assert unclassed(report) == []


def test_a_run_stopped_mid_plan_tells_the_requests_planned_from_those_recorded(
    tmp_path: Path,
) -> None:
    markers = [*DURING[:3], marker(3, "interrupt", None, 3), marker(4, "task-end", "search", 3)]
    requests = [request(0.0, 1, hits=1), request(0.5, 1, hits=1)]
    unrecorded = (1.0, 1.5, 2.0, 2.75)
    report = report_of(
        run_dir(tmp_path, requests, markers, state="stopped_early", unrecorded=unrecorded)
    )
    first, second = report["intervals"]
    assert (first["queries"]["planned"]["value"], first["queries"]["recorded"]["value"]) == (4, 2)
    assert (second["queries"]["planned"]["value"], second["queries"]["recorded"]["value"]) == (2, 0)
    assert (first["partial"], second["partial"]) == (True, True)
    assert second["queries"]["latency"] is None
    assert "  queries: 2 requests planned, 0 of them recorded; 0 answered" in Text.render(report)
    [load] = report["validity"]["query_load"]
    assert (load["planned"]["value"], load["recorded"]["value"]) == (6, 2)
    assert load["rate_planned"]["value"] == pytest.approx(5 / 2.75)
    assert "| 4 | 2 | 0 |" in Summary.render(report)
    assert "| 2 | 0 | 0 |" in Summary.render(report)


@pytest.mark.parametrize("state", ["completed", "stopped_early"])
def test_an_interval_with_a_request_planned_and_not_recorded_is_partial(
    tmp_path: Path, state: str
) -> None:
    requests = [request(0.0, 1, hits=1), request(2.5, 1, hits=1)]
    report = report_of(run_dir(tmp_path, requests, state=state, unrecorded=(1.0,)))
    assert [i["partial"] for i in report["intervals"]] == [True, False]
    requests = [request(0.0, 1, hits=1), request(1.0, 1, hits=1), request(2.5, 1, hits=1)]
    report = report_of(run_dir(tmp_path / "all", requests, state=state))
    assert [i["partial"] for i in report["intervals"]] == [False, False]


def test_the_driver_cores_are_its_cpu_over_the_task(tmp_path: Path) -> None:
    path = run_dir(tmp_path, [request(0.0, 1, hits=3), request(0.5, 1, hits=3)])
    samples = [json.loads(line) for line in (path / "samples.jsonl").read_text().splitlines()]
    for sample in samples:
        if "clients" in sample:
            sample["clients"]["driver"]["cpu"]["usage_usec"] += 500_000 * sample["tick"]
    (path / "samples.jsonl").write_text("".join(json.dumps(s) + "\n" for s in samples))
    [load] = report_of(path)["validity"]["query_load"]
    assert load["driver_cores"]["value"] == pytest.approx(0.5)


def test_a_task_started_after_the_run_places_its_requests_from_its_start(tmp_path: Path) -> None:
    markers = [
        marker(0, "task-start", "backfill", 0),
        marker(1, "task-start", "search", 1),
        marker(2, "ingest-complete", None, 2),
        marker(3, "index-complete", None, 2),
        marker(4, "task-end", "backfill", 2),
        marker(5, "task-end", "search", 3),
    ]
    requests = [request(0.5, 1, hits=3), request(0.9, 1, hits=3), request(1.5, 2, hits=40)]
    first, second, third = report_of(run_dir(tmp_path, requests, markers))["intervals"]
    assert first["queries"] is None
    assert second["queries"]["planned"]["value"] == 2
    assert third["queries"]["planned"]["value"] == 1


def test_a_run_whose_answers_all_found_nothing_answered_its_requests(tmp_path: Path) -> None:
    requests = [request(0.5, 3, hits=0), request(1.0, 3, hits=0)]
    queries = check(report_of(run_dir(tmp_path, requests)), "queries")
    assert queries["status"] == "passed"
    assert queries["detail"] == "2 requests: 2 empty"


def test_the_send_lag_counts_refused_requests_and_an_edge_falls_in_the_later_interval(
    tmp_path: Path,
) -> None:
    requests = [request(0.0, 1, hits=3), request(2.0, 1, sent=2.5, outcome="busy")]
    report = report_of(run_dir(tmp_path, requests))
    [load] = report["validity"]["query_load"]
    assert load["send_lag"]["max"]["value"] == pytest.approx(0.5)
    first, second = report["intervals"]
    assert first["queries"]["planned"]["value"] == 1
    assert second["queries"]["planned"]["value"] == 1


def test_a_record_is_placed_by_the_time_of_its_plan_line(tmp_path: Path) -> None:
    path = run_dir(tmp_path, [request(0.0, 1, hits=3), request(2.0, 1, hits=3)])
    records = [json.loads(line) for line in (path / "requests.jsonl").read_text().splitlines()]
    records[1]["at"] = 1.9999999999999998
    (path / "requests.jsonl").write_text("".join(json.dumps(r) + "\n" for r in records))
    first, second = report_of(path)["intervals"]
    assert (first["queries"]["planned"]["value"], first["queries"]["recorded"]["value"]) == (1, 1)
    assert (second["queries"]["planned"]["value"], second["queries"]["recorded"]["value"]) == (1, 1)
