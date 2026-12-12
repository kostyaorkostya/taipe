import itertools
import json
from collections import Counter
from pathlib import Path

import pytest

from taipe_perf.exit import Unusable, UsageError
from taipe_perf.plan import Arrival, Mode, Planned, QueryLoad, QueryPlan, QuerySet, SetQuery


def query_set(tmp_path: Path, lines: list[dict]) -> QuerySet:
    path = tmp_path / "queries.jsonl"
    path.write_text("".join(json.dumps(line) + "\n" for line in lines))
    return QuerySet.load(path)


def line(id: int, *tags: str, hits: int = 3, limit: int = 20) -> dict:
    return {
        "id": id,
        "terms": [f"term {id}"],
        "exclude": [],
        "order": "relevance",
        "limit": limit,
        "tags": list(tags),
        "hits": hits,
        "candidates": hits,
    }


def queries(tmp_path: Path) -> QuerySet:
    return query_set(
        tmp_path,
        [line(i, "span", "hits:1-40") for i in range(1, 6)]
        + [line(i, "near-miss", "hits:0", hits=0) for i in range(6, 9)]
        + [line(9, "absent", "hits:0", hits=0)],
    )


def load(**changes: object) -> QueryLoad:
    fields: dict = {
        "duration": 10.0,
        "warmup": 0.0,
        "arrival": Arrival.CONSTANT,
        "rate": 4.0,
        "connection": Mode.FRESH,
        "pool": 1,
        "mix": (("hits:1-40", 1.0),),
        "seed": 1,
    }
    return QueryLoad(**(fields | changes))


def test_a_query_set_is_read_without_its_terms(tmp_path: Path) -> None:
    read = query_set(tmp_path, [line(1, "span", "hits:1-40", hits=50, limit=40), line(2, "absent")])
    assert read.queries == (
        SetQuery(1, ("span", "hits:1-40"), 50, 40),
        SetQuery(2, ("absent",), 3, 20),
    )
    assert read.tagged("absent") == [2]
    assert read.queries[0].first_page() == 40
    assert read.queries[1].first_page() == 3
    assert len(read.sha256) == 64
    assert "term" not in json.dumps(read.to_json())


def test_a_file_that_is_no_query_set_is_unusable(tmp_path: Path) -> None:
    path = tmp_path / "queries.jsonl"
    path.write_text('{"id": 1}\n')
    with pytest.raises(Unusable, match="is not a query set"):
        QuerySet.load(path)
    with pytest.raises(Unusable, match="cannot read the query set"):
        QuerySet.load(tmp_path / "missing.jsonl")


def test_constant_arrivals_are_evenly_spaced_from_the_tasks_start(tmp_path: Path) -> None:
    plan = QueryPlan.draw(load(duration=2.0, rate=4.0), queries(tmp_path))
    assert [p.at for p in plan] == [0.0, 0.25, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75]
    assert {p.connection for p in plan} == {Mode.FRESH}
    assert QueryPlan.draw(load(duration=1.0, rate=3.0), queries(tmp_path))[1].at == 0.333333


def test_poisson_arrivals_are_drawn_at_the_rate_within_the_duration(tmp_path: Path) -> None:
    plan = QueryPlan.draw(
        load(duration=100.0, rate=20.0, arrival=Arrival.POISSON), queries(tmp_path)
    )
    times = [p.at for p in plan]
    assert times == sorted(times)
    assert 0 < times[0] and times[-1] < 100.0
    assert 1800 < len(plan) < 2200
    gaps = [b - a for a, b in itertools.pairwise(times)]
    assert len(set(gaps)) > len(gaps) // 2
    assert sum(gap > 0.1 for gap in gaps) / len(gaps) == pytest.approx(0.135, abs=0.03)


def test_one_seed_draws_one_plan_and_another_seed_another(tmp_path: Path) -> None:
    set_ = queries(tmp_path)
    mixed = load(arrival=Arrival.POISSON, mix=(("hits:1-40", 1.0), ("hits:0", 1.0)))
    assert QueryPlan.draw(mixed, set_) == QueryPlan.draw(mixed, set_)
    assert QueryPlan.draw(mixed, set_) != QueryPlan.draw(
        load(**{**mixed.__dict__, "seed": 2}), set_
    )


def test_queries_are_drawn_by_the_mixs_weights_over_tags(tmp_path: Path) -> None:
    set_ = queries(tmp_path)
    plan = QueryPlan.draw(load(duration=1000.0, mix=(("span", 3.0), ("near-miss", 1.0))), set_)
    tags = {query.id: query.tags for query in set_.queries}
    drawn = Counter("span" if "span" in tags[p.query] else "near-miss" for p in plan)
    assert drawn["span"] + drawn["near-miss"] == 4000
    assert drawn["span"] / 4000 == pytest.approx(0.75, abs=0.03)


def test_a_tags_queries_are_drawn_without_repeating_until_they_run_out(tmp_path: Path) -> None:
    plan = QueryPlan.draw(load(duration=5.0, rate=3.0, mix=(("span", 1.0),)), queries(tmp_path))
    drawn = [p.query for p in plan]
    assert len(drawn) == 15
    rounds = [drawn[i : i + 5] for i in range(0, 15, 5)]
    assert all(sorted(round_) == [1, 2, 3, 4, 5] for round_ in rounds)
    assert len({tuple(round_) for round_ in rounds}) > 1


def test_a_mix_that_names_a_tag_no_query_holds_is_refused(tmp_path: Path) -> None:
    with pytest.raises(UsageError, match="the mix names the tag 'hits:41\\+', which no query"):
        QueryPlan.draw(load(mix=(("span", 1.0), ("hits:41+", 1.0))), queries(tmp_path))


def test_a_plan_of_no_request_is_refused(tmp_path: Path) -> None:
    with pytest.raises(UsageError, match="is empty"):
        QueryPlan.draw(load(duration=0.001, rate=0.001, arrival=Arrival.POISSON), queries(tmp_path))


def test_a_planned_request_is_a_line_the_driver_reads() -> None:
    assert Planned(0.25, 7, Mode.POOLED).to_json() == {
        "at": 0.25,
        "query": 7,
        "connection": "pooled",
    }


@pytest.mark.parametrize(
    ("draw", "tag"), [(0.0, "a"), (0.249, "a"), (0.25, "b"), (0.999, "b"), (0.9999999999, "b")]
)
def test_a_draw_picks_the_tag_whose_share_of_the_weights_it_falls_in(draw: float, tag: str) -> None:
    assert QueryPlan.pick((("a", 1.0), ("b", 3.0)), draw) == tag
