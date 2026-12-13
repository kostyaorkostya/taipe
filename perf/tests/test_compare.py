import json
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from test_report_queries import request
from test_report_queries import run_dir as queries_run

from taipe_perf.cli import main
from taipe_perf.compare import Comparison, Row
from taipe_perf.exit import Exit
from taipe_perf.report import Intervals, NumberClass, Recorded, Show

FIXTURES = Path(__file__).parent / "fixtures"


def fixture(tmp_path: Path, name: str, to: str) -> Path:
    return Path(shutil.copytree(FIXTURES / name, tmp_path / to))


def rewrite(path: Path, change: Callable[[list[dict]], list[dict]]) -> None:
    records = [json.loads(line) for line in path.read_text().splitlines()]
    path.write_text("".join(json.dumps(r) + "\n" for r in change(records)))


def edit_manifest(run_dir: Path, change: Callable[[dict], None]) -> None:
    manifest = json.loads((run_dir / "manifest.json").read_text())
    change(manifest)
    (run_dir / "manifest.json").write_text(json.dumps(manifest))


def slower(run_dir: Path) -> None:
    """Makes the run take a sample more before ingest completes: every tick from 1 on moves
    one later, and a second passes in the new tick 1, which reads as tick 0 did."""

    def later(records: list[dict]) -> list[dict]:
        return [
            r | {"tick": r["tick"] + 1, "time": r["time"] + 1.0} if r["tick"] >= 1 else r
            for r in records
        ]

    def one_more(samples: list[dict]) -> list[dict]:
        return [samples[0], samples[0] | {"tick": 1, "time": 1.0}, *later(samples[1:])]

    rewrite(run_dir / "samples.jsonl", one_more)
    rewrite(run_dir / "metrics.jsonl", one_more)
    rewrite(run_dir / "markers.jsonl", later)


def stopped_after_ingest(run_dir: Path) -> None:
    """Makes the run one stopped early by an interrupt at tick 3, before index complete."""
    interrupt = {
        "seq": 3,
        "marker": "interrupt",
        "task": None,
        "tick": 3,
        "time": 3.0,
        "wall": 1800000003.0,
        "peak_reset": True,
    }
    rewrite(run_dir / "markers.jsonl", lambda markers: [*markers[:3], interrupt])
    (run_dir / "state.json").write_text(json.dumps({"state": "stopped_early", "marker": interrupt}))


def compared(a: Path, b: Path, capsys: pytest.CaptureFixture[str]) -> list[list[str]]:
    assert main(["compare", str(a), str(b)]) == Exit.VALID
    out, err = capsys.readouterr()
    assert err == ""
    return [line.split("  ") for line in out.splitlines()]


def lines_of(out: list[list[str]]) -> list[str]:
    return ["  ".join(line) for line in out]


def row(out: list[list[str]], name: str, after: str | None = None) -> list[str]:
    """Returns the cells of the first row named `name`, after the line `after` where given."""
    lines = lines_of(out)
    start = lines.index(after) if after else 0
    return next(
        [cell.strip() for cell in line if cell.strip()]
        for line in out[start:]
        if line[1:] and line[1].strip() == name
    )


def test_two_runs_are_compared_side_by_side_by_interval_with_the_change_in_each_number(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    a = fixture(tmp_path, "complete", "a")
    b = fixture(tmp_path, "complete", "b")
    slower(b)
    edit_manifest(b, lambda m: m["binaries"]["taipe-server"].update(sha256="99" * 32))
    out = compared(a, b, capsys)
    lines = lines_of(out)
    assert lines[:3] == [
        "taipe-perf compare, schema 1",
        f"A: {a}, completed",
        f"B: {b}, completed",
    ]
    assert f"taipe-server sha256: A {'11' * 32}, B {'99' * 32}" in lines
    assert f"Scenario sha256 {'5c' * 32}" in lines
    assert f"Corpus sha256 {'cc' * 32}" in lines
    assert "Query set none" in lines
    assert (
        "Intervals compared: A's 2 of 2 and B's 2 of 2 complete, in 2 stretches. "
        "A number zero in both runs is left out."
    ) in lines
    first = (
        "A's interval 1, B's interval 1: task-start backfill to ingest-complete, task-end backfill"
    )
    second = "A's interval 2, B's interval 2: ingest-complete, task-end backfill to index-complete"
    assert first in lines
    assert second in lines
    assert lines[lines.index(first) + 1] == "  ticks: A 0 to 2, B 0 to 3"
    assert lines[lines.index(second) + 1] == "  ticks: A 2 to 3, B 3 to 4"
    assert row(out, "seconds", first) == [
        "seconds",
        "timing",
        "2.000 s",
        "3.000 s",
        "+1.000 s, +50.0%",
    ]
    assert row(out, "server.cores", first) == [
        "server.cores",
        "resource",
        "0.75",
        "0.50",
        "-0.25, -33.3%",
    ]
    assert row(out, "server.ingest.entries", first) == [
        "server.ingest.entries",
        "timing",
        "30",
        "30",
        "0, +0.0%",
    ]
    assert row(out, "server.ingest.entries_per_second", first)[2:] == [
        "15/s",
        "10/s",
        "-5/s, -33.3%",
    ]
    assert row(out, "tasks", first) == ["tasks", "backfill", "backfill"]
    assert row(out, "seconds", second) == [
        "seconds",
        "timing",
        "1.000 s",
        "1.000 s",
        "0.000 s, +0.0%",
    ]
    assert "Whole run:" in lines
    assert row(out, "validity.checks.ingest.stored", "Whole run:") == [
        "validity.checks.ingest.stored",
        "deterministic",
        "30",
        "30",
        "0, +0.0%",
    ]
    assert row(out, "validity.checks.ingest.status", "Whole run:") == [
        "validity.checks.ingest.status",
        "passed",
        "passed",
    ]
    assert not any("detail" in line for line in lines)
    assert lines[-2].startswith("  Device bytes written lag writeback")


def test_a_number_zero_in_both_runs_is_left_out_and_one_in_either_kept(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    a = fixture(tmp_path, "complete", "a")
    out = compared(a, a, capsys)
    names = {line[1].strip() for line in out if line[1:]}
    assert "processes.starter.memory_events.oom" not in names
    assert "processes.indexer.memory_events.high" in names
    assert "processes.indexer.memory_events.max" not in names


def test_a_run_stopped_early_is_compared_over_the_intervals_complete_in_both(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    complete = fixture(tmp_path, "complete", "complete")
    stopped = fixture(tmp_path, "complete", "stopped")
    stopped_after_ingest(stopped)
    out = compared(complete, stopped, capsys)
    lines = lines_of(out)
    assert f"B: {stopped}, stopped early at marker 3 (interrupt)" in lines
    assert (
        "Intervals compared: A's 1 of 2 and B's 1 of 1 complete, in 1 stretch. "
        "A number zero in both runs is left out."
    ) in lines
    assert (
        "  left out, partial in B: A's interval 2, ingest-complete, task-end backfill to "
        "index-complete; B's interval 2, ingest-complete, task-end backfill to interrupt"
    ) in lines
    assert [line for line in lines if line.startswith("A's interval")] == [
        "A's interval 1, B's interval 1: task-start backfill to ingest-complete, task-end backfill"
    ]
    assert row(out, "seconds")[2:] == ["2.000 s", "2.000 s", "0.000 s, +0.0%"]
    whole = lines.index("Whole run:")
    assert lines[whole + 1] == "  left out: a run did not complete"

    out = compared(stopped, complete, capsys)
    lines = lines_of(out)
    assert (
        "Intervals compared: A's 1 of 1 and B's 1 of 2 complete, in 1 stretch. "
        "A number zero in both runs is left out."
    ) in lines
    assert (
        "  left out, partial in A: A's interval 2, ingest-complete, task-end backfill to "
        "interrupt; B's interval 2, ingest-complete, task-end backfill to index-complete"
    ) in lines
    whole = lines.index("Whole run:")
    assert lines[whole + 1] == "  left out: a run did not complete"


def test_runs_with_no_stretch_complete_in_both_are_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    complete = fixture(tmp_path, "complete", "complete")
    stopped = fixture(tmp_path, "stopped", "stopped")
    assert main(["compare", str(complete), str(stopped)]) == Exit.USAGE
    out, err = capsys.readouterr()
    assert out == ""
    assert err == (
        "taipe-perf: cannot compare: no stretch bounded alike in both runs is complete in both\n"
        "  left out, partial in B: A's interval 1, task-start backfill to ingest-complete, "
        "task-end backfill; B's interval 1, task-start backfill to interrupt, task-end backfill\n"
        "  left out, not in the other run: A's interval 2, ingest-complete, task-end backfill to "
        "index-complete; none of B's\n"
    )


def faster_index(run_dir: Path) -> None:
    """Makes index complete in the sample ingest completes in, the run ending there."""
    rewrite(
        run_dir / "markers.jsonl",
        lambda markers: [m | {"tick": 2, "time": 2.0} if m["tick"] == 3 else m for m in markers],
    )
    rewrite(run_dir / "samples.jsonl", lambda samples: [s for s in samples if s["tick"] != 3])
    rewrite(run_dir / "metrics.jsonl", lambda scrapes: [s for s in scrapes if s["tick"] != 3])


def test_intervals_whose_markers_share_a_tick_in_the_other_run_are_compared_as_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    complete = fixture(tmp_path, "complete", "complete")
    faster = fixture(tmp_path, "complete", "faster")
    faster_index(faster)
    out = compared(complete, faster, capsys)
    lines = lines_of(out)
    assert (
        "Intervals compared: A's 2 of 2 and B's 1 of 1 complete, in 1 stretch. A number zero in "
        "both runs is left out."
    ) in lines
    assert not [line for line in lines if line.startswith("  left out")]
    heading = (
        "A's intervals 1-2, B's interval 1: task-start backfill to ingest-complete, "
        "task-end backfill, index-complete"
    )
    assert lines[lines.index(heading) + 1] == "  ticks: A 0 to 3, B 0 to 2"
    merged = Intervals(Recorded.read(complete)).interval(0, 3)
    assert row(out, "seconds", heading)[2] == Show.number(merged["seconds"]) == "3.000 s"
    cpu = Show.number(merged["server"]["cpu_seconds"])
    assert row(out, "server.cpu_seconds", heading)[2] == cpu

    lines = lines_of(compared(faster, complete, capsys))
    assert (
        "A's interval 1, B's intervals 1-2: task-start backfill to ingest-complete, "
        "task-end backfill, index-complete"
    ) in lines
    assert not [line for line in lines if line.startswith("  left out")]


def test_a_marker_only_one_run_recorded_does_not_split_a_span(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def stops_after_ingest(manifest: dict) -> None:
        manifest["scenario"]["table"]["run"]["stop_after"] = "ingest"

    indexed = fixture(tmp_path, "complete", "indexed")
    faster_index(indexed)
    edit_manifest(indexed, stops_after_ingest)
    ingested = fixture(tmp_path, "complete", "ingested")
    faster_index(ingested)
    rewrite(ingested / "markers.jsonl", lambda markers: markers[:3])
    edit_manifest(ingested, stops_after_ingest)
    lines = lines_of(compared(indexed, ingested, capsys))
    assert not [line for line in lines if line.startswith("  left out")]
    assert (
        "A's interval 1, B's interval 1: task-start backfill to ingest-complete, task-end backfill"
    ) in lines


def cut_off_before_index(run_dir: Path) -> None:
    """Makes the run one whose perf harness died after the sample at tick 3, before it recorded
    that sample's index-complete."""
    rewrite(run_dir / "markers.jsonl", lambda markers: markers[:3])
    (run_dir / "state.json").unlink()


def test_a_complete_interval_beside_one_cut_off_is_left_out_as_partial_in_the_other_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    complete = fixture(tmp_path, "complete", "complete")
    cut = fixture(tmp_path, "complete", "cut")
    cut_off_before_index(cut)
    lines = lines_of(compared(complete, cut, capsys))
    assert f"B: {cut}, cut off at marker 2 (task-end backfill): its perf harness ended" in " ".join(
        lines
    )
    assert (
        "  left out, partial in B: A's interval 2, ingest-complete, task-end backfill to "
        "index-complete; B's interval 2, ingest-complete, task-end backfill to the last sample"
    ) in lines
    lines = lines_of(compared(cut, complete, capsys))
    assert (
        "  left out, partial in A: A's interval 2, ingest-complete, task-end backfill to the "
        "last sample; B's interval 2, ingest-complete, task-end backfill to index-complete"
    ) in lines


def test_a_span_with_requests_a_stop_cut_is_left_out_and_the_others_compared(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    requests = [request(0.0, 1, hits=1), request(1.0, 1, hits=1), request(2.5, 1, hits=1)]
    whole = queries_run(tmp_path / "whole", requests)
    cut = queries_run(tmp_path / "cut", requests[::2], unrecorded=(1.0,))
    for a, b, partial in ((whole, cut, "B"), (cut, whole, "A")):
        lines = lines_of(compared(a, b, capsys))
        assert (
            f"  left out, partial in {partial}: A's interval 1, task-start backfill, task-start "
            "search to ingest-complete, index-complete, task-end backfill; B's interval 1, "
            "task-start backfill, task-start search to ingest-complete, index-complete, "
            "task-end backfill"
        ) in lines
        assert [line for line in lines if line.startswith("A's interval")] == [
            (
                "A's interval 2, B's interval 2: ingest-complete, index-complete, task-end "
                "backfill to task-end search"
            )
        ]


def test_the_parts_of_an_interval_come_in_firsts_order_then_the_rest(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    requests = [request(0.0, 1, hits=1), request(1.0, 1, hits=1), request(2.5, 1, hits=1)]
    run = queries_run(tmp_path, requests)
    names = [line[1].strip() for line in compared(run, run, capsys) if line[1:]]
    start = names.index("number") + 1
    parts = [
        name.split(".")[0]
        for name in names[start : names.index("number", start)]
        if " " not in name
    ]
    assert list(dict.fromkeys(parts)) == [*Comparison.FIRST, "processes", "clients"]


def test_a_run_that_failed_and_was_then_stopped_at_once_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    complete = fixture(tmp_path, "complete", "complete")
    failed = fixture(tmp_path, "complete", "failed")
    state = {"state": "stopped_early", "at_once": True, "marker": None, "error": "it stalled"}
    (failed / "state.json").write_text(json.dumps(state))
    assert main(["compare", str(complete), str(failed)]) == Exit.USAGE
    out, err = capsys.readouterr()
    assert out == ""
    assert err == f"taipe-perf: cannot compare: the run in {failed} is invalid, failing run\n"


def profiled(manifest: dict) -> None:
    manifest["profiled"] = True


@pytest.mark.parametrize(
    ("change", "said"),
    [
        (profiled, "the run in {b} was profiled"),
        (
            lambda m: m["scenario"].update(sha256="5d" * 32),
            f"the runs' scenarios differ: {'5c' * 32} against {'5d' * 32}",
        ),
        (
            lambda m: m["corpus"].update(sha256="cd" * 32),
            f"the runs' corpora differ: {'cc' * 32} against {'cd' * 32}",
        ),
        (
            lambda m: m.update(query_set={"path": "/fixture/queries.jsonl", "sha256": "ab" * 32}),
            f"the runs' query sets differ: None against {'ab' * 32}",
        ),
        (
            lambda m: m["machine"].update(cores=8, kernel="6.13"),
            "the runs' machines differ: cores 4 against 8, kernel 6.12 against 6.13",
        ),
    ],
)
def test_runs_that_must_not_be_compared_are_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], change: Callable[[dict], None], said: str
) -> None:
    a = fixture(tmp_path, "complete", "a")
    b = fixture(tmp_path, "complete", "b")
    edit_manifest(b, change)
    assert main(["compare", str(a), str(b)]) == Exit.USAGE
    out, err = capsys.readouterr()
    assert out == ""
    assert err == f"taipe-perf: cannot compare: {said.format(b=b)}\n"


def test_a_profiled_run_is_refused_in_either_place(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    a = fixture(tmp_path, "complete", "a")
    b = fixture(tmp_path, "complete", "b")
    edit_manifest(a, profiled)
    edit_manifest(b, profiled)
    assert main(["compare", str(a), str(b)]) == Exit.USAGE
    assert capsys.readouterr().err == f"taipe-perf: cannot compare: the run in {a} was profiled\n"


def test_an_invalid_run_is_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    complete = fixture(tmp_path, "complete", "complete")
    short = fixture(tmp_path, "short", "short")
    for a, b in ((complete, short), (short, complete)):
        assert main(["compare", str(a), str(b)]) == Exit.USAGE
        out, err = capsys.readouterr()
        assert out == ""
        assert (
            err
            == f"taipe-perf: cannot compare: the run in {short} is invalid, failing run, ingest\n"
        )


def test_a_directory_that_is_no_run_directory_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    complete = fixture(tmp_path, "complete", "complete")
    assert main(["compare", str(complete), str(tmp_path)]) == Exit.USAGE
    assert f"{tmp_path} is not a run directory" in capsys.readouterr().err


def number(value: float, unit: str) -> dict[str, Any]:
    return NumberClass.RESOURCE.of(value, unit)


def test_the_change_is_b_less_a_in_their_unit_and_as_a_share_of_a() -> None:
    assert Comparison.change(number(2e6, "bytes"), number(1.5e6, "bytes")) == "-500.0 kB, -25.0%"
    assert Comparison.change(number(0, "seconds"), number(0.25, "seconds")) == "+0.250 s"
    assert Comparison.change(number(3, "events"), number(3, "events")) == "0, +0.0%"
    assert Comparison.change(None, number(3, "events")) == ""
    assert Comparison.change(number(3, "events"), None) == ""


def test_a_value_only_one_run_holds_is_compared_with_none_and_zero_in_both_left_out() -> None:
    a = {
        "ingest": {"entries": number(30, "entries")},
        "pointers": {"stall": "indexer"},
        "checks": [{"name": "ingest", "status": "passed", "detail": "words"}],
        "zero": {"both": number(0, "events"), "one": number(0, "events")},
    }
    b = {
        "ingest": None,
        "pointers": {"stall": "ingest-worker"},
        "checks": [
            {"name": "ingest", "status": "passed", "detail": "other words"},
            {"name": "index", "status": "not_made", "detail": "words"},
        ],
        "extra": [{"task": "search", "planned": number(5, "requests")}],
        "zero": {"both": number(0, "events"), "one": number(2, "events")},
    }
    assert list(Comparison.rows(a, b)) == [
        Row(("ingest", "entries"), number(30, "entries"), None),
        Row(("pointers", "stall"), "indexer", "ingest-worker"),
        Row(("checks", "ingest", "status"), "passed", "passed"),
        Row(("checks", "index", "status"), None, "not_made"),
        Row(("zero", "both"), number(0, "events"), number(0, "events")),
        Row(("zero", "one"), number(0, "events"), number(2, "events")),
        Row(("extra", "search", "planned"), None, number(5, "requests")),
    ]
    lines = Comparison.table(Comparison.rows(a, b))
    assert [line.split() for line in lines] == [
        ["number", "class", "A", "B", "change"],
        ["ingest.entries", "resource", "30", "-"],
        ["pointers.stall", "indexer", "ingest-worker", "differs"],
        ["checks.ingest.status", "passed", "passed"],
        ["checks.index.status", "-", "not_made", "differs"],
        ["zero.one", "resource", "0", "2", "+2"],
        ["extra.search.planned", "resource", "-", "5"],
    ]


def test_a_stretch_partial_in_both_runs_is_left_out_as_such(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    a = fixture(tmp_path, "complete", "a")
    b = fixture(tmp_path, "complete", "b")
    cut_off_before_index(a)
    cut_off_before_index(b)
    lines = lines_of(compared(a, b, capsys))
    assert (
        "  left out, partial in both: A's interval 2, ingest-complete, task-end backfill to the "
        "last sample; B's interval 2, ingest-complete, task-end backfill to the last sample"
    ) in lines
    assert [line for line in lines if line.startswith("A's interval")] == [
        "A's interval 1, B's interval 1: task-start backfill to ingest-complete, task-end backfill"
    ]


def test_a_heading_names_the_markers_in_the_order_a_recorded_them(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    complete = fixture(tmp_path, "complete", "complete")
    swapped = fixture(tmp_path, "complete", "swapped")
    rewrite(
        swapped / "markers.jsonl",
        lambda markers: [
            markers[0],
            markers[2] | {"seq": 1},
            markers[1] | {"seq": 2},
            markers[3],
        ],
    )
    for a, b, order in (
        (complete, swapped, "ingest-complete, task-end backfill"),
        (swapped, complete, "task-end backfill, ingest-complete"),
    ):
        lines = lines_of(compared(a, b, capsys))
        assert f"A's interval 1, B's interval 1: task-start backfill to {order}" in lines
