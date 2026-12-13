import fcntl
import json
import os
import shutil
import signal
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from support import script

from taipe_perf.cli import main
from taipe_perf.exit import Exit, Interrupted, UsageError
from taipe_perf.live import Live
from taipe_perf.report import Recorded, RunReport, Summary, Text
from taipe_perf.server import Server

FIXTURES = Path(__file__).parent / "fixtures"
TOPIC = "aa" * 16


def fixture(tmp_path: Path, name: str) -> Path:
    return Path(shutil.copytree(FIXTURES / name, tmp_path / name))


def report_of(path: Path) -> dict[str, Any]:
    return RunReport.of(Recorded.read(path))


def rewrite(path: Path, change: Callable[[list[dict]], list[dict]]) -> None:
    records = [json.loads(line) for line in path.read_text().splitlines()]
    path.write_text("".join(json.dumps(r) + "\n" for r in change(records)))


def values(numbers: dict[str, Any]) -> dict[str, Any]:
    return {name: number["value"] for name, number in numbers.items()}


def checks(report: dict[str, Any]) -> dict[str, str]:
    return {check["name"]: check["status"] for check in report["validity"]["checks"]}


def test_a_complete_run_is_reported_for_each_interval_between_its_markers(
    tmp_path: Path,
) -> None:
    report = report_of(fixture(tmp_path, "complete"))
    first, second = report["intervals"]
    assert first["from"]["tick"] == 0
    assert first["from"]["markers"] == [{"marker": "task-start", "task": "backfill"}]
    assert first["to"]["tick"] == 2
    assert first["to"]["markers"] == [
        {"marker": "ingest-complete", "task": None},
        {"marker": "task-end", "task": "backfill"},
    ]
    assert (second["from"]["tick"], second["to"]["tick"]) == (2, 3)
    assert first["seconds"]["value"] == 2.0
    assert not first["partial"]
    assert not second["partial"]
    assert first["tasks"] == ["backfill"]
    assert second["tasks"] == []

    server = first["server"]
    assert server["cpu_seconds"]["value"] == pytest.approx(1.5)
    assert server["cores"]["value"] == pytest.approx(0.75)
    assert server["cpus_limit"]["value"] == 2.0
    assert server["of_limit"]["value"] == pytest.approx(0.375)
    assert server["throttled_periods"]["value"] == 2
    assert server["throttled_seconds"]["value"] == pytest.approx(0.05)
    assert server["peak_memory_bytes"]["value"] == 8000000
    assert server["peak_within_interval"] is True
    assert server["device_bytes_written"]["value"] == 4000000
    assert server["write_amplification"]["value"] == pytest.approx(4000000 / 3000)
    assert values(server["ingest"]) == {
        "entries": 30,
        "entries_per_second": 15.0,
        "line_bytes": 3000,
        "line_bytes_per_second": 1500.0,
    }
    assert values(server["index"]) == {
        "entries": 20,
        "entries_per_second": 10.0,
        "line_bytes": 1800,
        "line_bytes_per_second": 900.0,
        "docs": 12,
        "docs_per_second": 6.0,
        "doc_text_bytes": 1200,
        "doc_text_bytes_per_second": 600.0,
    }
    assert server["file_cache_bytes_max"]["value"] == 300000
    assert server["device_bytes_read"]["value"] == 4000
    assert values(server["stall_seconds"]) == pytest.approx(
        {"cpu": 0.002, "memory": 0.0002, "io": 0.008}
    )
    assert values(server["file_bytes"]) == {
        "control/control.db": 4096,
        "indexes/index.db": 50000,
        "logs/log.db": 100000,
        "logs/log.db-wal": 8000,
    }
    server = second["server"]
    assert server["cpu_seconds"]["value"] == pytest.approx(1.0)
    assert server["cores"]["value"] == pytest.approx(1.0)
    assert server["peak_memory_bytes"]["value"] == 7000000
    assert server["throttled_periods"]["value"] == 1
    assert server["throttled_seconds"]["value"] == pytest.approx(0.03)
    assert server["device_bytes_written"]["value"] == 2000000
    assert server["device_bytes_read"]["value"] == 5000
    assert server["file_cache_bytes_max"]["value"] == 200000
    assert values(server["stall_seconds"]) == pytest.approx(
        {"cpu": 0.0025, "memory": 0.0001, "io": 0.01}
    )
    assert server["ingest"]["entries"]["value"] == 0
    assert values(server["index"]) == {
        "entries": 10,
        "entries_per_second": 10.0,
        "line_bytes": 900,
        "line_bytes_per_second": 900.0,
        "docs": 6,
        "docs_per_second": 6.0,
        "doc_text_bytes": 600,
        "doc_text_bytes_per_second": 600.0,
    }
    assert server["write_amplification"] is None


def test_each_process_is_reported_by_its_cpu_share_its_own_memory_and_its_stalls(
    tmp_path: Path,
) -> None:
    first, second = report_of(fixture(tmp_path, "complete"))["intervals"]
    worker = first["processes"]["ingest-worker"]
    assert worker["cpu_seconds"]["value"] == pytest.approx(1.0)
    assert worker["cores"]["value"] == pytest.approx(0.5)
    assert worker["cpu_share"]["value"] == pytest.approx(2 / 3)
    assert worker["anon_bytes_max"]["value"] == 3000000
    assert worker["kernel_bytes_max"]["value"] == 100000
    assert values(worker["stall_seconds"]) == {"cpu": 0.0, "memory": 0.0, "io": 0.003}
    assert first["processes"]["indexer"]["cpu_share"]["value"] == pytest.approx(1 / 3)
    assert first["processes"]["starter"]["cpu_share"]["value"] == 0
    assert first["clients"]["collector"]["cpu_seconds"]["value"] == pytest.approx(1.9)
    assert "cpu_share" not in first["clients"]["collector"]
    assert first["pointers"] == {
        "cpu_share": "ingest-worker",
        "stall": "ingest-worker",
        "query_tags": [],
    }
    for events in (
        first["processes"]["indexer"]["memory_events"],
        first["processes"]["ingest-worker"]["memory_events"],
        first["clients"]["collector"]["memory_events"],
    ):
        assert set(values(events).values()) == {0}
    indexer = second["processes"]["indexer"]
    assert indexer["anon_bytes_max"]["value"] == 5000000
    assert indexer["memory_events"]["high"]["value"] == 2
    assert indexer["stall_seconds"]["cpu"]["value"] == pytest.approx(0.002)
    assert second["pointers"] == {"cpu_share": "indexer", "stall": "indexer", "query_tags": []}


def unclassed(report: dict[str, Any]) -> list[str]:
    """Returns the path of each number of `report` that is neither an identifier nor carries
    a class."""
    identifiers = {"schema_version", "tick", "seq"}
    found: list[str] = []

    def walk(value: Any, path: str) -> None:
        if isinstance(value, dict):
            if set(value) == {"value", "unit", "class"}:
                assert value["class"] in ("deterministic", "resource", "timing"), path
                return
            for key, inner in value.items():
                walk(inner, f"{path}.{key}")
        elif isinstance(value, list):
            for index, inner in enumerate(value):
                walk(inner, f"{path}[{index}]")
        elif (
            isinstance(value, int | float)
            and not isinstance(value, bool)
            and path.rsplit(".", 1)[-1] not in identifiers
        ):
            found.append(path)

    walk(report, "report")
    return found


def test_every_number_of_the_report_carries_a_class_and_no_topic_is_named(
    tmp_path: Path,
) -> None:
    report = report_of(fixture(tmp_path, "complete"))
    assert unclassed(report) == []
    assert report["schema_version"] == RunReport.SCHEMA_VERSION
    assert report["intervals"][0]["server"]["cpu_seconds"]["class"] == "resource"
    assert report["intervals"][0]["server"]["ingest"]["entries_per_second"]["class"] == "timing"
    [ingest] = [c for c in report["validity"]["checks"] if c["name"] == "ingest"]
    assert ingest["stored"] == {"value": 30, "unit": "entries", "class": "deterministic"}
    assert TOPIC not in json.dumps(report)


def test_a_complete_run_passes_its_checks_and_states_its_load_and_limits(
    tmp_path: Path,
) -> None:
    report = report_of(fixture(tmp_path, "complete"))
    validity = report["validity"]
    assert validity["valid"] is True
    assert checks(report) == {
        "measured": "passed",
        "run": "passed",
        "ingest": "passed",
        "index": "passed",
        "restarts": "passed",
        "skipped": "passed",
        "errors": "passed",
        "queries": "not_made",
        "hits": "not_made",
    }
    [load] = validity["load"]
    assert load["task"] == "backfill"
    assert load["collector_cores"]["value"] == pytest.approx(0.95)
    assert load["busy_refusals"] == {"value": 0, "unit": "requests", "class": "timing"}
    assert load["collector_set_the_pace"] is True
    limits = validity["limits"]
    assert limits["throttled_periods"]["value"] == 3
    assert limits["throttled_seconds"]["value"] == pytest.approx(0.08)
    assert values(limits["memory_events"]["indexer"]) == {"high": 2}
    assert values(limits["memory_events"]["server"]) == {"high": 2}
    assert RunReport.exit(report) == Exit.VALID


def test_the_device_bytes_the_run_wrote_are_reported_whole(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    report = RunReport.write(run_dir)
    assert report["written"] == {"value": 6000000, "unit": "bytes", "class": "resource"}
    written = (
        "6.0 MB of device bytes from the first sample to the last, without the server's start "
        "and stop"
    )
    assert f"Written: {written}\n" in (run_dir / "report.txt").read_text()
    assert f"- Written: {written}\n" in (run_dir / "summary.md").read_text()


def test_the_disk_after_the_stop_is_reported_by_database_and_table(tmp_path: Path) -> None:
    disk = report_of(fixture(tmp_path, "complete"))["disk"]
    assert values(disk["file_bytes"]) == {
        "control/control.db": 4096,
        "indexes/index.db": 50000,
        "logs/log.db": 100000,
        "logs/log.db-wal": 0,
    }
    assert values(disk["tables"]["logs/log.db"]) == {
        "entries": 91808,
        "heads": 4096,
        "streams": 4096,
    }
    assert set(disk["tables"]) == {"control/control.db", "indexes/index.db", "logs/log.db"}


def test_the_files_of_every_topic_add_up_by_database(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")

    def two_topics(samples: list[dict]) -> list[dict]:
        last = samples[-1]
        last["data"]["logs"]["bb/log.db"] = 1000
        last["tables"]["logs"]["bb/log.db"] = {"entries": 500, "topic": 4096}
        return samples

    rewrite(run_dir / "samples.jsonl", two_topics)
    disk = report_of(run_dir)["disk"]
    assert disk["file_bytes"]["logs/log.db"]["value"] == 101000
    assert values(disk["tables"]["logs/log.db"])["entries"] == 92308
    assert values(disk["tables"]["logs/log.db"])["topic"] == 4096


def test_each_report_heads_with_the_digest_of_each_binary(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    report = RunReport.write(run_dir)
    assert report["binaries"] == {
        "taipe-server": {"sha256": "11" * 32},
        "taipe-collector": {"sha256": "22" * 32},
        "taipe-bench": {"sha256": "33" * 32},
    }
    assert json.loads((run_dir / "report.json").read_text()) == report
    text = (run_dir / "report.txt").read_text().splitlines()
    assert text[1:4] == [
        f"taipe-server sha256 {'11' * 32}",
        f"taipe-collector sha256 {'22' * 32}",
        f"taipe-bench sha256 {'33' * 32}",
    ]
    summary = (run_dir / "summary.md").read_text()
    head = summary[: summary.index("Run:")]
    for digit, name in (("11", "taipe-server"), ("22", "taipe-collector"), ("33", "taipe-bench")):
        assert f"`{name}` sha256 `{digit * 32}`" in head


def test_the_text_and_the_summary_tell_the_validity_the_intervals_and_the_limits(
    tmp_path: Path,
) -> None:
    run_dir = fixture(tmp_path, "complete")
    RunReport.write(run_dir)
    text = (run_dir / "report.txt").read_text()
    assert "Run: completed" in text
    assert "Validity: valid" in text
    assert "  passed: ingest: the 30 entries the corpus gives are stored" in text
    assert (
        "Interval 1: tick 0 (task-start backfill) at 0.000 s to tick 2 (ingest-complete, "
        "task-end backfill) at 2.000 s, 2.000 s" in text
    )
    assert f"Corpus: synthetic, sha256 {'cc' * 32}, 30 entries in 3.0 kB" in text
    assert "  ingest: 30 entries, 15/s; 3.0 kB of line bytes, 0.00 MB/s" in text
    assert "  index: 12 docs, 6/s; 1.2 kB of doc text bytes, 0.00 MB/s" in text
    assert "look at: the largest CPU share, ingest-worker; the most stall, ingest-worker" in text
    assert (
        "memory events, the server's counting its processes': server high 2, indexer high 2" in text
    )
    assert "  logs/log.db by table, in the database's file, without what its WAL holds:" in text
    assert "    entries 91.8 kB" in text
    for item in RunReport.NOT_CONTROLLED + RunReport.GENERATOR_GAPS:
        assert item in text
    summary = (run_dir / "summary.md").read_text()
    assert "Validity: **valid**." in summary
    assert "| ingest | passed | the 30 entries the corpus gives are stored |" in summary
    assert "| tick 2 (ingest-complete, task-end backfill) to tick 3 (index-complete) |" in summary
    for item in RunReport.NOT_CONTROLLED:
        assert f"- {item}" in summary
    assert TOPIC not in text + summary


def test_the_limit_of_the_markers_names_the_sampling_period() -> None:
    [polling] = [item for item in RunReport.NOT_CONTROLLED if item.startswith("Markers")]
    assert polling.endswith(f"the sampling period, {Live.EVERY:g} s.")


def test_a_corpus_of_session_logs_is_reported_without_the_generators_gaps(
    tmp_path: Path,
) -> None:
    run_dir = fixture(tmp_path, "complete")
    manifest = json.loads((run_dir / "manifest.json").read_text())
    manifest["corpus"]["origin"] = {"kind": "session-logs"}
    (run_dir / "manifest.json").write_text(json.dumps(manifest))
    report = report_of(run_dir)
    assert report["not_controlled"] == list(RunReport.NOT_CONTROLLED)


def test_a_run_stopped_early_is_reported_to_its_interrupt_with_its_end_state_unchecked(
    tmp_path: Path,
) -> None:
    run_dir = fixture(tmp_path, "stopped")
    report = RunReport.write(run_dir)
    assert report["run"]["state"] == "stopped_early"
    assert report["run"]["at_marker"] == {
        "seq": 1,
        "marker": "interrupt",
        "task": None,
        "tick": 2,
    }
    [interval] = report["intervals"]
    assert interval["partial"] is True
    assert interval["to"]["markers"][0] == {"marker": "interrupt", "task": None}
    assert interval["server"]["ingest"]["entries"]["value"] == 20
    assert checks(report) == {
        "measured": "passed",
        "run": "passed",
        "ingest": "not_made",
        "index": "not_made",
        "restarts": "passed",
        "skipped": "passed",
        "errors": "passed",
        "queries": "not_made",
        "hits": "not_made",
    }
    details = {check["name"]: check["detail"] for check in report["validity"]["checks"]}
    assert details["ingest"] == "the run stopped before ingest complete"
    assert report["validity"]["valid"] is True
    assert RunReport.exit(report) == Exit.STOPPED
    text = (run_dir / "report.txt").read_text()
    assert "Run: stopped early at marker 1 (interrupt)" in text
    assert "2.000 s, partial" in text
    assert "  not made: ingest: the run stopped before ingest complete" in text
    assert "(partial)" in (run_dir / "summary.md").read_text()


def test_a_run_stopped_after_ingest_complete_checks_what_it_stored(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "stopped")
    rewrite(
        run_dir / "markers.jsonl",
        lambda markers: [
            markers[0],
            markers[0] | {"seq": 1, "marker": "ingest-complete", "task": None, "tick": 1},
            *({**m, "seq": m["seq"] + 1} for m in markers[1:]),
        ],
    )
    report = report_of(run_dir)
    assert checks(report)["ingest"] == "failed"
    assert checks(report)["index"] == "not_made"
    assert report["validity"]["valid"] is False
    assert len(report["intervals"]) == 2
    assert [i["partial"] for i in report["intervals"]] == [False, True]


def test_a_run_cut_off_has_its_last_interval_partial(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    (run_dir / "state.json").unlink()
    (run_dir / "status.jsonl").unlink()

    def one_more(samples: list[dict]) -> list[dict]:
        during = [s for s in samples if not s.get("after_stop")]
        return [*during, during[-1] | {"tick": 4, "time": 4.0}]

    rewrite(run_dir / "samples.jsonl", one_more)
    with open(run_dir / "samples.jsonl", "a") as samples:
        samples.write('{"tick": 5, "time"')
    report = report_of(run_dir)
    assert report["run"]["state"] == "cut_off"
    assert report["run"]["at_marker"]["marker"] == "index-complete"
    *complete, last = report["intervals"]
    assert [i["partial"] for i in complete] == [False, False]
    assert last["partial"] is True
    assert (last["from"]["tick"], last["to"]["tick"], last["to"]["markers"]) == (3, 4, [])
    assert last["server"]["ingest"] is None
    assert report["disk"] is None
    details = {check["name"]: check["detail"] for check in report["validity"]["checks"]}
    assert details["ingest"] == "`status` was not read after the server stopped"
    assert RunReport.exit(report) == Exit.STOPPED
    assert "cut off at marker 3 (index-complete)" in RunReport.ran(report)
    text = RunReport.write(run_dir)
    assert "ingest: not scraped" in (run_dir / "report.txt").read_text()
    assert text["validity"]["valid"] is True


def test_a_run_stopped_at_once_says_so(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "stopped")
    state = json.loads((run_dir / "state.json").read_text())
    (run_dir / "state.json").write_text(json.dumps(state | {"at_once": True}))
    report = report_of(run_dir)
    assert report["run"]["at_once"] is True
    assert report["intervals"][-1]["partial"] is True
    assert RunReport.ran(report) == "stopped at once at marker 1 (interrupt)"
    assert RunReport.exit(report) == Exit.STOPPED


@pytest.mark.parametrize(
    ("state", "ran"),
    [
        ({"state": "stopped_early", "at_once": True}, "stopped at once"),
        ({"state": "running"}, "cut off"),
    ],
)
def test_a_run_that_failed_fails_its_run_check_whatever_state_it_ended_in(
    tmp_path: Path, state: dict[str, Any], ran: str
) -> None:
    run_dir = fixture(tmp_path, "complete")
    error = "no progress toward index complete in 1 s"
    (run_dir / "state.json").write_text(json.dumps(state | {"marker": None, "error": error}))
    report = report_of(run_dir)
    [run] = [c for c in report["validity"]["checks"] if c["name"] == "run"]
    assert (run["status"], run["detail"]) == ("failed", f"the run failed: {error}")
    assert report["validity"]["valid"] is False
    assert RunReport.ran(report).startswith(ran)
    assert RunReport.exit(report) == Exit.STOPPED
    assert [i["partial"] for i in report["intervals"]] == [False, True]


def test_a_run_stopped_in_order_only_after_its_schedule_ended_has_no_interval_partial(
    tmp_path: Path,
) -> None:
    run_dir = fixture(tmp_path, "stopped")
    rewrite(run_dir / "markers.jsonl", lambda markers: [markers[0], markers[2] | {"seq": 1}])
    report = report_of(run_dir)
    assert report["run"]["state"] == "stopped_early"
    assert [i["partial"] for i in report["intervals"]] == [False]


@pytest.mark.parametrize(
    "state", [{"state": "stopped_early", "at_once": True, "marker": None}, None]
)
def test_a_run_stopped_at_once_or_cut_off_is_partial_only_past_its_last_marker(
    tmp_path: Path, state: dict[str, Any] | None
) -> None:
    run_dir = fixture(tmp_path, "complete")
    if state:
        (run_dir / "state.json").write_text(json.dumps(state))
    else:
        (run_dir / "state.json").unlink()
    report = report_of(run_dir)
    assert report["run"]["state"] == ("stopped_early" if state else "cut_off")
    assert [i["partial"] for i in report["intervals"]] == [False, False]

    def one_more(samples: list[dict]) -> list[dict]:
        during = [s for s in samples if not s.get("after_stop")]
        return [*during, during[-1] | {"tick": 4, "time": 4.0}]

    rewrite(run_dir / "samples.jsonl", one_more)
    assert [i["partial"] for i in report_of(run_dir)["intervals"]] == [False, False, True]


def test_a_peak_not_reset_at_an_intervals_start_is_told_as_such(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(
        run_dir / "markers.jsonl",
        lambda markers: [m | {"peak_reset": m["tick"] != 2} for m in markers],
    )
    RunReport.write(run_dir)
    first, second = json.loads((run_dir / "report.json").read_text())["intervals"]
    assert first["server"]["peak_within_interval"] is True
    assert second["server"]["peak_within_interval"] is False
    text = (run_dir / "report.txt").read_text()
    assert text.count("(since before the interval: the peak was not reset)") == 1
    summary = (run_dir / "summary.md").read_text()
    assert summary.count(" (not reset) |") == 1
    assert "| 7.0 MB (not reset) |" in summary


def test_a_stall_the_kernel_does_not_report_is_no_number(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")

    def without_io_pressure(samples: list[dict]) -> list[dict]:
        for sample in samples:
            for reading in [sample.get("server"), *sample.get("processes", {}).values()]:
                if reading:
                    del reading["pressure"]["io"]
        return samples

    rewrite(run_dir / "samples.jsonl", without_io_pressure)
    RunReport.write(run_dir)
    first, _ = json.loads((run_dir / "report.json").read_text())["intervals"]
    assert first["server"]["stall_seconds"]["io"] is None
    assert first["processes"]["ingest-worker"]["stall_seconds"]["io"] is None
    assert first["processes"]["ingest-worker"]["stall_seconds"]["cpu"]["value"] == 0.0
    assert first["pointers"]["stall"] is None
    text = (run_dir / "report.txt").read_text()
    assert "server: stalled cpu 0.002 s, memory 0.000 s, io -" in text


def test_a_first_interval_that_starts_without_a_marker_has_a_peak_not_reset(
    tmp_path: Path,
) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(
        run_dir / "markers.jsonl",
        lambda markers: [m | {"seq": m["seq"] - 1} for m in markers[1:]],
    )
    first, second = report_of(run_dir)["intervals"]
    assert first["from"]["markers"] == []
    assert first["server"]["peak_within_interval"] is False
    assert second["server"]["peak_within_interval"] is True


def test_a_run_whose_ingest_fell_short_is_invalid(tmp_path: Path) -> None:
    report = report_of(fixture(tmp_path, "short"))
    assert report["validity"]["valid"] is False
    assert checks(report) == {
        "measured": "passed",
        "run": "failed",
        "ingest": "failed",
        "index": "passed",
        "restarts": "passed",
        "skipped": "passed",
        "errors": "passed",
        "queries": "not_made",
        "hits": "not_made",
    }
    [run, ingest] = [c for c in report["validity"]["checks"] if c["status"] == "failed"]
    assert run["detail"] == "the run failed: no progress toward ingest complete in 1 s"
    assert ingest["detail"] == "20 entries stored, of the 30 the corpus gives"
    assert (ingest["stored"]["value"], ingest["expected"]["value"]) == (20, 30)
    assert report["intervals"][-1]["partial"] is True
    assert report["intervals"][-1]["to"]["markers"][0]["marker"] == "no-progress"
    assert RunReport.exit(report) == Exit.INVALID
    assert RunReport.ran(report).startswith("failed at marker 2 (task-end backfill)")


def restarted(scrapes: list[dict]) -> list[dict]:
    starts = scrapes[-1]["metrics"]["taipe_starter_process_starts_total"]
    scrapes[-1]["metrics"]["taipe_starter_process_starts_total"] = [
        [labels, 2 if labels["process"] == "indexer" else count] for labels, count in starts
    ]
    return scrapes


def killed(scrapes: list[dict]) -> list[dict]:
    scrapes[-1]["metrics"]["taipe_starter_memory_pressure_kills_total"][1][1] = 1
    return scrapes


def failed_exit(scrapes: list[dict]) -> list[dict]:
    scrapes[-1]["metrics"]["taipe_starter_process_exits_failed_total"][2][1] = 1
    return scrapes


def oom_killed(samples: list[dict]) -> list[dict]:
    samples[3]["processes"]["indexer"]["memory_events"]["oom_kill"] = 1
    return samples


@pytest.mark.parametrize(
    ("series", "change", "detail"),
    [
        ("metrics.jsonl", restarted, "restarted: indexer"),
        ("metrics.jsonl", killed, "killed or failed: indexer"),
        ("metrics.jsonl", failed_exit, "killed or failed: indexer"),
        ("samples.jsonl", oom_killed, "killed or failed: indexer"),
    ],
)
def test_a_restarted_or_killed_process_fails_the_validity(
    tmp_path: Path, series: str, change: Callable[[list[dict]], list[dict]], detail: str
) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(run_dir / series, change)
    report = report_of(run_dir)
    assert report["validity"]["valid"] is False
    [failed] = [c for c in report["validity"]["checks"] if c["status"] == "failed"]
    assert (failed["name"], failed["detail"]) == ("restarts", detail)
    assert RunReport.exit(report) == Exit.INVALID


@pytest.mark.parametrize(
    ("fields", "detail"),
    [
        (
            {"message": "killed by a signal", "role": "indexer", "signal": 9},
            "indexer killed by a signal",
        ),
        (
            {"message": "exited with a failure", "role": "query-worker", "code": 1},
            "query-worker exited with a failure",
        ),
        (
            {"message": "killing the processes still running past the stop timeout"},
            "starter killing the processes still running past the stop timeout",
        ),
        (
            {"message": "restarting", "group": "query", "after": "512ms"},
            "query restarting",
        ),
        (
            {"message": "killed by the out-of-memory killer", "role": "indexer"},
            "indexer killed by the out-of-memory killer",
        ),
        (
            {
                "message": "killed for a system call its sandbox does not allow; the kernel log "
                "names it",
                "role": "metrics",
            },
            "metrics killed for a system call its sandbox does not allow; the kernel log names it",
        ),
        (
            {"message": "the indexer stopped beating, killing it"},
            "starter the indexer stopped beating, killing it",
        ),
        (
            {"message": "asked again to stop, killing the processes"},
            "starter asked again to stop, killing the processes",
        ),
        (
            {"message": "killing under memory pressure", "role": "verifier"},
            "verifier killing under memory pressure",
        ),
    ],
)
def test_a_process_killed_or_failed_as_the_server_stops_fails_the_validity(
    tmp_path: Path, fields: dict[str, Any], detail: str
) -> None:
    run_dir = fixture(tmp_path, "complete")
    exited = {"role": "starter", "level": "INFO", "fields": {"message": "exited", "role": "admin"}}
    stopping = {"role": "starter", "level": "WARN", "fields": fields}
    rewrite(run_dir / "server.jsonl", lambda events: [*events[:4], exited, stopping, events[4]])
    report = report_of(run_dir)
    [failed] = [c for c in report["validity"]["checks"] if c["status"] == "failed"]
    assert (failed["name"], failed["detail"]) == ("restarts", f"the starter reported: {detail}")
    assert RunReport.exit(report) == Exit.INVALID


def test_a_kill_the_starter_reported_is_checked_without_a_scrape(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(
        run_dir / "metrics.jsonl",
        lambda scrapes: [{k: v for k, v in s.items() if k != "metrics"} for s in scrapes],
    )
    killed = {"level": "WARN", "fields": {"message": "killing under memory pressure"}}
    rewrite(run_dir / "server.jsonl", lambda events: [*events, killed])
    assert checks(report_of(run_dir))["restarts"] == "failed"


@pytest.mark.parametrize("series", ["server.jsonl", "collector.jsonl"])
def test_an_event_at_error_level_fails_the_validity(tmp_path: Path, series: str) -> None:
    run_dir = fixture(tmp_path, "complete")
    error = {"level": "ERROR", "fields": {"message": "it broke", "error": f"in {TOPIC}"}}
    rewrite(run_dir / series, lambda events: [*events, error])
    report = report_of(run_dir)
    assert report["validity"]["valid"] is False
    [failed] = [c for c in report["validity"]["checks"] if c["status"] == "failed"]
    assert failed["name"] == "errors"
    assert failed["detail"] == f"events at error level: {series.split('.')[0]}: it broke"
    assert TOPIC not in json.dumps(report)


def test_a_skipped_entry_fails_the_validity(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    skipped = {
        "level": "WARN",
        "fields": {"message": "skipping the entry, which failed the indexer twice"},
    }
    rewrite(run_dir / "server.jsonl", lambda events: [*events, skipped])
    report = report_of(run_dir)
    assert checks(report)["skipped"] == "failed"
    assert report["validity"]["valid"] is False


def test_more_entries_stored_than_the_corpus_gives_fail_the_validity(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(
        run_dir / "status.jsonl",
        lambda topics: [topics[0] | {"log_end": 31, "index_position": 31}],
    )
    report = report_of(run_dir)
    [ingest] = [c for c in report["validity"]["checks"] if c["name"] == "ingest"]
    assert ingest["status"] == "failed"
    assert ingest["detail"] == "31 entries stored, of the 30 the corpus gives"
    assert checks(report)["index"] == "passed"


@pytest.mark.parametrize("name", ["complete", "short"])
def test_a_run_not_stopped_early_without_status_fails_its_end_state(
    tmp_path: Path, name: str
) -> None:
    run_dir = fixture(tmp_path, name)
    (run_dir / "status.jsonl").unlink()
    report = report_of(run_dir)
    for check in report["validity"]["checks"]:
        if check["name"] in ("ingest", "index"):
            assert (check["status"], check["detail"]) == (
                "failed",
                "`status` was not read after the server stopped",
            )
    assert report["validity"]["valid"] is False


def test_a_failed_run_whose_server_did_not_stop_cleanly_says_so(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "short")
    (run_dir / "status.jsonl").unlink()
    rewrite(run_dir / "samples.jsonl", lambda samples: samples[:-1])
    report = report_of(run_dir)
    details = {c["name"]: (c["status"], c["detail"]) for c in report["validity"]["checks"]}
    unstopped = ("failed", "the server did not stop cleanly, so `status` was not read")
    assert details["ingest"] == details["index"] == unstopped


def test_an_index_behind_its_log_at_the_end_fails_the_validity(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(
        run_dir / "status.jsonl",
        lambda topics: [topics[0] | {"index_position": 29, "entries_behind": 1}],
    )
    report = report_of(run_dir)
    [index] = [c for c in report["validity"]["checks"] if c["name"] == "index"]
    assert index["status"] == "failed"
    assert index["detail"] == "the index position is 29 at the log end 30"
    assert report["validity"]["valid"] is False


def test_a_log_that_could_not_be_read_fails_the_end_state(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(
        run_dir / "status.jsonl",
        lambda topics: [topics[0] | {"log_end": None, "log_error": "it broke"}],
    )
    report = report_of(run_dir)
    details = {c["name"]: (c["status"], c["detail"]) for c in report["validity"]["checks"]}
    assert details["ingest"] == ("failed", "a topic's log could not be read")
    assert details["index"] == ("failed", "a topic's log or index could not be read")


def test_a_log_whose_end_was_read_with_an_error_fails_the_end_state(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(run_dir / "status.jsonl", lambda topics: [topics[0] | {"log_error": "it broke"}])
    details = {c["name"]: c["detail"] for c in report_of(run_dir)["validity"]["checks"]}
    assert details["ingest"] == "a topic's log could not be read"


def test_an_index_that_could_not_be_read_fails_the_end_state(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(run_dir / "status.jsonl", lambda topics: [topics[0] | {"index_error": "it broke"}])
    report = report_of(run_dir)
    [index] = [c for c in report["validity"]["checks"] if c["name"] == "index"]
    assert (index["status"], index["detail"]) == (
        "failed",
        "a topic's log or index could not be read",
    )
    assert checks(report)["ingest"] == "passed"


def test_status_without_a_topic_fails_the_end_state(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(run_dir / "status.jsonl", lambda topics: [])
    details = {c["name"]: c["detail"] for c in report_of(run_dir)["validity"]["checks"]}
    assert details["index"] == "no topic was read"
    assert details["ingest"] == "0 entries stored, of the 30 the corpus gives"


def test_only_live_topics_count_in_the_end_state(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    deleted = {"kind": "topic", "state": "deleted", "log_end": None, "index_position": None}
    rewrite(run_dir / "status.jsonl", lambda topics: [*topics, deleted])
    report = report_of(run_dir)
    assert checks(report)["ingest"] == "passed"
    assert checks(report)["index"] == "passed"


@pytest.mark.parametrize(("position", "status"), [(30, "passed"), (29, "failed")])
def test_a_run_stopped_at_ingest_that_reached_index_complete_checks_its_index(
    tmp_path: Path, position: int, status: str
) -> None:
    run_dir = fixture(tmp_path, "complete")
    manifest = json.loads((run_dir / "manifest.json").read_text())
    manifest["scenario"]["table"]["run"]["stop_after"] = "ingest"
    (run_dir / "manifest.json").write_text(json.dumps(manifest))
    rewrite(run_dir / "status.jsonl", lambda topics: [topics[0] | {"index_position": position}])
    assert checks(report_of(run_dir))["index"] == status


def test_a_run_that_does_not_wait_for_indexing_does_not_check_it(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    manifest = json.loads((run_dir / "manifest.json").read_text())
    manifest["scenario"]["table"]["run"]["stop_after"] = "ingest"
    (run_dir / "manifest.json").write_text(json.dumps(manifest))
    rewrite(run_dir / "markers.jsonl", lambda markers: markers[:3])
    rewrite(run_dir / "status.jsonl", lambda topics: [topics[0] | {"index_position": 20}])
    report = report_of(run_dir)
    assert checks(report)["index"] == "not_made"
    assert report["validity"]["valid"] is True


def test_a_run_without_a_backfill_does_not_check_its_ingest(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    manifest = json.loads((run_dir / "manifest.json").read_text())
    manifest["scenario"]["table"]["task"] = []
    manifest["scenario"]["table"]["run"] = {"data": "/fixture"}
    (run_dir / "manifest.json").write_text(json.dumps(manifest))
    rewrite(run_dir / "markers.jsonl", lambda markers: [])
    rewrite(run_dir / "status.jsonl", lambda topics: [topics[0] | {"log_end": 0}])
    report = report_of(run_dir)
    assert checks(report)["ingest"] == "not_made"
    assert checks(report)["index"] == "not_made"
    assert report["validity"]["load"] == []
    assert len(report["intervals"]) == 1
    [measured] = [c for c in report["validity"]["checks"] if c["name"] == "measured"]
    assert (measured["status"], measured["detail"]) == ("failed", "the scenario has no task")
    assert report["validity"]["valid"] is False
    assert RunReport.exit(report) == Exit.INVALID


def test_a_backfill_of_a_corpus_that_gives_no_entries_measured_nothing(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    manifest = json.loads((run_dir / "manifest.json").read_text())
    manifest["corpus"]["entries"] = 0
    (run_dir / "manifest.json").write_text(json.dumps(manifest))
    rewrite(
        run_dir / "markers.jsonl",
        lambda markers: [markers[1] | {"seq": 0, "tick": 0}, markers[3] | {"seq": 1, "tick": 0}],
    )
    rewrite(run_dir / "samples.jsonl", lambda samples: [samples[0], samples[-1]])
    rewrite(run_dir / "metrics.jsonl", lambda scrapes: scrapes[:1])
    rewrite(
        run_dir / "status.jsonl", lambda topics: [topics[0] | {"log_end": 0, "index_position": 0}]
    )
    report = report_of(run_dir)
    assert report["intervals"] == []
    assert checks(report)["ingest"] == "passed"
    assert checks(report)["index"] == "passed"
    [measured] = [c for c in report["validity"]["checks"] if c["name"] == "measured"]
    assert measured["status"] == "failed"
    assert measured["detail"] == ("the corpus gives no entries; the run started no task")
    assert report["validity"]["valid"] is False
    assert RunReport.exit(report) == Exit.INVALID


def test_a_run_stopped_before_its_second_sample_measured_nothing(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "stopped")
    rewrite(
        run_dir / "markers.jsonl",
        lambda markers: [m | {"tick": 0, "time": 0.0} for m in markers],
    )
    rewrite(run_dir / "samples.jsonl", lambda samples: [samples[0], samples[-1]])
    report = report_of(run_dir)
    assert report["intervals"] == []
    assert checks(report)["measured"] == "failed"
    assert report["validity"]["valid"] is False
    assert RunReport.exit(report) == Exit.STOPPED


def test_a_run_stopped_before_its_task_started_measured_nothing(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "stopped")
    manifest = json.loads((run_dir / "manifest.json").read_text())
    manifest["scenario"]["table"]["task"][0]["start"] = {"elapsed": "5m"}
    (run_dir / "manifest.json").write_text(json.dumps(manifest))
    rewrite(run_dir / "markers.jsonl", lambda markers: [markers[1] | {"seq": 0}])
    report = report_of(run_dir)
    assert len(report["intervals"]) == 1
    [measured] = [c for c in report["validity"]["checks"] if c["name"] == "measured"]
    assert (measured["status"], measured["detail"]) == ("failed", "the run started no task")
    assert report["validity"]["valid"] is False


def test_a_run_whose_task_started_at_its_last_sample_measured_nothing(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "stopped")
    rewrite(run_dir / "markers.jsonl", lambda markers: [m | {"tick": 2} for m in markers])
    report = report_of(run_dir)
    assert len(report["intervals"]) == 1
    [measured] = [c for c in report["validity"]["checks"] if c["name"] == "measured"]
    assert measured["detail"] == "the run has no interval after a task's start"
    assert report["validity"]["valid"] is False


def test_scrapes_without_the_starters_metrics_do_not_check_restarts(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    rewrite(
        run_dir / "metrics.jsonl",
        lambda scrapes: [
            {k: v for k, v in s.items() if k != "metrics"} | {"error": "no"} for s in scrapes
        ],
    )
    report = report_of(run_dir)
    assert checks(report)["restarts"] == "not_made"
    assert report["intervals"][0]["server"]["ingest"] is None
    assert report["validity"]["load"][0]["busy_refusals"] is None
    assert report["validity"]["load"][0]["collector_set_the_pace"] is False


def test_a_collector_short_of_a_core_did_not_set_the_pace(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")

    def slower(samples: list[dict]) -> list[dict]:
        samples[2]["clients"]["collector"]["cpu"]["usage_usec"] -= 120000
        return samples

    rewrite(run_dir / "samples.jsonl", slower)
    [load] = report_of(run_dir)["validity"]["load"]
    assert load["collector_cores"]["value"] == pytest.approx(0.89)
    assert load["collector_set_the_pace"] is False


def test_a_busy_refusal_while_the_backfill_ran_is_stated(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")

    def refused(scrapes: list[dict]) -> list[dict]:
        scrapes[2]["metrics"]["taipe_ingest_requests_failed_total"][0][1] = 4
        return scrapes

    rewrite(run_dir / "metrics.jsonl", refused)
    [load] = report_of(run_dir)["validity"]["load"]
    assert load["busy_refusals"]["value"] == 4
    assert load["collector_set_the_pace"] is False


def test_a_bad_line_before_the_last_of_a_series_is_refused(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    lines = (run_dir / "markers.jsonl").read_text().splitlines()
    (run_dir / "markers.jsonl").write_text("\n".join([lines[0], '{"seq"', *lines[1:]]) + "\n")
    with pytest.raises(ValueError):
        Recorded.read(run_dir)


def test_an_interval_where_no_process_used_cpu_or_stalled_points_nowhere(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")

    def idle(samples: list[dict]) -> list[dict]:
        samples[3]["processes"] = samples[2]["processes"]
        return samples

    rewrite(run_dir / "samples.jsonl", idle)
    _, second = report_of(run_dir)["intervals"]
    assert second["pointers"] == {"cpu_share": None, "stall": None, "query_tags": []}
    assert second["processes"]["indexer"]["cpu_share"] is None


def test_the_summary_states_the_load_and_limits_and_the_text_the_clients(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    RunReport.write(run_dir)
    summary = (run_dir / "summary.md").read_text()
    assert (
        "- Load: backfill: the collector used 0.95 cores over 2.000 s, the ingest front refused "
        "0 requests as busy: the collector set the pace\n"
    ) in summary
    assert "- Limits: CPU throttled in 3 periods, for 0.080 s\n" in summary
    assert (
        "- Limits: memory events, the server's counting its processes': server high 2, indexer high 2\n"
        in summary
    )
    text = (run_dir / "report.txt").read_text().splitlines()
    [collector] = [line for line in text if line.startswith("  collector ")][:1]
    assert collector.split()[1:4] == ["1.900", "s", "0.95"]
    assert any(line.startswith("  driver ") for line in text)


def test_a_run_still_running_is_not_reported(tmp_path: Path) -> None:
    run_dir = fixture(tmp_path, "complete")
    (run_dir / "state.json").write_text('{"state": "running", "marker": null}')
    held = os.open(run_dir, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(held, fcntl.LOCK_EX)
        with pytest.raises(UsageError, match="still running"):
            Recorded.read(run_dir)
    finally:
        os.close(held)


def test_the_report_command_writes_the_report_and_exits_as_the_run_ended(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    for name, code, said in (
        ("complete", Exit.VALID, "valid"),
        ("stopped", Exit.STOPPED, "valid"),
        ("short", Exit.INVALID, "invalid, failing run, ingest"),
    ):
        run_dir = fixture(tmp_path, name)
        assert main(["report", str(run_dir)]) == code
        for written in (RunReport.JSON, RunReport.TEXT, RunReport.SUMMARY):
            assert (run_dir / written).is_file()
        assert f"reported in {run_dir / RunReport.TEXT}: {said}\n" in capfd.readouterr().err


def test_the_report_command_leaves_the_stop_signals_to_python(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def handlers() -> dict[int, Any]:
        return {signum: signal.getsignal(signum) for signum in Interrupted.SIGNALS}

    during = []

    def write(path: Path) -> dict[str, Any]:
        during.append(handlers())
        raise UsageError("stop here")

    monkeypatch.setattr(RunReport, "write", write)
    before = handlers()
    assert main(["report", str(tmp_path)]) == Exit.USAGE
    assert during == [before]


def test_a_directory_that_is_no_run_directory_is_a_usage_error(
    tmp_path: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    assert main(["report", str(tmp_path)]) == Exit.USAGE
    assert f"{tmp_path} is not a run directory" in capfd.readouterr().err


def test_status_is_kept_for_its_topic_records_alone(tmp_path: Path) -> None:
    records = [
        {"kind": "stream", "topic": TOPIC, "identity": "bb", "path": "/home/someone/a.jsonl"},
        {"kind": "topic", "id": TOPIC, "name": "perf", "log_end": 3},
        {"kind": "identity", "id": "bb", "name": "collector"},
        {"kind": "server", "processes": False, "reason": "unreachable"},
    ]
    body = "\n".join(f"echo '{json.dumps(record)}'" for record in records)
    server = script(tmp_path / "taipe-server", f'[ "$1" = status ] || exit 9\n{body}\nexit 1')
    assert Server.topics(server, tmp_path / "server.toml") == [records[1]]


def test_status_that_printed_nothing_and_failed_is_not_kept(tmp_path: Path) -> None:
    server = script(tmp_path / "taipe-server", "exit 1")
    assert Server.topics(server, tmp_path / "server.toml") is None
    assert Server.topics(tmp_path / "missing", tmp_path / "server.toml") is None
    printed_none = script(tmp_path / "quiet", "exit 0")
    assert Server.topics(printed_none, tmp_path / "server.toml") == []


def profiled(path: Path) -> Path:
    manifest = json.loads((path / "manifest.json").read_text())
    (path / "manifest.json").write_text(json.dumps(manifest | {"profiled": True}))
    return path


def test_a_profiled_run_reports_each_process_of_each_interval_from_its_profile(
    tmp_path: Path,
) -> None:
    run = profiled(fixture(tmp_path, "complete"))
    (run / "profile").mkdir()
    indexer = {
        "samples": 1500,
        "on_cpu": 1.5,
        "off_cpu": 4.5,
        "folded": "profile/0-2/indexer.folded",
        "flamegraph": "profile/0-2/indexer.svg",
    }
    starter = {
        "samples": 0,
        "on_cpu": 0.0,
        "off_cpu": 2.0,
        "folded": None,
        "flamegraph": None,
    }
    (run / "profile" / "profile.json").write_text(
        json.dumps(
            {
                "unplaced": 7,
                "intervals": [
                    {"from": 0, "to": 2, "processes": {"indexer": indexer, "starter": starter}},
                    {"from": 2, "to": 3, "processes": {}},
                ],
            }
        )
    )
    RunReport.write(run)
    report = json.loads((run / "report.json").read_text())
    assert report["run"]["profiled"] is True
    assert report["profile"] == {
        "made": True,
        "unplaced_samples": {"value": 7, "unit": "samples", "class": "resource"},
    }
    first, second = report["intervals"]
    assert first["profile"]["indexer"] == {
        "samples": {"value": 1500, "unit": "samples", "class": "resource"},
        "on_cpu": {"value": 1.5, "unit": "seconds", "class": "resource"},
        "off_cpu": {"value": 4.5, "unit": "seconds", "class": "timing"},
        "folded": "profile/0-2/indexer.folded",
        "flamegraph": "profile/0-2/indexer.svg",
    }
    assert first["profile"]["starter"]["flamegraph"] is None
    assert second["profile"] == {}
    text = (run / "report.txt").read_text()
    assert (
        "Profile: flame graphs of each process and interval under profile/; 7 samples placed in "
        "no interval or process\n"
    ) in text
    assert (
        "  profile: indexer: 1500 samples, on CPU 1.500 s, off CPU 4.500 s, "
        "profile/0-2/indexer.svg\n"
        "  profile: starter: 0 samples, on CPU 0.000 s, off CPU 2.000 s\n"
    ) in text
    assert "  profile: no samples\n" in text
    assert (
        "- Profile: flame graphs of each process and interval under profile/"
        in (run / "summary.md").read_text()
    )


def test_a_run_profiled_without_a_profile_made_says_so_and_one_not_profiled_has_none(
    tmp_path: Path,
) -> None:
    report = report_of(profiled(fixture(tmp_path, "complete")))
    assert report["profile"] == {"made": False, "unplaced_samples": None}
    assert [interval["profile"] for interval in report["intervals"]] == [None, None]
    assert "Profile: recorded, but no profile was made\n" in Text.render(report)
    report = report_of(fixture(tmp_path, "stopped"))
    assert report["profile"] is None
    assert "Profile: not recorded\n" in Text.render(report)
    assert "Profile" not in Summary.render(report)


def test_a_profile_cut_short_is_reported_as_not_made(tmp_path: Path) -> None:
    run = profiled(fixture(tmp_path, "complete"))
    (run / "profile").mkdir()
    (run / "profile" / "profile.json").write_text('{"unplaced": 7, "interv')
    RunReport.write(run)
    report = json.loads((run / "report.json").read_text())
    assert report["profile"] == {"made": False, "unplaced_samples": None}
    assert [interval["profile"] for interval in report["intervals"]] == [None, None]
