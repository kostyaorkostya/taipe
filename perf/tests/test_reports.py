import io
from pathlib import Path

from taipe_perf.reports import Reports


def said(tmp_path: Path, written: bytes) -> str:
    reports = Reports(io.BytesIO(written), tmp_path / "reports.jsonl")
    reports.pumping.join(60)
    assert not reports.pumping.is_alive()
    return reports.said()


def test_the_last_report_is_said_by_its_message_alone(tmp_path: Path) -> None:
    written = (
        b'{"fields": {"message": "connected"}}\n'
        b'{"fields": {"message": "cannot send a file", "error": "in /home/someone/a.jsonl"}}\n'
    )
    assert said(tmp_path, written) == ": cannot send a file (see reports.jsonl)"


def test_a_line_that_is_no_report_is_said_as_its_text(tmp_path: Path) -> None:
    assert said(tmp_path, b"refused\n") == ": refused (see reports.jsonl)"


def test_a_report_without_a_message_is_not_said(tmp_path: Path) -> None:
    assert said(tmp_path, b'{"fields": {"error": "in /home/someone/a.jsonl"}}\n') == ""
    assert said(tmp_path, b"") == ""
