from pathlib import Path

import pytest
from support import MetricsPeer

from taipe_perf.metrics import Scrape, ScrapeError

EXPOSITION = r"""# HELP taipe_build_info The build the server runs.
# TYPE taipe_build_info gauge
taipe_build_info{sha256="ab12",label="rev \"7\" \\ main\nnext"} 1
# HELP taipe_ingest_entries_total Entries the ingest worker's appends committed.
# TYPE taipe_ingest_entries_total counter
taipe_ingest_entries_total{process="ingest-worker"} 97
taipe_index_entries_behind{process="indexer"} 0
taipe_ingest_commit_duration_seconds_bucket{process="ingest-worker",le="0.000016"} 0
taipe_ingest_commit_duration_seconds_bucket{process="ingest-worker",le="+Inf"} 3
taipe_ingest_commit_duration_seconds_sum{process="ingest-worker"} 0.004096
taipe_ingest_commit_duration_seconds_count{process="ingest-worker"} 3
taipe_ingest_requests_failed_total{process="ingest-front",reason="busy"} 2
taipe_ingest_requests_failed_total{process="ingest-front",reason="denied"} 1
taipe_plain 5 1700000000000

not a series
"""


OK = b"HTTP/1.1 200 OK\r\nContent-Length: %s\r\nConnection: close\r\n\r\n"
LINE = b'taipe_ingest_entries_total{process="ingest-worker"} 97\n'


def test_a_scrape_is_read_by_metric_with_each_series_labels_and_value() -> None:
    metrics = Scrape.parse(EXPOSITION)
    assert metrics["taipe_build_info"] == [
        ({"sha256": "ab12", "label": 'rev "7" \\ main\nnext'}, 1)
    ]
    assert metrics["taipe_ingest_entries_total"] == [({"process": "ingest-worker"}, 97)]
    assert metrics["taipe_ingest_commit_duration_seconds_bucket"] == [
        ({"process": "ingest-worker", "le": "0.000016"}, 0),
        ({"process": "ingest-worker", "le": "+Inf"}, 3),
    ]
    assert metrics["taipe_ingest_commit_duration_seconds_sum"] == [
        ({"process": "ingest-worker"}, 0.004096)
    ]
    assert metrics["taipe_plain"] == [({}, 5)]
    assert "not" not in metrics
    assert Scrape.total(metrics, "taipe_ingest_requests_failed_total") == 3
    assert Scrape.total(metrics, "taipe_absent_total") == 0


def test_a_scrape_fetches_the_body_of_the_answer_to_get_metrics(metrics_peer: MetricsPeer) -> None:
    metrics_peer.answer(MetricsPeer.ok(EXPOSITION.encode()))
    assert Scrape.fetch(metrics_peer.path) == EXPOSITION
    metrics_peer.close()
    assert metrics_peer.asked[0].startswith(b"GET /metrics HTTP/1.1\r\n")


@pytest.mark.parametrize(
    ("answer", "expected"),
    [
        (MetricsPeer.chunked(EXPOSITION.encode()), EXPOSITION),
        (MetricsPeer.chunked(EXPOSITION.encode(), chunk_size=7), EXPOSITION),
        (MetricsPeer.chunked(b""), ""),
        (
            (
                b"HTTP/1.1 200 OK\r\ntransfer-encoding: \tChunked \r\nConnection: close\r\n\r\n"
                b"5;ext=1\r\nhello\r\n6 ;k=v\r\n world\r\n0;last=1\r\nX-Trailer: ok\r\n\r\n"
            ),
            "hello world",
        ),
    ],
)
def test_a_scrape_decodes_chunked_answers(
    metrics_peer: MetricsPeer, answer: bytes, expected: str
) -> None:
    metrics_peer.answer(answer)
    assert Scrape.fetch(metrics_peer.path) == expected
    metrics_peer.close()


@pytest.mark.parametrize(
    ("answer", "error"),
    [
        (b"HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n", "the answer was"),
        (b"HTTP/1.1 200 OK\r\nConnection: cl", "the answer was"),
        (b"", "the answer was"),
        (OK % b"40" + LINE, "the answer holds 55 bytes of the 40 it gives"),
        (OK % b"4096" + LINE, "the answer holds 55 bytes of the 4096 it gives"),
        (
            b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nx\n",
            "the answer gives no Content-Length or Transfer-Encoding",
        ),
        (
            b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n" + b"x" * Scrape.BYTES,
            f"the answer passed {Scrape.BYTES} bytes",
        ),
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 0\r\n\r\n0\r\n\r\n",
            "the answer gives both Transfer-Encoding and Content-Length",
        ),
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\n0\r\n\r\n",
            "the answer gives an unsupported Transfer-Encoding",
        ),
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n",
            "the answer has an invalid chunk size",
        ),
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1 \r\na\r\n0\r\n\r\n",
            "the answer has an invalid chunk size",
        ),
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n",
            "the answer's chunked body is cut short",
        ),
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nab0\r\n\r\n",
            "the answer has a malformed chunk",
        ),
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\nextra",
            "the answer has trailing bytes past its end",
        ),
        (
            MetricsPeer.chunked(b"x" * Scrape.BYTES),
            f"the answer passed {Scrape.BYTES} bytes",
        ),
    ],
)
def test_an_answer_that_holds_no_metrics_is_a_failed_scrape(
    metrics_peer: MetricsPeer, answer: bytes, error: str
) -> None:
    metrics_peer.answer(answer)
    with pytest.raises(ScrapeError, match=error):
        Scrape.fetch(metrics_peer.path)


def test_a_socket_nobody_listens_on_is_a_failed_scrape(tmp_path: Path) -> None:
    with pytest.raises(OSError):
        Scrape.fetch(tmp_path / "none.sock")
