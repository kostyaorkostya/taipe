import re
import socket
import time
from pathlib import Path
from typing import ClassVar

type Labels = dict[str, str]
type Metrics = dict[str, list[tuple[Labels, int | float]]]


class ScrapeError(Exception):
    """The metrics socket gave no metrics."""


class Scrape:
    """A read of every metric the metrics server serves on the metrics socket."""

    BYTES = 4 << 20
    WITHIN = 5.0
    REQUEST = b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    SAMPLE = re.compile(r"([A-Za-z_:][A-Za-z0-9_:]*)(?:\{(.*)\})?\s+(\S+)(?:\s+\S+)?")
    LABEL = re.compile(r'\s*([A-Za-z_][A-Za-z0-9_]*)="((?:[^"\\]|\\.)*)"\s*(?:,|$)')
    ESCAPES: ClassVar[dict[str, str]] = {"\\\\": "\\", '\\"': '"', "\\n": "\n"}

    @classmethod
    def fetch(cls, path: Path) -> str:
        """Returns the body of the metrics server's answer to `GET /metrics` on the socket at
        `path`, at most `BYTES` long. Each wait on the socket is at most `WITHIN` seconds, and
        once `WITHIN` seconds have passed since connecting, it reads only what has already come.

        Raises `ScrapeError` or `OSError` when it has none.
        """
        deadline = time.monotonic() + cls.WITHIN
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            peer.settimeout(cls.WITHIN)
            peer.connect(str(path))
            peer.sendall(cls.REQUEST)
            answer = bytearray()
            while chunk := peer.recv(1 << 16):
                answer += chunk
                if len(answer) > cls.BYTES:
                    raise ScrapeError(f"the answer passed {cls.BYTES} bytes")
                peer.settimeout(max(deadline - time.monotonic(), 0.001))
        head, found, body = bytes(answer).partition(b"\r\n\r\n")
        status, *fields = head.split(b"\r\n")
        if not found or status.split()[1:2] != [b"200"]:
            raise ScrapeError(f"the answer was {head[:80]!r}")
        lengths = [
            value.strip()
            for name, _, value in (field.partition(b":") for field in fields)
            if name.strip().lower() == b"content-length"
        ]
        if len(lengths) != 1 or not lengths[0].isdigit():
            raise ScrapeError("the answer gives no Content-Length")
        if len(body) != int(lengths[0]):
            raise ScrapeError(
                f"the answer holds {len(body)} bytes of the {int(lengths[0])} it gives"
            )
        return body.decode(errors="replace")

    @classmethod
    def parse(cls, text: str) -> Metrics:
        """Returns the series of Prometheus's text format, version 0.0.4, by metric name: each
        series's labels and value. Comments and lines that are not a series are left out."""
        metrics: Metrics = {}
        for line in text.splitlines():
            if line.startswith("#") or not (sample := cls.SAMPLE.fullmatch(line.strip())):
                continue
            name, labels, value = sample.groups()
            try:
                number = float(value)
            except ValueError:
                continue
            metrics.setdefault(name, []).append(
                (cls.labels(labels or ""), int(number) if number.is_integer() else number)
            )
        return metrics

    @classmethod
    def labels(cls, text: str) -> Labels:
        labels: Labels = {}
        for match in cls.LABEL.finditer(text):
            name, value = match.groups()
            labels[name] = re.sub(r"\\.", lambda e: cls.ESCAPES.get(e[0], e[0]), value)
        return labels

    @staticmethod
    def total(metrics: Metrics, name: str) -> int:
        """Returns the sum of the series of the metric `name`, 0 when it has none."""
        return int(sum(value for _, value in metrics.get(name, [])))
