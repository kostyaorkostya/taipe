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
        head, found, raw_body = bytes(answer).partition(b"\r\n\r\n")
        status, *fields = head.split(b"\r\n")
        if not found or status.split()[1:2] != [b"200"]:
            raise ScrapeError(f"the answer was {head[:80]!r}")
        encodings: list[bytes] = []
        lengths: list[bytes] = []
        for field in fields:
            name, sep, value = field.partition(b":")
            if not sep:
                continue
            key = name.strip(b" \t").lower()
            if key == b"transfer-encoding":
                encodings.append(value.strip(b" \t"))
            elif key == b"content-length":
                lengths.append(value.strip(b" \t"))
        if encodings and lengths:
            raise ScrapeError("the answer gives both Transfer-Encoding and Content-Length")
        if encodings:
            if len(encodings) != 1 or encodings[0].lower() != b"chunked":
                raise ScrapeError("the answer gives an unsupported Transfer-Encoding")
            body = cls._decode_chunked(raw_body)
        elif lengths:
            if len(lengths) != 1 or not lengths[0].isdigit():
                raise ScrapeError("the answer gives no Content-Length")
            if len(raw_body) != int(lengths[0]):
                raise ScrapeError(
                    f"the answer holds {len(raw_body)} bytes of the {int(lengths[0])} it gives"
                )
            body = raw_body
        else:
            raise ScrapeError("the answer gives no Content-Length or Transfer-Encoding")
        return body.decode(errors="replace")

    @staticmethod
    def _decode_chunked(raw: bytes) -> bytes:
        out = bytearray()
        pos = 0
        total = len(raw)
        while True:
            end = raw.find(b"\r\n", pos)
            if end == -1:
                raise ScrapeError("the answer's chunked body is cut short")
            line = raw[pos:end]
            if b"\r" in line or b"\n" in line:
                raise ScrapeError("the answer has an invalid chunk size")
            hex_end = 0
            while hex_end < len(line) and line[hex_end] in b"0123456789abcdefABCDEF":
                hex_end += 1
            if hex_end == 0:
                raise ScrapeError("the answer has an invalid chunk size")
            rest = line[hex_end:]
            if rest:
                after_bws = rest.lstrip(b" \t")
                if not after_bws.startswith(b";"):
                    raise ScrapeError("the answer has an invalid chunk size")
                if any((b < 0x20 and b != 0x09) or b == 0x7F for b in after_bws[1:]):
                    raise ScrapeError("the answer has an invalid chunk size")
            size = int(line[:hex_end], 16)
            pos = end + 2
            if size == 0:
                while True:
                    end = raw.find(b"\r\n", pos)
                    if end == -1:
                        raise ScrapeError("the answer's chunked body is cut short")
                    trailer = raw[pos:end]
                    if b"\r" in trailer or b"\n" in trailer:
                        raise ScrapeError("the answer has a malformed trailer")
                    pos = end + 2
                    if not trailer:
                        break
                if pos != total:
                    raise ScrapeError("the answer has trailing bytes past its end")
                return bytes(out)
            if pos + size + 2 > total:
                raise ScrapeError("the answer's chunked body is cut short")
            if raw[pos + size : pos + size + 2] != b"\r\n":
                raise ScrapeError("the answer has a malformed chunk")
            out += raw[pos : pos + size]
            pos += size + 2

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
