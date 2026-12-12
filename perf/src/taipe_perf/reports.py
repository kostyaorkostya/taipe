import json
import queue
import threading
from collections.abc import Callable
from pathlib import Path
from typing import IO, Any

from taipe_perf.exit import Interrupted

type Report = dict[str, Any]


class Reports:
    """What a process writes on standard error, appended to a file as JSON objects as it comes.
    The reports `wanted` picks are handed on through `found`, then `None` once the process's
    standard error ends. The thread that reads them blocks the stop signals."""

    def __init__(
        self, stderr: IO[bytes], path: Path, wanted: Callable[[Report], bool] = lambda _: False
    ) -> None:
        self.found: queue.Queue[Report | None] = queue.Queue()
        self.last: Report | None = None
        self.pumping = threading.Thread(target=self.pump, args=(stderr, path, wanted), daemon=True)
        with Interrupted.spawning():
            self.pumping.start()

    def pump(self, stderr: IO[bytes], path: Path, wanted: Callable[[Report], bool]) -> None:
        with open(path, "ab") as out:
            for line in stderr:
                report = self.parse(line)
                out.write(json.dumps(report).encode() + b"\n")
                out.flush()
                self.last = report
                if wanted(report):
                    self.found.put(report)
        self.found.put(None)

    def said(self) -> str:
        """Returns the last report, as `: <message>`, or nothing without one."""
        return f": {self.message(self.last)}" if self.last else ""

    @staticmethod
    def parse(line: bytes) -> Report:
        """Returns a line of a process's standard error as a report; a line that is not a JSON
        object, as a process writes when it fails before reading its configuration, as its `text`."""
        text = line.decode(errors="replace").rstrip("\n")
        try:
            report = json.loads(text)
        except ValueError:
            return {"text": text}
        return report if isinstance(report, dict) else {"text": text}

    @staticmethod
    def message(report: Report) -> str:
        fields = report.get("fields", {})
        if "message" not in fields:
            return report.get("text", json.dumps(report))
        error = fields.get("error")
        return f"{fields['message']}: {error}" if error else fields["message"]
