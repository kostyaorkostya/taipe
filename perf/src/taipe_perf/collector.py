import signal
import subprocess
from pathlib import Path
from typing import Self

from taipe_perf.cgroup import Cgroup
from taipe_perf.config import Table
from taipe_perf.corpus import Corpus
from taipe_perf.exit import RunFailed
from taipe_perf.reports import Reports


class Collector:
    """A collector backfilling the corpus, started from its binary in a cgroup, its reports
    appended to a file as they come."""

    STOP_WAIT = 30.0
    ROOT = "corpus"
    RESCAN = "1s"

    def __init__(self, process: subprocess.Popen[bytes], reports: Path) -> None:
        self.process = process
        assert process.stderr is not None
        self.reports = Reports(process.stderr, reports)

    @classmethod
    def config(cls, address: str, credential: Path, corpus: Corpus) -> Table:
        """Returns the configuration of a collector that sends the corpus to the ingest listener
        at `address`. It rescans every `RESCAN`, so that write-once files, sent once two scans
        agree, do not hold up the backfill."""
        return {
            "server": address,
            "credential": str(credential),
            "rescan": cls.RESCAN,
            "log": {"format": "json"},
            "root": [
                {
                    "name": cls.ROOT,
                    "path": str(corpus.root.absolute()),
                    "harness": corpus.harness,
                    "transcripts": corpus.transcripts,
                    "write_once": corpus.write_once,
                }
            ],
        }

    @classmethod
    def start(cls, binary: Path, config: Path, cgroup: Path, reports: Path) -> Self:
        """Starts the collector in `cgroup` on `config`, appending each line it writes on standard
        error to `reports`, as JSON.

        Raises `RunFailed` when it cannot be started.
        """
        try:
            process = Cgroup.start(cgroup, [binary, "--config", config])
        except OSError as error:
            raise RunFailed(f"cannot start the collector: {error}") from error
        return cls(process, reports)

    def exited(self) -> int | None:
        return self.process.poll()

    def said(self) -> str:
        return self.reports.said()

    def stop(self) -> None:
        """Stops the collector by SIGTERM, after which it says it is done and exits.

        Raises `RunFailed` when it does not exit in time or exits with a failure.
        """
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
        try:
            code = self.process.wait(timeout=self.STOP_WAIT)
        except subprocess.TimeoutExpired:
            raise RunFailed("the collector did not stop in time") from None
        self.reports.pumping.join(self.STOP_WAIT)
        if code != 0:
            raise RunFailed(f"the collector stopped with {code}{self.said()}")
