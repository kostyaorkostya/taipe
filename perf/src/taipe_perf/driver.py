import subprocess
from pathlib import Path
from typing import Self

from taipe_perf.cgroup import Cgroup
from taipe_perf.exit import RunFailed


class Driver:
    """`taipe-bench drive` carrying out a query plan, started from its binary in a cgroup. It
    writes the record of each request as a line of its own as what came of it is known; a
    driver killed leaves the records it wrote by then, and the last may be cut short."""

    STOP_WAIT = 30.0
    SAID = 4096

    def __init__(self, process: subprocess.Popen[bytes]) -> None:
        self.process = process

    @classmethod
    def start(
        cls,
        binary: Path,
        cgroup: Path,
        plan: Path,
        queries: Path,
        requests: Path,
        address: str,
        credential: Path,
        topic: str,
        pool: int,
    ) -> Self:
        """Starts the driver in `cgroup`, carrying out `plan` over the query set `queries`
        against the query listener at `address`, as the identity of `credential`, on the topic
        with the id `topic`, and writing its records to `requests`.

        Raises `RunFailed` when it cannot be started.
        """
        command: list[str | Path] = [binary, "drive", plan, queries, requests]
        command += ["--server", address, "--credential", credential, "--topic", topic]
        command += ["--pool", str(pool)]
        try:
            return cls(Cgroup.start(cgroup, command))
        except OSError as error:
            raise RunFailed(f"cannot start the driver: {error}") from error

    def exited(self) -> int | None:
        return self.process.poll()

    def said(self) -> str:
        """Returns the start of what the driver, once it has exited, wrote on standard error, as
        `: <what>`, or nothing when it wrote nothing."""
        assert self.process.stderr is not None
        said = self.process.stderr.read(self.SAID).decode(errors="replace").strip()
        return f": {said}" if said else ""

    def stop(self) -> None:
        """Kills the driver if it still runs: it keeps the stop signals blocked, as `Cgroup.start`
        starts every process, and has no handler for them.

        Raises `RunFailed` when it exited with a failure of its own.
        """
        assert self.process.stderr is not None
        with self.process.stderr:
            if self.process.poll() is None:
                self.process.kill()
                self.process.wait(self.STOP_WAIT)
            elif self.process.returncode != 0:
                raise RunFailed(f"the driver exited with {self.process.returncode}{self.said()}")
