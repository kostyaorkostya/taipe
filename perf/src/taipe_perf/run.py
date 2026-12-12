import contextlib
import json
import os
import shutil
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Self

from taipe_perf.binaries import Binaries
from taipe_perf.cgroup import Cgroup
from taipe_perf.config import Places, ServerConfig, Table
from taipe_perf.corpus import Corpus
from taipe_perf.exit import Failure, Interrupted, RunFailed, Unusable
from taipe_perf.machine import Machine, Mount
from taipe_perf.rundir import RunDirectory, State
from taipe_perf.scenario import Scenario
from taipe_perf.server import Server


@dataclass(frozen=True)
class Given:
    """What the command line gives a run."""

    scenario: Path
    run_dir: Path
    cgroup: Path
    server: Path
    collector: Path
    bench: Path
    keep_data: bool


@dataclass(frozen=True)
class Run:
    """A run, its inputs checked and its run directory and data directory made."""

    scenario: Scenario
    binaries: Binaries
    cgroup: Cgroup
    corpus: Corpus
    run_dir: RunDirectory
    data: Path
    places: Places
    config: Table
    keep_data: bool

    TOPIC = "perf"
    COLLECTOR = "collector"
    DRIVER = "driver"
    KEY_BYTES = 32
    SOCKET_PATH_MAX = 107
    NAME_BYTES = 4

    @classmethod
    def prepare(cls, given: Given, random: Callable[[int], bytes]) -> Self:
        """Checks what the run is given, then makes the cgroup's children, its run directory and
        its data directory, and writes the server's key, its configuration and the manifest. A
        failure leaves none of them.

        Raises `UsageError` or `Unusable` for what it was given.
        """
        with Interrupted.waiting():
            scenario = Scenario.load(given.scenario)
            binaries = Binaries.given(given.server, given.collector, given.bench)
            cgroup = Cgroup.given(given.cgroup)
            corpus = Corpus.open(scenario.corpus)
        root = scenario.data
        if not root.is_dir():
            raise Unusable(f"the scenario's data directory's place {root} is not a directory")
        data = root.absolute() / f"taipe-perf-{random(cls.NAME_BYTES).hex()}"
        places = Places(
            data=data / "data",
            key=data / "server.key",
            admin=data / "admin.sock",
            metrics=data / "metrics.sock",
        )
        for socket in (places.admin, places.metrics):
            if len(os.fsencode(socket)) > cls.SOCKET_PATH_MAX:
                raise Unusable(f"the socket path {socket} is too long for a Unix socket")
        RunDirectory.check(given.run_dir)
        config = ServerConfig.of(scenario.settings, places)
        try:
            cgroup.make_children()
            run_dir = RunDirectory.make(given.run_dir)
        except BaseException:
            with contextlib.suppress(Failure, OSError):
                cgroup.remove_children()
            raise
        run = cls(
            scenario=scenario,
            binaries=binaries,
            cgroup=cgroup,
            corpus=corpus,
            run_dir=run_dir,
            data=data,
            places=places,
            config=config,
            keep_data=given.keep_data,
        )
        made_data = False
        try:
            try:
                data.mkdir(0o700)
            except OSError as error:
                raise Unusable(
                    f"cannot make a data directory in {root}: {error.strerror}"
                ) from error
            made_data = True
            cls.write_secret(places.key, random(cls.KEY_BYTES))
            run_dir.file(RunDirectory.CONFIG).write_text(ServerConfig.render(config))
            with Interrupted.waiting():
                Server.check(binaries.server.path, run_dir.file(RunDirectory.CONFIG))
            mount = Mount.of(data, Path("/proc/self/mountinfo").read_text())
            run_dir.write_json(RunDirectory.MANIFEST, run.manifest(Machine.probe(), mount))
        except BaseException:
            run_dir.release()
            shutil.rmtree(run_dir.path, ignore_errors=True)
            if made_data:
                shutil.rmtree(data, ignore_errors=True)
            with contextlib.suppress(Failure, OSError):
                cgroup.remove_children()
            raise
        return run

    def manifest(self, machine: Machine, mount: Mount) -> dict[str, Any]:
        return {
            "scenario": self.scenario.to_json(),
            "config": self.config,
            "binaries": self.binaries.to_json(),
            "machine": machine.to_json(),
            "data": {
                "path": str(self.data),
                "filesystem": mount.filesystem,
                "device": mount.device,
            },
            "corpus": self.corpus.to_json(),
            "cgroup": str(self.cgroup.path),
            "profiled": False,
        }

    def carry_out(self) -> tuple[State, int]:
        """Runs the server in its cgroup, registers the topic and identities, stops the server,
        and removes the cgroup's children, and the data directory unless kept.

        Returns how the run ended, `State.STOPPED_EARLY` when a stop signal arrived, and the
        bytes the server's data took on disk; raises `RunFailed` when the server fails to start,
        register or stop.
        """
        try:
            ended = self.serve()
        except BaseException:
            if cleanup := self.clean_up():
                self.say(str(cleanup))
            raise
        if cleanup := self.clean_up():
            raise cleanup
        return ended

    def clean_up(self) -> RunFailed | None:
        """Removes the cgroup's children, and the data directory unless kept, and returns why the
        children could not be removed."""
        try:
            self.cgroup.remove_children()
        except (Failure, OSError) as error:
            return RunFailed(f"cannot remove the cgroup's children: {error}")
        finally:
            if not self.keep_data:
                shutil.rmtree(self.data, ignore_errors=True)
        return None

    def serve(self) -> tuple[State, int]:
        self.run_dir.write_state(State.RUNNING)
        self.say(
            f"expected to write: the server's databases, without entries, under {self.data}"
            + ("" if self.keep_data else ", removed after the run")
        )
        server = Server.start(
            self.binaries.server.path,
            self.run_dir.file(RunDirectory.CONFIG),
            self.cgroup.child(Cgroup.SERVER),
            self.places.admin,
            self.run_dir.file(RunDirectory.SERVER_REPORTS),
        )
        interrupted = False
        failure: Failure | None = None
        try:
            with Interrupted.waiting():
                server.started()
                self.register(server)
        except Interrupted:
            interrupted = True
        except Failure as error:
            failure = error
        try:
            code = server.stop()
        except RunFailed:
            if failure:
                raise failure from None
            raise
        if failure:
            raise failure
        if code != 0:
            raise RunFailed(f"the server stopped with {code}")
        used = self.disk_use(self.places.data)
        if interrupted or Interrupted.pending():
            return State.STOPPED_EARLY, used
        return State.COMPLETED, used

    def register(self, server: Server) -> None:
        """Creates the topic, and issues the collector an identity that writes it and the driver
        one that reads and searches it, keeping their credentials in the data directory."""
        server.admin("topic", "create", self.TOPIC)
        collector = server.admin("identity", "issue", self.COLLECTOR, "--write", self.TOPIC)
        self.write_secret(self.credential(self.COLLECTOR), self.dump(collector))
        driver = server.admin(
            "identity", "issue", self.DRIVER, "--allow", f"{self.TOPIC}=read,search"
        )
        self.write_secret(self.credential(self.DRIVER), self.dump(driver))

    def credential(self, identity: str) -> Path:
        return self.data / f"{identity}.credential"

    @staticmethod
    def say(message: str) -> None:
        """Tells the operator `message` on standard error, and from the first write that fails,
        such as to a hung-up terminal or a closed pipe, tells nothing more: the run directory,
        not the output, records the run."""
        try:
            print(f"taipe-perf: {message}", file=sys.stderr, flush=True)
        except OSError:
            sys.stderr = open(os.devnull, "w")  # noqa: SIM115

    @staticmethod
    def disk_use(path: Path) -> int:
        """Returns the bytes the files under `path` take on disk."""
        total = 0
        for directory, _, files in os.walk(path):
            for name in files:
                total += os.lstat(os.path.join(directory, name)).st_blocks * 512
        return total

    @staticmethod
    def write_secret(path: Path, content: bytes) -> None:
        with open(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as out:
            out.write(content)

    @staticmethod
    def dump(value: Any) -> bytes:
        return json.dumps(value).encode()
