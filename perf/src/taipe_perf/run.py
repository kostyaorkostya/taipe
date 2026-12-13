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
from taipe_perf.clock import Clock
from taipe_perf.collector import Collector
from taipe_perf.config import Places, ServerConfig, Table, Toml
from taipe_perf.corpus import Corpus
from taipe_perf.exit import (
    Failure,
    Interrupted,
    Operator,
    RunFailed,
    StoppedAtOnce,
    Unusable,
    UsageError,
)
from taipe_perf.live import Live
from taipe_perf.machine import Machine, Mount
from taipe_perf.plan import Planned, QueryPlan, QuerySet
from taipe_perf.profile import Recorder
from taipe_perf.rundir import RunDirectory, Series, State
from taipe_perf.sample import Sampler
from taipe_perf.scenario import Scenario
from taipe_perf.server import Server
from taipe_perf.tasks import Kind


@dataclass(frozen=True)
class Ended:
    """How a run ended, and the bytes the server's data took on disk once it stopped, unless
    the run was stopped at once, which measures nothing more."""

    state: State
    used: int | None
    at_once: bool = False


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
    profile: bool = False
    allow_stripped: bool = False
    profile_frequency: int = Recorder.FREQUENCY


@dataclass(frozen=True)
class Run:
    """A run, its inputs checked and its run directory and data directory made."""

    scenario: Scenario
    binaries: Binaries
    cgroup: Cgroup
    corpus: Corpus
    query_set: QuerySet | None
    run_dir: RunDirectory
    data: Path
    places: Places
    config: Table
    keep_data: bool
    recorder: Recorder | None
    environment: dict[str, Any]
    symbols: bool | None

    TOPIC = "perf"
    COLLECTOR = "collector"
    DRIVER = "driver"
    KEY_BYTES = 32
    SOCKET_PATH_MAX = 107
    NAME_BYTES = 4
    UNASKED = "another party also asked the server to stop"

    @classmethod
    def prepare(cls, given: Given, random: Callable[[int], bytes]) -> Self:
        """Checks what the run is given and draws the query plan, then makes the cgroup's
        children, its run directory and its data directory, and writes the server's key, its
        configuration, the query plan and the manifest. A failure leaves none of them.

        Raises `UsageError` or `Unusable` for what it was given.
        """
        with Interrupted.waiting():
            scenario = Scenario.load(given.scenario)
            binaries = Binaries.given(given.server, given.collector, given.bench)
            recorder = symbols = None
            if given.profile:
                recorder = Recorder.given(given.profile_frequency)
                symbols = binaries.server.has_symbols()
                if not symbols and not given.allow_stripped:
                    raise Unusable(
                        f"{binaries.server.path} has no symbol table to profile with; "
                        "--allow-stripped profiles it all the same, its flame graphs naming "
                        "addresses"
                    )
            environment = Recorder.allowed()
            cgroup = Cgroup.given(given.cgroup)
            corpus = Corpus.open(scenario.corpus)
            query_set = QuerySet.load(scenario.queries) if scenario.queries else None
        plan: list[Planned] = []
        for task in scenario.tasks:
            if task.load is not None:
                assert query_set is not None
                try:
                    plan = QueryPlan.draw(task.load, query_set)
                except UsageError as error:
                    raise UsageError(f"{given.scenario}: task {task.name!r}: {error}") from None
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
        cgroup.make_children()
        try:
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
            query_set=query_set,
            run_dir=run_dir,
            data=data,
            places=places,
            config=config,
            keep_data=given.keep_data,
            recorder=recorder,
            environment=environment,
            symbols=symbols,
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
            run_dir.file(RunDirectory.CONFIG).write_text(Toml.render(config))
            if plan:
                run_dir.file(RunDirectory.PLAN).write_text(
                    "".join(Series.line(planned.to_json()) for planned in plan)
                )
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
            "steadied": ServerConfig.steadied(self.config) | {"collector.rescan": Collector.RESCAN},
            "binaries": self.binaries.to_json(),
            "machine": machine.to_json(),
            "data": {
                "path": str(self.data),
                "filesystem": mount.filesystem,
                "device": mount.device,
            },
            "corpus": self.corpus.to_json(),
            "query_set": self.query_set.to_json() if self.query_set else None,
            "cgroup": str(self.cgroup.path),
            "environment": self.environment,
            "profiled": self.recorder is not None,
            "profile": (
                {"options": Recorder.options(self.recorder.frequency), "symbols": self.symbols}
                if self.recorder
                else None
            ),
        }

    def carry_out(self, clock: Clock) -> Ended:
        """Runs the server in its cgroup, registers the topic and identities, runs the tasks,
        stops the server, and removes the cgroup's children, and the data directory unless kept.

        Returns how the run ended, `State.STOPPED_EARLY` when a stop signal arrived; raises
        `RunFailed` when the server fails to start, register or stop, exits before it is asked to
        stop, or its starter reports a second request to stop, or a task fails, or the run makes
        no progress.
        """
        try:
            ended = self.serve(clock)
        except StoppedAtOnce:
            if cleanup := self.clean_up():
                self.say(str(cleanup))
            return Ended(State.STOPPED_EARLY, None, at_once=True)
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

    def serve(self, clock: Clock) -> Ended:
        """Runs the server and the tasks, then stops them in order, as at the end of the run
        however it ends: after the schedule's end, a stop signal, or a failure."""
        self.run_dir.write_state(State.RUNNING)
        backfills = any(task.kind is Kind.COLLECTOR for task in self.scenario.tasks)
        self.say(
            "expected to write: "
            + (
                f"the corpus's {self.corpus.entries} entries, from {self.corpus.bytes} bytes of "
                "files, into the server's databases"
                if backfills
                else "the server's databases, without entries"
            )
            + f" under {self.data}"
            + ("" if self.keep_data else ", removed after the run")
        )
        live = Live(
            self.scenario,
            self.corpus,
            self.cgroup,
            self.run_dir,
            Sampler(
                self.cgroup,
                self.places.data,
                self.places.metrics,
                self.run_dir,
                clock,
                pids=self.recorder is not None,
            ),
            self.binaries.collector.path,
            self.credential(self.COLLECTOR),
            self.binaries.bench.path,
            self.credential(self.DRIVER),
            clock,
            self.say,
        )
        failure: Failure | None = None

        def failed(error: Failure) -> None:
            nonlocal failure
            failure = failure or error
            self.run_dir.fail(str(error))

        try:
            with Interrupted.killing():
                server = Server.start(
                    self.binaries.server.path,
                    self.run_dir.file(RunDirectory.CONFIG),
                    self.cgroup.child(Cgroup.SERVER),
                    self.places.admin,
                    self.run_dir.file(RunDirectory.SERVER_REPORTS),
                    self.recorder.command(self.run_dir.file(RunDirectory.RECORDING))
                    if self.recorder
                    else None,
                )
                try:
                    with Interrupted.waiting():
                        started = server.started()
                        topic = self.register(server)
                    live.carry_out(started, topic)
                except Interrupted:
                    pass
                except Failure as error:
                    failed(error)
                with Interrupted.stopping():
                    try:
                        live.stop_tasks()
                    except Failure as error:
                        failed(error)
                    exited = server.exited()
                    try:
                        code = server.stop()
                    except RunFailed as error:
                        failed(error)
                        raise failure from None
                    if exited:
                        failed(
                            RunFailed(
                                "the server exited before the perf harness asked it to stop, "
                                f"with {code}"
                            )
                        )
                    if server.asked_again():
                        failed(RunFailed(self.UNASKED))
                    used = None
                    if code == 0:
                        live.after_stop()
                        used = self.disk_use(self.places.data)
                        self.record_status()
                    else:
                        failed(RunFailed(f"the server stopped with {code}"))
                    stopped = Interrupted.stopped()
        finally:
            live.close()
        if failure:
            raise failure
        return Ended(State.STOPPED_EARLY if stopped else State.COMPLETED, used)

    def record_status(self) -> None:
        """Records in `status.jsonl` the `topic` records `taipe-server status` prints of the
        stopped server's data; nothing when it prints none."""
        topics = Server.topics(self.binaries.server.path, self.run_dir.file(RunDirectory.CONFIG))
        if topics is None:
            return
        status = self.run_dir.series(RunDirectory.STATUS)
        try:
            for topic in topics:
                status.append(topic)
        finally:
            status.close()

    def register(self, server: Server) -> str:
        """Creates the topic, and issues the collector an identity that writes it and the driver
        one that reads and searches it, keeping their credentials in the data directory. Returns
        the topic's id."""
        topic = server.admin("topic", "create", self.TOPIC)["id"]
        collector = server.admin("identity", "issue", self.COLLECTOR, "--write", self.TOPIC)
        self.write_secret(self.credential(self.COLLECTOR), self.dump(collector))
        driver = server.admin(
            "identity", "issue", self.DRIVER, "--allow", f"{self.TOPIC}=read,search"
        )
        self.write_secret(self.credential(self.DRIVER), self.dump(driver))
        return topic

    def credential(self, identity: str) -> Path:
        return self.data / f"{identity}.credential"

    @staticmethod
    def say(message: str) -> None:
        """Tells the operator `message` on standard error, and from the first write that fails,
        such as to a hung-up terminal or a closed pipe, tells nothing more: the run directory,
        not the output, records the run."""
        try:
            print(f"{Operator.PREFIX}{message}", file=sys.stderr, flush=True)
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
