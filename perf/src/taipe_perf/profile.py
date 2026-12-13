import bisect
import itertools
import re
import shutil
import subprocess
import tempfile
from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any, Self

from taipe_perf.exit import Unusable
from taipe_perf.report import Intervals, Recorded
from taipe_perf.rundir import RunDirectory

type Record = dict[str, Any]


@dataclass(frozen=True)
class Recorder:
    """The tools a recorded run is given, found on `PATH`: `perf`, which records the server;
    `inferno`'s `inferno-collapse-perf` and `inferno-flamegraph`, which make its flame graphs; and
    binutils' `c++filt`, which demangles the names of Rust's v0 mangling, which `perf` leaves as
    they are.

    `perf` samples user-space call stacks by frame pointers, on a clock of CPU time, with
    context-switch events, its times on `CLOCK_MONOTONIC`, the clock the run's samples are
    timed on, `frequency` times a second of CPU time; `perf` refuses a frequency above the
    kernel's `perf_event_max_sample_rate` rather than lower it. It neither collects build ids
    nor copies binaries into a cache: a profile is made from the binaries the run was given,
    which stay where they are.
    """

    FREQUENCY = 999

    perf: str
    collapse: str
    flamegraph: str
    demangle: str
    frequency: int = FREQUENCY

    EVENT = "cpu-clock:u"
    QUIET = "-q"
    OPTIONS = (
        "-e",
        EVENT,
        "--strict-freq",
        "--call-graph",
        "fp",
        "--user-callchains",
        "--switch-events",
        "-k",
        "CLOCK_MONOTONIC",
        "--no-buildid",
        "--no-buildid-cache",
    )
    TOOLS = ("perf", "inferno-collapse-perf", "inferno-flamegraph", "c++filt")
    PROBE_WAIT = 30.0
    SAID = 4096

    @classmethod
    def given(cls, frequency: int = FREQUENCY) -> Self:
        """Finds the tools and checks that `perf` may record here as a recorded run at
        `frequency` does.

        Raises `Unusable` naming a tool missing, or what `perf` said when it refused.
        """
        found = {name: shutil.which(name) for name in cls.TOOLS}
        missing = [name for name, path in found.items() if path is None]
        if missing:
            raise Unusable(f"--profile needs {', '.join(missing)} on PATH")
        perf, collapse, flamegraph, demangle = (p for p in found.values() if p is not None)
        if (refused := cls.refused(perf, frequency)) is not None:
            raise Unusable(f"--profile: perf may not record here: {refused}")
        return cls(perf, collapse, flamegraph, demangle, frequency)

    @classmethod
    def options(cls, frequency: int) -> list[str]:
        """Returns `perf record`'s options for a recording at `frequency`."""
        return [cls.QUIET, *cls.OPTIONS, "-F", str(frequency)]

    def command(self, recording: Path) -> list[str | Path]:
        """Returns the command that records the command put after it into `recording`."""
        return [self.perf, "record", *self.options(self.frequency), "-o", recording, "--"]

    @classmethod
    def refused(cls, perf: str, frequency: int = FREQUENCY) -> str | None:
        """Records `true` as a recorded run at `frequency` records the server, writing the
        recording nowhere, and returns what `perf` said if it failed, or `None`. It leaves out
        `-q`, with which `perf` refuses a frequency without a word."""
        try:
            done = subprocess.run(
                [perf, "record", *cls.OPTIONS, "-F", str(frequency), "-o", "-", "--", "true"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                timeout=cls.PROBE_WAIT,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            return str(error)
        if done.returncode == 0:
            return None
        said = done.stderr[: cls.SAID].decode(errors="replace").strip()
        return said.splitlines()[0] if said else f"it exited with {done.returncode}"

    @classmethod
    def counts_hardware(cls, perf: str) -> bool:
        """Tells whether `perf stat` counts CPU cycles of user space, a hardware counter."""
        try:
            done = subprocess.run(
                [perf, "stat", "-x", ",", "-e", "cycles:u", "--", "true"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                timeout=cls.PROBE_WAIT,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            return False
        counted = done.stderr[: cls.SAID].decode(errors="replace").strip().splitlines()
        return done.returncode == 0 and bool(counted) and counted[-1].split(",")[0].isdigit()

    @classmethod
    def allowed(cls) -> Record:
        """Returns what the environment allows: `perf` recording as a recorded run does, and
        hardware counters, `None` where there is no `perf` to tell."""
        perf = shutil.which("perf")
        if perf is None:
            return {"perf": False, "hardware_counters": None}
        return {"perf": cls.refused(perf) is None, "hardware_counters": cls.counts_hardware(perf)}


@dataclass(frozen=True)
class Interval:
    """An interval of the report, from the sample at the tick `start` to the one at `end`, with
    the times of those samples on the monotonic clock."""

    start: int
    end: int
    begin: float
    until: float

    @property
    def name(self) -> str:
        return f"{self.start}-{self.end}"


class Placement:
    """Tells a sample of the recording, by its pid and time, to the interval and the process it
    belongs to. A pid is the process of the cgroup it was last seen in, of those `pids.jsonl`
    lists; an interval holds the times from its first sample up to, not including, its last."""

    def __init__(self, intervals: list[Interval], processes: dict[int, str]) -> None:
        self.intervals = intervals
        self.begins = [interval.begin for interval in intervals]
        self.processes = processes

    @classmethod
    def of(cls, bounds: list[int], pids: list[Record]) -> Self:
        """Returns the placement in the intervals between the ticks `bounds`, as the report
        makes them, of the pids each line of `pids.jsonl` lists."""
        times = {record["tick"]: record["monotonic"] for record in pids}
        intervals = [
            Interval(start, end, times[start], times[end])
            for start, end in itertools.pairwise(bounds)
            if start in times and end in times
        ]
        processes = {
            pid: name
            for record in sorted(pids, key=lambda record: record["tick"])
            for name, held in record["processes"].items()
            for pid in held
        }
        return cls(intervals, processes)

    def place(self, pid: int, time: float) -> tuple[Interval, str] | None:
        process = self.processes.get(pid)
        index = bisect.bisect_right(self.begins, time) - 1
        if process is None or index < 0 or time >= self.intervals[index].until:
            return None
        return self.intervals[index], process

    def divide(self, pid: int, begin: float, until: float) -> list[tuple[Interval, str, float]]:
        """Returns the seconds of the time from `begin` to `until` of the process of `pid` that
        fall in each interval."""
        process = self.processes.get(pid)
        if process is None:
            return []
        divided = []
        for interval in self.intervals[max(bisect.bisect_right(self.begins, begin) - 1, 0) :]:
            if interval.begin >= until:
                break
            seconds = min(until, interval.until) - max(begin, interval.begin)
            if seconds > 0:
                divided.append((interval, process, seconds))
        return divided


class Profile:
    """What a recording says of each process in each interval: the samples of its call stacks,
    and the time its threads were on and off CPU between their context switches, summed over its
    threads. It reads `perf script` output as `c++filt` demangled it, and hands on each sample it
    places, its command name replaced by its interval and process, to `inferno-collapse-perf` to
    be collapsed."""

    HEADER = re.compile(
        r"^\s*(?P<comm>.*?)\s+(?P<pid>\d+)/(?P<tid>\d+)\s+(?P<time>\d+\.\d+):\s*(?P<rest>.*)$"
    )
    SWITCH = "PERF_RECORD_SWITCH"
    INLINING = "->"
    ARROW = "→"
    DISAMBIGUATOR = re.compile(r"(?<=\w)\[[0-9a-f]{1,16}\]")
    FIELDS = "comm,pid,tid,time,event,ip,sym,dso"
    TOOL_WAIT = 600.0

    def __init__(self, placement: Placement) -> None:
        self.placement = placement
        self.samples: dict[tuple[Interval, str], int] = defaultdict(int)
        self.on: dict[tuple[Interval, str], float] = defaultdict(float)
        self.off: dict[tuple[Interval, str], float] = defaultdict(float)
        self.unplaced = 0
        self.last: dict[int, tuple[bool, float]] = {}

    @staticmethod
    def label(interval: Interval, process: str) -> str:
        return f"{interval.name}:{process}"

    def read(self, lines: Iterable[str], out: Callable[[str], None]) -> None:
        """Reads the lines of `perf script --show-switch-events`, demangled by `c++filt`, and
        writes to `out` those of each sample placed in an interval, with each `->` in its frames
        written `→`."""
        placed = False
        for line in lines:
            if not line.strip():
                if placed:
                    out("\n")
                placed = False
                continue
            header = self.HEADER.match(line)
            if header is None:
                if placed:
                    out(line.replace(self.INLINING, self.ARROW))
                continue
            pid, tid, time = int(header["pid"]), int(header["tid"]), float(header["time"])
            rest = header["rest"]
            if rest.startswith(self.SWITCH):
                self.switch(pid, tid, time, rest.split()[1] == "IN")
                continue
            where = self.placement.place(pid, time)
            placed = where is not None
            if where is None:
                self.unplaced += 1
                continue
            self.samples[where] += 1
            out(f"{self.label(*where)} {pid}/{tid} {header['time']}: {rest}\n")

    def switch(self, pid: int, tid: int, time: float, into: bool) -> None:
        if (last := self.last.get(tid)) is not None:
            was_on, since = last
            times = self.on if was_on else self.off
            for interval, process, seconds in self.placement.divide(pid, since, time):
                times[interval, process] += seconds
        self.last[tid] = (into, time)

    def folded(self, collapsed: Iterable[str]) -> dict[tuple[Interval, str], list[str]]:
        """Returns the collapsed stacks of each interval and process, each rooted at the
        process's name, from what `inferno-collapse-perf` made of the samples handed it, without
        the crate disambiguators of demangled Rust names."""
        intervals = {interval.name: interval for interval in self.placement.intervals}
        folded: dict[tuple[Interval, str], list[str]] = defaultdict(list)
        for line in collapsed:
            interval, _, stack = line.partition(":")
            process = re.split("[; ]", stack, maxsplit=1)[0]
            folded[intervals[interval], process].append(self.DISAMBIGUATOR.sub("", stack))
        return folded

    def to_json(self, files: dict[tuple[Interval, str], dict[str, str]]) -> Record:
        keys = set(self.samples) | set(self.on) | set(self.off)
        return {
            "unplaced": self.unplaced,
            "intervals": [
                {
                    "from": interval.start,
                    "to": interval.end,
                    "processes": {
                        process: {
                            "samples": self.samples.get((interval, process), 0),
                            "on_cpu": self.on.get((interval, process), 0.0),
                            "off_cpu": self.off.get((interval, process), 0.0),
                            **files.get((interval, process), {"folded": None, "flamegraph": None}),
                        }
                        for process in sorted(p for s, p in keys if s == interval)
                    },
                }
                for interval in self.placement.intervals
            ],
        }

    @classmethod
    def make(cls, path: Path, recorder: Recorder) -> None:
        """Makes the profile of the recorded run in the run directory at `path`, in its
        `profile` directory: the collapsed stacks and the flame graph of each process in each
        interval, and `profile.json`.

        Raises `ProfileFailed` with what a tool said when one fails.
        """
        recorded = Recorded.read(path)
        placement = Placement.of(
            Intervals(recorded).bounds(), Recorded.series(path / RunDirectory.PIDS) or []
        )
        profile = cls(placement)
        directory = path / RunDirectory.PROFILE
        directory.mkdir()
        with tempfile.TemporaryFile("w+", encoding="utf-8") as collapsed:
            profile.collapse(
                path / RunDirectory.RECORDING,
                recorder,
                collapsed,
                recorded.manifest["profile"]["symbols"],
            )
            collapsed.seek(0)
            folded = profile.folded(collapsed)
        files = {}
        for (interval, process), stacks in sorted(
            folded.items(), key=lambda item: cls.label(*item[0])
        ):
            name = Path(RunDirectory.PROFILE, interval.name, process)
            (path / name.parent).mkdir(exist_ok=True)
            stacks_file = path / name.with_suffix(".folded")
            stacks_file.write_text("".join(stacks), encoding="utf-8")
            graph = name.with_suffix(".svg")
            with open(path / graph, "wb") as out:
                cls.ran(
                    [
                        recorder.flamegraph,
                        "--deterministic",
                        "--title",
                        f"{process}, ticks {interval.start} to {interval.end}",
                        stacks_file,
                    ],
                    out,
                )
            files[interval, process] = {
                "folded": str(name.with_suffix(".folded")),
                "flamegraph": str(graph),
            }
        RunDirectory.write_whole(path / RunDirectory.PROFILE_JSON, profile.to_json(files))

    def collapse(
        self, recording: Path, recorder: Recorder, collapsed: IO[str], symbols: bool
    ) -> None:
        """Reads `recording` through `perf script` and `c++filt`, which demangles its names, and
        has `inferno-collapse-perf` collapse the samples placed into `collapsed`. A demangled
        name may hold a `->`, at which the collapser splits a frame in two as Java's inlining:
        `read` writes it `→`. Without `symbols`, a frame is named by its address.

        Raises `ProfileFailed` with what the last tool of the pipeline that failed said: one
        that ends early has those before it fail on a broken pipe.
        """
        script_command = [
            recorder.perf,
            "script",
            "-i",
            recording,
            "--show-switch-events",
            "-F",
            self.FIELDS,
        ]
        with tempfile.TemporaryFile() as said:
            script = subprocess.Popen(
                script_command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=said,
                start_new_session=True,
            )
            assert script.stdout
            with script.stdout:
                demangle = subprocess.Popen(
                    [recorder.demangle],
                    stdin=script.stdout,
                    stdout=subprocess.PIPE,
                    stderr=said,
                    encoding="utf-8",
                    errors="replace",
                    start_new_session=True,
                )
            collapse = subprocess.Popen(
                [recorder.collapse, "-q", *(() if symbols else ("--addrs",))],
                stdin=subprocess.PIPE,
                stdout=collapsed,
                stderr=said,
                encoding="utf-8",
                errors="replace",
                start_new_session=True,
            )
            assert demangle.stdout and collapse.stdin
            tools = {"perf script": script, "c++filt": demangle, "inferno-collapse-perf": collapse}
            try:
                with demangle.stdout, collapse.stdin:
                    self.read(demangle.stdout, collapse.stdin.write)
            except BrokenPipeError:
                pass
            finally:
                codes = {name: tool.wait(self.TOOL_WAIT) for name, tool in tools.items()}
            for name, code in reversed(codes.items()):
                if code != 0:
                    said.seek(0)
                    raise ProfileFailed(
                        f"{name} exited with {code}: "
                        + said.read(Recorder.SAID).decode(errors="replace").strip()
                    )

    @classmethod
    def ran(cls, command: list[str | Path], out: IO[bytes]) -> None:
        with tempfile.TemporaryFile() as said:
            done = subprocess.run(
                command,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=said,
                timeout=cls.TOOL_WAIT,
                check=False,
                start_new_session=True,
            )
            if done.returncode != 0:
                said.seek(0)
                raise ProfileFailed(
                    f"{Path(command[0]).name} exited with {done.returncode}: "
                    + said.read(Recorder.SAID).decode(errors="replace").strip()
                )


class ProfileFailed(Exception):
    """A tool failed as the profile of a recorded run was made."""
