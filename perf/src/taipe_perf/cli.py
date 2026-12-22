import argparse
import os
import subprocess
import sys
from pathlib import Path

from taipe_perf.clock import SystemClock
from taipe_perf.compare import Comparison
from taipe_perf.exit import Exit, Failure, Interrupted, UsageError
from taipe_perf.profile import Profile, ProfileFailed, Recorder
from taipe_perf.report import RunReport
from taipe_perf.run import Given, Run
from taipe_perf.rundir import RunDirectory, State


def parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="taipe-perf",
        description="The perf harness: runs a scenario against a taipe server under set limits.",
        epilog=(
            f"Exit status: {Exit.VALID} a completed valid run, {Exit.USAGE} a usage error, "
            f"{Exit.UNUSABLE} an environment the perf harness cannot use, {Exit.INVALID} an "
            f"invalid run, {Exit.STOPPED} a run stopped early; 1 the perf harness failing."
        ),
    )
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser(
        "run",
        help="run a scenario",
        description="Runs a scenario against the binaries given, in the cgroup given.",
    )
    run.add_argument("scenario", type=Path, help="the scenario file")
    run.add_argument("--run-dir", type=Path, required=True, help="the run directory to make")
    run.add_argument(
        "--cgroup",
        type=Path,
        required=True,
        help="a delegated cgroup v2 with the cpu, memory, io and pids controllers, holding nothing",
    )
    run.add_argument("--server", type=Path, required=True, help="the taipe-server binary")
    run.add_argument("--collector", type=Path, required=True, help="the taipe-collector binary")
    run.add_argument("--bench", type=Path, required=True, help="the taipe-bench binary")
    run.add_argument(
        "--keep-data", action="store_true", help="keep the data directory after the run"
    )
    run.add_argument(
        "--profile",
        action="store_true",
        help="record the server with perf, and make a flame graph of each process and interval",
    )
    run.add_argument(
        "--allow-stripped",
        action="store_true",
        help="with --profile, profile a server binary without a symbol table",
    )
    run.add_argument(
        "--profile-frequency",
        type=frequency,
        metavar="N",
        help=f"with --profile, sample N times a second of CPU time (default {Recorder.FREQUENCY})",
    )
    report = commands.add_parser(
        "report",
        help="report a run",
        description="Writes report.json, report.txt and summary.md into a run directory, "
        "however its run ended.",
    )
    report.add_argument("run_dir", type=Path, help="the run directory")
    compare = commands.add_parser(
        "compare",
        help="compare two runs",
        description="Prints the reports of two runs side by side, with the change in each "
        "number, over the stretches bounded alike and complete in both. Refuses an invalid or a "
        "profiled run, runs whose scenario, corpus, query set or machine differ, and runs with "
        "no such stretch.",
    )
    compare.add_argument("a", type=Path, metavar="A", help="the first run directory")
    compare.add_argument("b", type=Path, metavar="B", help="the second run directory")
    return parser


def frequency(text: str) -> int:
    """Reads a sampling frequency, a whole number of times a second above 0."""
    if not text.isdigit() or int(text) == 0:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number above 0")
    return int(text)


def main(argv: list[str] | None = None) -> int:
    commands = parser()
    args = commands.parse_args(argv)
    if args.command == "run" and args.allow_stripped and not args.profile:
        commands.error("--allow-stripped needs --profile")
    if args.command == "run" and args.profile_frequency is not None and not args.profile:
        commands.error("--profile-frequency needs --profile")
    if args.command == "report":
        return reported(args.run_dir)
    if args.command == "compare":
        return compared(args.a, args.b)
    with Interrupted.held():
        given = Given(
            scenario=args.scenario,
            run_dir=args.run_dir,
            cgroup=args.cgroup,
            server=args.server,
            collector=args.collector,
            bench=args.bench,
            keep_data=args.keep_data,
            profile=args.profile,
            allow_stripped=args.allow_stripped,
            profile_frequency=args.profile_frequency or Recorder.FREQUENCY,
        )
        return run(given)


def run(given: Given) -> int:
    try:
        prepared = Run.prepare(given, os.urandom)
    except Failure as error:
        Run.say(str(error))
        return error.exit
    except Interrupted:
        Run.say("stopped early")
        return Exit.STOPPED
    failure: Failure | None = None
    try:
        try:
            ended = prepared.carry_out(SystemClock())
        except Failure as error:
            failure = error
            prepared.run_dir.fail(str(error))
            prepared.run_dir.write_state(State.FAILED)
        else:
            prepared.run_dir.write_state(
                ended.state, **({"at_once": True} if ended.at_once else {})
            )
    finally:
        prepared.run_dir.release()
    if failure:
        Run.say(str(failure))
        if prepared.recorder:
            profiled(prepared.run_dir.path, prepared.recorder)
        reported(prepared.run_dir.path)
        return failure.exit
    if ended.used is not None:
        Run.say(f"the server's data took {ended.used} bytes on disk")
    if ended.at_once:
        Run.say(f"stopped at once; `taipe-perf report {prepared.run_dir.path}` reports it")
        return Exit.STOPPED
    if prepared.recorder:
        profiled(prepared.run_dir.path, prepared.recorder)
    code = reported(prepared.run_dir.path)
    if ended.state is State.STOPPED_EARLY:
        Run.say("stopped early")
    elif code == Exit.VALID:
        Run.say(f"completed: {prepared.run_dir.path}")
    return code


def profiled(path: Path, recorder: Recorder) -> None:
    """Makes the profile of the recorded run at `path`, and says where it is, or why there is
    none."""
    try:
        Profile.make(path, recorder)
    except (Failure, ProfileFailed, OSError, subprocess.SubprocessError) as error:
        Run.say(f"no profile was made: {error}")
    else:
        Run.say(f"flame graphs in {path / RunDirectory.PROFILE}")


def reported(path: Path) -> int:
    """Writes the report of the run directory at `path`, says where and whether the run is
    valid, and returns the exit status of the run it reports."""
    try:
        report = RunReport.write(path)
    except UsageError as error:
        Run.say(str(error))
        return error.exit
    failed = RunReport.failing(report)
    Run.say(
        f"reported in {path / RunReport.TEXT}: "
        + (f"invalid, failing {', '.join(failed)}" if failed else "valid")
    )
    return RunReport.exit(report)


def compared(a: Path, b: Path) -> int:
    """Prints the comparison of the runs at `a` and `b`, or says why they cannot be compared."""
    try:
        comparison = Comparison.of(a, b)
    except UsageError as error:
        Run.say(str(error))
        return error.exit
    sys.stdout.write(comparison.render())
    return Exit.VALID
