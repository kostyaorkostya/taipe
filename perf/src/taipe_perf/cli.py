import argparse
import os
from pathlib import Path

from taipe_perf.clock import SystemClock
from taipe_perf.exit import Exit, Failure, Interrupted, UsageError
from taipe_perf.report import Check, RunReport
from taipe_perf.run import Given, Run
from taipe_perf.rundir import State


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
        help="a delegated cgroup v2 with the cpu, memory and io controllers, holding nothing",
    )
    run.add_argument("--server", type=Path, required=True, help="the taipe-server binary")
    run.add_argument("--collector", type=Path, required=True, help="the taipe-collector binary")
    run.add_argument("--bench", type=Path, required=True, help="the taipe-bench binary")
    run.add_argument(
        "--keep-data", action="store_true", help="keep the data directory after the run"
    )
    report = commands.add_parser(
        "report",
        help="report a run",
        description="Writes report.json, report.txt and summary.md into a run directory, "
        "however its run ended.",
    )
    report.add_argument("run_dir", type=Path, help="the run directory")
    return parser


def main(argv: list[str] | None = None) -> int:
    with Interrupted.held():
        args = parser().parse_args(argv)
        if args.command == "report":
            return reported(args.run_dir)
        given = Given(
            scenario=args.scenario,
            run_dir=args.run_dir,
            cgroup=args.cgroup,
            server=args.server,
            collector=args.collector,
            bench=args.bench,
            keep_data=args.keep_data,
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
            prepared.run_dir.write_state(State.FAILED, error=str(error))
        else:
            prepared.run_dir.write_state(
                ended.state, **({"at_once": True} if ended.at_once else {})
            )
    finally:
        prepared.run_dir.release()
    if failure:
        Run.say(str(failure))
        reported(prepared.run_dir.path)
        return failure.exit
    if ended.used is not None:
        Run.say(f"the server's data took {ended.used} bytes on disk")
    if ended.at_once:
        Run.say(f"stopped at once; `taipe-perf report {prepared.run_dir.path}` reports it")
        return Exit.STOPPED
    code = reported(prepared.run_dir.path)
    if ended.state is State.STOPPED_EARLY:
        Run.say("stopped early")
    elif code == Exit.VALID:
        Run.say(f"completed: {prepared.run_dir.path}")
    return code


def reported(path: Path) -> int:
    """Writes the report of the run directory at `path`, says where and whether the run is
    valid, and returns the exit status of the run it reports."""
    try:
        report = RunReport.write(path)
    except UsageError as error:
        Run.say(str(error))
        return error.exit
    failed = [c["name"] for c in report["validity"]["checks"] if c["status"] == Check.FAILED]
    Run.say(
        f"reported in {path / RunReport.TEXT}: "
        + (f"invalid, failing {', '.join(failed)}" if failed else "valid")
    )
    return RunReport.exit(report)
