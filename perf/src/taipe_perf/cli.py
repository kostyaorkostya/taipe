import argparse
import os
from pathlib import Path

from taipe_perf.clock import SystemClock
from taipe_perf.exit import Exit, Failure, Interrupted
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
    return parser


def main(argv: list[str] | None = None) -> int:
    with Interrupted.held():
        args = parser().parse_args(argv)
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
    try:
        try:
            ended = prepared.carry_out(SystemClock())
        except Failure as error:
            prepared.run_dir.write_state(State.FAILED, error=str(error))
            Run.say(str(error))
            return error.exit
        prepared.run_dir.write_state(ended.state, **({"at_once": True} if ended.at_once else {}))
    finally:
        prepared.run_dir.release()
    if ended.used is not None:
        Run.say(f"the server's data took {ended.used} bytes on disk")
    if ended.state is State.STOPPED_EARLY:
        Run.say("stopped at once" if ended.at_once else "stopped early")
        return Exit.STOPPED
    Run.say(f"completed: {prepared.run_dir.path}")
    return Exit.VALID
