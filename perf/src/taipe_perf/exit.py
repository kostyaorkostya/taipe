import signal
from enum import IntEnum
from types import FrameType


class Exit(IntEnum):
    """The perf harness's exit status. 1 is left to Python, for the perf harness failing."""

    VALID = 0
    USAGE = 2
    UNUSABLE = 3
    INVALID = 4
    STOPPED = 5


class Failure(Exception):
    """Ends the command with its message and `exit`."""

    exit: Exit


class UsageError(Failure):
    """The command line or the scenario is wrong."""

    exit = Exit.USAGE


class Unusable(Failure):
    """The environment lacks what the perf harness needs: a binary, the cgroup, the corpus."""

    exit = Exit.UNUSABLE


class RunFailed(Failure):
    """The run went wrong once begun, so it measured nothing."""

    exit = Exit.INVALID


class Interrupted(Exception):
    """A stop signal arrived while the run went on."""

    SIGNALS = (signal.SIGINT, signal.SIGTERM)

    @classmethod
    def on_signal(cls) -> None:
        """Makes the first SIGINT or SIGTERM raise `Interrupted`, and ignores the others."""

        def interrupt(signum: int, frame: FrameType | None) -> None:
            cls.ignore()
            raise cls

        for signum in cls.SIGNALS:
            signal.signal(signum, interrupt)

    @classmethod
    def ignore(cls) -> None:
        for signum in cls.SIGNALS:
            signal.signal(signum, signal.SIG_IGN)
