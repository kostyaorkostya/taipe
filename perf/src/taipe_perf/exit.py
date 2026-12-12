import signal
from collections.abc import Iterator
from contextlib import contextmanager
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
    """A stop signal arrived while the run went on.

    While `held`, the stop signals are blocked but in `waiting` regions, so the first one raises
    `Interrupted` there and nowhere else: one that arrives outside them stays pending, for
    `pending` to tell. Later signals are ignored. Processes started outside a `waiting` region
    inherit the signals blocked: the server blocks SIGINT and SIGTERM anyway, to read them from
    a signalfd, and runs in a session of its own, which no hangup reaches.
    """

    SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)

    @classmethod
    @contextmanager
    def held(cls) -> Iterator[None]:
        def interrupt(signum: int, frame: FrameType | None) -> None:
            for each in cls.SIGNALS:
                signal.signal(each, signal.SIG_IGN)
            raise cls

        handlers = {signum: signal.signal(signum, interrupt) for signum in cls.SIGNALS}
        mask = signal.pthread_sigmask(signal.SIG_BLOCK, cls.SIGNALS)
        try:
            yield
        finally:
            if not cls.pending():
                for signum, handler in handlers.items():
                    signal.signal(signum, handler)
                signal.pthread_sigmask(signal.SIG_SETMASK, mask)

    @classmethod
    @contextmanager
    def waiting(cls) -> Iterator[None]:
        try:
            signal.pthread_sigmask(signal.SIG_UNBLOCK, cls.SIGNALS)
            yield
        finally:
            signal.pthread_sigmask(signal.SIG_BLOCK, cls.SIGNALS)

    @classmethod
    def pending(cls) -> bool:
        return not signal.sigpending().isdisjoint(cls.SIGNALS)
