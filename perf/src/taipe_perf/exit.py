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


class StoppedAtOnce(Exception):
    """A second stop signal arrived: the run's processes are to be killed and nothing more
    measured."""


class Interrupted(Exception):
    """A stop signal arrived while the run went on.

    While `held`, the stop signals are blocked but in `waiting` regions, so the first one raises
    `Interrupted` there and nowhere else: one that arrives outside them stays pending, for
    `stopped` to tell. Once the run stops in order, in `stopping`, a first signal raises nothing
    and only counts. A second signal raises `StoppedAtOnce`, and later ones are ignored. A signal
    ignored as the command starts, as under `nohup`, stays ignored. Processes started outside a
    `waiting` region inherit the signals blocked: the server and the collector block SIGINT and
    SIGTERM anyway, to read them from a signalfd, and run in sessions of their own, which no
    hangup reaches.
    """

    SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    stops: tuple[int, ...] = ()
    received = 0
    in_order = False

    @classmethod
    @contextmanager
    def held(cls) -> Iterator[None]:
        def interrupt(signum: int, frame: FrameType | None) -> None:
            cls.received += 1
            if cls.received > 1:
                for each in cls.stops:
                    signal.signal(each, signal.SIG_IGN)
                raise StoppedAtOnce
            if not cls.in_order:
                raise cls

        cls.received = 0
        cls.in_order = False
        cls.stops = tuple(
            signum for signum in cls.SIGNALS if signal.getsignal(signum) is not signal.SIG_IGN
        )
        mask = signal.pthread_sigmask(signal.SIG_BLOCK, cls.stops)
        handlers = {}
        try:
            handlers = {signum: signal.signal(signum, interrupt) for signum in cls.stops}
            yield
        finally:
            if not cls.pending():
                for signum, handler in handlers.items():
                    signal.signal(signum, handler)
                signal.pthread_sigmask(signal.SIG_SETMASK, mask)
                cls.stops = ()

    @classmethod
    @contextmanager
    def waiting(cls) -> Iterator[None]:
        try:
            signal.pthread_sigmask(signal.SIG_UNBLOCK, cls.stops)
            yield
        finally:
            signal.pthread_sigmask(signal.SIG_BLOCK, cls.stops)

    @classmethod
    @contextmanager
    def stopping(cls) -> Iterator[None]:
        """Takes the stop signals as they come while the run stops in order: a first one only
        counts, and a second raises `StoppedAtOnce`."""
        cls.in_order = True
        with cls.waiting():
            yield

    @classmethod
    def stopped(cls) -> bool:
        """Tells whether a stop signal has arrived, handled or still pending."""
        return cls.received > 0 or cls.pending()

    @classmethod
    def pending(cls) -> bool:
        return not signal.sigpending().isdisjoint(cls.stops)
