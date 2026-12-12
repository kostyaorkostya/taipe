import contextlib
import os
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


class Operator:
    """How the perf harness speaks to its operator: a line on standard error, after `PREFIX`."""

    PREFIX = "taipe-perf: "

    @classmethod
    def tell(cls, message: str) -> None:
        """Tells `message` in one write, which a signal handler may make while the run writes to
        standard error, and says nothing if it cannot."""
        with contextlib.suppress(OSError):
            os.write(2, f"{cls.PREFIX}{message}\n".encode())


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

    While `held`, each stop signal the main thread takes is counted, by the byte CPython's own handler
    writes for it to the wakeup descriptor: CPython runs the Python handler once for two of the
    same signal that arrive while the Python code is in one C call. Only the main thread takes
    them: every other thread the perf harness starts is started in `spawning`, and keeps them
    blocked. The main thread blocks them only while `held` sets up and tears down its handlers,
    while the handler counts, so that no handler runs inside another and loses its count, and
    in `spawning`; one sent then waits until it unblocks them, and two of the same signal sent
    then are taken as one.

    The first raises `Interrupted` only in a `waiting` region, or as one begins when it arrived
    before; once the run stops in order, in `stopping`, it only counts. A second raises
    `StoppedAtOnce` while the run's processes run, in `killing`, as soon as the Python code
    under way gets back from a system call or a SQLite statement, or as `killing` begins when
    it arrived before; once they have stopped, it only counts. Later ones only count. A signal
    ignored as the command starts, as under `nohup`, stays ignored.
    """

    SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    stops: tuple[int, ...] = ()
    received = 0
    raising = False
    in_order = False
    killable = False
    wakeup = -1

    @classmethod
    @contextmanager
    def held(cls) -> Iterator[None]:
        def interrupt(signum: int, frame: FrameType | None) -> None:
            mask = signal.pthread_sigmask(signal.SIG_BLOCK, cls.stops)
            try:
                before = cls.received
                cls.received += cls.woken()
                if before == 0 < cls.received:
                    Operator.tell(
                        "stopping; a second interrupt kills the run's processes at once"
                        if cls.killable
                        else "stopping"
                    )
                if before < 2 <= cls.received and cls.killable:
                    cls.killable = False
                    Operator.tell("stopping at once")
                    raise StoppedAtOnce
                if before == 0 < cls.received and cls.raising and not cls.in_order:
                    raise cls
            finally:
                signal.pthread_sigmask(signal.SIG_SETMASK, mask)

        cls.received = 0
        cls.raising = cls.in_order = cls.killable = False
        cls.stops = tuple(
            signum for signum in cls.SIGNALS if signal.getsignal(signum) is not signal.SIG_IGN
        )
        mask = signal.pthread_sigmask(signal.SIG_BLOCK, cls.stops)
        cls.wakeup, wakeup = os.pipe()
        os.set_blocking(cls.wakeup, False)
        os.set_blocking(wakeup, False)
        woken = signal.set_wakeup_fd(wakeup, warn_on_full_buffer=False)
        handlers = {}
        try:
            handlers = {signum: signal.signal(signum, interrupt) for signum in cls.stops}
            signal.pthread_sigmask(signal.SIG_SETMASK, mask)
            yield
        finally:
            cls.raising = cls.in_order = cls.killable = False
            signal.pthread_sigmask(signal.SIG_BLOCK, cls.stops)
            cls.received = 0
            if not cls.pending():
                for signum, handler in handlers.items():
                    signal.signal(signum, handler)
                signal.pthread_sigmask(signal.SIG_SETMASK, mask)
                cls.stops = ()
            signal.set_wakeup_fd(woken)
            os.close(wakeup)
            os.close(cls.wakeup)

    @classmethod
    @contextmanager
    def waiting(cls) -> Iterator[None]:
        cls.raising = True
        try:
            if cls.received and not cls.in_order:
                raise cls
            yield
        finally:
            cls.raising = False

    @classmethod
    @contextmanager
    def stopping(cls) -> Iterator[None]:
        """Marks the run's stop in order, through which a first signal only counts."""
        cls.in_order = True
        yield

    @classmethod
    @contextmanager
    def killing(cls) -> Iterator[None]:
        """Marks the time the run's processes run, through which a second signal stops the run
        at once; two that arrived before it begins stop the run as it begins."""
        cls.killable = True
        try:
            if cls.received >= 2:
                Operator.tell("stopping at once")
                raise StoppedAtOnce
            yield
        finally:
            cls.killable = False

    @classmethod
    @contextmanager
    def spawning(cls) -> Iterator[None]:
        """Blocks the stop signals in the calling thread while a process or a thread is started,
        so that it starts with them blocked. The server and the collector take them from a
        signalfd, and one sent to them early stays pending for it rather than killing them; a
        thread keeps them blocked, so that it never takes one meant for the main thread. A
        signal to the perf harness in that short time is taken once they are unblocked."""
        mask = signal.pthread_sigmask(signal.SIG_BLOCK, cls.SIGNALS)
        try:
            yield
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, mask)

    @classmethod
    def woken(cls) -> int:
        """Returns how many stop signals arrived since it last read the wakeup descriptor."""
        count = 0
        with contextlib.suppress(BlockingIOError):
            while chunk := os.read(cls.wakeup, 256):
                count += sum(signum in cls.stops for signum in chunk)
        return count

    @classmethod
    def stopped(cls) -> bool:
        """Tells whether a stop signal has arrived."""
        return cls.received > 0 or cls.pending()

    @classmethod
    def pending(cls) -> bool:
        return not signal.sigpending().isdisjoint(cls.stops)
