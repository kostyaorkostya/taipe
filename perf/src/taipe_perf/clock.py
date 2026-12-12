import time
from typing import Protocol


class Clock(Protocol):
    """Where a run takes its times from: a monotonic clock its intervals are measured on, the
    wall clock its records are stamped with, and the waits between its samples."""

    def monotonic(self) -> float: ...

    def wall(self) -> float: ...

    def sleep(self, seconds: float) -> None: ...


class SystemClock:
    def monotonic(self) -> float:
        return time.monotonic()

    def wall(self) -> float:
        return time.time()

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)
