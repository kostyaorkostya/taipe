import os
import select
import signal
import sqlite3
import subprocess
import threading
from pathlib import Path

import pytest
from support import blocks_the_stop_signals

from taipe_perf.exit import Interrupted, StoppedAtOnce
from taipe_perf.reports import Reports


def interrupt(signum: int = signal.SIGINT) -> None:
    os.kill(os.getpid(), signum)


def test_each_signal_is_counted_as_it_arrives_and_raises_only_where_the_run_waits() -> None:
    with Interrupted.held():
        interrupt()
        interrupt()
        assert Interrupted.received == 2
        with pytest.raises(Interrupted), Interrupted.waiting():
            pass


def test_a_signal_that_arrives_while_the_handler_counts_is_counted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    woken = Interrupted.woken
    sent: list[int] = []

    def woken_after_another() -> int:
        if not sent:
            sent.append(signal.SIGTERM)
            interrupt(signal.SIGTERM)
        return woken()

    monkeypatch.setattr(Interrupted, "woken", woken_after_another)
    with Interrupted.held():
        interrupt()
        assert Interrupted.received == 2


def test_a_first_signal_in_a_waiting_region_raises_there() -> None:
    with Interrupted.held(), pytest.raises(Interrupted), Interrupted.waiting():
        interrupt(signal.SIGTERM)


def test_a_second_signal_while_the_processes_run_stops_at_once_and_a_third_only_counts() -> None:
    with Interrupted.held():
        with Interrupted.killing():
            interrupt()
            with pytest.raises(StoppedAtOnce):
                interrupt()
            interrupt()
        assert Interrupted.received == 3


def test_two_signals_before_the_processes_run_stop_the_run_at_once_as_they_would_run() -> None:
    with Interrupted.held():
        interrupt()
        interrupt()
        with pytest.raises(StoppedAtOnce), Interrupted.killing():
            pytest.fail("the processes were let run")
        interrupt()
        assert Interrupted.received == 3


def test_the_first_signal_promises_a_kill_only_while_a_second_would_kill(
    capfd: pytest.CaptureFixture[str],
) -> None:
    with Interrupted.held():
        interrupt()
    assert capfd.readouterr().err == "taipe-perf: stopping\n"
    with Interrupted.held(), Interrupted.killing():
        interrupt()
    assert capfd.readouterr().err == (
        "taipe-perf: stopping; a second interrupt kills the run's processes at once\n"
    )


def test_two_signals_during_one_long_c_call_are_two() -> None:
    database = sqlite3.connect(":memory:")
    inside = threading.Event()

    def progress() -> int:
        database.set_progress_handler(None, 0)
        inside.set()
        return 0

    def send() -> None:
        assert inside.wait(60)
        interrupt()
        assert select.select([Interrupted.wakeup], [], [], 60)[0]
        interrupt()

    database.set_progress_handler(progress, 1000)
    sender = threading.Thread(target=send)
    with Interrupted.spawning():
        sender.start()
    try:
        with Interrupted.held(), Interrupted.killing(), pytest.raises(StoppedAtOnce):
            database.execute(
                "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 3000000)"
                " SELECT sum(x) FROM n"
            ).fetchone()
    finally:
        sender.join(60)
        database.close()


def test_a_first_signal_while_the_run_stops_in_order_only_counts() -> None:
    with Interrupted.held(), Interrupted.killing(), Interrupted.stopping():
        with Interrupted.waiting():
            interrupt(signal.SIGHUP)
        assert Interrupted.stopped()
        with pytest.raises(StoppedAtOnce):
            interrupt(signal.SIGHUP)


def test_a_process_is_started_with_the_stop_signals_blocked() -> None:
    with Interrupted.spawning():
        process = subprocess.Popen(
            ["grep", "^SigBlk:", "/proc/self/status"], stdout=subprocess.PIPE
        )
    said, _ = process.communicate(timeout=60)
    assert blocks_the_stop_signals(said.decode())
    assert not signal.pthread_sigmask(signal.SIG_BLOCK, []) & set(Interrupted.SIGNALS)


def test_a_stop_signal_waits_for_the_main_thread_while_a_report_pump_runs(tmp_path: Path) -> None:
    read, write = os.pipe()
    with open(read, "rb") as stderr, Interrupted.held():
        reports = Reports(stderr, tmp_path / "reports.jsonl")
        try:
            pump = Path(f"/proc/self/task/{reports.pumping.native_id}/status").read_text()
            assert blocks_the_stop_signals(pump)
            with Interrupted.spawning():
                interrupt()
                assert not select.select([Interrupted.wakeup], [], [], 0.5)[0], "a pump took it"
                assert signal.SIGINT in signal.sigpending()
            assert Interrupted.received == 1
        finally:
            os.close(write)
            reports.pumping.join(60)


def test_the_signals_a_command_took_are_not_counted_after_it() -> None:
    with Interrupted.held(), Interrupted.stopping():
        interrupt()
    assert (Interrupted.received, Interrupted.in_order) == (0, False)
    with Interrupted.waiting():
        pass
