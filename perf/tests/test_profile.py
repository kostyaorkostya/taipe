import contextlib
import io
import json
import os
import select
import shutil
import signal
import struct
import subprocess
import sys
from pathlib import Path

import pytest
from support import fake_tools, script

from taipe_perf.binaries import Binary
from taipe_perf.cgroup import Cgroup
from taipe_perf.cli import profiled
from taipe_perf.exit import RunFailed, Unusable
from taipe_perf.profile import Interval, Placement, Profile, ProfileFailed, Recorder
from taipe_perf.server import Server

PIDS = [
    {"tick": 0, "monotonic": 10.0, "processes": {"starter": [50, 300], "indexer": [100]}},
    {"tick": 1, "monotonic": 11.0, "processes": {"starter": [50], "indexer": [100, 300]}},
    {"tick": 2, "monotonic": 12.0, "processes": {"starter": [50], "indexer": [100, 300]}},
    {"tick": 3, "monotonic": 13.0, "processes": {"starter": [50], "query-worker": [200]}},
]

SCRIPT = """\
sh  100/100  9.500000: cpu-clock:u:
\t    5600 before (/srv/taipe-server)

taipe-server  100/101  10.200000: cpu-clock:u:
\t    5601 taipe_core::search::run (/srv/taipe-server)
\t    5602 main (/srv/taipe-server)

taipe-server  100/101  10.500000: PERF_RECORD_SWITCH IN
taipe-server  100/101  10.700000: PERF_RECORD_SWITCH OUT
taipe-server  200/200  11.000000: cpu-clock:u:
\t    5603 taipe_roles::query::search (/srv/taipe-server)

taipe-server  999/999  11.200000: cpu-clock:u:
\t    5604 elsewhere (/srv/other)

taipe-server  100/101  11.500000: PERF_RECORD_SWITCH IN
taipe-server  100/101  11.600000: PERF_RECORD_SWITCH OUT
taipe-server  300/300  12.500000: cpu-clock:u:
\t    5605 taipe_sqlite::index::write (/srv/taipe-server)

taipe-server  100/101  13.000000: cpu-clock:u:
\t    5606 after (/srv/taipe-server)

""".replace(":u:\n", ":u: \n")


def elf(bits: int, order: str, types: list[int]) -> bytes:
    """Returns an ELF file of `bits` and byte `order` whose section headers have `types`."""
    entry = 64 if bits == 64 else 40
    head = bytearray(64)
    head[:6] = b"\x7fELF" + bytes([bits // 32, 1 if order == "<" else 2])
    if bits == 64:
        struct.pack_into(f"{order}Q", head, 0x28, 64)
        struct.pack_into(f"{order}HH", head, 0x3A, entry, len(types))
    else:
        struct.pack_into(f"{order}I", head, 0x20, 64)
        struct.pack_into(f"{order}HH", head, 0x2E, entry, len(types))
    sections = bytearray(entry * len(types))
    for index, kind in enumerate(types):
        struct.pack_into(f"{order}I", sections, index * entry + 4, kind)
    return bytes(head + sections)


@pytest.mark.parametrize(("bits", "order"), [(64, "<"), (64, ">"), (32, "<"), (32, ">")])
def test_a_binary_has_symbols_when_its_sections_hold_a_symbol_table(
    tmp_path: Path, bits: int, order: str
) -> None:
    path = tmp_path / "taipe-server"
    path.write_bytes(elf(bits, order, [0, 1, 2, 3]))
    assert Binary(path, "").has_symbols()
    path.write_bytes(elf(bits, order, [0, 1, 11, 3]))
    assert not Binary(path, "").has_symbols()


def test_a_file_that_is_no_elf_has_no_symbols(tmp_path: Path) -> None:
    assert not Binary.lists_symbols(io.BytesIO(b""))
    assert not Binary.lists_symbols(io.BytesIO(b"#!/bin/sh\n" + b"x" * 100))
    assert not Binary.lists_symbols(io.BytesIO(elf(64, "<", [2])[:40]))
    assert not Binary.lists_symbols(io.BytesIO(elf(64, "<", [])))


def placement() -> Placement:
    return Placement.of([0, 1, 3], PIDS)


def test_a_sample_is_placed_by_its_pid_and_time_in_an_interval_and_a_process() -> None:
    placed = placement()
    first, second = placed.intervals
    assert (first, second) == (Interval(0, 1, 10.0, 11.0), Interval(1, 3, 11.0, 13.0))
    assert placed.place(100, 10.0) == (first, "indexer")
    assert placed.place(100, 10.999) == (first, "indexer")
    assert placed.place(100, 11.0) == (second, "indexer")
    assert placed.place(200, 12.9) == (second, "query-worker")
    assert placed.place(300, 10.5) == (first, "indexer")
    assert placed.place(100, 9.99) is None
    assert placed.place(100, 13.0) is None
    assert placed.place(999, 10.5) is None


def test_a_time_is_spread_over_the_intervals_it_overlaps() -> None:
    placed = placement()
    first, second = placed.intervals
    assert placed.divide(100, 9.0, 9.5) == []
    assert placed.divide(100, 9.5, 10.25) == [(first, "indexer", 0.25)]
    assert placed.divide(100, 10.5, 12.0) == [(first, "indexer", 0.5), (second, "indexer", 1.0)]
    assert placed.divide(50, 12.5, 14.0) == [(second, "starter", 0.5)]
    assert placed.divide(999, 10.0, 12.0) == []


def test_intervals_without_pids_at_their_ticks_are_not_placed() -> None:
    placed = Placement.of([0, 1, 5], PIDS)
    assert placed.intervals == [Interval(0, 1, 10.0, 11.0)]
    assert placed.place(100, 12.0) is None


def test_a_recorded_script_is_read_into_samples_and_cpu_times_by_interval_and_process() -> None:
    profile = Profile(placement())
    handed: list[str] = []
    profile.read(SCRIPT.splitlines(keepends=True), handed.append)
    first, second = profile.placement.intervals
    assert "".join(handed) == (
        "0-1:indexer 100/101 10.200000: cpu-clock:u: \n"
        "\t    5601 taipe_core::search::run (/srv/taipe-server)\n"
        "\t    5602 main (/srv/taipe-server)\n"
        "\n"
        "1-3:query-worker 200/200 11.000000: cpu-clock:u: \n"
        "\t    5603 taipe_roles::query::search (/srv/taipe-server)\n"
        "\n"
        "1-3:indexer 300/300 12.500000: cpu-clock:u: \n"
        "\t    5605 taipe_sqlite::index::write (/srv/taipe-server)\n"
        "\n"
    )
    assert dict(profile.samples) == {
        (first, "indexer"): 1,
        (second, "query-worker"): 1,
        (second, "indexer"): 1,
    }
    assert profile.unplaced == 3
    assert dict(profile.on) == {
        (first, "indexer"): pytest.approx(0.2),
        (second, "indexer"): pytest.approx(0.1),
    }
    assert dict(profile.off) == {
        (first, "indexer"): pytest.approx(0.3),
        (second, "indexer"): pytest.approx(0.5),
    }


def test_collapsed_stacks_are_split_by_interval_and_rooted_at_their_process() -> None:
    profile = Profile(placement())
    first, second = profile.placement.intervals
    folded = profile.folded(
        [
            "0-1:indexer;main;<taipe_core[0123456789abcdef]::search::Search>::run 3\n",
            "1-3:indexer;main 1\n",
            "1-3:query-worker;<bytes[4d7094508aeec7b]::Bytes>::len;<[f32]>::iter 2\n",
            "0-1:indexer;main 4\n",
        ]
    )
    assert folded == {
        (first, "indexer"): [
            "indexer;main;<taipe_core::search::Search>::run 3\n",
            "indexer;main 4\n",
        ],
        (second, "indexer"): ["indexer;main 1\n"],
        (second, "query-worker"): ["query-worker;<bytes::Bytes>::len;<[f32]>::iter 2\n"],
    }


def test_the_recorder_is_given_its_tools_from_the_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    recorder = Recorder.given()
    assert recorder == Recorder(
        *(str(directory / name) for name in Recorder.TOOLS), Recorder.FREQUENCY
    )
    assert recorder.command(tmp_path / "perf.data") == [
        str(directory / "perf"),
        "record",
        "-q",
        *Recorder.OPTIONS,
        "-F",
        "999",
        "-o",
        tmp_path / "perf.data",
        "--",
    ]
    assert Recorder.allowed() == {"perf": True, "hardware_counters": True}
    monkeypatch.setenv("FAKE_PERF_CYCLES", "<not supported>")
    assert Recorder.allowed() == {"perf": True, "hardware_counters": False}


def test_profiling_without_a_tool_or_where_perf_may_not_record_is_unusable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_tools(tmp_path, monkeypatch, "perf", "c++filt")
    with pytest.raises(Unusable, match="needs inferno-collapse-perf, inferno-flamegraph on PATH"):
        Recorder.given()
    assert Recorder.allowed() == {"perf": True, "hardware_counters": True}
    monkeypatch.setenv("FAKE_PERF_REFUSES", "Access to performance monitoring is limited.")
    assert Recorder.allowed() == {"perf": False, "hardware_counters": True}
    monkeypatch.setenv("PATH", str(tmp_path / "nowhere"))
    assert Recorder.allowed() == {"perf": False, "hardware_counters": None}


def test_perf_refusing_to_record_is_unusable_with_what_it_said(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_tools(tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_PERF_REFUSES", "Access to performance monitoring is limited.")
    with pytest.raises(Unusable) as refused:
        Recorder.given()
    assert str(refused.value) == (
        "--profile: perf may not record here: Access to performance monitoring is limited."
    )


def recorded_run(path: Path, symbols: bool = True) -> Path:
    path.mkdir()
    manifest = {
        "scenario": {"table": {}},
        "config": {},
        "profiled": True,
        "profile": {"symbols": symbols},
    }
    (path / "manifest.json").write_text(json.dumps(manifest))
    (path / "state.json").write_text(json.dumps({"state": "completed", "marker": None}))
    (path / "samples.jsonl").write_text(
        "".join(json.dumps({"tick": tick, "time": tick}) + "\n" for tick in range(4))
    )
    (path / "markers.jsonl").write_text(
        json.dumps({"seq": 0, "marker": "task-start", "task": "backfill", "tick": 1}) + "\n"
    )
    (path / "pids.jsonl").write_text("".join(json.dumps(record) + "\n" for record in PIDS))
    (path / "perf.data").write_bytes(b"")
    return path


def test_a_profile_is_made_of_each_process_and_interval_with_its_stacks_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    (tmp_path / "script").write_text(SCRIPT)
    monkeypatch.setenv("FAKE_SCRIPT", str(tmp_path / "script"))
    monkeypatch.setenv("FAKE_HANDED", str(tmp_path / "handed"))
    run = recorded_run(tmp_path / "run")
    Profile.make(run, Recorder(*(str(directory / name) for name in Recorder.TOOLS)))
    assert (tmp_path / "handed").read_text().count("\n\n") == 3
    assert (tmp_path / "handed.args").read_text() == "-q\n"
    profile = json.loads((run / "profile" / "profile.json").read_text())
    assert profile["unplaced"] == 3
    first, second = profile["intervals"]
    assert (first["from"], first["to"], second["from"], second["to"]) == (0, 1, 1, 3)
    assert first["processes"] == {
        "indexer": {
            "samples": 1,
            "on_cpu": pytest.approx(0.2),
            "off_cpu": pytest.approx(0.3),
            "folded": "profile/0-1/indexer.folded",
            "flamegraph": "profile/0-1/indexer.svg",
        }
    }
    assert second["processes"]["query-worker"] == {
        "samples": 1,
        "on_cpu": 0.0,
        "off_cpu": 0.0,
        "folded": "profile/1-3/query-worker.folded",
        "flamegraph": "profile/1-3/query-worker.svg",
    }
    assert second["processes"]["indexer"]["flamegraph"] == "profile/1-3/indexer.svg"
    assert (run / "profile/0-1/indexer.folded").read_text() == "indexer;main;run 3\n"
    assert (run / "profile/1-3/query-worker.svg").read_text() == (
        "<svg --deterministic --title query-worker, ticks 1 to 3>\nquery-worker;search 2\n"
    )


def test_a_tool_that_fails_as_the_profile_is_made_says_why(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_SCRIPT_FAILS", "no recording here")
    monkeypatch.setenv("FAKE_HANDED", str(tmp_path / "handed"))
    run = recorded_run(tmp_path / "run")
    with pytest.raises(ProfileFailed, match="perf script exited with 1: no recording here"):
        Profile.make(run, Recorder(*(str(directory / name) for name in Recorder.TOOLS)))
    script(directory / "inferno-flamegraph", "echo bad folded input >&2; exit 2")
    monkeypatch.setenv("FAKE_SCRIPT_FAILS", "")
    monkeypatch.setenv("FAKE_SCRIPT", str(tmp_path / "handed"))
    (run / "profile").rename(tmp_path / "first")
    with pytest.raises(ProfileFailed, match="inferno-flamegraph exited with 2: bad folded input"):
        Profile.make(run, Recorder(*(str(directory / name) for name in Recorder.TOOLS)))


FAKE_RECORDER = f"""#!{sys.executable}
import os, signal, subprocess, sys

command = sys.argv[sys.argv.index("--") + 1 :]
code = subprocess.run(command).returncode
while os.environ.get("FAKE_RECORDER_STAYS"):
    signal.pause()
sys.exit(code)
"""

FAKE_STARTER = f"""#!{sys.executable}
import os, signal, sys

print('{{"fields": {{"message": "starting"}}}}', file=sys.stderr, flush=True)
if os.environ.get("FAKE_STARTER_STAYS"):
    while True:
        signal.pause()
signal.sigwait((signal.SIGTERM,))
print('{{"fields": {{"message": "stopped"}}}}', file=sys.stderr, flush=True)
sys.exit(7)
"""


def recorded_server(tmp_path: Path) -> tuple[Server, Path, int]:
    """Starts the fake starter under the fake recorder, in a cgroup directory of its own, and
    returns the server, the cgroup and a pidfd of the starter the test holds itself, which
    `Server.stop` does not close. The starter takes SIGTERM from the mask it is started with, as
    the starter does."""
    starter = tmp_path / "taipe-server"
    starter.write_text(FAKE_STARTER)
    starter.chmod(0o755)
    recorder = tmp_path / "perf"
    recorder.write_text(FAKE_RECORDER)
    recorder.chmod(0o755)
    cgroup = tmp_path / "server"
    cgroup.mkdir()
    server = Server.start(
        starter,
        tmp_path / "server.toml",
        cgroup,
        tmp_path / "admin.sock",
        tmp_path / "server.jsonl",
        [recorder, "record", "--"],
    )
    assert server.starter_pidfd is not None
    return server, cgroup, os.pidfd_open(starter_pid(server.starter_pidfd))


def starter_pid(pidfd: int) -> int:
    fdinfo = Path(f"/proc/self/fdinfo/{pidfd}").read_text()
    return int(next(line for line in fdinfo.splitlines() if line.startswith("Pid:")).split()[1])


def removed(server: Server, starter: int) -> None:
    """Kills the starter through the test's own pidfd of it, and the recorder."""
    with contextlib.suppress(ProcessLookupError):
        signal.pidfd_send_signal(starter, signal.SIGKILL)
    os.close(starter)
    server.close()
    server.process.kill()
    server.process.wait(60)


def test_a_server_started_under_a_recorder_enters_its_cgroup_and_is_stopped_itself(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(Server, "STOP_WAIT", 10.0)
    server, cgroup, starter = recorded_server(tmp_path)
    try:
        assert server.started()["fields"]["message"] == "starting"
        assert (cgroup / "cgroup.procs").read_text() == "0\n"
        status = Path(f"/proc/{starter_pid(starter)}/status").read_text()
        assert f"PPid:\t{server.process.pid}\n" in status
        assert server.stop() == 7
    finally:
        removed(server, starter)
    assert server.starter_pidfd is None
    said = [json.loads(line) for line in (tmp_path / "server.jsonl").read_text().splitlines()]
    assert [line["fields"]["message"] for line in said] == ["starting", "stopped"]


def test_a_recorded_server_whose_starter_exited_is_told_exited_while_its_recorder_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_RECORDER_STAYS", "1")
    server, _, starter = recorded_server(tmp_path)
    try:
        server.started()
        assert not server.exited()
        signal.pidfd_send_signal(starter, signal.SIGTERM)
        assert select.select([starter], [], [], 60)[0], "the starter never exited"
        assert server.exited()
        assert server.process.poll() is None
    finally:
        removed(server, starter)


def test_a_recorded_server_that_does_not_stop_in_time_is_killed_and_its_recorder_waited_for(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(Server, "STOP_WAIT", 1.0)
    monkeypatch.setenv("FAKE_STARTER_STAYS", "1")
    server, _, starter = recorded_server(tmp_path)
    try:
        assert server.started()["fields"]["message"] == "starting"
        with pytest.raises(RunFailed, match="did not stop in time"):
            server.stop()
        assert server.process.returncode == -signal.SIGKILL % 256
    finally:
        removed(server, starter)


def test_a_command_that_cannot_enter_its_cgroup_under_a_recorder_is_told_as_gone(
    tmp_path: Path,
) -> None:
    recorder = script(tmp_path / "perf", 'while [ "$1" != -- ]; do shift; done; shift; "$@"')
    process, starter = Cgroup.start_under(tmp_path / "missing", ["true"], [recorder, "--"])
    assert starter is None
    assert process.wait(60) != 0
    assert process.stderr is not None
    process.stderr.close()
    assert not os.path.exists(tmp_path / "missing")


def test_the_operator_is_told_where_the_profile_is_or_why_none_was_made(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    recorder = Recorder(*(str(directory / name) for name in Recorder.TOOLS))
    monkeypatch.setenv("FAKE_HANDED", str(tmp_path / "handed"))
    monkeypatch.setenv("FAKE_SCRIPT_FAILS", "no recording here")
    run = recorded_run(tmp_path / "run")
    profiled(run, recorder)
    said = capsys.readouterr().err
    assert said == "taipe-perf: no profile was made: perf script exited with 1: no recording here\n"
    shutil.rmtree(run / "profile")
    monkeypatch.setenv("FAKE_SCRIPT_FAILS", "")
    (tmp_path / "script").write_text(SCRIPT)
    monkeypatch.setenv("FAKE_SCRIPT", str(tmp_path / "script"))
    profiled(run, recorder)
    assert capsys.readouterr().err == f"taipe-perf: flame graphs in {run / 'profile'}\n"


REAL_TOOLS = {name: shutil.which(name) for name in ("inferno-collapse-perf", "c++filt")}
RETURNS = (
    "_RINvNtNtCs6dJFaLZZr4u_3std3sys9backtrace28___rust_begin_short_backtraceFENtNtB6_7process8"
    "ExitCodeB19_ECs8pjZ84quwHK_12taipe_server"
)
ARRAY = "_RNvXsa_NtCsiNekjdl96nZ_4core5arrayAhj8_NtNtB7_3fmt5Debug3fmtCs6dJFaLZZr4u_3std"


@pytest.mark.skipif(
    not all(REAL_TOOLS.values()), reason="needs inferno-collapse-perf and c++filt on PATH"
)
def test_a_demangled_name_holding_an_arrow_or_a_semicolon_stays_one_frame(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    (tmp_path / "script").write_text(
        SCRIPT.replace("taipe_core::search::run", ARRAY).replace(" main ", f" {RETURNS} ")
    )
    monkeypatch.setenv("FAKE_SCRIPT", str(tmp_path / "script"))
    run = recorded_run(tmp_path / "run")
    tools = {name: str(directory / name) for name in Recorder.TOOLS} | REAL_TOOLS
    Profile.make(run, Recorder(*(tools[name] for name in Recorder.TOOLS)))
    folded = (run / "profile/0-1/indexer.folded").read_text()
    assert folded == (
        "indexer;std::sys::backtrace::__rust_begin_short_backtrace::"
        "<fn() → std::process::ExitCode, std::process::ExitCode>;"
        "<[u8: 8: usize] as core::fmt::Debug>::fmt 1\n"
    )
    assert "_[i]" not in folded


def test_a_server_without_symbols_has_its_frames_named_by_address(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    (tmp_path / "script").write_text(SCRIPT)
    monkeypatch.setenv("FAKE_SCRIPT", str(tmp_path / "script"))
    monkeypatch.setenv("FAKE_HANDED", str(tmp_path / "handed"))
    run = recorded_run(tmp_path / "run", symbols=False)
    Profile.make(run, Recorder(*(str(directory / name) for name in Recorder.TOOLS)))
    assert (tmp_path / "handed.args").read_text() == "-q --addrs\n"


def test_a_profile_whose_write_fails_leaves_no_profile_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    (tmp_path / "script").write_text(SCRIPT)
    monkeypatch.setenv("FAKE_SCRIPT", str(tmp_path / "script"))
    monkeypatch.setenv("FAKE_HANDED", str(tmp_path / "handed"))
    run = recorded_run(tmp_path / "run")

    def full(fd: int) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "fsync", full)
    with pytest.raises(OSError, match="No space left"):
        Profile.make(run, Recorder(*(str(directory / name) for name in Recorder.TOOLS)))
    assert not (run / "profile" / "profile.json").exists()
    assert (run / "profile" / "0-1" / "indexer.svg").exists()


def test_a_collapser_that_ends_early_is_told_with_what_it_said(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    script(directory / "inferno-collapse-perf", "echo bad input >&2; exit 3")
    (tmp_path / "script").write_text(SCRIPT * 4000)
    monkeypatch.setenv("FAKE_SCRIPT", str(tmp_path / "script"))
    run = recorded_run(tmp_path / "run")
    with pytest.raises(ProfileFailed) as failed:
        Profile.make(run, Recorder(*(str(directory / name) for name in Recorder.TOOLS)))
    assert str(failed.value) == "inferno-collapse-perf exited with 3: bad input"


MAKE = """\
import sys
from pathlib import Path

from taipe_perf.profile import Profile, Recorder

Profile.make(Path(sys.argv[1]), Recorder(*sys.argv[2:]))
"""


def test_collapsed_stacks_are_read_and_kept_as_utf8_under_any_locale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    script(
        directory / "inferno-collapse-perf",
        "/bin/cat > /dev/null; printf '0-1:indexer;<fn() \\342\\206\\222 T> 3\\n'",
    )
    (tmp_path / "script").write_text(SCRIPT)
    run = recorded_run(tmp_path / "run")
    environment = {
        "PATH": os.environ["PATH"],
        "FAKE_SCRIPT": str(tmp_path / "script"),
        "FAKE_SCRIPT_FAILS": "",
        "LC_ALL": "C",
        "PYTHONUTF8": "0",
        "PYTHONCOERCECLOCALE": "0",
    }
    done = subprocess.run(
        [sys.executable, "-c", MAKE, run, *(directory / name for name in Recorder.TOOLS)],
        env=environment,
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr[-4096:]
    assert (run / "profile/0-1/indexer.folded").read_bytes() == ("indexer;<fn() → T> 3\n".encode())


def test_the_recorder_samples_at_the_frequency_given_and_probes_perf_at_it_aloud(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    recorder = Recorder.given(4999)
    assert recorder.frequency == 4999
    assert (directory / "recorded").read_text().split() == [
        "record",
        *Recorder.OPTIONS,
        "-F",
        "4999",
        "-o",
        "-",
        "--",
        "true",
    ]
    assert recorder.command(tmp_path / "perf.data")[-5:] == [
        "-F",
        "4999",
        "-o",
        tmp_path / "perf.data",
        "--",
    ]
