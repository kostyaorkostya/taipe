import dataclasses
import hashlib
import json
import os
import signal
import subprocess
import threading
from pathlib import Path

import pytest
from support import corpus, fake_cgroup, script

from taipe_perf.binaries import Binaries, Binary
from taipe_perf.cgroup import Cgroup
from taipe_perf.config import Places, ServerConfig
from taipe_perf.corpus import Corpus
from taipe_perf.exit import Interrupted, StoppedAtOnce, Unusable, UsageError
from taipe_perf.machine import Machine, Mount
from taipe_perf.profile import Recorder
from taipe_perf.run import Run
from taipe_perf.rundir import RunDirectory, State
from taipe_perf.scenario import Scenario


def test_a_binary_is_recorded_by_the_sha256_of_its_file(tmp_path: Path) -> None:
    path = script(tmp_path / "taipe-server", '[ "$1" = --help ]')
    binary = Binary.given(path)
    assert binary.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
    assert binary.to_json() == {"path": str(path), "sha256": binary.sha256}


def test_a_binary_that_does_not_run_is_unusable(tmp_path: Path) -> None:
    with pytest.raises(Unusable, match="does not run: `--help` exited with 3"):
        Binary.given(script(tmp_path / "broken", "exit 3"))
    with pytest.raises(Unusable, match="does not run"):
        Binary.given(tmp_path / "missing")
    plain = tmp_path / "plain"
    plain.write_text("not a program")
    with pytest.raises(Unusable, match="does not run"):
        Binary.given(plain)


def test_a_cgroup_is_checked_for_its_controllers_and_emptiness(tmp_path: Path) -> None:
    assert Cgroup.given(fake_cgroup(tmp_path / "ok")).path == tmp_path / "ok"
    with pytest.raises(Unusable, match="lacks the controllers memory, io"):
        Cgroup.given(fake_cgroup(tmp_path / "few", "cpu pids"))
    with pytest.raises(Unusable, match="holds processes"):
        Cgroup.given(fake_cgroup(tmp_path / "busy", procs="123\n"))
    taken = fake_cgroup(tmp_path / "taken")
    (taken / Cgroup.DRIVER).mkdir()
    with pytest.raises(Unusable, match="already holds driver"):
        Cgroup.given(taken)
    with pytest.raises(Unusable, match="is not a cgroup v2"):
        Cgroup.given(tmp_path)


@pytest.mark.parametrize("attempt", range(5))
def test_a_process_is_started_once_it_has_entered_its_cgroup(tmp_path: Path, attempt: int) -> None:
    cgroup = tmp_path / "collector"
    cgroup.mkdir()
    process = Cgroup.start(cgroup, ["true"])
    entered = (cgroup / "cgroup.procs").exists()
    process.communicate(timeout=60)
    assert entered
    assert process.returncode == 0


def test_a_second_signal_while_a_process_enters_its_cgroup_acts_once_it_is_in(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cgroup = tmp_path / "collector"
    cgroup.mkdir()
    os.mkfifo(cgroup / "cgroup.procs")
    spawned: list[subprocess.Popen[bytes]] = []
    begun, entered, caught = threading.Event(), threading.Event(), threading.Event()
    pending: list[bool] = []

    class Spawned(subprocess.Popen[bytes]):
        def __init__(self, *args, **kwargs) -> None:
            super().__init__(*args, **kwargs)
            spawned.append(self)
            begun.set()

    def enter() -> None:
        begun.wait(60)
        os.kill(os.getpid(), signal.SIGTERM)
        caught.wait(0.5)
        pending.append(signal.SIGTERM in signal.sigpending())
        with open(cgroup / "cgroup.procs", "rb") as procs:
            procs.read()
        entered.set()

    monkeypatch.setattr(subprocess, "Popen", Spawned)
    kernel = threading.Thread(target=enter, daemon=True)
    try:
        with Interrupted.held(), Interrupted.killing():
            os.kill(os.getpid(), signal.SIGINT)
            with Interrupted.spawning():
                kernel.start()
            with pytest.raises(StoppedAtOnce):
                Cgroup.start(cgroup, ["true"])
            was_in = entered.wait(60)
            caught.set()
        assert was_in
        assert pending == [True]
    finally:
        caught.set()
        kernel.join(60)
        for process in spawned:
            process.communicate(timeout=60)


def test_a_process_that_cannot_enter_its_cgroup_is_started_all_the_same(tmp_path: Path) -> None:
    process = Cgroup.start(tmp_path / "missing", ["true"])
    process.communicate(timeout=60)
    assert process.returncode != 0


def test_a_corpus_is_read_from_its_manifest(tmp_path: Path) -> None:
    read = Corpus.open(corpus(tmp_path / "c"))
    assert read.root == tmp_path / "c" / "projects"
    assert read.to_json() == {
        "path": str(tmp_path / "c"),
        "sha256": "ab" * 32,
        "bytes": 104,
        "entries": 2,
        "origin": {"kind": "synthetic", "seed": 3, "bytes": 100},
    }
    with pytest.raises(Unusable, match="cannot read the corpus's manifest"):
        Corpus.open(tmp_path / "none")
    (tmp_path / "bad").mkdir()
    (tmp_path / "bad" / "manifest.json").write_text("{}")
    with pytest.raises(Unusable, match="is not a corpus's manifest"):
        Corpus.open(tmp_path / "bad")


def test_the_machine_is_read_from_proc() -> None:
    assert (
        Machine.model_name("processor\t: 0\nmodel name\t: Some CPU @ 3GHz\n") == "Some CPU @ 3GHz"
    )
    assert Machine.model_name("processor\t: 0\nCPU part\t: 0xd08\n") is None
    assert Machine.mem_total("MemTotal:       16382064 kB\nMemFree: 1 kB\n") == 16382064 * 1024
    assert Machine.mem_total("") is None


MOUNTINFO = """\
22 1 254:3 / / rw,relatime shared:1 - xfs /dev/vda3 rw
30 22 0:26 / /tmp rw,nosuid shared:5 - tmpfs tmpfs rw
31 22 254:5 / /mnt/a\\040disk rw shared:6 - ext4 /dev/sd\\134b rw
"""


def test_a_path_lies_on_its_deepest_mount() -> None:
    assert Mount.of(Path("/tmp/x/y"), MOUNTINFO) == Mount("/tmp", "tmpfs", "tmpfs")
    assert Mount.of(Path("/mnt/a disk/run"), MOUNTINFO) == Mount(
        "/mnt/a disk", "ext4", "/dev/sd\\b"
    )
    assert Mount.of(Path("/home/x"), MOUNTINFO) == Mount("/", "xfs", "/dev/vda3")


def test_a_run_directory_is_made_once_and_written_whole(tmp_path: Path) -> None:
    run_dir = RunDirectory.make(tmp_path / "run")
    run_dir.write_state(State.RUNNING)
    run_dir.marker = {"seq": 0, "marker": "interrupt"}
    run_dir.write_state(State.FAILED, error="why")
    assert json.loads(run_dir.file("state.json").read_text()) == {
        "state": "failed",
        "marker": {"seq": 0, "marker": "interrupt"},
        "error": "why",
    }
    assert sorted(path.name for path in run_dir.path.iterdir()) == ["state.json"]
    with pytest.raises(UsageError, match="cannot make the run directory"):
        RunDirectory.make(tmp_path / "run")


def test_the_manifest_records_what_the_run_was_given_and_where_it_ran(tmp_path: Path) -> None:
    scenario_path = tmp_path / "scenario.toml"
    scenario_path.write_text(
        '[server]\nresources.memory = "1GiB"\n[corpus]\npath = "c"\n[run]\ndata = "d"\n'
    )
    scenario = Scenario.load(scenario_path)
    tools = [script(tmp_path / name, "true") for name in ("server", "collector", "bench")]
    binaries = Binaries.given(*tools)
    places = Places(tmp_path / "d" / "data", tmp_path / "k", tmp_path / "a", tmp_path / "m")
    config = ServerConfig.of(scenario.settings, places)
    run = Run(
        scenario=scenario,
        binaries=binaries,
        cgroup=Cgroup(Path("/sys/fs/cgroup/perf")),
        corpus=Corpus.open(corpus(tmp_path / "c")),
        query_set=None,
        run_dir=RunDirectory(tmp_path / "run", -1),
        data=tmp_path / "d",
        places=places,
        config=config,
        keep_data=False,
        recorder=None,
        environment={"perf": True, "hardware_counters": False},
        symbols=None,
    )
    machine = Machine("x86_64", "Some CPU", 8, 1 << 34, "6.12.0")
    manifest = run.manifest(machine, Mount("/", "xfs", "/dev/vda3"))
    assert manifest == {
        "scenario": {
            "path": str(scenario_path),
            "sha256": hashlib.sha256(scenario_path.read_bytes()).hexdigest(),
            "table": {
                "server": {"resources": {"memory": "1GiB"}},
                "corpus": {"path": "c"},
                "run": {"data": "d"},
            },
        },
        "config": config,
        "steadied": {
            "verifier.enabled": False,
            "query.front.accepting.max_handshakes_per_source": 128,
            "query.front.max_connections_per_identity": 128,
            "collector.rescan": "1s",
        },
        "binaries": {
            "taipe-server": {
                "path": str(tools[0]),
                "sha256": hashlib.sha256(tools[0].read_bytes()).hexdigest(),
            },
            "taipe-collector": {
                "path": str(tools[1]),
                "sha256": hashlib.sha256(tools[1].read_bytes()).hexdigest(),
            },
            "taipe-bench": {
                "path": str(tools[2]),
                "sha256": hashlib.sha256(tools[2].read_bytes()).hexdigest(),
            },
        },
        "machine": {
            "architecture": "x86_64",
            "cpu_model": "Some CPU",
            "cores": 8,
            "memory": 1 << 34,
            "kernel": "6.12.0",
        },
        "data": {"path": str(tmp_path / "d"), "filesystem": "xfs", "device": "/dev/vda3"},
        "corpus": run.corpus.to_json(),
        "query_set": None,
        "cgroup": "/sys/fs/cgroup/perf",
        "environment": {"perf": True, "hardware_counters": False},
        "profiled": False,
        "profile": None,
    }
    assert config["starter"]["cgroups"] == "require"
    assert config["resources"]["memory"] == 1 << 30
    json.dumps(manifest)
    recorded = dataclasses.replace(
        run, recorder=Recorder("perf", "collapse", "graph", "demangle", 4999), symbols=False
    )
    manifest = recorded.manifest(machine, Mount("/", "xfs", "/dev/vda3"))
    assert manifest["profiled"] is True
    assert manifest["profile"] == {"options": Recorder.options(4999), "symbols": False}
    assert manifest["profile"]["options"][-2:] == ["-F", "4999"]
    json.dumps(manifest)


def test_a_run_whose_perf_harness_is_gone_reads_as_cut_off(tmp_path: Path) -> None:
    run_dir = RunDirectory.make(tmp_path / "run")
    assert RunDirectory.state_of(run_dir.path) == {"state": "running"}
    run_dir.write_state(State.RUNNING)
    assert RunDirectory.state_of(run_dir.path)["state"] == "running"
    run_dir.release()
    assert RunDirectory.state_of(run_dir.path)["state"] == "cut_off"
    unwritten = RunDirectory.make(tmp_path / "unwritten")
    unwritten.release()
    assert RunDirectory.state_of(unwritten.path) == {"state": "cut_off"}


def test_a_finished_run_reads_as_it_ended(tmp_path: Path) -> None:
    run_dir = RunDirectory.make(tmp_path / "run")
    run_dir.write_state(State.COMPLETED)
    run_dir.release()
    assert RunDirectory.state_of(run_dir.path)["state"] == "completed"


def test_the_machine_is_probed_from_the_proc_it_is_given(tmp_path: Path) -> None:
    (tmp_path / "cpuinfo").write_text("processor\t: 0\nmodel name\t: Probed CPU\n")
    (tmp_path / "meminfo").write_text("MemTotal:       2048 kB\n")
    machine = Machine.probe(tmp_path)
    assert (machine.cpu_model, machine.memory) == ("Probed CPU", 2048 * 1024)
    assert machine.cores == os.cpu_count()


def test_disk_use_counts_the_blocks_files_take_not_their_sizes(tmp_path: Path) -> None:
    (tmp_path / "tree").mkdir()
    (tmp_path / "tree" / "dense").write_bytes(b"x" * (64 << 10))
    with open(tmp_path / "tree" / "sparse", "wb") as sparse:
        sparse.truncate(1 << 30)
    used = Run.disk_use(tmp_path / "tree")
    assert 64 << 10 <= used < 1 << 20


def test_a_run_that_ends_while_its_state_is_read_reads_as_it_ended(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_dir = RunDirectory.make(tmp_path / "run")
    run_dir.write_state(State.RUNNING)

    def ends_first(path: Path) -> bool:
        run_dir.write_state(State.COMPLETED)
        run_dir.release()
        return False

    monkeypatch.setattr(RunDirectory, "held_by_a_run", staticmethod(ends_first))
    assert RunDirectory.state_of(run_dir.path) == {"state": "completed", "marker": None}
