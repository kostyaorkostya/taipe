import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest
from support import script

from taipe_perf.cgroup import Cgroup
from taipe_perf.exit import Exit
from taipe_perf.machine import Mount

CGROUP = os.environ.get("TAIPE_PERF_CGROUP")
BINARIES = os.environ.get("TAIPE_PERF_BINARIES")
WITHIN = 240
OUTPUT = 64 << 10

pytestmark = pytest.mark.skipif(
    not (CGROUP and BINARIES),
    reason="needs a delegated cgroup in TAIPE_PERF_CGROUP and the directory of the binaries in "
    "TAIPE_PERF_BINARIES",
)


def binary(name: str) -> Path:
    assert BINARIES
    return Path(BINARIES).absolute() / name


@pytest.fixture
def cgroup() -> Iterator[Path]:
    assert CGROUP
    path = Path(CGROUP)
    yield path
    left = [name for name in Cgroup.CHILDREN if (path / name).exists()]
    Cgroup(path).remove_children()
    assert not left, f"the run left {left} in its cgroup"


@pytest.fixture
def scratch() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix="taipe-perf-test-") as path:
        yield Path(path)


@pytest.fixture(scope="module")
def corpus() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix="taipe-perf-corpus-") as path:
        corpus = Path(path) / "small"
        subprocess.run(
            [
                binary("taipe-bench"),
                "corpus",
                "generate",
                corpus,
                "--seed",
                "1",
                "--bytes",
                "100000",
            ],
            check=True,
            timeout=60,
        )
        yield corpus


def run(
    scratch: Path,
    cgroup: Path,
    corpus: Path,
    *extra: str,
    server: Path | None = None,
    settings: str = 'resources.memory = "2GiB"',
) -> tuple[int, str, Path]:
    scenario = scratch / "scenario.toml"
    scenario.write_text(
        f'[server]\n{settings}\n[corpus]\npath = "{corpus}"\n[run]\ndata = "{scratch}"\n'
    )
    run_dir = scratch / "run"
    output = scratch / "output"
    with open(output, "wb") as out:
        done = subprocess.run(
            [sys.executable, "-m", "taipe_perf", "run", scenario, "--run-dir", run_dir]
            + ["--cgroup", cgroup, *extra]
            + [f"--{name}={binary(f'taipe-{name}')}" for name in ("server", "collector", "bench")]
            + ([f"--server={server}"] if server else []),
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=subprocess.STDOUT,
            timeout=WITHIN,
            check=False,
        )
    with open(output, "rb") as said:
        return done.returncode, said.read(OUTPUT).decode(errors="replace"), run_dir


def reports(run_dir: Path) -> list[dict]:
    with open(run_dir / "server.jsonl", "rb") as file:
        return [json.loads(line) for line in file.read(4 << 20).splitlines()]


def messages(run_dir: Path, message: str) -> list[dict]:
    return [r for r in reports(run_dir) if r.get("fields", {}).get("message") == message]


def test_a_run_starts_the_server_in_its_cgroup_and_stops_it_cleanly(
    scratch: Path, cgroup: Path, corpus: Path
) -> None:
    code, said, run_dir = run(scratch, cgroup, corpus)
    assert code == Exit.VALID, said
    assert json.loads((run_dir / "state.json").read_text()) == {
        "state": "completed",
    }
    manifest = json.loads((run_dir / "manifest.json").read_text())
    for name in ("taipe-server", "taipe-collector", "taipe-bench"):
        digest = hashlib.sha256(binary(name).read_bytes()).hexdigest()
        assert manifest["binaries"][name] == {"path": str(binary(name)), "sha256": digest}
    assert manifest["config"]["starter"]["cgroups"] == "require"
    [build] = messages(run_dir, "build")
    assert build["fields"]["sha256"] == manifest["binaries"]["taipe-server"]["sha256"]
    [taken] = messages(run_dir, "running the processes in cgroups")
    assert taken["fields"]["cgroup"] == str(cgroup.absolute() / Cgroup.SERVER)
    assert len(messages(run_dir, "issued an identity")) == 2
    assert messages(run_dir, "stopped")
    data = Path(manifest["data"]["path"])
    assert data.parent == scratch
    assert not data.exists()
    mount = Mount.of(scratch, Path("/proc/self/mountinfo").read_text())
    assert manifest["data"] | {"path": None} == {
        "path": None,
        "filesystem": mount.filesystem,
        "device": mount.device,
    }
    assert manifest["machine"]["cores"] == os.cpu_count()
    assert manifest["machine"]["memory"] > 0
    [taken] = re.findall(r"the server's data takes (\d+) bytes on disk", said)
    assert int(taken) > 0
    assert f"under {data}, removed after the run" in said


def test_a_kept_data_directory_holds_the_topic_and_identities_registered(
    scratch: Path, cgroup: Path, corpus: Path
) -> None:
    code, said, run_dir = run(scratch, cgroup, corpus, "--keep-data")
    assert code == Exit.VALID, said
    data = Path(json.loads((run_dir / "manifest.json").read_text())["data"]["path"])
    status = subprocess.run(
        [binary("taipe-server"), "status", "--config", run_dir / "server.toml"],
        capture_output=True,
        timeout=WITHIN,
        check=True,
    )
    records = [json.loads(line) for line in status.stdout[:OUTPUT].splitlines()]
    [topic] = [r for r in records if r["kind"] == "topic"]
    assert (topic["name"], topic["state"]) == ("perf", "live")
    identities = {r["name"]: r["write_topic"] for r in records if r["kind"] == "identity"}
    assert identities == {"collector": topic["id"], "driver": None}
    issued = {}
    for name in ("collector", "driver"):
        credential = data / f"{name}.credential"
        assert stat.S_IMODE(credential.stat().st_mode) == 0o600
        issued[name] = json.loads(credential.read_text())["identity"]
        assert issued[name]["name"] == name
    assert (issued["collector"]["write_topic_name"], issued["collector"]["allowances"]) == (
        "perf",
        [],
    )
    assert issued["driver"]["write_topic"] is None
    assert [(a["topic_name"], a["capabilities"]) for a in issued["driver"]["allowances"]] == [
        ("perf", {"read": True, "search": True})
    ]


def test_a_server_that_fails_to_start_ends_the_run_invalid_and_leaves_nothing(
    scratch: Path, cgroup: Path, corpus: Path
) -> None:
    server = script(
        scratch / "taipe-server",
        "case $1 in --help | status) exit 0 ;; esac; echo refused >&2; exit 1",
    )
    code, said, run_dir = run(scratch, cgroup, corpus, server=server)
    assert code == Exit.INVALID, said
    assert "the server exited with 1 as it started: refused" in said
    state = json.loads((run_dir / "state.json").read_text())
    assert state["state"] == "failed"
    assert "refused" in state["error"]
    assert reports(run_dir) == [{"text": "refused"}]
    data = Path(json.loads((run_dir / "manifest.json").read_text())["data"]["path"])
    assert not data.exists()


@pytest.mark.parametrize(
    ("settings", "refusal"),
    [
        ('config."query.worker.lane" = 2', "unknown field `lane`"),
        ('config."query.worker.lanes" = "two"', "query.worker.lanes"),
        ("resources.memory = 1000", "below the"),
    ],
)
def test_a_setting_the_server_refuses_is_a_usage_error_that_makes_nothing(
    scratch: Path, cgroup: Path, corpus: Path, settings: str, refusal: str
) -> None:
    code, said, run_dir = run(scratch, cgroup, corpus, settings=settings)
    assert code == Exit.USAGE, said
    assert "the server refuses the scenario's configuration" in said
    assert refusal in said
    assert not run_dir.exists()
    assert not list(scratch.glob("taipe-perf-*"))
    assert not [name for name in Cgroup.CHILDREN if (cgroup / name).exists()]
