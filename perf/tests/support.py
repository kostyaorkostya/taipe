import json
from pathlib import Path


def script(path: Path, body: str) -> Path:
    path.write_text(f"#!/bin/sh\n{body}\n")
    path.chmod(0o755)
    return path


def corpus(path: Path) -> Path:
    path.mkdir()
    (path / "manifest.json").write_text(
        json.dumps(
            {
                "root": "projects",
                "harness": "claude-code",
                "origin": {"kind": "synthetic", "seed": 3, "bytes": 100},
                "bytes": 104,
                "lines": 2,
                "entries": 2,
                "sha256": "ab" * 32,
                "files": [],
            }
        )
    )
    return path


def fake_cgroup(
    path: Path, controllers: str = "cpuset cpu io memory pids", procs: str = ""
) -> Path:
    path.mkdir()
    (path / "cgroup.controllers").write_text(controllers + "\n")
    (path / "cgroup.procs").write_text(procs)
    return path
