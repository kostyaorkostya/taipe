import os
import signal
from pathlib import Path

import pytest
from support import corpus, fake_cgroup, script

from taipe_perf.cgroup import Cgroup
from taipe_perf.cli import main
from taipe_perf.exit import Exit, Interrupted, Unusable
from taipe_perf.run import Given, Run


@pytest.fixture
def given(tmp_path: Path) -> dict[str, Path]:
    corpus(tmp_path / "corpus")
    scenario = tmp_path / "scenario.toml"
    scenario.write_text('[corpus]\npath = "corpus"\n[run]\ndata = "."\n')
    return {
        "scenario": scenario,
        "run_dir": tmp_path / "run",
        "cgroup": fake_cgroup(tmp_path / "cgroup", "cpu memory io"),
        "server": script(tmp_path / "taipe-server", "true"),
        "collector": script(tmp_path / "taipe-collector", "true"),
        "bench": script(tmp_path / "taipe-bench", "true"),
    }


def data_place(given: dict[str, Path], name: str, mode: int) -> None:
    place = given["scenario"].parent / name
    place.mkdir(mode)
    given["scenario"].write_text(f'[corpus]\npath = "corpus"\n[run]\ndata = "{name}"\n')


def argv(given: dict[str, Path]) -> list[str]:
    return [
        "run",
        str(given["scenario"]),
        "--run-dir",
        str(given["run_dir"]),
        "--cgroup",
        str(given["cgroup"]),
        "--server",
        str(given["server"]),
        "--collector",
        str(given["collector"]),
        "--bench",
        str(given["bench"]),
    ]


def test_the_exit_statuses_are_distinct() -> None:
    assert len({*Exit, 1}) == len(Exit) + 1
    assert Exit.VALID == 0


def test_a_command_line_without_a_cgroup_is_a_usage_error(given: dict[str, Path]) -> None:
    args = argv(given)
    del args[4:6]
    with pytest.raises(SystemExit) as exited:
        main(args)
    assert exited.value.code == Exit.USAGE


def test_the_stop_signals_are_as_they_were_after_the_command(given: dict[str, Path]) -> None:
    handlers = [signal.getsignal(signum) for signum in Interrupted.SIGNALS]
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, [])
    given["server"].unlink()
    assert main(argv(given)) == Exit.UNUSABLE
    assert [signal.getsignal(signum) for signum in Interrupted.SIGNALS] == handlers
    assert signal.pthread_sigmask(signal.SIG_BLOCK, []) == mask


def test_a_wrong_scenario_is_a_usage_error_and_makes_nothing(
    given: dict[str, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    given["scenario"].write_text(
        '[corpus]\npath = "corpus"\n[run]\ndata = "."\n[server]\nconfig.key = "k"\n'
    )
    assert main(argv(given)) == Exit.USAGE
    assert "key is the perf harness's to set" in capsys.readouterr().err
    assert not given["run_dir"].exists()


def test_a_run_directory_that_exists_is_a_usage_error(
    given: dict[str, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    given["run_dir"].mkdir()
    (given["run_dir"] / "kept").write_text("")
    assert main(argv(given)) == Exit.USAGE
    assert "cannot make the run directory" in capsys.readouterr().err
    assert [path.name for path in given["run_dir"].iterdir()] == ["kept"]


@pytest.mark.parametrize(
    ("spoil", "said"),
    [
        (lambda given: given["server"].unlink(), "taipe-server does not run"),
        (lambda given: script(given["bench"], "exit 1"), "taipe-bench does not run"),
        (
            lambda given: (given["cgroup"] / "cgroup.controllers").write_text("cpu memory\n"),
            "lacks the controllers io",
        ),
        (lambda given: (given["cgroup"] / "cgroup.procs").write_text("1\n"), "holds processes"),
        (
            lambda given: (given["scenario"].parent / "corpus" / "manifest.json").unlink(),
            "cannot read the corpus's manifest",
        ),
        (
            lambda given: given["scenario"].write_text(
                '[corpus]\npath = "corpus"\n[run]\ndata = "nowhere"\n'
            ),
            "nowhere is not a directory",
        ),
        (lambda given: data_place(given, "d" * 100, 0o700), "too long for a Unix socket"),
        (lambda given: data_place(given, "shut", 0o500), "cannot make a data directory"),
    ],
)
def test_an_environment_the_perf_harness_cannot_use_says_what_it_lacks_and_makes_nothing(
    given: dict[str, Path], capsys: pytest.CaptureFixture[str], spoil, said: str
) -> None:
    spoil(given)
    assert main(argv(given)) == Exit.UNUSABLE
    assert said in capsys.readouterr().err
    assert not given["run_dir"].exists()
    for place in given["scenario"].parent.iterdir():
        assert not place.is_dir() or not any(place.glob("taipe-perf-*"))


def test_a_cgroup_the_perf_harness_cannot_write_is_unusable_and_makes_nothing(
    given: dict[str, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    given["cgroup"].chmod(0o500)
    try:
        assert main(argv(given)) == Exit.UNUSABLE
    finally:
        given["cgroup"].chmod(0o700)
    assert "cannot set up the cgroup" in capsys.readouterr().err
    assert not given["run_dir"].exists()
    assert sorted(path.name for path in given["cgroup"].iterdir()) == [
        "cgroup.controllers",
        "cgroup.procs",
    ]


def test_a_data_directory_of_the_same_name_is_left_alone(given: dict[str, Path]) -> None:
    taken = given["scenario"].parent / "taipe-perf-00000000"
    taken.mkdir()
    (taken / "kept").write_text("")
    run = Given(
        **{name: given[name] for name in ("scenario", "run_dir", "cgroup")},
        server=given["server"],
        collector=given["collector"],
        bench=given["bench"],
        keep_data=False,
    )
    with pytest.raises(Unusable, match="cannot make a data directory"):
        Run.prepare(run, lambda count: bytes(count))
    assert (taken / "kept").exists()
    assert not given["run_dir"].exists()


def test_a_failed_setup_removes_only_the_children_it_made(
    given: dict[str, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    checked = Cgroup.given(given["cgroup"])
    (given["cgroup"] / Cgroup.DRIVER).mkdir()
    monkeypatch.setattr(Cgroup, "given", staticmethod(lambda path: checked))
    run = Given(
        **{name: given[name] for name in ("scenario", "run_dir", "cgroup")},
        server=given["server"],
        collector=given["collector"],
        bench=given["bench"],
        keep_data=False,
    )
    with pytest.raises(Unusable, match="cannot set up the cgroup"):
        Run.prepare(run, os.urandom)
    assert sorted(path.name for path in given["cgroup"].iterdir() if path.is_dir()) == ["driver"]
    assert not any((given["cgroup"] / Cgroup.DRIVER).iterdir())
    assert not given["run_dir"].exists()
