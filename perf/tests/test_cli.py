import json
import os
import signal
from pathlib import Path

import pytest
from support import corpus, fake_cgroup, fake_tools, script

from taipe_perf.cgroup import Cgroup
from taipe_perf.cli import main
from taipe_perf.exit import Exit, Interrupted, RunFailed, Unusable
from taipe_perf.profile import Recorder
from taipe_perf.run import Ended, Given, Run
from taipe_perf.rundir import State


@pytest.fixture
def given(tmp_path: Path) -> dict[str, Path]:
    corpus(tmp_path / "corpus")
    scenario = tmp_path / "scenario.toml"
    scenario.write_text('[corpus]\npath = "corpus"\n[run]\ndata = "."\n')
    return {
        "scenario": scenario,
        "run_dir": tmp_path / "run",
        "cgroup": fake_cgroup(tmp_path / "cgroup", "cpu memory io pids"),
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
            "lacks the controllers io, pids",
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
    (given["cgroup"] / Cgroup.SERVER).mkdir()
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
    assert sorted(path.name for path in given["cgroup"].iterdir() if path.is_dir()) == ["server"]
    assert not any((given["cgroup"] / Cgroup.SERVER).iterdir())
    assert not given["run_dir"].exists()


def with_queries(given: dict[str, Path], mix: str) -> None:
    query = {"id": 1, "terms": ["x"], "exclude": [], "order": "relevance", "limit": 20}
    query |= {"tags": ["span"], "hits": 2, "candidates": 2}
    (given["scenario"].parent / "queries.jsonl").write_text(json.dumps(query) + "\n")
    given["scenario"].write_text(
        '[corpus]\npath = "corpus"\nqueries = "queries.jsonl"\n[run]\ndata = "."\n'
        '[[task]]\nname = "search"\nkind = "queries"\nstart = "run"\nduration = "1s"\n'
        f'arrival = "constant"\nrate = 4\nmix = {mix}\nseed = 1\n'
    )


def test_the_query_plan_is_written_before_the_run_starts(given: dict[str, Path]) -> None:
    with_queries(given, "{ span = 1 }")
    run = Run.prepare(
        Given(
            **{name: given[name] for name in ("scenario", "run_dir", "cgroup")},
            server=given["server"],
            collector=given["collector"],
            bench=given["bench"],
            keep_data=False,
        ),
        os.urandom,
    )
    run.run_dir.release()
    plan = [json.loads(line) for line in (given["run_dir"] / "plan.jsonl").read_text().splitlines()]
    assert plan == [{"at": at, "query": 1, "connection": "fresh"} for at in (0, 0.25, 0.5, 0.75)]
    manifest = json.loads((given["run_dir"] / "manifest.json").read_text())
    assert manifest["query_set"]["queries"] == [{"id": 1, "tags": ["span"], "hits": 2, "limit": 20}]


def test_a_mix_naming_a_tag_no_query_holds_is_a_usage_error_that_makes_nothing(
    given: dict[str, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    with_queries(given, '{ span = 1, "hits:41+" = 1 }')
    assert main(argv(given)) == Exit.USAGE
    assert (
        "task 'search': the mix names the tag 'hits:41+', which no query of the set holds"
        in capsys.readouterr().err
    )
    assert not given["run_dir"].exists()
    assert not list(given["scenario"].parent.glob("taipe-perf-*"))
    assert not [path for path in given["cgroup"].iterdir() if path.is_dir()]


def test_a_query_set_that_cannot_be_read_is_unusable(
    given: dict[str, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    with_queries(given, "{ span = 1 }")
    (given["scenario"].parent / "queries.jsonl").unlink()
    assert main(argv(given)) == Exit.UNUSABLE
    assert "cannot read the query set" in capsys.readouterr().err
    assert not given["run_dir"].exists()


def test_allowing_a_stripped_server_without_profiling_is_a_usage_error(
    given: dict[str, Path],
) -> None:
    with pytest.raises(SystemExit) as exited:
        main([*argv(given), "--allow-stripped"])
    assert exited.value.code == Exit.USAGE


def test_profiling_a_server_without_symbols_is_refused_and_makes_nothing(
    given: dict[str, Path],
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_tools(tmp_path, monkeypatch)
    assert main([*argv(given), "--profile"]) == Exit.UNUSABLE
    assert f"{given['server']} has no symbol table to profile with" in capsys.readouterr().err
    assert not given["run_dir"].exists()
    assert not list(given["scenario"].parent.glob("taipe-perf-*"))
    assert not [path for path in given["cgroup"].iterdir() if path.is_dir()]


def prepared(given: dict[str, Path], **profile: bool | int) -> dict:
    """Prepares a run of `given` and returns its manifest."""
    run = Run.prepare(
        Given(
            **{name: given[name] for name in ("scenario", "run_dir", "cgroup")},
            server=given["server"],
            collector=given["collector"],
            bench=given["bench"],
            keep_data=False,
            **profile,
        ),
        os.urandom,
    )
    run.run_dir.release()
    return json.loads((given["run_dir"] / "manifest.json").read_text())


def test_a_server_without_symbols_is_profiled_when_allowed_and_the_run_is_marked(
    given: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_tools(tmp_path, monkeypatch)
    manifest = prepared(given, profile=True, allow_stripped=True)
    assert manifest["profiled"] is True
    assert manifest["profile"] == {"options": Recorder.options(999), "symbols": False}
    assert manifest["environment"] == {"perf": True, "hardware_counters": True}


@pytest.mark.parametrize(
    "given_frequency",
    [["--profile-frequency", "4999"], ["--profile", "--profile-frequency", "0"]],
)
def test_a_profile_frequency_without_profiling_or_not_above_zero_is_a_usage_error(
    given: dict[str, Path], given_frequency: list[str]
) -> None:
    with pytest.raises(SystemExit) as exited:
        main([*argv(given), *given_frequency])
    assert exited.value.code == Exit.USAGE
    assert not given["run_dir"].exists()


def test_the_profile_frequency_given_is_the_one_perf_is_probed_and_recorded_at(
    given: dict[str, Path],
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = fake_tools(tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_PERF_REFUSES", "Maximum frequency rate (30500 Hz) exceeded.")
    assert main([*argv(given), "--profile", "--profile-frequency", "40000"]) == Exit.UNUSABLE
    assert "Maximum frequency rate (30500 Hz) exceeded." in capsys.readouterr().err
    assert "-F 40000" in (directory / "recorded").read_text()
    monkeypatch.setenv("FAKE_PERF_REFUSES", "")
    manifest = prepared(given, profile=True, allow_stripped=True, profile_frequency=4999)
    assert manifest["profile"]["options"] == Recorder.options(4999)


def test_a_missing_tool_fails_only_a_profiled_run(
    given: dict[str, Path],
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_tools(tmp_path, monkeypatch, "inferno-collapse-perf", "inferno-flamegraph", "c++filt")
    assert main([*argv(given), "--profile", "--allow-stripped"]) == Exit.UNUSABLE
    assert "--profile needs perf on PATH" in capsys.readouterr().err
    assert not given["run_dir"].exists()
    manifest = prepared(given)
    assert manifest["profiled"] is False
    assert manifest["profile"] is None
    assert manifest["environment"] == {"perf": False, "hardware_counters": None}


def test_an_unprofiled_run_records_what_perf_allows(
    given: dict[str, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_tools(tmp_path, monkeypatch)
    manifest = prepared(given)
    assert manifest["profiled"] is False
    assert manifest["environment"] == {"perf": True, "hardware_counters": True}


@pytest.mark.parametrize(
    ("ended", "said"),
    [
        (RunFailed("the server exited with 1 as it started"), "no profile was made"),
        (Ended(State.STOPPED_EARLY, None, at_once=True), None),
    ],
)
def test_a_failed_profiled_run_is_profiled_and_one_stopped_at_once_is_not(
    given: dict[str, Path],
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    ended: RunFailed | Ended,
    said: str | None,
) -> None:
    fake_tools(tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_SCRIPT_FAILS", "no recording here")
    monkeypatch.setenv("FAKE_HANDED", str(tmp_path / "handed"))

    def carry_out(self: Run, clock: object) -> Ended:
        if isinstance(ended, RunFailed):
            raise ended
        return ended

    monkeypatch.setattr(Run, "carry_out", carry_out)
    code = main([*argv(given), "--profile", "--allow-stripped"])
    told = capsys.readouterr().err
    if said is None:
        assert code == Exit.STOPPED
        assert "no profile was made" not in told
        assert "flame graphs in" not in told
    else:
        assert code == Exit.INVALID
        assert "no profile was made: perf script exited with 1: no recording here" in told
