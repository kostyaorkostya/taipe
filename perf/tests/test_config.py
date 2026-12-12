import math
import tomllib
from pathlib import Path

import pytest

from taipe_perf.config import Places, ServerConfig, Toml
from taipe_perf.exit import UsageError

PLACES = Places(
    data=Path("/d/data"),
    key=Path("/d/server.key"),
    admin=Path("/d/admin.sock"),
    metrics=Path("/d/metrics.sock"),
)


def test_the_configuration_requires_cgroups_and_names_the_runs_places() -> None:
    table = ServerConfig.of({("query", "worker", "lanes"): 3, ("resources", "cpus"): 1.5}, PLACES)
    assert table == {
        "data": "/d/data",
        "key": "/d/server.key",
        "log": {"format": "json"},
        "listen": {
            "ingest": "127.0.0.1:0",
            "query": "127.0.0.1:0",
            "admin": "/d/admin.sock",
            "metrics": "/d/metrics.sock",
        },
        "starter": {"cgroups": "require"},
        "query": {
            "worker": {"lanes": 3},
            "front": {
                "accepting": {"max_handshakes_per_source": 128},
                "max_connections_per_identity": 128,
            },
        },
        "resources": {"cpus": 1.5},
        "ingest": {"worker": {"rules": []}},
        "verifier": {"enabled": False},
    }


def test_the_settings_that_keep_runs_alike_yield_to_the_scenarios() -> None:
    table = ServerConfig.of(
        {("verifier", "enabled"): True, ("query", "front", "max_connections_per_identity"): 8},
        PLACES,
    )
    assert ServerConfig.steadied(table) == {
        "verifier.enabled": True,
        "query.front.accepting.max_handshakes_per_source": 128,
        "query.front.max_connections_per_identity": 8,
    }


def test_the_query_fronts_limits_of_one_source_and_identity_follow_its_overall_limits() -> None:
    table = ServerConfig.of(
        {
            ("query", "front", "max_connections"): 512,
            ("query", "front", "accepting", "max_handshakes"): 300,
        },
        PLACES,
    )
    assert ServerConfig.steadied(table) == {
        "verifier.enabled": False,
        "query.front.accepting.max_handshakes_per_source": 300,
        "query.front.max_connections_per_identity": 512,
    }


def test_the_scenarios_redaction_rules_replace_none() -> None:
    rules = [{"name": "token", "pattern": "tok_[a-z]+"}]
    table = ServerConfig.of({("ingest", "worker", "rules"): rules}, PLACES)
    assert table["ingest"]["worker"]["rules"] == rules


def test_the_rendered_configuration_reads_back_as_the_table() -> None:
    table = ServerConfig.of(
        {
            ("starter", "build_label"): 'a "quoted"\\ label\n\twith\x7f and é',
            ("chaos", "kill", "query-front"): 1,
            ("weird key", "a.b"): True,
            ("indexer", "poll"): "250ms",
            ("resources", "cpus"): 0.25,
            ("ingest", "worker", "rules"): [{"name": "x", "pattern": "[0-9]+"}, {"n": [1, 2.5]}],
            ("ingest", "front", "accepting"): {},
            ("f", "inf"): math.inf,
            ("f", "-inf"): -math.inf,
        },
        PLACES,
    )
    text = Toml.render(table)
    assert 'starter.cgroups = "require"\n' in text
    assert tomllib.loads(text) == table


def test_nan_renders_as_toml_nan() -> None:
    text = Toml.render({"x": math.nan})
    assert text == "x = nan\n"
    assert math.isnan(tomllib.loads(text)["x"])


def test_settings_flatten_tables_and_keep_empty_ones() -> None:
    assert ServerConfig.settings(
        [(("ingest", "front"), {"max_in_flight": 4, "accepting": {}}), (("a",), [1])]
    ) == {
        ("ingest", "front", "max_in_flight"): 4,
        ("ingest", "front", "accepting"): {},
        ("a",): [1],
    }


def test_a_setting_the_perf_harness_owns_is_refused_however_nested() -> None:
    for key, value in [
        (("previous_keys",), []),
        (("key",), "/k"),
        (("listen", "metrics"), "/m"),
        (("listen",), {"ingest": "0.0.0.0:1"}),
        (("starter",), {}),
        (("log",), {}),
        (("log",), "json"),
    ]:
        with pytest.raises(UsageError, match="is the perf harness's to set"):
            ServerConfig.settings([(key, value)])


def test_a_setting_beside_one_the_perf_harness_owns_is_taken() -> None:
    settings = ServerConfig.settings(
        [(("starter",), {"build_label": "r1"}), (("log", "level"), "debug")]
    )
    table = ServerConfig.of(settings, PLACES)
    assert table["starter"] == {"cgroups": "require", "build_label": "r1"}
    assert table["log"] == {"format": "json", "level": "debug"}


def test_a_value_toml_cannot_hold_is_refused() -> None:
    with pytest.raises(UsageError, match="has no form"):
        ServerConfig.settings([(("x",), object())])
