import itertools
import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar

from taipe_perf.exit import UsageError

type Table = dict[str, Any]
type Key = tuple[str, ...]
type Settings = dict[Key, Any]


@dataclass(frozen=True)
class Places:
    """Where the perf harness puts what the server's configuration names."""

    data: Path
    key: Path
    admin: Path
    metrics: Path


class ServerConfig:
    """The server's configuration a run renders: the scenario's settings, and the perf harness's."""

    OWNED: tuple[Key, ...] = (
        ("data",),
        ("key",),
        ("previous_keys",),
        ("listen",),
        ("log", "format"),
        ("starter", "cgroups"),
    )
    STEADY: ClassVar[Settings] = {("verifier", "enabled"): False}
    RAISED: ClassVar[dict[Key, tuple[Key, int]]] = {
        ("query", "front", "accepting", "max_handshakes_per_source"): (
            ("query", "front", "accepting", "max_handshakes"),
            128,
        ),
        ("query", "front", "max_connections_per_identity"): (
            ("query", "front", "max_connections"),
            128,
        ),
    }

    @classmethod
    def settings(cls, tables: list[tuple[Key, Any]]) -> Settings:
        """Returns the settings each `(key, value)` makes, one for each value under a table.

        Raises `UsageError` for a key set twice, one the perf harness sets or a table holding one,
        or a value the server's configuration cannot hold.
        """
        settings: Settings = {}
        try:
            for key, value in tables:
                Toml.flatten(key, value, settings)
            for value in settings.values():
                Toml.value(value)
        except UsageError as error:
            raise UsageError(f"server: {error}") from None
        for key in settings:
            if any(key[: len(owned)] == owned[: len(key)] for owned in cls.OWNED):
                raise UsageError(f"server: {cls.dotted(key)} is the perf harness's to set")
        keys = sorted(settings)
        for shorter, longer in itertools.pairwise(keys):
            if longer[: len(shorter)] == shorter:
                raise UsageError(f"server: {cls.dotted(shorter)} is set twice")
        return settings

    @staticmethod
    def of(settings: Settings, places: Places) -> Table:
        """Returns the configuration of a run, with `settings` from its scenario, as a table.

        The perf harness listens on free ports of the loopback, and requires cgroups: the server
        would otherwise run without them and only report it, and nothing would be sampled. Unless
        the scenario sets them, it renders `STEADY` and `RAISED`, which make runs alike: the
        verifier off, and the query front's limits of handshakes from one source and connections
        of one identity raised to its limits of all handshakes and connections, as rendered, so
        that of the front's limits on handshakes and connections only the overall ones bind a
        query plan's requests, all from one source and identity.
        """
        leaves: Settings = {
            ("data",): str(places.data),
            ("key",): str(places.key),
            ("log", "format"): "json",
            ("listen", "ingest"): "127.0.0.1:0",
            ("listen", "query"): "127.0.0.1:0",
            ("listen", "admin"): str(places.admin),
            ("listen", "metrics"): str(places.metrics),
            ("starter", "cgroups"): "require",
        }
        leaves |= settings
        leaves.setdefault(("ingest", "worker", "rules"), [])
        for key, value in ServerConfig.STEADY.items():
            leaves.setdefault(key, value)
        for key, (overall, default) in ServerConfig.RAISED.items():
            leaves.setdefault(key, leaves.get(overall, default))
        table: Table = {}
        for key, value in leaves.items():
            place = table
            for part in key[:-1]:
                place = place.setdefault(part, {})
            place[key[-1]] = value
        return table

    @classmethod
    def steadied(cls, table: Table) -> dict[str, Any]:
        """Returns the value `table` gives each key of `STEADY` and `RAISED`, by its dotted
        name."""
        leaves: Settings = {}
        Toml.flatten((), table, leaves)
        return {cls.dotted(key): leaves[key] for key in (*cls.STEADY, *cls.RAISED)}

    @staticmethod
    def dotted(key: Key) -> str:
        return ".".join(key)


class Toml:
    """The TOML the perf harness writes: a line for each value under its dotted key."""

    BARE = re.compile(r"[A-Za-z0-9_-]+")

    @classmethod
    def render(cls, table: Table) -> str:
        """Returns `table` as TOML."""
        leaves: Settings = {}
        cls.flatten((), table, leaves)
        return "".join(
            f"{'.'.join(map(cls.key, key))} = {cls.value(value)}\n" for key, value in leaves.items()
        )

    @classmethod
    def flatten(cls, prefix: Key, value: Any, into: Settings) -> None:
        """Puts into `into` each value under `value`, a table or not, by its key from `prefix`;
        an empty table is a value.

        Raises `UsageError` for a key given a value twice.
        """
        if isinstance(value, dict) and value:
            for name, inner in value.items():
                cls.flatten((*prefix, name), inner, into)
            return
        if prefix in into:
            raise UsageError(f"{'.'.join(prefix)} is set twice")
        into[prefix] = value

    @classmethod
    def key(cls, key: str) -> str:
        return key if cls.BARE.fullmatch(key) else cls.string(key)

    @staticmethod
    def string(value: str) -> str:
        return json.dumps(value, ensure_ascii=False).replace("\x7f", "\\u007f")

    @classmethod
    def value(cls, value: Any) -> str:
        """Returns `value` in TOML.

        Raises `UsageError` for a value TOML cannot hold.
        """
        match value:
            case bool():
                return "true" if value else "false"
            case int():
                return str(value)
            case float() if math.isnan(value):
                return "nan"
            case float() if math.isinf(value):
                return "inf" if value > 0 else "-inf"
            case float():
                return repr(value)
            case str():
                return cls.string(value)
            case list():
                return "[" + ", ".join(map(cls.value, value)) + "]"
            case dict():
                pairs = (f"{cls.key(name)} = {cls.value(inner)}" for name, inner in value.items())
                return "{" + ", ".join(pairs) + "}"
        raise UsageError(f"{value!r} has no form in TOML")
