import hashlib
import json
import math
import random
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, Self

from taipe_perf.exit import Unusable, UsageError


class Arrival(StrEnum):
    """How a query plan spaces its requests: evenly, or as the arrivals of a Poisson process."""

    CONSTANT = "constant"
    POISSON = "poisson"


class Mode(StrEnum):
    """How a request connects: on a connection of its own, or on one of a pool kept open."""

    FRESH = "fresh"
    POOLED = "pooled"


@dataclass(frozen=True)
class QueryLoad:
    """What a query task sends: `rate` requests a second for `duration` seconds from its start,
    arriving as `arrival` says, each a query drawn by `mix`, weights over the query set's tags,
    and connecting as `connection` says, pooled ones over `pool` connections. `seed` draws the
    arrivals and the queries. The requests planned in the first `warmup` seconds are left out of
    the percentiles."""

    duration: float
    warmup: float
    arrival: Arrival
    rate: float
    connection: Mode
    pool: int
    mix: tuple[tuple[str, float], ...]
    seed: int


@dataclass(frozen=True)
class SetQuery:
    """A query of a query set, but for what it searches: its id, its tags, the hits it finds on
    all its pages and the hits a page holds at most."""

    id: int
    tags: tuple[str, ...]
    hits: int
    limit: int

    @classmethod
    def of(cls, line: dict[str, Any]) -> Self:
        """Returns the query a line of a query set, or of the manifest's `query_set`, holds."""
        return cls(id=line["id"], tags=tuple(line["tags"]), hits=line["hits"], limit=line["limit"])

    def first_page(self) -> int:
        """Returns the hits a search for its first page returns."""
        return min(self.hits, self.limit)

    def to_json(self) -> dict[str, Any]:
        return {"id": self.id, "tags": list(self.tags), "hits": self.hits, "limit": self.limit}


@dataclass(frozen=True)
class QuerySet:
    """A query set's file, as `taipe-bench queries` writes it, read without its terms."""

    path: Path
    sha256: str
    queries: tuple[SetQuery, ...]

    @classmethod
    def load(cls, path: Path) -> Self:
        """Reads the query set at `path`.

        Raises `Unusable` for a file that cannot be read or is not a query set.
        """
        try:
            raw = path.read_bytes()
        except OSError as error:
            raise Unusable(f"cannot read the query set {path}: {error.strerror}") from error
        try:
            queries = tuple(SetQuery.of(line) for line in map(json.loads, raw.splitlines()))
        except (ValueError, KeyError, TypeError) as error:
            raise Unusable(f"{path} is not a query set: {error!r}") from error
        return cls(path.absolute(), hashlib.sha256(raw).hexdigest(), queries)

    def tagged(self, tag: str) -> list[int]:
        """Returns the ids of the queries tagged `tag`, in the set's order."""
        return [query.id for query in self.queries if tag in query.tags]

    def to_json(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "sha256": self.sha256,
            "queries": [query.to_json() for query in self.queries],
        }


@dataclass(frozen=True)
class Planned:
    """A request of a query plan, as a line of `plan.jsonl`: when to send it, in seconds from
    its task's start, the id of the query it searches for, and how it connects."""

    at: float
    query: int
    connection: Mode

    def to_json(self) -> dict[str, Any]:
        return {"at": self.at, "query": self.query, "connection": self.connection.value}


class QueryPlan:
    """Draws a query task's plan from its query set, the same for the same seed and set.

    The send times are fixed and wait for no answer: `rate` a second apart from the task's start,
    or the arrivals of a Poisson process of that rate, until `duration`; each rounded to the
    microsecond. Each request picks a tag by the mix's weights, then the tag's next query, in an
    order drawn without repeating until the tag's queries run out, and drawn again then. Only
    `random.Random.random` is drawn from, whose sequence Python keeps the same across versions
    for a seed.
    """

    DIGITS = 6

    @classmethod
    def draw(cls, load: QueryLoad, queries: QuerySet) -> list[Planned]:
        """Returns the plan of `load` over `queries`.

        Raises `UsageError` for a mix naming a tag no query holds, or a plan of no request.
        """
        tagged = {}
        for tag, _ in load.mix:
            tagged[tag] = queries.tagged(tag)
            if not tagged[tag]:
                raise UsageError(f"the mix names the tag {tag!r}, which no query of the set holds")
        drawn = random.Random(load.seed)
        times = cls.times(load, drawn)
        if not times:
            raise UsageError(f"the plan of {load.duration:g} s at {load.rate:g} a second is empty")
        left: dict[str, list[int]] = {tag: [] for tag in tagged}
        plan = []
        for at in times:
            tag = cls.pick(load.mix, drawn.random())
            if not left[tag]:
                left[tag] = cls.shuffled(tagged[tag], drawn)
            plan.append(Planned(at, left[tag].pop(), load.connection))
        return plan

    @classmethod
    def times(cls, load: QueryLoad, drawn: random.Random) -> list[float]:
        def gap() -> float:
            return -math.log(1.0 - drawn.random()) / load.rate

        times: list[float] = []
        at = 0.0 if load.arrival is Arrival.CONSTANT else gap()
        while at < load.duration:
            times.append(round(at, cls.DIGITS))
            at = len(times) / load.rate if load.arrival is Arrival.CONSTANT else at + gap()
        return times

    @staticmethod
    def pick(mix: tuple[tuple[str, float], ...], draw: float) -> str:
        """Returns the tag of `mix` that `draw`, in [0, 1), falls on, each tag taking its share
        of the weights."""
        point = draw * sum(weight for _, weight in mix)
        for tag, weight in mix:
            point -= weight
            if point < 0:
                return tag
        return mix[-1][0]

    @staticmethod
    def shuffled(ids: list[int], drawn: random.Random) -> list[int]:
        """Returns `ids` in an order drawn by Fisher and Yates's shuffle."""
        order = list(ids)
        for i in range(len(order) - 1, 0, -1):
            j = int(drawn.random() * (i + 1))
            order[i], order[j] = order[j], order[i]
        return order
