import itertools
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar, Self

from taipe_perf.exit import UsageError
from taipe_perf.report import Intervals, Number, Record, Recorded, RunReport, Show
from taipe_perf.rundir import State

type Markers = frozenset[tuple[str, str | None]]


@dataclass(frozen=True)
class Compared:
    """A run as `compare` reads it: its directory, its manifest, its report and its intervals."""

    path: Path
    manifest: Record
    report: Record
    intervals: Intervals

    @classmethod
    def read(cls, path: Path) -> Self:
        """Reads the run directory at `path` and makes its report, which it does not write.

        Raises `UsageError` as `Recorded.read` does.
        """
        recorded = Recorded.read(path)
        return cls(path, recorded.manifest, RunReport.of(recorded), Intervals(recorded))

    def refusal(self) -> str | None:
        """Returns why the run must not be compared, or `None` when it may be."""
        if not self.report["validity"]["valid"]:
            failed = ", ".join(RunReport.failing(self.report))
            return f"the run in {self.path} is invalid, failing {failed}"
        if self.manifest["profiled"]:
            return f"the run in {self.path} was profiled"
        return None

    def bounds(self) -> list[Record]:
        """Returns the bounds of the run's intervals: the start of each and the end of the
        last."""
        intervals = self.report["intervals"]
        return [interval["from"] for interval in intervals] + [i["to"] for i in intervals[-1:]]

    def cuts(self, shared: Markers) -> dict[Markers, int]:
        """Returns each point of the run, the markers of `shared` it recorded by one of its
        bounds, with the index of the first bound that reaches it."""
        cuts: dict[Markers, int] = {}
        point: Markers = frozenset()
        for number, bound in enumerate(self.bounds()):
            point |= self.marked(bound) & shared
            cuts.setdefault(point, number)
        return cuts

    @staticmethod
    def marked(bound: Record) -> Markers:
        """Returns the markers at `bound`, as (marker, task) pairs."""
        return frozenset((m["marker"], m["task"]) for m in bound["markers"])

    def partial(self, taken: range) -> bool:
        return any(self.report["intervals"][i]["partial"] for i in taken)

    def ticks(self, taken: range) -> tuple[int, int]:
        """Returns the first tick and the last of the run's intervals `taken`."""
        intervals = self.report["intervals"]
        return intervals[taken.start]["from"]["tick"], intervals[taken.stop - 1]["to"]["tick"]


@dataclass(frozen=True)
class Span:
    """Consecutive intervals of each run, by their indexes in its report, from one point common
    to both runs to the next. A start of `None` is the first sample, before the first common
    point, and an end of `None` the last sample, after the last."""

    a: range
    b: range
    start: Markers | None
    end: Markers | None


@dataclass(frozen=True)
class Row:
    """A line of the comparison: where a value lies in the report, and its value in each run."""

    path: tuple[str, ...]
    a: Any
    b: Any


class Comparison:
    """`compare`: two runs' reports side by side, with the change in each number.

    It takes the spans complete in both runs, each bounded alike in both by the markers both runs
    recorded, and the numbers of the whole run only when both runs completed. A number zero
    in both is left out.

    A run's point at a bound is the set of markers both runs recorded that it had recorded by
    that bound. Every marker is recorded once in a run, so a run's points only grow; the points
    a bound of each run reaches first are common to both runs in the same order. Between two
    common points lies a span: the intervals of each run from the bound that reached the first
    to the bound that reached the second, compared over their ticks unless one of them is
    partial.
    """

    SAME: ClassVar[tuple[tuple[str, Callable[[Record], Any]], ...]] = (
        ("scenarios", lambda manifest: manifest["scenario"]["sha256"]),
        ("corpora", lambda manifest: manifest["corpus"]["sha256"]),
        ("query sets", lambda manifest: (manifest["query_set"] or {}).get("sha256")),
        ("machines", lambda manifest: manifest["machine"]),
    )
    UNCOMPARED = ("from", "to", "partial")
    FIRST = ("seconds", "tasks", "server", "queries", "pointers")
    WHOLE = ("validity", "written", "disk")
    PROSE = ("detail",)
    NAMES = ("name", "task")
    COLUMNS = ("number", "class", "A", "B", "change")

    def __init__(self, a: Compared, b: Compared) -> None:
        self.a = a
        self.b = b
        self.spans = self.matched()

    @classmethod
    def of(cls, a: Path, b: Path) -> Self:
        """Reads the runs at `a` and `b`.

        Raises `UsageError` for runs that must not be compared: an invalid or a profiled run,
        runs whose scenario, corpus, query set or machine differ, or runs with no span
        bounded alike in both and complete in both; and as `Recorded.read` does.
        """
        comparison = cls(Compared.read(a), Compared.read(b))
        for run in (comparison.a, comparison.b):
            if refusal := run.refusal():
                raise UsageError(f"cannot compare: {refusal}")
        for what, value in cls.SAME:
            first, second = value(comparison.a.manifest), value(comparison.b.manifest)
            if first != second:
                raise UsageError(
                    f"cannot compare: the runs' {what} differ: {cls.differing(first, second)}"
                )
        if not any(map(comparison.compared, comparison.spans)):
            raise UsageError(
                "\n".join(
                    [
                        "cannot compare: no stretch bounded alike in both runs is complete in both",
                        *comparison.left_out(),
                    ]
                )
            )
        return comparison

    @staticmethod
    def differing(first: Any, second: Any) -> str:
        if isinstance(first, dict) and isinstance(second, dict):
            return ", ".join(
                f"{key} {first.get(key)} against {second.get(key)}"
                for key in dict.fromkeys([*first, *second])
                if first.get(key) != second.get(key)
            )
        return f"{first} against {second}"

    def matched(self) -> list[Span]:
        """Returns the runs' spans in order: the intervals before the first point common to both
        runs, those between each two common points, and those after the last, leaving out an
        empty one."""
        shared = frozenset().union(*map(Compared.marked, self.a.bounds())) & frozenset().union(
            *map(Compared.marked, self.b.bounds())
        )
        cuts_a, cuts_b = self.a.cuts(shared), self.b.cuts(shared)
        edges: list[tuple[Markers | None, int, int]] = [
            (None, 0, 0),
            *((point, cuts_a[point], cuts_b[point]) for point in cuts_a if point in cuts_b),
            (None, len(self.a.report["intervals"]), len(self.b.report["intervals"])),
        ]
        spans = [
            Span(range(from_a, to_a), range(from_b, to_b), start, end)
            for (start, from_a, from_b), (end, to_a, to_b) in itertools.pairwise(edges)
        ]
        return [span for span in spans if span.a or span.b]

    def partial_in(self, span: Span) -> list[str]:
        """Returns the names of the runs with a partial interval in `span`."""
        return [name for name, run, taken in self.sides(span) if run.partial(taken)]

    def sides(self, span: Span) -> tuple[tuple[str, Compared, range], ...]:
        return (("A", self.a, span.a), ("B", self.b, span.b))

    def compared(self, span: Span) -> bool:
        return None not in (span.start, span.end) and not self.partial_in(span)

    def left_out(self) -> list[str]:
        """Returns a line for each span not compared, with why, naming each run's intervals in
        it."""
        lines = []
        for span in self.spans:
            if self.compared(span):
                continue
            partial = self.partial_in(span)
            reason = (
                f"partial in {'both' if len(partial) == 2 else partial[0]}"
                if partial
                else "not in the other run"
            )
            sides = [
                "; ".join(
                    f"{name}'s interval {i + 1}, {self.label(run.report['intervals'][i])}"
                    for i in taken
                )
                or f"none of {name}'s"
                for name, run, taken in self.sides(span)
            ]
            lines.append(f"  left out, {reason}: {'; '.join(sides)}")
        return lines

    def new_at(self, point: Markers | None, before: Markers | None) -> str:
        """Returns the markers of `point` not in `before`, in the order A recorded them, or `the
        first sample` for none."""
        new = (point or frozenset()) - (before or frozenset())
        return (
            ", ".join(
                Show.marker(m)
                for bound in self.a.bounds()
                for m in bound["markers"]
                if (m["marker"], m["task"]) in new
            )
            or "the first sample"
        )

    @staticmethod
    def numbered(name: str, taken: range) -> str:
        if len(taken) == 1:
            return f"{name}'s interval {taken.start + 1}"
        return f"{name}'s intervals {taken.start + 1}-{taken.stop}"

    @classmethod
    def rows(cls, a: Any, b: Any, path: tuple[str, ...] = ()) -> Iterator[Row]:
        """Yields a row for each number and each other value of `a` and `b`, two parts of the
        reports at `path`, in the order `a` holds them and then those only `b` holds; a list of
        records is taken by the name or the task each record holds. A value neither holds, and
        a check's prose, is left out."""
        if isinstance(a, list) or isinstance(b, list):
            if any(isinstance(item, dict) for item in (*(a or ()), *(b or ()))):
                a, b = cls.named(a or []), cls.named(b or [])
            else:
                yield Row(path, a, b)
                return
        if cls.parts(a) or cls.parts(b):
            a, b = a or {}, b or {}
            for key in dict.fromkeys([*a, *b]):
                if key not in cls.PROSE:
                    yield from cls.rows(a.get(key), b.get(key), (*path, key))
        elif a is not None or b is not None:
            yield Row(path, a, b)

    @staticmethod
    def parts(value: Any) -> bool:
        """Tells whether `value` is a part of a report that holds others, not a number."""
        return isinstance(value, dict) and "class" not in value

    @classmethod
    def named(cls, records: list[Record]) -> dict[str, Record]:
        def name(record: Record) -> str:
            return next(record[key] for key in cls.NAMES if key in record)

        return {
            name(record): {k: v for k, v in record.items() if k not in cls.NAMES}
            for record in records
        }

    @staticmethod
    def shown(value: Any) -> str:
        if value is None:
            return "-"
        if isinstance(value, bool):
            return "yes" if value else "no"
        if isinstance(value, list):
            return ", ".join(map(str, value)) or "-"
        if isinstance(value, dict):
            return Show.number(value)
        return str(value)

    @staticmethod
    def change(a: Number | None, b: Number | None) -> str:
        """Returns B's number less A's, in their unit, and that as a share of A's, where both
        have one."""
        if a is None or b is None:
            return ""
        delta = b["value"] - a["value"]
        sign = "+" if delta > 0 else "-" if delta < 0 else ""
        relative = f", {delta / a['value']:+.1%}" if a["value"] else ""
        return f"{sign}{Show.number(a | {'value': abs(delta)})}{relative}"

    @classmethod
    def table(cls, rows: Iterator[Row]) -> list[str]:
        lines = [cls.COLUMNS]
        for row in rows:
            if cls.zero(row.a) and cls.zero(row.b):
                continue
            number = next((v for v in (row.a, row.b) if isinstance(v, dict)), None)
            if number is not None:
                change = cls.change(row.a, row.b)
            else:
                change = "" if row.a == row.b else "differs"
            lines.append(
                (
                    ".".join(row.path),
                    number["class"] if number else "",
                    cls.shown(row.a),
                    cls.shown(row.b),
                    change,
                )
            )
        widths = [max(len(line[i]) for line in lines) for i in range(len(cls.COLUMNS))]
        return [
            "  " + "  ".join(c.ljust(w) for c, w in zip(line, widths, strict=True)).rstrip()
            for line in lines
        ]

    @staticmethod
    def zero(value: Any) -> bool:
        return isinstance(value, dict) and value["value"] == 0

    @staticmethod
    def label(interval: Record) -> str:
        return (
            f"{Show.markers(interval['from']) or 'the first sample'} to "
            f"{Show.markers(interval['to']) or 'the last sample'}"
        )

    @classmethod
    def ordered(cls, interval: Record) -> Record:
        """Returns the parts of `interval` to compare, in `FIRST`'s order, then the rest."""
        keys = dict.fromkeys([*cls.FIRST, *interval])
        return {k: interval[k] for k in keys if k in interval and k not in cls.UNCOMPARED}

    def render(self) -> str:
        a, b = self.a.report, self.b.report
        manifest = self.a.manifest
        lines = [
            f"taipe-perf compare, schema {a['schema_version']}",
            f"A: {self.a.path}, {RunReport.ran(a)}",
            f"B: {self.b.path}, {RunReport.ran(b)}",
        ]
        lines += [
            f"{name} sha256: A {binary['sha256']}, B {b['binaries'][name]['sha256']}"
            for name, binary in a["binaries"].items()
        ]
        query_set = (manifest["query_set"] or {}).get("sha256")
        lines += [
            f"Scenario sha256 {manifest['scenario']['sha256']}",
            f"Corpus sha256 {manifest['corpus']['sha256']}",
            f"Query set {f'sha256 {query_set}' if query_set else 'none'}",
            "Machine: " + ", ".join(f"{k} {v}" for k, v in manifest["machine"].items()),
        ]
        taken = [span for span in self.spans if self.compared(span)]
        counts = [
            f"{name}'s {sum(len(span_of(span)) for span in taken)} of "
            f"{sum(not i['partial'] for i in report['intervals'])}"
            for name, report, span_of in (
                ("A", a, lambda span: span.a),
                ("B", b, lambda span: span.b),
            )
        ]
        lines += [
            "",
            (
                f"Intervals compared: {counts[0]} and {counts[1]} complete, in {len(taken)} "
                f"{'stretch' if len(taken) == 1 else 'stretches'}. A number zero in both runs "
                "is left out."
            ),
            *self.left_out(),
        ]
        before: Markers | None = None
        for span in self.spans:
            if self.compared(span):
                (from_a, to_a), (from_b, to_b) = self.a.ticks(span.a), self.b.ticks(span.b)
                lines += [
                    "",
                    (
                        f"{self.numbered('A', span.a)}, {self.numbered('B', span.b)}: "
                        f"{self.new_at(span.start, before)} to "
                        f"{self.new_at(span.end, span.start)}"
                    ),
                    f"  ticks: A {from_a} to {to_a}, B {from_b} to {to_b}",
                    *self.table(
                        self.rows(
                            self.ordered(self.a.intervals.interval(from_a, to_a)),
                            self.ordered(self.b.intervals.interval(from_b, to_b)),
                        )
                    ),
                ]
            before = span.start
        lines += ["", "Whole run:"]
        if a["run"]["state"] == b["run"]["state"] == State.COMPLETED:
            lines += self.table(
                self.rows({k: a[k] for k in self.WHOLE}, {k: b[k] for k in self.WHOLE})
            )
        else:
            lines.append("  left out: a run did not complete")
        lines += ["", "Not controlled:"] + [f"  {item}" for item in a["not_controlled"]]
        return "\n".join(lines) + "\n"
