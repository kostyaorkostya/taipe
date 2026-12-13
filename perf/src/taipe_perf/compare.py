from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar, Self

from taipe_perf.exit import UsageError
from taipe_perf.report import Check, Number, Record, Recorded, RunReport, Show
from taipe_perf.rundir import State

type Markers = frozenset[tuple[str, str | None]]


@dataclass(frozen=True)
class Compared:
    """A run as `compare` reads it: its directory, its manifest and its report."""

    path: Path
    manifest: Record
    report: Record

    @classmethod
    def read(cls, path: Path) -> Self:
        """Reads the run directory at `path` and makes its report, which it does not write.

        Raises `UsageError` as `Recorded.read` does.
        """
        recorded = Recorded.read(path)
        return cls(path, recorded.manifest, RunReport.of(recorded))

    def refusal(self) -> str | None:
        """Returns why the run must not be compared, or `None` when it may be."""
        validity = self.report["validity"]
        if not validity["valid"]:
            failed = [c["name"] for c in validity["checks"] if c["status"] == Check.FAILED]
            return f"the run in {self.path} is invalid, failing {', '.join(failed)}"
        if self.manifest["profiled"]:
            return f"the run in {self.path} was profiled"
        return None


@dataclass(frozen=True)
class Row:
    """A line of the comparison: where a value lies in the report, and its value in each run."""

    path: tuple[str, ...]
    a: Any
    b: Any


class Comparison:
    """`compare`: two runs' reports side by side, with the change in each number.

    It takes the intervals complete in both runs, matched by the markers at their ends, and the
    numbers of the whole run only when both runs completed. A number zero in both is left out.
    """

    SAME: ClassVar[tuple[tuple[str, Callable[[Record], Any]], ...]] = (
        ("scenarios", lambda manifest: manifest["scenario"]["sha256"]),
        ("corpora", lambda manifest: manifest["corpus"]["sha256"]),
        ("query sets", lambda manifest: (manifest["query_set"] or {}).get("sha256")),
        ("machines", lambda manifest: manifest["machine"]),
    )
    BOUNDS = ("from", "to", "partial")
    FIRST = ("seconds", "tasks", "server", "queries", "pointers")
    WHOLE = ("validity", "written", "disk")
    PROSE = ("detail",)
    NAMES = ("name", "task")
    COLUMNS = ("number", "class", "A", "B", "change")

    def __init__(self, a: Compared, b: Compared) -> None:
        self.a = a
        self.b = b

    @classmethod
    def of(cls, a: Path, b: Path) -> Self:
        """Reads the runs at `a` and `b`.

        Raises `UsageError` for runs that must not be compared: an invalid or a profiled run,
        or runs whose scenario, corpus, query set or machine differ; and as `Recorded.read`
        does.
        """
        comparison = cls(Compared.read(a), Compared.read(b))
        for run in (comparison.a, comparison.b):
            if refusal := run.refusal():
                raise UsageError(f"cannot compare: {refusal}")
        for what, of in cls.SAME:
            first, second = of(comparison.a.manifest), of(comparison.b.manifest)
            if first != second:
                raise UsageError(
                    f"cannot compare: the runs' {what} differ: {cls.differing(first, second)}"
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

    @staticmethod
    def key(interval: Record) -> tuple[Markers, Markers]:
        def markers(bound: Record) -> Markers:
            return frozenset((m["marker"], m["task"]) for m in bound["markers"])

        return markers(interval["from"]), markers(interval["to"])

    def intervals(self) -> list[tuple[int, int]]:
        """Returns the intervals complete in both runs, as pairs of their indexes in A's report
        and in B's: neither partial, and with the same markers at their start and at their
        end."""
        complete = {
            self.key(interval): number
            for number, interval in enumerate(self.b.report["intervals"])
            if not interval["partial"]
        }
        return [
            (number, complete[self.key(interval)])
            for number, interval in enumerate(self.a.report["intervals"])
            if not interval["partial"] and self.key(interval) in complete
        ]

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
    def edge(bound: Record, otherwise: str) -> str:
        return ", ".join(Show.marker(m) for m in bound["markers"]) or otherwise

    @classmethod
    def label(cls, interval: Record) -> str:
        return (
            f"{cls.edge(interval['from'], 'the first sample')} to "
            f"{cls.edge(interval['to'], 'the last sample')}"
        )

    @classmethod
    def ordered(cls, interval: Record) -> Record:
        """Returns the parts of `interval` to compare, the server's and the queries' first."""
        keys = dict.fromkeys([*cls.FIRST, *interval])
        return {k: interval[k] for k in keys if k in interval and k not in cls.BOUNDS}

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
        pairs = self.intervals()
        lines += [
            "",
            f"Intervals complete in both: {len(pairs)}. A number zero in both runs is left out.",
        ]
        for run, name, taken in (
            (a, "A", {i for i, _ in pairs}),
            (b, "B", {j for _, j in pairs}),
        ):
            lines += [
                f"  left out, {name}'s interval {number + 1}: {self.label(interval)}"
                + (", partial" if interval["partial"] else ", not in the other run")
                for number, interval in enumerate(run["intervals"])
                if number not in taken
            ]
        for i, j in pairs:
            first, second = a["intervals"][i], b["intervals"][j]
            lines += [
                "",
                f"A's interval {i + 1}, B's interval {j + 1}: {self.label(first)}",
                (
                    f"  ticks: A {first['from']['tick']} to {first['to']['tick']}, "
                    f"B {second['from']['tick']} to {second['to']['tick']}"
                ),
                *self.table(self.rows(self.ordered(first), self.ordered(second))),
            ]
        lines += ["", "Whole run:"]
        if a["run"]["state"] == b["run"]["state"] == State.COMPLETED:
            lines += self.table(
                self.rows({k: a[k] for k in self.WHOLE}, {k: b[k] for k in self.WHOLE})
            )
        else:
            lines.append("  left out: a run did not complete")
        lines += ["", "Not controlled:"] + [f"  {item}" for item in a["not_controlled"]]
        return "\n".join(lines) + "\n"
