//! The table of every metric the server exports, and the identifiers code
//! records them through.

use std::marker::PhantomData;
use std::time::Duration;

/// Declares a [`Table`] in a static, and one identifier constant per metric.
///
/// Each row is `NAME: kind<Labels>(buckets) "name" ["owner", ...] "help";`,
/// where `kind` is `counter`, `gauge` or `histogram`, `<Labels>` is
/// optional, and only a histogram takes `(buckets)`. A row's slots follow
/// those of the rows above it. The macro declares private items `Row` and
/// `ROWS`, so a module holds at most one table.
#[macro_export]
macro_rules! table {
    (
        $vis:vis static $table:ident;
        $(
            $row_vis:vis $id:ident: $kind:ident $(<$labels:ty>)? $(($buckets:expr))?
                $name:literal [$($process:literal),+ $(,)?] $help:literal;
        )*
    ) => {
        #[allow(dead_code, non_camel_case_types, clippy::upper_case_acronyms)]
        enum Row {
            $($id,)*
        }

        const ROWS: [$crate::Metric; 0 $(+ $crate::table!(@one $id))*] =
            $crate::Table::lay_out([$(
                $crate::Metric::new(
                    $name,
                    $help,
                    $crate::table!(@kind $kind $(($buckets))?),
                    &[$($process),+],
                    <$crate::table!(@labels $($labels)?) as $crate::Labels>::LABELS,
                ),
            )*]);

        $vis static $table: $crate::Table = $crate::Table::new(&ROWS);

        $(
            $row_vis const $id: $crate::table!(@type $kind $($labels)?) =
                <$crate::table!(@type $kind $($labels)?)>::row(&ROWS[Row::$id as usize]);
        )*
    };
    (@one $id:ident) => { 1 };
    (@kind counter) => { $crate::Kind::Counter };
    (@kind gauge) => { $crate::Kind::Gauge };
    (@kind histogram ($buckets:expr)) => { $crate::Kind::Histogram($buckets) };
    (@labels) => { () };
    (@labels $labels:ty) => { $labels };
    (@type counter $($labels:ty)?) => { $crate::Counter<$crate::table!(@labels $($labels)?)> };
    (@type gauge $($labels:ty)?) => { $crate::Gauge<$crate::table!(@labels $($labels)?)> };
    (@type histogram $($labels:ty)?) => { $crate::Histogram<$crate::table!(@labels $($labels)?)> };
}

table! {
    pub static TABLE;
}

/// Every metric of a build, each with the slots it takes in a metrics page.
/// Declared with [`table!`].
#[derive(Debug)]
pub struct Table {
    metrics: &'static [Metric],
    slots: usize,
}

impl Table {
    #[doc(hidden)]
    pub const fn new(metrics: &'static [Metric]) -> Self {
        let slots = match metrics.last() {
            Some(last) => last.first + last.width(),
            None => 0,
        };
        Self { metrics, slots }
    }

    /// Gives each metric its first slot, after the slots of the metrics
    /// before it.
    #[doc(hidden)]
    #[must_use]
    pub const fn lay_out<const N: usize>(mut metrics: [Metric; N]) -> [Metric; N] {
        let mut first = 0;
        let mut i = 0;
        while i < N {
            metrics[i].first = first;
            first += metrics[i].width();
            i += 1;
        }
        metrics
    }

    pub fn metrics(&self) -> &'static [Metric] {
        self.metrics
    }

    /// Returns how many slots a metrics page of this table holds.
    pub fn slots(&self) -> usize {
        self.slots
    }
}

/// One metric: a row of a [`Table`].
#[derive(Debug)]
pub struct Metric {
    pub name: &'static str,
    pub help: &'static str,
    pub kind: Kind,
    /// The processes that record it, by the names they report under.
    pub processes: &'static [&'static str],
    /// Each label's name and the values it takes.
    pub labels: &'static [(&'static str, &'static [&'static str])],
    first: usize,
}

impl Metric {
    #[doc(hidden)]
    pub const fn new(
        name: &'static str,
        help: &'static str,
        kind: Kind,
        processes: &'static [&'static str],
        labels: &'static [(&'static str, &'static [&'static str])],
    ) -> Self {
        Self {
            name,
            help,
            kind,
            processes,
            labels,
            first: 0,
        }
    }

    /// Returns how many label combinations the metric has, each a series of
    /// its own.
    pub(crate) const fn series(&self) -> usize {
        let mut series = 1;
        let mut i = 0;
        while i < self.labels.len() {
            series *= self.labels[i].1.len();
            i += 1;
        }
        series
    }

    pub(crate) const fn first(&self) -> usize {
        self.first
    }

    pub(crate) const fn width(&self) -> usize {
        self.series() * self.kind.width()
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Counter,
    Gauge,
    Histogram(Buckets),
}

impl Kind {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram(_) => "histogram",
        }
    }

    /// Returns the slots one series takes: a histogram's are one per bound,
    /// one for the values above the last bound, and one for the sum.
    pub(crate) const fn width(self) -> usize {
        match self {
            Self::Counter | Self::Gauge => 1,
            Self::Histogram(buckets) => buckets.bounds() + 2,
        }
    }
}

/// A histogram's buckets: their bounds are `2^least` to `2^most` of its
/// unit, each inclusive.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Buckets {
    unit: Unit,
    least: u8,
    most: u8,
}

impl Buckets {
    /// Returns buckets bounded by `2^least` to `2^most` microseconds.
    ///
    /// # Panics
    ///
    /// Panics unless `least <= most <= 63`.
    #[must_use]
    pub const fn micros(least: u8, most: u8) -> Self {
        Self::new(Unit::Micros, least, most)
    }

    /// Returns buckets bounded by `2^least` to `2^most` bytes.
    ///
    /// # Panics
    ///
    /// Panics unless `least <= most <= 63`.
    #[must_use]
    pub const fn bytes(least: u8, most: u8) -> Self {
        Self::new(Unit::Bytes, least, most)
    }

    const fn new(unit: Unit, least: u8, most: u8) -> Self {
        assert!(least <= most && most <= 63, "bounds out of range");
        Self { unit, least, most }
    }

    pub(crate) fn unit(self) -> Unit {
        self.unit
    }

    pub(crate) const fn bounds(self) -> usize {
        (self.most - self.least) as usize + 1
    }

    /// Returns the `i`th bound.
    pub(crate) fn bound(self, i: usize) -> u64 {
        1 << (usize::from(self.least) + i)
    }

    /// Returns the bucket `value` counts in, or [`bounds`](Self::bounds) if it
    /// is above the last bound.
    pub(crate) fn bucket(self, value: u64) -> usize {
        if value <= 1 << self.least {
            return 0;
        }
        let log = 64 - (value - 1).leading_zeros();
        if log > u32::from(self.most) {
            return self.bounds();
        }
        (log - u32::from(self.least)) as usize
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Unit {
    /// Microseconds, rendered as seconds.
    Micros,
    Bytes,
}

impl Unit {
    /// Returns `duration` in whole microseconds, or `u64::MAX` if it is longer.
    pub fn micros(duration: Duration) -> u64 {
        u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
    }
}

/// A label: a type whose every value is one of the label's [`VALUES`].
///
/// [`VALUES`]: Self::VALUES
pub trait Label: Copy + 'static {
    const NAME: &'static str;
    const VALUES: &'static [&'static str];

    /// Returns the position of `self` in [`VALUES`](Self::VALUES).
    fn index(self) -> usize;
}

/// The labels of a metric: none, one [`Label`] or a pair of them.
pub trait Labels: Copy {
    const LABELS: &'static [(&'static str, &'static [&'static str])];

    /// Returns the position of this combination among all of them, the last
    /// label varying fastest.
    fn series(self) -> usize;
}

impl Labels for () {
    const LABELS: &'static [(&'static str, &'static [&'static str])] = &[];

    fn series(self) -> usize {
        0
    }
}

impl<T: Label> Labels for T {
    const LABELS: &'static [(&'static str, &'static [&'static str])] = &[(T::NAME, T::VALUES)];

    fn series(self) -> usize {
        self.index()
    }
}

impl<A: Label, B: Label> Labels for (A, B) {
    const LABELS: &'static [(&'static str, &'static [&'static str])] =
        &[(A::NAME, A::VALUES), (B::NAME, B::VALUES)];

    fn series(self) -> usize {
        self.0.index() * B::VALUES.len() + self.1.index()
    }
}

/// A counter of a [`Table`]; with labels `L`, every series of it, and
/// without, one series.
pub struct Counter<L = ()> {
    first: usize,
    labels: PhantomData<fn(L)>,
}

/// A gauge of a [`Table`], as [`Counter`] is a counter.
pub struct Gauge<L = ()> {
    first: usize,
    labels: PhantomData<fn(L)>,
}

/// A histogram of a [`Table`], as [`Counter`] is a counter.
pub struct Histogram<L = ()> {
    first: usize,
    buckets: Buckets,
    labels: PhantomData<fn(L)>,
}

impl<L> Clone for Counter<L> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<L> Copy for Counter<L> {}

impl<L> Clone for Gauge<L> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<L> Copy for Gauge<L> {}

impl<L> Clone for Histogram<L> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<L> Copy for Histogram<L> {}

impl<L: Labels> Counter<L> {
    #[doc(hidden)]
    #[must_use]
    pub const fn row(metric: &Metric) -> Self {
        assert!(matches!(metric.kind, Kind::Counter), "not a counter");
        Self::slot(metric.first)
    }

    /// Returns the series of `labels`.
    pub fn at(self, labels: L) -> Counter {
        Counter::slot(self.first + labels.series())
    }
}

impl<L> Counter<L> {
    pub(crate) const fn slot(first: usize) -> Self {
        Self {
            first,
            labels: PhantomData,
        }
    }

    pub(crate) fn first(self) -> usize {
        self.first
    }
}

impl<L: Labels> Gauge<L> {
    #[doc(hidden)]
    #[must_use]
    pub const fn row(metric: &Metric) -> Self {
        assert!(matches!(metric.kind, Kind::Gauge), "not a gauge");
        Self::slot(metric.first)
    }

    /// Returns the series of `labels`.
    pub fn at(self, labels: L) -> Gauge {
        Gauge::slot(self.first + labels.series())
    }
}

impl<L> Gauge<L> {
    pub(crate) const fn slot(first: usize) -> Self {
        Self {
            first,
            labels: PhantomData,
        }
    }

    pub(crate) fn first(self) -> usize {
        self.first
    }
}

impl<L: Labels> Histogram<L> {
    #[doc(hidden)]
    #[must_use]
    pub const fn row(metric: &Metric) -> Self {
        let Kind::Histogram(buckets) = metric.kind else {
            panic!("not a histogram");
        };
        Self::slot(metric.first, buckets)
    }

    /// Returns the series of `labels`.
    pub fn at(self, labels: L) -> Histogram {
        Histogram::slot(
            self.first + labels.series() * Kind::Histogram(self.buckets).width(),
            self.buckets,
        )
    }
}

impl<L> Histogram<L> {
    pub(crate) const fn slot(first: usize, buckets: Buckets) -> Self {
        Self {
            first,
            buckets,
            labels: PhantomData,
        }
    }

    pub(crate) fn first(self) -> usize {
        self.first
    }

    pub(crate) fn buckets(self) -> Buckets {
        self.buckets
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::time::Duration;

    use super::{Buckets, Kind, TABLE, Table, Unit};
    use crate::conformance::{
        self, APPENDS, BEHIND, COMMIT_DURATION, FAILED, Method, RUN_DURATION, Reason,
    };

    const SUBSYSTEMS: [&str; 5] = ["ingest", "index", "query", "storage", "starter"];

    fn is_word(text: &str, extra: &str) -> bool {
        !text.is_empty()
            && text
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || extra.contains(c))
    }

    fn check(table: &Table) {
        let mut names = HashSet::new();
        let mut samples = Vec::new();
        let mut next = 0;
        for metric in table.metrics() {
            let name = metric.name;
            assert!(names.insert(name), "{name} twice");
            let subsystem = name.strip_prefix("taipe_").and_then(|rest| {
                SUBSYSTEMS
                    .into_iter()
                    .find(|subsystem| rest.starts_with(&format!("{subsystem}_")))
            });
            assert!(subsystem.is_some(), "{name} has no subsystem");
            assert!(is_word(name, "_"), "{name}");
            assert!(!name.contains("__") && !name.ends_with('_'), "{name}");
            assert_eq!(
                name.ends_with("_total"),
                metric.kind == Kind::Counter,
                "{name}"
            );
            if let Kind::Histogram(buckets) = metric.kind {
                let suffix = match buckets.unit() {
                    Unit::Micros => "_seconds",
                    Unit::Bytes => "_bytes",
                };
                assert!(name.ends_with(suffix), "{name}");
                samples.extend(["_bucket", "_sum", "_count"].map(|part| format!("{name}{part}")));
            }
            assert!(!metric.help.is_empty(), "{name}");
            assert!(!metric.help.contains(['\\', '\n']), "{name}");

            let mut labels = HashSet::new();
            for &(label, values) in metric.labels {
                assert!(is_word(label, "_") && label != "le", "{name}: {label}");
                assert!(
                    label.starts_with(|c: char| c.is_ascii_lowercase()),
                    "{name}: {label}"
                );
                assert!(labels.insert(label), "{name}: {label} twice");
                assert!(!values.is_empty(), "{name}: {label}");
                for value in values {
                    assert!(is_word(value, "_-"), "{name}: {label}={value}");
                }
            }
            assert!(!metric.processes.is_empty(), "{name}");
            for process in metric.processes {
                assert!(is_word(process, "-"), "{name}: {process}");
            }
            if labels.contains("process") {
                assert_eq!(metric.processes.len(), 1, "{name}");
            }

            assert_eq!(metric.first(), next, "{name}");
            next += metric.width();
        }
        assert_eq!(table.slots(), next);
        for sample in samples {
            assert!(
                !names.contains(sample.as_str()),
                "{sample} is a histogram's"
            );
        }
    }

    #[test]
    fn the_server_table_holds() {
        check(&TABLE);
    }

    #[test]
    fn the_fixture_table_holds() {
        check(&conformance::TABLE);
    }

    #[test]
    fn a_metric_takes_a_slot_per_series_and_a_histogram_its_buckets_too() {
        let widths: Vec<usize> = conformance::TABLE
            .metrics()
            .iter()
            .map(super::Metric::width)
            .collect();
        assert_eq!(widths, [1, 6, 1, 2, 5, 2 * 4, 5, 4, 2, 3]);
        assert_eq!(conformance::TABLE.slots(), 37);
    }

    #[test]
    fn a_series_is_at_its_labels_place() {
        assert_eq!(APPENDS.at(()).first(), APPENDS.first());
        assert_eq!(BEHIND.at(()).first(), BEHIND.first());
        assert_eq!(COMMIT_DURATION.at(()).first(), COMMIT_DURATION.first());
        let first = conformance::TABLE.metrics()[1].first();
        assert_eq!(FAILED.at((Method::Search, Reason::Busy)).first(), first);
        assert_eq!(
            FAILED.at((Method::Read, Reason::Budget)).first(),
            first + 3 + 1
        );
        let first = conformance::TABLE.metrics()[5].first();
        assert_eq!(RUN_DURATION.at(Method::Read).first(), first + 4);
    }

    #[test]
    fn a_bucket_is_the_least_bound_at_or_above_a_value() {
        let buckets = Buckets::bytes(3, 5);
        let found = [0, 1, 8, 9, 16, 17, 32, 33].map(|value| buckets.bucket(value));
        assert_eq!(found, [0, 0, 0, 1, 1, 2, 2, 3]);
        assert_eq!(buckets.bounds(), 3);
        assert_eq!([0, 1, 2].map(|i| buckets.bound(i)), [8, 16, 32]);
    }

    #[test]
    #[should_panic = "bounds out of range"]
    fn bounds_past_63_are_refused() {
        let _ = Buckets::micros(0, 64);
    }

    #[test]
    #[should_panic = "bounds out of range"]
    fn a_least_bound_past_the_most_is_refused() {
        let _ = Buckets::bytes(5, 4);
    }

    #[test]
    fn micros_truncates_and_saturates() {
        assert_eq!(Unit::micros(Duration::from_nanos(1_999)), 1);
        assert_eq!(Unit::micros(Duration::from_secs(2)), 2_000_000);
        assert_eq!(Unit::micros(Duration::MAX), u64::MAX);
    }
}
