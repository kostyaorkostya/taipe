//! Conformance suite for [`MetricsWrite`] and [`MetricsRead`]
//! implementations, over the fixture [`TABLE`].
//!
//! Instantiate it with [`metrics_conformance!`](crate::metrics_conformance),
//! passing an expression that, given a table, returns new metrics of it with
//! nothing recorded.

#![allow(clippy::missing_panics_doc, reason = "test cases assert")]

use std::time::Duration;

use crate::{Buckets, CounterUnit, Label, MetricsRead, MetricsWrite, Observed};

#[macro_export]
macro_rules! metrics_conformance {
    ($new:expr) => {
        $crate::metrics_conformance!(@tests $new;
            nothing_recorded_reads_zero,
            a_counter_adds,
            a_counter_wraps,
            a_gauge_is_set,
            a_histogram_counts_each_value_under_the_least_bound_above_it,
            a_value_on_a_bound_counts_under_that_bound,
            a_histogram_reaches_the_top_of_u64,
            a_histogram_of_one_bound_counts_under_and_above_it,
            time_observes_whole_microseconds,
            labelled_series_are_apart,
            rendered_counters_carry_the_process_and_their_labels,
            a_rendered_microsecond_counter_is_in_seconds,
            a_rendered_gauge_is_its_value,
            a_rendered_histogram_is_cumulative_in_seconds,
            a_rendered_size_histogram_is_in_bytes,
            every_series_of_an_owned_metric_is_rendered_at_zero,
        );
    };
    (@tests $new:expr; $($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                $crate::conformance::$name(&($new)(&$crate::conformance::TABLE));
            }
        )*
    };
}

#[derive(Clone, Copy)]
pub enum Method {
    Search,
    Read,
}

impl Label for Method {
    const NAME: &'static str = "method";
    const VALUES: &'static [&'static str] = &["search", "read"];

    fn index(self) -> usize {
        self as usize
    }
}

#[derive(Clone, Copy)]
pub enum Reason {
    Busy,
    Budget,
    Denied,
}

impl Label for Reason {
    const NAME: &'static str = "reason";
    const VALUES: &'static [&'static str] = &["busy", "budget", "denied"];

    fn index(self) -> usize {
        self as usize
    }
}

#[derive(Clone, Copy)]
pub enum Process {
    IngestFront,
    Indexer,
}

impl Label for Process {
    const NAME: &'static str = "process";
    const VALUES: &'static [&'static str] = &["ingest-front", "indexer"];

    fn index(self) -> usize {
        self as usize
    }
}

crate::table! {
    pub static TABLE;
    pub APPENDS: counter "taipe_ingest_appends_total" ["ingest-worker"]
        "Appends the ingest worker committed.";
    pub FAILED: counter<(Method, Reason)> "taipe_query_requests_failed_total" ["query-front"]
        "Requests the query front refused, by method and reason.";
    pub BEHIND: gauge "taipe_index_entries_behind" ["indexer"]
        "Entries not yet indexed.";
    pub IN_FLIGHT: gauge<Method> "taipe_query_requests_in_flight" ["query-front"]
        "Requests the query front holds.";
    pub COMMIT_DURATION: histogram(Buckets::micros(0, 2))
        "taipe_ingest_commit_duration_seconds" ["ingest-worker"]
        "From the commit's start to its end.";
    pub RUN_DURATION: histogram<Method>(Buckets::micros(10, 11))
        "taipe_query_run_duration_seconds" ["query-worker"]
        "From a request's start on the worker to its answer.";
    pub CHECKPOINT_SIZE: histogram(Buckets::bytes(4, 6))
        "taipe_storage_checkpoint_bytes" ["ingest-worker", "indexer"]
        "The bytes a checkpoint moved.";
    pub DOC_SIZE: histogram(Buckets::bytes(62, 63))
        "taipe_index_doc_text_bytes" ["indexer"]
        "Doc text bytes of an entry.";
    pub STARTS: counter<Process> "taipe_starter_process_starts_total" ["starter"]
        "Times the starter started each process.";
    pub BLOCK_SIZE: histogram(Buckets::bytes(5, 5)) "taipe_storage_block_bytes" ["indexer"]
        "The bytes of a block the indexer wrote.";
    pub CPU_USAGE: counter(CounterUnit::Micros) "taipe_starter_cpu_usage_seconds_total" ["starter"]
        "CPU time used, in seconds.";
}

fn observed(buckets: &[u64], above: u64, sum: u64) -> Observed {
    Observed {
        buckets: buckets.to_vec(),
        above,
        sum,
    }
}

pub fn nothing_recorded_reads_zero(metrics: &(impl MetricsWrite + MetricsRead)) {
    assert_eq!(metrics.counter(APPENDS), 0);
    assert_eq!(
        metrics.counter(FAILED.at((Method::Read, Reason::Denied))),
        0
    );
    assert_eq!(metrics.gauge(BEHIND), 0);
    assert_eq!(metrics.histogram(COMMIT_DURATION), observed(&[0; 3], 0, 0));
    assert_eq!(
        metrics.histogram(RUN_DURATION.at(Method::Read)),
        observed(&[0; 2], 0, 0)
    );
    assert_eq!(metrics.histogram(CHECKPOINT_SIZE), observed(&[0; 3], 0, 0));
}

pub fn a_counter_adds(metrics: &(impl MetricsWrite + MetricsRead)) {
    metrics.add(APPENDS, 3);
    metrics.add(APPENDS, 4);
    assert_eq!(metrics.counter(APPENDS), 7);
}

pub fn a_counter_wraps(metrics: &(impl MetricsWrite + MetricsRead)) {
    metrics.add(APPENDS, u64::MAX);
    metrics.add(APPENDS, 2);
    assert_eq!(metrics.counter(APPENDS), 1);
}

pub fn a_gauge_is_set(metrics: &(impl MetricsWrite + MetricsRead)) {
    metrics.set(BEHIND, 5);
    assert_eq!(metrics.gauge(BEHIND), 5);
    metrics.set(BEHIND, 3);
    assert_eq!(metrics.gauge(BEHIND), 3);
}

pub fn a_histogram_counts_each_value_under_the_least_bound_above_it(
    metrics: &(impl MetricsWrite + MetricsRead),
) {
    for value in [0, 1, 2, 3, 4, 5, 9] {
        metrics.observe(COMMIT_DURATION, value);
    }
    assert_eq!(
        metrics.histogram(COMMIT_DURATION),
        observed(&[2, 1, 2], 2, 24)
    );
}

pub fn a_value_on_a_bound_counts_under_that_bound(metrics: &(impl MetricsWrite + MetricsRead)) {
    let read = RUN_DURATION.at(Method::Read);
    metrics.observe(read, 1);
    metrics.observe(read, 1024);
    assert_eq!(metrics.histogram(read), observed(&[2, 0], 0, 1025));
    metrics.observe(read, 1025);
    metrics.observe(read, 2048);
    assert_eq!(metrics.histogram(read), observed(&[2, 2], 0, 4098));
    metrics.observe(read, 2049);
    assert_eq!(metrics.histogram(read), observed(&[2, 2], 1, 6147));
}

pub fn a_histogram_reaches_the_top_of_u64(metrics: &(impl MetricsWrite + MetricsRead)) {
    metrics.observe(DOC_SIZE, 1 << 62);
    metrics.observe(DOC_SIZE, (1 << 62) + 1);
    metrics.observe(DOC_SIZE, 1 << 63);
    assert_eq!(metrics.histogram(DOC_SIZE), observed(&[1, 2], 0, 1));
    metrics.observe(DOC_SIZE, (1 << 63) + 1);
    metrics.observe(DOC_SIZE, u64::MAX);
    assert_eq!(
        metrics.histogram(DOC_SIZE),
        observed(&[1, 2], 2, (1 << 63) + 1)
    );
}

pub fn a_histogram_of_one_bound_counts_under_and_above_it(
    metrics: &(impl MetricsWrite + MetricsRead),
) {
    metrics.observe(BLOCK_SIZE, 32);
    metrics.observe(BLOCK_SIZE, 33);
    assert_eq!(metrics.histogram(BLOCK_SIZE), observed(&[1], 1, 65));
}

pub fn time_observes_whole_microseconds(metrics: &(impl MetricsWrite + MetricsRead)) {
    metrics.time(COMMIT_DURATION, Duration::from_nanos(999));
    metrics.time(COMMIT_DURATION, Duration::from_nanos(3_999));
    assert_eq!(
        metrics.histogram(COMMIT_DURATION),
        observed(&[1, 0, 1], 0, 3)
    );
    metrics.time(COMMIT_DURATION, Duration::MAX);
    assert_eq!(
        metrics.histogram(COMMIT_DURATION),
        observed(&[1, 0, 1], 1, 2)
    );
}

pub fn labelled_series_are_apart(metrics: &(impl MetricsWrite + MetricsRead)) {
    let combinations = [
        (Method::Search, Reason::Busy),
        (Method::Search, Reason::Budget),
        (Method::Search, Reason::Denied),
        (Method::Read, Reason::Busy),
        (Method::Read, Reason::Budget),
        (Method::Read, Reason::Denied),
    ];
    for (n, labels) in (1..).zip(combinations) {
        metrics.add(FAILED.at(labels), n);
    }
    for (n, labels) in (1..).zip(combinations) {
        assert_eq!(metrics.counter(FAILED.at(labels)), n);
    }
    metrics.set(IN_FLIGHT.at(Method::Search), 7);
    metrics.set(IN_FLIGHT.at(Method::Read), 8);
    assert_eq!(metrics.gauge(IN_FLIGHT.at(Method::Search)), 7);
    assert_eq!(metrics.gauge(IN_FLIGHT.at(Method::Read)), 8);
    metrics.observe(RUN_DURATION.at(Method::Search), 2048);
    metrics.observe(RUN_DURATION.at(Method::Read), 1);
    assert_eq!(
        metrics.histogram(RUN_DURATION.at(Method::Search)),
        observed(&[0, 1], 0, 2048)
    );
    assert_eq!(
        metrics.histogram(RUN_DURATION.at(Method::Read)),
        observed(&[1, 0], 0, 1)
    );
    assert_eq!(metrics.counter(APPENDS), 0);
    assert_eq!(metrics.gauge(BEHIND), 0);
}

/// Returns the lines of `metrics` rendered for `process`, the `# HELP` and
/// `# TYPE` lines of every metric included.
#[must_use]
pub fn rendered(metrics: &dyn MetricsRead, process: &str) -> String {
    let mut out = Vec::new();
    TABLE.render(&[(process, metrics)], &mut out);
    String::from_utf8(out).unwrap()
}

/// Returns the samples of `metrics` rendered for `process` whose name starts
/// with `name`.
#[must_use]
pub fn samples(metrics: &dyn MetricsRead, process: &str, name: &str) -> Vec<String> {
    rendered(metrics, process)
        .lines()
        .filter(|line| line.starts_with(name))
        .map(str::to_owned)
        .collect()
}

pub fn rendered_counters_carry_the_process_and_their_labels(
    metrics: &(impl MetricsWrite + MetricsRead),
) {
    metrics.add(APPENDS, 12);
    metrics.add(FAILED.at((Method::Read, Reason::Budget)), 2);
    metrics.add(STARTS.at(Process::Indexer), 3);
    assert_eq!(
        samples(metrics, "ingest-worker", "taipe_ingest_appends_total"),
        ["taipe_ingest_appends_total{process=\"ingest-worker\"} 12"]
    );
    assert_eq!(
        samples(metrics, "query-front", "taipe_query_requests_failed_total"),
        [
            "taipe_query_requests_failed_total{process=\"query-front\",method=\"search\",reason=\"busy\"} 0",
            "taipe_query_requests_failed_total{process=\"query-front\",method=\"search\",reason=\"budget\"} 0",
            "taipe_query_requests_failed_total{process=\"query-front\",method=\"search\",reason=\"denied\"} 0",
            "taipe_query_requests_failed_total{process=\"query-front\",method=\"read\",reason=\"busy\"} 0",
            "taipe_query_requests_failed_total{process=\"query-front\",method=\"read\",reason=\"budget\"} 2",
            "taipe_query_requests_failed_total{process=\"query-front\",method=\"read\",reason=\"denied\"} 0",
        ]
    );
    assert_eq!(
        samples(metrics, "starter", "taipe_starter_process_starts_total"),
        [
            "taipe_starter_process_starts_total{process=\"ingest-front\"} 0",
            "taipe_starter_process_starts_total{process=\"indexer\"} 3",
        ]
    );
}

pub fn a_rendered_microsecond_counter_is_in_seconds(metrics: &(impl MetricsWrite + MetricsRead)) {
    assert_eq!(
        samples(metrics, "starter", "taipe_starter_cpu_usage_seconds_total"),
        ["taipe_starter_cpu_usage_seconds_total{process=\"starter\"} 0.000000"]
    );
    metrics.add(CPU_USAGE, 42);
    assert_eq!(
        samples(metrics, "starter", "taipe_starter_cpu_usage_seconds_total"),
        ["taipe_starter_cpu_usage_seconds_total{process=\"starter\"} 0.000042"]
    );
    metrics.add(CPU_USAGE, 1_500_000);
    assert_eq!(
        samples(metrics, "starter", "taipe_starter_cpu_usage_seconds_total"),
        ["taipe_starter_cpu_usage_seconds_total{process=\"starter\"} 1.500042"]
    );
}

pub fn a_rendered_gauge_is_its_value(metrics: &(impl MetricsWrite + MetricsRead)) {
    metrics.set(BEHIND, 41);
    metrics.set(BEHIND, 40);
    metrics.set(IN_FLIGHT.at(Method::Read), 2);
    assert_eq!(
        samples(metrics, "indexer", "taipe_index_entries_behind"),
        ["taipe_index_entries_behind{process=\"indexer\"} 40"]
    );
    assert_eq!(
        samples(metrics, "query-front", "taipe_query_requests_in_flight"),
        [
            "taipe_query_requests_in_flight{process=\"query-front\",method=\"search\"} 0",
            "taipe_query_requests_in_flight{process=\"query-front\",method=\"read\"} 2",
        ]
    );
}

pub fn a_rendered_histogram_is_cumulative_in_seconds(metrics: &(impl MetricsWrite + MetricsRead)) {
    for value in [1, 3, 4, 2_500_000] {
        metrics.observe(COMMIT_DURATION, value);
    }
    metrics.observe(RUN_DURATION.at(Method::Read), 2048);
    assert_eq!(
        samples(
            metrics,
            "ingest-worker",
            "taipe_ingest_commit_duration_seconds"
        ),
        [
            "taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"0.000001\"} 1",
            "taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"0.000002\"} 1",
            "taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"0.000004\"} 3",
            "taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"+Inf\"} 4",
            "taipe_ingest_commit_duration_seconds_sum{process=\"ingest-worker\"} 2.500008",
            "taipe_ingest_commit_duration_seconds_count{process=\"ingest-worker\"} 4",
        ]
    );
    assert_eq!(
        samples(metrics, "query-worker", "taipe_query_run_duration_seconds"),
        [
            "taipe_query_run_duration_seconds_bucket{process=\"query-worker\",method=\"search\",le=\"0.001024\"} 0",
            "taipe_query_run_duration_seconds_bucket{process=\"query-worker\",method=\"search\",le=\"0.002048\"} 0",
            "taipe_query_run_duration_seconds_bucket{process=\"query-worker\",method=\"search\",le=\"+Inf\"} 0",
            "taipe_query_run_duration_seconds_sum{process=\"query-worker\",method=\"search\"} 0.000000",
            "taipe_query_run_duration_seconds_count{process=\"query-worker\",method=\"search\"} 0",
            "taipe_query_run_duration_seconds_bucket{process=\"query-worker\",method=\"read\",le=\"0.001024\"} 0",
            "taipe_query_run_duration_seconds_bucket{process=\"query-worker\",method=\"read\",le=\"0.002048\"} 1",
            "taipe_query_run_duration_seconds_bucket{process=\"query-worker\",method=\"read\",le=\"+Inf\"} 1",
            "taipe_query_run_duration_seconds_sum{process=\"query-worker\",method=\"read\"} 0.002048",
            "taipe_query_run_duration_seconds_count{process=\"query-worker\",method=\"read\"} 1",
        ]
    );
}

pub fn a_rendered_size_histogram_is_in_bytes(metrics: &(impl MetricsWrite + MetricsRead)) {
    for value in [16, 17, 100] {
        metrics.observe(CHECKPOINT_SIZE, value);
    }
    let expected = [
        "taipe_storage_checkpoint_bytes_bucket{process=\"indexer\",le=\"16\"} 1",
        "taipe_storage_checkpoint_bytes_bucket{process=\"indexer\",le=\"32\"} 2",
        "taipe_storage_checkpoint_bytes_bucket{process=\"indexer\",le=\"64\"} 2",
        "taipe_storage_checkpoint_bytes_bucket{process=\"indexer\",le=\"+Inf\"} 3",
        "taipe_storage_checkpoint_bytes_sum{process=\"indexer\"} 133",
        "taipe_storage_checkpoint_bytes_count{process=\"indexer\"} 3",
    ];
    assert_eq!(
        samples(metrics, "indexer", "taipe_storage_checkpoint_bytes"),
        expected
    );
}

pub fn every_series_of_an_owned_metric_is_rendered_at_zero(
    metrics: &(impl MetricsWrite + MetricsRead),
) {
    let expected = "\
# HELP taipe_ingest_appends_total Appends the ingest worker committed.
# TYPE taipe_ingest_appends_total counter
taipe_ingest_appends_total{process=\"ingest-worker\"} 0
# HELP taipe_query_requests_failed_total Requests the query front refused, by method and reason.
# TYPE taipe_query_requests_failed_total counter
# HELP taipe_index_entries_behind Entries not yet indexed.
# TYPE taipe_index_entries_behind gauge
# HELP taipe_query_requests_in_flight Requests the query front holds.
# TYPE taipe_query_requests_in_flight gauge
# HELP taipe_ingest_commit_duration_seconds From the commit's start to its end.
# TYPE taipe_ingest_commit_duration_seconds histogram
taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"0.000001\"} 0
taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"0.000002\"} 0
taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"0.000004\"} 0
taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"+Inf\"} 0
taipe_ingest_commit_duration_seconds_sum{process=\"ingest-worker\"} 0.000000
taipe_ingest_commit_duration_seconds_count{process=\"ingest-worker\"} 0
# HELP taipe_query_run_duration_seconds From a request's start on the worker to its answer.
# TYPE taipe_query_run_duration_seconds histogram
# HELP taipe_storage_checkpoint_bytes The bytes a checkpoint moved.
# TYPE taipe_storage_checkpoint_bytes histogram
taipe_storage_checkpoint_bytes_bucket{process=\"ingest-worker\",le=\"16\"} 0
taipe_storage_checkpoint_bytes_bucket{process=\"ingest-worker\",le=\"32\"} 0
taipe_storage_checkpoint_bytes_bucket{process=\"ingest-worker\",le=\"64\"} 0
taipe_storage_checkpoint_bytes_bucket{process=\"ingest-worker\",le=\"+Inf\"} 0
taipe_storage_checkpoint_bytes_sum{process=\"ingest-worker\"} 0
taipe_storage_checkpoint_bytes_count{process=\"ingest-worker\"} 0
# HELP taipe_index_doc_text_bytes Doc text bytes of an entry.
# TYPE taipe_index_doc_text_bytes histogram
# HELP taipe_starter_process_starts_total Times the starter started each process.
# TYPE taipe_starter_process_starts_total counter
# HELP taipe_storage_block_bytes The bytes of a block the indexer wrote.
# TYPE taipe_storage_block_bytes histogram
# HELP taipe_starter_cpu_usage_seconds_total CPU time used, in seconds.
# TYPE taipe_starter_cpu_usage_seconds_total counter
";
    assert_eq!(rendered(metrics, "ingest-worker"), expected);
}
