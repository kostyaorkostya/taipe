use std::fmt::Write as _;
use std::io::Write as _;

use crate::{Counter, CounterUnit, Gauge, Histogram, Kind, Metric, MetricsRead, Table, Unit};

impl Table {
    /// Appends to `out` the table in the Prometheus text format, version
    /// 0.0.4: for every metric, its `# HELP` and `# TYPE`, then, for each
    /// process in `pages` that owns it, every series of it, labelled first
    /// with `process`: the process's name, or the metric's own `process` value
    /// where it has that label.
    pub fn render(&self, pages: &[(&str, &dyn MetricsRead)], out: &mut Vec<u8>) {
        for metric in self.metrics() {
            let _ = writeln!(out, "# HELP {} {}", metric.name, metric.help);
            let _ = writeln!(out, "# TYPE {} {}", metric.name, metric.kind.name());
            for &(process, page) in pages {
                if metric.processes.contains(&process) {
                    for series in 0..metric.series() {
                        metric.render(&metric.labelled(process, series), series, page, out);
                    }
                }
            }
        }
    }
}

impl Metric {
    fn render(&self, labels: &str, series: usize, page: &dyn MetricsRead, out: &mut Vec<u8>) {
        let name = self.name;
        let first = self.first() + series * self.kind.width();
        match self.kind {
            Kind::Counter(CounterUnit::Count) => {
                let value = page.counter(Counter::slot(first, name));
                let _ = writeln!(out, "{name}{{{labels}}} {value}");
            }
            Kind::Counter(CounterUnit::Micros) => {
                let value = Unit::Micros.format(page.counter(Counter::slot(first, name)));
                let _ = writeln!(out, "{name}{{{labels}}} {value}");
            }
            Kind::Gauge => {
                let value = page.gauge(Gauge::slot(first, name));
                let _ = writeln!(out, "{name}{{{labels}}} {value}");
            }
            Kind::Histogram(buckets) => {
                let observed = page.histogram(Histogram::slot(first, name, buckets));
                let unit = buckets.unit();
                let mut count = 0u64;
                for (i, n) in observed.buckets.iter().enumerate() {
                    count = count.saturating_add(*n);
                    let le = unit.format(buckets.bound(i));
                    let _ = writeln!(out, "{name}_bucket{{{labels},le=\"{le}\"}} {count}");
                }
                count = count.saturating_add(observed.above);
                let sum = unit.format(observed.sum);
                let _ = writeln!(out, "{name}_bucket{{{labels},le=\"+Inf\"}} {count}");
                let _ = writeln!(out, "{name}_sum{{{labels}}} {sum}");
                let _ = writeln!(out, "{name}_count{{{labels}}} {count}");
            }
        }
    }

    /// Returns the labels of `series`, led by `process`, or by the metric's
    /// own `process` label if it has one.
    fn labelled(&self, process: &str, series: usize) -> String {
        let mut values = Vec::with_capacity(self.labels.len());
        let mut rest = series;
        for &(name, names) in self.labels.iter().rev() {
            values.push((name, names[rest % names.len()]));
            rest /= names.len();
        }
        values.reverse();
        let process = values
            .iter()
            .find(|(name, _)| *name == "process")
            .map_or(process, |&(_, value)| value);
        let mut labels = format!("process=\"{process}\"");
        for (name, value) in values {
            if name != "process" {
                let _ = write!(labels, ",{name}=\"{value}\"");
            }
        }
        labels
    }
}

impl Unit {
    /// Returns `value` in the base unit: seconds or bytes.
    pub(crate) fn format(self, value: u64) -> String {
        match self {
            Self::Micros => format!("{}.{:06}", value / 1_000_000, value % 1_000_000),
            Self::Bytes => value.to_string(),
        }
    }
}

pub(crate) fn escape_label_value(value: &str, text: &mut String) {
    for c in value.chars() {
        match c {
            '\\' => text.push_str("\\\\"),
            '"' => text.push_str("\\\""),
            '\n' => text.push_str("\\n"),
            c => text.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::conformance::{CHECKPOINT_SIZE, TABLE, samples};
    use crate::{Counter, Gauge, Histogram, MemoryMetrics, MetricsRead, MetricsWrite, Observed};

    fn render(pages: &[(&str, &dyn MetricsRead)]) -> Vec<String> {
        let mut out = Vec::new();
        TABLE.render(pages, &mut out);
        String::from_utf8(out)
            .unwrap()
            .lines()
            .filter(|line| line.starts_with("taipe_storage_checkpoint_bytes"))
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn each_page_is_rendered_with_its_process_in_the_order_given() {
        let worker = MemoryMetrics::new();
        worker.observe(CHECKPOINT_SIZE, 16);
        let indexer = MemoryMetrics::new();
        indexer.observe(CHECKPOINT_SIZE, 64);
        let rendered = render(&[("indexer", &indexer), ("ingest-worker", &worker)]);
        assert_eq!(
            rendered,
            [
                "taipe_storage_checkpoint_bytes_bucket{process=\"indexer\",le=\"16\"} 0",
                "taipe_storage_checkpoint_bytes_bucket{process=\"indexer\",le=\"32\"} 0",
                "taipe_storage_checkpoint_bytes_bucket{process=\"indexer\",le=\"64\"} 1",
                "taipe_storage_checkpoint_bytes_bucket{process=\"indexer\",le=\"+Inf\"} 1",
                "taipe_storage_checkpoint_bytes_sum{process=\"indexer\"} 64",
                "taipe_storage_checkpoint_bytes_count{process=\"indexer\"} 1",
                "taipe_storage_checkpoint_bytes_bucket{process=\"ingest-worker\",le=\"16\"} 1",
                "taipe_storage_checkpoint_bytes_bucket{process=\"ingest-worker\",le=\"32\"} 1",
                "taipe_storage_checkpoint_bytes_bucket{process=\"ingest-worker\",le=\"64\"} 1",
                "taipe_storage_checkpoint_bytes_bucket{process=\"ingest-worker\",le=\"+Inf\"} 1",
                "taipe_storage_checkpoint_bytes_sum{process=\"ingest-worker\"} 16",
                "taipe_storage_checkpoint_bytes_count{process=\"ingest-worker\"} 1",
            ]
        );
    }

    #[test]
    fn a_process_that_owns_no_metric_renders_only_help_and_type_lines() {
        let mut out = Vec::new();
        TABLE.render(&[("admin", &MemoryMetrics::new())], &mut out);
        let out = String::from_utf8(out).unwrap();
        assert_eq!(out.lines().count(), 2 * TABLE.metrics().len());
        assert!(out.lines().all(|line| line.starts_with("# ")));
    }

    struct Full;

    impl MetricsRead for Full {
        fn counter(&self, _: Counter) -> u64 {
            u64::MAX
        }

        fn gauge(&self, _: Gauge) -> u64 {
            u64::MAX
        }

        fn histogram(&self, histogram: Histogram) -> Observed {
            Observed {
                buckets: vec![u64::MAX; histogram.buckets().bounds()],
                above: u64::MAX,
                sum: u64::MAX,
            }
        }
    }

    #[test]
    fn a_metric_is_taken_only_from_the_pages_of_its_owners() {
        let worker = MemoryMetrics::new();
        let mut out = Vec::new();
        TABLE.render(
            &[
                ("indexer", &Full),
                ("ingest-worker", &worker),
                ("query-front", &Full),
            ],
            &mut out,
        );
        let out = String::from_utf8(out).unwrap();
        let series = |name: &str| -> Vec<&str> {
            out.lines()
                .filter(|line| line.starts_with(&format!("{name}{{")))
                .collect()
        };
        assert_eq!(
            series("taipe_ingest_appends_total"),
            ["taipe_ingest_appends_total{process=\"ingest-worker\"} 0"]
        );
        assert_eq!(series("taipe_starter_process_starts_total"), [""; 0]);
        assert_eq!(series("taipe_query_run_duration_seconds_sum"), [""; 0]);
    }

    #[test]
    fn counts_past_u64_saturate() {
        assert_eq!(
            samples(&Full, "ingest-worker", "taipe_ingest"),
            [
                "taipe_ingest_appends_total{process=\"ingest-worker\"} 18446744073709551615",
                "taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"0.000001\"} 18446744073709551615",
                "taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"0.000002\"} 18446744073709551615",
                "taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"0.000004\"} 18446744073709551615",
                "taipe_ingest_commit_duration_seconds_bucket{process=\"ingest-worker\",le=\"+Inf\"} 18446744073709551615",
                "taipe_ingest_commit_duration_seconds_sum{process=\"ingest-worker\"} 18446744073709.551615",
                "taipe_ingest_commit_duration_seconds_count{process=\"ingest-worker\"} 18446744073709551615",
            ]
        );
        assert_eq!(
            samples(&Full, "indexer", "taipe_index_entries_behind"),
            ["taipe_index_entries_behind{process=\"indexer\"} 18446744073709551615"]
        );
        assert_eq!(
            samples(&Full, "starter", "taipe_starter_cpu_usage_seconds_total"),
            ["taipe_starter_cpu_usage_seconds_total{process=\"starter\"} 18446744073709.551615"]
        );
    }
}
