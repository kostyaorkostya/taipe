use std::fmt::{self, Write as _};

use crate::build::BuildEmitter;
use crate::topic::{TopicInfoEmitter, TopicTableEmitter};
use crate::{
    Buckets, BuildInfo, Counter, CounterUnit, Gauge, Histogram, Kind, Metric, MetricsRead,
    Observed, Table, TopicManifest, TopicMetricsRead, TopicTable, Unit,
};

/// Borrowed view of per-topic metrics pages served alongside the aggregate
/// table.
pub struct TopicPages<'a> {
    pub table: &'a TopicTable,
    pub manifest: &'a TopicManifest,
    pub pages: &'a [(&'a str, &'a dyn TopicMetricsRead)],
}

/// Borrowed view of every page and metadata rendered for one scrape.
pub struct MetricsPages<'a> {
    pub build: &'a BuildInfo<'a>,
    pub table: &'a Table,
    pub pages: &'a [(&'a str, &'a dyn MetricsRead)],
    pub topics: Option<TopicPages<'a>>,
}

pub(crate) struct BufferFull;

pub(crate) struct SliceWriter<'a> {
    buf: &'a mut [u8],
    pos: usize,
}

impl<'a> SliceWriter<'a> {
    pub(crate) fn new(buf: &'a mut [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(crate) fn pos(&self) -> usize {
        self.pos
    }

    pub(crate) fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    pub(crate) fn push_bytes(&mut self, bytes: &[u8]) -> Result<(), BufferFull> {
        if bytes.len() > self.remaining() {
            return Err(BufferFull);
        }
        self.buf[self.pos..self.pos + bytes.len()].copy_from_slice(bytes);
        self.pos += bytes.len();
        Ok(())
    }

    pub(crate) fn push_str(&mut self, text: &str) -> Result<(), BufferFull> {
        self.push_bytes(text.as_bytes())
    }

    pub(crate) fn write_str_partial(&mut self, src: &str, offset: &mut usize) -> bool {
        let rest = &src.as_bytes()[*offset..];
        let take = rest.len().min(self.remaining());
        self.buf[self.pos..self.pos + take].copy_from_slice(&rest[..take]);
        self.pos += take;
        *offset += take;
        *offset == src.len()
    }

    pub(crate) fn write_escaped_partial(&mut self, src: &str, offset: &mut usize) -> bool {
        for c in src[*offset..].chars() {
            let ok = match c {
                '\\' => self.push_bytes(b"\\\\").is_ok(),
                '"' => self.push_bytes(b"\\\"").is_ok(),
                '\n' => self.push_bytes(b"\\n").is_ok(),
                c => {
                    let mut encoded = [0u8; 4];
                    let encoded = c.encode_utf8(&mut encoded);
                    self.push_bytes(encoded.as_bytes()).is_ok()
                }
            };
            if !ok {
                return false;
            }
            *offset += c.len_utf8();
        }
        true
    }

    pub(crate) fn write_hex(&mut self, bytes: &[u8]) -> Result<(), BufferFull> {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        if bytes.len() * 2 > self.remaining() {
            return Err(BufferFull);
        }
        for &byte in bytes {
            self.buf[self.pos] = HEX[usize::from(byte >> 4)];
            self.buf[self.pos + 1] = HEX[usize::from(byte & 0x0f)];
            self.pos += 2;
        }
        Ok(())
    }

    pub(crate) fn atomic(
        &mut self,
        write: impl FnOnce(&mut Self) -> Result<(), BufferFull>,
    ) -> Result<(), BufferFull> {
        let mark = self.pos;
        if let Ok(()) = write(self) {
            Ok(())
        } else {
            self.pos = mark;
            Err(BufferFull)
        }
    }
}

impl SliceWriter<'_> {
    pub(crate) fn drain_into(
        out: &mut Vec<u8>,
        mut fill: impl FnMut(&mut SliceWriter<'_>) -> bool,
    ) {
        let mut buf = [0u8; 4096];
        loop {
            let mut writer = SliceWriter::new(&mut buf);
            let done = fill(&mut writer);
            let written = writer.pos();
            out.extend_from_slice(&buf[..written]);
            if done {
                break;
            }
        }
    }
}

impl fmt::Write for SliceWriter<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.push_str(text).map_err(|BufferFull| fmt::Error)
    }
}

pub(crate) fn label_value<'a>(
    labels: &'a [(&'a str, &'a [&'a str])],
    series: usize,
    index: usize,
) -> &'a str {
    let stride: usize = labels[index + 1..]
        .iter()
        .map(|(_, values)| values.len())
        .product();
    let values = labels[index].1;
    values[(series / stride) % values.len()]
}

#[derive(Default)]
pub(crate) struct HelpTypeEmitter {
    step: u8,
    offset: usize,
}

impl HelpTypeEmitter {
    pub(crate) fn fill(
        &mut self,
        name: &str,
        help: &str,
        kind: &str,
        out: &mut SliceWriter<'_>,
    ) -> bool {
        let parts = [
            "# HELP ",
            name,
            " ",
            help,
            "\n# TYPE ",
            name,
            " ",
            kind,
            "\n",
        ];
        while usize::from(self.step) < parts.len() {
            if !out.write_str_partial(parts[usize::from(self.step)], &mut self.offset) {
                return false;
            }
            self.step += 1;
            self.offset = 0;
        }
        true
    }
}

pub(crate) struct ActiveHistogram {
    observed: Observed,
    next_line: usize,
    cum_count: u64,
}

impl ActiveHistogram {
    pub(crate) fn new(observed: Observed) -> Self {
        Self {
            observed,
            next_line: 0,
            cum_count: 0,
        }
    }

    pub(crate) fn fill(
        &mut self,
        name: &str,
        buckets: Buckets,
        write_labels: impl Fn(&mut SliceWriter<'_>) -> Result<(), BufferFull>,
        out: &mut SliceWriter<'_>,
    ) -> bool {
        let bounds = self.observed.buckets.len();
        let unit = buckets.unit();
        while self.next_line < bounds {
            let next_count = self
                .cum_count
                .saturating_add(self.observed.buckets[self.next_line]);
            let le = buckets.bound(self.next_line);
            let written = out.atomic(|out| {
                out.push_str(name)?;
                out.push_str("_bucket{")?;
                write_labels(out)?;
                out.push_str(",le=\"")?;
                unit.write_to(le, out)?;
                writeln!(out, "\"}} {next_count}").map_err(|_| BufferFull)
            });
            if written.is_err() {
                return false;
            }
            self.cum_count = next_count;
            self.next_line += 1;
        }
        if self.next_line == bounds {
            let next_count = self.cum_count.saturating_add(self.observed.above);
            let written = out.atomic(|out| {
                out.push_str(name)?;
                out.push_str("_bucket{")?;
                write_labels(out)?;
                writeln!(out, ",le=\"+Inf\"}} {next_count}").map_err(|_| BufferFull)
            });
            if written.is_err() {
                return false;
            }
            self.cum_count = next_count;
            self.next_line += 1;
        }
        if self.next_line == bounds + 1 {
            let sum = self.observed.sum;
            let written = out.atomic(|out| {
                out.push_str(name)?;
                out.push_str("_sum{")?;
                write_labels(out)?;
                out.push_str("} ")?;
                unit.write_to(sum, out)?;
                out.push_bytes(b"\n")
            });
            if written.is_err() {
                return false;
            }
            self.next_line += 1;
        }
        if self.next_line == bounds + 2 {
            let count = self.cum_count;
            let written = out.atomic(|out| {
                out.push_str(name)?;
                out.push_str("_count{")?;
                write_labels(out)?;
                writeln!(out, "}} {count}").map_err(|_| BufferFull)
            });
            if written.is_err() {
                return false;
            }
            self.next_line += 1;
        }
        true
    }
}

pub(crate) struct TableEmitter {
    metric_idx: usize,
    stage: TableStage,
}

impl Default for TableEmitter {
    fn default() -> Self {
        Self {
            metric_idx: 0,
            stage: TableStage::Header(HelpTypeEmitter::default()),
        }
    }
}

enum TableStage {
    Header(HelpTypeEmitter),
    Series {
        page_idx: usize,
        series_idx: usize,
        histogram: Option<ActiveHistogram>,
    },
}

impl TableEmitter {
    pub(crate) fn fill(
        &mut self,
        table: &Table,
        pages: &[(&str, &dyn MetricsRead)],
        out: &mut SliceWriter<'_>,
    ) -> bool {
        while self.metric_idx < table.metrics().len() {
            let metric = &table.metrics()[self.metric_idx];
            match &mut self.stage {
                TableStage::Header(header) => {
                    if !header.fill(metric.name, metric.help, metric.kind.name(), out) {
                        return false;
                    }
                    self.stage = TableStage::Series {
                        page_idx: 0,
                        series_idx: 0,
                        histogram: None,
                    };
                }
                TableStage::Series {
                    page_idx,
                    series_idx,
                    histogram,
                } => {
                    while *page_idx < pages.len() {
                        let (process, page) = pages[*page_idx];
                        if !metric.processes.contains(&process) {
                            *page_idx += 1;
                            *series_idx = 0;
                            continue;
                        }
                        while *series_idx < metric.series() {
                            let first = metric.first() + *series_idx * metric.kind.width();
                            match metric.kind {
                                Kind::Counter(CounterUnit::Count) => {
                                    let written = out.atomic(|out| {
                                        let value = page.counter(Counter::slot(first, metric.name));
                                        out.push_str(metric.name)?;
                                        out.push_bytes(b"{")?;
                                        metric.write_labels(process, *series_idx, out)?;
                                        writeln!(out, "}} {value}").map_err(|_| BufferFull)
                                    });
                                    if written.is_err() {
                                        return false;
                                    }
                                    *series_idx += 1;
                                }
                                Kind::Counter(CounterUnit::Micros) => {
                                    let written = out.atomic(|out| {
                                        let value = page.counter(Counter::slot(first, metric.name));
                                        out.push_str(metric.name)?;
                                        out.push_bytes(b"{")?;
                                        metric.write_labels(process, *series_idx, out)?;
                                        out.push_str("} ")?;
                                        Unit::Micros.write_to(value, out)?;
                                        out.push_bytes(b"\n")
                                    });
                                    if written.is_err() {
                                        return false;
                                    }
                                    *series_idx += 1;
                                }
                                Kind::Gauge => {
                                    let written = out.atomic(|out| {
                                        let value = page.gauge(Gauge::slot(first, metric.name));
                                        out.push_str(metric.name)?;
                                        out.push_bytes(b"{")?;
                                        metric.write_labels(process, *series_idx, out)?;
                                        writeln!(out, "}} {value}").map_err(|_| BufferFull)
                                    });
                                    if written.is_err() {
                                        return false;
                                    }
                                    *series_idx += 1;
                                }
                                Kind::Histogram(buckets) => {
                                    let active = histogram.get_or_insert_with(|| {
                                        ActiveHistogram::new(page.histogram(Histogram::slot(
                                            first,
                                            metric.name,
                                            buckets,
                                        )))
                                    });
                                    if !active.fill(
                                        metric.name,
                                        buckets,
                                        |out| metric.write_labels(process, *series_idx, out),
                                        out,
                                    ) {
                                        return false;
                                    }
                                    *histogram = None;
                                    *series_idx += 1;
                                }
                            }
                        }
                        *page_idx += 1;
                        *series_idx = 0;
                    }
                    self.metric_idx += 1;
                    self.stage = TableStage::Header(HelpTypeEmitter::default());
                }
            }
        }
        true
    }
}

pub(crate) enum PrometheusEncoder {
    Build(BuildEmitter),
    Table(TableEmitter),
    TopicInfo(TopicInfoEmitter),
    TopicTable(TopicTableEmitter),
    Done,
}

impl Default for PrometheusEncoder {
    fn default() -> Self {
        Self::Build(BuildEmitter::default())
    }
}

impl PrometheusEncoder {
    pub(crate) fn is_done(&self) -> bool {
        matches!(self, Self::Done)
    }

    pub(crate) fn fill(&mut self, pages: &MetricsPages<'_>, out: &mut SliceWriter<'_>) -> bool {
        loop {
            match self {
                Self::Build(emitter) => {
                    if !emitter.fill(pages.build, out) {
                        return false;
                    }
                    *self = Self::Table(TableEmitter::default());
                }
                Self::Table(emitter) => {
                    if !emitter.fill(pages.table, pages.pages, out) {
                        return false;
                    }
                    *self = if pages.topics.is_some() {
                        Self::TopicInfo(TopicInfoEmitter::default())
                    } else {
                        Self::Done
                    };
                }
                Self::TopicInfo(emitter) => {
                    let Some(topics) = &pages.topics else {
                        *self = Self::Done;
                        return true;
                    };
                    if !emitter.fill(topics.manifest, out) {
                        return false;
                    }
                    *self = Self::TopicTable(TopicTableEmitter::default());
                }
                Self::TopicTable(emitter) => {
                    let Some(topics) = &pages.topics else {
                        *self = Self::Done;
                        return true;
                    };
                    if !emitter.fill(topics.table, topics.manifest, topics.pages, out) {
                        return false;
                    }
                    *self = Self::Done;
                }
                Self::Done => return true,
            }
        }
    }
}

impl Table {
    /// Appends to `out` the table in the Prometheus text format, version
    /// 0.0.4: for every metric, its `# HELP` and `# TYPE`, then, for each
    /// process in `pages` that owns it, every series of it, labelled first
    /// with `process`: the process's name, or the metric's own `process` value
    /// where it has that label.
    pub fn render(&self, pages: &[(&str, &dyn MetricsRead)], out: &mut Vec<u8>) {
        let mut emitter = TableEmitter::default();
        SliceWriter::drain_into(out, |writer| emitter.fill(self, pages, writer));
    }
}

impl Metric {
    fn write_labels(
        &self,
        process: &str,
        series: usize,
        out: &mut SliceWriter<'_>,
    ) -> Result<(), BufferFull> {
        let process = self
            .labels
            .iter()
            .enumerate()
            .find(|(_, (name, _))| *name == "process")
            .map_or(process, |(i, _)| label_value(self.labels, series, i));
        out.push_str("process=\"")?;
        out.push_str(process)?;
        out.push_bytes(b"\"")?;
        for (i, &(name, _)) in self.labels.iter().enumerate() {
            if name != "process" {
                out.push_bytes(b",")?;
                out.push_str(name)?;
                out.push_bytes(b"=\"")?;
                out.push_str(label_value(self.labels, series, i))?;
                out.push_bytes(b"\"")?;
            }
        }
        Ok(())
    }
}

impl Unit {
    /// Writes `value` in the base unit (seconds or bytes) into `out`.
    pub(crate) fn write_to(self, value: u64, out: &mut SliceWriter<'_>) -> Result<(), BufferFull> {
        match self {
            Self::Micros => write!(out, "{}.{:06}", value / 1_000_000, value % 1_000_000)
                .map_err(|_| BufferFull),
            Self::Bytes => write!(out, "{value}").map_err(|_| BufferFull),
        }
    }

    #[cfg(test)]
    pub(crate) fn format(self, value: u64) -> String {
        let mut buf = [0u8; 32];
        let mut writer = SliceWriter::new(&mut buf);
        let _ = self.write_to(value, &mut writer);
        let n = writer.pos();
        String::from_utf8(buf[..n].to_vec()).unwrap()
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

    #[test]
    fn streaming_encoder_matches_full_render_across_tiny_buffers() {
        use crate::topic::{
            INGEST_TOPIC_COMMIT_DURATION, QUERY_TOPIC_HITS, QUERY_TOPIC_RUN_DURATION,
            QueryTopicMethod, STORAGE_TOPIC_LOG_BYTES, TOPIC_TABLE, TopicEntry, TopicManifest,
            TopicSlot,
        };
        use crate::{BuildInfo, MemoryTopicMetrics, MetricsPages, TopicMetricsWrite, TopicPages};

        let label = format!("a\"b\\c\n{}", "\"".repeat(4096));
        let build = BuildInfo {
            sha256: [0x5a; 32],
            version: "v1.0\\test\"x\ny",
            label: &label,
        };
        let populated = TopicManifest::new(vec![
            TopicEntry {
                id: [0x01; 16],
                name: "a\"b\\c\n日本語".to_owned(),
            },
            TopicEntry {
                id: [0x02; 16],
                name: "\"".repeat(TopicManifest::MAX_NAME_BYTES),
            },
        ])
        .unwrap();
        let pages: [(&str, &dyn MetricsRead); 4] = [
            ("starter", &Full),
            ("ingest-worker", &Full),
            ("indexer", &Full),
            ("query-worker", &Full),
        ];

        for manifest in [&populated, &TopicManifest::empty()] {
            let starter_topics = MemoryTopicMetrics::new(manifest);
            starter_topics.set(TopicSlot::Other, STORAGE_TOPIC_LOG_BYTES, 4096);
            let worker_topics = MemoryTopicMetrics::new(manifest);
            worker_topics.observe([0x01; 16], INGEST_TOPIC_COMMIT_DURATION, 128);
            worker_topics.observe([0x99; 16], INGEST_TOPIC_COMMIT_DURATION, 2048);
            let query_topics = MemoryTopicMetrics::new(manifest);
            query_topics.observe(
                [0x01; 16],
                QUERY_TOPIC_RUN_DURATION.at(QueryTopicMethod::Search),
                64,
            );
            query_topics.observe(
                [0x99; 16],
                QUERY_TOPIC_RUN_DURATION.at(QueryTopicMethod::Show),
                512,
            );
            query_topics.add([0x01; 16], QUERY_TOPIC_HITS, 7);

            let topic_pages: [(&str, &dyn crate::TopicMetricsRead); 3] = [
                ("starter", &starter_topics),
                ("ingest-worker", &worker_topics),
                ("query-worker", &query_topics),
            ];

            let mut expected = Vec::new();
            build.render(&mut expected);
            crate::table::TABLE.render(&pages, &mut expected);
            manifest.render_info(&mut expected);
            TOPIC_TABLE.render(manifest, &topic_pages, &mut expected);

            let view = MetricsPages {
                build: &build,
                table: &crate::table::TABLE,
                pages: &pages,
                topics: Some(TopicPages {
                    table: &TOPIC_TABLE,
                    manifest,
                    pages: &topic_pages,
                }),
            };

            for cap in [256usize, 512, 4096, 16_376] {
                let mut encoder = super::PrometheusEncoder::default();
                let mut streamed = Vec::new();
                let mut buf = vec![0u8; cap];
                loop {
                    let mut writer = super::SliceWriter::new(&mut buf);
                    let done = encoder.fill(&view, &mut writer);
                    let n = writer.pos();
                    assert!(n > 0 || done, "stalled at cap={cap}");
                    streamed.extend_from_slice(&buf[..n]);
                    if done {
                        break;
                    }
                }
                assert_eq!(
                    streamed,
                    expected,
                    "mismatch at cap={cap}, topics={}",
                    manifest.len()
                );
            }
        }
    }

    #[test]
    fn prometheus_encoder_handles_no_topics_and_post_done_calls() {
        use crate::topic::{TopicInfoEmitter, TopicTableEmitter};
        use crate::{BuildInfo, MetricsPages};

        let build = BuildInfo {
            sha256: [0x22; 32],
            version: "v1",
            label: "lab",
        };
        let pages: [(&str, &dyn MetricsRead); 1] = [("starter", &Full)];
        let view = MetricsPages {
            build: &build,
            table: &crate::table::TABLE,
            pages: &pages,
            topics: None,
        };

        let mut expected = Vec::new();
        build.render(&mut expected);
        crate::table::TABLE.render(&pages, &mut expected);

        let mut encoder = super::PrometheusEncoder::default();
        let mut streamed = Vec::new();
        let mut buf = [0u8; 256];
        loop {
            let mut writer = super::SliceWriter::new(&mut buf);
            let done = encoder.fill(&view, &mut writer);
            let n = writer.pos();
            assert!(n > 0 || done);
            streamed.extend_from_slice(&buf[..n]);
            if done {
                break;
            }
        }
        assert_eq!(streamed, expected);
        assert!(encoder.is_done());

        let mut after_done = super::SliceWriter::new(&mut buf);
        assert!(encoder.fill(&view, &mut after_done));
        assert_eq!(after_done.pos(), 0);

        for mut encoder in [
            super::PrometheusEncoder::TopicInfo(TopicInfoEmitter::default()),
            super::PrometheusEncoder::TopicTable(TopicTableEmitter::default()),
        ] {
            let mut writer = super::SliceWriter::new(&mut buf);
            assert!(encoder.fill(&view, &mut writer));
            assert_eq!(writer.pos(), 0);
            assert!(encoder.is_done());
        }
    }
}
