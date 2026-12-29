//! Startup-frozen per-topic metrics: the sealed topic manifest, the static
//! topic table, per-owner topic metrics pages and Prometheus rendering.

use std::collections::HashMap;
use std::fmt::{self, Write as _};
use std::io;
use std::marker::PhantomData;
use std::os::fd::{AsFd, OwnedFd};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use taipe_sys::{ReadOnlyTable, SharedTable};

use crate::render::{ActiveHistogram, BufferFull, HelpTypeEmitter, SliceWriter, label_value};
use crate::{Buckets, CounterUnit, Kind, Label, Labels, Observed, Unit};

/// Declares a [`TopicTable`] in a static, and one identifier constant per
/// per-topic metric.
///
/// Each row is `NAME: kind<Labels>(spec) "name" "owner" "help";`, where
/// `kind` is `counter`, `gauge` or `histogram`, `<Labels>` is optional extra
/// static labels besides `process` and `topic`, a counter may take `(unit)`,
/// and only a histogram takes `(buckets)`. Slot offsets are laid out
/// independently per `owner`. The macro declares private items `TopicRow` and
/// `TOPIC_ROWS`, so a module holds at most one topic table.
#[macro_export]
macro_rules! topic_table {
    (
        $vis:vis static $table:ident;
        $(
            $row_vis:vis $id:ident: $kind:ident $(<$labels:ty>)? $(($spec:expr))?
                $name:literal $owner:literal $help:literal;
        )*
    ) => {
        #[allow(dead_code, non_camel_case_types, clippy::upper_case_acronyms)]
        enum TopicRow {
            $($id,)*
        }

        const TOPIC_ROWS: [$crate::TopicMetric; 0 $(+ $crate::topic_table!(@one $id))*] =
            $crate::TopicTable::lay_out([$(
                $crate::TopicMetric::new(
                    $name,
                    $help,
                    $crate::topic_table!(@kind $kind $(($spec))?),
                    $owner,
                    <$crate::topic_table!(@labels $($labels)?) as $crate::Labels>::LABELS,
                ),
            )*]);

        $vis static $table: $crate::TopicTable = $crate::TopicTable::new(&TOPIC_ROWS);

        $(
            $row_vis const $id: $crate::topic_table!(@type $kind $($labels)?) =
                <$crate::topic_table!(@type $kind $($labels)?)>::row(&TOPIC_ROWS[TopicRow::$id as usize]);
        )*
    };
    (@one $id:ident) => { 1 };
    (@kind counter) => { $crate::Kind::Counter($crate::CounterUnit::Count) };
    (@kind counter ($unit:expr)) => { $crate::Kind::Counter($unit) };
    (@kind gauge) => { $crate::Kind::Gauge };
    (@kind histogram ($buckets:expr)) => { $crate::Kind::Histogram($buckets) };
    (@labels) => { () };
    (@labels $labels:ty) => { $labels };
    (@type counter $($labels:ty)?) => { $crate::TopicCounter<$crate::topic_table!(@labels $($labels)?)> };
    (@type gauge $($labels:ty)?) => { $crate::TopicGauge<$crate::topic_table!(@labels $($labels)?)> };
    (@type histogram $($labels:ty)?) => { $crate::TopicHistogram<$crate::topic_table!(@labels $($labels)?)> };
}

topic_table! {
    pub static TOPIC_TABLE;
    pub STORAGE_TOPIC_LOG_BYTES: gauge "taipe_storage_topic_log_bytes" "starter"
        "Allocated bytes on disk (`st_blocks * 512`) of regular files under the topic's log directory (`logs/<topic>/`), or summed across untracked topics for `other`, as of the starter's last sample.";
    pub STORAGE_TOPIC_INDEX_BYTES: gauge "taipe_storage_topic_index_bytes" "starter"
        "Allocated bytes on disk (`st_blocks * 512`) of regular files under the topic's index directory (`indexes/<topic>/`), or summed across untracked topics for `other`, as of the starter's last sample.";
    pub INGEST_TOPIC_APPENDS: counter "taipe_ingest_topic_appends_total" "ingest-worker"
        "Appends the ingest worker committed for the topic, empty ones included; not a duplicate or a conflict.";
    pub INGEST_TOPIC_ENTRIES: counter "taipe_ingest_topic_entries_total" "ingest-worker"
        "Entries the ingest worker's appends committed for the topic.";
    pub INGEST_TOPIC_LINE_BYTES: counter "taipe_ingest_topic_line_bytes_total" "ingest-worker"
        "Line bytes of the entries the ingest worker's appends committed for the topic.";
    pub INGEST_TOPIC_STORED_BYTES: counter "taipe_ingest_topic_stored_bytes_total" "ingest-worker"
        "Stored bytes of the entries the ingest worker's appends committed for the topic.";
    pub INGEST_TOPIC_COMMIT_DURATION: histogram(Buckets::micros(4, 24))
        "taipe_ingest_topic_commit_duration_seconds" "ingest-worker"
        "From the ingest worker handing an append to the topic's log to the log's return, for each append the log committed: checks, redaction, compression and the transaction.";
    pub INDEX_TOPIC_ENTRIES: counter "taipe_index_topic_entries_total" "indexer"
        "Entries the indexer indexed for the topic.";
    pub INDEX_TOPIC_ENTRIES_BEHIND: gauge "taipe_index_topic_entries_behind" "indexer"
        "Entries of the topic's log past its index's position, or summed across untracked topics for `other`, as of the indexer's last reading of each log's end, counted as for `taipe_index_topics_behind`; tracked topics that catch up or whose logs are removed drop to 0.";
    pub INDEX_TOPIC_BATCH_DURATION: histogram(Buckets::micros(6, 26))
        "taipe_index_topic_batch_duration_seconds" "indexer"
        "From the indexer reading a batch of the topic's entries from its log to the index holding them, for each batch that indexed an entry.";
    pub QUERY_TOPIC_RUN_DURATION: histogram<QueryTopicMethod>(Buckets::micros(4, 24))
        "taipe_query_topic_run_duration_seconds" "query-worker"
        "From the query worker taking a search or show for the topic from the query front to its answer, by method, for each that passed the worker's checks, those it refused as invalid, not indexed, stale or ambiguous included; denials left out.";
    pub QUERY_TOPIC_HITS: counter "taipe_query_topic_hits_total" "query-worker"
        "Hits on the pages the query worker's searches returned for the topic.";
}

/// A topic-scoped query method, as per-topic query metrics label it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum QueryTopicMethod {
    Search,
    Show,
}

impl Label for QueryTopicMethod {
    const NAME: &'static str = "method";
    const VALUES: &'static [&'static str] = &["search", "show"];

    fn index(self) -> usize {
        self as usize
    }
}

/// One live topic frozen in the startup topic manifest.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct TopicEntry {
    pub id: [u8; 16],
    pub name: String,
}

/// Why a [`TopicManifest`] could not be constructed or decoded.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ManifestError {
    TooManyTopics { count: usize },
    InvalidNameLength { len: usize },
    DuplicateId,
    InvalidLength { len: usize },
    Truncated,
    OutOfOrderOrDuplicate,
    InvalidUtf8,
    TrailingBytes,
}

impl fmt::Display for ManifestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::TooManyTopics { count } => write!(
                f,
                "topic manifest lists {count} topics, above the maximum of {}",
                TopicManifest::MAX_TOPICS
            ),
            Self::InvalidNameLength { len } => write!(
                f,
                "topic name length {len} is outside 1..={}",
                TopicManifest::MAX_NAME_BYTES
            ),
            Self::DuplicateId => f.write_str("topic manifest holds duplicate topic ids"),
            Self::InvalidLength { len } => write!(
                f,
                "topic manifest length {len} is outside 4..={}",
                TopicManifest::MAX_BYTES
            ),
            Self::Truncated => f.write_str("topic manifest is truncated"),
            Self::OutOfOrderOrDuplicate => {
                f.write_str("topic manifest ids are not strictly ascending")
            }
            Self::InvalidUtf8 => f.write_str("topic manifest name is not valid UTF-8"),
            Self::TrailingBytes => f.write_str("topic manifest holds trailing bytes"),
        }
    }
}

impl std::error::Error for ManifestError {}

/// Startup-frozen list of live topics tracked individually for per-topic
/// metrics, strictly sorted by ascending 16-byte topic id.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct TopicManifest {
    entries: Vec<TopicEntry>,
}

impl TopicManifest {
    pub const MAX_TOPICS: usize = 128;
    pub const MAX_NAME_BYTES: usize = 128;
    pub const MAX_BYTES: usize = 4 + Self::MAX_TOPICS * (16 + 2 + Self::MAX_NAME_BYTES);

    #[must_use]
    pub fn empty() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Validates `entries`, sorts them by ascending topic id, and rejects
    /// duplicates or out-of-range counts and name lengths.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError`] when `entries` exceeds [`Self::MAX_TOPICS`],
    /// contains a name outside `1..=Self::MAX_NAME_BYTES`, or holds duplicate
    /// topic ids.
    pub fn new(mut entries: Vec<TopicEntry>) -> Result<Self, ManifestError> {
        if entries.len() > Self::MAX_TOPICS {
            return Err(ManifestError::TooManyTopics {
                count: entries.len(),
            });
        }
        for entry in &entries {
            let len = entry.name.len();
            if len == 0 || len > Self::MAX_NAME_BYTES {
                return Err(ManifestError::InvalidNameLength { len });
            }
        }
        entries.sort_unstable_by_key(|entry| entry.id);
        if entries.windows(2).any(|pair| pair[0].id == pair[1].id) {
            return Err(ManifestError::DuplicateId);
        }
        Ok(Self { entries })
    }

    #[must_use]
    pub fn entries(&self) -> &[TopicEntry] {
        &self.entries
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns the slot of `id` in this manifest, or [`TopicSlot::Other`].
    #[must_use]
    pub fn slot_of(&self, id: [u8; 16]) -> TopicSlot {
        self.entries
            .binary_search_by_key(&id, |entry| entry.id)
            .map_or(TopicSlot::Other, TopicSlot::Tracked)
    }

    /// Encodes the manifest in its compact little-endian binary layout.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let cap = 4 + self
            .entries
            .iter()
            .map(|entry| 18 + entry.name.len())
            .sum::<usize>();
        let mut out = Vec::with_capacity(cap);
        #[expect(
            clippy::cast_possible_truncation,
            reason = "entries.len() <= MAX_TOPICS (128)"
        )]
        out.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for entry in &self.entries {
            out.extend_from_slice(&entry.id);
            #[expect(
                clippy::cast_possible_truncation,
                reason = "entry.name.len() <= MAX_NAME_BYTES (128)"
            )]
            out.extend_from_slice(&(entry.name.len() as u16).to_le_bytes());
            out.extend_from_slice(entry.name.as_bytes());
        }
        out
    }

    /// Decodes and validates a manifest from its binary layout.
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError`] on invalid length, count, truncation,
    /// non-ascending or duplicate ids, invalid name length, invalid UTF-8, or
    /// trailing bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, ManifestError> {
        if bytes.len() < 4 || bytes.len() > Self::MAX_BYTES {
            return Err(ManifestError::InvalidLength { len: bytes.len() });
        }
        let (&count_bytes, mut rest) = bytes
            .split_first_chunk::<4>()
            .ok_or(ManifestError::InvalidLength { len: bytes.len() })?;
        let count = u32::from_le_bytes(count_bytes) as usize;
        if count > Self::MAX_TOPICS {
            return Err(ManifestError::TooManyTopics { count });
        }
        let mut entries = Vec::with_capacity(count);
        let mut prev: Option<[u8; 16]> = None;
        for _ in 0..count {
            let (&id, after_id) = rest
                .split_first_chunk::<16>()
                .ok_or(ManifestError::Truncated)?;
            if prev.is_some_and(|previous| id <= previous) {
                return Err(ManifestError::OutOfOrderOrDuplicate);
            }
            prev = Some(id);
            let (&len_bytes, after_len) = after_id
                .split_first_chunk::<2>()
                .ok_or(ManifestError::Truncated)?;
            let name_len = usize::from(u16::from_le_bytes(len_bytes));
            if name_len == 0 || name_len > Self::MAX_NAME_BYTES {
                return Err(ManifestError::InvalidNameLength { len: name_len });
            }
            let (name_bytes, after_name) = after_len
                .split_at_checked(name_len)
                .ok_or(ManifestError::Truncated)?;
            let name = std::str::from_utf8(name_bytes)
                .map_err(|_| ManifestError::InvalidUtf8)?
                .to_owned();
            rest = after_name;
            entries.push(TopicEntry { id, name });
        }
        if !rest.is_empty() {
            return Err(ManifestError::TrailingBytes);
        }
        Ok(Self { entries })
    }

    /// Appends `taipe_topic_info` to `out` in Prometheus text format 0.0.4,
    /// without a `process` label.
    pub fn render_info(&self, out: &mut Vec<u8>) {
        let mut emitter = TopicInfoEmitter::default();
        SliceWriter::drain_into(out, |writer| emitter.fill(self, writer));
    }
}

pub(crate) struct TopicInfoEmitter {
    stage: TopicInfoStage,
}

impl Default for TopicInfoEmitter {
    fn default() -> Self {
        Self {
            stage: TopicInfoStage::Header(0),
        }
    }
}

enum TopicInfoStage {
    Header(usize),
    Entry { idx: usize, part: TopicInfoPart },
    Done,
}

enum TopicInfoPart {
    Prefix,
    Name(usize),
    Suffix(usize),
}

impl TopicInfoEmitter {
    const HEADER: &str = "# HELP taipe_topic_info Live topics tracked for per-topic metrics at server startup, \
         mapping each topic id to its name at startup.\n\
         # TYPE taipe_topic_info gauge\n";
    const SUFFIX: &str = "\"} 1\n";

    pub(crate) fn fill(&mut self, manifest: &TopicManifest, out: &mut SliceWriter<'_>) -> bool {
        loop {
            match &mut self.stage {
                TopicInfoStage::Header(offset) => {
                    if !out.write_str_partial(Self::HEADER, offset) {
                        return false;
                    }
                    self.stage = if manifest.is_empty() {
                        TopicInfoStage::Done
                    } else {
                        TopicInfoStage::Entry {
                            idx: 0,
                            part: TopicInfoPart::Prefix,
                        }
                    };
                }
                TopicInfoStage::Entry { idx, part } => {
                    while *idx < manifest.len() {
                        let entry = &manifest.entries()[*idx];
                        match part {
                            TopicInfoPart::Prefix => {
                                let written = out.atomic(|out| {
                                    out.push_str("taipe_topic_info{topic=\"")?;
                                    out.write_hex(&entry.id)?;
                                    out.push_str("\",name=\"")
                                });
                                if written.is_err() {
                                    return false;
                                }
                                *part = TopicInfoPart::Name(0);
                            }
                            TopicInfoPart::Name(offset) => {
                                if !out.write_escaped_partial(&entry.name, offset) {
                                    return false;
                                }
                                *part = TopicInfoPart::Suffix(0);
                            }
                            TopicInfoPart::Suffix(offset) => {
                                if !out.write_str_partial(Self::SUFFIX, offset) {
                                    return false;
                                }
                                *idx += 1;
                                *part = TopicInfoPart::Prefix;
                            }
                        }
                    }
                    self.stage = TopicInfoStage::Done;
                }
                TopicInfoStage::Done => return true,
            }
        }
    }
}

/// Which slot of a per-topic metrics page a topic maps to.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum TopicSlot {
    Tracked(usize),
    Other,
}

impl TopicSlot {
    fn index(self, tracked: usize) -> usize {
        match self {
            Self::Tracked(index) => {
                assert!(index < tracked, "topic slot {index} past {tracked}");
                index
            }
            Self::Other => tracked,
        }
    }
}

/// One row of a [`TopicTable`].
#[derive(Clone, Copy, Debug)]
pub struct TopicMetric {
    pub name: &'static str,
    pub help: &'static str,
    pub kind: Kind,
    pub owner: &'static str,
    pub labels: &'static [(&'static str, &'static [&'static str])],
    first: usize,
}

impl TopicMetric {
    #[must_use]
    pub const fn new(
        name: &'static str,
        help: &'static str,
        kind: Kind,
        owner: &'static str,
        labels: &'static [(&'static str, &'static [&'static str])],
    ) -> Self {
        Self {
            name,
            help,
            kind,
            owner,
            labels,
            first: 0,
        }
    }

    #[must_use]
    pub const fn first(&self) -> usize {
        self.first
    }

    #[must_use]
    pub const fn series(&self) -> usize {
        let mut n = 1;
        let mut i = 0;
        while i < self.labels.len() {
            n *= self.labels[i].1.len();
            i += 1;
        }
        n
    }

    #[must_use]
    pub const fn width(&self) -> usize {
        self.series() * self.kind.width()
    }

    fn write_labels(
        &self,
        topic: TopicLabel<'_>,
        series: usize,
        out: &mut SliceWriter<'_>,
    ) -> Result<(), BufferFull> {
        out.push_str("process=\"")?;
        out.push_str(self.owner)?;
        out.push_str("\",topic=\"")?;
        match topic {
            TopicLabel::Id(id) => out.write_hex(id)?,
            TopicLabel::Other => out.push_str("other")?,
        }
        out.push_bytes(b"\"")?;
        for (i, &(name, _)) in self.labels.iter().enumerate() {
            out.push_bytes(b",")?;
            out.push_str(name)?;
            out.push_bytes(b"=\"")?;
            out.push_str(label_value(self.labels, series, i))?;
            out.push_bytes(b"\"")?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum TopicLabel<'a> {
    Id(&'a [u8; 16]),
    Other,
}

pub(crate) struct TopicTableEmitter {
    metric_idx: usize,
    stage: TopicTableStage,
}

impl Default for TopicTableEmitter {
    fn default() -> Self {
        Self {
            metric_idx: 0,
            stage: TopicTableStage::Header(HelpTypeEmitter::default()),
        }
    }
}

enum TopicTableStage {
    Header(HelpTypeEmitter),
    Series {
        page_idx: usize,
        slot_idx: usize,
        series_idx: usize,
        histogram: Option<ActiveHistogram>,
    },
}

impl TopicTableEmitter {
    pub(crate) fn fill(
        &mut self,
        table: &TopicTable,
        manifest: &TopicManifest,
        pages: &[(&str, &dyn TopicMetricsRead)],
        out: &mut SliceWriter<'_>,
    ) -> bool {
        let entries = manifest.entries();
        let slot_count = entries.len() + 1;
        while self.metric_idx < table.metrics().len() {
            let metric = &table.metrics()[self.metric_idx];
            match &mut self.stage {
                TopicTableStage::Header(header) => {
                    if !header.fill(metric.name, metric.help, metric.kind.name(), out) {
                        return false;
                    }
                    self.stage = TopicTableStage::Series {
                        page_idx: 0,
                        slot_idx: 0,
                        series_idx: 0,
                        histogram: None,
                    };
                }
                TopicTableStage::Series {
                    page_idx,
                    slot_idx,
                    series_idx,
                    histogram,
                } => {
                    while *page_idx < pages.len() {
                        let (owner, page) = pages[*page_idx];
                        if owner != metric.owner {
                            *page_idx += 1;
                            *slot_idx = 0;
                            *series_idx = 0;
                            continue;
                        }
                        while *slot_idx < slot_count {
                            let (slot, topic) = if *slot_idx < entries.len() {
                                (
                                    TopicSlot::Tracked(*slot_idx),
                                    TopicLabel::Id(&entries[*slot_idx].id),
                                )
                            } else {
                                (TopicSlot::Other, TopicLabel::Other)
                            };
                            while *series_idx < metric.series() {
                                if !Self::emit_series(
                                    metric,
                                    slot,
                                    topic,
                                    *series_idx,
                                    page,
                                    histogram,
                                    out,
                                ) {
                                    return false;
                                }
                                *series_idx += 1;
                            }
                            *slot_idx += 1;
                            *series_idx = 0;
                        }
                        *page_idx += 1;
                        *slot_idx = 0;
                        *series_idx = 0;
                    }
                    self.metric_idx += 1;
                    self.stage = TopicTableStage::Header(HelpTypeEmitter::default());
                }
            }
        }
        true
    }

    fn emit_series(
        metric: &TopicMetric,
        slot: TopicSlot,
        topic: TopicLabel<'_>,
        series_idx: usize,
        page: &dyn TopicMetricsRead,
        histogram: &mut Option<ActiveHistogram>,
        out: &mut SliceWriter<'_>,
    ) -> bool {
        let first = metric.first + series_idx * metric.kind.width();
        match metric.kind {
            Kind::Counter(CounterUnit::Count) => out
                .atomic(|out| {
                    let value =
                        page.counter(slot, TopicCounter::slot(metric.owner, first, metric.name));
                    out.push_str(metric.name)?;
                    out.push_bytes(b"{")?;
                    metric.write_labels(topic, series_idx, out)?;
                    writeln!(out, "}} {value}").map_err(|_| BufferFull)
                })
                .is_ok(),
            Kind::Counter(CounterUnit::Micros) => out
                .atomic(|out| {
                    let value =
                        page.counter(slot, TopicCounter::slot(metric.owner, first, metric.name));
                    out.push_str(metric.name)?;
                    out.push_bytes(b"{")?;
                    metric.write_labels(topic, series_idx, out)?;
                    out.push_str("} ")?;
                    Unit::Micros.write_to(value, out)?;
                    out.push_bytes(b"\n")
                })
                .is_ok(),
            Kind::Gauge => out
                .atomic(|out| {
                    let value =
                        page.gauge(slot, TopicGauge::slot(metric.owner, first, metric.name));
                    out.push_str(metric.name)?;
                    out.push_bytes(b"{")?;
                    metric.write_labels(topic, series_idx, out)?;
                    writeln!(out, "}} {value}").map_err(|_| BufferFull)
                })
                .is_ok(),
            Kind::Histogram(buckets) => {
                let active = histogram.get_or_insert_with(|| {
                    ActiveHistogram::new(page.histogram(
                        slot,
                        TopicHistogram::slot(metric.owner, first, metric.name, buckets),
                    ))
                });
                if !active.fill(
                    metric.name,
                    buckets,
                    |out| metric.write_labels(topic, series_idx, out),
                    out,
                ) {
                    return false;
                }
                *histogram = None;
                true
            }
        }
    }
}

const fn str_eq(a: &str, b: &str) -> bool {
    let a = a.as_bytes();
    let b = b.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

/// The static table of per-topic metrics, laid out per owning process.
pub struct TopicTable {
    metrics: &'static [TopicMetric],
}

impl TopicTable {
    #[must_use]
    pub const fn new(metrics: &'static [TopicMetric]) -> Self {
        Self { metrics }
    }

    #[must_use]
    pub const fn lay_out<const N: usize>(mut metrics: [TopicMetric; N]) -> [TopicMetric; N] {
        let mut i = 0;
        while i < N {
            let mut offset = 0;
            let mut j = 0;
            while j < i {
                if str_eq(metrics[j].owner, metrics[i].owner) {
                    offset += metrics[j].width();
                }
                j += 1;
            }
            metrics[i].first = offset;
            i += 1;
        }
        metrics
    }

    #[must_use]
    pub const fn metrics(&self) -> &'static [TopicMetric] {
        self.metrics
    }

    /// Returns the number of 64-bit slots per topic for `owner`.
    #[must_use]
    pub fn slots_for(&self, owner: &str) -> usize {
        self.metrics
            .iter()
            .filter(|metric| metric.owner == owner)
            .map(TopicMetric::width)
            .sum()
    }

    /// Returns whether `owner` owns at least one metric in this table.
    #[must_use]
    pub fn has_owner(&self, owner: &str) -> bool {
        self.slots_for(owner) > 0
    }

    /// Appends every metric in this table to `out` in Prometheus text format
    /// 0.0.4, reading each metric only from its owner's page in `pages`.
    pub fn render(
        &self,
        manifest: &TopicManifest,
        pages: &[(&str, &dyn TopicMetricsRead)],
        out: &mut Vec<u8>,
    ) {
        let mut emitter = TopicTableEmitter::default();
        SliceWriter::drain_into(out, |writer| emitter.fill(self, manifest, pages, writer));
    }
}

/// Identifies a per-topic counter in a [`TopicTable`].
pub struct TopicCounter<L = ()> {
    owner: &'static str,
    first: usize,
    name: &'static str,
    labels: PhantomData<L>,
}

impl<L> Clone for TopicCounter<L> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<L> Copy for TopicCounter<L> {}

impl<L: Labels> TopicCounter<L> {
    #[doc(hidden)]
    #[must_use]
    pub const fn row(metric: &TopicMetric) -> Self {
        assert!(matches!(metric.kind, Kind::Counter(_)), "not a counter");
        Self {
            owner: metric.owner,
            first: metric.first,
            name: metric.name,
            labels: PhantomData,
        }
    }

    #[must_use]
    pub fn at(self, labels: L) -> TopicCounter {
        TopicCounter::slot(self.owner, self.first + labels.series(), self.name)
    }
}

impl<L> TopicCounter<L> {
    pub(crate) const fn slot(owner: &'static str, first: usize, name: &'static str) -> Self {
        Self {
            owner,
            first,
            name,
            labels: PhantomData,
        }
    }

    pub(crate) fn first(self) -> usize {
        self.first
    }

    #[must_use]
    pub fn owner(self) -> &'static str {
        self.owner
    }

    #[must_use]
    pub fn name(self) -> &'static str {
        self.name
    }
}

/// Identifies a per-topic gauge in a [`TopicTable`].
pub struct TopicGauge<L = ()> {
    owner: &'static str,
    first: usize,
    name: &'static str,
    labels: PhantomData<L>,
}

impl<L> Clone for TopicGauge<L> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<L> Copy for TopicGauge<L> {}

impl<L: Labels> TopicGauge<L> {
    #[doc(hidden)]
    #[must_use]
    pub const fn row(metric: &TopicMetric) -> Self {
        assert!(matches!(metric.kind, Kind::Gauge), "not a gauge");
        Self {
            owner: metric.owner,
            first: metric.first,
            name: metric.name,
            labels: PhantomData,
        }
    }

    #[must_use]
    pub fn at(self, labels: L) -> TopicGauge {
        TopicGauge::slot(self.owner, self.first + labels.series(), self.name)
    }
}

impl<L> TopicGauge<L> {
    pub(crate) const fn slot(owner: &'static str, first: usize, name: &'static str) -> Self {
        Self {
            owner,
            first,
            name,
            labels: PhantomData,
        }
    }

    pub(crate) fn first(self) -> usize {
        self.first
    }

    #[must_use]
    pub fn owner(self) -> &'static str {
        self.owner
    }

    #[must_use]
    pub fn name(self) -> &'static str {
        self.name
    }
}

impl TopicGauge {
    /// Sets every slot of this gauge from a complete point-in-time snapshot:
    /// absent tracked topics drop to 0 and all untracked topics sum into
    /// [`TopicSlot::Other`].
    ///
    /// # Panics
    ///
    /// Panics if `metrics.tracked_len()` exceeds [`TopicManifest::MAX_TOPICS`].
    pub fn set_snapshot(
        self,
        metrics: &dyn TopicMetricsWrite,
        values: impl IntoIterator<Item = ([u8; 16], u64)>,
    ) {
        let tracked = metrics.tracked_len();
        assert!(tracked <= TopicManifest::MAX_TOPICS);
        let mut totals = [0u64; TopicManifest::MAX_TOPICS + 1];
        for (topic, value) in values {
            let idx = metrics.slot_of(topic).index(tracked);
            totals[idx] = totals[idx].saturating_add(value);
        }
        for (i, &total) in totals[..tracked].iter().enumerate() {
            metrics.set(TopicSlot::Tracked(i), self, total);
        }
        metrics.set(TopicSlot::Other, self, totals[tracked]);
    }
}

/// Identifies a per-topic histogram in a [`TopicTable`].
pub struct TopicHistogram<L = ()> {
    owner: &'static str,
    first: usize,
    name: &'static str,
    buckets: Buckets,
    labels: PhantomData<L>,
}

impl<L> Clone for TopicHistogram<L> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<L> Copy for TopicHistogram<L> {}

impl<L: Labels> TopicHistogram<L> {
    #[doc(hidden)]
    #[must_use]
    pub const fn row(metric: &TopicMetric) -> Self {
        let Kind::Histogram(buckets) = metric.kind else {
            panic!("not a histogram");
        };
        Self {
            owner: metric.owner,
            first: metric.first,
            name: metric.name,
            buckets,
            labels: PhantomData,
        }
    }

    #[must_use]
    pub fn at(self, labels: L) -> TopicHistogram {
        TopicHistogram::slot(
            self.owner,
            self.first + labels.series() * Kind::Histogram(self.buckets).width(),
            self.name,
            self.buckets,
        )
    }
}

impl<L> TopicHistogram<L> {
    pub(crate) const fn slot(
        owner: &'static str,
        first: usize,
        name: &'static str,
        buckets: Buckets,
    ) -> Self {
        Self {
            owner,
            first,
            name,
            buckets,
            labels: PhantomData,
        }
    }

    pub(crate) fn first(self) -> usize {
        self.first
    }

    #[must_use]
    pub fn owner(self) -> &'static str {
        self.owner
    }

    #[must_use]
    pub fn name(self) -> &'static str {
        self.name
    }

    #[must_use]
    pub fn buckets(self) -> Buckets {
        self.buckets
    }
}

/// Records per-topic metrics, mapping untracked topics into [`TopicSlot::Other`].
pub trait TopicMetricsWrite {
    fn tracked_len(&self) -> usize;

    fn slot_of(&self, topic: [u8; 16]) -> TopicSlot;

    fn add(&self, topic: [u8; 16], counter: TopicCounter, n: u64);

    fn set(&self, slot: TopicSlot, gauge: TopicGauge, value: u64);

    fn observe(&self, topic: [u8; 16], histogram: TopicHistogram, value: u64);

    fn time(&self, topic: [u8; 16], histogram: TopicHistogram, duration: Duration) {
        self.observe(topic, histogram, Unit::micros(duration));
    }
}

/// Reads back what [`TopicMetricsWrite`] recorded.
pub trait TopicMetricsRead {
    fn tracked_len(&self) -> usize;

    fn counter(&self, slot: TopicSlot, counter: TopicCounter) -> u64;

    fn gauge(&self, slot: TopicSlot, gauge: TopicGauge) -> u64;

    fn histogram(&self, slot: TopicSlot, histogram: TopicHistogram) -> Observed;
}

/// An owning process's per-topic metrics page, backed by a sealed memfd.
/// Retains only the id-to-slot index (not topic names) after mapping.
pub struct TopicMetricsPage {
    table: SharedTable,
    owner: &'static str,
    stride: usize,
    tracked: usize,
    index: HashMap<[u8; 16], usize>,
}

impl TopicMetricsPage {
    /// Creates a zero-filled per-topic metrics page for `owner` and `tracked`
    /// topics plus the `other` slot.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidData`] if `owner` owns no metrics or
    /// `tracked` exceeds [`TopicManifest::MAX_TOPICS`], or what
    /// [`SharedTable::create`] returns.
    pub fn create(table: &TopicTable, owner: &'static str, tracked: usize) -> io::Result<OwnedFd> {
        let stride = table.slots_for(owner);
        if stride == 0 || tracked > TopicManifest::MAX_TOPICS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid per-topic metrics page dimensions",
            ));
        }
        SharedTable::create((tracked + 1) * stride)
    }

    /// Maps `fd` for `owner`, setting every gauge slot across all topics and
    /// `other` to zero while preserving counters and histograms.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidData`] if `owner` owns no metrics or
    /// `fd` has the wrong seals or size, or what [`SharedTable::map`] returns.
    pub fn start(
        fd: impl AsFd,
        table: &TopicTable,
        owner: &'static str,
        manifest: &TopicManifest,
    ) -> io::Result<Self> {
        let page = Self::map(fd, table, owner, manifest)?;
        for slot in 0..=page.tracked {
            let base = slot * page.stride;
            for metric in table.metrics() {
                if metric.owner == owner && metric.kind == Kind::Gauge {
                    let start = base + metric.first();
                    for cell in &page.table[start..start + metric.width()] {
                        cell.store(0, Relaxed);
                    }
                }
            }
        }
        Ok(page)
    }

    /// Maps `fd` for `owner` without zeroing gauges.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidData`] if `owner` owns no metrics or
    /// `fd` has the wrong seals or size, or what [`SharedTable::map`] returns.
    pub fn map(
        fd: impl AsFd,
        table: &TopicTable,
        owner: &'static str,
        manifest: &TopicManifest,
    ) -> io::Result<Self> {
        let stride = table.slots_for(owner);
        let tracked = manifest.len();
        if stride == 0 || tracked > TopicManifest::MAX_TOPICS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid per-topic metrics page dimensions",
            ));
        }
        let shared = SharedTable::map(fd, (tracked + 1) * stride)?;
        let index = manifest
            .entries()
            .iter()
            .enumerate()
            .map(|(i, entry)| (entry.id, i))
            .collect();
        Ok(Self {
            table: shared,
            owner,
            stride,
            tracked,
            index,
        })
    }

    fn offset(&self, slot: TopicSlot, first: usize, owner: &'static str) -> usize {
        debug_assert_eq!(self.owner, owner);
        slot.index(self.tracked) * self.stride + first
    }
}

impl TopicMetricsWrite for TopicMetricsPage {
    fn tracked_len(&self) -> usize {
        self.tracked
    }

    fn slot_of(&self, topic: [u8; 16]) -> TopicSlot {
        self.index
            .get(&topic)
            .copied()
            .map_or(TopicSlot::Other, TopicSlot::Tracked)
    }

    fn add(&self, topic: [u8; 16], counter: TopicCounter, n: u64) {
        let at = self.offset(self.slot_of(topic), counter.first(), counter.owner());
        self.table[at].fetch_add(n, Relaxed);
    }

    fn set(&self, slot: TopicSlot, gauge: TopicGauge, value: u64) {
        let at = self.offset(slot, gauge.first(), gauge.owner());
        self.table[at].store(value, Relaxed);
    }

    fn observe(&self, topic: [u8; 16], histogram: TopicHistogram, value: u64) {
        let first = self.offset(self.slot_of(topic), histogram.first(), histogram.owner());
        let buckets = histogram.buckets();
        self.table[first + buckets.bucket(value)].fetch_add(1, Relaxed);
        self.table[first + buckets.bounds() + 1].fetch_add(value, Relaxed);
    }
}

impl TopicMetricsRead for TopicMetricsPage {
    fn tracked_len(&self) -> usize {
        self.tracked
    }

    fn counter(&self, slot: TopicSlot, counter: TopicCounter) -> u64 {
        let at = self.offset(slot, counter.first(), counter.owner());
        self.table[at].load(Relaxed)
    }

    fn gauge(&self, slot: TopicSlot, gauge: TopicGauge) -> u64 {
        let at = self.offset(slot, gauge.first(), gauge.owner());
        self.table[at].load(Relaxed)
    }

    fn histogram(&self, slot: TopicSlot, histogram: TopicHistogram) -> Observed {
        let first = self.offset(slot, histogram.first(), histogram.owner());
        Observed::load_slots(first, histogram.buckets(), |at| {
            self.table[at].load(Relaxed)
        })
    }
}

/// A per-topic metrics page mapped read-only, for the metrics server.
pub struct ReadOnlyTopicPage {
    table: ReadOnlyTable,
    owner: &'static str,
    stride: usize,
    tracked: usize,
}

impl ReadOnlyTopicPage {
    /// Maps `fd` read-only for `owner` and `tracked` topics plus `other`.
    ///
    /// # Errors
    ///
    /// Returns [`io::ErrorKind::InvalidData`] if `owner` owns no metrics,
    /// `tracked` exceeds [`TopicManifest::MAX_TOPICS`], or `fd` has the wrong
    /// seals or size, or what [`ReadOnlyTable::map`] returns.
    pub fn map(
        fd: impl AsFd,
        table: &TopicTable,
        owner: &'static str,
        tracked: usize,
    ) -> io::Result<Self> {
        let stride = table.slots_for(owner);
        if stride == 0 || tracked > TopicManifest::MAX_TOPICS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid per-topic metrics page dimensions",
            ));
        }
        let shared = ReadOnlyTable::map(fd, (tracked + 1) * stride)?;
        Ok(Self {
            table: shared,
            owner,
            stride,
            tracked,
        })
    }

    fn offset(&self, slot: TopicSlot, first: usize, owner: &'static str) -> usize {
        debug_assert_eq!(self.owner, owner);
        slot.index(self.tracked) * self.stride + first
    }
}

impl TopicMetricsRead for ReadOnlyTopicPage {
    fn tracked_len(&self) -> usize {
        self.tracked
    }

    fn counter(&self, slot: TopicSlot, counter: TopicCounter) -> u64 {
        let at = self.offset(slot, counter.first(), counter.owner());
        self.table.load(at)
    }

    fn gauge(&self, slot: TopicSlot, gauge: TopicGauge) -> u64 {
        let at = self.offset(slot, gauge.first(), gauge.owner());
        self.table.load(at)
    }

    fn histogram(&self, slot: TopicSlot, histogram: TopicHistogram) -> Observed {
        let first = self.offset(slot, histogram.first(), histogram.owner());
        Observed::load_slots(first, histogram.buckets(), |at| self.table.load(at))
    }
}

/// Reference in-memory implementation of [`TopicMetricsWrite`] and
/// [`TopicMetricsRead`].
#[derive(Debug)]
pub struct MemoryTopicMetrics {
    tracked: usize,
    index: HashMap<[u8; 16], usize>,
    values: Mutex<HashMap<(TopicSlot, usize), u64>>,
    histograms: Mutex<HashMap<(TopicSlot, usize), Observed>>,
}

impl MemoryTopicMetrics {
    #[must_use]
    pub fn new(manifest: &TopicManifest) -> Self {
        let index = manifest
            .entries()
            .iter()
            .enumerate()
            .map(|(i, entry)| (entry.id, i))
            .collect();
        Self {
            tracked: manifest.len(),
            index,
            values: Mutex::new(HashMap::new()),
            histograms: Mutex::new(HashMap::new()),
        }
    }

    fn values(&self) -> std::sync::MutexGuard<'_, HashMap<(TopicSlot, usize), u64>> {
        self.values.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn histograms(&self) -> std::sync::MutexGuard<'_, HashMap<(TopicSlot, usize), Observed>> {
        self.histograms
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl TopicMetricsWrite for MemoryTopicMetrics {
    fn tracked_len(&self) -> usize {
        self.tracked
    }

    fn slot_of(&self, topic: [u8; 16]) -> TopicSlot {
        self.index
            .get(&topic)
            .copied()
            .map_or(TopicSlot::Other, TopicSlot::Tracked)
    }

    fn add(&self, topic: [u8; 16], counter: TopicCounter, n: u64) {
        let slot = self.slot_of(topic);
        let mut values = self.values();
        let value = values.entry((slot, counter.first())).or_default();
        *value = value.wrapping_add(n);
    }

    fn set(&self, slot: TopicSlot, gauge: TopicGauge, value: u64) {
        let _ = slot.index(self.tracked);
        self.values().insert((slot, gauge.first()), value);
    }

    fn observe(&self, topic: [u8; 16], histogram: TopicHistogram, value: u64) {
        let slot = self.slot_of(topic);
        let buckets = histogram.buckets();
        let mut histograms = self.histograms();
        let observed = histograms
            .entry((slot, histogram.first()))
            .or_insert_with(|| Observed::empty(buckets));
        match (0..buckets.bounds()).find(|&i| value <= buckets.bound(i)) {
            Some(i) => observed.buckets[i] += 1,
            None => observed.above += 1,
        }
        observed.sum = observed.sum.wrapping_add(value);
    }
}

impl TopicMetricsRead for MemoryTopicMetrics {
    fn tracked_len(&self) -> usize {
        self.tracked
    }

    fn counter(&self, slot: TopicSlot, counter: TopicCounter) -> u64 {
        let _ = slot.index(self.tracked);
        self.values()
            .get(&(slot, counter.first()))
            .copied()
            .unwrap_or(0)
    }

    fn gauge(&self, slot: TopicSlot, gauge: TopicGauge) -> u64 {
        let _ = slot.index(self.tracked);
        self.values()
            .get(&(slot, gauge.first()))
            .copied()
            .unwrap_or(0)
    }

    fn histogram(&self, slot: TopicSlot, histogram: TopicHistogram) -> Observed {
        let _ = slot.index(self.tracked);
        self.histograms()
            .get(&(slot, histogram.first()))
            .cloned()
            .unwrap_or_else(|| Observed::empty(histogram.buckets()))
    }
}

/// No-op [`TopicMetricsWrite`] for processes running with
/// `starter.metrics_max_topics = 0`.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopTopicMetrics;

impl TopicMetricsWrite for NoopTopicMetrics {
    fn tracked_len(&self) -> usize {
        0
    }

    fn slot_of(&self, _: [u8; 16]) -> TopicSlot {
        TopicSlot::Other
    }

    fn add(&self, _: [u8; 16], _: TopicCounter, _: u64) {}

    fn set(&self, _: TopicSlot, _: TopicGauge, _: u64) {}

    fn observe(&self, _: [u8; 16], _: TopicHistogram, _: u64) {}
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::io;
    use std::os::fd::{AsRawFd, OwnedFd};
    use std::time::Duration;

    use taipe_sys::SharedTable;

    use super::*;
    use crate::table::{Process, TABLE};
    use crate::{Buckets, CounterUnit, Kind, Label};

    #[derive(Clone, Copy)]
    enum FixtureMethod {
        Search,
        Show,
    }

    impl Label for FixtureMethod {
        const NAME: &'static str = "method";
        const VALUES: &'static [&'static str] = &["search", "show"];

        fn index(self) -> usize {
            self as usize
        }
    }

    mod fixture {
        use super::*;

        crate::topic_table! {
            pub static TABLE;
            pub LOG_BYTES: gauge "taipe_storage_topic_log_bytes" "starter"
                "Log bytes.";
            pub INDEX_BYTES: gauge "taipe_storage_topic_index_bytes" "starter"
                "Index bytes.";
            pub APPENDS: counter "taipe_ingest_topic_appends_total" "ingest-worker"
                "Appends.";
            pub CPU: counter(CounterUnit::Micros) "taipe_ingest_topic_cpu_seconds_total" "ingest-worker"
                "CPU time.";
            pub RUN_DURATION: histogram<FixtureMethod>(Buckets::micros(0, 1))
                "taipe_query_topic_run_duration_seconds" "query-worker"
                "Run duration.";
        }
    }

    const SUBSYSTEMS: [&str; 5] = ["ingest", "index", "query", "storage", "starter"];

    fn is_word(text: &str, extra: &str) -> bool {
        !text.is_empty()
            && text
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || extra.contains(c))
    }

    fn id(byte: u8) -> [u8; 16] {
        [byte; 16]
    }

    fn entry(byte: u8, name: &str) -> TopicEntry {
        TopicEntry {
            id: id(byte),
            name: name.to_owned(),
        }
    }

    fn reopened_read_only(fd: &OwnedFd) -> OwnedFd {
        let path = format!("/proc/self/fd/{}", fd.as_raw_fd());
        OwnedFd::from(std::fs::File::open(path).unwrap())
    }

    fn check_topic_table(table: &TopicTable) {
        let mut names: HashSet<&str> = ["taipe_build_info", "taipe_topic_info"]
            .into_iter()
            .collect();
        for metric in TABLE.metrics() {
            names.insert(metric.name);
        }
        let mut samples = Vec::new();
        let mut next_by_owner: HashMap<&str, usize> = HashMap::new();
        let valid_owners: HashSet<&str> = std::iter::once("starter")
            .chain(Process::VALUES.iter().copied())
            .collect();

        for metric in table.metrics() {
            let name = metric.name;
            assert!(names.insert(name), "{name} collides");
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
                matches!(metric.kind, Kind::Counter(_)),
                "{name}"
            );
            assert_eq!(
                name.ends_with("_seconds_total"),
                metric.kind == Kind::Counter(CounterUnit::Micros),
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
            assert!(
                valid_owners.contains(metric.owner),
                "{name}: invalid owner {}",
                metric.owner
            );

            let mut labels = HashSet::new();
            for &(label, values) in metric.labels {
                assert!(
                    is_word(label, "_") && !matches!(label, "le" | "process" | "topic"),
                    "{name}: {label}"
                );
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

            let next = next_by_owner.entry(metric.owner).or_insert(0);
            assert_eq!(metric.first(), *next, "{name}");
            *next += metric.width();
        }
        for (owner, total) in next_by_owner {
            assert_eq!(table.slots_for(owner), total, "{owner}");
        }
        for sample in samples {
            assert!(
                !names.contains(sample.as_str()),
                "{sample} is a histogram's"
            );
        }
    }

    fn documented_topic(metric: &TopicMetric) -> String {
        let kind = match metric.kind {
            Kind::Histogram(buckets) => {
                let unit = buckets.unit();
                let first = unit.format(buckets.bound(0));
                let last = unit.format(buckets.bound(buckets.bounds() - 1));
                format!("histogram, `le` {first} to {last}")
            }
            kind => kind.name().to_owned(),
        };
        let mut labels = vec!["`topic`".to_owned()];
        for &(name, values) in metric.labels {
            let values: Vec<String> = values.iter().map(|value| format!("`{value}`")).collect();
            labels.push(format!("`{name}`: {}", values.join(", ")));
        }
        format!(
            "| `{}` | {kind} | {} | {} | {} |",
            metric.name,
            metric.owner,
            labels.join("; "),
            metric.help
        )
    }

    #[test]
    fn the_server_topic_table_holds() {
        check_topic_table(&TOPIC_TABLE);
        assert_eq!(TOPIC_TABLE.metrics().len(), 12);
        assert_eq!(TOPIC_TABLE.slots_for("starter"), 2);
        assert_eq!(TOPIC_TABLE.slots_for("ingest-worker"), 27);
        assert_eq!(TOPIC_TABLE.slots_for("indexer"), 25);
        assert_eq!(TOPIC_TABLE.slots_for("query-worker"), 47);
        for owner in ["starter", "ingest-worker", "indexer", "query-worker"] {
            assert!(TOPIC_TABLE.has_owner(owner), "{owner}");
        }
        for non_owner in [
            "ingest-front",
            "ingest-acl",
            "ingest-key-holder",
            "query-front",
            "query-acl",
            "query-key-holder",
            "admin",
            "backup",
            "verifier",
            "metrics",
        ] {
            assert!(!TOPIC_TABLE.has_owner(non_owner), "{non_owner}");
        }
    }

    #[test]
    fn the_list_of_topic_metrics_in_operations_md_is_the_topic_table() {
        let operations = include_str!("../../../docs/operations.md");
        let (_, list) = operations
            .split_once("\n### Per-topic metrics\n")
            .expect("operations.md lists the per-topic metrics");
        let listed: Vec<&str> = list
            .lines()
            .take_while(|line| !line.starts_with('#'))
            .filter(|line| line.starts_with("| `"))
            .collect();
        let expected: Vec<String> = TOPIC_TABLE.metrics().iter().map(documented_topic).collect();
        assert!(
            listed == expected,
            "the list should read:\n{}",
            expected.join("\n")
        );
    }

    #[test]
    fn manifest_round_trips_sorts_and_validates() {
        let empty = TopicManifest::empty();
        assert_eq!(empty.encode(), [0, 0, 0, 0]);
        assert_eq!(TopicManifest::decode(&[0, 0, 0, 0]), Ok(empty));

        let manifest = TopicManifest::new(vec![entry(0x02, "beta"), entry(0x01, "alpha")]).unwrap();
        assert_eq!(manifest.len(), 2);
        assert_eq!(manifest.entries()[0].id, id(0x01));
        assert_eq!(manifest.entries()[1].id, id(0x02));
        assert_eq!(manifest.slot_of(id(0x01)), TopicSlot::Tracked(0));
        assert_eq!(manifest.slot_of(id(0x02)), TopicSlot::Tracked(1));
        assert_eq!(manifest.slot_of(id(0x03)), TopicSlot::Other);

        let encoded = manifest.encode();
        assert_eq!(TopicManifest::decode(&encoded), Ok(manifest));

        let max_entries: Vec<TopicEntry> = (0..TopicManifest::MAX_TOPICS)
            .map(|i| {
                #[expect(clippy::cast_possible_truncation)]
                entry(i as u8, &"x".repeat(TopicManifest::MAX_NAME_BYTES))
            })
            .collect();
        let full = TopicManifest::new(max_entries).unwrap();
        let full_bytes = full.encode();
        assert_eq!(full_bytes.len(), TopicManifest::MAX_BYTES);
        assert_eq!(TopicManifest::decode(&full_bytes), Ok(full));
    }

    #[test]
    fn manifest_rejects_malformed_and_out_of_bounds_inputs() {
        let too_many: Vec<TopicEntry> = (0..=TopicManifest::MAX_TOPICS)
            .map(|i| {
                #[expect(clippy::cast_possible_truncation)]
                entry(i as u8, "a")
            })
            .collect();
        assert_eq!(
            TopicManifest::new(too_many),
            Err(ManifestError::TooManyTopics { count: 129 })
        );
        assert_eq!(
            TopicManifest::new(vec![entry(1, "")]),
            Err(ManifestError::InvalidNameLength { len: 0 })
        );
        assert_eq!(
            TopicManifest::new(vec![entry(1, &"a".repeat(129))]),
            Err(ManifestError::InvalidNameLength { len: 129 })
        );
        assert_eq!(
            TopicManifest::new(vec![entry(1, "a"), entry(1, "b")]),
            Err(ManifestError::DuplicateId)
        );

        assert_eq!(
            TopicManifest::decode(&[0, 0, 0]),
            Err(ManifestError::InvalidLength { len: 3 })
        );
        assert_eq!(
            TopicManifest::decode(&vec![0; TopicManifest::MAX_BYTES + 1]),
            Err(ManifestError::InvalidLength {
                len: TopicManifest::MAX_BYTES + 1
            })
        );
        assert_eq!(
            TopicManifest::decode(&129u32.to_le_bytes()),
            Err(ManifestError::TooManyTopics { count: 129 })
        );
        assert_eq!(
            TopicManifest::decode(&1u32.to_le_bytes()),
            Err(ManifestError::Truncated)
        );

        let mut trailing = TopicManifest::empty().encode();
        trailing.push(0);
        assert_eq!(
            TopicManifest::decode(&trailing),
            Err(ManifestError::TrailingBytes)
        );

        let raw = |entries: &[([u8; 16], u16, &[u8])]| {
            let mut bytes = Vec::new();
            #[expect(clippy::cast_possible_truncation)]
            bytes.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            for &(entry_id, len, name) in entries {
                bytes.extend_from_slice(&entry_id);
                bytes.extend_from_slice(&len.to_le_bytes());
                bytes.extend_from_slice(name);
            }
            bytes
        };

        assert_eq!(
            TopicManifest::decode(&raw(&[(id(2), 1, b"b"), (id(1), 1, b"a")])),
            Err(ManifestError::OutOfOrderOrDuplicate)
        );
        assert_eq!(
            TopicManifest::decode(&raw(&[(id(1), 1, b"a"), (id(1), 1, b"b")])),
            Err(ManifestError::OutOfOrderOrDuplicate)
        );
        assert_eq!(
            TopicManifest::decode(&raw(&[(id(1), 2, &[0xff, 0xfe])])),
            Err(ManifestError::InvalidUtf8)
        );
        assert_eq!(
            TopicManifest::decode(&raw(&[(id(1), 0, b"")])),
            Err(ManifestError::InvalidNameLength { len: 0 })
        );
        assert_eq!(
            TopicManifest::decode(&raw(&[(id(1), 129, &[b'a'; 129])])),
            Err(ManifestError::InvalidNameLength { len: 129 })
        );
        assert_eq!(
            TopicManifest::decode(&raw(&[(id(1), 4, b"ab")])),
            Err(ManifestError::Truncated)
        );
    }

    #[test]
    fn topic_info_renders_escaped_utf8_and_no_process_label() {
        let mut empty_out = Vec::new();
        TopicManifest::empty().render_info(&mut empty_out);
        let empty_text = String::from_utf8(empty_out).unwrap();
        assert_eq!(empty_text.lines().count(), 2);
        assert!(empty_text.lines().all(|line| line.starts_with("# ")));

        let manifest = TopicManifest::new(vec![entry(0x0a, "é\\a\"b\nc\r{x}")]).unwrap();
        let mut out = Vec::new();
        manifest.render_info(&mut out);
        let text = String::from_utf8(out).unwrap();
        let sample = text.lines().last().unwrap();
        assert!(!sample.contains("process="));
        assert_eq!(
            sample,
            format!(
                "taipe_topic_info{{topic=\"{}\",name=\"é\\\\a\\\"b\\nc\r{{x}}\"}} 1",
                "0a".repeat(16)
            )
        );
    }

    #[test]
    fn topic_page_records_snapshots_and_restarts() {
        let manifest = TopicManifest::new(vec![entry(0x01, "alpha"), entry(0x02, "beta")]).unwrap();

        let starter_fd =
            TopicMetricsPage::create(&fixture::TABLE, "starter", manifest.len()).unwrap();
        let starter_page =
            TopicMetricsPage::start(&starter_fd, &fixture::TABLE, "starter", &manifest).unwrap();
        let starter_ro = ReadOnlyTopicPage::map(
            reopened_read_only(&starter_fd),
            &fixture::TABLE,
            "starter",
            manifest.len(),
        )
        .unwrap();

        fixture::LOG_BYTES.set_snapshot(
            &starter_page,
            [(id(0x01), 4096), (id(0x09), 1024), (id(0x0a), 2048)],
        );
        fixture::INDEX_BYTES.set_snapshot(&starter_page, [(id(0x01), 8192)]);
        assert_eq!(
            starter_ro.gauge(TopicSlot::Tracked(0), fixture::LOG_BYTES),
            4096
        );
        assert_eq!(
            starter_ro.gauge(TopicSlot::Tracked(0), fixture::INDEX_BYTES),
            8192
        );
        assert_eq!(
            starter_ro.gauge(TopicSlot::Tracked(1), fixture::LOG_BYTES),
            0
        );
        assert_eq!(starter_ro.gauge(TopicSlot::Other, fixture::LOG_BYTES), 3072);

        fixture::LOG_BYTES.set_snapshot(&starter_page, [(id(0x02), 512)]);
        assert_eq!(
            starter_ro.gauge(TopicSlot::Tracked(0), fixture::LOG_BYTES),
            0
        );
        assert_eq!(
            starter_ro.gauge(TopicSlot::Tracked(1), fixture::LOG_BYTES),
            512
        );
        assert_eq!(starter_ro.gauge(TopicSlot::Other, fixture::LOG_BYTES), 0);

        let ingest_fd =
            TopicMetricsPage::create(&fixture::TABLE, "ingest-worker", manifest.len()).unwrap();
        let ingest_page =
            TopicMetricsPage::start(&ingest_fd, &fixture::TABLE, "ingest-worker", &manifest)
                .unwrap();
        ingest_page.add(id(0x01), fixture::APPENDS, 3);
        ingest_page.add(id(0x99), fixture::APPENDS, 7);
        ingest_page.add(id(0x01), fixture::CPU, 1_500_000);
        drop(ingest_page);

        let starter_restarted =
            TopicMetricsPage::start(&starter_fd, &fixture::TABLE, "starter", &manifest).unwrap();
        assert_eq!(
            starter_restarted.gauge(TopicSlot::Tracked(1), fixture::LOG_BYTES),
            0
        );
        assert_eq!(
            starter_restarted.gauge(TopicSlot::Tracked(0), fixture::INDEX_BYTES),
            0
        );
        let ingest_restarted =
            TopicMetricsPage::start(&ingest_fd, &fixture::TABLE, "ingest-worker", &manifest)
                .unwrap();
        assert_eq!(
            ingest_restarted.counter(TopicSlot::Tracked(0), fixture::APPENDS),
            3
        );
        assert_eq!(
            ingest_restarted.counter(TopicSlot::Other, fixture::APPENDS),
            7
        );

        let query_fd =
            TopicMetricsPage::create(&fixture::TABLE, "query-worker", manifest.len()).unwrap();
        let query_page =
            TopicMetricsPage::start(&query_fd, &fixture::TABLE, "query-worker", &manifest).unwrap();
        let search = fixture::RUN_DURATION.at(FixtureMethod::Search);
        query_page.observe(id(0x01), search, 1);
        query_page.observe(id(0x99), search, 10);
        let kept_tracked = query_page.histogram(TopicSlot::Tracked(0), search);
        let kept_other = query_page.histogram(TopicSlot::Other, search);
        drop(query_page);

        let query_restarted =
            TopicMetricsPage::start(&query_fd, &fixture::TABLE, "query-worker", &manifest).unwrap();
        assert_eq!(
            query_restarted.histogram(TopicSlot::Tracked(0), search),
            kept_tracked
        );
        assert_eq!(
            query_restarted.histogram(TopicSlot::Other, search),
            kept_other
        );
    }

    #[test]
    #[should_panic = "not a counter"]
    fn topic_counter_row_panics_on_non_counter() {
        let _ = TopicCounter::<()>::row(&fixture::TABLE.metrics()[0]);
    }

    #[test]
    #[should_panic = "not a gauge"]
    fn topic_gauge_row_panics_on_non_gauge() {
        let _ = TopicGauge::<()>::row(&fixture::TABLE.metrics()[2]);
    }

    #[test]
    fn topic_table_renders_across_owners_and_omits_non_running_samples() {
        let manifest = TopicManifest::new(vec![entry(0x01, "alpha"), entry(0x02, "beta")]).unwrap();
        let starter_fd =
            TopicMetricsPage::create(&fixture::TABLE, "starter", manifest.len()).unwrap();
        let starter_ro = ReadOnlyTopicPage::map(
            reopened_read_only(&starter_fd),
            &fixture::TABLE,
            "starter",
            manifest.len(),
        )
        .unwrap();

        let ingest_fd =
            TopicMetricsPage::create(&fixture::TABLE, "ingest-worker", manifest.len()).unwrap();
        let ingest_page =
            TopicMetricsPage::start(&ingest_fd, &fixture::TABLE, "ingest-worker", &manifest)
                .unwrap();
        ingest_page.add(id(0x01), fixture::APPENDS, 3);
        ingest_page.add(id(0x99), fixture::APPENDS, 7);
        ingest_page.add(id(0x01), fixture::CPU, 1_500_000);

        let query_fd =
            TopicMetricsPage::create(&fixture::TABLE, "query-worker", manifest.len()).unwrap();
        let query_page =
            TopicMetricsPage::start(&query_fd, &fixture::TABLE, "query-worker", &manifest).unwrap();
        query_page.time(
            id(0x02),
            fixture::RUN_DURATION.at(FixtureMethod::Show),
            Duration::from_micros(2),
        );
        query_page.observe(
            id(0x88),
            fixture::RUN_DURATION.at(FixtureMethod::Search),
            10,
        );

        let mut out = Vec::new();
        fixture::TABLE.render(
            &manifest,
            &[
                ("starter", &starter_ro),
                ("ingest-worker", &ingest_page),
                ("query-worker", &query_page),
            ],
            &mut out,
        );
        let text = String::from_utf8(out).unwrap();
        let id1 = "01".repeat(16);
        let id2 = "02".repeat(16);
        for expected in [
            format!("taipe_storage_topic_log_bytes{{process=\"starter\",topic=\"{id1}\"}} 0"),
            "taipe_storage_topic_log_bytes{process=\"starter\",topic=\"other\"} 0".to_owned(),
            format!(
                "taipe_ingest_topic_appends_total{{process=\"ingest-worker\",topic=\"{id1}\"}} 3"
            ),
            "taipe_ingest_topic_appends_total{process=\"ingest-worker\",topic=\"other\"} 7"
                .to_owned(),
            format!(
                "taipe_ingest_topic_cpu_seconds_total{{process=\"ingest-worker\",topic=\"{id1}\"}} 1.500000"
            ),
            format!(
                "taipe_query_topic_run_duration_seconds_bucket{{process=\"query-worker\",topic=\"{id2}\",method=\"show\",le=\"0.000002\"}} 1"
            ),
            "taipe_query_topic_run_duration_seconds_bucket{process=\"query-worker\",topic=\"other\",method=\"search\",le=\"+Inf\"} 1".to_owned(),
            "taipe_query_topic_run_duration_seconds_sum{process=\"query-worker\",topic=\"other\",method=\"search\"} 0.000010".to_owned(),
            "taipe_query_topic_run_duration_seconds_count{process=\"query-worker\",topic=\"other\",method=\"search\"} 1".to_owned(),
        ] {
            assert!(
                text.lines().any(|line| line == expected),
                "missing line:\n{expected}\nin:\n{text}"
            );
        }

        let mut without_query = Vec::new();
        fixture::TABLE.render(&manifest, &[("starter", &starter_ro)], &mut without_query);
        let without_query = String::from_utf8(without_query).unwrap();
        assert!(without_query.contains("# TYPE taipe_query_topic_run_duration_seconds histogram"));
        assert!(!without_query.contains("taipe_query_topic_run_duration_seconds_bucket"));
    }

    #[test]
    fn topic_page_rejects_wrong_size_or_non_owner() {
        let manifest = TopicManifest::new(vec![entry(1, "a")]).unwrap();
        assert_eq!(
            TopicMetricsPage::create(&fixture::TABLE, "verifier", 1)
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            TopicMetricsPage::create(&fixture::TABLE, "starter", TopicManifest::MAX_TOPICS + 1)
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidData
        );

        let wrong_size = SharedTable::create(1).unwrap();
        assert_eq!(
            TopicMetricsPage::start(&wrong_size, &fixture::TABLE, "starter", &manifest)
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            ReadOnlyTopicPage::map(&wrong_size, &fixture::TABLE, "starter", manifest.len())
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            ReadOnlyTopicPage::map(&wrong_size, &fixture::TABLE, "verifier", manifest.len())
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidData
        );
        let too_many_slots = SharedTable::create(
            (TopicManifest::MAX_TOPICS + 2) * fixture::TABLE.slots_for("starter"),
        )
        .unwrap();
        assert_eq!(
            ReadOnlyTopicPage::map(
                reopened_read_only(&too_many_slots),
                &fixture::TABLE,
                "starter",
                TopicManifest::MAX_TOPICS + 1,
            )
            .err()
            .unwrap()
            .kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn memory_and_noop_topic_metrics_match_contract() {
        let manifest = TopicManifest::new(vec![entry(1, "a")]).unwrap();
        let mem = MemoryTopicMetrics::new(&manifest);
        mem.add(id(1), fixture::APPENDS, 4);
        mem.add(id(2), fixture::APPENDS, 9);
        assert_eq!(mem.counter(TopicSlot::Tracked(0), fixture::APPENDS), 4);
        assert_eq!(mem.counter(TopicSlot::Other, fixture::APPENDS), 9);

        fixture::LOG_BYTES.set_snapshot(&mem, [(id(1), 100), (id(2), 200), (id(3), 50)]);
        assert_eq!(mem.gauge(TopicSlot::Tracked(0), fixture::LOG_BYTES), 100);
        assert_eq!(mem.gauge(TopicSlot::Other, fixture::LOG_BYTES), 250);

        mem.observe(id(1), fixture::RUN_DURATION.at(FixtureMethod::Search), 1);
        mem.observe(id(2), fixture::RUN_DURATION.at(FixtureMethod::Show), 5);
        assert_eq!(
            mem.histogram(
                TopicSlot::Tracked(0),
                fixture::RUN_DURATION.at(FixtureMethod::Search)
            ),
            Observed {
                buckets: vec![1, 0],
                above: 0,
                sum: 1
            }
        );
        assert_eq!(
            mem.histogram(
                TopicSlot::Other,
                fixture::RUN_DURATION.at(FixtureMethod::Show)
            ),
            Observed {
                buckets: vec![0, 0],
                above: 1,
                sum: 5
            }
        );

        let noop = NoopTopicMetrics;
        assert_eq!(noop.tracked_len(), 0);
        assert_eq!(noop.slot_of(id(1)), TopicSlot::Other);
        noop.add(id(1), fixture::APPENDS, 1);
        fixture::LOG_BYTES.set_snapshot(&noop, [(id(1), 10)]);
        noop.observe(id(1), fixture::RUN_DURATION.at(FixtureMethod::Search), 1);
    }

    #[test]
    fn empty_manifest_routes_all_topics_to_other_and_saturates_gauge_snapshots() {
        let empty = TopicManifest::empty();
        let fd = TopicMetricsPage::create(&fixture::TABLE, "starter", 0).unwrap();
        let page = TopicMetricsPage::start(&fd, &fixture::TABLE, "starter", &empty).unwrap();
        fixture::LOG_BYTES.set_snapshot(&page, [(id(1), u64::MAX), (id(2), 10)]);
        assert_eq!(page.gauge(TopicSlot::Other, fixture::LOG_BYTES), u64::MAX);

        let mut out = Vec::new();
        fixture::TABLE.render(&empty, &[("starter", &page)], &mut out);
        let text = String::from_utf8(out).unwrap();
        assert!(text.lines().any(|line| {
            line == "taipe_storage_topic_log_bytes{process=\"starter\",topic=\"other\"} 18446744073709551615"
        }));
    }

    #[test]
    fn topic_labels_names_manifest_errors_and_read_only_accessors() {
        assert_eq!(QueryTopicMethod::Search.index(), 0);
        assert_eq!(QueryTopicMethod::Show.index(), 1);
        assert_eq!(QueryTopicMethod::Search.value(), "search");
        assert_eq!(QueryTopicMethod::Show.value(), "show");

        let empty = TopicManifest::empty();
        assert!(empty.is_empty());
        let manifest = TopicManifest::new(vec![entry(0x01, "alpha"), entry(0x02, "beta")]).unwrap();
        assert!(!manifest.is_empty());

        let errors = [
            (
                ManifestError::TooManyTopics { count: 129 },
                "topic manifest lists 129 topics, above the maximum of 128",
            ),
            (
                ManifestError::InvalidNameLength { len: 0 },
                "topic name length 0 is outside 1..=128",
            ),
            (
                ManifestError::DuplicateId,
                "topic manifest holds duplicate topic ids",
            ),
            (
                ManifestError::InvalidLength { len: 3 },
                "topic manifest length 3 is outside 4..=18692",
            ),
            (ManifestError::Truncated, "topic manifest is truncated"),
            (
                ManifestError::OutOfOrderOrDuplicate,
                "topic manifest ids are not strictly ascending",
            ),
            (
                ManifestError::InvalidUtf8,
                "topic manifest name is not valid UTF-8",
            ),
            (
                ManifestError::TrailingBytes,
                "topic manifest holds trailing bytes",
            ),
        ];
        for (error, expected) in errors {
            assert_eq!(error.to_string(), expected);
        }

        assert_eq!(
            INGEST_TOPIC_APPENDS.name(),
            "taipe_ingest_topic_appends_total"
        );
        assert_eq!(
            STORAGE_TOPIC_LOG_BYTES.name(),
            "taipe_storage_topic_log_bytes"
        );
        assert_eq!(
            QUERY_TOPIC_RUN_DURATION.name(),
            "taipe_query_topic_run_duration_seconds"
        );
        assert_eq!(
            QUERY_TOPIC_RUN_DURATION.at(QueryTopicMethod::Show).name(),
            "taipe_query_topic_run_duration_seconds"
        );

        let ingest_fd =
            TopicMetricsPage::create(&TOPIC_TABLE, "ingest-worker", manifest.len()).unwrap();
        let ingest_page =
            TopicMetricsPage::start(&ingest_fd, &TOPIC_TABLE, "ingest-worker", &manifest).unwrap();
        let ingest_ro = ReadOnlyTopicPage::map(
            reopened_read_only(&ingest_fd),
            &TOPIC_TABLE,
            "ingest-worker",
            manifest.len(),
        )
        .unwrap();
        let mem = MemoryTopicMetrics::new(&manifest);

        assert_eq!(TopicMetricsRead::tracked_len(&ingest_page), 2);
        assert_eq!(TopicMetricsRead::tracked_len(&ingest_ro), 2);
        assert_eq!(TopicMetricsRead::tracked_len(&mem), 2);
        assert_eq!(TopicMetricsWrite::tracked_len(&ingest_page), 2);
        assert_eq!(TopicMetricsWrite::tracked_len(&mem), 2);

        ingest_page.add(id(0x01), INGEST_TOPIC_APPENDS, 5);
        ingest_page.add(id(0x02), INGEST_TOPIC_APPENDS, 11);
        ingest_page.add(id(0x99), INGEST_TOPIC_APPENDS, 17);
        assert_eq!(
            ingest_ro.counter(TopicSlot::Tracked(0), INGEST_TOPIC_APPENDS),
            5
        );
        assert_eq!(
            ingest_ro.counter(TopicSlot::Tracked(1), INGEST_TOPIC_APPENDS),
            11
        );
        assert_eq!(
            ingest_ro.counter(TopicSlot::Other, INGEST_TOPIC_APPENDS),
            17
        );
    }

    #[test]
    fn topic_page_start_zeroes_all_gauges_across_multi_slot_stride() {
        let manifest = TopicManifest::new(vec![entry(0x01, "alpha"), entry(0x02, "beta")]).unwrap();
        assert_eq!(TOPIC_TABLE.slots_for("starter"), 2);

        let fd = TopicMetricsPage::create(&TOPIC_TABLE, "starter", manifest.len()).unwrap();
        let page = TopicMetricsPage::start(&fd, &TOPIC_TABLE, "starter", &manifest).unwrap();
        STORAGE_TOPIC_LOG_BYTES
            .set_snapshot(&page, [(id(0x01), 10), (id(0x02), 20), (id(0x99), 30)]);
        STORAGE_TOPIC_INDEX_BYTES
            .set_snapshot(&page, [(id(0x01), 40), (id(0x02), 50), (id(0x99), 60)]);
        assert_eq!(
            page.gauge(TopicSlot::Tracked(0), STORAGE_TOPIC_LOG_BYTES),
            10
        );
        assert_eq!(
            page.gauge(TopicSlot::Tracked(1), STORAGE_TOPIC_LOG_BYTES),
            20
        );
        assert_eq!(page.gauge(TopicSlot::Other, STORAGE_TOPIC_LOG_BYTES), 30);
        assert_eq!(
            page.gauge(TopicSlot::Tracked(0), STORAGE_TOPIC_INDEX_BYTES),
            40
        );
        assert_eq!(
            page.gauge(TopicSlot::Tracked(1), STORAGE_TOPIC_INDEX_BYTES),
            50
        );
        assert_eq!(page.gauge(TopicSlot::Other, STORAGE_TOPIC_INDEX_BYTES), 60);
        drop(page);

        let restarted = TopicMetricsPage::start(&fd, &TOPIC_TABLE, "starter", &manifest).unwrap();
        for slot in [
            TopicSlot::Tracked(0),
            TopicSlot::Tracked(1),
            TopicSlot::Other,
        ] {
            assert_eq!(
                restarted.gauge(slot, STORAGE_TOPIC_LOG_BYTES),
                0,
                "{slot:?}"
            );
            assert_eq!(
                restarted.gauge(slot, STORAGE_TOPIC_INDEX_BYTES),
                0,
                "{slot:?}"
            );
        }
    }

    #[test]
    fn topic_page_accepts_max_topics_and_snapshots_every_slot() {
        let entries: Vec<TopicEntry> = (0..TopicManifest::MAX_TOPICS)
            .map(|i| {
                #[expect(clippy::cast_possible_truncation)]
                entry(i as u8, &format!("topic-{i:03}"))
            })
            .collect();
        let manifest = TopicManifest::new(entries).unwrap();
        assert_eq!(manifest.len(), TopicManifest::MAX_TOPICS);

        let fd =
            TopicMetricsPage::create(&TOPIC_TABLE, "starter", TopicManifest::MAX_TOPICS).unwrap();
        let page = TopicMetricsPage::start(&fd, &TOPIC_TABLE, "starter", &manifest).unwrap();
        let ro = ReadOnlyTopicPage::map(
            reopened_read_only(&fd),
            &TOPIC_TABLE,
            "starter",
            TopicManifest::MAX_TOPICS,
        )
        .unwrap();

        let mut values: Vec<([u8; 16], u64)> = (0..TopicManifest::MAX_TOPICS)
            .map(|i| {
                #[expect(clippy::cast_possible_truncation)]
                (id(i as u8), (i as u64 + 1) * 100)
            })
            .collect();
        values.push((id(0xfe), 500));
        values.push((id(0xff), 700));
        STORAGE_TOPIC_LOG_BYTES.set_snapshot(&page, values);

        for i in 0..TopicManifest::MAX_TOPICS {
            let expected = (i as u64 + 1) * 100;
            assert_eq!(
                page.gauge(TopicSlot::Tracked(i), STORAGE_TOPIC_LOG_BYTES),
                expected
            );
            assert_eq!(
                ro.gauge(TopicSlot::Tracked(i), STORAGE_TOPIC_LOG_BYTES),
                expected
            );
        }
        assert_eq!(page.gauge(TopicSlot::Other, STORAGE_TOPIC_LOG_BYTES), 1200);
        assert_eq!(ro.gauge(TopicSlot::Other, STORAGE_TOPIC_LOG_BYTES), 1200);
    }

    #[test]
    fn topic_info_emitter_resumes_across_tiny_buffers() {
        let empty = TopicManifest::empty();
        let mut expected_empty = Vec::new();
        empty.render_info(&mut expected_empty);
        let mut emitter = TopicInfoEmitter::default();
        let mut streamed_empty = Vec::new();
        let mut tiny = [0u8; 4];
        loop {
            let mut writer = SliceWriter::new(&mut tiny);
            let done = emitter.fill(&empty, &mut writer);
            let n = writer.pos();
            assert!(n > 0 || done, "stalled on empty manifest");
            streamed_empty.extend_from_slice(&tiny[..n]);
            if done {
                break;
            }
        }
        assert_eq!(streamed_empty, expected_empty);

        let manifest = TopicManifest::new(vec![
            entry(0x01, &"a".repeat(62)),
            entry(0x02, "é\\a\"b\nc"),
        ])
        .unwrap();
        let mut expected = Vec::new();
        manifest.render_info(&mut expected);

        for cap in [64usize, 65, 67] {
            let mut emitter = TopicInfoEmitter::default();
            let mut streamed = Vec::new();
            let mut buf = vec![0u8; cap];
            loop {
                let mut writer = SliceWriter::new(&mut buf);
                let done = emitter.fill(&manifest, &mut writer);
                let n = writer.pos();
                assert!(n > 0 || done, "stalled at cap={cap}");
                streamed.extend_from_slice(&buf[..n]);
                if done {
                    break;
                }
            }
            assert_eq!(streamed, expected, "mismatch at cap={cap}");
        }
    }
}
