//! The table of every metric the server exports, and the identifiers code
//! records them through.

use std::marker::PhantomData;
use std::time::Duration;

/// Declares a [`Table`] in a static, and one identifier constant per metric.
///
/// Each row is `NAME: kind<Labels>(spec) "name" ["owner", ...] "help";`,
/// where `kind` is `counter`, `gauge` or `histogram`, `<Labels>` is
/// optional, a counter may take `(unit)`, and only a histogram takes
/// `(buckets)`. A row's slots follow those of the rows above it. The macro
/// declares private items `Row` and `ROWS`, so a module holds at most one
/// table.
#[macro_export]
macro_rules! table {
    (
        $vis:vis static $table:ident;
        $(
            $row_vis:vis $id:ident: $kind:ident $(<$labels:ty>)? $(($spec:expr))?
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
                    $crate::table!(@kind $kind $(($spec))?),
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
    (@kind counter) => { $crate::Kind::Counter($crate::CounterUnit::Count) };
    (@kind counter ($unit:expr)) => { $crate::Kind::Counter($unit) };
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
    pub STARTS: counter<Process> "taipe_starter_process_starts_total" ["starter"]
        "Times the starter spawned the process.";
    pub START_TIMESTAMP: gauge<Process> "taipe_starter_process_start_timestamp_seconds" ["starter"]
        "Wall-clock time of the process's last spawn, in whole seconds since the Unix epoch.";
    pub RUNNING: gauge<Process> "taipe_starter_process_running" ["starter"]
        "1 from the process's spawn until the starter reaps it, else 0.";
    pub NOT_SERVING: gauge<Process> "taipe_starter_process_not_serving" ["starter"]
        "1 while the process is one of the incarnation's and the starter does not take it to serve, as of the starter's last reading of the serving slots, else 0.";
    pub EXITS: counter<Process> "taipe_starter_process_exits_total" ["starter"]
        "Exits of the process the starter reaped.";
    pub EXITS_FAILED: counter<(Process, ExitReason)>
        "taipe_starter_process_exits_failed_total" ["starter"]
        "Exits of the process the starter reaped that failed, by reason.";
    pub LAST_EXIT_FAILED: gauge<(Process, ExitReason)>
        "taipe_starter_process_last_exit_failed" ["starter"]
        "1 for the reason the process's last reaped exit failed with; 0 for every reason if it succeeded or none was reaped.";
    pub PRESSURE_KILLS: counter<Process> "taipe_starter_memory_pressure_kills_total" ["starter"]
        "Times the starter killed the process to relieve memory pressure.";
    pub INJECTIONS: counter<(Process, Fault)> "taipe_starter_chaos_injections_total" ["starter"]
        "Faults the starter injected into the process, by fault; not those chaos only reports when leashed.";
    pub CGROUP_MEMORY_CURRENT: gauge<Cgroup> "taipe_starter_cgroup_memory_current_bytes" ["starter"]
        "Current memory usage of the cgroup, in bytes (`memory.current`), as of the starter's last sample; 0 without cgroups or the memory controller.";
    pub CGROUP_MEMORY_PEAK: gauge<Cgroup> "taipe_starter_cgroup_memory_peak_bytes" ["starter"]
        "Peak memory usage of the cgroup, in bytes (`memory.peak`, Linux 5.19+), as of the starter's last sample; 0 without cgroups, the memory controller or `memory.peak`.";
    pub CGROUP_MEMORY_MAX: gauge<Cgroup> "taipe_starter_cgroup_memory_max_bytes" ["starter"]
        "Memory limit of the cgroup, in bytes: `memory.max`, or the finite `RLIMIT_DATA` limit the starter applies without cgroups or the memory controller; for `server`, the tighter of `server/memory.max` (or `resources.memory` without cgroups or the memory controller) and the `memory.max` of the cgroup the starter started in, as of the starter's last sample; 0 if unlimited or 0.";
    pub CGROUP_OOM_KILLS: counter<Cgroup> "taipe_starter_cgroup_oom_kills_total" ["starter"]
        "Out-of-memory kills in the cgroup (`memory.events` `oom_kill`) since the incarnation started, as of the starter's last sample; 0 without cgroups or the memory controller.";
    pub CGROUP_CPU_USAGE: counter<Cgroup>(CounterUnit::Micros)
        "taipe_starter_cgroup_cpu_usage_seconds_total" ["starter"]
        "CPU time used by the cgroup (`cpu.stat` `usage_usec`) since the incarnation started, in seconds, as of the starter's last sample; 0 without cgroups or `cpu.stat`.";
    pub CGROUP_CPU_THROTTLED_PERIODS: counter<Cgroup>
        "taipe_starter_cgroup_cpu_throttled_periods_total" ["starter"]
        "Periods in which the cgroup was throttled by its CPU cap (`cpu.stat` `nr_throttled`) since the incarnation started, as of the starter's last sample; 0 without cgroups or the cpu controller.";
    pub CGROUP_CPU_THROTTLED: counter<Cgroup>(CounterUnit::Micros)
        "taipe_starter_cgroup_cpu_throttled_seconds_total" ["starter"]
        "Time the cgroup spent throttled by its CPU cap (`cpu.stat` `throttled_usec`) since the incarnation started, in seconds, as of the starter's last sample; 0 without cgroups or the cpu controller.";
    pub CGROUP_MEMORY_PRESSURE: counter<(Cgroup, PressureKind)>(CounterUnit::Micros)
        "taipe_starter_cgroup_memory_pressure_seconds_total" ["starter"]
        "Time tasks in the cgroup spent stalled on memory (`memory.pressure` `some` and `full` `total`) since the incarnation started, in seconds, as of the starter's last sample; 0 without cgroups or pressure stall information.";
    pub CGROUP_IO_PRESSURE: counter<(Cgroup, PressureKind)>(CounterUnit::Micros)
        "taipe_starter_cgroup_io_pressure_seconds_total" ["starter"]
        "Time tasks in the cgroup spent stalled on I/O (`io.pressure` `some` and `full` `total`) since the incarnation started, in seconds, as of the starter's last sample; 0 without cgroups or pressure stall information.";
    pub INGEST_REQUESTS: counter "taipe_ingest_requests_total" ["ingest-front"]
        "Heads and appends the ingest front read from collectors, those it refused as busy included.";
    pub INGEST_REQUESTS_FAILED: counter<IngestFailure> "taipe_ingest_requests_failed_total"
        ["ingest-front"]
        "Requests the ingest front read and gave no outcome of the log, by reason: refused as busy, denied, answered unavailable, or left unanswered, those whose connection ended before their answer included. A request counts by its own answer even if the collector never receives it; one answered successfully after an earlier request of its connection was denied or rejected counts as no failure, though the collector never receives its answer.";
    pub INGEST_CONNECTIONS: gauge "taipe_ingest_connections" ["ingest-front"]
        "Connections the ingest front serves past their handshake, fenced ones still draining included.";
    pub INGEST_IN_FLIGHT_BYTES: gauge "taipe_ingest_in_flight_bytes" ["ingest-front"]
        "Bytes of `ingest.front.memory_budget` held for requests read and not yet answered, as of the front's last read, answer or end of a connection.";
    pub INGEST_APPENDS: counter "taipe_ingest_appends_total" ["ingest-worker"]
        "Appends the ingest worker committed, empty ones included; not a duplicate or a conflict.";
    pub INGEST_ENTRIES: counter "taipe_ingest_entries_total" ["ingest-worker"]
        "Entries the ingest worker's appends committed.";
    pub INGEST_LINE_BYTES: counter "taipe_ingest_line_bytes_total" ["ingest-worker"]
        "Line bytes of the entries the ingest worker's appends committed.";
    pub INGEST_STORED_BYTES: counter "taipe_ingest_stored_bytes_total" ["ingest-worker"]
        "Stored bytes of the entries the ingest worker's appends committed.";
    pub INGEST_COMMIT_DURATION: histogram(Buckets::micros(4, 24)) "taipe_ingest_commit_duration_seconds"
        ["ingest-worker"]
        "From the ingest worker handing an append to its topic's log to the log's return, for each append the log committed: checks, redaction, compression and the transaction.";
    pub INDEX_ENTRIES: counter "taipe_index_entries_total" ["indexer"]
        "Entries the indexer indexed.";
    pub INDEX_LINE_BYTES: counter "taipe_index_line_bytes_total" ["indexer"]
        "Line bytes of the entries the indexer indexed.";
    pub INDEX_DOCS: counter "taipe_index_docs_total" ["indexer"]
        "Docs the indexer wrote for the entries it indexed, placeholder docs of skipped entries included.";
    pub INDEX_DOC_TEXT_BYTES: counter "taipe_index_doc_text_bytes_total" ["indexer"]
        "Doc text bytes of the docs the indexer wrote.";
    pub INDEX_UNRECOGNISED_ENTRIES: counter "taipe_index_unrecognised_entries_total" ["indexer"]
        "Entries whose harness has no parser that the indexer folded into an index since the server started, not a skipped or a lost entry; a server restart starts it from zero though the indexes keep such entries. The indexer counts again the entries it folds again into an index rebuilt or rewound, and a batch folded just before the indexer is killed goes uncounted.";
    pub INDEX_BATCH_DURATION: histogram(Buckets::micros(6, 26)) "taipe_index_batch_duration_seconds"
        ["indexer"]
        "From the indexer reading a batch of a topic's entries from its log to the index holding them, for each batch that indexed an entry.";
    pub INDEX_TRAININGS: counter "taipe_index_trainings_total" ["indexer"]
        "Dictionaries the indexer trained for an index.";
    pub INDEX_TRAINING_DURATION: histogram(Buckets::micros(10, 28))
        "taipe_index_training_duration_seconds" ["indexer"]
        "From the indexer starting the training of an index's dictionary to its end, whether or not it trained one.";
    pub INDEX_TOPICS_BEHIND: gauge "taipe_index_topics_behind" ["indexer"]
        "Topics whose log ended past their index's position, as of the indexer's last reading of each log's end: when it finds the topic, at the start of a round once `indexer.poll` has passed since the last reading, and raised by each batch it indexes past it; so this gauge and the other `taipe_index_*_behind` gauges can lag the logs by up to `indexer.poll` plus a round. A topic whose index position the indexer does not know, because it has not read it since it started or a recovery of it failed, counts as at position 0.";
    pub INDEX_ENTRIES_BEHIND: gauge "taipe_index_entries_behind" ["indexer"]
        "Entries of every topic's log past its index's position, as of the indexer's last reading of each log's end, counted as for `taipe_index_topics_behind`.";
    pub INDEX_LARGEST_TOPIC_ENTRIES_BEHIND: gauge "taipe_index_largest_topic_entries_behind" ["indexer"]
        "Entries past its index's position of the topic furthest behind, as of the indexer's last reading of each log's end, counted as for `taipe_index_topics_behind`.";
    pub STORAGE_CHECKPOINT_DURATION: histogram(Buckets::micros(4, 24))
        "taipe_storage_checkpoint_duration_seconds" ["ingest-worker", "indexer"]
        "From the checkpointer starting a database's checkpoint to its end: a passive one, then a truncation if the WAL is past `checkpoints.wal_limit`; failed ones left out.";
    pub STORAGE_BYTES: gauge<StorageTree> "taipe_storage_bytes" ["starter"]
        "Allocated bytes on disk (`st_blocks * 512`) of regular files under the tree, as of the starter's last sample.";
    pub STORAGE_FILESYSTEM_BYTES: gauge "taipe_storage_filesystem_bytes" ["starter"]
        "Total size of the filesystem holding `data`, in bytes (`f_blocks * f_frsize`, or `f_bsize` if `f_frsize` is 0), as of the starter's last sample; 0 if unavailable.";
    pub STORAGE_FILESYSTEM_AVAILABLE_BYTES: gauge "taipe_storage_filesystem_available_bytes" ["starter"]
        "Bytes available to unprivileged processes on the filesystem holding `data` (`f_bavail * f_frsize`, or `f_bsize` if `f_frsize` is 0), as of the starter's last sample; 0 if unavailable.";
    pub QUERY_REQUESTS: counter<QueryMethod> "taipe_query_requests_total" ["query-front"]
        "Searches, shows and lists the query front read from query clients, by method.";
    pub QUERY_REQUESTS_FAILED: counter<(QueryMethod, QueryFailure)>
        "taipe_query_requests_failed_total" ["query-front"]
        "Searches, shows and lists the query front read that got no answer of the query worker running them, by method and reason: `busy`, refused because the request's identity's or topic's queue was full or too little of its budget, `query.front.search_budget` for a search and `query.front.show_budget` for a show or a list, was left at its turn; `deadline`, run past that budget; `denied`, denied by the ACL server and answered by the query worker under the denial voucher, an `INVALID` answer included; `unavailable`, answered unavailable; or `unanswered`, left unanswered, those whose connection ended before their answer included. An answer of the query worker running the request counts as no failure, one refusing it as invalid, not indexed, stale or ambiguous included. A request counts by its own answer even if the query client never receives it.";
    pub QUERY_WAIT_DURATION: histogram(Buckets::micros(4, 24)) "taipe_query_wait_duration_seconds"
        ["query-front"]
        "From the query front queueing a request for the query worker to handing it to the worker, for each request handed over, denials included.";
    pub QUERY_RUN_DURATION: histogram<QueryMethod>(Buckets::micros(4, 24))
        "taipe_query_run_duration_seconds" ["query-worker"]
        "From the query worker taking a search, show or list from the query front to its answer, by method, for each that passed the worker's checks, those it refused as invalid, not indexed, stale or ambiguous included; denials left out.";
    pub QUERY_CANDIDATES: counter "taipe_query_candidates_total" ["query-worker"]
        "Candidates the index proposed that the query worker's searches with terms took, those of searches that failed included.";
    pub QUERY_DOCS_CHECKED: counter "taipe_query_docs_checked_total" ["query-worker"]
        "Docs whose text the query worker's searches read back and matched against their terms and excluded terms, those of searches that failed included.";
    pub QUERY_HITS: counter "taipe_query_hits_total" ["query-worker"]
        "Hits on the pages the query worker's searches returned.";
    pub WEB_HTTP_REQUESTS: counter<WebStatusClass> "taipe_web_http_requests_total" ["web"]
        "HTTP responses the web server sent, by status class (`1xx` for `101 Switching Protocols` WebSocket upgrades).";
    pub WEB_WS_CONNECTIONS: gauge "taipe_web_ws_connections" ["web"]
        "Active WebSocket connections the web server bridges to the query front.";
    pub WEB_WS_BYTES: counter<WebDirection> "taipe_web_ws_bytes_total" ["web"]
        "WebSocket binary payload bytes bridged by the web server, by direction (`in` from browsers, `out` to browsers).";
    pub WEB_ORIGIN_REJECTIONS: counter "taipe_web_origin_rejections_total" ["web"]
        "WebSocket upgrade requests the web server rejected with `403 Forbidden` during `Origin` validation.";
}

/// HTTP response status class recorded by the web server.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum WebStatusClass {
    Informational,
    Success,
    Redirection,
    ClientError,
    ServerError,
}

impl WebStatusClass {
    /// Classifies an HTTP status code into its status class.
    pub const fn from_status(status: u16) -> Option<Self> {
        match status {
            100..=199 => Some(Self::Informational),
            200..=299 => Some(Self::Success),
            300..=399 => Some(Self::Redirection),
            400..=499 => Some(Self::ClientError),
            500..=599 => Some(Self::ServerError),
            _ => None,
        }
    }
}

impl Label for WebStatusClass {
    const NAME: &'static str = "class";
    const VALUES: &'static [&'static str] = &["1xx", "2xx", "3xx", "4xx", "5xx"];

    fn index(self) -> usize {
        self as usize
    }
}

/// Direction of WebSocket binary payload bytes bridged by the web server.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum WebDirection {
    In,
    Out,
}

impl Label for WebDirection {
    const NAME: &'static str = "direction";
    const VALUES: &'static [&'static str] = &["in", "out"];

    fn index(self) -> usize {
        self as usize
    }
}

/// A storage tree whose allocated bytes the starter samples.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StorageTree {
    Logs,
    Indexes,
    Control,
    Tmp,
}

impl Label for StorageTree {
    const NAME: &'static str = "tree";
    const VALUES: &'static [&'static str] = &["logs", "indexes", "control", "tmp"];

    fn index(self) -> usize {
        self as usize
    }
}

/// A query CLI's method, as the query metrics label it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum QueryMethod {
    Search,
    Show,
    List,
}

impl Label for QueryMethod {
    const NAME: &'static str = "method";
    const VALUES: &'static [&'static str] = &["search", "show", "list"];

    fn index(self) -> usize {
        self as usize
    }
}

/// Why the query front gave a request read no answer of the query worker
/// running it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum QueryFailure {
    /// Refused as busy: its identity's or its topic's queue was full, or too
    /// little of its search or show budget was left at its turn.
    Busy,
    /// Run past its search or show budget.
    Deadline,
    /// Denied by the ACL server, and answered by the query worker under the
    /// denial voucher, `DENIED` or `INVALID`.
    Denied,
    /// Answered unavailable.
    Unavailable,
    /// Left unanswered: the ACL server or the query worker refused a check,
    /// or its connection ended before its answer.
    Unanswered,
}

impl Label for QueryFailure {
    const NAME: &'static str = "reason";
    const VALUES: &'static [&'static str] =
        &["busy", "deadline", "denied", "unavailable", "unanswered"];

    fn index(self) -> usize {
        self as usize
    }
}

/// Why the ingest front gave a request read no outcome of the log.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum IngestFailure {
    /// Refused as busy, past the memory budget.
    Busy,
    /// Denied by the topic registry or the ingest worker.
    Denied,
    /// Answered unavailable: storage failed, the log is stopped, a voucher
    /// expired, or a peer did not answer.
    Unavailable,
    /// Left unanswered: the ACL server or the ingest worker refused a check,
    /// or the connection stopped taking requests after a denial.
    Unanswered,
}

impl Label for IngestFailure {
    const NAME: &'static str = "reason";
    const VALUES: &'static [&'static str] = &["busy", "denied", "unavailable", "unanswered"];

    fn index(self) -> usize {
        self as usize
    }
}

/// A process the starter runs, as the starter's metrics label it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Process {
    IngestFront,
    IngestWorker,
    IngestAcl,
    QueryFront,
    QueryWorker,
    QueryAcl,
    IngestKeyHolder,
    QueryKeyHolder,
    Indexer,
    Verifier,
    Admin,
    Backup,
    Metrics,
    Web,
}

impl Label for Process {
    const NAME: &'static str = "process";
    const VALUES: &'static [&'static str] = &[
        "ingest-front",
        "ingest-worker",
        "ingest-acl",
        "query-front",
        "query-worker",
        "query-acl",
        "ingest-key-holder",
        "query-key-holder",
        "indexer",
        "verifier",
        "admin",
        "backup",
        "metrics",
        "web",
    ];

    fn index(self) -> usize {
        self as usize
    }
}

/// Why an exit failed: it exited with a nonzero code, or was killed for a
/// system call outside its filter, by the out-of-memory killer, or by
/// another signal.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ExitReason {
    Code,
    Sandbox,
    Oom,
    Signal,
}

impl Label for ExitReason {
    const NAME: &'static str = "reason";
    const VALUES: &'static [&'static str] = &["code", "sandbox", "oom", "signal"];

    fn index(self) -> usize {
        self as usize
    }
}

/// A fault chaos injects.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Fault {
    Kill,
    Stop,
    Slow,
    Squeeze,
}

impl Label for Fault {
    const NAME: &'static str = "fault";
    const VALUES: &'static [&'static str] = &["kill", "stop", "slow", "squeeze"];

    fn index(self) -> usize {
        self as usize
    }
}

/// A cgroup the starter samples: the parent `server` cgroup, or a process's
/// leaf cgroup.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Cgroup {
    Server,
    Process(Process),
}

impl Label for Cgroup {
    const NAME: &'static str = "cgroup";
    const VALUES: &'static [&'static str] = &[
        "server",
        "ingest-front",
        "ingest-worker",
        "ingest-acl",
        "query-front",
        "query-worker",
        "query-acl",
        "ingest-key-holder",
        "query-key-holder",
        "indexer",
        "verifier",
        "admin",
        "backup",
        "metrics",
        "web",
    ];

    fn index(self) -> usize {
        match self {
            Self::Server => 0,
            Self::Process(process) => 1 + process.index(),
        }
    }
}

/// Which stall line of a cgroup pressure file a counter reads.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PressureKind {
    Some,
    Full,
}

impl Label for PressureKind {
    const NAME: &'static str = "kind";
    const VALUES: &'static [&'static str] = &["some", "full"];

    fn index(self) -> usize {
        self as usize
    }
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
pub enum CounterUnit {
    Count,
    /// Whole microseconds, rendered in decimal seconds to six decimal places.
    Micros,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Counter(CounterUnit),
    Gauge,
    Histogram(Buckets),
}

impl Kind {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Counter(_) => "counter",
            Self::Gauge => "gauge",
            Self::Histogram(_) => "histogram",
        }
    }

    /// Returns the slots one series takes: a histogram's are one per bound,
    /// one for the values above the last bound, and one for the sum.
    pub(crate) const fn width(self) -> usize {
        match self {
            Self::Counter(_) | Self::Gauge => 1,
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

    /// Returns how many bounds the buckets have, the bucket above them
    /// aside.
    pub const fn bounds(self) -> usize {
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

    /// Returns the value of `self`, as a series carries it.
    fn value(self) -> &'static str {
        Self::VALUES[self.index()]
    }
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
    name: &'static str,
    labels: PhantomData<fn(L)>,
}

/// A gauge of a [`Table`], as [`Counter`] is a counter.
pub struct Gauge<L = ()> {
    first: usize,
    name: &'static str,
    labels: PhantomData<fn(L)>,
}

/// A histogram of a [`Table`], as [`Counter`] is a counter.
pub struct Histogram<L = ()> {
    first: usize,
    name: &'static str,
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
        assert!(matches!(metric.kind, Kind::Counter(_)), "not a counter");
        Self::slot(metric.first, metric.name)
    }

    /// Returns the series of `labels`.
    pub fn at(self, labels: L) -> Counter {
        Counter::slot(self.first + labels.series(), self.name)
    }
}

impl<L> Counter<L> {
    pub(crate) const fn slot(first: usize, name: &'static str) -> Self {
        Self {
            first,
            name,
            labels: PhantomData,
        }
    }

    pub(crate) fn first(self) -> usize {
        self.first
    }

    /// Returns the name of the metric.
    pub fn name(self) -> &'static str {
        self.name
    }
}

impl<L: Labels> Gauge<L> {
    #[doc(hidden)]
    #[must_use]
    pub const fn row(metric: &Metric) -> Self {
        assert!(matches!(metric.kind, Kind::Gauge), "not a gauge");
        Self::slot(metric.first, metric.name)
    }

    /// Returns the series of `labels`.
    pub fn at(self, labels: L) -> Gauge {
        Gauge::slot(self.first + labels.series(), self.name)
    }
}

impl<L> Gauge<L> {
    pub(crate) const fn slot(first: usize, name: &'static str) -> Self {
        Self {
            first,
            name,
            labels: PhantomData,
        }
    }

    pub(crate) fn first(self) -> usize {
        self.first
    }

    /// Returns the name of the metric.
    pub fn name(self) -> &'static str {
        self.name
    }
}

impl<L: Labels> Histogram<L> {
    #[doc(hidden)]
    #[must_use]
    pub const fn row(metric: &Metric) -> Self {
        let Kind::Histogram(buckets) = metric.kind else {
            panic!("not a histogram");
        };
        Self::slot(metric.first, metric.name, buckets)
    }

    /// Returns the series of `labels`.
    pub fn at(self, labels: L) -> Histogram {
        Histogram::slot(
            self.first + labels.series() * Kind::Histogram(self.buckets).width(),
            self.name,
            self.buckets,
        )
    }
}

impl<L> Histogram<L> {
    pub(crate) const fn slot(first: usize, name: &'static str, buckets: Buckets) -> Self {
        Self {
            first,
            name,
            buckets,
            labels: PhantomData,
        }
    }

    pub(crate) fn first(self) -> usize {
        self.first
    }

    /// Returns the name of the metric.
    pub fn name(self) -> &'static str {
        self.name
    }

    pub fn buckets(self) -> Buckets {
        self.buckets
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::time::Duration;

    use super::{
        Buckets, Cgroup, CounterUnit, Kind, Label, Metric, PressureKind, Process, StorageTree,
        TABLE, Table, Unit, WEB_HTTP_REQUESTS, WEB_ORIGIN_REJECTIONS, WEB_WS_BYTES,
        WEB_WS_CONNECTIONS, WebDirection, WebStatusClass,
    };
    use crate::MetricsWrite;
    use crate::conformance::{
        self, APPENDS, BEHIND, COMMIT_DURATION, FAILED, Method, RUN_DURATION, Reason,
    };

    const SUBSYSTEMS: [&str; 6] = ["ingest", "index", "query", "storage", "starter", "web"];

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
    fn the_starters_page_renders_every_process_at_zero_and_no_other_page_its_rows() {
        let mut out = Vec::new();
        TABLE.render(
            &[
                ("starter", &crate::MemoryMetrics::new()),
                ("indexer", &crate::MemoryMetrics::new()),
            ],
            &mut out,
        );
        let out = String::from_utf8(out).unwrap();
        let samples: Vec<&str> = out
            .lines()
            .filter(|line| {
                line.starts_with("taipe_starter_")
                    || line.starts_with("taipe_storage_bytes{")
                    || line.starts_with("taipe_storage_filesystem_")
            })
            .collect();
        assert_eq!(samples.len(), 14 * (6 + 4 + 4 + 4) + 15 * (7 + 2 + 2) + 6);
        assert!(
            out.lines()
                .filter(|line| {
                    !line.starts_with('#')
                        && !line.starts_with("taipe_starter_")
                        && !line.starts_with("taipe_storage_bytes{")
                        && !line.starts_with("taipe_storage_filesystem_")
                })
                .all(|line| line.contains("{process=\"indexer\""))
        );
        for line in &samples {
            let (series, value) = line.rsplit_once(' ').unwrap();
            let name = series.split_once('{').unwrap().0;
            let expected = if name.ends_with("_seconds_total") {
                "0.000000"
            } else {
                "0"
            };
            assert_eq!(value, expected, "{line}");
        }
        for line in [
            "taipe_starter_process_starts_total{process=\"ingest-front\"} 0",
            "taipe_starter_process_start_timestamp_seconds{process=\"backup\"} 0",
            "taipe_starter_process_running{process=\"indexer\"} 0",
            "taipe_starter_process_not_serving{process=\"admin\"} 0",
            "taipe_starter_process_exits_total{process=\"verifier\"} 0",
            "taipe_starter_process_exits_failed_total{process=\"query-worker\",reason=\"oom\"} 0",
            "taipe_starter_process_last_exit_failed{process=\"admin\",reason=\"signal\"} 0",
            "taipe_starter_memory_pressure_kills_total{process=\"query-key-holder\"} 0",
            "taipe_starter_chaos_injections_total{process=\"ingest-acl\",fault=\"squeeze\"} 0",
            "taipe_starter_process_starts_total{process=\"metrics\"} 0",
            "taipe_starter_process_starts_total{process=\"web\"} 0",
            "taipe_starter_cgroup_memory_current_bytes{process=\"starter\",cgroup=\"server\"} 0",
            "taipe_starter_cgroup_memory_peak_bytes{process=\"starter\",cgroup=\"indexer\"} 0",
            "taipe_starter_cgroup_memory_max_bytes{process=\"starter\",cgroup=\"metrics\"} 0",
            "taipe_starter_cgroup_memory_max_bytes{process=\"starter\",cgroup=\"web\"} 0",
            "taipe_starter_cgroup_oom_kills_total{process=\"starter\",cgroup=\"server\"} 0",
            "taipe_starter_cgroup_cpu_usage_seconds_total{process=\"starter\",cgroup=\"server\"} 0.000000",
            "taipe_starter_cgroup_cpu_throttled_periods_total{process=\"starter\",cgroup=\"query-worker\"} 0",
            "taipe_starter_cgroup_cpu_throttled_seconds_total{process=\"starter\",cgroup=\"query-worker\"} 0.000000",
            "taipe_starter_cgroup_memory_pressure_seconds_total{process=\"starter\",cgroup=\"server\",kind=\"some\"} 0.000000",
            "taipe_starter_cgroup_memory_pressure_seconds_total{process=\"starter\",cgroup=\"indexer\",kind=\"full\"} 0.000000",
            "taipe_starter_cgroup_io_pressure_seconds_total{process=\"starter\",cgroup=\"server\",kind=\"some\"} 0.000000",
            "taipe_starter_cgroup_io_pressure_seconds_total{process=\"starter\",cgroup=\"backup\",kind=\"full\"} 0.000000",
            "taipe_storage_bytes{process=\"starter\",tree=\"logs\"} 0",
            "taipe_storage_bytes{process=\"starter\",tree=\"indexes\"} 0",
            "taipe_storage_bytes{process=\"starter\",tree=\"control\"} 0",
            "taipe_storage_bytes{process=\"starter\",tree=\"tmp\"} 0",
            "taipe_storage_filesystem_bytes{process=\"starter\"} 0",
            "taipe_storage_filesystem_available_bytes{process=\"starter\"} 0",
        ] {
            assert!(samples.contains(&line), "{line}");
        }
    }

    #[test]
    fn storage_tree_and_pressure_kind_label_indices_match_values() {
        for (expected, (tree, value)) in [
            (StorageTree::Logs, "logs"),
            (StorageTree::Indexes, "indexes"),
            (StorageTree::Control, "control"),
            (StorageTree::Tmp, "tmp"),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(tree.index(), expected);
            assert_eq!(tree.value(), value);
        }
        for (expected, (kind, value)) in
            [(PressureKind::Some, "some"), (PressureKind::Full, "full")]
                .into_iter()
                .enumerate()
        {
            assert_eq!(kind.index(), expected);
            assert_eq!(kind.value(), value);
        }
    }

    #[test]
    fn cgroup_labels_lead_with_server_then_processes_in_order() {
        assert_eq!(Cgroup::VALUES[0], "server");
        assert_eq!(&Cgroup::VALUES[1..], Process::VALUES);
        assert_eq!(Cgroup::Server.value(), "server");
        for process in [
            Process::IngestFront,
            Process::IngestWorker,
            Process::IngestAcl,
            Process::QueryFront,
            Process::QueryWorker,
            Process::QueryAcl,
            Process::IngestKeyHolder,
            Process::QueryKeyHolder,
            Process::Indexer,
            Process::Verifier,
            Process::Admin,
            Process::Backup,
            Process::Metrics,
            Process::Web,
        ] {
            assert_eq!(Cgroup::Process(process).value(), process.value());
        }
    }

    #[test]
    fn web_metrics_render_when_web_page_is_present_and_are_omitted_otherwise() {
        for (status, expected) in [
            (99, None),
            (101, Some(WebStatusClass::Informational)),
            (200, Some(WebStatusClass::Success)),
            (304, Some(WebStatusClass::Redirection)),
            (403, Some(WebStatusClass::ClientError)),
            (503, Some(WebStatusClass::ServerError)),
            (600, None),
        ] {
            assert_eq!(WebStatusClass::from_status(status), expected, "{status}");
        }
        let web = crate::MemoryMetrics::new();
        web.add(WEB_HTTP_REQUESTS.at(WebStatusClass::Informational), 1);
        web.add(WEB_HTTP_REQUESTS.at(WebStatusClass::Success), 2);
        web.add(WEB_HTTP_REQUESTS.at(WebStatusClass::ClientError), 3);
        web.set(WEB_WS_CONNECTIONS, 4);
        web.add(WEB_WS_BYTES.at(WebDirection::In), 50);
        web.add(WEB_WS_BYTES.at(WebDirection::Out), 60);
        web.add(WEB_ORIGIN_REJECTIONS, 7);

        let mut with_web = Vec::new();
        TABLE.render(&[("web", &web)], &mut with_web);
        let with_web = String::from_utf8(with_web).unwrap();
        for line in [
            "taipe_web_http_requests_total{process=\"web\",class=\"1xx\"} 1",
            "taipe_web_http_requests_total{process=\"web\",class=\"2xx\"} 2",
            "taipe_web_http_requests_total{process=\"web\",class=\"3xx\"} 0",
            "taipe_web_http_requests_total{process=\"web\",class=\"4xx\"} 3",
            "taipe_web_http_requests_total{process=\"web\",class=\"5xx\"} 0",
            "taipe_web_ws_connections{process=\"web\"} 4",
            "taipe_web_ws_bytes_total{process=\"web\",direction=\"in\"} 50",
            "taipe_web_ws_bytes_total{process=\"web\",direction=\"out\"} 60",
            "taipe_web_origin_rejections_total{process=\"web\"} 7",
        ] {
            assert!(with_web.lines().any(|l| l == line), "{line}");
        }

        let mut without_web = Vec::new();
        TABLE.render(
            &[("starter", &crate::MemoryMetrics::new())],
            &mut without_web,
        );
        let without_web = String::from_utf8(without_web).unwrap();
        assert!(
            without_web
                .lines()
                .filter(|line| !line.starts_with('#'))
                .all(|line| !line.starts_with("taipe_web_"))
        );
    }

    #[test]
    #[should_panic = "taipe_starter_cpu_usage_total"]
    fn a_microsecond_counter_must_end_in_seconds_total() {
        static ROWS: [Metric; 1] = Table::lay_out([Metric::new(
            "taipe_starter_cpu_usage_total",
            "CPU time.",
            Kind::Counter(CounterUnit::Micros),
            &["starter"],
            &[],
        )]);
        check(&Table::new(&ROWS));
    }

    #[test]
    #[should_panic = "taipe_starter_cpu_usage_seconds_total"]
    fn a_count_counter_cannot_end_in_seconds_total() {
        static ROWS: [Metric; 1] = Table::lay_out([Metric::new(
            "taipe_starter_cpu_usage_seconds_total",
            "CPU time.",
            Kind::Counter(CounterUnit::Count),
            &["starter"],
            &[],
        )]);
        check(&Table::new(&ROWS));
    }

    /// Returns the row of the list of metrics in `docs/operations.md` that
    /// documents `metric`.
    fn documented(metric: &super::Metric) -> String {
        let kind = match metric.kind {
            Kind::Histogram(buckets) => {
                let unit = buckets.unit();
                let first = unit.format(buckets.bound(0));
                let last = unit.format(buckets.bound(buckets.bounds() - 1));
                format!("histogram, `le` {first} to {last}")
            }
            kind => kind.name().to_owned(),
        };
        let labels: Vec<String> = metric
            .labels
            .iter()
            .map(|&(name, values)| {
                if matches!(name, "process" | "cgroup") {
                    format!("`{name}`")
                } else {
                    let values: Vec<String> =
                        values.iter().map(|value| format!("`{value}`")).collect();
                    format!("`{name}`: {}", values.join(", "))
                }
            })
            .collect();
        format!(
            "| `{}` | {kind} | {} | {} | {} |",
            metric.name,
            metric.processes.join(", "),
            labels.join("; "),
            metric.help
        )
    }

    #[test]
    fn the_list_of_metrics_in_operations_md_is_the_table() {
        let operations = include_str!("../../../docs/operations.md");
        let (_, list) = operations
            .split_once("\n### List of metrics\n")
            .expect("operations.md lists the metrics");
        let listed: Vec<&str> = list
            .lines()
            .take_while(|line| !line.starts_with('#'))
            .filter(|line| line.starts_with("| `"))
            .collect();
        let expected: Vec<String> = TABLE.metrics().iter().map(documented).collect();
        assert!(
            listed == expected,
            "the list should read:\n{}",
            expected.join("\n")
        );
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
        assert_eq!(widths, [1, 6, 1, 2, 5, 2 * 4, 5, 4, 2, 3, 1]);
        assert_eq!(conformance::TABLE.slots(), 38);
    }

    #[test]
    fn a_row_and_each_of_its_series_carry_the_name_of_their_metric() {
        let names: Vec<&str> = conformance::TABLE
            .metrics()
            .iter()
            .map(|metric| metric.name)
            .collect();
        assert_eq!(APPENDS.name(), names[0]);
        assert_eq!(FAILED.at((Method::Read, Reason::Budget)).name(), names[1]);
        assert_eq!(BEHIND.at(()).name(), names[2]);
        assert_eq!(COMMIT_DURATION.name(), names[4]);
        assert_eq!(RUN_DURATION.at(Method::Read).name(), names[5]);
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
