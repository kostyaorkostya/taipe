//! The metrics pages the starter makes and keeps: its own, into which it
//! records the state of its processes, and one for each process it runs.

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};

use taipe_metrics::table::{
    self, CGROUP_CPU_THROTTLED, CGROUP_CPU_THROTTLED_PERIODS, CGROUP_CPU_USAGE, CGROUP_IO_PRESSURE,
    CGROUP_MEMORY_CURRENT, CGROUP_MEMORY_MAX, CGROUP_MEMORY_PEAK, CGROUP_MEMORY_PRESSURE,
    CGROUP_OOM_KILLS, EXITS, EXITS_FAILED, INJECTIONS, LAST_EXIT_FAILED, NOT_SERVING,
    PRESSURE_KILLS, PressureKind, RUNNING, START_TIMESTAMP, STARTS, STORAGE_BYTES,
    STORAGE_FILESYSTEM_AVAILABLE_BYTES, STORAGE_FILESYSTEM_BYTES, StorageTree, TABLE,
};
use taipe_metrics::topic::{STORAGE_TOPIC_INDEX_BYTES, STORAGE_TOPIC_LOG_BYTES, TOPIC_TABLE};
use taipe_metrics::{MetricsPage, MetricsWrite, TopicManifest, TopicMetricsPage};

use crate::cgroup::CgroupDelta;
use crate::chaos::Fault;
use crate::child::fds;
use crate::starter::Exit;
use crate::storage::StorageSample;
use crate::{Process, Role};

pub struct Pages {
    held: HashMap<Role, OwnedFd>,
    /// Every page but the metrics server's own, reopened read-only for it,
    /// when it runs.
    read_only: Vec<(Role, OwnedFd)>,
    starter: MetricsPage,
    topic_held: HashMap<Role, OwnedFd>,
    topic_read_only: Vec<(Role, OwnedFd)>,
    topic_starter: Option<TopicMetricsPage>,
}

impl Pages {
    /// Makes the starter's page, which it maps, and one for each of
    /// `processes`, and when they include the metrics server, reopens every
    /// other page read-only for it. When `topic_manifest` is `Some`, also
    /// makes per-topic metrics pages for the starter and each running process
    /// that owns rows in [`TOPIC_TABLE`].
    ///
    /// # Errors
    ///
    /// Returns the error of making, reopening or mapping a page.
    pub fn create(
        processes: impl IntoIterator<Item = Process>,
        topic_manifest: Option<&TopicManifest>,
    ) -> io::Result<Self> {
        let roles: Vec<Role> = std::iter::once(Role::Starter)
            .chain(processes.into_iter().map(Role::Process))
            .collect();
        let held: HashMap<Role, OwnedFd> = roles
            .iter()
            .copied()
            .map(|role| Ok((role, MetricsPage::create(&TABLE)?)))
            .collect::<io::Result<_>>()?;
        let has_metrics = held.contains_key(&Role::Process(Process::Metrics));
        let read_only = if has_metrics {
            Self::reopen_for_metrics(&held)?
        } else {
            Vec::new()
        };
        let starter = MetricsPage::start(&held[&Role::Starter], &TABLE)?;

        let mut topic_held = HashMap::new();
        let mut topic_read_only = Vec::new();
        let mut topic_starter = None;
        if let Some(manifest) = topic_manifest {
            for &role in &roles {
                if TOPIC_TABLE.has_owner(role.name()) {
                    let fd = TopicMetricsPage::create(&TOPIC_TABLE, role.name(), manifest.len())?;
                    topic_held.insert(role, fd);
                }
            }
            if let Some(fd) = topic_held.get(&Role::Starter) {
                topic_starter = Some(TopicMetricsPage::start(
                    fd,
                    &TOPIC_TABLE,
                    Role::Starter.name(),
                    manifest,
                )?);
            }
            if has_metrics {
                topic_read_only = Self::reopen_for_metrics(&topic_held)?;
            }
        }
        Ok(Self {
            held,
            read_only,
            starter,
            topic_held,
            topic_read_only,
            topic_starter,
        })
    }

    fn reopen_for_metrics(pages: &HashMap<Role, OwnedFd>) -> io::Result<Vec<(Role, OwnedFd)>> {
        let metrics = Role::Process(Process::Metrics);
        let mut read_only = Vec::new();
        for (&role, fd) in pages {
            if role != metrics {
                let path = format!("/proc/self/fd/{}", fd.as_raw_fd());
                read_only.push((role, OwnedFd::from(File::open(path)?)));
            }
        }
        read_only.sort_by_key(|&(role, _)| role.name());
        Ok(read_only)
    }

    /// Returns the pages the metrics server is handed read-only, each under
    /// the name of the descriptor that tells it which process the page was
    /// made for.
    pub fn read_only(&self) -> Vec<(String, BorrowedFd<'_>)> {
        self.read_only
            .iter()
            .map(|(role, fd)| (fds::page(role.name()), fd.as_fd()))
            .collect()
    }

    /// Returns the per-topic pages the metrics server is handed read-only,
    /// named `topic-metrics-<process>`.
    pub fn topic_read_only(&self) -> Vec<(String, BorrowedFd<'_>)> {
        self.topic_read_only
            .iter()
            .map(|(role, fd)| (fds::topic_page(role.name()), fd.as_fd()))
            .collect()
    }

    /// Returns the page of `process`, one of those the pages were made for.
    pub fn of(&self, process: Process) -> BorrowedFd<'_> {
        self.held[&Role::Process(process)].as_fd()
    }

    /// Returns the per-topic page of `process` if it owns any per-topic
    /// metrics and per-topic metrics are enabled.
    pub fn topic_of(&self, process: Process) -> Option<BorrowedFd<'_>> {
        self.topic_held
            .get(&Role::Process(process))
            .map(AsFd::as_fd)
    }

    #[cfg(test)]
    pub(crate) fn starter(&self) -> &MetricsPage {
        &self.starter
    }

    #[cfg(test)]
    pub(crate) fn topic_starter(&self) -> Option<&TopicMetricsPage> {
        self.topic_starter.as_ref()
    }

    /// Records that the starter spawned `process` at `at`.
    pub fn spawned(&self, process: Process, at: jiff::Timestamp) {
        let process = process.into();
        self.starter.add(STARTS.at(process), 1);
        let seconds = u64::try_from(at.as_second()).unwrap_or(0);
        self.starter.set(START_TIMESTAMP.at(process), seconds);
        self.starter.set(RUNNING.at(process), 1);
    }

    /// Records that the starter reaped `process`, which ended as `exit`.
    pub fn reaped(&self, process: Process, exit: Exit) {
        let process = process.into();
        self.starter.add(EXITS.at(process), 1);
        if let Exit::Failed(reason) = exit {
            self.starter.add(EXITS_FAILED.at((process, reason)), 1);
        }
        for reason in Exit::REASONS {
            let last = u64::from(exit == Exit::Failed(reason));
            self.starter
                .set(LAST_EXIT_FAILED.at((process, reason)), last);
        }
        self.starter.set(RUNNING.at(process), 0);
    }

    /// Records whether `process`, one of the incarnation's, does not serve.
    pub fn not_serving(&self, process: Process, not_serving: bool) {
        self.starter
            .set(NOT_SERVING.at(process.into()), u64::from(not_serving));
    }

    /// Records that the starter killed `process` to relieve memory pressure.
    pub fn pressed(&self, process: Process) {
        self.starter.add(PRESSURE_KILLS.at(process.into()), 1);
    }

    /// Records that the starter injected `fault` into `process`.
    pub fn injected(&self, process: Process, fault: Fault) {
        self.starter
            .add(INJECTIONS.at((process.into(), fault.into())), 1);
    }

    /// Records one cgroup sample for `cgroup` on the starter's page.
    pub fn cgroup(&self, cgroup: table::Cgroup, sample: CgroupDelta) {
        self.starter
            .set(CGROUP_MEMORY_CURRENT.at(cgroup), sample.memory_current);
        self.starter
            .set(CGROUP_MEMORY_PEAK.at(cgroup), sample.memory_peak);
        self.starter
            .set(CGROUP_MEMORY_MAX.at(cgroup), sample.memory_max);
        self.starter
            .add(CGROUP_OOM_KILLS.at(cgroup), sample.oom_kills);
        self.starter
            .add(CGROUP_CPU_USAGE.at(cgroup), sample.cpu_usage_usec);
        self.starter.add(
            CGROUP_CPU_THROTTLED_PERIODS.at(cgroup),
            sample.cpu_throttled_periods,
        );
        self.starter
            .add(CGROUP_CPU_THROTTLED.at(cgroup), sample.cpu_throttled_usec);
        self.starter.add(
            CGROUP_MEMORY_PRESSURE.at((cgroup, PressureKind::Some)),
            sample.memory_pressure_some_usec,
        );
        self.starter.add(
            CGROUP_MEMORY_PRESSURE.at((cgroup, PressureKind::Full)),
            sample.memory_pressure_full_usec,
        );
        self.starter.add(
            CGROUP_IO_PRESSURE.at((cgroup, PressureKind::Some)),
            sample.io_pressure_some_usec,
        );
        self.starter.add(
            CGROUP_IO_PRESSURE.at((cgroup, PressureKind::Full)),
            sample.io_pressure_full_usec,
        );
    }

    /// Records one storage sample on the starter's aggregate and per-topic
    /// metrics pages.
    pub fn storage(&self, sample: &StorageSample) {
        self.starter
            .set(STORAGE_BYTES.at(StorageTree::Logs), sample.logs);
        self.starter
            .set(STORAGE_BYTES.at(StorageTree::Indexes), sample.indexes);
        self.starter
            .set(STORAGE_BYTES.at(StorageTree::Control), sample.control);
        self.starter
            .set(STORAGE_BYTES.at(StorageTree::Tmp), sample.tmp);
        self.starter
            .set(STORAGE_FILESYSTEM_BYTES, sample.filesystem_total);
        self.starter.set(
            STORAGE_FILESYSTEM_AVAILABLE_BYTES,
            sample.filesystem_available,
        );
        if let Some(topic) = &self.topic_starter {
            STORAGE_TOPIC_LOG_BYTES.set_snapshot(topic, sample.topic_logs.iter().copied());
            STORAGE_TOPIC_INDEX_BYTES.set_snapshot(topic, sample.topic_indexes.iter().copied());
        }
    }
}

impl From<Process> for table::Process {
    fn from(process: Process) -> Self {
        match process {
            Process::IngestFront => Self::IngestFront,
            Process::IngestWorker => Self::IngestWorker,
            Process::IngestAcl => Self::IngestAcl,
            Process::QueryFront => Self::QueryFront,
            Process::QueryWorker => Self::QueryWorker,
            Process::QueryAcl => Self::QueryAcl,
            Process::IngestKeyHolder => Self::IngestKeyHolder,
            Process::QueryKeyHolder => Self::QueryKeyHolder,
            Process::Indexer => Self::Indexer,
            Process::Verifier => Self::Verifier,
            Process::Admin => Self::Admin,
            Process::Backup => Self::Backup,
            Process::Metrics => Self::Metrics,
            Process::Web => Self::Web,
        }
    }
}

impl From<Fault> for table::Fault {
    fn from(fault: Fault) -> Self {
        match fault {
            Fault::Kill => Self::Kill,
            Fault::Stop => Self::Stop,
            Fault::Slow => Self::Slow,
            Fault::Squeeze => Self::Squeeze,
        }
    }
}

#[cfg(test)]
mod tests {
    use strum::VariantArray;
    use taipe_metrics::table::ExitReason;
    use taipe_metrics::{Label, MetricsRead, ReadOnlyPage};

    use super::*;

    /// Returns the counts of exits, each reason's failed exits, each reason's
    /// last exit gauge and the running gauge the starter's page holds for
    /// `process`.
    fn exits(pages: &Pages, process: Process) -> (u64, [u64; 4], [u64; 4], u64) {
        let process = process.into();
        let page = &pages.starter;
        (
            page.counter(EXITS.at(process)),
            Exit::REASONS.map(|reason| page.counter(EXITS_FAILED.at((process, reason)))),
            Exit::REASONS.map(|reason| page.gauge(LAST_EXIT_FAILED.at((process, reason)))),
            page.gauge(RUNNING.at(process)),
        )
    }

    #[test]
    fn the_starter_records_whether_a_process_does_not_serve() {
        let pages = Pages::create([Process::Indexer], None).unwrap();
        let gauge = NOT_SERVING.at(table::Process::Indexer);
        pages.not_serving(Process::Indexer, true);
        assert_eq!(pages.starter.gauge(gauge), 1);
        pages.not_serving(Process::Indexer, false);
        assert_eq!(pages.starter.gauge(gauge), 0);
    }

    #[test]
    fn each_process_has_a_page_of_its_own_that_outlives_its_maps() {
        let pages = Pages::create([Process::Indexer, Process::Admin], None).unwrap();
        let counter = EXITS.at(table::Process::Indexer);
        let indexer = MetricsPage::start(pages.of(Process::Indexer), &TABLE).unwrap();
        indexer.add(counter, 3);
        drop(indexer);
        let admin = MetricsPage::map(pages.of(Process::Admin), &TABLE).unwrap();
        assert_eq!(admin.counter(counter), 0);
        assert_eq!(pages.starter.counter(counter), 0);
        let again = MetricsPage::start(pages.of(Process::Indexer), &TABLE).unwrap();
        assert_eq!(again.counter(counter), 3);
        let roles: Vec<Role> = pages.held.keys().copied().collect();
        assert_eq!(roles.len(), 3);
        assert!(roles.contains(&Role::Starter));
    }

    #[test]
    fn the_metrics_server_is_handed_every_other_page_read_only() {
        let pages = Pages::create([Process::Indexer, Process::Metrics], None).unwrap();
        pages.spawned(Process::Indexer, jiff::Timestamp::UNIX_EPOCH);
        let indexer = MetricsPage::start(pages.of(Process::Indexer), &TABLE).unwrap();
        indexer.add(EXITS.at(table::Process::Verifier), 4);
        let handed = pages.read_only();
        let names: Vec<&str> = handed.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["metrics-indexer", "metrics-starter"]);
        for (_, fd) in &handed {
            assert!(MetricsPage::map(fd, &TABLE).is_err());
        }
        let read = |at: usize| ReadOnlyPage::map(handed[at].1, &TABLE).unwrap();
        assert_eq!(read(0).counter(EXITS.at(table::Process::Verifier)), 4);
        assert_eq!(read(1).counter(STARTS.at(table::Process::Indexer)), 1);
        assert!(
            Pages::create([Process::Indexer], None)
                .unwrap()
                .read_only()
                .is_empty()
        );
    }

    #[test]
    fn topic_pages_are_created_for_owners_and_reopened_read_only_for_metrics() {
        use taipe_metrics::{ReadOnlyTopicPage, TopicEntry, TopicMetricsRead, TopicSlot};

        let manifest = TopicManifest::new(vec![TopicEntry {
            id: [0x11; 16],
            name: "alpha".to_owned(),
        }])
        .unwrap();
        let pages = Pages::create(
            [Process::Indexer, Process::Verifier, Process::Metrics],
            Some(&manifest),
        )
        .unwrap();
        assert!(pages.topic_of(Process::Indexer).is_some());
        assert!(pages.topic_of(Process::Verifier).is_none());
        let handed = pages.topic_read_only();
        let names: Vec<&str> = handed.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["topic-metrics-indexer", "topic-metrics-starter"]);
        assert!(TopicMetricsPage::map(handed[0].1, &TOPIC_TABLE, "indexer", &manifest).is_err());
        assert!(TopicMetricsPage::map(handed[1].1, &TOPIC_TABLE, "starter", &manifest).is_err());

        let sample = StorageSample {
            logs: 100,
            indexes: 200,
            control: 300,
            tmp: 400,
            filesystem_total: 5000,
            filesystem_available: 2500,
            topic_logs: vec![([0x11; 16], 80), ([0x22; 16], 20)],
            topic_indexes: vec![([0x11; 16], 160), ([0x33; 16], 40)],
        };
        pages.storage(&sample);
        assert_eq!(
            pages.starter.gauge(STORAGE_BYTES.at(StorageTree::Logs)),
            100
        );
        assert_eq!(
            pages.starter.gauge(STORAGE_BYTES.at(StorageTree::Indexes)),
            200
        );
        assert_eq!(
            pages.starter.gauge(STORAGE_BYTES.at(StorageTree::Control)),
            300
        );
        assert_eq!(pages.starter.gauge(STORAGE_BYTES.at(StorageTree::Tmp)), 400);
        assert_eq!(pages.starter.gauge(STORAGE_FILESYSTEM_BYTES), 5000);
        assert_eq!(
            pages.starter.gauge(STORAGE_FILESYSTEM_AVAILABLE_BYTES),
            2500
        );

        let reader =
            ReadOnlyTopicPage::map(handed[1].1, &TOPIC_TABLE, "starter", manifest.len()).unwrap();
        assert_eq!(
            reader.gauge(TopicSlot::Tracked(0), STORAGE_TOPIC_LOG_BYTES),
            80
        );
        assert_eq!(reader.gauge(TopicSlot::Other, STORAGE_TOPIC_LOG_BYTES), 20);
        assert_eq!(
            reader.gauge(TopicSlot::Tracked(0), STORAGE_TOPIC_INDEX_BYTES),
            160
        );
        assert_eq!(
            reader.gauge(TopicSlot::Other, STORAGE_TOPIC_INDEX_BYTES),
            40
        );

        let disabled = Pages::create([Process::Metrics], None).unwrap();
        assert!(disabled.topic_read_only().is_empty());
        assert!(disabled.topic_starter().is_none());

        assert!(
            Pages::create([Process::Indexer], Some(&manifest))
                .unwrap()
                .topic_read_only()
                .is_empty()
        );
    }

    #[test]
    fn the_metrics_name_each_process_and_fault_as_the_reports_do() {
        let names: Vec<&str> = Process::VARIANTS.iter().map(|p| p.name()).collect();
        assert_eq!(table::Process::VALUES, names);
        assert_eq!(table::Cgroup::VALUES[0], "server");
        assert_eq!(&table::Cgroup::VALUES[1..], names);
        for &process in Process::VARIANTS {
            let label = table::Process::from(process);
            assert_eq!(table::Process::VALUES[label.index()], process.name());
        }
        for &fault in Fault::VARIANTS {
            let label = table::Fault::from(fault);
            assert_eq!(table::Fault::VALUES[label.index()], fault.name());
        }
        let roles: Vec<&str> = std::iter::once(Role::Starter.name())
            .chain(names.iter().copied())
            .collect();
        for metric in TABLE.metrics() {
            for owner in metric.processes {
                assert!(roles.contains(owner), "{}: {owner}", metric.name);
            }
        }
    }

    #[test]
    fn a_spawn_counts_a_start_at_its_time_and_runs_until_reaped() {
        let pages = Pages::create([], None).unwrap();
        let indexer = table::Process::Indexer;
        let at = jiff::Timestamp::from_second(1_765_000_000).unwrap();
        pages.spawned(Process::Indexer, at);
        pages.spawned(Process::Indexer, at + jiff::SignedDuration::from_secs(9));
        assert_eq!(pages.starter.counter(STARTS.at(indexer)), 2);
        assert_eq!(
            pages.starter.gauge(START_TIMESTAMP.at(indexer)),
            1_765_000_009
        );
        assert_eq!(pages.starter.gauge(RUNNING.at(indexer)), 1);
        assert_eq!(pages.starter.counter(STARTS.at(table::Process::Admin)), 0);
        let before_the_epoch = jiff::Timestamp::from_second(-5).unwrap();
        pages.spawned(Process::Admin, before_the_epoch);
        assert_eq!(
            pages
                .starter
                .gauge(START_TIMESTAMP.at(table::Process::Admin)),
            0
        );
    }

    #[test]
    fn a_reaped_exit_is_counted_and_shown_as_the_last_until_the_next() {
        let pages = Pages::create([], None).unwrap();
        pages.spawned(Process::Verifier, jiff::Timestamp::UNIX_EPOCH);
        pages.reaped(Process::Verifier, Exit::Failed(ExitReason::Oom));
        assert_eq!(
            exits(&pages, Process::Verifier),
            (1, [0, 0, 1, 0], [0, 0, 1, 0], 0)
        );
        pages.reaped(Process::Verifier, Exit::Failed(ExitReason::Code));
        assert_eq!(
            exits(&pages, Process::Verifier),
            (2, [1, 0, 1, 0], [1, 0, 0, 0], 0)
        );
        pages.spawned(Process::Verifier, jiff::Timestamp::UNIX_EPOCH);
        assert_eq!(exits(&pages, Process::Verifier).3, 1);
        pages.reaped(Process::Verifier, Exit::Success);
        assert_eq!(
            exits(&pages, Process::Verifier),
            (3, [1, 0, 1, 0], [0; 4], 0)
        );
        assert_eq!(exits(&pages, Process::Indexer), (0, [0; 4], [0; 4], 0));
    }

    #[test]
    fn pressure_kills_and_injections_are_counted_by_process_and_fault() {
        let pages = Pages::create([], None).unwrap();
        pages.pressed(Process::Indexer);
        pages.pressed(Process::Indexer);
        pages.injected(Process::QueryWorker, Fault::Stop);
        let page = &pages.starter;
        assert_eq!(page.counter(PRESSURE_KILLS.at(table::Process::Indexer)), 2);
        assert_eq!(page.counter(PRESSURE_KILLS.at(table::Process::Verifier)), 0);
        let injected = |fault| page.counter(INJECTIONS.at((table::Process::QueryWorker, fault)));
        assert_eq!(injected(table::Fault::Stop), 1);
        assert_eq!(injected(table::Fault::Kill), 0);
    }

    #[test]
    fn cgroup_samples_set_gauges_and_accumulate_counters() {
        let pages = Pages::create([], None).unwrap();
        let indexer = table::Cgroup::Process(table::Process::Indexer);
        pages.cgroup(
            table::Cgroup::Server,
            CgroupDelta {
                memory_current: 400,
                memory_peak: 500,
                memory_max: 1000,
                oom_kills: 1,
                cpu_usage_usec: 120,
                cpu_throttled_periods: 2,
                cpu_throttled_usec: 30,
                memory_pressure_some_usec: 40,
                memory_pressure_full_usec: 50,
                io_pressure_some_usec: 60,
                io_pressure_full_usec: 70,
            },
        );
        pages.cgroup(
            table::Cgroup::Server,
            CgroupDelta {
                memory_current: 350,
                memory_peak: 550,
                memory_max: 900,
                oom_kills: 2,
                cpu_usage_usec: 80,
                cpu_throttled_periods: 1,
                cpu_throttled_usec: 15,
                memory_pressure_some_usec: 10,
                memory_pressure_full_usec: 5,
                io_pressure_some_usec: 20,
                io_pressure_full_usec: 10,
            },
        );
        let page = &pages.starter;
        assert_eq!(
            page.gauge(CGROUP_MEMORY_CURRENT.at(table::Cgroup::Server)),
            350
        );
        assert_eq!(
            page.gauge(CGROUP_MEMORY_PEAK.at(table::Cgroup::Server)),
            550
        );
        assert_eq!(page.gauge(CGROUP_MEMORY_MAX.at(table::Cgroup::Server)), 900);
        assert_eq!(page.counter(CGROUP_OOM_KILLS.at(table::Cgroup::Server)), 3);
        assert_eq!(
            page.counter(CGROUP_CPU_USAGE.at(table::Cgroup::Server)),
            200
        );
        assert_eq!(
            page.counter(CGROUP_CPU_THROTTLED_PERIODS.at(table::Cgroup::Server)),
            3
        );
        assert_eq!(
            page.counter(CGROUP_CPU_THROTTLED.at(table::Cgroup::Server)),
            45
        );
        assert_eq!(
            page.counter(CGROUP_MEMORY_PRESSURE.at((table::Cgroup::Server, PressureKind::Some))),
            50
        );
        assert_eq!(
            page.counter(CGROUP_MEMORY_PRESSURE.at((table::Cgroup::Server, PressureKind::Full))),
            55
        );
        assert_eq!(
            page.counter(CGROUP_IO_PRESSURE.at((table::Cgroup::Server, PressureKind::Some))),
            80
        );
        assert_eq!(
            page.counter(CGROUP_IO_PRESSURE.at((table::Cgroup::Server, PressureKind::Full))),
            80
        );
        assert_eq!(page.gauge(CGROUP_MEMORY_CURRENT.at(indexer)), 0);
        assert_eq!(page.counter(CGROUP_CPU_USAGE.at(indexer)), 0);
    }
}
