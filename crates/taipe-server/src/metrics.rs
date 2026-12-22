//! The metrics pages the starter makes and keeps: its own, into which it
//! records the state of its processes, and one for each process it runs.

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};

use taipe_metrics::table::{
    self, EXITS, EXITS_FAILED, INJECTIONS, LAST_EXIT_FAILED, NOT_SERVING, PRESSURE_KILLS, RUNNING,
    START_TIMESTAMP, STARTS, TABLE,
};
use taipe_metrics::{MetricsPage, MetricsWrite};

use crate::chaos::Fault;
use crate::child::fds;
use crate::starter::Exit;
use crate::{Process, Role};

pub struct Pages {
    held: HashMap<Role, OwnedFd>,
    /// Every page but the metrics server's own, reopened read-only for it,
    /// when it runs.
    read_only: Vec<(Role, OwnedFd)>,
    starter: MetricsPage,
}

impl Pages {
    /// Makes the starter's page, which it maps, and one for each of
    /// `processes`, and when they include the metrics server, reopens every
    /// other page read-only for it.
    ///
    /// # Errors
    ///
    /// Returns the error of making, reopening or mapping a page.
    pub fn create(processes: impl IntoIterator<Item = Process>) -> io::Result<Self> {
        let held: HashMap<Role, OwnedFd> = std::iter::once(Role::Starter)
            .chain(processes.into_iter().map(Role::Process))
            .map(|role| Ok((role, MetricsPage::create(&TABLE)?)))
            .collect::<io::Result<_>>()?;
        let metrics = Role::Process(Process::Metrics);
        let mut read_only = Vec::new();
        if held.contains_key(&metrics) {
            for (&role, fd) in &held {
                if role != metrics {
                    let path = format!("/proc/self/fd/{}", fd.as_raw_fd());
                    read_only.push((role, OwnedFd::from(File::open(path)?)));
                }
            }
            read_only.sort_by_key(|&(role, _)| role.name());
        }
        let starter = MetricsPage::start(&held[&Role::Starter], &TABLE)?;
        Ok(Self {
            held,
            read_only,
            starter,
        })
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

    /// Returns the page of `process`, one of those the pages were made for.
    pub fn of(&self, process: Process) -> BorrowedFd<'_> {
        self.held[&Role::Process(process)].as_fd()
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
        let pages = Pages::create([Process::Indexer]).unwrap();
        let gauge = NOT_SERVING.at(table::Process::Indexer);
        pages.not_serving(Process::Indexer, true);
        assert_eq!(pages.starter.gauge(gauge), 1);
        pages.not_serving(Process::Indexer, false);
        assert_eq!(pages.starter.gauge(gauge), 0);
    }

    #[test]
    fn each_process_has_a_page_of_its_own_that_outlives_its_maps() {
        let pages = Pages::create([Process::Indexer, Process::Admin]).unwrap();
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
        let pages = Pages::create([Process::Indexer, Process::Metrics]).unwrap();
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
            Pages::create([Process::Indexer])
                .unwrap()
                .read_only()
                .is_empty()
        );
    }

    #[test]
    fn the_metrics_name_each_process_and_fault_as_the_reports_do() {
        let names: Vec<&str> = Process::VARIANTS.iter().map(|p| p.name()).collect();
        assert_eq!(table::Process::VALUES, names);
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
        let pages = Pages::create([]).unwrap();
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
        let pages = Pages::create([]).unwrap();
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
        let pages = Pages::create([]).unwrap();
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
}
