//! The metrics pages the starter makes and keeps: its own, into which it
//! records the state of its processes, and one for each process it runs.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, ExitStatus};

use rustix::process::Signal;
use taipe_metrics::table::{
    self, EXITS, EXITS_FAILED, ExitReason, INJECTIONS, LAST_EXIT_FAILED, PRESSURE_KILLS, RUNNING,
    START_TIMESTAMP, STARTS, TABLE,
};
use taipe_metrics::{MetricsPage, MetricsWrite};

use crate::chaos::Fault;
use crate::{Process, Role};

pub struct Pages {
    held: HashMap<Role, OwnedFd>,
    starter: MetricsPage,
}

impl Pages {
    /// Makes the starter's page, which it maps, and one for each of
    /// `processes`.
    ///
    /// # Errors
    ///
    /// Returns the error of making a page or mapping the starter's.
    pub fn create(processes: impl IntoIterator<Item = Process>) -> io::Result<Self> {
        let held: HashMap<Role, OwnedFd> = std::iter::once(Role::Starter)
            .chain(processes.into_iter().map(Role::Process))
            .map(|role| Ok((role, MetricsPage::create(&TABLE)?)))
            .collect::<io::Result<_>>()?;
        let starter = MetricsPage::start(&held[&Role::Starter], &TABLE)?;
        Ok(Self { held, starter })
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

    /// Kills `child`, a `process` the starter spawned and has not reaped,
    /// waits for it and records its exit, `oom_killed` telling whether the
    /// out-of-memory killer killed it.
    pub fn end(&self, process: Process, child: &mut Child, oom_killed: impl FnOnce() -> bool) {
        let _ = child.kill();
        if let Ok(status) = child.wait() {
            self.reaped(process, Exit::of(status, oom_killed));
        }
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

/// How a process the starter reaped ended.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Exit {
    Success,
    Failed(ExitReason),
}

impl Exit {
    const REASONS: [ExitReason; 4] = [
        ExitReason::Code,
        ExitReason::Sandbox,
        ExitReason::Oom,
        ExitReason::Signal,
    ];

    /// Returns how a process that ended with `status` ended, `oom_killed`
    /// telling, for a `SIGKILL`, whether the out-of-memory killer killed it.
    pub fn of(status: ExitStatus, oom_killed: impl FnOnce() -> bool) -> Self {
        if status.success() {
            return Self::Success;
        }
        Self::Failed(match status.signal() {
            None => ExitReason::Code,
            Some(signal) if signal == Signal::SYS.as_raw() => ExitReason::Sandbox,
            Some(signal) if signal == Signal::KILL.as_raw() && oom_killed() => ExitReason::Oom,
            Some(_) => ExitReason::Signal,
        })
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
    use std::process::Command;

    use strum::VariantArray;
    use taipe_metrics::{Label, MetricsRead};

    use super::*;

    fn status(raw: i32) -> ExitStatus {
        ExitStatus::from_raw(raw)
    }

    fn code(code: i32) -> ExitStatus {
        status(code << 8)
    }

    fn killed_by(signal: Signal) -> ExitStatus {
        status(signal.as_raw())
    }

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
    fn an_exit_fails_by_its_code_or_its_signal() {
        let unasked = || panic!("asked about the out-of-memory killer");
        assert_eq!(Exit::of(code(0), unasked), Exit::Success);
        assert_eq!(Exit::of(code(1), unasked), Exit::Failed(ExitReason::Code));
        assert_eq!(
            Exit::of(killed_by(Signal::SYS), unasked),
            Exit::Failed(ExitReason::Sandbox)
        );
        assert_eq!(
            Exit::of(killed_by(Signal::SEGV), unasked),
            Exit::Failed(ExitReason::Signal)
        );
        assert_eq!(
            Exit::of(killed_by(Signal::KILL), || true),
            Exit::Failed(ExitReason::Oom)
        );
        assert_eq!(
            Exit::of(killed_by(Signal::KILL), || false),
            Exit::Failed(ExitReason::Signal)
        );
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
    fn ending_a_spawned_child_kills_it_and_counts_its_exit() {
        let pages = Pages::create([]).unwrap();
        for (oom_killed, reason) in [(false, ExitReason::Signal), (true, ExitReason::Oom)] {
            let mut child = Command::new("sleep").arg("600").spawn().unwrap();
            pages.spawned(Process::Backup, jiff::Timestamp::UNIX_EPOCH);
            pages.end(Process::Backup, &mut child, || oom_killed);
            assert_eq!(
                child.try_wait().unwrap().unwrap().signal(),
                Some(Signal::KILL.as_raw())
            );
            let (_, _, last, running) = exits(&pages, Process::Backup);
            assert_eq!(running, 0);
            assert_eq!(last, Exit::REASONS.map(|each| u64::from(each == reason)));
        }
        assert_eq!(exits(&pages, Process::Backup).0, 2);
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
