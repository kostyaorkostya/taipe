//! The metrics pages the starter makes and keeps: its own, and one for each
//! process it runs.

use std::collections::HashMap;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};

use taipe_metrics::MetricsPage;
use taipe_metrics::table::TABLE;

use crate::{Process, Role};

pub struct Pages {
    held: HashMap<Role, OwnedFd>,
}

impl Pages {
    /// Makes the starter's page and one for each of `processes`.
    ///
    /// # Errors
    ///
    /// Returns the error of making a page.
    pub fn create(processes: impl IntoIterator<Item = Process>) -> io::Result<Self> {
        let held = std::iter::once(Role::Starter)
            .chain(processes.into_iter().map(Role::Process))
            .map(|role| Ok((role, MetricsPage::create(&TABLE)?)))
            .collect::<io::Result<_>>()?;
        Ok(Self { held })
    }

    /// Returns the page of `process`, one of those the pages were made for.
    pub fn of(&self, process: Process) -> BorrowedFd<'_> {
        self.held[&Role::Process(process)].as_fd()
    }
}

#[cfg(test)]
mod tests {
    use strum::VariantArray;
    use taipe_metrics::table::{self, TABLE};
    use taipe_metrics::{Label, MetricsRead, MetricsWrite};

    use super::*;

    #[test]
    fn each_process_has_a_page_of_its_own_that_outlives_its_maps() {
        let pages = Pages::create([Process::Indexer, Process::Admin]).unwrap();
        let counter = table::EXITS.at(table::Process::Indexer);
        let indexer = MetricsPage::start(pages.of(Process::Indexer), &TABLE).unwrap();
        indexer.add(counter, 3);
        drop(indexer);
        let admin = MetricsPage::map(pages.of(Process::Admin), &TABLE).unwrap();
        assert_eq!(admin.counter(counter), 0);
        let again = MetricsPage::start(pages.of(Process::Indexer), &TABLE).unwrap();
        assert_eq!(again.counter(counter), 3);
        let roles: Vec<Role> = pages.held.keys().copied().collect();
        assert_eq!(roles.len(), 3);
        assert!(roles.contains(&Role::Starter));
    }

    #[test]
    fn the_metrics_name_each_process_as_its_reports_do() {
        let names: Vec<&str> = Process::VARIANTS.iter().map(|p| p.name()).collect();
        assert_eq!(table::Process::VALUES, names);
        let roles: Vec<&str> = std::iter::once(Role::Starter.name())
            .chain(names.iter().copied())
            .collect();
        for metric in TABLE.metrics() {
            for owner in metric.processes {
                assert!(roles.contains(owner), "{}: {owner}", metric.name);
            }
        }
    }
}
