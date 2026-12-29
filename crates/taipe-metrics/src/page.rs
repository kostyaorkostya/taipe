use std::io;
use std::os::fd::{AsFd, OwnedFd};
use std::sync::atomic::Ordering::Relaxed;

use taipe_sys::{ReadOnlyTable, SharedTable};

use crate::{Counter, Gauge, Histogram, Kind, MetricsRead, MetricsWrite, Observed, Table};

/// A process's metrics page, laid out by a [`Table`]. Each slot is written
/// and read with one atomic operation, and no order holds between slots.
pub struct MetricsPage(SharedTable);

impl MetricsPage {
    /// Returns a new page for `table`, every slot zero, as a memfd to hand
    /// to its process and map.
    ///
    /// # Errors
    ///
    /// Returns what [`SharedTable::create`] returns.
    pub fn create(table: &Table) -> io::Result<OwnedFd> {
        SharedTable::create(table.slots())
    }

    /// Maps the page in `fd` for the process that records into it, setting
    /// every gauge to zero and keeping every counter and histogram.
    ///
    /// # Errors
    ///
    /// Returns what [`SharedTable::map`] returns.
    pub fn start(fd: impl AsFd, table: &Table) -> io::Result<Self> {
        let page = Self::map(fd, table)?;
        for metric in table.metrics() {
            if metric.kind == Kind::Gauge {
                for slot in &page.0[metric.first()..metric.first() + metric.width()] {
                    slot.store(0, Relaxed);
                }
            }
        }
        Ok(page)
    }

    /// Maps the page in `fd` as it is.
    ///
    /// # Errors
    ///
    /// Returns what [`SharedTable::map`] returns.
    pub fn map(fd: impl AsFd, table: &Table) -> io::Result<Self> {
        SharedTable::map(fd, table.slots()).map(Self)
    }
}

impl MetricsWrite for MetricsPage {
    fn add(&self, counter: Counter, n: u64) {
        self.0[counter.first()].fetch_add(n, Relaxed);
    }

    fn set(&self, gauge: Gauge, value: u64) {
        self.0[gauge.first()].store(value, Relaxed);
    }

    fn observe(&self, histogram: Histogram, value: u64) {
        let first = histogram.first();
        let buckets = histogram.buckets();
        self.0[first + buckets.bucket(value)].fetch_add(1, Relaxed);
        self.0[first + buckets.bounds() + 1].fetch_add(value, Relaxed);
    }
}

impl MetricsRead for MetricsPage {
    fn counter(&self, counter: Counter) -> u64 {
        self.0[counter.first()].load(Relaxed)
    }

    fn gauge(&self, gauge: Gauge) -> u64 {
        self.0[gauge.first()].load(Relaxed)
    }

    fn histogram(&self, histogram: Histogram) -> Observed {
        Observed::load(histogram, |at| self.0[at].load(Relaxed))
    }
}

/// A metrics page mapped read-only, for a reader that holds the page's
/// memfd open for reading alone.
pub struct ReadOnlyPage(ReadOnlyTable);

impl ReadOnlyPage {
    /// Maps the page of `table` in `fd` read-only.
    ///
    /// # Errors
    ///
    /// Returns what [`ReadOnlyTable::map`] returns.
    pub fn map(fd: impl AsFd, table: &Table) -> io::Result<Self> {
        ReadOnlyTable::map(fd, table.slots()).map(Self)
    }
}

impl MetricsRead for ReadOnlyPage {
    fn counter(&self, counter: Counter) -> u64 {
        self.0.load(counter.first())
    }

    fn gauge(&self, gauge: Gauge) -> u64 {
        self.0.load(gauge.first())
    }

    fn histogram(&self, histogram: Histogram) -> Observed {
        Observed::load(histogram, |at| self.0.load(at))
    }
}

impl Observed {
    /// Reads `histogram` through `load`, which returns the slot at an index.
    fn load(histogram: Histogram, load: impl Fn(usize) -> u64) -> Self {
        Self::load_slots(histogram.first(), histogram.buckets(), load)
    }

    pub(crate) fn load_slots(
        first: usize,
        buckets: crate::Buckets,
        load: impl Fn(usize) -> u64,
    ) -> Self {
        let bounds = buckets.bounds();
        Self {
            buckets: (first..first + bounds).map(&load).collect(),
            above: load(first + bounds),
            sum: load(first + bounds + 1),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::os::fd::OwnedFd;

    use taipe_sys::SharedTable;

    use super::{MetricsPage, ReadOnlyPage};
    use crate::conformance::{
        APPENDS, BEHIND, CHECKPOINT_SIZE, COMMIT_DURATION, IN_FLIGHT, Method, TABLE, rendered,
    };
    use crate::{MetricsRead, MetricsWrite, Observed};

    crate::metrics_conformance!(|table| {
        MetricsPage::start(MetricsPage::create(table).unwrap(), table).unwrap()
    });

    #[test]
    fn two_maps_of_one_page_see_each_others_recordings() {
        let fd = MetricsPage::create(&TABLE).unwrap();
        let started = MetricsPage::start(&fd, &TABLE).unwrap();
        let mapped = MetricsPage::map(&fd, &TABLE).unwrap();
        for (writer, reader) in [(&started, &mapped), (&mapped, &started)] {
            writer.add(APPENDS, 2);
            writer.set(BEHIND, 9);
            writer.observe(COMMIT_DURATION, 3);
            assert_eq!(reader.gauge(BEHIND), 9);
            writer.set(BEHIND, 0);
        }
        assert_eq!(mapped.counter(APPENDS), 4);
        assert_eq!(started.gauge(BEHIND), 0);
        assert_eq!(
            started.histogram(COMMIT_DURATION),
            Observed {
                buckets: vec![0, 0, 2],
                above: 0,
                sum: 6
            }
        );
    }

    #[test]
    fn a_page_of_another_table_is_refused() {
        let larger = SharedTable::create(TABLE.slots() + 1).unwrap();
        let empty = SharedTable::create(0).unwrap();
        for refused in [
            MetricsPage::start(&larger, &TABLE).err().unwrap(),
            MetricsPage::map(&larger, &TABLE).err().unwrap(),
            MetricsPage::start(&empty, &TABLE).err().unwrap(),
            MetricsPage::map(&empty, &TABLE).err().unwrap(),
        ] {
            assert_eq!(refused.kind(), io::ErrorKind::InvalidData);
        }
    }

    #[test]
    fn a_start_zeroes_the_gauges_and_keeps_the_rest() {
        let fd = MetricsPage::create(&TABLE).unwrap();
        let before = MetricsPage::start(&fd, &TABLE).unwrap();
        before.add(APPENDS, 2);
        before.set(BEHIND, 9);
        before.set(IN_FLIGHT.at(Method::Search), 4);
        before.set(IN_FLIGHT.at(Method::Read), 5);
        before.observe(COMMIT_DURATION, 3);
        before.observe(CHECKPOINT_SIZE, 1000);
        let kept = before.histogram(COMMIT_DURATION);
        let kept_size = before.histogram(CHECKPOINT_SIZE);
        drop(before);

        let mapped = MetricsPage::map(&fd, &TABLE).unwrap();
        assert_eq!(mapped.gauge(BEHIND), 9);

        let after = MetricsPage::start(&fd, &TABLE).unwrap();
        assert_eq!(after.gauge(BEHIND), 0);
        assert_eq!(after.gauge(IN_FLIGHT.at(Method::Search)), 0);
        assert_eq!(after.gauge(IN_FLIGHT.at(Method::Read)), 0);
        assert_eq!(after.counter(APPENDS), 2);
        assert_eq!(after.histogram(COMMIT_DURATION), kept);
        assert_eq!(after.histogram(CHECKPOINT_SIZE), kept_size);
    }

    fn reopened_read_only(fd: &OwnedFd) -> OwnedFd {
        let path = format!("/proc/self/fd/{}", std::os::fd::AsRawFd::as_raw_fd(fd));
        OwnedFd::from(std::fs::File::open(path).unwrap())
    }

    #[test]
    fn a_read_only_page_reads_what_its_process_recorded() {
        let fd = MetricsPage::create(&TABLE).unwrap();
        let page = MetricsPage::start(&fd, &TABLE).unwrap();
        let reader = ReadOnlyPage::map(reopened_read_only(&fd), &TABLE).unwrap();
        page.add(APPENDS, 2);
        page.set(IN_FLIGHT.at(Method::Read), 5);
        page.observe(COMMIT_DURATION, 3);
        page.observe(COMMIT_DURATION, 100);
        page.observe(CHECKPOINT_SIZE, 1000);
        assert_eq!(reader.counter(APPENDS), 2);
        assert_eq!(reader.gauge(IN_FLIGHT.at(Method::Read)), 5);
        assert_eq!(reader.gauge(IN_FLIGHT.at(Method::Search)), 0);
        assert_eq!(
            reader.histogram(COMMIT_DURATION),
            Observed {
                buckets: vec![0, 0, 1],
                above: 1,
                sum: 103
            }
        );
        assert_eq!(
            reader.histogram(CHECKPOINT_SIZE),
            page.histogram(CHECKPOINT_SIZE)
        );
        for process in ["ingest-worker", "query-front", "indexer"] {
            assert_eq!(rendered(&reader, process), rendered(&page, process));
        }
    }

    #[test]
    fn a_read_only_page_of_another_table_is_refused() {
        let larger = SharedTable::create(TABLE.slots() + 1).unwrap();
        let refused = ReadOnlyPage::map(&larger, &TABLE).err().unwrap();
        assert_eq!(refused.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn a_page_holds_the_slots_of_its_table() {
        let fd = MetricsPage::create(&TABLE).unwrap();
        let page = MetricsPage::map(&fd, &TABLE).unwrap();
        assert_eq!(page.0.len(), TABLE.slots());
    }
}
