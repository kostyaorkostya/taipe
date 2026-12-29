//! What taipe's processes count and time: one static table of metrics, the
//! traits that record and read them, a reference in memory and a metrics
//! page, the Prometheus text that renders them, and the HTTP request a
//! scraper asks for that text with.

mod build;
#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod http;
mod memory;
mod page;
mod render;
pub mod table;
pub mod topic;

use std::time::Duration;

pub use build::BuildInfo;
pub use http::{
    Asked, DecodedResponse, HttpVersion, ResponseDecoder, ResponseError, Scrape, ScrapeServer,
};
pub use memory::MemoryMetrics;
pub use page::{MetricsPage, ReadOnlyPage};
pub use render::{MetricsPages, TopicPages};
pub use table::{
    Buckets, Counter, CounterUnit, Gauge, Histogram, Kind, Label, Labels, Metric, Table, Unit,
};
pub use topic::{
    ManifestError, MemoryTopicMetrics, NoopTopicMetrics, ReadOnlyTopicPage, TopicCounter,
    TopicEntry, TopicGauge, TopicHistogram, TopicManifest, TopicMetric, TopicMetricsPage,
    TopicMetricsRead, TopicMetricsWrite, TopicSlot, TopicTable,
};

/// Records metrics, each through the identifier its table gives it.
pub trait MetricsWrite {
    /// Adds `n` to `counter`, wrapping past `u64::MAX`.
    fn add(&self, counter: Counter, n: u64);

    fn set(&self, gauge: Gauge, value: u64);

    /// Counts `value`, in the histogram's unit, in the first bucket whose
    /// bound is at least `value`, and adds it to the sum, which wraps past
    /// `u64::MAX`.
    fn observe(&self, histogram: Histogram, value: u64);

    /// Observes `duration` in whole microseconds.
    fn time(&self, histogram: Histogram, duration: Duration) {
        self.observe(histogram, Unit::micros(duration));
    }
}

/// Reads back what [`MetricsWrite`] recorded.
pub trait MetricsRead {
    fn counter(&self, counter: Counter) -> u64;

    fn gauge(&self, gauge: Gauge) -> u64;

    fn histogram(&self, histogram: Histogram) -> Observed;
}

/// What a histogram counted, bucket by bucket rather than cumulatively.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Observed {
    /// The values counted under each bound, lowest bound first.
    pub buckets: Vec<u64>,
    /// The values above the last bound.
    pub above: u64,
    pub sum: u64,
}

impl Observed {
    fn empty(buckets: Buckets) -> Self {
        Self {
            buckets: vec![0; buckets.bounds()],
            above: 0,
            sum: 0,
        }
    }
}
