use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use crate::{Counter, Gauge, Histogram, MetricsRead, MetricsWrite, Observed};

/// Reference implementation of [`MetricsWrite`] and [`MetricsRead`]: the
/// values recorded, by series, in memory. It knows nothing of restarts; a
/// test takes a new one for each run of a process.
#[derive(Debug, Default)]
pub struct MemoryMetrics {
    values: Mutex<HashMap<usize, u64>>,
    histograms: Mutex<HashMap<usize, Observed>>,
}

impl MemoryMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn values(&self) -> std::sync::MutexGuard<'_, HashMap<usize, u64>> {
        self.values.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn histograms(&self) -> std::sync::MutexGuard<'_, HashMap<usize, Observed>> {
        self.histograms
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl MetricsWrite for MemoryMetrics {
    fn add(&self, counter: Counter, n: u64) {
        let mut values = self.values();
        let value = values.entry(counter.first()).or_default();
        *value = value.wrapping_add(n);
    }

    fn set(&self, gauge: Gauge, value: u64) {
        self.values().insert(gauge.first(), value);
    }

    fn observe(&self, histogram: Histogram, value: u64) {
        let buckets = histogram.buckets();
        let mut histograms = self.histograms();
        let observed = histograms
            .entry(histogram.first())
            .or_insert_with(|| Observed::empty(buckets));
        match (0..buckets.bounds()).find(|&i| value <= buckets.bound(i)) {
            Some(i) => observed.buckets[i] += 1,
            None => observed.above += 1,
        }
        observed.sum = observed.sum.wrapping_add(value);
    }
}

impl MetricsRead for MemoryMetrics {
    fn counter(&self, counter: Counter) -> u64 {
        self.values().get(&counter.first()).copied().unwrap_or(0)
    }

    fn gauge(&self, gauge: Gauge) -> u64 {
        self.values().get(&gauge.first()).copied().unwrap_or(0)
    }

    fn histogram(&self, histogram: Histogram) -> Observed {
        self.histograms()
            .get(&histogram.first())
            .cloned()
            .unwrap_or_else(|| Observed::empty(histogram.buckets()))
    }
}

#[cfg(test)]
mod tests {
    use super::MemoryMetrics;

    crate::metrics_conformance!(|_| MemoryMetrics::new());
}
