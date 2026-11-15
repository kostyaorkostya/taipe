use std::collections::{HashMap, VecDeque};

use taipe_core::log::{TopicId, Trainable};

use super::Train;

#[derive(Default)]
pub struct Training {
    waiting: VecDeque<TopicId>,
    trainable: HashMap<TopicId, Trainable>,
    running: Option<TopicId>,
    failed: HashMap<TopicId, u64>,
}

impl Training {
    const FIRST: u64 = 256 << 10;
    const GAP: u64 = 32 << 20;
    const SAMPLE: u64 = 2 << 20;
    const GROWTH: u64 = 3;

    /// A log that trained, or failed to, at `at` trains again at four times
    /// it, up to [`Self::GAP`] later: a mature topic gains little from
    /// retraining.
    fn threshold(at: u64) -> u64 {
        at.saturating_mul(Self::GROWTH)
            .clamp(Self::FIRST, Self::GAP)
    }

    pub fn observe(&mut self, topic: TopicId, trainable: Trainable) -> Option<Train> {
        let due = trainable.since_trained() >= Self::threshold(trainable.trained)
            && self.failed.get(&topic).is_none_or(|&failed| {
                trainable.bytes.saturating_sub(failed) >= Self::threshold(failed)
            });
        if let Some(waiting) = self.trainable.get_mut(&topic) {
            *waiting = trainable;
        } else if due {
            self.trainable.insert(topic, trainable);
            self.waiting.push_back(topic);
        }
        self.next()
    }

    pub fn trained(&mut self, topic: TopicId) -> Option<Train> {
        if self.running.take_if(|running| *running == topic).is_some() {
            self.trainable.remove(&topic);
            self.failed.remove(&topic);
        }
        self.next()
    }

    /// Ends `topic`'s training as failed: it retries after as much growth as
    /// a success would have needed, so repeated failures back off.
    pub fn failed(&mut self, topic: TopicId) -> Option<Train> {
        if self.running.take_if(|running| *running == topic).is_some()
            && let Some(trainable) = self.trainable.remove(&topic)
        {
            self.failed.insert(topic, trainable.bytes);
        }
        self.next()
    }

    fn next(&mut self) -> Option<Train> {
        if self.running.is_some() {
            return None;
        }
        let topic = self.waiting.pop_front()?;
        self.running = Some(topic);
        Some(Train {
            topic,
            trained: self.trainable[&topic].trained,
            sample: Self::SAMPLE,
        })
    }
}

impl Train {
    const COST_PER_SAMPLE_BYTE: u64 = 3;
    /// About 10 ms of the worker's time.
    const BASE_COST: u64 = 3 << 19;

    pub fn cost(&self) -> u64 {
        self.sample
            .saturating_mul(Self::COST_PER_SAMPLE_BYTE)
            .saturating_add(Self::BASE_COST)
    }
}

#[cfg(test)]
mod tests {
    use taipe_core::log::conformance::MIB;

    use super::*;

    const A: TopicId = TopicId([1; 16]);
    const B: TopicId = TopicId([2; 16]);
    const KIB: u64 = 1 << 10;
    const GIB: u64 = 1 << 30;

    fn trainable(bytes: u64, trained: u64) -> Trainable {
        Trainable { bytes, trained }
    }

    #[test]
    fn a_topic_first_trains_at_256_kib() {
        let mut training = Training::default();
        assert_eq!(training.observe(A, trainable(255 * KIB, 0)), None);
        assert_eq!(
            training.observe(A, trainable(256 * KIB, 0)),
            Some(Train {
                topic: A,
                trained: 0,
                sample: 2 * MIB
            })
        );
    }

    #[test]
    fn retraining_waits_for_four_times_the_last_then_every_32_mib() {
        let thresholds = [(MIB, 3 * MIB), (16 * MIB, 32 * MIB), (GIB, 32 * MIB)];
        for (trained, gap) in thresholds {
            let mut training = Training::default();
            assert_eq!(
                training.observe(A, trainable(trained + gap - 1, trained)),
                None
            );
            assert!(
                training
                    .observe(A, trainable(trained + gap, trained))
                    .is_some()
            );
        }
    }

    #[test]
    fn one_topic_trains_at_a_time_and_the_others_wait_in_order() {
        let mut training = Training::default();
        let topic = |train: Option<Train>| train.map(|train| train.topic);
        assert_eq!(topic(training.observe(A, trainable(MIB, 0))), Some(A));
        assert_eq!(training.observe(B, trainable(MIB, 0)), None);
        assert_eq!(training.observe(A, trainable(2 * MIB, 0)), None);
        assert_eq!(topic(training.trained(A)), Some(B));
        assert_eq!(training.trained(B), None);
    }

    #[test]
    fn a_waiting_topic_trains_on_its_latest_numbers() {
        let mut training = Training::default();
        training.observe(A, trainable(MIB, 0));
        training.observe(B, trainable(MIB, 0));
        training.observe(B, trainable(3 * MIB, MIB));
        assert_eq!(
            training.trained(A),
            Some(Train {
                topic: B,
                trained: MIB,
                sample: 2 * MIB
            })
        );
    }

    #[test]
    fn a_failing_topic_waits_longer_after_each_failure() {
        let mut training = Training::default();
        training.observe(A, trainable(300 * KIB, 0));
        assert_eq!(training.failed(A), None);
        assert_eq!(training.observe(A, trainable(1199 * KIB, 0)), None);
        assert!(training.observe(A, trainable(1200 * KIB, 0)).is_some());
        training.failed(A);
        assert_eq!(training.observe(A, trainable(4799 * KIB, 0)), None);
        assert!(training.observe(A, trainable(4800 * KIB, 0)).is_some());
        training.trained(A);
        assert!(training.observe(A, trainable(5 * MIB, 0)).is_some());
    }

    #[test]
    fn only_the_running_training_ends() {
        let mut training = Training::default();
        training.observe(A, trainable(MIB, 0));
        training.observe(B, trainable(MIB, 0));
        assert_eq!(training.failed(B), None);
        assert_eq!(
            training.trained(A).map(|train| train.topic),
            Some(B),
            "B still waits"
        );
    }

    #[test]
    fn a_training_is_charged_three_bytes_a_sample_byte_and_a_base() {
        let train = Train {
            topic: A,
            trained: 0,
            sample: 2 * MIB,
        };
        assert_eq!(train.cost(), 6 * MIB + 3 * MIB / 2);
    }
}
