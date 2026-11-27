use std::collections::{HashMap, VecDeque};

use taipe_core::log::{TopicId, Trainable, Trained};

use super::{LogError, Train, TrainError};

#[derive(Default)]
pub struct Training {
    waiting: VecDeque<TopicId>,
    trainable: HashMap<TopicId, Trainable>,
    running: Option<TopicId>,
    failed: HashMap<TopicId, u64>,
}

impl Training {
    const SAMPLE: u64 = 2 << 20;

    pub fn observe(&mut self, topic: TopicId, trainable: Trainable) -> Option<Train> {
        let due = trainable.is_due(self.failed.get(&topic).copied());
        if let Some(waiting) = self.trainable.get_mut(&topic) {
            *waiting = trainable;
        } else if due {
            self.trainable.insert(topic, trainable);
            self.waiting.push_back(topic);
        }
        self.next()
    }

    /// Ends `topic`'s training with the worker's `answer`: as failed on any
    /// error but the topic gone or its log not due.
    pub fn answered(
        &mut self,
        topic: TopicId,
        answer: &Result<Option<Trained>, TrainError>,
    ) -> Option<Train> {
        match answer {
            Ok(_) | Err(TrainError::NotDue | TrainError::Log(LogError::UnknownTopic)) => {
                self.trained(topic)
            }
            Err(_) => self.failed(topic),
        }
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
    fn failed(&mut self, topic: TopicId) -> Option<Train> {
        if self.running.take_if(|running| *running == topic).is_some()
            && let Some(trainable) = self.trainable.remove(&topic)
        {
            self.failed.insert(topic, trainable.bytes);
        }
        self.next()
    }

    /// Returns whether `topic` waits to train or is training.
    pub fn is_busy(&self, topic: TopicId) -> bool {
        self.running == Some(topic) || self.waiting.contains(&topic)
    }

    /// Forgets `topic`'s failed trainings, as the worker does when it makes
    /// or moves a log for it.
    pub fn forget(&mut self, topic: TopicId) {
        self.failed.remove(&topic);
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

    fn refused() -> Result<Option<Trained>, TrainError> {
        Err(TrainError::Refused("too alike".into()))
    }

    /// Returns training whose topic `A` failed at 300 KiB, and is due again
    /// at 1200 KiB.
    fn failed_once() -> Training {
        let mut training = Training::default();
        training.observe(A, trainable(300 * KIB, 0));
        assert_eq!(training.answered(A, &refused()), None);
        training
    }

    #[test]
    fn a_refused_or_failed_training_backs_off() {
        let storage = Err(TrainError::Log(LogError::Storage("disk".into())));
        for answer in [refused(), storage] {
            let mut training = failed_once();
            assert!(training.observe(A, trainable(1200 * KIB, 0)).is_some());
            assert_eq!(training.answered(A, &answer), None);
            assert_eq!(training.observe(A, trainable(4799 * KIB, 0)), None);
        }
    }

    #[test]
    fn a_training_the_worker_finds_not_due_or_gone_ends_as_a_success_does() {
        let answers = [
            Err(TrainError::NotDue),
            Err(TrainError::Log(LogError::UnknownTopic)),
            Ok(None),
        ];
        for answer in answers {
            let mut training = failed_once();
            assert!(training.observe(A, trainable(1200 * KIB, 0)).is_some());
            assert_eq!(training.answered(A, &answer), None);
            assert!(
                training.observe(A, trainable(1199 * KIB, 0)).is_some(),
                "{answer:?} backed off"
            );
        }
    }

    #[test]
    fn a_topic_is_busy_while_it_waits_or_trains() {
        let mut training = Training::default();
        assert!(!training.is_busy(A));
        training.observe(A, trainable(MIB, 0));
        training.observe(B, trainable(MIB, 0));
        assert!(training.is_busy(A) && training.is_busy(B));
        training.trained(A);
        assert!(!training.is_busy(A) && training.is_busy(B));
    }

    #[test]
    fn a_forgotten_failure_backs_off_no_more() {
        let mut training = failed_once();
        training.forget(A);
        assert!(training.observe(A, trainable(300 * KIB, 0)).is_some());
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
