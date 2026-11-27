use std::collections::{HashSet, VecDeque};
use std::time::Instant;

use taipe_core::log::{TopicId, Trained};

use super::Batching;
use crate::ingest::backup::{BackupError, Ended, Request, Stored};
use crate::ingest::{Train, TrainError, Training};

/// The channel client the backup server calls the ingest worker through.
pub trait Channel {
    /// Hands `request` to the client, to be sent after the calls before it.
    ///
    /// # Errors
    ///
    /// Returns the client's error: the channel is closed or failed.
    fn call(&mut self, request: Request) -> Result<(), taipe_ipc::Error>;

    /// Returns the answer to the oldest call not yet answered, once it has
    /// arrived by `now`.
    fn answer(&mut self, now: Instant) -> Option<Answer>;
}

/// The answer to a call, as the channel client gives it.
#[derive(Debug)]
pub enum Answer {
    Store(Result<Result<Stored, BackupError>, taipe_ipc::Error>),
    Finish(Result<Result<(), BackupError>, taipe_ipc::Error>),
    Train(Result<Result<Option<Trained>, TrainError>, taipe_ipc::Error>),
}

/// Names a request of the admin CLI whose calls the backup server makes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RequestId(u64);

/// The calls the backup server has made and the ingest worker has not
/// answered, over every connection, and those ready to be made, in order.
///
/// A call is handed to the channel only while the calls not yet answered,
/// with it, take at most `in_flight_bytes` and number at most
/// [`Batching::max_calls`], or when none is unanswered.
pub struct InFlight {
    batching: Batching,
    sent: VecDeque<Sent>,
    bytes: u64,
    queue: VecDeque<Ready>,
    training: Training,
    /// Topics whose training ended unsent.
    lost: HashSet<TopicId>,
    next_id: u64,
    hung_up: bool,
}

struct Sent {
    bytes: u64,
    owner: Option<RequestId>,
    topic: Option<TopicId>,
    train: bool,
}

struct Ready {
    request: Request,
    bytes: u64,
    owner: Option<RequestId>,
    topic: Option<TopicId>,
}

impl InFlight {
    /// Bytes a call's frame takes besides its request: the frame's length,
    /// the call's id as a varint of at most 10 bytes, and its deadline, none.
    pub const FRAMING: u64 = 4 + 10 + 1;

    #[must_use]
    pub fn new(batching: Batching) -> Self {
        Self {
            batching,
            sent: VecDeque::new(),
            bytes: 0,
            queue: VecDeque::new(),
            training: Training::default(),
            lost: HashSet::new(),
            next_id: 0,
            hung_up: false,
        }
    }

    /// Returns the bytes `request` takes as a call, at most 9 more than its
    /// frame.
    ///
    /// # Panics
    ///
    /// Panics if postcard cannot size the request, which no type of the
    /// backup protocol causes.
    #[must_use]
    pub fn encoded_len(request: &Request) -> u64 {
        let encoded = postcard::experimental::serialized_size(request)
            .expect("a backup call has no type postcard cannot size");
        encoded as u64 + Self::FRAMING
    }

    pub fn request_id(&mut self) -> RequestId {
        let id = RequestId(self.next_id);
        self.next_id += 1;
        id
    }

    /// Queues `request`, a call of `owner`'s or a training, about `topic`:
    /// the topic of the section it stores or of the log it trains. Once hung
    /// up, it drops the call, ending a training unsent.
    pub fn ready(&mut self, request: Request, owner: Option<RequestId>, topic: Option<TopicId>) {
        if let Request::Store(store) = &request
            && let Some(section) = store.opens
        {
            self.training.forget(section.topic);
            self.lost.remove(&section.topic);
        }
        if self.hung_up {
            if let Request::Train(train) = request {
                self.not_trained(train.topic);
            }
            return;
        }
        self.queue.push_back(Ready {
            bytes: Self::encoded_len(&request),
            request,
            owner,
            topic,
        });
    }

    /// Hands the ready calls to `channel` in order, while there is room.
    ///
    /// # Errors
    ///
    /// Returns the channel's error for a store or a finish; a training it
    /// cannot hand over ends unsent.
    pub fn send(&mut self, channel: &mut dyn Channel) -> Result<(), taipe_ipc::Error> {
        while let Some(ready) = self.queue.pop_front() {
            let room = self.sent.is_empty()
                || (self.bytes + ready.bytes <= self.batching.in_flight_bytes
                    && self.sent.len() < self.batching.max_calls());
            if !room {
                self.queue.push_front(ready);
                break;
            }
            let train = match &ready.request {
                Request::Train(train) => Some(train.topic),
                _ => None,
            };
            match (channel.call(ready.request), train) {
                (Ok(()), _) => {
                    self.bytes += ready.bytes;
                    self.sent.push_back(Sent {
                        bytes: ready.bytes,
                        owner: ready.owner,
                        topic: ready.topic,
                        train: train.is_some(),
                    });
                }
                (Err(_), Some(topic)) => self.not_trained(topic),
                (Err(error), None) => return Err(error),
            }
        }
        Ok(())
    }

    /// Takes every answer `channel` has by `now`, passes the trainable bytes
    /// and the trainings' answers to the training, and readies the
    /// trainings it returns. Returns the answers of calls that a request
    /// made, each paired with the request's id, to be taken before the next
    /// [`send`](Self::send).
    ///
    /// # Panics
    ///
    /// Panics if `channel` answers more calls than were handed to it.
    pub fn take(&mut self, channel: &mut dyn Channel, now: Instant) -> Vec<(RequestId, Answer)> {
        let mut answers = Vec::new();
        while let Some(answer) = channel.answer(now) {
            let sent = self
                .sent
                .pop_front()
                .expect("the channel answers only the calls handed to it");
            self.bytes -= sent.bytes;
            match (&answer, sent.topic) {
                (Answer::Store(Ok(Ok(stored))), Some(topic)) => {
                    if stored.ended == Some(Ended::InPlace) {
                        self.training.forget(topic);
                    }
                    if let Some(trainable) = stored.trainable
                        && let Some(train) = self.training.observe(topic, trainable)
                    {
                        self.ready_train(train);
                    }
                }
                (Answer::Train(Ok(trained)), Some(topic)) => {
                    if let Some(train) = self.training.answered(topic, trained) {
                        self.ready_train(train);
                    }
                }
                (Answer::Train(Err(_)), Some(topic)) => self.not_trained(topic),
                _ => {}
            }
            if let Some(owner) = sent.owner {
                answers.push((owner, answer));
            }
        }
        answers
    }

    /// Returns whether a call `owner` made waits to be handed over.
    #[must_use]
    pub fn holds(&self, owner: RequestId) -> bool {
        self.queue.iter().any(|ready| ready.owner == Some(owner))
    }

    /// Drops the calls `owner` made that wait to be handed over, and returns
    /// how many.
    pub fn drop_ready(&mut self, owner: RequestId) -> usize {
        let before = self.queue.len();
        self.queue.retain(|ready| ready.owner != Some(owner));
        before - self.queue.len()
    }

    /// Returns whether `topic`'s log waits to train or is training.
    #[must_use]
    pub fn trains(&self, topic: TopicId) -> bool {
        self.training.is_busy(topic)
    }

    /// Returns whether `topic`'s log waits to train and its training is not
    /// handed over.
    #[must_use]
    pub fn trains_unsent(&self, topic: TopicId) -> bool {
        self.training.is_busy(topic)
            && !self
                .sent
                .iter()
                .any(|sent| sent.train && sent.topic == Some(topic))
    }

    /// Returns whether `topic`'s training ended without being handed over.
    #[must_use]
    pub fn lost_training(&self, topic: TopicId) -> bool {
        self.lost.contains(&topic)
    }

    /// Drops every call waiting to be handed over; no call is made after.
    pub fn hang_up(&mut self) {
        self.hung_up = true;
        for ready in std::mem::take(&mut self.queue) {
            if let Request::Train(train) = ready.request {
                self.not_trained(train.topic);
            }
        }
    }

    /// Returns the bytes of the calls handed over and not yet answered.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Returns how many calls are handed over and not yet answered.
    #[must_use]
    pub fn unanswered(&self) -> usize {
        self.sent.len()
    }

    fn ready_train(&mut self, train: Train) {
        let topic = train.topic;
        self.ready(Request::Train(train), None, Some(topic));
    }

    /// Ends `topic`'s training unsent, and readies the next.
    fn not_trained(&mut self, topic: TopicId) {
        self.lost.insert(topic);
        let mut next = self.training.trained(topic);
        while let Some(train) = next.take() {
            if self.hung_up {
                self.lost.insert(train.topic);
                next = self.training.trained(train.topic);
            } else {
                self.ready_train(train);
            }
        }
    }

    /// Returns the bytes postcard takes to encode `n` as a length.
    pub(super) fn varint_len(n: usize) -> u64 {
        u64::from(n.bit_width().div_ceil(7).max(1))
    }
}
