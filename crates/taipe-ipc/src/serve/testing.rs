use std::cell::{Cell, RefCell};
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::{Clock, Handler, Reply, Sent, Tick};
use crate::frame::{FrameReader, read_message, write_message};
use crate::{
    Answer, Call, Envelope, Error, Hello, IncarnationId, Method, Monotonic, Protocol, Unanswered,
};

pub(crate) const INCARNATION: IncarnationId = IncarnationId([3; 32]);
pub(crate) const MAX: usize = 4096;

pub(crate) struct Echo;

impl Protocol for Echo {
    const NAME: &'static str = "echo";
    type Request = Say;
}

#[derive(Serialize, Deserialize, Debug)]
pub(crate) enum Say {
    Say(Vec<u8>),
}

impl Method<Echo> for Say {
    type Response = Vec<u8>;
}

pub(crate) struct Store;

impl Protocol for Store {
    const NAME: &'static str = "store";
    type Request = Put;
}

#[derive(Serialize, Deserialize, Debug)]
pub(crate) enum Put {
    Put(u64),
}

impl Method<Store> for Put {
    type Response = u64;
}

pub(crate) struct Secret;

impl Protocol for Secret {
    const NAME: &'static str = "secret";
    const SECRET_RESPONSES: bool = true;
    type Request = Say;
}

impl Method<Secret> for Say {
    type Response = Vec<u8>;
}

/// A clock that moves only when told to.
pub(crate) struct ManualClock(Cell<Instant>);

impl ManualClock {
    pub(crate) fn new() -> Self {
        Self(Cell::new(Instant::now()))
    }

    pub(crate) fn advance(&self, by: Duration) {
        self.0.set(self.0.get() + by);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Instant {
        self.0.get()
    }

    fn monotonic(&self) -> Monotonic {
        Monotonic::from_instant(self.0.get(), &super::SystemClock)
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// What a [`Recorder`] handled: a `Say` of so many bytes or a `Put` of a
/// value, or a tick.
#[derive(PartialEq, Eq, Debug, Clone, Copy)]
pub(crate) enum Seen {
    Said(usize),
    Put(u64),
    Tick,
}

/// Records what it handles, and advances its clock by a request's cost: a
/// `Say`'s length or a `Put`'s value, in nanoseconds; and by `tick_cost` on
/// its first tick. Its tick is due at once until it has ticked `due_ticks`
/// times, and never after.
pub(crate) struct Recorder<'c> {
    pub(crate) clock: &'c ManualClock,
    pub(crate) seen: RefCell<Vec<Seen>>,
    pub(crate) tick_cost: Duration,
    pub(crate) fail_tick: bool,
    pub(crate) due_ticks: usize,
    ticked: usize,
}

impl<'c> Recorder<'c> {
    pub(crate) fn new(clock: &'c ManualClock) -> Self {
        Self {
            clock,
            seen: RefCell::new(Vec::new()),
            tick_cost: Duration::ZERO,
            fail_tick: false,
            due_ticks: 0,
            ticked: 0,
        }
    }

    pub(crate) fn requests(&self) -> Vec<Seen> {
        self.seen
            .borrow()
            .iter()
            .copied()
            .filter(|seen| *seen != Seen::Tick)
            .collect()
    }

    fn cost(&self, ns: usize) {
        self.clock
            .advance(Duration::from_nanos(u64::try_from(ns).unwrap()));
    }
}

impl Handler<Echo> for Recorder<'_> {
    fn handle<'a>(&mut self, request: Say, reply: Reply<'a, Echo>) -> Result<Sent<'a>, Error> {
        let Say::Say(bytes) = &request;
        self.seen.borrow_mut().push(Seen::Said(bytes.len()));
        self.cost(bytes.len());
        reply.answer(request, |Say::Say(bytes)| bytes)
    }
}

impl Handler<Secret> for Recorder<'_> {
    fn handle<'a>(&mut self, request: Say, reply: Reply<'a, Secret>) -> Result<Sent<'a>, Error> {
        reply.answer(request, |Say::Say(bytes)| bytes)
    }
}

impl Handler<Store> for Recorder<'_> {
    fn handle<'a>(&mut self, request: Put, reply: Reply<'a, Store>) -> Result<Sent<'a>, Error> {
        let Put::Put(value) = request;
        self.seen.borrow_mut().push(Seen::Put(value));
        self.cost(usize::try_from(value).unwrap());
        reply.answer(request, |_| value)
    }
}

impl Tick for Recorder<'_> {
    fn tick(&mut self, _: Instant) -> Result<(), Error> {
        if self.fail_tick {
            return Err(Error::Closed);
        }
        self.seen.borrow_mut().push(Seen::Tick);
        self.ticked += 1;
        if self.ticked == 1 {
            self.clock.advance(self.tick_cost);
        }
        Ok(())
    }

    fn next_tick(&self, _: Instant) -> Option<Duration> {
        (self.ticked < self.due_ticks).then_some(Duration::ZERO)
    }
}

pub(crate) fn hello(protocol: &str) -> Vec<u8> {
    let mut out = Vec::new();
    Hello {
        incarnation: INCARNATION,
        protocol: protocol.to_owned(),
    }
    .write(&mut out, MAX)
    .unwrap();
    out
}

pub(crate) fn call<T: Serialize>(id: u64, deadline: Option<Instant>, body: T) -> Vec<u8> {
    let mut out = Vec::new();
    write_message(&mut out, MAX, &Call { id, deadline, body }).unwrap();
    out
}

pub(crate) fn say(id: u64, len: usize) -> Vec<u8> {
    call(id, None, Say::Say(vec![7; len]))
}

pub(crate) fn put(id: u64, value: u64) -> Vec<u8> {
    call(id, None, Put::Put(value))
}

/// Decodes the answers in `bytes`, after the server's hello if `hello`.
pub(crate) fn answers<T: DeserializeOwned>(
    bytes: &[u8],
    hello: bool,
) -> Vec<(u64, Result<T, Unanswered>)> {
    let mut frames = FrameReader::new(MAX);
    frames.push(bytes);
    if hello {
        frames.next_frame().unwrap().unwrap();
    }
    let mut answers = Vec::new();
    while let Some(payload) = frames.next_frame().unwrap() {
        let envelope: Envelope<T> = read_message(payload).unwrap();
        answers.push((
            envelope.id,
            match envelope.body {
                Answer::Answered(body) => Ok(body),
                Answer::Unanswered(reason) => Err(reason),
            },
        ));
    }
    frames.end().unwrap();
    answers
}
