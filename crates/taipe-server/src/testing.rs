//! What the tests of several modules share.

use std::fmt::{self, Write as _};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use taipe_core::Beat;
use taipe_core::clock::{Clock, Instant};
use taipe_roles::heartbeat::ProcessHeartbeat;
use taipe_wire::{Random, RandomError};
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Metadata, span};

/// What a [`Relay`] heartbeat was told.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Told {
    Beat,
    Serving,
}

/// A heartbeat that sends what it is told to the receiver it was made with.
pub(crate) struct Relay(Mutex<Sender<Told>>);

/// How long a test waits for what a heartbeat is told before it fails: a
/// bound on a wait for broken code, never a measure of working code.
const BOUND: Duration = Duration::from_secs(30);

impl Relay {
    pub(crate) fn new() -> (Self, Receiver<Told>) {
        let (told, telling) = channel();
        (Self(Mutex::new(told)), telling)
    }

    fn tell(&self, told: Told) {
        let _ = self.0.lock().unwrap().send(told);
    }
}

impl Beat for Relay {
    fn beat(&self) {
        self.tell(Told::Beat);
    }
}

impl ProcessHeartbeat for Relay {
    fn serving(&self) {
        self.tell(Told::Serving);
    }
}

/// A clock that stands still.
pub(crate) struct Still;

impl Clock for Still {
    fn now(&self) -> Instant {
        Instant::from_nanos(1 << 40)
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// A source of random bytes that gives sevens.
pub(crate) struct Sevens;

impl Random for Sevens {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        bytes.fill(7);
        Ok(())
    }
}

/// Returns the next `count` things told through `telling`.
pub(crate) fn take(telling: &Receiver<Told>, count: usize) -> Vec<Told> {
    (0..count)
        .map(|_| match telling.recv_timeout(BOUND) {
            Ok(told) => told,
            Err(RecvTimeoutError::Timeout) => panic!("the heartbeat was told nothing more"),
            Err(RecvTimeoutError::Disconnected) => panic!("the heartbeat is gone"),
        })
        .collect()
}

/// Records every event of one level reported while it is the default, set
/// with [`tracing::subscriber::with_default`], as its message followed by
/// each other field as `name=value`.
#[derive(Clone)]
pub(crate) struct Events {
    level: Level,
    said: Arc<Mutex<Vec<String>>>,
}

impl Events {
    pub(crate) fn at(level: Level) -> Self {
        Self {
            level,
            said: Arc::default(),
        }
    }

    pub(crate) fn said(&self) -> Vec<String> {
        self.said.lock().unwrap().clone()
    }
}

impl tracing::Subscriber for Events {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        if *event.metadata().level() == self.level {
            let mut said = Said::default();
            event.record(&mut said);
            self.said.lock().unwrap().push(said.0);
        }
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

#[derive(Default)]
struct Said(String);

impl Visit for Said {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.0.insert_str(0, &format!("{value:?}"));
        } else {
            let _ = write!(self.0, " {}={value:?}", field.name());
        }
    }
}
