use std::marker::PhantomData;
use std::time::Instant;

use tracing::{debug, debug_span};
use zeroize::Zeroize;

use super::share::{ChannelId, Share, Shares};
use super::{Handler, Reply, unanswered};
use crate::frame::{FrameReader, read_message};
use crate::stop::{Cancels, Stop};
use crate::{Call, Error, Hello, IncarnationId, Monotonic, Protocol};

/// Tells the time.
pub trait Clock {
    /// Returns the time on this process's monotonic clock.
    fn now(&self) -> Instant;

    /// Returns the time on the monotonic clock the server's processes share.
    fn monotonic(&self) -> Monotonic;

    /// Returns the time of day, for what is compared across hosts or
    /// reboots.
    fn wall(&self) -> jiff::Timestamp;
}

/// The system's clocks.
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn monotonic(&self) -> Monotonic {
        Monotonic::now()
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::now()
    }
}

/// The server ends of several channels, each bound to its protocol, that
/// one thread serves with handlers of type `H`: it takes the bytes each
/// channel reads, runs one request at a time and returns its answer to
/// write, sharing the time between channels as `docs/spec/processes.md`
/// ("Serving several channels") states. It does no I/O.
pub struct Channels<H> {
    bound: Vec<Box<dyn Bound<H>>>,
    shares: Shares,
    awaiting: Option<ChannelId>,
    out: Vec<u8>,
}

/// Which channels [`Channels`] reads from, and whether it can run a
/// request without reading.
#[derive(PartialEq, Eq, Debug)]
pub struct Interest {
    /// The channels to read from.
    pub read: Vec<ChannelId>,
    /// Whether [`Channels::run`] runs a request without more bytes.
    pub runnable: bool,
}

/// A request [`Channels::run`] ran, and its answer, to write to its channel.
/// Dropping it wipes the answer of a protocol whose responses carry secrets.
pub struct Ran<'a> {
    channel: ChannelId,
    out: &'a mut Vec<u8>,
    secret: bool,
}

impl Ran<'_> {
    pub fn channel(&self) -> ChannelId {
        self.channel
    }

    pub fn answer(&self) -> &[u8] {
        self.out
    }
}

impl Drop for Ran<'_> {
    fn drop(&mut self) {
        if self.secret {
            self.out.zeroize();
        }
    }
}

impl<H> Default for Channels<H> {
    fn default() -> Self {
        Self {
            bound: Vec::new(),
            shares: Shares::default(),
            awaiting: None,
            out: Vec::new(),
        }
    }
}

impl<H> Channels<H> {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Binds a channel to protocol `P` and `H`'s handler of it, with `share`
    /// of the time, the client's `cancels` table if it has one, and a limit
    /// of `max_frame` on the frames it reads and writes.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TooLarge`] if our hello exceeds `max_frame`.
    pub fn bind<P: Protocol>(
        &mut self,
        incarnation: IncarnationId,
        share: Share,
        cancels: Option<Cancels>,
        max_frame: usize,
    ) -> Result<ChannelId, Error>
    where
        H: Handler<P>,
    {
        let hello = Hello {
            incarnation,
            protocol: P::NAME.to_owned(),
        };
        let mut ours = Vec::new();
        hello.write(&mut ours, max_frame)?;
        self.bound.push(Box::new(BoundTo::<P> {
            frames: FrameReader::new(max_frame),
            hello,
            ours,
            greeted: false,
            cancels,
            max_frame,
            protocol: PhantomData,
        }));
        Ok(self.shares.add(share))
    }

    /// Returns the hello to send first on `channel`.
    pub fn hello(&self, channel: ChannelId) -> &[u8] {
        self.bound[channel.0].ours()
    }

    /// Returns room for at least `min` bytes read from `channel`, to count
    /// with [`Self::filled`].
    pub fn spare(&mut self, channel: ChannelId, min: usize) -> &mut [u8] {
        self.bound[channel.0].frames().spare(min)
    }

    /// Counts `read` bytes read from `channel` into the room
    /// [`Self::spare`] returned.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Mismatch`] if the peer's hello differs from ours,
    /// and [`Error::TooLarge`] if the next frame's header announces more than
    /// the limit; [`Self::run`] refuses a later one. The channel is unusable
    /// afterwards.
    pub fn filled(&mut self, channel: ChannelId, read: usize) -> Result<(), Error> {
        self.bound[channel.0].filled(read)
    }

    /// Takes the end of what `channel` reads.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] if it ended before the peer's hello, and
    /// [`Error::Truncated`] inside a frame.
    pub fn closed(&mut self, channel: ChannelId) -> Result<(), Error> {
        self.bound[channel.0].closed()
    }

    /// Returns which channels to read before [`Self::run`] can go on, and
    /// whether it can run a request without reading.
    pub fn interest(&self) -> Interest {
        let channels = (0..self.bound.len()).map(ChannelId);
        let read = match self.awaiting {
            Some(awaiting) => vec![awaiting],
            None => channels.collect(),
        }
        .into_iter()
        .filter(|&channel| !self.bound[channel.0].holds_request())
        .collect();
        let next = self
            .awaiting
            .or_else(|| self.shares.pick(|channel| self.waiting(channel)));
        Interest {
            read,
            runnable: next.is_some_and(|channel| self.bound[channel.0].holds_request()),
        }
    }

    /// Runs the next request with `handler`, charging its channel the time
    /// `clock` measures from before its decoding to after its answer's
    /// encoding. Returns `None` if no request can run without more bytes.
    ///
    /// The next request is the one the server waits for the rest of, if it
    /// does; otherwise that of the waiting channel with the lowest charge,
    /// and if its frame is still arriving, the server waits for the rest
    /// before it runs any other.
    ///
    /// # Errors
    ///
    /// Returns the channel and its error if its request is malformed, its
    /// frame exceeds the limit, or the handler fails. The channel is
    /// unusable afterwards.
    pub fn run(
        &mut self,
        handler: &mut H,
        clock: &dyn Clock,
    ) -> Result<Option<Ran<'_>>, (ChannelId, Error)> {
        let next = if let Some(awaiting) = self.awaiting {
            awaiting
        } else {
            let bound = &self.bound;
            let Some(next) = self
                .shares
                .choose(|channel: ChannelId| bound[channel.0].waiting())
            else {
                return Ok(None);
            };
            next
        };
        let bound = &mut self.bound[next.0];
        if !bound.holds_request() {
            self.awaiting = Some(next);
            return Ok(None);
        }
        self.awaiting = None;
        self.out.clear();
        let started = clock.now();
        bound
            .run(handler, &mut self.out, clock)
            .map_err(|error| (next, error))?;
        self.shares
            .charge(next, clock.now().saturating_duration_since(started));
        Ok(Some(Ran {
            channel: next,
            out: &mut self.out,
            secret: bound.secret(),
        }))
    }

    fn waiting(&self, channel: ChannelId) -> bool {
        self.bound[channel.0].waiting()
    }

    #[cfg(test)]
    pub(crate) fn shares(&self) -> &Shares {
        &self.shares
    }
}

/// A channel bound to one protocol, which it runs requests of with `H`.
trait Bound<H> {
    fn ours(&self) -> &[u8];
    fn frames(&mut self) -> &mut FrameReader;
    fn filled(&mut self, read: usize) -> Result<(), Error>;
    fn closed(&mut self) -> Result<(), Error>;
    fn waiting(&self) -> bool;
    fn holds_request(&self) -> bool;
    fn secret(&self) -> bool;
    fn run(&mut self, handler: &mut H, out: &mut Vec<u8>, clock: &dyn Clock) -> Result<(), Error>;
}

struct BoundTo<P> {
    frames: FrameReader,
    hello: Hello,
    ours: Vec<u8>,
    greeted: bool,
    cancels: Option<Cancels>,
    max_frame: usize,
    protocol: PhantomData<fn() -> P>,
}

impl<P: Protocol, H: Handler<P>> Bound<H> for BoundTo<P> {
    fn ours(&self) -> &[u8] {
        &self.ours
    }

    fn frames(&mut self) -> &mut FrameReader {
        &mut self.frames
    }

    fn filled(&mut self, read: usize) -> Result<(), Error> {
        self.frames.filled(read);
        if !self.greeted
            && let Some(payload) = self.frames.next_frame()?
        {
            self.hello.check(payload)?;
            self.greeted = true;
        }
        self.frames.next_len().map(drop)
    }

    fn closed(&mut self) -> Result<(), Error> {
        if self.greeted {
            self.frames.end()
        } else {
            Err(Error::Closed)
        }
    }

    fn waiting(&self) -> bool {
        self.greeted && !self.frames.is_empty()
    }

    fn holds_request(&self) -> bool {
        self.greeted && self.frames.holds_frame()
    }

    fn secret(&self) -> bool {
        P::SECRET_RESPONSES
    }

    fn run(&mut self, handler: &mut H, out: &mut Vec<u8>, clock: &dyn Clock) -> Result<(), Error> {
        let payload = self
            .frames
            .next_frame()?
            .expect("a request runs once its frame is whole");
        let request: Call<P::Request> = read_message(payload)?;
        let _span = debug_span!("request", protocol = P::NAME, id = request.id).entered();
        let stop = Stop::new(request.id, request.deadline, self.cancels.clone());
        if let Some(reason) = stop.reason(clock.now()) {
            debug!(%reason, "request not run");
            return unanswered(out, self.max_frame, request.id, reason);
        }
        let reply = Reply {
            id: request.id,
            out,
            max_frame: self.max_frame,
            stop: &stop,
            protocol: PhantomData,
            brand: PhantomData,
        };
        handler.handle(request.body, reply)?;
        if let Some(reason) = stop.reason(clock.now()) {
            debug!(%reason, "request stopped");
            out.clear();
            unanswered(out, self.max_frame, request.id, reason)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::serve::testing::{
        Echo, INCARNATION, MAX, ManualClock, Put, Recorder, Say, Secret, Seen, Store, answers,
        call, hello, put, say,
    };
    use crate::{CANCEL_SLOTS, Unanswered};

    const A: ChannelId = ChannelId(0);
    const B: ChannelId = ChannelId(1);

    fn feed<H>(channels: &mut Channels<H>, channel: ChannelId, bytes: &[u8]) -> Result<(), Error> {
        channels.spare(channel, bytes.len())[..bytes.len()].copy_from_slice(bytes);
        channels.filled(channel, bytes.len())
    }

    /// Channels bound to `Echo` then `Store` at equal shares, both greeted.
    fn echo_and_store<'c>() -> Channels<Recorder<'c>> {
        let (rest, part) = Share::split(0.5).unwrap();
        let mut channels = Channels::new();
        assert_eq!(
            channels.bind::<Echo>(INCARNATION, rest, None, MAX).unwrap(),
            A
        );
        assert_eq!(
            channels
                .bind::<Store>(INCARNATION, part, None, MAX)
                .unwrap(),
            B
        );
        feed(&mut channels, A, &hello("echo")).unwrap();
        feed(&mut channels, B, &hello("store")).unwrap();
        channels
    }

    /// Runs every request that can run, returning each one's channel and
    /// answer.
    fn run_all<'c>(
        channels: &mut Channels<Recorder<'c>>,
        recorder: &mut Recorder<'c>,
        clock: &ManualClock,
    ) -> Vec<(ChannelId, Vec<u8>)> {
        let mut ran = Vec::new();
        while let Some(answer) = channels.run(recorder, clock).unwrap() {
            ran.push((answer.channel(), answer.answer().to_vec()));
        }
        ran
    }

    fn order(ran: &[(ChannelId, Vec<u8>)]) -> Vec<ChannelId> {
        ran.iter().map(|(channel, _)| *channel).collect()
    }

    #[test]
    fn our_hello_names_each_channels_protocol() {
        let channels = echo_and_store();
        assert_eq!(channels.hello(A), hello("echo"));
        assert_eq!(channels.hello(B), hello("store"));
    }

    #[test]
    fn each_channel_answers_in_its_own_order() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = echo_and_store();
        for id in 0..3 {
            feed(
                &mut channels,
                A,
                &say(id, 10 + usize::try_from(id).unwrap()),
            )
            .unwrap();
            feed(&mut channels, B, &put(id, 10 + id)).unwrap();
        }
        let ran = run_all(&mut channels, &mut recorder, &clock);
        assert_eq!(order(&ran), [A, B, A, B, A, B]);
        let on = |channel| -> Vec<u8> {
            ran.iter()
                .filter(|(on, _)| *on == channel)
                .flat_map(|(_, answer)| answer.clone())
                .collect()
        };
        let said: Vec<_> = answers::<Vec<u8>>(&on(A), false)
            .into_iter()
            .map(|(id, said)| (id, said.unwrap().len()))
            .collect();
        assert_eq!(said, [(0, 10), (1, 11), (2, 12)]);
        let put: Vec<_> = answers::<u64>(&on(B), false)
            .into_iter()
            .map(|(id, put)| (id, put.unwrap()))
            .collect();
        assert_eq!(put, [(0, 10), (1, 11), (2, 12)]);
    }

    #[test]
    fn the_channel_with_the_lowest_measured_charge_runs() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = echo_and_store();
        feed(&mut channels, A, &say(0, 30)).unwrap();
        feed(&mut channels, A, &say(1, 30)).unwrap();
        for id in 0..4 {
            feed(&mut channels, B, &put(id, 10)).unwrap();
        }
        let ran = run_all(&mut channels, &mut recorder, &clock);
        assert_eq!(order(&ran), [A, B, B, B, A, B]);
    }

    #[test]
    fn time_between_runs_is_charged_to_no_channel() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = echo_and_store();
        feed(&mut channels, A, &say(0, 10)).unwrap();
        feed(&mut channels, B, &put(0, 10)).unwrap();
        assert_eq!(
            channels
                .run(&mut recorder, &clock)
                .unwrap()
                .unwrap()
                .channel(),
            A
        );
        clock.advance(Duration::from_secs(3600));
        assert_eq!(
            channels
                .run(&mut recorder, &clock)
                .unwrap()
                .unwrap()
                .channel(),
            B
        );
        let charges = channels.shares().charges();
        assert_eq!(charges[0], charges[1]);
        clock.advance(Duration::from_secs(3600));
        feed(&mut channels, A, &say(1, 10)).unwrap();
        feed(&mut channels, B, &put(1, 10)).unwrap();
        assert_eq!(
            channels
                .run(&mut recorder, &clock)
                .unwrap()
                .unwrap()
                .channel(),
            A
        );
    }

    #[test]
    fn a_frame_or_hello_of_protocol_b_on_an_a_channel_fails_it_unseen_by_b() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = echo_and_store();
        feed(&mut channels, A, &put(0, 5)).unwrap();
        feed(&mut channels, B, &put(0, 5)).unwrap();
        let failed = channels.run(&mut recorder, &clock).err().unwrap();
        assert!(matches!(failed, (A, Error::Decode(_))), "{failed:?}");
        assert_eq!(recorder.requests(), []);

        let mut channels = Channels::<Recorder<'_>>::new();
        channels
            .bind::<Echo>(INCARNATION, Share::WHOLE, None, MAX)
            .unwrap();
        let refused = feed(&mut channels, A, &hello("store"));
        assert!(
            matches!(&refused, Err(Error::Mismatch { received: Some(received), .. })
                if received.protocol == "store"),
            "{refused:?}"
        );

        let mut channels = Channels::<Recorder<'_>>::new();
        channels
            .bind::<Echo>(INCARNATION, Share::WHOLE, None, MAX)
            .unwrap();
        let mut short = Vec::new();
        crate::frame::write_frame(&mut short, MAX, |out| {
            out.extend_from_slice(&[3; 8]);
            Ok(())
        })
        .unwrap();
        let refused = feed(&mut channels, A, &short);
        assert!(
            matches!(&refused, Err(Error::Mismatch { received: None, .. })),
            "{refused:?}"
        );
    }

    #[test]
    fn a_frame_of_another_protocol_that_decodes_is_that_protocols_request() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = echo_and_store();
        feed(&mut channels, B, &call(0, None, Say::Say(Vec::new()))).unwrap();
        let ran = run_all(&mut channels, &mut recorder, &clock);
        assert_eq!(order(&ran), [B]);
        assert_eq!(recorder.requests(), [Seen::Put(0)]);
    }

    #[test]
    fn a_partial_frame_of_the_lowest_channel_holds_back_the_others_whole_one() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = echo_and_store();
        let frame = say(0, 20);
        let (first, rest) = frame.split_at(6);
        feed(&mut channels, A, first).unwrap();
        feed(&mut channels, B, &put(0, 5)).unwrap();
        let waiting_for_a = Interest {
            read: vec![A],
            runnable: false,
        };
        assert_eq!(channels.interest(), waiting_for_a);
        assert!(channels.run(&mut recorder, &clock).unwrap().is_none());
        assert_eq!(channels.interest(), waiting_for_a);
        assert!(channels.run(&mut recorder, &clock).unwrap().is_none());
        assert_eq!(recorder.requests(), []);

        feed(&mut channels, A, rest).unwrap();
        assert_eq!(
            channels.interest(),
            Interest {
                read: vec![],
                runnable: true
            }
        );
        let ran = run_all(&mut channels, &mut recorder, &clock);
        assert_eq!(order(&ran), [A, B]);
        assert_eq!(
            channels.interest(),
            Interest {
                read: vec![A, B],
                runnable: false
            }
        );
    }

    #[test]
    fn a_commitment_holds_against_a_channel_bound_earlier() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let (rest, part) = Share::split(0.5).unwrap();
        let mut channels = Channels::new();
        channels
            .bind::<Store>(INCARNATION, rest, None, MAX)
            .unwrap();
        channels.bind::<Echo>(INCARNATION, part, None, MAX).unwrap();
        feed(&mut channels, A, &hello("store")).unwrap();
        feed(&mut channels, B, &hello("echo")).unwrap();
        let frame = say(0, 20);
        feed(&mut channels, B, &frame[..6]).unwrap();
        assert!(channels.run(&mut recorder, &clock).unwrap().is_none());
        assert_eq!(
            channels.interest(),
            Interest {
                read: vec![B],
                runnable: false
            }
        );
        feed(&mut channels, A, &put(0, 5)).unwrap();
        assert!(channels.run(&mut recorder, &clock).unwrap().is_none());
        feed(&mut channels, B, &frame[6..]).unwrap();
        let ran = run_all(&mut channels, &mut recorder, &clock);
        assert_eq!(order(&ran), [B, A]);
    }

    #[test]
    fn a_partial_frame_of_a_channel_not_lowest_waits_its_turn() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = echo_and_store();
        feed(&mut channels, A, &say(0, 20)).unwrap();
        let frame = put(0, 5);
        feed(&mut channels, B, &frame[..1]).unwrap();
        feed(&mut channels, A, &say(1, 20)).unwrap();
        assert_eq!(
            channels.interest(),
            Interest {
                read: vec![B],
                runnable: true
            }
        );
        assert_eq!(
            channels
                .run(&mut recorder, &clock)
                .unwrap()
                .unwrap()
                .channel(),
            A
        );
        assert_eq!(
            channels.interest(),
            Interest {
                read: vec![B],
                runnable: false
            }
        );
        assert!(channels.run(&mut recorder, &clock).unwrap().is_none());
        feed(&mut channels, B, &frame[1..]).unwrap();
        let ran = run_all(&mut channels, &mut recorder, &clock);
        assert_eq!(order(&ran), [B, A]);
    }

    #[test]
    fn a_channel_not_greeted_is_read_and_never_waiting() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = Channels::new();
        channels
            .bind::<Echo>(INCARNATION, Share::WHOLE, None, MAX)
            .unwrap();
        let greeting = hello("echo");
        feed(&mut channels, A, &greeting[..5]).unwrap();
        assert_eq!(
            channels.interest(),
            Interest {
                read: vec![A],
                runnable: false
            }
        );
        assert!(channels.run(&mut recorder, &clock).unwrap().is_none());
        assert!(matches!(channels.closed(A), Err(Error::Closed)));
        feed(&mut channels, A, &greeting[5..]).unwrap();
        channels.closed(A).unwrap();
    }

    #[test]
    fn an_end_or_failure_ends_serving_naming_its_channel() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = echo_and_store();
        channels.closed(A).unwrap();
        feed(&mut channels, B, &put(0, 5)[..3]).unwrap();
        assert!(matches!(channels.closed(B), Err(Error::Truncated)));

        let mut frames = say(0, 10);
        frames.extend_from_slice(&[0xff, 0xff, 0xff, 0x7f]);
        let mut channels = echo_and_store();
        feed(&mut channels, A, &frames).unwrap();
        assert_eq!(
            channels
                .run(&mut recorder, &clock)
                .unwrap()
                .unwrap()
                .channel(),
            A
        );
        let failed = channels.run(&mut recorder, &clock).err().unwrap();
        assert!(
            matches!(
                failed,
                (
                    A,
                    Error::TooLarge {
                        len: 0x7fff_ffff,
                        max: MAX
                    }
                )
            ),
            "{failed:?}"
        );
    }

    #[test]
    fn a_channel_not_greeted_is_never_waiting_beside_one_with_a_request() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = Channels::new();
        let (rest, part) = Share::split(0.5).unwrap();
        channels.bind::<Echo>(INCARNATION, rest, None, MAX).unwrap();
        channels
            .bind::<Store>(INCARNATION, part, None, MAX)
            .unwrap();
        feed(&mut channels, A, &hello("echo")[..5]).unwrap();
        feed(&mut channels, B, &hello("store")).unwrap();
        feed(&mut channels, B, &put(0, 5)).unwrap();
        assert_eq!(
            channels.interest(),
            Interest {
                read: vec![A],
                runnable: true
            }
        );
        let ran = run_all(&mut channels, &mut recorder, &clock);
        assert_eq!(order(&ran), [B]);
    }

    #[test]
    fn a_hello_over_the_limit_is_refused_by_either_end() {
        let mut channels = Channels::<Recorder<'_>>::new();
        let refused = channels.bind::<Echo>(INCARNATION, Share::WHOLE, None, 10);
        assert!(
            matches!(refused, Err(Error::TooLarge { len: 36, max: 10 })),
            "{refused:?}"
        );

        channels
            .bind::<Echo>(INCARNATION, Share::WHOLE, None, MAX)
            .unwrap();
        let refused = feed(&mut channels, A, &[0xff, 0xff, 0, 0]);
        assert!(
            matches!(
                refused,
                Err(Error::TooLarge {
                    len: 0xffff,
                    max: MAX
                })
            ),
            "{refused:?}"
        );
    }

    #[test]
    fn a_header_over_the_limit_behind_a_run_frame_fails_its_channel_at_its_turn() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = echo_and_store();
        let mut frames = say(0, 30);
        frames.extend_from_slice(&[0xff, 0xff, 0xff, 0x7f]);
        feed(&mut channels, A, &frames).unwrap();
        for id in 0..4 {
            feed(&mut channels, B, &put(id, 10)).unwrap();
        }
        let mut order = Vec::new();
        for _ in 0..4 {
            order.push(
                channels
                    .run(&mut recorder, &clock)
                    .unwrap()
                    .unwrap()
                    .channel(),
            );
        }
        assert_eq!(order, [A, B, B, B]);
        let charged = channels.shares().charges();
        let failed = channels.run(&mut recorder, &clock).err().unwrap();
        assert!(
            matches!(
                failed,
                (
                    A,
                    Error::TooLarge {
                        len: 0x7fff_ffff,
                        max: MAX
                    }
                )
            ),
            "{failed:?}"
        );
        assert_eq!(channels.shares().charges(), charged);
    }

    #[test]
    fn a_frame_over_the_limit_is_refused_as_its_header_arrives() {
        let mut channels = echo_and_store();
        let refused = feed(&mut channels, B, &[0xff, 0xff, 0, 0]);
        assert!(
            matches!(
                refused,
                Err(Error::TooLarge {
                    len: 0xffff,
                    max: MAX
                })
            ),
            "{refused:?}"
        );
    }

    #[test]
    fn a_secret_answer_is_wiped_once_written() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let mut channels = Channels::new();
        channels
            .bind::<Secret>(INCARNATION, Share::WHOLE, None, MAX)
            .unwrap();
        feed(&mut channels, A, &hello("secret")).unwrap();
        feed(&mut channels, A, &call(0, None, Say::Say(vec![9; 16]))).unwrap();
        let ran = channels.run(&mut recorder, &clock).unwrap().unwrap();
        assert!(ran.answer().ends_with(&[9; 16]));
        drop(ran);
        assert_eq!(channels.out, [0_u8; 0]);

        let mut channels = echo_and_store();
        feed(&mut channels, A, &say(0, 16)).unwrap();
        drop(channels.run(&mut recorder, &clock).unwrap().unwrap());
        assert!(channels.out.ends_with(&[7; 16]));
    }

    #[test]
    fn an_expired_or_cancelled_request_is_answered_unanswered_unrun() {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        let cancels = Cancels::local();
        let mut channels = Channels::new();
        channels
            .bind::<Store>(INCARNATION, Share::WHOLE, Some(cancels.clone()), MAX)
            .unwrap();
        feed(&mut channels, A, &hello("store")).unwrap();
        feed(&mut channels, A, &call(0, Some(clock.now()), Put::Put(1))).unwrap();
        clock.advance(Duration::from_millis(1));
        cancels.cancel(1);
        feed(&mut channels, A, &put(1, 2)).unwrap();
        let later = 1 + CANCEL_SLOTS as u64;
        feed(&mut channels, A, &put(later, 3)).unwrap();
        let answered: Vec<u8> = run_all(&mut channels, &mut recorder, &clock)
            .into_iter()
            .flat_map(|(_, answer)| answer)
            .collect();
        assert_eq!(
            answers::<u64>(&answered, false),
            [
                (0, Err(Unanswered::Expired)),
                (1, Err(Unanswered::Cancelled)),
                (later, Ok(3)),
            ]
        );
        assert_eq!(recorder.requests(), [Seen::Put(3)]);
    }
}
