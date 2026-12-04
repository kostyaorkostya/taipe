use std::cell::Cell;
use std::collections::VecDeque;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use taipe_core::clock::Instant;

use futures_channel::oneshot;

use crate::frame::{FrameReader, read_message, read_prefix, write_message};
use crate::{Answer, Call, Cancels, Error, Hello, IncarnationId, Method, Protocol, Unanswered};

/// One channel's calling end without its I/O: the calls in flight, the bytes
/// to send and the bytes received.
pub(crate) struct Calls<P: Protocol> {
    hello: Hello,
    greeted: bool,
    frames: FrameReader,
    out: Vec<u8>,
    max_frame: usize,
    next_id: u64,
    pending: VecDeque<(u64, Decode)>,
    marks: Option<Rc<Marks>>,
    hung_up: bool,
    closed: bool,
    protocol: PhantomData<P>,
}

/// Decodes the body of the response to one pending request and hands it to
/// its caller.
type Decode = Box<dyn FnOnce(&[u8]) -> Result<(), Error>>;

/// The cancels table, and whether its channel closed, after which a cancel
/// would mark the slot of a call no server reads.
struct Marks {
    cancels: Cancels,
    closed: Cell<bool>,
}

impl<P: Protocol> Calls<P> {
    pub(crate) fn new(
        incarnation: IncarnationId,
        max_frame: usize,
        cancels: Option<Cancels>,
    ) -> Result<Self, Error> {
        let hello = Hello {
            incarnation,
            protocol: P::NAME.to_owned(),
        };
        let mut out = Vec::new();
        hello.write(&mut out, max_frame)?;
        let frames = if P::SECRET_RESPONSES {
            FrameReader::wiping(max_frame)
        } else {
            FrameReader::new(max_frame)
        };
        Ok(Self {
            hello,
            greeted: false,
            frames,
            out,
            max_frame,
            next_id: 0,
            pending: VecDeque::new(),
            marks: cancels.map(|cancels| {
                Rc::new(Marks {
                    cancels,
                    closed: Cell::new(false),
                })
            }),
            hung_up: false,
            closed: false,
            protocol: PhantomData,
        })
    }

    /// Queues `request`; with `expires`, the call fails once `deadline`
    /// passes, rather than only telling the server.
    pub(crate) fn call<M: Method<P>>(
        &mut self,
        request: M,
        deadline: Option<Instant>,
        expires: bool,
    ) -> Result<Pending<M::Response>, Error> {
        if self.closed || self.hung_up {
            return Err(Error::Closed);
        }
        let id = self.next_id;
        let before = self.out.len();
        write_message(
            &mut self.out,
            self.max_frame,
            &Call {
                id,
                deadline,
                body: request.into(),
            },
        )?;
        self.next_id = id.wrapping_add(1);
        let (sender, receiver) = oneshot::channel();
        let decode: Decode = Box::new(move |body| {
            let answer = match read_message::<Answer<M::Response>>(body)? {
                Answer::Answered(response) => Ok(response),
                Answer::Unanswered(reason) => Err(reason),
            };
            let _ = sender.send(answer);
            Ok(())
        });
        self.pending.push_back((id, decode));
        Ok(Pending {
            receiver,
            cancel: CancelOnDrop {
                marks: self.marks.clone(),
                id,
            },
            expires: deadline.filter(|_| expires),
            frame_len: self.out.len() - before,
        })
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) {
        self.frames.push(bytes);
    }

    /// Takes the server's channel hello alone, leaving any frame after it
    /// buffered, and returns whether it has arrived.
    pub(crate) fn greet(&mut self) -> Result<bool, Error> {
        let greeted = self.take_hello();
        self.closing(greeted)
    }

    /// Takes the server's channel hello and every whole answer received.
    pub(crate) fn receive(&mut self) -> Result<(), Error> {
        let received = self.take_answers();
        self.closing(received)
    }

    /// Ends the channel on the end of its stream: `Ok` once the server's
    /// channel hello arrived, no frame is cut short, the client hung up and
    /// nothing is pending.
    pub(crate) fn end_of_stream(&mut self) -> Result<(), Error> {
        let ended = if !self.greeted {
            Err(Error::Closed)
        } else if let Err(error) = self.frames.end() {
            Err(error)
        } else if self.hung_up && self.pending.is_empty() {
            Ok(())
        } else {
            Err(Error::Closed)
        };
        self.close();
        ended
    }

    /// Ends the channel on a read that failed because the server's end is
    /// gone.
    pub(crate) fn went_away(&mut self) -> Error {
        self.close();
        Error::Closed
    }

    /// Moves the bytes to send to the end of `into`.
    pub(crate) fn take_output(&mut self, into: &mut Vec<u8>) {
        if into.is_empty() {
            std::mem::swap(into, &mut self.out);
        } else {
            into.append(&mut self.out);
        }
    }

    pub(crate) fn has_output(&self) -> bool {
        !self.out.is_empty()
    }

    pub(crate) fn hang_up(&mut self) {
        self.hung_up = true;
    }

    pub(crate) fn is_hung_up(&self) -> bool {
        self.hung_up
    }

    pub(crate) fn is_greeted(&self) -> bool {
        self.greeted
    }

    pub(crate) fn in_flight(&self) -> usize {
        self.pending.len()
    }

    /// Fails every pending and later call with [`Error::Closed`], and stops
    /// cancels from marking the table.
    pub(crate) fn close(&mut self) {
        self.closed = true;
        if let Some(marks) = &self.marks {
            marks.closed.set(true);
        }
        self.pending.clear();
        self.out.clear();
    }

    fn take_hello(&mut self) -> Result<bool, Error> {
        if !self.greeted {
            let Some(payload) = self.frames.next_frame()? else {
                return Ok(false);
            };
            self.hello.check(payload)?;
            self.greeted = true;
        }
        Ok(true)
    }

    fn take_answers(&mut self) -> Result<(), Error> {
        if !self.take_hello()? {
            return Ok(());
        }
        while let Some(payload) = self.frames.next_frame()? {
            let (received, body) = read_prefix::<u64>(payload)?;
            match self.pending.pop_front() {
                Some((id, decode)) if id == received => decode(body)?,
                oldest => {
                    return Err(Error::UnexpectedResponse {
                        expected: oldest.map(|(id, _)| id),
                        received,
                    });
                }
            }
        }
        Ok(())
    }

    fn closing<T>(&mut self, result: Result<T, Error>) -> Result<T, Error> {
        if result.is_err() {
            self.close();
        }
        result
    }
}

impl<P: Protocol> Drop for Calls<P> {
    fn drop(&mut self) {
        self.close();
    }
}

/// A call in flight on a [`PollClient`](crate::PollClient), until it gives
/// its answer. Dropping it cancels the call, if the client has a cancels
/// table.
#[must_use = "dropping the call cancels it"]
pub struct Pending<R> {
    receiver: oneshot::Receiver<Result<R, Unanswered>>,
    cancel: CancelOnDrop,
    expires: Option<Instant>,
    frame_len: usize,
}

impl<R> Pending<R> {
    /// Returns the call's outcome if it has one at `now`, and the call back
    /// if not.
    ///
    /// The outcome is the method's response; [`Error::Unanswered`] with the
    /// server's reason, or with [`Unanswered::Expired`] once the deadline of
    /// a [`call_by`](crate::PollClient::call_by) has passed at `now`; or
    /// [`Error::Closed`] if the channel failed or ended first. An answer
    /// that has arrived wins over a deadline that passed.
    pub fn answer(mut self, now: Instant) -> Result<Result<R, Error>, Self> {
        match self.receiver.try_recv() {
            Ok(Some(answer)) => Ok(self.settle(Ok(answer))),
            Err(closed) => Ok(self.settle(Err(closed))),
            Ok(None) if self.expires.is_some_and(|expires| now >= expires) => {
                Ok(Err(self.expire()))
            }
            Ok(None) => Err(self),
        }
    }

    /// Returns when the call fails unanswered unless its answer comes first,
    /// which bounds how long its caller may wait for the channel; `None` for
    /// a call that does not expire.
    pub fn expires_at(&self) -> Option<Instant> {
        self.expires
    }

    /// Marks the call in the cancels table, if the client has one, so that
    /// the server skips or stops it; it still gives the server's answer.
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    /// Returns the bytes the call takes on the channel.
    pub fn frame_len(&self) -> usize {
        self.frame_len
    }

    pub(crate) fn poll_answer(&mut self, cx: &mut Context<'_>) -> Poll<Result<R, Error>> {
        let received = std::task::ready!(Pin::new(&mut self.receiver).poll(cx));
        Poll::Ready(self.settle(received))
    }

    pub(crate) fn expire(mut self) -> Error {
        self.cancel.disarm();
        Error::Unanswered(Unanswered::Expired)
    }

    fn settle(
        &mut self,
        received: Result<Result<R, Unanswered>, oneshot::Canceled>,
    ) -> Result<R, Error> {
        self.cancel.disarm();
        received
            .map_err(|_| Error::Closed)?
            .map_err(Error::Unanswered)
    }
}

/// Cancels its call if dropped while armed, as it is until the call
/// resolves.
struct CancelOnDrop {
    marks: Option<Rc<Marks>>,
    id: u64,
}

impl CancelOnDrop {
    fn disarm(&mut self) {
        self.marks = None;
    }

    fn cancel(&self) {
        if let Some(marks) = &self.marks
            && !marks.closed.get()
        {
            marks.cancels.cancel(self.id);
        }
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde::{Deserialize, Serialize};

    use super::*;

    use crate::Envelope;
    use crate::frame::write_frame;
    use crate::stop::Stop;
    use taipe_core::clock::{Clock as _, SystemClock};

    const MAX: usize = 4096;
    const INCARNATION: IncarnationId = IncarnationId([7; 32]);

    struct Echo;

    impl Protocol for Echo {
        const NAME: &'static str = "echo";
        type Request = Say;
    }

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Say(Vec<u8>);

    impl Method<Echo> for Say {
        type Response = Vec<u8>;
    }

    fn calls(cancels: Option<Cancels>) -> Calls<Echo> {
        Calls::new(INCARNATION, MAX, cancels).unwrap()
    }

    fn hello(protocol: &str) -> Vec<u8> {
        let mut out = Vec::new();
        Hello {
            incarnation: INCARNATION,
            protocol: protocol.to_owned(),
        }
        .write(&mut out, MAX)
        .unwrap();
        out
    }

    fn answered(id: u64, bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let body = Answer::Answered(bytes.to_vec());
        write_message(&mut out, MAX, &Envelope { id, body }).unwrap();
        out
    }

    fn say(calls: &mut Calls<Echo>, bytes: &[u8]) -> Pending<Vec<u8>> {
        calls.call(Say(bytes.to_vec()), None, false).unwrap()
    }

    fn outcome<R>(pending: Pending<R>) -> Result<R, Error> {
        pending
            .answer(SystemClock.now())
            .unwrap_or_else(|_| panic!("no outcome"))
    }

    fn cancelled(cancels: &Cancels, id: u64) -> bool {
        Stop::new(id, None, Some(cancels.clone())).cancelled()
    }

    #[test]
    fn answers_split_anywhere_reach_their_calls_in_order() {
        let mut calls = calls(None);
        let pendings: Vec<_> = (0..3_u8).map(|n| say(&mut calls, &[n; 3])).collect();
        let mut bytes = hello(Echo::NAME);
        for n in 0..3_u8 {
            bytes.extend(answered(n.into(), &[n * 10; 2]));
        }
        for byte in &bytes {
            calls.push(&[*byte]);
            calls.receive().unwrap();
        }
        assert_eq!(calls.in_flight(), 0);
        for (n, pending) in (0..3_u8).zip(pendings) {
            assert_eq!(outcome(pending).unwrap(), [n * 10; 2]);
        }
    }

    #[test]
    fn an_answer_to_no_pending_call_fails_the_channel() {
        let mut calls = calls(None);
        let first = say(&mut calls, &[1]);
        let mut bytes = hello(Echo::NAME);
        bytes.extend(answered(0, &[1]));
        bytes.extend(answered(1, &[2]));
        calls.push(&bytes);
        assert!(matches!(
            calls.receive(),
            Err(Error::UnexpectedResponse {
                expected: None,
                received: 1
            })
        ));
        assert_eq!(outcome(first).unwrap(), [1]);
        assert!(matches!(
            calls.call(Say(vec![3]), None, false),
            Err(Error::Closed)
        ));
    }

    #[test]
    fn an_answer_out_of_order_fails_every_pending_call() {
        let mut calls = calls(None);
        let first = say(&mut calls, &[1]);
        let second = say(&mut calls, &[2]);
        let mut bytes = hello(Echo::NAME);
        bytes.extend(answered(1, &[2]));
        calls.push(&bytes);
        assert!(matches!(
            calls.receive(),
            Err(Error::UnexpectedResponse {
                expected: Some(0),
                received: 1
            })
        ));
        assert!(matches!(outcome(first), Err(Error::Closed)));
        assert!(matches!(outcome(second), Err(Error::Closed)));
    }

    #[test]
    fn a_malformed_answer_fails_the_channel_though_its_caller_is_gone() {
        let mut calls = calls(None);
        drop(say(&mut calls, &[1]));
        let next = say(&mut calls, &[2]);
        let mut bytes = hello(Echo::NAME);
        write_frame(&mut bytes, MAX, |out| {
            out.extend_from_slice(&[0, 9]);
            Ok(())
        })
        .unwrap();
        calls.push(&bytes);
        assert!(matches!(calls.receive(), Err(Error::Decode(_))));
        assert!(matches!(outcome(next), Err(Error::Closed)));
    }

    #[test]
    fn a_call_by_expires_at_its_deadline_unmarked_and_the_next_is_answered() {
        let cancels = Cancels::local();
        let mut calls = calls(Some(cancels.clone()));
        let deadline = SystemClock.now() + Duration::from_secs(60);
        let late = calls.call(Say(vec![1]), Some(deadline), true).unwrap();
        let next = say(&mut calls, &[2]);
        assert_eq!(late.expires_at(), Some(deadline));
        let before = deadline.checked_sub(Duration::from_nanos(1)).unwrap();
        let Err(late) = late.answer(before) else {
            panic!("expired before its deadline");
        };
        assert!(matches!(
            late.answer(deadline),
            Ok(Err(Error::Unanswered(Unanswered::Expired)))
        ));
        assert!(!cancelled(&cancels, 0));

        let mut bytes = hello(Echo::NAME);
        bytes.extend(answered(0, &[1]));
        bytes.extend(answered(1, &[2]));
        calls.push(&bytes);
        calls.receive().unwrap();
        assert_eq!(outcome(next).unwrap(), [2]);
    }

    #[test]
    fn an_answer_wins_over_a_deadline_that_passed_with_it() {
        let mut calls = calls(None);
        let deadline = SystemClock.now();
        let pending = calls.call(Say(vec![1]), Some(deadline), true).unwrap();
        let mut bytes = hello(Echo::NAME);
        bytes.extend(answered(0, &[9]));
        calls.push(&bytes);
        calls.receive().unwrap();
        let answer = pending.answer(deadline + Duration::from_secs(1));
        assert_eq!(answer.ok().unwrap().unwrap(), [9]);
    }

    #[test]
    fn a_call_or_a_submitted_call_never_expires_by_itself() {
        let mut calls = calls(None);
        let deadline = SystemClock.now();
        let submitted = calls.call(Say(vec![1]), Some(deadline), false).unwrap();
        let called = say(&mut calls, &[2]);
        let later = deadline + Duration::from_secs(3600);
        assert_eq!(submitted.expires_at(), None);
        assert_eq!(called.expires_at(), None);
        assert!(submitted.answer(later).is_err());
        assert!(called.answer(later).is_err());
    }

    #[test]
    fn a_cancel_or_a_drop_marks_the_call_until_the_channel_closes() {
        let cancels = Cancels::local();
        let mut calls = calls(Some(cancels.clone()));
        let cancelled_call = say(&mut calls, &[0]);
        let dropped = say(&mut calls, &[1]);
        let answered_call = say(&mut calls, &[2]);
        let after_close = say(&mut calls, &[3]);
        cancelled_call.cancel();
        drop(dropped);
        let mut bytes = hello(Echo::NAME);
        for n in 0..3_u8 {
            bytes.extend(answered(n.into(), &[n]));
        }
        calls.push(&bytes);
        calls.receive().unwrap();
        assert_eq!(outcome(answered_call).unwrap(), [2]);
        calls.close();
        after_close.cancel();
        drop(after_close);
        assert!(cancelled(&cancels, 0));
        assert!(cancelled(&cancels, 1));
        assert!(!cancelled(&cancels, 2));
        assert!(!cancelled(&cancels, 3));
        drop(cancelled_call);
    }

    #[test]
    fn a_call_resolved_is_not_marked_when_dropped() {
        let cancels = Cancels::local();
        let mut calls = calls(Some(cancels.clone()));
        let pending = say(&mut calls, &[0]);
        let mut bytes = hello(Echo::NAME);
        bytes.extend(answered(0, &[0]));
        calls.push(&bytes);
        calls.receive().unwrap();
        outcome(pending).unwrap();
        assert!(!cancelled(&cancels, 0));
    }

    #[test]
    fn without_a_table_a_cancel_leaves_the_call_in_flight() {
        let mut calls = calls(None);
        let pending = say(&mut calls, &[0]);
        pending.cancel();
        drop(pending);
        assert_eq!(calls.in_flight(), 1);
        let mut bytes = hello(Echo::NAME);
        bytes.extend(answered(0, &[0]));
        calls.push(&bytes);
        calls.receive().unwrap();
        assert_eq!(calls.in_flight(), 0);
    }

    #[test]
    fn a_hello_of_another_protocol_fails_the_calls_queued_before_it() {
        let mut calls = calls(None);
        let queued = say(&mut calls, &[1]);
        calls.push(&hello("other"));
        assert!(matches!(
            calls.receive(),
            Err(Error::Mismatch {
                received: Some(_),
                ..
            })
        ));
        assert!(matches!(outcome(queued), Err(Error::Closed)));
    }

    #[test]
    fn a_malformed_hello_is_a_mismatch() {
        let mut calls = calls(None);
        let queued = say(&mut calls, &[1]);
        let mut bytes = Vec::new();
        write_frame(&mut bytes, MAX, |out| {
            out.extend_from_slice(Echo::NAME.as_bytes());
            Ok(())
        })
        .unwrap();
        calls.push(&bytes);
        assert!(matches!(
            calls.greet(),
            Err(Error::Mismatch { received: None, .. })
        ));
        assert!(matches!(outcome(queued), Err(Error::Closed)));
    }

    #[test]
    fn a_stream_that_ends_with_calls_pending_closes_them() {
        let mut calls = calls(None);
        let pending = say(&mut calls, &[1]);
        calls.hang_up();
        calls.push(&hello(Echo::NAME));
        calls.receive().unwrap();
        assert!(matches!(calls.end_of_stream(), Err(Error::Closed)));
        assert!(matches!(outcome(pending), Err(Error::Closed)));
    }

    #[test]
    fn a_stream_that_ends_inside_a_frame_is_truncated() {
        let mut calls = calls(None);
        let pending = say(&mut calls, &[1]);
        let mut bytes = hello(Echo::NAME);
        let answer = answered(0, &[1]);
        bytes.extend(&answer[..answer.len() - 1]);
        calls.push(&bytes);
        calls.receive().unwrap();
        assert!(matches!(calls.end_of_stream(), Err(Error::Truncated)));
        assert!(matches!(outcome(pending), Err(Error::Closed)));
    }

    #[test]
    fn a_stream_that_ends_before_the_hello_is_closed() {
        let mut calls = calls(None);
        calls.hang_up();
        calls.push(&hello(Echo::NAME)[..5]);
        assert!(!calls.greet().unwrap());
        assert!(matches!(calls.end_of_stream(), Err(Error::Closed)));
    }

    #[test]
    fn a_stream_that_ends_after_a_hang_up_with_nothing_pending_is_ok() {
        let mut calls = calls(None);
        let pending = say(&mut calls, &[1]);
        calls.hang_up();
        assert!(matches!(
            calls.call(Say(vec![2]), None, false),
            Err(Error::Closed)
        ));
        let mut bytes = hello(Echo::NAME);
        bytes.extend(answered(0, &[1]));
        calls.push(&bytes);
        calls.receive().unwrap();
        calls.end_of_stream().unwrap();
        assert_eq!(outcome(pending).unwrap(), [1]);
    }

    #[test]
    fn dropping_the_core_closes_every_call_and_stops_marking() {
        let cancels = Cancels::local();
        let mut calls = calls(Some(cancels.clone()));
        let pending = say(&mut calls, &[1]);
        drop(calls);
        pending.cancel();
        assert!(!cancelled(&cancels, 0));
        assert!(matches!(outcome(pending), Err(Error::Closed)));
    }

    #[test]
    fn a_frame_over_the_limit_before_the_hello_is_too_large() {
        let mut calls = calls(None);
        let pending = say(&mut calls, &[1]);
        calls.push(&[0xff; 4]);
        assert!(matches!(calls.greet(), Err(Error::TooLarge { .. })));
        assert!(matches!(outcome(pending), Err(Error::Closed)));
    }

    #[test]
    fn an_answer_shorter_than_its_id_is_malformed() {
        let mut calls = calls(None);
        let pending = say(&mut calls, &[1]);
        let mut bytes = hello(Echo::NAME);
        write_frame(&mut bytes, MAX, |out| {
            out.push(0xff);
            Ok(())
        })
        .unwrap();
        calls.push(&bytes);
        assert!(matches!(calls.receive(), Err(Error::Decode(_))));
        assert!(matches!(outcome(pending), Err(Error::Closed)));
    }

    #[test]
    fn a_read_that_went_away_closes_every_call() {
        let mut calls = calls(None);
        let pending = say(&mut calls, &[1]);
        assert!(matches!(calls.went_away(), Error::Closed));
        assert!(matches!(outcome(pending), Err(Error::Closed)));
        assert!(!calls.has_output());
    }

    #[test]
    fn greeting_leaves_an_answer_after_the_hello_for_the_next_receive() {
        let mut calls = calls(None);
        let pending = say(&mut calls, &[1]);
        let mut bytes = hello(Echo::NAME);
        bytes.extend(answered(0, &[5]));
        calls.push(&bytes);
        assert!(calls.greet().unwrap());
        assert!(calls.greet().unwrap());
        let Err(pending) = pending.answer(SystemClock.now()) else {
            panic!("answered by the greeting");
        };
        calls.receive().unwrap();
        assert_eq!(outcome(pending).unwrap(), [5]);
    }

    #[test]
    fn a_limit_under_the_hello_is_too_large() {
        let payload = hello(Echo::NAME).len() - 4;
        assert!(matches!(
            Calls::<Echo>::new(INCARNATION, payload - 1, None),
            Err(Error::TooLarge { .. })
        ));
        Calls::<Echo>::new(INCARNATION, payload, None).unwrap();
    }

    #[test]
    fn the_output_is_the_hello_then_each_call_that_encoded_in_order() {
        let mut calls = calls(None);
        let first = say(&mut calls, &[1]);
        assert!(matches!(
            calls.call(Say(vec![0; MAX]), None, false),
            Err(Error::TooLarge { .. })
        ));
        let second = say(&mut calls, &[2, 2]);
        assert_eq!(calls.in_flight(), 2);

        let mut into = vec![9];
        calls.take_output(&mut into);
        assert!(!calls.has_output());
        assert_eq!(into.remove(0), 9);
        let mut frames = FrameReader::new(MAX);
        frames.push(&into);
        let payload = frames.next_frame().unwrap().unwrap();
        assert_eq!(payload, &hello(Echo::NAME)[4..]);
        let mut seen = Vec::new();
        while let Some(payload) = frames.next_frame().unwrap() {
            let call: Call<Say> = read_message(payload).unwrap();
            seen.push((call.id, call.body, payload.len() + 4));
        }
        assert_eq!(
            seen,
            [
                (0, Say(vec![1]), first.frame_len()),
                (1, Say(vec![2, 2]), second.frame_len())
            ]
        );
    }

    #[test]
    fn taking_output_moves_it_once() {
        let mut calls = calls(None);
        let mut into = Vec::new();
        calls.take_output(&mut into);
        assert_eq!(into, hello(Echo::NAME));
        calls.take_output(&mut into);
        assert_eq!(into, hello(Echo::NAME));
    }
}
