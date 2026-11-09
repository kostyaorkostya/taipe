use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::io;
use std::os::unix::net;
use std::rc::Rc;
use std::task::{Poll, Waker};

use compio::net::UnixStream;
use taipe_roles::ingest::front::Listener;

/// Connections a test hands a front, each with the address it comes from,
/// in place of a socket on the network, and how many the front has taken.
#[derive(Clone, Default)]
pub struct Arrivals {
    queue: Rc<RefCell<VecDeque<(UnixStream, u8)>>>,
    waker: Rc<Cell<Option<Waker>>>,
    pub taken: Rc<Cell<usize>>,
}

impl Arrivals {
    /// Returns the client's end of a connection arriving from `source`.
    pub fn arrive(&self, source: u8) -> UnixStream {
        let (ours, theirs) = net::UnixStream::pair().unwrap();
        self.queue
            .borrow_mut()
            .push_back((UnixStream::from_std(theirs).unwrap(), source));
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
        UnixStream::from_std(ours).unwrap()
    }
}

impl Listener for Arrivals {
    type Stream = UnixStream;
    type Peer = u8;

    fn accept(&self) -> impl Future<Output = io::Result<(UnixStream, u8)>> {
        poll_fn(|cx| {
            if let Some(arrived) = self.queue.borrow_mut().pop_front() {
                self.taken.set(self.taken.get() + 1);
                Poll::Ready(Ok(arrived))
            } else {
                self.waker.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        })
    }
}
