use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::io;
use std::os::unix::net;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::thread;
use std::time::Duration;

use compio::net::UnixStream;
use taipe_ipc::{Client, IncarnationId};
use taipe_roles::acl;
use taipe_roles::ingest::front::Listener;
use taipe_roles::key_holder::{self, KeyHolder};
use taipe_wire::auth::{self, TicketKey};
use taipe_wire::noise::{Limits, ServerKey, ServerKeys};
use zeroize::Zeroizing;

/// The ticket key a test's key holder and ACL server share.
pub fn ticket_key() -> TicketKey {
    TicketKey::new(Zeroizing::new([5; TicketKey::LEN]))
}

/// What an ACL server beside [`key_holder`] opens tickets with, for
/// `listener`, whose primary key's public key is `primary`.
pub fn tickets(listener: auth::Listener, primary: [u8; 32]) -> acl::Tickets {
    acl::Tickets {
        key: ticket_key(),
        listener,
        handshake_timeout: Duration::from_secs(10),
        primary,
    }
}

/// Starts a key holder on a thread of its own, holding the server key of
/// `private` bytes and sealing tickets under [`ticket_key`], whose replies
/// announce `limits`.
pub async fn key_holder<L: Limits + Send + 'static>(
    private: u8,
    limits: L,
    incarnation: IncarnationId,
    max_frame: usize,
) -> Client<KeyHolder> {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    thread::spawn(move || {
        let keys = ServerKeys::from(ServerKey::new(Zeroizing::new([private; 32])));
        key_holder::Server::new(keys, ticket_key(), limits)
            .serve(&mut theirs, incarnation, max_frame)
            .unwrap();
    });
    let stream = UnixStream::from_std(ours).unwrap();
    let (client, driver) = Client::<KeyHolder>::connect(stream, incarnation, max_frame)
        .await
        .unwrap();
    compio::runtime::spawn(driver).detach();
    client
}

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
