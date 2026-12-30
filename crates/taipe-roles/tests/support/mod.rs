use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::io;
use std::net::Ipv4Addr;
use std::os::unix::net;
use std::rc::Rc;
use std::sync::mpsc;
use std::task::{Poll, Waker};
use std::thread;
use std::time::Duration;

use compio::net::UnixStream;
use taipe_ipc::{Client, IncarnationId};
use taipe_roles::acl;
use taipe_roles::ingest::front::{Listener, Source};
use taipe_roles::key_holder::{self, KeyHolder};
use taipe_wire::auth::{self, WorkerKeys};
use taipe_wire::noise::{Limits, ServerKey, ServerKeys};
use zeroize::Zeroizing;

use crate::keys::{connection_key_root, ticket_key, voucher_key};

/// What a test's worker checks forwarded requests with.
pub fn worker_keys() -> WorkerKeys {
    WorkerKeys::new(voucher_key(), connection_key_root())
}

/// What a test's ACL server issues vouchers with: a search's holds 5 s, a
/// show's 1 s, a head's or an append's [`DRAIN`] past the end of its
/// connection's lifetime.
pub fn vouchers() -> acl::Vouchers {
    acl::Vouchers {
        key: voucher_key(),
        search: Duration::from_secs(5),
        show: Duration::from_secs(1),
        drain: DRAIN,
    }
}

/// How long a test's head or append voucher holds past the end of its
/// connection's lifetime.
pub const DRAIN: Duration = Duration::from_secs(10);

/// The connection TTL of a test's key holder unless it names one: half an
/// hour, which no test outlasts.
pub const TTL: Duration = Duration::from_mins(30);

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
/// announce `limits`, request keys derived from [`connection_key_root`] and
/// lifetimes drawn from `ttl`.
pub async fn key_holder<L: Limits + Send + 'static>(
    private: u8,
    limits: L,
    ttl: Duration,
    incarnation: IncarnationId,
    max_frame: usize,
) -> Client<KeyHolder> {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    thread::spawn(move || {
        let keys = ServerKeys::from(ServerKey::new(Zeroizing::new([private; 32])));
        key_holder::Server::new(
            keys,
            ticket_key(),
            connection_key_root(),
            limits,
            ttl,
            std::sync::Arc::new(taipe_wire::OsRandom),
        )
        .unwrap()
        .serve(
            &mut theirs,
            incarnation,
            max_frame,
            &taipe_core::clock::SystemClock,
            &(),
            std::time::Duration::MAX,
        )
        .unwrap();
    });
    let stream = UnixStream::from_std(ours).unwrap();
    let (client, driver) = Client::<KeyHolder>::connect(stream, incarnation, max_frame)
        .await
        .unwrap();
    compio::runtime::spawn(driver).detach();
    client
}

/// Connections a test hands a front, each with the source it comes from,
/// in place of a socket on the network, and how many the front has taken.
#[derive(Clone, Default)]
pub struct Arrivals {
    queue: Rc<RefCell<VecDeque<(UnixStream, Source)>>>,
    waker: Rc<Cell<Option<Waker>>>,
    pub taken: Rc<Cell<usize>>,
}

impl Arrivals {
    /// Returns the client's end of a connection arriving from `host` of one
    /// IPv4 /24.
    pub fn arrive(&self, host: u8) -> UnixStream {
        let (ours, theirs) = net::UnixStream::pair().unwrap();
        self.arrive_on(theirs, host);
        UnixStream::from_std(ours).unwrap()
    }

    /// Has the front's end of a connection, `theirs`, arrive from `host` of
    /// one IPv4 /24.
    pub fn arrive_on(&self, theirs: net::UnixStream, host: u8) {
        let source = Source::V4(Ipv4Addr::new(192, 0, 2, host));
        self.queue
            .borrow_mut()
            .push_back((UnixStream::from_std(theirs).unwrap(), source));
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }
}

impl Listener for Arrivals {
    type Stream = UnixStream;

    fn accept(&self) -> impl Future<Output = io::Result<Option<(UnixStream, Source)>>> {
        poll_fn(|cx| {
            if let Some(arrived) = self.queue.borrow_mut().pop_front() {
                self.taken.set(self.taken.get() + 1);
                Poll::Ready(Ok(Some(arrived)))
            } else {
                self.waker.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        })
    }
}

/// Waits for `future`, failing the test if it takes longer than any read
/// should, so that a connection the server never ends fails rather than
/// hangs.
pub async fn within_limit<T>(future: impl Future<Output = T>) -> T {
    compio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("the server answers or ends the connection")
}

/// Waits until `seen` receives, failing the test if it takes longer than
/// any answer should.
pub async fn received<T>(seen: &mpsc::Receiver<T>) -> T {
    within_limit(async {
        loop {
            if let Ok(received) = seen.try_recv() {
                return received;
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
}
