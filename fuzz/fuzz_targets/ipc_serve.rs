#![no_main]

use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use serde::{Deserialize, Serialize};
use taipe_core::clock::{Clock, Instant};
use taipe_core::log::{self, IdentityId, TopicId};
use taipe_core::registry::TopicPage;
use taipe_core::search::Interrupt;
use taipe_fuzz::Repeating;
use taipe_ipc::frame::{FrameReader, write_frame};
use taipe_ipc::{
    ChannelId, Channels, Error, Handler, IncarnationId, Method, Protocol, Reply, Sent, Share, serve,
};
use taipe_roles::Unchecked;
use taipe_roles::acl::{self, Acl};
use taipe_roles::ingest::backup::{self, Backup};
use taipe_roles::ingest::{self, Ingest};
use taipe_roles::key_holder::{self, KeyHolder};
use taipe_roles::query::{self, Queries};
use taipe_wire::auth::{
    Authenticated, Authorized, ConnectionKeyRoot, ListVoucher, TicketKey, Voucher, VoucherKey,
    WorkerKeys,
};
use taipe_wire::ingest as wire;
use taipe_wire::noise::ServerKey;
use taipe_wire::query as query_wire;
use zeroize::Zeroizing;

const INCARNATION: IncarnationId = IncarnationId([1; 32]);
const MAX: usize = 1 << 16;

/// A key holder with a key of its own, so that a request it decodes runs as
/// a front's would, up to the decryption that fails.
static KEY_HOLDER: LazyLock<key_holder::Server<wire::Limits>> = LazyLock::new(|| {
    key_holder::Server::new(
        ServerKey::new(Zeroizing::new([42; 32])).into(),
        TicketKey::new(Zeroizing::new([5; TicketKey::LEN])),
        root(),
        wire::Limits {
            line_ceiling: 1 << 20,
            max_in_flight: 8,
        },
        Duration::from_secs(1800),
        Arc::new(Repeating::default()),
    )
    .expect("a start nonce")
});

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN]))
}

/// The keys of a worker whose voucher key no fuzzer holds, so that no
/// request it decodes passes the worker's checks.
static WORKER_KEYS: LazyLock<WorkerKeys> = LazyLock::new(|| WorkerKeys::new(voucher_key(), root()));

fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([7; VoucherKey::LEN]))
}

struct Fuzz;

impl Protocol for Fuzz {
    const NAME: &'static str = "fuzz";
    type Request = Request;
}

impl Method<Fuzz> for Request {
    type Response = Request;
}

#[derive(Serialize, Deserialize)]
enum Request {
    Unit,
    Numbers(u64, i32, u16, bool),
    Text(String, Option<String>),
    Bytes(Vec<u8>),
    List(Vec<(String, u64)>),
    Array([u8; 32]),
}

struct Refuse;

impl ingest::Service for Refuse {
    fn head(&mut self, head: ingest::Head) -> Result<ingest::Answered, Unchecked> {
        let opened = wire::open_head(&WORKER_KEYS, &head.forwarded, 0);
        assert!(
            opened.is_err(),
            "no request a fuzzer makes passes the checks"
        );
        Err(Unchecked::Rejected)
    }

    fn append(&mut self, append: ingest::Append) -> Result<ingest::Stored, Unchecked> {
        let opened = wire::open_append(&WORKER_KEYS, &append.forwarded, 0, u64::MAX);
        assert!(
            opened.is_err(),
            "no request a fuzzer makes passes the checks"
        );
        Err(Unchecked::Rejected)
    }

    fn train(&mut self, _: ingest::Train) -> Result<Option<log::Trained>, ingest::TrainError> {
        Err(ingest::LogError::UnknownTopic.into())
    }

    fn deny(&mut self, deny: ingest::Deny) -> Option<Authenticated> {
        let opened = wire::open_denied(&WORKER_KEYS, &deny.denied, u64::MAX);
        assert!(
            opened.is_err(),
            "no denied request a fuzzer makes passes the checks"
        );
        None
    }

    fn fence(&mut self, fence: ingest::Fence) -> Option<Authenticated> {
        let opened = WORKER_KEYS.open_fence(&fence.voucher);
        assert!(opened.is_err(), "no fence voucher a fuzzer makes verifies");
        None
    }
}

impl backup::Service for Refuse {
    fn store(&mut self, _: backup::Store) -> Result<backup::Stored, backup::BackupError> {
        Err(backup::BackupError::Refused("fuzzed".into()))
    }

    fn finish(&mut self, _: backup::Finish) -> Result<(), backup::BackupError> {
        Err(backup::BackupError::Refused("fuzzed".into()))
    }

    fn train(&mut self, _: ingest::Train) -> Result<Option<log::Trained>, ingest::TrainError> {
        Err(ingest::LogError::UnknownTopic.into())
    }
}

impl query::Service for Refuse {
    fn search(
        &mut self,
        search: query::Search,
        _: &Interrupt,
    ) -> Result<query::Answered, Unchecked> {
        let opened = query_wire::open_search(&WORKER_KEYS, &search.forwarded, 0);
        assert!(
            opened.is_err(),
            "no request a fuzzer makes passes the checks"
        );
        Err(Unchecked::Rejected)
    }

    fn show(&mut self, show: query::Show) -> Result<query::Answered, Unchecked> {
        let opened = query_wire::open_show(&WORKER_KEYS, &show.forwarded, 0);
        assert!(
            opened.is_err(),
            "no request a fuzzer makes passes the checks"
        );
        Err(Unchecked::Rejected)
    }

    fn list(&mut self, list: query::List) -> Result<query::Answered, Unchecked> {
        let opened = query_wire::open_list(&WORKER_KEYS, &list.listed, 0);
        assert!(
            opened.is_err(),
            "no request a fuzzer makes passes the checks"
        );
        Err(Unchecked::Rejected)
    }

    fn deny(&mut self, deny: query::Deny) -> Option<Authenticated> {
        let opened = query_wire::open_denied(&WORKER_KEYS, &deny.denied);
        assert!(
            opened.is_err(),
            "no denied request a fuzzer makes passes the checks"
        );
        None
    }
}

impl acl::Service for Refuse {
    fn admit(&mut self, admit: acl::Admit) -> Result<acl::Admitted, acl::Refused> {
        let opened = admit
            .ticket
            .open(&TicketKey::new(Zeroizing::new([5; TicketKey::LEN])));
        assert!(opened.is_err(), "no ticket a fuzzer makes opens");
        Err(acl::Refused)
    }

    fn authorize(&mut self, authorize: acl::Authorize) -> Result<Voucher, acl::Unauthorized> {
        match authorize.id % 4 {
            0 => Ok(voucher_key().issue(Authorized {
                connection: authorize.connection,
                identity: IdentityId([1; 16]),
                topic: TopicId([2; 16]),
                named: matches!(
                    authorize.method,
                    taipe_wire::auth::Method::Search | taipe_wire::auth::Method::Show
                ) && authorize.topic.is_some(),
                method: authorize.method,
                id: authorize.id,
                hash: authorize.hash,
                expiry: u64::MAX,
            })),
            1 => Err(acl::Unauthorized::Denied(voucher_key().deny(
                authorize.connection,
                authorize.topic,
                authorize.method,
                authorize.id,
                authorize.hash,
            ))),
            2 => Err(acl::Unauthorized::Unavailable),
            _ => Err(acl::Unauthorized::Refused),
        }
    }

    fn authorize_list(
        &mut self,
        authorize: acl::AuthorizeList,
    ) -> Result<ListVoucher, acl::Unauthorized> {
        let Some((id, hash, _)) = query_wire::ListArgs::read(&authorize.request) else {
            return Err(acl::Unauthorized::Refused);
        };
        match id % 4 {
            0 => Ok(voucher_key().list(
                authorize.connection,
                id,
                hash,
                u64::MAX,
                TopicPage::default(),
            )),
            1 => Err(acl::Unauthorized::Denied(voucher_key().deny(
                authorize.connection,
                None,
                taipe_wire::auth::Method::List,
                id,
                hash,
            ))),
            2 => Err(acl::Unauthorized::Unavailable),
            _ => Err(acl::Unauthorized::Refused),
        }
    }

    fn closed(&mut self, _: acl::Closed) {}
}

struct Stream {
    input: Vec<u8>,
    at: usize,
    chunk: usize,
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let rest = &self.input[self.at..];
        let n = rest.len().min(buf.len()).min(self.chunk);
        buf[..n].copy_from_slice(&rest[..n]);
        self.at += n;
        Ok(n)
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A clock that the requests [`Counted`] handles advance.
#[derive(Default)]
struct FuzzClock(AtomicU64);

impl Clock for FuzzClock {
    fn now(&self) -> Instant {
        Instant::from_nanos(self.0.load(Ordering::Relaxed))
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// Counts the requests of each protocol it handles, and advances its clock
/// by a nanosecond per request.
struct Counted<'c> {
    clock: &'c FuzzClock,
    fuzz: usize,
    ingest: usize,
}

impl Counted<'_> {
    fn advance(&self) {
        self.clock.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl Handler<Fuzz> for Counted<'_> {
    fn handle<'a>(&mut self, request: Request, reply: Reply<'a, Fuzz>) -> Result<Sent<'a>, Error> {
        self.fuzz += 1;
        self.advance();
        reply.answer(request, |request| request)
    }
}

impl Handler<Ingest> for Counted<'_> {
    fn handle<'a>(
        &mut self,
        request: <Ingest as Protocol>::Request,
        reply: Reply<'a, Ingest>,
    ) -> Result<Sent<'a>, Error> {
        self.ingest += 1;
        self.advance();
        ingest::dispatch(&mut Refuse, request, reply)
    }
}

fn hello<P: Protocol>() -> Vec<u8> {
    let mut hello = Vec::new();
    write_frame(&mut hello, MAX, |out| {
        out.extend_from_slice(&INCARNATION.0);
        out.extend_from_slice(P::NAME.as_bytes());
        Ok(())
    })
    .unwrap();
    hello
}

/// The whole frames each channel of [`serve_two`] got, its hello included.
struct Fed {
    fuzz: ChannelId,
    shadows: [FrameReader; 2],
    frames: [usize; 2],
}

impl Fed {
    fn feed(
        &mut self,
        channels: &mut Channels<Counted<'_>>,
        channel: ChannelId,
        bytes: &[u8],
    ) -> Result<(), Error> {
        let index = usize::from(channel != self.fuzz);
        self.shadows[index].push(bytes);
        while let Ok(Some(_)) = self.shadows[index].next_frame() {
            self.frames[index] += 1;
        }
        channels.spare(channel, bytes.len())[..bytes.len()].copy_from_slice(bytes);
        channels.filled(channel, bytes.len())
    }
}

/// Serves a channel bound to `Fuzz` and one bound to `Ingest` on one
/// [`Channels`], each greeted, feeding them `rest` in segments: each a byte
/// whose bit 0 names the channel and whose other bits the segment's length,
/// then that many bytes. Checks that no protocol's handler runs more
/// requests than whole frames reached its channel.
fn serve_two(rest: &[u8]) {
    let clock = FuzzClock::default();
    let mut counted = Counted {
        clock: &clock,
        fuzz: 0,
        ingest: 0,
    };
    let (fuzz_share, ingest_share) = Share::split(0.5).unwrap();
    let mut channels = Channels::new();
    let fuzz = channels
        .bind::<Fuzz>(INCARNATION, fuzz_share, None, MAX)
        .unwrap();
    let ingest = channels
        .bind::<Ingest>(INCARNATION, ingest_share, None, MAX)
        .unwrap();
    let mut fed = Fed {
        fuzz,
        shadows: [FrameReader::new(MAX), FrameReader::new(MAX)],
        frames: [0; 2],
    };
    fed.feed(&mut channels, fuzz, &hello::<Fuzz>())
        .expect("our own hello is accepted");
    fed.feed(&mut channels, ingest, &hello::<Ingest>())
        .expect("our own hello is accepted");
    let mut rest = rest;
    while let Some((&segment, tail)) = rest.split_first() {
        let channel = if segment & 1 == 0 { fuzz } else { ingest };
        let (bytes, tail) = tail.split_at(usize::from(segment >> 1).min(tail.len()));
        rest = tail;
        if fed.feed(&mut channels, channel, bytes).is_err() {
            break;
        }
        loop {
            match channels.run(&mut counted, &clock) {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => return,
            }
            assert!(
                counted.fuzz < fed.frames[0],
                "Fuzz ran more requests than it got frames"
            );
            assert!(
                counted.ingest < fed.frames[1],
                "Ingest ran more requests than it got frames"
            );
        }
    }
    let _ = channels.closed(fuzz);
    let _ = channels.closed(ingest);
}

/// Reads the first byte as: the protocol in bits 0–2, whether the rest is
/// payloads to frame (bit 3) rather than the raw stream, and the read size in
/// bits 4–7. Payloads are each prefixed with a little-endian `u16` length.
fn stream<P: Protocol>(control: u8, rest: &[u8]) -> Stream {
    let mut input = hello::<P>();
    if control & 8 == 0 {
        input.extend_from_slice(rest);
    } else {
        let mut rest = rest;
        while let Some((len, tail)) = rest.split_first_chunk::<2>() {
            let (payload, tail) =
                tail.split_at(usize::from(u16::from_le_bytes(*len)).min(tail.len()));
            write_frame(&mut input, MAX, |out| {
                out.extend_from_slice(payload);
                Ok(())
            })
            .unwrap();
            rest = tail;
        }
    }
    Stream {
        input,
        at: 0,
        chunk: usize::from(control >> 4) + 1,
    }
}

fuzz_target!(|data: &[u8]| {
    let Some((&control, rest)) = data.split_first() else {
        return;
    };
    let clock: Arc<dyn Clock + Send + Sync> = Arc::new(FuzzClock::default());
    let _ = match control & 7 {
        0 => serve::<Ingest>(
            &mut stream::<Ingest>(control, rest),
            None,
            INCARNATION,
            MAX,
            &*clock,
            |request, reply| ingest::dispatch(&mut Refuse, request, reply),
        ),
        1 => serve::<Queries>(
            &mut stream::<Queries>(control, rest),
            None,
            INCARNATION,
            MAX,
            &*clock,
            |request, reply| query::dispatch(&mut Refuse, request, reply, &clock),
        ),
        2 => serve::<Acl>(
            &mut stream::<Acl>(control, rest),
            None,
            INCARNATION,
            MAX,
            &*clock,
            |request, reply| acl::dispatch(&mut Refuse, request, reply),
        ),
        3 => serve::<KeyHolder>(
            &mut stream::<KeyHolder>(control, rest),
            None,
            INCARNATION,
            MAX,
            &*clock,
            |request, reply| KEY_HOLDER.dispatch(request, reply, &*clock),
        ),
        4 => serve::<Backup>(
            &mut stream::<Backup>(control, rest),
            None,
            INCARNATION,
            MAX,
            &*clock,
            |request, reply| backup::dispatch(&mut Refuse, request, reply),
        ),
        7 => {
            serve_two(rest);
            Ok(())
        }
        _ => serve::<Fuzz>(
            &mut stream::<Fuzz>(control, rest),
            None,
            INCARNATION,
            MAX,
            &*clock,
            |request, reply| reply.answer(request, |request| request),
        ),
    };
});
