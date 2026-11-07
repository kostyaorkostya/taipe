use std::cell::RefCell;
use std::collections::HashMap;
use std::future::{Future, ready};
use std::os::unix::net;
use std::path::Path;
use std::rc::Rc;
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use compio::BufResult;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::UnixStream;
use taipe_core::log::{
    self, Appended, Entry, Harness, IdentityId, Line, LogRead, Lsn, MemoryLogs, ReadLimit,
    StreamId, TopicId,
};
use taipe_core::registry::{Denied, MemoryRegistry};
use taipe_ipc::{BuildId, Client};
use taipe_roles::ingest::front::{Acl, AclError, Config, Front};
use taipe_roles::ingest::{self, Ingest, Worker};
use taipe_wire::ingest::{Event, Failure, Hello, IngestClient, Reason};

const TOPIC: TopicId = TopicId([1; 16]);
const WRITER: IdentityId = IdentityId([7; 16]);
const REVOKED: IdentityId = IdentityId([8; 16]);
const BUILD: BuildId = BuildId([3; 32]);
const MAX_FRAME: usize = 1 << 21;
const CONFIG: Config = Config {
    line_ceiling: 1 << 20,
    max_in_flight: 8,
};

#[derive(Clone, Default)]
struct Table(Rc<RefCell<HashMap<IdentityId, Result<TopicId, AclError>>>>);

impl Acl for Table {
    fn authorize(
        &self,
        identity: IdentityId,
    ) -> impl Future<Output = Result<TopicId, AclError>> + 'static {
        ready(
            self.0
                .borrow()
                .get(&identity)
                .copied()
                .unwrap_or(Err(AclError::Denied(Denied::UnknownIdentity))),
        )
    }
}

type Served = thread::JoinHandle<MemoryLogs>;

/// The ingest worker's thread and the task that drives the front's channel to
/// it.
struct Running {
    served: Served,
    driver: compio::runtime::JoinHandle<Result<(), taipe_ipc::Error>>,
}

impl Running {
    /// Returns the worker's logs once every holder of the channel is gone.
    async fn logs(self) -> MemoryLogs {
        self.driver.await.unwrap().unwrap();
        self.served.join().unwrap()
    }
}

fn worker() -> (UnixStream, Served) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let served = thread::spawn(move || {
        let mut logs = MemoryLogs::default();
        logs.create(TOPIC);
        let mut registry = MemoryRegistry::new().reader();
        let config = ingest::Config {
            rules: Vec::new(),
            sync: Duration::from_secs(1),
        };
        Worker::new(&mut logs, &mut registry, config)
            .unwrap()
            .serve(&mut theirs, BUILD, MAX_FRAME)
            .unwrap();
        logs
    });
    (UnixStream::from_std(ours).unwrap(), served)
}

/// A front on a worker, with `WRITER` allowed to write `TOPIC` and `REVOKED`
/// denied.
async fn front() -> (Rc<Front<Table>>, Table, Running) {
    let (stream, served) = worker();
    let (client, driver) = Client::<Ingest>::connect(stream, BUILD, MAX_FRAME)
        .await
        .unwrap();
    let driver = compio::runtime::spawn(driver);
    let table = Table::default();
    table.0.borrow_mut().insert(WRITER, Ok(TOPIC));
    table
        .0
        .borrow_mut()
        .insert(REVOKED, Err(AclError::Denied(Denied::Revoked)));
    let front = Front::new(CONFIG, table.clone(), client).unwrap();
    (Rc::new(front), table, Running { served, driver })
}

/// Opens a connection of `identity` to `front`, served by a task of its own.
fn connect(front: &Rc<Front<Table>>, identity: IdentityId) -> Collector {
    let (ours, theirs) = net::UnixStream::pair().unwrap();
    let front = Rc::clone(front);
    let theirs = UnixStream::from_std(theirs).unwrap();
    compio::runtime::spawn(async move { front.serve(identity, theirs).await.unwrap() }).detach();
    Collector {
        client: IngestClient::new(),
        stream: UnixStream::from_std(ours).unwrap(),
        chunk: Vec::with_capacity(1 << 16),
    }
}

struct Collector {
    client: IngestClient,
    stream: UnixStream,
    chunk: Vec<u8>,
}

impl Collector {
    async fn flush(&mut self) {
        let mut out = Vec::new();
        self.client.drain_output(&mut out);
        if !out.is_empty() {
            let BufResult(written, _) = self.stream.write_all(out).await;
            written.unwrap();
        }
    }

    async fn write_raw(&mut self, bytes: Vec<u8>) {
        let BufResult(written, _) = self.stream.write_all(bytes).await;
        written.unwrap();
    }

    /// Returns the next event, reading as needed; `None` once the stream ends.
    async fn event(&mut self) -> Option<Event> {
        loop {
            if let Some(event) = self.client.next_event().unwrap() {
                return Some(event);
            }
            let chunk = std::mem::take(&mut self.chunk);
            let BufResult(read, back) = self.stream.read(chunk).await;
            self.chunk = back;
            if read.unwrap() == 0 {
                return None;
            }
            self.client.push(&self.chunk);
            self.chunk.clear();
        }
    }

    async fn hello(&mut self) {
        assert_eq!(
            self.event().await,
            Some(Event::Hello(Hello {
                line_ceiling: CONFIG.line_ceiling,
                max_in_flight: CONFIG.max_in_flight,
            }))
        );
    }
}

fn after(head: log::Head, text: &str) -> log::Append {
    let lines = vec![Line::Whole(Bytes::copy_from_slice(text.as_bytes()))];
    log::Append::continuing(head, Harness::from("claude-code"), lines)
}

fn entries(logs: &MemoryLogs) -> Vec<Entry> {
    logs.get(TOPIC)
        .unwrap()
        .read(Lsn(0), ReadLimit::UNLIMITED)
        .unwrap()
}

#[compio::test]
async fn pipelined_appends_reach_the_log_in_the_order_sent() {
    let (front, _, running) = front().await;
    let mut collector = connect(&front, WRITER);
    collector.hello().await;
    let path = Path::new("/logs/a.jsonl");

    let id = collector.client.head(path).unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id,
            answer: Ok(None)
        })
    );

    let mut head = log::Head::empty(0);
    let mut sent = Vec::new();
    for n in 0..CONFIG.max_in_flight {
        let append = after(head, &format!("line {n}\n"));
        head.push(append.lines[0].len(), append.lines[0].digest());
        sent.push((collector.client.append(path, &append).unwrap(), head));
    }
    collector.flush().await;
    for (id, head) in sent {
        assert_eq!(
            collector.event().await,
            Some(Event::Append {
                id,
                answer: Ok(Appended::Committed(head))
            })
        );
    }

    collector.client.finish();
    collector.flush().await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(collector.event().await, None);

    drop(front);
    let logs = running.logs().await;
    let stored = entries(&logs);
    assert_eq!(stored.len(), CONFIG.max_in_flight as usize);
    for (n, entry) in stored.iter().enumerate() {
        assert_eq!(entry.stream, StreamId::new(WRITER, path));
        assert_eq!(entry.seq, n as u64);
    }
}

#[compio::test]
async fn a_denied_request_ends_the_connection() {
    let (front, _, _running) = front().await;
    let mut collector = connect(&front, REVOKED);
    collector.hello().await;
    let id = collector.client.head(Path::new("/a")).unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id,
            answer: Err(Failure::Denied)
        })
    );
    assert_eq!(collector.event().await, Some(Event::End(Reason::Denied)));
    assert_eq!(collector.event().await, None);
}

#[compio::test]
async fn a_revocation_reaches_an_open_connection() {
    let (front, table, _running) = front().await;
    let mut collector = connect(&front, WRITER);
    collector.hello().await;
    let first = collector.client.head(Path::new("/a")).unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id: first,
            answer: Ok(None)
        })
    );

    table
        .0
        .borrow_mut()
        .insert(WRITER, Err(AclError::Denied(Denied::Revoked)));
    let second = collector.client.head(Path::new("/a")).unwrap();
    collector.flush().await;
    assert_eq!(
        collector.event().await,
        Some(Event::Head {
            id: second,
            answer: Err(Failure::Denied)
        })
    );
    assert_eq!(collector.event().await, Some(Event::End(Reason::Denied)));
}

#[compio::test]
async fn a_newer_connection_fences_the_older() {
    let (front, _, _running) = front().await;
    let mut older = connect(&front, WRITER);
    older.hello().await;
    let mut newer = connect(&front, WRITER);
    newer.hello().await;
    assert_eq!(older.event().await, Some(Event::End(Reason::Fenced)));
    assert_eq!(older.event().await, None);

    let id = newer.client.head(Path::new("/a")).unwrap();
    newer.flush().await;
    assert_eq!(
        newer.event().await,
        Some(Event::Head {
            id,
            answer: Ok(None)
        })
    );
}

#[compio::test]
async fn closing_every_connection_ends_each_with_its_reason() {
    let (front, _, _running) = front().await;
    let mut collector = connect(&front, WRITER);
    collector.hello().await;
    front.close_all(Reason::Shutdown);
    assert_eq!(collector.event().await, Some(Event::End(Reason::Shutdown)));
    assert_eq!(collector.event().await, None);
}

#[compio::test]
async fn a_collector_that_breaks_the_protocol_is_ended() {
    let (front, _, _running) = front().await;
    let mut collector = connect(&front, WRITER);
    collector.hello().await;
    collector.write_raw(vec![0x01, 0x00]).await;
    assert_eq!(collector.event().await, Some(Event::End(Reason::Protocol)));
    assert_eq!(collector.event().await, None);
}
