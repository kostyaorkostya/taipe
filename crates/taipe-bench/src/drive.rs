use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::num::NonZeroUsize;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;
use std::rc::Rc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use taipe_client::{ConnectError, Connection, Credential};
use taipe_core::clock::{Clock, Instant};
use taipe_core::log::TopicId;
use taipe_core::search::{Order, Query};
use taipe_wire::Random;
use taipe_wire::query::{Event, Reason, SearchArgs};

use crate::at;

/// How a request of a query plan connects.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// A connection of its own, made for the request and closed after it.
    Fresh,
    /// One of the driver's pool of connections, kept open across requests.
    Pooled,
}

/// A request of a query plan, as a line of its file.
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct Planned {
    /// When to send it, in seconds from the start of the plan.
    pub at: f64,
    /// The id of the query set's query it searches for.
    pub query: usize,
    pub connection: Mode,
}

/// What came of a request.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Outcome {
    /// The server answered with a first page.
    Answered,
    /// The server refused the request, for the reason
    /// [`Failure::name`](taipe_wire::query::Failure::name) names.
    Refused(&'static str),
    /// The server ended the connection as busy before answering, as it does
    /// past its caps on connections.
    TurnedAway,
    /// The server closed the connection, or kept silent, before the
    /// handshake was done.
    Closed,
    /// The server ended the connection before answering, for another
    /// reason.
    Ended,
    /// No connection was made, the handshake failed, or the connection
    /// failed before an answer arrived.
    Failed,
}

impl Outcome {
    /// Returns the outcome's name in a record, such as `answered`, or for a
    /// refusal its reason, such as `busy`.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Answered => "answered",
            Self::Refused(reason) => reason,
            Self::TurnedAway => "turned_away",
            Self::Closed => "closed",
            Self::Ended => "ended",
            Self::Failed => "failed",
        }
    }

    fn of_connect(error: &ConnectError) -> Self {
        match error {
            ConnectError::Connect(_) | ConnectError::Handshake(_) => Self::Failed,
            ConnectError::Unanswered | ConnectError::Closed | ConnectError::Io(_) => Self::Closed,
        }
    }
}

fn outcome_name<S: Serializer>(outcome: &Outcome, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(outcome.name())
}

/// The record of a request, as a line of its file: the number of the plan
/// line it carries out and that line's fields, then the times, in seconds
/// from the start of the plan, it was sent, its handshake was done and its
/// answer arrived, what came of it and the hits its first page held.
///
/// `line` names the plan line; `at` is that line's time as the driver read
/// it, which may differ from the plan's text in form and in its last digit.
/// Records are not in the plan's order.
#[derive(Serialize, Clone, PartialEq, Debug)]
pub struct Record {
    /// The plan line's number, counted from 1.
    pub line: usize,
    #[serde(flatten)]
    pub planned: Planned,
    /// When the driver began the request on the connection that carried
    /// it: began to connect, or on an open pooled connection began to send.
    /// A pooled request whose open connection the server had ended without
    /// reading it is carried by a new connection, and sent when the driver
    /// began to connect that one.
    pub sent: f64,
    /// When the handshake of the connection the request opened was done,
    /// after which its search was sent; `None` for a request sent on an
    /// open connection, or whose handshake was not done.
    pub connected: Option<f64>,
    /// When the server's answer, refusal or end arrived.
    pub answered: Option<f64>,
    #[serde(serialize_with = "outcome_name")]
    pub outcome: Outcome,
    pub hits: Option<usize>,
    /// What failed or why the server ended the connection, for an outcome
    /// that is neither an answer nor a refusal.
    pub error: Option<String>,
}

impl Record {
    fn sent(request: &Request<'_>, sent: f64) -> Self {
        Self {
            line: request.line,
            planned: request.planned.clone(),
            sent,
            connected: None,
            answered: None,
            outcome: Outcome::Failed,
            hits: None,
            error: None,
        }
    }

    fn unconnected(mut self, error: &ConnectError) -> Self {
        self.outcome = Outcome::of_connect(error);
        self.error = Some(error.to_string());
        self
    }
}

/// A request of a query plan, checked against the query set.
struct Request<'a> {
    line: usize,
    due: Duration,
    planned: &'a Planned,
    query: &'a Query,
}

/// A query of a query set, as a line of its file, but for what the driver
/// does not send.
#[derive(Deserialize)]
struct SetLine {
    id: usize,
    terms: Vec<String>,
    exclude: Vec<String>,
    #[serde(deserialize_with = "order_named")]
    order: Order,
    limit: u16,
}

fn order_named<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Order, D::Error> {
    String::deserialize(deserializer)?
        .parse()
        .map_err(serde::de::Error::custom)
}

/// What came of a search on a connection, for the connection.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Searched {
    /// An answer or a refusal; the connection stays open.
    Open,
    /// The connection ended or failed, the request perhaps read.
    Ended,
    /// The server ended the connection as idle or shutting down before an
    /// answer: it runs no request of the connection then.
    Unread,
}

/// Carries out a query plan against a server's query listener, as the
/// identity of a credential, searching one topic.
///
/// Each request is sent at its planned time, or as soon after as the
/// driver can, and the server gets it once: nothing the server may have
/// read is sent again, whatever came of it. A search asks for a first page
/// and takes the answer as the query CLI does.
pub struct Driver {
    pub addresses: Vec<SocketAddr>,
    pub credential: Credential,
    pub topic: TopicId,
    /// The connections the plan's pooled requests share, each carrying one
    /// request at a time.
    pub pool: NonZeroUsize,
    pub clock: Arc<dyn Clock + Send + Sync>,
    pub random: Arc<dyn Random + Send + Sync>,
}

impl Driver {
    /// How long connecting and the handshake may take, as for the query
    /// CLI.
    const CONNECT_WAIT: Duration = Duration::from_secs(10);
    /// How long the driver waits for an answer, as the query CLI does.
    const ANSWER_WAIT: Duration = Duration::from_secs(30);
    /// How long the driver waits for the server's end after its own, as
    /// the query CLI does.
    const END_WAIT: Duration = Duration::from_secs(2);

    /// Reads the query plan at `plan` and the query set at `queries`,
    /// carries out the plan, and writes the record of each request to the
    /// new file `file`, open to its owner alone, a line each as what came of
    /// it is known.
    ///
    /// # Errors
    ///
    /// Returns the error of reading the plan or the query set, of a plan
    /// line that is not a time from the start or names a query the set does
    /// not hold, of making `file`, which must not exist, or of writing.
    pub fn run(&self, plan: &Path, queries: &Path, file: &Path) -> io::Result<()> {
        let plan: Vec<Planned> = json_lines(plan)?;
        let searches: HashMap<usize, Query> = json_lines::<SetLine>(queries)?
            .into_iter()
            .map(|line| {
                let query = Query {
                    terms: line.terms,
                    exclude: line.exclude,
                    order: line.order,
                    limit: line.limit,
                    ..Query::default()
                };
                (line.id, query)
            })
            .collect();
        let requests = Self::requests(&plan, &searches)?;
        let out = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(file)
            .map_err(at(file))?;
        self.carry_out(&requests, out).map_err(at(file))
    }

    /// Carries out `plan`, whose lines name queries of `searches` by id,
    /// and writes the record of each request to `out`, a line each as what
    /// came of it is known.
    ///
    /// # Errors
    ///
    /// Returns the error of a plan line that is not a time from the start or
    /// names a query `searches` does not hold, before sending anything, or
    /// the first error of writing.
    pub fn drive(
        &self,
        plan: &[Planned],
        searches: &HashMap<usize, Query>,
        out: impl Write + Send,
    ) -> io::Result<()> {
        self.carry_out(&Self::requests(plan, searches)?, out)
    }

    fn requests<'a>(
        plan: &'a [Planned],
        searches: &'a HashMap<usize, Query>,
    ) -> io::Result<Vec<Request<'a>>> {
        (1..)
            .zip(plan)
            .map(|(line, planned)| {
                let invalid = |what: String| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("plan line {line}: {what}"),
                    )
                };
                let due = Duration::try_from_secs_f64(planned.at)
                    .map_err(|error| invalid(format!("at {}: {error}", planned.at)))?;
                let query = searches.get(&planned.query).ok_or_else(|| {
                    invalid(format!("the query set holds no query {}", planned.query))
                })?;
                Ok(Request {
                    line,
                    due,
                    planned,
                    query,
                })
            })
            .collect()
    }

    fn carry_out(&self, requests: &[Request<'_>], out: impl Write + Send) -> io::Result<()> {
        let start = self.clock.now();
        let (records, written) = mpsc::channel();
        let (pooled, queue) = mpsc::channel();
        let queue = Mutex::new(queue);
        thread::scope(|scope| {
            let writer = scope.spawn(move || Self::write(&written, out));
            if requests
                .iter()
                .any(|request| request.planned.connection == Mode::Pooled)
            {
                for _ in 0..self.pool.get() {
                    let records = records.clone();
                    let queue = &queue;
                    scope.spawn(move || self.serve_pool(start, queue, &records));
                }
            }
            for request in requests {
                thread::sleep(start + request.due - self.clock.now());
                match request.planned.connection {
                    Mode::Fresh => {
                        let records = records.clone();
                        scope.spawn(move || self.fresh(start, request, &records));
                    }
                    Mode::Pooled => pooled
                        .send(request)
                        .expect("the queue is held until the plan is carried out"),
                }
            }
            drop(pooled);
            drop(records);
            writer.join().expect("the writer does not panic")
        })
    }

    fn write(records: &Receiver<Record>, mut out: impl Write) -> io::Result<()> {
        for record in records {
            let mut line = serde_json::to_vec(&record)?;
            line.push(b'\n');
            out.write_all(&line)?;
            out.flush()?;
        }
        Ok(())
    }

    /// Carries out `request` on a connection of its own, and sends its
    /// record to `records` before ending the connection.
    fn fresh(&self, start: Instant, request: &Request<'_>, records: &Sender<Record>) {
        let record = Record::sent(request, self.since(start));
        let mut connection = match self.connect() {
            Ok(connection) => connection,
            Err(error) => {
                let _ = records.send(record.unconnected(&error));
                return;
            }
        };
        let mut record = Record {
            connected: Some(self.since(start)),
            ..record
        };
        let searched = self.search(&mut connection, request.query, start, &mut record);
        let _ = records.send(record);
        if searched == Searched::Open {
            self.close(connection);
        }
    }

    /// Carries out the pooled requests `queue` hands out, one at a time on
    /// one connection. A request opens a connection when none is open, and a
    /// new one when it finds the open one ended by the server as idle or
    /// shutting down, which then runs no request of it. A connection whose
    /// lifetime leaves no room for a request is ended, and the server's end
    /// is awaited only after the request that replaced it.
    fn serve_pool(
        &self,
        start: Instant,
        queue: &Mutex<Receiver<&Request<'_>>>,
        records: &Sender<Record>,
    ) {
        let mut held: Option<Connection<TcpStream>> = None;
        loop {
            let next = queue.lock().expect("no pool thread panics").recv();
            let Ok(request) = next else { break };
            let retiring = held
                .take_if(|connection| self.clock.now() >= connection.last_start())
                .map(|connection| self.retire(connection));
            let mut record = None;
            if let Some(mut connection) = held.take() {
                let mut on_open = Record::sent(request, self.since(start));
                match self.search(&mut connection, request.query, start, &mut on_open) {
                    Searched::Open => (held, record) = (Some(connection), Some(on_open)),
                    Searched::Ended => record = Some(on_open),
                    Searched::Unread => {}
                }
            }
            let record = record.unwrap_or_else(|| {
                let mut record = Record::sent(request, self.since(start));
                match self.connect() {
                    Ok(mut connection) => {
                        record.connected = Some(self.since(start));
                        let searched =
                            self.search(&mut connection, request.query, start, &mut record);
                        if searched == Searched::Open {
                            held = Some(connection);
                        }
                        record
                    }
                    Err(error) => record.unconnected(&error),
                }
            });
            let _ = records.send(record);
            if let Some(connection) = retiring {
                self.await_end(connection);
            }
        }
        if let Some(connection) = held {
            self.close(connection);
        }
    }

    fn connect(&self) -> Result<Connection<TcpStream>, ConnectError> {
        let clock: Rc<dyn Clock> = Rc::new(Arc::clone(&self.clock));
        Connection::connect(
            &self.addresses,
            &self.credential,
            self.clock.now() + Self::CONNECT_WAIT,
            Arc::clone(&self.random),
            clock,
        )
    }

    /// Searches for `query` on `connection`, which has nothing in flight,
    /// and fills in `record` with what came of it.
    fn search(
        &self,
        connection: &mut Connection<TcpStream>,
        query: &Query,
        start: Instant,
        record: &mut Record,
    ) -> Searched {
        let search = SearchArgs {
            query: query.clone(),
        };
        connection
            .client()
            .search(self.topic, &search)
            .expect("a connection with nothing in flight has room for a query of the set");
        let event = match connection.next_event(self.clock.now() + Self::ANSWER_WAIT) {
            Ok(event) => event.expect("a connection's stream ends only after the server's `End`"),
            Err(error) => {
                record.error = Some(error.to_string());
                return Searched::Ended;
            }
        };
        record.answered = Some(self.since(start));
        match event {
            Event::Search {
                answer: Ok(page), ..
            } => {
                record.outcome = Outcome::Answered;
                record.hits = Some(page.hits.len());
                Searched::Open
            }
            Event::Search {
                answer: Err(failure),
                ..
            } => {
                record.outcome = Outcome::Refused(failure.name());
                Searched::Open
            }
            Event::End(Reason::Busy { .. }) => {
                record.outcome = Outcome::TurnedAway;
                Searched::Ended
            }
            Event::End(reason) => {
                record.outcome = Outcome::Ended;
                record.error = Some(format!("the server ended the connection: {reason:?}"));
                if matches!(reason, Reason::Idle | Reason::Shutdown) {
                    Searched::Unread
                } else {
                    Searched::Ended
                }
            }
            other => unreachable!("the driver sends searches alone: {other:?}"),
        }
    }

    /// Ends `connection` as the query CLI does: sends its end and waits a
    /// while for the server's.
    fn close(&self, connection: Connection<TcpStream>) {
        let retired = self.retire(connection);
        self.await_end(retired);
    }

    /// Sends the driver's end on `connection`, waiting on nothing the server
    /// does.
    fn retire(&self, mut connection: Connection<TcpStream>) -> Connection<TcpStream> {
        connection.client().finish();
        let _ = connection.flush(self.clock.now() + Self::END_WAIT);
        connection
    }

    /// Waits a while for the server's end on a retired `connection`.
    fn await_end(&self, mut connection: Connection<TcpStream>) {
        let _ = connection.next_event(self.clock.now() + Self::END_WAIT);
    }

    fn since(&self, start: Instant) -> f64 {
        (self.clock.now() - start).as_secs_f64()
    }
}

/// Reads every line of the file at `path` as JSON.
fn json_lines<T: DeserializeOwned>(path: &Path) -> io::Result<Vec<T>> {
    let file = File::open(path).map_err(at(path))?;
    (1..)
        .zip(BufReader::new(file).lines())
        .map(|(number, line)| {
            let line = line.map_err(at(path))?;
            serde_json::from_str(&line).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: line {number}: {error}", path.display()),
                )
            })
        })
        .collect()
}
