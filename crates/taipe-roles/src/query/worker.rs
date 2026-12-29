use std::sync::Arc;
use std::time::Duration;
use taipe_core::clock::{Clock, Instant};

use taipe_core::index::{Checkpoint, EntryResolution, RefPrefix};
use taipe_core::log::{ReadLimit, StorageError, TopicId};
use taipe_core::search::{
    self, Ambiguous, Counts, CursorSeal, Input, Interrupt, MAX_READ_AROUND, MAX_READ_PAST, Page,
    Readers, Shown,
};
use taipe_ipc::{Cancels, IncarnationId, Stream, serve_ticking};
use taipe_metrics::table::{self, QueryMethod};
use taipe_metrics::topic::{self, QueryTopicMethod};
use taipe_metrics::{MetricsWrite, TopicMetricsWrite};
use taipe_wire::auth::{Authenticated, ConnectionId, Method, WorkerKeys};
use taipe_wire::noise::HASH_LEN;
use taipe_wire::query::{self as wire, Answer, ShowArgs};
use tracing::{debug, error};

use super::show::{self, Around};
use super::{
    Answered, Deny, List, Queries, ReadError, Search, SearchError, Service, Show, ShowError,
    dispatch,
};
use crate::Unchecked;
use crate::heartbeat::{Beating, ProcessHeartbeat};

/// Searches and reads every topic in `readers`, one request at a time,
/// sealing and opening cursors with `seal`, telling a search's deadline
/// by `clock`, and recording into `metrics` and `topic_metrics`.
pub struct Worker<'a> {
    readers: &'a mut dyn Readers,
    seal: &'a dyn CursorSeal,
    clock: Arc<dyn Clock + Send + Sync>,
    metrics: Arc<dyn MetricsWrite + Send + Sync>,
    topic_metrics: Arc<dyn TopicMetricsWrite + Send + Sync>,
}

impl<'a> Worker<'a> {
    pub fn new(
        readers: &'a mut dyn Readers,
        seal: &'a dyn CursorSeal,
        clock: Arc<dyn Clock + Send + Sync>,
        metrics: Arc<dyn MetricsWrite + Send + Sync>,
        topic_metrics: Arc<dyn TopicMetricsWrite + Send + Sync>,
    ) -> Self {
        Self {
            readers,
            seal,
            clock,
            metrics,
            topic_metrics,
        }
    }

    /// Answers the query front's requests on `stream` until it closes, as
    /// [`Self::serving`] with `keys` does, stopping those the
    /// front marks in `cancels`. It beats `heartbeat` at least `every` while
    /// it waits, and serves from its first tick: its readers open each
    /// topic's databases for a request.
    ///
    /// # Errors
    ///
    /// Returns what [`serve_ticking`] returns.
    #[allow(
        clippy::too_many_arguments,
        reason = "each is a part its lane hands the worker"
    )]
    pub fn serve(
        &mut self,
        stream: &mut dyn Stream,
        cancels: Option<&Cancels>,
        keys: &WorkerKeys,
        incarnation: IncarnationId,
        max_frame: usize,
        heartbeat: &dyn ProcessHeartbeat,
        every: Duration,
    ) -> Result<(), taipe_ipc::Error> {
        let clock = Arc::clone(&self.clock);
        let mut serving = self.serving(keys);
        serve_ticking::<Queries>(
            stream,
            cancels,
            incarnation,
            max_frame,
            &*clock,
            &mut Beating::serving(heartbeat, every),
            |request, reply| dispatch(&mut serving, request, reply, &clock),
        )
    }

    /// Returns the worker as it serves its front: it runs a request the
    /// front forwards only once it checked it with `keys`, as a request its
    /// client sent and its ACL server vouched for, and stops a search once
    /// its voucher expires.
    pub fn serving<'w>(&'w mut self, keys: &'w WorkerKeys) -> Serving<'w, 'a> {
        Serving { worker: self, keys }
    }
}

/// A worker serving its front, as [`Worker::serving`] returns it.
pub struct Serving<'w, 'a> {
    worker: &'w mut Worker<'a>,
    keys: &'w WorkerKeys,
}

/// An answer the worker gives without a `Mac`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Plain {
    Unavailable,
    Deadline,
}

impl From<Plain> for Answered {
    fn from(plain: Plain) -> Self {
        match plain {
            Plain::Unavailable => Self::Unavailable,
            Plain::Deadline => Self::Deadline,
        }
    }
}

impl Serving<'_, '_> {
    /// Runs `run` on a topic-scoped request of `method`, and records how long
    /// it ran into both aggregate and per-topic histograms if the request
    /// passed the worker's checks.
    fn timed_topic(
        &mut self,
        method: QueryTopicMethod,
        run: impl FnOnce(&mut Self) -> Result<(TopicId, Answered), Unchecked>,
    ) -> Result<Answered, Unchecked> {
        let taken = self.worker.clock.now();
        match run(self) {
            Ok((topic, answered)) => {
                let took = self.worker.clock.now().saturating_duration_since(taken);
                let aggregate = match method {
                    QueryTopicMethod::Search => QueryMethod::Search,
                    QueryTopicMethod::Show => QueryMethod::Show,
                };
                self.worker
                    .metrics
                    .time(table::QUERY_RUN_DURATION.at(aggregate), took);
                self.worker.topic_metrics.time(
                    topic.0,
                    topic::QUERY_TOPIC_RUN_DURATION.at(method),
                    took,
                );
                Ok(answered)
            }
            Err(unchecked) => Err(unchecked),
        }
    }

    /// Runs `run` on a request of `method`, and records how long it ran if
    /// the request passed the worker's checks.
    fn timed(
        &mut self,
        method: QueryMethod,
        run: impl FnOnce(&mut Self) -> Result<Answered, Unchecked>,
    ) -> Result<Answered, Unchecked> {
        let taken = self.worker.clock.now();
        let answered = run(self);
        if answered.is_ok() {
            let took = self.worker.clock.now().saturating_duration_since(taken);
            self.worker
                .metrics
                .time(table::QUERY_RUN_DURATION.at(method), took);
        }
        answered
    }

    /// Returns how the worker answers the request of `id` on `connection`,
    /// whose messages hash to `hash`, with `answer`, MAC'd unless it is one
    /// sent without a `Mac`. `topic` is the topic it ran on, if any.
    fn answered(
        &self,
        (connection, id, hash): (ConnectionId, u64, &[u8; HASH_LEN]),
        topic: Option<TopicId>,
        answer: Result<Answer, Plain>,
    ) -> Answered {
        let answer = match answer {
            Ok(answer) => answer,
            Err(plain) => return plain.into(),
        };
        let key = self.keys.response_key(connection);
        match answer.authenticate(&key, id, hash) {
            Ok(answer) => Answered::Authenticated(answer),
            Err(error) => {
                error!(
                    topic = topic.map(tracing::field::display),
                    %error,
                    "an answer does not fit a message"
                );
                Answered::Unavailable
            }
        }
    }
}

impl Service for Serving<'_, '_> {
    fn search(
        &mut self,
        Search { forwarded }: Search,
        interrupt: &Interrupt,
    ) -> Result<Answered, Unchecked> {
        self.timed_topic(QueryTopicMethod::Search, |serving| {
            let search = wire::open_search(
                serving.keys,
                &forwarded,
                serving.worker.clock.now().as_nanos(),
            )
            .map_err(|error| Unchecked::of(&error, Method::Search))?;
            let authorized = forwarded.voucher.authorized;
            let topic = authorized.topic;
            let page = match search {
                Ok(search) => {
                    let expiry = Instant::from_nanos(authorized.expiry);
                    let clock = Arc::clone(&serving.worker.clock);
                    let interrupt = interrupt.clone().or_when(move || clock.now() >= expiry);
                    serving
                        .worker
                        .search_topic(topic, &search.query, &interrupt)
                }
                Err(detail) => {
                    debug!(%topic, detail, "search refused as invalid");
                    Err(SearchError::Invalid(detail))
                }
            };
            match &page {
                Err(error @ (SearchError::Read(ReadError::Storage(_)) | SearchError::Seal(_))) => {
                    error!(%topic, %error, "search failed");
                }
                Err(SearchError::Invalid(_)) | Ok(_) => {}
                Err(error) => debug!(%topic, %error, "search refused"),
            }
            Ok((
                topic,
                serving.answered(
                    (authorized.connection, authorized.id, &authorized.hash),
                    Some(topic),
                    page.map_or_else(SearchError::answer, |page| Ok(Answer::Search(page))),
                ),
            ))
        })
    }

    fn show(&mut self, Show { forwarded }: Show) -> Result<Answered, Unchecked> {
        self.timed_topic(QueryTopicMethod::Show, |serving| {
            let show = wire::open_show(
                serving.keys,
                &forwarded,
                serving.worker.clock.now().as_nanos(),
            )
            .map_err(|error| Unchecked::of(&error, Method::Show))?;
            let authorized = forwarded.voucher.authorized;
            let topic = authorized.topic;
            let shown = show
                .map_err(ShowError::Invalid)
                .and_then(|show| serving.worker.show_entry(topic, &show));
            match &shown {
                Err(error @ ShowError::Read(ReadError::Storage(_))) => {
                    error!(%topic, %error, "show failed");
                }
                Err(error) => debug!(%topic, %error, "show refused"),
                Ok(_) => {}
            }
            Ok((
                topic,
                serving.answered(
                    (authorized.connection, authorized.id, &authorized.hash),
                    Some(topic),
                    shown.map_or_else(ShowError::answer, |shown| Ok(Answer::Show(shown))),
                ),
            ))
        })
    }

    fn list(&mut self, List { listed }: List) -> Result<Answered, Unchecked> {
        self.timed(QueryMethod::List, |serving| {
            let page =
                wire::open_list(serving.keys, &listed, serving.worker.clock.now().as_nanos())
                    .map_err(|error| Unchecked::of(&error, Method::List))?;
            let voucher = &listed.voucher;
            Ok(serving.answered(
                (voucher.connection, voucher.id, &voucher.hash),
                None,
                Ok(Answer::List(page)),
            ))
        })
    }

    fn deny(&mut self, Deny { denied }: Deny) -> Option<Authenticated> {
        let voucher = denied.voucher;
        let answer = match wire::open_denied(self.keys, &denied) {
            Ok(answer) => answer,
            Err(rejection) => {
                Unchecked::report(&rejection.into(), voucher.method);
                return None;
            }
        };
        let key = self.keys.response_key(voucher.connection);
        let answered = answer
            .authenticate(&key, voucher.id, &voucher.hash)
            .expect("a denial fits a message");
        Some(answered)
    }
}

impl SearchError {
    /// Returns the answer it stands for, or the one sent without a `Mac`.
    fn answer(self) -> Result<Answer, Plain> {
        match self {
            Self::NotIndexed => Ok(Answer::NotIndexed),
            Self::Read(ReadError::UnknownTopic | ReadError::Storage(_)) | Self::Seal(_) => {
                Err(Plain::Unavailable)
            }
            Self::CursorUnopened | Self::StaleCursor(_) => Ok(Answer::Stale(Some(Input::After))),
            Self::UnknownSession(input) => Ok(Answer::Stale(Some(input))),
            Self::Ambiguous(ambiguous) => Ok(Answer::Ambiguous(ambiguous)),
            Self::Invalid(detail) => Ok(Answer::Invalid(detail)),
            Self::Interrupted => Err(Plain::Deadline),
        }
    }
}

impl ShowError {
    /// Returns the answer it stands for, or the one sent without a `Mac`.
    fn answer(self) -> Result<Answer, Plain> {
        match self {
            Self::Stale => Ok(Answer::Stale(Some(Input::Entry))),
            Self::Read(ReadError::UnknownTopic | ReadError::Storage(_)) => Err(Plain::Unavailable),
            Self::NotIndexed => Ok(Answer::NotIndexed),
            Self::Ambiguous(ambiguous) => Ok(Answer::Ambiguous(ambiguous)),
            Self::Invalid(detail) => Ok(Answer::Invalid(detail)),
        }
    }
}

impl Worker<'_> {
    fn search_topic(
        &mut self,
        topic: TopicId,
        query: &search::Query,
        interrupt: &Interrupt,
    ) -> Result<Page, SearchError> {
        self.readers
            .log(topic)
            .map_err(ReadError::from)?
            .ok_or(ReadError::UnknownTopic)?;
        let search = self
            .readers
            .index(topic)
            .map_err(ReadError::from)?
            .ok_or(SearchError::NotIndexed)?;
        let counts = Counts::default();
        let page = search.search(query, self.seal, interrupt, &counts);
        self.metrics
            .add(table::QUERY_CANDIDATES, counts.candidates());
        self.metrics
            .add(table::QUERY_DOCS_CHECKED, counts.checked());
        if let Ok(page) = &page {
            let hits = page.hits.len() as u64;
            self.metrics.add(table::QUERY_HITS, hits);
            self.topic_metrics
                .add(topic.0, topic::QUERY_TOPIC_HITS, hits);
        }
        Ok(page?)
    }

    fn show_entry(&mut self, topic: TopicId, request: &ShowArgs) -> Result<Shown, ShowError> {
        let prefix: RefPrefix = request
            .entry
            .parse()
            .map_err(|error| ShowError::Invalid(format!("the entry reference {error}")))?;
        self.readers
            .log(topic)
            .map_err(ReadError::from)?
            .ok_or(ReadError::UnknownTopic)?;
        let resolved = self
            .readers
            .index(topic)
            .map_err(ReadError::from)?
            .ok_or(ShowError::NotIndexed)?
            .resolve_entry(&prefix)
            .map_err(ReadError::from)?;
        let log = self
            .readers
            .log(topic)
            .map_err(ReadError::from)?
            .ok_or(ReadError::UnknownTopic)?;
        let entry = match resolved {
            EntryResolution::One(entry) => entry,
            EntryResolution::Many { candidates, more } => {
                return Err(ShowError::Ambiguous(Ambiguous {
                    input: Input::Entry,
                    candidates,
                    more,
                }));
            }
            EntryResolution::None { position } => {
                let past = log
                    .chains_after(position.lsn, MAX_READ_PAST + 1)
                    .map_err(ReadError::from)?;
                return Err(
                    if past.len() > MAX_READ_PAST || past.iter().any(|chain| prefix.matches(chain))
                    {
                        ShowError::NotIndexed
                    } else {
                        ShowError::Stale
                    },
                );
            }
        };
        let named = log
            .read(entry.lsn, ReadLimit::entries(1))
            .map_err(ReadError::from)?
            .into_iter()
            .next()
            .filter(|named| named.lsn == entry.lsn && named.topic_chain == entry.topic_chain)
            .ok_or(ShowError::Stale)?;
        let first = named.seq.saturating_sub(MAX_READ_AROUND);
        let past = named.seq.saturating_add(MAX_READ_AROUND).saturating_add(1);
        let entries = log
            .read_stream(&named.stream, named.generation, first..past)
            .map_err(ReadError::from)?;
        // The stream is read apart from the entry, so a rollback in between
        // could have replaced the entry itself.
        let at = entries
            .iter()
            .position(|entry| entry.lsn == named.lsn && entry.topic_chain == named.topic_chain)
            .ok_or(ShowError::Stale)?;
        let ends = (
            first == 0,
            entries.last().is_none_or(|last| last.seq + 1 < past),
        );
        let index = self
            .readers
            .index(topic)
            .map_err(ReadError::from)?
            .ok_or(ShowError::NotIndexed)?;
        let held: Vec<Checkpoint> = entries
            .iter()
            .map(|entry| Checkpoint {
                lsn: entry.lsn,
                topic_chain: entry.topic_chain,
            })
            .collect();
        let docs = index.docs_of(&held).map_err(ReadError::from)?;
        let around: Vec<Around> = entries
            .into_iter()
            .zip(docs)
            .map(|(entry, docs)| Around { entry, docs })
            .collect();
        show::shown(request, &around, at, ends, index)
    }
}

impl From<StorageError> for ReadError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error.to_string())
    }
}

impl From<search::SearchError> for SearchError {
    fn from(error: search::SearchError) -> Self {
        match error {
            search::SearchError::CursorUnopened => Self::CursorUnopened,
            search::SearchError::StaleCursor(lsn) => Self::StaleCursor(lsn),
            search::SearchError::UnknownSession(input) => Self::UnknownSession(input),
            search::SearchError::Ambiguous(ambiguous) => Self::Ambiguous(ambiguous),
            search::SearchError::Interrupted => Self::Interrupted,
            search::SearchError::Storage(error) => Self::Read(error.into()),
            search::SearchError::Seal(error) => Self::Seal(error.to_string()),
            invalid => Self::Invalid(invalid.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use taipe_core::log::Lsn;
    use taipe_core::search::Ambiguous;

    use super::*;

    fn ambiguous() -> Ambiguous {
        Ambiguous {
            input: Input::Session(1),
            candidates: Vec::new(),
            more: true,
        }
    }

    #[test]
    fn a_search_error_answers_with_its_failure_macd_or_plain() {
        let storage = || ReadError::Storage("gone".to_owned());
        for (error, answer) in [
            (
                SearchError::Read(ReadError::UnknownTopic),
                Err(Plain::Unavailable),
            ),
            (SearchError::NotIndexed, Ok(Answer::NotIndexed)),
            (SearchError::Read(storage()), Err(Plain::Unavailable)),
            (
                SearchError::StaleCursor(Lsn(1)),
                Ok(Answer::Stale(Some(Input::After))),
            ),
            (
                SearchError::Invalid("why".to_owned()),
                Ok(Answer::Invalid("why".to_owned())),
            ),
            (
                SearchError::UnknownSession(Input::ExcludedSession(2)),
                Ok(Answer::Stale(Some(Input::ExcludedSession(2)))),
            ),
            (
                SearchError::Ambiguous(ambiguous()),
                Ok(Answer::Ambiguous(ambiguous())),
            ),
            (SearchError::Interrupted, Err(Plain::Deadline)),
        ] {
            assert_eq!(error.answer(), answer);
        }
    }

    #[test]
    fn a_show_error_answers_with_its_failure_macd_or_plain() {
        for (error, answer) in [
            (
                ShowError::Read(ReadError::UnknownTopic),
                Err(Plain::Unavailable),
            ),
            (ShowError::Stale, Ok(Answer::Stale(Some(Input::Entry)))),
            (
                ShowError::Ambiguous(Ambiguous {
                    input: Input::Entry,
                    ..ambiguous()
                }),
                Ok(Answer::Ambiguous(Ambiguous {
                    input: Input::Entry,
                    ..ambiguous()
                })),
            ),
            (
                ShowError::Read(ReadError::Storage("gone".to_owned())),
                Err(Plain::Unavailable),
            ),
            (ShowError::NotIndexed, Ok(Answer::NotIndexed)),
            (
                ShowError::Invalid("why".to_owned()),
                Ok(Answer::Invalid("why".to_owned())),
            ),
        ] {
            assert_eq!(error.answer(), answer);
        }
    }
}
