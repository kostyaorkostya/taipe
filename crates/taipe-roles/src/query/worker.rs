use std::io::{Read, Write};

use taipe_core::index::Checkpoint;
use taipe_core::log::{ReadLimit, StorageError, TopicId};
use taipe_core::search::{self, Interrupt, MAX_READ_AROUND, Page, Readers, Shown};
use taipe_ipc::{Cancels, IncarnationId, Monotonic, serve};
use taipe_wire::auth::{Method, WorkerKeys};
use taipe_wire::query::{self as wire, ShowArgs};
use tracing::{debug, error};

use super::show::{self, Around};
use super::{
    Queries, ReadError, Search, SearchBudgets, SearchError, Service, Show, ShowError, dispatch,
};
use crate::Unchecked;

/// Searches and reads every topic in `readers`, one request at a time.
pub struct Worker<'a> {
    readers: &'a mut dyn Readers,
}

impl<'a> Worker<'a> {
    pub fn new(readers: &'a mut dyn Readers) -> Self {
        Self { readers }
    }

    /// Answers the query front's requests on `stream` until it closes, as
    /// [`Self::serving`] with `keys` and `budgets` does, stopping those the
    /// front marks in `cancels`.
    ///
    /// # Errors
    ///
    /// Returns what [`serve`] returns.
    pub fn serve(
        &mut self,
        stream: &mut (impl Read + Write),
        cancels: Option<&Cancels>,
        keys: &WorkerKeys,
        budgets: SearchBudgets,
        incarnation: IncarnationId,
        max_frame: usize,
    ) -> Result<(), taipe_ipc::Error> {
        let mut serving = self.serving(keys, budgets);
        serve::<Queries>(stream, cancels, incarnation, max_frame, |request, reply| {
            dispatch(&mut serving, request, reply)
        })
    }

    /// Returns the worker as it serves its front: it runs a request the
    /// front forwards only once it checked it with `keys`, as a request its
    /// client sent and its ACL server vouched for, and runs a search no
    /// longer than `budgets` give it from when the ACL server vouched for
    /// it.
    pub fn serving<'w>(
        &'w mut self,
        keys: &'w WorkerKeys,
        budgets: SearchBudgets,
    ) -> Serving<'w, 'a> {
        Serving {
            worker: self,
            keys,
            budgets,
        }
    }
}

/// A worker serving its front, as [`Worker::serving`] returns it.
pub struct Serving<'w, 'a> {
    worker: &'w mut Worker<'a>,
    keys: &'w WorkerKeys,
    budgets: SearchBudgets,
}

impl Service for Serving<'_, '_> {
    fn search(
        &mut self,
        Search { forwarded }: Search,
        interrupt: &Interrupt,
    ) -> Result<Page, SearchError> {
        let search = wire::open_search(self.keys, &forwarded, Monotonic::now().0)
            .map_err(|error| Unchecked::of(&error, Method::Search))?;
        let authorized = forwarded.voucher.authorized;
        let topic = authorized.topic;
        let search = match search {
            Ok(search) => search,
            Err(detail) => {
                debug!(?topic, detail, "search refused as invalid");
                return Err(SearchError::Invalid(detail));
            }
        };
        let until = self.budgets.until(authorized.expiry, search.budget);
        let interrupt = interrupt.clone().or_by(until);
        let page = self.worker.search_topic(topic, &search.query, &interrupt);
        match &page {
            Err(error @ SearchError::Read(ReadError::Storage(_))) => {
                error!(?topic, %error, "search failed");
            }
            Err(error) => debug!(?topic, %error, "search refused"),
            Ok(_) => {}
        }
        page
    }

    fn show(&mut self, Show { forwarded }: Show) -> Result<Shown, ShowError> {
        let show = wire::open_show(self.keys, &forwarded, Monotonic::now().0)
            .map_err(|error| Unchecked::of(&error, Method::Show))?;
        let topic = forwarded.voucher.authorized.topic;
        let shown = self.worker.show_entry(topic, &show);
        match &shown {
            Err(error @ ShowError::Read(ReadError::Storage(_))) => {
                error!(?topic, %error, "show failed");
            }
            Err(error) => debug!(?topic, %error, "show refused"),
            Ok(_) => {}
        }
        shown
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
        Ok(search.search(query, interrupt)?)
    }

    fn show_entry(&mut self, topic: TopicId, request: &ShowArgs) -> Result<Shown, ShowError> {
        let log = self
            .readers
            .log(topic)
            .map_err(ReadError::from)?
            .ok_or(ReadError::UnknownTopic)?;
        let named = log
            .read(request.entry.lsn, ReadLimit::entries(1))
            .map_err(ReadError::from)?
            .into_iter()
            .next()
            .filter(|named| {
                named.lsn == request.entry.lsn && named.topic_chain == request.entry.topic_chain
            })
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
        show::shown(request, named.stream, &around, at, ends, index)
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
            search::SearchError::StaleCursor(lsn) => Self::StaleCursor(lsn),
            search::SearchError::CursorOrder => Self::CursorOrder,
            search::SearchError::Interrupted => Self::Interrupted,
            search::SearchError::Storage(error) => Self::Read(error.into()),
            invalid => Self::Invalid(invalid.to_string()),
        }
    }
}
