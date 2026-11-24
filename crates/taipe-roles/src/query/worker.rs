use std::io::{Read, Write};

use taipe_core::index::Checkpoint;
use taipe_core::log::{ReadLimit, StorageError, TopicId};
use taipe_core::search::{self, Interrupt, MAX_READ_AROUND, Page, Readers, Shown};
use taipe_ipc::{Cancels, IncarnationId, serve};
use tracing::{debug, error};

use super::show::Around;
use super::{Queries, ReadError, Search, SearchError, Service, Show, ShowError, dispatch};

/// Searches and reads every topic in `readers`, one request at a time.
pub struct Worker<'a> {
    readers: &'a mut dyn Readers,
}

impl<'a> Worker<'a> {
    pub fn new(readers: &'a mut dyn Readers) -> Self {
        Self { readers }
    }

    /// Answers the query front's requests on `stream` until it closes,
    /// stopping those the front marks in `cancels`.
    ///
    /// # Errors
    ///
    /// Returns what [`serve`] returns.
    pub fn serve(
        &mut self,
        stream: &mut (impl Read + Write),
        cancels: Option<&Cancels>,
        incarnation: IncarnationId,
        max_frame: usize,
    ) -> Result<(), taipe_ipc::Error> {
        serve::<Queries>(stream, cancels, incarnation, max_frame, |request, reply| {
            dispatch(self, request, reply)
        })
    }
}

impl Service for Worker<'_> {
    fn search(
        &mut self,
        Search { topic, query }: Search,
        interrupt: &Interrupt,
    ) -> Result<Page, SearchError> {
        let page = self.search_topic(topic, &query, interrupt);
        match &page {
            Err(error @ SearchError::Read(ReadError::Storage(_))) => {
                error!(?topic, %error, "search failed");
            }
            Err(error) => debug!(?topic, %error, "search refused"),
            Ok(_) => {}
        }
        page
    }

    fn show(&mut self, show: Show) -> Result<Shown, ShowError> {
        let topic = show.topic;
        let shown = self.show_entry(&show);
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

    fn show_entry(&mut self, request: &Show) -> Result<Shown, ShowError> {
        let log = self
            .readers
            .log(request.topic)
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
            .index(request.topic)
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
        request.shown(named.stream, &around, at, ends, index)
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
