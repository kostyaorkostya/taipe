use std::io::{Read, Write};

use taipe_core::log::{Entry, ReadLimit, StorageError, TopicId};
use taipe_core::search::{self, Interrupt, Page, Readers};
use taipe_ipc::{BuildId, Cancels, serve};
use tracing::{debug, error};

use super::{
    MAX_CONTEXT, Queries, ReadError, Search, SearchError, Service, Show, ShowError, dispatch,
};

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
        build: BuildId,
        max_frame: usize,
    ) -> Result<(), taipe_ipc::Error> {
        serve::<Queries>(stream, cancels, build, max_frame, |request, reply| {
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

    fn show(&mut self, show: Show) -> Result<Vec<Entry>, ShowError> {
        let topic = show.topic;
        let shown = self.show_entry(show);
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
            .search(topic)
            .map_err(ReadError::from)?
            .ok_or(SearchError::NotIndexed)?;
        Ok(search.search(query, interrupt)?)
    }

    fn show_entry(
        &mut self,
        Show {
            topic,
            entry,
            before,
            after,
        }: Show,
    ) -> Result<Vec<Entry>, ShowError> {
        if before > MAX_CONTEXT || after > MAX_CONTEXT {
            return Err(ShowError::Invalid(format!(
                "context of {before} before and {after} after exceeds {MAX_CONTEXT} on a side"
            )));
        }
        let log = self
            .readers
            .log(topic)
            .map_err(ReadError::from)?
            .ok_or(ReadError::UnknownTopic)?;
        let shown = log
            .read(entry.lsn, ReadLimit::entries(1))
            .map_err(ReadError::from)?
            .into_iter()
            .next()
            .filter(|shown| shown.lsn == entry.lsn && shown.topic_chain == entry.topic_chain)
            .ok_or(ShowError::Stale)?;
        let seqs =
            shown.seq.saturating_sub(before)..shown.seq.saturating_add(after).saturating_add(1);
        let context = log
            .read_stream(&shown.stream, shown.generation, seqs)
            .map_err(ReadError::from)?;
        // The context is read apart from the entry, so a rollback in between
        // could have replaced the entry itself.
        if context.contains(&shown) {
            Ok(context)
        } else {
            Err(ShowError::Stale)
        }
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
            search::SearchError::Interrupted => Self::Interrupted,
            search::SearchError::Storage(error) => Self::Read(error.into()),
            invalid => Self::Invalid(invalid.to_string()),
        }
    }
}
