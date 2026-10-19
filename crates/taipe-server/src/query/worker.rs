use std::io::{Read, Write};
use std::path::PathBuf;

use serde::Deserialize;
use taipe_core::log::{Entry, ReadLimit, StorageError};
use taipe_core::search::{self, Page, Readers};
use taipe_ipc::{BuildId, serve};
use taipe_sqlite::SqliteReaders;

use super::{
    MAX_CONTEXT, Queries, ReadError, Search, SearchError, Service, Show, ShowError, dispatch,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Holds each topic's log and index under `topics/<topic id in hex>/`.
    pub data: PathBuf,
}

/// Runs the query worker on the logs and indexes under `config.data` until
/// the query front closes `stream`.
///
/// # Errors
///
/// Returns what [`serve`] returns.
pub fn run(
    config: Config,
    stream: &mut (impl Read + Write),
    build: BuildId,
    max_frame: usize,
) -> Result<(), taipe_ipc::Error> {
    let mut readers = SqliteReaders::new(config.data);
    Worker::new(&mut readers).serve(stream, build, max_frame)
}

/// Searches and reads every topic in `readers`, one request at a time.
pub struct Worker<'a> {
    readers: &'a mut dyn Readers,
}

impl<'a> Worker<'a> {
    pub fn new(readers: &'a mut dyn Readers) -> Self {
        Self { readers }
    }

    /// Answers the query front's requests on `stream` until it closes.
    ///
    /// # Errors
    ///
    /// Returns what [`serve`] returns.
    pub fn serve(
        &mut self,
        stream: &mut (impl Read + Write),
        build: BuildId,
        max_frame: usize,
    ) -> Result<(), taipe_ipc::Error> {
        serve::<Queries>(stream, build, max_frame, |request, reply| {
            dispatch(self, request, reply)
        })
    }
}

impl Service for Worker<'_> {
    fn search(&mut self, Search { topic, query }: Search) -> Result<Page, SearchError> {
        self.readers
            .log(topic)
            .map_err(ReadError::from)?
            .ok_or(ReadError::UnknownTopic)?;
        let search = self
            .readers
            .search(topic)
            .map_err(ReadError::from)?
            .ok_or(SearchError::NotIndexed)?;
        Ok(search.search(&query)?)
    }

    fn show(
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
            search::SearchError::Storage(error) => Self::Read(error.into()),
            invalid => Self::Invalid(invalid.to_string()),
        }
    }
}
