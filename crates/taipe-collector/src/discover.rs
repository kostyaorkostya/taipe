#[cfg(test)]
use std::collections::VecDeque;
use std::fs::File;
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;

use crate::{FileId, FileKind, Harness};

/// What a contract's method returns when its caller must wait: a future on
/// the collector's one thread, boxed so that the contract is object safe.
pub type Waiting<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// Finds the files that may have changed under the collector's roots. It
/// knows nothing of the server: what a change means for a stream is
/// ingestion's to decide.
pub trait Discover {
    /// Waits until some files may have changed, then returns them, each once
    /// however often it changed. Dropping the future before it is ready
    /// loses nothing.
    fn changed(&mut self) -> Waiting<'_, io::Result<Vec<Changed>>>;
}

/// A file that may have changed, opened, so that ingestion reads it without
/// ever resolving a path.
#[derive(Debug)]
pub struct Changed {
    /// The path its stream goes by: its root's name, then its path under it.
    pub stream: PathBuf,
    pub harness: Harness,
    pub kind: FileKind,
    pub file: File,
    /// Its state as opened.
    pub id: FileId,
}

/// A [`Discover`] that hands out changes given to it, in batches, and then
/// waits for ever.
#[cfg(test)]
#[derive(Debug, Default)]
pub struct Changes(VecDeque<Vec<Changed>>);

#[cfg(test)]
impl Changes {
    /// Queues `changed` as one batch.
    pub fn push(&mut self, changed: Vec<Changed>) {
        self.0.push_back(changed);
    }
}

#[cfg(test)]
impl Discover for Changes {
    fn changed(&mut self) -> Waiting<'_, io::Result<Vec<Changed>>> {
        match self.0.pop_front() {
            Some(changed) => Box::pin(async { Ok(changed) }),
            None => Box::pin(std::future::pending()),
        }
    }
}
