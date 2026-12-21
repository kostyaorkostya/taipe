#[cfg(test)]
use std::collections::VecDeque;
use std::fs::File;
use std::future::Future;
use std::io;
use std::pin::Pin;

use bytes::Bytes;
use taipe_core::log;

use crate::{FileId, FileKind};

/// What a contract's method returns when its caller must wait: a future on
/// the collector's one thread, boxed so that the contract is object safe.
pub type Waiting<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

pub trait Discover {
    /// Dropping the future before it is ready loses nothing.
    fn changed(&mut self) -> Waiting<'_, io::Result<Vec<Changed>>>;

    /// Forgets what it offered, so that from the next [`Discover::changed`]
    /// it offers every file again, as at its start.
    fn forget(&mut self);
}

#[derive(Debug)]
pub struct Changed {
    pub stream: Bytes,
    pub harness: log::Harness,
    pub kind: FileKind,
    pub file: File,
    pub id: FileId,
}

#[cfg(test)]
#[derive(Debug, Default)]
pub struct Changes(VecDeque<Vec<Changed>>);

#[cfg(test)]
impl Changes {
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

    fn forget(&mut self) {}
}
