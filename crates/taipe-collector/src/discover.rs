#[cfg(test)]
use std::collections::VecDeque;
use std::fmt;
use std::fs::File;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;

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

    /// Forgets what it offered of the file of `stream`, a stream of a file it
    /// offered, and looks at its path again, so that it offers the file as
    /// soon as it finds it there.
    ///
    /// # Panics
    ///
    /// May panic if `stream` is not the stream of a file it offered.
    fn forget_file(&mut self, stream: &[u8]);
}

/// Opens the files beneath a root.
pub trait Open: fmt::Debug {
    /// Opens the regular file at `relative` under the root for reading, and
    /// returns it with its state as opened.
    ///
    /// # Errors
    ///
    /// Returns the error of opening it, which a symlink anywhere on the way
    /// is, and [`io::ErrorKind::InvalidInput`] for a file that is not a
    /// regular one.
    fn open(&self, relative: &Path) -> io::Result<(File, FileId)>;
}

/// Where a file is: the root that opens it and its path under that root.
#[derive(Clone, Debug)]
pub struct FileAt {
    pub root: Rc<dyn Open>,
    pub relative: PathBuf,
}

impl FileAt {
    /// Opens the file that is at the path now.
    ///
    /// # Errors
    ///
    /// As [`Open::open`].
    pub fn open(&self) -> io::Result<(File, FileId)> {
        self.root.open(&self.relative)
    }
}

/// A file discovery found changed, by where it is and its state as found.
#[derive(Debug)]
pub struct Changed {
    pub stream: Bytes,
    pub harness: log::Harness,
    pub kind: FileKind,
    pub at: FileAt,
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

    fn forget_file(&mut self, _: &[u8]) {}
}
