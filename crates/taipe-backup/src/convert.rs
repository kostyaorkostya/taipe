//! Conversions between the records of a file and the core types they hold.

use std::ffi::OsString;
use std::os::unix::ffi::{OsStrExt, OsStringExt};

use bytes::Bytes;
use taipe_core::log::section::{self, Section};
use taipe_core::log::{Harness, IdentityId, Kept, StreamId};
use taipe_core::registry::Audited;
use taipe_proto::backup::v1::{self as backup, entry};
use taipe_wire::admin::{Violation, Wire};

/// Converts a core type to the record that holds it, and back. A trait, as
/// `From` cannot join two types foreign to this crate.
pub trait Convert: Sized {
    type Record;

    fn into_record(self) -> Self::Record;

    /// # Errors
    ///
    /// Returns the [`Violation`] of a record that holds no such value.
    fn from_record(record: Self::Record) -> Result<Self, Violation>;
}

impl Convert for section::Entry {
    type Record = backup::Entry;

    fn into_record(self) -> backup::Entry {
        let kept = match self.kept {
            Kept::Whole(bytes) => entry::Kept::Whole(bytes),
            Kept::Stub { prefix, suffix } => entry::Kept::Stub(backup::Stub { prefix, suffix }),
        };
        backup::Entry {
            identity: self.stream.identity.0.into_wire(),
            path: Bytes::copy_from_slice(self.stream.path.as_os_str().as_bytes()),
            harness: self.harness.0,
            generation: self.generation,
            len: self.len,
            digest: self.digest.into_wire(),
            kept: Some(kept),
            redacted: self.redacted,
        }
    }

    fn from_record(entry: backup::Entry) -> Result<Self, Violation> {
        let kept = match entry.kept.ok_or(Violation::Missing("kept"))? {
            entry::Kept::Whole(bytes) => Kept::Whole(bytes),
            entry::Kept::Stub(backup::Stub { prefix, suffix }) => Kept::Stub { prefix, suffix },
        };
        Ok(Self {
            stream: StreamId::new(
                IdentityId(Wire::from_wire(entry.identity)?),
                OsString::from_vec(entry.path.to_vec()),
            ),
            harness: Harness(entry.harness),
            generation: entry.generation,
            len: entry.len,
            digest: Wire::from_wire(entry.digest)?,
            kept,
            redacted: entry.redacted,
        })
    }
}

impl Convert for section::Dictionary {
    type Record = backup::Dictionary;

    fn into_record(self) -> backup::Dictionary {
        backup::Dictionary {
            trained: self.trained,
            bytes: self.bytes,
        }
    }

    fn from_record(dictionary: backup::Dictionary) -> Result<Self, Violation> {
        Ok(Self {
            trained: dictionary.trained,
            bytes: dictionary.bytes,
        })
    }
}

impl Convert for Section {
    type Record = backup::Section;

    fn into_record(self) -> backup::Section {
        backup::Section {
            topic: self.topic.into_wire(),
            end: Some(self.end.into_wire()),
        }
    }

    fn from_record(section: backup::Section) -> Result<Self, Violation> {
        Ok(Self {
            topic: Wire::from_wire(section.topic)?,
            end: Wire::from_required(section.end, "end")?,
        })
    }
}

impl Convert for Audited {
    type Record = taipe_proto::admin::v1::AuditRecord;

    fn into_record(self) -> Self::Record {
        self.into_wire()
    }

    fn from_record(record: Self::Record) -> Result<Self, Violation> {
        Self::from_wire(record)
    }
}
