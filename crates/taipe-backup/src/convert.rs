//! Conversions between the records of a file and the core types they hold.

use taipe_core::index::Timestamp;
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
            Kept::Stub {
                prefix,
                suffix,
                chaining_values,
            } => entry::Kept::Stub(backup::Stub {
                prefix,
                suffix,
                chaining_values,
            }),
            Kept::Lost { stored_digest } => entry::Kept::Lost(stored_digest.into_wire()),
        };
        backup::Entry {
            identity: self.stream.identity.0.into_wire(),
            path: self.stream.path,
            harness: self.harness.0,
            generation: self.generation,
            len: self.len,
            digest: self.digest.into_wire(),
            kept: Some(kept),
            redacted: self.redacted,
            stored_ms: self.stored.0,
        }
    }

    fn from_record(entry: backup::Entry) -> Result<Self, Violation> {
        let kept = match entry.kept.ok_or(Violation::Missing("kept"))? {
            entry::Kept::Whole(bytes) => Kept::Whole(bytes),
            entry::Kept::Stub(backup::Stub {
                prefix,
                suffix,
                chaining_values,
            }) => Kept::Stub {
                prefix,
                suffix,
                chaining_values,
            },
            entry::Kept::Lost(stored_digest) => Kept::Lost {
                stored_digest: Wire::from_wire(stored_digest)?,
            },
        };
        Ok(Self {
            stream: StreamId::new(IdentityId(Wire::from_wire(entry.identity)?), entry.path),
            harness: Harness(entry.harness),
            generation: entry.generation,
            len: entry.len,
            digest: Wire::from_wire(entry.digest)?,
            kept,
            redacted: entry.redacted,
            stored: Timestamp(entry.stored_ms),
        })
    }
}

impl Convert for Section {
    type Record = backup::Section;

    fn into_record(self) -> backup::Section {
        self.into_wire()
    }

    fn from_record(section: backup::Section) -> Result<Self, Violation> {
        Self::from_wire(section)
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
