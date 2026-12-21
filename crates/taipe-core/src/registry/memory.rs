use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::{
    Audited, BeginError, Change, ChangeError, Operation, Refusal, Registry, RegistryRead,
    RegistryWrite, RestoreRecord,
};
use crate::index::Timestamp;
use crate::log::StorageError;

/// Reference implementation of [`RegistryWrite`]; its readers are
/// [`MemoryRegistryReader`]s.
#[derive(Debug, Default)]
pub struct MemoryRegistry {
    shared: Arc<Mutex<Shared>>,
}

#[derive(Debug, Default)]
struct Shared {
    registry: Registry,
    audit: Vec<Audited>,
    /// Counts the writes, for readers to tell a change.
    version: u64,
}

impl MemoryRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a reader that sees this registry's changes.
    #[must_use]
    pub fn reader(&self) -> MemoryRegistryReader {
        MemoryRegistryReader {
            shared: Arc::clone(&self.shared),
            seen: None,
        }
    }

    fn shared(&self) -> MutexGuard<'_, Shared> {
        self.shared.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl RegistryWrite for MemoryRegistry {
    fn registry(&self) -> Result<Registry, StorageError> {
        Ok(self.shared().registry.clone())
    }

    fn apply_all_by(
        &mut self,
        changes: &[Change],
        at: Timestamp,
        uid: Option<u32>,
    ) -> Result<(), ChangeError> {
        let mut shared = self.shared();
        let mut registry = shared.registry.clone();
        for change in changes {
            registry.check(change)?;
            registry.apply(change);
        }
        if registry.operation().is_some_and(|operation| {
            changes
                .iter()
                .any(|change| operation.is_completed_by(change))
        }) {
            registry.set_operation(None);
        }
        if changes.is_empty() {
            return Ok(());
        }
        shared.registry = registry;
        shared.version += 1;
        let first = shared.audit.len() as u64 + 1;
        let records = (first..).zip(changes).map(|(seq, change)| Audited {
            seq,
            at,
            uid,
            change: change.clone(),
        });
        shared.audit.extend(records);
        Ok(())
    }

    fn audit(&self, after: u64, limit: usize) -> Result<Vec<Audited>, StorageError> {
        Ok(self
            .shared()
            .audit
            .iter()
            .filter(|audited| audited.seq > after)
            .take(limit)
            .cloned()
            .collect())
    }

    fn replay(&mut self, records: &[Audited]) -> Result<u64, ChangeError> {
        let mut shared = self.shared();
        shared.registry.check_replay()?;
        let mut registry = shared.registry.clone();
        let mut last = shared.audit.len() as u64;
        for audited in records {
            if audited.seq != last + 1 {
                return Err(Refusal::OutOfOrder.into());
            }
            registry.check(&audited.change)?;
            registry.apply(&audited.change);
            last = audited.seq;
        }
        if !records.is_empty() {
            shared.registry = registry;
            shared.audit.extend_from_slice(records);
            shared.version += 1;
        }
        Ok(last)
    }

    fn begin(&mut self, operation: Operation) -> Result<(), BeginError> {
        let mut shared = self.shared();
        shared.registry.check_begin(operation)?;
        shared.registry.set_operation(Some(operation));
        if let Operation::Restore { id } = operation {
            shared.registry.set_restore(RestoreRecord {
                id,
                replay_ended: false,
            });
        }
        shared.version += 1;
        Ok(())
    }

    fn end_replay(&mut self) -> Result<u64, StorageError> {
        let mut shared = self.shared();
        let restore = shared
            .registry
            .restore()
            .ok_or_else(|| StorageError::new("no restore has begun"))?;
        if !restore.replay_ended {
            shared.registry.set_restore(RestoreRecord {
                replay_ended: true,
                ..restore
            });
            shared.version += 1;
        }
        Ok(shared.audit.len() as u64)
    }

    fn end_operation(&mut self) -> Result<(), StorageError> {
        let mut shared = self.shared();
        shared.registry.set_operation(None);
        shared.version += 1;
        Ok(())
    }
}

/// Reference implementation of [`RegistryRead`], over a [`MemoryRegistry`].
#[derive(Debug)]
pub struct MemoryRegistryReader {
    shared: Arc<Mutex<Shared>>,
    seen: Option<u64>,
}

impl RegistryRead for MemoryRegistryReader {
    fn refresh(&mut self) -> Result<Option<Registry>, StorageError> {
        let shared = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
        let version = shared.version;
        if self.seen == Some(version) {
            return Ok(None);
        }
        self.seen = Some(version);
        Ok(Some(shared.registry.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::{MemoryRegistry, MemoryRegistryReader};
    use crate::registry::conformance::Registries;
    use crate::registry::{RegistryRead, RegistryWrite};

    struct Memory {
        writer: MemoryRegistry,
        reader: MemoryRegistryReader,
    }

    impl Registries for Memory {
        fn writer(&mut self) -> &mut dyn RegistryWrite {
            &mut self.writer
        }

        fn reader(&mut self) -> &mut dyn RegistryRead {
            &mut self.reader
        }
    }

    fn memory() -> Memory {
        let writer = MemoryRegistry::new();
        let reader = writer.reader();
        Memory { writer, reader }
    }

    crate::registry_conformance!(memory);
}
