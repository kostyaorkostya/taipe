//! The handover between the backup server and the ingest worker as files:
//! batches in `incoming/`, which the backup server writes, and outcomes in
//! `logs/.outcomes/`, which the ingest worker writes.

use std::fs;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use hex::FromHex;
use serde::Serialize;
use serde::de::DeserializeOwned;
use taipe_core::log::{StorageError, TopicId};
use taipe_core::registry::OperationId;
use taipe_roles::handover::{Batch, Batches, Handed, Handover, Outcome};
use taipe_sqlite::Trees;

const FINISH: &str = "finish";

/// Both sides of the handover under one data directory.
pub struct DirectoryHandover {
    incoming: PathBuf,
    outcomes: PathBuf,
}

impl DirectoryHandover {
    #[must_use]
    pub fn new(data: &Path) -> Self {
        let trees = Trees::of(data);
        Self {
            incoming: trees.incoming,
            outcomes: trees.logs.join(".outcomes"),
        }
    }

    fn batch_name(operation: OperationId, topic: TopicId, number: u64) -> String {
        format!(
            "{}-{}-{number:016x}",
            hex::encode(operation.0),
            hex::encode(topic.0)
        )
    }

    fn finish_name(operation: OperationId) -> String {
        format!("{}-{FINISH}", hex::encode(operation.0))
    }

    fn outcome_name(operation: OperationId, topic: Option<TopicId>) -> String {
        match topic {
            Some(topic) => format!("{}-{}", hex::encode(operation.0), hex::encode(topic.0)),
            None => Self::finish_name(operation),
        }
    }

    fn name(handed: Handed) -> String {
        match handed {
            Handed::Batch {
                operation,
                topic,
                number,
            } => Self::batch_name(operation, topic, number),
            Handed::Finish { operation } => Self::finish_name(operation),
        }
    }

    /// Returns what the file named `name` in `incoming/` hands over, or
    /// `None` for a name the handover does not make, such as a staging one.
    fn handed(name: &str) -> Option<Handed> {
        let mut parts = name.split('-');
        let operation = OperationId(<[u8; 16]>::from_hex(parts.next()?).ok()?);
        let handed = match (parts.next()?, parts.next()) {
            (FINISH, None) => Handed::Finish { operation },
            (topic, Some(number)) if number.len() == 16 => Handed::Batch {
                operation,
                topic: TopicId(<[u8; 16]>::from_hex(topic).ok()?),
                number: u64::from_str_radix(number, 16).ok()?,
            },
            _ => return None,
        };
        parts.next().is_none().then_some(handed)
    }

    /// Returns the operation an outcome's file name `name` names.
    fn outcome_operation(name: &str) -> Option<OperationId> {
        let (operation, _) = name.split_once('-')?;
        <[u8; 16]>::from_hex(operation).ok().map(OperationId)
    }

    /// Returns the names of the files in `dir`, none if it is missing.
    fn names(dir: &Path) -> Result<Vec<String>, StorageError> {
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(failed(dir, &error)),
        };
        let mut names = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| failed(dir, &error))?;
            if let Ok(name) = entry.file_name().into_string() {
                names.push(name);
            }
        }
        names.sort_unstable();
        Ok(names)
    }

    /// Writes `value` whole as `dir/name`, under a staging name first.
    fn write(dir: &Path, name: &str, value: &impl Serialize) -> Result<(), StorageError> {
        let bytes = postcard::to_allocvec(value).map_err(StorageError::new)?;
        fs::create_dir_all(dir).map_err(|error| failed(dir, &error))?;
        let staging = dir.join(format!(".{name}"));
        let path = dir.join(name);
        let mut file = fs::File::create(&staging).map_err(|error| failed(&staging, &error))?;
        file.write_all(&bytes)
            .and_then(|()| file.sync_all())
            .map_err(|error| failed(&staging, &error))?;
        fs::rename(&staging, &path).map_err(|error| failed(&path, &error))?;
        fs::File::open(dir)
            .and_then(|dir| dir.sync_all())
            .map_err(|error| failed(dir, &error))
    }

    /// Reads the value in `path`, or `None` if there is none.
    fn read<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, StorageError> {
        match fs::read(path) {
            Ok(bytes) => postcard::from_bytes(&bytes)
                .map(Some)
                .map_err(|error| failed(path, &error)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(failed(path, &error)),
        }
    }

    fn remove(path: &Path) -> Result<(), StorageError> {
        match fs::remove_file(path) {
            Err(error) if error.kind() != ErrorKind::NotFound => Err(failed(path, &error)),
            _ => Ok(()),
        }
    }

    fn outcome_of(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError> {
        Self::read(&self.outcomes.join(Self::outcome_name(operation, topic)))
    }
}

fn failed(path: &Path, error: &dyn std::fmt::Display) -> StorageError {
    StorageError::new(format!("{}: {error}", path.display()))
}

impl Handover for DirectoryHandover {
    fn put(&mut self, batch: &Batch) -> Result<(), StorageError> {
        let name = Self::batch_name(batch.operation, batch.topic, batch.number);
        Self::write(&self.incoming, &name, batch)
    }

    fn put_finish(&mut self, operation: OperationId) -> Result<(), StorageError> {
        Self::write(&self.incoming, &Self::finish_name(operation), &())
    }

    fn waiting(&self) -> Result<u64, StorageError> {
        let mut waiting = 0;
        for name in Self::names(&self.incoming)? {
            let path = self.incoming.join(name);
            match fs::metadata(&path) {
                Ok(metadata) => waiting += metadata.len(),
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(failed(&path, &error)),
            }
        }
        Ok(waiting)
    }

    fn outcome(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError> {
        self.outcome_of(operation, topic)
    }

    fn remove(
        &mut self,
        operation: OperationId,
        topic: TopicId,
        upto: u64,
    ) -> Result<(), StorageError> {
        for name in Self::names(&self.incoming)? {
            let removed = match Self::handed(&name) {
                Some(Handed::Batch {
                    operation: of,
                    topic: from,
                    number,
                }) => of != operation || (from == topic && number <= upto),
                Some(Handed::Finish { operation: of }) => of != operation,
                None => false,
            };
            if removed {
                Self::remove(&self.incoming.join(name))?;
            }
        }
        Ok(())
    }

    fn clear(&mut self) -> Result<(), StorageError> {
        for name in Self::names(&self.incoming)? {
            Self::remove(&self.incoming.join(name))?;
        }
        Ok(())
    }
}

impl Batches for DirectoryHandover {
    fn list(&self) -> Result<Vec<Handed>, StorageError> {
        let mut handed: Vec<_> = Self::names(&self.incoming)?
            .iter()
            .filter_map(|name| Self::handed(name))
            .collect();
        handed.sort_unstable();
        Ok(handed)
    }

    fn read(&self, handed: Handed) -> Result<Option<Batch>, StorageError> {
        match handed {
            Handed::Batch { .. } => Self::read(&self.incoming.join(Self::name(handed))),
            Handed::Finish { .. } => Ok(None),
        }
    }

    fn outcome(
        &self,
        operation: OperationId,
        topic: Option<TopicId>,
    ) -> Result<Option<Outcome>, StorageError> {
        self.outcome_of(operation, topic)
    }

    fn record(
        &mut self,
        operation: OperationId,
        topic: Option<TopicId>,
        outcome: &Outcome,
    ) -> Result<(), StorageError> {
        Self::write(
            &self.outcomes,
            &Self::outcome_name(operation, topic),
            outcome,
        )
    }

    fn remove_outcomes(&mut self, keep: Option<OperationId>) -> Result<(), StorageError> {
        for name in Self::names(&self.outcomes)? {
            if name.starts_with('.') || Self::outcome_operation(&name) != keep {
                Self::remove(&self.outcomes.join(name))?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use taipe_core::log::{End, Lsn};

    use super::*;

    const OPERATION: OperationId = OperationId([7; 16]);
    const OTHER_OPERATION: OperationId = OperationId([8; 16]);
    const TOPIC: TopicId = TopicId([1; 16]);
    const OTHER: TopicId = TopicId([2; 16]);

    fn batch(operation: OperationId, topic: TopicId, number: u64) -> Batch {
        Batch {
            operation,
            topic,
            number,
            after: End {
                lsn: Lsn(number),
                topic_chain: topic.seed(),
            },
            dictionary: None,
            entries: Vec::new(),
            end: None,
        }
    }

    fn handover() -> (tempfile::TempDir, DirectoryHandover) {
        let data = tempfile::TempDir::new().unwrap();
        Trees::of(data.path()).create().unwrap();
        let handover = DirectoryHandover::new(data.path());
        (data, handover)
    }

    fn numbered(operation: OperationId, topic: TopicId, number: u64) -> Handed {
        Handed::Batch {
            operation,
            topic,
            number,
        }
    }

    #[test]
    fn batches_are_listed_in_order_and_read_back_whole() {
        let (data, mut handover) = handover();
        for (topic, number) in [(OTHER, 0), (TOPIC, 17), (TOPIC, 2)] {
            handover.put(&batch(OPERATION, topic, number)).unwrap();
        }
        handover.put_finish(OPERATION).unwrap();
        let incoming = data.path().join("incoming");
        fs::write(incoming.join(".staging"), b"half").unwrap();
        fs::write(incoming.join("stray"), b"").unwrap();
        let listed = handover.list().unwrap();
        assert_eq!(
            listed,
            [
                numbered(OPERATION, TOPIC, 2),
                numbered(OPERATION, TOPIC, 17),
                numbered(OPERATION, OTHER, 0),
                Handed::Finish {
                    operation: OPERATION
                },
            ]
        );
        assert_eq!(
            handover.read(listed[1]).unwrap(),
            Some(batch(OPERATION, TOPIC, 17))
        );
        assert_eq!(handover.read(listed[3]).unwrap(), None);
        assert_eq!(handover.read(numbered(OPERATION, TOPIC, 3)).unwrap(), None);
        let name = format!("{}-{}-0000000000000011", "07".repeat(16), "01".repeat(16));
        assert!(incoming.join(name).exists());
        let sizes: u64 = fs::read_dir(&incoming)
            .unwrap()
            .map(|entry| entry.unwrap().metadata().unwrap().len())
            .sum();
        assert_eq!(handover.waiting().unwrap(), sizes);

        handover.clear().unwrap();
        assert_eq!(handover.waiting().unwrap(), 0);
        assert_eq!(fs::read_dir(&incoming).unwrap().count(), 0);
    }

    #[test]
    fn removing_takes_the_batches_stored_and_those_of_other_operations() {
        let (_data, mut handover) = handover();
        for (operation, topic, number) in [
            (OPERATION, TOPIC, 0),
            (OPERATION, TOPIC, 1),
            (OPERATION, TOPIC, 2),
            (OPERATION, OTHER, 0),
            (OTHER_OPERATION, TOPIC, 0),
        ] {
            handover.put(&batch(operation, topic, number)).unwrap();
        }
        handover.put_finish(OPERATION).unwrap();
        handover.put_finish(OTHER_OPERATION).unwrap();
        Handover::remove(&mut handover, OPERATION, TOPIC, 1).unwrap();
        assert_eq!(
            handover.list().unwrap(),
            [
                numbered(OPERATION, TOPIC, 2),
                numbered(OPERATION, OTHER, 0),
                Handed::Finish {
                    operation: OPERATION
                },
            ]
        );
    }

    #[test]
    fn outcomes_replace_the_one_before_and_go_with_their_operation() {
        let (data, mut handover) = handover();
        assert_eq!(
            Batches::outcome(&handover, OPERATION, Some(TOPIC)).unwrap(),
            None
        );
        for number in [0, 1] {
            handover
                .record(
                    OPERATION,
                    Some(TOPIC),
                    &Outcome::Stored { number, end: None },
                )
                .unwrap();
        }
        handover
            .record(OPERATION, None, &Outcome::Finished)
            .unwrap();
        handover
            .record(
                OTHER_OPERATION,
                Some(OTHER),
                &Outcome::Stored {
                    number: 5,
                    end: None,
                },
            )
            .unwrap();
        assert_eq!(
            Handover::outcome(&handover, OPERATION, Some(TOPIC)).unwrap(),
            Some(Outcome::Stored {
                number: 1,
                end: None
            })
        );
        assert_eq!(
            Handover::outcome(&handover, OPERATION, None).unwrap(),
            Some(Outcome::Finished)
        );
        let outcomes = data.path().join("logs/.outcomes");
        fs::write(outcomes.join(".staging"), b"").unwrap();
        fs::write(outcomes.join("stray"), b"").unwrap();
        handover.remove_outcomes(Some(OPERATION)).unwrap();
        assert_eq!(
            Batches::outcome(&handover, OTHER_OPERATION, Some(OTHER)).unwrap(),
            None
        );
        assert_eq!(fs::read_dir(&outcomes).unwrap().count(), 2);
        handover.remove_outcomes(None).unwrap();
        assert_eq!(fs::read_dir(&outcomes).unwrap().count(), 0);

        let name = DirectoryHandover::outcome_name(OPERATION, None);
        fs::write(outcomes.join(name), b"\xff").unwrap();
        assert!(Handover::outcome(&handover, OPERATION, None).is_err());
    }

    #[test]
    fn only_names_the_handover_makes_are_taken_for_its_own() {
        let operation = "07".repeat(16);
        let topic = "01".repeat(16);
        for name in [
            String::new(),
            "finish".to_owned(),
            operation.clone(),
            format!("{operation}-finish-0"),
            format!("{operation}-{topic}"),
            format!("{operation}-{topic}-1"),
            format!("{operation}-{topic}-000000000000000g"),
            format!("{operation}-{topic}-0000000000000001-0"),
            format!("{operation}-xx-0000000000000001"),
            format!("zz-{topic}-0000000000000001"),
        ] {
            assert_eq!(DirectoryHandover::handed(&name), None, "{name}");
        }
        assert_eq!(DirectoryHandover::outcome_operation("stray"), None);
    }
}
