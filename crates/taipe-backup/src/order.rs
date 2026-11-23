use taipe_proto::backup::v1::{Record, Section, header, record};

/// The kind of file the records make.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Backup,
    ArchiveFile,
}

impl Kind {
    pub const VERSION: u32 = 1;

    #[must_use]
    pub fn header(self) -> Record {
        let kind = match self {
            Self::Backup => header::Kind::Backup,
            Self::ArchiveFile => header::Kind::ArchiveFile,
        };
        Record {
            body: Some(record::Body::Header(taipe_proto::backup::v1::Header {
                kind: kind.into(),
                version: Self::VERSION,
            })),
        }
    }
}

/// Why records are not in the order a file holds them.
#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum OrderError {
    #[error("a record has no body this build knows")]
    UnknownBody,
    #[error("the file does not start with a header")]
    NoHeader,
    #[error("the header names a kind of file or a version this build does not know")]
    UnknownHeader,
    #[error("a {0} is out of place")]
    OutOfPlace(&'static str),
    #[error("audit record {seq} does not follow audit record {last}")]
    AuditSeq { seq: u64, last: u64 },
    #[error("a section is not after the section before it in topic order")]
    TopicOrder,
    #[error("a section's end does not repeat its start")]
    SectionEnd,
    #[error("the trailer counts {counted} records, but {read} came before it")]
    TrailerCount { counted: u64, read: u64 },
    #[error("the file has no trailer, so it was cut short")]
    NoTrailer,
}

/// Where a file is in the order of its records: a header; for a backup, its
/// audit records in `seq` order from 1; its sections, a backup's in topic id
/// order and an archive file's one, each a start, entries and dictionaries,
/// and an end repeating the start; and a trailer counting the records before
/// it.
#[derive(Clone, Debug, Default)]
pub struct Order {
    kind: Option<Kind>,
    state: State,
    records: u64,
    audited: u64,
    sections: u64,
    last_topic: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Default)]
enum State {
    #[default]
    Start,
    Between,
    InSection(Section),
    Done,
}

impl Order {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the records taken so far.
    #[must_use]
    pub fn records(&self) -> u64 {
        self.records
    }

    /// Takes `record` as the next of the file.
    ///
    /// # Errors
    ///
    /// Returns the [`OrderError`] of a record that cannot come next, and
    /// takes nothing.
    pub fn push(&mut self, record: &Record) -> Result<(), OrderError> {
        let body = record.body.as_ref().ok_or(OrderError::UnknownBody)?;
        let unchanged = matches!(
            (&self.state, body),
            (
                State::InSection(_),
                record::Body::Entry(_) | record::Body::Dictionary(_)
            )
        );
        if !unchanged {
            self.state = self.next(self.state.clone(), body)?;
        }
        self.records += 1;
        Ok(())
    }

    fn next(&mut self, state: State, body: &record::Body) -> Result<State, OrderError> {
        use record::Body;
        match (state, body) {
            (State::Start, Body::Header(header)) => {
                let kind = match header::Kind::try_from(header.kind) {
                    Ok(header::Kind::Backup) => Kind::Backup,
                    Ok(header::Kind::ArchiveFile) => Kind::ArchiveFile,
                    _ => return Err(OrderError::UnknownHeader),
                };
                if header.version != Kind::VERSION {
                    return Err(OrderError::UnknownHeader);
                }
                self.kind = Some(kind);
                Ok(State::Between)
            }
            (State::Start, _) => Err(OrderError::NoHeader),
            (State::Between, Body::AuditRecord(audited))
                if self.kind == Some(Kind::Backup) && self.sections == 0 =>
            {
                if audited.seq != self.audited + 1 {
                    return Err(OrderError::AuditSeq {
                        seq: audited.seq,
                        last: self.audited,
                    });
                }
                self.audited = audited.seq;
                Ok(State::Between)
            }
            (State::Between, Body::SectionStart(start))
                if self.kind == Some(Kind::Backup) || self.sections == 0 =>
            {
                if self
                    .last_topic
                    .as_ref()
                    .is_some_and(|last| last.as_slice() >= &start.topic[..])
                {
                    return Err(OrderError::TopicOrder);
                }
                self.last_topic = Some(start.topic.to_vec());
                self.sections += 1;
                Ok(State::InSection(start.clone()))
            }
            (State::InSection(start), Body::Entry(_) | Body::Dictionary(_)) => {
                Ok(State::InSection(start))
            }
            (State::InSection(start), Body::SectionEnd(end)) => {
                if *end != start {
                    return Err(OrderError::SectionEnd);
                }
                Ok(State::Between)
            }
            (State::Between, Body::Trailer(trailer))
                if self.kind == Some(Kind::Backup) || self.sections == 1 =>
            {
                if trailer.records != self.records {
                    return Err(OrderError::TrailerCount {
                        counted: trailer.records,
                        read: self.records,
                    });
                }
                Ok(State::Done)
            }
            (_, body) => Err(OrderError::OutOfPlace(Self::name(body))),
        }
    }

    fn name(body: &record::Body) -> &'static str {
        match body {
            record::Body::Header(_) => "header",
            record::Body::AuditRecord(_) => "audit record",
            record::Body::SectionStart(_) => "section start",
            record::Body::Entry(_) => "entry",
            record::Body::Dictionary(_) => "dictionary",
            record::Body::SectionEnd(_) => "section end",
            record::Body::Trailer(_) => "trailer",
        }
    }

    /// Returns whether the trailer has been taken.
    #[must_use]
    pub fn is_done(&self) -> bool {
        matches!(self.state, State::Done)
    }

    /// Checks that the file ends here.
    ///
    /// # Errors
    ///
    /// Returns [`OrderError::NoTrailer`] unless the trailer has been taken.
    pub fn finish(&self) -> Result<(), OrderError> {
        if self.is_done() {
            Ok(())
        } else {
            Err(OrderError::NoTrailer)
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use taipe_proto::admin::v1::{AuditRecord, LogEnd};
    use taipe_proto::backup::v1::{Dictionary, Entry, Header, Trailer};

    use super::*;

    fn section(topic: u8, lsn: u64) -> Section {
        Section {
            topic: Bytes::from(vec![topic; 16]),
            end: Some(LogEnd {
                lsn,
                topic_chain: Bytes::from(vec![0; 32]),
            }),
        }
    }

    fn audit(seq: u64) -> Record {
        Record::from(record::Body::AuditRecord(AuditRecord {
            seq,
            ..AuditRecord::default()
        }))
    }

    fn start(topic: u8) -> Record {
        Record::from(record::Body::SectionStart(section(topic, 1)))
    }

    fn end(topic: u8, lsn: u64) -> Record {
        Record::from(record::Body::SectionEnd(section(topic, lsn)))
    }

    fn trailer(records: u64) -> Record {
        Record::from(record::Body::Trailer(Trailer { records }))
    }

    /// Takes `records` after a header of `kind`, returning the error of the
    /// first refused.
    fn after_header(kind: Kind, records: &[Record]) -> Result<Order, OrderError> {
        let mut order = Order::new();
        order.push(&kind.header())?;
        for record in records {
            order.push(record)?;
        }
        Ok(order)
    }

    #[test]
    fn a_file_starts_with_a_header_of_a_known_kind_and_version() {
        let mut order = Order::new();
        assert_eq!(order.push(&start(1)), Err(OrderError::NoHeader));
        assert_eq!(
            order.push(&Record { body: None }),
            Err(OrderError::UnknownBody)
        );
        for header in [
            Header {
                kind: 0,
                version: 1,
            },
            Header {
                kind: 1,
                version: 2,
            },
        ] {
            assert_eq!(
                order.push(&Record::from(record::Body::Header(header))),
                Err(OrderError::UnknownHeader)
            );
        }
        assert_eq!(order.records(), 0);
        order.push(&Kind::Backup.header()).unwrap();
        assert_eq!(
            order.push(&Kind::Backup.header()),
            Err(OrderError::OutOfPlace("header"))
        );
    }

    #[test]
    fn audit_records_follow_each_other_from_one_and_precede_the_sections() {
        assert_eq!(
            after_header(Kind::Backup, &[audit(1), audit(3)]).err(),
            Some(OrderError::AuditSeq { seq: 3, last: 1 })
        );
        assert_eq!(
            after_header(Kind::Backup, &[audit(2)]).err(),
            Some(OrderError::AuditSeq { seq: 2, last: 0 })
        );
        assert_eq!(
            after_header(Kind::Backup, &[start(1), end(1, 1), audit(1)]).err(),
            Some(OrderError::OutOfPlace("audit record"))
        );
    }

    #[test]
    fn sections_follow_in_topic_order_and_end_as_they_started() {
        assert_eq!(
            after_header(Kind::Backup, &[start(2), end(2, 1), start(2)]).err(),
            Some(OrderError::TopicOrder)
        );
        assert_eq!(
            after_header(Kind::Backup, &[start(2), end(2, 1), start(1)]).err(),
            Some(OrderError::TopicOrder)
        );
        assert_eq!(
            after_header(Kind::Backup, &[start(1), end(1, 2)]).err(),
            Some(OrderError::SectionEnd)
        );
        assert_eq!(
            after_header(Kind::Backup, &[start(1), start(2)]).err(),
            Some(OrderError::OutOfPlace("section start"))
        );
        for misplaced in [
            Record::from(record::Body::Dictionary(Dictionary::default())),
            Record::from(record::Body::Entry(Entry::default())),
            end(1, 1),
        ] {
            assert!(matches!(
                after_header(Kind::Backup, &[misplaced]),
                Err(OrderError::OutOfPlace(_))
            ));
        }
    }

    #[test]
    fn the_trailer_counts_the_records_before_it_and_ends_the_file() {
        assert_eq!(
            after_header(Kind::Backup, &[audit(1), trailer(3)]).err(),
            Some(OrderError::TrailerCount {
                counted: 3,
                read: 2
            })
        );
        let mut order = after_header(Kind::Backup, &[audit(1)]).unwrap();
        assert_eq!(order.finish(), Err(OrderError::NoTrailer));
        order.push(&trailer(2)).unwrap();
        assert_eq!(order.finish(), Ok(()));
        assert_eq!(
            order.push(&trailer(3)),
            Err(OrderError::OutOfPlace("trailer"))
        );
    }
}
