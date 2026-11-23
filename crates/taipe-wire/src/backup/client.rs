use std::collections::VecDeque;

use prost::Message;

use taipe_core::log::Lsn;
use taipe_core::registry::OperationId;
use taipe_proto::admin::v1::End;
use taipe_proto::backup::v1::{
    self, BackupClientMessage, BackupServerMessage, Record, backup_client_message, backup_response,
    backup_server_message, record,
};

use super::record::{self as framing, Receiving};
use super::{BackupAnswer, BackupRequest, Failure};
use crate::admin::{Error, Reason, SendError, Violation, Wire};
use crate::message::write_message;

/// The admin CLI's end of one backup connection.
pub struct BackupClient {
    reader: crate::message::MessageReader,
    out: Vec<u8>,
    max_record: u64,
    next_id: u64,
    pending: VecDeque<(u64, Expected)>,
    receiving: Option<Receiving>,
    /// Whether a store's records are being sent, its section's end not yet.
    storing: bool,
    finished: bool,
    ended: bool,
}

/// What answer a request may get besides a failure.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Expected {
    End,
    Read,
    Stored,
    Finished,
}

#[derive(Debug, PartialEq)]
pub enum Event {
    /// A record the read `id` yields, before its answer.
    Record { id: u64, record: Record },
    Answer {
        id: u64,
        answer: Result<BackupAnswer, Failure>,
    },
    /// The server's last message; requests still unanswered have no answer.
    End(Reason),
}

impl BackupClient {
    /// Opens a connection whose records are at most `max_record` bytes
    /// encoded.
    #[must_use]
    pub fn new(max_record: u64) -> Self {
        Self {
            reader: crate::message::MessageReader::new(),
            out: Vec::new(),
            max_record,
            next_id: 0,
            pending: VecDeque::new(),
            receiving: None,
            storing: false,
            finished: false,
            ended: false,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        if !self.ended {
            self.reader.push(bytes);
        }
    }

    /// Takes what is to be sent to the server.
    pub fn drain_output(&mut self, out: &mut Vec<u8>) {
        if out.is_empty() {
            std::mem::swap(out, &mut self.out);
        } else {
            out.append(&mut self.out);
        }
    }

    /// Returns whether the server's `End` arrived.
    #[must_use]
    pub fn is_ended(&self) -> bool {
        self.ended
    }

    /// Sends `request` for `operation` and returns its id. The server
    /// answers requests one at a time, in order. A store's records follow it
    /// through [`send_record`](Self::send_record).
    ///
    /// # Errors
    ///
    /// Returns [`SendError::Ended`] once either side has ended or while a
    /// store's records are being sent, and nothing is sent then.
    pub fn send(
        &mut self,
        operation: OperationId,
        request: BackupRequest,
    ) -> Result<u64, SendError> {
        if self.finished || self.ended || self.storing {
            return Err(SendError::Ended);
        }
        let expected = match &request {
            BackupRequest::ReadEnd { .. } => Expected::End,
            BackupRequest::ReadSection { .. } => Expected::Read,
            BackupRequest::StoreSection { .. } => Expected::Stored,
            BackupRequest::FinishRestore => Expected::Finished,
        };
        let id = self.next_id;
        let message = BackupClientMessage {
            body: Some(backup_client_message::Body::Request(
                request.into_wire(id, operation),
            )),
        };
        write_message(&mut self.out, &message).map_err(|_| SendError::TooLarge)?;
        self.next_id += 1;
        self.storing = expected == Expected::Stored;
        self.pending.push_back((id, expected));
        Ok(id)
    }

    /// Sends `record`, an entry, a dictionary or last the section's end, of
    /// the store last sent.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::Ended`] unless a store's records are being sent,
    /// and [`SendError::TooLarge`] for a record past the bound; nothing is
    /// sent then.
    pub fn send_record(&mut self, record: &Record) -> Result<(), SendError> {
        if !self.storing || self.ended {
            return Err(SendError::Ended);
        }
        if record.encoded_len() as u64 > self.max_record {
            return Err(SendError::TooLarge);
        }
        let before = self.out.len();
        let written = framing::write(
            &mut self.out,
            record,
            |header| BackupClientMessage {
                body: Some(backup_client_message::Body::Record(header)),
            },
            |data| BackupClientMessage {
                body: Some(backup_client_message::Body::Data(data)),
            },
        );
        if written.is_err() {
            self.out.truncate(before);
            return Err(SendError::TooLarge);
        }
        if matches!(record.body, Some(record::Body::SectionEnd(_))) {
            self.storing = false;
        }
        Ok(())
    }

    /// Sends the client's `End`; the server answers what it read, then ends
    /// too.
    pub fn finish(&mut self) {
        if !self.finished && !self.ended {
            self.send_end();
            self.finished = true;
        }
    }

    fn send_end(&mut self) {
        let end = BackupClientMessage {
            body: Some(backup_client_message::Body::End(End::from(Reason::Done))),
        };
        write_message(&mut self.out, &end).expect("an end is smaller than the cap");
    }

    /// Returns the next record or answer from the server, if it has arrived
    /// whole.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Message`] or [`Error::Violation`] if the server broke
    /// the protocol; the connection is then of no further use.
    pub fn next_event(&mut self) -> Result<Option<Event>, Error> {
        while !self.ended {
            let message = match self.reader.next_message::<BackupServerMessage>() {
                Ok(Some(message)) => message,
                Ok(None) => return Ok(None),
                Err(error) => return Err(self.broken(error.into())),
            };
            match self.receive(message) {
                Ok(Some(event)) => return Ok(Some(event)),
                Ok(None) => {}
                Err(error) => return Err(self.broken(error)),
            }
        }
        Ok(None)
    }

    /// Reads the end of the server's stream.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Truncated`] if the server sent no `End`.
    pub fn eof(&mut self) -> Result<(), Error> {
        if self.ended {
            Ok(())
        } else {
            self.ended = true;
            Err(Error::Truncated)
        }
    }

    fn broken(&mut self, error: Error) -> Error {
        self.ended = true;
        error
    }

    fn receive(&mut self, message: BackupServerMessage) -> Result<Option<Event>, Error> {
        let body = message.body.ok_or(Violation::UnknownBody)?;
        match (body, self.receiving.as_mut()) {
            (backup_server_message::Body::End(end), None) => {
                self.ended = true;
                Ok(Some(Event::End(end.into())))
            }
            (backup_server_message::Body::Response(response), None) => {
                Ok(Some(self.response(response)?))
            }
            (backup_server_message::Body::Record(header), None) => {
                if self
                    .pending
                    .front()
                    .is_none_or(|&(_, expected)| expected != Expected::Read)
                {
                    return Err(Violation::RecordOutOfPlace.into());
                }
                self.receiving = Some(Receiving::start(header.length, self.max_record)?);
                Ok(None)
            }
            (backup_server_message::Body::Data(data), Some(receiving)) => {
                receiving.push(&data.data)?;
                if !receiving.is_whole() {
                    return Ok(None);
                }
                let record = self.receiving.take().expect("whole").record()?;
                if !matches!(
                    record.body,
                    Some(record::Body::Entry(_) | record::Body::Dictionary(_))
                ) {
                    return Err(Violation::RecordOutOfPlace.into());
                }
                let (id, _) = self.pending.front().copied().expect("a read is pending");
                Ok(Some(Event::Record { id, record }))
            }
            (backup_server_message::Body::Data(_), None) => {
                Err(Violation::DataOutsideRecord.into())
            }
            (_, Some(_)) => Err(Violation::RecordOutOfPlace.into()),
        }
    }

    fn response(&mut self, response: v1::BackupResponse) -> Result<Event, Violation> {
        let id = response.id;
        let Some(&(pending, expected)) = self.pending.front() else {
            return Err(Violation::Unsolicited { id });
        };
        if id != pending {
            return Err(Violation::Unsolicited { id });
        }
        let answer = match (expected, response.body.ok_or(Violation::UnknownBody)?) {
            (_, backup_response::Body::Failure(failure)) => Err(Failure::from(failure)),
            (Expected::End, backup_response::Body::End(end)) => {
                Ok(BackupAnswer::End(Wire::from_wire(end)?))
            }
            (Expected::Read, backup_response::Body::Read(read)) => Ok(BackupAnswer::Read {
                stopped: Lsn(read.stopped),
            }),
            (Expected::Stored, backup_response::Body::Stored(_)) => Ok(BackupAnswer::Stored),
            (Expected::Finished, backup_response::Body::Finished(_)) => Ok(BackupAnswer::Finished),
            _ => return Err(Violation::WrongKind { id }),
        };
        self.pending.pop_front();
        Ok(Event::Answer { id, answer })
    }
}
