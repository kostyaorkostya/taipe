use taipe_core::registry::OperationId;
use taipe_proto::admin::v1::End;
use taipe_proto::backup::v1::{
    self, BackupClientMessage, BackupServerMessage, Record, backup_client_message, backup_request,
    backup_response, backup_server_message, record,
};

use super::record::{self as framing, Receiving};
use super::{BackupAnswer, BackupRequest, Failure};
use crate::admin::{Error, Reason, Violation, Wire};
use crate::message::{self, MessageReader, write_message};

/// The server's end of one backup connection, which reads a request only
/// once the one before is answered, and a store's records while that store
/// waits for its answer.
pub struct BackupServer {
    reader: MessageReader,
    out: Vec<u8>,
    max_record: u64,
    last_id: Option<u64>,
    /// The request handed out and not yet answered.
    pending: Option<Pending>,
    receiving: Option<Receiving>,
    closing: Option<Reason>,
    client_ended: bool,
    ended: bool,
}

#[derive(Clone, Copy, Debug)]
struct Pending {
    id: u64,
    kind: Kind,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Read,
    /// A store whose section end has not arrived.
    Storing,
    Other,
}

/// Answers the request it came with, once.
#[must_use]
#[derive(Debug)]
pub struct Reply {
    id: u64,
}

impl BackupServer {
    /// Serves a connection whose records are at most `max_record` bytes
    /// encoded.
    #[must_use]
    pub fn new(max_record: u64) -> Self {
        Self {
            reader: MessageReader::new(),
            out: Vec::new(),
            max_record,
            last_id: None,
            pending: None,
            receiving: None,
            closing: None,
            client_ended: false,
            ended: false,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        if !self.ended && !self.client_ended {
            self.reader.push(bytes);
        }
    }

    /// Takes what is to be sent to the client.
    pub fn drain_output(&mut self, out: &mut Vec<u8>) {
        if out.is_empty() {
            std::mem::swap(out, &mut self.out);
        } else {
            out.append(&mut self.out);
        }
    }

    /// Returns whether the server sent its last message, or the stream was
    /// cut short; the connection can close once the output is drained.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.ended
    }

    /// Returns whether bytes pushed now would be read: while no request
    /// waits for its answer, or a store waits for its records.
    #[must_use]
    pub fn wants_input(&self) -> bool {
        !self.ended
            && !self.client_ended
            && self.closing.is_none()
            && self
                .pending
                .is_none_or(|pending| pending.kind == Kind::Storing)
    }

    /// Returns the next request that has arrived, with the operation it
    /// names, once the one before is answered.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Message`] or [`Error::Violation`] if the client broke
    /// the protocol; the server has then queued its `End`.
    pub fn next_request(&mut self) -> Result<Option<(OperationId, BackupRequest, Reply)>, Error> {
        while self.wants_input() && self.pending.is_none() {
            let Some(message) = self.next_message()? else {
                return Ok(None);
            };
            let handed = match message {
                backup_client_message::Body::Request(request) => self.request(request),
                backup_client_message::Body::End(_) => {
                    self.client_ended = true;
                    self.close(Reason::Done);
                    Ok(None)
                }
                backup_client_message::Body::Record(_) | backup_client_message::Body::Data(_) => {
                    Err(Violation::RecordOutOfPlace)
                }
            };
            match handed {
                Ok(Some(handed)) => return Ok(Some(handed)),
                Ok(None) => {}
                Err(violation) => return Err(self.violated(violation.into())),
            }
        }
        Ok(None)
    }

    /// Returns the next record of the store waiting for its answer: an
    /// entry, a dictionary, or last the section's end.
    ///
    /// # Errors
    ///
    /// As for [`next_request`](Self::next_request).
    pub fn next_record(&mut self) -> Result<Option<Record>, Error> {
        while self.wants_input() && self.storing() {
            let Some(message) = self.next_message()? else {
                return Ok(None);
            };
            match self.store(message) {
                Ok(Some(record)) => return Ok(Some(record)),
                Ok(None) => {}
                Err(error) => return Err(self.violated(error)),
            }
        }
        Ok(None)
    }

    fn storing(&self) -> bool {
        self.pending
            .is_some_and(|pending| pending.kind == Kind::Storing)
    }

    fn next_message(&mut self) -> Result<Option<backup_client_message::Body>, Error> {
        match self.reader.next_message::<BackupClientMessage>() {
            Ok(Some(message)) => match message.body {
                Some(body) => Ok(Some(body)),
                None => Err(self.violated(Violation::UnknownBody.into())),
            },
            Ok(None) => Ok(None),
            Err(error) => Err(self.violated(error.into())),
        }
    }

    fn store(&mut self, message: backup_client_message::Body) -> Result<Option<Record>, Error> {
        match (message, self.receiving.as_mut()) {
            (backup_client_message::Body::Record(header), None) => {
                self.receiving = Some(Receiving::start(header.length, self.max_record)?);
            }
            (backup_client_message::Body::Data(data), Some(receiving)) => {
                receiving.push(&data.data)?;
            }
            (backup_client_message::Body::Data(_), None) => {
                return Err(Violation::DataOutsideRecord.into());
            }
            (backup_client_message::Body::End(_), None) => {
                self.client_ended = true;
                self.close(Reason::Done);
                return Ok(None);
            }
            _ => return Err(Violation::RecordOutOfPlace.into()),
        }
        if !self.receiving.as_ref().is_some_and(Receiving::is_whole) {
            return Ok(None);
        }
        let record = self.receiving.take().expect("whole").record()?;
        match record.body {
            Some(record::Body::Entry(_) | record::Body::Dictionary(_)) => {}
            Some(record::Body::SectionEnd(_)) => {
                if let Some(pending) = &mut self.pending {
                    pending.kind = Kind::Other;
                }
            }
            _ => return Err(Violation::RecordOutOfPlace.into()),
        }
        Ok(Some(record))
    }

    /// Sends `record` as one the read waiting for its answer yields.
    ///
    /// # Errors
    ///
    /// Returns [`message::Error::TooLarge`] if `record` does not fit the
    /// messages that carry it, and sends nothing then.
    pub fn send_record(&mut self, record: &Record) -> Result<(), message::Error> {
        if self.ended
            || self
                .pending
                .is_none_or(|pending| pending.kind != Kind::Read)
        {
            return Ok(());
        }
        let before = self.out.len();
        let written = framing::write(
            &mut self.out,
            record,
            |header| BackupServerMessage {
                body: Some(backup_server_message::Body::Record(header)),
            },
            |data| BackupServerMessage {
                body: Some(backup_server_message::Body::Data(data)),
            },
        );
        if written.is_err() {
            self.out.truncate(before);
        }
        written
    }

    /// Reads the end of the client's stream.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Truncated`] if the client sent no `End`.
    pub fn eof(&mut self) -> Result<(), Error> {
        if self.ended || self.client_ended {
            return Ok(());
        }
        self.ended = true;
        Err(Error::Truncated)
    }

    /// Stops reading requests, and ends the connection with `reason` once
    /// the request handed out is answered.
    pub fn close(&mut self, reason: Reason) {
        self.closing.get_or_insert(reason);
        self.end_if_done();
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "taking the reply lets each request be answered once"
    )]
    pub fn answer(&mut self, reply: Reply, answer: Result<BackupAnswer, Failure>) {
        if self.pending.is_none_or(|pending| pending.id != reply.id) {
            return;
        }
        self.pending = None;
        self.receiving = None;
        let body = match answer {
            Ok(answer) => answer.into_wire(),
            Err(failure) => backup_response::Body::Failure(failure.into()),
        };
        self.respond(reply.id, body);
        self.end_if_done();
    }

    fn request(
        &mut self,
        request: v1::BackupRequest,
    ) -> Result<Option<(OperationId, BackupRequest, Reply)>, Violation> {
        let id = request.id;
        if let Some(last) = self.last_id.filter(|&last| id <= last) {
            return Err(Violation::IdNotIncreasing { id, last });
        }
        self.last_id = Some(id);
        let kind = match request.body {
            Some(backup_request::Body::ReadSection(_)) => Kind::Read,
            Some(backup_request::Body::StoreSection(_)) => Kind::Storing,
            _ => Kind::Other,
        };
        let operation = Wire::from_wire(request.operation).map(OperationId);
        let refused = match (operation, request.body.map(BackupRequest::from_wire)) {
            (Ok(operation), Some(Ok(request))) => {
                self.pending = Some(Pending { id, kind });
                return Ok(Some((operation, request, Reply { id })));
            }
            (_, None) => Failure::Unsupported,
            (Err(violation), _) | (_, Some(Err(violation))) => {
                Failure::Invalid(violation.to_string())
            }
        };
        self.respond(id, backup_response::Body::Failure(refused.into()));
        Ok(None)
    }

    fn respond(&mut self, id: u64, body: backup_response::Body) {
        self.send(backup_server_message::Body::Response(v1::BackupResponse {
            id,
            body: Some(body),
        }));
    }

    fn end_if_done(&mut self) {
        if let Some(reason) = self.closing
            && self.pending.is_none()
        {
            self.end(reason);
        }
    }

    fn violated(&mut self, error: Error) -> Error {
        self.pending = None;
        self.receiving = None;
        self.end(Reason::Protocol);
        error
    }

    fn end(&mut self, reason: Reason) {
        if !self.ended {
            self.send(backup_server_message::Body::End(End::from(reason)));
            self.ended = true;
        }
    }

    fn send(&mut self, body: backup_server_message::Body) {
        if self.ended {
            return;
        }
        write_message(&mut self.out, &BackupServerMessage { body: Some(body) })
            .expect("responses and ends are smaller than the cap");
    }
}
