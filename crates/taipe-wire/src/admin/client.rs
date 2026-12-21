use std::collections::VecDeque;

use taipe_proto::admin::v1::{
    self, AdminClientMessage, AdminServerMessage, admin_client_message, admin_response,
    admin_server_message,
};

use super::{AdminAnswer, AdminRequest, Error, Failure, Reason, Violation};
use crate::message::{MessageReader, write_message};

/// The admin CLI's end of one admin connection.
pub struct AdminClient {
    reader: MessageReader,
    out: Vec<u8>,
    next_id: u64,
    pending: VecDeque<(u64, Expected)>,
    finished: bool,
    ended: bool,
}

/// What answer a request may get besides a failure.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Expected {
    Topic,
    Topics,
    Issued,
    Granted,
    Identity,
    Identities,
    Allowances,
    Audit,
    Begun,
    Replayed,
}

#[derive(Debug, thiserror::Error)]
pub enum SendError {
    #[error("the connection has ended")]
    Ended,
    #[error("the request does not fit one message")]
    TooLarge,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Answer {
        id: u64,
        answer: Result<AdminAnswer, Failure>,
    },
    /// The server's last message; requests still unanswered have no answer.
    End(Reason),
}

impl Default for AdminClient {
    fn default() -> Self {
        Self::new()
    }
}

impl AdminClient {
    #[must_use]
    pub fn new() -> Self {
        Self {
            reader: MessageReader::new(),
            out: Vec::new(),
            next_id: 0,
            pending: VecDeque::new(),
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

    /// Sends `request` and returns its id. The server answers requests one
    /// at a time, in order.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::Ended`] once either side has ended, and
    /// [`SendError::TooLarge`] for a request that does not fit one message,
    /// such as one with a name far past the registry's cap. Nothing is sent
    /// then.
    pub fn send(&mut self, request: AdminRequest) -> Result<u64, SendError> {
        if self.finished || self.ended {
            return Err(SendError::Ended);
        }
        let expected = match &request {
            AdminRequest::CreateTopic { .. }
            | AdminRequest::RenameTopic { .. }
            | AdminRequest::DeleteTopic { .. } => Expected::Topic,
            AdminRequest::ListTopics { .. } => Expected::Topics,
            AdminRequest::IssueIdentity { .. } => Expected::Issued,
            AdminRequest::GrantIdentity { .. } => Expected::Granted,
            AdminRequest::Allow { .. }
            | AdminRequest::Disallow { .. }
            | AdminRequest::RevokeIdentity { .. } => Expected::Identity,
            AdminRequest::ListIdentities { .. } => Expected::Identities,
            AdminRequest::ListAllowances { .. } => Expected::Allowances,
            AdminRequest::ReadAudit { .. } => Expected::Audit,
            AdminRequest::BeginBackup
            | AdminRequest::BeginArchiving { .. }
            | AdminRequest::BeginUnarchiving { .. }
            | AdminRequest::BeginRestore => Expected::Begun,
            AdminRequest::CompleteArchiving { .. } | AdminRequest::CompleteUnarchiving => {
                Expected::Topic
            }
            AdminRequest::Replay { .. } | AdminRequest::EndReplay => Expected::Replayed,
        };
        let id = self.next_id;
        let message = AdminClientMessage {
            body: Some(admin_client_message::Body::Request(v1::AdminRequest {
                id,
                body: Some(request.into_wire()),
            })),
        };
        write_message(&mut self.out, &message).map_err(|_| SendError::TooLarge)?;
        self.next_id += 1;
        self.pending.push_back((id, expected));
        Ok(id)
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
        let end = AdminClientMessage {
            body: Some(admin_client_message::Body::End(Reason::Done.into())),
        };
        write_message(&mut self.out, &end).expect("an end is smaller than the cap");
    }

    /// Returns the next message from the server, if it has arrived whole.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Message`] or [`Error::Violation`] if the server broke
    /// the protocol; the connection is then of no further use.
    pub fn next_event(&mut self) -> Result<Option<Event>, Error> {
        if self.ended {
            return Ok(None);
        }
        let event = self
            .reader
            .next_message::<AdminServerMessage>()
            .map_err(Error::from)
            .and_then(|message| {
                message
                    .map(|message| self.receive(message).map_err(Error::from))
                    .transpose()
            });
        if event.is_err() {
            self.ended = true;
        }
        event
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

    fn receive(&mut self, message: AdminServerMessage) -> Result<Event, Violation> {
        match message.body.ok_or(Violation::UnknownBody)? {
            admin_server_message::Body::End(end) => {
                self.ended = true;
                Ok(Event::End(end.into()))
            }
            admin_server_message::Body::Response(response) => self.response(response),
        }
    }

    fn response(&mut self, response: v1::AdminResponse) -> Result<Event, Violation> {
        let id = response.id;
        let Some(&(pending, expected)) = self.pending.front() else {
            return Err(Violation::Unsolicited { id });
        };
        if id != pending {
            return Err(Violation::Unsolicited { id });
        }
        let body = response.body.ok_or(Violation::UnknownBody)?;
        let fits = matches!(
            (expected, &body),
            (_, admin_response::Body::Failure(_))
                | (Expected::Topic, admin_response::Body::Topic(_))
                | (Expected::Topics, admin_response::Body::Topics(_))
                | (Expected::Issued, admin_response::Body::Issued(_))
                | (Expected::Granted, admin_response::Body::Granted(_))
                | (Expected::Identity, admin_response::Body::Identity(_))
                | (Expected::Identities, admin_response::Body::Identities(_))
                | (Expected::Allowances, admin_response::Body::Allowances(_))
                | (Expected::Audit, admin_response::Body::Audit(_))
                | (Expected::Begun, admin_response::Body::Begun(_))
                | (Expected::Replayed, admin_response::Body::Replayed(_))
        );
        if !fits {
            return Err(Violation::WrongKind { id });
        }
        let answer = AdminAnswer::from_wire(body)?;
        self.pending.pop_front();
        Ok(Event::Answer { id, answer })
    }
}
