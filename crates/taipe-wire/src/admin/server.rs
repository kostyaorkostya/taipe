use taipe_proto::admin::v1::{
    self, AdminClientMessage, AdminServerMessage, admin_client_message, admin_response,
    admin_server_message,
};

use super::{AdminAnswer, AdminRequest, Error, Failure, Reason, Violation};
use crate::message::{self, MessageReader, write_message};

/// The server's end of one admin connection, which reads a request only
/// once the one before is answered.
///
/// A request the server cannot carry out as sent, such as one with a key of
/// the wrong length, is answered so without being handed out.
pub struct AdminServer {
    reader: MessageReader,
    out: Vec<u8>,
    last_id: Option<u64>,
    /// The request handed out and not yet answered.
    pending: Option<u64>,
    closing: Option<Reason>,
    client_ended: bool,
    ended: bool,
}

/// Answers the request it came with, once.
#[must_use]
#[derive(Debug)]
pub struct Reply {
    id: u64,
}

impl Default for AdminServer {
    fn default() -> Self {
        Self::new()
    }
}

impl AdminServer {
    #[must_use]
    pub fn new() -> Self {
        Self {
            reader: MessageReader::new(),
            out: Vec::new(),
            last_id: None,
            pending: None,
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

    /// Returns whether bytes pushed now would be read: not while a request
    /// waits for its answer, nor once either side ends.
    #[must_use]
    pub fn wants_input(&self) -> bool {
        !self.ended && !self.client_ended && self.closing.is_none() && self.pending.is_none()
    }

    /// Returns the next request that has arrived, once the one before is
    /// answered.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Message`] or [`Error::Violation`] if the client broke
    /// the protocol; the server has then queued its `End`.
    pub fn next_request(&mut self) -> Result<Option<(AdminRequest, Reply)>, Error> {
        while self.wants_input() {
            let message = match self.reader.next_message::<AdminClientMessage>() {
                Ok(Some(message)) => message,
                Ok(None) => return Ok(None),
                Err(error) => return Err(self.violated(error.into())),
            };
            match self.receive(message) {
                Ok(Some(request)) => return Ok(Some(request)),
                Ok(None) => {}
                Err(violation) => return Err(self.violated(violation.into())),
            }
        }
        Ok(None)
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
    pub fn answer(&mut self, reply: Reply, answer: Result<AdminAnswer, Failure>) {
        if self.pending != Some(reply.id) {
            return;
        }
        self.pending = None;
        let body = match answer {
            Ok(answer) => answer.into_wire(),
            Err(failure) => admin_response::Body::Failure(failure.into()),
        };
        self.respond(reply.id, body);
        self.end_if_done();
    }

    fn receive(
        &mut self,
        message: AdminClientMessage,
    ) -> Result<Option<(AdminRequest, Reply)>, Violation> {
        match message.body {
            None => Err(Violation::UnknownBody),
            Some(admin_client_message::Body::End(_)) => {
                self.client_ended = true;
                self.closing.get_or_insert(Reason::Done);
                self.end_if_done();
                Ok(None)
            }
            Some(admin_client_message::Body::Request(request)) => self.request(request),
        }
    }

    fn request(
        &mut self,
        request: v1::AdminRequest,
    ) -> Result<Option<(AdminRequest, Reply)>, Violation> {
        let id = request.id;
        if let Some(last) = self.last_id.filter(|&last| id <= last) {
            return Err(Violation::IdNotIncreasing { id, last });
        }
        self.last_id = Some(id);
        let refused = match request.body.map(AdminRequest::from_wire) {
            Some(Ok(request)) => {
                self.pending = Some(id);
                return Ok(Some((request, Reply { id })));
            }
            None => Failure::Unsupported,
            Some(Err(violation)) => Failure::Invalid(violation.to_string()),
        };
        self.respond(id, admin_response::Body::Failure(refused.into()));
        Ok(None)
    }

    fn respond(&mut self, id: u64, body: admin_response::Body) {
        let response = |body| {
            admin_server_message::Body::Response(v1::AdminResponse {
                id,
                body: Some(body),
            })
        };
        if self.try_send(response(body)).is_err() {
            // Pages are sized to fit a message; one that does not is a bug,
            // and the client is told the request failed.
            let failed = admin_response::Body::Failure(Failure::Unavailable.into());
            self.send(response(failed));
        }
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
        self.end(Reason::Protocol);
        error
    }

    fn end(&mut self, reason: Reason) {
        if !self.ended {
            self.send(admin_server_message::Body::End(reason.into()));
            self.ended = true;
        }
    }

    fn send(&mut self, body: admin_server_message::Body) {
        self.try_send(body)
            .expect("ends and failures are smaller than the cap");
    }

    fn try_send(&mut self, body: admin_server_message::Body) -> Result<(), message::Error> {
        if self.ended {
            return Ok(());
        }
        write_message(&mut self.out, &AdminServerMessage { body: Some(body) })
    }
}
