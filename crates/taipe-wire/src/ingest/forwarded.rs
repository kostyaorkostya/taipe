//! The ingest worker's side of the requests its front forwards: it decodes
//! the client's messages itself, trusting the front for nothing but the
//! bytes the voucher and the client's MAC cover, and MACs its answers for
//! the client.

use std::vec;

use bytes::{Bytes, BytesMut};
use prost::Message;
use taipe_core::log::{self, Appended, Corrupt, Digest};
use taipe_proto::ingest::v1::{
    self, IngestClientMessage, IngestServerMessage, append_response, end, ingest_client_message,
    ingest_request, ingest_response, ingest_server_message,
};

use super::{Failure, MAX_DATA, Shape, ShapeError, Violation, Wire, harness, path};
use crate::auth::{
    Authenticated, CheckError, DenialVoucher, Forwarded, Method, Rejection, ResponseKey, WorkerKeys,
};
use crate::noise::HASH_LEN;

/// An answer the worker MACs for the collector: every answer to a request
/// but a [`Failure`] that is sent without a `Mac`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Answer {
    Head(Option<log::Head>),
    Appended(Appended),
    Corrupt(Corrupt),
    Denied,
}

impl Answer {
    /// Returns the response that gives it to the request of `id` whose
    /// messages, as sent, hash to `hash`, MAC'd under the connection's
    /// response key `key`.
    #[must_use]
    pub fn authenticate(self, key: &ResponseKey, id: u64, hash: &[u8; HASH_LEN]) -> Authenticated {
        let body = match self {
            Self::Head(head) => ingest_response::Body::Head(v1::HeadResponse {
                head: head.as_ref().map(Wire::to_wire),
            }),
            Self::Appended(appended) => {
                let outcome = match appended {
                    Appended::Committed(head) => {
                        append_response::Outcome::Committed(head.to_wire())
                    }
                    Appended::Duplicate(head) => {
                        append_response::Outcome::Duplicate(head.to_wire())
                    }
                    Appended::Conflict(head) => append_response::Outcome::Conflict(head.to_wire()),
                };
                Self::append(outcome)
            }
            Self::Corrupt(corrupt) => {
                Self::append(append_response::Outcome::Corrupt(corrupt.to_wire()))
            }
            Self::Denied => ingest_response::Body::Failure(Failure::Denied.into()),
        };
        let message = IngestServerMessage {
            body: Some(ingest_server_message::Body::Response(v1::IngestResponse {
                id,
                body: Some(body),
            })),
        };
        key.response(id, hash, message.encode_to_vec())
    }

    fn append(outcome: append_response::Outcome) -> ingest_response::Body {
        ingest_response::Body::Append(v1::AppendResponse {
            outcome: Some(outcome),
        })
    }
}

/// Returns the `End` with `FENCED` that tells the client of the connection
/// whose response key is `key` that a hello sent at `hello`, in nanoseconds
/// since the Unix epoch, fenced it, MAC'd under that key.
#[must_use]
pub fn fenced(key: &ResponseKey, hello: u64) -> Authenticated {
    let message = IngestServerMessage {
        body: Some(ingest_server_message::Body::End(v1::End {
            reason: end::Reason::Fenced.into(),
            retry_after_ms: 0,
            fencing_hello_ns: hello,
        })),
    };
    key.end(message.encode_to_vec())
}

/// Checks `forwarded` at `now` as [`WorkerKeys::open`] does, and that it is
/// the head request its voucher names, and returns the path it names.
///
/// # Errors
///
/// Returns [`CheckError::Expired`] past the voucher's expiry, and
/// [`CheckError::Rejected`] if a check fails or the request breaks the
/// protocol.
pub fn open_head(keys: &WorkerKeys, forwarded: &Forwarded, now: u64) -> Result<Bytes, CheckError> {
    let authorized = &forwarded.voucher.authorized;
    let messages = keys.open(forwarded, now, &|_| 1)?;
    Ok(head(messages, authorized.method, authorized.id)?)
}

/// Checks `forwarded` at `now` as [`WorkerKeys::open`] does, and that it is
/// the append its voucher names, and returns the path it names and the
/// append, whose lines must fit `ceiling`.
///
/// # Errors
///
/// Returns [`CheckError::Expired`] past the voucher's expiry, and
/// [`CheckError::Rejected`] if a check fails or the request breaks the
/// protocol.
pub fn open_append(
    keys: &WorkerKeys,
    forwarded: &Forwarded,
    now: u64,
    ceiling: u64,
) -> Result<(Bytes, log::Append), CheckError> {
    let authorized = &forwarded.voucher.authorized;
    let most = |first: &IngestClientMessage| most(first, ceiling);
    let messages = keys.open(forwarded, now, &most)?;
    Ok(append(messages, authorized.method, authorized.id, ceiling)?)
}

/// Checks `denied` as [`WorkerKeys::open_denied`] does, and that it is the
/// head or the append its denial voucher names, whose lines must fit
/// `ceiling`, under a denial voucher naming no topic, as an ingest request
/// names none.
///
/// # Errors
///
/// Returns the [`Rejection`] of the first check that fails, or of the
/// protocol the request breaks.
pub fn open_denied(
    keys: &WorkerKeys,
    denied: &Forwarded<DenialVoucher>,
    ceiling: u64,
) -> Result<(), Rejection> {
    let DenialVoucher {
        topic, method, id, ..
    } = denied.voucher;
    let unnamed = || match topic {
        Some(_) => Err(Rejection::Request),
        None => Ok(()),
    };
    match method {
        Method::Head => {
            let messages = keys.open_denied(denied, &|_| 1)?;
            unnamed()?;
            head(messages, method, id).map(drop)
        }
        Method::Append => {
            let most = |first: &IngestClientMessage| most(first, ceiling);
            let messages = keys.open_denied(denied, &most)?;
            unnamed()?;
            append(messages, method, id, ceiling).map(drop)
        }
        Method::Search | Method::Show | Method::List => Err(Rejection::Request),
    }
}

/// Returns the path that `messages` name, if they are the head request of
/// `method` and `id`.
fn head(messages: Vec<IngestClientMessage>, method: Method, id: u64) -> Result<Bytes, Rejection> {
    let mut messages = messages.into_iter();
    let Some(ingest_request::Body::Head(head)) = request(&mut messages, Method::Head, method, id)
    else {
        return Err(Rejection::Request);
    };
    Ok(path(&head.path)?)
}

/// Returns the path that `messages` name and the append they carry, whose
/// lines must fit `ceiling`, if they are the append of `method` and `id`.
fn append(
    messages: Vec<IngestClientMessage>,
    method: Method,
    id: u64,
    ceiling: u64,
) -> Result<(Bytes, log::Append), Rejection> {
    let mut messages = messages.into_iter();
    let Some(ingest_request::Body::Append(append)) =
        request(&mut messages, Method::Append, method, id)
    else {
        return Err(Rejection::Request);
    };
    Ok(append_of(append, &mut messages, ceiling)?)
}

/// Returns how many messages the request that opens with `first` holds at
/// most: an append of lines that fit `ceiling`, with each `AppendData` but
/// its last as full as one can be, as its front reads them; anything else,
/// one.
fn most(first: &IngestClientMessage, ceiling: u64) -> usize {
    let Some(ingest_client_message::Body::Request(v1::IngestRequest {
        body: Some(ingest_request::Body::Append(append)),
        ..
    })) = &first.body
    else {
        return 1;
    };
    let total = append
        .lines
        .iter()
        .filter_map(|header| Shape::from_wire(header).ok())
        .map(Shape::data_len)
        .fold(0, u64::saturating_add)
        .min(ceiling);
    let total = usize::try_from(total).unwrap_or(usize::MAX);
    total.div_ceil(MAX_DATA).saturating_add(1)
}

/// Returns the body of the request that `messages` opens with, if it is a
/// request of `asked` and the one of `method` and `id` that its voucher
/// names.
fn request(
    messages: &mut vec::IntoIter<IngestClientMessage>,
    asked: Method,
    method: Method,
    id: u64,
) -> Option<ingest_request::Body> {
    let Some(ingest_client_message::Body::Request(request)) = messages.next()?.body else {
        return None;
    };
    let body = request.body?;
    let sent = match body {
        ingest_request::Body::Head(_) => Method::Head,
        ingest_request::Body::Append(_) => Method::Append,
    };
    (sent == asked && method == asked && request.id == id).then_some(body)
}

/// Returns the append `append` declares, with its lines' bytes from the
/// `AppendData` messages `data`, which must carry exactly their total.
fn append_of(
    append: v1::AppendRequest,
    data: &mut vec::IntoIter<IngestClientMessage>,
    ceiling: u64,
) -> Result<(Bytes, log::Append), Violation> {
    let path = path(&append.path)?;
    let harness = harness(append.harness)?;
    let shapes = append
        .lines
        .iter()
        .map(Shape::from_wire)
        .collect::<Result<Vec<_>, _>>()?;
    let total = Shape::check_all(&shapes, ceiling)?;
    let total = usize::try_from(total).map_err(|_| ShapeError::AppendTooLarge)?;
    let mut bytes = BytesMut::with_capacity(total);
    for message in data {
        let Some(ingest_client_message::Body::Data(data)) = message.body else {
            return Err(Violation::DataExpected);
        };
        if data.data.len() > total - bytes.len() {
            return Err(Violation::DataOverrun);
        }
        bytes.extend_from_slice(&data.data);
    }
    if bytes.len() < total {
        return Err(Violation::DataShort);
    }
    let mut data = bytes.freeze();
    let lines = shapes
        .into_iter()
        .map(|shape| shape.take_line(&mut data))
        .collect();
    let append = log::Append {
        harness,
        generation: append.generation,
        start: append.start,
        before: Digest::from_wire(&append.before)?,
        after: Digest::from_wire(&append.after)?,
        lines,
    };
    Ok((path, append))
}
