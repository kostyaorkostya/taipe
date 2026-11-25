//! The ingest worker's reading of the requests its front forwards: it
//! decodes the client's messages itself, trusting the front for nothing
//! but the bytes the voucher and the client's MAC cover.

use std::path::PathBuf;
use std::vec;

use bytes::BytesMut;
use taipe_core::log::{self, Digest};
use taipe_proto::ingest::v1::{self, IngestClientMessage, ingest_client_message, ingest_request};

use super::{MAX_DATA, Shape, ShapeError, Violation, Wire, harness, path};
use crate::auth::{Authorized, CheckError, Forwarded, Method, Rejection, WorkerKeys};

/// Checks `forwarded` at `now` as [`WorkerKeys::open`] does, and that it is
/// the head request its voucher names, and returns the path it names.
///
/// # Errors
///
/// Returns [`CheckError::Expired`] past the voucher's expiry, and
/// [`CheckError::Rejected`] if a check fails or the request breaks the
/// protocol.
pub fn open_head(
    keys: &WorkerKeys,
    forwarded: &Forwarded,
    now: u64,
) -> Result<PathBuf, CheckError> {
    let authorized = &forwarded.voucher.authorized;
    let mut messages = keys.open(forwarded, now, &|_| 1)?.into_iter();
    let Some(ingest_request::Body::Head(head)) = request(&mut messages, authorized, Method::Head)
    else {
        return Err(Rejection::Request.into());
    };
    Ok(path(&head.path).map_err(Rejection::from)?)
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
) -> Result<(PathBuf, log::Append), CheckError> {
    let authorized = &forwarded.voucher.authorized;
    let most = |first: &IngestClientMessage| most(first, ceiling);
    let mut messages = keys.open(forwarded, now, &most)?.into_iter();
    let Some(ingest_request::Body::Append(append)) =
        request(&mut messages, authorized, Method::Append)
    else {
        return Err(Rejection::Request.into());
    };
    Ok(append_of(append, &mut messages, ceiling).map_err(Rejection::from)?)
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
        .map(Shape::kept)
        .fold(0, u64::saturating_add)
        .min(ceiling);
    let total = usize::try_from(total).unwrap_or(usize::MAX);
    total.div_ceil(MAX_DATA).saturating_add(1)
}

/// Returns the body of the request that `messages` opens with, if it is
/// the request of `method` that `authorized` names.
fn request(
    messages: &mut vec::IntoIter<IngestClientMessage>,
    authorized: &Authorized,
    method: Method,
) -> Option<ingest_request::Body> {
    let Some(ingest_client_message::Body::Request(request)) = messages.next()?.body else {
        return None;
    };
    let body = request.body?;
    let asked = match body {
        ingest_request::Body::Head(_) => Method::Head,
        ingest_request::Body::Append(_) => Method::Append,
    };
    (asked == method && authorized.method == method && request.id == authorized.id).then_some(body)
}

/// Returns the append `append` declares, with its lines' bytes from the
/// `AppendData` messages `data`, which must carry exactly their total.
fn append_of(
    append: v1::AppendRequest,
    data: &mut vec::IntoIter<IngestClientMessage>,
    ceiling: u64,
) -> Result<(PathBuf, log::Append), Violation> {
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
