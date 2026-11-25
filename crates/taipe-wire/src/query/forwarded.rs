//! The query worker's reading of the requests its front forwards: it
//! decodes the client's message itself, trusting the front for nothing but
//! the bytes the voucher and the client's MAC cover.

use taipe_proto::query::v1::{QueryClientMessage, query_client_message, query_request};

use super::convert::{Refusal, Wire};
use super::{SearchArgs, ShowArgs};
use crate::auth::{Authorized, CheckError, Forwarded, Method, Rejection, WorkerKeys};

/// Checks `forwarded` at `now` as [`WorkerKeys::open`] does, and that it is
/// the search its voucher names, and returns what it asks, or why it
/// cannot run as asked, for the client to read.
///
/// # Errors
///
/// Returns [`CheckError::Expired`] past the voucher's expiry, and
/// [`CheckError::Rejected`] if a check fails or the request breaks the
/// protocol.
pub fn open_search(
    keys: &WorkerKeys,
    forwarded: &Forwarded,
    now: u64,
) -> Result<Result<SearchArgs, String>, CheckError> {
    let authorized = &forwarded.voucher.authorized;
    let messages = keys.open(forwarded, now, &|_| 1)?;
    let Some(query_request::Body::Search(search)) = request(messages, authorized, Method::Search)
    else {
        return Err(Rejection::Request.into());
    };
    match SearchArgs::from_wire(search) {
        Ok(search) => Ok(Ok(search)),
        Err(Refusal::Invalid(detail)) => Ok(Err(detail)),
        Err(Refusal::Violation(violation)) => Err(Rejection::from(violation).into()),
    }
}

/// Checks `forwarded` at `now` as [`WorkerKeys::open`] does, and that it is
/// the show its voucher names, and returns what it asks.
///
/// # Errors
///
/// Returns [`CheckError::Expired`] past the voucher's expiry, and
/// [`CheckError::Rejected`] if a check fails or the request breaks the
/// protocol.
pub fn open_show(
    keys: &WorkerKeys,
    forwarded: &Forwarded,
    now: u64,
) -> Result<ShowArgs, CheckError> {
    let authorized = &forwarded.voucher.authorized;
    let messages = keys.open(forwarded, now, &|_| 1)?;
    let Some(query_request::Body::Show(show)) = request(messages, authorized, Method::Show) else {
        return Err(Rejection::Request.into());
    };
    Ok(ShowArgs::from_wire(show).map_err(Rejection::from)?)
}

/// Returns the body of the request in `messages`, which hold at most one
/// message, if it is the request of `method` that `authorized` names.
fn request(
    messages: Vec<QueryClientMessage>,
    authorized: &Authorized,
    method: Method,
) -> Option<query_request::Body> {
    let Some(query_client_message::Body::Request(request)) =
        messages.into_iter().next().and_then(|first| first.body)
    else {
        return None;
    };
    let body = request.body?;
    let asked = match body {
        query_request::Body::Search(_) => Method::Search,
        query_request::Body::Show(_) => Method::Show,
    };
    (asked == method && authorized.method == method && request.id == authorized.id).then_some(body)
}
