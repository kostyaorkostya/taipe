//! The query worker's side of the requests its front forwards: it decodes
//! the client's message itself, trusting the front for nothing but the
//! bytes the voucher and the client's MAC cover, and MACs its answers for
//! the client.

use bytes::Bytes;
use prost::Message;
use taipe_core::log::TopicId;
use taipe_core::registry::TopicPage;
use taipe_core::search::{Ambiguous, Input, Page, Shown};
use taipe_proto::query::v1::{
    self, QueryClientMessage, QueryServerMessage, query_client_message, query_request,
    query_response, query_server_message,
};

use super::convert::Wire;
use super::{Failure, ListArgs, SearchArgs, ShowArgs};
use crate::auth::{
    Authenticated, Authorized, CheckError, DenialVoucher, Forwarded, ListVoucher, Method,
    Rejection, ResponseKey, WorkerKeys,
};
use crate::message::{self, MAX_MESSAGE};
use crate::noise::HASH_LEN;

/// An answer the worker MACs for the client: every answer to a request but
/// a [`Failure`] that is sent without a `Mac`.
#[derive(Clone, PartialEq, Debug)]
pub enum Answer {
    Search(Page),
    Show(Shown),
    List(TopicPage),
    Denied,
    /// The request breaks the rule the text states.
    Invalid(String),
    NotIndexed,
    Stale(Option<Input>),
    Ambiguous(Ambiguous),
}

impl Answer {
    /// Returns the response that gives it to the request of `id` whose
    /// message, as sent, hashes to `hash`, MAC'd under the connection's
    /// response key `key`.
    ///
    /// # Errors
    ///
    /// Returns [`message::Error::TooLarge`] if the response does not fit one
    /// message.
    pub fn authenticate(
        self,
        key: &ResponseKey,
        id: u64,
        hash: &[u8; HASH_LEN],
    ) -> Result<Authenticated, message::Error> {
        let failure = |failure: Failure| query_response::Body::Failure(failure.into());
        let body = match self {
            Self::Search(page) => query_response::Body::Search(page.into_wire()),
            Self::Show(shown) => query_response::Body::Show(shown.into_wire()),
            Self::List(page) => query_response::Body::List(page.into_wire()),
            Self::Denied => failure(Failure::Denied),
            Self::Invalid(detail) => failure(Failure::Invalid(detail)),
            Self::NotIndexed => failure(Failure::NotIndexed),
            Self::Stale(input) => failure(Failure::Stale(input)),
            Self::Ambiguous(ambiguous) => failure(ambiguous.into()),
        };
        let message = QueryServerMessage {
            body: Some(query_server_message::Body::Response(v1::QueryResponse {
                id,
                body: Some(body),
            })),
        };
        if message.encoded_len() > MAX_MESSAGE {
            return Err(message::Error::TooLarge);
        }
        Ok(key.response(id, hash, message.encode_to_vec()))
    }
}

/// Checks `forwarded` at `now` as [`WorkerKeys::open`] does, and that it is
/// the search its voucher names: naming the voucher's topic if the voucher
/// says its front named it, and otherwise with a topic field that is not 16
/// bytes. Returns what it asks, or why it cannot run as asked, for the
/// client to read: a topic field neither empty nor 16 bytes among others.
///
/// # Errors
///
/// Returns [`CheckError::Expired`] past the voucher's expiry, and
/// [`CheckError::Rejected`] if a check fails.
pub fn open_search(
    keys: &WorkerKeys,
    forwarded: &Forwarded,
    now: u64,
) -> Result<Result<SearchArgs, String>, CheckError> {
    let authorized = &forwarded.voucher.authorized;
    let messages = keys.open(forwarded, now, &|_| 1)?;
    let (search, topic) = search(messages, authorized.method, authorized.id)?;
    Ok(vouched(&topic, authorized)?.and(search))
}

/// Checks `forwarded` at `now` as [`WorkerKeys::open`] does, and that it is
/// the show its voucher names, on its topic as [`open_search`] checks a
/// search's. Returns what it asks, or, if its topic field is neither empty
/// nor 16 bytes, why it cannot run as asked, for the client to read.
///
/// # Errors
///
/// Returns [`CheckError::Expired`] past the voucher's expiry, and
/// [`CheckError::Rejected`] if a check fails.
pub fn open_show(
    keys: &WorkerKeys,
    forwarded: &Forwarded,
    now: u64,
) -> Result<Result<ShowArgs, String>, CheckError> {
    let authorized = &forwarded.voucher.authorized;
    let messages = keys.open(forwarded, now, &|_| 1)?;
    let (show, topic) = show(messages, authorized.method, authorized.id)?;
    Ok(vouched(&topic, authorized)?.map(|()| show))
}

/// Checks `listed` at `now` as [`WorkerKeys::open_list`] does, and that it
/// is the list its list voucher names, and returns the page that answers
/// it.
///
/// # Errors
///
/// Returns [`CheckError::Expired`] past the list voucher's expiry, and
/// [`CheckError::Rejected`] if a check fails.
pub fn open_list(
    keys: &WorkerKeys,
    listed: &Forwarded<ListVoucher>,
    now: u64,
) -> Result<TopicPage, CheckError> {
    let messages = keys.open_list(listed, now, &|_| 1)?;
    let _ = list(messages, Method::List, listed.voucher.id)?;
    Ok(listed.voucher.page.clone())
}

/// Checks `denied` as [`WorkerKeys::open_denied`] does, and that it is the
/// request its denial voucher names, and returns what the worker answers
/// it. A search or a show gets [`Answer::Denied`] if it names the topic the
/// denial voucher names, or if its topic field is empty and the denial
/// voucher names no topic, and [`Answer::Invalid`] if its topic field is
/// neither empty nor 16 bytes and the denial voucher names no topic. A list
/// gets [`Answer::Invalid`] if its `after` or its topic field breaks a
/// rule, and [`Answer::Denied`] otherwise, under a denial voucher naming no
/// topic. A search that breaks another rule its client is told about as
/// invalid is answered as denied.
///
/// # Errors
///
/// Returns the [`Rejection`] of the first check that fails, and
/// [`Rejection::Request`] for a request on another topic than the denial
/// voucher's, or on none.
pub fn open_denied(
    keys: &WorkerKeys,
    denied: &Forwarded<DenialVoucher>,
) -> Result<Answer, Rejection> {
    let DenialVoucher {
        topic, method, id, ..
    } = denied.voucher;
    let messages = keys.open_denied(denied, &|_| 1)?;
    let field = match method {
        Method::Search => search(messages, method, id)?.1,
        Method::Show => show(messages, method, id)?.1,
        Method::List if topic.is_none() => {
            return Ok(match list(messages, method, id)? {
                Ok(_) => Answer::Denied,
                Err(detail) => Answer::Invalid(detail),
            });
        }
        Method::List | Method::Head | Method::Append => return Err(Rejection::Request),
    };
    match (TopicId::try_from(&field[..]).ok(), topic) {
        (Some(named), Some(topic)) if named == topic => Ok(Answer::Denied),
        (None, None) => {
            Ok(invalid_unless_empty(&field).map_or_else(Answer::Invalid, |()| Answer::Denied))
        }
        _ => Err(Rejection::Request),
    }
}

/// Checks that the request, whose topic field is `field`, names the topic
/// `authorized` names if its front named it, and otherwise names none, in
/// which case [`invalid_unless_empty`] says whether it runs or is invalid.
fn vouched(field: &[u8], authorized: &Authorized) -> Result<Result<(), String>, Rejection> {
    let named = TopicId::try_from(field).ok();
    match (authorized.named, named) {
        (true, Some(named)) if named == authorized.topic => Ok(Ok(())),
        (false, None) => Ok(invalid_unless_empty(field)),
        _ => Err(Rejection::Request),
    }
}

/// Returns, for a search or a show whose topic field `field` is not 16
/// bytes, `Ok` if it is empty, which names no topic, and otherwise why it
/// is invalid.
fn invalid_unless_empty(field: &[u8]) -> Result<(), String> {
    if field.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "the topic id is {} bytes, not 16 or none",
            field.len()
        ))
    }
}

/// Returns what the search `messages` hold asks, or why it cannot run as
/// asked, and its topic field, if it is the search of `method` and `id`.
fn search(
    messages: Vec<QueryClientMessage>,
    method: Method,
    id: u64,
) -> Result<(Result<SearchArgs, String>, Bytes), Rejection> {
    let Some((query_request::Body::Search(search), topic)) =
        request(messages, Method::Search, method, id)
    else {
        return Err(Rejection::Request);
    };
    Ok((SearchArgs::from_wire(search), topic))
}

/// Returns what the show `messages` hold asks, and its topic field, if it
/// is the show of `method` and `id`.
fn show(
    messages: Vec<QueryClientMessage>,
    method: Method,
    id: u64,
) -> Result<(ShowArgs, Bytes), Rejection> {
    let Some((query_request::Body::Show(show), topic)) =
        request(messages, Method::Show, method, id)
    else {
        return Err(Rejection::Request);
    };
    Ok((ShowArgs::from_wire(show), topic))
}

/// Returns what the list `messages` hold asks, or why it cannot be answered
/// as asked, if it is the list of `method` and `id`.
fn list(
    messages: Vec<QueryClientMessage>,
    method: Method,
    id: u64,
) -> Result<Result<ListArgs, String>, Rejection> {
    let Some((query_request::Body::List(list), topic)) =
        request(messages, Method::List, method, id)
    else {
        return Err(Rejection::Request);
    };
    Ok(ListArgs::from_wire(&list, &topic))
}

/// Returns the body of the request in `messages`, which hold at most one
/// message, and its topic field, if it is a request of `asked` and the one
/// of `method` and `id` that its voucher names.
fn request(
    messages: Vec<QueryClientMessage>,
    asked: Method,
    method: Method,
    id: u64,
) -> Option<(query_request::Body, Bytes)> {
    let Some(query_client_message::Body::Request(request)) =
        messages.into_iter().next().and_then(|first| first.body)
    else {
        return None;
    };
    let body = request.body?;
    let sent = match body {
        query_request::Body::Search(_) => Method::Search,
        query_request::Body::Show(_) => Method::Show,
        query_request::Body::List(_) => Method::List,
    };
    (sent == asked && method == asked && request.id == id).then_some((body, request.topic))
}
