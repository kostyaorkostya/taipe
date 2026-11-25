//! What the ingest and query workers share about the requests their fronts
//! forward: what answers one that fails a check, and how it is reported.

use serde::{Deserialize, Serialize};
use taipe_wire::auth::{CheckError, Method, Rejection};
use tracing::{debug, error};

/// Why a worker did not run a request its front forwarded.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum Unchecked {
    /// It failed a check other than its voucher's expiry: the front ends
    /// the connection.
    #[error("the request failed the worker's checks")]
    Rejected,
    /// Its voucher expired: the request may be sent again.
    #[error("the request's voucher has expired")]
    Expired,
}

impl Unchecked {
    /// Reports `error`, which a request of `method` failed, as
    /// [`Self::report`] does, and returns what answers the request.
    pub(crate) fn of(error: &CheckError, method: Method) -> Self {
        Self::report(error, method);
        match error {
            CheckError::Expired => Self::Expired,
            CheckError::Rejected(_) => Self::Rejected,
        }
    }

    /// Reports `error`, which a request of `method` failed, under a voucher
    /// or a denial voucher. An expired voucher, a failed MAC and a query
    /// request that breaks its protocol, which a client can cause through
    /// an honest front, are reported at debug; any other failure at error.
    pub(crate) fn report(error: &CheckError, method: Method) {
        let method = method.name();
        match error {
            CheckError::Expired
            | CheckError::Rejected(Rejection::Mac | Rejection::QueryViolation(_)) => {
                debug!(method, %error, "a forwarded request failed a check");
            }
            CheckError::Rejected(_) => {
                error!(method, %error, "a forwarded request failed a check");
            }
        }
    }
}
