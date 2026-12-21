//! What each of the server's processes does, over any store: the fronts, the
//! ingest and query workers, the ACL servers, the key holders, the indexer,
//! the verifier and the admin server, against the contracts in `taipe-core`.
//! Which store and which parsers they run with is the server's to decide.

pub mod acl;
pub mod admin;
pub mod backup;
mod fair;
mod forwarded;
mod front;
pub mod heartbeat;
pub mod indexer;
pub mod ingest;
pub mod key_holder;
pub mod query;
pub mod verifier;

pub use forwarded::Unchecked;

/// How the server runs: serving, as it usually does, or in restore mode.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    Serving,
    Restore,
}
