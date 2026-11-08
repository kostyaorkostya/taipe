//! What each of the server's processes does, over any store: the fronts, the
//! ingest and query workers, the ACL servers and the indexer, against the
//! contracts in `taipe-core`. Which store and which parsers they run with is
//! the server's to decide.

pub mod acl;
mod front;
pub mod indexer;
pub mod ingest;
pub mod query;
