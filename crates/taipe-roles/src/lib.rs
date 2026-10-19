//! What each of the server's processes does, over any store: the ingest and
//! query workers and the indexer, against the contracts in `taipe-core`.
//! Which store and which parsers they run with is the server's to decide.

pub mod indexer;
pub mod ingest;
pub mod query;
