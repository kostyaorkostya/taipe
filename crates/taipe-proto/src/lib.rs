#[allow(clippy::pedantic, clippy::large_enum_variant)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/taipe.rs"));
}

pub use generated::taipe::{admin, backup, ingest, query};
