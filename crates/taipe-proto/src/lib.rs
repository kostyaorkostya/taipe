#[allow(clippy::pedantic, clippy::large_enum_variant)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/taipe.rs"));
}

pub use generated::taipe::{admin, backup, ingest, query};

impl From<backup::v1::record::Body> for backup::v1::Record {
    fn from(body: backup::v1::record::Body) -> Self {
        Self { body: Some(body) }
    }
}
