#[allow(clippy::pedantic)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/taipe.rs"));
}

pub use generated::taipe::ingest;
