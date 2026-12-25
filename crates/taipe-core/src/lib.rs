mod beat;
pub mod clock;
pub mod index;
pub mod log;
pub mod registry;
pub mod search;

pub use beat::Beat;

/// The build's version: the line of the file `VERSION` in the tree it was
/// built from.
pub const VERSION: &str = include_str!("../../../VERSION").trim_ascii_end();
