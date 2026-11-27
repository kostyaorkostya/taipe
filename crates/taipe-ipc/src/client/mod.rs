mod compio;
mod core;
mod poll;

pub use self::compio::{Client, Submitted};
pub use self::core::Pending;
pub use poll::PollClient;

const READ_CHUNK: usize = 64 * 1024;
