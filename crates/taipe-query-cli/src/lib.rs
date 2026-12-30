//! Pure-Rust query CLI grammar, tokens, time parsing, text escaping and POSIX
//! shell quoting.

pub mod args;
pub mod command;
pub mod shell;
pub mod text;
pub mod time;
pub mod token;

pub use command::{
    ParseError, QueryCommand, SearchCommand, SessionCommand, SessionsCommand, ShowCommand,
    TopicsCommand,
};
pub use text::{escape, is_hidden};
pub use time::When;
pub use token::{Cursor, HexTopicId, Position, Ref};
