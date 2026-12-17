//! Parsers that turn agents' session logs into index docs.
//!
//! Every byte they read is untrusted, so none of them may panic, index out of
//! bounds or overflow: a parser that crashes stops indexing until the
//! watchdog skips the entry.

#![deny(
    clippy::indexing_slicing,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::string_slice,
    clippy::arithmetic_side_effects
)]

mod antigravity_cli;
mod claude_code;
mod json;
mod walk;

pub use antigravity_cli::AntigravityCli;
pub use claude_code::ClaudeCode;
use taipe_core::index::Parsers;
use taipe_core::log::Harness;

/// Version of the parsers' output; bump it with any change to what a parser
/// produces, which rebuilds every index.
pub const VERSION: u32 = 7;

pub const CLAUDE_CODE: &str = "claude-code-cli";

pub const ANTIGRAVITY_CLI: &str = "antigravity-cli";

/// Every harness's parser, under `line_ceiling`.
#[must_use]
pub fn parsers(line_ceiling: u64) -> Parsers {
    Parsers::new(VERSION, line_ceiling)
        .with(Harness::from(CLAUDE_CODE), Box::new(ClaudeCode))
        .with(Harness::from(ANTIGRAVITY_CLI), Box::new(AntigravityCli))
}
