//! Configurable secret redaction for the log.

mod builtin;
mod rule;
mod rules;
mod span;

pub use builtin::builtin;
pub use rule::{MAX_MATCH_LEN, MIN_MATCH_LEN, MIN_PREFIX_LEN, Rule, RuleError};
pub use rules::RedactionRules;
