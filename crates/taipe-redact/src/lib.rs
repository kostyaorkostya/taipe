//! Configurable secret redaction for the log.

mod rule;
mod rules;
mod span;

pub use rule::{MAX_MATCH_LEN, MIN_MATCH_LEN, MIN_PREFIX_LEN, Rule, RuleError, RulesFile};
pub use rules::RedactionRules;
