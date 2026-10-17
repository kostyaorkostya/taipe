use regex_syntax::ParserBuilder;
use regex_syntax::hir::literal::{ExtractKind, Extractor};
use regex_syntax::hir::{Class, Hir, HirKind};
use serde::Deserialize;

/// The longest match a rule may have. It bounds the work spent on each
/// candidate secret, and so keeps redaction linear in the line's length.
pub const MAX_MATCH_LEN: usize = 16 * 1024;

/// The shortest match a rule may have: shorter ones would destroy ordinary
/// text, and secrets are longer.
pub const MIN_MATCH_LEN: usize = 8;

/// The shortest literal a rule may start with, so that candidates are rare.
pub const MIN_PREFIX_LEN: usize = 3;

/// A secret format: a regex over bytes, with ASCII classes. `id` names the rule
/// in errors only; it never reaches stored data.
#[derive(Clone, PartialEq, Eq, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub id: String,
    pub regex: String,
}

impl Rule {
    pub fn new(id: impl Into<String>, regex: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            regex: regex.into(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RuleError {
    #[error("rule {id}: {error}")]
    Syntax {
        id: String,
        error: Box<regex_syntax::Error>,
    },
    #[error("rule {id} can match more than {MAX_MATCH_LEN} bytes")]
    Unbounded { id: String },
    #[error("rule {id} can match fewer than {MIN_MATCH_LEN} bytes")]
    TooShort { id: String },
    #[error("rule {id} does not start with a literal of {MIN_PREFIX_LEN} bytes or more")]
    NoPrefix { id: String },
    #[error("rule {id} can match a double quote, and so cross a JSON string")]
    MatchesQuote { id: String },
    #[error("rule {id} appears twice")]
    Duplicate { id: String },
    #[error("the rules do not compile")]
    Build(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// A rule that passed every check, parsed once so that what was checked is
/// what gets compiled.
pub(crate) struct Checked {
    pub hir: Hir,
    pub max_len: usize,
    pub prefixes: Vec<Vec<u8>>,
}

pub(crate) fn check(rule: &Rule) -> Result<Checked, RuleError> {
    let id = || rule.id.clone();
    let hir = ParserBuilder::new()
        .unicode(false)
        .utf8(false)
        .build()
        .parse(&rule.regex)
        .map_err(|error| RuleError::Syntax {
            id: id(),
            error: Box::new(error),
        })?;
    let properties = hir.properties();
    let max_len = properties
        .maximum_len()
        .filter(|&len| len <= MAX_MATCH_LEN)
        .ok_or_else(|| RuleError::Unbounded { id: id() })?;
    if properties
        .minimum_len()
        .is_none_or(|len| len < MIN_MATCH_LEN)
    {
        return Err(RuleError::TooShort { id: id() });
    }
    if can_match_quote(&hir) {
        return Err(RuleError::MatchesQuote { id: id() });
    }
    let prefixes = Extractor::new()
        .kind(ExtractKind::Prefix)
        .extract(&hir)
        .literals()
        .filter(|literals| {
            !literals.is_empty()
                && literals
                    .iter()
                    .all(|literal| literal.as_bytes().len() >= MIN_PREFIX_LEN)
        })
        .ok_or_else(|| RuleError::NoPrefix { id: id() })?
        .iter()
        .map(|literal| literal.as_bytes().to_vec())
        .collect();
    Ok(Checked {
        hir,
        max_len,
        prefixes,
    })
}

fn can_match_quote(hir: &Hir) -> bool {
    match hir.kind() {
        HirKind::Empty | HirKind::Look(_) => false,
        HirKind::Literal(literal) => literal.0.contains(&b'"'),
        HirKind::Class(Class::Bytes(class)) => class
            .ranges()
            .iter()
            .any(|range| range.start() <= b'"' && b'"' <= range.end()),
        HirKind::Class(Class::Unicode(class)) => class
            .ranges()
            .iter()
            .any(|range| range.start() <= '"' && '"' <= range.end()),
        HirKind::Repetition(repetition) => can_match_quote(&repetition.sub),
        HirKind::Capture(capture) => can_match_quote(&capture.sub),
        HirKind::Concat(hirs) | HirKind::Alternation(hirs) => hirs.iter().any(can_match_quote),
    }
}
