use std::cell::RefCell;
use std::collections::HashSet;
use std::ops::Range;

use aho_corasick::AhoCorasick;
use bytes::Bytes;
use regex_automata::hybrid::dfa::{self, DFA};
use regex_automata::nfa::thompson;
use regex_automata::util::start;
use regex_automata::{Anchored, Input, MatchKind, PatternID, meta};
use taipe_core::log::{Kept, Redact};

use crate::rule::{self, MIN_MATCH_LEN, Rule, RuleError};
use crate::span;

const NFA_SIZE_LIMIT: usize = 16 << 20;
// meta::Regex silently falls back to its PikeVM, two orders slower, if its lazy
// DFA cannot fit this cache. The anchored DFA, built from the same rules, fails
// to build instead, which is the only warning large rules get.
const DFA_CACHE_CAPACITY: usize = 16 << 20;
const STEP_BUDGET: usize = 4 * rule::MAX_MATCH_LEN;

/// Redacts every match of a set of [`Rule`]s. Each match runs from its
/// leftmost start to the furthest end any rule reaches from there.
///
/// A stub's cuts hide where a secret ends or starts. A match that the prefix's
/// cut may have truncated is redacted up to the cut, and the run of token bytes
/// that opens the suffix is redacted if it could be the end of a secret.
#[derive(Debug)]
pub struct RedactionRules {
    regex: meta::Regex,
    anchored: DFA,
    cache: RefCell<dfa::Cache>,
    prefixes: AhoCorasick,
    max_len: usize,
}

impl RedactionRules {
    pub fn new(rules: impl IntoIterator<Item = Rule>) -> Result<Self, RuleError> {
        let mut ids = HashSet::new();
        let mut hirs = Vec::new();
        let mut prefixes = Vec::new();
        let mut max_len = 0;
        for rule in rules {
            let checked = rule::check(&rule)?;
            if !ids.insert(rule.id.clone()) {
                return Err(RuleError::Duplicate { id: rule.id });
            }
            hirs.push(checked.hir);
            prefixes.extend(checked.prefixes);
            max_len = max_len.max(checked.max_len);
        }
        let regex = meta::Builder::new()
            .configure(
                meta::Config::new()
                    .nfa_size_limit(Some(NFA_SIZE_LIMIT))
                    .hybrid_cache_capacity(DFA_CACHE_CAPACITY),
            )
            .build_many_from_hir(&hirs)
            .map_err(build)?;
        let nfa = thompson::Compiler::new()
            .configure(
                thompson::Config::new()
                    .nfa_size_limit(Some(NFA_SIZE_LIMIT))
                    .which_captures(thompson::WhichCaptures::None),
            )
            .build_many_from_hir(&hirs)
            .map_err(build)?;
        let anchored = DFA::builder()
            .configure(
                DFA::config()
                    .match_kind(MatchKind::All)
                    .cache_capacity(DFA_CACHE_CAPACITY),
            )
            .build_from_nfa(nfa)
            .map_err(build)?;
        Ok(Self {
            regex,
            cache: RefCell::new(anchored.create_cache()),
            anchored,
            prefixes: AhoCorasick::new(prefixes).map_err(build)?,
            max_len,
        })
    }

    fn matches(&self, bytes: &[u8]) -> Vec<Range<usize>> {
        let mut spans = Vec::new();
        let mut at = 0;
        while let Some(found) = self.regex.search(&Input::new(bytes).range(at..)) {
            let end = self.furthest_end(bytes, found.start());
            spans.push(found.start()..end);
            at = end;
        }
        spans
    }

    fn furthest_end(&self, bytes: &[u8], start: usize) -> usize {
        (0..self.regex.pattern_len())
            .filter_map(|id| PatternID::new(id).ok())
            .filter_map(|id| {
                self.regex.search(
                    &Input::new(bytes)
                        .range(start..)
                        .anchored(Anchored::Pattern(id)),
                )
            })
            .map(|found| found.end())
            .max()
            .unwrap_or(start)
    }

    /// Returns where the earliest match that may run past the end of `prefix`
    /// starts. Such a match starts with a whole literal prefix of its rule:
    /// a cut through the literal leaves none of the secret behind. Candidates
    /// share a budget of DFA steps, and one checked after it runs out counts as
    /// a match, so that many candidates cost linear time.
    fn cut_at_end(&self, prefix: &[u8]) -> Option<usize> {
        let window = prefix.len().saturating_sub(self.max_len);
        let mut starts: Vec<usize> = self
            .prefixes
            .find_overlapping_iter(&prefix[window..])
            .map(|found| window + found.start())
            .collect();
        starts.sort_unstable();
        starts.dedup();
        let mut budget = STEP_BUDGET;
        starts
            .into_iter()
            .find(|&start| self.alive_through(prefix, start, &mut budget))
    }

    fn alive_through(&self, bytes: &[u8], start: usize, budget: &mut usize) -> bool {
        let cache = &mut *self.cache.borrow_mut();
        let config = start::Config::new()
            .anchored(Anchored::Yes)
            .look_behind(start.checked_sub(1).map(|i| bytes[i]));
        let Ok(mut state) = self.anchored.start_state(cache, &config) else {
            return true;
        };
        for &byte in &bytes[start..] {
            let Some(left) = budget.checked_sub(1) else {
                return true;
            };
            *budget = left;
            let Ok(next) = self.anchored.next_state(cache, state, byte) else {
                return true;
            };
            if next.is_dead() {
                return false;
            }
            state = next;
        }
        true
    }

    fn redact_stub(&self, prefix: &Bytes, suffix: &Bytes) -> Option<Kept> {
        let mut head = self.matches(prefix);
        head.extend(self.cut_at_end(prefix).map(|start| start..prefix.len()));
        let mut tail = self.matches(suffix);
        let opening = suffix
            .iter()
            .take(self.max_len)
            .take_while(|&&byte| byte.is_ascii_alphanumeric() || b"+/=_-.\\".contains(&byte))
            .count();
        if opening >= MIN_MATCH_LEN {
            tail.push(0..opening);
        }
        if head.is_empty() && tail.is_empty() {
            return None;
        }
        Some(Kept::Stub {
            prefix: span::replace(prefix, head).unwrap_or_else(|| prefix.clone()),
            suffix: span::replace(suffix, tail).unwrap_or_else(|| suffix.clone()),
            chaining_values: Bytes::new(),
        })
    }
}

impl Redact for RedactionRules {
    fn redact(&self, kept: &Kept) -> Option<Kept> {
        match kept {
            Kept::Whole(line) => span::replace(line, self.matches(line)).map(Kept::Whole),
            Kept::Stub { prefix, suffix, .. } => self.redact_stub(prefix, suffix),
            Kept::Lost { .. } => None,
        }
    }
}

fn build(error: impl std::error::Error + Send + Sync + 'static) -> RuleError {
    RuleError::Build(Box::new(error))
}
