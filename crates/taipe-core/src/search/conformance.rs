//! Conformance suite for [`Search`] implementations.
//!
//! Instantiate it with [`search_conformance!`](crate::search_conformance),
//! passing an expression that returns an empty index that also searches.

#![allow(clippy::missing_panics_doc, reason = "test cases assert")]
#![allow(clippy::single_range_in_vec_init, reason = "expected match ranges")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use std::collections::HashSet;

use super::{
    After, Ambiguous, Candidate, Collapse, Counts, Cursor, CursorAd, CursorSeal, Filter, Hit,
    Input, Interrupt, MAX_CANDIDATES, MAX_CURSOR, Order, Page, PlainSeal, Query, SNIPPET_BYTES,
    SealedCursor, Search, SearchError, TimeKey,
};
use crate::index::conformance::{
    HEADER, Parsed, ParsedLink, apply, apply_chains, apply_links, call, chain_of, checkpoint, doc,
    harness, letters, link, output,
};
use crate::index::{
    Checkpoint, DocId, EntryResolution, HandlePrefix, Header, IndexWrite, Kind, Parsers, Printed,
    SessionHandle, Timestamp,
};
use crate::log::{Digest, Lsn, TopicId};

/// An index that searches itself.
pub trait Searchable: IndexWrite + Search {}

impl<T: IndexWrite + Search> Searchable for T {}

#[macro_export]
macro_rules! search_conformance {
    ($new:expr) => {
        $crate::search_conformance!(@tests $new;
            terms_match_as_substrings_ignoring_case,
            terms_are_never_query_syntax,
            folding_follows_the_trigram_tokenizer,
            short_terms_only_narrow,
            malformed_queries_are_refused,
            excluded_terms_reject,
            no_terms_lists_newest_first,
            filters_narrow,
            time_orders_page_to_exhaustion,
            relevance_ranks_and_pages,
            terms_in_any_order_rank_alike,
            collapse_keeps_one_hit_per_session,
            a_session_prefix_of_any_length_resolves,
            an_ambiguous_prefix_offers_at_most_five_sessions,
            a_prefix_of_six_sessions_has_more_and_of_five_has_not,
            crowded_handles_print_one_digit_past_what_they_share,
            an_unknown_prefix_is_stale,
            the_first_input_that_fails_is_named,
            hits_carry_their_doc_and_entry,
            hits_carry_their_handles_as_printed,
            a_hit_prints_its_output_s_tool_from_the_calls_up_to_its_page,
            a_tool_filter_matches_only_the_tool_stored,
            crowded_references_print_one_letter_past_what_they_share,
            later_pages_see_the_index_as_the_first,
            cursors_go_stale_with_the_index,
            cursors_belong_to_their_search,
            cursors_page_on_with_the_same_search,
            the_first_pages_time_range_holds,
            a_search_without_a_header_fails,
            an_ambiguous_session_on_a_later_page_flags_the_cursors_session,
            an_ambiguous_excluded_session_flags_the_cursors_session,
            a_session_past_the_candidates_shown_is_not_flagged,
            a_cursor_rewound_past_flags_no_session,
            every_session_the_cursor_pages_on_with_is_flagged,
            an_interrupted_search_does_not_start,
            a_search_stops_once_interrupted,
            an_interrupted_search_leaves_nothing_behind,
            a_search_counts_the_docs_it_takes_and_checks,
            a_kept_session_returns_its_tree_in_order_across_pages,
            an_excluded_session_leaves_its_tree_out,
            a_kept_subagent_returns_its_own_docs,
            a_link_stated_after_a_page_s_position_does_not_change_it,
            a_kept_session_s_own_docs_pass_before_its_link,
            a_child_s_docs_wait_for_its_link,
            cycles_and_long_chains_end_the_walk,
            a_collapsed_search_lists_main_sessions,
            a_main_session_without_a_row_names_its_tree,
            a_start_naming_no_session_the_index_holds_is_stale,
            a_session_prints_past_the_nearest_parent_without_a_row_below_it,
            a_session_without_a_row_stays_held_once_it_has_a_parent,
            a_session_without_a_row_is_offered_by_its_tree_s_newest_doc,
            a_link_stated_after_a_page_s_position_does_not_change_the_page_of_a_parent_without_a_row,
            a_link_stated_after_a_page_s_position_does_not_change_a_collapsed_page,
            a_collapsed_walk_ends_on_long_chains_and_cycles,
            a_claude_code_session_is_offered_by_the_doc_sessions_lists_it_by,
        );
    };
    (@tests $new:expr; $($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                $crate::search::conformance::$name(&mut $new());
            }
        )*
    };
}

/// Runs the cursor-seal suite against a seal, passing an expression that
/// returns one.
#[macro_export]
macro_rules! cursor_seal_conformance {
    ($new:expr) => {
        $crate::cursor_seal_conformance!(@tests $new;
            a_cursor_opens_as_sealed,
            a_cursor_opens_under_its_associated_data_alone,
            every_sealed_cursor_has_one_length,
        );
    };
    (@tests $new:expr; $($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                $crate::search::conformance::$name(&$new());
            }
        )*
    };
}

fn text(lsn: u64, text: &str) -> Parsed {
    doc(lsn, 0, &format!("r{lsn}"), text)
}

fn dated(lsn: u64, ts: Option<i64>, session: Option<&str>, text: &str) -> Parsed {
    Parsed {
        ts: ts.map(Timestamp),
        session: session.map(str::to_owned),
        ..self::text(lsn, text)
    }
}

fn handle(session: &str) -> SessionHandle {
    SessionHandle::derive(HEADER.topic, &harness(), session)
}

/// Returns the first `digits` of `session`'s handle, as a search names it.
fn prefix(session: &str, digits: usize) -> HandlePrefix {
    hex::encode(handle(session).0)[..digits].parse().unwrap()
}

/// Returns the whole of `session`'s handle, as a search names it.
fn whole(session: &str) -> HandlePrefix {
    prefix(session, 32)
}

/// Resets `index` and applies `docs`, up to the last doc's LSN.
fn load(index: &mut dyn Searchable, docs: &[Parsed]) {
    index.reset(HEADER).expect("reset");
    let upto = docs.last().map_or(1, |doc| doc.id.lsn.0);
    apply(index, upto, docs);
}

fn query(terms: &[&str]) -> Query {
    Query {
        terms: terms.iter().map(|&term| term.to_owned()).collect(),
        ..Query::default()
    }
}

/// Returns `cursor` as [`PlainSeal`] seals it for `query`, without
/// sessions, in an index reset with [`HEADER`].
fn sealed(query: &Query, cursor: &Cursor) -> SealedCursor {
    let ad = CursorAd::new(HEADER.topic, query, &HashSet::new(), &HashSet::new());
    PlainSeal.seal(cursor, &ad).expect("seal")
}

/// Returns what [`PlainSeal`] holds in `sealed`, whatever its associated
/// data.
fn unsealed(sealed: &SealedCursor) -> Cursor {
    let plaintext = sealed.as_bytes()[32..].try_into().expect("a plain cursor");
    Cursor::decode(plaintext).expect("a cursor")
}

/// Returns the LSN of the entry of `hit`, among the entries the suite
/// makes with [`checkpoint`]'s topic chains.
fn lsn_of(hit: &Hit) -> u64 {
    (0..=MAX_LSN)
        .find(|&lsn| letters(&checkpoint(lsn).topic_chain).starts_with(&hit.reference.0))
        .expect("the reference of an entry the suite made")
}

/// Above the LSN of every entry the suite makes with [`checkpoint`]'s topic
/// chains.
const MAX_LSN: u64 = 1_000;

fn lsns(page: &Page) -> Vec<u64> {
    page.hits.iter().map(lsn_of).collect()
}

fn search_ok(index: &dyn Searchable, query: &Query) -> Page {
    index
        .search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
        .expect("search")
}

fn found(index: &dyn Searchable, query: &Query) -> Vec<u64> {
    let mut found = lsns(
        &index
            .search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .expect("search"),
    );
    found.sort_unstable();
    found
}

/// Follows `query` page by page, returning each page's LSNs.
fn pages(index: &dyn Searchable, query: &Query) -> Vec<Vec<u64>> {
    let mut query = query.clone();
    let mut pages = Vec::new();
    loop {
        let page = index
            .search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .expect("search");
        pages.push(lsns(&page));
        assert!(
            u64::try_from(pages.len()).unwrap() <= MAX_LSN,
            "more pages than the suite makes entries"
        );
        match page.next {
            Some(next) => query.after = Some(next),
            None => return pages,
        }
    }
}

pub fn terms_match_as_substrings_ignoring_case(index: &mut dyn Searchable) {
    load(
        index,
        &[
            text(1, "Connection REFUSED by zigbuild"),
            text(2, "connection reset"),
            text(3, "refused"),
        ],
    );
    assert_eq!(found(index, &query(&["connection refused"])), [1]);
    assert_eq!(found(index, &query(&["connection"])), [1, 2]);
    assert_eq!(found(index, &query(&["REFUSED", "zig"])), [1]);
    assert_eq!(found(index, &query(&["nnection re"])), [1, 2]);
    assert_eq!(found(index, &query(&["absent"])), Vec::<u64>::new());
}

pub fn terms_are_never_query_syntax(index: &mut dyn Searchable) {
    load(
        index,
        &[
            text(1, "error: ENOENT reading /etc/hosts"),
            text(2, "git commit --no-verify"),
            text(3, "cats and dogs"),
            text(4, r#"say "hi" now"#),
            text(5, "a NEAR(b) OR c*"),
        ],
    );
    assert_eq!(found(index, &query(&["error: ENOENT"])), [1]);
    assert_eq!(found(index, &query(&["/etc/hosts"])), [1]);
    assert_eq!(found(index, &query(&["--no-verify"])), [2]);
    assert_eq!(found(index, &query(&["and"])), [3]);
    assert_eq!(found(index, &query(&[r#""hi" n"#])), [4]);
    assert_eq!(found(index, &query(&["NEAR(b) OR c*"])), [5]);
}

pub fn folding_follows_the_trigram_tokenizer(index: &mut dyn Searchable) {
    load(
        index,
        &[
            text(1, "viele Grüße"),
            text(2, "İstanbul"),
            text(3, "istanbul"),
            text(4, "\u{212A}elvin"),
        ],
    );
    assert_eq!(found(index, &query(&["GRÜẞE"])), [1]);
    assert_eq!(found(index, &query(&["İSTANBUL"])), [2]);
    assert_eq!(found(index, &query(&["ISTANBUL"])), [3]);
    assert_eq!(found(index, &query(&["kelvin"])), [4]);
}

pub fn short_terms_only_narrow(index: &mut dyn Searchable) {
    load(index, &[text(1, "ab cdef"), text(2, "cdef"), text(3, "ab")]);
    assert_eq!(found(index, &query(&["cdef", "ab"])), [1]);
    assert_eq!(found(index, &query(&["cdef", "x"])), Vec::<u64>::new());
}

pub fn malformed_queries_are_refused(index: &mut dyn Searchable) {
    load(index, &[text(1, "abc")]);
    let refused = |query: &Query| {
        index
            .search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .expect_err("refused")
    };
    assert!(matches!(
        refused(&query(&["ab", "c"])),
        SearchError::ShortTerms
    ));
    assert!(matches!(
        refused(&query(&["abc", ""])),
        SearchError::EmptyTerm
    ));
    assert!(matches!(
        refused(&query(&["a\0bc"])),
        SearchError::NulInTerm(_)
    ));
    assert!(matches!(
        refused(&Query {
            exclude: vec!["x\0".to_owned()],
            ..query(&["abc"])
        }),
        SearchError::NulInTerm(_)
    ));
    for limit in [0, super::MAX_LIMIT + 1] {
        assert!(matches!(
            refused(&Query {
                limit,
                ..Query::default()
            }),
            SearchError::Limit(_)
        ));
    }
    let many: Vec<String> = (0..=super::MAX_TERMS).map(|i| format!("t{i:03}")).collect();
    assert!(matches!(
        refused(&Query {
            terms: many,
            ..Query::default()
        }),
        SearchError::TooMany { list: "terms", .. }
    ));
    assert!(matches!(
        refused(&Query {
            filter: Filter {
                tools: vec!["Bash".to_owned(); super::MAX_LISTED + 1],
                ..Filter::default()
            },
            ..Query::default()
        }),
        SearchError::TooMany { list: "tools", .. }
    ));
    assert!(matches!(
        refused(&query(&[&"t".repeat(super::MAX_TERM_BYTES + 1)])),
        SearchError::TooLong { list: "terms", .. }
    ));
    assert!(matches!(
        refused(&Query {
            filter: Filter {
                exclude_sessions: vec![whole("s"); super::MAX_LISTED + 1],
                ..Filter::default()
            },
            ..Query::default()
        }),
        SearchError::TooMany {
            list: "excluded sessions",
            ..
        }
    ));
    let tools = |len: usize| Query {
        filter: Filter {
            tools: vec!["t".repeat(len)],
            ..Filter::default()
        },
        ..Query::default()
    };
    let max = Parsers::MAX_TOOL_AND_CALL_BYTES;
    assert!(matches!(
        refused(&tools(max + 1)),
        SearchError::TooLong { list: "tools", len, max: refused_over }
            if len == max + 1 && refused_over == max
    ));
    index
        .search(
            &tools(max),
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .expect("a tool as long as a parser keeps one");
}

pub fn excluded_terms_reject(index: &mut dyn Searchable) {
    load(
        index,
        &[
            text(1, "error and Panic"),
            text(2, "error alone"),
            text(3, "panic alone"),
        ],
    );
    let excluding = |terms: &[&str], exclude: &[&str]| Query {
        exclude: exclude.iter().map(|&term| term.to_owned()).collect(),
        ..query(terms)
    };
    assert_eq!(found(index, &excluding(&["error"], &["PANIC"])), [2]);
    assert_eq!(found(index, &excluding(&[], &["panic"])), [2]);
    assert_eq!(found(index, &excluding(&[], &["R"])), [3]);
}

pub fn no_terms_lists_newest_first(index: &mut dyn Searchable) {
    load(
        index,
        &[
            dated(1, Some(30), None, "c"),
            dated(2, Some(10), None, "a"),
            dated(3, Some(20), None, "b"),
        ],
    );
    let page = index
        .search(
            &Query::default(),
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    assert_eq!(lsns(&page), [1, 3, 2]);
}

pub fn filters_narrow(index: &mut dyn Searchable) {
    let tool = |lsn, kind, tool: Option<&str>, session| Parsed {
        kind,
        tool: tool.map(str::to_owned),
        ..dated(lsn, Some(i64::try_from(lsn).unwrap() * 10), session, "text")
    };
    load(
        index,
        &[
            tool(1, Kind::ToolCall, Some("Bash"), Some("s1")),
            tool(2, Kind::ToolOutput, Some("Bash"), Some("s1")),
            tool(3, Kind::ToolCall, Some("Read"), Some("s2")),
            tool(4, Kind::Prompt, None, None),
            dated(5, None, Some("s2"), "text"),
        ],
    );
    let filtered = |filter: Filter| {
        found(
            index,
            &Query {
                filter,
                ..query(&["text"])
            },
        )
    };
    assert_eq!(
        filtered(Filter {
            time: Some(Timestamp(20)..Timestamp(40)),
            ..Filter::default()
        }),
        [2, 3]
    );
    assert_eq!(
        filtered(Filter {
            sessions: vec![whole("s1")],
            ..Filter::default()
        }),
        [1, 2]
    );
    assert_eq!(
        filtered(Filter {
            exclude_sessions: vec![prefix("s1", 8)],
            ..Filter::default()
        }),
        [3, 4, 5]
    );
    assert_eq!(
        filtered(Filter {
            kinds: vec![Kind::ToolCall, Kind::Prompt],
            ..Filter::default()
        }),
        [1, 3, 4]
    );
    assert_eq!(
        filtered(Filter {
            tools: vec!["Bash".to_owned()],
            ..Filter::default()
        }),
        [1, 2]
    );
    assert_eq!(
        filtered(Filter {
            sessions: vec![prefix("s2", 3)],
            kinds: vec![Kind::ToolCall],
            ..Filter::default()
        }),
        [3]
    );
}

fn timeline() -> Vec<Parsed> {
    vec![
        dated(1, Some(50), None, "event"),
        dated(2, None, None, "event"),
        dated(3, Some(10), None, "event"),
        dated(4, Some(50), None, "event"),
        dated(5, Some(-5), None, "event"),
        dated(6, None, None, "event"),
        dated(7, Some(30), None, "event"),
    ]
}

pub fn time_orders_page_to_exhaustion(index: &mut dyn Searchable) {
    load(index, &timeline());
    for terms in [&[][..], &["event"]] {
        let ordered = |order| {
            pages(
                index,
                &Query {
                    order,
                    limit: 3,
                    ..query(terms)
                },
            )
        };
        assert_eq!(
            ordered(Order::Newest),
            [vec![4, 1, 7], vec![3, 5, 6], vec![2]]
        );
        assert_eq!(
            ordered(Order::Oldest),
            [vec![2, 6, 5], vec![3, 7, 1], vec![4]]
        );
    }
    let exact = pages(
        index,
        &Query {
            order: Order::Oldest,
            limit: 7,
            ..Query::default()
        },
    );
    assert_eq!(exact, [vec![2, 6, 5, 3, 7, 1, 4]]);
}

pub fn relevance_ranks_and_pages(index: &mut dyn Searchable) {
    load(
        index,
        &[
            dated(
                1,
                Some(1),
                None,
                "needle in a long haystack of words and words",
            ),
            dated(2, Some(2), None, "needle needle needle"),
            dated(3, Some(3), None, "no match here"),
            dated(4, Some(4), None, "a needle"),
            dated(5, Some(5), None, "needle, then another needle"),
        ],
    );
    let all = index
        .search(
            &query(&["needle"]),
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    assert_eq!(lsns(&all), [2, 5, 4, 1]);
    let paged = pages(
        index,
        &Query {
            limit: 3,
            ..query(&["needle"])
        },
    );
    assert_eq!(paged.concat(), lsns(&all));
    assert_eq!(paged.len(), 2);
}

/// Two docs whose scores are equal as real numbers, below the 100 best,
/// where no recency is blended in, and whose floating-point sums differ
/// with the order the terms are added in.
pub fn terms_in_any_order_rank_alike(index: &mut dyn Searchable) {
    let mut docs: Vec<Parsed> = (1..=100)
        .map(|lsn| text(lsn, "foo foo foo bar bar bar baz baz baz"))
        .collect();
    docs.push(text(101, "foo bar bar baz baz baz!"));
    docs.push(text(102, "foo foo bar bar bar baz!"));
    load(index, &docs);
    let ranked = |terms: &[&str]| {
        ranked_hits(
            index,
            &Query {
                limit: super::MAX_LIMIT,
                ..query(terms)
            },
        )
    };
    let ranked_in_order = ranked(&["foo", "bar", "baz"]);
    assert_eq!(ranked_in_order.len(), 102);
    assert_eq!(ranked(&["baz", "foo", "bar"]), ranked_in_order);
    assert_eq!(ranked(&["bar", "baz", "foo"]), ranked_in_order);
}

pub fn collapse_keeps_one_hit_per_session(index: &mut dyn Searchable) {
    load(
        index,
        &[
            dated(1, Some(10), Some("a"), "word"),
            dated(2, Some(20), Some("b"), "word word word"),
            dated(3, Some(30), Some("a"), "word word"),
            dated(4, Some(40), None, "word"),
            dated(5, Some(50), Some("b"), "word"),
            dated(6, Some(60), None, "word"),
            dated(7, Some(70), Some("c"), "word"),
        ],
    );
    let collapsed = |order, terms: &[&str], limit| {
        pages(
            index,
            &Query {
                order,
                collapse: Some(Collapse::Session),
                limit,
                ..query(terms)
            },
        )
        .concat()
    };
    for limit in [1, 2, 10] {
        for terms in [&[][..], &["word"]] {
            assert_eq!(collapsed(Order::Newest, terms, limit), [7, 6, 5, 4, 3]);
            assert_eq!(collapsed(Order::Oldest, terms, limit), [1, 2, 4, 6, 7]);
        }
        let session = |lsn: u64| {
            [
                Some("a"),
                Some("b"),
                Some("a"),
                None,
                Some("b"),
                None,
                Some("c"),
            ][usize::try_from(lsn).unwrap() - 1]
        };
        let mut seen = Vec::new();
        let best: Vec<u64> = lsns(
            &index
                .search(
                    &query(&["word"]),
                    &PlainSeal,
                    &Interrupt::NEVER,
                    &Counts::default(),
                )
                .unwrap(),
        )
        .into_iter()
        .filter(|&lsn| {
            session(lsn).is_none_or(|session| {
                let first = !seen.contains(&session);
                seen.push(session);
                first
            })
        })
        .collect();
        assert_eq!(collapsed(Order::Relevance, &["word"], limit), best);
        assert_eq!(best.len(), 5);
    }
}

/// Loads the docs of two trees and of an unrelated session `q`, up to LSN
/// 7, and with `whole` up to LSN 10, and returns the LSN loaded to.
///
/// - `s` with subagent `s/a`, whose docs store `s` as their main session and
///   whose entries state the link to `s`, as Claude Code's do;
/// - `p` with child `c`, whose docs store `c` and whose link to `p` comes at
///   LSN 8 from an entry without docs.
///
/// Every doc holds the same text, so that `Relevance` ranks them by time.
fn trees(index: &mut dyn Searchable, whole: bool) -> u64 {
    index.reset(HEADER).expect("reset");
    let docs = [
        dated(1, Some(10), Some("s"), "word"),
        dated(2, Some(20), None, "word").of("s/a", Some("s")),
        dated(3, Some(30), Some("q"), "word"),
        dated(4, Some(40), Some("p"), "word"),
        dated(5, Some(50), Some("c"), "word"),
        dated(6, Some(60), None, "word").of("s/a", Some("s")),
        dated(7, Some(15), Some("s"), "word"),
    ];
    apply_links(index, 7, docs, [link(2, "s/a", "s"), link(6, "s/a", "s")]);
    if !whole {
        return 7;
    }
    apply_links(
        index,
        10,
        [
            dated(9, Some(90), Some("q"), "word"),
            dated(10, Some(100), Some("c"), "word"),
        ],
        [link(8, "c", "p")],
    );
    10
}

fn keeping(sessions: &[&str], order: Order, terms: &[&str], limit: u16) -> Query {
    Query {
        order,
        limit,
        filter: Filter {
            sessions: sessions.iter().map(|session| whole(session)).collect(),
            ..Filter::default()
        },
        ..query(terms)
    }
}

fn excluding(sessions: &[&str], order: Order, limit: u16) -> Query {
    Query {
        order,
        limit,
        filter: Filter {
            exclude_sessions: sessions.iter().map(|session| whole(session)).collect(),
            ..Filter::default()
        },
        ..Query::default()
    }
}

/// Returns `oldest` as each order lists it, with `Relevance` under a term
/// all docs hold.
fn in_every_order(oldest: &[u64]) -> [(Order, &'static [&'static str], Vec<u64>); 4] {
    let newest: Vec<u64> = oldest.iter().rev().copied().collect();
    [
        (Order::Oldest, &[], oldest.to_vec()),
        (Order::Newest, &[], newest.clone()),
        (Order::Newest, &["word"], newest.clone()),
        (Order::Relevance, &["word"], newest),
    ]
}

pub fn a_kept_session_returns_its_tree_in_order_across_pages(index: &mut dyn Searchable) {
    trees(index, true);
    for (kept, oldest) in [
        (&["s"][..], &[1, 7, 2, 6][..]),
        (&["p"], &[4, 5, 10]),
        (&["c"], &[5, 10]),
        (&["q"], &[3, 9]),
        (&["s", "p"], &[1, 7, 2, 4, 5, 6, 10]),
        (&["s", "s/a"], &[1, 7, 2, 6]),
    ] {
        for (order, terms, expected) in in_every_order(oldest) {
            for limit in [1, 2, 10] {
                let query = keeping(kept, order, terms, limit);
                assert_eq!(pages(index, &query).concat(), expected, "{query:?}");
            }
        }
    }
}

pub fn an_excluded_session_leaves_its_tree_out(index: &mut dyn Searchable) {
    trees(index, true);
    for (excluded, oldest) in [
        (&["s"][..], &[3, 4, 5, 9, 10][..]),
        (&["p"], &[1, 7, 2, 3, 6, 9]),
        (&["s/a"], &[1, 7, 3, 4, 5, 9, 10]),
        (&["c"], &[1, 7, 2, 3, 4, 6, 9]),
        (&["s", "p"], &[3, 9]),
    ] {
        for limit in [1, 2, 10] {
            let query = excluding(excluded, Order::Oldest, limit);
            assert_eq!(pages(index, &query).concat(), oldest, "{query:?}");
        }
    }
    let both = Query {
        filter: Filter {
            sessions: vec![whole("s"), whole("q")],
            exclude_sessions: vec![whole("s/a")],
            ..Filter::default()
        },
        ..oldest(10)
    };
    assert_eq!(pages(index, &both).concat(), [1, 7, 3, 9]);
}

pub fn a_kept_subagent_returns_its_own_docs(index: &mut dyn Searchable) {
    trees(index, true);
    for (order, terms, expected) in in_every_order(&[2, 6]) {
        let query = keeping(&["s/a"], order, terms, 1);
        assert_eq!(pages(index, &query).concat(), expected, "{query:?}");
    }
}

pub fn a_link_stated_after_a_page_s_position_does_not_change_it(index: &mut dyn Searchable) {
    trees(index, false);
    let kept = keeping(&["p", "q"], Order::Oldest, &[], 1);
    let excluded = excluding(&["p"], Order::Oldest, 1);
    let first = |index: &dyn Searchable, query: &Query| {
        index
            .search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .expect("search")
    };
    let kept_first = first(index, &kept);
    let excluded_first = first(index, &excluded);
    assert_eq!(lsns(&kept_first), [3]);
    assert_eq!(lsns(&excluded_first), [1]);
    assert_eq!(trees(index, true), 10);
    let rest = |query: &Query, page: Page| {
        pages(
            index,
            &Query {
                after: page.next,
                ..query.clone()
            },
        )
        .concat()
    };
    assert_eq!(rest(&kept, kept_first), [4]);
    assert_eq!(rest(&excluded, excluded_first), [7, 2, 3, 5, 6]);
    assert_eq!(pages(index, &kept).concat(), [3, 4, 5, 9, 10]);
    assert_eq!(pages(index, &excluded).concat(), [1, 7, 2, 3, 6, 9]);
}

/// A named session whose own link comes after its docs, which store their
/// parent as their main session.
pub fn a_kept_session_s_own_docs_pass_before_its_link(index: &mut dyn Searchable) {
    index.reset(HEADER).expect("reset");
    apply(
        index,
        2,
        [
            dated(1, Some(1), None, "word").of("n", Some("m")),
            dated(2, Some(2), Some("m"), "word"),
        ],
    );
    for (order, terms, expected) in in_every_order(&[1]) {
        let query = keeping(&["n"], order, terms, 1);
        assert_eq!(pages(index, &query).concat(), expected, "{query:?}");
    }
    assert_eq!(found(index, &keeping(&["m"], Order::Oldest, &[], 10)), [2]);
    apply_links(index, 3, [], [link(3, "n", "m")]);
    assert_eq!(found(index, &keeping(&["n"], Order::Oldest, &[], 10)), [1]);
    assert_eq!(
        found(index, &keeping(&["m"], Order::Oldest, &[], 10)),
        [1, 2]
    );
}

/// A child whose docs store its parent as their main session, with its link
/// stated after them.
pub fn a_child_s_docs_wait_for_its_link(index: &mut dyn Searchable) {
    index.reset(HEADER).expect("reset");
    apply(
        index,
        2,
        [
            dated(1, Some(1), None, "word").of("c", Some("p")),
            dated(2, Some(2), Some("p"), "word"),
        ],
    );
    for (order, terms, expected) in in_every_order(&[2]) {
        let query = keeping(&["p"], order, terms, 1);
        assert_eq!(pages(index, &query).concat(), expected, "{query:?}");
    }
    assert_eq!(
        found(index, &excluding(&["p"], Order::Oldest, 10)),
        [1],
        "the child is not in the tree yet"
    );
    apply_links(index, 3, [], [link(3, "c", "p")]);
    for (order, terms, expected) in in_every_order(&[1, 2]) {
        let query = keeping(&["p"], order, terms, 1);
        assert_eq!(pages(index, &query).concat(), expected, "{query:?}");
    }
    assert_eq!(
        found(index, &excluding(&["p"], Order::Oldest, 10)),
        [0_u64; 0]
    );
}

/// Loads `c0` to `c17`, each `c{i}` with one doc at LSN `i + 1` whose entry
/// states the link from `c{i}` to `c{i - 1}`. Each doc stores its session's
/// parent as its main session if `parent_mains`, else its own session.
fn chain(index: &mut dyn Searchable, parent_mains: bool) {
    index.reset(HEADER).expect("reset");
    let name = |i: u64| format!("c{i}");
    let docs: Vec<Parsed> = (0..=17)
        .map(|i| {
            let main = (parent_mains && i > 0).then(|| name(i - 1));
            dated(i + 1, Some(i64::try_from(i).unwrap()), None, "word")
                .of(&name(i), main.as_deref())
        })
        .collect();
    let links: Vec<ParsedLink> = (1..=17)
        .map(|i| link(i + 1, &name(i), &name(i - 1)))
        .collect();
    apply_links(index, 18, docs, links);
}

pub fn cycles_and_long_chains_end_the_walk(index: &mut dyn Searchable) {
    for parent_mains in [true, false] {
        chain(index, parent_mains);
        let within: Vec<u64> = (1..=17).collect();
        for (order, terms, expected) in in_every_order(&within) {
            let query = keeping(&["c0"], order, terms, 10);
            assert_eq!(pages(index, &query).concat(), expected, "{query:?}");
        }
        let query = keeping(&["c1"], Order::Oldest, &[], 10);
        assert_eq!(pages(index, &query).concat(), (2..=18).collect::<Vec<_>>());
        assert_eq!(
            pages(index, &excluding(&["c1"], Order::Oldest, 10)).concat(),
            [1]
        );
        assert_eq!(
            pages(index, &excluding(&["c0"], Order::Oldest, 10)).concat(),
            [18]
        );
    }
    index.reset(HEADER).expect("reset");
    apply_links(
        index,
        3,
        [
            dated(1, Some(1), Some("a"), "word"),
            dated(2, Some(2), Some("b"), "word"),
            dated(3, Some(3), Some("d"), "word"),
        ],
        [link(1, "a", "b"), link(2, "b", "a")],
    );
    for named in ["a", "b"] {
        let query = keeping(&[named], Order::Oldest, &[], 1);
        assert_eq!(pages(index, &query).concat(), [1, 2], "{named}");
        let query = excluding(&[named], Order::Oldest, 1);
        assert_eq!(pages(index, &query).concat(), [3], "{named}");
    }
}

fn collapsed(order: Order, terms: &[&str], limit: u16) -> Query {
    Query {
        order,
        limit,
        collapse: Some(Collapse::Session),
        ..query(terms)
    }
}

/// Returns how a hit prints `session`'s handle among the sessions `names`.
fn printed_among(session: &str, names: &[&str]) -> Printed {
    Printed::handle(&handle(session).0, names.iter().map(|name| handle(name).0))
}

/// Follows `query` page by page, returning each hit's LSN with the handle it
/// prints.
fn hits_with_handles(index: &dyn Searchable, query: &Query) -> Vec<(u64, Option<Printed>)> {
    let mut query = query.clone();
    let mut hits = Vec::new();
    loop {
        let page = index
            .search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .expect("search");
        hits.extend(
            page.hits
                .iter()
                .map(|hit| (lsn_of(hit), hit.session.clone())),
        );
        match page.next {
            Some(next) => query.after = Some(next),
            None => return hits,
        }
    }
}

/// A session whose subagents' docs store it as their main session is
/// offered for an ambiguous start by the doc `sessions` lists it by: its
/// hit in a search with no terms, collapsed by session, newest first.
pub fn a_claude_code_session_is_offered_by_the_doc_sessions_lists_it_by(
    index: &mut dyn Searchable,
) {
    trees(index, true);
    let listed = index
        .search(
            &collapsed(Order::Newest, &[], super::MAX_LIMIT),
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .expect("search");
    let printed = Some(printed_among("s", &["s", "s/a", "q", "p", "c"]));
    let hit = (listed.hits.iter())
        .find(|hit| hit.session == printed)
        .expect("a hit of s");
    assert_eq!(lsn_of(hit), 6);
    let offered = index.newest_of(handle("s")).expect("newest_of");
    assert_eq!(offered.id.lsn.0, 6);
    assert_eq!((offered.ts, offered.kind), (hit.ts, hit.kind));
}

pub fn a_collapsed_search_lists_main_sessions(index: &mut dyn Searchable) {
    let held = ["s", "s/a", "q", "p", "c"];
    let printed = |session: &str| Some(printed_among(session, &held));
    trees(index, false);
    for limit in [1, 2, 10] {
        let query = collapsed(Order::Oldest, &[], limit);
        assert_eq!(
            hits_with_handles(index, &query),
            [
                (1, printed("s")),
                (3, printed("q")),
                (4, printed("p")),
                (5, printed("c")),
            ],
            "{query:?}"
        );
    }
    trees(index, true);
    for limit in [1, 2, 10] {
        for (order, terms, expected) in [
            (Order::Oldest, &[][..], [(1, "s"), (3, "q"), (4, "p")]),
            (Order::Newest, &[], [(10, "p"), (9, "q"), (6, "s")]),
            (Order::Newest, &["word"], [(10, "p"), (9, "q"), (6, "s")]),
            (Order::Relevance, &["word"], [(10, "p"), (9, "q"), (6, "s")]),
        ] {
            let query = collapsed(order, terms, limit);
            let expected: Vec<_> = expected
                .iter()
                .map(|&(lsn, session)| (lsn, printed(session)))
                .collect();
            assert_eq!(hits_with_handles(index, &query), expected, "{query:?}");
            let kept = Query {
                filter: Filter {
                    sessions: vec![whole("s/a"), whole("c")],
                    ..Filter::default()
                },
                ..query
            };
            let expected: Vec<_> = match order {
                Order::Oldest => vec![(2, printed("s")), (5, printed("p"))],
                _ => vec![(10, printed("p")), (6, printed("s"))],
            };
            assert_eq!(hits_with_handles(index, &kept), expected, "{kept:?}");
        }
    }
}

/// Loads an Antigravity-shaped tree: `r`, a parent no doc names, whose
/// child `k` has docs, and `x`, a session of its own. The link is stated by
/// an entry without docs.
fn a_parent_without_a_row(index: &mut dyn Searchable) {
    index.reset(HEADER).expect("reset");
    apply_links(
        index,
        3,
        [
            dated(1, Some(1), Some("k"), "word"),
            dated(3, Some(3), Some("x"), "word"),
        ],
        [link(2, "k", "r")],
    );
}

/// A main session reached by a link alone has no row: a collapsed hit and
/// `sessions` print its handle, and a start of it names its tree.
pub fn a_main_session_without_a_row_names_its_tree(index: &mut dyn Searchable) {
    a_parent_without_a_row(index);
    let printed_r = printed_among("r", &["k", "x", "r"]);
    assert_eq!(
        hits_with_handles(index, &collapsed(Order::Oldest, &[], 1)),
        [
            (1, Some(printed_r.clone())),
            (3, Some(printed_among("x", &["k", "x", "r"])))
        ]
    );
    let listed = search_ok(index, &collapsed(Order::Newest, &[], super::MAX_LIMIT));
    let printed: Vec<_> = listed.hits.iter().map(|hit| hit.session.clone()).collect();
    assert_eq!(
        printed,
        [
            Some(printed_among("x", &["k", "x", "r"])),
            Some(printed_r.clone())
        ]
    );
    let start: HandlePrefix = printed_r.0.parse().unwrap();
    let session = Query {
        order: Order::Oldest,
        ..sessions_query(vec![start.clone()], vec![])
    };
    assert_eq!(pages(index, &session).concat(), [1]);
    for (order, terms, expected) in in_every_order(&[1]) {
        let query = keeping(&["r"], order, terms, 1);
        assert_eq!(pages(index, &query).concat(), expected, "{query:?}");
    }
    let excluded = Query {
        order: Order::Oldest,
        ..sessions_query(vec![], vec![start])
    };
    assert_eq!(pages(index, &excluded).concat(), [3]);
    let offered = index.newest_of(handle("r")).expect("newest_of");
    assert_eq!(offered.id.lsn.0, 1);
}

/// A start is stale when it begins no handle of a session with a row or of
/// a parent no doc names whose tree holds a doc whose stored main session
/// is in it.
pub fn a_start_naming_no_session_the_index_holds_is_stale(index: &mut dyn Searchable) {
    let stale = |index: &dyn Searchable, start: HandlePrefix| {
        let refused = index.search(
            &sessions_query(vec![start.clone()], vec![]),
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        );
        assert!(
            matches!(refused, Err(SearchError::UnknownSession(Input::Session(0)))),
            "{start:?}: {refused:?}"
        );
    };
    a_parent_without_a_row(index);
    apply_links(
        index,
        6,
        [dated(6, Some(6), Some("i"), "word").of("i", Some("m"))],
        [link(4, "orphan", "r"), link(5, "c", "e"), link(6, "i", "p")],
    );
    for name in ["nobody", "orphan", "c", "e", "p"] {
        stale(index, whole(name));
    }
    assert_eq!(found(index, &keeping(&["r"], Order::Oldest, &[], 10)), [1]);
    let [named, linked] = crate::index::conformance::CROWDED;
    for link_of_linked in [link(2, "q", linked), link(2, linked, "q")] {
        index.reset(HEADER).expect("reset");
        apply_links(
            index,
            2,
            [dated(1, Some(1), Some(named), "word")],
            [link_of_linked],
        );
        assert_eq!(
            index.printed_session(handle(named)).unwrap(),
            Printed(hex::encode(handle(named).0)[..8].to_owned())
        );
        for start in [prefix(linked, 9), whole(linked), whole("q")] {
            stale(index, start);
        }
    }
}

/// A session with a row prints as long as it takes to tell it from the
/// nearest parent no doc names below it, not from a farther one.
pub fn a_session_prints_past_the_nearest_parent_without_a_row_below_it(index: &mut dyn Searchable) {
    let mut crowded = crate::index::conformance::CROWDED;
    crowded.sort_unstable_by_key(|name| handle(name));
    let [nearer, named] = crowded;
    let farther = (0..1000)
        .map(|n| format!("p{n}"))
        .find(|name| handle(name) < handle(nearer))
        .expect("a session below");
    index.reset(HEADER).expect("reset");
    apply_links(
        index,
        3,
        [
            dated(1, Some(1), Some(named), "word"),
            dated(2, Some(2), Some("k"), "word"),
            dated(3, Some(3), Some("j"), "word"),
        ],
        [link(2, "k", nearer), link(3, "j", &farther)],
    );
    let expected = printed_among(named, &["k", "j", nearer, &farther, named]);
    assert_eq!(expected.0.len(), 9);
    assert_eq!(index.printed_session(handle(named)).unwrap(), expected);
}

/// A parent no doc names stays held once a later link gives it a parent of
/// its own, and that parent is held too.
pub fn a_session_without_a_row_stays_held_once_it_has_a_parent(index: &mut dyn Searchable) {
    a_parent_without_a_row(index);
    apply_links(index, 4, [], [link(4, "r", "g")]);
    for name in ["r", "g"] {
        assert_eq!(
            found(index, &keeping(&[name], Order::Oldest, &[], 10)),
            [1],
            "{name}"
        );
    }
    let names = ["k", "x", "r", "g"];
    let start: HandlePrefix = printed_among("r", &names).0.parse().unwrap();
    assert_eq!(found(index, &sessions_query(vec![start], vec![])), [1]);
    assert_eq!(
        hits_with_handles(index, &collapsed(Order::Oldest, &[], 10))[0],
        (1, Some(printed_among("g", &names)))
    );
}

/// A parent no doc names, whose handle shares its first 8 hex digits with
/// that of a session with a row, prints one digit more than they share,
/// and is offered for their start by the newest doc whose stored main
/// session is in its tree.
pub fn a_session_without_a_row_is_offered_by_its_tree_s_newest_doc(index: &mut dyn Searchable) {
    let [first, second] = crate::index::conformance::CROWDED;
    for (without_a_row, named) in [(first, second), (second, first)] {
        crowded_with_a_parent_without_a_row(index, without_a_row, named);
    }
}

fn crowded_with_a_parent_without_a_row(
    index: &mut dyn Searchable,
    without_a_row: &str,
    named: &str,
) {
    index.reset(HEADER).expect("reset");
    apply_links(
        index,
        5,
        [
            dated(1, Some(5), Some("k"), "older child"),
            dated(2, Some(9), Some("j"), "newer child"),
            dated(3, Some(7), Some(named), "named"),
            dated(5, Some(20), Some("i"), "under another main").of("i", Some("m")),
        ],
        [
            link(4, "k", without_a_row),
            link(4, "j", without_a_row),
            link(5, "i", without_a_row),
        ],
    );
    let sessions = ["k", "j", named, "i", "m", without_a_row];
    let printed = |name: &str| printed_among(name, &sessions);
    assert_eq!(printed(without_a_row).0.len(), 9);
    assert_eq!(
        index.printed_session(handle(without_a_row)).unwrap(),
        printed(without_a_row)
    );
    assert_eq!(
        index.printed_session(handle(named)).unwrap(),
        printed(named)
    );
    let refused = index.search(
        &sessions_query(vec!["08af2042".parse().unwrap()], vec![]),
        &PlainSeal,
        &Interrupt::NEVER,
        &Counts::default(),
    );
    let Err(SearchError::Ambiguous(ambiguous)) = refused else {
        panic!("not ambiguous: {refused:?}");
    };
    let candidates: Vec<_> = (ambiguous.candidates.iter())
        .map(|candidate| {
            (
                candidate.handle.clone(),
                candidate.ts,
                candidate.text.as_str(),
            )
        })
        .collect();
    let mut expected = vec![
        (printed(without_a_row), Some(Timestamp(9)), "newer child"),
        (printed(named), Some(Timestamp(7)), "named"),
    ];
    expected.sort_by(|a, b| a.0.0.cmp(&b.0.0));
    assert_eq!(candidates, expected);
    assert!(!ambiguous.more);
}

pub fn a_link_stated_after_a_page_s_position_does_not_change_the_page_of_a_parent_without_a_row(
    index: &mut dyn Searchable,
) {
    index.reset(HEADER).expect("reset");
    apply_links(
        index,
        3,
        [
            dated(1, Some(1), Some("k"), "word"),
            dated(3, Some(3), Some("k"), "word"),
        ],
        [link(2, "k", "r")],
    );
    let query = keeping(&["r"], Order::Oldest, &[], 1);
    let first = search_ok(index, &query);
    assert_eq!(lsns(&first), [1]);
    apply_links(
        index,
        5,
        [dated(4, Some(2), Some("l"), "word")],
        [link(5, "l", "r")],
    );
    let later = Query {
        after: first.next,
        ..query.clone()
    };
    assert_eq!(pages(index, &later).concat(), [3]);
    assert_eq!(pages(index, &query).concat(), [1, 4, 3]);
}

pub fn a_link_stated_after_a_page_s_position_does_not_change_a_collapsed_page(
    index: &mut dyn Searchable,
) {
    trees(index, false);
    let query = collapsed(Order::Oldest, &[], 1);
    let first = index
        .search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
        .expect("search");
    assert_eq!(lsns(&first), [1]);
    trees(index, true);
    let later = Query {
        after: first.next,
        ..query.clone()
    };
    assert_eq!(pages(index, &later).concat(), [3, 4, 5]);
    assert_eq!(pages(index, &query).concat(), [1, 3, 4]);
}

pub fn a_collapsed_walk_ends_on_long_chains_and_cycles(index: &mut dyn Searchable) {
    for (parent_mains, oldest) in [(true, &[1][..]), (false, &[1, 18])] {
        chain(index, parent_mains);
        for limit in [1, 10] {
            let query = collapsed(Order::Oldest, &[], limit);
            assert_eq!(pages(index, &query).concat(), oldest, "{query:?}");
            let query = collapsed(Order::Newest, &["word"], limit);
            let newest: Vec<u64> = (if parent_mains { &[18][..] } else { &[17, 18] })
                .iter()
                .rev()
                .copied()
                .collect();
            assert_eq!(pages(index, &query).concat(), newest, "{query:?}");
        }
        if !parent_mains {
            let names: Vec<String> = (0..=17).map(|i| format!("c{i}")).collect();
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            let hits = hits_with_handles(index, &collapsed(Order::Oldest, &[], 1));
            assert_eq!(
                hits,
                [
                    (1, Some(printed_among("c0", &names))),
                    (18, Some(printed_among("c1", &names))),
                ]
            );
        }
    }
    index.reset(HEADER).expect("reset");
    apply_links(
        index,
        3,
        [
            dated(1, Some(1), Some("a"), "word"),
            dated(2, Some(2), Some("b"), "word"),
            dated(3, Some(3), Some("d"), "word"),
        ],
        [link(1, "a", "b"), link(2, "b", "a")],
    );
    for limit in [1, 10] {
        let query = collapsed(Order::Oldest, &[], limit);
        assert_eq!(pages(index, &query).concat(), [1, 2, 3], "{query:?}");
    }
}

fn sessions_query(sessions: Vec<HandlePrefix>, exclude_sessions: Vec<HandlePrefix>) -> Query {
    Query {
        filter: Filter {
            sessions,
            exclude_sessions,
            ..Filter::default()
        },
        ..Query::default()
    }
}

/// Returns `count` session names whose handles start with `digit`, none
/// of them in `taken`.
fn starting_with(digit: char, count: usize, taken: &[String]) -> Vec<String> {
    let names: Vec<String> = (0..10_000)
        .map(|i| format!("s{i}"))
        .filter(|name| hex::encode(handle(name).0).starts_with(digit) && !taken.contains(name))
        .take(count)
        .collect();
    assert_eq!(names.len(), count, "too few handles start with {digit}");
    names
}

/// Loads two docs for each of seven sessions whose handles start with `0`
/// and two that start with `1`, the later doc of each its newest, and
/// returns the sessions' names. The newest doc of a session starting with
/// `0` has a character across byte [`SNIPPET_BYTES`].
fn crowded(index: &mut dyn Searchable) -> (Vec<String>, Vec<String>) {
    let zeros = starting_with('0', 7, &[]);
    let ones = starting_with('1', 2, &[]);
    let mut docs = Vec::new();
    for (i, session) in (0..).zip(zeros.iter().chain(&ones)) {
        docs.push(dated(
            2 * i + 1,
            Some(100 - i64::try_from(i).unwrap()),
            Some(session),
            "old",
        ));
        let newest = if zeros.contains(session) {
            format!("a{}{session}", "é".repeat(SNIPPET_BYTES))
        } else {
            format!("newest of {session}")
        };
        docs.push(dated(2 * i + 2, Some(200), Some(session), &newest));
    }
    load(index, &docs);
    (zeros, ones)
}

pub fn a_session_prefix_of_any_length_resolves(index: &mut dyn Searchable) {
    let (zeros, ones) = crowded(index);
    let all: Vec<&String> = zeros.iter().chain(&ones).collect();
    for (i, session) in (0..).zip(&all) {
        let digits = hex::encode(handle(session).0);
        for len in 1..=32 {
            let shared = all
                .iter()
                .filter(|other| hex::encode(handle(other).0).starts_with(&digits[..len]))
                .count();
            let mut query = sessions_query(vec![prefix(session, len)], Vec::new());
            let searched = index.search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default());
            if shared == 1 {
                assert_eq!(
                    lsns(&searched.expect("search")),
                    [2 * i + 2, 2 * i + 1],
                    "{session} {len}"
                );
                query.filter.sessions[0] = digits[..len].to_ascii_uppercase().parse().unwrap();
                assert_eq!(
                    lsns(
                        &index
                            .search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
                            .unwrap()
                    ),
                    [2 * i + 2, 2 * i + 1]
                );
                let excluded = sessions_query(Vec::new(), vec![prefix(session, len)]);
                let rest = found(index, &excluded);
                assert_eq!(rest.len(), 2 * all.len() - 2);
                assert!(!rest.contains(&(2 * i + 1)));
            } else {
                assert!(
                    matches!(searched, Err(SearchError::Ambiguous(_))),
                    "{session} {len}: {searched:?}"
                );
            }
        }
    }
}

pub fn an_ambiguous_prefix_offers_at_most_five_sessions(index: &mut dyn Searchable) {
    let (zeros, ones) = crowded(index);
    let ambiguous = |query: &Query| match index.search(
        query,
        &PlainSeal,
        &Interrupt::NEVER,
        &Counts::default(),
    ) {
        Err(SearchError::Ambiguous(ambiguous)) => ambiguous,
        other => panic!("{query:?}: {other:?}"),
    };
    let in_order = |names: &[String]| {
        let mut handles: Vec<(SessionHandle, String)> = names
            .iter()
            .map(|name| (handle(name), name.clone()))
            .collect();
        handles.sort_unstable();
        handles
    };
    let offered = |ambiguous: &Ambiguous| -> Vec<Printed> {
        ambiguous
            .candidates
            .iter()
            .map(|candidate| candidate.handle.clone())
            .collect()
    };
    let printed = |name: &String| index.printed_session(handle(name)).unwrap();
    let zero = ambiguous(&sessions_query(vec!["0".parse().unwrap()], Vec::new()));
    assert_eq!(zero.input, Input::Session(0));
    assert!(zero.more);
    let first: Vec<Printed> = in_order(&zeros)
        .iter()
        .take(MAX_CANDIDATES)
        .map(|(_, name)| printed(name))
        .collect();
    assert_eq!(offered(&zero), first);
    let one = ambiguous(&sessions_query(Vec::new(), vec!["1".parse().unwrap()]));
    assert_eq!(one.input, Input::ExcludedSession(0));
    assert!(!one.more);
    let both: Vec<Printed> = in_order(&ones)
        .iter()
        .map(|(_, name)| printed(name))
        .collect();
    assert_eq!(offered(&one), both);
    let newest = |name: &String| {
        let candidate = zero
            .candidates
            .iter()
            .chain(&one.candidates)
            .find(|candidate| candidate.handle == printed(name));
        candidate.cloned()
    };
    let mut cut = 0;
    for name in zeros.iter().chain(&ones) {
        let Some(candidate) = newest(name) else {
            continue;
        };
        let (text, len) = if zeros.contains(name) {
            cut += 1;
            let text = format!("a{}", "é".repeat(SNIPPET_BYTES / 2 - 1));
            assert_eq!(text.len(), SNIPPET_BYTES - 1);
            (text, 1 + 2 * SNIPPET_BYTES + name.len())
        } else {
            let text = format!("newest of {name}");
            let len = text.len();
            (text, len)
        };
        assert_eq!(
            candidate,
            Candidate {
                handle: printed(name),
                ts: Some(Timestamp(200)),
                kind: Kind::Other,
                text,
                len: len as u64,
                tool: None,
                session: None,
                opens_cursor: false,
            }
        );
    }
    assert_eq!(cut, MAX_CANDIDATES);
}

pub fn a_prefix_of_six_sessions_has_more_and_of_five_has_not(index: &mut dyn Searchable) {
    let six = starting_with('0', 6, &[]);
    for count in [5, 6] {
        let docs: Vec<Parsed> = (1..)
            .zip(&six[..count])
            .map(|(lsn, session)| dated(lsn, Some(1), Some(session), "text"))
            .collect();
        load(index, &docs);
        let query = sessions_query(vec!["0".parse().unwrap()], Vec::new());
        let Err(SearchError::Ambiguous(ambiguous)) =
            index.search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
        else {
            panic!("{count} sessions start with 0");
        };
        assert_eq!(ambiguous.candidates.len(), MAX_CANDIDATES, "{count}");
        assert_eq!(ambiguous.more, count > MAX_CANDIDATES, "{count}");
    }
}

pub fn crowded_handles_print_one_digit_past_what_they_share(index: &mut dyn Searchable) {
    let [first, second] = crate::index::conformance::CROWDED;
    let subagent = format!("{first}/a");
    load(
        index,
        &[
            dated(1, Some(1), Some(first), "text").of(&subagent, Some(first)),
            dated(2, Some(2), Some(second), "text").of(second, None),
            dated(3, Some(3), Some("s"), "text").of("s", None),
            dated(4, Some(4), Some("s"), "text").of(first, None),
        ],
    );
    let printed =
        |digits: [u8; 16], len: usize| Some(Printed(hex::encode(digits)[..len].to_owned()));
    let expected = [
        printed(handle(&subagent).0, 8),
        printed(handle(second).0, 9),
        printed(handle("s").0, 8),
        printed(handle(first).0, 9),
    ];
    let page = index
        .search(
            &Query {
                order: Order::Oldest,
                ..Query::default()
            },
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    let hits: Vec<_> = page.hits.iter().map(|hit| hit.session.clone()).collect();
    assert_eq!(hits, expected);
    let entries: Vec<_> = (1..=4).map(checkpoint).collect();
    let metas: Vec<_> = index
        .docs_of(&entries)
        .unwrap()
        .into_iter()
        .map(|docs| {
            let [meta] = &docs.expect("held").docs[..] else {
                panic!("one doc an entry");
            };
            meta.session.clone()
        })
        .collect();
    assert_eq!(metas, expected);
}

pub fn an_unknown_prefix_is_stale(index: &mut dyn Searchable) {
    let (zeros, _) = crowded(index);
    let unknown: HandlePrefix = "2".parse().unwrap();
    let refused = |query: &Query| {
        index
            .search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .expect_err("refused")
    };
    assert!(matches!(
        refused(&sessions_query(
            vec![whole(&zeros[0]), unknown.clone()],
            Vec::new()
        )),
        SearchError::UnknownSession(Input::Session(1))
    ));
    assert!(matches!(
        refused(&sessions_query(Vec::new(), vec![unknown.clone()])),
        SearchError::UnknownSession(Input::ExcludedSession(0))
    ));
    let gone = whole("never loaded");
    assert!(matches!(
        refused(&sessions_query(vec![gone], Vec::new())),
        SearchError::UnknownSession(Input::Session(0))
    ));
    index.rewind(Lsn(2)).unwrap();
    assert!(matches!(
        index
            .search(
                &sessions_query(vec![whole(&zeros[1])], Vec::new()),
                &PlainSeal,
                &Interrupt::NEVER,
                &Counts::default()
            )
            .expect_err("refused"),
        SearchError::UnknownSession(Input::Session(0))
    ));
}

pub fn the_first_input_that_fails_is_named(index: &mut dyn Searchable) {
    let (zeros, _) = crowded(index);
    let ambiguous: HandlePrefix = "0".parse().unwrap();
    let unknown: HandlePrefix = "2".parse().unwrap();
    let known = whole(&zeros[0]);
    let refused = |query: &Query| {
        index
            .search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .expect_err("refused")
    };
    assert!(matches!(
        refused(&sessions_query(
            vec![ambiguous.clone()],
            vec![unknown.clone()]
        )),
        SearchError::Ambiguous(Ambiguous {
            input: Input::Session(0),
            ..
        })
    ));
    assert!(matches!(
        refused(&sessions_query(
            vec![known.clone()],
            vec![known.clone(), unknown.clone(), ambiguous.clone()]
        )),
        SearchError::UnknownSession(Input::ExcludedSession(1))
    ));
    let first = index
        .search(
            &Query {
                order: Order::Oldest,
                limit: 1,
                ..Query::default()
            },
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    let forged = Cursor {
        lsn: Lsn(5),
        chain: *b"forged!!",
        ..unsealed(&first.next.expect("more pages"))
    };
    let unfiltered = oldest(1);
    let stale = Query {
        after: Some(sealed(&unfiltered, &forged)),
        ..unfiltered
    };
    assert!(matches!(
        refused(&Query {
            filter: sessions_query(vec![unknown], Vec::new()).filter,
            ..stale.clone()
        }),
        SearchError::UnknownSession(Input::Session(0))
    ));
    assert!(matches!(refused(&stale), SearchError::StaleCursor(Lsn(5))));
}

pub fn hits_carry_their_handles_as_printed(index: &mut dyn Searchable) {
    let zeros = starting_with('0', 2, &[]);
    let docs = [
        dated(1, Some(1), Some(&zeros[0]), "text").of(&zeros[0], None),
        dated(2, Some(2), Some(&zeros[1]), "text"),
        dated(3, Some(3), None, "text"),
    ];
    load(index, &docs);
    let page = index
        .search(
            &Query {
                order: Order::Oldest,
                ..query(&["text"])
            },
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    let printed = |name: &str| {
        let others = zeros.iter().map(|other| handle(other).0);
        Some(Printed::handle(&handle(name).0, others))
    };
    let [one, two, three] = &page.hits[..] else {
        panic!("three hits, got {:?}", page.hits);
    };
    assert_eq!(one.session, printed(&zeros[0]));
    assert_eq!(two.session, printed(&zeros[1]));
    assert_eq!(three.session, None);
}

pub fn crowded_references_print_one_letter_past_what_they_share(index: &mut dyn Searchable) {
    index.reset(HEADER).unwrap();
    let chains = [
        chain_of("0d54d8fca1", '3'),
        chain_of("0d54d8fca2", '3'),
        chain_of("0d54d8fd", '3'),
        chain_of("0d54d8fca1", '4'),
        chain_of("0e00000001", '3'),
        chain_of("0e00000002", '3'),
        chain_of("", 'f'),
    ];
    let docs: Vec<Parsed> = [1, 2, 3, 5, 7]
        .into_iter()
        .map(|lsn| text(lsn, "text"))
        .collect();
    apply_chains(index, &chains, docs);
    let page = index
        .search(
            &Query {
                order: Order::Oldest,
                ..Query::default()
            },
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    let references: Vec<&str> = page
        .hits
        .iter()
        .map(|hit| hit.reference.0.as_str())
        .collect();
    let spelled = |lsn: usize, len: usize| letters(&chains[lsn - 1])[..len].to_owned();
    assert_eq!(
        references,
        [
            spelled(1, 10),
            spelled(2, 10),
            spelled(3, 8),
            spelled(5, 8),
            spelled(7, 8),
        ]
    );
    for (hit, lsn) in page.hits.iter().zip([1, 2, 3, 5, 7]) {
        assert_eq!(
            index
                .resolve_entry(&hit.reference.0.parse().unwrap())
                .unwrap(),
            EntryResolution::One(Checkpoint {
                lsn: Lsn(lsn),
                topic_chain: chains[usize::try_from(lsn).unwrap() - 1],
            }),
            "{}",
            hit.reference.0
        );
    }
}

pub fn hits_carry_their_doc_and_entry(index: &mut dyn Searchable) {
    index.reset(HEADER).unwrap();
    let call = Parsed {
        kind: Kind::ToolCall,
        tool: Some("Bash".to_owned()),
        call: Some("toolu_1".to_owned()),
        ..dated(2, Some(7), Some("s"), "run the tests")
    };
    let passed = format!("tests passed{}", " ok".repeat(SNIPPET_BYTES));
    let output = Parsed {
        kind: Kind::ToolOutput,
        call: Some("toolu_1".to_owned()),
        ..dated(4, Some(8), Some("s"), &passed)
    };
    apply(index, 3, [call]);
    apply(index, 5, [output]);
    let page = index
        .search(
            &Query {
                order: Order::Oldest,
                ..query(&["TESTS"])
            },
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    let [first, second] = &page.hits[..] else {
        panic!("two hits, got {:?}", page.hits);
    };
    assert_eq!(
        first.reference,
        Printed(letters(&checkpoint(2).topic_chain)[..8].to_owned())
    );
    assert_eq!(first.len, 13);
    assert_eq!(first.ts, Some(Timestamp(7)));
    assert_eq!(
        first.session,
        Some(Printed(hex::encode(handle("s").0)[..8].to_owned()))
    );
    assert_eq!(first.kind, Kind::ToolCall);
    assert_eq!(first.tool.as_deref(), Some("Bash"));
    assert_eq!(first.snippet.text, "run the tests");
    assert_eq!(first.snippet.matches, [8..13]);
    assert_eq!(
        second.reference,
        Printed(letters(&checkpoint(4).topic_chain)[..8].to_owned())
    );
    assert_eq!(second.kind, Kind::ToolOutput);
    assert_eq!(second.tool.as_deref(), Some("Bash"));
    assert!(second.snippet.text.len() <= SNIPPET_BYTES);
    assert_eq!(second.len, passed.len() as u64);
    assert_eq!(
        found(
            index,
            &Query {
                filter: Filter {
                    tools: vec!["Bash".to_owned()],
                    ..Filter::default()
                },
                ..Query::default()
            }
        ),
        [2, 4]
    );
}

pub fn a_hit_prints_its_output_s_tool_from_the_calls_up_to_its_page(index: &mut dyn Searchable) {
    load(index, &[output(1, "o1", "x"), text(2, "event")]);
    let newest = |limit, after| Query {
        limit,
        after,
        ..Query::default()
    };
    let first = index
        .search(
            &newest(1, None),
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    assert_eq!(lsns(&first), [2]);
    apply(index, 3, [call(3, "c1", "x", "Bash")]);
    let tool_of_1 = |page: &Page| {
        let hit = (page.hits.iter())
            .find(|hit| lsn_of(hit) == 1)
            .expect("the output's hit");
        hit.tool.clone()
    };
    let rest = index
        .search(
            &newest(super::MAX_LIMIT, first.next),
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    assert_eq!(tool_of_1(&rest), None);
    let fresh = index
        .search(
            &newest(super::MAX_LIMIT, None),
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    assert_eq!(tool_of_1(&fresh), Some("Bash".to_owned()));
}

pub fn a_tool_filter_matches_only_the_tool_stored(index: &mut dyn Searchable) {
    load(
        index,
        &[
            output(1, "o1", "x"),
            call(2, "c1", "x", "Bash"),
            output(3, "o2", "x"),
        ],
    );
    let bash = Query {
        filter: Filter {
            tools: vec!["Bash".to_owned()],
            ..Filter::default()
        },
        ..Query::default()
    };
    assert_eq!(found(index, &bash), [2, 3]);
    let unfiltered = index
        .search(
            &Query::default(),
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        )
        .unwrap();
    let tools: Vec<_> = (unfiltered.hits.iter())
        .map(|hit| (lsn_of(hit), hit.tool.as_deref()))
        .collect();
    assert_eq!(
        tools,
        [(3, Some("Bash")), (2, Some("Bash")), (1, Some("Bash"))]
    );
}

pub fn later_pages_see_the_index_as_the_first(index: &mut dyn Searchable) {
    load(index, &timeline());
    for order in [Order::Newest, Order::Relevance] {
        let at = index.position().unwrap().lsn.0;
        let first = index
            .search(
                &Query {
                    order,
                    limit: 2,
                    ..query(&["event"])
                },
                &PlainSeal,
                &Interrupt::NEVER,
                &Counts::default(),
            )
            .unwrap();
        apply(index, at + 1, [dated(at + 1, Some(99), None, "event")]);
        let mut later = Query {
            order,
            limit: super::MAX_LIMIT,
            after: first.next,
            ..query(&["event"])
        };
        let rest = index
            .search(&later, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .unwrap();
        assert_eq!(
            first.hits.len() + rest.hits.len(),
            usize::try_from(at).unwrap(),
            "{order:?}"
        );
        assert!(lsns(&rest).iter().all(|&lsn| lsn <= at));
        later.after = None;
        let fresh = index
            .search(&later, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .unwrap();
        assert!(lsns(&fresh).contains(&(at + 1)), "{order:?}");
    }
}

fn oldest(limit: u16) -> Query {
    Query {
        order: Order::Oldest,
        limit,
        ..Query::default()
    }
}

pub fn cursors_go_stale_with_the_index(index: &mut dyn Searchable) {
    load(index, &timeline());
    let search = |index: &dyn Searchable, query: &Query| {
        index.search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
    };
    let next = search(index, &oldest(2)).unwrap().next.expect("more pages");
    let later = Query {
        after: Some(next.clone()),
        ..oldest(2)
    };
    let mut other_chain = unsealed(&next);
    other_chain.chain[0] ^= 1;
    let resealed = Query {
        after: Some(sealed(&oldest(2), &other_chain)),
        ..oldest(2)
    };
    assert!(matches!(
        search(index, &resealed),
        Err(SearchError::StaleCursor(Lsn(7)))
    ));
    let mut bytes = next.as_bytes().to_vec();
    bytes[0] ^= 1;
    let edited = Query {
        after: SealedCursor::new(bytes.into()),
        ..oldest(2)
    };
    assert!(matches!(
        search(index, &edited),
        Err(SearchError::CursorUnopened)
    ));
    index.rewind(Lsn(5)).unwrap();
    assert!(matches!(
        search(index, &later),
        Err(SearchError::StaleCursor(Lsn(7)))
    ));
    let refolded: Vec<Digest> = (6..=8)
        .map(|lsn| chain_of(&format!("{lsn:x}f"), '0'))
        .collect();
    apply_chains(index, &refolded, [dated(6, Some(1), None, "event")]);
    assert_eq!(index.checkpoint_at_or_before(Lsn(7)).unwrap().lsn, Lsn(7));
    assert!(matches!(
        search(index, &later),
        Err(SearchError::StaleCursor(Lsn(7)))
    ));
}

/// [`timeline`]'s docs, each in session `s1` but the last, in `s2`.
fn sessions_timeline() -> Vec<Parsed> {
    let mut docs = timeline();
    let last = docs.len() - 1;
    for (i, doc) in docs.iter_mut().enumerate() {
        doc.session = Some(if i == last { "s2" } else { "s1" }.to_owned());
    }
    docs
}

/// Returns `query`'s first page's cursor.
fn first_cursor(index: &dyn Searchable, query: &Query) -> SealedCursor {
    index
        .search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
        .expect("search")
        .next
        .expect("more pages")
}

/// Returns searches that each differ from `base`, which keeps session
/// `s1` and no other filter, in one part of what a cursor is bound to.
fn searches_other_than(base: &Query) -> Vec<Query> {
    let filter = |filter: Filter| Query {
        filter: Filter {
            sessions: vec![whole("s1")],
            ..filter
        },
        ..base.clone()
    };
    vec![
        Query {
            terms: vec!["vent".to_owned()],
            ..base.clone()
        },
        Query {
            terms: vec!["event".to_owned(), "event".to_owned()],
            ..base.clone()
        },
        Query {
            exclude: vec!["other".to_owned()],
            ..base.clone()
        },
        filter(Filter {
            kinds: vec![Kind::Prompt],
            ..Filter::default()
        }),
        filter(Filter {
            tools: vec!["Bash".to_owned()],
            ..Filter::default()
        }),
        Query {
            order: Order::Newest,
            ..base.clone()
        },
        Query {
            order: Order::Relevance,
            ..base.clone()
        },
        Query {
            collapse: Some(Collapse::Session),
            ..base.clone()
        },
        Query {
            filter: Filter {
                sessions: vec![whole("s2")],
                ..Filter::default()
            },
            ..base.clone()
        },
        filter(Filter {
            exclude_sessions: vec![whole("s2")],
            ..Filter::default()
        }),
    ]
}

pub fn cursors_belong_to_their_search(index: &mut dyn Searchable) {
    load(index, &sessions_timeline());
    let base = Query {
        terms: vec!["event".to_owned()],
        filter: Filter {
            sessions: vec![whole("s1")],
            ..Filter::default()
        },
        ..oldest(2)
    };
    let others = searches_other_than(&base);
    let next = first_cursor(index, &base);
    for other in others {
        let refused = index.search(
            &Query {
                after: Some(next.clone()),
                ..other.clone()
            },
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default(),
        );
        assert!(
            matches!(refused, Err(SearchError::CursorUnopened)),
            "{other:?}: {refused:?}"
        );
    }
    let newest = Query {
        order: Order::Newest,
        ..oldest(2)
    };
    let relevance = Query {
        order: Order::Relevance,
        after: Some(first_cursor(index, &newest)),
        ..newest
    };
    assert!(matches!(
        index.search(
            &relevance,
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default()
        ),
        Err(SearchError::CursorUnopened)
    ));
    let next = first_cursor(index, &oldest(2));
    index
        .reset(Header {
            topic: TopicId([8; 16]),
            ..HEADER
        })
        .unwrap();
    apply(index, 7, sessions_timeline());
    let elsewhere = Query {
        after: Some(next),
        ..oldest(2)
    };
    assert!(matches!(
        index.search(
            &elsewhere,
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default()
        ),
        Err(SearchError::CursorUnopened)
    ));
}

/// Follows `query` page by page, returning its hits' LSNs.
fn ranked_hits(index: &dyn Searchable, query: &Query) -> Vec<u64> {
    pages(index, query).concat()
}

pub fn cursors_page_on_with_the_same_search(index: &mut dyn Searchable) {
    let mut docs = sessions_timeline();
    for doc in &mut docs {
        "event and other event".clone_into(&mut doc.text);
        doc.kind = Kind::ToolCall;
        doc.tool = Some("Bash".to_owned());
    }
    load(index, &docs);
    let base = Query {
        terms: vec!["event".to_owned(), "other".to_owned(), "and".to_owned()],
        filter: Filter {
            sessions: vec![prefix("s1", 8)],
            kinds: vec![Kind::ToolCall, Kind::Prompt],
            tools: vec!["Bash".to_owned(), "Read".to_owned()],
            ..Filter::default()
        },
        limit: 2,
        ..Query::default()
    };
    let expected = ranked_hits(index, &base);
    assert_eq!(expected.len(), 6);
    let first = index
        .search(&base, &PlainSeal, &Interrupt::NEVER, &Counts::default())
        .unwrap();
    let pages_on = |change: &dyn Fn(&mut Query)| {
        let mut later = Query {
            after: first.next.clone(),
            ..base.clone()
        };
        change(&mut later);
        let all: Vec<_> = lsns(&first)
            .into_iter()
            .chain(ranked_hits(index, &later))
            .collect();
        assert_eq!(all, expected, "{later:?}");
    };
    pages_on(&|query| query.limit = 3);
    pages_on(&|query| query.terms.reverse());
    pages_on(&|query| query.filter.kinds.reverse());
    pages_on(&|query| query.filter.kinds.push(Kind::Prompt));
    pages_on(&|query| query.filter.tools.reverse());
    pages_on(&|query| query.filter.tools.push("Bash".to_owned()));
    pages_on(&|query| query.filter.sessions = vec![prefix("s1", 12)]);
    pages_on(&|query| query.filter.sessions.push(whole("s1")));
}

pub fn the_first_pages_time_range_holds(index: &mut dyn Searchable) {
    load(index, &timeline());
    let ranged = Query {
        filter: Filter {
            time: Some(Timestamp(0)..Timestamp(40)),
            ..Filter::default()
        },
        ..oldest(1)
    };
    let first = index
        .search(&ranged, &PlainSeal, &Interrupt::NEVER, &Counts::default())
        .unwrap();
    assert_eq!(lsns(&first), [3]);
    let later = Query {
        after: first.next,
        ..oldest(1)
    };
    assert_eq!(pages(index, &later), [vec![7]]);
    assert!(matches!(
        index.search(
            &Query {
                after: later.after,
                ..ranged
            },
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default()
        ),
        Err(SearchError::TimeWithCursor)
    ));
}

pub fn a_search_without_a_header_fails(index: &mut dyn Searchable) {
    assert!(matches!(
        index.search(
            &Query::default(),
            &PlainSeal,
            &Interrupt::NEVER,
            &Counts::default()
        ),
        Err(SearchError::Storage(_))
    ));
}

/// What a search refused as ambiguous offers: the input it names, each
/// session it offers with whether it is flagged, and whether there are more.
fn offered(refused: Result<Page, SearchError>) -> (Input, Vec<(Printed, bool)>, bool) {
    match refused {
        Err(SearchError::Ambiguous(ambiguous)) => (
            ambiguous.input,
            ambiguous
                .candidates
                .into_iter()
                .map(|candidate| (candidate.handle, candidate.opens_cursor))
                .collect(),
            ambiguous.more,
        ),
        other => panic!("not ambiguous: {other:?}"),
    }
}

/// Returns the sessions of `offered` that are flagged.
fn flagged(offered: &[(Printed, bool)]) -> Vec<Printed> {
    offered
        .iter()
        .filter(|(_, flag)| *flag)
        .map(|(handle, _)| handle.clone())
        .collect()
}

/// Loads three docs of `first`, a session whose handle starts with `0` as
/// no other's does, and three without a session, and returns the cursor
/// of the first page of `query`, a doc a page.
fn first_page_of(index: &mut dyn Searchable, first: &str, query: &Query) -> SealedCursor {
    load(
        index,
        &[
            dated(1, Some(1), Some(first), "event"),
            dated(2, Some(2), None, "event"),
            dated(3, Some(3), Some(first), "event"),
            dated(4, Some(4), None, "event"),
            dated(5, Some(5), Some(first), "event"),
            dated(6, Some(6), None, "event"),
        ],
    );
    first_cursor(
        index,
        &Query {
            limit: 1,
            ..query.clone()
        },
    )
}

/// Adds a doc of `session` past the docs [`first_page_of`] loads.
fn add_session(index: &mut dyn Searchable, lsn: u64, session: &str) {
    apply(index, lsn, [dated(lsn, Some(9), Some(session), "event")]);
}

fn zero() -> HandlePrefix {
    "0".parse().unwrap()
}

pub fn an_ambiguous_session_on_a_later_page_flags_the_cursors_session(index: &mut dyn Searchable) {
    let pair = starting_with('0', 2, &[]);
    let (first, second) = (&pair[0], &pair[1]);
    let base = Query {
        limit: 1,
        ..sessions_query(vec![zero()], Vec::new())
    };
    let next = first_page_of(index, first, &base);
    let named = Query {
        limit: 1,
        after: Some(next.clone()),
        ..sessions_query(vec![whole(first)], Vec::new())
    };
    let rest = ranked_hits(index, &named);
    assert_eq!(rest.len(), 2);
    add_session(index, 7, second);
    let search = |index: &dyn Searchable, query: &Query| {
        index.search(query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
    };
    let later = Query {
        after: Some(next.clone()),
        ..base.clone()
    };
    let (input, offered_later, more) = offered(search(index, &later));
    assert_eq!((input, more), (Input::Session(0), false));
    assert_eq!(offered_later.len(), 2);
    let printed_first = index.printed_session(handle(first)).unwrap();
    assert_eq!(
        flagged(&offered_later),
        std::slice::from_ref(&printed_first)
    );
    let in_place = Query {
        filter: Filter {
            sessions: vec![printed_first.0.parse().unwrap()],
            ..Filter::default()
        },
        ..later.clone()
    };
    assert_eq!(ranked_hits(index, &in_place), rest);
    let unflagged = |query: &Query| {
        let (_, offered, _) = offered(search(index, query));
        assert!(flagged(&offered).is_empty(), "{query:?}: {offered:?}");
    };
    unflagged(&base);
    unflagged(&Query {
        terms: vec!["event".to_owned()],
        ..later.clone()
    });
    let mut edited = next.as_bytes().to_vec();
    edited[0] ^= 1;
    unflagged(&Query {
        after: SealedCursor::new(edited.into()),
        ..later.clone()
    });
    let unknown: HandlePrefix = "f".parse().unwrap();
    for sessions in [vec![zero(), zero()], vec![zero(), unknown]] {
        let twice = Query {
            filter: Filter {
                sessions,
                ..Filter::default()
            },
            ..later.clone()
        };
        let (input, offered, _) = offered(search(index, &twice));
        assert_eq!(input, Input::Session(0));
        assert!(flagged(&offered).is_empty(), "{twice:?}");
    }
}

pub fn an_ambiguous_excluded_session_flags_the_cursors_session(index: &mut dyn Searchable) {
    let pair = starting_with('0', 2, &[]);
    let base = Query {
        limit: 1,
        ..sessions_query(Vec::new(), vec![zero()])
    };
    let next = first_page_of(index, &pair[0], &base);
    add_session(index, 7, &pair[1]);
    let later = Query {
        after: Some(next),
        ..base
    };
    let (input, offered, _) =
        offered(index.search(&later, &PlainSeal, &Interrupt::NEVER, &Counts::default()));
    assert_eq!(input, Input::ExcludedSession(0));
    let printed_first = index.printed_session(handle(&pair[0])).unwrap();
    assert_eq!(flagged(&offered), [printed_first]);
}

/// [`PlainSeal`], counting the cursors it is asked to open.
#[derive(Default)]
struct CountingOpens(AtomicUsize);

impl CursorSeal for CountingOpens {
    fn seal(&self, cursor: &Cursor, ad: &CursorAd) -> Result<SealedCursor, super::SealError> {
        PlainSeal.seal(cursor, ad)
    }

    fn open(&self, sealed: &SealedCursor, ad: &CursorAd) -> Option<Cursor> {
        self.0.fetch_add(1, Ordering::Relaxed);
        PlainSeal.open(sealed, ad)
    }
}

/// The cursor's session is the one more than are offered that the search
/// reads to say there are more: it is neither offered nor tried.
pub fn a_session_past_the_candidates_shown_is_not_flagged(index: &mut dyn Searchable) {
    let mut zeros = starting_with('0', MAX_CANDIDATES + 1, &[]);
    zeros.sort_by_key(|name| handle(name));
    let last = zeros.pop().unwrap();
    let base = Query {
        limit: 1,
        ..sessions_query(vec![zero()], Vec::new())
    };
    let next = first_page_of(index, &last, &base);
    for (lsn, name) in (7..).zip(&zeros) {
        add_session(index, lsn, name);
    }
    let later = Query {
        after: Some(next),
        ..base
    };
    let opens = CountingOpens::default();
    let (_, offered, more) =
        offered(index.search(&later, &opens, &Interrupt::NEVER, &Counts::default()));
    assert!(more);
    assert_eq!(offered.len(), MAX_CANDIDATES);
    assert!(flagged(&offered).is_empty(), "{offered:?}");
    assert_eq!(opens.0.load(Ordering::Relaxed), MAX_CANDIDATES);
}

pub fn a_cursor_rewound_past_flags_no_session(index: &mut dyn Searchable) {
    let pair = starting_with('0', 2, &[]);
    let base = Query {
        limit: 1,
        ..sessions_query(vec![zero()], Vec::new())
    };
    let next = first_page_of(index, &pair[0], &base);
    index.rewind(Lsn(4)).unwrap();
    let refolded: Vec<Digest> = (5..=7)
        .map(|lsn| chain_of(&format!("{lsn:x}e"), '0'))
        .collect();
    apply_chains(
        index,
        &refolded,
        [
            dated(5, Some(5), Some(&pair[0]), "event"),
            dated(7, Some(7), Some(&pair[1]), "event"),
        ],
    );
    let later = Query {
        after: Some(next),
        ..base
    };
    let (_, offered, _) =
        offered(index.search(&later, &PlainSeal, &Interrupt::NEVER, &Counts::default()));
    assert_eq!(offered.len(), 2);
    assert!(flagged(&offered).is_empty(), "{offered:?}");
}

pub fn every_session_the_cursor_pages_on_with_is_flagged(index: &mut dyn Searchable) {
    let pair = starting_with('0', 2, &[]);
    let (first, second) = (&pair[0], &pair[1]);
    first_page_of(index, first, &Query::default());
    add_session(index, 7, second);
    add_session(index, 8, first);
    let both = |third: HandlePrefix| Query {
        limit: 1,
        ..sessions_query(vec![whole(first), whole(second), third], Vec::new())
    };
    let next = first_cursor(index, &both(whole(first)));
    let later = Query {
        after: Some(next),
        ..both(zero())
    };
    let (input, offered, _) =
        offered(index.search(&later, &PlainSeal, &Interrupt::NEVER, &Counts::default()));
    assert_eq!(input, Input::Session(2));
    assert_eq!(flagged(&offered).len(), 2, "{offered:?}");
}

const MANY: u64 = 300;

/// [`MANY`] docs that all hold "needle".
fn needles() -> Vec<Parsed> {
    (1..=MANY)
        .map(|lsn| text(lsn, &format!("needle {lsn}")))
        .collect()
}

/// Queries that ask about each of [`needles`]: one ranking them all, and one
/// in a time order whose filter rejects them all.
fn thorough() -> [Query; 2] {
    [
        query(&["needle"]),
        Query {
            order: Order::Newest,
            filter: Filter {
                tools: vec!["absent".to_owned()],
                ..Filter::default()
            },
            ..Query::default()
        },
    ]
}

/// Returns an interrupt that stops a search from its `checks + 1`th check
/// on, and the count of its checks.
pub fn interrupt_after(checks: usize) -> (Interrupt, Arc<AtomicUsize>) {
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&asked);
    let interrupt =
        Interrupt::NEVER.or_when(move || counted.fetch_add(1, Ordering::Relaxed) >= checks);
    (interrupt, asked)
}

pub fn an_interrupted_search_does_not_start(index: &mut dyn Searchable) {
    load(index, &needles());
    let interrupt = Interrupt::NEVER.or_when(|| true);
    for query in thorough() {
        assert!(
            matches!(
                index.search(&query, &PlainSeal, &interrupt, &Counts::default()),
                Err(SearchError::Interrupted)
            ),
            "{query:?}"
        );
    }
}

pub fn a_search_stops_once_interrupted(index: &mut dyn Searchable) {
    load(index, &needles());
    for query in thorough() {
        let (interrupt, asked) = interrupt_after(10);
        assert!(
            matches!(
                index.search(&query, &PlainSeal, &interrupt, &Counts::default()),
                Err(SearchError::Interrupted)
            ),
            "{query:?}"
        );
        let asked = asked.load(Ordering::Relaxed);
        assert!(
            (11..usize::try_from(MANY).unwrap()).contains(&asked),
            "{query:?}: {asked} checks"
        );
    }
}

pub fn an_interrupted_search_leaves_nothing_behind(index: &mut dyn Searchable) {
    for query in thorough() {
        load(index, &needles());
        let whole = index
            .search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
            .expect("search");
        assert!(matches!(
            index.search(
                &query,
                &PlainSeal,
                &interrupt_after(10).0,
                &Counts::default()
            ),
            Err(SearchError::Interrupted)
        ));
        load(index, &needles());
        assert_eq!(
            index
                .search(&query, &PlainSeal, &Interrupt::NEVER, &Counts::default())
                .expect("search"),
            whole
        );
    }
}

/// Every doc holds the term, so both implementations feed the same docs:
/// each one up to where the page ends.
pub fn a_search_counts_the_docs_it_takes_and_checks(index: &mut dyn Searchable) {
    let docs: Vec<Parsed> = (1..=6)
        .map(|lsn| Parsed {
            kind: if lsn % 2 == 0 {
                Kind::Prompt
            } else {
                Kind::Response
            },
            ..text(lsn, &format!("needle {lsn}"))
        })
        .collect();
    load(index, &docs);
    let counted = |query: Query| {
        let counts = Counts::default();
        let page = index
            .search(&query, &PlainSeal, &Interrupt::NEVER, &counts)
            .expect("search");
        (counts.candidates(), counts.checked(), page.hits.len())
    };
    let newest = |query: Query| Query {
        order: Order::Newest,
        limit: 2,
        ..query
    };
    assert_eq!(
        counted(Query {
            limit: 2,
            ..query(&["needle"])
        }),
        (6, 6, 2)
    );
    assert_eq!(counted(newest(query(&["needle"]))), (3, 3, 2));
    let prompts = Query {
        filter: Filter {
            kinds: vec![Kind::Prompt],
            ..Filter::default()
        },
        limit: 40,
        ..newest(query(&["needle"]))
    };
    assert_eq!(counted(prompts), (6, 3, 3));
    assert_eq!(counted(newest(Query::default())), (0, 0, 2));
    let excluding = Query {
        exclude: vec!["zzz".to_owned()],
        ..Query::default()
    };
    assert_eq!(counted(newest(excluding)), (0, 3, 2));
}

/// Cursors of every order, with and without a time range, at the extremes
/// of each field.
fn cursors() -> Vec<Cursor> {
    let key = |ts, lsn, n| TimeKey {
        ts: Timestamp(ts),
        doc: DocId { lsn: Lsn(lsn), n },
    };
    let afters = [
        After::Rank(0),
        After::Rank(usize::MAX),
        After::Newest(key(i64::MIN, 0, 0)),
        After::Newest(key(i64::MAX, u64::MAX, u32::MAX)),
        After::Oldest(key(i64::MIN, u64::MAX, 0)),
        After::Oldest(key(-1, 1, u32::MAX)),
    ];
    let times = [
        None,
        Some(Timestamp(i64::MIN)..Timestamp(i64::MAX)),
        Some(Timestamp(0)..Timestamp(0)),
    ];
    (0u8..)
        .zip(afters)
        .flat_map(|(i, after)| {
            times.clone().map(move |time| Cursor {
                lsn: Lsn(if i % 2 == 0 { 0 } else { u64::MAX }),
                chain: [i; Cursor::CHAIN_LEN],
                after,
                time,
            })
        })
        .collect()
}

fn ad() -> CursorAd {
    CursorAd::new(
        HEADER.topic,
        &Query::default(),
        &HashSet::new(),
        &HashSet::new(),
    )
}

pub fn a_cursor_opens_as_sealed(seal: &dyn CursorSeal) {
    for cursor in cursors() {
        let sealed = seal.seal(&cursor, &ad()).expect("seal");
        assert_eq!(seal.open(&sealed, &ad()), Some(cursor));
    }
}

pub fn a_cursor_opens_under_its_associated_data_alone(seal: &dyn CursorSeal) {
    let sealed = seal.seal(&cursors()[3], &ad()).expect("seal");
    for bit in 0..256 {
        let mut other = ad();
        other.0[bit / 8] ^= 1 << (bit % 8);
        assert_eq!(seal.open(&sealed, &other), None, "bit {bit}");
    }
}

pub fn every_sealed_cursor_has_one_length(seal: &dyn CursorSeal) {
    let lengths: HashSet<usize> = cursors()
        .iter()
        .map(|cursor| seal.seal(cursor, &ad()).expect("seal").as_bytes().len())
        .collect();
    assert_eq!(lengths.len(), 1, "{lengths:?}");
    assert!(lengths.iter().all(|&len| len <= MAX_CURSOR));
}
