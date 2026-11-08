//! Conformance suite for [`Search`] implementations.
//!
//! Instantiate it with [`search_conformance!`](crate::search_conformance),
//! passing an expression that returns an empty index that also searches.

#![allow(clippy::missing_panics_doc, reason = "test cases assert")]
#![allow(clippy::single_range_in_vec_init, reason = "expected match ranges")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use super::{
    After, Collapse, Cursor, EntryRef, Filter, Interrupt, Order, Page, Query, Search, SearchError,
};
use crate::index::conformance::{HEADER, apply, checkpoint, doc};
use crate::index::{Doc, IndexWrite, Kind, MAX_ID_BYTES, SessionId, Timestamp};
use crate::log::{Digest, Lsn};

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
            excluded_texts_and_sessions_are_left_out,
            excluded_entries_are_left_out_or_reported,
            time_orders_page_to_exhaustion,
            relevance_ranks_and_pages,
            collapse_keeps_one_hit_per_session,
            hits_carry_their_doc_and_entry,
            later_pages_see_the_index_as_the_first,
            cursors_go_stale_with_the_index,
            cursors_belong_to_their_order,
            an_interrupted_search_does_not_start,
            a_search_stops_once_interrupted,
            an_interrupted_search_leaves_nothing_behind,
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

fn text(lsn: u64, text: &str) -> Doc {
    doc(lsn, 0, &format!("r{lsn}"), text)
}

fn dated(lsn: u64, ts: Option<i64>, session: Option<&str>, text: &str) -> Doc {
    Doc {
        ts: ts.map(Timestamp),
        session: session.map(SessionId::from),
        ..self::text(lsn, text)
    }
}

/// Resets `index` and applies `docs`, up to the last doc's LSN.
fn load(index: &mut dyn Searchable, docs: &[Doc]) {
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

fn lsns(page: &Page) -> Vec<u64> {
    page.hits.iter().map(|hit| hit.doc.lsn.0).collect()
}

fn found(index: &dyn Searchable, query: &Query) -> Vec<u64> {
    let mut found = lsns(&index.search(query, &Interrupt::NEVER).expect("search"));
    found.sort_unstable();
    found
}

/// Follows `query` page by page, returning each page's LSNs.
fn pages(index: &dyn Searchable, query: &Query) -> Vec<Vec<u64>> {
    let mut query = query.clone();
    let mut pages = Vec::new();
    loop {
        let page = index.search(&query, &Interrupt::NEVER).expect("search");
        pages.push(lsns(&page));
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
    let refused = |query: &Query| index.search(query, &Interrupt::NEVER).expect_err("refused");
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
            exclude_texts: vec![Digest::of(b""); super::MAX_EXCLUDED + 1],
            ..Query::default()
        }),
        SearchError::TooMany {
            list: "excluded texts",
            ..
        }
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
                sessions: vec![SessionId("s".repeat(MAX_ID_BYTES + 1))],
                ..Filter::default()
            },
            ..Query::default()
        }),
        SearchError::TooLong {
            list: "sessions",
            ..
        }
    ));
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
    let page = index.search(&Query::default(), &Interrupt::NEVER).unwrap();
    assert_eq!(lsns(&page), [1, 3, 2]);
    assert!(page.hits.iter().all(|hit| hit.score.is_none()));
}

pub fn filters_narrow(index: &mut dyn Searchable) {
    let tool = |lsn, kind, tool: Option<&str>, session| Doc {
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
            sessions: vec!["s1".into()],
            ..Filter::default()
        }),
        [1, 2]
    );
    assert_eq!(
        filtered(Filter {
            exclude_sessions: vec!["s1".into()],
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
            sessions: vec!["s2".into()],
            kinds: vec![Kind::ToolCall],
            ..Filter::default()
        }),
        [3]
    );
}

pub fn excluded_texts_and_sessions_are_left_out(index: &mut dyn Searchable) {
    load(
        index,
        &[
            dated(1, None, Some("s1"), "same text"),
            dated(2, None, Some("s2"), "same text"),
            dated(3, None, None, "other text"),
        ],
    );
    let all = index.search(&query(&["text"]), &Interrupt::NEVER).unwrap();
    let same = all.hits.iter().find(|hit| hit.doc.lsn == Lsn(1)).unwrap();
    assert_eq!(same.text, Digest::of(b"same text"));
    let excluding = Query {
        exclude_texts: vec![same.text],
        ..query(&["text"])
    };
    assert_eq!(found(index, &excluding), [3]);
}

pub fn excluded_entries_are_left_out_or_reported(index: &mut dyn Searchable) {
    load(
        index,
        &[
            text(1, "text one"),
            text(2, "text two"),
            text(3, "text three"),
        ],
    );
    let held = EntryRef {
        lsn: Lsn(2),
        topic_chain: checkpoint(2).topic_chain,
    };
    let stale = EntryRef {
        lsn: Lsn(3),
        topic_chain: checkpoint(1).topic_chain,
    };
    let past = EntryRef {
        lsn: Lsn(9),
        topic_chain: checkpoint(9).topic_chain,
    };
    let page = index
        .search(
            &Query {
                exclude_entries: vec![held, stale, past],
                ..query(&["text"])
            },
            &Interrupt::NEVER,
        )
        .unwrap();
    let mut shown = lsns(&page);
    shown.sort_unstable();
    assert_eq!(shown, [1, 3]);
    assert_eq!(page.ignored, [1, 2]);
}

fn timeline() -> Vec<Doc> {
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
        .search(&query(&["needle"]), &Interrupt::NEVER)
        .unwrap();
    assert_eq!(lsns(&all)[0], 2);
    assert_eq!(all.hits.len(), 4);
    let scores: Vec<f32> = all.hits.iter().map(|hit| hit.score.unwrap()).collect();
    assert!(scores.windows(2).all(|w| w[0] >= w[1]), "{scores:?}");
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
        let best: Vec<u64> = lsns(&index.search(&query(&["word"]), &Interrupt::NEVER).unwrap())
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

pub fn hits_carry_their_doc_and_entry(index: &mut dyn Searchable) {
    index.reset(HEADER).unwrap();
    let call = Doc {
        kind: Kind::ToolCall,
        tool: Some("Bash".to_owned()),
        call: Some("toolu_1".to_owned()),
        ..dated(2, Some(7), Some("s"), "run the tests")
    };
    let output = Doc {
        kind: Kind::ToolOutput,
        call: Some("toolu_1".to_owned()),
        ..dated(4, Some(8), Some("s"), "tests passed")
    };
    apply(index, 3, [call]);
    apply(index, 5, [output]);
    let page = index
        .search(
            &Query {
                order: Order::Oldest,
                ..query(&["TESTS"])
            },
            &Interrupt::NEVER,
        )
        .unwrap();
    assert_eq!(page.at, Lsn(5));
    let [first, second] = &page.hits[..] else {
        panic!("two hits, got {:?}", page.hits);
    };
    assert_eq!(first.entry.lsn, Lsn(2));
    assert_eq!(first.entry.topic_chain, checkpoint(2).topic_chain);
    assert_eq!(first.text, Digest::of(b"run the tests"));
    assert_eq!(first.ts, Some(Timestamp(7)));
    assert_eq!(first.session, Some(SessionId::from("s")));
    assert_eq!(first.kind, Kind::ToolCall);
    assert_eq!(first.tool.as_deref(), Some("Bash"));
    assert_eq!(first.snippet.text, "run the tests");
    assert_eq!(first.snippet.matches, [8..13]);
    assert_eq!(second.entry.topic_chain, checkpoint(4).topic_chain);
    assert_eq!(second.kind, Kind::ToolOutput);
    assert_eq!(second.tool.as_deref(), Some("Bash"));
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

pub fn later_pages_see_the_index_as_the_first(index: &mut dyn Searchable) {
    load(index, &timeline());
    for order in [Order::Newest, Order::Relevance] {
        let first = index
            .search(
                &Query {
                    order,
                    limit: 2,
                    ..query(&["event"])
                },
                &Interrupt::NEVER,
            )
            .unwrap();
        let at = first.at.0;
        apply(index, at + 1, [dated(at + 1, Some(99), None, "event")]);
        let mut later = Query {
            order,
            limit: super::MAX_LIMIT,
            after: first.next,
            ..query(&["event"])
        };
        let rest = index.search(&later, &Interrupt::NEVER).unwrap();
        assert_eq!(rest.at, first.at);
        assert_eq!(
            first.hits.len() + rest.hits.len(),
            usize::try_from(at).unwrap(),
            "{order:?}"
        );
        assert!(rest.hits.iter().all(|hit| hit.doc.lsn.0 <= at));
        later.after = None;
        assert!(index.search(&later, &Interrupt::NEVER).unwrap().at > first.at);
    }
}

pub fn cursors_go_stale_with_the_index(index: &mut dyn Searchable) {
    load(index, &timeline());
    let first = index
        .search(
            &Query {
                order: Order::Oldest,
                limit: 2,
                ..Query::default()
            },
            &Interrupt::NEVER,
        )
        .unwrap();
    let next = first.next.expect("more pages");
    index.rewind(Lsn(5)).unwrap();
    let stale = Query {
        order: Order::Oldest,
        after: Some(next),
        ..Query::default()
    };
    assert!(matches!(
        index.search(&stale, &Interrupt::NEVER),
        Err(SearchError::StaleCursor(Lsn(7)))
    ));
    let forged = Query {
        after: Some(Cursor {
            at: crate::index::Checkpoint {
                lsn: Lsn(5),
                topic_chain: Digest::of(b"forged"),
            },
            ..next
        }),
        ..stale
    };
    assert!(matches!(
        index.search(&forged, &Interrupt::NEVER),
        Err(SearchError::StaleCursor(Lsn(5)))
    ));
}

pub fn cursors_belong_to_their_order(index: &mut dyn Searchable) {
    load(index, &timeline());
    let first = index
        .search(
            &Query {
                order: Order::Oldest,
                limit: 2,
                ..Query::default()
            },
            &Interrupt::NEVER,
        )
        .unwrap();
    let next = first.next.expect("more pages");
    assert!(matches!(next.after, After::Oldest(_)));
    for (order, terms) in [
        (Order::Newest, &[][..]),
        (Order::Relevance, &[][..]),
        (Order::Relevance, &["event"]),
    ] {
        let query = Query {
            order,
            after: Some(next),
            ..query(terms)
        };
        assert!(
            matches!(
                index.search(&query, &Interrupt::NEVER),
                Err(SearchError::CursorOrder)
            ),
            "{order:?} {terms:?}"
        );
    }
}

const MANY: u64 = 300;

/// [`MANY`] docs that all hold "needle".
fn needles() -> Vec<Doc> {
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
    for interrupt in [
        Interrupt::new(Some(Instant::now())),
        Interrupt::NEVER.or_when(|| true),
    ] {
        for query in thorough() {
            assert!(
                matches!(
                    index.search(&query, &interrupt),
                    Err(SearchError::Interrupted)
                ),
                "{interrupt:?} {query:?}"
            );
        }
    }
}

pub fn a_search_stops_once_interrupted(index: &mut dyn Searchable) {
    load(index, &needles());
    for query in thorough() {
        let (interrupt, asked) = interrupt_after(10);
        assert!(
            matches!(
                index.search(&query, &interrupt),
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
        let whole = index.search(&query, &Interrupt::NEVER).expect("search");
        assert!(matches!(
            index.search(&query, &interrupt_after(10).0),
            Err(SearchError::Interrupted)
        ));
        load(index, &needles());
        assert_eq!(
            index.search(&query, &Interrupt::NEVER).expect("search"),
            whole
        );
    }
}
