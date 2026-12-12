use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::num::NonZeroU64;
use std::ops::RangeInclusive;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use taipe_core::index::IndexRead;
use taipe_core::log::StorageError;
use taipe_core::search::{MAX_LIMIT, Order, Query, RELEVANCE_CAP, TimeKey, fold};
use taipe_sqlite::SqliteIndexReader;

use crate::{Xorshift, at, json_lines};

/// An index read once: each doc's text with its case folded, its place in
/// the time orders, and the docs that hold each trigram.
pub struct Survey {
    texts: Vec<String>,
    keys: Vec<TimeKey>,
    trigrams: HashMap<[char; 3], Vec<u32>>,
}

/// What a search finds for a query in a surveyed index.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Measured {
    /// The hits the search returns on all the query's pages, following
    /// its cursor: every doc the query matches, but under
    /// [`Order::Relevance`] only the newest [`RELEVANCE_CAP`] of them.
    pub hits: u64,
    /// The candidates the index proposes that the SQLite search takes for
    /// the query's first page, as `docs/spec/search.md` "Counts" states.
    pub candidates: u64,
}

impl Survey {
    const SCAN: usize = 4096;

    /// Reads every doc up to `index`'s position.
    ///
    /// # Errors
    ///
    /// Returns the error of reading `index`.
    pub fn of(index: &dyn IndexRead) -> Result<Self, StorageError> {
        let upto = index.position()?.lsn;
        let mut survey = Self {
            texts: Vec::new(),
            keys: Vec::new(),
            trigrams: HashMap::new(),
        };
        let mut after = None;
        loop {
            let docs = index.scan(after, upto, Self::SCAN)?;
            let Some(last) = docs.last() else {
                return Ok(survey);
            };
            after = Some(last.id);
            for doc in docs {
                let n = u32::try_from(survey.texts.len()).expect("fewer than 2^32 docs");
                let chars: Vec<char> = doc.text.chars().map(fold).collect();
                let mut trigrams: Vec<[char; 3]> =
                    chars.windows(3).map(|w| [w[0], w[1], w[2]]).collect();
                trigrams.sort_unstable();
                trigrams.dedup();
                for trigram in trigrams {
                    survey.trigrams.entry(trigram).or_default().push(n);
                }
                survey.texts.push(chars.into_iter().collect());
                survey.keys.push(TimeKey::new(doc.ts, doc.id));
            }
        }
    }

    /// Returns what a search for `query`, which has terms, finds: its
    /// terms, excluded terms, order and limit count, and nothing else.
    #[must_use]
    pub fn measure(&self, query: &Query) -> Measured {
        let candidates = self.candidates(&query.terms);
        let matched: Vec<bool> = {
            let terms = Survey::folded(&query.terms);
            let exclude = Survey::folded(&query.exclude);
            candidates
                .iter()
                .map(|&doc| {
                    let text = &self.texts[doc as usize];
                    terms.iter().all(|term| text.contains(term.as_str()))
                        && !exclude.iter().any(|term| text.contains(term.as_str()))
                })
                .collect()
        };
        let mut hits = matched.iter().filter(|&&matched| matched).count();
        if query.order == Order::Relevance {
            hits = hits.min(RELEVANCE_CAP);
        }
        let taken = match query.order {
            Order::Relevance => {
                let mut found = 0;
                matched
                    .iter()
                    .rev()
                    .take_while(|&&matched| {
                        let more = found < RELEVANCE_CAP;
                        found += usize::from(matched);
                        more
                    })
                    .count()
            }
            Order::Newest | Order::Oldest => {
                let mut order: Vec<usize> = (0..candidates.len()).collect();
                order.sort_unstable_by_key(|&at| self.keys[candidates[at] as usize]);
                if query.order == Order::Newest {
                    order.reverse();
                }
                let mut shown = 0;
                order
                    .iter()
                    .take_while(|&&at| {
                        let more = shown <= usize::from(query.limit);
                        shown += usize::from(matched[at]);
                        more
                    })
                    .count()
            }
        };
        Measured {
            hits: hits as u64,
            candidates: taken as u64,
        }
    }

    /// Returns the docs that hold every trigram of every term, in the
    /// index's order.
    fn candidates(&self, terms: &[String]) -> Vec<u32> {
        let mut postings = Vec::new();
        for term in Survey::folded(terms) {
            let chars: Vec<char> = term.chars().collect();
            for w in chars.windows(3) {
                let Some(docs) = self.trigrams.get(&[w[0], w[1], w[2]]) else {
                    return Vec::new();
                };
                postings.push(docs);
            }
        }
        postings.sort_unstable_by_key(|docs| docs.len());
        let Some((first, rest)) = postings.split_first() else {
            return (0..self.texts.len() as u32).collect();
        };
        first
            .iter()
            .copied()
            .filter(|doc| rest.iter().all(|docs| docs.binary_search(doc).is_ok()))
            .collect()
    }

    fn folded(terms: &[String]) -> Vec<String> {
        terms
            .iter()
            .map(|term| term.chars().map(fold).collect())
            .collect()
    }

    /// Returns the docs that hold every one of `terms`.
    fn holding(&self, terms: &[String]) -> Vec<u32> {
        let folded = Survey::folded(terms);
        self.candidates(terms)
            .into_iter()
            .filter(|&doc| {
                let text = &self.texts[doc as usize];
                folded.iter().all(|term| text.contains(term.as_str()))
            })
            .collect()
    }
}

/// A query set: queries drawn from an index with a seed, the same for the
/// same seed and index, each with its tags and what a search for it finds.
///
/// The queries fill a grid of hits by the length of their term, a cell a
/// pair of a `hits:` and a `len:` tag, with up to a fixed number per cell.
/// Each is a span of a doc's text, starting on a word or within one; a
/// near-miss, two spans of one doc joined, that no doc holds; or a string
/// of letters that no doc holds. No term holds a control character. A
/// sample of the spans comes again in variants: in each time order and,
/// where a second term can be drawn for it, with a second term and with an
/// excluded term, the term added being a span starting on a word of a doc
/// the base span matches. A variant is tagged
/// by its variant alone, so that a grid query's tags select no variant.
/// Terms are drawn from text folded as FTS5's trigram tokenizer folds it,
/// so they hold no character that folds further.
#[derive(PartialEq, Eq, Debug)]
pub struct QuerySet {
    pub queries: Vec<SetQuery>,
    /// Every cell of the grid, with how many queries it holds.
    pub cells: Vec<Cell>,
    pub per_cell: usize,
}

/// A query of a [`QuerySet`], as a line of its file.
#[derive(Serialize, Clone, PartialEq, Eq, Debug)]
pub struct SetQuery {
    pub id: usize,
    pub terms: Vec<String>,
    pub exclude: Vec<String>,
    #[serde(serialize_with = "order_name")]
    pub order: Order,
    pub limit: u16,
    /// For a query of the grid, how it was drawn (`span` with
    /// `word-start` or `mid-word`, `near-miss`, `absent`), then its cell's
    /// `len:` and `hits:` tags; for a variant, its variant alone
    /// (`order:newest`, `order:oldest`, `two-terms`, `exclude`).
    pub tags: Vec<&'static str>,
    /// As [`Measured::hits`].
    pub hits: u64,
    /// As [`Measured::candidates`].
    pub candidates: u64,
}

/// A cell of a [`QuerySet`]'s grid.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Cell {
    pub hits: &'static str,
    pub len: &'static str,
    pub queries: usize,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's serialize_with passes a reference"
)]
fn order_name<S: Serializer>(order: &Order, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(order.name())
}

impl SetQuery {
    /// Returns the search for the query's first page.
    #[must_use]
    pub fn query(&self) -> Query {
        Self::first_page(
            self.terms.clone(),
            self.exclude.clone(),
            self.order,
            self.limit,
        )
    }

    fn first_page(terms: Vec<String>, exclude: Vec<String>, order: Order, limit: u16) -> Query {
        Query {
            terms,
            exclude,
            order,
            limit,
            ..Query::default()
        }
    }
}

/// A query of a query set's file, but for what a search does not send.
#[derive(Deserialize)]
struct SetLine {
    id: usize,
    terms: Vec<String>,
    exclude: Vec<String>,
    #[serde(deserialize_with = "order_named")]
    order: Order,
    limit: u16,
}

fn order_named<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Order, D::Error> {
    String::deserialize(deserializer)?
        .parse()
        .map_err(serde::de::Error::custom)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Draw {
    Span,
    NearMiss,
    Absent,
}

const _: () = assert!(MAX_LIMIT == 40, "the hits: tags name it");

impl QuerySet {
    /// The `hits:` tags, by the hits they hold.
    pub const HITS: [(&str, RangeInclusive<u64>); 3] = [
        ("hits:0", 0..=0),
        ("hits:1-40", 1..=MAX_LIMIT as u64),
        ("hits:41+", MAX_LIMIT as u64 + 1..=u64::MAX),
    ];

    /// The `len:` tags, by the characters of a query's first term.
    pub const LENGTHS: [(&str, RangeInclusive<usize>); 4] = [
        ("len:3-4", 3..=4),
        ("len:5-8", 5..=8),
        ("len:9-16", 9..=16),
        ("len:17-32", 17..=32),
    ];

    /// How many terms are drawn, at most, for each query the grid holds.
    const ATTEMPTS: usize = 64;

    /// Opens the index at `index`, reading no doc's text longer than
    /// `line_ceiling`, draws a query set from it and writes it to the new
    /// file `file`, open to its owner alone, a query a line.
    ///
    /// # Errors
    ///
    /// Returns the error of making `file`, which must not exist, of reading
    /// the index, or of writing.
    pub fn build(
        index: &Path,
        file: &Path,
        seed: NonZeroU64,
        per_cell: usize,
        line_ceiling: u64,
    ) -> io::Result<Self> {
        let read = |error: StorageError| io::Error::other(format!("{}: {error}", index.display()));
        let reader = SqliteIndexReader::open(index, line_ceiling).map_err(read)?;
        let set = Self::draw(&Survey::of(&reader).map_err(read)?, seed, per_cell);
        let out = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(file)
            .map_err(at(file))?;
        set.write(out).map_err(at(file))?;
        Ok(set)
    }

    /// Draws up to `per_cell` queries for each cell from `survey`, and the
    /// variants of up to `per_cell` of them.
    #[must_use]
    pub fn draw(survey: &Survey, seed: NonZeroU64, per_cell: usize) -> Self {
        let mut drawing = Drawing {
            survey,
            random: Xorshift::new(seed),
            per_cell,
            fill: [[0; Self::LENGTHS.len()]; Self::HITS.len()],
            seen: HashSet::new(),
            queries: Vec::new(),
        };
        if !survey.texts.is_empty() {
            drawing.grid();
            drawing.variants();
        }
        let cells = (Self::HITS.iter().zip(drawing.fill))
            .flat_map(|(&(hits, _), fill)| {
                (Self::LENGTHS.iter().zip(fill)).map(move |(&(len, _), queries)| Cell {
                    hits,
                    len,
                    queries,
                })
            })
            .collect();
        let queries = (1..)
            .zip(drawing.queries)
            .map(|(id, query)| SetQuery { id, ..query })
            .collect();
        Self {
            queries,
            cells,
            per_cell,
        }
    }

    /// Reads the query set's file at `path` and returns the search for each
    /// query's first page, by id, as [`SetQuery::query`] makes it.
    ///
    /// # Errors
    ///
    /// Returns the error of reading the file, or of a line that is not a
    /// query of a query set.
    pub fn searches(path: &Path) -> io::Result<HashMap<usize, Query>> {
        Ok(json_lines::<SetLine>(path)?
            .into_iter()
            .map(|line| {
                let query = SetQuery::first_page(line.terms, line.exclude, line.order, line.limit);
                (line.id, query)
            })
            .collect())
    }

    /// Returns the cells that hold fewer than `per_cell` queries.
    pub fn unfilled(&self) -> impl Iterator<Item = &Cell> {
        self.cells
            .iter()
            .filter(|cell| cell.queries < self.per_cell)
    }

    fn write(&self, file: File) -> io::Result<()> {
        let mut out = BufWriter::new(file);
        for query in &self.queries {
            serde_json::to_writer(&mut out, query)?;
            out.write_all(b"\n")?;
        }
        out.flush()
    }
}

struct Drawing<'a> {
    survey: &'a Survey,
    random: Xorshift,
    per_cell: usize,
    fill: [[usize; QuerySet::LENGTHS.len()]; QuerySet::HITS.len()],
    seen: HashSet<(Vec<String>, Vec<String>, Order)>,
    queries: Vec<SetQuery>,
}

impl Drawing<'_> {
    fn grid(&mut self) {
        let attempts = QuerySet::ATTEMPTS * self.per_cell * self.fill.len() * self.fill[0].len();
        for _ in 0..attempts {
            let open: Vec<usize> = (0..QuerySet::LENGTHS.len())
                .filter(|&len| self.fill.iter().any(|fill| fill[len] < self.per_cell))
                .collect();
            if open.is_empty() {
                return;
            }
            let length = open[self.pick(open.len())];
            let chars = self.within(&QuerySet::LENGTHS[length].1);
            let mut draws = Vec::new();
            if self.fill[1..]
                .iter()
                .any(|fill| fill[length] < self.per_cell)
            {
                draws.push(Draw::Span);
            }
            if self.fill[0][length] < self.per_cell {
                draws.extend([Draw::NearMiss, Draw::Absent]);
            }
            let draw = draws[self.pick(draws.len())];
            let Some((term, how)) = self.term(draw, chars) else {
                continue;
            };
            let query = Query {
                terms: vec![term],
                ..Query::default()
            };
            let measured = self.survey.measure(&query);
            if draw != Draw::Span && measured.hits > 0 {
                continue;
            }
            let hits = QuerySet::HITS
                .iter()
                .position(|(_, range)| range.contains(&measured.hits))
                .expect("the hits tags cover every count");
            let mut tags = how;
            tags.extend([QuerySet::LENGTHS[length].0, QuerySet::HITS[hits].0]);
            if self.fill[hits][length] < self.per_cell && self.add(query, measured, tags) {
                self.fill[hits][length] += 1;
            }
        }
    }

    fn variants(&mut self) {
        let mut spans: Vec<usize> = (0..self.queries.len())
            .filter(|&at| self.queries[at].tags[0] == "span")
            .collect();
        for _ in 0..self.per_cell.min(spans.len()) {
            let base = spans.swap_remove(self.pick(spans.len()));
            let terms = self.queries[base].terms.clone();
            for (order, variant) in [
                (Order::Newest, "order:newest"),
                (Order::Oldest, "order:oldest"),
            ] {
                let query = Query {
                    terms: terms.clone(),
                    order,
                    ..Query::default()
                };
                let measured = self.survey.measure(&query);
                self.add(query, measured, vec![variant]);
            }
            let holding = self.survey.holding(&terms);
            let chars = terms[0].chars().count();
            let (_, length) = QuerySet::LENGTHS
                .iter()
                .find(|(_, range)| range.contains(&chars))
                .expect("a span of the grid has a len: tag");
            for variant in ["two-terms", "exclude"] {
                let doc = holding[self.pick(holding.len())];
                let chars = self.within(length);
                let Some(other) = self
                    .span(doc, chars, true)
                    .filter(|other| *other != terms[0])
                else {
                    continue;
                };
                let query = if variant == "two-terms" {
                    Query {
                        terms: vec![terms[0].clone(), other],
                        ..Query::default()
                    }
                } else {
                    Query {
                        terms: terms.clone(),
                        exclude: vec![other],
                        ..Query::default()
                    }
                };
                let measured = self.survey.measure(&query);
                self.add(query, measured, vec![variant]);
            }
        }
    }

    /// Adds `query` with `tags`, unless its folded terms, sorted, its folded
    /// excluded terms, sorted, and its order all repeat a query added before.
    fn add(&mut self, query: Query, measured: Measured, tags: Vec<&'static str>) -> bool {
        if !self.seen.insert(Self::key(&query)) {
            return false;
        }
        self.queries.push(SetQuery {
            id: 0,
            terms: query.terms,
            exclude: query.exclude,
            order: query.order,
            limit: query.limit,
            tags,
            hits: measured.hits,
            candidates: measured.candidates,
        });
        true
    }

    /// Returns what two queries share if they search the same: their
    /// folded terms and folded excluded terms, each sorted, and their order.
    fn key(query: &Query) -> (Vec<String>, Vec<String>, Order) {
        let sorted = |terms: &[String]| {
            let mut terms = Survey::folded(terms);
            terms.sort_unstable();
            terms
        };
        (sorted(&query.terms), sorted(&query.exclude), query.order)
    }

    /// Returns a term of `chars` characters drawn as `draw` says, with the
    /// tags that say how, or `None` if the doc drawn has no such term or the
    /// term would hold a control character.
    fn term(&mut self, draw: Draw, chars: usize) -> Option<(String, Vec<&'static str>)> {
        match draw {
            Draw::Span => {
                let doc = self.pick(self.survey.texts.len()) as u32;
                let word_start = self.pick(2) == 0;
                let term = self.span(doc, chars, word_start)?;
                let how = if word_start { "word-start" } else { "mid-word" };
                Some((term, vec!["span", how]))
            }
            Draw::NearMiss => {
                let doc = self.pick(self.survey.texts.len()) as u32;
                let text: Vec<char> = self.survey.texts[doc as usize].chars().collect();
                let first = chars / 2;
                let mut term = String::new();
                for part in [first, chars - first] {
                    let from = self.pick(text.len().checked_sub(part)? + 1);
                    term.extend(&text[from..from + part]);
                }
                (!term.chars().any(char::is_control)).then_some((term, vec!["near-miss"]))
            }
            Draw::Absent => {
                let term = (0..chars)
                    .map(|_| char::from(b'a' + self.pick(26) as u8))
                    .collect();
                Some((term, vec!["absent"]))
            }
        }
    }

    /// Returns `chars` characters of `doc`'s text from the first place, at
    /// or after one drawn, where a word starts if `word_start`, or where
    /// one goes on if not; `None` if there is none or the span holds a
    /// control character.
    fn span(&mut self, doc: u32, chars: usize, word_start: bool) -> Option<String> {
        let text: Vec<char> = self.survey.texts[doc as usize].chars().collect();
        let last = text.len().checked_sub(chars)?;
        let from = self.pick(last + 1);
        let start = (from..=last).find(|&at| {
            let after_word = at > 0 && text[at - 1].is_alphanumeric();
            text[at].is_alphanumeric() && after_word != word_start
        })?;
        let span = &text[start..start + chars];
        (!span.iter().any(|c| c.is_control())).then(|| span.iter().collect())
    }

    fn within(&mut self, range: &RangeInclusive<usize>) -> usize {
        range.start() + self.pick(range.end() - range.start() + 1)
    }

    fn pick(&mut self, n: usize) -> usize {
        self.random.below(n as u64) as usize
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::num::NonZeroU64;

    use taipe_core::search::{Order, Query};

    use super::{Draw, Drawing, Survey};
    use crate::Xorshift;

    fn survey(texts: &[&str]) -> Survey {
        Survey {
            texts: texts.iter().map(|&text| text.to_owned()).collect(),
            keys: Vec::new(),
            trigrams: HashMap::new(),
        }
    }

    fn drawing(survey: &Survey, seed: u64) -> Drawing<'_> {
        Drawing {
            survey,
            random: Xorshift::new(NonZeroU64::new(seed).unwrap()),
            per_cell: 1,
            fill: [[0; 4]; 3],
            seen: HashSet::new(),
            queries: Vec::new(),
        }
    }

    fn query(terms: &[&str], exclude: &[&str], order: Order) -> Query {
        Query {
            terms: terms.iter().map(|&term| term.to_owned()).collect(),
            exclude: exclude.iter().map(|&term| term.to_owned()).collect(),
            order,
            ..Query::default()
        }
    }

    #[test]
    fn queries_search_the_same_whatever_the_order_and_case_of_their_terms() {
        let key = Drawing::key(&query(&["Abc", "def"], &["X", "y"], Order::Relevance));
        assert_eq!(
            Drawing::key(&query(&["def", "abc"], &["Y", "x"], Order::Relevance)),
            key
        );
        for other in [
            query(&["abc", "def"], &["x"], Order::Relevance),
            query(&["abc", "def"], &["x", "y"], Order::Newest),
            query(&["abc"], &["x", "y"], Order::Relevance),
        ] {
            assert_ne!(Drawing::key(&other), key, "{other:?}");
        }
    }

    #[test]
    fn a_near_miss_is_two_halves_of_a_doc_drawn_apart() {
        let text = "abcdefghijklmnopqrstuvwxyz0123456789";
        let survey = survey(&[text]);
        let halves = |term: &str| {
            let (first, second) = term.split_at(term.len() / 2);
            text.contains(first) && text.contains(second)
        };
        let mut apart = 0;
        for seed in 1..=20 {
            let (term, how) = drawing(&survey, seed).term(Draw::NearMiss, 8).unwrap();
            assert_eq!(how, ["near-miss"]);
            assert_eq!(term.len(), 8, "{term}");
            assert!(halves(&term), "{term}");
            apart += usize::from(!text.contains(&term));
        }
        assert_ne!(apart, 0);
    }

    #[test]
    fn a_near_miss_takes_a_part_as_long_as_its_doc_and_none_longer() {
        let survey = survey(&["ab"]);
        for seed in 1..=8 {
            let mut drawing = drawing(&survey, seed);
            let (term, _) = drawing.term(Draw::NearMiss, 3).unwrap();
            assert!(["aab", "bab"].contains(&term.as_str()), "{term}");
            let (term, _) = drawing.term(Draw::NearMiss, 4).unwrap();
            assert_eq!(term, "abab");
            assert_eq!(drawing.term(Draw::NearMiss, 5), None);
        }
    }
}
