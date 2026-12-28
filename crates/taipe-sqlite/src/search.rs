use std::cell::{OnceCell, RefCell};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};
use std::mem::DropGuard;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rusqlite::fallible_streaming_iterator::FallibleStreamingIterator;
use rusqlite::{OptionalExtension, Row, named_params};
use taipe_core::Beat;
use taipe_core::index::{
    Bump, Checkpoint, Doc, DocId, Printed, SessionHandle, SessionTree, Timestamp, match_expression,
};
use taipe_core::log::{Lsn, StorageError};
use taipe_core::search::backend::{Chosen, DocView, Plan, Scratch};
use taipe_core::search::{
    Counts, CursorSeal, Interrupt, Order, Page, Query, Search, SearchError, TimeKey,
};

use crate::codec::Decoders;
use crate::error::Error;
use crate::index::{IndexDb, KindCode, chain_key, doc_columns, handles, text_columns, time_key};
use crate::progress::{self, PROGRESS_OPS};
use crate::sql::{RowExt, bound};
use crate::wal::StorageFailure;

macro_rules! view_columns {
    () => {
        concat!(
            "docs.lsn, docs.n, ts, sessions.handle AS session, mains.handle AS main, kind, tool, ",
            text_columns!()
        )
    };
}

/// The candidates for `:terms`, newest [`DocId`] first: `docs.id` grows with
/// it, since docs are applied in order and only the newest are ever removed.
const RELEVANCE: &str = concat!(
    "SELECT ",
    view_columns!(),
    " FROM docs_fts JOIN docs ON docs.id = docs_fts.rowid",
    handles!(),
    "WHERE docs_fts MATCH :terms AND docs.lsn <= :at
     ORDER BY docs_fts.rowid DESC"
);

const BY_ID: &str = concat!(
    "SELECT ",
    view_columns!(),
    " FROM docs",
    handles!(),
    "WHERE docs.id = :id"
);

/// A doc with the topic chain at its entry, and whether another
/// checkpoint's topic chain, the seed's and those of entries without docs
/// included, shares its first 4 bytes: only then can its reference print
/// longer than 8 letters.
const HIT: &str = concat!(
    "SELECT ",
    doc_columns!(),
    ", topic_chain, EXISTS (SELECT 1 FROM checkpoints o WHERE ",
    chain_key!("o"),
    " = ",
    chain_key!("checkpoints"),
    " AND o.lsn != checkpoints.lsn) AS crowded
     FROM docs JOIN checkpoints ON checkpoints.lsn = docs.lsn",
    handles!(),
    "WHERE docs.lsn = :lsn AND docs.n = :n"
);

const SESSION_ID: &str = "SELECT id FROM sessions WHERE handle = :handle";

/// The ids of the docs of session `:session` up to `:at`, newest first.
const SESSION_DOC_IDS: &str = "SELECT id FROM docs
     WHERE session = :session AND lsn <= :at
     ORDER BY id DESC";

const CANDIDATES: &str = "SELECT rowid FROM docs_fts WHERE docs_fts MATCH :terms";

impl Search for IndexDb {
    fn search(
        &self,
        query: &Query,
        seal: &dyn CursorSeal,
        interrupt: &Interrupt,
        counts: &Counts,
    ) -> Result<Page, SearchError> {
        // One read transaction, so that the page sees one state of the index
        // even if the indexer rewinds it meanwhile.
        let tx = self.conn.unchecked_transaction().map_err(storage)?;
        let page = self.decoding(|| {
            self.interruptible(interrupt, || {
                let plan = Plan::new(self, query, seal, interrupt, counts)?;
                let mut terms = String::new();
                match_expression(query.terms.iter().map(String::as_str), &mut terms)?;
                let terms = (!terms.is_empty()).then_some(terms.as_str());
                let bump = Bump::new();
                let chosen = match (plan.order(), terms) {
                    (Order::Relevance, Some(terms)) => self.relevance(&plan, &bump, terms),
                    _ => Walk::new(self, &plan, terms).page(),
                }?;
                plan.page(chosen, |id| self.hit(id))
            })
        })?;
        tx.finish().map_err(storage)?;
        Ok(page)
    }
}

impl IndexDb {
    /// Reads the index over `conn`, whose statements ask the [`Interrupt`] of
    /// the search running them, if any, and beat what
    /// [`beat_with`](Self::beat_with) names, every
    /// [`PROGRESS_OPS`] instructions.
    pub(crate) fn new(
        mut conn: rusqlite::Connection,
        line_ceiling: u64,
    ) -> crate::error::Result<Self> {
        let interrupt = Arc::new(Mutex::new(Interrupt::NEVER));
        let watched = Arc::clone(&interrupt);
        let beat = Arc::new(Mutex::new(progress::unheard()));
        let beating = Arc::clone(&beat);
        conn.progress_handler(
            PROGRESS_OPS,
            Some(move || {
                lock(&beating).beat();
                lock(&watched).interrupted()
            }),
        )?;
        Ok(Self {
            conn,
            interrupt,
            beat,
            line_ceiling,
            decoders: RefCell::new(Decoders::new()?),
        })
    }

    /// Has the index's statements beat `beat`.
    pub(crate) fn beat_with(&self, beat: Arc<dyn Beat + Send + Sync>) {
        *lock(&self.beat) = beat;
    }

    /// Runs `search` with SQLite's statements stopping too once `interrupt`
    /// does, and reports a failure while it does as
    /// [`SearchError::Interrupted`].
    ///
    /// SQLite asks the handler only between VM instructions, from the thread
    /// stepping the statement; FTS5 runs none while it reads its own index,
    /// so the docs it yields are still checked one by one by the [`Plan`].
    fn interruptible<T>(
        &self,
        interrupt: &Interrupt,
        search: impl FnOnce() -> Result<T, SearchError>,
    ) -> Result<T, SearchError> {
        *lock(&self.interrupt) = interrupt.clone();
        let watching = DropGuard::new(&self.interrupt, |slot| *lock(slot) = Interrupt::NEVER);
        let result = search();
        drop(watching);
        result.map_err(|error| {
            let stopped = error.sqlite().is_some_and(Error::interrupted)
                || (matches!(error, SearchError::Storage(_)) && interrupt.interrupted());
            if stopped {
                SearchError::Interrupted
            } else {
                error
            }
        })
    }

    fn relevance(&self, plan: &Plan<'_>, bump: &Bump, terms: &str) -> Result<Chosen, SearchError> {
        if let Some(kept) = plan.kept_trees() {
            return self.relevance_of(plan, bump, terms, kept);
        }
        let mut ranked = plan.ranked(bump);
        let mut stmt = self.conn.prepare_cached(RELEVANCE).map_err(storage)?;
        let mut rows = stmt
            .query(named_params! {
                ":terms": terms,
                ":at": bound(plan.at().0),
                ":bound": bound(self.line_ceiling),
            })
            .map_err(storage)?;
        while let Some(row) = rows.next().map_err(storage)? {
            if ranked
                .push(&Self::view(row).map_err(storage)?, || {
                    self.readable_text(row).map_err(storage)
                })?
                .is_break()
            {
                break;
            }
        }
        ranked.finish()
    }

    /// Ranks the candidates for `terms` among the docs of `sessions`, read
    /// newest [`DocId`] first by their ids, without reading another doc.
    fn relevance_of(
        &self,
        plan: &Plan<'_>,
        bump: &Bump,
        terms: &str,
        sessions: &HashSet<SessionHandle>,
    ) -> Result<Chosen, SearchError> {
        let mut candidates: Vec<i64> = self
            .conn
            .prepare_cached(CANDIDATES)
            .and_then(|mut stmt| {
                stmt.query_map(named_params! { ":terms": terms }, |row| row.get(0))
                    .and_then(Iterator::collect)
            })
            .map_err(storage)?;
        candidates.sort_unstable();
        let mut ids = Vec::new();
        for &session in sessions {
            let Some(session) = self.session_id(session).map_err(storage)? else {
                continue;
            };
            let mut stmt = self.conn.prepare_cached(SESSION_DOC_IDS).map_err(storage)?;
            let mut rows = stmt
                .query(named_params! { ":session": session, ":at": bound(plan.at().0) })
                .map_err(storage)?;
            while let Some(row) = rows.next().map_err(storage)? {
                let id: i64 = row.get(0).map_err(storage)?;
                if candidates.binary_search(&id).is_ok() {
                    ids.push(id);
                }
            }
        }
        ids.sort_unstable_by(|a, b| b.cmp(a));
        let mut ranked = plan.ranked(bump);
        for id in ids {
            let flow = self.by_id(id, |view, row| {
                ranked.push(view, || self.readable_text(row).map_err(storage))
            })?;
            if flow.is_break() {
                break;
            }
        }
        ranked.finish()
    }

    /// Returns the row id of `session`, if the index holds a row for it.
    fn session_id(&self, session: SessionHandle) -> rusqlite::Result<Option<i64>> {
        self.conn
            .prepare_cached(SESSION_ID)?
            .query_row(named_params! { ":handle": session.0 }, |row| row.get(0))
            .optional()
    }

    /// Reads the view of doc `id` and has `visit` look at it with its row.
    fn by_id<T>(
        &self,
        id: i64,
        visit: impl FnOnce(&DocView<'_>, &Row<'_>) -> Result<T, SearchError>,
    ) -> Result<T, SearchError> {
        let mut stmt = self.conn.prepare_cached(BY_ID).map_err(storage)?;
        let mut rows = stmt
            .query(named_params! {
                ":id": id,
                ":bound": bound(self.line_ceiling),
            })
            .map_err(storage)?;
        let row = rows
            .next()
            .map_err(storage)?
            .ok_or_else(|| storage(rusqlite::Error::QueryReturnedNoRows))?;
        visit(&Self::view(row).map_err(storage)?, row)
    }

    fn hit(&self, id: DocId) -> Result<Option<(Doc, Printed)>, SearchError> {
        let (doc, topic_chain, crowded) = self
            .conn
            .prepare_cached(HIT)
            .and_then(|mut stmt| {
                stmt.query_row(
                    named_params! {
                        ":lsn": bound(id.lsn.0),
                        ":n": id.n,
                        ":bound": bound(self.line_ceiling),
                    },
                    |row| {
                        Ok((
                            self.readable_doc(row)?,
                            row.digest("topic_chain")?,
                            row.get::<_, bool>("crowded")?,
                        ))
                    },
                )
            })
            .map_err(storage)?;
        let Some(doc) = doc else {
            return Ok(None);
        };
        let reference = if crowded {
            self.printed_ref(Checkpoint {
                lsn: id.lsn,
                topic_chain,
            })
            .map_err(storage)?
        } else {
            Printed::reference(&topic_chain, [])
        };
        Ok(Some((doc, reference)))
    }

    fn view<'r>(row: &'r Row<'_>) -> rusqlite::Result<DocView<'r>> {
        Ok(DocView {
            id: DocId {
                lsn: Lsn(row.get("lsn")?),
                n: row.get("n")?,
            },
            ts: row.get::<_, Option<i64>>("ts")?.map(Timestamp),
            session: row
                .get::<_, Option<[u8; 16]>>("session")?
                .map(SessionHandle),
            main: row.get::<_, Option<[u8; 16]>>("main")?.map(SessionHandle),
            kind: row.get::<_, KindCode>("kind")?.0,
            tool: row.get_ref("tool")?.as_str_or_null()?,
        })
    }
}

/// Feeds a time order's docs to a page's timeline from the cursor on,
/// through `docs_time`, or with sessions kept through `docs_sessions` for
/// each session of their trees, merged. With terms, it sorts the
/// candidates' ids rather than their rows, so that the sort holds no text.
struct Walk<'a> {
    db: &'a IndexDb,
    plan: &'a Plan<'a>,
    terms: Option<&'a str>,
    direction: Direction,
    /// The candidates for the terms in rowid order, read once a session is
    /// probed.
    candidates: OnceCell<Vec<i64>>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Direction {
    Ascending,
    Descending,
}

impl Direction {
    fn reversed(self) -> Self {
        match self {
            Self::Ascending => Self::Descending,
            Self::Descending => Self::Ascending,
        }
    }
}

/// The current row of one of a page's walks, which a heap pops first when
/// it comes first in the page's order.
struct Head {
    key: TimeKey,
    direction: Direction,
    walk: usize,
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.direction {
            Direction::Descending => self.key.cmp(&other.key),
            Direction::Ascending => other.key.cmp(&self.key),
        }
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for Head {}

/// The column a walk's statement restricts to one session.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Column {
    Session,
    Main,
}

/// What a walk's statement selects: the docs' views, or the ids of the
/// candidates for the terms, to read the views by.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Select {
    Views,
    CandidateIds,
}

impl<'a> Walk<'a> {
    fn new(db: &'a IndexDb, plan: &'a Plan<'a>, terms: Option<&'a str>) -> Self {
        Self {
            db,
            plan,
            terms,
            direction: if plan.order() == Order::Oldest {
                Direction::Ascending
            } else {
                Direction::Descending
            },
            candidates: OnceCell::new(),
        }
    }

    fn page(&self) -> Result<Chosen, SearchError> {
        let mut timeline = self.plan.timeline();
        let select = if self.terms.is_some() {
            Select::CandidateIds
        } else {
            Select::Views
        };
        let from = self.plan.after().unwrap_or(self.extreme());
        let (column, sessions) = match self.plan.kept_trees() {
            None => (None, vec![None]),
            Some(kept) => {
                let mut ids = Vec::new();
                for &session in kept {
                    ids.extend(self.db.session_id(session).map_err(storage)?.map(Some));
                }
                (Some(Column::Session), ids)
            }
        };
        let sql = walk_sql(self.direction, false, select, column);
        let mut stmts = Vec::new();
        for _ in &sessions {
            stmts.push(self.db.conn.prepare_cached(&sql).map_err(storage)?);
        }
        let params: Vec<_> = (sessions.iter())
            .map(|&session| self.params(select, from, session))
            .collect();
        let mut walks = Vec::new();
        for (stmt, params) in stmts.iter_mut().zip(&params) {
            walks.push(stmt.query(&params[..]).map_err(storage)?);
        }
        let mut heads = BinaryHeap::new();
        for (walk, rows) in walks.iter_mut().enumerate() {
            if let Some(row) = rows.next().map_err(storage)? {
                heads.push(self.head(row, walk)?);
            }
        }
        while let Some(Head { walk, .. }) = heads.pop() {
            let row = walks[walk].get().expect("a walk's current row");
            let flow = match select {
                Select::Views => timeline.push(
                    &IndexDb::view(row).map_err(storage)?,
                    || self.db.readable_text(row).map_err(storage),
                    |session| self.shown_earlier(session),
                )?,
                Select::CandidateIds => {
                    let id: i64 = row.get("id").map_err(storage)?;
                    self.db.by_id(id, |view, row| {
                        timeline.push(
                            view,
                            || self.db.readable_text(row).map_err(storage),
                            |session| self.shown_earlier(session),
                        )
                    })?
                }
            };
            if flow.is_break() {
                break;
            }
            if let Some(row) = walks[walk].next().map_err(storage)? {
                heads.push(self.head(row, walk)?);
            }
        }
        Ok(timeline.finish())
    }

    /// Returns the place of `row`, the current row of walk `walk`, in the
    /// page's order.
    fn head(&self, row: &Row<'_>, walk: usize) -> Result<Head, SearchError> {
        let key = TimeKey {
            ts: Timestamp(row.get("t").map_err(storage)?),
            doc: DocId {
                lsn: Lsn(row.get("lsn").map_err(storage)?),
                n: row.get("n").map_err(storage)?,
            },
        };
        Ok(Head {
            key,
            direction: self.direction,
            walk,
        })
    }

    /// Returns whether a doc whose main session is `main` that passes the
    /// query comes at or before the cursor, so that the main session had its
    /// hit on an earlier page. It walks back the docs of the sessions of the
    /// kept sessions' trees, or with no session kept those whose stored main
    /// session is in `main`'s tree, where every such doc lies.
    fn shown_earlier(&self, main: SessionHandle) -> Result<bool, SearchError> {
        let Some(cursor) = self.plan.after() else {
            return Ok(false);
        };
        let (column, mut sessions): (Column, Vec<SessionHandle>) = match self.plan.kept_trees() {
            Some(kept) => (Column::Session, kept.iter().copied().collect()),
            None => (
                Column::Main,
                SessionTree::of(self.db, main, self.plan.at())?
                    .sessions()
                    .collect(),
            ),
        };
        sessions.sort_unstable();
        let sql = walk_sql(self.direction.reversed(), true, Select::Views, Some(column));
        let mut scratch = Scratch::default();
        for session in sessions {
            let Some(id) = self.db.session_id(session).map_err(storage)? else {
                continue;
            };
            let mut stmt = self.db.conn.prepare_cached(&sql).map_err(storage)?;
            let params = self.params(Select::Views, cursor, Some(id));
            let mut rows = stmt.query(&params[..]).map_err(storage)?;
            while let Some(row) = rows.next().map_err(storage)? {
                self.plan.interrupt().check()?;
                let view = IndexDb::view(row).map_err(storage)?;
                if self.is_candidate(row)?
                    && self.plan.admits(
                        &view,
                        || self.db.readable_text(row).map_err(storage),
                        &mut scratch,
                    )?
                    && self.plan.main_session(&view)? == Some(main)
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn is_candidate(&self, row: &Row<'_>) -> Result<bool, SearchError> {
        let Some(terms) = self.terms else {
            return Ok(true);
        };
        let id: i64 = row.get("id").map_err(storage)?;
        if self.candidates.get().is_none() {
            let mut stmt = self.db.conn.prepare_cached(CANDIDATES).map_err(storage)?;
            let ids = stmt
                .query_map(named_params! { ":terms": terms }, |row| row.get(0))
                .and_then(Iterator::collect)
                .map_err(storage)?;
            let _ = self.candidates.set(ids);
        }
        Ok(self
            .candidates
            .get()
            .is_some_and(|ids| ids.binary_search(&id).is_ok()))
    }

    fn params<'p>(
        &'p self,
        select: Select,
        from: TimeKey,
        session: Option<i64>,
    ) -> Vec<(&'static str, Box<dyn rusqlite::ToSql + 'p>)> {
        let mut params: Vec<(&'static str, Box<dyn rusqlite::ToSql + 'p>)> = vec![
            (":at", Box::new(bound(self.plan.at().0))),
            (":ts", Box::new(from.ts.0)),
            (":lsn", Box::new(bound(from.doc.lsn.0))),
            (":n", Box::new(from.doc.n)),
        ];
        match (select, self.terms) {
            (Select::CandidateIds, Some(terms)) => params.push((":terms", Box::new(terms))),
            (Select::CandidateIds, None) => {}
            (Select::Views, _) => params.push((":bound", Box::new(bound(self.db.line_ceiling)))),
        }
        if let Some(session) = session {
            params.push((":session", Box::new(session)));
        }
        params
    }

    /// The key before every doc in the page's order.
    fn extreme(&self) -> TimeKey {
        match self.direction {
            Direction::Descending => TimeKey {
                ts: Timestamp(i64::MAX),
                doc: DocId {
                    lsn: Lsn::MAX,
                    n: u32::MAX,
                },
            },
            Direction::Ascending => TimeKey {
                ts: TimeKey::UNDATED,
                doc: DocId { lsn: Lsn(0), n: 0 },
            },
        }
    }
}

/// Returns the statement of a walk: docs whose key comes after `:ts, :lsn,
/// :n` in `direction`, or at it if `inclusive`, in that order. Candidate ids
/// take `:terms`, and `column` restricts the walk to the docs it gives
/// `:session` in.
fn walk_sql(
    direction: Direction,
    inclusive: bool,
    select: Select,
    column: Option<Column>,
) -> String {
    let (direction, from, past, comparison) = match (direction, inclusive) {
        (Direction::Ascending, false) => ("ASC", ">=", ">", ">"),
        (Direction::Ascending, true) => ("ASC", ">=", ">", ">="),
        (Direction::Descending, false) => ("DESC", "<=", "<", "<"),
        (Direction::Descending, true) => ("DESC", "<=", "<", "<="),
    };
    let time = time_key!();
    let (columns, handles, terms) = match select {
        Select::Views => (concat!("docs.id, ", view_columns!()), handles!(), ""),
        Select::CandidateIds => (
            "docs.id, docs.lsn, docs.n",
            "",
            "AND docs.id IN (SELECT rowid FROM docs_fts WHERE docs_fts MATCH :terms)",
        ),
    };
    let session = match column {
        None => "",
        Some(Column::Session) => "AND docs.session = :session",
        Some(Column::Main) => "AND docs.main = :session",
    };
    // A row value over the expression would compare the same, but SQLite
    // seeks the index only for a range on the expression itself.
    format!(
        "SELECT {time} AS t, {columns} FROM docs {handles}
         WHERE docs.lsn <= :at {terms} {session}
           AND {time} {from} :ts
           AND ({time} {past} :ts OR (docs.lsn, docs.n) {comparison} (:lsn, :n))
         ORDER BY {time} {direction}, docs.lsn {direction}, docs.n {direction}"
    )
}

fn storage(error: impl Into<Error>) -> SearchError {
    SearchError::Storage(StorageError::from(error.into()))
}

fn lock<T: ?Sized>(slot: &Mutex<T>) -> MutexGuard<'_, T> {
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use rusqlite::{ErrorCode, StatementStatus, named_params};
    use taipe_core::index::conformance::{HEADER, Parsed, apply, apply_links, doc, harness, link};
    use taipe_core::index::{IndexWrite, Kind, SessionHandle, Timestamp};
    use taipe_core::log::Lsn;
    use taipe_core::search::conformance::interrupt_after;
    use taipe_core::search::{
        Collapse, Counts, Filter, Interrupt, Order, Page, PlainSeal, Query, RELEVANCE_CAP, Search,
        SearchError,
    };

    use super::{
        BY_ID, Column, Direction, HIT, RELEVANCE, SESSION_DOC_IDS, SESSION_ID, Select, storage,
        walk_sql,
    };
    use crate::SqliteIndex;
    use crate::testing::reported;

    /// Binds whichever of the search statements' parameters `stmt` has.
    fn bind(stmt: &mut rusqlite::Statement<'_>) {
        for (name, value) in named_params! {
            ":at": 1_000_000, ":ts": 0, ":lsn": 0, ":n": 0,
            ":terms": "\"abc\"", ":session": 3,
        } {
            if let Some(index) = stmt.parameter_index(name).unwrap() {
                stmt.raw_bind_parameter(index, value).unwrap();
            }
        }
    }

    fn plan(index: &SqliteIndex, sql: &str) -> String {
        let mut stmt = index
            .db
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap();
        bind(&mut stmt);
        let mut rows = stmt.raw_query();
        let mut plan = Vec::new();
        while let Some(row) = rows.next().unwrap() {
            plan.push(row.get::<_, String>(3).unwrap());
        }
        plan.join("; ")
    }

    #[test]
    fn statements_reading_a_doc_or_a_session_seek_their_keys() {
        let index = SqliteIndex::open_in_memory(1 << 20).unwrap();
        for (sql, seeks) in [
            (
                BY_ID,
                &[
                    "SEARCH docs USING INTEGER PRIMARY KEY",
                    "SEARCH sessions USING INTEGER PRIMARY KEY",
                    "SEARCH mains USING INTEGER PRIMARY KEY",
                ][..],
            ),
            (
                HIT,
                &[
                    "sqlite_autoindex_docs_1 (lsn=? AND n=?)",
                    "SEARCH sessions USING INTEGER PRIMARY KEY",
                    "SEARCH mains USING INTEGER PRIMARY KEY",
                    "SEARCH o USING COVERING INDEX checkpoints_refs (<expr>=?)",
                ],
            ),
            (SESSION_ID, &["sqlite_autoindex_sessions_1 (handle=?)"]),
            (
                RELEVANCE,
                &[
                    "SEARCH sessions USING INTEGER PRIMARY KEY",
                    "SEARCH mains USING INTEGER PRIMARY KEY",
                ],
            ),
        ] {
            let plan = plan(&index, sql);
            for seek in seeks {
                assert!(plan.contains(seek), "{sql}: {plan}");
            }
            assert!(!plan.contains("TEMP B-TREE"), "{sql}: {plan}");
        }
    }

    #[test]
    fn search_statements_seek_their_indexes() {
        let index = SqliteIndex::open_in_memory(1 << 20).unwrap();
        let session_ids = plan(&index, SESSION_DOC_IDS);
        assert!(
            session_ids.contains("INDEX docs_sessions (session=?)"),
            "{session_ids}"
        );
        assert!(!session_ids.contains("SCAN docs"), "{session_ids}");
        let relevance = plan(&index, RELEVANCE);
        assert!(relevance.starts_with("SCAN docs_fts"), "{relevance}");
        assert!(!relevance.contains("TEMP B-TREE"), "{relevance}");
        for direction in [Direction::Descending, Direction::Ascending] {
            for inclusive in [false, true] {
                for select in [Select::Views, Select::CandidateIds] {
                    for session in [None, Some(Column::Session), Some(Column::Main)] {
                        let sql = walk_sql(direction, inclusive, select, session);
                        let plan = plan(&index, &sql);
                        let seek = match session {
                            Some(Column::Session) => "INDEX docs_sessions (session=? AND <expr>",
                            Some(Column::Main) => "INDEX docs_mains (main=? AND <expr>",
                            None if select == Select::CandidateIds => {
                                "SEARCH docs USING INTEGER PRIMARY KEY"
                            }
                            None => "INDEX docs_time (<expr>",
                        };
                        assert!(plan.contains(seek), "{sql}: {plan}");
                        assert!(!plan.contains("SCAN docs "), "{sql}: {plan}");
                        if select == Select::Views {
                            assert!(!plan.contains("TEMP B-TREE"), "{sql}: {plan}");
                        }
                    }
                }
            }
        }
    }

    fn timeline(docs: u64) -> SqliteIndex {
        let mut index = SqliteIndex::open_in_memory(1 << 20).unwrap();
        index.reset(HEADER).unwrap();
        let docs: Vec<Parsed> = (1..=docs)
            .map(|lsn| Parsed {
                ts: Some(Timestamp(i64::try_from(lsn).unwrap() * 1000)),
                session: Some(format!("s{}", lsn % 7)),
                ..doc(lsn, 0, &format!("r{lsn}"), &format!("abc doc {lsn}"))
            })
            .collect();
        let upto = docs.len() as u64;
        apply(&mut index, upto, docs);
        index
    }

    /// Reads 10 rows of `sql` from the key of doc `lsn` in [`timeline`] and
    /// returns the statement's counters: full scan steps, sorts and VM steps.
    fn counters(index: &SqliteIndex, sql: &str, lsn: i64) -> (i32, i32, i32) {
        let mut stmt = index.db.conn.prepare(sql).unwrap();
        bind(&mut stmt);
        let ts = stmt.parameter_index(":ts").unwrap().unwrap();
        stmt.raw_bind_parameter(ts, lsn * 1000).unwrap();
        let lsn_index = stmt.parameter_index(":lsn").unwrap().unwrap();
        stmt.raw_bind_parameter(lsn_index, lsn).unwrap();
        let mut rows = stmt.raw_query();
        for _ in 0..10 {
            assert!(rows.next().unwrap().is_some());
        }
        drop(rows);
        (
            stmt.get_status(StatementStatus::FullscanStep),
            stmt.get_status(StatementStatus::Sort),
            stmt.get_status(StatementStatus::VmStep),
        )
    }

    #[test]
    fn a_page_deep_in_a_time_order_costs_what_the_first_does() {
        let index = timeline(5000);
        for session in [None, Some(Column::Session), Some(Column::Main)] {
            let sql = walk_sql(Direction::Descending, false, Select::Views, session);
            let (scans, sorts, first) = counters(&index, &sql, 5001);
            assert_eq!((scans, sorts), (0, 0), "{sql}");
            let (scans, sorts, deep) = counters(&index, &sql, 2500);
            assert_eq!((scans, sorts), (0, 0), "{sql}");
            assert!(
                deep < 2 * first + 100,
                "{sql}: {deep} VM steps against {first}"
            );
        }
    }

    #[test]
    fn relevance_reads_candidates_without_sorting_them() {
        let index = timeline(5000);
        let mut stmt = index.db.conn.prepare(RELEVANCE).unwrap();
        bind(&mut stmt);
        let mut rows = stmt.raw_query();
        let mut read = 0;
        while rows.next().unwrap().is_some() {
            read += 1;
        }
        assert_eq!(read, 5000);
        drop(rows);
        assert_eq!(stmt.get_status(StatementStatus::FullscanStep), 0);
        assert_eq!(stmt.get_status(StatementStatus::Sort), 0);
    }

    #[test]
    fn doc_ids_grow_with_doc_order() {
        let mut index = timeline(50);
        index.rewind(Lsn(20)).unwrap();
        apply(
            &mut index,
            30,
            vec![doc(25, 0, "again", "x"), doc(26, 0, "r3", "dup")],
        );
        let ids: Vec<(i64, i64, i64)> = index
            .db
            .conn
            .prepare("SELECT id, lsn, n FROM docs ORDER BY id")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(ids.len(), 21);
        assert!(ids.windows(2).all(|w| (w[0].1, w[0].2) < (w[1].1, w[1].2)));
    }

    const COUNT: &str =
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < :upto)
         SELECT count(*) FROM c";

    #[test]
    fn a_statement_the_interrupt_stops_fails_as_interrupted() {
        let index = SqliteIndex::open_in_memory(1 << 20).unwrap();
        let (interrupt, asked) = interrupt_after(2);
        let mut code = None;
        let stopped = index.db.interruptible(&interrupt, || {
            index
                .db
                .conn
                .query_row(COUNT, named_params! { ":upto": 100_000_000 }, |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| {
                    code = error.sqlite_error_code();
                    storage(error)
                })
        });
        assert!(matches!(stopped, Err(SearchError::Interrupted)));
        assert_eq!(code, Some(ErrorCode::OperationInterrupted));
        let stopped_at = asked.load(Ordering::Relaxed);
        assert!(stopped_at >= 3, "{stopped_at} checks");
        let count: i64 = index
            .db
            .conn
            .query_row(COUNT, named_params! { ":upto": 100_000 }, |row| row.get(0))
            .unwrap();
        assert_eq!(count, 100_000);
        assert_eq!(asked.load(Ordering::Relaxed), stopped_at);
    }

    fn mixed() -> SqliteIndex {
        mixed_with(|lsn| format!("abc doc {lsn}"))
    }

    fn mixed_with(text: impl Fn(u64) -> String) -> SqliteIndex {
        let mut index = SqliteIndex::open_in_memory(1 << 20).unwrap();
        index.reset(HEADER).unwrap();
        let docs: Vec<Parsed> = (1..=12)
            .map(|lsn| Parsed {
                ts: Some(Timestamp(i64::try_from(lsn).unwrap() * 1000)),
                session: Some(format!("s{}", lsn % 3)),
                kind: if lsn % 2 == 0 {
                    Kind::Prompt
                } else {
                    Kind::Response
                },
                ..doc(lsn, 0, &format!("r{lsn}"), &text(lsn))
            })
            .collect();
        apply(&mut index, 12, docs);
        index
    }

    fn undecodable(index: &SqliteIndex, undecodable: &str) {
        let changed = index
            .db
            .conn
            .execute(
                &format!("UPDATE docs SET codec = 7 WHERE {undecodable}"),
                [],
            )
            .unwrap();
        assert!(changed > 0);
    }

    fn prompts(query: Query) -> Query {
        Query {
            filter: Filter {
                kinds: vec![Kind::Prompt],
                ..Filter::default()
            },
            ..query
        }
    }

    fn search(index: &SqliteIndex, query: &Query) -> Result<Page, SearchError> {
        index.search(
            query,
            &PlainSeal,
            &interrupt_after(usize::MAX).0,
            &Counts::default(),
        )
    }

    fn terms(order: Order) -> Query {
        Query {
            terms: vec!["abc".to_owned()],
            order,
            ..Query::default()
        }
    }

    #[test]
    fn a_search_leaves_out_a_doc_that_does_not_read_back_but_fails_on_one_past_the_ceiling() {
        let query = Query {
            order: Order::Newest,
            ..Query::default()
        };
        let whole = search(&mixed(), &query).unwrap();
        for damage in [
            "UPDATE docs SET bytes = x'ffff', len = 2 WHERE lsn = 12",
            "UPDATE docs SET bytes = CAST('abc' AS BLOB) WHERE lsn = 12",
        ] {
            let damaged = mixed();
            damaged.db.conn.execute(damage, []).unwrap();
            let (page, reports) = reported(|| search(&damaged, &query).unwrap());
            assert_eq!(page.hits, whole.hits[1..], "{damage}");
            assert_eq!(
                reports.matches("a doc does not read back").count(),
                1,
                "{damage}: {reports}"
            );
        }
        let damaged = mixed();
        damaged
            .db
            .conn
            .execute("UPDATE docs SET len = 2000000 WHERE lsn = 12", [])
            .unwrap();
        let (failed, reports) = reported(|| search(&damaged, &query));
        assert!(matches!(failed, Err(SearchError::Storage(_))), "{failed:?}");
        assert_eq!(reports, "");
    }

    #[test]
    fn a_filtered_search_decodes_no_doc_its_filters_reject() {
        let collapsed = |query: Query| Query {
            collapse: Some(Collapse::Session),
            limit: 1,
            ..query
        };
        let excluding = Query {
            exclude: vec!["nowhere".to_owned()],
            order: Order::Newest,
            ..Query::default()
        };
        let queries = [
            terms(Order::Relevance),
            terms(Order::Newest),
            terms(Order::Oldest),
            excluding.clone(),
            collapsed(terms(Order::Newest)),
            collapsed(terms(Order::Oldest)),
            collapsed(excluding.clone()),
            collapsed(Query {
                order: Order::Oldest,
                ..excluding
            }),
        ];
        let whole = mixed();
        let damaged = mixed();
        undecodable(&damaged, "lsn % 2 = 1");
        for query in queries.map(prompts) {
            let first = search(&whole, &query).unwrap();
            let (page, reports) = reported(|| search(&damaged, &query).unwrap());
            assert_eq!(page, first, "{query:?}");
            assert_eq!(reports, "", "{query:?}");
            let next = Query {
                after: first.next.clone(),
                ..query.clone()
            };
            if next.after.is_some() {
                let (page, reports) = reported(|| search(&damaged, &next).unwrap());
                assert_eq!(page, search(&whole, &next).unwrap(), "{next:?}");
                assert_eq!(reports, "", "{next:?}");
            }
            let unfiltered = Query {
                filter: Filter::default(),
                ..query
            };
            let (_, reports) = reported(|| search(&damaged, &unfiltered).unwrap());
            assert!(
                reports.contains("a doc does not read back"),
                "{unfiltered:?} decodes a response"
            );
        }
    }

    #[test]
    fn a_walk_without_terms_decodes_only_its_hits() {
        let page = |query: Query| Query {
            order: Order::Newest,
            limit: 2,
            ..query
        };
        let collapsed = |query: Query| Query {
            collapse: Some(Collapse::Session),
            ..query
        };
        for (query, first_hits, second_hits) in [
            (page(Query::default()), "12, 11", "10, 9"),
            (page(prompts(Query::default())), "12, 10", "8, 6"),
            (collapsed(page(Query::default())), "12, 11", "10"),
        ] {
            let whole = mixed();
            let first = search(&whole, &query).unwrap();
            let next = Query {
                after: first.next.clone(),
                ..query.clone()
            };
            let second = search(&whole, &next).unwrap();
            let damaged = mixed();
            undecodable(&damaged, &format!("lsn NOT IN ({first_hits})"));
            let (page, reports) = reported(|| search(&damaged, &query).unwrap());
            assert_eq!((page, reports.as_str()), (first, ""), "{query:?}");
            let damaged = mixed();
            undecodable(&damaged, &format!("lsn NOT IN ({second_hits})"));
            let (page, reports) = reported(|| search(&damaged, &next).unwrap());
            assert_eq!((page, reports.as_str()), (second.clone(), ""), "{next:?}");
            undecodable(&damaged, &format!("lsn IN ({second_hits})"));
            let (page, reports) = reported(|| search(&damaged, &next).unwrap());
            assert_eq!(page.hits, [], "{next:?} leaves out its hits");
            assert_eq!(page.next, second.next, "{next:?}");
            assert_eq!(
                reports.matches("a doc does not read back").count(),
                second.hits.len(),
                "{next:?}: {reports}"
            );
        }
    }

    #[test]
    fn a_collapsed_page_passes_over_an_earlier_doc_of_its_session_that_does_not_read_back() {
        let excluding = Query {
            exclude: vec!["nowhere".to_owned()],
            order: Order::Newest,
            ..Query::default()
        };
        for query in [excluding, terms(Order::Newest)] {
            let query = Query {
                collapse: Some(Collapse::Session),
                limit: 2,
                ..query
            };
            let whole = mixed();
            let first = search(&whole, &query).unwrap();
            let next = Query {
                after: first.next.clone(),
                ..query.clone()
            };
            let damaged = mixed();
            undecodable(&damaged, "lsn = 12");
            let unmatched = mixed_with(|lsn| {
                if lsn == 12 {
                    "nowhere".to_owned()
                } else {
                    format!("abc doc {lsn}")
                }
            });
            let (page, reports) = reported(|| search(&damaged, &next).unwrap());
            assert_eq!(page, search(&unmatched, &next).unwrap(), "{next:?}");
            assert_ne!(page, search(&whole, &next).unwrap(), "{next:?}");
            assert!(reports.contains("doc=12:0"), "{reports}");
            let topic = format!("topic={}", HEADER.topic);
            assert!(reports.contains(&topic), "{reports}");
            assert!(!reports.contains("TopicId("), "{reports}");
        }
    }

    fn holding(texts: &[&str]) -> SqliteIndex {
        let mut index = SqliteIndex::open_in_memory(1 << 20).unwrap();
        index.reset(HEADER).unwrap();
        let docs: Vec<Parsed> = (1..)
            .zip(texts)
            .map(|(lsn, text)| doc(lsn, 0, &format!("r{lsn}"), text))
            .collect();
        apply(&mut index, texts.len() as u64, docs);
        index
    }

    fn needle(order: Order, limit: u16) -> Query {
        Query {
            terms: vec!["needle".to_owned()],
            order,
            limit,
            ..Query::default()
        }
    }

    #[test]
    fn a_search_counts_the_candidates_its_index_proposes_and_no_other_doc() {
        let index = holding(&["needle", "nee eed edl dle", "xyz"]);
        for order in [Order::Relevance, Order::Newest] {
            let counts = Counts::default();
            let page = index
                .search(&needle(order, 20), &PlainSeal, &Interrupt::NEVER, &counts)
                .unwrap();
            assert_eq!(page.hits.len(), 1, "{order:?}");
            assert_eq!((counts.candidates(), counts.checked()), (2, 2), "{order:?}");
        }
    }

    #[test]
    fn a_later_page_in_a_time_order_counts_no_candidate_before_its_cursor() {
        let index = holding(&["needle"; 5]);
        let first = search(&index, &needle(Order::Newest, 2)).unwrap();
        let counts = Counts::default();
        let later = Query {
            after: first.next,
            ..needle(Order::Newest, 2)
        };
        let page = index
            .search(&later, &PlainSeal, &Interrupt::NEVER, &counts)
            .unwrap();
        assert_eq!(page.hits.len(), 2);
        assert_eq!((counts.candidates(), counts.checked()), (3, 3));
    }

    /// The second page walks back from its cursor through `a`'s docs, past
    /// one that is no candidate, to the doc of `a` the first page showed.
    #[test]
    fn a_collapsed_later_page_counts_only_the_candidates_it_walks_back_through() {
        let mut index = SqliteIndex::open_in_memory(1 << 20).unwrap();
        index.reset(HEADER).unwrap();
        let docs: Vec<Parsed> = [
            (1, "b", "needle b"),
            (2, "a", "needle a2"),
            (3, "c", "needle c"),
            (4, "a", "plain a4"),
            (5, "a", "needle a5"),
        ]
        .into_iter()
        .map(|(lsn, session, text)| Parsed {
            ts: Some(Timestamp(i64::try_from(lsn).unwrap() * 10)),
            session: Some(session.to_owned()),
            ..doc(lsn, 0, &format!("r{lsn}"), text)
        })
        .collect();
        apply(&mut index, 5, docs);
        let collapsed = Query {
            collapse: Some(Collapse::Session),
            ..needle(Order::Newest, 2)
        };
        let first = search(&index, &collapsed).unwrap();
        assert_eq!(first.hits.len(), 2);
        let counts = Counts::default();
        let later = Query {
            after: first.next,
            ..collapsed
        };
        let page = index
            .search(&later, &PlainSeal, &Interrupt::NEVER, &counts)
            .unwrap();
        assert_eq!(page.hits.len(), 1);
        assert_eq!((counts.candidates(), counts.checked()), (3, 3));
    }

    /// The plan alone checks the interrupt four times for this page: once
    /// as it starts, for each of the two docs it is fed, and for the hit.
    #[test]
    fn a_search_asks_its_interrupt_from_within_sqlite() {
        let index = timeline(5000);
        let query = Query {
            terms: vec!["abc".to_owned()],
            order: Order::Newest,
            limit: 1,
            ..Query::default()
        };
        let (counting, asked) = interrupt_after(usize::MAX);
        let page = index
            .search(&query, &PlainSeal, &counting, &Counts::default())
            .unwrap();
        assert_eq!(page.hits.len(), 1);
        let asked = asked.load(Ordering::Relaxed);
        assert!(asked > 8, "{asked} checks");
        assert!(matches!(
            index.search(
                &query,
                &PlainSeal,
                &interrupt_after(4).0,
                &Counts::default()
            ),
            Err(SearchError::Interrupted)
        ));
    }

    /// `s/a`, `q` and `r` hold docs at LSNs 1, 2, 3, 6 and 7, each LSN its
    /// time, all but 7 holding `needle`; `s` and its subagent `s/b`, both
    /// outside the trees of those three, at 4 and 5 if `outside`. `s/a`'s
    /// and `s/b`'s docs store `s` as their main session, so a collapsed
    /// search groups `s/a`'s under it.
    fn kept_and_outside(outside: bool) -> SqliteIndex {
        let mut index = SqliteIndex::open_in_memory(1 << 20).unwrap();
        index.reset(HEADER).unwrap();
        let docs: Vec<Parsed> = [
            (1, "r", None),
            (2, "s/a", Some("s")),
            (3, "q", None),
            (4, "s", None),
            (5, "s/b", Some("s")),
            (6, "s/a", Some("s")),
            (7, "r", None),
        ]
        .into_iter()
        .filter(|&(lsn, _, _)| outside || !(4..=5).contains(&lsn))
        .map(|(lsn, session, main)| {
            let text = if lsn == 7 { "plain" } else { "needle" };
            Parsed {
                ts: Some(Timestamp(i64::try_from(lsn).unwrap())),
                ..doc(lsn, 0, &format!("r{lsn}"), text).of(session, main)
            }
        })
        .collect();
        apply_links(
            &mut index,
            7,
            docs,
            [
                link(2, "s/a", "s"),
                link(5, "s/b", "s"),
                link(6, "s/a", "s"),
            ],
        );
        index
    }

    /// Follows `query` page by page, returning each page's hits' LSNs with the
    /// candidates it counted.
    fn counted_pages(index: &SqliteIndex, query: &Query) -> Vec<(Vec<u64>, u64)> {
        let mut query = query.clone();
        let mut pages = Vec::new();
        loop {
            let counts = Counts::default();
            let page = index
                .search(&query, &PlainSeal, &Interrupt::NEVER, &counts)
                .unwrap();
            let hits = page
                .hits
                .iter()
                .map(|hit| hit.ts.unwrap().0.unsigned_abs())
                .collect();
            pages.push((hits, counts.candidates()));
            match page.next {
                Some(next) => query.after = Some(next),
                None => return pages,
            }
        }
    }

    /// With every doc but one of `r`'s a candidate, the candidates a page
    /// counts are the docs it feeds: the docs outside the kept trees add
    /// none, on the main walk or on the walk back of a collapsed page, and
    /// `Relevance` feeds only the 4 candidates of the kept trees.
    #[test]
    fn a_search_keeping_sessions_feeds_no_doc_outside_their_trees() {
        let kept = |order, collapse| Query {
            collapse,
            filter: Filter {
                sessions: ["s/a", "q", "r"]
                    .iter()
                    .map(|session| {
                        let handle = SessionHandle::derive(HEADER.topic, &harness(), session);
                        hex::encode(handle.0).parse().unwrap()
                    })
                    .collect(),
                ..Filter::default()
            },
            ..needle(order, 1)
        };
        for order in [Order::Relevance, Order::Newest, Order::Oldest] {
            for collapse in [None, Some(Collapse::Session)] {
                let query = kept(order, collapse);
                let pages = counted_pages(&kept_and_outside(true), &query);
                assert_eq!(
                    pages,
                    counted_pages(&kept_and_outside(false), &query),
                    "{query:?}"
                );
                if order == Order::Relevance {
                    assert!(pages.iter().all(|&(_, fed)| fed == 4), "{pages:?}");
                }
                if collapse.is_some() && order == Order::Newest {
                    let hits: Vec<Vec<u64>> = pages.into_iter().map(|(hits, _)| hits).collect();
                    assert_eq!(hits, [[6], [3], [1]]);
                }
            }
        }
    }

    /// The capped set of a ranked search keeping a session is the newest
    /// `RELEVANCE_CAP` of its matching docs.
    #[test]
    fn a_ranked_search_keeping_a_session_caps_its_newest_docs() {
        let mut index = SqliteIndex::open_in_memory(1 << 20).unwrap();
        index.reset(HEADER).unwrap();
        let last = u64::try_from(RELEVANCE_CAP).unwrap() + 2;
        let docs: Vec<Parsed> = (1..=last)
            .map(|lsn| {
                let session = if lsn == last { "other" } else { "k" };
                Parsed {
                    ts: Some(Timestamp(i64::try_from(lsn).unwrap())),
                    ..doc(lsn, 0, &format!("r{lsn}"), "needle").of(session, None)
                }
            })
            .collect();
        apply(&mut index, last, docs);
        let handle = SessionHandle::derive(HEADER.topic, &harness(), "k");
        let query = Query {
            filter: Filter {
                sessions: vec![hex::encode(handle.0).parse().unwrap()],
                ..Filter::default()
            },
            ..needle(Order::Relevance, 40)
        };
        let pages = counted_pages(&index, &query);
        let hits: Vec<u64> = pages.into_iter().flat_map(|(hits, _)| hits).collect();
        assert_eq!(hits.len(), RELEVANCE_CAP);
        assert_eq!(hits.first(), Some(&(last - 1)));
        assert!(!hits.contains(&1));
        assert!(!hits.contains(&last));
    }
}
