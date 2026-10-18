//! Checks [`fold`] against the trigram tokenizer of the bundled SQLite, for
//! every codepoint the tokenizer's tables can fold.

use rusqlite::Connection;
use taipe_core::search::fold;

const TABLES_END: u32 = 0x10500;

#[test]
fn fold_matches_the_trigram_tokenizer() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE VIRTUAL TABLE t USING fts5 (x, tokenize = 'trigram', detail = full);
         CREATE VIRTUAL TABLE v USING fts5vocab (t, 'instance');",
    )
    .unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    {
        let mut insert = tx
            .prepare("INSERT INTO t (rowid, x) VALUES (?1, ?2)")
            .unwrap();
        for c in (1..TABLES_END).filter_map(char::from_u32) {
            insert
                .execute((u32::from(c), format!("{c}\u{1}\u{1}")))
                .unwrap();
        }
    }
    tx.commit().unwrap();

    let mut checked = 0;
    let mut stmt = conn.prepare("SELECT doc, term FROM v").unwrap();
    let rows = stmt
        .query_map([], |row| {
            Ok((row.get::<_, u32>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap();
    for row in rows {
        let (code, term) = row.unwrap();
        let c = char::from_u32(code).unwrap();
        let folded = term.chars().next().unwrap();
        assert_eq!(fold(c), folded, "U+{code:04X}");
        checked += 1;
    }
    assert_eq!(checked, (1..TABLES_END).filter_map(char::from_u32).count());

    for c in (TABLES_END..=u32::from(char::MAX)).filter_map(char::from_u32) {
        assert_eq!(fold(c), c);
    }
}
