#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use bytes::Bytes;
use proptest::prelude::*;
use taipe_core::index::{
    Batch, Bump, Doc, DocKey, Header, IndexRead, IndexWrite, Kind, Link, MemoryIndex, Parser,
    SessionHandle, Timestamp, Yielded,
};
use taipe_core::log::{Digest, Entry, Harness, IdentityId, Kept, Lsn, StreamId, TopicId};

use super::ClaudeCode;
use crate::json::MAX_DOCS;

const STORED: Timestamp = Timestamp(1_800_000_000_000);

fn entry(kept: Kept) -> Entry {
    entry_at(b"claude/p/s.jsonl", kept)
}

fn entry_at(path: &[u8], kept: Kept) -> Entry {
    Entry {
        lsn: Lsn(7),
        stream: StreamId::new(IdentityId([1; 16]), path.to_vec()),
        harness: "claude-code-cli".into(),
        generation: 0,
        seq: 0,
        offset: 0,
        len: kept.len(),
        digest: Digest::of(b"line"),
        kept,
        redacted: false,
        stored_digest: Digest::EMPTY_CHAIN,
        topic_chain: Digest::EMPTY_CHAIN,
        stored: STORED,
    }
}

fn parse_entry(entry: &Entry) -> Vec<Doc> {
    parse_with_links(entry).0
}

/// Returns the docs and the links of `entry`, as the index of [`TOPIC`]
/// names them; `None` for a link from a session to itself.
fn parse_with_links(entry: &Entry) -> (Vec<Doc>, Vec<Option<Link>>) {
    let arena = Bump::new();
    let mut out = Yielded::default();
    ClaudeCode.parse(entry, &arena, &mut out);
    (
        out.docs.iter().map(|doc| doc.to_doc(TOPIC)).collect(),
        out.links.iter().map(|link| link.to_link(TOPIC)).collect(),
    )
}

fn links(line: &str) -> Vec<Option<Link>> {
    parse_with_links(&entry(Kept::Whole(Bytes::from(line.to_owned())))).1
}

const TOPIC: TopicId = TopicId([3; 16]);

/// Returns the handle of the session Claude Code gave `id`.
fn session(id: &str) -> SessionHandle {
    SessionHandle::derive(TOPIC, &Harness::from("claude-code-cli"), id)
}

fn parse(line: &str) -> Vec<Doc> {
    parse_entry(&entry(Kept::Whole(Bytes::from(line.to_owned()))))
}

fn one(line: &str) -> Doc {
    let mut docs = parse(line);
    assert_eq!(docs.len(), 1, "{docs:?}");
    docs.remove(0)
}

const WRAPPER: &str = r#""uuid":"u-1","sessionId":"s-1","timestamp":"2026-10-06T06:03:34.806Z","cwd":"/home/a/work","version":"2.1.285""#;

fn record(kind: &str, message: &str) -> String {
    format!(r#"{{"type":"{kind}",{WRAPPER},"message":{message}}}"#)
}

#[test]
fn typed_prompt_reads_the_wrapper_and_nothing_else_of_it() {
    let doc = one(&record(
        "user",
        r#"{"role":"user","content":"why does it hang?"}"#,
    ));
    assert_eq!(doc.kind, Kind::Prompt);
    assert_eq!(doc.text, "why does it hang?");
    assert_eq!(doc.key, DocKey::Record("u-1".to_owned()));
    assert_eq!(doc.session, Some(session("s-1")));
    assert_eq!(doc.main, Some(session("s-1")));
    assert_eq!(doc.ts, Some(Timestamp(1_791_266_614_806)));
    assert_eq!((doc.id.lsn, doc.id.n), (Lsn(7), 0));
    assert_eq!(
        links(&record(
            "user",
            r#"{"role":"user","content":"why does it hang?"}"#
        )),
        []
    );
}

const SUBAGENT: &str = r#""uuid":"u-2","sessionId":"s-1","agentId":"a-7","isSidechain":true,"timestamp":"2026-10-06T06:03:35.000Z""#;

fn subagent_record(kind: &str, message: &str) -> String {
    format!(r#"{{"type":"{kind}",{SUBAGENT},"message":{message}}}"#)
}

fn subagent_link() -> Link {
    Link {
        child: session("s-1/a-7"),
        parent: session("s-1"),
        lsn: Lsn(7),
    }
}

#[test]
fn a_subagent_s_docs_are_its_session_s_and_store_the_main_one() {
    let line = subagent_record(
        "assistant",
        r#"{"role":"assistant","content":[{"type":"text","text":"Looking."},{"type":"tool_use","id":"toolu_2","name":"Bash","input":{"command":"ls"}}]}"#,
    );
    let (docs, links) = parse_with_links(&entry(Kept::Whole(Bytes::from(line))));
    assert_eq!(docs.len(), 2);
    for doc in &docs {
        assert_eq!(doc.session, Some(session("s-1/a-7")));
        assert_eq!(doc.main, Some(session("s-1")));
    }
    assert_eq!(links, [Some(subagent_link())]);
}

#[test]
fn a_subagent_s_record_without_docs_states_its_link() {
    let line = format!(r#"{{"type":"progress",{SUBAGENT},"data":{{"type":"hook_progress"}}}}"#);
    let (docs, links) = parse_with_links(&entry(Kept::Whole(Bytes::from(line))));
    assert_eq!(docs, []);
    assert_eq!(links, [Some(subagent_link())]);
}

#[test]
fn a_record_with_an_agent_and_no_session_has_neither_session_nor_link() {
    let (docs, links) = parse_with_links(&entry(Kept::Whole(Bytes::from(
        r#"{"type":"user","uuid":"u-3","agentId":"a-7","message":{"role":"user","content":"hi"}}"#,
    ))));
    assert_eq!(
        docs.iter()
            .map(|doc| (doc.session, doc.main))
            .collect::<Vec<_>>(),
        [(None, None)]
    );
    assert_eq!(links, []);
}

#[test]
fn a_line_that_does_not_parse_and_a_stub_state_no_link() {
    let cut = subagent_record("user", r#"{"role":"user","content":"hi"}"#);
    let (_, links) = parse_with_links(&entry(Kept::Whole(Bytes::from(format!("{cut}x")))));
    assert_eq!(links, []);
    let unpaired = subagent_record("user", r#"{"role":"user","content":"\ud800"}"#);
    let (docs, links) = parse_with_links(&entry(Kept::Whole(Bytes::from(unpaired))));
    assert_eq!(
        docs.iter()
            .map(|doc| (doc.kind, doc.session))
            .collect::<Vec<_>>(),
        [(Kind::Other, None)],
        "the record parses, its message does not"
    );
    assert_eq!(links, []);
    let (_, links) = parse_with_links(&entry(Kept::Stub {
        prefix: Bytes::from(cut.clone()),
        suffix: Bytes::from(cut),
        chaining_values: Bytes::new(),
    }));
    assert_eq!(links, []);
}

#[test]
fn an_index_holds_one_link_for_a_subagent_however_many_lines_state_it() {
    let lines = [
        record("user", r#"{"role":"user","content":"start"}"#),
        format!(r#"{{"type":"progress",{SUBAGENT}}}"#),
        subagent_record("user", r#"{"role":"user","content":"task"}"#).replace("u-2", "u-4"),
        subagent_record("assistant", r#"{"role":"assistant","content":"done"}"#)
            .replace("u-2", "u-5"),
    ];
    let entries: Vec<Entry> = (1..)
        .zip(&lines)
        .map(|(lsn, line)| Entry {
            lsn: Lsn(lsn),
            ..entry(Kept::Whole(Bytes::from(line.clone())))
        })
        .collect();
    let arena = Bump::new();
    let mut out = Yielded::default();
    for entry in &entries {
        ClaudeCode.parse(entry, &arena, &mut out);
    }
    assert_eq!(out.links.len(), 3);
    let mut index = MemoryIndex::new();
    index
        .reset(Header {
            topic: TOPIC,
            parsers: 1,
            line_ceiling: 1 << 20,
        })
        .unwrap();
    index
        .apply(Batch {
            docs: out.docs,
            links: out.links,
            chains: (0..entries.len()).map(|_| Digest::EMPTY_CHAIN).collect(),
        })
        .unwrap();
    let child = session("s-1/a-7");
    assert_eq!(
        index.link(child).unwrap(),
        Some(Link {
            child,
            parent: session("s-1"),
            lsn: Lsn(2),
        })
    );
    for lsn in [1, 3, 4] {
        assert_eq!(index.links_at(Lsn(lsn)).unwrap(), [], "{lsn}");
    }
    let docs = index.scan(None, Lsn::MAX, usize::MAX).unwrap();
    assert_eq!(
        docs.iter()
            .map(|doc| (doc.session, doc.main))
            .collect::<Vec<_>>(),
        [
            (Some(session("s-1")), Some(session("s-1"))),
            (Some(child), Some(session("s-1"))),
            (Some(child), Some(session("s-1"))),
        ]
    );
}

#[test]
fn two_subagents_of_a_200_byte_session_id_stay_two_sessions_with_two_links() {
    let main = "s".repeat(200);
    let lines = ["a-7", "a-8"].map(|agent| {
        format!(
            r#"{{"type":"user","uuid":"u-{agent}","sessionId":"{main}","agentId":"{agent}","message":{{"role":"user","content":"task"}}}}"#
        )
    });
    let entries: Vec<Entry> = (1..)
        .zip(&lines)
        .map(|(lsn, line)| Entry {
            lsn: Lsn(lsn),
            ..entry(Kept::Whole(Bytes::from(line.clone())))
        })
        .collect();
    let arena = Bump::new();
    let mut out = Yielded::default();
    let parsers = crate::parsers(1 << 20);
    for entry in &entries {
        parsers.parse(entry, &arena, &mut out);
    }
    let mut index = MemoryIndex::new();
    index.reset(parsers.header(TOPIC)).unwrap();
    index
        .apply(Batch {
            docs: out.docs,
            links: out.links,
            chains: entries.iter().map(|_| Digest::EMPTY_CHAIN).collect(),
        })
        .unwrap();
    let children = ["a-7", "a-8"].map(|agent| session(&format!("{main}/{agent}")));
    assert_ne!(children[0], children[1]);
    for (lsn, child) in (1..).zip(children) {
        assert_eq!(
            index.link(child).unwrap(),
            Some(Link {
                child,
                parent: session(&main),
                lsn: Lsn(lsn),
            })
        );
    }
    let docs = index.scan(None, Lsn::MAX, usize::MAX).unwrap();
    assert_eq!(
        docs.iter().map(|doc| doc.session).collect::<Vec<_>>(),
        children.map(Some)
    );
}

#[test]
fn blocks_become_docs_numbered_by_position() {
    let docs = parse(&record(
        "assistant",
        r#"{"role":"assistant","content":[
            {"type":"thinking","thinking":"","signature":"c2lnbmF0dXJl"},
            {"type":"text","text":"Checking the lock."},
            {"type":"tool_use","id":"toolu_1","name":"Bash","input":{"command":"grep -rn \"lock\" src","description":"find locks"},"caller":{"type":"direct"}}
        ]}"#,
    ));
    assert_eq!(docs.len(), 2, "empty thinking makes no doc: {docs:?}");
    assert_eq!((docs[0].id.n, docs[0].kind), (1, Kind::Response));
    assert_eq!(docs[0].text, "Checking the lock.");
    assert_eq!((docs[1].id.n, docs[1].kind), (2, Kind::ToolCall));
    assert_eq!(docs[1].tool.as_deref(), Some("Bash"));
    assert_eq!(docs[1].call.as_deref(), Some("toolu_1"));
    assert_eq!(docs[1].text, "Bash\ngrep -rn \"lock\" src\nfind locks");
}

#[test]
fn tool_result_names_its_call_and_drops_images() {
    let doc = one(&record(
        "user",
        r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1","is_error":false,"content":[
            {"type":"text","text":"src/lock.rs:3: lock()"},
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw0KGgo="}}
        ]}]}"#,
    ));
    assert_eq!(doc.kind, Kind::ToolOutput);
    assert_eq!(doc.call.as_deref(), Some("toolu_1"));
    assert_eq!(doc.tool, None);
    assert_eq!(doc.text, "src/lock.rs:3: lock()");
}

#[test]
fn thinking_with_text_is_indexed_without_its_signature() {
    let doc = one(&record(
        "assistant",
        r#"{"role":"assistant","content":[{"type":"thinking","thinking":"maybe a deadlock","signature":"c2ln"}]}"#,
    ));
    assert_eq!(
        (doc.kind, doc.text.as_str()),
        (Kind::Thinking, "maybe a deadlock")
    );
}

#[test]
fn unknown_blocks_and_roles_are_other() {
    let docs = parse(&record(
        "system",
        r#"{"role":"system","content":[{"type":"text","text":"note"},{"type":"server_tool_use","name":"web","query":"q"}]}"#,
    ));
    assert_eq!(
        docs.iter().map(|d| d.kind).collect::<Vec<_>>(),
        [Kind::Other, Kind::Other]
    );
    assert_eq!(docs[1].text, "web\nq");
    assert_eq!(
        parse(&record(
            "user",
            r#"{"role":"user","content":[{"type":"image","source":{}}]}"#
        )),
        []
    );
}

#[test]
fn titles_and_attachments_are_other_without_wrapper_noise() {
    let doc = one(r#"{"type":"ai-title","aiTitle":"Session log search","sessionId":"s-1"}"#);
    assert_eq!(
        (doc.kind, doc.text.as_str()),
        (Kind::Other, "Session log search")
    );
    assert_eq!(doc.session, Some(session("s-1")));
    assert!(matches!(doc.key, DocKey::Line { .. }));

    let doc = one(&format!(
        r#"{{"type":"attachment",{WRAPPER},"attachment":{{"type":"hook_success","content":"hook ran"}},"rendered":[{{"content":"<system-reminder>hook ran</system-reminder>"}}]}}"#
    ));
    assert_eq!(
        doc.text,
        "hook ran\n<system-reminder>hook ran</system-reminder>"
    );
}

#[test]
fn old_titles_and_system_content_are_other() {
    let doc = one(r#"{"type":"summary","summary":"Tested edge cases","leafUuid":"edge_011"}"#);
    assert_eq!(
        (doc.kind, doc.text.as_str()),
        (Kind::Other, "Tested edge cases")
    );

    let doc = one(&format!(
        r#"{{"type":"system","subtype":"away_summary",{WRAPPER},"content":"We are adding a transport.","isMeta":false}}"#
    ));
    assert_eq!(
        (doc.kind, doc.text.as_str()),
        (Kind::Other, "We are adding a transport.")
    );
    assert_eq!(doc.key, DocKey::Record("u-1".to_owned()));
    assert_eq!(
        parse(&format!(
            r#"{{"type":"system","subtype":"turn_duration",{WRAPPER},"durationMs":5,"hookInfos":[{{"command":"/hook.sh"}}]}}"#
        )),
        []
    );
}

#[test]
fn queued_prompts_are_left_to_their_user_turn() {
    assert_eq!(
        parse(
            r#"{"type":"queue-operation","operation":"enqueue","content":"also check the tests","sessionId":"s-1"}"#
        ),
        []
    );
}

#[test]
fn records_with_denied_fields_yield_nothing() {
    let line = format!(
        r#"{{"type":"attachment",{WRAPPER},"attachment":{{"type":"session_context","context":{{"userEmail":"a@b.c"}}}},"rendered":[{{"content":"email a@b.c"}}]}}"#
    );
    assert_eq!(parse(&line), []);
}

#[test]
fn metadata_records_yield_nothing() {
    assert_eq!(
        parse(r#"{"type":"mode","mode":"normal","sessionId":"s-1"}"#),
        []
    );
    assert_eq!(
        parse(r#"{"type":"permission-mode","permissionMode":"auto"}"#),
        []
    );
}

#[test]
fn malformed_messages_and_blocks_keep_the_record() {
    let doc = one(&record("user", r#""just a string""#));
    assert_eq!(
        (doc.kind, doc.text.as_str()),
        (Kind::Other, "just a string")
    );
    assert_eq!(doc.key, DocKey::Record("u-1".to_owned()));

    let docs = parse(&record(
        "user",
        r#"{"role":"user","content":["bare", {"type":"text","text":42}, {"type":"text","text":"fine"}]}"#,
    ));
    assert_eq!(
        docs.iter()
            .map(|d| (d.id.n, d.kind, d.text.as_str()))
            .collect::<Vec<_>>(),
        [(0, Kind::Other, "bare"), (2, Kind::Prompt, "fine")]
    );
    assert!(docs.iter().all(|d| d.session == Some(session("s-1"))));
}

#[test]
fn unparsable_lines_are_indexed_raw() {
    for line in [
        "{not json",
        r#"{"type":"user","type":"assistant","message":{"role":"user","content":"x"}}"#,
        r#"{"type":"user","uuid":5,"message":{"role":"user","content":"x"}}"#,
        "{\"type\":\"user\",\"message\":\"\u{0}\"}",
    ] {
        let doc = one(line);
        assert_eq!(doc.kind, Kind::Other);
        assert_eq!(doc.text, line.replace('\0', ""));
        assert!(matches!(doc.key, DocKey::Line { .. }));
        assert_eq!(doc.ts, Some(STORED));
    }
}

#[test]
fn a_line_of_json_that_is_not_an_object_is_indexed_raw() {
    for line in [
        r#"["x",null,null,null,null,null,{"k":"hiddenpossum"}]"#,
        r#" ["user","u-1","s-1","a-7","2026-10-06T06:03:34.806Z",{"role":"user","content":"hi"}]"#,
        r#""hiddenpossum""#,
        "42",
        "null",
    ] {
        let (docs, links) = parse_with_links(&entry(Kept::Whole(Bytes::from(line))));
        assert_eq!(docs.len(), 1, "{line}: {docs:?}");
        let doc = &docs[0];
        assert_eq!((doc.kind, doc.text.as_str()), (Kind::Other, line), "{line}");
        assert!(matches!(doc.key, DocKey::Line { .. }), "{line}");
        assert_eq!((doc.session, doc.main, doc.ts), (None, None, Some(STORED)));
        assert_eq!(links, [], "{line}");
    }
}

/// A doc's number, kind, text, tool and call.
type Summary<'d> = (u32, Kind, &'d str, Option<&'d str>, Option<&'d str>);

fn summary(docs: &[Doc]) -> Vec<Summary<'_>> {
    docs.iter()
        .map(|doc| {
            (
                doc.id.n,
                doc.kind,
                doc.text.as_str(),
                doc.tool.as_deref(),
                doc.call.as_deref(),
            )
        })
        .collect()
}

#[test]
fn a_record_holding_a_key_of_its_set_twice_is_a_line_that_does_not_parse() {
    let fields = [
        r#""type":"user""#,
        r#""uuid":"u-1""#,
        r#""sessionId":"s-1""#,
        r#""agentId":"a-7""#,
        r#""timestamp":"2026-10-06T06:03:34.806Z""#,
        r#""message":{"role":"user","content":"hi"}"#,
        r#""content":"unread for a user record""#,
    ];
    let once = format!("{{{}}}", fields.join(","));
    let (docs, links) = parse_with_links(&entry(Kept::Whole(Bytes::from(once))));
    assert_eq!(summary(&docs), [(0, Kind::Prompt, "hi", None, None)]);
    assert_eq!(links.len(), 1);
    for field in fields {
        let line = format!("{{{},{field}}}", fields.join(","));
        let (docs, links) = parse_with_links(&entry(Kept::Whole(Bytes::from(line.clone()))));
        assert_eq!(docs.len(), 1, "{line}: {docs:?}");
        let doc = &docs[0];
        assert_eq!((doc.kind, doc.text.as_str()), (Kind::Other, line.as_str()));
        assert!(matches!(doc.key, DocKey::Line { .. }), "{line}");
        assert_eq!((doc.session, doc.ts), (None, Some(STORED)), "{line}");
        assert_eq!(links, [], "{line}");
    }
}

#[test]
fn a_message_or_block_holding_a_key_of_its_set_twice_is_an_other_doc_of_its_strings() {
    for (message, text) in [
        (
            r#"{"role":"user","content":"hi","role":"user"}"#,
            "user\nhi\nuser",
        ),
        (
            r#"{"role":"assistant","content":"a","content":"b"}"#,
            "assistant\na\nb",
        ),
    ] {
        let doc = one(&record("user", message));
        assert_eq!((doc.kind, doc.text.as_str()), (Kind::Other, text));
        assert_eq!(doc.key, DocKey::Record("u-1".to_owned()));
        assert_eq!(doc.session, Some(session("s-1")));
        assert_eq!(doc.ts, Some(Timestamp(1_791_266_614_806)));
    }
    let docs = parse(&record(
        "assistant",
        r#"{"role":"assistant","content":[
            {"type":"text","text":"a","text":"b"},
            {"type":"tool_use","id":"t1","name":"Bash","name":"Sh","input":{"c":"ls"}},
            {"type":"tool_result","tool_use_id":"t1","tool_use_id":"t2","content":"out"},
            {"type":"text","type":"thinking","text":"x"},
            {"type":"text","text":"fine"}
        ]}"#,
    ));
    assert_eq!(
        summary(&docs),
        [
            (0, Kind::Other, "a\nb", None, None),
            (1, Kind::Other, "t1\nBash\nSh\nls", None, None),
            (2, Kind::Other, "t1\nt2\nout", None, None),
            (3, Kind::Other, "x", None, None),
            (4, Kind::Response, "fine", None, None),
        ]
    );
    assert!(
        docs.iter()
            .all(|doc| doc.key == DocKey::Record("u-1".to_owned()))
    );
}

#[test]
fn an_object_any_of_whose_types_is_image_or_document_has_no_strings() {
    let docs = parse(&record(
        "assistant",
        r#"{"role":"assistant","content":[
            {"type":"text","type":"image","text":"secret"},
            {"type":"document","type":"text","text":"secret"},
            {"type":"tool_use","id":"t1","name":"Bash","input":{"a":{"type":"x","type":"image","data":"secret"},"b":"kept"}},
            {"type":"tool_result","tool_use_id":"t1","content":[{"type":"text","type":"document","text":"secret"},{"type":"text","text":"kept"}]}
        ]}"#,
    ));
    assert_eq!(
        summary(&docs),
        [
            (2, Kind::ToolCall, "Bash\nkept", Some("Bash"), Some("t1")),
            (3, Kind::ToolOutput, "kept", None, Some("t1")),
        ]
    );
    let doc = one(&format!(
        r#"{{"type":"attachment",{WRAPPER},"attachment":{{"type":"file","content":"secret","type":"image"}},"rendered":"kept"}}"#
    ));
    assert_eq!((doc.kind, doc.text.as_str()), (Kind::Other, "kept"));
}

#[test]
fn a_repeat_of_any_other_key_is_passed_over_or_walked_each_time() {
    let docs = parse(&format!(
        r#"{{"type":"assistant",{WRAPPER},"cwd":"/b","message":{{"role":"assistant","model":"m","model":"n","content":[
            {{"type":"text","text":"hi","citations":["c"],"citations":["d"]}},
            {{"type":"tool_use","id":"t1","name":"Bash","input":{{"command":"a","command":"b"}}}},
            {{"type":"server_tool_use","query":"a","query":"b"}}
        ]}}}}"#
    ));
    assert_eq!(
        summary(&docs),
        [
            (0, Kind::Response, "hi", None, None),
            (1, Kind::ToolCall, "Bash\na\nb", Some("Bash"), Some("t1")),
            (2, Kind::Other, "a\nb", None, None),
        ]
    );
    let doc = one(&format!(
        r#"{{"type":"attachment",{WRAPPER},"cwd":"/b","rendered":"a","rendered":"b"}}"#
    ));
    assert_eq!((doc.kind, doc.text.as_str()), (Kind::Other, "a\nb"));
}

#[test]
fn stubs_are_indexed_as_both_ends_keyed_by_digest() {
    let entry = entry(Kept::Stub {
        prefix: Bytes::from_static(b"{\"type\":\"user\",\"message\":{\"content\":\"start"),
        suffix: Bytes::from_static(b"end\"},\"uuid\":\"u-9\"}"),
        chaining_values: Bytes::new(),
    });
    let docs = parse_entry(&entry);
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0].key, DocKey::Stub(entry.digest));
    assert_eq!((docs[0].kind, docs[0].session), (Kind::Other, None));
    assert_eq!(docs[0].ts, Some(STORED));
    assert!(docs[0].truncated);
    assert!(docs[0].text.contains("start") && docs[0].text.contains("u-9"));
}

#[test]
fn a_record_without_a_time_it_states_takes_the_stored_time() {
    for wrapper in [
        r#""uuid":"u-1","sessionId":"s-1""#,
        r#""uuid":"u-1","sessionId":"s-1","timestamp":"yesterday""#,
    ] {
        let doc = one(&format!(
            r#"{{"type":"user",{wrapper},"message":{{"role":"user","content":"hi"}}}}"#
        ));
        assert_eq!((doc.kind, doc.ts), (Kind::Prompt, Some(STORED)));
    }
}

const TOOL_OUTPUT: &[u8] = b"claude/-home-a-work/s-1/tool-results/b7c1d2e3f.txt";

fn file(path: &[u8], kept: Kept) -> (Entry, Vec<Doc>, Vec<Option<Link>>) {
    let entry = entry_at(path, kept);
    let (docs, links) = parse_with_links(&entry);
    (entry, docs, links)
}

fn whole(text: &str) -> Kept {
    Kept::Whole(Bytes::from(text.to_owned()))
}

#[test]
fn a_tool_output_file_is_one_tool_output_doc_of_its_path_s_session() {
    let text = "{\"type\":\"user\",\"sessionId\":\"s-9\",\"timestamp\":\"2026-10-06T06:03:34.806Z\"}\nfile.rs\n";
    let (entry, docs, links) = file(TOOL_OUTPUT, whole(text));
    assert_eq!(docs.len(), 1, "{docs:?}");
    let doc = &docs[0];
    assert_eq!(doc.kind, Kind::ToolOutput);
    assert_eq!(doc.text, text);
    assert_eq!(doc.session, Some(session("s-1")));
    assert_eq!(doc.main, Some(session("s-1")));
    assert_eq!((&doc.tool, &doc.call), (&None, &None));
    assert_eq!(doc.ts, Some(STORED));
    assert_eq!(
        doc.key,
        DocKey::Line {
            stream: entry.stream.clone(),
            digest: entry.digest
        }
    );
    assert!(!doc.truncated);
    assert_eq!(links, []);
    assert_eq!(file(TOOL_OUTPUT, whole("")).1, []);
}

#[test]
fn a_stub_of_a_tool_output_file_is_a_tool_output_doc_of_its_two_ends() {
    let (entry, docs, links) = file(
        TOOL_OUTPUT,
        Kept::Stub {
            prefix: Bytes::from_static(b"first"),
            suffix: Bytes::from_static(b"last"),
            chaining_values: Bytes::new(),
        },
    );
    assert_eq!(docs.len(), 1, "{docs:?}");
    let doc = &docs[0];
    assert_eq!(doc.kind, Kind::ToolOutput);
    assert_eq!(doc.text, "first\nlast");
    assert_eq!(doc.session, Some(session("s-1")));
    assert_eq!((&doc.tool, &doc.call), (&None, &None));
    assert_eq!(doc.ts, Some(STORED));
    assert_eq!(
        doc.key,
        DocKey::Line {
            stream: entry.stream.clone(),
            digest: entry.digest
        }
    );
    assert!(doc.truncated);
    assert_eq!(links, []);
}

/// Returns the docs of an entry of `path` over the lowest line ceiling, as
/// every parser makes them.
fn over_the_line_ceiling(path: &[u8]) -> Vec<Doc> {
    let entry = entry_at(path, whole(&"x".repeat(5000)));
    let arena = Bump::new();
    let mut out = Yielded::default();
    crate::parsers(4352).parse(&entry, &arena, &mut out);
    out.docs.iter().map(|doc| doc.to_doc(TOPIC)).collect()
}

#[test]
fn a_tool_output_file_over_the_line_ceiling_keeps_its_kind_and_session() {
    let docs = over_the_line_ceiling(TOOL_OUTPUT);
    assert_eq!(docs.len(), 1, "{docs:?}");
    let doc = &docs[0];
    assert_eq!(
        (doc.kind, doc.session, doc.truncated),
        (Kind::ToolOutput, Some(session("s-1")), true)
    );
    assert_eq!((&doc.tool, &doc.call), (&None, &None));
}

#[test]
fn a_subagent_s_metadata_file_yields_nothing() {
    let path = b"claude/-home-a-work/s-1/subagents/agent-a7.meta.json";
    let meta =
        r#"{"agentType":"general-purpose","description":"look around","toolUseId":"toolu_1"}"#;
    assert_eq!(file(path, whole(meta)).1, []);
    assert_eq!(file(path, whole(meta)).2, []);
    let stub = Kept::Stub {
        prefix: Bytes::from_static(b"{\"agentType\""),
        suffix: Bytes::from_static(b"}"),
        chaining_values: Bytes::new(),
    };
    assert_eq!(file(path, stub).1, []);
}

#[test]
fn an_entry_of_a_path_the_parser_does_not_know_is_one_other_doc_of_its_text() {
    let record = record("user", r#"{"role":"user","content":"hi"}"#);
    for path in [
        &b"claude/p/config.meta.json"[..],
        b"claude/p/s-1/subagents/agent-a7.json",
        b"claude/p/tool-results/b7c1d2e3f.txt",
        b"claude/p/s-1/x/tool-results/b7c1d2e3f.txt",
        b"claude/p/s-1/tool-results/b7c1d2e3f.md",
        b"claude/p/s-1/tool-results/b7c1d2e3f.txt/x.txt",
        b"claude/p/\xff/tool-results/b7c1d2e3f.txt",
        b"claude/p/s-1.json",
    ] {
        let (entry, docs, links) = file(path, whole(&record));
        assert_eq!(docs.len(), 1, "{docs:?}");
        let doc = &docs[0];
        assert_eq!((doc.kind, doc.session), (Kind::Other, None), "{path:?}");
        assert_eq!(doc.text, record);
        assert_eq!(doc.ts, Some(STORED));
        assert_eq!(
            doc.key,
            DocKey::Line {
                stream: entry.stream.clone(),
                digest: entry.digest
            }
        );
        assert_eq!(links, []);

        let stub = Kept::Stub {
            prefix: Bytes::from_static(b"first"),
            suffix: Bytes::from_static(b"last"),
            chaining_values: Bytes::new(),
        };
        let (entry, stub, _) = file(path, stub);
        for docs in [stub, over_the_line_ceiling(path)] {
            assert_eq!(docs.len(), 1, "{path:?}: {docs:?}");
            let doc = &docs[0];
            assert_eq!((doc.kind, doc.session), (Kind::Other, None), "{path:?}");
            assert_eq!(doc.key, DocKey::Stub(entry.digest));
            assert_eq!(doc.ts, Some(STORED));
            assert!(doc.truncated);
        }
    }
    let (_, docs, _) = file(b"claude/p/s-1/subagents/agent-a7.jsonl", whole(&record));
    assert_eq!(
        docs.iter().map(|doc| doc.kind).collect::<Vec<_>>(),
        [Kind::Prompt]
    );
}

#[test]
fn a_run_of_invalid_bytes_in_a_raw_line_is_one_question_mark() {
    let mut line = vec![0xff; 1 << 14];
    line.extend_from_slice(b"{payload");
    let doc = one_of(Kept::Whole(Bytes::from(line.clone())));
    assert_eq!(doc.text, "?{payload");
    assert!(doc.text.len() <= line.len());
}

#[test]
fn a_stub_with_an_invalid_prefix_keeps_its_suffix_whole() {
    let doc = one_of(Kept::Stub {
        prefix: Bytes::from(vec![0xc3; 1024]),
        suffix: Bytes::from_static(b"\xa9tail\"}"),
        chaining_values: Bytes::new(),
    });
    assert_eq!(doc.text, "?\n?tail\"}");
    assert!(doc.truncated);
}

#[test]
fn a_valid_replacement_character_is_kept_as_itself() {
    let doc = one_of(Kept::Whole(Bytes::from_static(
        "{\u{fffd}\u{fffd}".as_bytes(),
    )));
    assert_eq!(doc.text, "{\u{fffd}\u{fffd}");
}

fn one_of(kept: Kept) -> Doc {
    let mut docs = parse_entry(&entry(kept));
    assert_eq!(docs.len(), 1, "{docs:?}");
    docs.remove(0)
}

fn record_of(strings: &[String; 4], role: &str) -> String {
    let [title, text, thinking, input] = strings;
    serde_json::json!({
        "type": role,
        "uuid": title,
        "sessionId": title,
        "message": {
            "role": role,
            "content": [
                {"type": "text", "text": text},
                {"type": "thinking", "thinking": thinking, "signature": title},
                {"type": "tool_use", "id": title, "name": title, "input": {"command": input, "args": [text, {"deep": thinking}]}},
                {"type": "tool_result", "tool_use_id": title, "content": [{"type": "text", "text": input}]},
                {"type": "other", "a": text, "b": [input, thinking]},
            ],
        },
    })
    .to_string()
}

proptest! {
    #[test]
    fn a_record_s_docs_are_never_longer_than_its_line(
        strings in proptest::array::uniform4(".{0,40}"),
        assistant: bool,
    ) {
        let line = record_of(&strings, if assistant { "assistant" } else { "user" });
        let docs = parse(&line);
        prop_assert!(docs.len() > 1);
        prop_assert!(docs.iter().all(|doc| doc.text.len() <= line.len()));
    }

    #[test]
    fn a_doc_s_text_is_never_longer_than_what_it_is_parsed_from(
        line: Vec<u8>,
        prefix: Vec<u8>,
        suffix: Vec<u8>,
    ) {
        let whole = parse_entry(&entry(Kept::Whole(Bytes::from(line.clone()))));
        prop_assert!(whole.iter().all(|doc| doc.text.len() <= line.len()));
        let stub = parse_entry(&entry(Kept::Stub {
            prefix: Bytes::from(prefix.clone()),
            suffix: Bytes::from(suffix.clone()),
            chaining_values: Bytes::new(),
        }));
        prop_assert!(
            stub.iter()
                .all(|doc| doc.text.len() <= prefix.len() + suffix.len() + 1)
        );
    }
}

#[test]
fn nul_bytes_are_stripped_from_text() {
    let doc = one(&record("user", r#"{"role":"user","content":"a\u0000b"}"#));
    assert_eq!(doc.text, "ab");
}

#[test]
fn blocks_past_the_limit_join_the_last_doc() {
    let blocks: Vec<String> = (0..MAX_DOCS + 10)
        .map(|i| format!(r#"{{"type":"text","text":"b{i}"}}"#))
        .collect();
    let docs = parse(&record(
        "assistant",
        &format!(r#"{{"role":"assistant","content":[{}]}}"#, blocks.join(",")),
    ));
    assert_eq!(docs.len(), MAX_DOCS);
    let last = docs.last().unwrap();
    assert_eq!(
        (last.id.n, last.kind),
        (u32::try_from(MAX_DOCS - 1).unwrap(), Kind::Other)
    );
    assert!(last.text.starts_with(&format!("b{}\n", MAX_DOCS - 1)));
    assert!(last.text.ends_with(&format!("b{}", MAX_DOCS + 9)));
}
