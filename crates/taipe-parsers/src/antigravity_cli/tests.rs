#![allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use bytes::Bytes;
use taipe_core::index::{Bump, Doc, DocKey, Kind, Link, Parser, SessionHandle, Timestamp, Yielded};
use taipe_core::log::{Digest, Entry, Harness, IdentityId, Kept, Lsn, StreamId, TopicId};

use super::AntigravityCli;
use crate::json::MAX_DOCS;

const STORED: Timestamp = Timestamp(1_800_000_000_000);
pub(super) const TOPIC: TopicId = TopicId([3; 16]);
const CREATED: Timestamp = Timestamp(1_797_425_351_000);

const TRANSCRIPT: &[u8] = b"agy/S/.system_generated/logs/transcript_full.jsonl";
const OUTPUT: &[u8] = b"agy/S/.system_generated/steps/5/output.txt";
const META: &[u8] = b"agy/S/.system_generated/subagents/C.json";

pub(super) fn entry_at(path: &[u8], kept: Kept) -> Entry {
    Entry {
        lsn: Lsn(7),
        stream: StreamId::new(IdentityId([1; 16]), path.to_vec()),
        harness: crate::ANTIGRAVITY_CLI.into(),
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

fn whole(text: &str) -> Kept {
    Kept::Whole(Bytes::from(text.to_owned()))
}

fn stub(prefix: &'static [u8], suffix: &'static [u8]) -> Kept {
    Kept::Stub {
        prefix: Bytes::from_static(prefix),
        suffix: Bytes::from_static(suffix),
        chaining_values: Bytes::new(),
    }
}

pub(super) fn session(id: &str) -> SessionHandle {
    SessionHandle::derive(TOPIC, &Harness::from(crate::ANTIGRAVITY_CLI), id)
}

/// Returns the entry of `kept` at `path`, its docs and its links, as the
/// index of [`TOPIC`] names them.
fn file(path: &[u8], kept: Kept) -> (Entry, Vec<Doc>, Vec<Option<Link>>) {
    let entry = entry_at(path, kept);
    let arena = Bump::new();
    let mut out = Yielded::default();
    AntigravityCli.parse(&entry, &arena, &mut out);
    let docs = out.docs.iter().map(|doc| doc.to_doc(TOPIC)).collect();
    let links = out.links.iter().map(|link| link.to_link(TOPIC)).collect();
    (entry, docs, links)
}

fn record(line: &str) -> Vec<Doc> {
    let (_, docs, links) = file(TRANSCRIPT, whole(line));
    assert_eq!(links, []);
    docs
}

fn line_key(entry: &Entry) -> DocKey {
    DocKey::Line {
        stream: entry.stream.clone(),
        digest: entry.digest,
    }
}

/// Returns an entry of `path` over the lowest line ceiling, its docs as
/// every parser makes them, and the number of links it states.
fn over_the_line_ceiling(path: &[u8]) -> (Entry, Vec<Doc>, usize) {
    let entry = entry_at(path, whole(&"x".repeat(5000)));
    let arena = Bump::new();
    let mut out = Yielded::default();
    crate::parsers(4352).parse(&entry, &arena, &mut out);
    let docs = out.docs.iter().map(|doc| doc.to_doc(TOPIC)).collect();
    let links = out.links.len();
    (entry, docs, links)
}

const HEAD: &str = r#""status":"DONE","created_at":"2026-12-16T12:49:11Z""#;

#[test]
fn a_prompt_and_a_system_message_are_prompts_of_their_content() {
    for (source, kind) in [
        ("USER_EXPLICIT", "USER_INPUT"),
        ("SYSTEM", "SYSTEM_MESSAGE"),
    ] {
        let (entry, docs, _) = file(
            TRANSCRIPT,
            whole(&format!(
                "{{\"step_index\":0,\"source\":\"{source}\",\"type\":\"{kind}\",{HEAD},\"content\":\"hello\"}}\n"
            )),
        );
        assert_eq!(docs.len(), 1, "{docs:?}");
        let doc = &docs[0];
        assert_eq!(
            (doc.id.n, doc.kind, doc.text.as_str()),
            (0, Kind::Prompt, "hello")
        );
        assert_eq!(doc.session, Some(session("S")));
        assert_eq!(doc.main, Some(session("S")));
        assert_eq!((&doc.tool, &doc.call), (&None, &None));
        assert_eq!(doc.ts, Some(CREATED));
        assert_eq!(doc.key, line_key(&entry));
        assert!(!doc.truncated);
    }
}

#[test]
fn a_planner_record_is_thinking_a_response_and_a_call_per_item_by_position() {
    let docs = record(&format!(
        r#"{{"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE",{HEAD},"model":"m","content":"Running.","thinking":"Two tools.","tool_calls":[{{"name":"run_command","args":{{"CommandLine":"echo a","WaitMsBeforeAsync":5000}}}},{{"name":"list_dir","args":{{"DirectoryPath":"/x"}}}}]}}"#
    ));
    let got: Vec<_> = docs
        .iter()
        .map(|doc| {
            (
                doc.id.n,
                doc.kind,
                doc.tool.as_deref(),
                doc.call.as_deref(),
                doc.text.as_str(),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            (0, Kind::Thinking, None, None, "Two tools."),
            (1, Kind::Response, None, None, "Running."),
            (
                2,
                Kind::ToolCall,
                Some("run_command"),
                Some("5"),
                "run_command\necho a"
            ),
            (
                3,
                Kind::ToolCall,
                Some("list_dir"),
                Some("6"),
                "list_dir\n/x"
            ),
        ]
    );
    assert!(docs.iter().all(|doc| doc.ts == Some(CREATED)));
}

#[test]
fn a_planner_record_without_text_or_calls_yields_only_what_it_has() {
    let docs = record(&format!(
        r#"{{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE",{HEAD},"tool_calls":[{{"name":"send_message","args":{{}}}}]}}"#
    ));
    assert_eq!(docs.len(), 1, "{docs:?}");
    assert_eq!((docs[0].id.n, docs[0].kind), (2, Kind::ToolCall));
    assert_eq!(docs[0].text, "send_message");
    assert_eq!(
        record(&format!(
            r#"{{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE",{HEAD},"content":"","thinking":""}}"#
        )),
        []
    );
}

#[test]
fn a_result_record_is_a_tool_output_of_its_content_and_error_with_its_step_as_call() {
    let docs = record(
        r#"{"step_index":4,"source":"MODEL","type":"GENERIC","status":"INVALID","error":"unknown tool","created_at":"2026-12-16T12:49:11Z","content":"Error invalid tool call"}"#,
    );
    assert_eq!(docs.len(), 1, "{docs:?}");
    let doc = &docs[0];
    assert_eq!((doc.id.n, doc.kind), (0, Kind::ToolOutput));
    assert_eq!(
        (doc.tool.as_deref(), doc.call.as_deref()),
        (None, Some("4"))
    );
    assert_eq!(doc.text, "Error invalid tool call\nunknown tool");
    assert_eq!(doc.ts, Some(CREATED));
}

#[test]
fn an_unlisted_record_is_one_other_doc_of_its_strings() {
    let docs = record(&format!(
        r#"{{"step_index":9,"source":"MODEL","type":"CHECKPOINT",{HEAD},"content":"summary","x":{{"type":"inner","y":"deep"}}}}"#
    ));
    assert_eq!(docs.len(), 1, "{docs:?}");
    let doc = &docs[0];
    assert_eq!((doc.id.n, doc.kind), (0, Kind::Other));
    assert_eq!(doc.text, "MODEL\nDONE\n2026-12-16T12:49:11Z\nsummary\ndeep");
    assert_eq!(doc.session, Some(session("S")));
    assert_eq!(doc.ts, Some(CREATED));
    for line in [
        r#"{"step_index":9,"content":"no source or type"}"#,
        r#"{"step_index":9,"source":"MODEL","type":7,"content":"odd type"}"#,
        r#"{"step_index":9,"source":"USER_EXPLICIT","type":"GENERIC","content":"crossed"}"#,
    ] {
        let docs = record(line);
        assert_eq!(docs.len(), 1, "{line}: {docs:?}");
        assert_eq!(docs[0].kind, Kind::Other, "{line}");
    }
    assert_eq!(
        record(
            r#"{"step_index":9,"source":"MODEL","type":"CHECKPOINT","x":{"userEmail":"a@b.c"},"content":"t"}"#
        ),
        []
    );
}

#[test]
fn a_record_without_step_index_or_not_json_is_one_other_doc_of_its_raw_text() {
    for line in [
        "{\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"created_at\":\"2026-12-16T12:49:11Z\",\"content\":\"hi\"}\n",
        "{\"step_index\":\"3\",\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"content\":\"hi\"}\n",
        "{\"step_index\":-1,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"content\":\"hi\"}\n",
        "[3,\"USER_EXPLICIT\",\"USER_INPUT\"]\n",
        "not json at all\n",
        "{\"step_index\":1,\"content\":\"cut",
    ] {
        let (entry, docs, links) = file(TRANSCRIPT, whole(line));
        assert_eq!(docs.len(), 1, "{line}: {docs:?}");
        let doc = &docs[0];
        assert_eq!(
            (doc.id.n, doc.kind, doc.text.as_str()),
            (0, Kind::Other, line)
        );
        assert_eq!(doc.session, Some(session("S")));
        assert_eq!(doc.ts, Some(STORED));
        assert_eq!(doc.key, line_key(&entry));
        assert_eq!(links, []);
    }
}

#[test]
fn a_record_whose_time_does_not_read_takes_the_stored_time() {
    for created in [r#""yesterday""#, "1797425351", "null"] {
        let docs = record(&format!(
            r#"{{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","created_at":{created},"content":"hi"}}"#
        ));
        assert_eq!(docs.len(), 1, "{created}");
        assert_eq!(
            (docs[0].kind, docs[0].ts),
            (Kind::Prompt, Some(STORED)),
            "{created}"
        );
    }
}

#[test]
fn odd_tool_calls_become_other_docs_numbered_as_their_calls_would_be() {
    let planner = |calls: &str| {
        record(&format!(
            r#"{{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":{calls}}}"#
        ))
        .into_iter()
        .map(|doc| (doc.id.n, doc.kind, doc.tool, doc.call, doc.text))
        .collect::<Vec<_>>()
    };
    assert_eq!(
        planner(r#"{"name":"run_command","args":{"a":"b"}}"#),
        [(2, Kind::Other, None, None, "run_command\nb".to_owned())]
    );
    assert_eq!(
        planner(r#"["loose",{"name":7,"args":{"a":"b"}},{"args":{"a":"c"}},{"name":"x"}]"#),
        [
            (2, Kind::Other, None, None, "loose".to_owned()),
            (3, Kind::Other, None, None, "b".to_owned()),
            (
                4,
                Kind::ToolCall,
                None,
                Some("4".to_owned()),
                "c".to_owned()
            ),
            (
                5,
                Kind::ToolCall,
                Some("x".to_owned()),
                Some("5".to_owned()),
                "x".to_owned()
            ),
        ]
    );
    assert_eq!(
        planner(r#"[["run_command",{"a":"b"}]]"#),
        [(2, Kind::Other, None, None, "run_command\nb".to_owned())]
    );
    assert_eq!(
        planner(r#"[5,{"name":null,"args":{"a":"d"}}]"#),
        [(
            3,
            Kind::ToolCall,
            None,
            Some("3".to_owned()),
            "d".to_owned()
        )]
    );
    assert_eq!(planner("null"), []);
}

#[test]
fn a_listed_record_whose_named_key_holds_a_value_that_cannot_be_read_is_one_other_doc_of_its_raw_text()
 {
    let planner = r#""source":"MODEL","type":"PLANNER_RESPONSE""#;
    let result = r#""source":"MODEL","type":"GENERIC""#;
    let prompt = r#""source":"USER_EXPLICIT","type":"USER_INPUT""#;
    for bad in [r#""\udc00""#, "1e400"] {
        for keys in [
            format!(r#"{prompt},"content":{bad}"#),
            format!(r#"{planner},"thinking":{bad}"#),
            format!(r#"{planner},"content":{bad}"#),
            format!(r#"{planner},"tool_calls":{bad}"#),
            format!(r#"{planner},"tool_calls":[{bad}]"#),
            format!(r#"{planner},"tool_calls":[{{"name":"a","args":{bad}}}]"#),
            format!(r#"{planner},"tool_calls":[{{"name":"a","args":{{"x":{bad}}}}}]"#),
            format!(r#"{result},"content":{bad}"#),
            format!(r#"{result},"content":"ok","error":{bad}"#),
        ] {
            let line = format!(r#"{{"step_index":1,"created_at":"2026-12-16T12:49:11Z",{keys}}}"#);
            let (entry, docs, links) = file(TRANSCRIPT, whole(&line));
            assert_eq!(links, [], "{line}");
            assert_eq!(docs.len(), 1, "{line}: {docs:?}");
            let doc = &docs[0];
            assert_eq!((doc.kind, doc.text.as_str()), (Kind::Other, line.as_str()));
            assert_eq!(doc.session, Some(session("S")));
            assert_eq!(doc.key, line_key(&entry));
            assert_eq!(doc.ts, Some(STORED), "{line}");
        }
    }
    let line = r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"\udc00"}]}"#;
    let docs = record(line);
    assert_eq!(
        (docs.len(), docs[0].kind, docs[0].text.as_str()),
        (1, Kind::Other, line)
    );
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
fn a_record_holding_a_key_of_its_set_twice_is_one_other_doc_of_its_raw_text() {
    let fields = [
        r#""step_index":1"#,
        r#""source":"MODEL""#,
        r#""type":"PLANNER_RESPONSE""#,
        r#""created_at":"2026-12-16T12:49:11Z""#,
        r#""content":"c""#,
        r#""thinking":"t""#,
        r#""tool_calls":[]"#,
        r#""error":"unread for a planner record""#,
    ];
    let once = record(&format!("{{{}}}", fields.join(",")));
    assert_eq!(
        summary(&once),
        [
            (0, Kind::Thinking, "t", None, None),
            (1, Kind::Response, "c", None, None),
        ]
    );
    for field in fields {
        let line = format!("{{{},{field}}}", fields.join(","));
        let (entry, docs, links) = file(TRANSCRIPT, whole(&line));
        assert_eq!(docs.len(), 1, "{line}: {docs:?}");
        let doc = &docs[0];
        assert_eq!((doc.kind, doc.text.as_str()), (Kind::Other, line.as_str()));
        assert_eq!(doc.session, Some(session("S")));
        assert_eq!(doc.key, line_key(&entry));
        assert_eq!(doc.ts, Some(STORED), "{line}");
        assert_eq!(links, [], "{line}");
    }
}

#[test]
fn a_tool_calls_item_holding_a_key_of_its_set_twice_is_an_other_doc_of_its_strings() {
    let docs = record(
        r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","created_at":"2026-12-16T12:49:11Z","tool_calls":[
            {"name":"a","name":"b","args":{"x":"y"}},
            {"name":"c","args":{"x":"1"},"args":{"x":"2"}},
            {"name":"d"}
        ]}"#,
    );
    assert_eq!(
        summary(&docs),
        [
            (2, Kind::Other, "a\nb\ny", None, None),
            (3, Kind::Other, "c\n1\n2", None, None),
            (4, Kind::ToolCall, "d", Some("d"), Some("4")),
        ]
    );
    assert!(docs.iter().all(|doc| doc.ts == Some(CREATED)));
}

#[test]
fn an_object_any_of_whose_types_is_image_or_document_has_no_strings() {
    let docs = record(
        r#"{"step_index":9,"source":"MODEL","type":"CHECKPOINT","x":{"type":"inner","y":"secret","type":"image"},"content":"kept"}"#,
    );
    assert_eq!(
        summary(&docs),
        [(0, Kind::Other, "MODEL\nkept", None, None)]
    );
    let docs = record(
        r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"run","args":{"a":{"type":"document","type":"x","b":"secret"},"c":"kept"}}]}"#,
    );
    assert_eq!(
        summary(&docs),
        [(2, Kind::ToolCall, "run\nkept", Some("run"), Some("2"))]
    );
}

#[test]
fn a_repeat_of_any_other_key_is_passed_over_or_walked_each_time() {
    let docs = record(
        r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"A","status":"B","content":"hi"}"#,
    );
    assert_eq!(summary(&docs), [(0, Kind::Prompt, "hi", None, None)]);
    let docs = record(
        r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"run","id":"x","id":"y","args":{"a":"b","a":"c"}}]}"#,
    );
    assert_eq!(
        summary(&docs),
        [(2, Kind::ToolCall, "run\nb\nc", Some("run"), Some("2"))]
    );
    let docs = record(r#"{"step_index":9,"source":"MODEL","type":"CHECKPOINT","x":"a","x":"b"}"#);
    assert_eq!(
        summary(&docs),
        [(0, Kind::Other, "MODEL\na\nb", None, None)]
    );
}

#[test]
fn a_call_past_the_largest_step_has_none() {
    let calls = |step: u64| {
        record(&format!(
            r#"{{"step_index":{step},"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{{"name":"a"}},{{"name":"b"}}]}}"#
        ))
        .into_iter()
        .map(|doc| doc.call)
        .collect::<Vec<_>>()
    };
    assert_eq!(
        calls(u64::MAX - 2),
        [Some((u64::MAX - 1).to_string()), Some(u64::MAX.to_string())]
    );
    assert_eq!(calls(u64::MAX - 1), [Some(u64::MAX.to_string()), None]);
    assert_eq!(calls(u64::MAX), [None, None]);
}

#[test]
fn calls_past_the_doc_limit_join_the_last_doc() {
    let items: Vec<String> = (0..300).map(|i| format!(r#"{{"name":"t{i}"}}"#)).collect();
    let docs = record(&format!(
        r#"{{"step_index":0,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{}]}}"#,
        items.join(",")
    ));
    assert_eq!(docs.len(), MAX_DOCS - 2);
    let last = docs.last().unwrap();
    assert_eq!((last.id.n, last.kind), (255, Kind::Other));
    assert!(last.text.starts_with("t253\nt254\n") && last.text.ends_with("\nt299"));
    let before = &docs[docs.len() - 2];
    assert_eq!((before.id.n, before.call.as_deref()), (254, Some("253")));
}

#[test]
fn a_stub_of_a_transcript_record_is_an_other_doc_of_its_two_ends_with_its_session() {
    let (entry, docs, links) = file(
        TRANSCRIPT,
        stub(b"{\"step_index\":2,\"content\":\"start", b"end\"}\n"),
    );
    assert_eq!(docs.len(), 1, "{docs:?}");
    let doc = &docs[0];
    assert_eq!((doc.kind, doc.session), (Kind::Other, Some(session("S"))));
    assert_eq!((&doc.tool, &doc.call), (&None, &None));
    assert_eq!(doc.key, line_key(&entry));
    assert_eq!(doc.ts, Some(STORED));
    assert!(doc.truncated);
    assert_eq!(links, []);
}

#[test]
fn a_tool_output_file_is_one_tool_output_doc_with_its_step_as_call() {
    let text = "Command exited with code 0.\n\nCommand output:\nok\n";
    let (entry, docs, links) = file(OUTPUT, whole(text));
    assert_eq!(docs.len(), 1, "{docs:?}");
    let doc = &docs[0];
    assert_eq!((doc.kind, doc.text.as_str()), (Kind::ToolOutput, text));
    assert_eq!(doc.session, Some(session("S")));
    assert_eq!(
        (doc.tool.as_deref(), doc.call.as_deref()),
        (None, Some("5"))
    );
    assert_eq!(doc.key, line_key(&entry));
    assert_eq!(doc.ts, Some(STORED));
    assert!(!doc.truncated);
    assert_eq!(links, []);
    assert_eq!(file(OUTPUT, whole("")).1, []);
    let (_, docs, _) = file(b"agy/S/.system_generated/steps/007/output.txt", whole(text));
    assert_eq!(docs[0].call.as_deref(), Some("007"));
}

#[test]
fn a_stub_of_a_tool_output_file_keeps_its_step_as_call() {
    let (entry, docs, links) = file(OUTPUT, stub(b"first", b"last"));
    assert_eq!(docs.len(), 1, "{docs:?}");
    let doc = &docs[0];
    assert_eq!(
        (doc.kind, doc.text.as_str()),
        (Kind::ToolOutput, "first\nlast")
    );
    assert_eq!(doc.session, Some(session("S")));
    assert_eq!(
        (doc.tool.as_deref(), doc.call.as_deref()),
        (None, Some("5"))
    );
    assert_eq!(doc.key, line_key(&entry));
    assert_eq!(doc.ts, Some(STORED));
    assert!(doc.truncated);
    assert_eq!(links, []);
}

#[test]
fn a_tool_output_file_over_the_line_ceiling_has_what_its_stub_has() {
    let (entry, docs, links) = over_the_line_ceiling(OUTPUT);
    let (_, stubbed, _) = file(OUTPUT, stub(b"first", b"last"));
    assert_eq!(docs.len(), 1, "{docs:?}");
    let fields = |doc: &Doc| {
        (
            doc.kind,
            doc.session,
            doc.call.clone(),
            doc.key.clone(),
            doc.truncated,
        )
    };
    assert_eq!(fields(&docs[0]), fields(&stubbed[0]));
    assert_eq!(docs[0].key, line_key(&entry));
    assert_eq!(links, 0);
}

#[test]
fn a_metadata_file_that_names_its_child_states_the_link_and_no_doc() {
    let meta = r#"{"conversationId":"C", "subagentDescriptor":{"typeName":"research", "role":"r"}, "state":"SUBAGENT_STATE_ALIVE", "spawnStepIndex":3}"#;
    let (_, docs, links) = file(META, whole(meta));
    assert_eq!(docs, []);
    assert_eq!(
        links,
        [Some(Link {
            child: session("C"),
            parent: session("S"),
            lsn: Lsn(7),
        })]
    );
    let (_, docs, links) = file(META, whole(r#"{"conversationId":""}"#));
    assert_eq!(docs, []);
    assert_eq!(links.len(), 1);
    assert_eq!(links[0].unwrap().child, session(""));
}

#[test]
fn a_metadata_file_of_another_shape_is_one_other_doc_of_its_strings() {
    for (meta, text) in [
        (r#"{"childConversationId":"C","role":"r"}"#, "C\nr"),
        (r#"{"conversationId":{"id":"C"}}"#, "C"),
        (r#"{"conversationId":7,"x":"y"}"#, "y"),
        (r#"["C"]"#, "C"),
        (r#""C""#, "C"),
        (r#"{"x":"a","x":"b"}"#, "a\nb"),
    ] {
        let (entry, docs, links) = file(META, whole(meta));
        assert_eq!(links, [], "{meta}");
        assert_eq!(docs.len(), 1, "{meta}: {docs:?}");
        let doc = &docs[0];
        assert_eq!((doc.kind, doc.text.as_str()), (Kind::Other, text), "{meta}");
        assert_eq!(doc.session, Some(session("S")));
        assert_eq!((&doc.tool, &doc.call), (&None, &None));
        assert_eq!(doc.key, line_key(&entry));
        assert_eq!(doc.ts, Some(STORED));
    }
    for meta in [
        "{}",
        "5",
        "-1",
        "1.5",
        "true",
        "null",
        r#"{"x":{"y":[1,2]}}"#,
        r#"[[1],{"a":2}]"#,
        r#"{"userEmail":"a@b","x":"y"}"#,
    ] {
        assert_eq!(file(META, whole(meta)).1, [], "{meta}");
        assert_eq!(file(META, whole(meta)).2, [], "{meta}");
    }
}

#[test]
fn a_metadata_file_that_does_not_parse_is_one_other_doc_of_its_raw_text() {
    for meta in [
        "not json",
        r#"{"conversationId":"C""#,
        r#"{"conversationId":"C","conversationId":"D"}"#,
        r#"{"conversationId":"\udc00"}"#,
        r#"{"conversationId":"C"} trailing"#,
        "[1,",
        r#"{"conversationId":"#,
        r#"{"x":"#,
    ] {
        let (entry, docs, links) = file(META, whole(meta));
        assert_eq!(links, [], "{meta}");
        assert_eq!(docs.len(), 1, "{meta}: {docs:?}");
        let doc = &docs[0];
        assert_eq!((doc.kind, doc.text.as_str()), (Kind::Other, meta));
        assert_eq!(doc.session, Some(session("S")));
        assert_eq!(doc.key, line_key(&entry));
        assert_eq!(doc.ts, Some(STORED));
    }
    let (_, docs, _) = file(
        META,
        Kept::Whole(Bytes::from_static(b"{\"conversationId\":\"\xff\"}")),
    );
    assert_eq!(docs[0].text, "{\"conversationId\":\"?\"}");
}

#[test]
fn a_stub_of_a_metadata_file_is_an_other_doc_of_its_two_ends() {
    let (entry, docs, links) = file(META, stub(b"{\"conversationId\":\"C\"", b"}"));
    assert_eq!(links, []);
    assert_eq!(docs.len(), 1, "{docs:?}");
    let doc = &docs[0];
    assert_eq!((doc.kind, doc.session), (Kind::Other, Some(session("S"))));
    assert_eq!(doc.key, line_key(&entry));
    assert!(doc.truncated);

    let (entry, docs, links) = over_the_line_ceiling(META);
    assert_eq!(links, 0);
    assert_eq!(docs.len(), 1, "{docs:?}");
    assert_eq!(
        (docs[0].kind, docs[0].session),
        (Kind::Other, Some(session("S")))
    );
    assert_eq!(docs[0].key, line_key(&entry));
    assert!(docs[0].truncated);
}

#[test]
fn an_entry_of_a_path_the_parser_does_not_know_is_one_other_doc_of_its_raw_text() {
    let text = r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","content":"hi"}"#;
    for path in [
        &b"agy/S/.system_generated/logs/transcript.jsonl"[..],
        b"agy/S/.system_generated/messages/m.json",
        b"agy/S/.system_generated/tasks/task-2.log",
        b"agy/S/.system_generated/steps/2/output.txt/x",
        b"agy/S/.system_generated/steps/output.txt",
        b"agy/S/.system_generated/subagents/C.txt",
        b"agy/S/.system_generated/subagents/x/C.json",
        b"agy/S/logs/transcript_full.jsonl",
        b"agy/S/x/.system_generated/logs/transcript_full.jsonl",
        b"agy/\xff/.system_generated/logs/transcript_full.jsonl",
    ] {
        let (entry, docs, links) = file(path, whole(text));
        assert_eq!(docs.len(), 1, "{docs:?}");
        let doc = &docs[0];
        assert_eq!((doc.kind, doc.text.as_str()), (Kind::Other, text));
        assert_eq!((doc.session, doc.ts), (None, Some(STORED)));
        assert_eq!(doc.key, line_key(&entry));
        assert_eq!(links, []);
    }
    let (_, docs, _) = over_the_line_ceiling(b"agy/S/.system_generated/messages/m.json");
    assert_eq!((docs[0].kind, docs[0].session), (Kind::Other, None));
}

#[test]
fn a_record_or_metadata_file_holding_a_value_that_cannot_be_read_is_one_other_doc_of_its_raw_text()
{
    let bad: [&[u8]; 3] = [b"1e400", b"\"\\udc00\"", b"\"\xff\""];
    let mut cases: Vec<(&[u8], Vec<u8>)> = Vec::new();
    for value in bad {
        cases.extend([
            (
                TRANSCRIPT,
                [
                    &b"{\"step_index\":9,\"source\":\"MODEL\",\"type\":\"CHECKPOINT\",\"content\":\"t\",\"x\":"[..],
                    value,
                    b"}\n",
                ]
                .concat(),
            ),
            (
                TRANSCRIPT,
                [
                    &b"{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"content\":"[..],
                    value,
                    b"}\n",
                ]
                .concat(),
            ),
            (META, [&b"{\"x\":\"a\",\"y\":"[..], value, b"}"].concat()),
            (META, [&b"[\"a\","[..], value, b"]"].concat()),
            (META, value.to_vec()),
        ]);
    }
    cases.push((
        TRANSCRIPT,
        b"{\"step_index\":0,\"source\":\"USER_EXPLICIT\",\"type\":\"USER_INPUT\",\"content\":\"hi\",\"model\":\"\xff\"}\n".to_vec(),
    ));
    cases.push((META, b"{\"conversationId\":\"C\",\"y\":\"\xff\"}".to_vec()));
    let mut wrong = Vec::new();
    for (path, line) in cases {
        let (entry, docs, links) = file(path, Kept::Whole(Bytes::from(line.clone())));
        let shown = String::from_utf8_lossy(&line).into_owned();
        let raw = docs.len() == 1
            && links.is_empty()
            && docs[0].kind == Kind::Other
            && docs[0].text == shown.replace('\u{fffd}', "?")
            && docs[0].session == Some(session("S"))
            && docs[0].key == line_key(&entry)
            && docs[0].ts == Some(STORED);
        if !raw {
            wrong.push((shown, docs.len(), links.len()));
        }
    }
    assert_eq!(wrong, []);
}

#[test]
fn a_lost_entry_yields_nothing() {
    for path in [TRANSCRIPT, OUTPUT, META] {
        let (_, docs, links) = file(
            path,
            Kept::Lost {
                stored_digest: Digest::EMPTY_CHAIN,
            },
        );
        assert_eq!((docs, links), (vec![], vec![]));
    }
}

#[test]
fn an_escaped_tool_name_is_kept_unescaped() {
    let docs = record(
        r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"run\u005fcommand"}]}"#,
    );
    assert_eq!(docs[0].tool.as_deref(), Some("run_command"));
    assert_eq!(docs[0].text, "run_command");
}
