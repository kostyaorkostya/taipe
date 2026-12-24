#![allow(clippy::unwrap_used)]

use serde_json::Value;

use crate::samples::{Line, Sample};
use crate::walk::Text;

const SAMPLE: Sample = Sample {
    dir: "claude-code",
    harness: crate::CLAUDE_CODE,
    note: "../../docs/operations.md",
};

/// Whether the strings of `json`, but those under the top-level keys in
/// `skip`, are empty, and whether it holds a denied key.
fn strings(json: &str, skip: &[&str]) -> (bool, bool) {
    let mut buffer = String::new();
    let mut text = Text::new(&mut buffer);
    text.walk(json, skip).unwrap();
    let denied = text.denied;
    (buffer.is_empty(), denied)
}

fn no_text(value: Option<&Value>) -> bool {
    value.is_none_or(|value| strings(&value.to_string(), &[]).0)
}

/// Whether a content block yields no doc: its type yields none, or its
/// text is empty and it is no `tool_use`.
fn block_passed_over(block: &Value) -> bool {
    match block.get("type").and_then(Value::as_str) {
        Some("image" | "document" | "redacted_thinking") => true,
        Some("tool_use") => false,
        Some("text") => no_text(block.get("text")),
        Some("thinking") => no_text(block.get("thinking")),
        Some("tool_result") => no_text(block.get("content")),
        _ => strings(&block.to_string(), &["type"]).0,
    }
}

/// The rule of docs/spec/index.md that leaves out `line`, judged from its
/// file and its bytes, or `None` when it names none.
fn left_out_by(line: &Line) -> Option<&'static str> {
    if line.file.ends_with(".meta.json") {
        return Some("a subagent's metadata file");
    }
    let record: serde_json::Map<String, Value> = serde_json::from_slice(&line.bytes).ok()?;
    if let Some(message) = record.get("message") {
        let passed_over = match message.get("content") {
            None | Some(Value::Null) => true,
            Some(Value::String(text)) => text.is_empty(),
            Some(Value::Array(blocks)) => blocks.iter().all(block_passed_over),
            Some(_) => false,
        };
        return passed_over.then_some("blocks that yield no doc or have no text");
    }
    match record.get("type").and_then(Value::as_str) {
        Some("ai-title" | "summary" | "attachment") => {
            match strings(std::str::from_utf8(&line.bytes).unwrap(), super::WRAPPER) {
                (_, true) => Some("a whole record with a denied key"),
                (true, false) => Some("a record without text"),
                (false, false) => None,
            }
        }
        Some("system") => no_text(record.get("content")).then_some("a part without text"),
        _ => Some("a metadata record"),
    }
}

#[test]
fn folding_the_sample_gives_its_docs_txt() {
    SAMPLE.check_docs_txt();
}

#[test]
fn every_line_of_the_sample_yields_a_doc_or_is_left_out_by_a_rule() {
    let folded = SAMPLE.fold();
    let unexplained: Vec<String> = folded
        .lines
        .iter()
        .filter(|line| !line.yielded && left_out_by(line).is_none())
        .map(|line| format!("{}:{}", line.file, line.number))
        .collect();
    assert!(
        unexplained.is_empty(),
        "lines without a doc that no rule leaves out:\n{}",
        unexplained.join("\n")
    );
}
