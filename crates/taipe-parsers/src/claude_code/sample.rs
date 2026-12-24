#![allow(clippy::unwrap_used)]

use crate::samples::{Line, Sample};
use crate::walk::Text;

const SAMPLE: Sample = Sample {
    dir: "claude-code",
    harness: crate::CLAUDE_CODE,
    note: "../../docs/operations.md",
};

/// The rule of docs/spec/index.md that leaves out `line`, judged from its
/// file and its bytes, or `None` when it names none.
fn left_out_by(line: &Line) -> Option<&'static str> {
    if line.file.ends_with(".meta.json") {
        return Some("a subagent's metadata file");
    }
    let record: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(&line.bytes).ok()?;
    if record.contains_key("message") {
        return None;
    }
    let text = |json: &str, skip: &[&str]| {
        let mut buffer = String::new();
        let mut text = Text::new(&mut buffer);
        text.walk(json, skip).unwrap();
        let denied = text.denied;
        (buffer.is_empty(), denied)
    };
    match record.get("type").and_then(serde_json::Value::as_str) {
        Some("ai-title" | "summary" | "attachment") => {
            match text(std::str::from_utf8(&line.bytes).unwrap(), super::WRAPPER) {
                (_, true) => Some("a whole record with a denied key"),
                (true, false) => Some("a record without text"),
                (false, false) => None,
            }
        }
        Some("system") => match record.get("content") {
            None => Some("a part without text"),
            Some(content) => text(&content.to_string(), &[])
                .0
                .then_some("a part without text"),
        },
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
