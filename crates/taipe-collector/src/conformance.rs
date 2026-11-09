//! What every [`Upload`] does, as a suite each implementation runs: the
//! in-memory one in this crate's tests, the server's against a running
//! server. Each check uses streams of its own.

use std::path::{Path, PathBuf};

use bytes::Bytes;
use taipe_core::log::{Append, Appended, Harness, Head, Line};

use crate::{Answer, Ticket, Upload};

/// Runs every check against `upload`.
///
/// # Panics
///
/// Panics where `upload` does not do as an [`Upload`] must.
pub async fn run(upload: &mut dyn Upload) {
    a_new_stream_has_no_head(upload).await;
    an_append_at_the_head_commits(upload).await;
    an_append_sent_again_is_a_duplicate(upload).await;
    an_append_off_the_head_conflicts(upload).await;
    answers_come_in_the_order_of_their_requests(upload).await;
    finishing_carries_out_what_was_sent_and_takes_no_more(upload).await;
}

fn stream(check: &str) -> PathBuf {
    Path::new("conformance").join(check)
}

fn append(head: Head, text: &'static str) -> Append {
    Append::continuing(
        head,
        Harness::from("claude-code"),
        vec![Line::Whole(Bytes::from_static(text.as_bytes()))],
    )
}

/// Returns the answer to `ticket`, the oldest request in flight.
async fn answer(upload: &mut dyn Upload, ticket: Ticket) -> Answer {
    let (answered, answer) = upload.answer().await.expect("an answer");
    assert_eq!(answered, ticket, "answers come in order");
    answer
}

async fn committed(upload: &mut dyn Upload, stream: &Path, append: &Append) -> Head {
    let ticket = upload.append(stream, append).unwrap();
    match answer(upload, ticket).await {
        Answer::Appended(Appended::Committed(head)) => head,
        other => panic!("not committed: {other:?}"),
    }
}

async fn a_new_stream_has_no_head(upload: &mut dyn Upload) {
    let ticket = upload.head(&stream("new")).unwrap();
    assert_eq!(answer(upload, ticket).await, Answer::Head(None));
}

async fn an_append_at_the_head_commits(upload: &mut dyn Upload) {
    let stream = stream("commit");
    let first = append(Head::empty(0), "a\n");
    let head = committed(upload, &stream, &first).await;
    assert_eq!((head.generation, head.end, head.seq), (0, 2, 1));
    assert_eq!(head.chain, first.after);
    let ticket = upload.head(&stream).unwrap();
    assert_eq!(answer(upload, ticket).await, Answer::Head(Some(head)));
}

async fn an_append_sent_again_is_a_duplicate(upload: &mut dyn Upload) {
    let stream = stream("duplicate");
    let first = append(Head::empty(0), "a\n");
    let head = committed(upload, &stream, &first).await;
    let ticket = upload.append(&stream, &first).unwrap();
    assert_eq!(
        answer(upload, ticket).await,
        Answer::Appended(Appended::Duplicate(head))
    );
}

async fn an_append_off_the_head_conflicts(upload: &mut dyn Upload) {
    let stream = stream("conflict");
    let head = committed(upload, &stream, &append(Head::empty(0), "a\n")).await;
    let mut elsewhere = Head::empty(0);
    elsewhere.push(5, taipe_core::log::Digest::of(b"else\n"));
    let ticket = upload.append(&stream, &append(elsewhere, "b\n")).unwrap();
    assert_eq!(
        answer(upload, ticket).await,
        Answer::Appended(Appended::Conflict(head))
    );
}

async fn answers_come_in_the_order_of_their_requests(upload: &mut dyn Upload) {
    let stream = stream("order");
    let first = append(Head::empty(0), "a\n");
    let asked = upload.head(&stream).unwrap();
    let appended = upload.append(&stream, &first).unwrap();
    let again = upload.head(&stream).unwrap();
    assert_eq!(answer(upload, asked).await, Answer::Head(None));
    let Answer::Appended(Appended::Committed(head)) = answer(upload, appended).await else {
        panic!("not committed");
    };
    assert_eq!(answer(upload, again).await, Answer::Head(Some(head)));
}

async fn finishing_carries_out_what_was_sent_and_takes_no_more(upload: &mut dyn Upload) {
    let stream = stream("finish");
    let first = append(Head::empty(0), "a\n");
    upload.append(&stream, &first).unwrap();
    upload.finish().await.expect("a clean end");
    assert!(upload.head(&stream).is_err(), "a request after finishing");
    upload.reconnect().await.expect("reconnected");
    let ticket = upload.head(&stream).unwrap();
    let Answer::Head(Some(head)) = answer(upload, ticket).await else {
        panic!("the append sent before finishing was dropped");
    };
    assert_eq!(head.chain, first.after);
}
