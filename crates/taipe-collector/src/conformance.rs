use bytes::Bytes;
use taipe_core::log::{Append, Appended, Harness, Head, Line};

use crate::{Answer, Upload};

pub async fn run(upload: &mut dyn Upload) {
    a_new_stream_has_no_head(upload).await;
    an_append_at_the_head_commits(upload).await;
    an_append_sent_again_is_a_duplicate(upload).await;
    an_append_off_the_head_conflicts(upload).await;
    answers_come_in_the_order_of_their_requests(upload).await;
    finishing_carries_out_what_was_sent_and_takes_no_more(upload).await;
}

fn stream(check: &str) -> Vec<u8> {
    format!("conformance/{check}").into_bytes()
}

pub(crate) fn append(head: Head, text: &'static str) -> Append {
    Append::continuing(
        head,
        Harness::from("claude-code-cli"),
        vec![Line::Whole(Bytes::from_static(text.as_bytes()))],
    )
}

async fn answer(upload: &mut dyn Upload) -> Answer {
    upload.answer().await.expect("an answer")
}

async fn committed(upload: &mut dyn Upload, stream: &[u8], append: &Append) -> Head {
    upload.append(stream, append).unwrap();
    match answer(upload).await {
        Answer::Appended(Appended::Committed(head)) => head,
        other => panic!("not committed: {other:?}"),
    }
}

async fn a_new_stream_has_no_head(upload: &mut dyn Upload) {
    upload.head(&stream("new")).unwrap();
    assert_eq!(answer(upload).await, Answer::Head(None));
}

async fn an_append_at_the_head_commits(upload: &mut dyn Upload) {
    let stream = stream("commit");
    let first = append(Head::empty(0), "a\n");
    let head = committed(upload, &stream, &first).await;
    assert_eq!((head.generation, head.end, head.seq), (0, 2, 1));
    assert_eq!(head.chain, first.after);
    upload.head(&stream).unwrap();
    assert_eq!(answer(upload).await, Answer::Head(Some(head)));
}

async fn an_append_sent_again_is_a_duplicate(upload: &mut dyn Upload) {
    let stream = stream("duplicate");
    let first = append(Head::empty(0), "a\n");
    let head = committed(upload, &stream, &first).await;
    upload.append(&stream, &first).unwrap();
    assert_eq!(
        answer(upload).await,
        Answer::Appended(Appended::Duplicate(head))
    );
}

async fn an_append_off_the_head_conflicts(upload: &mut dyn Upload) {
    let stream = stream("conflict");
    let head = committed(upload, &stream, &append(Head::empty(0), "a\n")).await;
    let mut elsewhere = Head::empty(0);
    elsewhere.push(5, taipe_core::log::Digest::of(b"else\n"));
    upload.append(&stream, &append(elsewhere, "b\n")).unwrap();
    assert_eq!(
        answer(upload).await,
        Answer::Appended(Appended::Conflict(head))
    );
}

async fn answers_come_in_the_order_of_their_requests(upload: &mut dyn Upload) {
    let stream = stream("order");
    let first = append(Head::empty(0), "a\n");
    upload.head(&stream).unwrap();
    upload.append(&stream, &first).unwrap();
    upload.head(&stream).unwrap();
    assert_eq!(answer(upload).await, Answer::Head(None));
    let Answer::Appended(Appended::Committed(head)) = answer(upload).await else {
        panic!("not committed");
    };
    assert_eq!(answer(upload).await, Answer::Head(Some(head)));
}

async fn finishing_carries_out_what_was_sent_and_takes_no_more(upload: &mut dyn Upload) {
    let stream = stream("finish");
    let first = append(Head::empty(0), "a\n");
    upload.append(&stream, &first).unwrap();
    let start_nonce = upload.start_nonce();
    upload.finish().await.expect("a clean end");
    assert!(upload.head(&stream).is_err(), "a request after finishing");
    upload.reconnect().await.expect("a destination reconnects");
    assert_eq!(
        upload.start_nonce(),
        start_nonce,
        "a destination that did not restart keeps its start nonce"
    );
    upload.head(&stream).unwrap();
    let Answer::Head(Some(head)) = answer(upload).await else {
        panic!("the append sent before finishing was dropped");
    };
    assert_eq!(head.chain, first.after);
}
