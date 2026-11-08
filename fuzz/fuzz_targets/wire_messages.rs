#![no_main]

use libfuzzer_sys::fuzz_target;
use prost::Message;
use taipe_proto::ingest::v1::{IngestClientMessage, IngestServerMessage};
use taipe_proto::query::v1::{QueryClientMessage, QueryServerMessage};
use taipe_wire::message::{MessageReader, write_message};

fuzz_target!(|data: &[u8]| {
    let Some((&control, stream)) = data.split_first() else {
        return;
    };
    let piece = usize::from(control >> 2) + 1;
    match control & 3 {
        0 => read::<IngestClientMessage>(stream, piece),
        1 => read::<IngestServerMessage>(stream, piece),
        2 => read::<QueryClientMessage>(stream, piece),
        _ => read::<QueryServerMessage>(stream, piece),
    }
});

fn read<M: Message + Default + PartialEq>(stream: &[u8], piece: usize) {
    let mut reader = MessageReader::new();
    for chunk in stream.chunks(piece) {
        reader.push(chunk);
        loop {
            match reader.next_message::<M>() {
                Ok(Some(message)) => round_trip(&message),
                Ok(None) => break,
                Err(_) => return,
            }
        }
    }
    let _ = reader.end();
}

fn round_trip<M: Message + Default + PartialEq>(message: &M) {
    let mut out = Vec::new();
    write_message(&mut out, message).expect("a message read fits when written again");
    let mut reader = MessageReader::new();
    reader.push(&out);
    let again = reader
        .next_message::<M>()
        .expect("decodes")
        .expect("is whole");
    assert!(again == *message);
    reader.end().expect("nothing follows");
}
