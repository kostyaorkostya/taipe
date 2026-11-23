#![no_main]

use libfuzzer_sys::fuzz_target;
use taipe_wire::backup::{BackupServer, Failure};

// Pushes the input, split at a point it chooses, and answers each request
// as it comes, so that the server reads every store's records and every
// request after them.
fuzz_target!(|data: &[u8]| {
    let Some((&split, data)) = data.split_first() else {
        return;
    };
    let (first, second) = data.split_at(usize::from(split).min(data.len()));
    let mut server = BackupServer::new(64 << 10);
    let mut out = Vec::new();
    for piece in [first, second] {
        server.push(piece);
        loop {
            match server.next_request() {
                Ok(Some((_, _, reply))) => {
                    while let Ok(Some(_)) = server.next_record() {}
                    server.answer(reply, Err(Failure::Unavailable));
                }
                Ok(None) => match server.next_record() {
                    Ok(Some(_)) => {}
                    _ => break,
                },
                Err(_) => break,
            }
        }
        server.drain_output(&mut out);
    }
    let _ = server.eof();
});
