#![no_main]

use libfuzzer_sys::fuzz_target;
use taipe_backup::Reader;

fuzz_target!(|data: &[u8]| {
    let Some((&split, data)) = data.split_first() else {
        return;
    };
    let (first, second) = data.split_at(usize::from(split).min(data.len()));
    for mut reader in [Reader::new(), Reader::salvaging()] {
        for piece in [first, second] {
            reader.push(piece);
            while let Ok(Some(_)) = reader.next_event() {}
        }
        let _ = reader.finish();
    }
});
