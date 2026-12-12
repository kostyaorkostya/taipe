#![allow(clippy::unwrap_used, clippy::indexing_slicing, reason = "a test")]

use std::cell::Cell;
use std::io::{self, Write};

use jiff::{SignedDuration, Timestamp};
use serde_json::Value;
use taipe_bench::Generator;

#[test]
fn timestamps_advance_and_sessions_vary_in_length() {
    let mut generator = Generator::new(3);
    let mut lengths = Vec::new();
    let mut last = Timestamp::MIN;
    let mut timed = 0;
    for _ in 0..10 {
        let session = generator.session();
        lengths.push(session.lines);
        let mut previous = last + SignedDuration::from_millis(1_100);
        for _ in 0..session.lines {
            let line: Value = serde_json::from_slice(&generator.line(&session)).unwrap();
            if let Some(timestamp) = line["timestamp"].as_str() {
                let timestamp: Timestamp = timestamp.parse().unwrap();
                assert!(timestamp >= previous, "{timestamp} after {last}");
                previous = timestamp + SignedDuration::from_millis(100);
                last = timestamp;
                timed += 1;
            }
        }
    }

    assert!(timed > 100, "{timed}");
    assert!(
        lengths.iter().any(|&length| length != lengths[0]),
        "{lengths:?}"
    );
    assert!(
        lengths
            .iter()
            .all(|&length| (1..=Generator::SESSION_LINES).contains(&(length as u64))),
        "{lengths:?}"
    );
}

/// Takes what the generator writes, and checks that each write is one line.
struct OneLineAtATime<'a> {
    written: &'a Cell<u64>,
}

impl Write for OneLineAtATime<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let (last, before) = buf.split_last().unwrap();
        assert_eq!(*last, b'\n');
        assert!(!before.contains(&b'\n'));
        self.written.set(self.written.get() + buf.len() as u64);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_corpus_is_handed_over_a_line_at_a_time() {
    const BOUND: u64 = 8 << 20;
    let written = &Cell::new(0);
    let sessions = &Cell::new(0);

    Generator::new(5)
        .write(BOUND, move |_| {
            sessions.set(sessions.get() + 1);
            Ok(OneLineAtATime { written })
        })
        .unwrap();

    assert!(written.get() >= BOUND, "{}", written.get());
    assert!(sessions.get() > 1, "{}", sessions.get());
}
