#![no_main]

use libfuzzer_sys::fuzz_target;
use taipe_web::{CloseReason, Mux, MuxConfig, MuxEnd, MuxEvent};

const INCARNATION: [u8; 32] = [0x42; 32];

fn valid_hello() -> Vec<u8> {
    let mut out = Vec::with_capacity(Mux::HELLO_FRAME_LEN);
    out.extend_from_slice(&(Mux::HELLO_PAYLOAD_LEN as u32).to_le_bytes());
    out.extend_from_slice(&INCARNATION);
    out.extend_from_slice(Mux::PROTOCOL);
    out
}

fn check_invariants(mux: &Mux) {
    assert!(mux.pending_accept_len() <= mux.stream_count());
    assert!(mux.stream_count() <= mux.config().max_streams);
    assert!(mux.outbound_len() <= mux.config().max_outbound_bytes);
}

fn setup_mux(end: MuxEnd, config: MuxConfig, pre_open: usize) -> (Mux, Vec<u64>) {
    let mut mux = Mux::new(end, INCARNATION, config).expect("valid mux config");
    let mut opened = Vec::new();
    if end == MuxEnd::Web && pre_open > 0 {
        let mut events = Vec::new();
        mux.push_input(&valid_hello(), &mut events)
            .expect("valid peer hello");
        for _ in 0..pre_open {
            if let Ok(id) = mux.open_stream() {
                opened.push(id);
            }
        }
        let n = mux.outbound_len();
        mux.consume_outbound(n);
    }
    (mux, opened)
}

fuzz_target!(|data: &[u8]| {
    let [piece, flags, rest @ ..] = data else {
        return;
    };
    let step = usize::from(*piece) + 1;
    let end = if flags & 1 == 0 {
        MuxEnd::QueryFront
    } else {
        MuxEnd::Web
    };
    let config = MuxConfig::for_max_streams(8).expect("valid config");
    let pre_open = if end == MuxEnd::Web {
        usize::from((flags >> 2) & 3)
    } else {
        0
    };

    let mut stream = Vec::new();
    if flags & 2 != 0 && pre_open == 0 {
        stream.extend_from_slice(&valid_hello());
    }
    stream.extend_from_slice(rest);

    let (mut whole, _) = setup_mux(end, config, pre_open);
    let mut whole_events = Vec::new();
    let whole_res = whole.push_input(&stream, &mut whole_events);
    check_invariants(&whole);

    let (mut chunked, opened) = setup_mux(end, config, pre_open);
    let mut chunk_events = Vec::new();
    let mut chunk_res = Ok(());
    for chunk in stream.chunks(step) {
        chunk_res = chunked.push_input(chunk, &mut chunk_events);
        check_invariants(&chunked);
        if chunk_res.is_err() {
            break;
        }
    }

    assert_eq!(
        chunk_res.is_err(),
        whole_res.is_err(),
        "mux failure must not depend on read boundaries"
    );
    assert_eq!(chunked.is_failed(), whole.is_failed());
    assert_eq!(chunked.is_greeted(), whole.is_greeted());
    assert_eq!(chunked.stream_count(), whole.stream_count());
    assert_eq!(chunked.pending_accept_len(), whole.pending_accept_len());
    if chunk_res.is_ok() {
        assert_eq!(chunk_events, whole_events);
    }

    if !chunked.is_failed() && chunked.is_greeted() {
        let mut active = opened;
        while let Some(id) = chunked.accept_stream() {
            active.push(id);
            check_invariants(&chunked);
        }
        let mut scratch = [0u8; 256];
        for &id in &active {
            let _ = chunked.read_recv(id, &mut scratch);
            if chunked.can_send_data() && !rest.is_empty() {
                let _ = chunked.send_data(id, &rest[..rest.len().min(64)]);
            }
            if flags & 16 != 0 {
                let reason = if flags & 32 == 0 {
                    CloseReason::Eof
                } else {
                    CloseReason::Reset
                };
                let _ = chunked.close_stream(id, reason);
            }
            let avail = chunked.outbound_slice().len();
            if avail > 0 {
                chunked.consume_outbound(avail.min(step));
            }
            check_invariants(&chunked);
        }
        let _ = chunked.finish_input();
        check_invariants(&chunked);
    }
});
