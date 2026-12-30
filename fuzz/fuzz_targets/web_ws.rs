#![no_main]

use libfuzzer_sys::fuzz_target;
use taipe_web::{WsConfig, WsConn, WsInputEvent, WsTxChunk};

fn drain_tx(conn: &mut WsConn, mut server_payload: &[u8], remote_eof: bool) -> Vec<u8> {
    let mut wire = Vec::new();
    for _ in 0..4096 {
        let Some(chunk) = conn.poll_tx(server_payload.len(), remote_eof) else {
            break;
        };
        match chunk {
            WsTxChunk::Control(bytes) => {
                assert!(!bytes.is_empty());
                wire.extend_from_slice(bytes);
                let len = bytes.len();
                conn.advance_tx(len);
            }
            WsTxChunk::Payload(n) => {
                assert!(n > 0 && n <= server_payload.len());
                wire.extend_from_slice(&server_payload[..n]);
                server_payload = &server_payload[n..];
                conn.advance_tx(n);
            }
        }
    }
    wire
}

fn check_server_frames(mut wire: &[u8], max_outbound_chunk: usize) {
    while !wire.is_empty() {
        assert!(wire.len() >= 2, "truncated server frame header");
        let b0 = wire[0];
        let b1 = wire[1];
        assert_eq!(b0 & 0x80, 0x80, "server frames must set FIN");
        assert_eq!(b0 & 0x70, 0, "server frames must clear RSV");
        assert_eq!(b1 & 0x80, 0, "server frames must be unmasked");
        let opcode = b0 & 0x0f;
        let (len, head) = match b1 & 0x7f {
            126 => {
                assert!(wire.len() >= 4);
                (usize::from(u16::from_be_bytes([wire[2], wire[3]])), 4)
            }
            127 => panic!("server frames never use 64-bit length"),
            n => (usize::from(n), 2),
        };
        assert!(wire.len() >= head + len, "truncated server frame payload");
        match opcode {
            0x2 => assert!(len <= max_outbound_chunk),
            0x8 | 0xA => assert!(len <= WsConn::MAX_CONTROL_PAYLOAD),
            other => panic!("unexpected server opcode {other:#x}"),
        }
        wire = &wire[head + len..];
    }
}

fuzz_target!(|data: &[u8]| {
    let [piece, flags, rest @ ..] = data else {
        return;
    };
    let step = usize::from(*piece) + 1;
    let config = WsConfig {
        max_frame_len: 1024,
        max_message_len: 2048,
        max_outbound_chunk: 128,
    };

    let mut whole_conn = WsConn::new(config);
    let mut whole_out = Vec::new();
    let whole_event = whole_conn.push_input(rest, &mut whole_out);

    let mut chunk_conn = WsConn::new(config);
    let mut chunk_out = Vec::new();
    let mut chunk_event = WsInputEvent::Open;
    for chunk in rest.chunks(step) {
        chunk_event = chunk_conn.push_input(chunk, &mut chunk_out);
        if chunk_conn.is_rx_closed() {
            break;
        }
    }

    assert_eq!(
        chunk_event, whole_event,
        "WebSocket status must not depend on read boundaries"
    );
    assert_eq!(
        chunk_out, whole_out,
        "WebSocket decoded bytes must not depend on read boundaries"
    );
    assert_eq!(
        chunk_conn.is_rx_closed(),
        !matches!(chunk_event, WsInputEvent::Open)
    );

    if flags & 1 != 0 {
        chunk_conn.queue_close(WsConn::CLOSE_NORMAL);
    }
    let payload_len = usize::from(flags >> 2).min(rest.len());
    let remote_eof = flags & 2 != 0;
    let wire = drain_tx(&mut chunk_conn, &rest[..payload_len], remote_eof);
    check_server_frames(&wire, config.max_outbound_chunk);
    if remote_eof || flags & 1 != 0 || chunk_conn.is_rx_closed() {
        assert!(chunk_conn.is_tx_done());
    }
});
