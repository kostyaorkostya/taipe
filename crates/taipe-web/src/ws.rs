use thiserror::Error;

/// Configuration for [`WsConn`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WsConfig {
    pub max_frame_len: usize,
    pub max_message_len: usize,
    pub max_outbound_chunk: usize,
}

impl Default for WsConfig {
    fn default() -> Self {
        Self {
            max_frame_len: WsConn::DEFAULT_MAX_FRAME_LEN,
            max_message_len: WsConn::DEFAULT_MAX_MESSAGE_LEN,
            max_outbound_chunk: WsConn::DEFAULT_MAX_OUTBOUND_CHUNK,
        }
    }
}

/// Protocol or limit violation detected while parsing client WebSocket frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum WsError {
    #[error("WebSocket protocol error (1002)")]
    ProtocolError,
    #[error("WebSocket text frames are not supported (1003)")]
    UnsupportedData,
    #[error("WebSocket close reason is not valid UTF-8 (1007)")]
    InvalidClosePayload,
    #[error("WebSocket frame or message exceeds size limit (1009)")]
    MessageTooBig,
}

impl WsError {
    pub const fn close_code(self) -> u16 {
        match self {
            Self::ProtocolError => WsConn::CLOSE_PROTOCOL_ERROR,
            Self::UnsupportedData => WsConn::CLOSE_UNSUPPORTED_DATA,
            Self::InvalidClosePayload => WsConn::CLOSE_INVALID_PAYLOAD,
            Self::MessageTooBig => WsConn::CLOSE_MESSAGE_TOO_BIG,
        }
    }
}

/// Status returned by [`WsConn::push_input`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WsInputEvent {
    Open,
    PeerClosed { code: u16 },
    Error(WsError),
}

/// Next outbound unit ready to write to the WebSocket peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WsTxChunk<'a> {
    /// Control frame or binary frame header owned by [`WsConn`].
    Control(&'a [u8]),
    /// Write up to this many bytes directly from the caller's stream receive
    /// buffer, then pass the byte count written to [`WsConn::advance_tx`].
    Payload(usize),
}

enum RxState {
    Header,
    BinaryPayload {
        remaining: usize,
        mask_key: [u8; 4],
        mask_offset: u8,
    },
    ControlPayload {
        opcode: u8,
        remaining: usize,
        mask_key: [u8; 4],
        mask_offset: u8,
    },
    Closed(WsInputEvent),
}

enum TxFrame {
    Idle,
    Control {
        buf: [u8; 2 + WsConn::MAX_CONTROL_PAYLOAD],
        pos: usize,
        len: usize,
        finishes_tx: bool,
    },
    BinaryHeader {
        buf: [u8; 4],
        pos: usize,
        len: usize,
        payload_remaining: usize,
    },
    BinaryPayload {
        remaining: usize,
    },
    Done,
}

/// Sans-IO RFC 6455 binary-only server WebSocket state machine.
pub struct WsConn {
    max_frame_len: usize,
    max_message_len: usize,
    max_outbound_chunk: usize,
    rx_state: RxState,
    header_buf: [u8; 14],
    header_len: u8,
    ctrl_buf: [u8; Self::MAX_CONTROL_PAYLOAD],
    ctrl_len: u8,
    in_fragmented: bool,
    assembled_msg_len: usize,
    pending_pong: Option<([u8; Self::MAX_CONTROL_PAYLOAD], u8)>,
    abrupt_close: Option<u16>,
    tx_frame: TxFrame,
}

impl Default for WsConn {
    fn default() -> Self {
        Self::new(WsConfig::default())
    }
}

impl WsConn {
    pub const DEFAULT_MAX_FRAME_LEN: usize = 65_536;
    pub const DEFAULT_MAX_MESSAGE_LEN: usize = 65_536;
    pub const DEFAULT_MAX_OUTBOUND_CHUNK: usize = 16_384;
    pub const MAX_CONTROL_PAYLOAD: usize = 125;
    pub const MAX_OUTBOUND_BINARY_FRAME: usize = 65_535;

    pub const CLOSE_NORMAL: u16 = 1000;
    pub const CLOSE_PROTOCOL_ERROR: u16 = 1002;
    pub const CLOSE_UNSUPPORTED_DATA: u16 = 1003;
    pub const CLOSE_INVALID_PAYLOAD: u16 = 1007;
    pub const CLOSE_MESSAGE_TOO_BIG: u16 = 1009;

    pub fn new(config: WsConfig) -> Self {
        Self {
            max_frame_len: config.max_frame_len,
            max_message_len: config.max_message_len,
            max_outbound_chunk: config
                .max_outbound_chunk
                .clamp(1, Self::MAX_OUTBOUND_BINARY_FRAME),
            rx_state: RxState::Header,
            header_buf: [0; 14],
            header_len: 0,
            ctrl_buf: [0; Self::MAX_CONTROL_PAYLOAD],
            ctrl_len: 0,
            in_fragmented: false,
            assembled_msg_len: 0,
            pending_pong: None,
            abrupt_close: None,
            tx_frame: TxFrame::Idle,
        }
    }

    pub fn is_rx_closed(&self) -> bool {
        matches!(self.rx_state, RxState::Closed(_))
    }

    pub fn is_tx_done(&self) -> bool {
        matches!(self.tx_frame, TxFrame::Done)
    }

    /// Queues an abrupt close frame with `code` to be written at the next frame
    /// boundary, if a close has not already been queued or finished.
    pub fn queue_close(&mut self, code: u16) {
        if self.abrupt_close.is_none() && !self.is_tx_done() {
            self.abrupt_close = Some(code);
        }
    }

    /// Parses incoming WebSocket bytes, appending unmasked binary payload bytes
    /// directly to `binary_out`.
    pub fn push_input(&mut self, mut input: &[u8], binary_out: &mut Vec<u8>) -> WsInputEvent {
        loop {
            match self.rx_state {
                RxState::Closed(event) => return event,
                RxState::Header => {
                    if input.is_empty() {
                        return WsInputEvent::Open;
                    }
                    if !self.read_header(&mut input) {
                        if let RxState::Closed(event) = self.rx_state {
                            return event;
                        }
                        return WsInputEvent::Open;
                    }
                }
                RxState::BinaryPayload {
                    mut remaining,
                    mask_key,
                    mut mask_offset,
                } => {
                    if input.is_empty() {
                        return WsInputEvent::Open;
                    }
                    let take = remaining.min(input.len());
                    binary_out.reserve(take);
                    for &byte in &input[..take] {
                        binary_out.push(byte ^ mask_key[usize::from(mask_offset)]);
                        mask_offset = (mask_offset + 1) & 3;
                    }
                    input = &input[take..];
                    remaining -= take;
                    if remaining == 0 {
                        self.rx_state = RxState::Header;
                        self.header_len = 0;
                    } else {
                        self.rx_state = RxState::BinaryPayload {
                            remaining,
                            mask_key,
                            mask_offset,
                        };
                    }
                }
                RxState::ControlPayload {
                    opcode,
                    mut remaining,
                    mask_key,
                    mut mask_offset,
                } => {
                    if input.is_empty() {
                        return WsInputEvent::Open;
                    }
                    let take = remaining.min(input.len());
                    for &byte in &input[..take] {
                        let idx = usize::from(self.ctrl_len);
                        self.ctrl_buf[idx] = byte ^ mask_key[usize::from(mask_offset)];
                        self.ctrl_len += 1;
                        mask_offset = (mask_offset + 1) & 3;
                    }
                    input = &input[take..];
                    remaining -= take;
                    if remaining == 0 {
                        self.finish_control_frame(opcode);
                    } else {
                        self.rx_state = RxState::ControlPayload {
                            opcode,
                            remaining,
                            mask_key,
                            mask_offset,
                        };
                    }
                }
            }
        }
    }

    fn read_header(&mut self, input: &mut &[u8]) -> bool {
        if self.header_len < 2 {
            let need = 2 - usize::from(self.header_len);
            let take = need.min(input.len());
            let start = usize::from(self.header_len);
            self.header_buf[start..start + take].copy_from_slice(&input[..take]);
            self.header_len += u8::try_from(take).expect("<= 2");
            *input = &input[take..];
            if self.header_len < 2 {
                return false;
            }
        }

        let b0 = self.header_buf[0];
        let b1 = self.header_buf[1];
        let fin = (b0 & 0x80) != 0;
        let rsv = b0 & 0x70;
        let opcode = b0 & 0x0f;
        let masked = (b1 & 0x80) != 0;
        let len7 = b1 & 0x7f;

        if rsv != 0 || !masked {
            self.fail(WsError::ProtocolError);
            return false;
        }

        let is_control = opcode >= 0x8;
        if is_control && (!fin || len7 >= 126 || opcode > 0x0a) {
            self.fail(WsError::ProtocolError);
            return false;
        }

        let needed = match len7 {
            0..=125 => 6usize,
            126 => 8usize,
            _ => 14usize,
        };
        let have = usize::from(self.header_len);
        if have < needed {
            let take = (needed - have).min(input.len());
            self.header_buf[have..have + take].copy_from_slice(&input[..take]);
            self.header_len += u8::try_from(take).expect("<= 14");
            *input = &input[take..];
            if usize::from(self.header_len) < needed {
                return false;
            }
        }

        let Ok((payload_len, mask_key)) = self.decode_extended_header(len7) else {
            self.fail(WsError::ProtocolError);
            return false;
        };

        if is_control {
            let len = usize::try_from(payload_len).expect("<= 125");
            self.ctrl_len = 0;
            if len == 0 {
                self.finish_control_frame(opcode);
            } else {
                self.rx_state = RxState::ControlPayload {
                    opcode,
                    remaining: len,
                    mask_key,
                    mask_offset: 0,
                };
            }
            return true;
        }

        self.begin_data_frame(fin, opcode, payload_len, mask_key)
    }

    fn begin_data_frame(
        &mut self,
        fin: bool,
        opcode: u8,
        payload_len: u64,
        mask_key: [u8; 4],
    ) -> bool {
        match opcode {
            0x1 => {
                self.fail(WsError::UnsupportedData);
                return false;
            }
            0x0 if !self.in_fragmented => {
                self.fail(WsError::ProtocolError);
                return false;
            }
            0x2 if self.in_fragmented => {
                self.fail(WsError::ProtocolError);
                return false;
            }
            0x0 | 0x2 => {}
            _ => {
                self.fail(WsError::ProtocolError);
                return false;
            }
        }

        let Ok(len) = usize::try_from(payload_len) else {
            self.fail(WsError::MessageTooBig);
            return false;
        };
        if len > self.max_frame_len {
            self.fail(WsError::MessageTooBig);
            return false;
        }
        let Some(next_assembled) = self.assembled_msg_len.checked_add(len) else {
            self.fail(WsError::MessageTooBig);
            return false;
        };
        if next_assembled > self.max_message_len {
            self.fail(WsError::MessageTooBig);
            return false;
        }

        self.in_fragmented = !fin;
        self.assembled_msg_len = if fin { 0 } else { next_assembled };

        if len == 0 {
            self.header_len = 0;
            self.rx_state = RxState::Header;
        } else {
            self.rx_state = RxState::BinaryPayload {
                remaining: len,
                mask_key,
                mask_offset: 0,
            };
        }
        true
    }

    fn decode_extended_header(&self, len7: u8) -> Result<(u64, [u8; 4]), WsError> {
        match len7 {
            0..=125 => Ok((
                u64::from(len7),
                [
                    self.header_buf[2],
                    self.header_buf[3],
                    self.header_buf[4],
                    self.header_buf[5],
                ],
            )),
            126 => {
                let len16 = u16::from_be_bytes([self.header_buf[2], self.header_buf[3]]);
                if len16 < 126 {
                    return Err(WsError::ProtocolError);
                }
                Ok((
                    u64::from(len16),
                    [
                        self.header_buf[4],
                        self.header_buf[5],
                        self.header_buf[6],
                        self.header_buf[7],
                    ],
                ))
            }
            _ => {
                let len64 = u64::from_be_bytes([
                    self.header_buf[2],
                    self.header_buf[3],
                    self.header_buf[4],
                    self.header_buf[5],
                    self.header_buf[6],
                    self.header_buf[7],
                    self.header_buf[8],
                    self.header_buf[9],
                ]);
                if (len64 >> 63) != 0 || len64 < 65_536 {
                    return Err(WsError::ProtocolError);
                }
                Ok((
                    len64,
                    [
                        self.header_buf[10],
                        self.header_buf[11],
                        self.header_buf[12],
                        self.header_buf[13],
                    ],
                ))
            }
        }
    }

    fn finish_control_frame(&mut self, opcode: u8) {
        self.header_len = 0;
        match opcode {
            0x9 => {
                self.pending_pong = Some((self.ctrl_buf, self.ctrl_len));
                self.rx_state = RxState::Header;
            }
            0xA => {
                self.rx_state = RxState::Header;
            }
            0x8 => {
                let len = usize::from(self.ctrl_len);
                match len {
                    0 => {
                        self.queue_close(Self::CLOSE_NORMAL);
                        self.rx_state = RxState::Closed(WsInputEvent::PeerClosed {
                            code: Self::CLOSE_NORMAL,
                        });
                    }
                    1 => self.fail(WsError::ProtocolError),
                    _ => {
                        let code = u16::from_be_bytes([self.ctrl_buf[0], self.ctrl_buf[1]]);
                        if !Self::is_valid_close_code(code) {
                            self.fail(WsError::ProtocolError);
                        } else if std::str::from_utf8(&self.ctrl_buf[2..len]).is_err() {
                            self.fail(WsError::InvalidClosePayload);
                        } else {
                            self.queue_close(code);
                            self.rx_state = RxState::Closed(WsInputEvent::PeerClosed { code });
                        }
                    }
                }
            }
            _ => self.fail(WsError::ProtocolError),
        }
    }

    fn fail(&mut self, err: WsError) {
        self.queue_close(err.close_code());
        self.rx_state = RxState::Closed(WsInputEvent::Error(err));
    }

    /// Returns the next outbound frame slice or payload budget, enforcing
    /// strict frame-boundary scheduling: abrupt close, then Pong, then binary
    /// stream data, then clean `1000` close once `remote_eof` and `payload_total == 0`.
    pub fn poll_tx(&mut self, payload_total: usize, remote_eof: bool) -> Option<WsTxChunk<'_>> {
        if matches!(self.tx_frame, TxFrame::Idle) {
            if let Some(code) = self.abrupt_close.take() {
                self.load_close_frame(code);
            } else if let Some((pong, len)) = self.pending_pong.take() {
                let mut buf = [0u8; 2 + Self::MAX_CONTROL_PAYLOAD];
                buf[0] = 0x8a;
                buf[1] = len;
                let payload_len = usize::from(len);
                buf[2..2 + payload_len].copy_from_slice(&pong[..payload_len]);
                self.tx_frame = TxFrame::Control {
                    buf,
                    pos: 0,
                    len: 2 + payload_len,
                    finishes_tx: false,
                };
            } else if payload_total > 0 {
                let n = payload_total.min(self.max_outbound_chunk);
                let mut buf = [0u8; 4];
                buf[0] = 0x82;
                let len = match u8::try_from(n) {
                    Ok(n8) if n8 <= 125 => {
                        buf[1] = n8;
                        2
                    }
                    _ => {
                        let n16 = u16::try_from(n).unwrap_or(u16::MAX);
                        buf[1] = 126;
                        buf[2..4].copy_from_slice(&n16.to_be_bytes());
                        4
                    }
                };
                self.tx_frame = TxFrame::BinaryHeader {
                    buf,
                    pos: 0,
                    len,
                    payload_remaining: n,
                };
            } else if remote_eof {
                self.load_close_frame(Self::CLOSE_NORMAL);
            } else {
                return None;
            }
        }

        match &self.tx_frame {
            TxFrame::Control { buf, pos, len, .. } => Some(WsTxChunk::Control(&buf[*pos..*len])),
            TxFrame::BinaryHeader { buf, pos, len, .. } => {
                Some(WsTxChunk::Control(&buf[*pos..*len]))
            }
            TxFrame::BinaryPayload { remaining } => Some(WsTxChunk::Payload(*remaining)),
            TxFrame::Idle | TxFrame::Done => None,
        }
    }

    fn load_close_frame(&mut self, code: u16) {
        let mut buf = [0u8; 2 + Self::MAX_CONTROL_PAYLOAD];
        buf[0] = 0x88;
        buf[1] = 0x02;
        buf[2..4].copy_from_slice(&code.to_be_bytes());
        self.tx_frame = TxFrame::Control {
            buf,
            pos: 0,
            len: 4,
            finishes_tx: true,
        };
    }

    /// Advances the active outbound frame by `n` written bytes (`n == 0` is a no-op).
    ///
    /// # Panics
    ///
    /// Panics if `n` exceeds the currently active chunk from [`Self::poll_tx`].
    pub fn advance_tx(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        match &mut self.tx_frame {
            TxFrame::Control {
                pos,
                len,
                finishes_tx,
                ..
            } => {
                assert!(n <= *len - *pos, "advance_tx({n}) past control frame");
                *pos += n;
                if *pos == *len {
                    self.tx_frame = if *finishes_tx {
                        TxFrame::Done
                    } else {
                        TxFrame::Idle
                    };
                }
            }
            TxFrame::BinaryHeader {
                pos,
                len,
                payload_remaining,
                ..
            } => {
                assert!(n <= *len - *pos, "advance_tx({n}) past binary header");
                *pos += n;
                if *pos == *len {
                    let remaining = *payload_remaining;
                    self.tx_frame = TxFrame::BinaryPayload { remaining };
                }
            }
            TxFrame::BinaryPayload { remaining } => {
                assert!(n <= *remaining, "advance_tx({n}) past binary payload");
                *remaining -= n;
                if *remaining == 0 {
                    self.tx_frame = TxFrame::Idle;
                }
            }
            TxFrame::Idle | TxFrame::Done => {
                panic!("advance_tx({n}) with no active outbound frame");
            }
        }
    }

    const fn is_valid_close_code(code: u16) -> bool {
        matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999)
    }
}

#[cfg(test)]
mod tests {
    use proptest::collection::vec;
    use proptest::prelude::*;

    use super::*;

    fn masked_frame(fin: bool, rsv: u8, opcode: u8, mask: [u8; 4], payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.push((u8::from(fin) << 7) | (rsv << 4) | (opcode & 0x0f));
        if payload.len() <= 125 {
            out.push(0x80 | u8::try_from(payload.len()).unwrap());
        } else if payload.len() <= 65_535 {
            out.push(0x80 | 0x7e);
            out.extend_from_slice(&u16::try_from(payload.len()).unwrap().to_be_bytes());
        } else {
            out.push(0x80 | 0x7f);
            out.extend_from_slice(&u64::try_from(payload.len()).unwrap().to_be_bytes());
        }
        out.extend_from_slice(&mask);
        for (i, &b) in payload.iter().enumerate() {
            out.push(b ^ mask[i & 3]);
        }
        out
    }

    fn drain_tx(ws: &mut WsConn, mut payload: &[u8], remote_eof: bool) -> Vec<u8> {
        let mut wire = Vec::new();
        while let Some(chunk) = ws.poll_tx(payload.len(), remote_eof) {
            match chunk {
                WsTxChunk::Control(bytes) => {
                    wire.extend_from_slice(bytes);
                    let n = bytes.len();
                    ws.advance_tx(n);
                }
                WsTxChunk::Payload(budget) => {
                    let take = budget.min(payload.len());
                    wire.extend_from_slice(&payload[..take]);
                    payload = &payload[take..];
                    ws.advance_tx(take);
                }
            }
        }
        wire
    }

    #[test]
    fn fragmented_binary_with_interleaved_ping_and_pong() {
        let mut ws = WsConn::default();
        let mask = [0x11, 0x22, 0x33, 0x44];
        let mut wire = Vec::new();
        wire.extend(masked_frame(false, 0, 0x2, mask, b"hello "));
        wire.extend(masked_frame(true, 0, 0x9, mask, b"ping1"));
        wire.extend(masked_frame(true, 0, 0xA, mask, b"ignored"));
        wire.extend(masked_frame(false, 0, 0x0, mask, b""));
        wire.extend(masked_frame(true, 0, 0x9, mask, b"ping2"));
        wire.extend(masked_frame(true, 0, 0x0, mask, b"world"));

        let mut binary = Vec::new();
        for byte in &wire {
            assert_eq!(
                ws.push_input(std::slice::from_ref(byte), &mut binary),
                WsInputEvent::Open
            );
        }
        assert_eq!(binary, b"hello world");

        let tx = drain_tx(&mut ws, b"", false);
        assert_eq!(tx, b"\x8a\x05ping2");
        assert!(!ws.is_tx_done());
    }

    #[test]
    fn rejects_unmasked_rsv_non_minimal_and_bad_opcodes_with_1002() {
        let cases: Vec<Vec<u8>> = vec![
            vec![0x82, 0x01, 0xaa],
            masked_frame(true, 1, 0x2, [1, 2, 3, 4], b"a"),
            masked_frame(true, 2, 0x2, [1, 2, 3, 4], b"a"),
            masked_frame(true, 4, 0x2, [1, 2, 3, 4], b"a"),
            vec![0x82, 0x80 | 0x7e, 0x00, 125, 1, 2, 3, 4],
            vec![0x82, 0x80 | 0x7f, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 1, 2, 3, 4],
            vec![0x82, 0x80 | 0x7f, 0x80, 0, 0, 0, 0, 1, 0, 0, 1, 2, 3, 4],
            masked_frame(false, 0, 0x9, [1, 2, 3, 4], b"hi"),
            masked_frame(true, 0, 0x9, [1, 2, 3, 4], &[0u8; 126]),
            masked_frame(true, 0, 0x3, [1, 2, 3, 4], b""),
            masked_frame(true, 0, 0xb, [1, 2, 3, 4], b""),
            masked_frame(true, 0, 0x0, [1, 2, 3, 4], b"orphan"),
        ];

        for frame in cases {
            let mut ws = WsConn::default();
            let mut out = Vec::new();
            assert_eq!(
                ws.push_input(&frame, &mut out),
                WsInputEvent::Error(WsError::ProtocolError),
                "expected 1002 for {frame:?}"
            );
            assert!(ws.is_rx_closed());
            assert_eq!(drain_tx(&mut ws, b"", false), [0x88, 0x02, 0x03, 0xea]);
            assert!(ws.is_tx_done());
        }

        let mut ws = WsConn::default();
        let mut out = Vec::new();
        let mut bad_seq = masked_frame(false, 0, 0x2, [1, 2, 3, 4], b"a");
        bad_seq.extend(masked_frame(true, 0, 0x2, [1, 2, 3, 4], b"b"));
        assert_eq!(
            ws.push_input(&bad_seq, &mut out),
            WsInputEvent::Error(WsError::ProtocolError)
        );
    }

    #[test]
    fn rejects_text_frames_with_1003_and_oversized_frames_with_1009() {
        let mut ws = WsConn::default();
        let mut out = Vec::new();
        let text = masked_frame(true, 0, 0x1, [9, 8, 7, 6], b"hi");
        assert_eq!(
            ws.push_input(&text, &mut out),
            WsInputEvent::Error(WsError::UnsupportedData)
        );
        assert_eq!(drain_tx(&mut ws, b"", false), [0x88, 0x02, 0x03, 0xeb]);

        let mut ws = WsConn::new(WsConfig {
            max_frame_len: 10,
            max_message_len: 15,
            max_outbound_chunk: 16_384,
        });
        let big_frame = masked_frame(true, 0, 0x2, [1, 2, 3, 4], &[0u8; 11]);
        assert_eq!(
            ws.push_input(&big_frame, &mut out),
            WsInputEvent::Error(WsError::MessageTooBig)
        );
        assert_eq!(drain_tx(&mut ws, b"", false), [0x88, 0x02, 0x03, 0xf1]);

        let mut ws = WsConn::new(WsConfig {
            max_frame_len: 10,
            max_message_len: 15,
            max_outbound_chunk: 16_384,
        });
        let mut big_msg = masked_frame(false, 0, 0x2, [1, 2, 3, 4], &[1u8; 10]);
        big_msg.extend(masked_frame(true, 0, 0x0, [1, 2, 3, 4], &[2u8; 6]));
        assert_eq!(
            ws.push_input(&big_msg, &mut out),
            WsInputEvent::Error(WsError::MessageTooBig)
        );
        assert_eq!(drain_tx(&mut ws, b"", false), [0x88, 0x02, 0x03, 0xf1]);
    }

    #[test]
    fn close_frames_validate_status_codes_and_utf8_reasons() {
        let mut ws = WsConn::default();
        let mut out = Vec::new();
        let empty_close = masked_frame(true, 0, 0x8, [1, 2, 3, 4], b"");
        assert_eq!(
            ws.push_input(&empty_close, &mut out),
            WsInputEvent::PeerClosed { code: 1000 }
        );
        assert_eq!(drain_tx(&mut ws, b"", false), [0x88, 0x02, 0x03, 0xe8]);

        let mut ws = WsConn::default();
        let one_byte = masked_frame(true, 0, 0x8, [1, 2, 3, 4], &[0x03]);
        assert_eq!(
            ws.push_input(&one_byte, &mut out),
            WsInputEvent::Error(WsError::ProtocolError)
        );

        for invalid_code in [0u16, 999, 1004, 1005, 1006, 1015, 2999, 5000] {
            let mut ws = WsConn::default();
            let frame = masked_frame(true, 0, 0x8, [1, 2, 3, 4], &invalid_code.to_be_bytes());
            assert_eq!(
                ws.push_input(&frame, &mut out),
                WsInputEvent::Error(WsError::ProtocolError),
                "expected 1002 for close code {invalid_code}"
            );
        }

        let mut ws = WsConn::default();
        let bad_utf8 = masked_frame(true, 0, 0x8, [1, 2, 3, 4], &[0x03, 0xe8, 0xff, 0xfe]);
        assert_eq!(
            ws.push_input(&bad_utf8, &mut out),
            WsInputEvent::Error(WsError::InvalidClosePayload)
        );
        assert_eq!(drain_tx(&mut ws, b"", false), [0x88, 0x02, 0x03, 0xef]);

        let mut ws = WsConn::default();
        let ok_close = masked_frame(true, 0, 0x8, [1, 2, 3, 4], b"\x0b\xb8bye");
        assert_eq!(
            ws.push_input(&ok_close, &mut out),
            WsInputEvent::PeerClosed { code: 3000 }
        );
        assert_eq!(drain_tx(&mut ws, b"", false), [0x88, 0x02, 0x0b, 0xb8]);
    }

    #[test]
    fn outbound_scheduling_preserves_frame_boundaries_and_caps_at_65535() {
        let mut ws = WsConn::new(WsConfig {
            max_outbound_chunk: 70_000,
            ..WsConfig::default()
        });
        let big = vec![0xab; 66_000];
        let mut out = Vec::new();
        let Some(WsTxChunk::Control(hdr)) = ws.poll_tx(big.len(), true) else {
            panic!("expected binary header");
        };
        assert_eq!(hdr, [0x82, 126, 0xff, 0xff]);
        out.extend_from_slice(hdr);
        ws.advance_tx(4);

        ws.push_input(
            &masked_frame(true, 0, 0x9, [1, 2, 3, 4], b"p"),
            &mut Vec::new(),
        );
        assert_eq!(
            ws.poll_tx(big.len(), true),
            Some(WsTxChunk::Payload(65_535))
        );
        out.extend_from_slice(&big[..65_535]);
        ws.advance_tx(65_535);

        let rest = drain_tx(&mut ws, &big[65_535..], true);
        let mut expected_rest = Vec::new();
        expected_rest.extend_from_slice(b"\x8a\x01p");
        expected_rest.extend_from_slice(&[0x82, 126]);
        expected_rest.extend_from_slice(&465u16.to_be_bytes());
        expected_rest.extend_from_slice(&big[65_535..]);
        expected_rest.extend_from_slice(&[0x88, 0x02, 0x03, 0xe8]);
        assert_eq!(rest, expected_rest);
        assert!(ws.is_tx_done());
    }

    #[test]
    fn default_64k_len64_boundary_and_consecutive_message_reset() {
        let mut ws = WsConn::default();
        let exact_64k = vec![0x55; 65_536];
        let frame_64k = masked_frame(true, 0, 0x2, [1, 2, 3, 4], &exact_64k);
        assert_eq!(frame_64k[1], 0x80 | 0x7f);
        let mut out = Vec::new();
        assert_eq!(ws.push_input(&frame_64k, &mut out), WsInputEvent::Open);
        assert_eq!(out.len(), 65_536);
        assert_eq!(&out[..65_536], exact_64k.as_slice());

        let second_64k = masked_frame(true, 0, 0x2, [5, 6, 7, 8], &exact_64k);
        assert_eq!(ws.push_input(&second_64k, &mut out), WsInputEvent::Open);
        assert_eq!(out.len(), 131_072);
        assert_eq!(&out[65_536..], exact_64k.as_slice());

        let mut ws_over = WsConn::default();
        let over_64k = vec![0x66; 65_537];
        let frame_over = masked_frame(true, 0, 0x2, [1, 2, 3, 4], &over_64k);
        assert_eq!(
            ws_over.push_input(&frame_over, &mut Vec::new()),
            WsInputEvent::Error(WsError::MessageTooBig)
        );
        assert_eq!(drain_tx(&mut ws_over, b"", false), [0x88, 0x02, 0x03, 0xf1]);
    }

    #[test]
    fn small_outbound_binary_queue_close_priority_and_one_byte_tx_steps() {
        let mut ws = WsConn::default();
        let small = b"hello";
        let mut wire = Vec::new();
        let mut off = 0;
        while let Some(chunk) = ws.poll_tx(small.len() - off, false) {
            match chunk {
                WsTxChunk::Control(bytes) => {
                    wire.push(bytes[0]);
                    ws.advance_tx(0);
                    ws.advance_tx(1);
                }
                WsTxChunk::Payload(budget) => {
                    assert!(budget >= 1);
                    wire.push(small[off]);
                    off += 1;
                    ws.advance_tx(0);
                    ws.advance_tx(1);
                }
            }
        }
        assert_eq!(wire, b"\x82\x05hello");

        let exact_125 = vec![0x42; 125];
        let mut expected_125 = vec![0x82, 125];
        expected_125.extend_from_slice(&exact_125);
        assert_eq!(drain_tx(&mut ws, &exact_125, false), expected_125);

        let mut ws = WsConn::default();
        ws.push_input(
            &masked_frame(true, 0, 0x9, [1, 2, 3, 4], b"ping"),
            &mut Vec::new(),
        );
        ws.queue_close(WsConn::CLOSE_NORMAL);
        let mut closed_wire = Vec::new();
        while let Some(WsTxChunk::Control(bytes)) = ws.poll_tx(100, false) {
            closed_wire.push(bytes[0]);
            ws.advance_tx(0);
            ws.advance_tx(1);
        }
        assert_eq!(closed_wire, [0x88, 0x02, 0x03, 0xe8]);
        assert!(ws.is_tx_done());
    }

    proptest! {
        #[test]
        fn arbitrary_binary_payload_round_trips_across_random_splits(
            payload in vec(any::<u8>(), 0..4096),
            mask in any::<[u8; 4]>(),
            cuts in vec(any::<prop::sample::Index>(), 0..12),
        ) {
            let wire = masked_frame(true, 0, 0x2, mask, &payload);
            let mut cuts: Vec<usize> = cuts.iter().map(|c| c.index(wire.len() + 1)).collect();
            cuts.push(0);
            cuts.push(wire.len());
            cuts.sort_unstable();

            let mut ws = WsConn::default();
            let mut decoded = Vec::new();
            for pair in cuts.windows(2) {
                let ev = ws.push_input(&wire[pair[0]..pair[1]], &mut decoded);
                prop_assert_eq!(ev, WsInputEvent::Open);
            }
            prop_assert_eq!(decoded, payload);
        }

        #[test]
        fn arbitrary_ws_bytes_never_panic(data in vec(any::<u8>(), 0..256)) {
            let mut ws = WsConn::default();
            let mut out = Vec::new();
            let _ = ws.push_input(&data, &mut out);
            let _ = drain_tx(&mut ws, b"", false);
        }
    }
}
