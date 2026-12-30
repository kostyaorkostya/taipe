use std::collections::{BTreeSet, HashMap, VecDeque};

use thiserror::Error;

/// Which end of the starter-created `web-bridge` socketpair a [`Mux`] drives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MuxEnd {
    Web,
    QueryFront,
}

/// Wire close reason carried in a `Close` mux frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum CloseReason {
    Eof = 0,
    Reset = 1,
}

impl CloseReason {
    const fn from_u32(raw: u32) -> Option<Self> {
        match raw {
            0 => Some(Self::Eof),
            1 => Some(Self::Reset),
            _ => None,
        }
    }
}

/// Configuration validation failure for [`MuxConfig`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum MuxConfigError {
    #[error("mux max_streams must be at least 1")]
    ZeroMaxStreams,
    #[error("mux max_data_chunk must be between 1 and u32::MAX")]
    InvalidDataChunk,
    #[error("mux initial_window must be at least 1")]
    ZeroInitialWindow,
    #[error("mux window_update_threshold must be between 1 and initial_window")]
    InvalidWindowThreshold,
    #[error("mux outbound_high_water must be at least one channel hello frame")]
    HighWaterTooSmall,
    #[error("mux outbound headroom calculation overflowed")]
    OutboundCeilingOverflow,
    #[error("mux max_outbound_bytes is below outbound_high_water plus required control headroom")]
    OutboundCeilingTooSmall,
}

/// Finite bounds for a [`Mux`] channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MuxConfig {
    pub max_streams: usize,
    pub max_data_chunk: usize,
    pub initial_window: u32,
    pub window_update_threshold: u32,
    pub outbound_high_water: usize,
    pub max_outbound_bytes: usize,
}

impl Default for MuxConfig {
    fn default() -> Self {
        Self::for_max_streams(Mux::DEFAULT_MAX_STREAMS).expect("default mux config is valid")
    }
}

impl MuxConfig {
    /// Builds a valid config for `max_streams`, scaling `max_outbound_bytes`
    /// above `DEFAULT_MIN_MAX_OUTBOUND_BYTES` whenever control-frame headroom
    /// requires more room.
    pub fn for_max_streams(max_streams: usize) -> Result<Self, MuxConfigError> {
        let mut config = Self {
            max_streams,
            max_data_chunk: Mux::DEFAULT_MAX_DATA_CHUNK,
            initial_window: Mux::DEFAULT_INITIAL_WINDOW,
            window_update_threshold: Mux::DEFAULT_WINDOW_UPDATE_THRESHOLD,
            outbound_high_water: Mux::DEFAULT_OUTBOUND_HIGH_WATER,
            max_outbound_bytes: Mux::DEFAULT_MIN_MAX_OUTBOUND_BYTES,
        };
        let required = config.required_max_outbound_bytes()?;
        config.max_outbound_bytes = Mux::DEFAULT_MIN_MAX_OUTBOUND_BYTES.max(required);
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), MuxConfigError> {
        let required = self.required_max_outbound_bytes()?;
        if self.max_outbound_bytes < required {
            return Err(MuxConfigError::OutboundCeilingTooSmall);
        }
        Ok(())
    }

    fn required_max_outbound_bytes(&self) -> Result<usize, MuxConfigError> {
        if self.max_streams == 0 {
            return Err(MuxConfigError::ZeroMaxStreams);
        }
        if self.max_data_chunk == 0 || u32::try_from(self.max_data_chunk).is_err() {
            return Err(MuxConfigError::InvalidDataChunk);
        }
        if self.initial_window == 0 {
            return Err(MuxConfigError::ZeroInitialWindow);
        }
        if self.window_update_threshold == 0 || self.window_update_threshold > self.initial_window {
            return Err(MuxConfigError::InvalidWindowThreshold);
        }
        if self.outbound_high_water < Mux::HELLO_FRAME_LEN {
            return Err(MuxConfigError::HighWaterTooSmall);
        }

        let windows_per_stream =
            usize::try_from(self.initial_window / self.window_update_threshold)
                .map_err(|_| MuxConfigError::OutboundCeilingOverflow)?;
        let control_frames_per_stream = windows_per_stream
            .checked_add(1)
            .ok_or(MuxConfigError::OutboundCeilingOverflow)?;
        let single_frame_overshoot = Mux::HEADER_LEN
            .checked_add(self.max_data_chunk - 1)
            .ok_or(MuxConfigError::OutboundCeilingOverflow)?;
        let control_bytes = self
            .max_streams
            .checked_mul(control_frames_per_stream)
            .and_then(|n| n.checked_mul(Mux::HEADER_LEN))
            .ok_or(MuxConfigError::OutboundCeilingOverflow)?;
        let min_headroom = single_frame_overshoot
            .checked_add(control_bytes)
            .ok_or(MuxConfigError::OutboundCeilingOverflow)?;
        self.outbound_high_water
            .checked_add(min_headroom)
            .ok_or(MuxConfigError::OutboundCeilingOverflow)
    }
}

/// Fatal or caller error reported by [`Mux`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum MuxError {
    #[error("mux channel has already failed")]
    ChannelFailed,
    #[error("mux channel hello has not completed")]
    NotGreeted,
    #[error("operation is not allowed on this end of the mux channel")]
    EndNotAllowed,
    #[error("channel hello length exceeds maximum")]
    HelloTooLarge,
    #[error("channel hello incarnation or protocol mismatch")]
    HelloMismatch,
    #[error("invalid mux frame kind")]
    InvalidKind,
    #[error("invalid mux frame header or argument")]
    InvalidFrame,
    #[error("unexpected Open frame from query-front")]
    UnexpectedOpen,
    #[error("invalid or non-monotonic mux stream id")]
    InvalidStreamId,
    #[error("mux stream limit exceeded")]
    TooManyStreams,
    #[error("mux frame references an unknown stream")]
    UnknownStream,
    #[error("mux frame received or sent after Close")]
    FrameAfterClose,
    #[error("mux stream id space exhausted")]
    StreamIdsExhausted,
    #[error("mux Data frame exceeded stream receive window")]
    WindowExceeded,
    #[error("mux Window frame overflowed stream send window")]
    WindowOverflow,
    #[error("invalid mux Window credit")]
    InvalidWindow,
    #[error("mux channel ended mid-frame")]
    Truncated,
    #[error("mux outbound buffer exceeded hard ceiling")]
    OutboundOverflow,
}

/// Event emitted while decoding peer bytes in [`Mux::push_input`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MuxEvent {
    Greeted,
    StreamOpened(u64),
    StreamData(u64),
    StreamWindow(u64),
    StreamEof(u64),
    StreamReset(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HelloState {
    ReadingPeer,
    Greeted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StreamPhase {
    Open,
    RemoteEof,
    LocalClosed,
}

struct StreamState {
    phase: StreamPhase,
    accepted: bool,
    send_credit: u32,
    recv_allowed: u32,
    recv_buf: VecDeque<u8>,
    uncredited_consumed: u32,
}

impl StreamState {
    fn new(initial_window: u32, accepted: bool) -> Self {
        Self {
            phase: StreamPhase::Open,
            accepted,
            send_credit: initial_window,
            recv_allowed: initial_window,
            recv_buf: VecDeque::new(),
            uncredited_consumed: 0,
        }
    }
}

/// Sans-IO `web-bridge` stream multiplexer shared by `web` and `query-front`.
pub struct Mux {
    end: MuxEnd,
    incarnation_id: [u8; 32],
    config: MuxConfig,
    hello_state: HelloState,
    failed: bool,
    next_stream_id: Option<u64>,
    highest_opened_id: u64,
    streams: HashMap<u64, StreamState>,
    pending_accept: BTreeSet<u64>,
    inbound: Vec<u8>,
    outbound: VecDeque<u8>,
}

impl Mux {
    pub const PROTOCOL: &[u8] = b"web-bridge";
    pub const HELLO_PAYLOAD_LEN: usize = 32 + Self::PROTOCOL.len();
    pub const HELLO_FRAME_LEN: usize = 4 + Self::HELLO_PAYLOAD_LEN;
    pub const MAX_HELLO_LEN: usize = 256;
    pub const HEADER_LEN: usize = 13;

    pub const DEFAULT_MAX_STREAMS: usize = 64;
    pub const DEFAULT_MAX_DATA_CHUNK: usize = 16_384;
    pub const DEFAULT_INITIAL_WINDOW: u32 = 65_536;
    pub const DEFAULT_WINDOW_UPDATE_THRESHOLD: u32 = 32_768;
    pub const DEFAULT_OUTBOUND_HIGH_WATER: usize = 262_144;
    pub const DEFAULT_MIN_MAX_OUTBOUND_BYTES: usize = 524_288;

    const HELLO_PAYLOAD_LEN_LE: [u8; 4] = 42u32.to_le_bytes();
    const KIND_OPEN: u8 = 1;
    const KIND_DATA: u8 = 2;
    const KIND_WINDOW: u8 = 3;
    const KIND_CLOSE: u8 = 4;

    /// Creates a new mux state machine and enqueues its 46-byte channel hello
    /// immediately into the outbound buffer.
    pub fn new(
        end: MuxEnd,
        incarnation_id: [u8; 32],
        config: MuxConfig,
    ) -> Result<Self, MuxConfigError> {
        const { assert!(Self::HELLO_PAYLOAD_LEN == 42) };
        config.validate()?;
        let mut outbound = VecDeque::with_capacity(Self::HELLO_FRAME_LEN);
        outbound.extend(Self::HELLO_PAYLOAD_LEN_LE);
        outbound.extend(incarnation_id);
        outbound.extend(Self::PROTOCOL);
        Ok(Self {
            end,
            incarnation_id,
            config,
            hello_state: HelloState::ReadingPeer,
            failed: false,
            next_stream_id: Some(1),
            highest_opened_id: 0,
            streams: HashMap::new(),
            pending_accept: BTreeSet::new(),
            inbound: Vec::new(),
            outbound,
        })
    }

    pub const fn end(&self) -> MuxEnd {
        self.end
    }

    pub const fn config(&self) -> &MuxConfig {
        &self.config
    }

    pub fn is_greeted(&self) -> bool {
        self.hello_state == HelloState::Greeted
    }

    pub const fn is_failed(&self) -> bool {
        self.failed
    }

    pub const fn is_stream_id_exhausted(&self) -> bool {
        self.next_stream_id.is_none()
    }

    pub fn stream_count(&self) -> usize {
        self.streams.len()
    }

    pub fn pending_accept_len(&self) -> usize {
        self.pending_accept.len()
    }

    pub fn outbound_len(&self) -> usize {
        self.outbound.len()
    }

    pub fn outbound_slice(&self) -> &[u8] {
        self.outbound.as_slices().0
    }

    /// Removes `n` bytes already written to the mux socketpair.
    ///
    /// # Panics
    ///
    /// Panics if `n` exceeds [`Self::outbound_len`].
    pub fn consume_outbound(&mut self, n: usize) {
        assert!(n <= self.outbound.len(), "consume_outbound({n}) past end");
        self.outbound.drain(..n);
    }

    pub fn can_send_data(&self) -> bool {
        !self.failed && self.is_greeted() && self.outbound.len() < self.config.outbound_high_water
    }

    pub fn can_open_stream(&self) -> bool {
        self.end == MuxEnd::Web
            && self.can_send_data()
            && self.streams.len() < self.config.max_streams
            && self.next_stream_id.is_some()
    }

    pub fn stream_send_credit(&self, stream_id: u64) -> u32 {
        self.streams
            .get(&stream_id)
            .filter(|s| s.phase != StreamPhase::LocalClosed)
            .map_or(0, |s| s.send_credit)
    }

    pub fn stream_is_remote_eof(&self, stream_id: u64) -> bool {
        self.streams
            .get(&stream_id)
            .is_some_and(|s| s.phase == StreamPhase::RemoteEof)
    }

    pub fn recv_len(&self, stream_id: u64) -> usize {
        self.streams.get(&stream_id).map_or(0, |s| s.recv_buf.len())
    }

    pub fn peek_recv(&self, stream_id: u64) -> &[u8] {
        self.streams
            .get(&stream_id)
            .map_or(&[], |s| s.recv_buf.as_slices().0)
    }

    /// Opens a new logical stream on the `Web` endpoint and enqueues `Open`.
    pub fn open_stream(&mut self) -> Result<u64, MuxError> {
        if self.failed {
            return Err(MuxError::ChannelFailed);
        }
        if !self.is_greeted() {
            return Err(MuxError::NotGreeted);
        }
        if self.end != MuxEnd::Web {
            return Err(MuxError::EndNotAllowed);
        }
        if self.streams.len() >= self.config.max_streams {
            return Err(MuxError::TooManyStreams);
        }
        let Some(id) = self.next_stream_id else {
            self.failed = true;
            return Err(MuxError::StreamIdsExhausted);
        };
        if let Err(err) = self.enqueue_header(Self::KIND_OPEN, id, 0) {
            self.failed = true;
            return Err(err);
        }
        self.next_stream_id = id.checked_add(1);
        self.streams
            .insert(id, StreamState::new(self.config.initial_window, true));
        self.debug_assert_invariants();
        Ok(id)
    }

    /// Pops the oldest unaccepted stream on the `QueryFront` endpoint in FIFO order.
    pub fn accept_stream(&mut self) -> Option<u64> {
        if self.failed || self.end != MuxEnd::QueryFront {
            return None;
        }
        let id = self.pending_accept.pop_first()?;
        if let Some(stream) = self.streams.get_mut(&id) {
            stream.accepted = true;
        }
        self.debug_assert_invariants();
        Some(id)
    }

    /// Enqueues one `Data` frame for `stream_id`, returning how many bytes of
    /// `payload` were taken (`0` when `payload` is empty, outbound is at high
    /// water, or the stream has zero send credit).
    pub fn send_data(&mut self, stream_id: u64, payload: &[u8]) -> Result<usize, MuxError> {
        if self.failed {
            return Err(MuxError::ChannelFailed);
        }
        if !self.is_greeted() {
            return Err(MuxError::NotGreeted);
        }
        let Some(stream) = self.streams.get(&stream_id) else {
            return Err(MuxError::UnknownStream);
        };
        if stream.phase == StreamPhase::LocalClosed {
            return Err(MuxError::FrameAfterClose);
        }
        if payload.is_empty() || !self.can_send_data() || stream.send_credit == 0 {
            return Ok(0);
        }

        let credit = usize::try_from(stream.send_credit).unwrap_or(usize::MAX);
        let n = payload.len().min(self.config.max_data_chunk).min(credit);
        let frame_len = Self::HEADER_LEN + n;
        if self.outbound.len().saturating_add(frame_len) > self.config.max_outbound_bytes {
            self.failed = true;
            return Err(MuxError::OutboundOverflow);
        }

        let Ok(n_u32) = u32::try_from(n) else {
            return Err(MuxError::InvalidFrame);
        };
        if let Some(stream) = self.streams.get_mut(&stream_id) {
            stream.send_credit -= n_u32;
        }
        self.push_header_unchecked(Self::KIND_DATA, stream_id, n_u32);
        self.outbound.extend(&payload[..n]);
        self.debug_assert_invariants();
        Ok(n)
    }

    /// Copies up to `dst.len()` received bytes from `stream_id` into `dst` and
    /// replenishes the stream's flow-control window when the threshold is reached.
    pub fn read_recv(&mut self, stream_id: u64, dst: &mut [u8]) -> Result<usize, MuxError> {
        if self.failed {
            return Err(MuxError::ChannelFailed);
        }
        if dst.is_empty() {
            return Ok(0);
        }
        let Some(stream) = self.streams.get(&stream_id) else {
            return Err(MuxError::UnknownStream);
        };
        let total = stream.recv_buf.len().min(dst.len());
        if total == 0 {
            return Ok(0);
        }
        let (front, back) = stream.recv_buf.as_slices();
        let first = front.len().min(total);
        dst[..first].copy_from_slice(&front[..first]);
        if first < total {
            let second = total - first;
            dst[first..total].copy_from_slice(&back[..second]);
        }
        self.consume_recv(stream_id, total)?;
        Ok(total)
    }

    /// Removes `n` already-consumed bytes from `stream_id`'s receive buffer,
    /// enqueuing a `Window` frame once `window_update_threshold` is reached.
    ///
    /// # Panics
    ///
    /// Panics if `n` exceeds `stream_id`'s buffered receive bytes.
    pub fn consume_recv(&mut self, stream_id: u64, n: usize) -> Result<(), MuxError> {
        if self.failed {
            return Err(MuxError::ChannelFailed);
        }
        if n == 0 {
            return Ok(());
        }
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            return Err(MuxError::UnknownStream);
        };
        assert!(n <= stream.recv_buf.len(), "consume_recv({n}) past end");
        stream.recv_buf.drain(..n);

        let credit_to_send = if stream.phase == StreamPhase::Open {
            let n_u32 = u32::try_from(n).expect("recv_buf <= initial_window <= u32::MAX");
            stream.uncredited_consumed += n_u32;
            if stream.uncredited_consumed >= self.config.window_update_threshold {
                let credit = std::mem::take(&mut stream.uncredited_consumed);
                stream.recv_allowed += credit;
                Some(credit)
            } else {
                None
            }
        } else {
            None
        };

        if let Some(credit) = credit_to_send
            && let Err(err) = self.enqueue_header(Self::KIND_WINDOW, stream_id, credit)
        {
            self.failed = true;
            return Err(err);
        }
        self.debug_assert_invariants();
        Ok(())
    }

    /// Closes `stream_id` locally with `reason`. Idempotent for already-closed
    /// or already-removed streams so no frame is sent after Close.
    pub fn close_stream(&mut self, stream_id: u64, reason: CloseReason) -> Result<(), MuxError> {
        if self.failed {
            return Err(MuxError::ChannelFailed);
        }
        if !self.is_greeted() {
            return Err(MuxError::NotGreeted);
        }
        let Some(phase) = self.streams.get(&stream_id).map(|s| s.phase) else {
            return Ok(());
        };
        match phase {
            StreamPhase::LocalClosed => Ok(()),
            StreamPhase::Open => {
                if let Err(err) = self.enqueue_header(Self::KIND_CLOSE, stream_id, reason as u32) {
                    self.failed = true;
                    return Err(err);
                }
                if let Some(stream) = self.streams.get_mut(&stream_id) {
                    stream.phase = StreamPhase::LocalClosed;
                    stream.recv_buf.clear();
                    stream.recv_buf.shrink_to_fit();
                    if !stream.accepted {
                        self.pending_accept.remove(&stream_id);
                        stream.accepted = true;
                    }
                }
                self.debug_assert_invariants();
                Ok(())
            }
            StreamPhase::RemoteEof => {
                if let Err(err) = self.enqueue_header(Self::KIND_CLOSE, stream_id, reason as u32) {
                    self.failed = true;
                    return Err(err);
                }
                self.pending_accept.remove(&stream_id);
                self.streams.remove(&stream_id);
                self.debug_assert_invariants();
                Ok(())
            }
        }
    }

    /// Feeds bytes read from the mux socketpair, appending decoded events to
    /// `events`. Any protocol error latches [`Self::is_failed`] to `true`.
    pub fn push_input(&mut self, bytes: &[u8], events: &mut Vec<MuxEvent>) -> Result<(), MuxError> {
        if self.failed {
            return Err(MuxError::ChannelFailed);
        }
        if let Err(err) = self.push_input_inner(bytes, events) {
            self.failed = true;
            return Err(err);
        }
        self.debug_assert_invariants();
        Ok(())
    }

    /// Verifies that EOF on the mux socketpair occurred cleanly between frames.
    pub fn finish_input(&mut self) -> Result<(), MuxError> {
        if self.failed {
            return Err(MuxError::ChannelFailed);
        }
        if self.hello_state != HelloState::Greeted || !self.inbound.is_empty() {
            self.failed = true;
            return Err(MuxError::Truncated);
        }
        Ok(())
    }

    fn push_input_inner(
        &mut self,
        mut rest: &[u8],
        events: &mut Vec<MuxEvent>,
    ) -> Result<(), MuxError> {
        if self.hello_state == HelloState::ReadingPeer {
            if !self.read_hello(&mut rest)? {
                return Ok(());
            }
            events.push(MuxEvent::Greeted);
        }

        while !rest.is_empty() || self.inbound.len() >= Self::HEADER_LEN {
            if self.inbound.len() < Self::HEADER_LEN {
                let take = (Self::HEADER_LEN - self.inbound.len()).min(rest.len());
                self.inbound.extend_from_slice(&rest[..take]);
                rest = &rest[take..];
                if self.inbound.len() < Self::HEADER_LEN {
                    break;
                }
            }

            let kind = self.inbound[0];
            let stream_id = u64::from_le_bytes(
                self.inbound[1..9]
                    .try_into()
                    .expect("header has 8 stream_id bytes"),
            );
            let arg = u32::from_le_bytes(
                self.inbound[9..13]
                    .try_into()
                    .expect("header has 4 arg bytes"),
            );

            match kind {
                Self::KIND_OPEN => {
                    self.handle_open(stream_id, arg, events)?;
                    self.inbound.clear();
                }
                Self::KIND_DATA => {
                    if !self.handle_data(stream_id, arg, &mut rest, events)? {
                        break;
                    }
                }
                Self::KIND_WINDOW => {
                    self.handle_window(stream_id, arg, events)?;
                    self.inbound.clear();
                }
                Self::KIND_CLOSE => {
                    self.handle_close(stream_id, arg, events)?;
                    self.inbound.clear();
                }
                _ => return Err(MuxError::InvalidKind),
            }
        }
        Ok(())
    }

    fn read_hello(&mut self, rest: &mut &[u8]) -> Result<bool, MuxError> {
        if self.inbound.len() < 4 {
            let take = (4 - self.inbound.len()).min(rest.len());
            self.inbound.extend_from_slice(&rest[..take]);
            *rest = &rest[take..];
            if self.inbound.len() < 4 {
                return Ok(false);
            }
        }

        let payload_len = usize::try_from(u32::from_le_bytes(
            self.inbound[0..4].try_into().expect("4-byte hello length"),
        ))
        .unwrap_or(usize::MAX);
        if payload_len > Self::MAX_HELLO_LEN {
            return Err(MuxError::HelloTooLarge);
        }

        let frame_len = 4 + payload_len;
        if self.inbound.len() < frame_len {
            let take = (frame_len - self.inbound.len()).min(rest.len());
            self.inbound.extend_from_slice(&rest[..take]);
            *rest = &rest[take..];
            if self.inbound.len() < frame_len {
                return Ok(false);
            }
        }

        let payload = &self.inbound[4..frame_len];
        if payload.len() != Self::HELLO_PAYLOAD_LEN
            || &payload[..32] != self.incarnation_id.as_slice()
            || &payload[32..] != Self::PROTOCOL
        {
            return Err(MuxError::HelloMismatch);
        }

        self.inbound.clear();
        self.hello_state = HelloState::Greeted;
        Ok(true)
    }

    fn handle_open(
        &mut self,
        stream_id: u64,
        arg: u32,
        events: &mut Vec<MuxEvent>,
    ) -> Result<(), MuxError> {
        if self.end != MuxEnd::QueryFront {
            return Err(MuxError::UnexpectedOpen);
        }
        if arg != 0 {
            return Err(MuxError::InvalidFrame);
        }
        if stream_id == 0 || stream_id <= self.highest_opened_id {
            return Err(MuxError::InvalidStreamId);
        }
        if self.streams.len() >= self.config.max_streams {
            return Err(MuxError::TooManyStreams);
        }
        self.highest_opened_id = stream_id;
        self.streams.insert(
            stream_id,
            StreamState::new(self.config.initial_window, false),
        );
        self.pending_accept.insert(stream_id);
        events.push(MuxEvent::StreamOpened(stream_id));
        Ok(())
    }

    fn handle_data(
        &mut self,
        stream_id: u64,
        arg: u32,
        rest: &mut &[u8],
        events: &mut Vec<MuxEvent>,
    ) -> Result<bool, MuxError> {
        let len = usize::try_from(arg).unwrap_or(usize::MAX);
        if arg == 0 || len > self.config.max_data_chunk {
            return Err(MuxError::InvalidFrame);
        }
        let Some(stream) = self.streams.get(&stream_id) else {
            return Err(MuxError::UnknownStream);
        };
        if stream.phase == StreamPhase::RemoteEof {
            return Err(MuxError::FrameAfterClose);
        }
        if arg > stream.recv_allowed {
            return Err(MuxError::WindowExceeded);
        }

        let buffered = self.inbound.len() - Self::HEADER_LEN;
        let need = len - buffered;
        if rest.len() < need {
            self.inbound.extend_from_slice(rest);
            *rest = &[];
            return Ok(false);
        }

        let stream = self.streams.get_mut(&stream_id).expect("checked above");
        stream.recv_allowed -= arg;

        if buffered == 0 {
            let payload = &rest[..len];
            *rest = &rest[len..];
            if stream.phase == StreamPhase::Open {
                stream.recv_buf.extend(payload);
                if stream.accepted {
                    events.push(MuxEvent::StreamData(stream_id));
                }
            }
            self.inbound.clear();
        } else {
            self.inbound.extend_from_slice(&rest[..need]);
            *rest = &rest[need..];
            if stream.phase == StreamPhase::Open {
                stream
                    .recv_buf
                    .extend(&self.inbound[Self::HEADER_LEN..Self::HEADER_LEN + len]);
                if stream.accepted {
                    events.push(MuxEvent::StreamData(stream_id));
                }
            }
            self.inbound.clear();
        }
        Ok(true)
    }

    fn handle_window(
        &mut self,
        stream_id: u64,
        credit: u32,
        events: &mut Vec<MuxEvent>,
    ) -> Result<(), MuxError> {
        if credit == 0 || credit > self.config.initial_window {
            return Err(MuxError::InvalidWindow);
        }
        let Some(stream) = self.streams.get_mut(&stream_id) else {
            return Err(MuxError::UnknownStream);
        };
        if stream.phase == StreamPhase::RemoteEof {
            return Err(MuxError::FrameAfterClose);
        }
        let Some(next) = stream.send_credit.checked_add(credit) else {
            return Err(MuxError::WindowOverflow);
        };
        if next > self.config.initial_window {
            return Err(MuxError::WindowOverflow);
        }
        stream.send_credit = next;
        if stream.phase == StreamPhase::Open && stream.accepted {
            events.push(MuxEvent::StreamWindow(stream_id));
        }
        Ok(())
    }

    fn handle_close(
        &mut self,
        stream_id: u64,
        arg: u32,
        events: &mut Vec<MuxEvent>,
    ) -> Result<(), MuxError> {
        let Some(reason) = CloseReason::from_u32(arg) else {
            return Err(MuxError::InvalidFrame);
        };
        let Some((phase, accepted)) = self.streams.get(&stream_id).map(|s| (s.phase, s.accepted))
        else {
            return Err(MuxError::UnknownStream);
        };
        match phase {
            StreamPhase::RemoteEof => Err(MuxError::FrameAfterClose),
            StreamPhase::LocalClosed => {
                self.streams.remove(&stream_id);
                Ok(())
            }
            StreamPhase::Open => match reason {
                CloseReason::Eof => {
                    if let Some(stream) = self.streams.get_mut(&stream_id) {
                        stream.phase = StreamPhase::RemoteEof;
                    }
                    if accepted {
                        events.push(MuxEvent::StreamEof(stream_id));
                    }
                    Ok(())
                }
                CloseReason::Reset => {
                    self.enqueue_header(Self::KIND_CLOSE, stream_id, CloseReason::Reset as u32)?;
                    if !accepted {
                        self.pending_accept.remove(&stream_id);
                    }
                    self.streams.remove(&stream_id);
                    if accepted {
                        events.push(MuxEvent::StreamReset(stream_id));
                    }
                    Ok(())
                }
            },
        }
    }

    fn enqueue_header(&mut self, kind: u8, stream_id: u64, arg: u32) -> Result<(), MuxError> {
        if self.outbound.len().saturating_add(Self::HEADER_LEN) > self.config.max_outbound_bytes {
            return Err(MuxError::OutboundOverflow);
        }
        self.push_header_unchecked(kind, stream_id, arg);
        Ok(())
    }

    fn push_header_unchecked(&mut self, kind: u8, stream_id: u64, arg: u32) {
        self.outbound.push_back(kind);
        self.outbound.extend(stream_id.to_le_bytes());
        self.outbound.extend(arg.to_le_bytes());
    }

    fn debug_assert_invariants(&self) {
        debug_assert!(self.streams.len() <= self.config.max_streams);
        debug_assert!(self.pending_accept.len() <= self.streams.len());
        debug_assert!(self.outbound.len() <= self.config.max_outbound_bytes);
        let init = usize::try_from(self.config.initial_window).unwrap_or(usize::MAX);
        for (&id, stream) in &self.streams {
            debug_assert_eq!(self.pending_accept.contains(&id), !stream.accepted);
            debug_assert!(stream.send_credit <= self.config.initial_window);
            let recv_sum = usize::try_from(stream.recv_allowed).unwrap_or(usize::MAX)
                + stream.recv_buf.len()
                + usize::try_from(stream.uncredited_consumed).unwrap_or(usize::MAX);
            if stream.phase == StreamPhase::Open {
                debug_assert_eq!(recv_sum, init);
            } else {
                debug_assert!(recv_sum <= init);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::collection::vec;
    use proptest::prelude::*;

    use super::*;

    fn drain_outbound(mux: &mut Mux) -> Vec<u8> {
        let mut out = Vec::new();
        while mux.outbound_len() > 0 {
            let s = mux.outbound_slice();
            out.extend_from_slice(s);
            let n = s.len();
            mux.consume_outbound(n);
        }
        out
    }

    fn make_pair(config: MuxConfig) -> (Mux, Mux) {
        let inc = [0x5a; 32];
        let mut web = Mux::new(MuxEnd::Web, inc, config).unwrap();
        let mut front = Mux::new(MuxEnd::QueryFront, inc, config).unwrap();
        assert!(!web.is_greeted());
        assert!(!front.is_greeted());
        let web_hello = drain_outbound(&mut web);
        let front_hello = drain_outbound(&mut front);
        assert_eq!(web_hello.len(), Mux::HELLO_FRAME_LEN);
        assert_eq!(front_hello.len(), Mux::HELLO_FRAME_LEN);

        let mut web_ev = Vec::new();
        let mut front_ev = Vec::new();
        web.push_input(&front_hello, &mut web_ev).unwrap();
        front.push_input(&web_hello, &mut front_ev).unwrap();
        assert_eq!(web_ev, [MuxEvent::Greeted]);
        assert_eq!(front_ev, [MuxEvent::Greeted]);
        assert!(web.is_greeted());
        assert!(front.is_greeted());
        (web, front)
    }

    fn pump(from: &mut Mux, to: &mut Mux) -> Vec<MuxEvent> {
        let bytes = drain_outbound(from);
        let mut events = Vec::new();
        to.push_input(&bytes, &mut events).unwrap();
        events
    }

    fn raw_frame(kind: u8, stream_id: u64, arg: u32, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(Mux::HEADER_LEN + payload.len());
        out.push(kind);
        out.extend_from_slice(&stream_id.to_le_bytes());
        out.extend_from_slice(&arg.to_le_bytes());
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn config_validation_and_scaled_outbound_headroom() {
        let default_cfg = MuxConfig::default();
        assert_eq!(default_cfg.max_streams, 64);
        assert_eq!(default_cfg.max_outbound_bytes, 524_288);

        let large_cfg = MuxConfig::for_max_streams(10_000).unwrap();
        assert_eq!(large_cfg.max_outbound_bytes, 262_144 + 16_396 + 10_000 * 39);

        assert_eq!(
            MuxConfig::for_max_streams(0),
            Err(MuxConfigError::ZeroMaxStreams)
        );
        let mut bad = default_cfg;
        bad.max_data_chunk = 0;
        assert_eq!(bad.validate(), Err(MuxConfigError::InvalidDataChunk));
        let mut bad = default_cfg;
        bad.initial_window = 0;
        assert_eq!(bad.validate(), Err(MuxConfigError::ZeroInitialWindow));
        let mut bad = default_cfg;
        bad.window_update_threshold = bad.initial_window + 1;
        assert_eq!(bad.validate(), Err(MuxConfigError::InvalidWindowThreshold));
        let mut bad = default_cfg;
        bad.outbound_high_water = Mux::HELLO_FRAME_LEN - 1;
        assert_eq!(bad.validate(), Err(MuxConfigError::HighWaterTooSmall));
        let mut bad = default_cfg;
        bad.max_outbound_bytes = bad.outbound_high_water;
        assert_eq!(bad.validate(), Err(MuxConfigError::OutboundCeilingTooSmall));
    }

    #[test]
    fn channel_hello_rejects_oversized_mismatch_and_parses_trailing_frame() {
        let inc = [0x11; 32];
        let mut front = Mux::new(MuxEnd::QueryFront, inc, MuxConfig::default()).unwrap();
        let _ = drain_outbound(&mut front);

        let mut events = Vec::new();
        assert_eq!(
            front.push_input(&257u32.to_le_bytes(), &mut events),
            Err(MuxError::HelloTooLarge)
        );
        assert!(front.is_failed());
        assert_eq!(
            front.push_input(&[], &mut events),
            Err(MuxError::ChannelFailed)
        );

        let mut front = Mux::new(MuxEnd::QueryFront, inc, MuxConfig::default()).unwrap();
        let _ = drain_outbound(&mut front);
        let mut wrong_proto = Vec::new();
        wrong_proto.extend_from_slice(&39u32.to_le_bytes());
        wrong_proto.extend_from_slice(&inc);
        wrong_proto.extend_from_slice(b"queries");
        assert_eq!(
            front.push_input(&wrong_proto, &mut events),
            Err(MuxError::HelloMismatch)
        );

        let mut front = Mux::new(MuxEnd::QueryFront, inc, MuxConfig::default()).unwrap();
        let _ = drain_outbound(&mut front);
        let mut wrong_inc = Vec::new();
        wrong_inc.extend_from_slice(&42u32.to_le_bytes());
        wrong_inc.extend_from_slice(&[0x22; 32]);
        wrong_inc.extend_from_slice(Mux::PROTOCOL);
        assert_eq!(
            front.push_input(&wrong_inc, &mut events),
            Err(MuxError::HelloMismatch)
        );

        let mut front = Mux::new(MuxEnd::QueryFront, inc, MuxConfig::default()).unwrap();
        let _ = drain_outbound(&mut front);
        let mut combined = Vec::new();
        combined.extend_from_slice(&42u32.to_le_bytes());
        combined.extend_from_slice(&inc);
        combined.extend_from_slice(Mux::PROTOCOL);
        combined.extend_from_slice(&raw_frame(Mux::KIND_OPEN, 1, 0, &[]));
        events.clear();
        front.push_input(&combined, &mut events).unwrap();
        assert_eq!(events, [MuxEvent::Greeted, MuxEvent::StreamOpened(1)]);
        assert_eq!(front.accept_stream(), Some(1));
        front.finish_input().unwrap();
    }

    #[test]
    fn flow_control_prevents_hol_blocking_and_allows_partial_window_progress() {
        let (mut web, mut front) = make_pair(MuxConfig::default());
        let s1 = web.open_stream().unwrap();
        let s2 = web.open_stream().unwrap();
        let _ = pump(&mut web, &mut front);
        assert_eq!(front.accept_stream(), Some(s1));
        assert_eq!(front.accept_stream(), Some(s2));

        let payload = vec![0xaa; 65_536];
        let mut sent = 0;
        while sent < payload.len() {
            let n = web.send_data(s1, &payload[sent..]).unwrap();
            assert!(n > 0);
            sent += n;
        }
        assert_eq!(web.send_data(s1, b"blocked").unwrap(), 0);
        assert_eq!(web.stream_send_credit(s1), 0);

        let s2_bytes = b"sibling stays unblocked";
        assert_eq!(web.send_data(s2, s2_bytes).unwrap(), s2_bytes.len());
        let evs = pump(&mut web, &mut front);
        assert!(evs.contains(&MuxEvent::StreamData(s1)));
        assert!(evs.contains(&MuxEvent::StreamData(s2)));

        let mut got_s2 = [0u8; 64];
        let n = front.read_recv(s2, &mut got_s2).unwrap();
        assert_eq!(&got_s2[..n], s2_bytes);

        let mut drain_s1 = vec![0u8; 32_767];
        assert_eq!(front.read_recv(s1, &mut drain_s1).unwrap(), 32_767);
        assert_eq!(front.outbound_len(), 0);
        let mut one = [0u8; 1];
        assert_eq!(front.read_recv(s1, &mut one).unwrap(), 1);
        assert_eq!(front.outbound_len(), Mux::HEADER_LEN);

        let evs = pump(&mut front, &mut web);
        assert_eq!(evs, [MuxEvent::StreamWindow(s1)]);
        assert_eq!(web.stream_send_credit(s1), 32_768);

        let partial_payload = vec![0xbb; 32_761];
        let mut p_sent = 0;
        while p_sent < partial_payload.len() {
            p_sent += web.send_data(s1, &partial_payload[p_sent..]).unwrap();
        }
        assert_eq!(web.stream_send_credit(s1), 7);
        assert_eq!(web.send_data(s1, &[0xcc; 100]).unwrap(), 7);
    }

    #[test]
    fn attack_a1_open_reset_churn_keeps_pending_accept_bounded() {
        let cfg = MuxConfig::for_max_streams(4).unwrap();
        let (mut web, mut front) = make_pair(cfg);

        for _ in 0..3 {
            let _ = web.open_stream().unwrap();
        }
        let _ = pump(&mut web, &mut front);
        assert_eq!(front.pending_accept_len(), 3);
        assert_eq!(front.stream_count(), 3);

        for i in 4u64..504 {
            let mut batch = raw_frame(Mux::KIND_OPEN, i, 0, &[]);
            batch.extend_from_slice(&raw_frame(
                Mux::KIND_CLOSE,
                i,
                CloseReason::Reset as u32,
                &[],
            ));
            let mut ev = Vec::new();
            front.push_input(&batch, &mut ev).unwrap();
            assert_eq!(ev, [MuxEvent::StreamOpened(i)]);
            assert_eq!(front.pending_accept_len(), 3);
            assert_eq!(front.stream_count(), 3);
            let echo = drain_outbound(&mut front);
            assert_eq!(
                echo,
                raw_frame(Mux::KIND_CLOSE, i, CloseReason::Reset as u32, &[])
            );
        }

        assert_eq!(front.accept_stream(), Some(1));
        assert_eq!(front.accept_stream(), Some(2));
        assert_eq!(front.accept_stream(), Some(3));
        assert_eq!(front.accept_stream(), None);
    }

    #[test]
    fn unaccepted_stream_preserves_data_and_remote_eof_until_accepted() {
        let (mut web, mut front) = make_pair(MuxConfig::default());
        let s = web.open_stream().unwrap();
        assert_eq!(web.send_data(s, b"hello").unwrap(), 5);
        web.close_stream(s, CloseReason::Eof).unwrap();

        let ev = pump(&mut web, &mut front);
        assert_eq!(ev, [MuxEvent::StreamOpened(s)]);
        assert_eq!(front.pending_accept_len(), 1);
        assert_eq!(front.stream_count(), 1);

        assert_eq!(front.accept_stream(), Some(s));
        assert_eq!(front.pending_accept_len(), 0);
        assert!(front.stream_is_remote_eof(s));
        let mut buf = [0u8; 16];
        let n = front.read_recv(s, &mut buf).unwrap();
        assert_eq!(&buf[..n], b"hello");

        assert_eq!(front.send_data(s, b"reply").unwrap(), 5);
        front.close_stream(s, CloseReason::Eof).unwrap();
        assert_eq!(front.stream_count(), 0);

        let ev = pump(&mut front, &mut web);
        assert_eq!(ev, []);
        assert_eq!(web.stream_count(), 0);
    }

    #[test]
    fn simultaneous_close_discards_late_frames_and_holds_slot_until_two_way_close() {
        let cfg = MuxConfig::for_max_streams(1).unwrap();
        let (mut web, mut front) = make_pair(cfg);
        let s = web.open_stream().unwrap();
        let _ = pump(&mut web, &mut front);
        assert_eq!(front.accept_stream(), Some(s));

        assert_eq!(front.send_data(s, b"in-flight").unwrap(), 9);
        front.close_stream(s, CloseReason::Eof).unwrap();

        web.close_stream(s, CloseReason::Reset).unwrap();
        assert_eq!(web.stream_count(), 1);
        assert!(!web.can_open_stream());

        let ev = pump(&mut front, &mut web);
        assert_eq!(ev, []);
        assert_eq!(web.stream_count(), 0);
        assert!(web.can_open_stream());
        let web_close = drain_outbound(&mut web);
        assert_eq!(
            web_close,
            raw_frame(Mux::KIND_CLOSE, s, CloseReason::Reset as u32, &[])
        );

        let mut f_ev = Vec::new();
        front.push_input(&web_close, &mut f_ev).unwrap();
        assert_eq!(f_ev, []);
        assert_eq!(front.stream_count(), 0);
        assert_eq!(front.outbound_len(), 0);
    }

    #[test]
    fn rejects_invalid_headers_close_is_final_and_window_violations() {
        let cfg = MuxConfig::for_max_streams(2).unwrap();

        for (end, frame, expected) in [
            (
                MuxEnd::Web,
                raw_frame(Mux::KIND_OPEN, 1, 0, &[]),
                MuxError::UnexpectedOpen,
            ),
            (
                MuxEnd::QueryFront,
                raw_frame(Mux::KIND_OPEN, 1, 1, &[]),
                MuxError::InvalidFrame,
            ),
            (
                MuxEnd::QueryFront,
                raw_frame(Mux::KIND_OPEN, 0, 0, &[]),
                MuxError::InvalidStreamId,
            ),
            (
                MuxEnd::QueryFront,
                raw_frame(Mux::KIND_DATA, 1, 0, &[]),
                MuxError::InvalidFrame,
            ),
            (
                MuxEnd::QueryFront,
                raw_frame(Mux::KIND_DATA, 1, 16_385, &[]),
                MuxError::InvalidFrame,
            ),
            (
                MuxEnd::QueryFront,
                raw_frame(Mux::KIND_WINDOW, 1, 0, &[]),
                MuxError::InvalidWindow,
            ),
            (
                MuxEnd::QueryFront,
                raw_frame(Mux::KIND_WINDOW, 1, 65_537, &[]),
                MuxError::InvalidWindow,
            ),
            (
                MuxEnd::QueryFront,
                raw_frame(Mux::KIND_CLOSE, 1, 2, &[]),
                MuxError::InvalidFrame,
            ),
            (
                MuxEnd::QueryFront,
                raw_frame(99, 1, 0, &[]),
                MuxError::InvalidKind,
            ),
            (
                MuxEnd::QueryFront,
                raw_frame(Mux::KIND_DATA, 42, 1, b"x"),
                MuxError::UnknownStream,
            ),
        ] {
            let (mut web, mut front) = make_pair(cfg);
            let target = match end {
                MuxEnd::Web => &mut web,
                MuxEnd::QueryFront => &mut front,
            };
            let mut ev = Vec::new();
            assert_eq!(target.push_input(&frame, &mut ev), Err(expected));
            assert!(target.is_failed());
        }

        let (mut web, mut front) = make_pair(cfg);
        let s = web.open_stream().unwrap();
        let _ = pump(&mut web, &mut front);
        assert_eq!(front.accept_stream(), Some(s));

        let mut ev = Vec::new();
        assert_eq!(
            front.push_input(&raw_frame(Mux::KIND_OPEN, s, 0, &[]), &mut ev),
            Err(MuxError::InvalidStreamId)
        );

        let (mut web, mut front) = make_pair(cfg);
        let _ = web.open_stream().unwrap();
        let _ = web.open_stream().unwrap();
        let _ = pump(&mut web, &mut front);
        assert_eq!(
            front.push_input(&raw_frame(Mux::KIND_OPEN, 3, 0, &[]), &mut ev),
            Err(MuxError::TooManyStreams)
        );
    }

    #[test]
    fn rejects_window_violations_close_is_final_and_truncation() {
        let cfg = MuxConfig::for_max_streams(2).unwrap();
        let mut ev = Vec::new();

        let (mut web, mut front) = make_pair(cfg);
        let s = web.open_stream().unwrap();
        let _ = pump(&mut web, &mut front);
        assert_eq!(
            front.push_input(&raw_frame(Mux::KIND_WINDOW, s, 1, &[]), &mut ev),
            Err(MuxError::WindowOverflow)
        );

        let (mut web, mut front) = make_pair(cfg);
        let s = web.open_stream().unwrap();
        web.close_stream(s, CloseReason::Eof).unwrap();
        let _ = pump(&mut web, &mut front);
        assert_eq!(
            front.push_input(&raw_frame(Mux::KIND_DATA, s, 1, b"x"), &mut ev),
            Err(MuxError::FrameAfterClose)
        );

        let small_window = MuxConfig {
            max_streams: 2,
            max_data_chunk: 16,
            initial_window: 16,
            window_update_threshold: 8,
            outbound_high_water: 64,
            max_outbound_bytes: 512,
        };
        let (mut web, mut front) = make_pair(small_window);
        let s = web.open_stream().unwrap();
        let _ = pump(&mut web, &mut front);
        assert_eq!(front.accept_stream(), Some(s));
        front
            .push_input(&raw_frame(Mux::KIND_DATA, s, 16, &[1u8; 16]), &mut ev)
            .unwrap();
        assert_eq!(
            front.push_input(&raw_frame(Mux::KIND_DATA, s, 1, b"x"), &mut ev),
            Err(MuxError::WindowExceeded)
        );

        let (mut web, mut front) = make_pair(small_window);
        let s = web.open_stream().unwrap();
        let _ = pump(&mut web, &mut front);
        assert_eq!(front.accept_stream(), Some(s));
        front.close_stream(s, CloseReason::Reset).unwrap();
        front
            .push_input(&raw_frame(Mux::KIND_DATA, s, 16, &[2u8; 16]), &mut ev)
            .unwrap();
        assert_eq!(front.recv_len(s), 0);
        assert_eq!(
            front.push_input(&raw_frame(Mux::KIND_DATA, s, 1, b"x"), &mut ev),
            Err(MuxError::WindowExceeded)
        );

        let mut un_greeted = Mux::new(MuxEnd::QueryFront, [0u8; 32], cfg).unwrap();
        assert_eq!(un_greeted.finish_input(), Err(MuxError::Truncated));

        let (_, mut partial_front) = make_pair(cfg);
        partial_front
            .push_input(&[Mux::KIND_OPEN, 1, 0], &mut ev)
            .unwrap();
        assert_eq!(partial_front.finish_input(), Err(MuxError::Truncated));
    }

    #[test]
    fn outbound_overflow_and_stream_id_exhaustion_latch_channel_failed() {
        let cfg = MuxConfig::for_max_streams(2).unwrap();
        let (_, mut front) = make_pair(cfg);
        let mut ev = Vec::new();
        let mut hit_overflow = false;
        for i in 1u64..100_000 {
            let mut batch = raw_frame(Mux::KIND_OPEN, i, 0, &[]);
            batch.extend_from_slice(&raw_frame(
                Mux::KIND_CLOSE,
                i,
                CloseReason::Reset as u32,
                &[],
            ));
            if let Err(err) = front.push_input(&batch, &mut ev) {
                assert_eq!(err, MuxError::OutboundOverflow);
                hit_overflow = true;
                break;
            }
        }
        assert!(hit_overflow);
        assert!(front.is_failed());

        let (mut web, _) = make_pair(cfg);
        web.next_stream_id = Some(u64::MAX);
        assert!(!web.is_stream_id_exhausted());
        assert_eq!(web.open_stream().unwrap(), u64::MAX);
        assert!(web.is_stream_id_exhausted());
        assert!(!web.can_open_stream());
        assert_eq!(web.open_stream(), Err(MuxError::StreamIdsExhausted));
        assert!(web.is_failed());
    }

    #[test]
    fn accepted_reset_remote_eof_drain_and_high_water_gating() {
        let (mut web, mut front) = make_pair(MuxConfig::default());
        let s = web.open_stream().unwrap();
        assert_eq!(web.send_data(s, b"unread").unwrap(), 6);
        let _ = pump(&mut web, &mut front);
        assert_eq!(front.accept_stream(), Some(s));
        assert_eq!(front.recv_len(s), 6);

        let mut ev = Vec::new();
        front
            .push_input(
                &raw_frame(Mux::KIND_CLOSE, s, CloseReason::Reset as u32, &[]),
                &mut ev,
            )
            .unwrap();
        assert_eq!(ev, [MuxEvent::StreamReset(s)]);
        assert_eq!(front.recv_len(s), 0);
        assert_eq!(front.stream_count(), 0);
        assert_eq!(
            drain_outbound(&mut front),
            raw_frame(Mux::KIND_CLOSE, s, CloseReason::Reset as u32, &[])
        );

        let (mut web, mut front) = make_pair(MuxConfig::default());
        let s = web.open_stream().unwrap();
        let bulk = vec![0x77; 40_000];
        let mut sent = 0;
        while sent < bulk.len() {
            sent += web.send_data(s, &bulk[sent..]).unwrap();
        }
        web.close_stream(s, CloseReason::Eof).unwrap();
        let _ = pump(&mut web, &mut front);
        assert_eq!(front.accept_stream(), Some(s));
        let mut sink = vec![0u8; 40_000];
        assert_eq!(front.read_recv(s, &mut sink).unwrap(), 40_000);
        assert_eq!(front.outbound_len(), 0);

        for bad_after_eof in [
            raw_frame(Mux::KIND_WINDOW, s, 1, &[]),
            raw_frame(Mux::KIND_CLOSE, s, CloseReason::Eof as u32, &[]),
            raw_frame(Mux::KIND_CLOSE, s, CloseReason::Reset as u32, &[]),
        ] {
            let (mut w, mut f) = make_pair(MuxConfig::default());
            let sid = w.open_stream().unwrap();
            w.close_stream(sid, CloseReason::Eof).unwrap();
            let _ = pump(&mut w, &mut f);
            let mut ev = Vec::new();
            assert_eq!(
                f.push_input(&bad_after_eof, &mut ev),
                Err(MuxError::FrameAfterClose)
            );
            assert!(f.is_failed());
        }

        let small_hw = MuxConfig {
            max_streams: 2,
            max_data_chunk: 32,
            initial_window: 128,
            window_update_threshold: 64,
            outbound_high_water: 64,
            max_outbound_bytes: 512,
        };
        let (mut web, _) = make_pair(small_hw);
        let s = web.open_stream().unwrap();
        assert_eq!(web.send_data(s, &[1u8; 32]).unwrap(), 32);
        assert_eq!(web.send_data(s, &[2u8; 32]).unwrap(), 32);
        assert!(web.outbound_len() >= small_hw.outbound_high_water);
        assert!(!web.can_send_data());
        assert!(!web.can_open_stream());
        assert_eq!(web.send_data(s, &[3u8; 16]).unwrap(), 0);

        let _ = drain_outbound(&mut web);
        assert!(web.can_send_data());
        assert!(web.can_open_stream());
        assert_eq!(web.send_data(s, &[3u8; 16]).unwrap(), 16);
    }

    #[test]
    fn caller_precondition_errors_do_not_latch_and_local_closed_validates_window() {
        let cfg = MuxConfig::for_max_streams(1).unwrap();
        let mut un_greeted = Mux::new(MuxEnd::Web, [0u8; 32], cfg).unwrap();
        assert_eq!(un_greeted.open_stream(), Err(MuxError::NotGreeted));
        assert_eq!(un_greeted.send_data(1, b"a"), Err(MuxError::NotGreeted));
        assert_eq!(
            un_greeted.close_stream(1, CloseReason::Eof),
            Err(MuxError::NotGreeted)
        );
        assert!(!un_greeted.is_failed());

        let (mut web, mut front) = make_pair(cfg);
        assert_eq!(front.open_stream(), Err(MuxError::EndNotAllowed));
        assert!(!front.is_failed());
        assert_eq!(web.accept_stream(), None);
        assert!(!web.is_failed());

        let mut buf = [0u8; 8];
        assert_eq!(web.send_data(999, b"a"), Err(MuxError::UnknownStream));
        assert_eq!(web.read_recv(999, &mut buf), Err(MuxError::UnknownStream));
        assert_eq!(web.consume_recv(999, 1), Err(MuxError::UnknownStream));
        assert!(!web.is_failed());

        let s = web.open_stream().unwrap();
        assert_eq!(web.open_stream(), Err(MuxError::TooManyStreams));
        assert!(!web.is_failed());
        assert_eq!(web.send_data(s, &[1u8; 100]).unwrap(), 100);
        let _ = pump(&mut web, &mut front);

        web.close_stream(s, CloseReason::Reset).unwrap();
        assert_eq!(web.send_data(s, b"more"), Err(MuxError::FrameAfterClose));
        assert!(!web.is_failed());
        let out_before = web.outbound_len();
        web.close_stream(s, CloseReason::Reset).unwrap();
        web.close_stream(999, CloseReason::Eof).unwrap();
        assert_eq!(web.outbound_len(), out_before);
        assert!(!web.is_failed());

        let mut ev = Vec::new();
        web.push_input(&raw_frame(Mux::KIND_WINDOW, s, 50, &[]), &mut ev)
            .unwrap();
        assert_eq!(ev, []);
        assert!(!web.is_failed());

        assert_eq!(
            web.push_input(&raw_frame(Mux::KIND_WINDOW, s, 51, &[]), &mut ev),
            Err(MuxError::WindowOverflow)
        );
        assert!(web.is_failed());
    }

    proptest! {
        #[test]
        fn bidirectional_transfers_round_trip_across_arbitrary_splits(
            a_to_b in vec(any::<u8>(), 0..90_000),
            b_to_a in vec(any::<u8>(), 0..90_000),
            chunk_sz in 1usize..4096,
        ) {
            let (mut web, mut front) = make_pair(MuxConfig::default());
            let s = web.open_stream().unwrap();

            let mut w_off = 0usize;
            let mut f_off = 0usize;
            let mut w_got = Vec::new();
            let mut f_got = Vec::new();
            let mut accepted = false;
            let mut web_closed = false;
            let mut front_closed = false;

            for _ in 0..5000 {
                while w_off < a_to_b.len() {
                    let n = web.send_data(s, &a_to_b[w_off..]).unwrap();
                    if n == 0 {
                        break;
                    }
                    w_off += n;
                }

                let w_bytes = drain_outbound(&mut web);
                let mut f_ev = Vec::new();
                for slice in w_bytes.chunks(chunk_sz) {
                    front.push_input(slice, &mut f_ev).unwrap();
                }

                if !accepted && front.accept_stream() == Some(s) {
                    accepted = true;
                }
                if accepted {
                    let mut tmp = [0u8; 4096];
                    loop {
                        let n = front.read_recv(s, &mut tmp).unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        f_got.extend_from_slice(&tmp[..n]);
                    }
                    while f_off < b_to_a.len() {
                        let n = front.send_data(s, &b_to_a[f_off..]).unwrap();
                        if n == 0 {
                            break;
                        }
                        f_off += n;
                    }
                    if f_off == b_to_a.len() && f_got.len() == a_to_b.len() && !front_closed {
                        front.close_stream(s, CloseReason::Eof).unwrap();
                        front_closed = true;
                    }
                }

                let f_bytes = drain_outbound(&mut front);
                let mut w_ev = Vec::new();
                for slice in f_bytes.chunks(chunk_sz) {
                    web.push_input(slice, &mut w_ev).unwrap();
                }
                let mut tmp = [0u8; 4096];
                loop {
                    let n = web.read_recv(s, &mut tmp).unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    w_got.extend_from_slice(&tmp[..n]);
                }
                if web.stream_is_remote_eof(s) && web.recv_len(s) == 0 && !web_closed {
                    web.close_stream(s, CloseReason::Eof).unwrap();
                    web_closed = true;
                }

                if web.stream_count() == 0 && front.stream_count() == 0 {
                    break;
                }
            }

            prop_assert_eq!(f_got, a_to_b);
            prop_assert_eq!(w_got, b_to_a);
            prop_assert_eq!(web.stream_count(), 0);
            prop_assert_eq!(front.stream_count(), 0);
        }

        #[test]
        fn arbitrary_mux_bytes_never_panic(data in vec(any::<u8>(), 0..512)) {
            let mut front = Mux::new(MuxEnd::QueryFront, [0u8; 32], MuxConfig::default()).unwrap();
            let _ = drain_outbound(&mut front);
            let mut ev = Vec::new();
            let _ = front.push_input(&data, &mut ev);

            let (_, mut greeted_front) = make_pair(MuxConfig::default());
            ev.clear();
            let _ = greeted_front.push_input(&data, &mut ev);
        }
    }
}
