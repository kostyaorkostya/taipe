use std::cell::Cell;
use std::rc::Rc;

use jiff::Timestamp;
use js_sys::{ArrayBuffer, Date, Uint8Array};
use wasm_bindgen::JsCast;
use wasm_bindgen::JsValue;
use wasm_bindgen::closure::Closure;
use wasm_bindgen_futures::spawn_local;
use web_sys::{BinaryType, CloseEvent, Event, MessageEvent, WebSocket, Window};

use super::{
    ByteSocket, SocketConnector, SocketEvent, TimerHandle, TransportClock, TransportError,
    ws_url_for_location,
};

fn js_error(value: &JsValue) -> String {
    value
        .as_string()
        .or_else(|| {
            js_sys::Reflect::get(value, &JsValue::from_str("message"))
                .ok()
                .and_then(|msg| msg.as_string())
        })
        .unwrap_or_else(|| format!("{value:?}"))
}

fn browser_window() -> Result<Window, TransportError> {
    web_sys::window().ok_or_else(|| TransportError::Browser("browser window is unavailable".into()))
}

/// Resolves the same-origin `/ws` URL from `window.location`.
///
/// # Errors
///
/// Returns [`TransportError`] if `window.location` is unavailable or uses an
/// unsupported scheme or empty host.
pub fn same_origin_ws_url() -> Result<String, TransportError> {
    let location = browser_window()?.location();
    let protocol = location
        .protocol()
        .map_err(|err| TransportError::Browser(js_error(&err)))?;
    let host = location
        .host()
        .map_err(|err| TransportError::Browser(js_error(&err)))?;
    ws_url_for_location(&protocol, &host)
}

/// Browser `WebSocket` handle owning its JS event closures so detaching and
/// dropping never leaks via `Closure::forget`.
pub struct BrowserWebSocket {
    ws: WebSocket,
    closed: Rc<Cell<bool>>,
    on_open: Option<Closure<dyn FnMut(Event)>>,
    on_message: Option<Closure<dyn FnMut(MessageEvent)>>,
    on_close: Option<Closure<dyn FnMut(CloseEvent)>>,
    on_error: Option<Closure<dyn FnMut(Event)>>,
}

impl BrowserWebSocket {
    fn detach_and_close(&mut self) {
        self.closed.set(true);
        self.ws.set_onopen(None);
        self.ws.set_onmessage(None);
        self.ws.set_onclose(None);
        self.ws.set_onerror(None);
        self.on_open = None;
        self.on_message = None;
        self.on_close = None;
        self.on_error = None;
        let state = self.ws.ready_state();
        if state == WebSocket::CONNECTING || state == WebSocket::OPEN {
            let _ = self.ws.close();
        }
    }
}

impl ByteSocket for BrowserWebSocket {
    fn send(&mut self, bytes: &[u8]) -> Result<(), TransportError> {
        self.ws
            .send_with_u8_array(bytes)
            .map_err(|err| TransportError::SocketSend(js_error(&err)))
    }

    fn close(&mut self) {
        self.detach_and_close();
    }
}

impl Drop for BrowserWebSocket {
    fn drop(&mut self) {
        self.detach_and_close();
    }
}

/// Opens `web_sys::WebSocket` connections configured with
/// `BinaryType::Arraybuffer`.
#[derive(Default)]
pub struct BrowserConnector;

impl SocketConnector for BrowserConnector {
    fn connect(
        &self,
        url: &str,
        on_event: Box<dyn Fn(SocketEvent)>,
    ) -> Result<Box<dyn ByteSocket>, TransportError> {
        let ws = WebSocket::new(url).map_err(|err| TransportError::SocketOpen(js_error(&err)))?;
        ws.set_binary_type(BinaryType::Arraybuffer);

        let closed = Rc::new(Cell::new(false));
        let sink: Rc<dyn Fn(SocketEvent)> = Rc::from(on_event);

        // Defer event delivery onto a microtask so the transport can close and
        // drop `BrowserWebSocket` (and its JS closures) without ever dropping a
        // `Closure` while its own frame is still on the call stack.
        let on_open = {
            let closed = Rc::clone(&closed);
            let sink = Rc::clone(&sink);
            Closure::<dyn FnMut(Event)>::new(move |_ev: Event| {
                if closed.get() {
                    return;
                }
                let closed = Rc::clone(&closed);
                let sink = Rc::clone(&sink);
                spawn_local(async move {
                    if !closed.get() {
                        sink(SocketEvent::Open);
                    }
                });
            })
        };

        let on_message = {
            let closed = Rc::clone(&closed);
            let sink = Rc::clone(&sink);
            Closure::<dyn FnMut(MessageEvent)>::new(move |ev: MessageEvent| {
                if closed.get() {
                    return;
                }
                let event = if let Ok(buf) = ev.data().dyn_into::<ArrayBuffer>() {
                    SocketEvent::Binary(Uint8Array::new(&buf).to_vec())
                } else {
                    SocketEvent::ProtocolError("unexpected non-binary WebSocket message".to_owned())
                };
                let closed = Rc::clone(&closed);
                let sink = Rc::clone(&sink);
                spawn_local(async move {
                    if !closed.get() {
                        sink(event);
                    }
                });
            })
        };

        let on_close = {
            let closed = Rc::clone(&closed);
            let sink = Rc::clone(&sink);
            Closure::<dyn FnMut(CloseEvent)>::new(move |ev: CloseEvent| {
                if closed.get() {
                    return;
                }
                let event = SocketEvent::Closed {
                    code: ev.code(),
                    reason: ev.reason(),
                    was_clean: ev.was_clean(),
                };
                let closed = Rc::clone(&closed);
                let sink = Rc::clone(&sink);
                spawn_local(async move {
                    if !closed.get() {
                        sink(event);
                    }
                });
            })
        };

        let on_error = {
            let closed = Rc::clone(&closed);
            let sink = Rc::clone(&sink);
            Closure::<dyn FnMut(Event)>::new(move |_ev: Event| {
                if closed.get() {
                    return;
                }
                let closed = Rc::clone(&closed);
                let sink = Rc::clone(&sink);
                spawn_local(async move {
                    if !closed.get() {
                        sink(SocketEvent::Error("WebSocket error".to_owned()));
                    }
                });
            })
        };

        ws.set_onopen(Some(on_open.as_ref().unchecked_ref()));
        ws.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
        ws.set_onclose(Some(on_close.as_ref().unchecked_ref()));
        ws.set_onerror(Some(on_error.as_ref().unchecked_ref()));

        Ok(Box::new(BrowserWebSocket {
            ws,
            closed,
            on_open: Some(on_open),
            on_message: Some(on_message),
            on_close: Some(on_close),
            on_error: Some(on_error),
        }))
    }
}

struct BrowserTimerHandle {
    window: Window,
    id: Option<i32>,
    cancelled: Rc<Cell<bool>>,
    closure: Option<Closure<dyn FnMut()>>,
}

impl BrowserTimerHandle {
    fn clear(&mut self) {
        self.cancelled.set(true);
        if let Some(id) = self.id.take() {
            self.window.clear_timeout_with_handle(id);
        }
        self.closure = None;
    }
}

impl TimerHandle for BrowserTimerHandle {
    fn cancel(&mut self) {
        self.clear();
    }
}

impl Drop for BrowserTimerHandle {
    fn drop(&mut self) {
        self.clear();
    }
}

/// Browser wall-clock and `setTimeout`/`clearTimeout` scheduler.
pub struct BrowserClock {
    window: Window,
    monotonic_floor_ms: Cell<u64>,
}

impl BrowserClock {
    /// Creates a clock backed by `window` and `js_sys::Date::now()`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::Browser`] if `window` is unavailable.
    pub fn new() -> Result<Self, TransportError> {
        let window = browser_window()?;
        let initial = Self::raw_now_ms();
        Ok(Self {
            window,
            monotonic_floor_ms: Cell::new(initial),
        })
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "Date::now() returns non-negative integer milliseconds representable in u64"
    )]
    fn raw_now_ms() -> u64 {
        let ms = Date::now();
        if ms.is_finite() && ms >= 0.0 {
            ms as u64
        } else {
            0
        }
    }
}

impl TransportClock for BrowserClock {
    fn now_ms(&self) -> u64 {
        let current = Self::raw_now_ms().max(self.monotonic_floor_ms.get());
        self.monotonic_floor_ms.set(current);
        current
    }

    fn wall(&self) -> Timestamp {
        let millis = i64::try_from(Self::raw_now_ms()).unwrap_or(i64::MAX);
        Timestamp::from_millisecond(millis).unwrap_or(Timestamp::UNIX_EPOCH)
    }

    fn schedule(&self, delay_ms: u64, callback: Box<dyn FnOnce()>) -> Box<dyn TimerHandle> {
        let cancelled = Rc::new(Cell::new(false));
        let closure = {
            let cancelled = Rc::clone(&cancelled);
            Closure::once(move || {
                if cancelled.get() {
                    return;
                }
                let cancelled = Rc::clone(&cancelled);
                // Defer to a microtask so dropping the timer handle inside
                // `callback` never frees this `Closure` while it is executing.
                spawn_local(async move {
                    if !cancelled.get() {
                        callback();
                    }
                });
            })
        };
        let timeout = i32::try_from(delay_ms).unwrap_or(i32::MAX);
        let id = self
            .window
            .set_timeout_with_callback_and_timeout_and_arguments_0(
                closure.as_ref().unchecked_ref(),
                timeout,
            )
            .ok();
        Box::new(BrowserTimerHandle {
            window: self.window.clone(),
            id,
            cancelled,
            closure: Some(closure),
        })
    }
}
