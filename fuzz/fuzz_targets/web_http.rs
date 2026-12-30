#![no_main]

use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use taipe_web::{
    Asset, AssetBundle, ContentEncoding, HttpConfig, HttpEvent, HttpServer, Origin, ParsedHost,
    Scheme,
};

static ASSETS: LazyLock<AssetBundle> = LazyLock::new(|| {
    let index = b"<!doctype html><title>taipe</title>\n";
    let css = b":root{color-scheme:light dark}\n";
    let js = b"export {};\n";
    AssetBundle::new(vec![
        Asset::new(
            "/",
            "text/html; charset=utf-8",
            "no-cache",
            "\"idx-zstd\"",
            "\"idx\"",
            index.len(),
            zstd::bulk::compress(index, 3).expect("compress index"),
        ),
        Asset::new(
            "/assets/app.css",
            "text/css; charset=utf-8",
            "public, max-age=31536000, immutable",
            "\"css-zstd\"",
            "\"css\"",
            css.len(),
            zstd::bulk::compress(css, 3).expect("compress css"),
        ),
        Asset::new(
            "/assets/app.js",
            "text/javascript; charset=utf-8",
            "public, max-age=31536000, immutable",
            "\"js-zstd\"",
            "\"js\"",
            js.len(),
            zstd::bulk::compress(js, 3).expect("compress js"),
        ),
    ])
});

fn check_response(wire: &[u8], expected_status: u16) {
    let mut headers = [httparse::EMPTY_HEADER; 16];
    let mut parsed = httparse::Response::new(&mut headers);
    let httparse::Status::Complete(_) = parsed.parse(wire).expect("valid HTTP response") else {
        panic!("response head must be complete");
    };
    let status = parsed.code.expect("status code");
    assert_eq!(status, expected_status);
    let header = |name: &str| {
        parsed
            .headers
            .iter()
            .find(|h| h.name.eq_ignore_ascii_case(name))
            .map(|h| h.value)
    };
    assert!(header("Content-Security-Policy").is_some());
    assert_eq!(header("X-Content-Type-Options"), Some(&b"nosniff"[..]));
    assert_eq!(header("Referrer-Policy"), Some(&b"no-referrer"[..]));
    assert_eq!(
        header("Cross-Origin-Opener-Policy"),
        Some(&b"same-origin"[..])
    );
    if status == 101 {
        assert_eq!(header("Upgrade"), Some(&b"websocket"[..]));
        assert_eq!(header("Connection"), Some(&b"Upgrade"[..]));
        assert!(header("Sec-WebSocket-Accept").is_some());
    } else {
        assert_eq!(header("Connection"), Some(&b"close"[..]));
    }
}

fn drain_response(server: &mut HttpServer, step: usize) -> Vec<u8> {
    let mut wire = Vec::new();
    loop {
        let out = server.poll_output(&ASSETS);
        if out.is_empty() {
            break;
        }
        let take = out.len().min(step.max(1));
        wire.extend_from_slice(&out[..take]);
        server.consume_output(take, &ASSETS);
    }
    assert!(server.is_finished());
    wire
}

fuzz_target!(|data: &[u8]| {
    let [piece, flags, rest @ ..] = data else {
        return;
    };
    let step = usize::from(*piece) + 1;

    let _ = ParsedHost::parse(rest);
    let _ = Origin::parse(rest);
    let _ = Scheme::parse(rest);
    let _ = ContentEncoding::accepts_zstd([rest]);

    let allowed_origins = if flags & 1 != 0 {
        vec![Origin::parse(b"https://taipe.example").expect("valid origin")]
    } else {
        Vec::new()
    };
    let config = HttpConfig {
        allowed_origins,
        ..HttpConfig::default()
    };
    let can_open_ws = flags & 2 == 0;

    let mut stream = Vec::new();
    if flags & 4 != 0 {
        stream.extend_from_slice(b"GET / HTTP/1.1\r\nHost: taipe.example\r\nX: ");
        stream.resize(stream.len() + 36 * usize::from(*piece), b'a');
        stream.extend_from_slice(b"\r\n");
    }
    stream.extend_from_slice(rest);

    let mut whole_server = HttpServer::new();
    let whole_event = whole_server.push_input(&stream, &config, &ASSETS, can_open_ws);

    let mut chunk_server = HttpServer::new();
    let mut chunk_event = HttpEvent::NeedMore;
    let mut offset = 0;
    for chunk in stream.chunks(step) {
        if !chunk_server.wants_input() {
            break;
        }
        chunk_event = chunk_server.push_input(chunk, &config, &ASSETS, can_open_ws);
        offset += chunk.len();
    }
    if let HttpEvent::Upgrade { trailing, .. } = &mut chunk_event {
        trailing.extend_from_slice(&stream[offset..]);
    }

    assert_eq!(
        chunk_event, whole_event,
        "HTTP decision must not depend on read boundaries"
    );

    match chunk_event {
        HttpEvent::NeedMore => {
            assert!(chunk_server.wants_input());
            assert!(!chunk_server.is_finished());
        }
        HttpEvent::Response {
            status,
            origin_rejected,
        } => {
            assert_eq!(chunk_server.status_code(), Some(status));
            assert_eq!(chunk_server.origin_rejected(), origin_rejected);
            let whole_wire = drain_response(&mut whole_server, 64);
            let chunk_wire = drain_response(&mut chunk_server, (usize::from(*piece) % 64) + 1);
            assert_eq!(chunk_wire, whole_wire);
            check_response(&chunk_wire, status);
        }
        HttpEvent::Upgrade { response, .. } => {
            assert_eq!(chunk_server.status_code(), Some(101));
            assert!(!chunk_server.origin_rejected());
            check_response(&response, 101);
        }
    }
});
