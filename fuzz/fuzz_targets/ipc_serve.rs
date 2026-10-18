#![no_main]

use std::io::{self, Read, Write};

use libfuzzer_sys::fuzz_target;
use serde::{Deserialize, Serialize};
use taipe_ipc::frame::write_frame;
use taipe_ipc::{BuildId, Method, Protocol, serve};

const BUILD: BuildId = BuildId([1; 32]);
const MAX: usize = 1 << 16;

struct Fuzz;

impl Protocol for Fuzz {
    const NAME: &'static str = "fuzz";
    type Request = Request;
}

impl Method<Fuzz> for Request {
    type Response = Request;
}

#[derive(Serialize, Deserialize)]
enum Request {
    Unit,
    Numbers(u64, i32, u16, bool),
    Text(String, Option<String>),
    Bytes(Vec<u8>),
    List(Vec<(String, u64)>),
    Array([u8; 32]),
}

struct Stream {
    input: Vec<u8>,
    at: usize,
    chunk: usize,
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let rest = &self.input[self.at..];
        let n = rest.len().min(buf.len()).min(self.chunk);
        buf[..n].copy_from_slice(&rest[..n]);
        self.at += n;
        Ok(n)
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fuzz_target!(|data: &[u8]| {
    let Some((&chunk, requests)) = data.split_first() else {
        return;
    };
    let mut input = Vec::new();
    write_frame(&mut input, MAX, |out| {
        out.extend_from_slice(&BUILD.0);
        out.extend_from_slice(Fuzz::NAME.as_bytes());
        Ok(())
    })
    .unwrap();
    input.extend_from_slice(requests);
    let mut stream = Stream {
        input,
        at: 0,
        chunk: usize::from(chunk) + 1,
    };
    let _ = serve::<Fuzz>(&mut stream, BUILD, MAX, |request, reply| {
        reply.answer(request, |request| request)
    });
});
