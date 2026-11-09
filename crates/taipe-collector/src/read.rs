use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;

use bytes::Bytes;
use taipe_core::log::{Digest, Line};
use taipe_wire::ingest::LINE_COST;

/// The longest line an append carries whole, and how a longer one is cut,
/// from the line ceiling the server announces.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct LineLimit {
    ceiling: u64,
}

impl LineLimit {
    /// Returns the limit under `ceiling`, or `None` for one too small to
    /// carry a byte of a line beside what an append counts per line.
    #[must_use]
    pub fn new(ceiling: u64) -> Option<Self> {
        (ceiling > LINE_COST).then_some(Self { ceiling })
    }

    /// Bytes a line keeps at most: all of a line this long, and of a longer
    /// one, its first and last bytes.
    fn kept(self) -> u64 {
        self.ceiling - LINE_COST
    }

    /// Returns what an append counts for `line` against the ceiling.
    fn cost(line: &Line) -> u64 {
        let kept = match line {
            Line::Whole(bytes) => bytes.len() as u64,
            Line::Stub { prefix, suffix, .. } => (prefix.len() + suffix.len()) as u64,
        };
        kept + LINE_COST
    }
}

/// Why a read stopped where it did.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Stop {
    /// The file holds no further complete line.
    End,
    /// The next line would take the append past the ceiling; it is kept for
    /// the next read.
    Full,
    /// The next line holds a NUL byte, as zeroes a crash or NFS can leave
    /// look; it was not read.
    Nul,
}

/// Lines read for one append, and the offset just past them.
#[derive(Debug)]
pub struct Batch {
    pub lines: Vec<Line>,
    pub end: u64,
    pub stop: Stop,
}

/// Reads one stream's file a batch at a time from an offset, holding no
/// more than the ceiling's worth of it.
#[derive(Debug)]
pub struct LineReader {
    limit: LineLimit,
    offset: u64,
    /// A line read whole that did not fit the last batch, and its length.
    carried: Option<(Line, u64)>,
}

impl LineReader {
    #[must_use]
    pub fn new(limit: LineLimit, offset: u64) -> Self {
        Self {
            limit,
            offset,
            carried: None,
        }
    }

    /// The offset the next batch starts at.
    #[must_use]
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Reads the complete lines after the offset, as many as one append
    /// carries, and moves past them. A line with a NUL byte stops the read
    /// before it unless `nul` admits it.
    ///
    /// # Errors
    ///
    /// Returns the error of reading `file`.
    pub fn next_batch(&mut self, file: &File, nul: bool) -> io::Result<Batch> {
        let mut lines = Vec::new();
        let mut cost = 0;
        let mut end = self.offset;
        let mut ahead = ReadAhead::new(file);
        let stop = loop {
            let next = match self.carried.take() {
                Some((line, len)) => Some((Some(line), len)),
                None => self.read_line(&mut ahead, end, nul)?,
            };
            let Some((line, len)) = next else {
                break Stop::End;
            };
            let Some(line) = line else {
                break Stop::Nul;
            };
            let line_cost = LineLimit::cost(&line);
            if cost + line_cost > self.limit.ceiling {
                self.carried = Some((line, len));
                break Stop::Full;
            }
            cost += line_cost;
            end += len;
            lines.push(line);
        };
        self.offset = end;
        Ok(Batch { lines, end, stop })
    }

    /// Reads the line starting at `at`, with its length, newline included:
    /// `None` if no complete line starts there, and a line of `None` if it
    /// holds a NUL byte that `nul` does not admit.
    fn read_line(
        &self,
        ahead: &mut ReadAhead<'_>,
        mut at: u64,
        nul: bool,
    ) -> io::Result<Option<(Option<Line>, u64)>> {
        let mut line = Accumulator::new(self.limit);
        loop {
            let chunk = ahead.at(at)?;
            if chunk.is_empty() {
                return Ok(None);
            }
            let (taken, complete) = match chunk.iter().position(|&byte| byte == b'\n') {
                Some(newline) => (&chunk[..=newline], true),
                None => (chunk, false),
            };
            line.push(taken);
            at += taken.len() as u64;
            if complete {
                let len = line.len;
                let line = (nul || !line.nul).then(|| line.finish());
                return Ok(Some((line, len)));
            }
        }
    }
}

/// Reads all of `file` as one line, as a write-once file is sent, or `None`
/// if it is empty.
///
/// # Errors
///
/// Returns the error of reading `file`.
pub fn read_whole(file: &File, limit: LineLimit) -> io::Result<Option<Line>> {
    let mut line = Accumulator::new(limit);
    let mut ahead = ReadAhead::new(file);
    loop {
        let chunk = ahead.at(line.len)?;
        if chunk.is_empty() {
            break;
        }
        line.push(chunk);
    }
    Ok((line.len > 0).then(|| line.finish()))
}

/// What was last read of a file, so that the lines in one chunk cost one
/// read between them.
struct ReadAhead<'a> {
    file: &'a File,
    buffer: Vec<u8>,
    /// The file offset of the buffer's first byte.
    start: u64,
    filled: usize,
}

impl<'a> ReadAhead<'a> {
    /// Bytes read from a file at once.
    const CHUNK: usize = 64 << 10;

    fn new(file: &'a File) -> Self {
        Self {
            file,
            buffer: vec![0; Self::CHUNK],
            start: 0,
            filled: 0,
        }
    }

    /// Returns bytes of the file from `at` on, reading them unless they were
    /// read already: none at its end.
    fn at(&mut self, at: u64) -> io::Result<&[u8]> {
        let read_ahead = at
            .checked_sub(self.start)
            .and_then(|skip| usize::try_from(skip).ok())
            .filter(|&skip| skip < self.filled);
        let skip = if let Some(skip) = read_ahead {
            skip
        } else {
            self.filled = self.file.read_at(&mut self.buffer, at)?;
            self.start = at;
            0
        };
        Ok(&self.buffer[skip..self.filled])
    }
}

/// One line as it streams past: all of it while it is short enough to
/// keep whole, then its first bytes, a window of its last ones and the hash
/// of all of it.
struct Accumulator {
    limit: LineLimit,
    len: u64,
    nul: bool,
    whole: Vec<u8>,
    stub: Option<Stub>,
}

struct Stub {
    prefix: Vec<u8>,
    /// The last bytes seen, as a window of at most the suffix's length.
    suffix: Vec<u8>,
    hasher: blake3::Hasher,
}

impl Accumulator {
    fn new(limit: LineLimit) -> Self {
        Self {
            limit,
            len: 0,
            nul: false,
            whole: Vec::new(),
            stub: None,
        }
    }

    /// Lengths of a stub's prefix and suffix, which together keep what the
    /// limit allows.
    fn split(&self) -> (usize, usize) {
        let kept = usize::try_from(self.limit.kept()).unwrap_or(usize::MAX);
        let prefix = kept / 2;
        (prefix, kept - prefix)
    }

    fn push(&mut self, bytes: &[u8]) {
        self.len += bytes.len() as u64;
        self.nul |= bytes.contains(&0);
        if self.stub.is_none() {
            self.whole.extend_from_slice(bytes);
            if self.whole.len() as u64 <= self.limit.kept() {
                return;
            }
            let whole = std::mem::take(&mut self.whole);
            let (prefix, _) = self.split();
            let mut hasher = blake3::Hasher::new();
            hasher.update(&whole);
            let mut stub = Stub {
                prefix: whole[..prefix].to_vec(),
                suffix: Vec::new(),
                hasher,
            };
            Self::slide(&mut stub.suffix, &whole[prefix..], self.split().1);
            self.stub = Some(stub);
            return;
        }
        let (_, suffix) = self.split();
        let stub = self.stub.as_mut().expect("a stub once past the limit");
        stub.hasher.update(bytes);
        Self::slide(&mut stub.suffix, bytes, suffix);
    }

    /// Appends `bytes` to `window`, keeping its last `len` bytes.
    fn slide(window: &mut Vec<u8>, bytes: &[u8], len: usize) {
        if bytes.len() >= len {
            window.clear();
            window.extend_from_slice(&bytes[bytes.len() - len..]);
            return;
        }
        let keep = len - bytes.len();
        if window.len() > keep {
            window.drain(..window.len() - keep);
        }
        window.extend_from_slice(bytes);
    }

    fn finish(self) -> Line {
        match self.stub {
            None => Line::Whole(Bytes::from(self.whole)),
            Some(stub) => Line::Stub {
                prefix: Bytes::from(stub.prefix),
                suffix: Bytes::from(stub.suffix),
                len: self.len,
                digest: Digest::from(stub.hasher.finalize()),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    fn file(bytes: &[u8]) -> File {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(bytes).unwrap();
        file
    }

    fn whole(line: &str) -> Line {
        Line::Whole(Bytes::copy_from_slice(line.as_bytes()))
    }

    fn limit(ceiling: u64) -> LineLimit {
        LineLimit::new(ceiling).unwrap()
    }

    #[test]
    fn only_complete_lines_are_read_and_the_rest_waits() {
        let file = file(b"a\nbb\ncc");
        let mut reader = LineReader::new(limit(1 << 20), 0);
        let batch = reader.next_batch(&file, false).unwrap();
        assert_eq!(batch.lines, [whole("a\n"), whole("bb\n")]);
        assert_eq!((batch.end, batch.stop), (5, Stop::End));
        let again = reader.next_batch(&file, false).unwrap();
        assert!(again.lines.is_empty(), "{:?}", again.lines);
        assert_eq!(again.end, 5);
    }

    #[test]
    fn a_batch_stops_at_the_ceiling_and_the_next_takes_the_rest() {
        let file = file(b"aaaa\nbbbb\ncccc\n");
        let mut reader = LineReader::new(limit(LINE_COST * 2 + 10), 0);
        let first = reader.next_batch(&file, false).unwrap();
        assert_eq!(first.lines, [whole("aaaa\n"), whole("bbbb\n")]);
        assert_eq!((first.end, first.stop), (10, Stop::Full));
        let second = reader.next_batch(&file, false).unwrap();
        assert_eq!(second.lines, [whole("cccc\n")]);
        assert_eq!((second.end, second.stop), (15, Stop::End));
    }

    #[test]
    fn a_line_past_the_limit_is_a_stub_of_its_ends_and_whole_digest() {
        let kept = 10;
        let limit = limit(LINE_COST + kept);
        let at_limit = format!("{}\n", "x".repeat(9));
        let long = format!("head{}tail\n", "-".repeat(100_000));
        let file = file(format!("{at_limit}{long}").as_bytes());
        let mut reader = LineReader::new(limit, 0);
        let first = reader.next_batch(&file, false).unwrap();
        assert_eq!(first.lines, [whole(&at_limit)]);
        let second = reader.next_batch(&file, false).unwrap();
        assert_eq!(
            second.lines,
            [Line::Stub {
                prefix: Bytes::from_static(b"head-"),
                suffix: Bytes::from_static(b"tail\n"),
                len: long.len() as u64,
                digest: Digest::of(long.as_bytes()),
            }]
        );
        assert_eq!(second.end, (at_limit.len() + long.len()) as u64);
    }

    #[test]
    fn a_line_with_a_nul_is_held_unless_admitted() {
        let file = file(b"a\nb\0b\nc\n");
        let mut reader = LineReader::new(limit(1 << 20), 0);
        let held = reader.next_batch(&file, false).unwrap();
        assert_eq!(held.lines, [whole("a\n")]);
        assert_eq!((held.end, held.stop), (2, Stop::Nul));
        let admitted = reader.next_batch(&file, true).unwrap();
        assert_eq!(admitted.lines, [whole("b\0b\n"), whole("c\n")]);
    }

    #[test]
    fn a_write_once_file_is_one_line_however_it_ends() {
        let limit = limit(LINE_COST + 8);
        assert_eq!(read_whole(&file(b""), limit).unwrap(), None);
        assert_eq!(
            read_whole(&file(b"out"), limit).unwrap(),
            Some(whole("out"))
        );
        let long = "0123456789abcdef";
        assert_eq!(
            read_whole(&file(long.as_bytes()), limit).unwrap(),
            Some(Line::Stub {
                prefix: Bytes::from_static(b"0123"),
                suffix: Bytes::from_static(b"cdef"),
                len: 16,
                digest: Digest::of(long.as_bytes()),
            })
        );
    }

    #[test]
    fn a_ceiling_must_leave_room_for_a_byte() {
        assert_eq!(LineLimit::new(LINE_COST), None);
        assert!(LineLimit::new(LINE_COST + 1).is_some());
    }
}
