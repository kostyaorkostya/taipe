use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;

use bytes::Bytes;
use taipe_core::log::Line;
use taipe_core::log::stub::Prover;
use taipe_wire::ingest::{IngestClient, LINE_COST, MIN_LINE_CEILING};

/// The longest line an append carries whole, and how a longer one is cut,
/// from the line ceiling the server announces.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct LineLimit {
    ceiling: u64,
}

impl LineLimit {
    /// Returns the limit under `ceiling`, or `None` below
    /// [`MIN_LINE_CEILING`].
    #[must_use]
    pub fn new(ceiling: u64) -> Option<Self> {
        (ceiling >= MIN_LINE_CEILING).then_some(Self { ceiling })
    }

    #[must_use]
    pub const fn ceiling(self) -> u64 {
        self.ceiling
    }

    /// Bytes of data a line takes at most: all of a line this long, and for
    /// a longer one, its stub's.
    fn data(self) -> u64 {
        self.ceiling - LINE_COST
    }

    /// Returns what an append counts for `line` against the ceiling.
    fn cost(line: &Line) -> u64 {
        let data = match line {
            Line::Whole(bytes) => bytes.len() as u64,
            Line::Stub(stub) => stub.cuts().data_len(),
        };
        data + LINE_COST
    }
}

/// Why a read stopped where it did.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Stop {
    /// The file holds no further complete line.
    End,
    /// The next line would take the append past the ceiling, or its
    /// request past one message; it is kept for the next read.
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

    /// The offset past every line read from the file, the one carried for
    /// the next batch included.
    #[must_use]
    pub fn read_to(&self) -> u64 {
        self.offset + self.carried.as_ref().map_or(0, |(_, len)| *len)
    }

    /// Reads the complete lines after the offset, as many as one append
    /// carries, and moves past them. A line with a NUL byte stops the read
    /// before it unless `nul` admits it.
    ///
    /// # Errors
    ///
    /// Returns the error of reading `file`, and
    /// [`io::ErrorKind::FileTooLarge`] for a line whose stub does not fit
    /// the ceiling.
    pub fn next_batch(&mut self, file: &File, nul: bool) -> io::Result<Batch> {
        let mut lines = Vec::new();
        let mut cost = 0;
        let mut headers = 0;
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
            let header = IngestClient::line_header_len(&line);
            if cost + line_cost > self.limit.ceiling
                || headers + header > IngestClient::MAX_LINE_HEADERS
            {
                self.carried = Some((line, len));
                break Stop::Full;
            }
            cost += line_cost;
            headers += header;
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
                if line.nul && !nul {
                    return Ok(Some((None, len)));
                }
                return Ok(Some((Some(line.finish()?), len)));
            }
        }
    }
}

/// Reads all of `file` as one line, as a write-once file is sent, or `None`
/// if it is empty.
///
/// # Errors
///
/// Returns the error of reading `file`, and [`io::ErrorKind::FileTooLarge`]
/// for a file whose stub does not fit the ceiling.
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
    (line.len > 0).then(|| line.finish()).transpose()
}

struct ReadAhead<'a> {
    file: &'a File,
    buffer: Vec<u8>,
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
/// send whole, then what its stub needs.
struct Accumulator {
    limit: LineLimit,
    len: u64,
    nul: bool,
    whole: Vec<u8>,
    prover: Option<Prover>,
}

impl Accumulator {
    fn new(limit: LineLimit) -> Self {
        Self {
            limit,
            len: 0,
            nul: false,
            whole: Vec::new(),
            prover: None,
        }
    }

    fn push(&mut self, bytes: &[u8]) {
        self.len += bytes.len() as u64;
        self.nul |= bytes.contains(&0);
        if let Some(prover) = &mut self.prover {
            prover.update(bytes);
            return;
        }
        self.whole.extend_from_slice(bytes);
        if self.whole.len() as u64 > self.limit.data() {
            let mut prover = Prover::new(self.limit.data());
            prover.update(&std::mem::take(&mut self.whole));
            self.prover = Some(prover);
        }
    }

    fn finish(self) -> io::Result<Line> {
        let Some(prover) = self.prover else {
            return Ok(Line::Whole(Bytes::from(self.whole)));
        };
        let stub = prover.finish().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::FileTooLarge,
                format!(
                    "a line of {} bytes has no stub that fits the line ceiling",
                    self.len
                ),
            )
        })?;
        Ok(Line::Stub(stub))
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use taipe_core::log::Digest;
    use taipe_core::log::stub::Stub;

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

    /// Returns the stub of `line` under `limit`, as its prover makes it.
    fn proven(line: &str, limit: LineLimit) -> Stub {
        let mut prover = Prover::new(limit.data());
        prover.update(line.as_bytes());
        prover.finish().unwrap()
    }

    #[test]
    fn a_batch_stops_at_the_ceiling_and_the_next_takes_the_rest() {
        let [a, b, c] = ['a', 'b', 'c'].map(|byte| format!("{}\n", byte.to_string().repeat(1799)));
        let file = file(format!("{a}{b}{c}").as_bytes());
        let mut reader = LineReader::new(limit(MIN_LINE_CEILING), 0);
        let first = reader.next_batch(&file, false).unwrap();
        assert_eq!(first.lines, [whole(&a), whole(&b)]);
        assert_eq!((first.end, first.stop), (3600, Stop::Full));
        let second = reader.next_batch(&file, false).unwrap();
        assert_eq!(second.lines, [whole(&c)]);
        assert_eq!((second.end, second.stop), (5400, Stop::End));
    }

    #[test]
    fn a_batch_stops_before_its_lines_headers_pass_what_one_request_carries() {
        let line = "x\n";
        let fit = IngestClient::MAX_LINE_HEADERS / IngestClient::line_header_len(&whole(line));
        let file = file(line.repeat(fit + 1).as_bytes());
        let mut reader = LineReader::new(limit(16 << 20), 0);
        let first = reader.next_batch(&file, false).unwrap();
        assert_eq!((first.lines.len(), first.stop), (fit, Stop::Full));
        let second = reader.next_batch(&file, false).unwrap();
        assert_eq!(second.lines, [whole(line)]);
        assert_eq!((second.end, second.stop), (2 * (fit as u64 + 1), Stop::End));
    }

    #[test]
    fn a_batch_takes_lines_whose_headers_take_exactly_what_one_request_carries() {
        let short = "\n";
        let longer = format!("{}\n", "x".repeat(127));
        let short_len = IngestClient::line_header_len(&whole(short));
        let longer_len = IngestClient::line_header_len(&whole(&longer));
        assert_eq!(longer_len, short_len + 1);
        let longer_lines = IngestClient::MAX_LINE_HEADERS % short_len;
        let short_lines = (IngestClient::MAX_LINE_HEADERS - longer_lines * longer_len) / short_len;
        let filling = format!(
            "{}{}",
            longer.repeat(longer_lines),
            short.repeat(short_lines)
        );
        let file = file(format!("{filling}{short}").as_bytes());
        let mut reader = LineReader::new(limit(16 << 20), 0);
        let first = reader.next_batch(&file, false).unwrap();
        assert_eq!(
            (first.lines.len(), first.end, first.stop),
            (longer_lines + short_lines, filling.len() as u64, Stop::Full)
        );
        let second = reader.next_batch(&file, false).unwrap();
        assert_eq!(second.lines, [whole(short)]);
    }

    #[test]
    fn a_line_past_the_limit_is_a_stub_of_its_ends_and_whole_digest() {
        let limit = limit(MIN_LINE_CEILING);
        let at_limit = format!("{}\n", "x".repeat(4095));
        let long = format!("head{}tail\n", "-".repeat(100_000));
        let file = file(format!("{at_limit}{long}").as_bytes());
        let mut reader = LineReader::new(limit, 0);
        let first = reader.next_batch(&file, false).unwrap();
        assert_eq!(first.lines, [whole(&at_limit)]);
        let second = reader.next_batch(&file, false).unwrap();
        let [Line::Stub(stub)] = second.lines.as_slice() else {
            panic!("expected one stub, got {:?}", second.lines);
        };
        assert_eq!(stub.digest(), Digest::of(long.as_bytes()));
        assert_eq!(stub.cuts().line_len(), long.len() as u64);
        assert!(stub.prefix().starts_with(b"head-"));
        assert!(stub.suffix().ends_with(b"-tail\n"));
        assert!(LineLimit::cost(&second.lines[0]) <= MIN_LINE_CEILING);
        assert_eq!(*stub, proven(&long, limit));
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
        let limit = limit(MIN_LINE_CEILING);
        assert_eq!(read_whole(&file(b""), limit).unwrap(), None);
        assert_eq!(
            read_whole(&file(b"out"), limit).unwrap(),
            Some(whole("out"))
        );
        let long = "0123456789abcdef".repeat(1000);
        let Some(Line::Stub(stub)) = read_whole(&file(long.as_bytes()), limit).unwrap() else {
            panic!("expected a stub");
        };
        assert_eq!(stub.digest(), Digest::of(long.as_bytes()));
        assert_eq!(stub, proven(&long, limit));
    }

    #[test]
    fn a_line_with_no_stub_that_fits_the_ceiling_cannot_be_read() {
        let below_the_floor = LineLimit {
            ceiling: LINE_COST + 1100,
        };
        let line = format!("{}\n", "x".repeat(2999));
        let mut reader = LineReader::new(below_the_floor, 0);
        let error = reader
            .next_batch(&file(line.as_bytes()), false)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::FileTooLarge);
        assert_eq!(reader.offset(), 0);
        let error = read_whole(&file(line.as_bytes()), below_the_floor).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::FileTooLarge);
    }

    #[test]
    fn a_ceiling_below_the_floor_is_refused() {
        assert_eq!(LineLimit::new(MIN_LINE_CEILING - 1), None);
        assert!(LineLimit::new(MIN_LINE_CEILING).is_some());
    }
}
