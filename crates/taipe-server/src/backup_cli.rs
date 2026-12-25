//! The admin CLI's commands that use the backup socket: `admin backup`,
//! `admin restore`, `admin topic archive` and `admin topic unarchive`.

use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, Read, Seek, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use serde_json::json;
use taipe_backup::{Convert, Event as FileEvent, Kind, ReadError, Reader, Writer};
use taipe_core::clock::Clock;
use taipe_core::log::section::{self, Fold, Section};
use taipe_core::log::{End, Lsn, TopicId};
use taipe_core::registry::{Audited, OperationId, Topic};
use taipe_proto::backup::v1::{self as backup, Record, entry, record};
use taipe_wire::admin::{AdminAnswer, AdminRequest, Begun};
use taipe_wire::backup::{BackupAnswer, BackupClient, BackupRequest, Event, Failure};

use crate::admin_cli::{CliError, Connection, TIMEOUT, topic_json};

/// Where a backup goes: a file, or standard output for `-`.
pub(crate) enum Output {
    File(PathBuf),
    Stdout,
}

impl Output {
    pub(crate) fn of(path: PathBuf) -> Self {
        if path.as_os_str() == "-" {
            Self::Stdout
        } else {
            Self::File(path)
        }
    }
}

/// Where a file is read from: a file, or standard input for `-`.
pub(crate) enum Input {
    File(PathBuf),
    Stdin,
}

impl Input {
    pub(crate) fn of(path: PathBuf) -> Self {
        if path.as_os_str() == "-" {
            Self::Stdin
        } else {
            Self::File(path)
        }
    }

    fn name(&self) -> String {
        match self {
            Self::File(path) => path.display().to_string(),
            Self::Stdin => "standard input".to_owned(),
        }
    }

    fn open(&self) -> Result<Box<dyn Read>, CliError> {
        Ok(match self {
            Self::File(path) => Box::new(File::open(path).map_err(|error| CliError::Open {
                path: path.display().to_string(),
                error,
            })?),
            Self::Stdin => Box::new(io::stdin().lock()),
        })
    }
}

/// Writes a backup of every live topic and the registry to `output`,
/// holding the admin connection `admin` throughout.
pub(crate) fn backup(
    mut admin: Connection,
    backup_socket: &Path,
    output: &Output,
) -> Result<(), CliError> {
    let Begun { operation, .. } = admin.ask(AdminRequest::BeginBackup)?;
    let audited = admin.all(|last: Option<&Audited>| AdminRequest::ReadAudit {
        after: last.map_or(0, |record| record.seq),
    })?;
    let topics = admin.all_topics()?;
    let mut backup = BackupConnection::open(backup_socket)?;
    let (file, path) = match output {
        Output::File(path) => (Some(create(path)?), Some(path.clone())),
        Output::Stdout => (None, None),
    };
    let mut sink: Box<dyn Write + '_> = match &file {
        Some(file) => Box::new(file),
        None => Box::new(io::stdout().lock()),
    };
    let mut writer = Written::new(Kind::Backup, &mut *sink)?;
    for record in audited {
        writer.push(&Record::from(record::Body::AuditRecord(
            record.into_record(),
        )))?;
    }
    let mut sections = 0;
    for topic in topics.iter().filter(|topic| topic.is_live()) {
        let end = backup.end(operation, topic.id)??;
        backup.section(
            operation,
            Section {
                topic: topic.id,
                end,
            },
            &mut writer,
        )?;
        sections += 1;
    }
    writer.finish()?;
    drop(writer);
    sink.flush()?;
    drop(sink);
    if let (Some(file), Some(path)) = (&file, &path) {
        sync(file, path)?;
    }
    backup.finish();
    match path {
        Some(path) => admin.print(&json!({
            "backup": path.display().to_string(),
            "sections": sections,
        })),
        None => admin.end(),
    }
    Ok(())
}

/// Archives the topic named `name` to `file`, removing its log once the
/// file is written, read back and confirmed, or if `yes`, telling the time
/// by `clock`.
pub(crate) fn archive(
    mut admin: Connection,
    backup_socket: &Path,
    name: &str,
    file: &Path,
    yes: bool,
    clock: &dyn Clock,
) -> Result<(), CliError> {
    let begun: Begun = admin.ask(AdminRequest::BeginArchiving {
        name: name.to_owned(),
    })?;
    let topic = begun.topic.ok_or(CliError::OtherKind)?;
    let mut backup = BackupConnection::open(backup_socket)?;
    let end = backup.pending_end(begun.operation, topic, clock)?;
    let section = Section { topic, end };
    let mut sink = create(file)?;
    {
        let mut writer = Written::new(Kind::ArchiveFile, &mut sink)?;
        backup.section(begun.operation, section, &mut writer)?;
        writer.finish()?;
    }
    sync(&sink, file)?;
    backup.finish();
    check_archive_file(sink, file, section)?;
    if !yes && !confirmed(name, file)? {
        admin.end();
        return Err(CliError::Declined);
    }
    let archived: Topic = admin.ask(AdminRequest::CompleteArchiving { end })?;
    admin.print(&topic_json(&archived));
    Ok(())
}

/// Bytes of audit records one replay holds at most, well within a message.
const REPLAY_BYTES: usize = 32 << 10;

/// That a replay was applied, whatever `seq` it reached.
struct Replayed;

impl TryFrom<AdminAnswer> for Replayed {
    type Error = AdminAnswer;

    fn try_from(answer: AdminAnswer) -> Result<Self, AdminAnswer> {
        match answer {
            AdminAnswer::Replayed { .. } => Ok(Self),
            other => Err(other),
        }
    }
}

/// Restores the backup `input` in one pass, once its header is read:
/// begins a restore through the admin socket at `admin_socket`, replays the
/// backup's audit records, stores each section, ends the replay and
/// finishes the restore.
pub(crate) fn restore(
    admin_socket: &Path,
    backup_socket: &Path,
    input: &Input,
) -> Result<(), CliError> {
    let mut file = Records::new(input.open()?);
    let starts = file.starts_as(Kind::Backup).map_err(|error| match error {
        CliError::Io(error) => CliError::Unreadable {
            path: input.name(),
            error,
        },
        other => other,
    })?;
    if !starts {
        return Err(CliError::NotBackup(input.name()));
    }
    let mut admin = Connection::open(admin_socket)?;
    let Begun { operation, .. } = match admin.ask(AdminRequest::BeginRestore) {
        Ok(begun) => begun,
        Err(refused @ CliError::Failed(_)) => return Err(refused),
        Err(error) => return Err(CliError::MayHaveBegun(Box::new(error))),
    };
    restore_begun(admin, backup_socket, operation, file, &input.name())
        .map_err(|error| CliError::RestoreFailed(Box::new(error)))
}

/// Carries out the restore `operation` that `admin` began, from the backup
/// `file` named `name`, past its header.
fn restore_begun(
    mut admin: Connection,
    backup_socket: &Path,
    operation: OperationId,
    mut file: Records,
    name: &str,
) -> Result<(), CliError> {
    let not_backup = || CliError::NotBackup(name.to_owned());
    let mut backup = None;
    let mut waiting = Vec::new();
    let mut waiting_bytes = 0;
    let (mut replayed, mut sections) = (0, 0);
    loop {
        match file.next()?.and_then(|record| record.body) {
            Some(record::Body::AuditRecord(audited)) => {
                let bytes = prost::Message::encoded_len(&audited);
                if waiting_bytes + bytes > REPLAY_BYTES {
                    replayed += replay(&mut admin, &mut waiting)?;
                    waiting_bytes = 0;
                }
                waiting.push(Audited::from_record(audited).map_err(CliError::Malformed)?);
                waiting_bytes += bytes;
            }
            Some(record::Body::SectionStart(start)) => {
                replayed += replay(&mut admin, &mut waiting)?;
                let section = Section::from_record(start).map_err(CliError::Malformed)?;
                BackupConnection::held(&mut backup, backup_socket)?
                    .store(operation, section, &mut file)?;
                sections += 1;
            }
            Some(record::Body::Trailer(_)) => break,
            _ => return Err(not_backup()),
        }
    }
    replayed += replay(&mut admin, &mut waiting)?;
    if file.next()?.is_some() {
        return Err(not_backup());
    }
    file.reader.finish()?;
    let Replayed = admin.ask(AdminRequest::EndReplay)?;
    let mut backup = match backup {
        Some(backup) => backup,
        None => BackupConnection::open(backup_socket)?,
    };
    match backup.ask(operation, BackupRequest::FinishRestore, &mut |_| Ok(()))?? {
        BackupAnswer::Finished => {}
        _ => return Err(Failure::Unspecified.into()),
    }
    backup.finish();
    admin.print(&json!({
        "audit_records": replayed,
        "sections": sections,
    }));
    Ok(())
}

/// Replays the audit records `waiting` holds, if any, and returns how many.
fn replay(admin: &mut Connection, waiting: &mut Vec<Audited>) -> Result<usize, CliError> {
    if waiting.is_empty() {
        return Ok(0);
    }
    let records = std::mem::take(waiting);
    let count = records.len();
    let Replayed = admin.ask(AdminRequest::Replay { records })?;
    Ok(count)
}

/// Unarchives the topic named `name` from the archive file `input`, in one
/// pass: the backup server checks each record as it stores it, and the
/// topic is unarchived only once the file ends where it should.
pub(crate) fn unarchive(
    mut admin: Connection,
    backup_socket: &Path,
    name: &str,
    input: &Input,
) -> Result<(), CliError> {
    let begun: Begun = admin.ask(AdminRequest::BeginUnarchiving {
        name: name.to_owned(),
    })?;
    let topic = begun.topic.ok_or(CliError::OtherKind)?;
    let archived = begun.archived_end.ok_or(CliError::OtherKind)?;
    let mut file = Records::new(input.open()?);
    let not_archive = || CliError::NotArchive(input.name());
    if !file.starts_as(Kind::ArchiveFile)? {
        return Err(not_archive());
    }
    let section = match file.next()?.and_then(|record| record.body) {
        Some(record::Body::SectionStart(start)) => {
            Section::from_record(start).map_err(CliError::Malformed)?
        }
        _ => return Err(not_archive()),
    };
    if section.topic != topic || section.end != archived {
        return Err(not_archive());
    }
    let mut backup = BackupConnection::open(backup_socket)?;
    backup.store(begun.operation, section, &mut file)?;
    if !matches!(
        file.next()?.and_then(|record| record.body),
        Some(record::Body::Trailer(_))
    ) || file.next()?.is_some()
    {
        return Err(not_archive());
    }
    file.reader.finish()?;
    backup.finish();
    let unarchived: Topic = admin.ask(AdminRequest::CompleteUnarchiving)?;
    admin.print(&topic_json(&unarchived));
    Ok(())
}

/// A file's records as its reader checks them, read a piece at a time.
pub(crate) struct Records {
    source: Box<dyn Read>,
    pub(crate) reader: Reader,
    piece: Vec<u8>,
}

impl Records {
    /// Bytes read from the file at a time.
    const PIECE: usize = 64 << 10;

    fn new(source: Box<dyn Read>) -> Self {
        Self::reading(source, Reader::new())
    }

    /// Returns the records of `source` as `reader` reads them.
    pub(crate) fn reading(source: Box<dyn Read>, reader: Reader) -> Self {
        Self {
            source,
            reader,
            piece: vec![0; Self::PIECE],
        }
    }

    /// Returns whether the file starts with the header of a file of `kind`.
    fn starts_as(&mut self, kind: Kind) -> Result<bool, CliError> {
        let header = kind.header();
        Ok(self.next()?.is_some_and(|record| record == header))
    }

    /// Returns the next record, or `None` at the end of the file, passing
    /// over a damaged chunk, which only a salvaging reader reports.
    fn next(&mut self) -> Result<Option<Record>, CliError> {
        loop {
            match self.next_event()? {
                Some(FileEvent::Record(record)) => return Ok(Some(*record)),
                Some(FileEvent::Damaged { .. }) => {}
                None => return Ok(None),
            }
        }
    }

    /// Returns the next record or damaged chunk, or `None` at the end of
    /// the file.
    pub(crate) fn next_event(&mut self) -> Result<Option<FileEvent>, CliError> {
        loop {
            if let Some(event) = self.reader.next_event()? {
                return Ok(Some(event));
            }
            let read = match self.source.read(&mut self.piece) {
                Ok(read) => read,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            };
            if read == 0 {
                return Ok(None);
            }
            self.reader.push(&self.piece[..read]);
        }
    }
}

/// Creates `path`, opened read-write, for a file the CLI writes, refusing
/// one already there.
fn create(path: &Path) -> Result<File, CliError> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| CliError::File {
            path: path.display().to_string(),
            error,
        })
}

/// Syncs `file`, created at `path`, and the directory that holds it, since
/// a file's own sync does not make its name durable (fsync(2)).
fn sync(file: &File, path: &Path) -> Result<(), CliError> {
    file.sync_all()?;
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    File::open(dir)?.sync_all()?;
    Ok(())
}

/// Reads the archive file `file`, created at `path`, back from its start,
/// checking every chunk and record and that it holds `section` alone,
/// ending where it should.
fn check_archive_file(mut file: File, path: &Path, section: Section) -> Result<(), CliError> {
    file.rewind()?;
    let mut file = Records::new(Box::new(file));
    let mut fold = Fold::new(End::start(section.topic));
    let mut sections = Vec::new();
    while let Some(record) = file.next()? {
        match record.body {
            Some(record::Body::Entry(entry)) => {
                fold.check(&section::Entry::from_record(entry).map_err(CliError::Malformed)?)?;
            }
            Some(record::Body::SectionStart(start) | record::Body::SectionEnd(start)) => {
                sections.push(Section::from_record(start).map_err(CliError::Malformed)?);
            }
            _ => {}
        }
    }
    file.reader.finish()?;
    if sections != [section, section] || fold.end() != section.end {
        return Err(CliError::Unchecked(path.display().to_string()));
    }
    Ok(())
}

/// Says on standard error how many lost entries the section of `topic`
/// holds, if it holds any.
fn report_lost(topic: TopicId, lost: u64) {
    if lost > 0 {
        eprintln!(
            "taipe-server admin: the section of topic {} holds {lost} lost entries",
            hex::encode(topic.0)
        );
    }
}

/// Asks on the terminal whether to remove the log of the topic `name` now
/// that `file` holds it; anything but yes, or no terminal, is no.
fn confirmed(name: &str, file: &Path) -> Result<bool, CliError> {
    if !rustix::termios::isatty(io::stdin()) {
        return Ok(false);
    }
    eprint!(
        "{} holds topic {name}. Remove the topic's log and archive it? [y/N] ",
        file.display()
    );
    io::stderr().flush()?;
    let mut answer = String::new();
    io::stdin().lock().read_line(&mut answer)?;
    Ok(matches!(answer.trim(), "y" | "yes"))
}

/// A file's writer, with where its chunks go as each is written, so that
/// the CLI holds one chunk at a time.
struct Written<'a> {
    writer: Writer,
    sink: &'a mut dyn Write,
    out: Vec<u8>,
}

impl<'a> Written<'a> {
    fn new(kind: Kind, sink: &'a mut dyn Write) -> Result<Self, CliError> {
        let mut written = Self {
            writer: Writer::new(kind)?,
            sink,
            out: Vec::new(),
        };
        written.drain()?;
        Ok(written)
    }

    fn push(&mut self, record: &Record) -> Result<(), CliError> {
        self.writer.push(record)?;
        self.drain()
    }

    fn finish(&mut self) -> Result<(), CliError> {
        self.writer.finish()?;
        self.drain()
    }

    fn drain(&mut self) -> Result<(), CliError> {
        self.out.clear();
        self.writer.drain_output(&mut self.out);
        self.sink.write_all(&self.out)?;
        Ok(())
    }
}

/// One connection to the backup server, a request at a time.
struct BackupConnection {
    stream: UnixStream,
    client: BackupClient,
    chunk: Vec<u8>,
}

impl BackupConnection {
    /// Bytes of one record the CLI takes at most from the backup server.
    const MAX_RECORD: u64 = taipe_backup::Writer::MAX_RECORD;
    /// How long an archiving waits for the topic's log to stop, and how often
    /// it asks meanwhile.
    const PENDING_END: Duration = Duration::from_secs(60);
    const PENDING_POLL: Duration = Duration::from_millis(100);

    fn open(path: &Path) -> Result<Self, CliError> {
        let stream = UnixStream::connect(path).map_err(|error| CliError::Connect {
            what: "backup",
            path: path.display().to_string(),
            error,
        })?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        Ok(Self {
            stream,
            client: BackupClient::new(Self::MAX_RECORD),
            chunk: vec![0; 1 << 16],
        })
    }

    /// Returns the connection `slot` holds, connecting it to the backup
    /// socket at `path` first if it holds none.
    fn held<'s>(slot: &'s mut Option<Self>, path: &Path) -> Result<&'s mut Self, CliError> {
        Ok(match slot {
            Some(connection) => connection,
            None => slot.insert(Self::open(path)?),
        })
    }

    /// Asks where `topic`'s log ends, returning a failure as the server
    /// answered it.
    fn end(
        &mut self,
        operation: OperationId,
        topic: TopicId,
    ) -> Result<Result<End, Failure>, CliError> {
        let answer = self.ask(operation, BackupRequest::ReadEnd { topic }, &mut |_| Ok(()))?;
        Ok(answer.and_then(|answer| match answer {
            BackupAnswer::End(end) => Ok(end),
            _ => Err(Failure::Unspecified),
        }))
    }

    /// Asks where `topic`'s log ends until it has stopped for the archiving,
    /// at most for [`PENDING_END`](Self::PENDING_END).
    fn pending_end(
        &mut self,
        operation: OperationId,
        topic: TopicId,
        clock: &dyn Clock,
    ) -> Result<End, CliError> {
        let deadline = clock.now() + Self::PENDING_END;
        loop {
            match self.end(operation, topic)? {
                Ok(end) => return Ok(end),
                Err(Failure::EndPending) if clock.now() < deadline => {
                    thread::sleep(Self::PENDING_POLL);
                }
                Err(failure) => return Err(failure.into()),
            }
        }
    }

    /// Writes `section` to `writer`: its start, its entries, read in batches
    /// and checked against the topic chain as they arrive, and its end.
    fn section(
        &mut self,
        operation: OperationId,
        section: Section,
        writer: &mut Written<'_>,
    ) -> Result<(), CliError> {
        writer.push(&Record::from(record::Body::SectionStart(
            section.into_record(),
        )))?;
        let mut fold = Fold::new(End::start(section.topic));
        let mut lost = 0;
        let mut after = Lsn(0);
        while after < section.end.lsn {
            let read = BackupRequest::ReadSection {
                topic: section.topic,
                after,
                upto: section.end.lsn,
            };
            let answer = self.ask(operation, read, &mut |record| {
                if let Some(record::Body::Entry(entry)) = &record.body {
                    let entry =
                        section::Entry::from_record(entry.clone()).map_err(CliError::Record)?;
                    fold.check(&entry)?;
                    lost += u64::from(entry.kept.is_lost());
                }
                writer.push(&record)
            })?;
            let stopped = match answer? {
                BackupAnswer::Read { stopped } if stopped > after => stopped,
                _ => {
                    return Err(CliError::Unchecked(format!(
                        "topic {}",
                        hex::encode(section.topic.0)
                    )));
                }
            };
            after = stopped;
        }
        if fold.end() != section.end {
            return Err(CliError::Unchecked(format!(
                "topic {}",
                hex::encode(section.topic.0)
            )));
        }
        report_lost(section.topic, lost);
        writer.push(&Record::from(record::Body::SectionEnd(
            section.into_record(),
        )))
    }

    /// Stores `section` from `file`'s records up to its end, which the server
    /// answers only once every one is stored.
    fn store(
        &mut self,
        operation: OperationId,
        section: Section,
        file: &mut Records,
    ) -> Result<(), CliError> {
        let id = self
            .client
            .send(operation, BackupRequest::StoreSection { section })?;
        let mut out = Vec::new();
        let mut lost = 0;
        loop {
            let record = file.next()?.ok_or(ReadError::Truncated)?;
            let end = matches!(record.body, Some(record::Body::SectionEnd(_)));
            lost += u64::from(matches!(
                record.body,
                Some(record::Body::Entry(backup::Entry {
                    kept: Some(entry::Kept::Lost(_)),
                    ..
                }))
            ));
            self.client.send_record(&record)?;
            out.clear();
            self.client.drain_output(&mut out);
            self.stream.write_all(&out)?;
            if end {
                break;
            }
        }
        match self.answer_to(id, &mut |_| Ok(()))?? {
            BackupAnswer::Stored => {
                report_lost(section.topic, lost);
                Ok(())
            }
            _ => Err(Failure::Unspecified.into()),
        }
    }

    /// Sends `request` and returns its answer, handing each record before it
    /// to `record`.
    fn ask(
        &mut self,
        operation: OperationId,
        request: BackupRequest,
        record: &mut dyn FnMut(Record) -> Result<(), CliError>,
    ) -> Result<Result<BackupAnswer, Failure>, CliError> {
        let id = self.client.send(operation, request)?;
        let mut out = Vec::new();
        self.client.drain_output(&mut out);
        self.stream.write_all(&out)?;
        self.answer_to(id, record)
    }

    /// Returns the answer to the request numbered `id`, handing each record
    /// before it to `record`.
    fn answer_to(
        &mut self,
        id: u64,
        record: &mut dyn FnMut(Record) -> Result<(), CliError>,
    ) -> Result<Result<BackupAnswer, Failure>, CliError> {
        loop {
            match self.next()? {
                Event::Record { record: read, .. } => record(read)?,
                Event::Answer {
                    id: answered,
                    answer,
                } if answered == id => return Ok(answer),
                Event::Answer { .. } => {}
                Event::End(reason) => return Err(CliError::Ended(reason)),
            }
        }
    }

    fn next(&mut self) -> Result<Event, CliError> {
        loop {
            if let Some(event) = self.client.next_event()? {
                return Ok(event);
            }
            let read = self.stream.read(&mut self.chunk)?;
            if read == 0 {
                self.client.eof()?;
                return Err(CliError::Ended(taipe_wire::admin::Reason::Unspecified));
            }
            self.client.push(&self.chunk[..read]);
        }
    }

    /// Ends the connection; once a file is written, how it ends changes
    /// nothing.
    fn finish(mut self) {
        self.client.finish();
        let mut out = Vec::new();
        self.client.drain_output(&mut out);
        let _ = self.stream.write_all(&out);
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixListener;

    use tempfile::TempDir;

    use super::*;

    #[test]
    fn a_begin_whose_answer_is_lost_is_reported_as_one_that_may_have_begun() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("backup");
        let mut writer = Writer::new(Kind::Backup).unwrap();
        writer.finish().unwrap();
        let mut bytes = Vec::new();
        writer.drain_output(&mut bytes);
        std::fs::write(&file, bytes).unwrap();
        let admin_socket = dir.path().join("admin.sock");
        let listener = UnixListener::bind(&admin_socket).unwrap();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0; 1 << 10]);
        });

        let restored = restore(
            &admin_socket,
            &dir.path().join("backup.sock"),
            &Input::File(file),
        );
        assert!(
            matches!(restored, Err(CliError::MayHaveBegun(_))),
            "{restored:?}"
        );
    }
}
