//! The admin CLI: `taipe-server admin …`, which runs on the server host and
//! talks to the admin server over its Unix socket.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::ExitCode;
use std::slice;
use std::time::Duration;

use argh::FromArgs;
use hex::FromHex;
use serde_json::{Value, json};
use taipe_backup::{ReadError, WriteError};
use taipe_core::log::section::RestoreError;
use taipe_core::log::{End, TopicId};
use taipe_core::registry::{Audited, Capabilities, Change, Identity, PublicKey, Topic, TopicState};
use taipe_wire::admin::{
    AdminAnswer, AdminClient, AdminRequest, Event, Failure, Issued, Listed, Reason, SendError,
    Violation,
};

use crate::backup_cli::{self, Input, Output};

/// How long the CLI waits for a server's answer.
pub(crate) const TIMEOUT: Duration = Duration::from_secs(60);

/// Manages topics and identities through the admin server, on its host, and
/// prints the outcome as JSON.
#[derive(FromArgs)]
#[argh(subcommand, name = "admin")]
pub struct AdminArgs {
    /// the admin socket, /run/taipe/admin.sock unless given
    #[argh(option, default = "PathBuf::from(\"/run/taipe/admin.sock\")")]
    socket: PathBuf,
    /// the backup socket, /run/taipe/backup.sock unless given
    #[argh(option, default = "PathBuf::from(\"/run/taipe/backup.sock\")")]
    backup_socket: PathBuf,
    #[argh(subcommand)]
    command: AdminCommand,
}

#[derive(FromArgs)]
#[argh(subcommand)]
enum AdminCommand {
    Topic(TopicArgs),
    Identity(IdentityArgs),
    Audit(AuditArgs),
    Backup(BackupArgs),
    Restore(RestoreArgs),
}

/// Writes a backup of the registry and every live topic's log to a file, or
/// to standard output for `-- -`.
#[derive(FromArgs)]
#[argh(subcommand, name = "backup")]
struct BackupArgs {
    /// the file, which must not exist yet, or - for standard output, given
    /// after --
    #[argh(positional)]
    file: PathBuf,
}

/// Restores a backup into a server in restore mode, whose data directory
/// was empty: the registry and the audit log, then every live topic's log.
#[derive(FromArgs)]
#[argh(subcommand, name = "restore")]
struct RestoreArgs {
    /// the backup, or - after -- for standard input
    #[argh(positional)]
    file: PathBuf,
}

/// Creates, renames, deletes and lists topics.
#[derive(FromArgs)]
#[argh(subcommand, name = "topic")]
struct TopicArgs {
    #[argh(subcommand)]
    command: TopicCommand,
}

#[derive(FromArgs)]
#[argh(subcommand)]
enum TopicCommand {
    Create(TopicCreate),
    Rename(TopicRename),
    Delete(TopicDelete),
    List(TopicList),
    Archive(TopicArchive),
    Unarchive(TopicUnarchive),
}

/// Writes a topic's log to an archive file and, once it is read back and
/// the removal confirmed, archives the topic: its log and index are removed
/// and every access to it denied.
#[derive(FromArgs)]
#[argh(subcommand, name = "archive")]
struct TopicArchive {
    #[argh(positional)]
    name: String,
    /// the archive file, which must not exist yet
    #[argh(positional)]
    file: PathBuf,
    /// remove the log without asking
    #[argh(switch)]
    yes: bool,
}

/// Stores the log an archive file holds and unarchives the topic: it is
/// live again, with every entry and head it was archived with.
#[derive(FromArgs)]
#[argh(subcommand, name = "unarchive")]
struct TopicUnarchive {
    #[argh(positional)]
    name: String,
    /// the archive file, or - after -- for standard input
    #[argh(positional)]
    file: PathBuf,
}

/// Creates a topic.
#[derive(FromArgs)]
#[argh(subcommand, name = "create")]
struct TopicCreate {
    #[argh(positional)]
    name: String,
}

/// Renames a topic.
#[derive(FromArgs)]
#[argh(subcommand, name = "rename")]
struct TopicRename {
    #[argh(positional)]
    name: String,
    #[argh(positional)]
    new_name: String,
}

/// Deletes a topic: its log and index are removed, its identities refused.
#[derive(FromArgs)]
#[argh(subcommand, name = "delete")]
struct TopicDelete {
    #[argh(positional)]
    name: String,
}

/// Lists every topic, deleted ones included.
#[derive(FromArgs)]
#[argh(subcommand, name = "list")]
struct TopicList {}

/// Issues, grants, changes, revokes and lists identities.
#[derive(FromArgs)]
#[argh(subcommand, name = "identity")]
struct IdentityArgs {
    #[argh(subcommand)]
    command: IdentityCommand,
}

#[derive(FromArgs)]
#[argh(subcommand)]
enum IdentityCommand {
    Issue(IdentityIssue),
    Grant(IdentityGrant),
    Caps(IdentityCaps),
    Revoke(IdentityRevoke),
    List(IdentityList),
}

/// Makes an identity and its key pair, and prints its credential: the
/// private key, held nowhere else, and the server's public key.
#[derive(FromArgs)]
#[argh(subcommand, name = "issue")]
struct IdentityIssue {
    #[argh(positional)]
    name: String,
    /// capabilities, comma-separated: read, search, write, admin
    #[argh(option)]
    caps: Capabilities,
    /// the topic it reads, searches or writes
    #[argh(option)]
    topic: Option<String>,
}

/// Makes an identity holding a public key made on the client host.
#[derive(FromArgs)]
#[argh(subcommand, name = "grant")]
struct IdentityGrant {
    #[argh(positional)]
    name: String,
    /// its X25519 public key, 64 hex digits
    #[argh(option, from_str_fn(public_key))]
    key: PublicKey,
    /// capabilities, comma-separated: read, search, write, admin
    #[argh(option)]
    caps: Capabilities,
    /// the topic it reads, searches or writes
    #[argh(option)]
    topic: Option<String>,
}

/// Sets an identity's capabilities.
#[derive(FromArgs)]
#[argh(subcommand, name = "caps")]
struct IdentityCaps {
    #[argh(positional)]
    name: String,
    /// capabilities, comma-separated: read, search, write, admin
    #[argh(option)]
    caps: Capabilities,
}

/// Revokes an identity for good.
#[derive(FromArgs)]
#[argh(subcommand, name = "revoke")]
struct IdentityRevoke {
    #[argh(positional)]
    name: String,
}

/// Lists every identity, revoked ones included.
#[derive(FromArgs)]
#[argh(subcommand, name = "list")]
struct IdentityList {}

/// Prints the audit log of changes, oldest first.
#[derive(FromArgs)]
#[argh(subcommand, name = "audit")]
struct AuditArgs {
    /// print only the records after this one
    #[argh(option, default = "0")]
    after: u64,
}

fn public_key(hex: &str) -> Result<PublicKey, String> {
    PublicKey::from_hex(hex).map_err(|error| format!("a public key is 64 hex digits: {error}"))
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum CliError {
    #[error("cannot reach the {what} server at {path}: {error}")]
    Connect {
        what: &'static str,
        path: String,
        error: io::Error,
    },
    #[error("cannot write {path}: {error}")]
    File { path: String, error: io::Error },
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("the admin server broke the protocol: {0}")]
    Protocol(#[from] taipe_wire::admin::Error),
    #[error("cannot send the request: {0}")]
    Send(#[from] SendError),
    #[error("the admin server answered with another kind of answer")]
    OtherKind,
    #[error("the admin server ended the connection: {0}")]
    Ended(Reason),
    #[error(transparent)]
    Failed(#[from] Failure),
    #[error("the backup server refused: {0}")]
    Backup(#[from] taipe_wire::backup::Failure),
    #[error("the backup server sent a malformed record: {0}")]
    Record(Violation),
    #[error("the file holds a malformed record: {0}")]
    Malformed(Violation),
    #[error("cannot write the file: {0}")]
    Write(#[from] WriteError),
    #[error("cannot read the file: {0}")]
    Read(#[from] ReadError),
    #[error("an entry does not follow the one before it: {0}")]
    Entry(#[from] RestoreError),
    #[error("{0} does not end where its log does")]
    Unchecked(String),
    #[error("{0} is not an archive file of the topic")]
    NotArchive(String),
    #[error("{0} is not a backup")]
    NotBackup(String),
    #[error("the removal was not confirmed: the topic is live, and the file archives nothing")]
    Declined,
}

impl AdminArgs {
    /// Carries out the command and prints its outcome.
    pub fn run(self) -> ExitCode {
        match self.carry_out() {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("taipe-server admin: {error}");
                ExitCode::FAILURE
            }
        }
    }

    fn carry_out(self) -> Result<(), CliError> {
        let mut admin = Connection::open(&self.socket)?;
        let printed = match self.command {
            AdminCommand::Backup(backup) => {
                return backup_cli::backup(admin, &self.backup_socket, &Output::of(backup.file));
            }
            AdminCommand::Restore(restore) => {
                return backup_cli::restore(admin, &self.backup_socket, &Input::of(restore.file));
            }
            AdminCommand::Topic(TopicArgs {
                command: TopicCommand::Archive(archive),
            }) => {
                return backup_cli::archive(
                    admin,
                    &self.backup_socket,
                    &archive.name,
                    &archive.file,
                    archive.yes,
                );
            }
            AdminCommand::Topic(TopicArgs {
                command: TopicCommand::Unarchive(unarchive),
            }) => {
                return backup_cli::unarchive(
                    admin,
                    &self.backup_socket,
                    &unarchive.name,
                    &Input::of(unarchive.file),
                );
            }
            AdminCommand::Topic(topic) => {
                let request = match topic.command {
                    TopicCommand::Create(create) => AdminRequest::CreateTopic { name: create.name },
                    TopicCommand::Rename(rename) => AdminRequest::RenameTopic {
                        name: rename.name,
                        new_name: rename.new_name,
                    },
                    TopicCommand::Delete(delete) => AdminRequest::DeleteTopic { name: delete.name },
                    TopicCommand::List(TopicList {}) => {
                        let topics = admin.all_topics()?;
                        admin.print(&Value::Array(topics.iter().map(topic_json).collect()));
                        return Ok(());
                    }
                    TopicCommand::Archive(_) | TopicCommand::Unarchive(_) => {
                        unreachable!("carried out above")
                    }
                };
                topic_json(&admin.ask(request)?)
            }
            AdminCommand::Identity(identity) => {
                let request = match identity.command {
                    IdentityCommand::Issue(issue) => {
                        let issued: Issued = admin.ask(AdminRequest::IssueIdentity {
                            name: issue.name,
                            capabilities: issue.caps,
                            topic: issue.topic,
                        })?;
                        let names = admin.topic_names(slice::from_ref(&issued.identity));
                        admin.print(&issued_json(&issued, &names));
                        return Ok(());
                    }
                    IdentityCommand::Grant(grant) => AdminRequest::GrantIdentity {
                        name: grant.name,
                        key: grant.key,
                        capabilities: grant.caps,
                        topic: grant.topic,
                    },
                    IdentityCommand::Caps(caps) => AdminRequest::SetCapabilities {
                        name: caps.name,
                        capabilities: caps.caps,
                    },
                    IdentityCommand::Revoke(revoke) => {
                        AdminRequest::RevokeIdentity { name: revoke.name }
                    }
                    IdentityCommand::List(IdentityList {}) => {
                        let identities =
                            admin.all(|last: Option<&Identity>| AdminRequest::ListIdentities {
                                after: last.map(|identity| identity.id),
                            })?;
                        let names = admin.topic_names(&identities);
                        let listed = identities
                            .iter()
                            .map(|identity| identity_json(identity, &names))
                            .collect();
                        admin.print(&Value::Array(listed));
                        return Ok(());
                    }
                };
                let changed: Identity = admin.ask(request)?;
                let names = admin.topic_names(slice::from_ref(&changed));
                identity_json(&changed, &names)
            }
            AdminCommand::Audit(audit) => {
                let records = admin.all(|last: Option<&Audited>| AdminRequest::ReadAudit {
                    after: last.map_or(audit.after, |record| record.seq),
                })?;
                Value::Array(records.iter().map(audited_json).collect())
            }
        };
        admin.print(&printed);
        Ok(())
    }
}

/// One connection to the admin server, a request at a time.
pub(crate) struct Connection {
    stream: UnixStream,
    client: AdminClient,
    chunk: Vec<u8>,
}

impl Connection {
    fn open(path: &std::path::Path) -> Result<Self, CliError> {
        let stream = UnixStream::connect(path).map_err(|error| CliError::Connect {
            what: "admin",
            path: path.display().to_string(),
            error,
        })?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        Ok(Self {
            stream,
            client: AdminClient::new(),
            chunk: vec![0; 1 << 16],
        })
    }

    /// Sends `request` and returns its answer, of the kind it asks for.
    pub(crate) fn ask<T>(&mut self, request: AdminRequest) -> Result<T, CliError>
    where
        T: TryFrom<AdminAnswer, Error = AdminAnswer>,
    {
        let id = self.client.send(request)?;
        if let Err(error) = self.flush() {
            return Err(self.ended_first(error));
        }
        loop {
            match self.next()? {
                Event::Answer {
                    id: answered,
                    answer,
                } if answered == id => {
                    return T::try_from(answer?).map_err(|_| CliError::OtherKind);
                }
                Event::Answer { .. } => {}
                Event::End(reason) => return Err(CliError::Ended(reason)),
            }
        }
    }

    /// Returns every item of a list, asking for each page with the request
    /// `page` makes from the last item before it.
    pub(crate) fn all<T>(
        &mut self,
        page: impl Fn(Option<&T>) -> AdminRequest,
    ) -> Result<Vec<T>, CliError>
    where
        Listed<T>: TryFrom<AdminAnswer, Error = AdminAnswer>,
    {
        let mut all = Vec::new();
        loop {
            let Listed { items, more } = self.ask(page(all.last()))?;
            all.extend(items);
            if !more {
                return Ok(all);
            }
        }
    }

    /// Prints `answer` and ends the connection. Once printed, the answer
    /// stands: a change it reports is made, and a credential it holds is the
    /// only copy, so a connection that ends badly is only warned of.
    pub(crate) fn print(self, answer: &Value) {
        println!("{answer}");
        self.end();
    }

    /// Ends the connection, and with it any operation it holds; what the
    /// command did stands however it ends.
    pub(crate) fn end(self) {
        if let Err(error) = self.finish() {
            eprintln!("taipe-server admin: the answer stands, but {error}");
        }
    }

    fn finish(mut self) -> Result<(), CliError> {
        self.client.finish();
        self.flush()?;
        loop {
            match self.next()? {
                Event::End(Reason::Done) => return Ok(()),
                Event::End(reason) => return Err(CliError::Ended(reason)),
                Event::Answer { .. } => {}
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
                return Err(CliError::Ended(Reason::Unspecified));
            }
            self.client.push(&self.chunk[..read]);
        }
    }

    /// Returns why the server ended the connection, if it said so before
    /// `error` cut sending off, as a server busy with another connection
    /// does at once; else `error`.
    fn ended_first(&mut self, error: CliError) -> CliError {
        loop {
            match self.next() {
                Ok(Event::End(reason)) => return CliError::Ended(reason),
                Ok(Event::Answer { .. }) => {}
                Err(_) => return error,
            }
        }
    }

    fn flush(&mut self) -> Result<(), CliError> {
        let mut out = Vec::new();
        self.client.drain_output(&mut out);
        self.stream.write_all(&out)?;
        Ok(())
    }

    pub(crate) fn all_topics(&mut self) -> Result<Vec<Topic>, CliError> {
        self.all(|last: Option<&Topic>| AdminRequest::ListTopics {
            after: last.map(|topic| topic.id),
        })
    }

    /// Returns the names of the topics `identities` hold, by id, asking for
    /// them only if one holds a topic. They name the answer to a request
    /// already carried out, so failing to ask is only warned of.
    fn topic_names(&mut self, identities: &[Identity]) -> HashMap<TopicId, String> {
        if identities.iter().all(|identity| identity.topic.is_none()) {
            return HashMap::new();
        }
        match self.all_topics() {
            Ok(topics) => topics
                .into_iter()
                .map(|topic| (topic.id, topic.name))
                .collect(),
            Err(error) => {
                eprintln!("taipe-server admin: cannot name the topics: {error}");
                HashMap::new()
            }
        }
    }
}

/// Returns the credential `issue` prints: the private key, held nowhere
/// else, and the server's public key, which the client pins.
fn issued_json(issued: &Issued, topics: &HashMap<TopicId, String>) -> Value {
    json!({
        "identity": identity_json(&issued.identity, topics),
        "private_key": hex::encode(issued.private_key.as_slice()),
        "server_key": hex::encode(issued.server_key),
    })
}

fn caps_json(capabilities: Capabilities) -> Value {
    json!({
        "read": capabilities.read,
        "search": capabilities.search,
        "write": capabilities.write,
        "admin": capabilities.admin,
    })
}

pub(crate) fn topic_json(topic: &Topic) -> Value {
    let mut json = json!({ "id": hex::encode(topic.id.0), "name": topic.name });
    json["state"] = match topic.state {
        TopicState::Live => json!("live"),
        TopicState::Archived(end) => {
            json["end"] = end_json(end);
            json!("archived")
        }
        TopicState::Deleted => json!("deleted"),
    };
    json
}

pub(crate) fn end_json(end: End) -> Value {
    json!({ "lsn": end.lsn.0, "topic_chain": hex::encode(end.topic_chain.as_bytes()) })
}

fn identity_json(identity: &Identity, topics: &HashMap<TopicId, String>) -> Value {
    json!({
        "id": hex::encode(identity.id.0),
        "name": identity.name,
        "public_key": hex::encode(identity.key.0),
        "capabilities": caps_json(identity.capabilities),
        "topic": identity.topic.map(|topic| hex::encode(topic.0)),
        "topic_name": identity.topic.and_then(|topic| topics.get(&topic)),
        "revoked": identity.revoked,
    })
}

pub(crate) fn audited_json(record: &Audited) -> Value {
    let change = match &record.change {
        Change::CreateTopic { id, name } => {
            json!({ "kind": "create_topic", "topic": hex::encode(id.0), "name": name })
        }
        Change::RenameTopic { id, name } => {
            json!({ "kind": "rename_topic", "topic": hex::encode(id.0), "name": name })
        }
        Change::DeleteTopic { id } => json!({ "kind": "delete_topic", "topic": hex::encode(id.0) }),
        Change::ArchiveTopic { id, end } => json!({
            "kind": "archive_topic",
            "topic": hex::encode(id.0),
            "end": end_json(*end),
        }),
        Change::UnarchiveTopic { id } => {
            json!({ "kind": "unarchive_topic", "topic": hex::encode(id.0) })
        }
        Change::AddIdentity {
            id,
            name,
            key,
            capabilities,
            topic,
        } => json!({
            "kind": "add_identity",
            "identity": hex::encode(id.0),
            "name": name,
            "public_key": hex::encode(key.0),
            "capabilities": caps_json(*capabilities),
            "topic": topic.map(|topic| hex::encode(topic.0)),
        }),
        Change::SetCapabilities { id, capabilities } => json!({
            "kind": "set_capabilities",
            "identity": hex::encode(id.0),
            "capabilities": caps_json(*capabilities),
        }),
        Change::RevokeIdentity { id } => {
            json!({ "kind": "revoke_identity", "identity": hex::encode(id.0) })
        }
    };
    let at = jiff::Timestamp::from_millisecond(record.at.0)
        .ok()
        .map(|at| at.to_string());
    json!({
        "seq": record.seq,
        "at": at,
        "at_ms": record.at.0,
        "uid": record.uid,
        "change": change,
    })
}
