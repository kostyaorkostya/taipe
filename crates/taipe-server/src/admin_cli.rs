//! The admin CLI: `taipe-server admin …`, which runs on the server host and
//! talks to the admin server over its Unix socket.

use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use argh::FromArgs;
use hex::FromHex;
use serde_json::{Value, json};
use taipe_backup::{ReadError, WriteError};
use taipe_core::clock::Clock;
use taipe_core::index::Timestamp;
use taipe_core::log::section::RestoreError;
use taipe_core::log::{End, IdentityId, TopicId};
use taipe_core::registry::{Audited, Capabilities, Change, Identity, PublicKey, Topic, TopicState};
use taipe_wire::admin::{
    AdminAnswer, AdminClient, AdminRequest, Event, Failure, Granted, Issued, Listed, Reason,
    SendError, Violation,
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

/// Deletes a topic: its log and index are removed and every access to it
/// denied. No identity is revoked.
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

/// Issues, grants, allows, disallows, revokes and lists identities.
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
    Allow(IdentityAllow),
    Disallow(IdentityDisallow),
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
    /// the topic it writes; it then holds nothing else
    #[argh(option)]
    write: Option<String>,
    /// a topic it is allowed and its capabilities, comma-separated, as
    /// <topic>=read,search; repeated for each topic
    #[argh(option, from_str_fn(first_allowance))]
    allow: Vec<(String, Capabilities)>,
    /// let it list the topics it is allowed
    #[argh(switch)]
    list: bool,
    /// revoke the live identity of the name, if there is one, as the new
    /// one is added
    #[argh(switch)]
    replace: bool,
}

/// Makes an identity holding a public key made on the client host, and
/// prints it with the server's public key.
#[derive(FromArgs)]
#[argh(subcommand, name = "grant")]
struct IdentityGrant {
    #[argh(positional)]
    name: String,
    /// its X25519 public key, 64 hex digits
    #[argh(option, from_str_fn(public_key))]
    key: PublicKey,
    /// the topic it writes; it then holds nothing else
    #[argh(option)]
    write: Option<String>,
    /// a topic it is allowed and its capabilities, comma-separated, as
    /// <topic>=read,search; repeated for each topic
    #[argh(option, from_str_fn(first_allowance))]
    allow: Vec<(String, Capabilities)>,
    /// let it list the topics it is allowed
    #[argh(switch)]
    list: bool,
    /// revoke the live identity of the name, if there is one, as the new
    /// one is added
    #[argh(switch)]
    replace: bool,
}

/// Sets an identity's capabilities on a topic, comma-separated, as in
/// `allow agent work read,search`, or with --list lets it list the topics
/// it is allowed.
#[derive(FromArgs)]
#[argh(subcommand, name = "allow")]
struct IdentityAllow {
    #[argh(positional)]
    name: String,
    /// the topic, then its capabilities
    #[argh(positional, arg_name = "topic capabilities")]
    allowance: Vec<String>,
    /// give it `list` rather than a topic
    #[argh(switch)]
    list: bool,
}

/// Removes an identity's allowance of a topic, or with --list takes `list`.
#[derive(FromArgs)]
#[argh(subcommand, name = "disallow")]
struct IdentityDisallow {
    #[argh(positional)]
    name: String,
    #[argh(positional)]
    topic: Option<String>,
    /// take `list` rather than a topic
    #[argh(switch)]
    list: bool,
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

/// Parses `<topic>=<capabilities>`, split at the last `=`, as a capability
/// list holds none.
fn first_allowance(value: &str) -> Result<(String, Capabilities), String> {
    let (topic, capabilities) = value
        .rsplit_once('=')
        .ok_or("an allowance is <topic>=<capabilities>")?;
    let capabilities = capabilities.parse().map_err(|error| format!("{error}"))?;
    Ok((topic.to_owned(), capabilities))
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
    #[error("cannot open {path}: {error}")]
    Open { path: String, error: io::Error },
    #[error("cannot read {path}: {error}")]
    Unreadable { path: String, error: io::Error },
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
    #[error("the restore failed after it began: {0}")]
    RestoreFailed(Box<CliError>),
    #[error("the restore may have begun: {0}")]
    MayHaveBegun(Box<CliError>),
    #[error("the removal was not confirmed: the topic is live, and the file archives nothing")]
    Declined,
    #[error("name a topic and its capabilities, or give --list, not both")]
    AllowForm,
    #[error("a topic's name is not empty")]
    EmptyTopic,
    #[error("a topic is allowed once in one command")]
    TopicTwice,
    #[error(transparent)]
    Capability(#[from] taipe_core::registry::UnknownCapability),
    #[error("name a topic, or give --list, not both")]
    DisallowForm,
}

impl AdminArgs {
    /// Carries out the command and prints its outcome.
    pub fn run(self, clock: &dyn Clock) -> ExitCode {
        match self.carry_out(clock) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("taipe-server admin: {error}");
                ExitCode::FAILURE
            }
        }
    }

    fn carry_out(self, clock: &dyn Clock) -> Result<(), CliError> {
        let open = || Connection::open(&self.socket);
        let (admin, printed) = match self.command {
            AdminCommand::Backup(backup) => {
                return backup_cli::backup(open()?, &self.backup_socket, &Output::of(backup.file));
            }
            AdminCommand::Restore(restore) => {
                return backup_cli::restore(
                    &self.socket,
                    &self.backup_socket,
                    &Input::of(restore.file),
                );
            }
            AdminCommand::Topic(TopicArgs {
                command: TopicCommand::Archive(TopicArchive { name, file, yes }),
            }) => {
                return backup_cli::archive(open()?, &self.backup_socket, &name, &file, yes, clock);
            }
            AdminCommand::Topic(TopicArgs {
                command: TopicCommand::Unarchive(unarchive),
            }) => {
                return backup_cli::unarchive(
                    open()?,
                    &self.backup_socket,
                    &unarchive.name,
                    &Input::of(unarchive.file),
                );
            }
            AdminCommand::Identity(identity) => return identity.command.carry_out(&self.socket),
            AdminCommand::Topic(topic) => {
                let mut admin = open()?;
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
                let printed = topic_json(&admin.ask(request)?);
                (admin, printed)
            }
            AdminCommand::Audit(audit) => {
                let mut admin = open()?;
                let records = admin.all(|last: Option<&Audited>| AdminRequest::ReadAudit {
                    after: last.map_or(audit.after, |record| record.seq),
                })?;
                let printed = Value::Array(records.iter().map(audited_json).collect());
                (admin, printed)
            }
        };
        admin.print(&printed);
        Ok(())
    }
}

impl IdentityCommand {
    /// Carries out the command through the admin socket at `socket`, once
    /// its arguments are checked, and prints its outcome.
    fn carry_out(self, socket: &Path) -> Result<(), CliError> {
        let request = self.request()?;
        let admin = Connection::open(socket)?;
        match request {
            AdminRequest::ListIdentities { .. } => Self::list(admin),
            AdminRequest::IssueIdentity { ref allowances, .. }
            | AdminRequest::GrantIdentity { ref allowances, .. } => {
                let given = allowances.clone();
                Self::add(admin, request, &given)
            }
            request => Self::change(admin, request),
        }
    }

    /// Prints every identity with its allowances.
    fn list(mut admin: Connection) -> Result<(), CliError> {
        let mut identities = admin.all(|last: Option<&Identity>| AdminRequest::ListIdentities {
            after: last.map(|identity| identity.id),
        })?;
        for identity in &mut identities {
            identity.allowances = admin.allowances(identity.id)?;
        }
        let names = admin.topic_names(
            identities
                .iter()
                .any(|identity| identity.write_topic.is_some() || !identity.allowances.is_empty()),
        );
        let listed = identities
            .iter()
            .map(|identity| {
                identity_json(identity, &held_json(&identity.allowances, &names), &names)
            })
            .collect();
        admin.print(&Value::Array(listed));
        Ok(())
    }

    /// Adds an identity with `request`, an issue or a grant, and prints it
    /// with the allowances it was `given`, each topic's id that of the topic
    /// not deleted of its name, as the admin server resolves it, and the
    /// server's public key, with an issued identity's private key.
    fn add(
        mut admin: Connection,
        request: AdminRequest,
        given: &BTreeMap<String, Capabilities>,
    ) -> Result<(), CliError> {
        let added = if matches!(request, AdminRequest::IssueIdentity { .. }) {
            Added::Issued(admin.ask(request)?)
        } else {
            Added::Granted(admin.ask(request)?)
        };
        let identity = match &added {
            Added::Issued(issued) => &issued.identity,
            Added::Granted(granted) => &granted.identity,
        };
        let topics = admin.topics(identity.write_topic.is_some() || !given.is_empty());
        let allowances = allowances_json(given.iter().map(|(name, capabilities)| {
            let id = topics
                .iter()
                .find(|topic| !topic.is_deleted() && topic.name == *name)
                .map(|topic| topic.id);
            (id, Some(name.clone()), *capabilities)
        }));
        let names = topics
            .into_iter()
            .map(|topic| (topic.id, topic.name))
            .collect();
        let printed = identity_json(identity, &allowances, &names);
        admin.print(&match &added {
            Added::Issued(issued) => issued_json(issued, &printed),
            Added::Granted(granted) => granted_json(granted, &printed),
        });
        Ok(())
    }

    /// Makes the change `request` asks of an identity, and prints the
    /// identity with its allowances, null if they cannot be listed.
    fn change(mut admin: Connection, request: AdminRequest) -> Result<(), CliError> {
        let identity: Identity = admin.ask(request)?;
        let held = admin
            .allowances(identity.id)
            .map_err(|error| eprintln!("taipe-server admin: cannot list the allowances: {error}"))
            .ok();
        let names = admin.topic_names(
            identity.write_topic.is_some() || held.as_ref().is_none_or(|held| !held.is_empty()),
        );
        let allowances = held.map_or(Value::Null, |held| held_json(&held, &names));
        admin.print(&identity_json(&identity, &allowances, &names));
        Ok(())
    }

    /// Returns the request the command makes, once its arguments are
    /// checked. For a list it returns the request of the first page, which
    /// only marks the list for [`Self::carry_out`]: [`Self::list`] asks for
    /// every page itself.
    ///
    /// # Errors
    ///
    /// Returns [`CliError`] for a topic named empty or twice, and for an
    /// allow or a disallow naming both a topic and `--list`, or neither.
    fn request(self) -> Result<AdminRequest, CliError> {
        Ok(match self {
            Self::Issue(issue) => AdminRequest::IssueIdentity {
                name: issue.name,
                write_topic: issue.write.map(Self::topic).transpose()?,
                allowances: Self::first_allowances(issue.allow)?,
                list: issue.list,
                replace: issue.replace,
            },
            Self::Grant(grant) => AdminRequest::GrantIdentity {
                name: grant.name,
                key: grant.key,
                write_topic: grant.write.map(Self::topic).transpose()?,
                allowances: Self::first_allowances(grant.allow)?,
                list: grant.list,
                replace: grant.replace,
            },
            Self::Allow(allow) => AdminRequest::Allow {
                name: allow.name,
                allowance: match (<[String; 2]>::try_from(allow.allowance), allow.list) {
                    (Ok([topic, caps]), false) => Some((Self::topic(topic)?, caps.parse()?)),
                    (Err(none), true) if none.is_empty() => None,
                    _ => return Err(CliError::AllowForm),
                },
            },
            Self::Disallow(disallow) => AdminRequest::Disallow {
                name: disallow.name,
                topic: match (disallow.topic, disallow.list) {
                    (Some(topic), false) => Some(Self::topic(topic)?),
                    (None, true) => None,
                    _ => return Err(CliError::DisallowForm),
                },
            },
            Self::Revoke(revoke) => AdminRequest::RevokeIdentity { name: revoke.name },
            Self::List(IdentityList {}) => AdminRequest::ListIdentities { after: None },
        })
    }

    /// Returns `name`, which an empty name would send as no topic.
    fn topic(name: String) -> Result<String, CliError> {
        if name.is_empty() {
            return Err(CliError::EmptyTopic);
        }
        Ok(name)
    }

    fn first_allowances(
        given: Vec<(String, Capabilities)>,
    ) -> Result<BTreeMap<String, Capabilities>, CliError> {
        let mut allowances = BTreeMap::new();
        for (topic, capabilities) in given {
            if allowances
                .insert(Self::topic(topic)?, capabilities)
                .is_some()
            {
                return Err(CliError::TopicTwice);
            }
        }
        Ok(allowances)
    }
}

/// The answer to an issue or a grant.
enum Added {
    Issued(Issued),
    Granted(Granted),
}

/// One connection to the admin server, a request at a time.
pub(crate) struct Connection {
    stream: UnixStream,
    client: AdminClient,
    chunk: Vec<u8>,
}

impl Connection {
    pub(crate) fn open(path: &Path) -> Result<Self, CliError> {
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

    /// Returns the allowances of identity `id`, which answers leave out.
    fn allowances(&mut self, id: IdentityId) -> Result<BTreeMap<TopicId, Capabilities>, CliError> {
        let allowances =
            self.all(
                |last: Option<&(TopicId, Capabilities)>| AdminRequest::ListAllowances {
                    identity: id,
                    after: last.map(|(topic, _)| *topic),
                },
            )?;
        Ok(allowances.into_iter().collect())
    }

    /// Returns the names of the topics, by id, asking for them only if
    /// `needed`. They name the answer to a request already carried out, so
    /// failing to ask is only warned of.
    fn topic_names(&mut self, needed: bool) -> HashMap<TopicId, String> {
        self.topics(needed)
            .into_iter()
            .map(|topic| (topic.id, topic.name))
            .collect()
    }

    /// Returns every topic, deleted ones included, asking only if `needed`,
    /// and warning of a failure to ask, as [`Self::topic_names`] does.
    fn topics(&mut self, needed: bool) -> Vec<Topic> {
        if !needed {
            return Vec::new();
        }
        self.all_topics().unwrap_or_else(|error| {
            eprintln!("taipe-server admin: cannot name the topics: {error}");
            Vec::new()
        })
    }
}

/// Returns the credential `issue` prints: the private key, held nowhere
/// else, and the server's public key, which the client pins.
fn issued_json(issued: &Issued, identity: &Value) -> Value {
    json!({
        "identity": identity,
        "private_key": hex::encode(issued.private_key.as_slice()),
        "server_key": hex::encode(issued.server_key),
    })
}

/// Returns what `grant` prints: the identity and the server's public key,
/// which credentials the admin server issues pin.
fn granted_json(granted: &Granted, identity: &Value) -> Value {
    json!({
        "identity": identity,
        "server_key": hex::encode(granted.server_key),
    })
}

fn caps_json(capabilities: Capabilities) -> Value {
    json!({
        "read": capabilities.read,
        "search": capabilities.search,
    })
}

pub(crate) fn topic_json(topic: &Topic) -> Value {
    let mut json = json!({ "id": hex::encode(topic.id.0), "name": topic.name });
    json["state"] = match topic.state {
        TopicState::Live { .. } => json!("live"),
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

/// Returns `at` as printed, null if no date holds it.
pub(crate) fn time_json(at: Timestamp) -> Value {
    jiff::Timestamp::from_millisecond(at.0)
        .ok()
        .map(|at| at.to_string())
        .into()
}

/// Returns allowances as printed, each its topic's id, its name and its
/// capabilities; an id or a name not known is null.
fn allowances_json(
    allowances: impl Iterator<Item = (Option<TopicId>, Option<String>, Capabilities)>,
) -> Value {
    Value::Array(
        allowances
            .map(|(id, name, capabilities)| {
                json!({
                    "topic": id.map(|id| hex::encode(id.0)),
                    "topic_name": name,
                    "capabilities": caps_json(capabilities),
                })
            })
            .collect(),
    )
}

/// Returns the allowances an identity holds as printed, named as `topics`
/// names them.
fn held_json(
    allowances: &BTreeMap<TopicId, Capabilities>,
    topics: &HashMap<TopicId, String>,
) -> Value {
    allowances_json(
        allowances
            .iter()
            .map(|(id, capabilities)| (Some(*id), topics.get(id).cloned(), *capabilities)),
    )
}

/// Returns `identity` with `allowances`, as printed: an array, or null when
/// they could not be listed.
fn identity_json(
    identity: &Identity,
    allowances: &Value,
    topics: &HashMap<TopicId, String>,
) -> Value {
    json!({
        "id": hex::encode(identity.id.0),
        "name": identity.name,
        "public_key": hex::encode(identity.key.0),
        "write_topic": identity.write_topic.map(|topic| hex::encode(topic.0)),
        "write_topic_name": identity.write_topic.and_then(|topic| topics.get(&topic)),
        "allowances": allowances,
        "list": identity.list,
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
            write_topic,
            allowances,
            list,
        } => {
            let allowances: Vec<_> = allowances
                .iter()
                .map(|(topic, capabilities)| {
                    json!({ "topic": hex::encode(topic.0), "capabilities": caps_json(*capabilities) })
                })
                .collect();
            json!({
                "kind": "add_identity",
                "identity": hex::encode(id.0),
                "name": name,
                "public_key": hex::encode(key.0),
                "write_topic": write_topic.map(|topic| hex::encode(topic.0)),
                "allowances": allowances,
                "list": list,
            })
        }
        Change::Allow { id, allowance } => json!({
            "kind": "allow",
            "identity": hex::encode(id.0),
            "topic": allowance.map(|(topic, _)| hex::encode(topic.0)),
            "capabilities": allowance.map(|(_, capabilities)| caps_json(capabilities)),
        }),
        Change::Disallow { id, topic } => json!({
            "kind": "disallow",
            "identity": hex::encode(id.0),
            "topic": topic.map(|topic| hex::encode(topic.0)),
        }),
        Change::RevokeIdentity { id } => {
            json!({ "kind": "revoke_identity", "identity": hex::encode(id.0) })
        }
    };
    json!({
        "seq": record.seq,
        "at": time_json(record.at),
        "at_ms": record.at.0,
        "uid": record.uid,
        "change": change,
    })
}
