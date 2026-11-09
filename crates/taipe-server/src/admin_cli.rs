//! The admin CLI: `taipe-server admin …`, which runs on the server host and
//! talks to the admin server over its Unix socket.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use argh::FromArgs;
use serde_json::{Value, json};
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Audited, Capabilities, Change, Identity, PublicKey, Topic};
use taipe_wire::admin::{
    AdminAnswer, AdminClient, AdminRequest, Event, Failure, Issued, Listed, Reason,
};

use crate::child::{hex, parse_key};

/// How long the CLI waits for the admin server's answer.
const TIMEOUT: Duration = Duration::from_secs(60);

/// Manages topics and identities through the admin server, on its host.
#[derive(FromArgs)]
#[argh(subcommand, name = "admin")]
pub struct AdminArgs {
    /// the admin socket, /run/taipe/admin.sock unless given
    #[argh(option, default = "PathBuf::from(\"/run/taipe/admin.sock\")")]
    socket: PathBuf,
    /// print JSON rather than text
    #[argh(switch)]
    json: bool,
    #[argh(subcommand)]
    command: AdminCommand,
}

#[derive(FromArgs)]
#[argh(subcommand)]
enum AdminCommand {
    Topic(TopicArgs),
    Identity(IdentityArgs),
    Audit(AuditArgs),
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
    #[argh(option, from_str_fn(capabilities))]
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
    #[argh(option, from_str_fn(capabilities))]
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
    #[argh(option, from_str_fn(capabilities))]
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

fn capabilities(listed: &str) -> Result<Capabilities, String> {
    let mut capabilities = Capabilities::NONE;
    for name in listed
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        match name {
            "read" => capabilities.read = true,
            "search" => capabilities.search = true,
            "write" => capabilities.write = true,
            "admin" => capabilities.admin = true,
            other => return Err(format!("unknown capability {other:?}")),
        }
    }
    Ok(capabilities)
}

fn public_key(hex: &str) -> Result<PublicKey, String> {
    parse_key(hex)
        .map(PublicKey)
        .ok_or_else(|| "a public key is 64 hex digits".to_owned())
}

#[derive(Debug, thiserror::Error)]
enum CliError {
    #[error("cannot reach the admin server at {path}: {error}")]
    Connect { path: String, error: io::Error },
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("the admin server broke the protocol: {0}")]
    Protocol(#[from] taipe_wire::admin::Error),
    #[error("the request does not fit one message")]
    TooLarge,
    #[error("the admin server ended the connection: {0:?}")]
    Ended(Reason),
    #[error("{0}")]
    Failed(String),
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
        let output = Output { json: self.json };
        match self.command {
            AdminCommand::Topic(topic) => match topic.command {
                TopicCommand::Create(create) => {
                    output.topic(&admin.topic(AdminRequest::CreateTopic { name: create.name })?);
                }
                TopicCommand::Rename(rename) => {
                    output.topic(&admin.topic(AdminRequest::RenameTopic {
                        name: rename.name,
                        new_name: rename.new_name,
                    })?);
                }
                TopicCommand::Delete(delete) => {
                    output.topic(&admin.topic(AdminRequest::DeleteTopic { name: delete.name })?);
                }
                TopicCommand::List(TopicList {}) => output.topics(&admin.all_topics()?),
            },
            AdminCommand::Identity(identity) => match identity.command {
                IdentityCommand::Issue(issue) => {
                    let issued = admin.issued(AdminRequest::IssueIdentity {
                        name: issue.name,
                        capabilities: issue.caps,
                        topic: issue.topic,
                    })?;
                    output.issued(&issued);
                }
                IdentityCommand::Grant(grant) => {
                    let topics = admin.all_topics()?;
                    let identity = admin.identity(AdminRequest::GrantIdentity {
                        name: grant.name,
                        key: grant.key,
                        capabilities: grant.caps,
                        topic: grant.topic,
                    })?;
                    output.identities(&[identity], &topics);
                }
                IdentityCommand::Caps(caps) => {
                    let topics = admin.all_topics()?;
                    let identity = admin.identity(AdminRequest::SetCapabilities {
                        name: caps.name,
                        capabilities: caps.caps,
                    })?;
                    output.identities(&[identity], &topics);
                }
                IdentityCommand::Revoke(revoke) => {
                    let topics = admin.all_topics()?;
                    let identity =
                        admin.identity(AdminRequest::RevokeIdentity { name: revoke.name })?;
                    output.identities(&[identity], &topics);
                }
                IdentityCommand::List(IdentityList {}) => {
                    let topics = admin.all_topics()?;
                    output.identities(&admin.all_identities()?, &topics);
                }
            },
            AdminCommand::Audit(audit) => output.audit(&admin.audit(audit.after)?),
        }
        admin.finish()
    }
}

/// One connection to the admin server, a request at a time.
struct Connection {
    stream: UnixStream,
    client: AdminClient,
    chunk: Vec<u8>,
}

impl Connection {
    fn open(path: &std::path::Path) -> Result<Self, CliError> {
        let stream = UnixStream::connect(path).map_err(|error| CliError::Connect {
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

    fn call(&mut self, request: AdminRequest) -> Result<AdminAnswer, CliError> {
        let id = self.client.send(request).map_err(|_| CliError::TooLarge)?;
        self.flush()?;
        loop {
            match self.next()? {
                Event::Answer {
                    id: answered,
                    answer,
                } if answered == id => {
                    return answer.map_err(|failure| CliError::Failed(describe(&failure)));
                }
                Event::Answer { .. } => {}
                Event::End(reason) => return Err(CliError::Ended(reason)),
            }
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

    fn flush(&mut self) -> Result<(), CliError> {
        let mut out = Vec::new();
        self.client.drain_output(&mut out);
        self.stream.write_all(&out)?;
        Ok(())
    }

    fn topic(&mut self, request: AdminRequest) -> Result<Topic, CliError> {
        match self.call(request)? {
            AdminAnswer::Topic(topic) => Ok(topic),
            _ => unreachable!("the client checks an answer's kind"),
        }
    }

    fn identity(&mut self, request: AdminRequest) -> Result<Identity, CliError> {
        match self.call(request)? {
            AdminAnswer::Identity(identity) => Ok(identity),
            _ => unreachable!("the client checks an answer's kind"),
        }
    }

    fn issued(&mut self, request: AdminRequest) -> Result<Issued, CliError> {
        match self.call(request)? {
            AdminAnswer::Issued(issued) => Ok(issued),
            _ => unreachable!("the client checks an answer's kind"),
        }
    }

    fn all_topics(&mut self) -> Result<Vec<Topic>, CliError> {
        let mut topics: Vec<Topic> = Vec::new();
        loop {
            let after = topics.last().map(|topic| topic.id);
            let AdminAnswer::Topics(Listed { items, more }) =
                self.call(AdminRequest::ListTopics { after })?
            else {
                unreachable!("the client checks an answer's kind");
            };
            topics.extend(items);
            if !more {
                return Ok(topics);
            }
        }
    }

    fn all_identities(&mut self) -> Result<Vec<Identity>, CliError> {
        let mut identities: Vec<Identity> = Vec::new();
        loop {
            let after = identities.last().map(|identity| identity.id);
            let AdminAnswer::Identities(Listed { items, more }) =
                self.call(AdminRequest::ListIdentities { after })?
            else {
                unreachable!("the client checks an answer's kind");
            };
            identities.extend(items);
            if !more {
                return Ok(identities);
            }
        }
    }

    fn audit(&mut self, mut after: u64) -> Result<Vec<Audited>, CliError> {
        let mut records = Vec::new();
        loop {
            let AdminAnswer::Audit(Listed { items, more }) =
                self.call(AdminRequest::ReadAudit { after })?
            else {
                unreachable!("the client checks an answer's kind");
            };
            after = items.last().map_or(after, |record| record.seq);
            records.extend(items);
            if !more {
                return Ok(records);
            }
        }
    }
}

fn describe(failure: &Failure) -> String {
    match failure {
        Failure::Refused(Some(refusal)) => format!("refused: {refusal}"),
        Failure::Refused(None) => "refused for a reason this build does not know".to_owned(),
        Failure::Invalid(detail) => format!("invalid request: {detail}"),
        Failure::Unavailable => "the admin server cannot reach its database; try again".to_owned(),
        Failure::Unsupported => "the admin server does not know this request".to_owned(),
        Failure::Unspecified => "failed for a reason this build does not know".to_owned(),
    }
}

/// Prints outcomes as text or as JSON.
struct Output {
    json: bool,
}

impl Output {
    fn topic(&self, topic: &Topic) {
        self.topics(std::slice::from_ref(topic));
    }

    fn topics(&self, topics: &[Topic]) {
        if self.json {
            print_json(&Value::Array(topics.iter().map(topic_json).collect()));
            return;
        }
        for topic in topics {
            let deleted = if topic.deleted { "  deleted" } else { "" };
            println!("{}  {}{deleted}", hex(&topic.id.0), printable(&topic.name));
        }
    }

    fn identities(&self, identities: &[Identity], topics: &[Topic]) {
        let names: HashMap<TopicId, &str> = topics
            .iter()
            .map(|topic| (topic.id, topic.name.as_str()))
            .collect();
        if self.json {
            let listed = identities
                .iter()
                .map(|identity| identity_json(identity, &names))
                .collect();
            print_json(&Value::Array(listed));
            return;
        }
        for identity in identities {
            let mut line = format!(
                "{}  {}  {}",
                hex(&identity.id.0),
                printable(&identity.name),
                caps_text(identity.capabilities)
            );
            if let Some(topic) = identity.topic {
                let name = names
                    .get(&topic)
                    .map_or_else(|| hex(&topic.0), |name| printable(name));
                let _ = write!(line, "  topic={name}");
            }
            if identity.revoked {
                line.push_str("  revoked");
            }
            println!("{line}");
        }
    }

    /// Prints the credential as TOML, the private key included, for the
    /// client's configuration.
    fn issued(&self, issued: &Issued) {
        if self.json {
            print_json(&json!({
                "identity": identity_json(&issued.identity, &HashMap::new()),
                "private_key": hex(issued.private_key.as_slice()),
                "server_key": hex(&issued.server_key),
            }));
            return;
        }
        println!("# taipe credential of {}", printable(&issued.identity.name));
        println!("private_key = \"{}\"", hex(issued.private_key.as_slice()));
        println!("server_key = \"{}\"", hex(&issued.server_key));
    }

    fn audit(&self, records: &[Audited]) {
        if self.json {
            print_json(&Value::Array(records.iter().map(audited_json).collect()));
            return;
        }
        for record in records {
            let at = jiff::Timestamp::from_millisecond(record.at.0)
                .map_or_else(|_| record.at.0.to_string(), |at| at.to_string());
            let uid = record
                .uid
                .map_or_else(|| "-".to_owned(), |uid| uid.to_string());
            println!(
                "{}  {at}  uid={uid}  {}",
                record.seq,
                change_text(&record.change)
            );
        }
    }
}

fn print_json(value: &Value) {
    println!("{value}");
}

fn caps_text(capabilities: Capabilities) -> String {
    let listed: Vec<&str> = [
        (capabilities.read, "read"),
        (capabilities.search, "search"),
        (capabilities.write, "write"),
        (capabilities.admin, "admin"),
    ]
    .into_iter()
    .filter_map(|(held, name)| held.then_some(name))
    .collect();
    if listed.is_empty() {
        "none".to_owned()
    } else {
        listed.join(",")
    }
}

fn caps_json(capabilities: Capabilities) -> Value {
    json!({
        "read": capabilities.read,
        "search": capabilities.search,
        "write": capabilities.write,
        "admin": capabilities.admin,
    })
}

fn topic_json(topic: &Topic) -> Value {
    json!({ "id": hex(&topic.id.0), "name": topic.name, "deleted": topic.deleted })
}

fn identity_json(identity: &Identity, topics: &HashMap<TopicId, &str>) -> Value {
    json!({
        "id": hex(&identity.id.0),
        "name": identity.name,
        "public_key": hex(&identity.key.0),
        "capabilities": caps_json(identity.capabilities),
        "topic": identity.topic.map(|topic| hex(&topic.0)),
        "topic_name": identity.topic.and_then(|topic| topics.get(&topic).copied()),
        "revoked": identity.revoked,
    })
}

fn audited_json(record: &Audited) -> Value {
    let change = match &record.change {
        Change::CreateTopic { id, name } => {
            json!({ "kind": "create_topic", "topic": hex(&id.0), "name": name })
        }
        Change::RenameTopic { id, name } => {
            json!({ "kind": "rename_topic", "topic": hex(&id.0), "name": name })
        }
        Change::DeleteTopic { id } => json!({ "kind": "delete_topic", "topic": hex(&id.0) }),
        Change::AddIdentity {
            id,
            name,
            key,
            capabilities,
            topic,
        } => json!({
            "kind": "add_identity",
            "identity": hex(&id.0),
            "name": name,
            "public_key": hex(&key.0),
            "capabilities": caps_json(*capabilities),
            "topic": topic.map(|topic| hex(&topic.0)),
        }),
        Change::SetCapabilities { id, capabilities } => json!({
            "kind": "set_capabilities",
            "identity": hex(&id.0),
            "capabilities": caps_json(*capabilities),
        }),
        Change::RevokeIdentity { id } => {
            json!({ "kind": "revoke_identity", "identity": hex(&id.0) })
        }
    };
    json!({ "seq": record.seq, "at_ms": record.at.0, "uid": record.uid, "change": change })
}

fn change_text(change: &Change) -> String {
    let id = |id: &IdentityId| hex(&id.0);
    match change {
        Change::CreateTopic { id, name } => {
            format!("create topic {} {}", hex(&id.0), printable(name))
        }
        Change::RenameTopic { id, name } => {
            format!("rename topic {} to {}", hex(&id.0), printable(name))
        }
        Change::DeleteTopic { id } => format!("delete topic {}", hex(&id.0)),
        Change::AddIdentity {
            id: added,
            name,
            capabilities,
            topic,
            ..
        } => format!(
            "add identity {} {} {}{}",
            id(added),
            printable(name),
            caps_text(*capabilities),
            topic.map_or_else(String::new, |topic| format!(" topic={}", hex(&topic.0)))
        ),
        Change::SetCapabilities {
            id: set,
            capabilities,
        } => format!(
            "set capabilities of {} to {}",
            id(set),
            caps_text(*capabilities)
        ),
        Change::RevokeIdentity { id: revoked } => format!("revoke identity {}", id(revoked)),
    }
}

/// Returns `name` with control characters escaped, so that a name cannot
/// reach the terminal as an escape sequence.
fn printable(name: &str) -> String {
    name.chars()
        .flat_map(|character| {
            let escaped: Vec<char> = if character.is_control() {
                character.escape_default().collect()
            } else {
                vec![character]
            };
            escaped
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_are_listed_by_name() {
        assert_eq!(
            capabilities("read,search"),
            Ok(Capabilities {
                read: true,
                search: true,
                ..Capabilities::NONE
            })
        );
        assert_eq!(capabilities(""), Ok(Capabilities::NONE));
        assert!(capabilities("read,fly").is_err());
        assert_eq!(caps_text(Capabilities::WRITE), "write");
        assert_eq!(caps_text(Capabilities::NONE), "none");
    }

    #[test]
    fn control_characters_in_a_name_are_escaped() {
        assert_eq!(printable("work\x1b[2J\n"), "work\\u{1b}[2J\\n");
        assert_eq!(printable("naïve"), "naïve");
    }
}
