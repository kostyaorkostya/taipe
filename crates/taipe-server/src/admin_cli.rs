//! The admin CLI: `taipe-server admin …`, which runs on the server host and
//! talks to the admin server over its Unix socket.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use argh::FromArgs;
use hex::FromHex;
use serde_json::{Value, json};
use taipe_core::log::TopicId;
use taipe_core::registry::{Audited, Capabilities, Change, Identity, PublicKey, Topic};
use taipe_wire::admin::{
    AdminAnswer, AdminClient, AdminRequest, Event, Failure, Issued, Listed, Reason,
};

/// How long the CLI waits for the admin server's answer.
const TIMEOUT: Duration = Duration::from_secs(60);

/// Manages topics and identities through the admin server, on its host, and
/// prints the outcome as JSON.
#[derive(FromArgs)]
#[argh(subcommand, name = "admin")]
pub struct AdminArgs {
    /// the admin socket, /run/taipe/admin.sock unless given
    #[argh(option, default = "PathBuf::from(\"/run/taipe/admin.sock\")")]
    socket: PathBuf,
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
    PublicKey::from_hex(hex).map_err(|error| format!("a public key is 64 hex digits: {error}"))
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
        let printed = match self.command {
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
                };
                topic_json(&admin.topic(request)?)
            }
            AdminCommand::Identity(identity) => {
                let topics = admin.all_topics()?;
                let names = topic_names(&topics);
                let request = match identity.command {
                    IdentityCommand::Issue(issue) => {
                        let issued = admin.issued(AdminRequest::IssueIdentity {
                            name: issue.name,
                            capabilities: issue.caps,
                            topic: issue.topic,
                        })?;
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
                        let identities = admin.all_identities()?;
                        let listed = identities
                            .iter()
                            .map(|identity| identity_json(identity, &names))
                            .collect();
                        admin.print(&Value::Array(listed));
                        return Ok(());
                    }
                };
                identity_json(&admin.identity(request)?, &names)
            }
            AdminCommand::Audit(audit) => {
                let records = admin.audit(audit.after)?;
                Value::Array(records.iter().map(audited_json).collect())
            }
        };
        admin.print(&printed);
        Ok(())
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

    /// Prints `answer` and ends the connection. Once printed, the answer
    /// stands: a change it reports is made, and a credential it holds is the
    /// only copy, so a connection that ends badly is only warned of.
    fn print(self, answer: &Value) {
        println!("{answer}");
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

/// Returns the names of `topics` by id, to name an identity's topic.
fn topic_names(topics: &[Topic]) -> HashMap<TopicId, &str> {
    topics
        .iter()
        .map(|topic| (topic.id, topic.name.as_str()))
        .collect()
}

/// Returns the credential `issue` prints: the private key, held nowhere
/// else, and the server's public key, which the client pins.
fn issued_json(issued: &Issued, topics: &HashMap<TopicId, &str>) -> Value {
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

fn topic_json(topic: &Topic) -> Value {
    json!({ "id": hex::encode(topic.id.0), "name": topic.name, "deleted": topic.deleted })
}

fn identity_json(identity: &Identity, topics: &HashMap<TopicId, &str>) -> Value {
    json!({
        "id": hex::encode(identity.id.0),
        "name": identity.name,
        "public_key": hex::encode(identity.key.0),
        "capabilities": caps_json(identity.capabilities),
        "topic": identity.topic.map(|topic| hex::encode(topic.0)),
        "topic_name": identity.topic.and_then(|topic| topics.get(&topic).copied()),
        "revoked": identity.revoked,
    })
}

fn audited_json(record: &Audited) -> Value {
    let change = match &record.change {
        Change::CreateTopic { id, name } => {
            json!({ "kind": "create_topic", "topic": hex::encode(id.0), "name": name })
        }
        Change::RenameTopic { id, name } => {
            json!({ "kind": "rename_topic", "topic": hex::encode(id.0), "name": name })
        }
        Change::DeleteTopic { id } => json!({ "kind": "delete_topic", "topic": hex::encode(id.0) }),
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
    }
}
