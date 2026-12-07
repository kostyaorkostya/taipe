//! The admin CLI against a stand-in admin server that answers as scripted.

use std::io::{Read, Write};
use std::os::unix::net::UnixListener;
use std::path::Path;
use std::process::{Command, Output};
use std::thread;

use std::collections::BTreeMap;

use taipe_core::index::Timestamp;
use taipe_core::log::{Digest, End, IdentityId, Lsn, TopicId};
use taipe_core::registry::{
    Audited, Capabilities, Change, Identity, PublicKey, Refusal, Topic, TopicState,
};
use taipe_wire::admin::{AdminAnswer, AdminRequest, AdminServer, Failure, Holds, Listed};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");

/// Serves one connection on `socket`, answering its first request with
/// `answer`, then hangs up without ending the connection as the protocol
/// does, as a server killed right after a change would. Returns the request.
fn answer_then_vanish(
    socket: &Path,
    answer: Result<AdminAnswer, Failure>,
) -> thread::JoinHandle<AdminRequest> {
    let listener = UnixListener::bind(socket).unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut server = AdminServer::new();
        let mut chunk = vec![0; 1 << 16];
        let (request, reply) = loop {
            if let Some(request) = server.next_request().unwrap() {
                break request;
            }
            let read = stream.read(&mut chunk).unwrap();
            server.push(&chunk[..read]);
        };
        server.answer(reply, answer);
        let mut out = Vec::new();
        server.drain_output(&mut out);
        stream.write_all(&out).unwrap();
        request
    })
}

fn agent() -> Identity {
    Identity {
        id: IdentityId([4; 16]),
        name: "agent".into(),
        key: PublicKey([5; 32]),
        write_topic: None,
        allowances: BTreeMap::new(),
        list: false,
        revoked: false,
    }
}

/// Runs the admin CLI with `args` against a server answering with `agent`,
/// and returns the request it sent.
fn sent(args: &[&str]) -> AdminRequest {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let server = answer_then_vanish(&socket, Ok(AdminAnswer::Identity(agent())));
    let run = admin(&socket, args);
    let request = server.join().unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(printed["name"], "agent");
    request
}

#[test]
fn identity_commands_send_what_they_are_given_and_give_list_only_when_told() {
    let key = "09".repeat(32);
    let grant = |args: &[&str]| {
        let mut all = vec!["identity", "grant", "agent", "--key", &key];
        all.extend(args);
        match sent(&all) {
            AdminRequest::GrantIdentity { name, key, holds } => {
                assert_eq!((name.as_str(), key), ("agent", PublicKey([9; 32])));
                holds
            }
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(
        grant(&["--write", "work"]),
        Holds {
            write_topic: Some("work".into()),
            ..Holds::default()
        }
    );
    assert_eq!(
        grant(&["--allow", "a=b=read", "--allow", "c=search,read"]),
        Holds {
            allowances: vec![
                ("a=b".into(), Capabilities::READ),
                ("c".into(), Capabilities::ALL)
            ],
            ..Holds::default()
        }
    );
    assert_eq!(
        grant(&["--list"]),
        Holds {
            list: true,
            ..Holds::default()
        }
    );
    assert_eq!(grant(&[]), Holds::default());
    assert_eq!(
        grant(&["--allow", "a=", "--write", "b", "--list"]),
        Holds {
            write_topic: Some("b".into()),
            allowances: vec![("a".into(), Capabilities::NONE)],
            list: true,
        }
    );
    for (args, request) in [
        (
            &["identity", "allow", "agent", "work", "read,search"][..],
            AdminRequest::Allow {
                name: "agent".into(),
                allowance: Some(("work".into(), Capabilities::ALL)),
            },
        ),
        (
            &["identity", "allow", "agent", "--list"],
            AdminRequest::Allow {
                name: "agent".into(),
                allowance: None,
            },
        ),
        (
            &["identity", "disallow", "agent", "work"],
            AdminRequest::Disallow {
                name: "agent".into(),
                topic: Some("work".into()),
            },
        ),
        (
            &["identity", "disallow", "agent", "--list"],
            AdminRequest::Disallow {
                name: "agent".into(),
                topic: None,
            },
        ),
    ] {
        assert_eq!(sent(args), request, "{args:?}");
    }
}

#[test]
fn an_allow_or_disallow_naming_both_or_neither_is_refused_before_connecting() {
    let dir = TempDir::new().unwrap();
    let absent = dir.path().join("absent.sock");
    for args in [
        &["identity", "allow", "agent"][..],
        &["identity", "allow", "agent", "work"],
        &["identity", "allow", "agent", "work", "read", "--list"],
        &["identity", "allow", "agent", "work", "write"],
        &["identity", "disallow", "agent"],
        &["identity", "disallow", "agent", "work", "--list"],
    ] {
        let run = admin(&absent, args);
        assert_eq!(run.status.code(), Some(1), "{args:?}");
        assert!(run.stdout.is_empty(), "{:?}", run.stdout);
        let said = String::from_utf8(run.stderr).unwrap();
        assert!(!said.contains("absent.sock"), "{said}");
    }
    let run = admin(&absent, &["identity", "issue", "agent", "--allow", "work"]);
    assert_ne!(run.status.code(), Some(0));
    let said = String::from_utf8(run.stderr).unwrap();
    assert!(said.contains("<topic>=<capabilities>"), "{said}");
}

#[test]
fn an_identity_is_printed_with_its_write_topic_or_allowances_and_list() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let server = answer_then_vanish(
        &socket,
        Ok(AdminAnswer::Identity(Identity {
            write_topic: Some(TopicId([3; 16])),
            ..agent()
        })),
    );
    let run = admin(&socket, &["identity", "revoke", "agent"]);
    server.join().unwrap();
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(printed["write_topic"], "03".repeat(16));
    assert_eq!(printed["allowances"], serde_json::json!([]));
    assert_eq!(printed["list"], false);
}

#[test]
fn allows_and_disallows_are_printed_from_the_audit_log() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let (id, topic) = (IdentityId([4; 16]), TopicId([3; 16]));
    let records = [
        Change::AddIdentity {
            id,
            name: "agent".into(),
            key: PublicKey([5; 32]),
            write_topic: None,
            allowances: [(topic, Capabilities::SEARCH)].into(),
            list: true,
        },
        Change::Allow {
            id,
            allowance: Some((topic, Capabilities::READ)),
        },
        Change::Allow {
            id,
            allowance: None,
        },
        Change::Disallow {
            id,
            topic: Some(topic),
        },
        Change::Disallow { id, topic: None },
    ]
    .into_iter()
    .zip(1..)
    .map(|(change, seq)| Audited {
        seq,
        at: Timestamp(0),
        uid: None,
        change,
    });
    let server = answer_then_vanish(&socket, Ok(AdminAnswer::Audit(Listed::first(records))));
    let run = admin(&socket, &["audit"]);
    server.join().unwrap();
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    let change = |n: usize| &printed[n]["change"];
    let topic = "03".repeat(16);
    assert_eq!(change(0)["kind"], "add_identity");
    assert_eq!(change(0)["write_topic"], serde_json::Value::Null);
    assert_eq!(
        change(0)["allowances"],
        serde_json::json!([{ "topic": topic, "capabilities": { "read": false, "search": true } }])
    );
    assert_eq!(change(0)["list"], true);
    assert_eq!(change(1)["kind"], "allow");
    assert_eq!(change(1)["topic"], topic);
    assert_eq!(change(1)["capabilities"]["read"], true);
    assert_eq!(change(2)["topic"], serde_json::Value::Null);
    assert_eq!(change(2)["capabilities"], serde_json::Value::Null);
    assert_eq!(change(3)["kind"], "disallow");
    assert_eq!(change(3)["topic"], topic);
    assert_eq!(change(4)["topic"], serde_json::Value::Null);
}

fn admin(socket: &Path, args: &[&str]) -> Output {
    Command::new(BIN)
        .arg("admin")
        .arg("--socket")
        .arg(socket)
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn an_answer_printed_stands_however_the_connection_ends() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let server = answer_then_vanish(
        &socket,
        Ok(AdminAnswer::Topic(Topic {
            id: TopicId([3; 16]),
            name: "work".into(),
            state: TopicState::Live { unarchived: None },
        })),
    );
    let run = admin(&socket, &["topic", "create", "work"]);
    server.join().unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(printed["name"], "work");
}

#[test]
fn a_refused_command_prints_nothing_and_says_why_on_stderr() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let server = answer_then_vanish(
        &socket,
        Err(Failure::Refused(Some(Refusal::TopicNameTaken))),
    );
    let run = admin(&socket, &["topic", "create", "work"]);
    server.join().unwrap();
    assert_eq!(run.status.code(), Some(1));
    assert!(run.stdout.is_empty(), "{:?}", run.stdout);
    let said = String::from_utf8(run.stderr).unwrap();
    assert_eq!(said.lines().count(), 1, "{said}");
    assert!(said.contains("another topic has this name"), "{said}");
}

#[test]
fn an_unreachable_socket_is_a_failure() {
    let dir = TempDir::new().unwrap();
    let run = admin(&dir.path().join("absent.sock"), &["topic", "list"]);
    assert_eq!(run.status.code(), Some(1));
    assert!(run.stdout.is_empty(), "{:?}", run.stdout);
    let said = String::from_utf8(run.stderr).unwrap();
    assert!(said.contains("absent.sock"), "{said}");
}

#[test]
fn an_archived_topic_is_printed_with_its_state_and_end() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let end = End {
        lsn: Lsn(7),
        topic_chain: Digest::from_bytes([9; 32]),
    };
    let server = answer_then_vanish(
        &socket,
        Ok(AdminAnswer::Topic(Topic {
            id: TopicId([3; 16]),
            name: "work".into(),
            state: TopicState::Archived(end),
        })),
    );
    let run = admin(&socket, &["topic", "rename", "old", "work"]);
    server.join().unwrap();
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(printed["state"], "archived");
    assert_eq!(printed["end"]["lsn"], 7);
    assert_eq!(printed["end"]["topic_chain"], "09".repeat(32));
}

#[test]
fn archiving_and_unarchiving_are_printed_from_the_audit_log() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let topic = TopicId([3; 16]);
    let end = End {
        lsn: Lsn(7),
        topic_chain: Digest::from_bytes([9; 32]),
    };
    let records = [
        Change::ArchiveTopic { id: topic, end },
        Change::UnarchiveTopic { id: topic },
    ]
    .into_iter()
    .zip(1..)
    .map(|(change, seq)| Audited {
        seq,
        at: Timestamp(0),
        uid: None,
        change,
    });
    let server = answer_then_vanish(&socket, Ok(AdminAnswer::Audit(Listed::first(records))));
    let run = admin(&socket, &["audit"]);
    server.join().unwrap();
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(printed[0]["change"]["kind"], "archive_topic");
    assert_eq!(printed[0]["change"]["topic"], "03".repeat(16));
    assert_eq!(printed[0]["change"]["end"]["lsn"], 7);
    assert_eq!(printed[1]["change"]["kind"], "unarchive_topic");
}

#[test]
fn a_deleted_topic_is_printed_with_its_state() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let server = answer_then_vanish(
        &socket,
        Ok(AdminAnswer::Topic(Topic {
            id: TopicId([3; 16]),
            name: "work".into(),
            state: TopicState::Deleted,
        })),
    );
    let run = admin(&socket, &["topic", "delete", "work"]);
    server.join().unwrap();
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(printed["state"], "deleted");
    assert_eq!(printed.get("end"), None);
}
