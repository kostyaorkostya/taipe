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
use taipe_wire::admin::{AdminAnswer, AdminRequest, AdminServer, Failure, Granted, Issued, Listed};
use tempfile::TempDir;
use zeroize::Zeroizing;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-server");

/// Serves one connection on `socket`, answering its requests in turn with
/// `answers`, then hangs up without ending the connection as the protocol
/// does, as a server killed right after a change would. Returns the
/// requests it answered.
fn answer_each_then_vanish(
    socket: &Path,
    answers: Vec<Result<AdminAnswer, Failure>>,
) -> thread::JoinHandle<Vec<AdminRequest>> {
    let listener = UnixListener::bind(socket).unwrap();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut server = AdminServer::new();
        let mut chunk = vec![0; 1 << 16];
        let mut requests = Vec::new();
        for answer in answers {
            let (request, reply) = loop {
                if let Some(request) = server.next_request().unwrap() {
                    break request;
                }
                let read = stream.read(&mut chunk).unwrap();
                server.push(&chunk[..read]);
            };
            requests.push(request);
            server.answer(reply, answer);
            let mut out = Vec::new();
            server.drain_output(&mut out);
            stream.write_all(&out).unwrap();
        }
        requests
    })
}

/// Serves one connection on `socket` as [`answer_each_then_vanish`] does,
/// answering its first request alone, and returns that request.
fn answer_then_vanish(
    socket: &Path,
    answer: Result<AdminAnswer, Failure>,
) -> thread::JoinHandle<AdminRequest> {
    let server = answer_each_then_vanish(socket, vec![answer]);
    thread::spawn(move || server.join().unwrap().remove(0))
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

/// What `admin` printed and said, and the request a server answering
/// `answer` once read.
struct Ran {
    request: AdminRequest,
    printed: serde_json::Value,
    said: String,
}

/// Runs the admin CLI with `args` against a server that answers its first
/// request with `answer` and hangs up, so that any later request fails.
fn ran_against(answer: AdminAnswer, args: &[&str]) -> Ran {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let server = answer_then_vanish(&socket, Ok(answer));
    let run = admin(&socket, args);
    let request = server.join().unwrap();
    let said = String::from_utf8(run.stderr).unwrap();
    assert!(run.status.success(), "{said}");
    Ran {
        request,
        printed: serde_json::from_slice(&run.stdout).unwrap(),
        said,
    }
}

/// Runs the admin CLI with `args` against a server answering with `agent`,
/// and returns the request it sent.
fn sent(args: &[&str]) -> AdminRequest {
    let ran = ran_against(AdminAnswer::Identity(agent()), args);
    assert_eq!(ran.printed["name"], "agent");
    ran.request
}

/// What an identity is added with: its write topic, first allowances and
/// whether it holds `list`.
type Added = (Option<String>, BTreeMap<String, Capabilities>, bool);

#[test]
fn identity_commands_send_what_they_are_given_and_give_list_only_when_told() {
    let key = "09".repeat(32);
    let grant = |args: &[&str]| -> Added {
        let mut all = vec!["identity", "grant", "agent", "--key", &key];
        all.extend(args);
        let granted = AdminAnswer::Granted(Granted {
            identity: agent(),
            server_key: [7; 32],
        });
        let ran = ran_against(granted, &all);
        assert_eq!(ran.printed["identity"]["name"], "agent");
        assert_eq!(ran.printed["server_key"], "07".repeat(32));
        match ran.request {
            AdminRequest::GrantIdentity {
                name,
                key,
                write_topic,
                allowances,
                list,
                replace,
            } => {
                assert_eq!((name.as_str(), key), ("agent", PublicKey([9; 32])));
                assert_eq!(replace, args.contains(&"--replace"), "{args:?}");
                (write_topic, allowances, list)
            }
            other => panic!("{other:?}"),
        }
    };
    let none = BTreeMap::new();
    assert_eq!(
        grant(&["--write", "work"]),
        (Some("work".into()), none.clone(), false)
    );
    assert_eq!(
        grant(&["--allow", "a=b=read", "--allow", "c=search,read"]),
        (
            None,
            [
                ("a=b".into(), Capabilities::READ),
                ("c".into(), Capabilities::ALL)
            ]
            .into(),
            false
        )
    );
    assert_eq!(grant(&["--list"]), (None, none.clone(), true));
    assert_eq!(grant(&[]), (None, none.clone(), false));
    assert_eq!(grant(&["--list", "--replace"]), (None, none, true));
    assert_eq!(
        grant(&["--allow", "a=", "--write", "b", "--list"]),
        (
            Some("b".into()),
            [("a".into(), Capabilities::NONE)].into(),
            true
        )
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
fn an_issue_gives_list_only_when_told_and_prints_its_credential_however_naming_ends() {
    let issued = |list| {
        AdminAnswer::Issued(Issued {
            identity: Identity { list, ..agent() },
            private_key: Zeroizing::new([6; 32]),
            server_key: [7; 32],
        })
    };
    let ran = ran_against(issued(true), &["identity", "issue", "agent", "--list"]);
    let AdminRequest::IssueIdentity {
        write_topic: None,
        allowances,
        list: true,
        ..
    } = &ran.request
    else {
        panic!("{:?}", ran.request);
    };
    assert!(allowances.is_empty());
    assert_eq!(ran.printed["private_key"], "06".repeat(32));
    assert_eq!(ran.printed["identity"]["list"], true);
    assert_eq!(ran.printed["identity"]["allowances"], serde_json::json!([]));

    let ran = ran_against(
        issued(false),
        &["identity", "issue", "agent", "--allow", "work=read"],
    );
    let AdminRequest::IssueIdentity {
        list: false,
        replace: false,
        ..
    } = &ran.request
    else {
        panic!("{:?}", ran.request);
    };
    assert_eq!(ran.printed["private_key"], "06".repeat(32));
    assert_eq!(ran.printed["server_key"], "07".repeat(32));
    assert_eq!(
        ran.printed["identity"]["allowances"],
        serde_json::json!([{
            "topic": null,
            "topic_name": "work",
            "capabilities": { "read": true, "search": false },
        }])
    );
    assert!(ran.said.contains("cannot name the topics"), "{}", ran.said);

    let ran = ran_against(
        issued(false),
        &["identity", "issue", "agent", "--write", "work", "--replace"],
    );
    let AdminRequest::IssueIdentity { replace: true, .. } = &ran.request else {
        panic!("{:?}", ran.request);
    };
    assert_eq!(ran.printed["private_key"], "06".repeat(32));
}

#[test]
fn an_issue_prints_the_id_of_the_topic_not_deleted_of_each_name_it_allows() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let topic = |n, state| Topic {
        id: TopicId([n; 16]),
        name: "work".into(),
        state,
    };
    let server = answer_each_then_vanish(
        &socket,
        vec![
            Ok(AdminAnswer::Issued(Issued {
                identity: agent(),
                private_key: Zeroizing::new([6; 32]),
                server_key: [7; 32],
            })),
            Ok(AdminAnswer::Topics(Listed {
                items: vec![
                    topic(1, TopicState::Deleted),
                    topic(2, TopicState::Live { unarchived: None }),
                    topic(3, TopicState::Deleted),
                ],
                more: false,
            })),
        ],
    );
    let run = admin(
        &socket,
        &["identity", "issue", "agent", "--allow", "work=search"],
    );
    server.join().unwrap();
    let said = String::from_utf8(run.stderr).unwrap();
    assert!(run.status.success(), "{said}");
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(
        printed["identity"]["allowances"],
        serde_json::json!([{
            "topic": "02".repeat(16),
            "topic_name": "work",
            "capabilities": { "read": false, "search": true },
        }])
    );
}

#[test]
fn a_topic_named_empty_or_twice_and_an_allow_or_disallow_naming_both_or_neither_are_refused_before_connecting()
 {
    let dir = TempDir::new().unwrap();
    let absent = dir.path().join("absent.sock");
    for args in [
        &["identity", "allow", "agent"][..],
        &["identity", "allow", "agent", "work"],
        &["identity", "allow", "agent", "work", "read", "--list"],
        &["identity", "allow", "agent", "work", "write"],
        &["identity", "allow", "agent", "", "read"],
        &["identity", "disallow", "agent"],
        &["identity", "disallow", "agent", "work", "--list"],
        &["identity", "disallow", "agent", ""],
        &["identity", "issue", "agent", "--write", ""],
        &[
            "identity",
            "grant",
            "agent",
            "--key",
            &"09".repeat(32),
            "--write",
            "",
        ],
        &["identity", "issue", "agent", "--allow", "=read"],
        &[
            "identity", "issue", "agent", "--allow", "a=read", "--allow", "a=search",
        ],
        &[
            "identity",
            "grant",
            "agent",
            "--key",
            &"09".repeat(32),
            "--allow",
            "=read",
        ],
    ] {
        let run = admin(&absent, args);
        assert_eq!(run.status.code(), Some(1), "{args:?}");
        assert!(run.stdout.is_empty(), "{:?}", run.stdout);
        let said = String::from_utf8(run.stderr).unwrap();
        assert!(!said.contains("absent.sock"), "{args:?}: {said}");
    }
    for (allow, refused) in [
        ("work", "<topic>=<capabilities>"),
        ("work=write", "unknown capability"),
    ] {
        let run = admin(&absent, &["identity", "issue", "agent", "--allow", allow]);
        assert_ne!(run.status.code(), Some(0));
        let said = String::from_utf8(run.stderr).unwrap();
        assert!(said.contains(refused), "{said}");
    }
}

#[test]
fn an_identity_command_refused_failing_or_unreachable_prints_nothing_and_exits_1() {
    let dir = TempDir::new().unwrap();
    let key = "09".repeat(32);
    for (n, (answer, args, says)) in [
        (
            Err(Failure::Refused(Some(Refusal::NoCapabilities))),
            &["identity", "issue", "agent"][..],
            "the identity would hold nothing",
        ),
        (
            Err(Failure::Refused(Some(Refusal::KeyTaken))),
            &["identity", "grant", "agent", "--key", &key, "--list"],
            "an identity with this key exists or existed",
        ),
        (
            Err(Failure::Refused(Some(Refusal::WriteIdentity))),
            &["identity", "allow", "laptop", "work", "read"],
            "an identity with a write topic holds nothing else",
        ),
        (
            Err(Failure::Unavailable),
            &["identity", "list"],
            "cannot reach its database",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let socket = dir.path().join(format!("admin-{n}.sock"));
        let server = answer_then_vanish(&socket, answer);
        let run = admin(&socket, args);
        server.join().unwrap();
        assert_eq!(run.status.code(), Some(1), "{args:?}");
        assert!(run.stdout.is_empty(), "{:?}", run.stdout);
        let said = String::from_utf8(run.stderr).unwrap();
        assert!(said.contains(says), "{said}");
    }
    let run = admin(&dir.path().join("absent.sock"), &["identity", "list"]);
    assert_eq!(run.status.code(), Some(1));
    assert!(run.stdout.is_empty(), "{:?}", run.stdout);
    let said = String::from_utf8(run.stderr).unwrap();
    assert!(said.contains("absent.sock"), "{said}");
}

#[test]
fn a_changed_identitys_allowances_are_listed_page_after_page() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let (first, second) = (TopicId([1; 16]), TopicId([2; 16]));
    let page = |topic, more| {
        Ok(AdminAnswer::Allowances(Listed {
            items: vec![(topic, Capabilities::READ)],
            more,
        }))
    };
    let server = answer_each_then_vanish(
        &socket,
        vec![
            Ok(AdminAnswer::Identity(agent())),
            page(first, true),
            page(second, false),
            Ok(AdminAnswer::Topics(Listed {
                items: vec![],
                more: false,
            })),
        ],
    );
    let run = admin(&socket, &["identity", "allow", "agent", "--list"]);
    let requests = server.join().unwrap();
    let said = String::from_utf8(run.stderr).unwrap();
    assert!(run.status.success(), "{said}");
    let identity = agent().id;
    assert_eq!(
        requests[1..3],
        [
            AdminRequest::ListAllowances {
                identity,
                after: None
            },
            AdminRequest::ListAllowances {
                identity,
                after: Some(first)
            },
        ]
    );
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    let topics: Vec<&str> = printed["allowances"]
        .as_array()
        .unwrap()
        .iter()
        .map(|allowance| allowance["topic"].as_str().unwrap())
        .collect();
    assert_eq!(topics, ["01".repeat(16), "02".repeat(16)]);
}

#[test]
fn identities_are_listed_page_after_page() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let other = Identity {
        id: IdentityId([6; 16]),
        name: "laptop".into(),
        ..agent()
    };
    let none = || {
        Ok(AdminAnswer::Allowances(Listed {
            items: vec![],
            more: false,
        }))
    };
    let server = answer_each_then_vanish(
        &socket,
        vec![
            Ok(AdminAnswer::Identities(Listed {
                items: vec![agent()],
                more: true,
            })),
            Ok(AdminAnswer::Identities(Listed {
                items: vec![other.clone()],
                more: false,
            })),
            none(),
            none(),
        ],
    );
    let run = admin(&socket, &["identity", "list"]);
    let requests = server.join().unwrap();
    let said = String::from_utf8(run.stderr).unwrap();
    assert!(run.status.success(), "{said}");
    assert_eq!(
        requests[..2],
        [
            AdminRequest::ListIdentities { after: None },
            AdminRequest::ListIdentities {
                after: Some(agent().id)
            },
        ]
    );
    let printed: serde_json::Value = serde_json::from_slice(&run.stdout).unwrap();
    let names: Vec<&str> = printed
        .as_array()
        .unwrap()
        .iter()
        .map(|identity| identity["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["agent", "laptop"]);
}

#[test]
fn an_identity_list_whose_allowances_cannot_be_listed_prints_nothing_and_exits_1() {
    let dir = TempDir::new().unwrap();
    let socket = dir.path().join("admin.sock");
    let server = answer_each_then_vanish(
        &socket,
        vec![
            Ok(AdminAnswer::Identities(Listed {
                items: vec![agent()],
                more: false,
            })),
            Err(Failure::Unavailable),
        ],
    );
    let run = admin(&socket, &["identity", "list"]);
    let requests = server.join().unwrap();
    assert_eq!(
        requests[1],
        AdminRequest::ListAllowances {
            identity: agent().id,
            after: None
        }
    );
    assert_eq!(run.status.code(), Some(1));
    assert!(run.stdout.is_empty(), "{:?}", run.stdout);
    let said = String::from_utf8(run.stderr).unwrap();
    assert!(said.contains("cannot reach its database"), "{said}");
}

#[test]
fn a_changed_identity_whose_allowances_cannot_be_listed_is_printed_with_them_unknown() {
    let ran = ran_against(
        AdminAnswer::Identity(Identity {
            write_topic: Some(TopicId([3; 16])),
            ..agent()
        }),
        &["identity", "revoke", "agent"],
    );
    assert_eq!(ran.printed["write_topic"], "03".repeat(16));
    assert_eq!(ran.printed["allowances"], serde_json::Value::Null);
    assert_eq!(ran.printed["list"], false);
    assert!(
        ran.said.contains("cannot list the allowances"),
        "{}",
        ran.said
    );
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
