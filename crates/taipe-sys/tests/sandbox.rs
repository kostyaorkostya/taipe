//! Each case runs in a fresh copy of this binary, since a sandbox is for
//! good and covers only a process's one thread: the harness's threads would
//! make `apply` refuse.
#![allow(unsafe_code)]

use std::env;
use std::fs;
use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::net::{UnixDatagram, UnixListener, UnixStream};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, ExitCode, ExitStatus};
use std::thread;

use rustix::net::{
    RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
};
use taipe_sys::{Enforced, Sandbox, SandboxError, Syscalls, Tree};

const CASE_VAR: &str = "TAIPE_SANDBOX_CASE";
const DIR_VAR: &str = "TAIPE_SANDBOX_DIR";

type Case = fn(&Path);

const CASES: &[(&str, Case, Outcome)] = &[
    ("a_tree_grants_what_its_access_names", trees, Outcome::Exits),
    (
        "a_thread_is_made_after_clone3_fails",
        thread_after_clone3,
        Outcome::Exits,
    ),
    (
        "a_read_tree_is_read_and_watched",
        read_and_watch,
        Outcome::Exits,
    ),
    (
        "a_reading_process_cannot_remove",
        remove_while_reading,
        Outcome::KilledBySigsys,
    ),
    ("a_process_cannot_be_made", process, Outcome::KilledBySigsys),
    (
        "a_call_outside_the_groups_kills",
        open_without_files,
        Outcome::KilledBySigsys,
    ),
    (
        "a_ring_cannot_be_set_up_under_poll",
        ring_under_poll,
        Outcome::Exits,
    ),
    ("a_second_thread_is_refused", second_thread, Outcome::Exits),
    ("sqlite_runs_in_a_tree_it_writes", sqlite, Outcome::Exits),
    (
        "sqlite_opens_a_database_through_a_symlink",
        sqlite_through_symlink,
        Outcome::Exits,
    ),
    (
        "tcp_connects_only_to_the_named_port",
        connect_to_named_port,
        Outcome::Exits,
    ),
    (
        "a_datagram_socket_kills",
        udp_with_a_port,
        Outcome::KilledBySigsys,
    ),
    (
        "a_stream_socket_of_another_protocol_kills",
        mptcp_with_a_port,
        Outcome::KilledBySigsys,
    ),
    (
        "a_socket_without_a_port_kills",
        tcp_without_a_port,
        Outcome::KilledBySigsys,
    ),
    (
        "unix_connects_only_to_the_named_socket",
        connect_to_named_socket,
        Outcome::Exits,
    ),
    (
        "a_tcp_socket_kills_under_a_unix_server",
        tcp_with_a_unix_server,
        Outcome::KilledBySigsys,
    ),
    (
        "a_unix_datagram_socket_kills_under_a_unix_server",
        unix_datagram_with_a_unix_server,
        Outcome::KilledBySigsys,
    ),
    (
        "a_unix_socket_kills_under_a_tcp_port",
        unix_with_a_port,
        Outcome::KilledBySigsys,
    ),
    (
        "a_unix_server_missing_fails_the_sandbox",
        missing_unix_server,
        Outcome::Exits,
    ),
    (
        "the_clock_is_read_after_narrowing",
        monotonic_clock,
        Outcome::Exits,
    ),
    (
        "msync_probes_a_mapping_after_narrowing",
        msync_probes_mapping,
        Outcome::Exits,
    ),
    (
        "a_descriptor_sent_without_ancillary_kills",
        send_rights_without_ancillary,
        Outcome::KilledBySigsys,
    ),
    (
        "a_message_received_without_ancillary_kills",
        receive_without_ancillary,
        Outcome::KilledBySigsys,
    ),
    (
        "a_descriptor_passes_under_ancillary",
        rights_under_ancillary,
        Outcome::Exits,
    ),
];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    Exits,
    KilledBySigsys,
}

impl Outcome {
    fn of(status: ExitStatus) -> Option<Self> {
        if status.success() {
            Some(Self::Exits)
        } else if status.signal() == Some(libc::SIGSYS) {
            Some(Self::KilledBySigsys)
        } else {
            None
        }
    }
}

fn main() -> ExitCode {
    if let Ok(name) = env::var(CASE_VAR) {
        let dir = env::var_os(DIR_VAR).expect("the case's directory");
        let (_, case, _) = CASES.iter().find(|(case, ..)| *case == name).unwrap();
        case(Path::new(&dir));
        return ExitCode::SUCCESS;
    }
    let mut failed = 0;
    for &(name, _, expected) in CASES {
        let dir = tempfile::tempdir().unwrap();
        let status = Command::new(env::current_exe().unwrap())
            .env(CASE_VAR, name)
            .env(DIR_VAR, dir.path())
            .status()
            .unwrap();
        let outcome = Outcome::of(status);
        if outcome == Some(expected) {
            println!("test {name} ... ok");
        } else {
            println!("test {name} ... FAILED: expected {expected:?}, {status}");
            failed += 1;
        }
    }
    if failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn trees(dir: &Path) {
    let (written, read) = (dir.join("written"), dir.join("read"));
    fs::create_dir(&written).unwrap();
    fs::create_dir(&read).unwrap();
    fs::write(read.join("file"), b"kept").unwrap();
    let landlock = fs::read_to_string("/sys/kernel/security/lsm")
        .is_ok_and(|lsm| lsm.split(',').any(|name| name.trim() == "landlock"));
    let enforced = Sandbox::new()
        .tree(&written, Tree::Write)
        .tree(&read, Tree::Read)
        .allow(Syscalls::Files)
        .apply()
        .unwrap();
    assert_eq!(enforced != Enforced::Not, landlock);
    fs::create_dir(written.join("made")).unwrap();
    fs::write(written.join("made/file"), b"new").unwrap();
    fs::OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(written.join("made/file"))
        .unwrap();
    fs::remove_dir_all(written.join("made")).unwrap();
    assert_eq!(fs::read(read.join("file")).unwrap(), b"kept");
    if enforced == Enforced::Not {
        return;
    }
    assert_denied(fs::write(read.join("file"), b"lost"));
    assert_denied(fs::write(read.join("other"), b"new"));
    assert_denied(fs::remove_file(read.join("file")));
    assert_denied(fs::read("/etc/hostname"));
    assert_denied(fs::read_dir(dir).map(drop));
}

fn read_and_watch(dir: &Path) {
    use rustix::fs::{CWD, Mode, OFlags, ResolveFlags, inotify, openat2};

    let read = dir.join("read");
    fs::create_dir(&read).unwrap();
    fs::write(read.join("file"), b"kept").unwrap();
    let open_dir = || {
        openat2(
            CWD,
            &read,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::empty(),
        )
    };
    let has_openat2 = open_dir().is_ok();
    let enforced = Sandbox::new()
        .tree(&read, Tree::Read)
        .allow(Syscalls::ReadFiles)
        .allow(Syscalls::Watch)
        .apply()
        .unwrap();
    if has_openat2 {
        openat2(
            open_dir().unwrap(),
            "file",
            OFlags::RDONLY | OFlags::CLOEXEC,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        )
        .unwrap();
    } else {
        eprintln!("openat2 fails before the sandbox; only the other calls were checked");
    }
    assert_eq!(fs::read(read.join("file")).unwrap(), b"kept");
    assert_eq!(fs::read_dir(&read).unwrap().count(), 1);
    let watches = inotify::init(inotify::CreateFlags::CLOEXEC).unwrap();
    let watch = inotify::add_watch(&watches, &read, inotify::WatchFlags::CREATE).unwrap();
    inotify::remove_watch(&watches, watch).unwrap();
    if enforced != Enforced::Not {
        assert_denied(fs::File::create(read.join("other")));
        assert_denied(fs::read("/etc/hostname"));
    }
}

fn remove_while_reading(dir: &Path) {
    fs::write(dir.join("file"), b"kept").unwrap();
    Sandbox::new()
        .tree(dir, Tree::Read)
        .allow(Syscalls::ReadFiles)
        .apply()
        .unwrap();
    let _ = fs::remove_file(dir.join("file"));
}

fn assert_denied<T: std::fmt::Debug>(result: io::Result<T>) {
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
}

/// Writes and reads a WAL database under a written tree, as the database
/// processes do, from the main thread and from one started after.
fn sqlite_through_symlink(dir: &Path) {
    fs::create_dir(dir.join("private")).unwrap();
    std::os::unix::fs::symlink("private", dir.join("state")).unwrap();
    Sandbox::new()
        .tree(dir, Tree::Write)
        .allow(Syscalls::Files)
        .apply()
        .unwrap();
    let connection = rusqlite::Connection::open(dir.join("state/store.db")).unwrap();
    connection
        .execute_batch("CREATE TABLE kept (n INTEGER);")
        .unwrap();
}

fn sqlite(dir: &Path) {
    let db = dir.join("store.db");
    Sandbox::new()
        .tree(dir, Tree::Write)
        .allow(Syscalls::Files)
        .apply()
        .unwrap();
    let connection = rusqlite::Connection::open(&db).unwrap();
    connection
        .pragma_update(None, "journal_mode", "wal")
        .unwrap();
    connection
        .execute_batch("CREATE TABLE kept (n INTEGER); INSERT INTO kept VALUES (7);")
        .unwrap();
    let read = thread::spawn(move || {
        let reader =
            rusqlite::Connection::open_with_flags(&db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        reader
            .query_row("SELECT n FROM kept", [], |row| row.get::<_, i64>(0))
            .unwrap()
    });
    assert_eq!(read.join().unwrap(), 7);
    connection
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap();
}

fn thread_after_clone3(_: &Path) {
    Sandbox::new().apply().unwrap();
    assert_eq!(thread::spawn(|| 7).join().unwrap(), 7);
}

fn process(_: &Path) {
    Sandbox::new().apply().unwrap();
    let _ = Command::new("/bin/true").status();
}

fn open_without_files(dir: &Path) {
    Sandbox::new().tree(dir, Tree::Write).apply().unwrap();
    let _ = fs::File::create(dir.join("file"));
}

fn ring_under_poll(_: &Path) {
    Sandbox::new().allow(Syscalls::Poll).apply().unwrap();
    let mut params = [0u8; 120];
    // SAFETY: `params` is a zeroed `io_uring_params`, which the kernel
    // reads and writes only within its 120 bytes.
    let ring = unsafe { libc::syscall(libc::SYS_io_uring_setup, 8, params.as_mut_ptr()) };
    assert_eq!(ring, -1);
    assert_eq!(
        io::Error::last_os_error().raw_os_error(),
        Some(libc::ENOSYS)
    );
}

fn second_thread(_: &Path) {
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let thread = thread::spawn(move || stopped.recv());
    assert!(matches!(
        Sandbox::new().apply(),
        Err(SandboxError::Threads(2))
    ));
    drop(stop);
    let _ = thread.join();
}

/// `LANDLOCK_CREATE_RULESET_VERSION` in the kernel's
/// `include/uapi/linux/landlock.h`.
const LANDLOCK_CREATE_RULESET_VERSION: libc::c_uint = 1;

/// Returns the Landlock ABI the kernel supports, 0 without Landlock.
fn landlock_abi() -> i64 {
    // SAFETY: with LANDLOCK_CREATE_RULESET_VERSION the kernel reads neither
    // pointer argument and returns the ABI version.
    let abi = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<u8>(),
            0,
            LANDLOCK_CREATE_RULESET_VERSION,
        )
    };
    abi.max(0)
}

fn connect_to_named_port(_: &Path) {
    let named = TcpListener::bind("127.0.0.1:0").unwrap();
    let other = TcpListener::bind("127.0.0.1:0").unwrap();
    let (named, other) = (named.local_addr().unwrap(), other.local_addr().unwrap());
    let ports_enforced = landlock_abi() >= 4;
    Sandbox::new().connect(named.port()).apply().unwrap();
    TcpStream::connect(named).unwrap();
    assert!(socket(libc::IPPROTO_TCP) >= 0);
    if ports_enforced {
        assert_denied(TcpStream::connect(other));
    } else {
        eprintln!("Landlock ABI below 4 enforces no ports; only connecting was checked");
    }
}

/// `IPPROTO_MPTCP` in the kernel's `include/uapi/linux/in.h`, which `libc`
/// does not define for Linux.
const IPPROTO_MPTCP: libc::c_int = 262;

/// Makes an IPv4 stream socket of `protocol`, returning its descriptor or
/// -1, and leaves it open.
fn socket(protocol: libc::c_int) -> libc::c_int {
    // SAFETY: `socket` takes no pointers.
    unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM, protocol) }
}

fn udp_with_a_port(_: &Path) {
    Sandbox::new().connect(1).apply().unwrap();
    let _ = UdpSocket::bind("127.0.0.1:0");
}

fn mptcp_with_a_port(_: &Path) {
    Sandbox::new().connect(1).apply().unwrap();
    socket(IPPROTO_MPTCP);
}

fn tcp_without_a_port(_: &Path) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    Sandbox::new().apply().unwrap();
    let _ = TcpStream::connect(address);
}

fn connect_to_named_socket(dir: &Path) {
    let (named, other) = (dir.join("named.sock"), dir.join("other.sock"));
    let _named = UnixListener::bind(&named).unwrap();
    let _other = UnixListener::bind(&other).unwrap();
    let paths_enforced = landlock_abi() >= 9;
    let enforced = Sandbox::new().connect_unix(&named).apply().unwrap();
    assert_eq!(enforced.checks_unix_paths(), paths_enforced);
    UnixStream::connect(&named).unwrap();
    if paths_enforced {
        assert_denied(UnixStream::connect(&other));
    } else {
        eprintln!("Landlock ABI below 9 checks no Unix socket paths; only connecting was checked");
    }
}

fn tcp_with_a_unix_server(dir: &Path) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let path = dir.join("server.sock");
    let _server = UnixListener::bind(&path).unwrap();
    Sandbox::new().connect_unix(&path).apply().unwrap();
    let _ = TcpStream::connect(address);
}

fn unix_datagram_with_a_unix_server(dir: &Path) {
    let path = dir.join("server.sock");
    let _server = UnixListener::bind(&path).unwrap();
    Sandbox::new().connect_unix(&path).apply().unwrap();
    let _ = UnixDatagram::unbound();
}

fn unix_with_a_port(dir: &Path) {
    let path = dir.join("server.sock");
    let _server = UnixListener::bind(&path).unwrap();
    Sandbox::new().connect(1).apply().unwrap();
    let _ = UnixStream::connect(&path);
}

fn missing_unix_server(dir: &Path) {
    let missing = dir.join("missing.sock");
    assert!(matches!(
        Sandbox::new().connect_unix(&missing).apply(),
        Err(SandboxError::Path(path, _)) if path == missing
    ));
}

fn monotonic_clock(_: &Path) {
    Sandbox::new().apply().unwrap();
    let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    assert!(now.tv_sec > 0 || now.tv_nsec > 0);
}

fn msync_probes_mapping(_: &Path) {
    use rustix::io::Errno;
    use rustix::mm::{MapFlags, MsyncFlags, ProtFlags, mmap_anonymous, msync, munmap};

    // SAFETY: `sysconf(_SC_PAGESIZE)` takes no pointers and returns the system page size.
    let len = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap();
    // SAFETY: anonymous private mapping of one page at a kernel-chosen address.
    let page = unsafe {
        mmap_anonymous(
            std::ptr::null_mut(),
            len,
            ProtFlags::READ | ProtFlags::WRITE,
            MapFlags::PRIVATE,
        )
    }
    .unwrap();
    Sandbox::new().apply().unwrap();
    // SAFETY: `page` is a page-aligned mapping of `len` bytes.
    unsafe { msync(page, len, MsyncFlags::ASYNC) }.unwrap();
    // SAFETY: `page` was returned by `mmap_anonymous` with length `len`.
    unsafe { munmap(page, len) }.unwrap();
    // SAFETY: `msync` with `MS_ASYNC` only checks whether `[page, page + len)` is mapped.
    assert_eq!(
        unsafe { msync(page, len, MsyncFlags::ASYNC) },
        Err(Errno::NOMEM)
    );
}

/// Sends one byte on `socket`, with `fd` in an `SCM_RIGHTS` message.
fn send_rights(socket: &UnixStream, fd: BorrowedFd<'_>) -> io::Result<usize> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    let fds = [fd];
    assert!(control.push(SendAncillaryMessage::ScmRights(&fds)));
    Ok(sendmsg(
        socket,
        &[IoSlice::new(b"x")],
        &mut control,
        SendFlags::empty(),
    )?)
}

/// Receives one byte on `socket`, returning the descriptors it carried.
fn receive_rights(socket: &UnixStream) -> io::Result<Vec<OwnedFd>> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let mut byte = [0];
    recvmsg(
        socket,
        &mut [IoSliceMut::new(&mut byte)],
        &mut control,
        RecvFlags::empty(),
    )?;
    Ok(control
        .drain()
        .flat_map(|message| match message {
            RecvAncillaryMessage::ScmRights(fds) => fds.collect(),
            _ => Vec::new(),
        })
        .collect())
}

fn send_rights_without_ancillary(_: &Path) {
    let (ours, _theirs) = UnixStream::pair().unwrap();
    Sandbox::new().apply().unwrap();
    let _ = send_rights(&ours, ours.as_fd());
}

fn receive_without_ancillary(_: &Path) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    send_rights(&theirs, theirs.as_fd()).unwrap();
    Sandbox::new().apply().unwrap();
    let _ = receive_rights(&ours);
}

fn rights_under_ancillary(_: &Path) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    Sandbox::new().allow(Syscalls::Ancillary).apply().unwrap();
    assert_eq!(send_rights(&theirs, theirs.as_fd()).unwrap(), 1);
    assert_eq!(receive_rights(&ours).unwrap().len(), 1);
}
