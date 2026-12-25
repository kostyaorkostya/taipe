use std::collections::HashMap;
use std::env;
use std::fs::File;
use std::io;
use std::net::TcpListener;
use std::os::fd::{AsFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicBool, Ordering};

use rustix::fs::{FileType, fstat};
use rustix::io::{FdFlags, fcntl_setfd};
use rustix::net::{AddressFamily, SocketType, sockopt};

/// Set once a process adopted what it inherited, as two adoptions would own
/// one descriptor twice.
static ADOPTED: AtomicBool = AtomicBool::new(false);

/// The first descriptor socket activation passes, `SD_LISTEN_FDS_START`.
const LISTEN_FDS_START: RawFd = 3;

/// The variables of socket activation, systemd's and systemfd's.
const ACTIVATION_VARS: [&str; 5] = [
    "LISTEN_PID",
    "LISTEN_PIDFDID",
    "LISTEN_FDS",
    "LISTEN_FDNAMES",
    "LISTEN_FDS_FIRST_FD",
];

/// Descriptors this process inherited from the one that started it, by
/// name, each closed when dropped untaken.
#[derive(Debug)]
pub struct Inherited {
    fds: HashMap<String, OwnedFd>,
}

#[derive(Debug, thiserror::Error)]
pub enum InheritError {
    #[error("{0} is not a list of names and descriptors, such as `listener:5,worker:6`")]
    Malformed(&'static str),
    #[error("{0} does not describe the sockets passed by socket activation")]
    Activation(&'static str),
    #[error("descriptors were adopted already")]
    Twice,
    #[error("descriptor {0} is not open, or not one to inherit")]
    NotOpen(RawFd),
    #[error("descriptor {0} is named twice")]
    Repeated(RawFd),
    #[error(
        "the name {0} names two descriptors; a socket unit should listen once, on `[::]` to take \
         IPv4 as well"
    )]
    RepeatedName(String),
    #[error("no descriptor named {0} was inherited")]
    Missing(String),
    #[error("descriptor {name} is not {expected}")]
    Kind {
        name: String,
        expected: &'static str,
    },
    #[error("cannot mark the inherited descriptors close-on-exec: {0}")]
    Mark(io::Error),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl Inherited {
    /// Adopts the descriptors `TAIPE_FDS` names, such as
    /// `listener:5,worker:6`, as the starter passes them to its processes,
    /// and unsets it.
    ///
    /// # Safety
    ///
    /// Call it before this process opens a descriptor or starts a thread,
    /// as the first thing `main` does: a descriptor the variable names
    /// must have been handed to the process when it started, and nothing in
    /// it may own one yet, or the adoption would own it a second time.
    ///
    /// # Errors
    ///
    /// Returns [`InheritError::Malformed`] if `TAIPE_FDS` is missing or not
    /// such a list, and what [`Self::adopt`] returns.
    pub unsafe fn from_starter() -> Result<Self, InheritError> {
        let named = env::var("TAIPE_FDS").map_err(|_| InheritError::Malformed("TAIPE_FDS"))?;
        // SAFETY: no other thread runs to read the environment meanwhile,
        // as the caller promises.
        unsafe { env::remove_var("TAIPE_FDS") };
        // SAFETY: as the caller promises.
        unsafe { Self::adopt(parse_named(&named)?) }
    }

    /// Adopts the sockets socket activation passed to this process: named
    /// by `LISTEN_FDNAMES` as systemd names them, or by `positional` in
    /// order when nothing names them, as systemfd passes them. Adopts none
    /// unless `LISTEN_FDS` is set and `LISTEN_PID`, when set, is this
    /// process. Unsets the variables, as `sd_listen_fds` can. Then marks
    /// close-on-exec every descriptor but standard input, output and error.
    ///
    /// # Safety
    ///
    /// As for [`Self::from_starter`].
    ///
    /// # Errors
    ///
    /// Returns [`InheritError::Activation`] if the variables do not describe
    /// sockets, or name fewer than `positional` holds, what [`Self::adopt`]
    /// returns, and [`InheritError::Mark`] if the descriptors cannot be
    /// marked.
    pub unsafe fn from_activation(positional: &[&str]) -> Result<Self, InheritError> {
        // SAFETY: as the caller promises.
        let adopted = unsafe { Self::adopt_activated(positional) }?;
        mark_close_on_exec().map_err(InheritError::Mark)?;
        Ok(adopted)
    }

    /// Adopts the sockets socket activation passed, as
    /// [`Self::from_activation`] does.
    ///
    /// # Safety
    ///
    /// As for [`Self::from_starter`].
    unsafe fn adopt_activated(positional: &[&str]) -> Result<Self, InheritError> {
        let var = |name| env::var(name).ok();
        let (count, pid, first, fd_names) = (
            var("LISTEN_FDS"),
            var("LISTEN_PID"),
            var("LISTEN_FDS_FIRST_FD"),
            var("LISTEN_FDNAMES"),
        );
        for name in ACTIVATION_VARS {
            // SAFETY: no other thread runs to read the environment meanwhile,
            // as the caller promises.
            unsafe { env::remove_var(name) };
        }
        let Some(count) = count else {
            return Ok(Self::empty());
        };
        if pid.is_some_and(|pid| {
            pid.parse::<i32>().ok() != Some(rustix::process::getpid().as_raw_nonzero().get())
        }) {
            return Ok(Self::empty());
        }
        let named = activated(&count, first.as_deref(), fd_names.as_deref(), positional)?;
        // SAFETY: as the caller promises.
        unsafe { Self::adopt(named) }
    }

    /// Owns `named`, descriptors this process was started with, marking
    /// each close-on-exec. Only one adoption succeeds in a process.
    ///
    /// # Safety
    ///
    /// Each descriptor of `named` that is open must be one nothing in the
    /// process owns.
    ///
    /// # Errors
    ///
    /// Returns [`InheritError::Twice`] after a first adoption,
    /// [`InheritError::NotOpen`] for a descriptor that is standard input,
    /// output or error, or not open, and [`InheritError::Repeated`] or
    /// [`InheritError::RepeatedName`] if a descriptor or a name is given
    /// twice.
    unsafe fn adopt(named: Vec<(String, RawFd)>) -> Result<Self, InheritError> {
        let mut seen = Vec::with_capacity(named.len());
        for (name, fd) in &named {
            if *fd < LISTEN_FDS_START {
                return Err(InheritError::NotOpen(*fd));
            }
            if seen.contains(fd) {
                return Err(InheritError::Repeated(*fd));
            }
            if named.iter().filter(|(other, _)| other == name).count() > 1 {
                return Err(InheritError::RepeatedName(name.clone()));
            }
            // SAFETY: F_GETFD reads a descriptor's flags and fails with
            // EBADF for one that is not open; it touches no memory.
            if unsafe { libc::fcntl(*fd, libc::F_GETFD) } < 0 {
                return Err(InheritError::NotOpen(*fd));
            }
            seen.push(*fd);
        }
        if ADOPTED.swap(true, Ordering::SeqCst) {
            return Err(InheritError::Twice);
        }
        let mut fds = HashMap::with_capacity(named.len());
        for (name, fd) in named {
            // SAFETY: `fd` is open and nothing in the process owns it, as
            // the caller promises; this is the process's only adoption, and
            // every number is adopted once.
            let fd = unsafe { OwnedFd::from_raw_fd(fd) };
            fcntl_setfd(&fd, FdFlags::CLOEXEC).map_err(io::Error::from)?;
            fds.insert(name, fd);
        }
        Ok(Self { fds })
    }

    fn empty() -> Self {
        Self {
            fds: HashMap::new(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.fds.is_empty()
    }

    /// Returns whether a descriptor named `name` is left to take.
    #[must_use]
    pub fn has(&self, name: &str) -> bool {
        self.fds.contains_key(name)
    }

    /// Returns the names of the descriptors left to take.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.fds.keys().map(String::as_str)
    }

    /// Takes the descriptor named `name`.
    ///
    /// # Errors
    ///
    /// Returns [`InheritError::Missing`] if none is, or it was taken.
    pub fn take(&mut self, name: &str) -> Result<OwnedFd, InheritError> {
        self.fds
            .remove(name)
            .ok_or_else(|| InheritError::Missing(name.to_owned()))
    }

    /// Takes the connected Unix stream socket named `name`.
    ///
    /// # Errors
    ///
    /// Returns what [`Self::take`] returns, and [`InheritError::Kind`] if it
    /// is not one.
    pub fn take_stream(&mut self, name: &str) -> Result<UnixStream, InheritError> {
        self.take_socket(name, &[AddressFamily::UNIX], false, "a Unix stream socket")
            .map(UnixStream::from)
    }

    /// Takes the listening TCP socket named `name`.
    ///
    /// # Errors
    ///
    /// Returns what [`Self::take`] returns, and [`InheritError::Kind`] if it
    /// is not one.
    pub fn take_listener(&mut self, name: &str) -> Result<TcpListener, InheritError> {
        let inet = [AddressFamily::INET, AddressFamily::INET6];
        self.take_socket(name, &inet, true, "a listening TCP socket")
            .map(TcpListener::from)
    }

    /// Takes the listening Unix stream socket named `name`.
    ///
    /// # Errors
    ///
    /// Returns what [`Self::take`] returns, and [`InheritError::Kind`] if it
    /// is not one.
    pub fn take_unix_listener(&mut self, name: &str) -> Result<UnixListener, InheritError> {
        let unix = [AddressFamily::UNIX];
        self.take_socket(name, &unix, true, "a listening Unix stream socket")
            .map(UnixListener::from)
    }

    /// Takes the stream socket named `name` of one of `families`, and
    /// listening if `listening` says so, or fails as not `what`.
    fn take_socket(
        &mut self,
        name: &str,
        families: &[AddressFamily],
        listening: bool,
        what: &'static str,
    ) -> Result<OwnedFd, InheritError> {
        let fd = self.take(name)?;
        let family = sockopt::socket_domain(&fd).is_ok_and(|domain| families.contains(&domain));
        let stream = sockopt::socket_type(&fd).is_ok_and(|kind| kind == SocketType::STREAM);
        let listens = !listening || sockopt::socket_acceptconn(&fd).unwrap_or(false);
        if !(family && stream && listens) {
            return Err(kind(name, what));
        }
        Ok(fd)
    }

    /// Takes the regular file named `name`, such as a memfd.
    ///
    /// # Errors
    ///
    /// Returns what [`Self::take`] returns, and [`InheritError::Kind`] if it
    /// is not one.
    pub fn take_file(&mut self, name: &str) -> Result<File, InheritError> {
        let fd = self.take(name)?;
        let regular = fstat(fd.as_fd())
            .is_ok_and(|stat| FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile);
        if !regular {
            return Err(kind(name, "a regular file"));
        }
        Ok(File::from(fd))
    }
}

/// Marks close-on-exec every descriptor of this process but standard input,
/// output and error.
fn mark_close_on_exec() -> io::Result<()> {
    // SAFETY: close_range(2) with `CLOSE_RANGE_CLOEXEC` sets the flag on the
    // open descriptors of the range; it closes none and touches no memory.
    let marked = unsafe {
        libc::syscall(
            libc::SYS_close_range,
            LISTEN_FDS_START.cast_unsigned(),
            libc::c_uint::MAX,
            libc::CLOSE_RANGE_CLOEXEC,
        )
    };
    if marked < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn kind(name: &str, expected: &'static str) -> InheritError {
    InheritError::Kind {
        name: name.to_owned(),
        expected,
    }
}

/// Parses `TAIPE_FDS`: names and descriptors, such as `listener:5,worker:6`.
fn parse_named(value: &str) -> Result<Vec<(String, RawFd)>, InheritError> {
    let malformed = || InheritError::Malformed("TAIPE_FDS");
    value
        .split(',')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, fd) = pair.split_once(':').ok_or_else(malformed)?;
            let named = !name.is_empty()
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');
            if !named {
                return Err(malformed());
            }
            Ok((name.to_owned(), fd.parse().map_err(|_| malformed())?))
        })
        .collect()
}

/// Names the `count` sockets activation passed from `first`, by `names`, a
/// list separated by colons, or else by `positional` in order.
fn activated(
    count: &str,
    first: Option<&str>,
    names: Option<&str>,
    positional: &[&str],
) -> Result<Vec<(String, RawFd)>, InheritError> {
    let count: RawFd = count
        .parse()
        .ok()
        .filter(|&count| count > 0)
        .ok_or(InheritError::Activation("LISTEN_FDS"))?;
    let first: RawFd = first.map_or(Ok(LISTEN_FDS_START), |first| {
        first
            .parse()
            .map_err(|_| InheritError::Activation("LISTEN_FDS_FIRST_FD"))
    })?;
    let names: Vec<&str> = if let Some(names) = names {
        let names: Vec<&str> = names.split(':').collect();
        if names.len() != usize::try_from(count).unwrap_or(0) {
            return Err(InheritError::Activation("LISTEN_FDNAMES"));
        }
        names
    } else {
        if usize::try_from(count).unwrap_or(0) > positional.len() {
            return Err(InheritError::Activation("LISTEN_FDS"));
        }
        positional.to_vec()
    };
    names
        .into_iter()
        .zip(0..count)
        .map(|(name, n)| {
            let fd = first
                .checked_add(n)
                .ok_or(InheritError::Activation("LISTEN_FDS"))?;
            Ok((name.to_owned(), fd))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::os::fd::IntoRawFd;

    use super::*;

    #[test]
    fn taipe_fds_names_each_descriptor() {
        assert_eq!(
            parse_named("listener:5,worker-0:6").unwrap(),
            [("listener".to_owned(), 5), ("worker-0".to_owned(), 6)]
        );
        assert_eq!(parse_named("").unwrap(), []);
        for malformed in [
            "listener",
            "listener:x",
            ":5",
            "Listener:5",
            "a b:5",
            "a:5:6",
        ] {
            assert!(parse_named(malformed).is_err(), "{malformed}");
        }
    }

    #[test]
    fn activated_sockets_are_named_by_systemd_or_by_their_order() {
        let named = |pairs: &[(&str, RawFd)]| -> Vec<(String, RawFd)> {
            pairs
                .iter()
                .map(|&(name, fd)| (name.to_owned(), fd))
                .collect()
        };
        let order = ["ingest", "query"];
        assert_eq!(
            activated("2", None, Some("query:ingest"), &order).unwrap(),
            named(&[("query", 3), ("ingest", 4)])
        );
        assert_eq!(
            activated("2", Some("7"), None, &order).unwrap(),
            named(&[("ingest", 7), ("query", 8)])
        );
        assert_eq!(
            activated("1", None, None, &order).unwrap(),
            named(&[("ingest", 3)])
        );
        assert!(matches!(
            activated("3", None, None, &order),
            Err(InheritError::Activation("LISTEN_FDS"))
        ));
        assert!(matches!(
            activated("2", None, Some("ingest"), &order),
            Err(InheritError::Activation("LISTEN_FDNAMES"))
        ));
        assert!(matches!(
            activated("0", None, None, &order),
            Err(InheritError::Activation("LISTEN_FDS"))
        ));
        assert!(matches!(
            activated("x", None, None, &order),
            Err(InheritError::Activation("LISTEN_FDS"))
        ));
        assert!(matches!(
            activated("1", Some("x"), None, &order),
            Err(InheritError::Activation("LISTEN_FDS_FIRST_FD"))
        ));
    }

    #[test]
    fn adoption_takes_each_descriptor_once_and_checks_its_kind() {
        let (ours, theirs) = UnixStream::pair().unwrap();
        let theirs = theirs.into_raw_fd();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap().into_raw_fd();
        let tcp = TcpListener::bind("127.0.0.1:0").unwrap().into_raw_fd();
        let path = std::env::temp_dir().join(format!("taipe-sys-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let admin = UnixListener::bind(&path).unwrap().into_raw_fd();
        std::fs::remove_file(&path).unwrap();
        // SAFETY: the test gave up ownership of the descriptors above, and
        // these adoptions fail before owning anything.
        let refused = unsafe {
            [
                Inherited::adopt(vec![("a".into(), theirs), ("b".into(), theirs)]),
                Inherited::adopt(vec![("a".into(), 2)]),
            ]
        };
        assert!(matches!(refused[0], Err(InheritError::Repeated(_))));
        assert!(matches!(refused[1], Err(InheritError::NotOpen(2))));
        // SAFETY: as above; this adoption owns each once.
        let mut inherited = unsafe {
            Inherited::adopt(vec![
                ("worker".into(), theirs),
                ("listener".into(), listener),
                ("tcp".into(), tcp),
                ("admin".into(), admin),
            ])
        }
        .unwrap();
        // SAFETY: an empty list owns nothing.
        let twice = unsafe { Inherited::adopt(Vec::new()) };
        assert!(matches!(twice, Err(InheritError::Twice)));
        assert!(matches!(
            inherited.take_listener("worker"),
            Err(InheritError::Kind { .. })
        ));
        assert!(matches!(
            inherited.take("worker"),
            Err(InheritError::Missing(_))
        ));
        let listener = inherited.take_listener("listener").unwrap();
        assert!(listener.local_addr().is_ok());
        assert!(matches!(
            inherited.take_unix_listener("tcp"),
            Err(InheritError::Kind { .. })
        ));
        let admin = inherited.take_unix_listener("admin").unwrap();
        assert!(admin.local_addr().is_ok());
        assert!(inherited.is_empty());

        let mut read = [0];
        assert_eq!((&ours).read(&mut read).unwrap(), 0);
    }
}
