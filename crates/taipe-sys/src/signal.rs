use std::io;
use std::mem::{self, MaybeUninit};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};

/// Signals this process reads from a descriptor rather than takes by their
/// default actions (signalfd(2)).
#[derive(Debug)]
pub struct SignalFd {
    fd: OwnedFd,
}

impl SignalFd {
    /// Blocks `signals` in the calling thread and returns a descriptor that
    /// is readable while one is pending. Call it before starting any other
    /// thread, which would inherit the mask from the thread that starts it
    /// and might otherwise take the signal by its default action. Processes
    /// it then runs keep the mask, as std does not reset it.
    ///
    /// # Errors
    ///
    /// Returns the error of blocking the signals or creating the descriptor.
    pub fn new(signals: &[i32]) -> io::Result<Self> {
        let set = sigset(signals)?;
        // SAFETY: -1 asks for a new descriptor for an initialised set.
        let fd =
            unsafe { libc::signalfd(-1, &raw const set, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `signalfd` returned a new descriptor that nothing else owns.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        // Blocked once the descriptor exists, so that a failure leaves the
        // signals to their default actions rather than blocked and unread.
        // SAFETY: `set` is an initialised set, and the old mask is not asked
        // for.
        let blocked =
            unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &raw const set, std::ptr::null_mut()) };
        if blocked != 0 {
            return Err(io::Error::from_raw_os_error(blocked));
        }
        Ok(Self { fd })
    }

    /// Returns the signals pending, taking them, or none if none is.
    ///
    /// # Errors
    ///
    /// Returns the error of reading the descriptor.
    pub fn take(&self) -> io::Result<Vec<i32>> {
        let mut signals = Vec::new();
        loop {
            let mut info = MaybeUninit::<libc::signalfd_siginfo>::uninit();
            let size = mem::size_of::<libc::signalfd_siginfo>();
            // SAFETY: reads at most `size` bytes into `info`, which holds as
            // many.
            let read = unsafe { libc::read(self.fd.as_raw_fd(), info.as_mut_ptr().cast(), size) };
            if read < 0 {
                let error = io::Error::last_os_error();
                return match error.kind() {
                    io::ErrorKind::WouldBlock => Ok(signals),
                    io::ErrorKind::Interrupted => continue,
                    _ => Err(error),
                };
            }
            if usize::try_from(read).ok() != Some(size) {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "a signalfd read returned part of a record",
                ));
            }
            // SAFETY: the kernel wrote a whole record.
            let info = unsafe { info.assume_init() };
            signals.push(i32::try_from(info.ssi_signo).unwrap_or(i32::MAX));
        }
    }
}

impl AsFd for SignalFd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

fn sigset(signals: &[i32]) -> io::Result<libc::sigset_t> {
    let mut set = MaybeUninit::<libc::sigset_t>::uninit();
    // SAFETY: `sigemptyset` initialises the set it is given.
    if unsafe { libc::sigemptyset(set.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    for &signal in signals {
        // SAFETY: the set is initialised; an invalid signal fails with EINVAL.
        if unsafe { libc::sigaddset(set.as_mut_ptr(), signal) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    // SAFETY: initialised by `sigemptyset` above.
    Ok(unsafe { set.assume_init() })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_blocked_signal_is_read_rather_than_taken() {
        let signals = SignalFd::new(&[libc::SIGUSR1]).unwrap();
        assert_eq!(signals.take().unwrap(), []);
        // SAFETY: sends SIGUSR1 to this thread, which blocks it.
        assert_eq!(
            unsafe { libc::pthread_kill(libc::pthread_self(), libc::SIGUSR1) },
            0
        );
        assert_eq!(signals.take().unwrap(), [libc::SIGUSR1]);
        assert_eq!(signals.take().unwrap(), []);
    }

    #[test]
    fn an_invalid_signal_is_refused() {
        assert!(SignalFd::new(&[0x7fff]).is_err());
    }
}
