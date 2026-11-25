//! What a test's thread logs, under one subscriber for every test of a
//! binary.

use std::cell::RefCell;
use std::io;
use std::sync::Once;

thread_local! {
    static LOGGED: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Writes what is logged on a thread to that thread's [`LOGGED`].
struct ThreadLog;

impl io::Write for ThreadLog {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        LOGGED.with_borrow_mut(|logged| logged.extend_from_slice(bytes));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What this thread logs from [`Log::start`] to [`Log::take`]: a front runs
/// on its test's thread, a worker or an ACL server on a thread of its own
/// unless the test calls it directly.
pub struct Log {
    /// Bytes this thread had logged before.
    from: usize,
}

impl Log {
    /// Starts taking what this thread logs, at debug level and above.
    pub fn start() -> Self {
        static SUBSCRIBED: Once = Once::new();
        SUBSCRIBED.call_once(|| {
            let subscriber = tracing_subscriber::fmt()
                .with_writer(|| ThreadLog)
                .with_max_level(tracing::Level::DEBUG)
                .with_ansi(false)
                .finish();
            tracing::subscriber::set_global_default(subscriber).unwrap();
        });
        Self {
            from: LOGGED.with_borrow(Vec::len),
        }
    }

    /// Returns what this thread logged since [`Log::start`].
    pub fn take(self) -> String {
        let logged = LOGGED.with_borrow_mut(|logged| logged.split_off(self.from));
        String::from_utf8(logged).unwrap()
    }
}
