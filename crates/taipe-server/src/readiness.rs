//! What the starter tells systemd of the server's start: `READY=1` once
//! every process has been seen serving, and `STATUS=` naming the processes
//! that do not serve.

use std::ffi::OsStr;
use std::io;
use std::time::Duration;

use taipe_core::clock::Instant;
use tracing::warn;

use crate::Process;

/// What the starter read of a process's page at a wake.
#[derive(Clone, Copy, Debug)]
pub struct Reading {
    pub process: Process,
    /// Whether the process runs and the starter is not killing it.
    pub watched: bool,
    /// Whether its page's serving slot is set.
    pub slot: bool,
}

/// One datagram to systemd.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Notice {
    pub ready: bool,
    pub status: String,
}

/// Where the starter's notices go.
pub trait Notify {
    /// Sends `notice` as one datagram.
    ///
    /// # Errors
    ///
    /// Returns the error of sending it.
    fn notify(&self, notice: &Notice) -> io::Result<()>;
}

/// Sends to the socket at the filesystem path `NOTIFY_SOCKET` holds, as
/// `sd_notify(3)` states for such an address; an abstract (`@`) or a
/// `vsock:` address is taken as a relative path and not reached.
pub struct SdNotify;

impl Notify for SdNotify {
    fn notify(&self, notice: &Notice) -> io::Result<()> {
        let status = sd_notify::NotifyState::Status(&notice.status);
        if notice.ready {
            sd_notify::notify(&[sd_notify::NotifyState::Ready, status])
        } else {
            sd_notify::notify(&[status])
        }
    }
}

impl SdNotify {
    /// The variable that names systemd's socket for notices.
    pub const SOCKET_VAR: &str = "NOTIFY_SOCKET";
}

/// The readiness of one process.
struct Tracked {
    process: Process,
    /// Whether a reading found its slot set since the incarnation began.
    served: bool,
    /// Whether it served at the last reading.
    serving: bool,
    /// Whether the starter looks at it on its own schedule: from its start
    /// until a reading finds its slot set, or finds that it does not run or
    /// that the starter kills it.
    waiting: bool,
    /// When the next look is due; none past the last instant.
    next: Option<Instant>,
    interval: Duration,
}

/// When the starter sends what to systemd, and when it wakes to read the
/// serving slots for it.
pub struct Readiness {
    tracked: Vec<Tracked>,
    notify: Option<Box<dyn Notify>>,
    /// The ceiling of the intervals between looks once `READY=1` can no
    /// longer go out.
    ceiling: Duration,
    ready_sent: bool,
    stopping: bool,
    last_status: Option<Vec<Process>>,
}

impl Readiness {
    /// The first look at a process after its start.
    pub const FIRST_LOOK: Duration = Duration::from_millis(100);
    /// The ceiling of the intervals between looks while `READY=1` may still
    /// go out.
    pub const READY_CEILING: Duration = Duration::from_secs(1);

    /// Returns the readiness of `processes`, the incarnation's, none of them
    /// started yet, which sends through `notify` if given and else sends
    /// nothing.
    pub fn new(
        processes: impl Iterator<Item = Process>,
        notify: Option<Box<dyn Notify>>,
        heartbeat_timeout: Duration,
    ) -> Self {
        Self {
            tracked: processes
                .map(|process| Tracked {
                    process,
                    served: false,
                    serving: false,
                    waiting: false,
                    next: None,
                    interval: Self::FIRST_LOOK,
                })
                .collect(),
            notify,
            ceiling: (heartbeat_timeout / 4).max(Self::FIRST_LOOK),
            ready_sent: false,
            stopping: false,
            last_status: None,
        }
    }

    /// Returns the readiness of `processes` as [`Self::new`] does, sending
    /// through [`SdNotify`] if `socket`, the value of
    /// [`SdNotify::SOCKET_VAR`] in the starter's environment, is there.
    pub fn of_environment(
        socket: Option<&OsStr>,
        processes: impl Iterator<Item = Process>,
        heartbeat_timeout: Duration,
    ) -> Self {
        let notify = socket.map(|_| Box::new(SdNotify) as Box<dyn Notify>);
        Self::new(processes, notify, heartbeat_timeout)
    }

    fn tracked(&mut self, process: Process) -> Option<&mut Tracked> {
        self.tracked
            .iter_mut()
            .find(|tracked| tracked.process == process)
    }

    /// Notes that `process` started at `now`.
    pub fn started(&mut self, process: Process, now: Instant) {
        if let Some(tracked) = self.tracked(process) {
            tracked.waiting = true;
            tracked.interval = Self::FIRST_LOOK;
            tracked.next = now.checked_add(Self::FIRST_LOOK);
        }
    }

    /// Notes what the page of `process` held just before the starter
    /// clears it for a start.
    pub fn saw(&mut self, process: Process, slot: bool) {
        if let Some(tracked) = self.tracked(process) {
            tracked.served |= slot;
        }
    }

    /// Whether `READY=1` may still go out.
    fn may_send_ready(&self) -> bool {
        self.notify.is_some() && !self.ready_sent && !self.stopping
    }

    /// Takes the `readings` of a wake at `now`, after the starter reaped
    /// its exits, and sends what they call for.
    pub fn look(&mut self, now: Instant, readings: &[Reading], stopping: bool) {
        for reading in readings {
            if let Some(tracked) = self.tracked(reading.process) {
                tracked.served |= reading.slot;
                tracked.serving = reading.watched && reading.slot;
                if reading.slot || !reading.watched {
                    tracked.waiting = false;
                }
            }
        }
        let ceiling = if self.may_send_ready() {
            Self::READY_CEILING
        } else {
            self.ceiling
        };
        for tracked in &mut self.tracked {
            if tracked.waiting && tracked.next.is_some_and(|next| now >= next) {
                tracked.interval = (tracked.interval * 2).min(ceiling);
                tracked.next = now.checked_add(tracked.interval);
            }
        }
        if stopping {
            if !self.stopping {
                self.stopping = true;
                self.send(&Notice {
                    ready: false,
                    status: "stopping".into(),
                });
            }
            return;
        }
        let not_serving: Vec<Process> = self
            .tracked
            .iter()
            .filter(|tracked| !tracked.serving)
            .map(|tracked| tracked.process)
            .collect();
        let ready = !self.ready_sent && self.tracked.iter().all(|tracked| tracked.served);
        if !ready && self.last_status.as_ref() == Some(&not_serving) {
            return;
        }
        let status = if not_serving.is_empty() {
            "every process serves".to_owned()
        } else {
            let names: Vec<&str> = not_serving.iter().map(|process| process.name()).collect();
            format!("not serving: {}", names.join(", "))
        };
        self.ready_sent |= ready;
        self.last_status = Some(not_serving);
        self.send(&Notice { ready, status });
    }

    fn send(&self, notice: &Notice) {
        if let Some(notify) = &self.notify
            && let Err(error) = notify.notify(notice)
        {
            warn!(%error, "cannot notify systemd");
        }
    }

    /// Returns each process of the incarnation with whether it did not
    /// serve at the last reading.
    pub fn not_serving(&self) -> impl Iterator<Item = (Process, bool)> + '_ {
        self.tracked
            .iter()
            .map(|tracked| (tracked.process, !tracked.serving))
    }

    /// Returns when the starter next looks at a process on its own
    /// schedule, if it does.
    pub fn deadline(&self) -> Option<Instant> {
        if self.stopping {
            return None;
        }
        self.tracked
            .iter()
            .filter(|tracked| tracked.waiting)
            .filter_map(|tracked| tracked.next)
            .min()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use super::*;

    const AT: Instant = Instant::from_nanos(1_000_000_000);
    const TIMEOUT: Duration = Duration::from_secs(600);
    const A: Process = Process::Indexer;
    const B: Process = Process::Admin;

    /// Records what is sent, failing each send while `failing` holds.
    #[derive(Clone, Default)]
    struct Recorder {
        sent: Rc<RefCell<Vec<Notice>>>,
        failing: Rc<RefCell<bool>>,
    }

    impl Notify for Recorder {
        fn notify(&self, notice: &Notice) -> io::Result<()> {
            self.sent.borrow_mut().push(notice.clone());
            if *self.failing.borrow() {
                return Err(io::Error::from(io::ErrorKind::ConnectionRefused));
            }
            Ok(())
        }
    }

    impl Recorder {
        fn taken(&self) -> Vec<Notice> {
            self.sent.borrow_mut().drain(..).collect()
        }
    }

    fn notice(ready: bool, status: &str) -> Notice {
        Notice {
            ready,
            status: status.into(),
        }
    }

    fn readiness() -> (Readiness, Recorder) {
        let recorder = Recorder::default();
        let readiness = Readiness::new(
            [A, B].into_iter(),
            Some(Box::new(recorder.clone())),
            TIMEOUT,
        );
        (readiness, recorder)
    }

    fn reading(process: Process, watched: bool, slot: bool) -> Reading {
        Reading {
            process,
            watched,
            slot,
        }
    }

    fn started(readiness: &mut Readiness) {
        readiness.started(A, AT);
        readiness.started(B, AT);
    }

    #[test]
    fn ready_goes_out_once_at_the_reading_that_first_sees_the_last_process_serve() {
        let (mut readiness, recorder) = readiness();
        started(&mut readiness);
        readiness.look(
            AT,
            &[reading(A, true, false), reading(B, true, false)],
            false,
        );
        assert_eq!(
            recorder.taken(),
            [notice(false, "not serving: indexer, admin")]
        );
        readiness.look(
            AT,
            &[reading(A, true, true), reading(B, true, false)],
            false,
        );
        assert_eq!(recorder.taken(), [notice(false, "not serving: admin")]);
        readiness.look(
            AT,
            &[reading(A, true, true), reading(B, true, false)],
            false,
        );
        assert_eq!(recorder.taken(), []);
        readiness.look(AT, &[reading(A, true, true), reading(B, true, true)], false);
        assert_eq!(recorder.taken(), [notice(true, "every process serves")]);
        readiness.look(AT, &[reading(A, true, true), reading(B, true, true)], false);
        assert_eq!(recorder.taken(), []);
    }

    #[test]
    fn a_restart_after_ready_changes_the_status_and_sends_no_second_ready() {
        let (mut readiness, recorder) = readiness();
        started(&mut readiness);
        readiness.look(AT, &[reading(A, true, true), reading(B, true, true)], false);
        assert_eq!(recorder.taken(), [notice(true, "every process serves")]);
        readiness.look(
            AT,
            &[reading(A, true, true), reading(B, false, true)],
            false,
        );
        assert_eq!(recorder.taken(), [notice(false, "not serving: admin")]);
        assert_eq!(
            readiness.not_serving().collect::<Vec<_>>(),
            [(A, false), (B, true)]
        );
        readiness.saw(B, true);
        readiness.started(B, AT);
        readiness.look(
            AT,
            &[reading(A, true, true), reading(B, true, false)],
            false,
        );
        assert_eq!(recorder.taken(), []);
        readiness.look(AT, &[reading(A, true, true), reading(B, true, true)], false);
        assert_eq!(recorder.taken(), [notice(false, "every process serves")]);
    }

    #[test]
    fn a_slot_read_set_at_reap_counts_the_process_as_served() {
        let (mut readiness, recorder) = readiness();
        started(&mut readiness);
        readiness.look(
            AT,
            &[reading(A, false, true), reading(B, true, true)],
            false,
        );
        assert_eq!(recorder.taken(), [notice(true, "not serving: indexer")]);
    }

    #[test]
    fn a_slot_read_set_before_its_page_is_cleared_counts_the_process_as_served() {
        let (mut readiness, recorder) = readiness();
        started(&mut readiness);
        readiness.look(
            AT,
            &[reading(A, false, false), reading(B, true, true)],
            false,
        );
        assert_eq!(recorder.taken(), [notice(false, "not serving: indexer")]);
        readiness.saw(A, true);
        readiness.started(A, AT);
        readiness.look(
            AT,
            &[reading(A, true, false), reading(B, true, true)],
            false,
        );
        assert_eq!(recorder.taken(), [notice(true, "not serving: indexer")]);
    }

    #[test]
    fn a_slot_cleared_after_it_was_read_set_holds_back_no_ready() {
        let (mut readiness, recorder) = readiness();
        started(&mut readiness);
        readiness.look(
            AT,
            &[reading(A, true, true), reading(B, true, false)],
            false,
        );
        readiness.look(
            AT,
            &[reading(A, true, false), reading(B, true, false)],
            false,
        );
        assert_eq!(
            recorder.taken(),
            [
                notice(false, "not serving: admin"),
                notice(false, "not serving: indexer, admin")
            ]
        );
        readiness.look(
            AT,
            &[reading(A, true, false), reading(B, true, true)],
            false,
        );
        assert_eq!(recorder.taken(), [notice(true, "not serving: indexer")]);
    }

    #[test]
    fn stopping_is_sent_once_with_nothing_after_it_and_no_ready() {
        let (mut readiness, recorder) = readiness();
        started(&mut readiness);
        readiness.look(AT, &[reading(A, true, true), reading(B, true, false)], true);
        readiness.look(AT, &[reading(A, true, true), reading(B, true, true)], true);
        readiness.look(
            AT,
            &[reading(A, false, true), reading(B, false, true)],
            true,
        );
        assert_eq!(recorder.taken(), [notice(false, "stopping")]);
        assert_eq!(readiness.deadline(), None);
    }

    #[test]
    fn a_failed_send_counts_as_sent() {
        let (mut readiness, recorder) = readiness();
        started(&mut readiness);
        *recorder.failing.borrow_mut() = true;
        readiness.look(AT, &[reading(A, true, true), reading(B, true, true)], false);
        assert_eq!(recorder.taken(), [notice(true, "every process serves")]);
        readiness.look(AT, &[reading(A, true, true), reading(B, true, true)], false);
        assert_eq!(recorder.taken(), []);
    }

    /// The most looks a test's schedule takes, far above any test's count.
    const LOOKS_AT_MOST: usize = 100;

    /// Returns how long after `AT` the schedule looks at `A`, started at
    /// `AT` and never read serving, up to `until`.
    ///
    /// # Panics
    ///
    /// Panics past [`LOOKS_AT_MOST`] looks, as a look that does not move the
    /// next one would never reach `until`.
    fn looks(readiness: &mut Readiness, until: Instant) -> Vec<Duration> {
        readiness.started(A, AT);
        let mut looks = Vec::new();
        while let Some(next) = readiness.deadline()
            && next <= until
        {
            assert!(
                looks.len() < LOOKS_AT_MOST,
                "more than {LOOKS_AT_MOST} looks before {until:?}: {:?}",
                &looks[..10]
            );
            looks.push(next.saturating_duration_since(AT));
            readiness.look(next, &[reading(A, true, false)], false);
        }
        looks
    }

    fn millis(millis: &[u64]) -> Vec<Duration> {
        millis.iter().copied().map(Duration::from_millis).collect()
    }

    fn gaps(looks: &[Duration]) -> Vec<Duration> {
        looks
            .windows(2)
            .map(|pair| pair[1].saturating_sub(pair[0]))
            .collect()
    }

    #[test]
    fn looks_double_to_a_second_while_ready_may_still_go_out() {
        let (mut readiness, _recorder) = readiness();
        assert_eq!(
            looks(&mut readiness, AT + Duration::from_millis(4_500)),
            millis(&[100, 300, 700, 1_500, 2_500, 3_500, 4_500])
        );
    }

    #[test]
    fn without_a_notify_socket_there_is_no_notifier_and_looks_double_to_a_quarter_of_the_timeout() {
        let mut readiness = Readiness::of_environment(None, [A].into_iter(), TIMEOUT);
        assert!(readiness.notify.is_none());
        let looks = looks(&mut readiness, AT + Duration::from_secs(1_000));
        assert_eq!(looks[..4], millis(&[100, 300, 700, 1_500]));
        let gaps = gaps(&looks);
        assert_eq!(gaps.iter().max(), Some(&(TIMEOUT / 4)));
        assert_eq!(gaps[gaps.len() - 2..], [TIMEOUT / 4, TIMEOUT / 4]);
    }

    #[test]
    fn with_a_notify_socket_looks_double_to_a_second_until_ready() {
        let socket = OsStr::new("/run/systemd/notify");
        let mut readiness = Readiness::of_environment(Some(socket), [A].into_iter(), TIMEOUT);
        assert!(readiness.notify.is_some());
        let gaps = gaps(&looks(&mut readiness, AT + Duration::from_secs(10)));
        assert_eq!(gaps.iter().max(), Some(&Readiness::READY_CEILING));
    }

    #[test]
    fn a_look_due_past_the_last_instant_is_no_look() {
        let last = Instant::from_nanos(u64::MAX);
        let (mut readiness, _recorder) = readiness();
        readiness.started(A, last);
        assert_eq!(readiness.deadline(), None);
        readiness.started(B, AT);
        readiness.look(
            last,
            &[reading(A, true, false), reading(B, true, false)],
            false,
        );
        assert_eq!(readiness.deadline(), None);
    }

    #[test]
    fn after_ready_looks_double_to_a_quarter_of_the_timeout() {
        let (mut readiness, recorder) = readiness();
        started(&mut readiness);
        readiness.look(AT, &[reading(A, true, true), reading(B, true, true)], false);
        assert!(recorder.taken()[0].ready);
        let gaps = gaps(&looks(&mut readiness, AT + Duration::from_secs(500)));
        assert_eq!(gaps.iter().max(), Some(&(TIMEOUT / 4)));
    }

    #[test]
    fn no_look_once_a_process_is_read_serving_or_not_running() {
        let (mut readiness, _recorder) = readiness();
        assert_eq!(readiness.deadline(), None);
        started(&mut readiness);
        assert_eq!(readiness.deadline(), Some(AT + Readiness::FIRST_LOOK));
        readiness.look(
            AT,
            &[reading(A, true, true), reading(B, false, false)],
            false,
        );
        assert_eq!(readiness.deadline(), None);
        readiness.look(
            AT,
            &[reading(A, true, false), reading(B, false, false)],
            false,
        );
        assert_eq!(readiness.deadline(), None);
    }

    #[test]
    fn a_wake_before_a_look_is_due_moves_no_look() {
        let (mut readiness, _recorder) = readiness();
        started(&mut readiness);
        let soon = AT + Readiness::FIRST_LOOK / 2;
        readiness.look(
            soon,
            &[reading(A, true, false), reading(B, true, false)],
            false,
        );
        assert_eq!(readiness.deadline(), Some(AT + Readiness::FIRST_LOOK));
    }
}
