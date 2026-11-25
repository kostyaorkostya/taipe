use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use super::SearchError;

/// When a search is to stop before it finishes: once its deadline passes or
/// once it is cancelled. Cloning it shares the cancellation.
#[derive(Clone)]
pub struct Interrupt {
    deadline: Option<Instant>,
    cancelled: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

impl Interrupt {
    /// Never stops a search.
    pub const NEVER: Self = Self {
        deadline: None,
        cancelled: None,
    };

    /// Stops a search once `deadline` passes, if there is one.
    #[must_use]
    pub fn new(deadline: Option<Instant>) -> Self {
        Self {
            deadline,
            cancelled: None,
        }
    }

    /// Also stops a search once `deadline` passes.
    #[must_use]
    pub fn or_by(self, deadline: Instant) -> Self {
        Self {
            deadline: Some(self.deadline.map_or(deadline, |own| own.min(deadline))),
            cancelled: self.cancelled,
        }
    }

    /// Also stops a search once `cancelled` returns `true`. It is asked from
    /// the searching thread, often: once per doc a search considers.
    #[must_use]
    pub fn or_when(self, cancelled: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        let cancelled: Arc<dyn Fn() -> bool + Send + Sync> = match self.cancelled {
            None => Arc::new(cancelled),
            Some(earlier) => Arc::new(move || earlier() || cancelled()),
        };
        Self {
            deadline: self.deadline,
            cancelled: Some(cancelled),
        }
    }

    /// Returns whether the deadline has passed or the search is cancelled.
    #[must_use]
    pub fn interrupted(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
            || self.cancelled.as_ref().is_some_and(|cancelled| cancelled())
    }

    /// # Errors
    ///
    /// Returns [`SearchError::Interrupted`] if [`interrupted`](Self::interrupted).
    pub fn check(&self) -> Result<(), SearchError> {
        if self.interrupted() {
            Err(SearchError::Interrupted)
        } else {
            Ok(())
        }
    }
}

impl fmt::Debug for Interrupt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Interrupt")
            .field("deadline", &self.deadline)
            .field("cancellable", &self.cancelled.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use super::Interrupt;
    use crate::search::SearchError;

    #[test]
    fn never_and_a_future_deadline_do_not_interrupt() {
        assert!(Interrupt::NEVER.check().is_ok());
        let later = Instant::now() + Duration::from_secs(3600);
        assert!(!Interrupt::new(Some(later)).interrupted());
        assert!(!Interrupt::new(None).or_when(|| false).interrupted());
    }

    #[test]
    fn a_passed_deadline_interrupts() {
        assert!(matches!(
            Interrupt::new(Some(Instant::now())).check(),
            Err(SearchError::Interrupted)
        ));
    }

    #[test]
    fn the_earlier_of_two_deadlines_interrupts_and_a_cancellation_is_kept() {
        let (now, later) = (Instant::now(), Instant::now() + Duration::from_secs(3600));
        for interrupt in [
            Interrupt::new(Some(now)).or_by(later),
            Interrupt::new(Some(later)).or_by(now),
            Interrupt::NEVER.or_by(now),
        ] {
            assert!(interrupt.interrupted(), "{interrupt:?}");
        }
        assert!(!Interrupt::new(Some(later)).or_by(later).interrupted());
        assert!(Interrupt::NEVER.or_when(|| true).or_by(later).interrupted());
    }

    #[test]
    fn every_cancellation_counts_and_clones_share_them() {
        let flag = Arc::new(AtomicBool::new(false));
        let watched = Arc::clone(&flag);
        let interrupt = Interrupt::NEVER
            .or_when(move || watched.load(Ordering::Relaxed))
            .or_when(|| false);
        let clone = interrupt.clone();
        assert!(!clone.interrupted());
        flag.store(true, Ordering::Relaxed);
        assert!(interrupt.interrupted());
        assert!(clone.interrupted());
    }
}
