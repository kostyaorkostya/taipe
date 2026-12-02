use std::fmt;
use std::sync::Arc;

use super::SearchError;

/// When a search is to stop before it finishes: once any of its conditions
/// holds, such as a deadline passing by its caller's clock or the search
/// being cancelled. Cloning it shares the conditions.
#[derive(Clone)]
pub struct Interrupt {
    stops: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

impl Interrupt {
    /// Never stops a search.
    pub const NEVER: Self = Self { stops: None };

    /// Also stops a search once `stops` returns `true`. It is asked from the
    /// searching thread, often: once per doc a search considers.
    #[must_use]
    pub fn or_when(self, stops: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        let stops: Arc<dyn Fn() -> bool + Send + Sync> = match self.stops {
            None => Arc::new(stops),
            Some(earlier) => Arc::new(move || earlier() || stops()),
        };
        Self { stops: Some(stops) }
    }

    /// Returns whether one of its conditions holds.
    #[must_use]
    pub fn interrupted(&self) -> bool {
        self.stops.as_ref().is_some_and(|stops| stops())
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
            .field("stoppable", &self.stops.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::Interrupt;
    use crate::search::SearchError;

    #[test]
    fn never_and_a_condition_that_does_not_hold_do_not_interrupt() {
        assert!(Interrupt::NEVER.check().is_ok());
        assert!(!Interrupt::NEVER.or_when(|| false).interrupted());
    }

    #[test]
    fn a_condition_that_holds_interrupts_whatever_the_others_say() {
        for interrupt in [
            Interrupt::NEVER.or_when(|| true),
            Interrupt::NEVER.or_when(|| true).or_when(|| false),
            Interrupt::NEVER.or_when(|| false).or_when(|| true),
        ] {
            assert!(
                matches!(interrupt.check(), Err(SearchError::Interrupted)),
                "{interrupt:?}"
            );
        }
    }

    #[test]
    fn every_condition_counts_and_clones_share_them() {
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
