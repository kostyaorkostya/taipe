//! Sticky overscroll gesture tracker for edge-triggered pagination.

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OverscrollTarget {
    ShowEarlier,
    ShowLater,
    SearchMore,
    SessionsMore,
    SessionMore,
}

impl OverscrollTarget {
    pub fn footer_slot(self) -> &'static str {
        match self {
            Self::ShowEarlier => "show-earlier-host",
            Self::ShowLater => "show-later-host",
            Self::SearchMore => "hits-footer",
            Self::SessionsMore => "sessions-footer",
            Self::SessionMore => "session-reader-footer",
        }
    }

    pub fn prompt_label(self) -> &'static str {
        match self {
            Self::ShowEarlier => "Keep scrolling to load 10 earlier...",
            Self::ShowLater => "Keep scrolling to load 10 later...",
            Self::SearchMore | Self::SessionsMore | Self::SessionMore => {
                "Keep scrolling to load more..."
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum OverscrollUpdate {
    None,
    Progress {
        target: OverscrollTarget,
        ratio: f64,
    },
    Cleared(OverscrollTarget),
    Trigger(OverscrollTarget),
}

#[derive(Clone, Default, PartialEq, Debug)]
pub struct OverscrollTracker {
    active: Option<OverscrollTarget>,
    accumulated: f64,
    last_event_ms: Option<u64>,
    in_momentum_tail: bool,
}

impl OverscrollTracker {
    pub const EDGE_PAUSE_MS: u64 = 220;
    pub const IDLE_RESET_MS: u64 = 350;
    pub const THRESHOLD_PX: f64 = 200.0;

    pub fn active_target(&self) -> Option<OverscrollTarget> {
        self.active
    }

    pub fn reset(&mut self) -> Option<OverscrollTarget> {
        let prev = self.active.take();
        self.accumulated = 0.0;
        prev
    }

    pub fn on_scroll_move(&mut self, now_ms: u64) -> OverscrollUpdate {
        self.in_momentum_tail = true;
        self.last_event_ms = Some(now_ms);
        self.reset()
            .map_or(OverscrollUpdate::None, OverscrollUpdate::Cleared)
    }

    pub fn on_edge_wheel(
        &mut self,
        target: OverscrollTarget,
        delta_px: f64,
        now_ms: u64,
    ) -> OverscrollUpdate {
        if !delta_px.is_finite() || delta_px <= 0.0 {
            return OverscrollUpdate::None;
        }

        if self.in_momentum_tail {
            let elapsed = self
                .last_event_ms
                .map_or(Self::EDGE_PAUSE_MS, |prev| now_ms.saturating_sub(prev));
            if elapsed < Self::EDGE_PAUSE_MS {
                self.last_event_ms = Some(now_ms);
                return OverscrollUpdate::None;
            }
            self.in_momentum_tail = false;
        }

        let timed_out = self
            .last_event_ms
            .is_some_and(|prev| now_ms.saturating_sub(prev) >= Self::IDLE_RESET_MS);
        if timed_out || self.active != Some(target) {
            self.accumulated = 0.0;
            self.active = Some(target);
        }

        self.last_event_ms = Some(now_ms);
        self.accumulated += delta_px;

        if self.accumulated >= Self::THRESHOLD_PX {
            self.active = None;
            self.accumulated = 0.0;
            self.in_momentum_tail = true;
            return OverscrollUpdate::Trigger(target);
        }

        let ratio = (self.accumulated / Self::THRESHOLD_PX).clamp(0.0, 1.0);
        OverscrollUpdate::Progress { target, ratio }
    }

    pub fn on_idle_check(&mut self, now_ms: u64) -> OverscrollUpdate {
        let Some(target) = self.active else {
            return OverscrollUpdate::None;
        };
        let elapsed = self
            .last_event_ms
            .map_or(Self::IDLE_RESET_MS, |prev| now_ms.saturating_sub(prev));
        if elapsed >= Self::IDLE_RESET_MS {
            self.active = None;
            self.accumulated = 0.0;
            OverscrollUpdate::Cleared(target)
        } else {
            OverscrollUpdate::None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absorbs_flick_momentum_until_edge_pause_then_triggers_at_threshold() {
        let mut tracker = OverscrollTracker::default();
        assert_eq!(tracker.on_scroll_move(1_000), OverscrollUpdate::None);

        for t in [1_050, 1_150, 1_250, 1_350] {
            assert_eq!(
                tracker.on_edge_wheel(OverscrollTarget::ShowLater, 120.0, t),
                OverscrollUpdate::None,
                "continuous inertia tick at {t} must not arm overscroll"
            );
        }

        assert_eq!(
            tracker.on_edge_wheel(OverscrollTarget::ShowLater, 100.0, 1_600),
            OverscrollUpdate::Progress {
                target: OverscrollTarget::ShowLater,
                ratio: 0.5,
            }
        );
        assert_eq!(tracker.active_target(), Some(OverscrollTarget::ShowLater));

        assert_eq!(
            tracker.on_edge_wheel(OverscrollTarget::ShowLater, 100.0, 1_700),
            OverscrollUpdate::Trigger(OverscrollTarget::ShowLater)
        );
        assert_eq!(tracker.active_target(), None);

        assert_eq!(
            tracker.on_edge_wheel(OverscrollTarget::ShowLater, 250.0, 1_750),
            OverscrollUpdate::None,
            "post-trigger inertia must be absorbed"
        );
    }

    #[test]
    fn resets_on_idle_timeout_scroll_away_or_target_switch() {
        let mut tracker = OverscrollTracker::default();
        assert_eq!(
            tracker.on_edge_wheel(OverscrollTarget::ShowEarlier, 80.0, 100),
            OverscrollUpdate::Progress {
                target: OverscrollTarget::ShowEarlier,
                ratio: 0.4,
            }
        );
        assert_eq!(tracker.on_idle_check(300), OverscrollUpdate::None);
        assert_eq!(
            tracker.on_idle_check(450),
            OverscrollUpdate::Cleared(OverscrollTarget::ShowEarlier)
        );
        assert_eq!(tracker.on_idle_check(600), OverscrollUpdate::None);

        let _ = tracker.on_edge_wheel(OverscrollTarget::SearchMore, 80.0, 1_000);
        assert_eq!(
            tracker.on_scroll_move(1_050),
            OverscrollUpdate::Cleared(OverscrollTarget::SearchMore)
        );

        let _ = tracker.on_edge_wheel(OverscrollTarget::SessionsMore, 60.0, 2_000);
        assert_eq!(
            tracker.on_edge_wheel(OverscrollTarget::SessionMore, 100.0, 2_050),
            OverscrollUpdate::Progress {
                target: OverscrollTarget::SessionMore,
                ratio: 0.5,
            }
        );
        assert_eq!(
            tracker.on_edge_wheel(OverscrollTarget::SessionMore, -10.0, 2_060),
            OverscrollUpdate::None
        );
        assert_eq!(
            tracker.on_edge_wheel(OverscrollTarget::SessionMore, f64::NAN, 2_060),
            OverscrollUpdate::None
        );
    }

    #[test]
    fn maps_targets_to_footer_slots_and_labels() {
        assert_eq!(
            OverscrollTarget::ShowEarlier.footer_slot(),
            "show-earlier-host"
        );
        assert_eq!(OverscrollTarget::ShowLater.footer_slot(), "show-later-host");
        assert_eq!(OverscrollTarget::SearchMore.footer_slot(), "hits-footer");
        assert_eq!(
            OverscrollTarget::SessionsMore.footer_slot(),
            "sessions-footer"
        );
        assert_eq!(
            OverscrollTarget::SessionMore.footer_slot(),
            "session-reader-footer"
        );
        assert!(
            OverscrollTarget::ShowEarlier
                .prompt_label()
                .contains("earlier")
        );
        assert!(OverscrollTarget::ShowLater.prompt_label().contains("later"));
        assert!(OverscrollTarget::SearchMore.prompt_label().contains("more"));
    }
}
