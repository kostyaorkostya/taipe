//! Non-secret UI preferences persisted in `localStorage`.

use serde::{Deserialize, Serialize};

use crate::format::TimezoneMode;

/// Color theme preference for the Web UI.
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThemeMode {
    #[default]
    System,
    Light,
    Dark,
}

impl ThemeMode {
    #[must_use]
    pub fn cycle(self) -> Self {
        match self {
            Self::System => Self::Light,
            Self::Light => Self::Dark,
            Self::Dark => Self::System,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::System => "System",
            Self::Light => "Light",
            Self::Dark => "Dark",
        }
    }

    /// Resolves the concrete dark/light state given the browser's
    /// `prefers-color-scheme: dark` match.
    pub fn is_dark(self, system_prefers_dark: bool) -> bool {
        match self {
            Self::System => system_prefers_dark,
            Self::Light => false,
            Self::Dark => true,
        }
    }
}

/// Non-secret operator UI preferences safe to persist in `localStorage`.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct UiPrefs {
    pub theme: ThemeMode,
    pub timezone: TimezoneMode,
    pub default_collapse_tools_think: bool,
    pub split_ratio: f64,
}

impl Default for UiPrefs {
    fn default() -> Self {
        Self {
            theme: ThemeMode::System,
            timezone: TimezoneMode::Local,
            default_collapse_tools_think: true,
            split_ratio: Self::DEFAULT_SPLIT_RATIO,
        }
    }
}

impl UiPrefs {
    pub const STORAGE_KEY: &str = "taipe.web_ui.prefs.v1";
    pub const DEFAULT_SPLIT_RATIO: f64 = 0.45;
    pub const MIN_SPLIT_RATIO: f64 = 0.2;
    pub const MAX_SPLIT_RATIO: f64 = 0.8;

    /// Clamps `split_ratio` into `[MIN_SPLIT_RATIO, MAX_SPLIT_RATIO]`,
    /// replacing non-finite values with [`Self::DEFAULT_SPLIT_RATIO`].
    pub fn clamp_split_ratio(ratio: f64) -> f64 {
        if !ratio.is_finite() {
            return Self::DEFAULT_SPLIT_RATIO;
        }
        ratio.clamp(Self::MIN_SPLIT_RATIO, Self::MAX_SPLIT_RATIO)
    }

    pub fn set_split_ratio(&mut self, ratio: f64) {
        self.split_ratio = Self::clamp_split_ratio(ratio);
    }

    /// Deserializes preferences from `localStorage` JSON, falling back to
    /// defaults on invalid JSON and clamping `split_ratio`.
    pub fn from_json(json: &str) -> Self {
        let mut prefs: Self = serde_json::from_str(json).unwrap_or_default();
        prefs.split_ratio = Self::clamp_split_ratio(prefs.split_ratio);
        prefs
    }

    /// Serializes preferences as compact JSON for `localStorage`.
    pub fn to_json(&self) -> String {
        let sanitized = Self {
            split_ratio: Self::clamp_split_ratio(self.split_ratio),
            ..self.clone()
        };
        serde_json::to_string(&sanitized).unwrap_or_else(|_| "{}".to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefs_round_trip_and_sanitize_corrupt_or_out_of_range_values() {
        let prefs = UiPrefs {
            theme: ThemeMode::Dark,
            timezone: TimezoneMode::Utc,
            default_collapse_tools_think: false,
            split_ratio: 0.62,
        };
        let json = prefs.to_json();
        assert_eq!(UiPrefs::from_json(&json), prefs);

        let clamped_low = UiPrefs::from_json(r#"{"split_ratio": 0.01}"#);
        assert!((clamped_low.split_ratio - UiPrefs::MIN_SPLIT_RATIO).abs() < f64::EPSILON);

        let clamped_high = UiPrefs::from_json(r#"{"split_ratio": 5.0}"#);
        assert!((clamped_high.split_ratio - UiPrefs::MAX_SPLIT_RATIO).abs() < f64::EPSILON);

        assert_eq!(UiPrefs::from_json("not json"), UiPrefs::default());
        assert_eq!(
            UiPrefs::clamp_split_ratio(f64::NAN),
            UiPrefs::DEFAULT_SPLIT_RATIO
        );
        assert_eq!(
            UiPrefs::clamp_split_ratio(f64::INFINITY),
            UiPrefs::DEFAULT_SPLIT_RATIO
        );
    }

    #[test]
    fn theme_cycles_and_resolves_dark_mode() {
        assert_eq!(ThemeMode::System.cycle(), ThemeMode::Light);
        assert_eq!(ThemeMode::Light.cycle(), ThemeMode::Dark);
        assert_eq!(ThemeMode::Dark.cycle(), ThemeMode::System);
        assert!(ThemeMode::System.is_dark(true));
        assert!(!ThemeMode::System.is_dark(false));
        assert!(!ThemeMode::Light.is_dark(true));
        assert!(ThemeMode::Dark.is_dark(false));
    }
}
