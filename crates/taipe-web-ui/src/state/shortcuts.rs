//! Keyboard shortcut mapping for the Web UI.

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "mirrors DOM KeyboardEvent modifier flags and focus state"
)]
pub struct KeyInput<'a> {
    pub key: &'a str,
    pub ctrl: bool,
    pub alt: bool,
    pub meta: bool,
    pub input_focused: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ShortcutAction {
    FocusSearch,
    FocusJump,
    ToggleFilters,
    SwitchToSearch,
    SwitchToSessions,
    FocusLeftPane,
    FocusRightPane,
    SelectNext,
    SelectPrev,
    SelectLast,
    ToggleFocusedCard,
    LoadEarlier,
    LoadLater,
    CopyCli,
    Escape,
    ToggleShortcutsHelp,
}

impl ShortcutAction {
    /// Maps a keyboard event to a [`ShortcutAction`].
    ///
    /// Ignores events with `ctrl`, `alt`, or `meta` modifiers, and ignores all
    /// keys except `Escape` while an input or textarea has focus.
    pub fn from_key(input: KeyInput<'_>) -> Option<Self> {
        if input.ctrl || input.alt || input.meta {
            return None;
        }
        if matches!(input.key, "Escape" | "Esc") {
            return Some(Self::Escape);
        }
        if input.input_focused {
            return None;
        }
        match input.key {
            "/" => Some(Self::FocusSearch),
            "g" => Some(Self::FocusJump),
            "f" => Some(Self::ToggleFilters),
            "1" => Some(Self::SwitchToSearch),
            "2" => Some(Self::SwitchToSessions),
            "h" => Some(Self::FocusLeftPane),
            "l" => Some(Self::FocusRightPane),
            "j" => Some(Self::SelectNext),
            "k" => Some(Self::SelectPrev),
            "G" => Some(Self::SelectLast),
            "Enter" | " " => Some(Self::ToggleFocusedCard),
            "[" => Some(Self::LoadEarlier),
            "]" => Some(Self::LoadLater),
            "c" => Some(Self::CopyCli),
            "?" => Some(Self::ToggleShortcutsHelp),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(k: &str) -> KeyInput<'_> {
        KeyInput {
            key: k,
            ctrl: false,
            alt: false,
            meta: false,
            input_focused: false,
        }
    }

    #[test]
    fn dispatches_all_documented_shortcuts() {
        let cases = [
            ("/", ShortcutAction::FocusSearch),
            ("g", ShortcutAction::FocusJump),
            ("f", ShortcutAction::ToggleFilters),
            ("1", ShortcutAction::SwitchToSearch),
            ("2", ShortcutAction::SwitchToSessions),
            ("h", ShortcutAction::FocusLeftPane),
            ("l", ShortcutAction::FocusRightPane),
            ("j", ShortcutAction::SelectNext),
            ("k", ShortcutAction::SelectPrev),
            ("G", ShortcutAction::SelectLast),
            ("Enter", ShortcutAction::ToggleFocusedCard),
            (" ", ShortcutAction::ToggleFocusedCard),
            ("[", ShortcutAction::LoadEarlier),
            ("]", ShortcutAction::LoadLater),
            ("c", ShortcutAction::CopyCli),
            ("Escape", ShortcutAction::Escape),
            ("Esc", ShortcutAction::Escape),
            ("?", ShortcutAction::ToggleShortcutsHelp),
        ];
        for (raw, expected) in cases {
            assert_eq!(ShortcutAction::from_key(key(raw)), Some(expected), "{raw}");
        }
        assert_eq!(ShortcutAction::from_key(key("x")), None);
    }

    #[test]
    fn ignores_shortcuts_when_input_focused_except_escape_and_ignores_modifiers() {
        for raw in [
            "/", "g", "f", "1", "2", "h", "l", "j", "k", "G", "Enter", " ", "[", "]", "c", "?",
        ] {
            let focused = KeyInput {
                input_focused: true,
                ..key(raw)
            };
            assert_eq!(ShortcutAction::from_key(focused), None, "{raw}");

            let with_ctrl = KeyInput {
                ctrl: true,
                ..key(raw)
            };
            assert_eq!(ShortcutAction::from_key(with_ctrl), None, "ctrl+{raw}");

            let with_meta = KeyInput {
                meta: true,
                ..key(raw)
            };
            assert_eq!(ShortcutAction::from_key(with_meta), None, "meta+{raw}");

            let with_alt = KeyInput {
                alt: true,
                ..key(raw)
            };
            assert_eq!(ShortcutAction::from_key(with_alt), None, "alt+{raw}");
        }

        assert_eq!(
            ShortcutAction::from_key(KeyInput {
                input_focused: true,
                ..key("Escape")
            }),
            Some(ShortcutAction::Escape)
        );
    }
}
