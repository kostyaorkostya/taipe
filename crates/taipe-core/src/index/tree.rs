use std::collections::HashSet;

use super::{IndexRead, SessionHandle};
use crate::log::{Lsn, StorageError};

/// A session and its descendants by the parent links stated up to a
/// position, at most [`SessionTree::MAX_LINKS`] levels down.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SessionTree {
    sessions: HashSet<SessionHandle>,
}

impl SessionTree {
    /// How many parent links a read follows, upwards or downwards.
    pub const MAX_LINKS: usize = 16;

    /// Returns the tree of `named` as of `upto`.
    ///
    /// # Errors
    ///
    /// Returns the first error `index` does.
    pub fn of<I: IndexRead + ?Sized>(
        index: &I,
        named: SessionHandle,
        upto: Lsn,
    ) -> Result<Self, StorageError> {
        let mut sessions = HashSet::from([named]);
        let mut level = vec![named];
        for _ in 0..Self::MAX_LINKS {
            let mut next = Vec::new();
            for parent in level {
                for link in index.children(parent)? {
                    if link.lsn <= upto && sessions.insert(link.child) {
                        next.push(link.child);
                    }
                }
            }
            if next.is_empty() {
                break;
            }
            level = next;
        }
        Ok(Self { sessions })
    }

    /// Returns the sessions of the trees of `named` as of `upto`.
    ///
    /// # Errors
    ///
    /// Returns the first error `index` does.
    pub fn union<'a, I: IndexRead + ?Sized>(
        index: &I,
        named: impl IntoIterator<Item = &'a SessionHandle>,
        upto: Lsn,
    ) -> Result<HashSet<SessionHandle>, StorageError> {
        let mut sessions = HashSet::new();
        for &session in named {
            sessions.extend(Self::of(index, session, upto)?.sessions());
        }
        Ok(sessions)
    }

    /// Returns the main session, as of `upto`, of a doc whose stored main
    /// session is `stored`: the session reached by following parent links
    /// up to a session without one, or [`SessionTree::MAX_LINKS`] of them.
    ///
    /// # Errors
    ///
    /// Returns the first error `index` does.
    pub fn main_session<I: IndexRead + ?Sized>(
        index: &I,
        stored: SessionHandle,
        upto: Lsn,
    ) -> Result<SessionHandle, StorageError> {
        Ok(Self::walk_up(index, stored, upto)?
            .last()
            .copied()
            .unwrap_or(stored))
    }

    /// Returns the sessions reached from `stored` by following parent links
    /// up to `upto`, in the order reached, up to a session without one, or
    /// [`SessionTree::MAX_LINKS`] of them.
    ///
    /// # Errors
    ///
    /// Returns the first error `index` does.
    pub fn walk_up<I: IndexRead + ?Sized>(
        index: &I,
        stored: SessionHandle,
        upto: Lsn,
    ) -> Result<Vec<SessionHandle>, StorageError> {
        let mut reached = Vec::new();
        let mut session = stored;
        for _ in 0..Self::MAX_LINKS {
            match index.link(session)? {
                Some(link) if link.lsn <= upto => {
                    session = link.parent;
                    reached.push(session);
                }
                _ => break,
            }
        }
        Ok(reached)
    }

    #[must_use]
    pub fn contains(&self, session: SessionHandle) -> bool {
        self.sessions.contains(&session)
    }

    pub fn sessions(&self) -> impl Iterator<Item = SessionHandle> + '_ {
        self.sessions.iter().copied()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::SessionTree;
    use crate::index::conformance::{HEADER, ParsedLink, apply_links, harness, link};
    use crate::index::{IndexWrite, MemoryIndex, SessionHandle};
    use crate::log::Lsn;

    fn handle(session: &str) -> SessionHandle {
        SessionHandle::derive(HEADER.topic, &harness(), session)
    }

    fn linked(upto: u64, links: &[ParsedLink]) -> MemoryIndex {
        let mut index = MemoryIndex::new();
        index.reset(HEADER).unwrap();
        apply_links(&mut index, upto, [], links);
        index
    }

    fn tree(index: &MemoryIndex, named: &str, upto: u64) -> HashSet<SessionHandle> {
        let tree = SessionTree::of(index, handle(named), Lsn(upto)).unwrap();
        let sessions: HashSet<SessionHandle> = tree.sessions().collect();
        assert!(sessions.iter().all(|&session| tree.contains(session)));
        sessions
    }

    fn handles(sessions: &[&str]) -> HashSet<SessionHandle> {
        sessions.iter().map(|session| handle(session)).collect()
    }

    /// Returns `c0` to `c{length}`, each but the first linked to the one
    /// before.
    fn chain(length: usize) -> (Vec<String>, Vec<ParsedLink>) {
        let names: Vec<String> = (0..=length).map(|i| format!("c{i}")).collect();
        let links = (1..=length)
            .map(|i| link(1, &names[i], &names[i - 1]))
            .collect();
        (names, links)
    }

    #[test]
    fn a_tree_holds_the_descendants_by_the_links_up_to_its_position() {
        let index = linked(
            3,
            &[
                link(1, "a", "p"),
                link(1, "b", "a"),
                link(2, "c", "p"),
                link(3, "d", "b"),
            ],
        );
        assert_eq!(tree(&index, "p", 3), handles(&["p", "a", "b", "c", "d"]));
        assert_eq!(tree(&index, "p", 2), handles(&["p", "a", "b", "c"]));
        assert_eq!(tree(&index, "p", 1), handles(&["p", "a", "b"]));
        assert_eq!(tree(&index, "a", 3), handles(&["a", "b", "d"]));
        assert_eq!(tree(&index, "q", 3), handles(&["q"]));
        assert!(
            !SessionTree::of(&index, handle("a"), Lsn(3))
                .unwrap()
                .contains(handle("p"))
        );
    }

    #[test]
    fn a_tree_stops_16_levels_down_and_at_a_cycle() {
        let (names, links) = chain(17);
        let index = linked(1, &links);
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_eq!(tree(&index, "c0", 1), handles(&names[..=16]));
        assert_eq!(tree(&index, "c1", 1), handles(&names[1..]));
        let cycle = linked(1, &[link(1, "a", "b"), link(1, "b", "a")]);
        assert_eq!(tree(&cycle, "a", 1), handles(&["a", "b"]));
    }

    #[test]
    fn a_main_session_is_at_most_16_links_up_by_the_links_up_to_the_position() {
        let (names, mut links) = chain(17);
        links.push(link(2, "c0", "top"));
        let index = linked(2, &links);
        let main = |stored: &str, upto: u64| {
            SessionTree::main_session(&index, handle(stored), Lsn(upto)).unwrap()
        };
        assert_eq!(main(&names[17], 1), handle("c1"));
        assert_eq!(main(&names[16], 1), handle("c0"));
        assert_eq!(main(&names[16], 2), handle("c0"));
        assert_eq!(main(&names[15], 2), handle("top"));
        assert_eq!(main(&names[15], 1), handle("c0"));
        assert_eq!(main(&names[3], 1), handle("c0"));
        assert_eq!(main("top", 2), handle("top"));
        assert_eq!(main("elsewhere", 2), handle("elsewhere"));
        let cycle = linked(1, &[link(1, "a", "b"), link(1, "b", "a")]);
        let main =
            |stored: &str| SessionTree::main_session(&cycle, handle(stored), Lsn(1)).unwrap();
        assert_eq!((main("a"), main("b")), (handle("a"), handle("b")));
    }
}
