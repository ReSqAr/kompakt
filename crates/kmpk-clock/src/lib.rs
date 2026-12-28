//! The hybrid logical clock of a node: stamps that strictly increase, follow
//! the wall clock when it is ahead, and never fall behind a stamp the node
//! has seen from a peer.

#![forbid(unsafe_code)]

use kmpk_types::Hlc;

#[derive(Debug, Default)]
pub struct Clock {
    last: u64,
}

impl Clock {
    /// A clock that has handed out nothing yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A stamp above every stamp handed out or observed so far.
    pub fn tick(&mut self, wall_ms: u64) -> Hlc {
        let wall = Hlc::from_millis(wall_ms).0;
        self.last = wall.max(self.last.saturating_add(1));
        Hlc(self.last)
    }

    /// Never stamp at or below `seen` again.
    pub fn observe(&mut self, seen: Hlc) {
        self.last = self.last.max(seen.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamps_increase_and_follow_what_was_seen() {
        let mut clock = Clock::new();
        let a = clock.tick(10);
        let b = clock.tick(10);
        assert!(b > a);
        clock.observe(Hlc::from_millis(50));
        let c = clock.tick(11);
        assert!(c > Hlc::from_millis(50));
        // A wall clock that jumps back does not take the stamps with it.
        assert!(clock.tick(1) > c);
    }
}
