//! Rows the fold has lately read or written, kept at hand.
//!
//! The fold reads a row before it writes it, and that read is most of what a
//! folded event costs. The fold is also the only writer, so a value it read
//! or wrote stays the committed value until the fold writes the row again:
//! kept here, it answers the next read without a lookup.
//!
//! ```text
//!   young   what was touched since the last turn
//!   old     what was touched in the turn before
//!
//!   read:   young, else old (and back into young), else miss
//!   write:  into young; once young holds half the budget:
//!           old is dropped, young becomes old
//! ```
//!
//! Two generations stand in for a recency list: a row touched in either of
//! the last two turns is here, one touched in neither is not, and no touch
//! costs more than a hash lookup.

use bytes::Bytes;
use std::collections::HashMap;

/// What a remembered row costs beyond its bytes: the key, the map slot.
const ENTRY_OVERHEAD: usize = 96;

/// What a row is remembered under: its key in the engine.
pub(crate) type Key = [u8; crate::STORE_KEY_WIDTH];

#[derive(Default)]
pub(crate) struct Rows {
    young: HashMap<Key, Option<Bytes>>,
    old: HashMap<Key, Option<Bytes>>,
    young_bytes: usize,
    /// What one generation may hold: half the budget.
    turn_at: usize,
}

impl Rows {
    pub(crate) fn new(budget: usize) -> Self {
        Self {
            turn_at: budget / 2,
            ..Self::default()
        }
    }

    pub(crate) fn get(&mut self, key: &Key) -> Option<Option<Bytes>> {
        if let Some(value) = self.young.get(key) {
            return Some(value.clone());
        }
        let value = self.old.remove(key)?;
        self.put(*key, value.clone());
        Some(value)
    }

    pub(crate) fn put(&mut self, key: Key, value: Option<Bytes>) {
        let size =
            |v: &Option<Bytes>| ENTRY_OVERHEAD.saturating_add(v.as_ref().map_or(0, Bytes::len));
        let added = size(&value);
        // The value in `old`, if any, is now out of date.
        self.old.remove(&key);
        let replaced = self.young.insert(key, value).as_ref().map_or(0, size);
        self.young_bytes = self
            .young_bytes
            .saturating_add(added)
            .saturating_sub(replaced);
        if self.young_bytes > self.turn_at {
            self.old = std::mem::take(&mut self.young);
            self.young_bytes = 0;
        }
    }

    pub(crate) fn clear(&mut self) {
        self.young.clear();
        self.old.clear();
        self.young_bytes = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u8) -> Key {
        [n; crate::STORE_KEY_WIDTH]
    }

    fn row(len: usize) -> Option<Bytes> {
        Some(Bytes::from(vec![7u8; len]))
    }

    #[test]
    fn a_row_touched_in_the_last_two_turns_is_kept_and_an_older_one_is_not() {
        // A generation holds two 100-byte rows.
        let mut rows = Rows::new(2 * 2 * (ENTRY_OVERHEAD + 100));
        rows.put(key(1), row(100));
        rows.put(key(2), row(100));
        rows.put(key(3), row(100)); // turn: 1, 2, 3 are old
        assert_eq!(rows.get(&key(1)), Some(row(100))); // 1 is young again
        rows.put(key(4), row(100));
        rows.put(key(5), row(100)); // turn: 2 and 3 are dropped
        assert_eq!(rows.get(&key(2)), None);
        assert_eq!(rows.get(&key(1)), Some(row(100)));
        assert_eq!(rows.get(&key(5)), Some(row(100)));
    }

    #[test]
    fn a_new_value_replaces_the_old_one_in_either_generation() {
        let mut rows = Rows::new(2 * 2 * (ENTRY_OVERHEAD + 100));
        rows.put(key(1), row(100));
        rows.put(key(2), row(100));
        rows.put(key(3), row(100)); // turn
        rows.put(key(1), None);
        assert_eq!(rows.get(&key(1)), Some(None));
        rows.clear();
        assert_eq!(rows.get(&key(1)), None);
    }
}
