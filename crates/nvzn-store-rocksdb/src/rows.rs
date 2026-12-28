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

/// The rows fetched ahead for the entries the fold is about to apply: those of
/// the latest fetch and of the one before it. Its size follows what the fold
/// reads, not a budget, and it assumes nothing about which rows come next.
#[derive(Default)]
pub(crate) struct Fetched {
    latest: HashMap<Key, Option<Bytes>>,
    before: HashMap<Key, Option<Bytes>>,
}

impl Fetched {
    /// A row of the fetch before is kept for the next one when it is asked
    /// for, so a row found here is never dropped by the fetch that follows.
    pub(crate) fn get(&mut self, key: &Key) -> Option<Option<Bytes>> {
        if let Some(value) = self.latest.get(key) {
            return Some(value.clone());
        }
        let value = self.before.remove(key)?;
        self.latest.insert(*key, value.clone());
        Some(value)
    }

    /// Take in a new fetch; what the fetch before last brought is dropped.
    pub(crate) fn fetch(&mut self, rows: impl IntoIterator<Item = (Key, Option<Bytes>)>) {
        self.before = std::mem::take(&mut self.latest);
        self.latest.extend(rows);
    }

    /// The committed value of a row changed: keep it true if it is here.
    pub(crate) fn replace(&mut self, key: &Key, value: &Option<Bytes>) {
        for rows in [&mut self.latest, &mut self.before] {
            if let Some(held) = rows.get_mut(key) {
                *held = value.clone();
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        self.latest.clear();
        self.before.clear();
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

    #[test]
    fn a_fetched_row_lasts_two_fetches_or_as_long_as_it_is_asked_for() {
        let mut fetched = Fetched::default();
        fetched.fetch([(key(1), row(10)), (key(2), row(10))]);
        fetched.fetch([(key(3), row(10))]);
        assert_eq!(fetched.get(&key(1)), Some(row(10))); // asked for: kept
        fetched.fetch([]);
        assert_eq!(fetched.get(&key(1)), Some(row(10)));
        assert_eq!(fetched.get(&key(2)), None);
        assert_eq!(fetched.get(&key(3)), Some(row(10)));
    }

    #[test]
    fn a_commit_changes_a_fetched_row_and_adds_none() {
        let mut fetched = Fetched::default();
        fetched.fetch([(key(1), row(10))]);
        fetched.fetch([(key(2), row(10))]);
        fetched.replace(&key(1), &None);
        fetched.replace(&key(2), &row(20));
        fetched.replace(&key(3), &row(30));
        assert_eq!(fetched.get(&key(1)), Some(None));
        assert_eq!(fetched.get(&key(2)), Some(row(20)));
        assert_eq!(fetched.get(&key(3)), None);
    }
}
