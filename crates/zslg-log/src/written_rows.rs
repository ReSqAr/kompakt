//! The ids of rows lately written to the local store, shared by its two
//! writers when the replica log keeps its payloads there.

use std::collections::{HashSet, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

static WRITTEN: AtomicU64 = AtomicU64::new(0);
static SPARED: AtomicU64 = AtomicU64::new(0);

use crate::DataId;

/// A bounded memory of which rows exist. A miss costs one redundant write of
/// the same row, never a missing one: an id is recorded only after its row
/// was written.
#[derive(Debug)]
pub struct WrittenRows {
    inner: Mutex<Inner>,
    capacity: usize,
}

#[derive(Debug, Default)]
struct Inner {
    set: HashSet<DataId>,
    ring: VecDeque<DataId>,
}

impl WrittenRows {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::default(),
            capacity,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// For each id, whether its row is known to be written.
    #[must_use]
    pub fn have(&self, ids: impl IntoIterator<Item = DataId>) -> Vec<bool> {
        let inner = self.lock();
        let have: Vec<bool> = ids.into_iter().map(|id| inner.set.contains(&id)).collect();
        let spared = have.iter().filter(|have| **have).count();
        SPARED.fetch_add(u64::try_from(spared).unwrap_or(u64::MAX), Relaxed);
        have
    }

    /// `(rows written, writes spared because the row was known)` in this
    /// process, over every instance. For measurement.
    #[must_use]
    pub fn totals() -> (u64, u64) {
        (WRITTEN.load(Relaxed), SPARED.load(Relaxed))
    }

    /// These rows are written.
    pub fn record(&self, ids: impl IntoIterator<Item = DataId>) {
        let mut inner = self.lock();
        for id in ids {
            WRITTEN.fetch_add(1, Relaxed);
            if inner.set.insert(id) {
                inner.ring.push_back(id);
                if inner.ring.len() > self.capacity
                    && let Some(old) = inner.ring.pop_front()
                {
                    inner.set.remove(&old);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_remembers_the_newest_and_forgets_the_oldest() {
        let rows = WrittenRows::new(2);
        let id = |n: u8| DataId([n; 32]);
        rows.record([id(1), id(2), id(3)]);
        assert_eq!(rows.have([id(1), id(2), id(3)]), [false, true, true]);
    }
}
