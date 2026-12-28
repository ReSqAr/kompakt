//! A node's copy of one stream: how much of it is held, how much of that is
//! on disk, what its origin last said about it, and how much has gone out as
//! stable. The newest entries are kept in memory; older ones are read back
//! from the store.

use kmpk_types::{Announce, Entry, Hlc};
use std::collections::VecDeque;

#[derive(Debug)]
pub(crate) struct Stream {
    /// Entries held, in memory or stored.
    pub(crate) len: u64,
    /// Entries known to be on disk.
    pub(crate) durable: u64,
    /// The stamp of entry `len`.
    pub(crate) last_hlc: Hlc,
    /// `tail` holds entries `tail_base + 1 ..= len`.
    pub(crate) tail_base: u64,
    pub(crate) tail: VecDeque<Entry>,
    pub(crate) announce: Announce,
    /// Entries handed out as stable.
    pub(crate) emitted: u64,
}

impl Stream {
    pub(crate) fn empty() -> Self {
        Self::stored(0, Hlc::ZERO)
    }

    /// A stream found on disk.
    pub(crate) fn stored(len: u64, last_hlc: Hlc) -> Self {
        Self {
            len,
            durable: len,
            last_hlc,
            tail_base: len,
            tail: VecDeque::new(),
            announce: Announce {
                commit: 0,
                closed: Hlc::ZERO,
            },
            emitted: 0,
        }
    }

    pub(crate) fn push(&mut self, entry: Entry) {
        self.len = self.len.saturating_add(1);
        self.last_hlc = entry.hlc;
        self.tail.push_back(entry);
    }

    /// Entry `seq`, if it is still in memory.
    pub(crate) fn get(&self, seq: u64) -> Option<&Entry> {
        let at = seq.checked_sub(self.tail_base)?.checked_sub(1)?;
        self.tail.get(usize::try_from(at).ok()?)
    }

    pub(crate) fn tail_from(&self, from: u64, max: usize) -> Vec<Entry> {
        let skip = usize::try_from(from.saturating_sub(self.tail_base).saturating_sub(1))
            .unwrap_or(usize::MAX);
        self.tail.iter().skip(skip).take(max).cloned().collect()
    }

    /// Drop every entry above `len`.
    pub(crate) fn truncate(&mut self, len: u64) {
        if len >= self.len {
            return;
        }
        let keep = usize::try_from(len.saturating_sub(self.tail_base)).unwrap_or(usize::MAX);
        self.tail.truncate(keep);
        self.len = len;
        self.durable = self.durable.min(len);
        self.tail_base = self.tail_base.min(len);
        self.last_hlc = self.tail.back().map_or(Hlc::ZERO, |e| e.hlc);
    }

    /// Forget entries that are on disk and have gone out as stable.
    pub(crate) fn trim(&mut self) {
        let keep_from = self.emitted.min(self.durable);
        while self.tail_base < keep_from && self.tail.pop_front().is_some() {
            self.tail_base = self.tail_base.saturating_add(1);
        }
    }

    pub(crate) fn hear(&mut self, announce: Announce) {
        self.announce.commit = self.announce.commit.max(announce.commit);
        self.announce.closed = self.announce.closed.max(announce.closed);
    }
}
