//! A disk that forgets what was not synced.

use kmpk_node::{LogRead, Persisted, StoreOp};
use kmpk_types::{Ballot, Entry, StreamId, View};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default)]
struct State {
    entries: BTreeMap<StreamId, Vec<Entry>>,
    views: Vec<View>,
    promised: Option<Ballot>,
    accepted: Option<(Ballot, View)>,
}

impl State {
    fn apply(&mut self, op: StoreOp) {
        match op {
            StoreOp::Append {
                stream,
                first_seq,
                entries,
            } => {
                let held = self.entries.entry(stream).or_default();
                let at = usize::try_from(first_seq.saturating_sub(1)).unwrap_or(usize::MAX);
                assert_eq!(
                    held.len(),
                    at,
                    "append to {stream:?} leaves a gap or overwrites"
                );
                held.extend(entries);
            }
            StoreOp::Truncate { stream, len } => {
                if let Some(held) = self.entries.get_mut(&stream) {
                    held.truncate(usize::try_from(len).unwrap_or(usize::MAX));
                }
            }
            StoreOp::Voting { promised, accepted } => {
                self.promised = promised;
                self.accepted = accepted;
            }
            StoreOp::View(view) => {
                self.views.push(view);
                self.promised = None;
                self.accepted = None;
            }
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct Disk {
    /// What a reader sees: everything written.
    written: State,
    /// What a crash leaves.
    synced: State,
    unsynced: Vec<StoreOp>,
    last_gen: u64,
}

impl Disk {
    pub(crate) fn apply(&mut self, r#gen: u64, op: StoreOp) {
        self.last_gen = r#gen;
        self.written.apply(op.clone());
        self.unsynced.push(op);
    }

    /// Make everything written durable; the number of the last write.
    pub(crate) fn sync(&mut self) -> u64 {
        for op in self.unsynced.drain(..) {
            self.synced.apply(op);
        }
        self.last_gen
    }

    pub(crate) fn lose_unsynced(&mut self) {
        self.unsynced.clear();
        self.written = self.synced.clone();
        self.last_gen = 0;
    }

    pub(crate) fn persisted(&self) -> Persisted {
        Persisted {
            views: self.written.views.clone(),
            promised: self.written.promised,
            accepted: self.written.accepted.clone(),
            lens: self
                .written
                .entries
                .iter()
                .map(|(id, held)| (*id, u64::try_from(held.len()).unwrap_or(u64::MAX)))
                .collect(),
        }
    }
}

impl LogRead for Disk {
    fn read(&self, stream: StreamId, from: u64, max: usize) -> Vec<Entry> {
        let Some(held) = self.written.entries.get(&stream) else {
            return Vec::new();
        };
        let skip = usize::try_from(from.saturating_sub(1)).unwrap_or(usize::MAX);
        held.iter().skip(skip).take(max).cloned().collect()
    }
}
