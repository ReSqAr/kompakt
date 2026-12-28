//! The merge into the stable order.
//!
//! One view is drained at a time. For each of its streams the node works out
//! how many entries it may use and what the stream has closed, and asks
//! `kmpk-order` which entry is next:
//!
//! ```text
//!                     usable entries            closed
//!   open view         min(commit, held)         what the origin announced,
//!                                               if the commit is held
//!   sealed view       min(seal, held)           everything, if the seal is held
//!   …and otherwise                              the stamp of the last entry held
//! ```
//!
//! Every node sees the same streams and applies the same rule, so every node
//! hands out the same order; a node that knows less only hands it out later.

use crate::{Effect, LogRead, Node};
use kmpk_order::Front;
use kmpk_types::{Entry, Hlc, NodeId, StreamId};
use std::collections::{BTreeMap, VecDeque};

/// Entries read back from the store ahead of the merge, per stream.
#[derive(Debug, Default)]
pub(crate) struct ReadAhead {
    chunks: BTreeMap<StreamId, (u64, VecDeque<Entry>)>,
}

const READ_AHEAD: usize = 256;

impl ReadAhead {
    fn get(&mut self, id: StreamId, seq: u64, log: &dyn LogRead) -> Option<Entry> {
        if let Some((first, chunk)) = self.chunks.get_mut(&id) {
            while *first < seq && chunk.pop_front().is_some() {
                *first = first.saturating_add(1);
            }
            if *first == seq
                && let Some(entry) = chunk.front()
            {
                return Some(entry.clone());
            }
        }
        let chunk: VecDeque<Entry> = log.read(id, seq, READ_AHEAD).into();
        let entry = chunk.front().cloned();
        self.chunks.insert(id, (seq, chunk));
        entry
    }
}

impl Node {
    /// The merge is waiting. Whatever comes next is stamped above the
    /// lowest of: the entries in hand, and what the other streams closed.
    fn settle(&mut self, floor: Hlc, fronts: &[Front], out: &mut Vec<Effect>) {
        let settled = fronts
            .iter()
            .map(|f| f.next.map_or(f.closed, Hlc::pred))
            .min()
            .unwrap_or(Hlc::ZERO)
            .min(self.last_stable.max(floor));
        if settled > self.settled && settled < Hlc::MAX {
            self.settled = settled;
            out.push(Effect::Settled(settled));
        }
    }

    fn peek(&mut self, id: StreamId, seq: u64, log: &dyn LogRead) -> Option<Entry> {
        if let Some(entry) = self.streams.get(&id).and_then(|s| s.get(seq)) {
            return Some(entry.clone());
        }
        self.read_ahead.get(id, seq, log)
    }

    pub(crate) fn emit_stable(&mut self, log: &dyn LogRead, out: &mut Vec<Effect>) {
        let mut budget = self.cfg.max_stable_per_step;
        while budget > 0 {
            let draining = self.cursor.view;
            if draining > self.cur {
                break;
            }
            let Some((origins, floor)) = self
                .views
                .get(&draining)
                .map(|v| (v.origins.clone(), v.floor))
            else {
                break;
            };
            let seals = self
                .views
                .get(&draining.next())
                .filter(|_| draining < self.cur)
                .map(|v| v.seals.clone());

            let mut fronts = Vec::with_capacity(origins.len());
            let mut candidates: BTreeMap<NodeId, (u64, Entry)> = BTreeMap::new();
            let mut drained = seals.is_some();
            for &origin in &origins {
                let id = StreamId {
                    view: draining,
                    origin,
                };
                let emitted = self.cursor.emitted.get(&origin).copied().unwrap_or(0);
                let (len, last_hlc, announce) =
                    self.streams.get(&id).map_or((0, Hlc::ZERO, None), |s| {
                        (s.len, s.last_hlc, Some(s.announce))
                    });
                let (target, closed_at_target) = match &seals {
                    Some(seals) => (seals.get(&origin).copied().unwrap_or(0), Hlc::MAX),
                    None => announce.map_or((0, Hlc::ZERO), |a| (a.commit, a.closed)),
                };
                drained &= emitted >= target;
                let usable = target.min(len);
                let mut closed = if len >= target {
                    closed_at_target
                } else {
                    last_hlc
                };
                let mut next = None;
                if emitted < usable {
                    let seq = emitted.saturating_add(1);
                    match self.peek(id, seq, log) {
                        Some(entry) => {
                            next = Some(entry.hlc);
                            candidates.insert(origin, (seq, entry));
                        }
                        // Held by count but not readable: wait.
                        None => closed = Hlc::ZERO,
                    }
                }
                fronts.push(Front {
                    origin,
                    next,
                    closed,
                });
            }

            let Some(origin) = kmpk_order::next(&fronts) else {
                if !drained {
                    self.settle(floor, &fronts, out);
                    break;
                }
                // The sealed view has gone out whole: on to the next. Its
                // streams stay until catch-up has seen that they are held in
                // full: after a restart the consumer may be ahead of the log.
                if self.catchup.complete_before > draining {
                    self.streams.retain(|id, _| id.view != draining);
                }
                self.read_ahead.chunks.retain(|id, _| id.view != draining);
                self.cursor.view = draining.next();
                self.cursor.emitted.clear();
                continue;
            };
            let Some((seq, entry)) = candidates.remove(&origin) else {
                break;
            };
            let id = StreamId {
                view: draining,
                origin,
            };
            self.cursor.emitted.insert(origin, seq);
            self.cursor.index = self.cursor.index.saturating_add(1);
            self.last_stable = entry.hlc;
            if let Some(stream) = self.streams.get_mut(&id) {
                stream.emitted = stream.emitted.max(seq);
            }
            out.push(Effect::Stable {
                stream: id,
                seq,
                entry,
            });
            budget = budget.saturating_sub(1);
        }
        for stream in self.streams.values_mut() {
            stream.trim();
        }
    }
}
