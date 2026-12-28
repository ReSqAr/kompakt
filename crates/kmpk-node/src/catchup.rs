//! Fetching sealed entries a node lacks.
//!
//! A node that was away, or was not among those asked when a view was
//! sealed, may hold less of a sealed stream than the seal. Streams have one
//! writer, so any copy will do: the node asks its peers in turn.
//!
//! ```text
//!   complete_before ─▶ view 4 │ view 5 (sealed, incomplete) │ view 6 (current)
//!                               └─ Fetch{(5,2), from 18} ─▶ peer ─▶ Entries
//! ```
//!
//! The same path fills a proposed seal of the current view, which a node
//! must hold before it accepts the next view (see `viewchange`).

use crate::stream::Stream;
use crate::{Effect, Node, StoreOp};
use kmpk_types::{Entry, Msg, NodeId, StreamId, ViewNo};
use std::collections::BTreeMap;

#[derive(Debug)]
pub(crate) struct Catchup {
    /// Every sealed view below this is held in full.
    pub(crate) complete_before: ViewNo,
    /// Requests in flight: when sent, and how many were sent for the stream.
    asked: BTreeMap<StreamId, (u64, usize)>,
}

impl Default for Catchup {
    fn default() -> Self {
        Self {
            complete_before: ViewNo(1),
            asked: BTreeMap::new(),
        }
    }
}

impl Catchup {
    pub(crate) fn clear(&mut self) {
        self.asked.clear();
    }
}

impl Node {
    /// The length `stream` must reach: its seal, decided or proposed.
    fn target(&self, id: StreamId) -> Option<u64> {
        let seals = if id.view < self.cur {
            &self.views.get(&id.view.next())?.seals
        } else if id.view == self.cur {
            &self.voting.pending.as_ref()?.view.seals
        } else {
            return None;
        };
        Some(seals.get(&id.origin).copied().unwrap_or(0))
    }

    /// The streams of `view` held short of their target.
    fn short_streams(&self, view: ViewNo) -> Vec<StreamId> {
        let Some(origins) = self.views.get(&view).map(|v| &v.origins) else {
            return Vec::new();
        };
        origins
            .iter()
            .map(|&origin| StreamId { view, origin })
            .filter(|&id| {
                let len = self.streams.get(&id).map_or(0, |s| s.len);
                self.target(id).is_some_and(|target| len < target)
            })
            .collect()
    }

    /// Whether every sealed view, and `seals` of the current one, is held.
    pub(crate) fn holds_everything(&self) -> bool {
        self.catchup.complete_before >= self.cur && self.short_streams(self.cur).is_empty()
    }

    pub(crate) fn drive_catchup(&mut self, out: &mut Vec<Effect>) {
        while self.catchup.complete_before < self.cur {
            let view = self.catchup.complete_before;
            let short = self.short_streams(view);
            if short.is_empty() {
                if view < self.cursor.view {
                    self.streams.retain(|id, _| id.view != view);
                }
                self.catchup.complete_before = view.next();
                continue;
            }
            self.request(&short, out);
            return;
        }
        let short = self.short_streams(self.cur);
        self.request(&short, out);
    }

    fn request(&mut self, short: &[StreamId], out: &mut Vec<Effect>) {
        let me = self.cfg.id;
        let mut sources: Vec<NodeId> = self.cfg.peers.iter().copied().collect();
        if let Some(view) = self.view() {
            sources.extend(view.members.iter().copied());
        }
        sources.retain(|&n| n != me);
        sources.sort_unstable();
        sources.dedup();
        if sources.is_empty() {
            return;
        }
        for &id in short {
            let (when, tries) = self.catchup.asked.get(&id).copied().unwrap_or((0, 0));
            if tries > 0 && self.now.saturating_sub(when) < self.cfg.resend_ms {
                continue;
            }
            let Some(&to) = sources.get(tries % sources.len()) else {
                continue;
            };
            self.catchup
                .asked
                .insert(id, (self.now, tries.saturating_add(1)));
            let from = self.streams.get(&id).map_or(0, |s| s.len).saturating_add(1);
            self.send(to, Msg::Fetch { stream: id, from }, out);
        }
    }

    pub(crate) fn on_entries(
        &mut self,
        id: StreamId,
        first_seq: u64,
        entries: Vec<Entry>,
        out: &mut Vec<Effect>,
    ) {
        // A late answer for a view already held in full: its streams may
        // have been forgotten, and must not be started over.
        if id.view < self.catchup.complete_before {
            return;
        }
        let Some(target) = self.target(id) else {
            return;
        };
        let stream = self.streams.entry(id).or_insert_with(Stream::empty);
        let first_new = stream.len.saturating_add(1);
        let room = usize::try_from(target.saturating_sub(stream.len)).unwrap_or(usize::MAX);
        let skip = usize::try_from(first_new.saturating_sub(first_seq)).unwrap_or(usize::MAX);
        let fresh: Vec<Entry> = if first_seq > first_new {
            Vec::new()
        } else {
            entries.into_iter().skip(skip).take(room).collect()
        };
        if fresh.is_empty() {
            // This peer had nothing for us: ask the next one at once, until
            // each has been asked once in this round.
            let rounds = self.cfg.peers.len().max(1);
            if let Some((when, tries)) = self.catchup.asked.get_mut(&id)
                && *tries % rounds != 0
            {
                *when = 0;
            }
            return;
        }
        for entry in &fresh {
            stream.push(entry.clone());
        }
        self.clock.observe(stream.last_hlc);
        self.catchup.asked.remove(&id);
        self.store(
            StoreOp::Append {
                stream: id,
                first_seq: first_new,
                entries: fresh,
            },
            out,
        );
    }
}
