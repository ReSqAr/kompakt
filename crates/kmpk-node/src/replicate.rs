//! Appending, shipping and acknowledging.
//!
//! ```text
//!   origin                         peer
//!   append e5 ── Store ──┐
//!        └── Append{5..} ─────────▶ append e5 ── Store ──┐
//!   on disk ◀────────────┘                     on disk ◀─┘
//!        ◀──────────── AppendAck{durable: 5} ──┘
//!   a quorum has 5 on disk ──▶ commit = 5 ──▶ WriteDone
//! ```
//!
//! The origin sends before its own disk has caught up, so the two disks work
//! at the same time. That is also why a restarted node may not continue its
//! old stream: a peer may hold more of it than the node itself kept.

use crate::stream::Stream;
use crate::{Deferred, Effect, LogRead, Node, StoreOp};
use bytes::Bytes;
use kmpk_types::{Announce, Entry, Hlc, Msg, NodeId, Position, StreamId, View};
use std::collections::{BTreeMap, VecDeque};

/// A write waiting for its quorum.
#[derive(Debug)]
pub(crate) struct Pending {
    pub(crate) seq: u64,
    pub(crate) req: u64,
    pub(crate) hlc: Hlc,
}

#[derive(Debug)]
struct Peer {
    /// Entries sent, acknowledged or not.
    sent: u64,
    acked: u64,
    last_send: u64,
    last_progress: u64,
    /// The peer has not been told the latest yet.
    owed: bool,
}

/// What a node keeps about the stream it writes in the current view.
#[derive(Debug)]
pub(crate) struct Origin {
    pub(crate) stream: StreamId,
    peers: BTreeMap<NodeId, Peer>,
    quorum: usize,
    /// Nothing leaves before the store has this: the view itself. A node
    /// that crashed without it would not know, on restart, that it had
    /// already written a stream in this view, and would start it again.
    ready_gen: u64,
    pub(crate) commit: u64,
    pub(crate) pending: VecDeque<Pending>,
}

impl Origin {
    pub(crate) fn new(me: NodeId, view: &View, now: u64, ready_gen: u64) -> Self {
        let peers = view
            .members
            .iter()
            .filter(|&&m| m != me)
            .map(|&m| {
                let peer = Peer {
                    sent: 0,
                    acked: 0,
                    last_send: now,
                    last_progress: now,
                    owed: true,
                };
                (m, peer)
            })
            .collect();
        Self {
            stream: StreamId {
                view: view.no,
                origin: me,
            },
            peers,
            quorum: view.quorum(),
            ready_gen,
            commit: 0,
            pending: VecDeque::new(),
        }
    }
}

impl Node {
    pub(crate) fn on_write(&mut self, req: u64, payload: Bytes, out: &mut Vec<Effect>) {
        if self.is_origin() {
            self.append_own(req, payload, out);
        } else if self
            .view()
            .is_some_and(|v| !v.members.contains(&self.cfg.id))
        {
            out.push(Effect::WriteFailed { req });
        } else {
            self.queued.push_back((req, payload));
        }
    }

    pub(crate) fn append_own(&mut self, req: u64, payload: Bytes, out: &mut Vec<Effect>) {
        let Some(id) = self.origin.as_ref().map(|o| o.stream) else {
            return;
        };
        let hlc = self.clock.tick(self.wall);
        let entry = Entry { hlc, payload };
        let stream = self.streams.entry(id).or_insert_with(Stream::empty);
        stream.push(entry.clone());
        let seq = stream.len;
        if let Some(origin) = self.origin.as_mut() {
            origin.pending.push_back(Pending { seq, req, hlc });
        }
        out.push(Effect::Tentative {
            stream: id,
            seq,
            entry: entry.clone(),
        });
        self.store(
            StoreOp::Append {
                stream: id,
                first_seq: seq,
                entries: vec![entry],
            },
            out,
        );
        self.defer(
            Deferred::StreamDurable {
                stream: id,
                len: seq,
            },
            out,
        );
        self.dirty = true;
    }

    /// Where this node's own stream stands, if it writes one and may say so.
    ///
    /// Not before the view is on disk. What is said here binds the node for
    /// the whole view, crashes included; one that crashed without the view
    /// would enter it a second time, not knowing what it had closed, and
    /// could stamp an entry below what its peers have handed out as stable.
    pub(crate) fn my_announce(&mut self) -> Option<Announce> {
        let origin = self
            .origin
            .as_ref()
            .filter(|o| o.ready_gen <= self.durable_gen)?;
        let (id, commit) = (origin.stream, origin.commit);
        let stream = self.streams.entry(id).or_insert_with(Stream::empty);
        // Entries above the commit exist and are stamped at or above the
        // first of them; with none, every later one is stamped above now.
        let closed = match stream.get(commit.saturating_add(1)) {
            Some(next) => next.hlc.pred(),
            None if commit >= stream.len => self.clock.tick(self.wall),
            None => stream.announce.closed,
        };
        stream.hear(Announce { commit, closed });
        Some(stream.announce)
    }

    pub(crate) fn on_append(
        &mut self,
        from: NodeId,
        id: StreamId,
        first_seq: u64,
        entries: Vec<Entry>,
        announce: Announce,
        out: &mut Vec<Effect>,
    ) {
        if id.view > self.cur {
            self.send(from, Msg::GetViews { after: self.cur }, out);
            return;
        }
        if id.view < self.cur {
            self.send_views(from, id.view, out);
            return;
        }
        let me = self.cfg.id;
        let in_view = self
            .view()
            .is_some_and(|v| v.origins.contains(&from) && v.members.contains(&me));
        if id.origin != from || !in_view {
            return;
        }
        let fenced = self.voting.fenced();
        let stream = self.streams.entry(id).or_insert_with(Stream::empty);
        stream.hear(announce);
        // A fenced node has told a proposer how long its copies are; they
        // must not grow behind the proposer's back.
        if fenced || first_seq > stream.len.saturating_add(1) {
            return;
        }
        let had = !entries.is_empty();
        let skip = usize::try_from(stream.len.saturating_add(1).saturating_sub(first_seq))
            .unwrap_or(usize::MAX);
        let first_new = stream.len.saturating_add(1);
        let fresh: Vec<Entry> = entries.into_iter().skip(skip).collect();
        if fresh.is_empty() {
            if had {
                // Sent again because the acknowledgement was lost.
                let durable = stream.durable;
                self.ack(id, durable, out);
            }
            return;
        }
        let mut seq = first_new;
        for entry in &fresh {
            stream.push(entry.clone());
            out.push(Effect::Tentative {
                stream: id,
                seq,
                entry: entry.clone(),
            });
            seq = seq.saturating_add(1);
        }
        let len = stream.len;
        self.clock.observe(stream.last_hlc);
        self.store(
            StoreOp::Append {
                stream: id,
                first_seq: first_new,
                entries: fresh,
            },
            out,
        );
        self.defer(Deferred::StreamDurable { stream: id, len }, out);
        self.dirty = true;
    }

    fn ack(&mut self, stream: StreamId, durable: u64, out: &mut Vec<Effect>) {
        let mine = self.my_announce();
        let now = self.clock.tick(self.wall);
        self.send(
            stream.origin,
            Msg::AppendAck {
                stream,
                durable,
                mine,
                now,
            },
            out,
        );
    }

    pub(crate) fn on_stream_durable(&mut self, id: StreamId, len: u64, out: &mut Vec<Effect>) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        stream.durable = stream.durable.max(len.min(stream.len));
        let durable = stream.durable;
        if id.view != self.cur {
            return;
        }
        if id.origin == self.cfg.id {
            self.recompute_commit(out);
        } else {
            self.ack(id, durable, out);
        }
    }

    pub(crate) fn on_append_ack(
        &mut self,
        from: NodeId,
        id: StreamId,
        durable: u64,
        mine: Option<Announce>,
        out: &mut Vec<Effect>,
    ) {
        if id.view != self.cur {
            return;
        }
        if let Some(announce) = mine {
            let theirs = StreamId {
                view: id.view,
                origin: from,
            };
            self.streams
                .entry(theirs)
                .or_insert_with(Stream::empty)
                .hear(announce);
        }
        let len = self.streams.get(&id).map_or(0, |s| s.len);
        let now = self.now;
        let Some(origin) = self.origin.as_mut().filter(|o| o.stream == id) else {
            return;
        };
        if let Some(peer) = origin.peers.get_mut(&from) {
            let acked = durable.min(len);
            if acked > peer.acked {
                peer.acked = acked;
                peer.sent = peer.sent.max(acked);
                peer.last_progress = now;
            }
        }
        self.recompute_commit(out);
    }

    /// The commit is the longest prefix a quorum has on disk.
    fn recompute_commit(&mut self, out: &mut Vec<Effect>) {
        let Some(origin) = self.origin.as_mut() else {
            return;
        };
        let own = self.streams.get(&origin.stream).map_or(0, |s| s.durable);
        let mut lens: Vec<u64> = origin.peers.values().map(|p| p.acked).collect();
        lens.push(own);
        lens.sort_unstable_by(|a, b| b.cmp(a));
        let Some(&commit) = lens.get(origin.quorum.saturating_sub(1)) else {
            return;
        };
        if commit <= origin.commit {
            return;
        }
        origin.commit = commit;
        while origin.pending.front().is_some_and(|p| p.seq <= commit) {
            if let Some(done) = origin.pending.pop_front() {
                out.push(Effect::WriteDone {
                    req: done.req,
                    at: Position {
                        view: origin.stream.view,
                        hlc: done.hlc,
                        origin: origin.stream.origin,
                    },
                });
            }
        }
        self.dirty = true;
    }

    /// Send every peer what it has not been sent, or at least where the
    /// stream stands.
    pub(crate) fn ship(&mut self, log: &dyn LogRead, out: &mut Vec<Effect>) {
        let Some(announce) = self.my_announce() else {
            // Without a stream there is nothing to tell. With one that may
            // not speak yet, every peer is owed its first word anyway.
            self.dirty = false;
            return;
        };
        let Some(mut origin) = self.origin.take() else {
            return;
        };
        let id = origin.stream;
        let len = self.streams.get(&id).map_or(0, |s| s.len);
        let dirty = std::mem::take(&mut self.dirty);
        for (&to, peer) in &mut origin.peers {
            peer.owed |= dirty;
            if peer.acked < peer.sent
                && self.now.saturating_sub(peer.last_progress) >= self.cfg.resend_ms
            {
                peer.sent = peer.acked;
                peer.last_progress = self.now;
            }
            let room = peer.sent.saturating_sub(peer.acked) < self.cfg.window;
            let entries = if peer.sent < len && room {
                self.entries_from(id, peer.sent.saturating_add(1), self.cfg.max_batch, log)
            } else {
                Vec::new()
            };
            let idle = self.now.saturating_sub(peer.last_send);
            let due = (peer.owed && idle >= self.cfg.announce_ms) || idle >= self.cfg.heartbeat_ms;
            if entries.is_empty() && !due {
                continue;
            }
            if peer.sent == peer.acked {
                // Nothing was outstanding: the resend clock starts here.
                peer.last_progress = self.now;
            }
            let first_seq = peer.sent.saturating_add(1);
            peer.sent = peer
                .sent
                .saturating_add(u64::try_from(entries.len()).unwrap_or(u64::MAX));
            peer.last_send = self.now;
            peer.owed = false;
            let now = self.clock.tick(self.wall);
            self.send(
                to,
                Msg::Append {
                    stream: id,
                    first_seq,
                    entries,
                    announce,
                    now,
                },
                out,
            );
        }
        self.origin = Some(origin);
    }
}
