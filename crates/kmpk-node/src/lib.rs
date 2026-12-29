//! One kmpk node as a state machine. It does no I/O: it is handed inputs
//! (a message, a write, a tick, "your disk caught up") and answers with
//! effects (send this, store that, this write is done, this entry is stable).
//! A thread with sockets and a disk drives it in production; a simulator
//! drives it in tests, which is what makes the protocol testable.
//!
//! ```text
//!   write ──▶ append to my stream ──▶ Store + Send(Append) to every member
//!                                      │
//!   AppendAck from a quorum ◀──────────┘        ──▶ WriteDone
//!
//!   every origin: "committed through c, closed through h"
//!        └─▶ merge by stamp (kmpk-order) ──▶ Stable, in one order everywhere
//!
//!   a node fails, restarts, joins or leaves
//!        └─▶ view change: seal every stream, agree on the next view
//! ```
//!
//! | module | holds |
//! |---|---|
//! | `stream` | a node's copy of one stream |
//! | `replicate` | appending, shipping, acknowledging |
//! | `stable` | the merge into the stable order |
//! | `viewchange` | sealing a view and agreeing on the next |
//! | `catchup` | fetching sealed entries a node lacks |
//!
//! **Durability.** `Store` effects are numbered. The driver may batch them
//! and reports with [`Input::Durable`] how far they are on disk. Whatever
//! must not happen before then (an acknowledgement, a promise) waits inside
//! the node for that report.

#![forbid(unsafe_code)]

mod catchup;
mod replicate;
mod stable;
mod stream;
mod viewchange;

use bytes::Bytes;
use kmpk_clock::Clock;
use kmpk_types::{Ballot, Cursor, Entry, Hlc, Msg, NodeId, Position, StreamId, View, ViewNo};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use stream::Stream;

/// Timing and batching. Times are milliseconds.
#[derive(Debug, Clone)]
pub struct Config {
    pub id: NodeId,
    /// Nodes to ask for the current view while this node is in none.
    pub peers: BTreeSet<NodeId>,
    /// An idle origin says where its stream stands at least this often.
    pub heartbeat_ms: u64,
    /// With traffic about, an origin says so at most this often. This is the
    /// knob for how far the stable order trails the writes.
    pub announce_ms: u64,
    /// An origin silent for this long is taken for dead and the view is
    /// changed without it. This bounds how long a dead node can hold the
    /// stable order back.
    pub suspect_ms: u64,
    /// Entries not acknowledged for this long are sent again.
    pub resend_ms: u64,
    /// A view change that has not finished after this long is tried again.
    pub viewchange_ms: u64,
    /// How long a proposer waits for the members beyond a quorum.
    pub grace_ms: u64,
    pub max_batch: usize,
    /// How far an origin runs ahead of a peer's acknowledgements.
    pub window: u64,
    /// How many stable entries one step hands out at most.
    pub max_stable_per_step: usize,
}

impl Config {
    #[must_use]
    pub fn new(id: NodeId, peers: BTreeSet<NodeId>) -> Self {
        Self {
            id,
            peers,
            heartbeat_ms: 50,
            announce_ms: 2,
            suspect_ms: 1000,
            resend_ms: 200,
            viewchange_ms: 500,
            grace_ms: 50,
            max_batch: 256,
            window: 8192,
            max_stable_per_step: 4096,
        }
    }
}

/// Read access to what the node stored: entries `from..` of a stream, at most
/// `max`, in order, without gaps.
pub trait LogRead {
    fn read(&self, stream: StreamId, from: u64, max: usize) -> Vec<Entry>;
}

/// What a node finds on its disk when it starts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Persisted {
    /// Every decided view the node knows, in order.
    pub views: Vec<View>,
    pub promised: Option<Ballot>,
    pub accepted: Option<(Ballot, View)>,
    /// How many entries of each stream are stored.
    pub lens: BTreeMap<StreamId, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreOp {
    /// Entries `first_seq..` of `stream`.
    Append {
        stream: StreamId,
        first_seq: u64,
        entries: Vec<Entry>,
    },
    /// Drop every entry of `stream` above `len`.
    Truncate { stream: StreamId, len: u64 },
    /// The view-change state for the next view.
    Voting {
        promised: Option<Ballot>,
        accepted: Option<(Ballot, View)>,
    },
    /// A decided view. Clears the view-change state.
    View(View),
}

#[derive(Debug)]
pub enum Input {
    /// Time has passed.
    Tick,
    Msg {
        from: NodeId,
        msg: Msg,
    },
    /// A client write. Answered by [`Effect::WriteDone`] or
    /// [`Effect::WriteFailed`] with the same `req`.
    Write {
        req: u64,
        payload: Bytes,
    },
    /// Every `Store` effect numbered `gen` or below is on disk.
    Durable {
        r#gen: u64,
    },
    /// Change who is in the cluster.
    Reconfigure {
        members: BTreeSet<NodeId>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    Send {
        to: NodeId,
        msg: Msg,
    },
    Store {
        r#gen: u64,
        op: StoreOp,
    },
    /// The write is durable on a quorum and will be in the stable order at
    /// `at`.
    WriteDone {
        req: u64,
        at: Position,
    },
    /// The write was not stored and will not be: this node left the cluster.
    WriteFailed {
        req: u64,
    },
    /// An entry this node holds but that is not stable yet, and may never
    /// be. For readers that prefer early over certain.
    Tentative {
        stream: StreamId,
        seq: u64,
        entry: Entry,
    },
    /// The next entry of the stable order.
    Stable {
        stream: StreamId,
        seq: u64,
        entry: Entry,
    },
    /// Every entry stamped at or below this has been handed out as stable,
    /// or never will be. Only ever rises, and never past the last stable
    /// entry: what a stream has closed binds its origin, not the origins of
    /// the view after, which are bound only to stamp above that view's
    /// floor.
    Settled(Hlc),
}

/// What waits for the disk.
#[derive(Debug)]
enum Deferred {
    Send {
        to: NodeId,
        msg: Msg,
    },
    /// `stream` is on disk through `len`.
    StreamDurable {
        stream: StreamId,
        len: u64,
    },
}

/// What time it is, by the two clocks a node needs, in ms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Now {
    /// Time since any fixed point, on a clock nobody can set. Every timeout
    /// runs on it: when to resend, to announce, to suspect a peer.
    pub mono: u64,
    /// Time of day. Only stamps follow it, and they never go back with it.
    pub wall: u64,
}

pub struct Node {
    cfg: Config,
    /// [`Now::mono`] and [`Now::wall`] of the input being handled.
    now: u64,
    wall: u64,
    clock: Clock,
    /// Decided views by number. Never empty once the node is in a view.
    views: BTreeMap<ViewNo, View>,
    cur: ViewNo,
    /// The view the node found on its disk when it started. It may not write
    /// a stream in it: what it sent before the restart may be ahead of what
    /// it kept.
    boot_view: ViewNo,
    streams: BTreeMap<StreamId, Stream>,
    origin: Option<replicate::Origin>,
    /// Writes waiting for a stream to go into.
    queued: VecDeque<(u64, Bytes)>,
    cursor: Cursor,
    read_ahead: stable::ReadAhead,
    settled: Hlc,
    /// The stamp of the last entry handed out as stable since the start.
    last_stable: Hlc,
    voting: viewchange::Voting,
    catchup: catchup::Catchup,
    last_heard: BTreeMap<NodeId, u64>,
    /// Something happened that peers should hear about soon.
    dirty: bool,
    r#gen: u64,
    durable_gen: u64,
    deferred: VecDeque<(u64, Deferred)>,
    loopback: VecDeque<Msg>,
}

impl Node {
    /// Start a node from what it stored. `genesis` is the first view of a new
    /// cluster and is used only if the disk holds none; a node that joins an
    /// existing cluster passes `None` and learns the views from its peers.
    pub fn start(
        cfg: Config,
        persisted: Persisted,
        genesis: Option<View>,
        cursor: Cursor,
        now: Now,
        log: &dyn LogRead,
        out: &mut Vec<Effect>,
    ) -> Self {
        let mut node = Self {
            cfg,
            now: now.mono,
            wall: now.wall,
            clock: Clock::new(),
            views: BTreeMap::new(),
            cur: ViewNo(0),
            boot_view: ViewNo(0),
            streams: BTreeMap::new(),
            origin: None,
            queued: VecDeque::new(),
            cursor,
            read_ahead: stable::ReadAhead::default(),
            settled: Hlc::ZERO,
            last_stable: Hlc::ZERO,
            voting: viewchange::Voting::default(),
            catchup: catchup::Catchup::default(),
            last_heard: BTreeMap::new(),
            dirty: false,
            r#gen: 0,
            durable_gen: 0,
            deferred: VecDeque::new(),
            loopback: VecDeque::new(),
        };
        for view in persisted.views {
            node.cur = view.no;
            node.views.insert(view.no, view);
        }
        node.boot_view = node.cur;
        node.voting
            .restore(persisted.promised, persisted.accepted, now.mono);
        for (id, len) in persisted.lens {
            if len == 0 {
                continue;
            }
            // Views the stable order has left are kept only until catch-up
            // has checked that they are held in full.
            let last = if id.view < node.cursor.view {
                kmpk_types::Hlc::ZERO
            } else {
                log.read(id, len, 1)
                    .pop()
                    .map_or(kmpk_types::Hlc::ZERO, |e| e.hlc)
            };
            node.clock.observe(last);
            let mut stream = Stream::stored(len, last);
            if id.view == node.cursor.view {
                stream.emitted = node.cursor.emitted.get(&id.origin).copied().unwrap_or(0);
            }
            node.streams.insert(id, stream);
        }
        if node.views.is_empty()
            && let Some(genesis) = genesis
        {
            node.install(genesis, out);
        }
        node.reset_heard();
        // A restarted node first asks where the cluster is.
        if node.boot_view > ViewNo(0) || node.views.is_empty() {
            node.ask_for_views(out);
        }
        node
    }

    /// Feed one input; the effects are appended to `out` in the order they
    /// must take place.
    pub fn step(&mut self, now: Now, input: Input, log: &dyn LogRead, out: &mut Vec<Effect>) {
        self.now = self.now.max(now.mono);
        self.wall = now.wall;
        match input {
            Input::Tick => {}
            Input::Msg { from, msg } => self.on_msg(from, msg, log, out),
            Input::Write { req, payload } => self.on_write(req, payload, out),
            Input::Durable { r#gen } => self.on_durable(r#gen, out),
            Input::Reconfigure { members } => self.voting.reconfigure = Some(members),
        }
        loop {
            while let Some(msg) = self.loopback.pop_front() {
                self.on_msg(self.cfg.id, msg, log, out);
            }
            self.housekeeping(log, out);
            if self.loopback.is_empty() {
                break;
            }
        }
    }

    /// How far the stable order has been handed out.
    #[must_use]
    pub fn cursor(&self) -> &Cursor {
        &self.cursor
    }

    /// The view the node is in, if it is in one.
    #[must_use]
    pub fn view(&self) -> Option<&View> {
        self.views.get(&self.cur)
    }

    /// Whether writes go straight into a stream now.
    #[must_use]
    pub fn is_origin(&self) -> bool {
        self.origin.is_some() && !self.voting.fenced()
    }

    fn housekeeping(&mut self, log: &dyn LogRead, out: &mut Vec<Effect>) {
        self.drive_catchup(out);
        self.try_accept(out);
        self.emit_stable(log, out);
        self.drive_viewchange(out);
        self.ship(log, out);
    }

    fn on_msg(&mut self, from: NodeId, msg: Msg, log: &dyn LogRead, out: &mut Vec<Effect>) {
        self.last_heard.insert(from, self.now);
        match msg {
            Msg::Append {
                stream,
                first_seq,
                entries,
                announce,
                now,
            } => {
                self.clock.observe(now);
                self.on_append(from, stream, first_seq, entries, announce, out);
            }
            Msg::AppendAck {
                stream,
                durable,
                mine,
                now,
            } => {
                self.clock.observe(now);
                self.on_append_ack(from, stream, durable, mine, out);
            }
            Msg::Prepare { view, ballot } => self.on_prepare(from, view, ballot, out),
            Msg::Promise {
                view,
                ballot,
                accepted,
                lens,
            } => self.on_promise(from, view, ballot, accepted, lens),
            Msg::Accept { ballot, view } => self.on_accept(from, ballot, view, out),
            Msg::Accepted { view, ballot } => self.on_accepted(from, view, ballot, out),
            Msg::GetViews { after } => self.send_views(from, after, out),
            Msg::Views { views } => {
                for view in views {
                    if view.no == self.cur.next() {
                        self.install(view, out);
                    }
                }
            }
            Msg::Fetch { stream, from: seq } => {
                let entries = self.entries_from(stream, seq, self.cfg.max_batch, log);
                self.send(
                    from,
                    Msg::Entries {
                        stream,
                        first_seq: seq,
                        entries,
                    },
                    out,
                );
            }
            Msg::Entries {
                stream,
                first_seq,
                entries,
            } => self.on_entries(stream, first_seq, entries, out),
        }
    }

    fn send(&mut self, to: NodeId, msg: Msg, out: &mut Vec<Effect>) {
        if to == self.cfg.id {
            self.loopback.push_back(msg);
        } else {
            out.push(Effect::Send { to, msg });
        }
    }

    fn store(&mut self, op: StoreOp, out: &mut Vec<Effect>) {
        self.r#gen = self.r#gen.saturating_add(1);
        out.push(Effect::Store {
            r#gen: self.r#gen,
            op,
        });
    }

    /// Do `what` once everything stored so far is on disk.
    fn defer(&mut self, what: Deferred, out: &mut Vec<Effect>) {
        if self.durable_gen >= self.r#gen {
            self.run_deferred(what, out);
        } else {
            self.deferred.push_back((self.r#gen, what));
        }
    }

    fn on_durable(&mut self, r#gen: u64, out: &mut Vec<Effect>) {
        self.durable_gen = self.durable_gen.max(r#gen);
        while self
            .deferred
            .front()
            .is_some_and(|(g, _)| *g <= self.durable_gen)
        {
            if let Some((_, what)) = self.deferred.pop_front() {
                self.run_deferred(what, out);
            }
        }
    }

    fn run_deferred(&mut self, what: Deferred, out: &mut Vec<Effect>) {
        match what {
            Deferred::Send { to, msg } => self.send(to, msg, out),
            Deferred::StreamDurable { stream, len } => self.on_stream_durable(stream, len, out),
        }
    }

    fn send_views(&mut self, to: NodeId, after: ViewNo, out: &mut Vec<Effect>) {
        let views: Vec<View> = self
            .views
            .range(after.next()..)
            .take(64)
            .map(|(_, v)| v.clone())
            .collect();
        if !views.is_empty() {
            self.send(to, Msg::Views { views }, out);
        }
    }

    fn ask_for_views(&mut self, out: &mut Vec<Effect>) {
        let mut peers = self.cfg.peers.clone();
        if let Some(view) = self.view() {
            peers.extend(view.members.iter().copied());
        }
        for peer in peers {
            if peer != self.cfg.id {
                self.send(peer, Msg::GetViews { after: self.cur }, out);
            }
        }
    }

    fn reset_heard(&mut self) {
        self.last_heard.clear();
        if let Some(view) = self.views.get(&self.cur) {
            for &o in &view.origins {
                self.last_heard.insert(o, self.now);
            }
        }
    }

    /// Entries `from..` of a stream: from memory if they are still there,
    /// from the store if not.
    fn entries_from(
        &self,
        stream: StreamId,
        from: u64,
        max: usize,
        log: &dyn LogRead,
    ) -> Vec<Entry> {
        match self.streams.get(&stream) {
            Some(s) if from > s.tail_base => s.tail_from(from, max),
            _ => log.read(stream, from, max),
        }
    }
}
