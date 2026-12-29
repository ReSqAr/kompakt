//! A deterministic simulator for kmpk clusters.
//!
//! Real `kmpk-node` state machines run against a virtual clock, a network
//! that delays, drops and partitions, and disks that lose whatever was not
//! synced when their node crashes. Everything random comes from one seed, so
//! a failing run is a number that reproduces it.
//!
//! ```text
//!   seed ─▶ schedule: writes, crashes, restarts, partitions
//!   event queue (virtual ms) ─▶ node.step ─▶ effects ─▶ more events
//!   after every event: the stable orders of all nodes agree so far
//!   at the end:        every acknowledged write is in it, exactly once
//! ```

#![forbid(unsafe_code)]

mod disk;
mod rng;

pub use rng::Rng;

use bytes::Bytes;
use disk::Disk;
use kmpk_node::{Config, Effect, Input, Node, Now};
use kmpk_types::{Announce, Ballot, Cursor, Hlc, Msg, NodeId, Position, StreamId, View, ViewNo};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};

/// How unkind the world is.
#[derive(Debug, Clone)]
pub struct Faults {
    /// Message delay, in ms, uniform in this range.
    pub delay: (u64, u64),
    /// One message in this many is lost; 0 for none.
    pub drop_one_in: u64,
    /// How long a sync takes, in ms, uniform in this range.
    pub sync: (u64, u64),
    /// One message in this many arrives late, by `late` ms on top of its
    /// delay: long after the messages sent around it. 0 for none.
    pub late_one_in: u64,
    pub late: (u64, u64),
    /// One message in this many arrives twice; 0 for none.
    pub dup_one_in: u64,
}

impl Default for Faults {
    fn default() -> Self {
        Self {
            delay: (1, 5),
            drop_one_in: 0,
            sync: (1, 3),
            late_one_in: 0,
            late: (0, 0),
            dup_one_in: 0,
        }
    }
}

#[derive(Debug)]
enum Event {
    Deliver { to: NodeId, from: NodeId, msg: Msg },
    Tick { node: NodeId },
    Synced { node: NodeId, boot: u64 },
}

struct Queued {
    at: u64,
    order: u64,
    event: Event,
}

impl PartialEq for Queued {
    fn eq(&self, other: &Self) -> bool {
        (self.at, self.order) == (other.at, other.order)
    }
}
impl Eq for Queued {}
impl PartialOrd for Queued {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Queued {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.at, self.order).cmp(&(other.at, other.order))
    }
}

/// One stable entry as a node handed it out.
type StableEntry = (StreamId, u64, Bytes);

struct Host {
    node: Option<Node>,
    disk: Disk,
    /// Counts restarts, so that a sync started before a crash is not taken
    /// for one after it.
    boot: u64,
    sync_pending: bool,
    /// What the consumer of the stable order built, and how far it got.
    stable: Vec<StableEntry>,
    /// The consumer's state as of its last save: what survives a crash.
    saved: (usize, Cursor),
    /// The stamp of the last stable entry handed out since the node started.
    last_stamp: Option<(kmpk_types::Hlc, NodeId)>,
    settled: kmpk_types::Hlc,
    /// The node's wall clock: `now * rate / 1000 + offset`, never below 0.
    clock_rate: u64,
    clock_offset: i64,
}

/// What nodes have told each other, kept across crashes. The stable order
/// rests on nobody ever going back on any of it, so it is checked the moment
/// it happens: a broken word is a bug even in a run where no node acted on it.
#[derive(Default)]
struct Word {
    /// For each stream, what its origin announced: above entry `commit`, the
    /// key, every stamp is above `closed`, the value. Only what says more
    /// than everything at a lower commit is kept, so the values increase.
    announced: BTreeMap<StreamId, BTreeMap<u64, Hlc>>,
    /// Every entry that left its origin, by stream and sequence number.
    entries: BTreeMap<(StreamId, u64), (Hlc, Bytes)>,
    /// The view each ballot was used to propose.
    proposed: BTreeMap<(ViewNo, Ballot), View>,
    /// The view decided under each number.
    decided: BTreeMap<ViewNo, View>,
}

impl Word {
    fn announce(&mut self, stream: StreamId, said: Announce) {
        let all = self.announced.entry(stream).or_default();
        let known = all.range(..=said.commit).next_back().map(|(_, &c)| c);
        if known < Some(said.closed) {
            while let Some((&commit, _)) = all
                .range(said.commit..)
                .next()
                .filter(|&(_, &closed)| closed <= said.closed)
            {
                all.remove(&commit);
            }
            all.insert(said.commit, said.closed);
        }
    }

    fn entry(&mut self, stream: StreamId, seq: u64, hlc: Hlc, payload: &Bytes) {
        if let Some(said) = self.announced.get(&stream) {
            // The strongest thing said about this entry.
            let closed = said.range(..seq).next_back().map(|(_, &c)| c);
            assert!(
                closed < Some(hlc),
                "{stream:?} entry {seq} is stamped {hlc:?}, but its origin had closed {closed:?}"
            );
        }
        let item = (hlc, payload.clone());
        let known = self.entries.entry((stream, seq)).or_insert(item.clone());
        assert_eq!(*known, item, "{stream:?} has two different entries {seq}");
    }

    fn sent(&mut self, from: NodeId, msg: &Msg) {
        match msg {
            Msg::Append {
                stream,
                first_seq,
                entries,
                announce,
                ..
            } => {
                for (seq, entry) in (*first_seq..).zip(entries) {
                    self.entry(*stream, seq, entry.hlc, &entry.payload);
                }
                self.announce(*stream, *announce);
            }
            Msg::AppendAck {
                stream,
                mine: Some(mine),
                ..
            } => {
                let theirs = StreamId {
                    view: stream.view,
                    origin: from,
                };
                self.announce(theirs, *mine);
            }
            Msg::Accept { ballot, view } => {
                let known = self
                    .proposed
                    .entry((view.no, *ballot))
                    .or_insert_with(|| view.clone());
                assert_eq!(known, view, "ballot {ballot:?} proposed two views");
            }
            _ => {}
        }
    }

    fn decided(&mut self, view: &View) {
        let known = self.decided.entry(view.no).or_insert_with(|| view.clone());
        assert_eq!(known, view, "two views were decided as {:?}", view.no);
    }
}

/// When a write was submitted, acknowledged and stable, in virtual ms.
#[derive(Debug, Clone, Default)]
pub struct Timing {
    pub submitted: u64,
    pub acked: Option<u64>,
    pub stable: BTreeMap<NodeId, u64>,
}

/// What became of a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Pending,
    Done(Position),
    Failed,
}

pub struct World {
    pub now: u64,
    pub faults: Faults,
    rng: Rng,
    hosts: BTreeMap<NodeId, Host>,
    queue: BinaryHeap<Reverse<Queued>>,
    order: u64,
    /// Pairs that cannot talk.
    cut: BTreeSet<(NodeId, NodeId)>,
    /// Links on which a message sent before `.0` takes `.1` ms longer.
    slow: BTreeMap<(NodeId, NodeId), (u64, u64)>,
    genesis: View,
    tune: fn(&mut Config),
    /// The stable order as the first node to reach each index saw it.
    canon: Vec<StableEntry>,
    writes: BTreeMap<u64, (NodeId, Outcome)>,
    /// Per write: when it was submitted, acknowledged, and stable on each node.
    timings: BTreeMap<u64, Timing>,
    next_req: u64,
    word: Word,
    pub tick_ms: u64,
    /// Fail as soon as a node goes back on something it told a peer. Off, a
    /// run fails only if that reaches the stable order.
    pub hold_to_word: bool,
    /// Print every input and its effects: for reading a failing seed.
    pub trace: bool,
}

impl World {
    /// A cluster of `members`, started fresh. `tune` adjusts every node's
    /// configuration.
    #[must_use]
    pub fn new(seed: u64, members: &[u32], tune: fn(&mut Config)) -> Self {
        let ids: BTreeSet<NodeId> = members.iter().map(|&n| NodeId(n)).collect();
        let mut world = Self {
            now: 0,
            faults: Faults::default(),
            rng: Rng::new(seed),
            hosts: BTreeMap::new(),
            queue: BinaryHeap::new(),
            order: 0,
            cut: BTreeSet::new(),
            slow: BTreeMap::new(),
            genesis: View::genesis(ids.clone()),
            tune,
            canon: Vec::new(),
            writes: BTreeMap::new(),
            timings: BTreeMap::new(),
            next_req: 0,
            word: Word::default(),
            tick_ms: 1,
            hold_to_word: true,
            trace: false,
        };
        for id in ids {
            world.add_host(id, true);
        }
        world
    }

    /// Add a node. With `founding`, it starts in the first view; without, it
    /// knows only its peers and waits to be let in.
    pub fn add_host(&mut self, id: NodeId, founding: bool) {
        let host = Host {
            node: None,
            disk: Disk::default(),
            boot: 0,
            sync_pending: false,
            stable: Vec::new(),
            saved: (0, Cursor::start()),
            last_stamp: None,
            settled: kmpk_types::Hlc::ZERO,
            clock_rate: 1000,
            clock_offset: 0,
        };
        self.hosts.insert(id, host);
        self.boot(id, founding);
        self.schedule(self.tick_ms, Event::Tick { node: id });
    }

    fn config(&self, id: NodeId) -> Config {
        let mut peers: BTreeSet<NodeId> = self.hosts.keys().copied().collect();
        peers.extend(self.genesis.members.iter().copied());
        let mut cfg = Config::new(id, peers);
        (self.tune)(&mut cfg);
        cfg
    }

    fn boot(&mut self, id: NodeId, founding: bool) {
        let cfg = self.config(id);
        let genesis = founding.then(|| self.genesis.clone());
        let now = self.clocks(id);
        let Some(host) = self.hosts.get_mut(&id) else {
            return;
        };
        host.boot = host.boot.saturating_add(1);
        host.sync_pending = false;
        let (len, cursor) = host.saved.clone();
        host.stable.truncate(len);
        host.last_stamp = None;
        host.settled = kmpk_types::Hlc::ZERO;
        let mut out = Vec::new();
        let node = Node::start(
            cfg,
            host.disk.persisted(),
            genesis,
            cursor,
            now,
            &host.disk,
            &mut out,
        );
        host.node = Some(node);
        self.apply(id, out);
    }

    /// Stop a node; what its disk had not synced is gone.
    pub fn crash(&mut self, id: NodeId) {
        if let Some(host) = self.hosts.get_mut(&id) {
            host.node = None;
            host.disk.lose_unsynced();
        }
    }

    pub fn restart(&mut self, id: NodeId) {
        if self.hosts.get(&id).is_some_and(|h| h.node.is_none()) {
            self.boot(id, false);
        }
    }

    #[must_use]
    pub fn is_up(&self, id: NodeId) -> bool {
        self.hosts.get(&id).is_some_and(|h| h.node.is_some())
    }

    /// Cut `id` off from every other node.
    pub fn isolate(&mut self, id: NodeId) {
        let others: Vec<NodeId> = self.hosts.keys().copied().filter(|&n| n != id).collect();
        for other in others {
            self.cut.insert((id, other));
            self.cut.insert((other, id));
        }
    }

    pub fn heal(&mut self) {
        self.cut.clear();
    }

    /// Give `id` clocks of its own: they run at `rate` per mille of real
    /// time, and its wall clock is `offset` ms off. Calling it again makes the clock
    /// jump, forwards or backwards.
    pub fn set_clock(&mut self, id: NodeId, offset: i64, rate: u64) {
        if let Some(host) = self.hosts.get_mut(&id) {
            host.clock_offset = offset;
            host.clock_rate = rate;
        }
    }

    /// What `id`'s wall clock shows.
    #[must_use]
    pub fn wall(&self, id: NodeId) -> u64 {
        let Some(host) = self.hosts.get(&id) else {
            return self.now;
        };
        let scaled = self.now.saturating_mul(host.clock_rate) / 1000;
        scaled.saturating_add_signed(host.clock_offset)
    }

    /// Both clocks of `id`. They run at the same rate; only the wall clock
    /// is off and jumps.
    fn clocks(&self, id: NodeId) -> Now {
        let rate = self.hosts.get(&id).map_or(1000, |h| h.clock_rate);
        Now {
            mono: self.now.saturating_mul(rate) / 1000,
            wall: self.wall(id),
        }
    }

    /// A latency spike: for the next `for_ms`, what `from` sends to `to`
    /// takes `extra` ms longer.
    pub fn spike(&mut self, from: NodeId, to: NodeId, extra: u64, for_ms: u64) {
        self.slow
            .insert((from, to), (self.now.saturating_add(for_ms), extra));
    }

    /// The stable order so far: for each entry, the node it was written at
    /// and its request number.
    #[must_use]
    pub fn canon(&self) -> Vec<(NodeId, u64)> {
        self.canon
            .iter()
            .filter_map(|(stream, _, payload)| {
                let raw = <[u8; 8]>::try_from(payload.as_ref()).ok()?;
                Some((stream.origin, u64::from_le_bytes(raw)))
            })
            .collect()
    }

    /// Submit a write to `id`. Its payload is its request number, which is
    /// how the checks recognise it later.
    pub fn write(&mut self, id: NodeId) -> u64 {
        let req = self.next_req;
        self.next_req = self.next_req.saturating_add(1);
        if !self.is_up(id) {
            return req;
        }
        self.writes.insert(req, (id, Outcome::Pending));
        self.timings.entry(req).or_default().submitted = self.now;
        let payload = Bytes::copy_from_slice(&req.to_le_bytes());
        self.input(id, Input::Write { req, payload });
        req
    }

    pub fn reconfigure(&mut self, via: NodeId, members: &[u32]) {
        let members = members.iter().map(|&n| NodeId(n)).collect();
        self.input(via, Input::Reconfigure { members });
    }

    #[must_use]
    pub fn outcome(&self, req: u64) -> Option<Outcome> {
        self.writes.get(&req).map(|(_, outcome)| *outcome)
    }

    #[must_use]
    pub fn view_of(&self, id: NodeId) -> Option<View> {
        self.hosts.get(&id)?.node.as_ref()?.view().cloned()
    }

    #[must_use]
    pub fn stable_len(&self, id: NodeId) -> usize {
        self.hosts.get(&id).map_or(0, |h| h.stable.len())
    }

    #[must_use]
    pub fn rng(&mut self) -> &mut Rng {
        &mut self.rng
    }

    fn schedule(&mut self, after: u64, event: Event) {
        self.order = self.order.saturating_add(1);
        self.queue.push(Reverse(Queued {
            at: self.now.saturating_add(after),
            order: self.order,
            event,
        }));
    }

    fn input(&mut self, id: NodeId, input: Input) {
        let now = self.clocks(id);
        let Some(host) = self.hosts.get_mut(&id) else {
            return;
        };
        let Some(node) = host.node.as_mut() else {
            return;
        };
        let mut out = Vec::new();
        let trace = self.trace.then(|| format!("{input:?}"));
        node.step(now, input, &host.disk, &mut out);
        if let Some(input) = trace {
            eprintln!("{now:?} n{} <- {input}", id.0);
            for effect in &out {
                eprintln!("      -> {effect:?}");
            }
        }
        self.apply(id, out);
    }

    fn apply(&mut self, id: NodeId, effects: Vec<Effect>) {
        for effect in effects {
            match effect {
                Effect::Send { to, msg } => {
                    if self.hold_to_word {
                        self.word.sent(id, &msg);
                    }
                    let lost = self.cut.contains(&(id, to))
                        || (self.faults.drop_one_in > 0
                            && self.rng.below(self.faults.drop_one_in) == 0);
                    if !lost {
                        let mut delay = self.rng.between(self.faults.delay.0, self.faults.delay.1);
                        if let Some(&(until, extra)) = self.slow.get(&(id, to))
                            && self.now < until
                        {
                            delay = delay.saturating_add(extra);
                        }
                        if self.faults.late_one_in > 0
                            && self.rng.below(self.faults.late_one_in) == 0
                        {
                            let late = self.rng.between(self.faults.late.0, self.faults.late.1);
                            delay = delay.saturating_add(late);
                        }
                        if self.faults.dup_one_in > 0 && self.rng.below(self.faults.dup_one_in) == 0
                        {
                            let again = delay
                                .saturating_add(self.rng.between(0, self.faults.delay.1.max(1)));
                            let msg = msg.clone();
                            self.schedule(again, Event::Deliver { to, from: id, msg });
                        }
                        self.schedule(delay, Event::Deliver { to, from: id, msg });
                    }
                }
                Effect::Store { r#gen, op } => {
                    if self.hold_to_word
                        && let kmpk_node::StoreOp::View(view) = &op
                    {
                        self.word.decided(view);
                    }
                    let sync = self.rng.between(self.faults.sync.0, self.faults.sync.1);
                    let Some(host) = self.hosts.get_mut(&id) else {
                        continue;
                    };
                    host.disk.apply(r#gen, op);
                    if !host.sync_pending {
                        host.sync_pending = true;
                        let boot = host.boot;
                        // The sync covers whatever is written by the time it
                        // completes, like a group commit.
                        self.schedule(sync, Event::Synced { node: id, boot });
                    }
                }
                Effect::WriteDone { req, at } => {
                    let entry = self.writes.entry(req).or_insert((id, Outcome::Pending));
                    assert_eq!(entry.1, Outcome::Pending, "write {req} was answered twice");
                    entry.1 = Outcome::Done(at);
                    self.timings.entry(req).or_default().acked = Some(self.now);
                }
                Effect::WriteFailed { req } => {
                    if let Some(entry) = self.writes.get_mut(&req) {
                        entry.1 = Outcome::Failed;
                    }
                }
                Effect::Tentative { .. } => {}
                Effect::Settled(hlc) => {
                    if let Some(host) = self.hosts.get_mut(&id) {
                        assert!(host.settled < hlc, "node {id:?}: settled goes backwards");
                        host.settled = hlc;
                    }
                }
                Effect::Stable { stream, seq, entry } => {
                    let Some(host) = self.hosts.get_mut(&id) else {
                        continue;
                    };
                    if let Ok(raw) = <[u8; 8]>::try_from(entry.payload.as_ref()) {
                        let timing = self.timings.entry(u64::from_le_bytes(raw)).or_default();
                        timing.stable.entry(id).or_insert(self.now);
                    }
                    assert!(
                        host.settled < entry.hlc,
                        "node {id:?}: stable entry at {:?}, below what was settled",
                        entry.hlc
                    );
                    let stamp = (entry.hlc, stream.origin);
                    assert!(
                        host.last_stamp < Some(stamp),
                        "node {id:?}: stable stamps go backwards at {stamp:?}"
                    );
                    host.last_stamp = Some(stamp);
                    let item = (stream, seq, entry.payload);
                    let at = host.stable.len();
                    match self.canon.get(at) {
                        Some(canon) => assert_eq!(
                            canon, &item,
                            "node {id:?} disagrees on stable entry {at} at {}ms",
                            self.now
                        ),
                        None => self.canon.push(item.clone()),
                    }
                    host.stable.push(item);
                }
            }
        }
    }

    /// Run until virtual time `until`.
    pub fn run_until(&mut self, until: u64) {
        while self.queue.peek().is_some_and(|Reverse(q)| q.at <= until) {
            let Some(Reverse(next)) = self.queue.pop() else {
                break;
            };
            self.now = next.at;
            match next.event {
                Event::Deliver { to, from, msg } => {
                    if !self.cut.contains(&(from, to)) {
                        self.input(to, Input::Msg { from, msg });
                    }
                }
                Event::Tick { node } => {
                    self.input(node, Input::Tick);
                    self.schedule(self.tick_ms, Event::Tick { node });
                }
                Event::Synced { node, boot } => {
                    let Some(host) = self.hosts.get_mut(&node) else {
                        continue;
                    };
                    if host.boot != boot || host.node.is_none() {
                        continue;
                    }
                    host.sync_pending = false;
                    let r#gen = host.disk.sync();
                    // The consumer saves along with the disk. It may be ahead
                    // of the node's own log; the node must cope.
                    if let Some(n) = host.node.as_ref() {
                        host.saved = (host.stable.len(), n.cursor().clone());
                    }
                    self.input(node, Input::Durable { r#gen });
                }
            }
        }
        self.now = until;
    }

    /// Check what must hold once the cluster has had time to settle: every
    /// node that is up has the whole stable order, and every acknowledged
    /// write is in it exactly once, where its acknowledgement said.
    pub fn check_settled(&self) {
        for (id, host) in &self.hosts {
            if host.node.is_some() {
                assert_eq!(
                    host.stable.len(),
                    self.canon.len(),
                    "node {id:?} has not caught up with the stable order"
                );
            }
        }
        let mut seen: BTreeMap<u64, StreamId> = BTreeMap::new();
        for (stream, _, payload) in &self.canon {
            let mut raw = [0u8; 8];
            raw.copy_from_slice(payload);
            let req = u64::from_le_bytes(raw);
            assert!(req < self.next_req, "stable entry {req} was never written");
            assert!(
                seen.insert(req, *stream).is_none(),
                "write {req} is in the stable order twice"
            );
        }
        for (req, (_, outcome)) in &self.writes {
            if let Outcome::Done(at) = outcome {
                let stream = seen.get(req);
                assert!(stream.is_some(), "acknowledged write {req} is not stable");
                assert_eq!(
                    stream.map(|s| (s.view, s.origin)),
                    Some((at.view, at.origin)),
                    "write {req} is not where its acknowledgement said"
                );
            }
        }
    }

    /// Writes still unanswered, by the node they went to.
    #[must_use]
    pub fn pending(&self) -> Vec<(u64, NodeId)> {
        self.writes
            .iter()
            .filter(|(_, (_, outcome))| *outcome == Outcome::Pending)
            .map(|(req, (node, _))| (*req, *node))
            .collect()
    }

    /// Forget writes a crashed node was holding: nobody will answer them.
    pub fn forget_pending_at(&mut self, id: NodeId) {
        self.writes
            .retain(|_, (node, outcome)| !(*node == id && *outcome == Outcome::Pending));
    }

    #[must_use]
    pub fn timings(&self) -> &BTreeMap<u64, Timing> {
        &self.timings
    }

    #[must_use]
    pub fn canon_len(&self) -> usize {
        self.canon.len()
    }
}
