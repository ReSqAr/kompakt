//! A running node: the `kmpk-node` state machine driven by one thread, with
//! a RocksDB store, a TCP transport and a thread that syncs the disk.
//!
//! ```text
//!   Server::write ─┐
//!   kmpk-net ──────┼─▶ inbox ─▶ node thread: step, step, step …
//!   sync thread ───┘             ├─ Store effects ─▶ one RocksDB batch, unsynced
//!        ▲                       ├─ Send effects  ─▶ kmpk-net
//!        │                       ├─ WriteDone     ─▶ the caller's callback
//!        │                       └─ Stable        ─▶ index in the store, observers
//!        └── "written through gen g" ◀─┘
//!   sync thread: fsync ─▶ Durable{g} ─▶ inbox
//! ```
//!
//! The node thread never waits for the disk. It writes to RocksDB's
//! write-ahead log and goes on; the sync thread fsyncs whatever has been
//! written when it gets round to it and reports back. Under load one fsync
//! covers many writes: the group commit needs no tuning and no timer.

#![forbid(unsafe_code)]

#[cfg(test)]
use tempfile as _;

use bytes::Bytes;
use bytesize::ByteSize;
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, unbounded};
use kmpk_net::{Net, Outbox};
use kmpk_node::{Config, Effect, Input, Node, Now};
use kmpk_store::{StableRecord, Store};
use kmpk_types::{Hlc, Msg, NodeId, Position, StreamId, View};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tracing::error;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] kmpk_store::Error),
    #[error("transport: {0}")]
    Net(#[from] std::io::Error),
    #[error("the node has stopped")]
    Stopped,
}

/// Why a write was not stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WriteError {
    #[error("this node is not a member of the cluster")]
    NotAMember,
    #[error("the node has stopped")]
    Stopped,
}

/// Called once with the outcome of a write, on the node thread: it must not
/// block.
pub type Done = Box<dyn FnOnce(Result<Position, WriteError>) + Send>;

/// What a node tells whoever builds on it. Called on the node thread, in
/// order: it must not block.
pub trait Observer: Send + 'static {
    /// An entry this node holds that is not stable yet, and may never be.
    fn tentative(&mut self, at: Position, payload: &Bytes);
    /// The next entries of the stable order. They are readable from the
    /// store by the time this is called.
    fn stable(&mut self, records: &[StableRecord]);
    /// Every entry stamped at or below `through` has been handed out as
    /// stable, or never will be.
    fn settled(&mut self, through: Hlc);
}

/// An observer for a node nobody watches.
pub struct Unobserved;

impl Observer for Unobserved {
    fn tentative(&mut self, _: Position, _: &Bytes) {}
    fn stable(&mut self, _: &[StableRecord]) {}
    fn settled(&mut self, _: Hlc) {}
}

pub struct Options {
    pub id: NodeId,
    /// The socket this node accepts connections on, already bound.
    pub listen: TcpListener,
    /// Where every node of the cluster listens, present and prospective.
    pub peers: BTreeMap<NodeId, SocketAddr>,
    /// The members of a new cluster. `None` for a node that joins an
    /// existing one, or restarts.
    pub genesis: Option<BTreeSet<NodeId>>,
    pub dir: PathBuf,
    /// The memory RocksDB may use: block cache and memtables together.
    pub memory: ByteSize,
    /// Adjusts the protocol's timing.
    pub tune: fn(&mut Config),
    /// Extra time every sync takes. For experiments on a machine whose disk
    /// is faster than the one the system is meant for.
    pub sync_delay: Duration,
    /// The time of day, in ms, that stamps follow; [`time_of_day`] outside
    /// of experiments. It may be off, drift and jump: stamps never go back,
    /// and no timeout runs on it.
    pub wall_clock: WallClock,
}

pub type WallClock = Arc<dyn Fn() -> u64 + Send + Sync>;

enum Cmd {
    Msg(NodeId, Msg),
    Write(Bytes, Done),
    Durable(u64),
    Reconfigure(BTreeSet<NodeId>),
    Stop,
}

/// How far the stable order has got on this node, for those who wait.
#[derive(Default)]
struct Progress {
    index: Mutex<u64>,
    moved: Condvar,
}

pub struct Server {
    inbox: Sender<Cmd>,
    store: Store,
    progress: Arc<Progress>,
    view: Arc<Mutex<Option<View>>>,
    threads: Vec<JoinHandle<()>>,
    net: Net,
}

/// The system's time of day, in ms.
#[must_use]
pub fn time_of_day() -> u64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

/// The two clocks a node runs on.
struct Clocks {
    since: Instant,
    wall: WallClock,
}

impl Clocks {
    fn now(&self) -> Now {
        Now {
            mono: u64::try_from(self.since.elapsed().as_millis()).unwrap_or(u64::MAX),
            wall: (self.wall)(),
        }
    }
}

impl Server {
    pub fn start(options: Options, observer: impl Observer) -> Result<Self, Error> {
        let Options {
            id,
            listen,
            peers,
            genesis,
            dir,
            memory,
            tune,
            sync_delay,
            wall_clock,
        } = options;
        let store = Store::open(&dir, memory)?;
        let (inbox, commands) = unbounded();

        let net_inbox = inbox.clone();
        let deliver: kmpk_net::Inbox = Arc::new(move |from, msg| {
            let _ = net_inbox.send(Cmd::Msg(from, msg));
        });
        let (net, outbox) = Net::start(id, listen, &peers, deliver)?;

        let mut cfg = Config::new(id, peers.keys().copied().collect());
        tune(&mut cfg);
        let mut effects = Vec::new();
        let clocks = Clocks {
            since: Instant::now(),
            wall: wall_clock,
        };
        let node = Node::start(
            cfg,
            store.persisted()?,
            genesis.map(View::genesis),
            store.cursor()?,
            clocks.now(),
            &store,
            &mut effects,
        );

        let progress = Arc::new(Progress::default());
        *progress
            .index
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = node.cursor().index;
        let view = Arc::new(Mutex::new(node.view().cloned()));

        let (to_sync, sync_requests) = unbounded::<u64>();
        let sync_store = store.clone();
        let sync_inbox = inbox.clone();
        let syncer = std::thread::Builder::new()
            .name("kmpk-sync".into())
            .spawn(move || sync_loop(&sync_store, &sync_requests, &sync_inbox, sync_delay))?;

        let mut driver = Driver {
            clocks,
            node,
            store: store.clone(),
            outbox,
            observer,
            waiting: HashMap::new(),
            next_req: 0,
            to_sync,
            written_gen: 0,
            progress: Arc::clone(&progress),
            view: Arc::clone(&view),
        };
        let runner = std::thread::Builder::new()
            .name("kmpk-node".into())
            .spawn(move || {
                if let Err(error) = driver.run(effects, &commands) {
                    error!(%error, "node thread stopped on an error");
                }
                driver.fail_waiting();
            })?;

        Ok(Self {
            inbox,
            store,
            progress,
            view,
            threads: vec![runner, syncer],
            net,
        })
    }

    /// Store `payload`. `done` is called once it is durable on a quorum, or
    /// when it is certain that it never will be.
    pub fn write(&self, payload: Bytes, done: Done) {
        if let Err(crossbeam_channel::SendError(Cmd::Write(_, done))) =
            self.inbox.send(Cmd::Write(payload, done))
        {
            done(Err(WriteError::Stopped));
        }
    }

    /// Ask for the cluster to consist of `members` from now on.
    pub fn reconfigure(&self, members: BTreeSet<NodeId>) -> Result<(), Error> {
        self.inbox
            .send(Cmd::Reconfigure(members))
            .map_err(|_| Error::Stopped)
    }

    /// The store, for reading the stable order.
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// The view this node is in.
    #[must_use]
    pub fn view(&self) -> Option<View> {
        self.view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// How many entries the stable order has on this node.
    #[must_use]
    pub fn stable_index(&self) -> u64 {
        *self
            .progress
            .index
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Wait until the stable order has `index` entries here. `false` if it
    /// did not get there in time.
    #[must_use]
    pub fn wait_stable(&self, index: u64, timeout: Duration) -> bool {
        let guard = self
            .progress
            .index
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (guard, _) = self
            .progress
            .moved
            .wait_timeout_while(guard, timeout, |have| *have < index)
            .unwrap_or_else(PoisonError::into_inner);
        *guard >= index
    }
}

impl Server {
    /// Stop the node: it takes no more writes and goes silent. Writes it
    /// was holding end with [`WriteError::Stopped`].
    pub fn stop(&self) {
        let _ = self.inbox.send(Cmd::Stop);
        self.net.stop();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
        let me = std::thread::current().id();
        for thread in self.threads.drain(..) {
            // The last handle may be dropped by a write's callback, which
            // runs on the node thread: that thread cannot wait for itself.
            if thread.thread().id() != me {
                let _ = thread.join();
            }
        }
    }
}

/// Sync whenever something was written, and say how far.
fn sync_loop(store: &Store, requests: &Receiver<u64>, inbox: &Sender<Cmd>, delay: Duration) {
    while let Ok(mut written) = requests.recv() {
        // Everything written before the sync starts is covered by it.
        while let Ok(later) = requests.try_recv() {
            written = later;
        }
        if let Err(error) = store.sync() {
            error!(%error, "sync failed; the node stops acknowledging");
            return;
        }
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        if inbox.send(Cmd::Durable(written)).is_err() {
            return;
        }
    }
}

struct Driver<O> {
    clocks: Clocks,
    node: Node,
    store: Store,
    outbox: Outbox,
    observer: O,
    waiting: HashMap<u64, Done>,
    next_req: u64,
    to_sync: Sender<u64>,
    written_gen: u64,
    progress: Arc<Progress>,
    view: Arc<Mutex<Option<View>>>,
}

/// How many commands one turn of the node thread takes before it writes.
const BURST: usize = 512;
const TICK: Duration = Duration::from_millis(1);

impl<O: Observer> Driver<O> {
    fn run(&mut self, mut effects: Vec<Effect>, commands: &Receiver<Cmd>) -> Result<(), Error> {
        self.apply(&mut effects)?;
        loop {
            let first = match commands.recv_timeout(TICK) {
                Ok(cmd) => Some(cmd),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            };
            let now = self.clocks.now();
            let mut next = first;
            let mut taken = 0usize;
            while let Some(cmd) = next {
                let input = match cmd {
                    Cmd::Msg(from, msg) => Input::Msg { from, msg },
                    Cmd::Write(payload, done) => {
                        let req = self.next_req;
                        self.next_req = self.next_req.saturating_add(1);
                        self.waiting.insert(req, done);
                        Input::Write { req, payload }
                    }
                    Cmd::Durable(r#gen) => Input::Durable { r#gen },
                    Cmd::Reconfigure(members) => Input::Reconfigure { members },
                    Cmd::Stop => return Ok(()),
                };
                self.node.step(now, input, &self.store, &mut effects);
                taken = taken.saturating_add(1);
                next = if taken < BURST {
                    commands.try_recv().ok()
                } else {
                    None
                };
            }
            self.node.step(now, Input::Tick, &self.store, &mut effects);
            self.apply(&mut effects)?;
            if self.store.failed() {
                error!("a store read failed; the node stops");
                return Ok(());
            }
        }
    }

    fn apply(&mut self, effects: &mut Vec<Effect>) -> Result<(), Error> {
        if effects.is_empty() {
            return Ok(());
        }
        let mut writes = self.store.writes();
        let mut stable: Vec<(StreamId, StableRecord)> = Vec::new();
        let mut index = self.node.cursor().index;
        let mut installed = false;
        let stable_count = effects
            .iter()
            .filter(|e| matches!(e, Effect::Stable { .. }))
            .count();
        index = index.saturating_sub(u64::try_from(stable_count).unwrap_or(u64::MAX));
        let mut settled = None;
        let mut sends = Vec::new();
        let mut done = Vec::new();
        for effect in effects.drain(..) {
            match effect {
                Effect::Store { r#gen, op } => {
                    installed |= matches!(op, kmpk_node::StoreOp::View(_));
                    writes.op(&op)?;
                    self.written_gen = r#gen;
                }
                Effect::Send { to, msg } => sends.push((to, msg)),
                Effect::WriteDone { req, at } => done.push((req, Ok(at))),
                Effect::WriteFailed { req } => done.push((req, Err(WriteError::NotAMember))),
                Effect::Tentative { stream, entry, .. } => {
                    let at = Position {
                        view: stream.view,
                        hlc: entry.hlc,
                        origin: stream.origin,
                    };
                    self.observer.tentative(at, &entry.payload);
                }
                Effect::Settled(through) => settled = Some(through),
                Effect::Stable { stream, seq, entry } => {
                    index = index.saturating_add(1);
                    writes.stable(index, stream, seq)?;
                    let record = StableRecord {
                        index,
                        at: Position {
                            view: stream.view,
                            hlc: entry.hlc,
                            origin: stream.origin,
                        },
                        payload: entry.payload,
                    };
                    stable.push((stream, record));
                }
            }
        }
        if !stable.is_empty() {
            writes.cursor(self.node.cursor())?;
        }
        let wrote = !writes.is_empty();
        if wrote {
            writes.commit()?;
            let _ = self.to_sync.send(self.written_gen);
        }
        for (to, msg) in sends {
            self.outbox.send(to, msg);
        }
        for (req, outcome) in done {
            if let Some(done) = self.waiting.remove(&req) {
                done(outcome);
            }
        }
        if installed {
            *self.view.lock().unwrap_or_else(PoisonError::into_inner) = self.node.view().cloned();
        }
        if !stable.is_empty() {
            let records: Vec<StableRecord> = stable.into_iter().map(|(_, r)| r).collect();
            self.observer.stable(&records);
            *self
                .progress
                .index
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = index;
            self.progress.moved.notify_all();
        }
        if let Some(through) = settled {
            self.observer.settled(through);
        }
        Ok(())
    }

    fn fail_waiting(&mut self) {
        for (_, done) in self.waiting.drain() {
            done(Err(WriteError::Stopped));
        }
    }
}
