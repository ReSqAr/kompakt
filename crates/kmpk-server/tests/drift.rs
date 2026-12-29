//! Three real nodes, with real sockets and disks, on links that are slow and
//! have latency spikes and broken connections, and with clocks that are off,
//! drift and jump. What each node hands out as stable must be one sequence,
//! that only ever grows at its end.
//!
//! ```text
//!   node 1 ─▶ link(1→2): holds every byte back for `delay` ─▶ node 2
//! ```
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stdout,
    reason = "test code"
)]

use bytes::Bytes;
use bytesize::ByteSize;
use crossbeam_channel::unbounded;
use kmpk_node as _;
use kmpk_server::{Observer, Options, Server, WallClock, time_of_day};
use kmpk_store::StableRecord;
use kmpk_types::{Hlc, NodeId, Position};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thiserror as _;
use tracing as _;

/// One direction of one pair of nodes. Bytes arrive in order, `delay` ms
/// after they were sent; raising `cut` breaks the connections it has.
struct Link {
    addr: SocketAddr,
    delay: Arc<AtomicU64>,
    cut: Arc<AtomicU64>,
}

fn link(to: SocketAddr) -> Link {
    let listen = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listen.local_addr().unwrap();
    let delay = Arc::new(AtomicU64::new(0));
    let cut = Arc::new(AtomicU64::new(0));
    let (held, cuts) = (Arc::clone(&delay), Arc::clone(&cut));
    std::thread::spawn(move || {
        while let Ok((mut from, _)) = listen.accept() {
            let Ok(mut onward) = TcpStream::connect(to) else {
                continue;
            };
            onward.set_nodelay(true).unwrap();
            let (tx, rx) = unbounded::<(Instant, Vec<u8>)>();
            let (held, cuts) = (Arc::clone(&held), Arc::clone(&cuts));
            let born = cuts.load(Ordering::Relaxed);
            let sender = from.try_clone().unwrap();
            std::thread::spawn(move || {
                let mut buf = vec![0u8; 64 << 10];
                while let Ok(n @ 1..) = from.read(&mut buf) {
                    let due = Instant::now() + Duration::from_millis(held.load(Ordering::Relaxed));
                    if tx.send((due, buf[..n].to_vec())).is_err() {
                        break;
                    }
                }
            });
            std::thread::spawn(move || {
                while let Ok((due, bytes)) = rx.recv() {
                    std::thread::sleep(due.saturating_duration_since(Instant::now()));
                    if cuts.load(Ordering::Relaxed) != born || onward.write_all(&bytes).is_err() {
                        break;
                    }
                }
                let _ = sender.shutdown(Shutdown::Both);
                let _ = onward.shutdown(Shutdown::Both);
            });
        }
    });
    Link { addr, delay, cut }
}

type Order = Vec<(Position, u64)>;

/// What every node handed out, and when each write was stable on each.
#[derive(Default)]
struct Seen {
    orders: BTreeMap<NodeId, Order>,
    stable: BTreeMap<u64, Vec<Instant>>,
    wrong: Vec<String>,
}

struct Watch(NodeId, Arc<Mutex<Seen>>);

impl Observer for Watch {
    fn tentative(&mut self, _: Position, _: &Bytes) {}

    fn stable(&mut self, records: &[StableRecord]) {
        let now = Instant::now();
        let mut seen = self.1.lock().unwrap();
        for record in records {
            let write = u64::from_le_bytes(record.payload.as_ref().try_into().unwrap());
            let order = seen.orders.entry(self.0).or_default();
            let at = order.len();
            let grows = order.last().is_none_or(|&(last, _)| last < record.at);
            let next = record.index == u64::try_from(at).unwrap() + 1;
            order.push((record.at, write));
            let mine = (record.at, write);
            let differs = seen
                .orders
                .iter()
                .find(|(_, other)| other.get(at).is_some_and(|theirs| *theirs != mine))
                .map(|(n, _)| *n);
            if !grows || !next || differs.is_some() {
                seen.wrong.push(format!(
                    "{:?} entry {at}: grows {grows}, next {next}, differs from {differs:?}",
                    self.0
                ));
            }
            seen.stable.entry(write).or_default().push(now);
        }
    }

    fn settled(&mut self, _: Hlc) {}
}

struct Cluster {
    nodes: BTreeMap<NodeId, Server>,
    links: BTreeMap<(NodeId, NodeId), Link>,
    /// Per node: how far off its time of day is, and how much it gains per
    /// second, both in ms.
    clocks: BTreeMap<NodeId, (Arc<AtomicI64>, i64)>,
    seen: Arc<Mutex<Seen>>,
    sent: BTreeMap<u64, Instant>,
    acked: Arc<Mutex<BTreeMap<u64, Instant>>>,
    next: u64,
}

impl Cluster {
    fn start(dir: &Path, delay: u64, clocks: [(i64, i64); 3]) -> Self {
        let ids: Vec<NodeId> = (1..=3).map(NodeId).collect();
        let listens: BTreeMap<NodeId, TcpListener> = ids
            .iter()
            .map(|&n| (n, TcpListener::bind("127.0.0.1:0").unwrap()))
            .collect();
        let mut links = BTreeMap::new();
        for &a in &ids {
            for &b in ids.iter().filter(|&&b| b != a) {
                let l = link(listens[&b].local_addr().unwrap());
                l.delay.store(delay, Ordering::Relaxed);
                links.insert((a, b), l);
            }
        }
        let clocks: BTreeMap<NodeId, (Arc<AtomicI64>, i64)> = ids
            .iter()
            .zip(clocks)
            .map(|(&n, (offset, drift))| (n, (Arc::new(AtomicI64::new(offset)), drift)))
            .collect();
        let seen = Arc::new(Mutex::new(Seen::default()));
        let mut nodes = BTreeMap::new();
        for (id, listen) in listens {
            let (offset, drift) = clocks[&id].clone();
            let born = Instant::now();
            let wall_clock: WallClock = Arc::new(move || {
                let ran = i64::try_from(born.elapsed().as_millis()).unwrap();
                time_of_day()
                    .saturating_add_signed(offset.load(Ordering::Relaxed) + ran * drift / 1000)
            });
            let peers = links
                .iter()
                .filter(|((a, _), _)| *a == id)
                .map(|((_, b), l)| (*b, l.addr))
                .collect();
            let options = Options {
                id,
                listen,
                peers,
                genesis: Some(ids.iter().copied().collect::<BTreeSet<_>>()),
                dir: dir.join(id.0.to_string()),
                memory: ByteSize::from_mib(16),
                tune: |cfg| {
                    cfg.suspect_ms = 400;
                    cfg.viewchange_ms = 150;
                },
                sync_delay: Duration::ZERO,
                wall_clock,
            };
            let watch = Watch(id, Arc::clone(&seen));
            nodes.insert(id, Server::start(options, watch).unwrap());
        }
        Self {
            nodes,
            links,
            clocks,
            seen,
            sent: BTreeMap::new(),
            acked: Arc::default(),
            next: 0,
        }
    }

    fn write(&mut self, to: NodeId) {
        let write = self.next;
        self.next += 1;
        self.sent.insert(write, Instant::now());
        let acked = Arc::clone(&self.acked);
        let done = Box::new(move |outcome: Result<Position, _>| {
            if outcome.is_ok() {
                acked.lock().unwrap().insert(write, Instant::now());
            }
        });
        let payload = Bytes::copy_from_slice(&write.to_le_bytes());
        self.nodes[&to].write(payload, done);
    }

    /// Every node writes once a millisecond for `ms`; `at` runs before each.
    fn load(&mut self, ms: u64, mut at: impl FnMut(&Self, u64)) {
        let start = Instant::now();
        for tick in 0..ms {
            at(self, tick);
            for n in 1..=3 {
                self.write(NodeId(n));
            }
            let due = start + Duration::from_millis(tick + 1);
            std::thread::sleep(due.saturating_duration_since(Instant::now()));
        }
    }

    /// Wait until every write is stable on every node, then check the lot
    /// and print how long it took. The p50, ms.
    fn finish(self, name: &str) -> u128 {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let seen = self.seen.lock().unwrap();
            let all = seen.stable.values().filter(|at| at.len() == 3).count();
            if all == self.sent.len() || Instant::now() > deadline {
                break;
            }
            drop(seen);
            std::thread::sleep(Duration::from_millis(20));
        }
        let seen = self.seen.lock().unwrap();
        assert!(
            seen.wrong.is_empty(),
            "{name}: {} wrong: {:?}",
            seen.wrong.len(),
            &seen.wrong[..seen.wrong.len().min(5)]
        );
        let first = seen.orders.values().next().unwrap();
        assert!(
            seen.orders.len() == 3 && seen.orders.values().all(|o| o == first),
            "{name}: the nodes ended with different orders"
        );
        let writes: BTreeSet<u64> = first.iter().map(|&(_, w)| w).collect();
        assert_eq!(writes.len(), first.len(), "{name}: a write is there twice");
        assert_eq!(writes.len(), self.sent.len(), "{name}: a write is missing");
        let acked = self.acked.lock().unwrap();
        assert_eq!(
            acked.len(),
            self.sent.len(),
            "{name}: a write is unanswered"
        );

        let sorted = |mut v: Vec<u128>| {
            v.sort_unstable();
            v
        };
        let stable = sorted(
            seen.stable
                .iter()
                .map(|(w, at)| (*at.iter().max().unwrap() - self.sent[w]).as_millis())
                .collect(),
        );
        let ack = sorted(
            acked
                .iter()
                .map(|(w, at)| (*at - self.sent[w]).as_millis())
                .collect(),
        );
        let pct = |v: &[u128], p: usize| v[(v.len() - 1) * p / 100];
        let view = self.nodes[&NodeId(1)].view().map_or(0, |v| v.no.0);
        println!(
            "{name:<44} ack p50 {:>4} p99 {:>4}   stable everywhere p50 {:>4} p99 {:>4} max {:>4} ms   view {view}   n={}",
            pct(&ack, 50),
            pct(&ack, 99),
            pct(&stable, 50),
            pct(&stable, 99),
            stable.last().unwrap(),
            stable.len()
        );
        pct(&stable, 50)
    }
}

fn run(name: &str, delay: u64, clocks: [(i64, i64); 3], at: impl FnMut(&Cluster, u64)) -> u128 {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start(dir.path(), delay, clocks);
    std::thread::sleep(Duration::from_millis(300));
    cluster.load(3_000, at);
    cluster.finish(name)
}

const EVEN: [(i64, i64); 3] = [(0, 0); 3];

/// Node 1 is slow to reach both peers for `ms`.
fn spike(cluster: &Cluster, now: u64, extra: u64, ms: u64) {
    for to in [2, 3] {
        let delay = &cluster.links[&(NodeId(1), NodeId(to))].delay;
        match now {
            1_000 => delay.store(extra, Ordering::Relaxed),
            _ if now == 1_000 + ms => delay.store(1, Ordering::Relaxed),
            _ => {}
        }
    }
}

#[test]
fn one_order_on_slow_links_and_wrong_clocks() {
    run("1 ms links", 1, EVEN, |_, _| {});
    let far = run("50 ms links", 50, EVEN, |_, _| {});
    assert!(far >= 100, "p50 {far} ms cannot be on 50 ms links");
    // One an hour behind and gaining, one two hours ahead and losing.
    let off = [(-3_600_000, 50), (0, 0), (7_200_000, -50)];
    run(
        "1 ms links, clocks hours off and drifting",
        1,
        off,
        |_, _| {},
    );
    run("same, and clocks set to and fro", 1, off, |c, now| {
        if now % 200 == 100 {
            let node = NodeId(u32::try_from(now / 200 % 3).unwrap() + 1);
            let by = if now / 600 % 2 == 0 { -30_000 } else { 45_000 };
            c.clocks[&node].0.fetch_add(by, Ordering::Relaxed);
        }
    });
}

#[test]
fn one_order_through_spikes_and_broken_connections() {
    let off = [(-5_000, 0), (0, 0), (9_000, 0)];
    run(
        "100 ms spike from node 1, clocks 14 s apart",
        1,
        off,
        |c, now| {
            spike(c, now, 100, 50);
        },
    );
    run(
        "300 ms spike from node 1, clocks 14 s apart",
        1,
        off,
        |c, now| {
            spike(c, now, 300, 50);
        },
    );
    // Longer than the suspect timeout: node 1 is voted out and back in.
    run(
        "1.5 s spike from node 1, clocks 14 s apart",
        1,
        off,
        |c, now| {
            spike(c, now, 1_500, 50);
        },
    );
    run("connections broken every 250 ms", 1, off, |c, now| {
        if now % 250 == 200 {
            let nth = usize::try_from(now / 250).unwrap() % c.links.len();
            let link = c.links.values().nth(nth).unwrap();
            link.cut.fetch_add(1, Ordering::Relaxed);
        }
    });
}
