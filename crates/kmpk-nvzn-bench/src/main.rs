//! The same nvzn projection, the same load, on zslg and on kmpk.
//!
//! Three nodes in one process, each folding the log into its own store. A
//! paced load deposits into accounts through each node's event writer. Two
//! figures per write: when it was acknowledged, and when the fold on the
//! node that took it had it in the stable state — the delay a consistent
//! read pays. At the end every node must hold the same accounts.

#![forbid(unsafe_code)]
#![allow(clippy::print_stdout, reason = "the figures are the output")]
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "a benchmark stops on the first failure"
)]
#![allow(unused_crate_dependencies, reason = "shared with the library half")]

mod timings;

use bytesize::ByteSize;
use clap::{Parser, ValueEnum};
use futures::FutureExt;
use kmpk_nvzn_bench::log;
use kmpk_server::{Options, Server};
use kmpk_types::NodeId;
use nvzn::{
    Dispatcher, Projection, ProjectionId, ProjectionTypeId, Ref, StoreConfig, Tenant, View, Write,
};
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Serialize, Deserialize, Clone)]
struct DepositV1 {
    account: u64,
    amount: u64,
    memo: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct ClosedV1 {
    account: u64,
}

nvzn::define_events! {
    event::Event = {
        event 1 := Deposit {
            version 1 => DepositV1
        }

        event 2 := Closed {
            version 1 => ClosedV1
        }
    } subsets {
        AccountEvent := Deposit | Closed,
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct Account {
    id: u64,
    balance: u64,
    deposits: u64,
}

fn account(id: u64) -> Ref<Account> {
    Ref::new(ProjectionId::from_u128(u128::from(id)))
}

/// Read the row, change it, write it back: the fold cannot reorder these.
impl Projection for Account {
    type Event<'a> = event::AccountEvent<'a>;
    const TYPE_ID: ProjectionTypeId = ProjectionTypeId::from_string_hash("Account", 0);

    fn id(&self) -> Ref<Self> {
        account(self.id)
    }

    fn next(event: &event::AccountEvent, view: &View<'_>) -> Result<Vec<Write<Self>>, nvzn::Error> {
        match event {
            event::AccountEvent::Deposit(d) => {
                let was = view.get(account(d.account))?;
                let (balance, deposits) = was.map_or((0, 0), |a| (a.balance, a.deposits));
                Ok(vec![Write::Set(Account {
                    id: d.account,
                    balance: balance.wrapping_add(d.amount),
                    deposits: deposits.saturating_add(1),
                })])
            }
            event::AccountEvent::Closed(c) => Ok(vec![Write::Delete(account(c.account))]),
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
enum Log {
    Kmpk,
    Zslg,
}

#[derive(Parser, Debug, Clone)]
struct Args {
    #[arg(long, value_enum)]
    log: Log,
    /// Writes per second, over all nodes.
    #[arg(long, default_value_t = 1000)]
    rate: u64,
    #[arg(long, default_value_t = 20)]
    secs: u64,
    #[arg(long, default_value_t = 3)]
    warmup_secs: u64,
    #[arg(long, default_value_t = 100_000)]
    accounts: u64,
    /// Events per write: more than one makes every write a transaction.
    #[arg(long, default_value_t = 1)]
    events_per_write: usize,
    #[arg(long, default_value_t = 200)]
    memo_bytes: usize,
    /// kmpk: extra milliseconds per sync, to stand in for a slower disk.
    #[arg(long, default_value_t = 0)]
    sync_delay_ms: u64,
    /// zslg: how often the leader cuts the stable log, if not its default.
    #[arg(long)]
    snapshot_interval_ms: Option<u64>,
    /// zslg: how far behind its clock the leader cuts, if not the default.
    #[arg(long)]
    cutoff_ms: Option<u64>,
    /// zslg: how often the leader asks the replicas whether they have drained
    /// a cutoff, if not the default.
    #[arg(long)]
    quorum_poll_ms: Option<u64>,
    /// zslg: microseconds each replica's live tail holds an entry to batch
    /// what its subscribers are woken for.
    #[arg(long, default_value_t = 0)]
    live_linger_us: u64,
    /// zslg: keep the stable log in the local store's rows instead of a copy.
    #[arg(long)]
    merged: bool,
    /// zslg, with --merged: keep the replica log's payloads in those rows too.
    #[arg(long)]
    indexed: bool,
    /// Sample every thread's stack by CPU time and write the folded stacks
    /// here. Needs the `profile` feature.
    #[arg(long)]
    profile: Option<std::path::PathBuf>,
    /// Record and print the timings of the path that builds the stable log.
    #[arg(long)]
    timings: bool,
    /// zslg: SST files each node's log store keeps open; -1 for all.
    #[arg(long, allow_hyphen_values = true)]
    log_open_files: Option<i32>,
    /// Memory for each node's log store, MiB.
    #[arg(long, default_value_t = 32)]
    log_memory_mib: u64,
    /// Memory for each node's projection store, MiB.
    #[arg(long, default_value_t = 32)]
    rows_memory_mib: u64,
    /// Fold each burst without first fetching its rows in one batched read.
    #[arg(long)]
    no_fold_prefetch: bool,
    /// Memory for rows each fold keeps at hand, MiB.
    #[arg(long, default_value_t = 0)]
    row_cache_mib: u64,
    /// Threads reading ahead of each fold.
    #[arg(long, default_value_t = 0)]
    fold_readers: usize,
    /// SST files each projection store keeps open; -1 for all.
    #[arg(long, allow_hyphen_values = true)]
    open_files: Option<i32>,
}

struct Node {
    writer: nvzn::EventWriter<event::Event>,
    reader: nvzn::Reader<event::Event>,
    log: Arc<dyn zslg::Reader>,
}

/// What must stay alive for the nodes to run.
#[derive(Default)]
struct Rig {
    servers: Vec<Arc<Server>>,
    tokens: Vec<CancellationToken>,
}

async fn fold_on(
    args: &Args,
    dir: &Path,
    writer: Arc<dyn zslg::Writer>,
    reader: Arc<dyn zslg::Reader>,
    token: &CancellationToken,
) -> Node {
    let mut config = StoreConfig::new(dir.join("rows"));
    config.memory = ByteSize::from_mib(args.rows_memory_mib);
    config.row_cache = ByteSize::from_mib(args.row_cache_mib);
    config.fold_readers = args.fold_readers;
    config.fold_prefetch = !args.no_fold_prefetch;
    config.max_open_files = args.open_files;
    let log = Arc::clone(&reader);
    let mut dispatcher = Dispatcher::new(&config, writer, reader, token)
        .boxed()
        .await
        .expect("dispatcher");
    let mut manager = dispatcher.new_handler(Tenant::new("bench", 0));
    manager.register::<Account>().expect("register");
    let (writer, reader) = manager.finalise().expect("finalise");
    let handle = dispatcher.finalise().await.expect("fold");
    tokio::spawn(async move {
        if let Ok(Err(error)) = handle.await {
            println!("fold stopped: {error}");
        }
    });
    Node {
        writer,
        reader,
        log,
    }
}

async fn start_kmpk(args: &Args, root: &Path, rig: &mut Rig) -> Vec<Node> {
    let ids: Vec<NodeId> = (1..=3).map(NodeId).collect();
    let mut listeners = BTreeMap::new();
    let mut peers = BTreeMap::new();
    for &id in &ids {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        peers.insert(id, listener.local_addr().expect("addr"));
        listeners.insert(id, listener);
    }
    let mut nodes = Vec::new();
    for (id, listen) in listeners {
        let dir = root.join(format!("node-{}", id.0));
        let (tap, log) = log(id);
        let options = Options {
            id,
            listen,
            peers: peers.clone(),
            genesis: Some(ids.iter().copied().collect()),
            dir: dir.join("log"),
            memory: ByteSize::from_mib(args.log_memory_mib),
            tune: |_| {},
            sync_delay: Duration::from_millis(args.sync_delay_ms),
            wall_clock: std::sync::Arc::new(kmpk_server::time_of_day),
        };
        let server = Arc::new(Server::start(options, tap).expect("node"));
        log.attach(Arc::clone(&server));
        rig.servers.push(server);
        let token = CancellationToken::new();
        let log = Arc::new(log);
        nodes.push(fold_on(args, &dir, log.clone(), log, &token).await);
        rig.tokens.push(token);
    }
    nodes
}

fn reserve_port() -> SocketAddr {
    let sock = TcpListener::bind("127.0.0.1:0").expect("bind");
    sock.local_addr().expect("addr")
}

async fn start_zslg(args: &Args, root: &Path, rig: &mut Rig) -> Vec<Node> {
    use zslg::{HostPort, ObjectStoreConfig, PeerAddr, ReplicaNode, ReplicaNodeConfig, ServerName};
    let names: Vec<String> = (0..3).map(|i| format!("node-{i}")).collect();
    let addrs: Vec<SocketAddr> = names.iter().map(|_| reserve_port()).collect();
    let peers: Vec<PeerAddr> = names
        .iter()
        .zip(&addrs)
        .map(|(name, addr)| PeerAddr {
            addr: HostPort::from(*addr),
            server_name: ServerName::from(name.clone()),
        })
        .collect();
    std::fs::create_dir_all(root.join("objects")).expect("dir");
    let mut nodes = Vec::new();
    for (name, addr) in names.iter().zip(&addrs) {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).expect("dir");
        let mut cfg = ReplicaNodeConfig::new(
            ServerName::from(name.clone()),
            peers.clone(),
            ServerName::from(names[0].clone()),
            *addr,
            dir.join("log"),
            ObjectStoreConfig::LocalFs {
                root: root.join("objects"),
            },
        )
        .expect("config");
        cfg.storage_memory = ByteSize::from_mib(args.log_memory_mib);
        if let Some(ms) = args.snapshot_interval_ms {
            cfg.snapshot_interval = Duration::from_millis(ms);
        }
        if let Some(ms) = args.cutoff_ms {
            cfg.snapshot_cutoff_timeout = Duration::from_millis(ms);
        }
        if let Some(ms) = args.quorum_poll_ms {
            cfg.learner_quorum_poll_interval = Duration::from_millis(ms);
        }
        cfg.replica_log_live_tail_linger = Duration::from_micros(args.live_linger_us);
        cfg.stable_log_merged = args.merged;
        cfg.replica_log_indexed = args.indexed;
        if args.merged {
            // A snapshot is adopted without loading only if it is at most
            // half this many entries: it is announced in one burst.
            cfg.stable_log_subscriber_queue_capacity = bytesize::nonzero(65_536);
        }
        cfg.storage_max_open_files = args.log_open_files;
        let node = ReplicaNode::start(cfg)
            .boxed()
            .await
            .expect("start")
            .wait_until_ready()
            .boxed()
            .await
            .expect("ready");
        let token = node.shutdown_token();
        let (writer, reader) = (node.writer(), node.reader());
        tokio::spawn(async move {
            let _ = node.run().boxed().await;
        });
        nodes.push(fold_on(args, &dir, writer, reader, &token).await);
        rig.tokens.push(token);
    }
    nodes
}

#[derive(Default)]
struct Samples {
    on: AtomicBool,
    micros: Mutex<Vec<u32>>,
}

impl Samples {
    fn record(&self, since: Duration) {
        if self.on.load(Ordering::Relaxed) {
            let micros = u32::try_from(since.as_micros()).unwrap_or(u32::MAX);
            self.micros.lock().expect("samples").push(micros);
        }
    }

    fn report(&self, name: &str) {
        let mut v = std::mem::take(&mut *self.micros.lock().expect("samples"));
        if v.is_empty() {
            println!("  {name:<22} no samples");
            return;
        }
        v.sort_unstable();
        let at = |p: usize| {
            let i = v.len().saturating_sub(1).saturating_mul(p) / 1000;
            f64::from(v.get(i).copied().unwrap_or(0)) / 1000.0
        };
        println!(
            "  {name:<22} p50 {:>9.2}  p90 {:>9.2}  p99 {:>9.2}  p99.9 {:>9.2}  max {:>9.2} ms  (n={})",
            at(500),
            at(900),
            at(990),
            at(999),
            at(1000),
            v.len()
        );
    }
}

fn rss_mib(field: &str) -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let kb = status
        .lines()
        .find(|l| l.starts_with(field))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);
    kb / 1024.0
}

/// CPU time of the process's threads, by thread name, most first. Threads
/// that have ended are the difference to the process's total.
fn cpu_by_thread() -> String {
    let ticks = |stat: &str| -> u64 {
        // Fields after the name, which may itself hold spaces: utime and
        // stime are the 12th and 13th.
        let rest = stat.rsplit_once(") ").map_or("", |(_, rest)| rest);
        let mut fields = rest.split_whitespace().skip(11);
        let utime: u64 = fields.next().and_then(|v| v.parse().ok()).unwrap_or(0);
        let stime: u64 = fields.next().and_then(|v| v.parse().ok()).unwrap_or(0);
        utime.saturating_add(stime)
    };
    let mut by_name: BTreeMap<String, u64> = BTreeMap::new();
    let mut live = 0u64;
    for task in std::fs::read_dir("/proc/self/task")
        .into_iter()
        .flatten()
        .flatten()
    {
        let Ok(stat) = std::fs::read_to_string(task.path().join("stat")) else {
            continue;
        };
        let name = stat
            .split_once('(')
            .and_then(|(_, rest)| rest.rsplit_once(')'))
            .map_or("?", |(name, _)| name)
            .trim_end_matches(|c: char| c.is_ascii_digit() || c == '-' || c == ':')
            .to_owned();
        let used = ticks(&stat);
        live = live.saturating_add(used);
        *by_name.entry(name).or_default() += used;
    }
    let total = std::fs::read_to_string("/proc/self/stat").map_or(0, |s| ticks(&s));
    by_name.insert("(ended threads)".into(), total.saturating_sub(live));
    let mut sorted: Vec<(String, u64)> = by_name.into_iter().collect();
    sorted.sort_by_key(|(_, used)| Reverse(*used));
    sorted
        .iter()
        .filter(|(_, used)| *used >= 20)
        .map(|(name, used)| format!("{name} {:.1}", *used as f64 / 100.0))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Record, for every acknowledged write, when the log's stable watermark has
/// passed it: the write is in the stable log, whether or not it is folded.
fn track_logged(node: &Node, logged: Arc<Samples>) -> Waiting {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(zslg::Hlc, Instant)>();
    let log = Arc::clone(&node.log);
    tokio::spawn(async move {
        let mut waiting: BinaryHeap<Reverse<(zslg::Hlc, Instant)>> = BinaryHeap::new();
        let mut tick = tokio::time::interval(Duration::from_millis(1));
        loop {
            tick.tick().await;
            loop {
                match rx.try_recv() {
                    Ok(item) => waiting.push(Reverse(item)),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
                    Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => return,
                }
            }
            let Some(through) = log.stable_watermark() else {
                continue;
            };
            while let Some(Reverse((hlc, since))) = waiting.peek().copied() {
                if hlc > through {
                    break;
                }
                waiting.pop();
                logged.record(since.elapsed());
            }
        }
    });
    tx
}

type Waiting = tokio::sync::mpsc::UnboundedSender<(zslg::Hlc, Instant)>;

/// Record, for every acknowledged write, when the fold has passed it.
fn track_folded(node: &Node, folded: Arc<Samples>) -> Waiting {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<(zslg::Hlc, Instant)>();
    let mut watermark = node.reader.folded_watermark();
    tokio::spawn(async move {
        let mut waiting: BinaryHeap<Reverse<(zslg::Hlc, Instant)>> = BinaryHeap::new();
        loop {
            tokio::select! {
                got = rx.recv() => match got {
                    Some(item) => waiting.push(Reverse(item)),
                    None => return,
                },
                changed = watermark.changed() => if changed.is_err() { return },
            }
            let Some(through) = *watermark.borrow() else {
                continue;
            };
            while let Some(Reverse((hlc, since))) = waiting.peek().copied() {
                if hlc > through {
                    break;
                }
                waiting.pop();
                folded.record(since.elapsed());
            }
        }
    });
    tx
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args = Args::parse();
    let timings = args.timings.then(timings::install);
    #[cfg(feature = "profile")]
    let profiler = args.profile.as_ref().map(|_| {
        pprof::ProfilerGuardBuilder::default()
            .frequency(499)
            .build()
            .expect("profiler")
    });
    #[cfg(not(feature = "profile"))]
    assert!(
        args.profile.is_none(),
        "--profile needs the `profile` feature"
    );
    let temp = tempfile::tempdir_in(".").expect("tempdir");
    let mut rig = Rig::default();
    let nodes = match args.log {
        Log::Kmpk => start_kmpk(&args, temp.path(), &mut rig).await,
        Log::Zslg => start_zslg(&args, temp.path(), &mut rig).await,
    };
    let nodes: Vec<Arc<Node>> = nodes.into_iter().map(Arc::new).collect();

    let acked = Arc::new(Samples::default());
    let folded = Arc::new(Samples::default());
    let trackers: Vec<Waiting> = nodes
        .iter()
        .map(|n| track_folded(n, Arc::clone(&folded)))
        .collect();
    let logged = Arc::new(Samples::default());
    let loggers: Vec<Waiting> = nodes
        .iter()
        .map(|n| track_logged(n, Arc::clone(&logged)))
        .collect();
    let (count, failed) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let stop = Arc::new(AtomicBool::new(false));
    let memo = "m".repeat(args.memo_bytes);

    // When slow writes were submitted, in tenths of a second since the start.
    let slow: Arc<Mutex<BTreeMap<u128, (u64, u128)>>> = Arc::default();
    let epoch = Instant::now();

    let pacer = {
        let slow = Arc::clone(&slow);
        let (nodes, trackers, args) = (nodes.clone(), trackers.clone(), args.clone());
        let loggers = loggers.clone();
        let (acked, count, failed, stop) = (
            Arc::clone(&acked),
            Arc::clone(&count),
            Arc::clone(&failed),
            Arc::clone(&stop),
        );
        tokio::spawn(async move {
            let gap = Duration::from_nanos(1_000_000_000 / args.rate.max(1));
            let mut due = tokio::time::Instant::now();
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let at = usize::try_from(n % 3).unwrap_or(0);
                let (node, tracker) = (Arc::clone(&nodes[at]), trackers[at].clone());
                let logger = loggers[at].clone();
                let events: Vec<event::Event> = (0..args.events_per_write)
                    .map(|k| {
                        let salt = u64::try_from(k).unwrap_or(0);
                        DepositV1 {
                            account: n.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(salt)
                                % args.accounts,
                            amount: 1,
                            memo: memo.clone(),
                        }
                        .into()
                    })
                    .collect();
                let (acked, count, failed) =
                    (Arc::clone(&acked), Arc::clone(&count), Arc::clone(&failed));
                let slow = Arc::clone(&slow);
                tokio::spawn(async move {
                    let started = Instant::now();
                    match node.writer.write(&events).await {
                        Ok(id) => {
                            let took = started.elapsed();
                            if took > Duration::from_millis(50) {
                                let at = started.duration_since(epoch).as_millis() / 100;
                                let mut slow = slow.lock().expect("slow");
                                let entry = slow.entry(at).or_default();
                                entry.0 += 1;
                                entry.1 = entry.1.max(took.as_millis());
                            }
                            acked.record(took);
                            count.fetch_add(1, Ordering::Relaxed);
                            let _ = tracker.send((id.hlc(), started));
                            let _ = logger.send((id.hlc(), started));
                        }
                        Err(_) => {
                            failed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
                n = n.wrapping_add(1);
                due += gap;
                tokio::time::sleep_until(due).await;
            }
            n
        })
    };

    tokio::time::sleep(Duration::from_secs(args.warmup_secs)).await;
    acked.on.store(true, Ordering::Relaxed);
    folded.on.store(true, Ordering::Relaxed);
    logged.on.store(true, Ordering::Relaxed);
    let before = count.load(Ordering::Relaxed);
    let started = Instant::now();
    tokio::time::sleep(Duration::from_secs(args.secs)).await;
    let elapsed = started.elapsed().as_secs_f64();
    let done = count.load(Ordering::Relaxed).saturating_sub(before);
    let (rss, peak) = (rss_mib("VmRSS:"), rss_mib("VmHWM:"));
    stop.store(true, Ordering::Relaxed);
    let submitted = pacer.await.expect("pacer");

    #[cfg(feature = "profile")]
    if let (Some(profiler), Some(path)) = (profiler, &args.profile) {
        write_profile(&profiler, path);
    }
    // Let the folds finish, then compare what the nodes hold.
    let settle = Instant::now();
    let mut totals = Vec::new();
    loop {
        totals.clear();
        for node in &nodes {
            let _ = node.reader.sync().await;
            let snapshot = node.reader.snapshot().expect("snapshot");
            let rows = snapshot.select::<Account>().collect().expect("rows");
            let deposits: u64 = rows.iter().map(|a| a.deposits).sum();
            let balance: u64 = rows.iter().map(|a| a.balance).sum();
            totals.push((rows.len(), deposits, balance));
        }
        let want = count
            .load(Ordering::Relaxed)
            .saturating_mul(u64::try_from(args.events_per_write).unwrap_or(1));
        if totals.iter().all(|t| t.1 == want) || settle.elapsed() > Duration::from_secs(60) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    acked.on.store(false, Ordering::Relaxed);
    folded.on.store(false, Ordering::Relaxed);
    logged.on.store(false, Ordering::Relaxed);

    println!(
        "{:?}: {} writes/s offered, {} event(s) per write, {} accounts, sync delay {} ms",
        args.log, args.rate, args.events_per_write, args.accounts, args.sync_delay_ms
    );
    #[allow(clippy::cast_precision_loss, reason = "a rate for display")]
    let rate = done as f64 / elapsed;
    println!(
        "  acknowledged {rate:.0} writes/s   submitted {submitted}   failed {}   rss {rss:.0} MiB (peak {peak:.0} MiB; 3 nodes, 3 folds and the load)",
        failed.load(Ordering::Relaxed)
    );
    acked.report("acknowledged");
    logged.report("in the stable log");
    folded.report("in the stable state");
    let slow = slow.lock().expect("slow");
    if !slow.is_empty() {
        println!("  writes acknowledged after more than 50 ms, by when they were submitted:");
        for (at, (n, max)) in slow.iter() {
            #[allow(clippy::cast_precision_loss, reason = "a time for display")]
            let secs = *at as f64 / 10.0;
            println!("    {secs:>5.1}s  {n:>5} writes, slowest {max} ms");
        }
    }
    println!("  cpu seconds by thread: {}", cpu_by_thread());
    if args.merged {
        let (adopted, loaded) = zslg_stable_log::merged_counts();
        println!(
            "  merged stable log: {adopted} ranges adopted without loading, {loaded} chunks loaded"
        );
        let (written, spared) = zslg_log::WrittenRows::totals();
        println!("  rows, all nodes: {written} written, {spared} writes spared");
    }
    if let Some(timings) = &timings {
        timings.print();
    }
    println!(
        "  the folds took {:.1}s to finish after the load stopped",
        settle.elapsed().as_secs_f64()
    );
    for (i, (rows, deposits, balance)) in totals.iter().enumerate() {
        println!("  node {i}: {rows} accounts, {deposits} deposits, balance {balance}");
    }
    let agree = totals.windows(2).all(|w| w[0] == w[1]);
    println!("  nodes agree: {agree}");
    for token in &rig.tokens {
        token.cancel();
    }
    for server in &rig.servers {
        server.stop();
    }
    // Node and fold threads are still winding down; the figures are out.
    std::process::exit(i32::from(!agree));
}

/// One line per distinct stack: thread, then frames from the outermost in,
/// then how many samples.
#[cfg(feature = "profile")]
fn write_profile(profiler: &pprof::ProfilerGuard<'_>, path: &std::path::Path) {
    use std::io::Write as _;
    let report = profiler.report().build().expect("profile report");
    let mut out = std::io::BufWriter::new(std::fs::File::create(path).expect("profile file"));
    for (frames, count) in &report.data {
        let mut line = frames.thread_name.clone();
        for frame in frames.frames.iter().rev() {
            for symbol in frame.iter().rev() {
                line.push(';');
                line.push_str(&symbol.name());
            }
        }
        writeln!(out, "{line} {count}").expect("write profile");
    }
}
