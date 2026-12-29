//! A load generator: a kmpk cluster in one process, over real TCP sockets
//! and real disks, and how long its writes take.
//!
//! Two figures per write: when it was acknowledged (durable on a quorum),
//! and when each node handed it out as stable. Load is either closed-loop
//! (`--inflight`: that many writes outstanding at all times) or paced
//! (`--rate`: that many per second, whatever the cluster does).

#![forbid(unsafe_code)]
#![allow(clippy::print_stdout, reason = "the figures are the output")]

use bytes::Bytes;
use bytesize::ByteSize;
use clap::Parser;
use kmpk_server::{Observer, Options, Server};
use kmpk_store::StableRecord;
use kmpk_types::{Hlc, NodeId, Position};
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

#[derive(Parser, Debug, Clone)]
struct Args {
    #[arg(long, default_value_t = 3)]
    nodes: u32,
    /// Closed loop: this many writes outstanding, spread over the nodes.
    #[arg(long, default_value_t = 64)]
    inflight: usize,
    /// Paced: this many writes per second in total. Overrides `--inflight`.
    #[arg(long)]
    rate: Option<u64>,
    #[arg(long, default_value_t = 20)]
    secs: u64,
    #[arg(long, default_value_t = 3)]
    warmup_secs: u64,
    #[arg(long, default_value_t = 128)]
    payload_min: usize,
    #[arg(long, default_value_t = 512)]
    payload_max: usize,
    /// Extra milliseconds per sync, to stand in for a slower disk.
    #[arg(long, default_value_t = 0)]
    sync_delay_ms: u64,
    /// RocksDB memory per node, MiB.
    #[arg(long, default_value_t = 32)]
    memory_mib: u64,
    /// With traffic, origins say where they stand at most this often (ms).
    #[arg(long, default_value_t = 2)]
    announce_ms: u64,
    /// Where the nodes keep their data. A temporary directory if unset.
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Stop this node half way through the measurement.
    #[arg(long)]
    kill: Option<u32>,
}

/// Latencies in microseconds, recorded only while `on` is set.
#[derive(Default)]
struct Samples {
    on: AtomicBool,
    micros: Mutex<Vec<u32>>,
}

impl Samples {
    fn record(&self, since: Duration) {
        if self.on.load(Ordering::Relaxed) {
            let micros = u32::try_from(since.as_micros()).unwrap_or(u32::MAX);
            self.micros
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(micros);
        }
    }

    fn report(&self, name: &str) {
        let mut v =
            std::mem::take(&mut *self.micros.lock().unwrap_or_else(PoisonError::into_inner));
        if v.is_empty() {
            println!("  {name:<26} no samples");
            return;
        }
        v.sort_unstable();
        let at = |p: usize| {
            let i = v.len().saturating_sub(1).saturating_mul(p) / 1000;
            f64::from(v.get(i).copied().unwrap_or(0)) / 1000.0
        };
        println!(
            "  {name:<26} p50 {:>8.2}  p90 {:>8.2}  p99 {:>8.2}  p99.9 {:>8.2}  max {:>8.2} ms  (n={})",
            at(500),
            at(900),
            at(990),
            at(999),
            at(1000),
            v.len()
        );
    }
}

/// Records how long after its submission a write became stable on a node.
/// The first 8 bytes of every payload are its submission time.
struct StableLag {
    epoch: Instant,
    samples: Arc<Samples>,
}

impl Observer for StableLag {
    fn tentative(&mut self, _: Position, _: &Bytes) {}

    fn stable(&mut self, records: &[StableRecord]) {
        let now = self.epoch.elapsed();
        for record in records {
            if let Some(raw) = record.payload.first_chunk::<8>() {
                let submitted = Duration::from_nanos(u64::from_le_bytes(*raw));
                self.samples.record(now.saturating_sub(submitted));
            }
        }
    }

    fn settled(&mut self, _: Hlc) {}
}

struct Load {
    epoch: Instant,
    args: Args,
    ack: Samples,
    acked: AtomicU64,
    failed: AtomicU64,
    stop: AtomicBool,
    seed: AtomicU64,
}

impl Load {
    fn payload(&self) -> Bytes {
        // xorshift: cheap, and the payloads need only be incompressible-ish.
        let mut x = self
            .seed
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
            | 1;
        let span = self
            .args
            .payload_max
            .saturating_sub(self.args.payload_min)
            .max(1);
        let len = self
            .args
            .payload_min
            .saturating_add(usize::try_from(x).unwrap_or(0) % span);
        let mut bytes = Vec::with_capacity(len.max(8));
        let submitted = u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX);
        bytes.extend_from_slice(&submitted.to_le_bytes());
        while bytes.len() < len {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            bytes.extend_from_slice(&x.to_le_bytes());
        }
        Bytes::from(bytes)
    }

    /// Submit one write; with `again`, submit the next when it is done.
    fn submit(self: &Arc<Self>, server: &Arc<Server>, again: bool) {
        let started = Instant::now();
        let load = Arc::clone(self);
        let next = Arc::clone(server);
        server.write(
            self.payload(),
            Box::new(move |outcome| {
                match outcome {
                    Ok(_) => {
                        load.ack.record(started.elapsed());
                        load.acked.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {
                        load.failed.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                }
                if again && !load.stop.load(Ordering::Relaxed) {
                    load.submit(&next, true);
                }
            }),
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

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let temp;
    let root = match &args.data_dir {
        Some(dir) => dir.clone(),
        None => {
            temp = tempfile::tempdir_in(".")?;
            temp.path().to_path_buf()
        }
    };
    let epoch = Instant::now();

    let ids: Vec<NodeId> = (1..=args.nodes).map(NodeId).collect();
    let mut listeners = BTreeMap::new();
    let mut peers = BTreeMap::new();
    for &id in &ids {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        peers.insert(id, listener.local_addr()?);
        listeners.insert(id, listener);
    }
    // `tune` is a plain function, so the knob travels through a static.
    ANNOUNCE_MS.store(args.announce_ms, Ordering::Relaxed);

    let mut servers = BTreeMap::new();
    let mut lags = BTreeMap::new();
    for (id, listen) in listeners {
        let samples = Arc::new(Samples::default());
        lags.insert(id, Arc::clone(&samples));
        let options = Options {
            id,
            listen,
            peers: peers.clone(),
            genesis: Some(ids.iter().copied().collect()),
            dir: root.join(format!("node-{}", id.0)),
            memory: ByteSize::from_mib(args.memory_mib),
            tune: |cfg| cfg.announce_ms = ANNOUNCE_MS.load(Ordering::Relaxed),
            sync_delay: Duration::from_millis(args.sync_delay_ms),
            wall_clock: std::sync::Arc::new(kmpk_server::time_of_day),
        };
        let server = Server::start(options, StableLag { epoch, samples })?;
        servers.insert(id, Arc::new(server));
    }

    let load = Arc::new(Load {
        epoch,
        args: args.clone(),
        ack: Samples::default(),
        acked: AtomicU64::new(0),
        failed: AtomicU64::new(0),
        stop: AtomicBool::new(false),
        seed: AtomicU64::new(0x00C0_FFEE),
    });

    let targets: Vec<Arc<Server>> = servers.values().cloned().collect();
    let pacer = args.rate.map(|rate| {
        let load = Arc::clone(&load);
        let targets = targets.clone();
        std::thread::spawn(move || {
            let gap = Duration::from_nanos(1_000_000_000 / rate.max(1));
            let mut due = Instant::now();
            let mut n = 0usize;
            while !load.stop.load(Ordering::Relaxed) {
                if let Some(server) = targets.get(n % targets.len()) {
                    load.submit(server, false);
                }
                n = n.wrapping_add(1);
                due += gap;
                if let Some(wait) = due.checked_duration_since(Instant::now()) {
                    std::thread::sleep(wait);
                }
            }
        })
    });
    if args.rate.is_none() {
        for n in 0..args.inflight {
            if let Some(server) = targets.get(n % targets.len()) {
                load.submit(server, true);
            }
        }
    }

    std::thread::sleep(Duration::from_secs(args.warmup_secs));
    load.ack.on.store(true, Ordering::Relaxed);
    for samples in lags.values() {
        samples.on.store(true, Ordering::Relaxed);
    }
    let before = load.acked.load(Ordering::Relaxed);
    let started = Instant::now();
    if let Some(victim) = args.kill {
        std::thread::sleep(Duration::from_secs(args.secs / 2));
        // The load on the stopped node ends with errors, which are counted.
        if let Some(server) = servers.remove(&NodeId(victim)) {
            server.stop();
        }
        println!(
            "node {victim} stopped at {:.1}s",
            started.elapsed().as_secs_f64()
        );
        std::thread::sleep(Duration::from_secs(args.secs - args.secs / 2));
    } else {
        std::thread::sleep(Duration::from_secs(args.secs));
    }
    let elapsed = started.elapsed().as_secs_f64();
    let acked = load.acked.load(Ordering::Relaxed).saturating_sub(before);
    load.ack.on.store(false, Ordering::Relaxed);
    for samples in lags.values() {
        samples.on.store(false, Ordering::Relaxed);
    }
    load.stop.store(true, Ordering::Relaxed);
    if let Some(pacer) = pacer {
        let _ = pacer.join();
    }

    println!(
        "nodes {}  load {}  sync delay {} ms  payload {}..{} B  memory {} MiB/node",
        args.nodes,
        args.rate.map_or_else(
            || format!("{} in flight", args.inflight),
            |r| format!("{r}/s paced")
        ),
        args.sync_delay_ms,
        args.payload_min,
        args.payload_max,
        args.memory_mib,
    );
    #[allow(clippy::cast_precision_loss, reason = "a rate for display")]
    let rate = acked as f64 / elapsed;
    println!(
        "  acknowledged {rate:.0} writes/s   failed {}   rss {:.0} MiB (peak {:.0} MiB, all nodes and the load)",
        load.failed.load(Ordering::Relaxed),
        rss_mib("VmRSS:"),
        rss_mib("VmHWM:"),
    );
    load.ack.report("acknowledged");
    for (id, samples) in &lags {
        samples.report(&format!("stable on node {}", id.0));
    }
    for (id, server) in &servers {
        println!(
            "  node {}: stable index {}, view {:?}",
            id.0,
            server.stable_index(),
            server.view().map(|v| (v.no.0, v.origins.len()))
        );
    }
    Ok(())
}

static ANNOUNCE_MS: AtomicU64 = AtomicU64::new(2);

use kmpk_node as _;
