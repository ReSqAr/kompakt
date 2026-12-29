//! Nodes that crash at the worst moments: with a view, a ballot or an entry
//! sent but not on disk, on clocks far behind their peers', while messages
//! arrive late and twice. Whatever a node told a peer before the crash must
//! still hold after it.
//!
//! The simulator checks that directly (see `Word` there): an entry stamped
//! at or below what its origin had closed, a second entry under a sequence
//! number that was used, a ballot that proposes two views, or two views
//! decided under one number fail the run on the spot.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code"
)]

use bytes as _;
use kmpk_node as _;
use kmpk_sim::World;
use kmpk_types::NodeId;
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

const NODES: [u32; 3] = [1, 2, 3];

fn tune(cfg: &mut kmpk_node::Config) {
    cfg.suspect_ms = 60;
    cfg.viewchange_ms = 40;
    cfg.resend_ms = 15;
    cfg.grace_ms = 5;
    cfg.heartbeat_ms = 20;
}

fn crashes(seed: u64) {
    let mut world = World::new(seed, &NODES, tune);
    world.faults.delay = (1, 10);
    // A sync may take longer than a resend, a view change or a crash.
    world.faults.sync = (1, 40);
    world.faults.drop_one_in = 30;
    world.faults.dup_one_in = 4;
    world.faults.late_one_in = 20;
    world.faults.late = (10, 200);
    for n in NODES {
        let offset = i64::try_from(world.rng().below(10_000)).unwrap();
        world.set_clock(NodeId(n), offset, 1000);
    }

    let mut back: BTreeMap<NodeId, u64> = BTreeMap::new();
    while world.now < 1_500 {
        let step = world.rng().between(1, 3);
        world.run_until(world.now + step);
        let node = NodeId(NODES[usize::try_from(world.rng().below(3)).unwrap()]);
        if world.rng().below(25) == 0 && world.is_up(node) {
            world.crash(node);
            world.forget_pending_at(node);
            let at = world.now + world.rng().between(1, 60);
            back.insert(node, at);
        } else if world.rng().below(60) == 0 {
            // The clock is set, forwards or back.
            let offset = i64::try_from(world.rng().below(20_000)).unwrap();
            world.set_clock(node, offset, 1000);
        } else {
            world.write(node);
        }
        let due: Vec<NodeId> = back
            .iter()
            .filter(|&(_, &at)| at <= world.now)
            .map(|(&n, _)| n)
            .collect();
        for n in due {
            back.remove(&n);
            world.restart(n);
            // The first thing it is asked for is a write.
            world.write(n);
        }
    }
    world.faults = kmpk_sim::Faults::default();
    for n in back.into_keys() {
        world.restart(n);
    }
    world.run_until(world.now + 3_000);
    assert!(
        world.pending().is_empty(),
        "unanswered writes {:?}",
        world.pending()
    );
    world.check_settled();
}

/// Run `seeds` on every core; what failed, by message, with the first seed.
fn hunt(seeds: u64, run: fn(u64)) -> BTreeMap<String, (u64, u64)> {
    let next = AtomicU64::new(0);
    let failures = Mutex::new(BTreeMap::new());
    let quiet = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(1, usize::from) {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= seeds {
                        break;
                    }
                    if let Err(why) = catch_unwind(AssertUnwindSafe(|| run(seed))) {
                        let why = why.downcast_ref::<String>().cloned().unwrap_or_default();
                        // The kind of failure: the message without its numbers.
                        let kind: String = why
                            .chars()
                            .filter(|c| !c.is_ascii_digit())
                            .take(150)
                            .collect();
                        let mut failures = failures.lock().unwrap();
                        let known = failures.entry(kind).or_insert((0, seed));
                        known.0 += 1;
                        known.1 = known.1.min(seed);
                    }
                }
            });
        }
    });
    std::panic::set_hook(quiet);
    failures.into_inner().unwrap()
}

#[test]
fn crashes_at_the_worst_moments() {
    let seeds = std::env::var("SEEDS").map_or(100, |s| s.parse().unwrap());
    let failures = hunt(seeds, crashes);
    for (kind, (times, seed)) in &failures {
        println!("{times} of {seeds} runs, first seed {seed}: {kind}");
    }
    assert!(failures.is_empty());
}
