//! Clocks that disagree, drift and jump, and messages that arrive late: the
//! stable order must still be one order, and nothing may ever be put before
//! an entry that has gone out.
//!
//! The simulator checks after every event that each node's n-th stable entry
//! is the n-th stable entry of whichever node got there first, and that the
//! stamps along a node's order increase. Here the order is also compared
//! with what it was a moment ago: it may only grow at its end.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code"
)]

use bytes as _;
use kmpk_node as _;
use kmpk_sim::{Outcome, World};
use kmpk_types::NodeId;

const NODES: [u32; 3] = [1, 2, 3];

fn tune(cfg: &mut kmpk_node::Config) {
    cfg.suspect_ms = 150;
    cfg.viewchange_ms = 80;
    cfg.resend_ms = 40;
    cfg.grace_ms = 10;
}

/// The stable order only ever grows at its end.
struct Prefix(Vec<(NodeId, u64)>);

impl Prefix {
    fn check(&mut self, world: &World, what: &str) {
        let now = world.canon();
        assert!(
            now.len() >= self.0.len() && now[..self.0.len()] == self.0[..],
            "{what}: the stable order changed below its end at {} ms",
            world.now
        );
        self.0 = now;
    }
}

fn run(world: &mut World, prefix: &mut Prefix, ms: u64, writers: &[u32]) {
    let until = world.now + ms;
    while world.now < until {
        world.run_until(world.now + 1);
        for &n in writers {
            world.write(NodeId(n));
        }
        prefix.check(world, "run");
    }
}

/// Node 1 stamps a write and a latency spike holds it back on the way to
/// both peers, which keep writing with clocks far from node 1's. Whatever
/// the peers hand out meanwhile, the late write lands after it, on all
/// three nodes alike.
fn a_late_write(seed: u64, spike_ms: u64, offsets: [i64; 3]) {
    let mut world = World::new(seed, &NODES, tune);
    for (n, offset) in NODES.into_iter().zip(offsets) {
        world.set_clock(NodeId(n), offset, 1000);
    }
    let mut prefix = Prefix(Vec::new());
    run(&mut world, &mut prefix, 300, &NODES);

    world.spike(NodeId(1), NodeId(2), spike_ms, 50);
    world.spike(NodeId(1), NodeId(3), spike_ms, 50);
    let late = world.write(NodeId(1));
    let before = world.canon();
    run(&mut world, &mut prefix, spike_ms + 400, &[2, 3]);
    run(&mut world, &mut prefix, 300, &NODES);
    world.run_until(world.now + 3_000);
    prefix.check(&world, "after");
    world.check_settled();

    let order = world.canon();
    assert!(
        order.len() > before.len() + 100,
        "seed {seed}: the peers wrote next to nothing"
    );
    let at = order.iter().position(|&(_, req)| req == late);
    match world.outcome(late) {
        Some(Outcome::Done(_)) => {
            let at = at.expect("an acknowledged write is in the stable order");
            assert!(at >= before.len(), "the late write went in below the end");
        }
        _ => assert!(at.is_none_or(|at| at >= before.len())),
    }
}

#[test]
fn a_write_held_back_by_a_latency_spike_lands_at_the_end() {
    // Clock offsets, ms: none; the late writer far behind; far ahead.
    for offsets in [[0, 0, 0], [0, 5_000, 9_000], [9_000, 0, 5_000]] {
        // Shorter than the suspect timeout, around it, and well past it.
        for spike_ms in [20, 100, 140, 160, 400, 1_500] {
            for seed in 0..6 {
                a_late_write(seed, spike_ms, offsets);
            }
        }
    }
}

/// Everything at once: crashes, partitions, lost, late and duplicated
/// messages, latency spikes on single links, and clocks that run at
/// different speeds and jump both ways.
fn chaos(seed: u64, jumps: bool) {
    let mut world = World::new(seed, &NODES, tune);
    world.faults.drop_one_in = 40;
    world.faults.delay = (1, 8);
    world.faults.sync = (1, 6);
    world.faults.late_one_in = 60;
    world.faults.late = (30, 700);
    world.faults.dup_one_in = 25;
    world.set_clock(NodeId(1), 4_000, 900);
    world.set_clock(NodeId(2), 9_000, 1000);
    world.set_clock(NodeId(3), 6_000, 1100);

    let mut prefix = Prefix(Vec::new());
    let mut offsets = [4_000i64, 9_000, 6_000];
    let rates = [900u64, 1000, 1100];
    let mut down: Option<(NodeId, u64)> = None;
    let mut isolated_until = 0;
    while world.now < 6_000 {
        let step = world.rng().between(1, 4);
        world.run_until(world.now + step);
        let dice = world.rng().below(1000);
        let pick = usize::try_from(world.rng().below(3)).unwrap();
        let node = NodeId(NODES[pick]);
        match dice {
            0..=3 if down.is_none() => {
                world.crash(node);
                world.forget_pending_at(node);
                let back = world.now + world.rng().between(20, 600);
                down = Some((node, back));
            }
            4..=7 if world.now >= isolated_until => {
                world.isolate(node);
                isolated_until = world.now + world.rng().between(20, 500);
            }
            8..=19 => {
                let other = NodeId(NODES[(pick + 1) % 3]);
                let extra = world.rng().between(20, 600);
                let for_ms = world.rng().between(5, 100);
                world.spike(node, other, extra, for_ms);
            }
            20..=27 if jumps => {
                let by = i64::try_from(world.rng().between(0, 3_000)).unwrap() - 1_500;
                offsets[pick] += by;
                world.set_clock(node, offsets[pick], rates[pick]);
            }
            _ => {
                world.write(node);
            }
        }
        if let Some((node, back)) = down
            && world.now >= back
        {
            world.restart(node);
            down = None;
        }
        if isolated_until != 0 && world.now >= isolated_until {
            world.heal();
            isolated_until = 0;
        }
        prefix.check(&world, "chaos");
    }

    world.heal();
    world.faults.drop_one_in = 0;
    world.faults.late_one_in = 0;
    world.faults.dup_one_in = 0;
    if let Some((node, _)) = down {
        world.restart(node);
    }
    world.run_until(world.now + 8_000);
    prefix.check(&world, "peace");
    assert!(
        world.pending().is_empty(),
        "seed {seed}: unanswered writes {:?}; views {:?}",
        world.pending(),
        NODES.map(|n| world.view_of(NodeId(n)).map(|v| (v.no, v.origins)))
    );
    world.check_settled();
    assert!(
        world.canon_len() > 100,
        "seed {seed}: the run did almost nothing"
    );
}

#[test]
fn drifting_clocks_late_and_duplicated_messages() {
    for seed in 0..80 {
        chaos(seed, false);
    }
}

#[test]
fn clocks_that_jump_both_ways() {
    for seed in 0..80 {
        chaos(seed, true);
    }
}

/// How long the slowest write took to be stable on every node, and the view
/// the cluster ended in, when the wall clocks of `who` are set back.
fn set_back(who: &[u32], back: i64) -> (u64, u64) {
    let mut world = World::new(3, &NODES, tune);
    for n in NODES {
        world.set_clock(NodeId(n), 100_000, 1000);
    }
    let mut prefix = Prefix(Vec::new());
    run(&mut world, &mut prefix, 300, &NODES);
    for &n in who {
        world.set_clock(NodeId(n), 100_000 - back, 1000);
    }
    let from = u64::try_from(world.timings().len()).unwrap();
    run(&mut world, &mut prefix, 1_500, &NODES);
    world.run_until(world.now + 3_000);
    prefix.check(&world, "after");
    let slowest = world
        .timings()
        .range(from..)
        .map(|(req, t)| {
            assert_eq!(t.stable.len(), 3, "write {req} is not stable everywhere");
            t.stable.values().max().unwrap() - t.submitted
        })
        .max()
        .unwrap();
    (slowest, world.view_of(NodeId(2)).unwrap().no.0)
}

/// A wall clock that is set back, on one node or on all, must not stop
/// anything: only stamps follow it, and they never go back. Timeouts that
/// ran on it would stand still until it had caught up.
#[test]
fn a_clock_set_back_stops_nothing() {
    let (untouched, _) = set_back(&[], 0);
    println!("no clock touched: slowest write stable after {untouched} ms");
    for (who, back) in [
        (&NODES[..1], 1_000),
        (&NODES[..1], 60_000),
        (&NODES[..], 60_000),
    ] {
        let (slowest, view) = set_back(who, back);
        println!(
            "{} clocks set back {back} ms: slowest write stable after {slowest} ms, view {view}",
            who.len()
        );
        assert!(
            slowest <= untouched + 10,
            "{slowest} ms, and {untouched} ms with no clock touched"
        );
        assert_eq!(view, 1, "nobody had to be voted out");
    }
}
