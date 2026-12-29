//! How long a write takes to be acknowledged and to become stable, in a
//! world with a fixed network delay and sync time. Run with `--nocapture`
//! to see the figures; the assertions only pin their order of magnitude.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code"
)]
#![allow(clippy::print_stdout, reason = "the figures are the point")]

use bytes as _;
use kmpk_node as _;
use kmpk_sim::World;
use kmpk_types::NodeId;

struct Figures {
    ack: Vec<u64>,
    stable_at_origin: Vec<u64>,
    stable_everywhere: Vec<u64>,
}

fn pct(sorted: &[u64], p: usize) -> u64 {
    sorted[(sorted.len() - 1) * p / 100]
}

fn summary(name: &str, mut v: Vec<u64>) -> (u64, u64) {
    v.sort_unstable();
    let (p50, p99, max) = (pct(&v, 50), pct(&v, 99), *v.last().unwrap());
    println!(
        "  {name:<40} p50 {p50:>4} ms   p99 {p99:>4} ms   max {max:>4} ms   (n={})",
        v.len()
    );
    (p50, max)
}

/// Writes go to `writers` in turn, one every `every` ms, for `ms`.
fn run(world: &mut World, writers: &[u32], every: u64, ms: u64) -> Figures {
    let first = world.timings().len() as u64;
    let until = world.now + ms;
    let mut n = 0usize;
    let mut reqs = Vec::new();
    while world.now < until {
        let to = NodeId(writers[n % writers.len()]);
        if world.is_up(to) {
            reqs.push((world.write(to), to));
        }
        n += 1;
        world.run_until(world.now + every);
    }
    world.run_until(world.now + 3_000);
    let mut figures = Figures {
        ack: Vec::new(),
        stable_at_origin: Vec::new(),
        stable_everywhere: Vec::new(),
    };
    for (req, origin) in reqs {
        assert!(req >= first);
        let t = &world.timings()[&req];
        figures
            .ack
            .push(t.acked.expect("acknowledged") - t.submitted);
        figures
            .stable_at_origin
            .push(t.stable[&origin] - t.submitted);
        figures
            .stable_everywhere
            .push(t.stable.values().max().unwrap() - t.submitted);
    }
    figures
}

fn world(delay: u64, sync: u64) -> World {
    let mut world = World::new(7, &[1, 2, 3], |cfg| {
        cfg.announce_ms = 1;
        cfg.heartbeat_ms = 20;
        cfg.suspect_ms = 300;
        cfg.viewchange_ms = 100;
        cfg.grace_ms = 10;
    });
    world.faults.delay = (delay, delay);
    world.faults.sync = (sync, sync);
    world.run_until(50);
    world
}

#[test]
fn healthy_cluster() {
    for (delay, sync) in [(1, 1), (1, 5), (5, 1)] {
        println!("one-way delay {delay} ms, sync {sync} ms; one writer, the others idle");
        let mut w = world(delay, sync);
        let f = run(&mut w, &[1], 3, 2_000);
        let (ack, _) = summary("acknowledged", f.ack);
        summary("stable at the writer", f.stable_at_origin);
        let (everywhere, _) = summary("stable on every node", f.stable_everywhere);
        // One round trip and one sync, give or take the tick.
        assert!(ack <= 2 * delay + sync + 2, "ack p50 {ack}");
        assert!(
            everywhere <= 4 * delay + 2 * sync + 6,
            "stable p50 {everywhere}"
        );

        println!("one-way delay {delay} ms, sync {sync} ms; all three write");
        let mut w = world(delay, sync);
        let f = run(&mut w, &[1, 2, 3], 1, 2_000);
        summary("acknowledged", f.ack);
        summary("stable at the writer", f.stable_at_origin);
        summary("stable on every node", f.stable_everywhere);
        w.check_settled();
    }
}

#[test]
fn one_node_dies() {
    println!("one-way delay 1 ms, sync 1 ms; node 3 dies; suspect after 300 ms");
    let mut w = world(1, 1);
    run(&mut w, &[1, 2], 2, 500);
    w.crash(NodeId(3));
    let f = run(&mut w, &[1, 2], 2, 2_000);
    // Writes keep being acknowledged at their usual pace, apart from the
    // few caught by the view change; only the stable order waits for the
    // dead node to be given up on.
    let (ack_p50, ack_max) = summary("acknowledged", f.ack);
    let (_, stall) = summary("stable on the two left", f.stable_everywhere);
    assert!(ack_p50 <= 5, "ack p50 {ack_p50}");
    assert!(ack_max <= 200, "ack max {ack_max}");
    assert!((300..700).contains(&stall), "stall {stall}");
    w.check_settled();
}

/// What the guarantee costs: how long writes take to be stable on every
/// node when the network is slow, when one link has a latency spike, and
/// when the clocks disagree.
#[test]
fn slow_links_spikes_and_clock_offsets() {
    let stable = |name: &str, delay: u64, spike: u64, offsets: [i64; 3]| {
        let mut w = world(delay, 1);
        for (n, offset) in [1, 2, 3].into_iter().zip(offsets) {
            w.set_clock(NodeId(n), offset, 1000);
        }
        w.run_until(w.now + 200);
        if spike > 0 {
            // Halfway through the writes, node 1 is slow to reach node 2.
            w.run_until(w.now + 1);
            let f = run_with(&mut w, &[1, 2, 3], 1, 2_000, |w, at| {
                if at == 1_000 {
                    w.spike(NodeId(1), NodeId(2), spike, 50);
                }
            });
            w.check_settled();
            return summary(name, f.stable_everywhere);
        }
        let f = run(&mut w, &[1, 2, 3], 1, 2_000);
        w.check_settled();
        summary(name, f.stable_everywhere)
    };
    println!("all three write; time until stable on every node");
    let (base, _) = stable("1 ms links", 1, 0, [0, 0, 0]);
    let (far, _) = stable("50 ms links", 50, 0, [0, 0, 0]);
    let (skewed, _) = stable(
        "1 ms links, clocks 5 s and 9 s apart",
        1,
        0,
        [0, 5_000, 9_000],
    );
    stable("1 ms links, 100 ms spike on one link", 1, 100, [0, 0, 0]);
    stable("1 ms links, 250 ms spike on one link", 1, 250, [0, 0, 0]);
    stable("1 ms links, 1 s spike on one link", 1, 1_000, [0, 0, 0]);
    // The delay follows the links, not the clocks.
    assert!(far >= 100, "stable p50 {far} on 50 ms links");
    assert!(
        skewed <= base + 3,
        "stable p50 {skewed} with clocks apart, {base} without"
    );
}

fn run_with(
    world: &mut World,
    writers: &[u32],
    every: u64,
    ms: u64,
    mut at_ms: impl FnMut(&mut World, u64),
) -> Figures {
    let start = world.now;
    let until = start + ms;
    let mut n = 0usize;
    let mut reqs = Vec::new();
    while world.now < until {
        at_ms(world, world.now - start);
        let to = NodeId(writers[n % writers.len()]);
        reqs.push((world.write(to), to));
        n += 1;
        world.run_until(world.now + every);
    }
    world.run_until(world.now + 5_000);
    let mut figures = Figures {
        ack: Vec::new(),
        stable_at_origin: Vec::new(),
        stable_everywhere: Vec::new(),
    };
    for (req, origin) in reqs {
        let t = &world.timings()[&req];
        // A write caught in a view change may fail; only stable ones count.
        if let (Some(acked), Some(at)) = (t.acked, t.stable.get(&origin)) {
            figures.ack.push(acked - t.submitted);
            figures.stable_at_origin.push(at - t.submitted);
            figures
                .stable_everywhere
                .push(t.stable.values().max().unwrap() - t.submitted);
        }
    }
    figures
}
