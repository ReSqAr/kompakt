//! Seeded runs with crashes, restarts, partitions and lost messages. The
//! simulator checks agreement on the stable order after every event; here
//! the cluster is then left in peace and must settle.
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

const NODES: [u32; 3] = [1, 2, 3];

fn chaos(seed: u64, drop_one_in: u64) {
    let mut world = World::new(seed, &NODES, |cfg| {
        cfg.suspect_ms = 150;
        cfg.viewchange_ms = 80;
        cfg.resend_ms = 40;
        cfg.grace_ms = 10;
    });
    world.faults.drop_one_in = drop_one_in;
    world.faults.delay = (1, 8);
    world.faults.sync = (1, 6);

    let mut down: Option<(NodeId, u64)> = None;
    let mut isolated_until = 0;
    while world.now < 6_000 {
        let step = world.rng().between(1, 4);
        world.run_until(world.now + step);
        let dice = world.rng().below(1000);
        let node = NodeId(NODES[usize::try_from(world.rng().below(3)).unwrap()]);
        match dice {
            // At most one node is down at a time: a minority.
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
    }

    // Peace: everyone up, everyone connected, nothing lost.
    world.heal();
    world.faults.drop_one_in = 0;
    if let Some((node, _)) = down {
        world.restart(node);
    }
    world.run_until(world.now + 5_000);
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
fn crashes_and_partitions() {
    for seed in 0..150 {
        chaos(seed, 0);
    }
}

#[test]
fn crashes_partitions_and_lost_messages() {
    for seed in 1000..1150 {
        chaos(seed, 20);
    }
}

/// Five nodes, up to two of them down at once, and a slow disk.
#[test]
fn five_nodes_two_down() {
    const FIVE: [u32; 5] = [1, 2, 3, 4, 5];
    for seed in 5000..5060 {
        let mut world = World::new(seed, &FIVE, |cfg| {
            cfg.suspect_ms = 150;
            cfg.viewchange_ms = 80;
            cfg.resend_ms = 40;
            cfg.grace_ms = 10;
        });
        world.faults.delay = (1, 8);
        world.faults.sync = (2, 25);
        world.faults.drop_one_in = 50;
        let mut down: Vec<(NodeId, u64)> = Vec::new();
        while world.now < 5_000 {
            let step = world.rng().between(1, 4);
            world.run_until(world.now + step);
            let node = NodeId(FIVE[usize::try_from(world.rng().below(5)).unwrap()]);
            if world.rng().below(1000) < 6 && down.len() < 2 && world.is_up(node) {
                world.crash(node);
                world.forget_pending_at(node);
                let back = world.now + world.rng().between(20, 800);
                down.push((node, back));
            } else {
                world.write(node);
            }
            let now = world.now;
            for (node, _) in down.iter().filter(|(_, back)| now >= *back) {
                world.restart(*node);
            }
            down.retain(|(_, back)| now < *back);
        }
        world.faults.drop_one_in = 0;
        for (node, _) in down {
            world.restart(node);
        }
        world.run_until(world.now + 5_000);
        assert!(
            world.pending().is_empty(),
            "seed {seed}: {:?}",
            world.pending()
        );
        world.check_settled();
    }
}

/// Nodes restart, and then one dies for good at an arbitrary moment. The two
/// that are left must still have everything: a view may not be decided while
/// only one node holds an entry below its seals.
#[test]
fn a_node_lost_for_good_leaves_no_hole() {
    for seed in 9000..9400 {
        let mut world = World::new(seed, &NODES, |cfg| {
            cfg.suspect_ms = 100;
            cfg.viewchange_ms = 60;
            cfg.resend_ms = 30;
            cfg.grace_ms = 5;
        });
        world.faults.delay = (1, 10);
        world.faults.sync = (1, 10);
        let dies_at = world.rng().between(300, 1500);
        let mut down: Option<(NodeId, u64)> = None;
        let mut lost: Option<NodeId> = None;
        while world.now < 2_500 {
            let step = world.rng().between(1, 3);
            world.run_until(world.now + step);
            let node = NodeId(NODES[usize::try_from(world.rng().below(3)).unwrap()]);
            if lost.is_none() && world.now >= dies_at {
                // Whoever is down stays down; otherwise this node goes.
                let victim = down.take().map_or(node, |(n, _)| n);
                world.crash(victim);
                world.forget_pending_at(victim);
                lost = Some(victim);
            } else if lost.is_none() && down.is_none() && world.rng().below(100) < 2 {
                world.crash(node);
                world.forget_pending_at(node);
                down = Some((node, world.now + world.rng().between(5, 120)));
            } else if Some(node) != lost {
                world.write(node);
            }
            if let Some((node, back)) = down
                && world.now >= back
            {
                world.restart(node);
                down = None;
            }
        }
        world.run_until(world.now + 4_000);
        assert!(
            world.pending().is_empty(),
            "seed {seed}: {:?}",
            world.pending()
        );
        world.check_settled();
    }
}
