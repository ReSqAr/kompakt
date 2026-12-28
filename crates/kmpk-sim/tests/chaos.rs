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
