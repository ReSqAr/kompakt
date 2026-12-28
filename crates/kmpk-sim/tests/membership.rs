//! Changing who is in the cluster while it takes writes.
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

fn tune(cfg: &mut kmpk_node::Config) {
    cfg.suspect_ms = 150;
    cfg.viewchange_ms = 80;
    cfg.resend_ms = 40;
    cfg.grace_ms = 10;
}

fn write_for(world: &mut World, nodes: &[u32], ms: u64) {
    let until = world.now + ms;
    while world.now < until {
        let pick = usize::try_from(world.rng().below(nodes.len() as u64)).unwrap();
        world.write(NodeId(nodes[pick]));
        world.run_until(world.now + 2);
    }
}

#[test]
fn a_dead_node_is_replaced_by_a_new_one() {
    for seed in 0..40 {
        let mut world = World::new(seed, &[1, 2, 3], tune);
        write_for(&mut world, &[1, 2, 3], 400);

        // Node 3 dies for good; node 4 takes its place and has to fetch
        // everything written so far.
        world.crash(NodeId(3));
        world.forget_pending_at(NodeId(3));
        write_for(&mut world, &[1, 2], 300);
        world.add_host(NodeId(4), false);
        world.reconfigure(NodeId(1), &[1, 2, 4]);
        write_for(&mut world, &[1, 2, 4], 1500);

        world.run_until(world.now + 3000);
        let view = world.view_of(NodeId(4)).expect("node 4 is in a view");
        assert!(view.members.contains(&NodeId(4)), "seed {seed}: {view:?}");
        assert!(!view.members.contains(&NodeId(3)), "seed {seed}: {view:?}");
        assert!(
            view.origins.contains(&NodeId(4)),
            "seed {seed}: node 4 writes no stream"
        );
        assert!(
            world.pending().is_empty(),
            "seed {seed}: {:?}",
            world.pending()
        );
        world.check_settled();

        // With node 4 holding everything, the cluster now survives the loss
        // of one of the original nodes.
        world.crash(NodeId(1));
        world.forget_pending_at(NodeId(1));
        let req = world.write(NodeId(4));
        world.run_until(world.now + 2000);
        assert!(
            matches!(world.outcome(req), Some(Outcome::Done(_))),
            "seed {seed}"
        );
        world.check_settled();
    }
}

#[test]
fn a_cluster_grows_from_three_to_five() {
    for seed in 0..20 {
        let mut world = World::new(seed, &[1, 2, 3], tune);
        write_for(&mut world, &[1, 2, 3], 300);
        world.add_host(NodeId(4), false);
        world.reconfigure(NodeId(2), &[1, 2, 3, 4]);
        write_for(&mut world, &[1, 2, 3], 800);
        world.add_host(NodeId(5), false);
        world.reconfigure(NodeId(3), &[1, 2, 3, 4, 5]);
        write_for(&mut world, &[1, 2, 3, 4], 800);
        world.run_until(world.now + 3000);
        let view = world.view_of(NodeId(1)).unwrap();
        assert_eq!(view.members.len(), 5, "seed {seed}: {view:?}");
        assert_eq!(view.origins.len(), 5, "seed {seed}: {view:?}");
        assert!(
            world.pending().is_empty(),
            "seed {seed}: {:?}",
            world.pending()
        );
        world.check_settled();
    }
}
