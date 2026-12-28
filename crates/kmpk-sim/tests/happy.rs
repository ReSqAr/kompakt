//! A healthy cluster: writes are acknowledged and become stable everywhere.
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

#[test]
fn writes_become_stable_on_every_node() {
    let mut world = World::new(1, &[1, 2, 3], |_| {});
    world.run_until(20);
    let mut reqs = Vec::new();
    for round in 0..300u64 {
        let node = NodeId(u32::try_from(round % 3).unwrap() + 1);
        reqs.push(world.write(node));
        world.run_until(world.now + 1);
    }
    world.run_until(world.now + 500);
    for req in reqs {
        assert!(
            matches!(world.outcome(req), Some(Outcome::Done(_))),
            "write {req}"
        );
    }
    assert_eq!(world.canon_len(), 300);
    world.check_settled();
}
