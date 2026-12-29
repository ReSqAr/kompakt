//! A follower that fell behind the purged log is caught up by a snapshot.
//!
//! The leader snapshots every few entries and purges the log right up to the
//! snapshot, so a partitioned follower's next entry no longer exists anywhere
//! but in the snapshot. After the heal the leader must send it as one
//! `FullSnapshot`, the follower must install it through
//! `RaftStateMachine::install_snapshot`, and then ordinary replication
//! resumes — with no abort and no replication loop stuck on a refused read
//! (`limited_get_log_entries` refuses a wholly-purged range by design; the
//! leader's engine routes around it by sending the snapshot).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    reason = "test code"
)]
use std::collections::BTreeSet;
use std::time::Duration;

use raft_kit::WatchReceiver as _;
use zslg_consensus::{NodeId, ReplicaMembership, ReplicatedRaftState};
use zslg_time::Hlc;

fn state_with_cutoff(replicas: &BTreeSet<NodeId>, cutoff: u64) -> ReplicatedRaftState {
    ReplicatedRaftState {
        replica: ReplicaMembership::single(replicas.clone()),
        manifest: Vec::new(),
        manifest_watermark: None,
        hlc_cutoff: Some(Hlc(cutoff)),
    }
}

#[tokio::test]
async fn follower_behind_the_purged_log_is_caught_up_by_snapshot() {
    let ids: [NodeId; 3] = std::array::from_fn(|_| NodeId::new_v4());
    let [n1, _n2, n3] = ids;
    let (nodes, partition) = crate::testing::start_cluster_with_partition(
        &ids,
        crate::testing::snapshotting_raft_config(5),
    )
    .await
    .expect("cluster");
    let leader = nodes.get(&n1).expect("n1");
    leader
        .raft
        .initialize(zslg_raft_fake::test_membership_map(&ids))
        .await
        .expect("init");
    crate::testing::wait_for_leader(&leader.raft, n1).await;

    let replicas: BTreeSet<NodeId> = ids.iter().copied().collect();
    partition.isolate(n3, &ids);

    // Far more entries than one snapshot interval: the log n3 would need is gone.
    for cutoff in 1u64..=40 {
        crate::testing::write_state_fenced(
            &leader.raft,
            &leader.raft_state,
            state_with_cutoff(&replicas, cutoff * 100),
        )
        .await
        .expect("write with n3 partitioned");
    }
    let leader_generation = leader.raft_state.snapshot().generation;

    testing_kit::wait_until(
        "the leader has snapshotted and purged past n3",
        Duration::from_secs(10),
        || async {
            let m = leader.raft.metrics().borrow_watched().clone();
            let behind = nodes
                .get(&n3)
                .expect("n3")
                .raft
                .metrics()
                .borrow_watched()
                .last_applied
                .map_or(0, |l| l.index);
            m.purged.is_some_and(|p| p.index > behind)
        },
    )
    .await;

    partition.heal_all();

    testing_kit::wait_until(
        "n3 converges after heal",
        Duration::from_secs(15),
        || async {
            let s = nodes.get(&n3).expect("n3").raft_state.snapshot();
            s.generation >= leader_generation && *s.replica.current() == replicas
        },
    )
    .await;

    // It got there through a snapshot, not the (purged) log.
    let n3_metrics = nodes
        .get(&n3)
        .expect("n3")
        .raft
        .metrics()
        .borrow_watched()
        .clone();
    assert!(
        n3_metrics.snapshot.is_some(),
        "n3 must hold the snapshot it installed: {n3_metrics:?}"
    );

    // And ordinary replication works afterwards.
    crate::testing::write_state_fenced(
        &leader.raft,
        &leader.raft_state,
        state_with_cutoff(&replicas, 10_000),
    )
    .await
    .expect("write after catch-up");
    let after = leader.raft_state.snapshot().generation;
    testing_kit::wait_until(
        "n3 follows ordinary replication again",
        Duration::from_secs(10),
        || async { nodes.get(&n3).expect("n3").raft_state.snapshot().generation >= after },
    )
    .await;
}
