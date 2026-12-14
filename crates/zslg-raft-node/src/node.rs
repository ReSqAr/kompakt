//! The `RaftNode`: a thin owned wrapper around `raft_kit::Raft` implementing
//! the crate's `api` traits — `RaftConsensus` RPC passthroughs, `RaftLeadership`
//! queries, and `StateReplicator` fenced writes.
//!
//! `add_member` is the one non-thin path: it gates on the membership policy
//! (`MembershipGate`), removes DNS-colliding node ids at the same address
//! atomically with the add, and retries the membership change across a lost
//! leadership mid-change.
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use zslg_consensus::ConsensusError;
use zslg_consensus::{MembershipGate, RaftLeadership, StateReplicator};
use zslg_net::NetError;
use zslg_raft::{FullSnapshot, NodeStateMachine, RaftConsensus};

use futures::FutureExt as _;

use raft_kit::WatchReceiver as _;
use raft_kit::alias::VoteOf;
use raft_kit::error::{Fatal, RaftError};
use raft_kit::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use tracing::info;

use crate::Error;
use crate::metrics;
use zslg_consensus::NodeId;
use zslg_consensus::ToRaft;
use zslg_net::ServerName;
use zslg_raft::{FencedStateWrite, NodeInfo, RaftResponse};

pub struct RaftNode<SM: NodeStateMachine> {
    inner: raft_kit::Raft<zslg_raft::TypeConfig, SM>,
    gate: Arc<dyn MembershipGate>,
    client_write_timeout: std::time::Duration,
}

impl<SM: NodeStateMachine> RaftNode<SM> {
    #[must_use]
    pub fn new(
        inner: raft_kit::Raft<zslg_raft::TypeConfig, SM>,
        gate: Arc<dyn MembershipGate>,
        client_write_timeout: std::time::Duration,
    ) -> Self {
        Self {
            inner,
            gate,
            client_write_timeout,
        }
    }

    #[must_use]
    pub fn inner(&self) -> &raft_kit::Raft<zslg_raft::TypeConfig, SM> {
        &self.inner
    }

    /// Demote `node_id` from voter to learner (`retain: true`), rather than
    /// dropping it from the membership map outright as
    /// [`RaftLeadership::remove_member`] does (`retain: false`, matching
    /// production eviction). Test-only: a learner keeps receiving
    /// `AppendEntries`, so — unlike a fully-dropped node, whose own view of
    /// `voters` can legitimately lag forever once the leader stops
    /// replicating to it — its own metrics promptly reflect the demotion,
    /// which is what a same-process observability test needs.
    #[cfg(feature = "testing")]
    pub async fn demote_to_learner_for_test(&self, node_id: NodeId) -> Result<(), Error> {
        let members: BTreeSet<NodeId> = self
            .inner
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .voter_ids()
            .filter(|id| *id != node_id)
            .collect();
        self.inner
            .change_membership(members, true)
            .await
            .to_raft("change_membership demote (test, retain=true)")?;
        Ok(())
    }

    pub async fn shutdown(&self) {
        let _ = self.inner.shutdown().await;
    }
}

impl<SM: NodeStateMachine> zslg_raft::RaftMetricsSource for RaftNode<SM> {
    fn metrics(&self) -> zslg_raft::MetricsReceiver {
        self.inner.metrics()
    }
}

#[async_trait::async_trait]
impl<SM: NodeStateMachine> RaftConsensus for RaftNode<SM> {
    async fn append_entries(
        &self,
        rpc: AppendEntriesRequest<zslg_raft::TypeConfig>,
    ) -> Result<AppendResult<zslg_raft::TypeConfig>, RaftError<zslg_raft::TypeConfig>> {
        self.inner.append_entries(rpc).await
    }

    async fn vote(
        &self,
        rpc: VoteRequest<zslg_raft::TypeConfig>,
    ) -> Result<VoteResponse<zslg_raft::TypeConfig>, RaftError<zslg_raft::TypeConfig>> {
        self.inner.vote(rpc).await
    }

    async fn full_snapshot(
        &self,
        vote: VoteOf<zslg_raft::TypeConfig>,
        snapshot: FullSnapshot,
    ) -> Result<SnapshotResponse<zslg_raft::TypeConfig>, Fatal<zslg_raft::TypeConfig>> {
        self.inner.install_full_snapshot(vote, snapshot).await
    }

    async fn add_member(
        &self,
        new_node_id: zslg_consensus::NodeId,
        peer_addr: zslg_net::PeerAddr,
    ) -> Result<(), zslg_raft::Error> {
        async {
            self.gate.admit(new_node_id, &peer_addr)?;

            let start = tokio::time::Instant::now();
            let metrics = self.inner.metrics().borrow_watched().clone();

            if metrics.current_leader != Some(metrics.id) {
                return Err(Error::Consensus(ConsensusError::Raft(format!(
                    "add_member: not the leader (current leader: {:?})",
                    metrics.current_leader
                ))));
            }

            let membership = metrics.membership_config;
            let already_voter = membership
                .membership()
                .voter_ids()
                .any(|id| id == new_node_id);
            let same_address = membership
                .nodes()
                .any(|(id, info)| *id == new_node_id && info.addr == peer_addr.addr);
            if already_voter && same_address {
                return Ok(());
            }

            // DNS collisions: other node IDs at the same address — remove them atomically.
            let colliding: BTreeSet<NodeId> = membership
                .nodes()
                .filter_map(|(id, node)| {
                    if *id != new_node_id && node.addr == peer_addr.addr {
                        Some(*id)
                    } else {
                        None
                    }
                })
                .collect();
            if !colliding.is_empty() {
                info!(
                    node_id = ?new_node_id,
                    addr = %peer_addr.addr,
                    ?colliding,
                    "add_member: DNS collision detected — old node(s) at same address will be replaced atomically",
                );
            }
            drop(membership);

            let t0 = tokio::time::Instant::now();
            self.inner
                .add_learner(new_node_id, NodeInfo(peer_addr), true)
                .boxed()
                .await
                .to_raft("add_learner")?;
            let learner_ms = t0.elapsed().as_millis();

            let t0 = tokio::time::Instant::now();
            let mut change_retries: u32 = 0;
            loop {
                // Re-check leadership on each iteration — may have been demoted.
                let metrics = self.inner.metrics().borrow_watched().clone();
                if metrics.current_leader != Some(metrics.id) {
                    return Err(Error::Consensus(ConsensusError::Raft(format!(
                        "add_member: lost leadership during membership change (current leader: {:?})",
                        metrics.current_leader
                    ))));
                }
                let mut members: BTreeSet<NodeId> =
                    metrics.membership_config.membership().voter_ids().collect();
                for old in &colliding {
                    members.remove(old);
                }
                members.insert(new_node_id);
                drop(metrics);

                match self.inner.change_membership(members, false).boxed().await {
                    Ok(_) => {
                        info!(
                            node_id = ?new_node_id,
                            colliding_removed = colliding.len(),
                            learner_ms,
                            change_ms = t0.elapsed().as_millis(),
                            change_retries,
                            total_ms = ?start.elapsed().as_millis(),
                            "add_member: committed new voter",
                        );
                        return Ok(());
                    }
                    Err(e)
                        if e.to_string()
                            .contains("already undergoing a configuration change") =>
                    {
                        change_retries = change_retries.saturating_add(1);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(e) => {
                        return Err(Error::Consensus(ConsensusError::Raft(format!(
                            "change_membership: {e}"
                        ))));
                    }
                }
            }
        }
        .await
        .map_err(Into::into)
    }
}

// ── RaftLeadership (leader queries + membership remove) ─────────────────

#[async_trait::async_trait]
impl<SM: NodeStateMachine> RaftLeadership for RaftNode<SM> {
    fn current_leader(&self) -> Option<NodeId> {
        self.inner.metrics().borrow_watched().current_leader
    }

    fn voter_ids(&self) -> BTreeSet<NodeId> {
        self.inner
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .voter_ids()
            .collect()
    }

    fn voter_server_names(&self) -> Vec<(NodeId, ServerName)> {
        self.inner
            .metrics()
            .borrow_watched()
            .membership_config
            .nodes()
            .map(|(id, info)| (*id, info.server_name.clone()))
            .collect()
    }

    async fn remove_member(
        &self,
        node_id: zslg_consensus::NodeId,
    ) -> Result<(), zslg_consensus::Error> {
        async {
            let metrics = self.inner.metrics().borrow_watched().clone();
            let members: BTreeSet<NodeId> = metrics
                .membership_config
                .membership()
                .voter_ids()
                .filter(|id| *id != node_id)
                .collect();
            self.inner
                .change_membership(members, false)
                .await
                .to_raft("change_membership remove")?;
            Ok::<_, Error>(())
        }
        .await
        .map_err(Into::into)
    }
}

// ── StateReplicator (fenced cluster-state write) ─────────────────────────

#[async_trait::async_trait]
impl<SM: NodeStateMachine> StateReplicator for RaftNode<SM> {
    async fn replicate_state(
        &self,
        state: zslg_consensus::ReplicatedRaftState,
        expected_generation: zslg_consensus::RaftGeneration,
        context: &'static str,
    ) -> Result<(), zslg_consensus::Error> {
        async {
            // See `StateReplicator::replicate_state` for the pre-flight contract.
            zslg_consensus::validate_replicated_state(&state)
                .map_err(|source| ConsensusError::invalid_raft_state(context, source))?;
            // openraft's call has no deadline, and the integrator is a single
            // serial task — one wedged wait would stall every leader job
            // (`RaftConfig::client_write_timeout`). Time out instead; the
            // submitting job re-derives on its next iteration.
            let response = tokio::time::timeout(
                self.client_write_timeout,
                self.inner.client_write(FencedStateWrite {
                    expected_generation,
                    state,
                }),
            )
            .await
            .map_err(|_| {
                metrics::raft_client_write_timeout();
                Error::Net(NetError::Rpc(format!(
                    "raft client_write ({context}) timed out after {:?}",
                    self.client_write_timeout
                )))
            })?
            .to_raft(context)?;
            match response.data {
                RaftResponse::Applied => Ok::<_, Error>(()),
                RaftResponse::RejectedStaleGeneration { expected, current } => {
                    metrics::raft_fenced_write();
                    Err(ConsensusError::stale_state_write(context, expected, current).into())
                }
                RaftResponse::RejectedInvalidState { reason } => {
                    metrics::raft_fenced_write();
                    Err(ConsensusError::invalid_raft_state(context, reason).into())
                }
            }
        }
        .await
        .map_err(Into::into)
    }
}

#[async_trait::async_trait]
impl<SM: NodeStateMachine> zslg_raft::ClusterBootstrap for RaftNode<SM> {
    async fn initialize(
        &self,
        members: std::collections::BTreeMap<NodeId, NodeInfo>,
    ) -> Result<(), zslg_raft::Error> {
        self.inner
            .initialize(members)
            .await
            .to_raft("Raft::initialize")
            .map_err(Into::into)
    }

    async fn wait_leader(
        &self,
        leader: NodeId,
        context: &'static str,
    ) -> Result<(), zslg_raft::Error> {
        self.inner
            .wait(None)
            .current_leader(leader, context)
            .await
            .map(|_| ())
            .map_err(|e| ConsensusError::Raft(format!("{context}: {e}")).into())
    }

    async fn wait_applied_at_least(
        &self,
        index: u64,
        context: &'static str,
    ) -> Result<(), zslg_raft::Error> {
        self.inner
            .wait(None)
            .applied_index_at_least(Some(index), context)
            .await
            .map(|_| ())
            .map_err(|e| ConsensusError::Raft(format!("{context}: {e}")).into())
    }

    async fn write_fenced(
        &self,
        write: FencedStateWrite,
    ) -> Result<RaftResponse, zslg_raft::Error> {
        self.inner
            .client_write(write)
            .await
            .map(|r| r.data)
            .to_raft("client_write")
            .map_err(Into::into)
    }
}
