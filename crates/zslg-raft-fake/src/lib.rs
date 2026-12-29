//! An in-process Raft network: nodes reach each other through shared mailboxes
//! and links can be cut and healed pairwise. No sockets, so a test controls
//! exactly which messages get through.

#![allow(
    clippy::unimplemented,
    clippy::expect_used,
    clippy::result_large_err,
    reason = "fakes refuse the facets they do not answer"
)]

use std::collections::BTreeMap;
use std::sync::Arc;

use dashmap::DashMap;
use std::future::Future;

use raft_kit::alias::SnapshotOf;
use raft_kit::alias::VoteOf;
use raft_kit::error::{RPCError, Unreachable};
use raft_kit::network::RPCOption;
use raft_kit::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use raft_kit::{Raft, RaftNetworkFactory, RaftNetworkV2};
use zslg_consensus::NodeId;
use zslg_net::PeerAddr;
use zslg_raft::{NodeInfo, NodeStateMachine, TypeConfig};

// ── fault injection: pairwise partitions ─────────────────────────────

/// Shared handle that cuts and heals in-process network links. Cloned into
/// every node's `MemRouter`; cutting a pair makes both directions of raft
/// traffic between those nodes fail with `Unreachable` until healed.
#[derive(Clone, Default)]
pub struct Partition {
    cut: Arc<DashMap<(NodeId, NodeId), ()>>,
}

impl Partition {
    /// Cut the link between `a` and `b` (both directions).
    pub fn cut(&self, a: NodeId, b: NodeId) {
        self.cut.insert((a, b), ());
        self.cut.insert((b, a), ());
    }

    /// Restore the link between `a` and `b`.
    pub fn heal(&self, a: NodeId, b: NodeId) {
        self.cut.remove(&(a, b));
        self.cut.remove(&(b, a));
    }

    /// Cut `node` off from every node in `others`.
    pub fn isolate(&self, node: NodeId, others: &[NodeId]) {
        for &other in others {
            if other != node {
                self.cut(node, other);
            }
        }
    }

    /// Restore all links.
    pub fn heal_all(&self) {
        self.cut.clear();
    }

    fn is_cut(&self, from: NodeId, to: NodeId) -> bool {
        self.cut.contains_key(&(from, to))
    }
}

// ── in-memory Raft transport ──────────────────────────────────────────

pub struct MemRouter<SM: NodeStateMachine> {
    nodes: Arc<DashMap<NodeId, Raft<TypeConfig, SM>>>,
    source: NodeId,
    partition: Partition,
}

/// The shared medium of one in-process cluster: the nodes' mailboxes and the
/// partition state. Hand each node a [`MemFabric::router`] for itself and
/// [`register`](MemFabric::register) the node once it is built.
pub struct MemFabric<SM: NodeStateMachine> {
    nodes: Arc<DashMap<NodeId, Raft<TypeConfig, SM>>>,
    partition: Partition,
}

// Manual impls: deriving would demand `SM: Clone` / `SM: Default`, which the
// map of `Raft` handles never needs.
impl<SM: NodeStateMachine> Clone for MemFabric<SM> {
    fn clone(&self) -> Self {
        Self {
            nodes: self.nodes.clone(),
            partition: self.partition.clone(),
        }
    }
}

impl<SM: NodeStateMachine> Default for MemFabric<SM> {
    fn default() -> Self {
        Self {
            nodes: Arc::default(),
            partition: Partition::default(),
        }
    }
}

impl<SM: NodeStateMachine> Clone for MemRouter<SM> {
    fn clone(&self) -> Self {
        Self {
            nodes: self.nodes.clone(),
            source: self.source,
            partition: self.partition.clone(),
        }
    }
}

impl<SM: NodeStateMachine> MemFabric<SM> {
    #[must_use]
    pub fn router(&self, source: NodeId) -> MemRouter<SM> {
        MemRouter {
            nodes: self.nodes.clone(),
            source,
            partition: self.partition.clone(),
        }
    }

    pub fn register(&self, id: NodeId, raft: Raft<TypeConfig, SM>) {
        self.nodes.insert(id, raft);
    }

    #[must_use]
    pub fn partition(&self) -> Partition {
        self.partition.clone()
    }
}

impl<SM: NodeStateMachine> RaftNetworkFactory<TypeConfig> for MemRouter<SM> {
    type Network = MemNetwork<SM>;
    async fn new_client(&mut self, target: NodeId, _node: &NodeInfo) -> Self::Network {
        MemNetwork {
            router: self.nodes.clone(),
            source: self.source,
            target,
            partition: self.partition.clone(),
        }
    }
}

pub struct MemNetwork<SM: NodeStateMachine> {
    router: Arc<DashMap<NodeId, Raft<TypeConfig, SM>>>,
    source: NodeId,
    target: NodeId,
    partition: Partition,
}

fn unreachable(msg: &str) -> RPCError<TypeConfig> {
    RPCError::Unreachable(Unreachable::new(&UnreachableMsg(msg.into())))
}

impl<SM: NodeStateMachine> MemNetwork<SM> {
    /// The target's `Raft`, unless the link is cut or the node is not registered.
    fn target(&self) -> Result<Raft<TypeConfig, SM>, RPCError<TypeConfig>> {
        if self.partition.is_cut(self.source, self.target) {
            return Err(unreachable("partitioned"));
        }
        self.router
            .get(&self.target)
            .map(|r| r.value().clone())
            .ok_or_else(|| unreachable("not registered"))
    }
}

#[derive(Debug)]
struct UnreachableMsg(String);
impl std::fmt::Display for UnreachableMsg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for UnreachableMsg {}

impl<SM: NodeStateMachine> RaftNetworkV2<TypeConfig> for MemNetwork<SM> {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let raft = self.target()?;
        raft.append_entries(rpc)
            .await
            .map_err(|e| unreachable(&e.to_string()))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let raft = self.target()?;
        raft.vote(rpc)
            .await
            .map_err(|e| unreachable(&e.to_string()))
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Vec<u8>>,
        _cancel: impl Future<Output = raft_kit::error::ReplicationClosed> + Send + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, raft_kit::error::StreamingError<TypeConfig>> {
        let raft = self.target().map_err(|_| {
            raft_kit::error::StreamingError::from(Unreachable::new(&UnreachableMsg(
                "unreachable".into(),
            )))
        })?;
        raft.install_full_snapshot(vote, snapshot)
            .await
            .map_err(|e| {
                raft_kit::error::StreamingError::from(Unreachable::new(&UnreachableMsg(
                    e.to_string(),
                )))
            })
    }
}

#[must_use]
pub fn test_membership_map(ids: &[NodeId]) -> BTreeMap<NodeId, NodeInfo> {
    ids.iter()
        .map(|id| {
            (
                *id,
                NodeInfo(PeerAddr {
                    addr: "127.0.0.1:0".into(),
                    server_name: "localhost".into(),
                }),
            )
        })
        .collect()
}
