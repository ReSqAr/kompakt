//! openraft's RPC transport seam: [`NetworkFactory`] maps openraft's
//! `new_client(target, node)` onto the crate's `Router` — registering the
//! peer's route lazily, which is how followers learn new members — and
//! [`Network`] adapts each RPC's transport errors into openraft's `RPCError`.
use std::future::Future;
use std::sync::Arc;

use futures::future::{Either, select};
use raft_kit::alias::{SnapshotOf, VoteOf};
use raft_kit::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use raft_kit::network::RPCOption;
use raft_kit::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use raft_kit::{RaftNetworkFactory, RaftNetworkV2};
use zslg_consensus::NodeId;
use zslg_net::Router;
use zslg_raft::{FullSnapshot, NodeInfo, RaftTransport, TypeConfig};

#[derive(Debug)]
struct UnreachableMsg(String);

impl std::fmt::Display for UnreachableMsg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UnreachableMsg {}

#[derive(Clone)]
pub struct NetworkFactory {
    net: Arc<dyn Router>,
}

impl NetworkFactory {
    #[must_use]
    pub fn new(net: Arc<dyn Router>) -> Self {
        Self { net }
    }
}

impl RaftNetworkFactory<TypeConfig> for NetworkFactory {
    type Network = Network;

    async fn new_client(&mut self, target: NodeId, node: &NodeInfo) -> Self::Network {
        // Lazy registration: ensure the peer is in the RPC routing table.
        // This is how followers learn about new members — Raft membership
        // carries PeerAddr { addr, server_name }, and new_client is called
        // before the first RPC to each peer.
        self.net.register_peer(target, node.0.clone());
        Network {
            transport: self.net.remote(target),
        }
    }
}

/// One peer's connection, as openraft's [`RaftNetworkV2`].
///
/// Error mapping: a transport failure is `Unreachable`, and so is a remote
/// raft error — V2 has no "remote error" variant, and either way the leader's
/// answer is the same: back off and retry.
pub struct Network {
    transport: Arc<dyn RaftTransport>,
}

fn unreachable(what: impl ToString) -> Unreachable<TypeConfig> {
    Unreachable::new(&UnreachableMsg(what.to_string()))
}

impl RaftNetworkV2<TypeConfig> for Network {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        match self.transport.append_entries(rpc).await {
            Err(e) => Err(RPCError::Unreachable(unreachable(e))),
            Ok(Err(e)) => Err(RPCError::Unreachable(unreachable(e))),
            Ok(Ok(resp)) => Ok(resp),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match self.transport.vote(rpc).await {
            Err(e) => Err(RPCError::Unreachable(unreachable(e))),
            Ok(Err(e)) => Err(RPCError::Unreachable(unreachable(e))),
            Ok(Ok(resp)) => Ok(resp),
        }
    }

    /// The whole snapshot travels as one frame (bounded by the wire's frame
    /// cap). `cancel` is raced against the send so a closed replication stream
    /// does not leave the call hanging on a dead peer.
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Vec<u8>>,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let snapshot = FullSnapshot {
            meta: snapshot.meta,
            snapshot: snapshot.snapshot,
        };
        let send = Box::pin(self.transport.full_snapshot(vote, snapshot));
        match select(send, Box::pin(cancel)).await {
            Either::Left((Ok(Ok(resp)), _)) => Ok(resp),
            Either::Left((Ok(Err(e)), _)) => Err(StreamingError::Unreachable(unreachable(e))),
            Either::Left((Err(e), _)) => Err(StreamingError::Unreachable(unreachable(e))),
            Either::Right((closed, _)) => Err(StreamingError::Closed(closed)),
        }
    }
}
