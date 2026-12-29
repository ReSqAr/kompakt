//! Where the `api` traits become wire calls: one struct implementing the facets
//! of [`ReplicaClient`](zslg_net::ReplicaClient) by mapping each method onto an
//! `Rpc*Request` and its answer back out.
//!
//! Purely a translation layer, deliberately. Retries, pooling and timeouts belong
//! to `client`; policy belongs to the caller. What this file owns is the 1:1
//! correspondence between the trait surface and the message enums — an
//! unexpected frame here is a protocol violation, so it becomes an error rather
//! than something to interpret.
//!
//! A `Direct` (join-time) client is the one asymmetry: dialed before the peer's
//! `NodeId` is known, it can carry membership and status but not writes.

use std::sync::Arc;
use zslg_consensus::{AddMemberOutcome, RaftMembership};
use zslg_net::LivenessProbe;
use zslg_net::NetError;
use zslg_raft::RaftTransport;

use crate::Error;
use crate::client::{RpcClient, Target};
use async_trait::async_trait;
use crossbeam_combinators::Channel;
use futures::StreamExt;
use futures::stream::BoxStream;
use zslg_consensus::NodeId;
use zslg_consensus::ReplicaStatus;
use zslg_log::LogIndex;
use zslg_log::{Replica, StampedWrite, WriteOutcome};
use zslg_net::PeerAddr;
use zslg_net_wire::messages::{
    RpcFrame, RpcRaftFrame, RpcRaftRequest, RpcReplicaFrame, RpcReplicaRequest, RpcRequest,
    append_result_from_wire,
};
/// Per-peer typed transport over [`RpcClient`]. The peer is addressed either by
/// a registered `NodeId` ([`TcpPeerClient::new`]) or directly by
/// `(addr, server_name)` ([`TcpPeerClient::direct`]); both expose the full
/// [`ReplicaClient`](zslg_net::ReplicaClient) surface. Built only inside
/// `RemoteRouter`.
pub struct TcpPeerClient {
    rpc_client: Arc<RpcClient>,
    target: Target,
}

impl TcpPeerClient {
    /// Transport to a peer already registered in the routing table.
    #[must_use]
    pub fn new(rpc_client: Arc<RpcClient>, node_id: NodeId) -> Self {
        Self {
            rpc_client,
            target: Target::Registered(node_id),
        }
    }

    /// Transport to an anonymous peer dialed directly by address — used during
    /// cluster join before the target's `NodeId` is known.
    #[must_use]
    pub fn direct(rpc_client: Arc<RpcClient>, peer_addr: PeerAddr) -> Self {
        Self {
            rpc_client,
            target: Target::Direct(peer_addr),
        }
    }

    /// `NodeId` for diagnostics in error variants that require one. Direct-mode
    /// clients have no known identity; they are only used for join
    /// (`add_member`) and status fetches, never the `write` reject path, so the
    /// nil fallback is never surfaced in practice.
    fn target_node_id(&self) -> NodeId {
        match &self.target {
            Target::Registered(id) => *id,
            Target::Direct(_) => NodeId::default(),
        }
    }
}

#[async_trait]
impl RaftMembership for TcpPeerClient {
    async fn add_member(
        &self,
        node_id: zslg_consensus::NodeId,
        peer_addr: zslg_net::PeerAddr,
    ) -> Result<zslg_consensus::AddMemberOutcome, zslg_consensus::Error> {
        async {
            match self
                .rpc_client
                .call_raft(
                    &self.target,
                    RpcRaftRequest::AddMember { node_id, peer_addr },
                )
                .await
            {
                Ok(RpcRaftFrame::AddMember { added: true, state }) => {
                    Ok(AddMemberOutcome::Accepted { state })
                }
                Ok(RpcRaftFrame::AddMember {
                    added: false,
                    state,
                }) => Ok(AddMemberOutcome::Rejected { state }),
                Ok(other) => Err(Error::Net(NetError::Rpc(format!(
                    "unexpected raft frame on add_member to {:?}: {other:?}",
                    self.target,
                )))),
                Err(e) => Err(e),
            }
        }
        .await
        .map_err(Into::into)
    }
}

#[async_trait]
impl LivenessProbe for TcpPeerClient {
    async fn probe(&self) -> Result<(), zslg_net::Error> {
        async { self.rpc_client.echo(self.target_node_id()).await }
            .await
            .map_err(Into::into)
    }
}

#[async_trait]
impl Replica for TcpPeerClient {
    /// Persistent write connection to this peer, opened on first call and held
    /// for as long as the caller drives it. Only a *registered* peer can be
    /// written to: `Target::Direct` exists for cluster join (membership + status
    /// only), before the peer's `NodeId` is even known.
    fn write(
        &self,
        input: Channel<StampedWrite, crossbeam_combinators::Finite>,
    ) -> Channel<Result<WriteOutcome, zslg_log::Error>, crossbeam_combinators::Infinite> {
        let out: Channel<Result<WriteOutcome, Error>, crossbeam_combinators::Infinite> = {
            match &self.target {
                Target::Registered(node_id) => self.rpc_client.write(*node_id, input),
                Target::Direct(addr) => {
                    // A direct-dialed peer (join-time transport, before its NodeId is
                    // known) never accepts writes: yield one terminal error.
                    Channel::once(Err(Error::Net(NetError::Rpc(format!(
                        "direct-dialed peer {addr:?} does not accept writes (join-time transport)"
                    )))))
                    .chain(Channel::aborted("direct-dialed peer"))
                }
            }
        };
        out.err_into()
    }

    fn write_into(
        &self,
        input: Channel<StampedWrite, crossbeam_combinators::Finite>,
        sink: zslg_log::OutcomeSink,
    ) -> Result<
        Channel<Result<WriteOutcome, zslg_log::Error>, crossbeam_combinators::Infinite>,
        (
            Channel<StampedWrite, crossbeam_combinators::Finite>,
            zslg_log::OutcomeSink,
        ),
    > {
        match &self.target {
            Target::Registered(node_id) => {
                let out: Channel<Result<WriteOutcome, Error>, crossbeam_combinators::Infinite> =
                    self.rpc_client.write_into(*node_id, input, sink);
                Ok(out.err_into())
            }
            Target::Direct(_) => Err((input, sink)),
        }
    }

    fn subscribe_from(&self, from: Option<LogIndex>) -> zslg_log::ReplicaStream {
        match &self.target {
            Target::Registered(node_id) => self.rpc_client.subscribe_from(*node_id, from),
            Target::Direct(_) => {
                Channel::aborted("direct-dialed peer").ordered(from, "replica subscription")
            }
        }
    }

    async fn fetch_status(&self) -> Result<ReplicaStatus, zslg_log::Error> {
        async {
            let frame = self
                .rpc_client
                .call_replica(&self.target, RpcReplicaRequest::FetchStatus)
                .await?;
            match frame {
                RpcReplicaFrame::FetchStatus { status } => Ok(status),
                other => Err(Error::Net(NetError::Rpc(format!(
                    "unexpected frame on FetchStatus from {:?}: {other:?}",
                    self.target,
                )))),
            }
        }
        .await
        .map_err(Into::into)
    }

    async fn subscribe_status(
        &self,
    ) -> Result<BoxStream<'static, Result<ReplicaStatus, zslg_log::Error>>, zslg_log::Error> {
        async {
            let rpc_client = self.rpc_client.clone();

            let frame_stream = rpc_client
                .open(
                    &self.target,
                    RpcRequest::Replica(RpcReplicaRequest::SubscribeStatus),
                )
                .await?;

            let stream =
                futures::stream::unfold((frame_stream, false), move |(mut fs, done)| async move {
                    if done {
                        return None;
                    }
                    match fs.next_frame::<RpcFrame>().await {
                        None => None,
                        Some(Ok(RpcFrame::Replica(RpcReplicaFrame::StatusItem { status }))) => {
                            Some((Ok(status), (fs, false)))
                        }
                        Some(Ok(RpcFrame::Error(e))) => Some((Err(e.into()), (fs, true))),
                        Some(Ok(other)) => Some((
                            Err(Error::Net(NetError::Rpc(format!(
                                "unexpected frame in subscribe_status: {other:?}"
                            )))),
                            (fs, true),
                        )),
                        Some(Err(e)) => Some((Err(e.into()), (fs, true))),
                    }
                });

            Ok::<_, Error>(stream.boxed())
        }
        .await
        .map(|s| futures::StreamExt::boxed(futures::StreamExt::map(s, |r| r.map_err(Into::into))))
        .map_err(Into::into)
    }
}

#[async_trait]
impl RaftTransport for TcpPeerClient {
    async fn append_entries(
        &self,
        rpc: raft_kit::raft::AppendEntriesRequest<zslg_raft::TypeConfig>,
    ) -> Result<
        Result<
            raft_kit::raft::AppendResult<zslg_raft::TypeConfig>,
            raft_kit::error::RaftError<zslg_raft::TypeConfig>,
        >,
        zslg_raft::Error,
    > {
        async {
            let frame = self
                .rpc_client
                .call_raft(&self.target, RpcRaftRequest::AppendEntries { request: rpc })
                .await?;
            match frame {
                RpcRaftFrame::AppendEntries { response } => {
                    Ok(response.map(append_result_from_wire))
                }
                other => Err(Error::Net(NetError::Rpc(format!(
                    "unexpected frame on append_entries to {:?}: {other:?}",
                    self.target,
                )))),
            }
        }
        .await
        .map_err(Into::into)
    }
    async fn vote(
        &self,
        rpc: raft_kit::raft::VoteRequest<zslg_raft::TypeConfig>,
    ) -> Result<
        Result<
            raft_kit::raft::VoteResponse<zslg_raft::TypeConfig>,
            raft_kit::error::RaftError<zslg_raft::TypeConfig>,
        >,
        zslg_raft::Error,
    > {
        async {
            let frame = self
                .rpc_client
                .call_raft(&self.target, RpcRaftRequest::Vote { request: rpc })
                .await?;
            match frame {
                RpcRaftFrame::Vote { response } => Ok(response),
                other => Err(Error::Net(NetError::Rpc(format!(
                    "unexpected frame on vote to {:?}: {other:?}",
                    self.target,
                )))),
            }
        }
        .await
        .map_err(Into::into)
    }
    async fn full_snapshot(
        &self,
        vote: raft_kit::alias::VoteOf<zslg_raft::TypeConfig>,
        snapshot: zslg_raft::FullSnapshot,
    ) -> Result<
        Result<
            raft_kit::raft::SnapshotResponse<zslg_raft::TypeConfig>,
            raft_kit::error::Fatal<zslg_raft::TypeConfig>,
        >,
        zslg_raft::Error,
    > {
        async {
            let frame = self
                .rpc_client
                .call_raft(
                    &self.target,
                    RpcRaftRequest::FullSnapshot {
                        vote,
                        meta: snapshot.meta,
                        data: snapshot.snapshot,
                    },
                )
                .await?;
            match frame {
                RpcRaftFrame::FullSnapshot { response } => Ok(response),
                other => Err(Error::Net(NetError::Rpc(format!(
                    "unexpected frame on full_snapshot to {:?}: {other:?}",
                    self.target,
                )))),
            }
        }
        .await
        .map_err(Into::into)
    }
}
