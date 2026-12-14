//! The server side of Raft: applying an RPC to *this* node's consensus state.
//!
//! The pairing to keep straight — same three RPC names, opposite directions:
//!
//! ```text
//!   RaftTransport   caller ──> peer     Result<Result<Resp, RaftError>, Error>
//!                                       outer Err = transport failed
//!   RaftConsensus   peer ──> this node  Result<Resp, RaftError>
//!                                       no transport, so no outer Result
//! ```
//!
//! A local `RaftConsensus` becomes a `RaftTransport` by a blanket impl
//! (`api::raft_peer`), which is how the self/loopback client presents the same
//! surface as a remote one.

use raft_kit::alias::VoteOf;
use raft_kit::error::{Fatal, RaftError};
use raft_kit::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};

use zslg_net_types::PeerAddr;
use zslg_node_types::NodeId;
use zslg_raft_types::TypeConfig;

use crate::raft_transport::FullSnapshot;

#[async_trait::async_trait]
pub trait RaftConsensus: Send + Sync + 'static {
    async fn append_entries(
        &self,
        rpc: AppendEntriesRequest<TypeConfig>,
    ) -> Result<AppendResult<TypeConfig>, RaftError<TypeConfig>>;

    async fn vote(
        &self,
        rpc: VoteRequest<TypeConfig>,
    ) -> Result<VoteResponse<TypeConfig>, RaftError<TypeConfig>>;

    async fn full_snapshot(
        &self,
        vote: VoteOf<TypeConfig>,
        snapshot: FullSnapshot,
    ) -> Result<SnapshotResponse<TypeConfig>, Fatal<TypeConfig>>;

    async fn add_member(
        &self,
        new_node_id: NodeId,
        peer_addr: PeerAddr,
    ) -> Result<(), crate::Error>;
}
