//! Steady-state Raft RPCs to *another* node, plus the blanket impl that lets a
//! local node stand in for one.
//!
//! The nested `Result` is the whole point of the trait: the outer is ours ("the
//! message did not get there"), the inner is openraft's ("it got there and Raft
//! said no"). Collapsing them would make a network partition indistinguishable
//! from a rejected vote, and openraft's own retry logic depends on the
//! difference. See `RaftConsensus` for the
//! server-side counterpart.

use raft_kit::alias::{SnapshotOf, VoteOf};
use raft_kit::error::{Fatal, RaftError};
use raft_kit::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};

use zslg_raft_types::TypeConfig;

/// The snapshot a leader ships: the whole state, as one value.
pub type FullSnapshot = SnapshotOf<TypeConfig, Vec<u8>>;

#[async_trait::async_trait]
pub trait RaftTransport: Send + Sync + 'static {
    async fn append_entries(
        &self,
        rpc: AppendEntriesRequest<TypeConfig>,
    ) -> Result<Result<AppendResult<TypeConfig>, RaftError<TypeConfig>>, crate::Error>;

    async fn vote(
        &self,
        rpc: VoteRequest<TypeConfig>,
    ) -> Result<Result<VoteResponse<TypeConfig>, RaftError<TypeConfig>>, crate::Error>;

    async fn full_snapshot(
        &self,
        vote: VoteOf<TypeConfig>,
        snapshot: FullSnapshot,
    ) -> Result<Result<SnapshotResponse<TypeConfig>, Fatal<TypeConfig>>, crate::Error>;
}

/// Any local `RaftConsensus` is a `RaftTransport`:
/// an in-process call has no transport layer, so the outer `Result` is always
/// `Ok`. Lets the self/loopback client expose the same client surface as the
/// remote `TcpPeerClient` without a hand-written wrapper. (Coheres with
/// `TcpPeerClient`'s direct impl because it is not a `RaftConsensus`.)
#[async_trait::async_trait]
impl<T: crate::RaftConsensus + ?Sized> RaftTransport for T {
    async fn append_entries(
        &self,
        rpc: AppendEntriesRequest<TypeConfig>,
    ) -> Result<Result<AppendResult<TypeConfig>, RaftError<TypeConfig>>, crate::Error> {
        Ok(crate::RaftConsensus::append_entries(self, rpc).await)
    }
    async fn vote(
        &self,
        rpc: VoteRequest<TypeConfig>,
    ) -> Result<Result<VoteResponse<TypeConfig>, RaftError<TypeConfig>>, crate::Error> {
        Ok(crate::RaftConsensus::vote(self, rpc).await)
    }
    async fn full_snapshot(
        &self,
        vote: VoteOf<TypeConfig>,
        snapshot: FullSnapshot,
    ) -> Result<Result<SnapshotResponse<TypeConfig>, Fatal<TypeConfig>>, crate::Error> {
        Ok(crate::RaftConsensus::full_snapshot(self, vote, snapshot).await)
    }
}
