//! The RPC vocabulary: what one node can say to another, and what comes back.
//!
//! ```text
//!   RpcRequest ─┬─ Echo                    ─> RpcFrame::Echo
//!               ├─ Replica(..)             ─> RpcFrame::Replica(..)
//!               ├─ Raft(..)                ─> RpcFrame::Raft(..)
//!               └─ Stream(RpcStreamKind)   ─> the rest of the connection
//!                                              belongs to that handler
//!   any of the above, on failure          ─> RpcFrame::Error(crate::Error)
//! ```
//!
//! `Stream` is the pivot: it is a *handshake*, not a request. After it the
//! server stops treating frames as unary requests and hands the socket to the
//! named handler, whose own request and response types take over
//! (`WriteStreamResponse` on a write stream, `SubscribeStreamItem` on a
//! subscribe). That is why a write stream's response type is a struct rather
//! than a variant of `RpcFrame` — see [`WriteStreamResponse`].
//!
//! Errors travel as `crate::Error` itself, not a flattened string, so the caller
//! reconstructs the exact variant it would have seen locally and can match on it
//! (a writer distinguishes `HlcCutoff` from a transport failure and reacts
//! differently).
//!
//! Every frame is wrapped in an [`RpcEnvelope`] carrying the sender's HLC and
//! the intended recipient's `NodeId` — clock exchange and peer identity ride on
//! every message rather than on a separate handshake.
//!
//! **Enums here stay externally tagged, and variants are append-only.** postcard
//! is binary and positional: the variant tag is one byte and the body follows,
//! with no field names on the wire and no `deserialize_any`. So
//! `#[serde(tag = "…")]` cannot round-trip — it fails at runtime, and the
//! symptom is an empty stream rather than a decode error, because the peer
//! cannot encode its own reply. Reordering variants silently reinterprets every
//! message that crosses a version boundary, so new variants go on the end.

use raft_kit::alias::{LogIdOf, SnapshotMetaOf, VoteOf};
use raft_kit::error::{Fatal, RaftError};
use raft_kit::raft::{
    AppendEntriesRequest, AppendError, AppendResult, SnapshotResponse, StreamAppendError,
    VoteRequest, VoteResponse,
};
use serde::{Deserialize, Serialize};

use zslg_consensus::NodeId;
use zslg_consensus::{RaftState, ReplicaStatus};
use zslg_log::Data;
use zslg_log::{DataId, LogIndex};
use zslg_net::PeerAddr;
use zslg_raft::TypeConfig;
use zslg_time::Hlc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcEnvelope<T> {
    pub hlc: Hlc,
    /// Node ID of the intended recipient. `None` is used when the
    /// caller does not yet know the target's identity (e.g. initial
    /// join via a direct-by-address connect); the receiver skips
    /// verification in that case.
    pub node_id: Option<NodeId>,
    pub inner: T,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RpcReplicaRequest {
    Write { data: Box<Data> },
    FetchStatus,
    SubscribeStatus,
}

impl RpcReplicaRequest {
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Write { .. } => "ReplicaWrite",
            Self::FetchStatus => "ReplicaFetchStatus",
            Self::SubscribeStatus => "ReplicaSubscribeStatus",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RpcRaftRequest {
    AppendEntries {
        request: AppendEntriesRequest<TypeConfig>,
    },
    Vote {
        request: VoteRequest<TypeConfig>,
    },
    /// The whole snapshot in one frame (openraft 0.10 has no chunked install).
    /// Bounded by the frame cap, which is checked before any allocation.
    FullSnapshot {
        vote: VoteOf<TypeConfig>,
        meta: SnapshotMetaOf<TypeConfig>,
        data: Vec<u8>,
    },
    AddMember {
        node_id: NodeId,
        peer_addr: PeerAddr,
    },
}

impl RpcRaftRequest {
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::AppendEntries { .. } => "RaftAppendEntries",
            Self::Vote { .. } => "RaftVote",
            Self::FullSnapshot { .. } => "RaftFullSnapshot",
            Self::AddMember { .. } => "RaftAddMember",
        }
    }
}

/// Which persistent handler a `Stream` handshake selects. Always the first frame
/// on a long-lived connection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RpcStreamKind {
    /// The persistent per-peer write stream (`client::write_stream` /
    /// `server::stream_handler`).
    ReplicaWrite,
    ReplicaSubscribe {
        from: Option<LogIndex>,
    },
}

impl RpcStreamKind {
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::ReplicaWrite => "ReplicaWriteStream",
            Self::ReplicaSubscribe { .. } => "ReplicaSubscribeStream",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RpcRequest {
    #[doc(hidden)]
    Reserved,

    Echo,

    Replica(RpcReplicaRequest),

    Raft(Box<RpcRaftRequest>),

    Stream(RpcStreamKind),
}

impl RpcRequest {
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Reserved => "Reserved",
            Self::Echo => "Echo",
            Self::Replica(r) => r.kind(),
            Self::Raft(r) => r.kind(),
            Self::Stream(k) => k.kind(),
        }
    }
}

/// Outcome of one replica write. The wire form of
/// [`zslg_log::WriteOutcome`], mapped 1:1.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WriteOutcome {
    /// Accepted by this replica, with its Raft state at accept time.
    Accepted { raft_state: RaftState },
    /// Rejected, with the state the writer needs for generation tracking
    /// (CLAUDE.md §9).
    Rejected {
        error: crate::Error,
        raft_state: RaftState,
    },
    /// Rejected *and* `fetch_status` failed too, so there is no state to report
    /// — rare, since `fetch_status` is a local call. The fan-out treats it as
    /// unreachable and takes the fresh generation from another replica.
    Failed { error: crate::Error },
    /// [`Accepted`](Self::Accepted), and the Raft state is the one this stream
    /// last carried, in either of the outcomes that have one. The state
    /// changes a few times a second and writes come by the thousand, so this
    /// is nearly every answer.
    AcceptedStateUnchanged,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RpcReplicaFrame {
    FetchStatus { status: ReplicaStatus },
    StatusItem { status: ReplicaStatus },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscribeStreamItem {
    pub source_index: LogIndex,
    pub record: Data,
}

/// One response on a write stream. Its own type rather than an [`RpcFrame`]
/// variant so that *every* value it can hold carries a [`DataId`]: the client
/// correlates by id, and there is no representable frame it would have to treat
/// as a protocol break.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteStreamResponse {
    pub data_id: DataId,
    pub outcome: WriteOutcome,
}

/// The serde form of an openraft `AppendResult`.
///
/// `AppendError` is deliberately not serde, so the wire owns its format: it
/// carries `StreamAppendError`, which is `AppendError` without the conflict
/// hint. The hint is an optimisation for the leader's next probe; without it
/// the leader falls back to its ordinary one-step back-off.
pub type WireAppendResult = Result<Option<LogIdOf<TypeConfig>>, StreamAppendError<TypeConfig>>;

/// `AppendResult` → its wire form (drops the conflict hint).
pub fn append_result_to_wire(result: AppendResult<TypeConfig>) -> WireAppendResult {
    result.map_err(StreamAppendError::from)
}

/// The wire form → `AppendResult` (a conflict arrives without a hint).
pub fn append_result_from_wire(result: WireAppendResult) -> AppendResult<TypeConfig> {
    result.map_err(AppendError::from)
}

#[derive(Debug, Serialize, Deserialize)]
pub enum RpcRaftFrame {
    AppendEntries {
        response: Result<WireAppendResult, RaftError<TypeConfig>>,
    },
    Vote {
        response: Result<VoteResponse<TypeConfig>, RaftError<TypeConfig>>,
    },
    FullSnapshot {
        response: Result<SnapshotResponse<TypeConfig>, Fatal<TypeConfig>>,
    },
    AddMember {
        state: RaftState,
        added: bool,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub enum RpcFrame {
    #[doc(hidden)]
    Reserved,

    /// A failed RPC. The crate error type travels the wire directly and is
    /// reconstructed exactly on the caller side (no lossy translation layer).
    Error(crate::Error),

    Echo,

    Replica(RpcReplicaFrame),

    Raft(RpcRaftFrame),
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unimplemented,
    reason = "test code"
)]
mod tests {
    use super::*;
    use raft_kit::{LogId, SnapshotMeta, StoredMembership, Vote};

    // ── kind() strings ──────────────────────────────────────────────────

    #[test]
    fn replica_request_kind_strings() {
        assert_eq!(RpcReplicaRequest::FetchStatus.kind(), "ReplicaFetchStatus");
    }

    #[test]
    fn raft_request_kind_strings() {
        assert_eq!(
            RpcRaftRequest::AddMember {
                node_id: NodeId::new_v4(),
                peer_addr: PeerAddr {
                    addr: "127.0.0.1:0".into(),
                    server_name: "s".into(),
                },
            }
            .kind(),
            "RaftAddMember"
        );
    }

    // ── openraft 0.10 shapes ────────────────────────────────────────────

    fn test_log_id(index: u64) -> LogIdOf<TypeConfig> {
        let leader = <raft_kit::alias::LeaderIdOf<TypeConfig> as raft_kit::vote::RaftLeaderId>::new(
            3,
            NodeId::new_v4(),
        );
        LogId::new(leader, index)
    }

    fn full_snapshot_request(len: usize) -> RpcRaftRequest {
        let node = NodeId::new_v4();
        RpcRaftRequest::FullSnapshot {
            vote: Vote::new(3, node),
            meta: SnapshotMeta {
                last_log_id: Some(test_log_id(9)),
                last_membership: StoredMembership::default(),
            },
            data: vec![0xAB; len],
        }
    }

    #[test]
    fn full_snapshot_request_round_trips() {
        let request = full_snapshot_request(1024);
        let bytes = postcard::to_stdvec(&request).expect("encode");
        let RpcRaftRequest::FullSnapshot { vote, meta, data } =
            postcard::from_bytes(&bytes).expect("decode")
        else {
            panic!("variant changed on the wire");
        };
        let RpcRaftRequest::FullSnapshot {
            vote: v0,
            meta: m0,
            data: d0,
        } = request
        else {
            unreachable!()
        };
        assert_eq!((vote, meta.last_log_id, data), (v0, m0.last_log_id, d0));
        assert_eq!(request_kind(&full_snapshot_request(0)), "RaftFullSnapshot");
    }

    fn request_kind(r: &RpcRaftRequest) -> &'static str {
        r.kind()
    }

    #[test]
    fn full_snapshot_response_round_trips() {
        let node = NodeId::new_v4();
        let frame = RpcRaftFrame::FullSnapshot {
            response: Ok(SnapshotResponse {
                vote: Vote::new(4, node),
            }),
        };
        let bytes = postcard::to_stdvec(&frame).expect("encode");
        let RpcRaftFrame::FullSnapshot { response } = postcard::from_bytes(&bytes).expect("decode")
        else {
            panic!("variant changed on the wire");
        };
        assert_eq!(response.expect("ok").vote, Vote::new(4, node));
    }

    #[test]
    fn append_result_survives_the_wire() {
        let node = NodeId::new_v4();
        let cases: Vec<AppendResult<TypeConfig>> = vec![
            Ok(None),
            Ok(Some(test_log_id(5))),
            Err(AppendError::HigherVote(Vote::new(8, node))),
            Err(AppendError::Conflict {
                log_id: test_log_id(2),
                hint: None,
            }),
        ];
        for case in cases {
            let frame = RpcRaftFrame::AppendEntries {
                response: Ok(append_result_to_wire(case.clone())),
            };
            let bytes = postcard::to_stdvec(&frame).expect("encode");
            let RpcRaftFrame::AppendEntries { response } =
                postcard::from_bytes(&bytes).expect("decode")
            else {
                panic!("variant changed on the wire");
            };
            let back = append_result_from_wire(response.expect("not a raft error"));
            assert_eq!(back, case);
        }
    }

    #[test]
    fn append_conflict_hint_is_dropped_on_the_wire() {
        let hinted: AppendResult<TypeConfig> = Err(AppendError::Conflict {
            log_id: test_log_id(2),
            hint: Some(raft_kit::raft::ConflictHint::new(vec![test_log_id(1)])),
        });
        let back = append_result_from_wire(append_result_to_wire(hinted));
        assert!(matches!(
            back,
            Err(AppendError::Conflict { hint: None, .. })
        ));
    }

    /// A snapshot is one frame, so the frame cap is the snapshot cap: the sink
    /// refuses an oversized one at encode time and a hostile length prefix is
    /// refused on read (see `frame::tests`). This pins the first half.
    #[tokio::test]
    async fn snapshot_over_the_frame_cap_is_refused_cleanly() {
        use crate::frame::FrameSink;
        // Room for a whole under-cap frame, so the write completes unread.
        let (wr, _rd) = tokio::io::duplex(16 * 1024 * 1024);
        let mut sink = FrameSink::new(wr, std::sync::Arc::new(NullClock), None);
        let err = sink
            .feed(full_snapshot_request(9 * 1024 * 1024))
            .await
            .expect_err("over the cap");
        assert!(
            matches!(err, crate::Error::Log(zslg_log::LogError::Codec(_))),
            "unexpected error: {err:?}"
        );
        // Just under the cap still goes through.
        sink.feed(full_snapshot_request(7 * 1024 * 1024))
            .await
            .expect("under the cap");
    }

    struct NullClock;
    impl zslg_time::Clock for NullClock {
        fn now(&self) -> Hlc {
            Hlc(1)
        }
        fn integrate(&self, peer: Hlc) -> Result<Hlc, zslg_time::Error> {
            Ok(peer)
        }
        fn skew_against(&self, _peer: Hlc) -> std::time::Duration {
            std::time::Duration::ZERO
        }
    }

    #[test]
    fn rpc_request_kind_delegates() {
        assert_eq!(RpcRequest::Echo.kind(), "Echo");
        assert_eq!(RpcRequest::Reserved.kind(), "Reserved");
        assert_eq!(
            RpcRequest::Replica(RpcReplicaRequest::FetchStatus).kind(),
            "ReplicaFetchStatus"
        );
    }
}
