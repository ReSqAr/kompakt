//! The raft log's wire vocabulary: the [`FencedStateWrite`] entries, their
//! [`RaftResponse`]s, and the structural [`RaftStateError`] reasons — bound
//! into openraft by [`TypeConfig`].
//!
//! A rejected write is a *value*, never an `Err`: the verdicts travel through
//! openraft's response channel, while an `Err` from the apply fence would be a
//! fatal storage fault on an already-committed entry (see `raft_storage`'s
//! header). The proposing leader maps a rejection to a normal `Err`; followers
//! and the recovery replay skip the entry without applying it.
use raft_kit::TokioRuntime;
use serde::{Deserialize, Serialize};
use zslg_consensus_types::{RaftGeneration, RaftStateError, ReplicatedRaftState};
use zslg_net_types::PeerAddr;
use zslg_node_types::NodeId;

/// One raft-log entry's payload: the replicated state plus the generation it
/// must follow (the fence). An entry whose fence is stale applies as a no-op.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FencedStateWrite {
    pub expected_generation: RaftGeneration,
    pub state: ReplicatedRaftState,
}

/// openraft requires `Display` for log lines; a one-line summary, never the
/// whole manifest.
impl std::fmt::Display for FencedStateWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "FencedStateWrite{{expected_generation: {:?}, manifest_len: {}, hlc_cutoff: {:?}}}",
            self.expected_generation,
            self.state.manifest.len(),
            self.state.hlc_cutoff,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftResponse {
    Applied,
    RejectedStaleGeneration {
        expected: RaftGeneration,
        current: RaftGeneration,
    },
    /// The proposed state was structurally invalid (a malformed manifest, or a
    /// `manifest_watermark > hlc_cutoff` regression) — rejected as a *value*,
    /// never an `Err` (header); the leader maps it to a normal `Err`.
    RejectedInvalidState {
        reason: RaftStateError,
    },
}

/// Thin wrapper around [`PeerAddr`] for use as the openraft `Node` type.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NodeInfo(pub PeerAddr);

impl std::ops::Deref for NodeInfo {
    type Target = PeerAddr;

    fn deref(&self) -> &PeerAddr {
        &self.0
    }
}

/// openraft's storage test suite builds memberships from defaulted nodes.
#[cfg(feature = "testing")]
impl Default for NodeInfo {
    fn default() -> Self {
        Self(PeerAddr {
            addr: zslg_net_types::HostPort::new("placeholder", 0),
            server_name: zslg_net_types::ServerName::from("placeholder"),
        })
    }
}

impl From<PeerAddr> for NodeInfo {
    fn from(peer_addr: PeerAddr) -> Self {
        Self(peer_addr)
    }
}

impl std::fmt::Display for NodeInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

raft_kit::declare_raft_types!(
    pub TypeConfig:
        D            = FencedStateWrite,
        R            = RaftResponse,
        NodeId       = NodeId,
        Node         = NodeInfo,
        AsyncRuntime = TokioRuntime,
);

/// The membership map for `members`, each with its dial address.
#[must_use]
pub fn membership_map<I>(
    members: I,
) -> std::collections::BTreeMap<zslg_node_types::NodeId, NodeInfo>
where
    I: IntoIterator<Item = (zslg_node_types::NodeId, PeerAddr)>,
{
    members
        .into_iter()
        .map(|(id, addr)| (id, NodeInfo::from(addr)))
        .collect()
}
