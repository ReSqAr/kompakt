//! The storage-side bound the node and the in-process fake are generic over.
//!
//! The implementation crates are siblings and cannot name each other, so
//! `RaftNode` (zslg-raft-node) and `MemFabric` (zslg-raft-fake) take any
//! openraft state machine of this crate's snapshot shape — the whole snapshot
//! as one `Vec<u8>` — and the assembly (`zslg-raft-setup`) picks the real one.

use raft_kit::RaftStateMachine;

use crate::TypeConfig;

/// An openraft state machine whose snapshot is the workspace's `Vec<u8>`
/// payload. Blanket-implemented; name it, do not implement it.
pub trait NodeStateMachine: RaftStateMachine<TypeConfig, SnapshotData = Vec<u8>> {}

impl<T> NodeStateMachine for T where T: RaftStateMachine<TypeConfig, SnapshotData = Vec<u8>> {}
