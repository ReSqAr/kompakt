//! The openraft storage traits over two column families of the node's
//! [`Storage`]: the **raft log** (one `Entry` per index — primary = index =
//! retire rank, so purge is literally one `DeleteRange` over `[0, index]`)
//! and the **raft meta** (the [`RaftMetaSlot`] LWW singletons — vote,
//! last-applied, last-purged, membership, snapshot blob; a multi-slot batch is
//! atomic, the openraft apply requirement).
//!
//! One handle, four traits, one database: [`RocksRaftStorage`] implements
//! `RaftLogStorage` + `RaftLogReader` (`log_storage`, `log_reader`) and
//! `RaftStateMachine` + `RaftSnapshotBuilder` (`state_machine`,
//! `snapshot_builder`). The halves share the atomic meta batch and the one
//! fsync fence, so splitting them over two stores would open a consistency gap.
//!
//! The state machine is the replicated raft state held in memory
//! (`RaftStateHandle`). Only `last_applied` and membership persist per apply;
//! the state itself persists inside the snapshot blob, and `open()` rebuilds it
//! by replaying the log slice after the blob — before openraft starts, so
//! `applied_state()` is the truth and openraft re-applies nothing.
//!
//! Applying is a **value-rejecting fence**, never an `Err`: a Normal entry
//! whose `FencedStateWrite` fails a check (stale generation, manifest shape via
//! [`validate_replicated_state`], membership transition via
//! [`validate_transition`]) is skipped in place — the state machine does not
//! advance while `last_applied` still moves past it. `Err` is fatal here: the
//! fence runs on openraft's post-commit apply path and the recovery replay,
//! where an error halts the state machine and — the entry being already
//! committed — bricks every node's restart forever. The fence therefore
//! re-validates on every open, replaying committed-but-illegal entries to the
//! same verdict.
//!
//! The one deliberate `Err` on the read side is `limited_get_log_entries` on a
//! wholly-purged non-empty range. An empty answer is a livelock in 0.10
//! (replication retries the same range every 10 ms and never reaches a
//! snapshot), so the request is refused: that ends the replication session,
//! which re-plans against the new purge floor.
//! `max_in_snapshot_log_to_keep` is deliberately *not* the fix — a retention
//! constant only moves the load at which the race is reachable, never removes
//! it.
//!
//! Reads here are **pinned**: `get_pinned_cf` and the raw iterators hand back
//! borrowed block-cache blocks rather than copies. That block stays pinned for
//! as long as the borrow lives, so no pinned value may cross an `.await` or a
//! batch commit — every such site states the rule where it is taken.
use rocksdb_kit::ColumnFamily;
use std::fmt::Debug;
use std::sync::Arc;
use zslg_log::LogError;

use parking_lot::Mutex as SyncMutex;
use raft_kit::EntryPayload;
use raft_kit::alias;
use rocksdb_kit::{CfSpec, Storage};
use serde::{Deserialize, Serialize};

use crate::Error;
use zslg_consensus::RaftGeneration;
use zslg_consensus::RaftLogIndex;
use zslg_consensus::RaftStateHandle;
use zslg_log::ToCodec;
use zslg_log::ToStorage;
use zslg_raft::TypeConfig;

// The engine's types, bound to our `TypeConfig`.
type LogId = alias::LogIdOf<TypeConfig>;
type Vote = alias::VoteOf<TypeConfig>;
type Entry = alias::EntryOf<TypeConfig>;
type StoredMembership = alias::StoredMembershipOf<TypeConfig>;
type SnapshotMeta = alias::SnapshotMetaOf<TypeConfig>;

/// The raft log.
pub const RAFT_LOG_CF: ColumnFamily = ColumnFamily::new("raft_log");

/// The raft meta singletons.
pub const RAFT_META_CF: ColumnFamily = ColumnFamily::new("raft_meta");

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unimplemented,
    reason = "test code"
)]
mod tests;

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unimplemented,
    reason = "test code"
)]
mod suite_tests;

mod fence;
mod keys;
mod log_reader;
mod log_scan;
mod log_storage;
mod meta;
mod snapshot_builder;
mod state_machine;

use self::fence::apply_normal_fenced;
use self::keys::{
    LOG_KEY_WIDTH, LOG_PRIMARY_WIDTH, RaftMetaSlot, decode_log_key, encode_log_key,
    encode_log_primary, encode_meta_key,
};
use self::log_scan::{bounds_to_pair, for_each_log_entry, newest_live_entry, newest_live_index};
use self::meta::{put_meta, read_meta, write_meta_durable};

#[cfg(feature = "testing")]
mod testing;
#[cfg(feature = "testing")]
pub use self::testing::{build_raft_for_test, seed_foreign_membership_for_test};

/// The two column families this store owns. Both are committed raft state at
/// low volume, so compression is worth its CPU on both.
#[must_use]
pub fn raft_cf_specs() -> [CfSpec; 2] {
    [
        CfSpec {
            cf: RAFT_LOG_CF,
            compress: true,
        },
        CfSpec {
            cf: RAFT_META_CF,
            compress: true,
        },
    ]
}

/// The one handle (cheap to clone) behind every storage trait.
#[derive(Debug, Clone)]
pub struct RocksRaftStorage {
    inner: Arc<SyncMutex<Inner>>,
}

struct Inner {
    storage: Arc<Storage>,
    raft_state: RaftStateHandle,
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inner")
            .field("raft_state", &self.raft_state)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct SnapshotPayload {
    last_applied: Option<LogId>,
    last_membership: StoredMembership,
    apply: RaftStateHandle,
    generation: RaftGeneration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct StoredSnapshot {
    meta: SnapshotMeta,
    data: Vec<u8>,
}

impl RocksRaftStorage {
    /// Adopt the node's [`Storage`] as the raft store's two column families and
    /// replay the raft log from disk. The DB is already open; this only reads
    /// it. Blocking I/O runs inside `spawn_blocking` — safe to call from an
    /// async context.
    pub async fn open(raft_state: RaftStateHandle, storage: Arc<Storage>) -> Result<Self, Error> {
        tokio::task::spawn_blocking(move || {
            let mut blob_last_applied: Option<u64> = None;
            if let Some(stored) = read_meta::<StoredSnapshot>(&storage, RaftMetaSlot::SnapshotBlob)?
            {
                let payload =
                    postcard::from_bytes::<SnapshotPayload>(&stored.data).map_err(|e| {
                        Error::Log(LogError::Storage(format!(
                            "corrupt raft snapshot blob (last_log_id {id:?}): {e}; \
                         refusing to start — wipe state and rejoin as a new node",
                            id = stored.meta.last_log_id
                        )))
                    })?;
                blob_last_applied = payload.last_applied.map(|id| id.index);
                let mut restored = (*payload.apply.snapshot()).clone();
                restored.generation = payload.generation;
                raft_state.replace(restored);
            }
            if let Some(last_applied_id) = read_meta::<LogId>(&storage, RaftMetaSlot::LastApplied)?
            {
                let lower = blob_last_applied
                    .map(RaftLogIndex::from)
                    .map(|i| {
                        i.checked_next().ok_or_else(|| {
                            Error::Log(LogError::Storage("raft log index overflow".into()))
                        })
                    })
                    .transpose()?
                    .unwrap_or(RaftLogIndex::ZERO);
                let upper = RaftLogIndex::from(last_applied_id.index).next();
                for_each_log_entry(&storage, lower, Some(upper), &mut |_index, payload| {
                    let entry: Entry =
                        postcard::from_bytes::<Entry>(payload).to_codec("decode raft entry")?;
                    if let EntryPayload::Normal(state) = entry.payload {
                        apply_normal_fenced(
                            &raft_state,
                            &state,
                            RaftLogIndex::from(entry.log_id.index),
                        )?;
                    }
                    Ok(true)
                })?;
            }

            Ok(Self {
                inner: Arc::new(SyncMutex::new(Inner {
                    storage,
                    raft_state,
                })),
            })
        })
        .await
        .to_storage("raft storage open panicked")?
    }

    /// Check whether durable raft state exists (vote or log entries).
    /// All blocking I/O runs inside `spawn_blocking`.
    pub async fn has_durable_state(&self) -> Result<bool, Error> {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            let inner = inner
                .try_lock()
                .ok_or_else(|| Error::Log(LogError::Storage("storage busy".into())))?;
            let vote = read_meta::<Vote>(&inner.storage, RaftMetaSlot::Vote)?;
            if vote.is_some() {
                return Ok(true);
            }
            Ok(newest_live_index(&inner.storage)?.is_some())
        })
        .await
        .to_storage("has_durable_state spawn_blocking panicked")?
    }
}

fn io_err<E: std::error::Error + Send + Sync + 'static>(e: E) -> std::io::Error {
    std::io::Error::other(e)
}

/// Run blocking RocksDB work off the async executor; a panic in it is an I/O
/// error, not a crash of the caller.
async fn blocking<T, F>(f: F) -> Result<T, std::io::Error>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, std::io::Error> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| std::io::Error::other(format!("spawn_blocking panicked: {e}")))?
}
