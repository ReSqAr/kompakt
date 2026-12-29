//! `RaftSnapshotBuilder`: building a snapshot of the applied state.
//!
//! The snapshot is the whole replicated state as one postcard blob
//! ([`SnapshotPayload`]: cluster metadata, a few KB). It is captured under the
//! `Inner` lock, under which `apply` and `install_snapshot` both write
//! `last_applied` and publish the state it stands for, so it is consistent with
//! exactly one `last_applied`. It is stored in the same step: `open()` restores
//! from the stored blob and replays only the log after it.

use crate::metrics::{self};
use raft_kit::RaftSnapshotBuilder;
use raft_kit::Snapshot;
use rocksdb_kit::Batch;
use zslg_raft::{FullSnapshot, TypeConfig};

use super::{
    LogId, RAFT_META_CF, RaftMetaSlot, RocksRaftStorage, SnapshotMeta, SnapshotPayload,
    StoredMembership, StoredSnapshot, blocking, io_err, put_meta, read_meta,
};
// SUPER

impl RaftSnapshotBuilder<TypeConfig> for RocksRaftStorage {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> Result<FullSnapshot, std::io::Error> {
        let inner = self.inner.clone();
        blocking(move || {
            let _probe = metrics::raft_build_snapshot_probe();
            let inner = inner.lock();
            let last_applied =
                read_meta::<LogId>(&inner.storage, RaftMetaSlot::LastApplied).map_err(io_err)?;
            let last_membership =
                read_meta::<StoredMembership>(&inner.storage, RaftMetaSlot::LastMembership)
                    .map_err(io_err)?
                    .unwrap_or_default();
            let apply = inner.raft_state.clone();
            let generation = apply.snapshot().generation;

            let payload = SnapshotPayload {
                last_applied,
                last_membership: last_membership.clone(),
                apply,
                generation,
            };
            let bytes = postcard::to_allocvec(&payload).map_err(io_err)?;
            let meta = SnapshotMeta {
                last_log_id: last_applied,
                last_membership,
            };
            let stored = StoredSnapshot {
                meta: meta.clone(),
                data: bytes.clone(),
            };

            let cf = inner.storage.cf(RAFT_META_CF).map_err(io_err)?;
            let mut batch = Batch::new();
            put_meta(&mut batch, &cf, RaftMetaSlot::SnapshotBlob, &stored).map_err(io_err)?;
            inner.storage.write(batch).map_err(io_err)?;
            inner.storage.fence().map_err(io_err)?;

            Ok(Snapshot {
                meta,
                snapshot: bytes,
            })
        })
        .await
    }
}
