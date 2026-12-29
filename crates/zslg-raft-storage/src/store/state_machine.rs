//! `RaftStateMachine`: applying committed entries, installing and serving
//! snapshots.
//!
//! One `apply` call is one atomic step, in this order:
//!
//! ```text
//!   drain stream ─▶ fence every entry ─▶ ONE meta batch + fsync   (durable)
//!                ─▶ publish accepted state to readers              (visible)
//!                ─▶ send every responder                           (acknowledged)
//! ```
//!
//! A write is never acknowledged before it is durable *and* visible, so a read
//! on this node after an acknowledged write sees it. A rejection by the fence
//! is a successful apply: its responder carries the verdict. Only I/O failure,
//! or a publish failure after the batch is durable, is an `Err` — fatal to the
//! node; restart replays through the same fence (`open()`), so memory comes
//! back equal to disk.

use crate::metrics::{self};
use futures::{Stream, StreamExt};
use raft_kit::EntryPayload;
use raft_kit::EntryResponder;
use raft_kit::OptionalSend;
use raft_kit::RaftStateMachine;
use raft_kit::Snapshot;
use raft_kit::storage::ApplyResponder;
use rocksdb_kit::Batch;
use zslg_consensus::RaftGeneration;
use zslg_consensus::RaftLogIndex;
use zslg_raft::{FullSnapshot, RaftResponse, TypeConfig};

use super::fence::evaluate_fence;
use super::{
    Entry, LogId, RAFT_META_CF, RaftMetaSlot, RocksRaftStorage, SnapshotMeta, SnapshotPayload,
    StoredMembership, StoredSnapshot, blocking, encode_meta_key, io_err, put_meta, read_meta,
};
// SUPER

impl RaftStateMachine<TypeConfig> for RocksRaftStorage {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), std::io::Error> {
        let inner = self.inner.clone();
        blocking(move || {
            let inner = inner.lock();
            let last_applied =
                read_meta::<LogId>(&inner.storage, RaftMetaSlot::LastApplied).map_err(io_err)?;
            let last_membership =
                read_meta::<StoredMembership>(&inner.storage, RaftMetaSlot::LastMembership)
                    .map_err(io_err)?
                    .unwrap_or_default();
            Ok((last_applied, last_membership))
        })
        .await
    }

    #[tracing::instrument(level = "debug", skip_all, name = "raft_apply")]
    async fn apply<Strm>(&mut self, mut stream: Strm) -> Result<(), std::io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, std::io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut entries: Vec<Entry> = Vec::new();
        let mut responders: Vec<Option<ApplyResponder<TypeConfig>>> = Vec::new();
        while let Some(item) = stream.next().await {
            let (entry, responder) = item?;
            entries.push(entry);
            responders.push(responder);
        }
        let Some(last_index) = entries.last().map(|e| RaftLogIndex::from(e.log_id.index)) else {
            return Ok(());
        };

        let inner = self.inner.clone();
        let responses = blocking(move || {
            let _probe = metrics::raft_apply_probe();
            let inner = inner.lock();
            let mut responses = Vec::with_capacity(entries.len());
            let applied = inner.raft_state.snapshot();
            let mut next_generation = applied.generation;
            // The membership the *next* entry is validated against. Advances
            // with each accepted entry in this batch, so a batch containing
            // several membership steps is checked step by step.
            let mut next_replica = applied.replica.clone();
            // Tracked across the batch for the same reason as `next_replica`:
            // entry N is validated against entry N-1's state, not the stale
            // applied one.
            let mut next_cutoff = applied.manifest_state.hlc_cutoff;
            let mut staged: Vec<(zslg_consensus::ReplicatedRaftState, RaftGeneration)> = Vec::new();
            let mut last_applied: Option<LogId> = None;
            let mut last_membership: Option<StoredMembership> = None;
            for entry in &entries {
                last_applied = Some(entry.log_id);
                let response = match &entry.payload {
                    EntryPayload::Blank => RaftResponse::Applied,
                    EntryPayload::Normal(write) => {
                        let response = evaluate_fence(
                            next_generation,
                            &next_replica,
                            next_cutoff,
                            write,
                            RaftLogIndex::from(entry.log_id.index),
                        );
                        if matches!(response, RaftResponse::Applied) {
                            next_generation = RaftGeneration(entry.log_id.index);
                            next_replica = write.state.replica.clone();
                            next_cutoff = write.state.hlc_cutoff.or(next_cutoff);
                            staged.push((write.state.clone(), next_generation));
                        }
                        response
                    }
                    EntryPayload::Membership(m) => {
                        last_membership =
                            Some(StoredMembership::new(Some(entry.log_id), m.clone()));
                        RaftResponse::Applied
                    }
                };
                responses.push(response);
            }
            // One atomic meta batch (the WAL commit marker): last_applied and
            // any membership land together or not at all — the openraft apply
            // atomicity requirement — then the fsync fence.
            let cf = inner.storage.cf(RAFT_META_CF).map_err(io_err)?;
            let mut batch = Batch::new();
            if let Some(la) = &last_applied {
                put_meta(&mut batch, &cf, RaftMetaSlot::LastApplied, la).map_err(io_err)?;
            }
            if let Some(lm) = &last_membership {
                put_meta(&mut batch, &cf, RaftMetaSlot::LastMembership, lm).map_err(io_err)?;
            }
            inner.storage.write(batch).map_err(io_err)?;
            inner.storage.fence().map_err(io_err)?;
            // Still under the lock: openraft builds snapshots in a task of its
            // own, and one that saw the new `last_applied` with the old state
            // would name entries it lacks. A node restored from it never
            // replays them, and the fence then refuses every later entry.
            for (state, generation) in staged {
                inner
                    .raft_state
                    .apply_replicated(state, generation)
                    .map_err(io_err)?;
            }
            Ok(responses)
        })
        .await?;

        metrics::raft_applied_log_index(u64::from(last_index));
        for (response, responder) in responses.into_iter().zip(responders) {
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn try_create_snapshot_builder(&mut self, _force: bool) -> Option<Self::SnapshotBuilder> {
        Some(self.clone())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: Vec<u8>,
    ) -> Result<(), std::io::Error> {
        let meta = meta.clone();
        let inner = self.inner.clone();
        blocking(move || {
            let _probe = metrics::raft_install_snapshot_probe();
            let inner = inner.lock();
            let payload: SnapshotPayload =
                postcard::from_bytes(&snapshot).map_err(std::io::Error::other)?;

            // One atomic meta batch: applied + membership + blob land together.
            let cf = inner.storage.cf(RAFT_META_CF).map_err(io_err)?;
            let mut batch = Batch::new();
            // The slot holds a bare `LogId`, never an `Option` (an `Option`
            // would not read back as a `LogId`), so an empty snapshot clears it.
            match &payload.last_applied {
                Some(applied) => {
                    put_meta(&mut batch, &cf, RaftMetaSlot::LastApplied, applied)
                        .map_err(io_err)?;
                }
                None => batch.delete(&cf, encode_meta_key(RaftMetaSlot::LastApplied)),
            }
            put_meta(
                &mut batch,
                &cf,
                RaftMetaSlot::LastMembership,
                &payload.last_membership,
            )
            .map_err(io_err)?;
            let stored = StoredSnapshot {
                meta,
                data: snapshot,
            };
            put_meta(&mut batch, &cf, RaftMetaSlot::SnapshotBlob, &stored).map_err(io_err)?;
            inner.storage.write(batch).map_err(io_err)?;
            inner.storage.fence().map_err(io_err)?;
            // Under the lock for the same reason as in `apply`.
            let mut restored = (*payload.apply.snapshot()).clone();
            restored.generation = payload.generation;
            inner.raft_state.replace(restored);
            Ok(())
        })
        .await
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<FullSnapshot>, std::io::Error> {
        let inner = self.inner.clone();
        blocking(move || {
            let inner = inner.lock();
            let stored = read_meta::<StoredSnapshot>(&inner.storage, RaftMetaSlot::SnapshotBlob)
                .map_err(io_err)?;
            Ok(stored.map(|s| Snapshot {
                meta: s.meta,
                snapshot: s.data,
            }))
        })
        .await
    }
}
