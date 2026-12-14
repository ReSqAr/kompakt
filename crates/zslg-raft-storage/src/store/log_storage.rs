//! `RaftLogStorage`: the log's write side — vote, append, truncate, purge.
//!
//! Every mutation is one atomic RocksDB batch followed by the fsync fence, so
//! a method that returns `Ok` is durable. `append` therefore completes the
//! openraft flush callback before it returns, which the trait allows: there is
//! no background flusher to reason about, at the design target of ≤100 writes/s.

use crate::metrics::{self};
use raft_kit::IOFlushed;
use raft_kit::LogState;
use raft_kit::OptionalSend;
use raft_kit::RaftLogStorage;
use rocksdb_kit::Batch;
use zslg_consensus::RaftLogIndex;
use zslg_log::metrics::LogType;
use zslg_raft::TypeConfig;

use super::{
    Entry, LOG_KEY_WIDTH, LOG_PRIMARY_WIDTH, LogId, RAFT_LOG_CF, RAFT_META_CF, RaftMetaSlot,
    RocksRaftStorage, Vote, blocking, encode_log_key, encode_log_primary, for_each_log_entry,
    io_err, newest_live_entry, put_meta, read_meta, write_meta_durable,
};
// SUPER

impl RaftLogStorage<TypeConfig> for RocksRaftStorage {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, std::io::Error> {
        let inner = self.inner.clone();
        blocking(move || {
            let inner = inner.lock();
            let last_purged_log_id =
                read_meta::<LogId>(&inner.storage, RaftMetaSlot::LastPurged).map_err(io_err)?;
            let floor = last_purged_log_id
                .as_ref()
                .map(|id| RaftLogIndex::from(id.index));
            // The newest *stored* key may sit in the purged zone, so the newest
            // live entry needs the backwards walk in `newest_live_entry`.
            let last_log_id = newest_live_entry(&inner.storage, floor).map_err(io_err)?;
            let last_log_id = last_log_id.or_else(|| last_purged_log_id.clone());
            Ok(LogState {
                last_purged_log_id,
                last_log_id,
            })
        })
        .await
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        Self {
            inner: self.inner.clone(),
        }
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), std::io::Error> {
        let vote = vote.clone();
        let inner = self.inner.clone();
        blocking(move || {
            let inner = inner.lock();
            write_meta_durable(&inner.storage, RaftMetaSlot::Vote, &vote).map_err(io_err)
        })
        .await
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), std::io::Error>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let inner = self.inner.clone();
        let entries: Vec<Entry> = entries.into_iter().collect();
        let written = blocking(move || {
            let _probe = metrics::raft_log_append_probe();
            let inner = inner.lock();
            let cf = inner.storage.cf(RAFT_LOG_CF).map_err(io_err)?;
            let mut batch = Batch::new();
            for entry in &entries {
                let idx = RaftLogIndex::from(entry.log_id.index);
                let bytes = postcard::to_allocvec(entry).map_err(io_err)?;
                batch.put(&cf, encode_log_key(idx, idx), &bytes);
            }
            // One atomic batch + fsync — the ACK fence. A re-append over a
            // truncated suffix overwrites the same key.
            inner.storage.write(batch).map_err(io_err)?;
            inner.storage.fence().map_err(io_err)
        })
        .await;
        match written {
            Ok(()) => {
                callback.io_completed(Ok(()));
                Ok(())
            }
            Err(e) => {
                callback.io_completed(Err(std::io::Error::new(e.kind(), e.to_string())));
                Err(e)
            }
        }
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), std::io::Error> {
        let inner = self.inner.clone();
        blocking(move || {
            let inner = inner.lock();
            // First index to delete: everything strictly after `last_log_id`,
            // or the whole log for `None`.
            let first_victim = match &last_log_id {
                Some(id) => RaftLogIndex::from(id.index).next(),
                None => RaftLogIndex::ZERO,
            };
            // The scan skips the purged zone and already-deleted entries, so
            // this is idempotent. Bounded by the divergent suffix — a few
            // entries at a leader change. Collected first because the batch
            // that deletes them must not be built while the iterator holds its
            // blocks.
            let mut victims: Vec<RaftLogIndex> = Vec::new();
            for_each_log_entry(&inner.storage, first_victim, None, &mut |idx, _payload| {
                victims.push(idx);
                Ok(true)
            })
            .map_err(io_err)?;
            if victims.is_empty() {
                return Ok(());
            }
            let cf = inner.storage.cf(RAFT_LOG_CF).map_err(io_err)?;
            let mut batch = Batch::new();
            for idx in victims {
                batch.delete(&cf, encode_log_key(idx, idx));
            }
            inner.storage.write(batch).map_err(io_err)?;
            inner.storage.fence().map_err(io_err)
        })
        .await
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), std::io::Error> {
        let inner = self.inner.clone();
        blocking(move || {
            let inner = inner.lock();
            let current =
                read_meta::<LogId>(&inner.storage, RaftMetaSlot::LastPurged).map_err(io_err)?;
            // One batch across two column families: `set_atomic_flush(true)`
            // makes a cross-CF WriteBatch all-or-nothing through recovery
            // (CLAUDE.md §8), so there is no ordering to reason about — the
            // meta floor and the deletion of everything below it land together
            // or not at all.
            //
            // Guarded on monotonicity: openraft should not call this backwards,
            // and a lowered floor would be a floor regression rather than a
            // no-op.
            if current.as_ref().is_none_or(|p| *p < log_id) {
                let meta_cf = inner.storage.cf(RAFT_META_CF).map_err(io_err)?;
                let log_cf = inner.storage.cf(RAFT_LOG_CF).map_err(io_err)?;
                let mut batch = Batch::new();
                put_meta(&mut batch, &meta_cf, RaftMetaSlot::LastPurged, &log_id)
                    .map_err(io_err)?;
                let purge_upto = RaftLogIndex::from(log_id.index);
                // `rank == index`, so retirement is the prefix [0, purge_upto].
                // The 8-byte primary of purge_upto+1 sorts after every 16-byte
                // key beginning with purge_upto and before (n ‖ n) — exactly
                // the exclusive upper bound. Exhausting the index space is
                // unreachable (2^64 raft entries); on that impossible input
                // there is nothing above the floor to keep, so an all-0xFF key
                // longer than any real one covers the family.
                let end: Vec<u8> = match purge_upto.checked_next() {
                    Some(next) => encode_log_primary(next).to_vec(),
                    None => vec![0xFFu8; LOG_KEY_WIDTH.saturating_add(1)],
                };
                batch.delete_range(&log_cf, &[0u8; LOG_PRIMARY_WIDTH][..], &end[..]);
                inner.storage.write(batch).map_err(io_err)?;
                inner.storage.fence().map_err(io_err)?;
            }
            // The purge span is dense (indices gapless above the previous
            // floor), so the count is pure arithmetic.
            let prev_floor = current
                .as_ref()
                .map_or(RaftLogIndex::ZERO, |p| RaftLogIndex::from(p.index).next());
            let purged = RaftLogIndex::from(log_id.index)
                .next()
                .raw()
                .saturating_sub(prev_floor.raw());
            zslg_log::metrics::purged_entries(
                LogType::Raft,
                usize::try_from(purged).unwrap_or(usize::MAX),
            );
            Ok(())
        })
        .await
    }
}
