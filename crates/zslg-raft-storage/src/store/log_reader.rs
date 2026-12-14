//! `RaftLogReader`: reading entries and the vote back out of the raft log.

use crate::metrics::{self};
use raft_kit::OptionalSend;
use raft_kit::RaftLogReader;
use std::fmt::Debug;
use std::ops::RangeBounds;
use zslg_log::LogError;
use zslg_log::ToCodec;
use zslg_raft::TypeConfig;

use super::{
    Entry, RaftMetaSlot, RocksRaftStorage, Vote, blocking, bounds_to_pair, for_each_log_entry,
    io_err, read_meta,
};
// SUPER

impl RaftLogReader<TypeConfig> for RocksRaftStorage {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, std::io::Error> {
        let inner = self.inner.clone();
        let (lo, hi) = bounds_to_pair(&range);
        blocking(move || {
            let inner = inner.lock();
            let mut out = Vec::new();
            for_each_log_entry(&inner.storage, lo, Some(hi), &mut |_index, payload| {
                out.push(postcard::from_bytes::<Entry>(payload).to_codec("decode raft entry")?);
                Ok(true)
            })
            .map_err(io_err)?;
            // A non-empty request that yielded nothing means the whole range
            // sat below the purge floor (retired records are dropped on
            // read) — legal here, so counted, not failed; it is an error in
            // `limited_get_log_entries` (header).
            if out.is_empty() && lo < hi {
                metrics::raft_log_read_empty_range();
            }
            Ok(out)
        })
        .await
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, std::io::Error> {
        let inner = self.inner.clone();
        blocking(move || {
            let inner = inner.lock();
            read_meta::<Vote>(&inner.storage, RaftMetaSlot::Vote).map_err(io_err)
        })
        .await
    }

    /// Upholds the contract `try_get_log_entries` cannot: a non-empty range
    /// must never answer empty. An empty answer would make replication retry
    /// the same range every 10 ms without ever reaching a snapshot, so a
    /// wholly-purged range is refused: that ends the replication session,
    /// which re-plans against the new purge floor. A partially-purged range
    /// stays a short read — openraft tolerates `logs.len() <= end - start`.
    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> Result<Vec<Entry>, std::io::Error> {
        let entries = self.try_get_log_entries(start..end).await?;
        if entries.is_empty() && start < end {
            // The counter was already incremented by `try_get_log_entries`.
            tracing::warn!(
                log_index = start,
                end,
                "raft log: replication asked for [{start}, {end}), which is \
                 entirely below the purge floor — the logs were already purged \
                 and snapshotted. Refusing the read; replication re-plans \
                 against the new purge floor. If this is frequent, the \
                 follower is falling behind faster than \
                 max_in_snapshot_log_to_keep covers.",
            );
            return Err(io_err(crate::Error::Log(LogError::Storage(format!(
                "raft log range [{start}, {end}) is entirely purged"
            )))));
        }
        Ok(entries)
    }
}
