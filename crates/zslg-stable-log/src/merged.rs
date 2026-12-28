//! The stable log kept in the local store's own rows, instead of a second
//! copy of every entry.
//!
//! The local store is keyed by `DataId`, which sorts by HLC; a snapshot is a
//! scan of the leader's local store in that order; and the stable index of an
//! entry is its rank in that order. So once a node's rows up to an HLC are
//! exactly the snapshots' entries, those rows *are* the stable log:
//!
//! ```text
//!   local_store_data   ... rows <= end_hlc | rows > end_hlc ...
//!                          the stable log    unstable
//!   stable_log         one small record per adopted range:
//!                      (first index, through HLC) -> (after HLC, count)
//! ```
//!
//! A range is adopted in one of two ways. When the manifest carries the
//! snapshots' digests and this node's rows in the range count and sum the
//! same, nothing is loaded and only the record is written. Otherwise the
//! snapshot is streamed and the rows are made equal to it: what it lacks is
//! deleted (writes that never converged), what it has is put.
//!
//! Nobody else may add a row in a range while it is adopted, or below it
//! afterwards. Writers read [`Merged::floor`] and write under
//! [`Merged::gate`] held shared, and write no row at or below the floor. An
//! adoption first raises the floor to the range's end, holding the gate
//! exclusively for just that — so every write that saw the old floor is in —
//! and then scans, records and syncs without holding anything. Raising the
//! floor before knowing whether the range will match is sound: the manifest's
//! watermark is committed, so a row at or below it that the snapshots lack
//! will never be stable.

use std::collections::HashSet;

use parking_lot::{Mutex as SyncMutex, RwLock};
use rocksdb_kit::{Batch, ColumnFamily, Storage};
use zslg_consensus::RaftManifestState;
use zslg_log::{Data, DataId, LogError, LogIndex, SnapshotEntry};
use zslg_time::Hlc;

use crate::key::{decode_key, encode_key, undecodable};
use crate::{Error, STABLE_LOG_CF};

/// The local store's data rows: `DataId` -> the bare blob.
pub(crate) const DATA_CF: ColumnFamily = ColumnFamily::new("local_store_data");

/// Where a run of stable entries starts: entry `start` is the first row above
/// `after`, and the ones that follow it follow it in the rows.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Checkpoint {
    pub(crate) start: LogIndex,
    pub(crate) after: Option<Hlc>,
}

pub(crate) struct Merged {
    pub(crate) gate: RwLock<()>,
    /// The stable end, or the end of the range being taken in.
    pub(crate) floor: SyncMutex<Option<Hlc>>,
    pub(crate) checkpoints: SyncMutex<Vec<Checkpoint>>,
    pub(crate) written: zslg_log::WrittenRows,
    /// Half the subscribers' queue depth: see [`adopt`].
    pub(crate) most_adopted_at_once: u64,
}

/// How many written rows are remembered: a few seconds of writes.
pub(crate) const WRITTEN_ROWS: usize = 262_144;

pub(crate) struct Loaded {
    pub(crate) checkpoints: Vec<Checkpoint>,
    pub(crate) end_index: Option<LogIndex>,
    pub(crate) end_hlc: Option<Hlc>,
}

fn storage_error(what: &str, e: impl std::fmt::Display) -> Error {
    Error::Log(LogError::Storage(format!("{what}: {e}")))
}

const RECORD_WIDTH: usize = 17;

fn encode_record(after: Option<Hlc>, count: u64) -> [u8; RECORD_WIDTH] {
    let mut v = [0u8; RECORD_WIDTH];
    v[0] = u8::from(after.is_some());
    v[1..9].copy_from_slice(&after.map_or(0, Hlc::raw).to_be_bytes());
    v[9..].copy_from_slice(&count.to_be_bytes());
    v
}

fn decode_record(v: &[u8]) -> Option<(Option<Hlc>, u64)> {
    let v: &[u8; RECORD_WIDTH] = v.try_into().ok()?;
    let after = u64::from_be_bytes(v[1..9].try_into().ok()?);
    let count = u64::from_be_bytes(v[9..].try_into().ok()?);
    Some(((v[0] != 0).then_some(Hlc(after)), count))
}

/// Read the adopted ranges back at open.
pub(crate) fn load(storage: &Storage) -> Result<Loaded, Error> {
    let cf = storage.cf(STABLE_LOG_CF)?;
    let mut it = storage.scan(&cf);
    it.seek_to_first();
    let mut loaded = Loaded {
        checkpoints: Vec::new(),
        end_index: None,
        end_hlc: None,
    };
    while let Some(key) = it.key() {
        let (start, through) = decode_key(key).ok_or_else(|| undecodable(key))?;
        let (after, count) = it
            .value()
            .and_then(decode_record)
            .ok_or_else(|| storage_error("merged stable log", "undecodable range record"))?;
        if let Some(last) = count.checked_sub(1) {
            loaded.checkpoints.push(Checkpoint { start, after });
            loaded.end_index = Some(LogIndex(start.raw().saturating_add(last)));
        }
        loaded.end_hlc = Some(through);
        it.next();
    }
    it.status()
        .map_err(|e| storage_error("rocksdb scan (merged stable log)", e))?;
    Ok(loaded)
}

/// Every row above `after` and, if given, at or below `through`, in order,
/// until `sink` returns `false`.
pub(crate) fn for_each_row(
    storage: &Storage,
    after: Option<Hlc>,
    through: Option<Hlc>,
    sink: &mut dyn FnMut(DataId, &[u8]) -> bool,
) -> Result<(), Error> {
    let cf = storage.cf(DATA_CF)?;
    let mut it = storage.scan(&cf);
    match after {
        None => it.seek_to_first(),
        Some(after) => {
            let Some(next) = after.raw().checked_add(1) else {
                return Ok(());
            };
            let mut from = [0u8; 32];
            from[..8].copy_from_slice(&next.to_be_bytes());
            it.seek(from);
        }
    }
    while let Some(key) = it.key() {
        let id: [u8; 32] = key
            .try_into()
            .map_err(|_| storage_error("local store data", "undecodable key"))?;
        let id = DataId(id);
        if through.is_some_and(|through| id.hlc() > through) {
            break;
        }
        let value = it
            .value()
            .ok_or_else(|| storage_error("local store data", "key with no value"))?;
        if !sink(id, value) {
            return Ok(());
        }
        it.next();
    }
    it.status()
        .map_err(|e| storage_error("rocksdb scan (local store data)", e))
}

/// A range whose rows already are its snapshots' entries.
pub(crate) struct Adopted {
    pub(crate) start: LogIndex,
    pub(crate) entries: Vec<Data>,
    pub(crate) through: Hlc,
}

/// What [`adopt`] found.
pub(crate) enum Adoption {
    /// The manifest holds nothing this log lacks.
    UpToDate,
    /// The rows above `end_hlc` through `through` are exactly the next
    /// snapshot this log lacks. Not yet recorded: see [`commit`].
    Matches(Adopted),
    /// They are not, or it cannot be told from the manifest: load the snapshots.
    Load,
}

/// Compare this node's rows with the first snapshot it lacks, by count and
/// digest. One snapshot at a time, and none of more than `most` entries: a
/// range is announced to subscribers in one burst, which their queues must
/// hold.
pub(crate) fn adopt(
    storage: &Storage,
    end_index: Option<LogIndex>,
    end_hlc: Option<Hlc>,
    manifest: &RaftManifestState,
    most: u64,
) -> Result<Adoption, Error> {
    let Some(target) = manifest.manifest_watermark else {
        return Ok(Adoption::UpToDate);
    };
    let mut lacking: Vec<_> = manifest
        .manifest
        .iter()
        .filter(|m| end_index.is_none_or(|end| m.end_index > end))
        .collect();
    lacking.sort_by_key(|m| m.start_index);
    if end_hlc.is_some_and(|end| target <= end) {
        return Ok(if lacking.is_empty() {
            Adoption::UpToDate
        } else {
            Adoption::Load
        });
    }

    let start = LogIndex::next_after(end_index);
    // Past the last snapshot there is only the watermark to reach, over rows
    // that must be none. A snapshot that is not the last one ends at its own
    // last entry: the next one starts above it.
    let (count, digest, through) = match lacking.as_slice() {
        [] => (0, 0, target),
        [meta, rest @ ..] => {
            if meta.start_index != start || meta.digest == 0 || meta.end_index < meta.start_index {
                return Ok(Adoption::Load);
            }
            let count = meta
                .end_index
                .raw()
                .saturating_sub(meta.start_index.raw())
                .saturating_add(1);
            let through = if rest.is_empty() {
                target
            } else {
                meta.end_hlc
            };
            (count, meta.digest, through)
        }
    };
    if count > most || end_hlc.is_some_and(|end| through <= end) {
        return Ok(Adoption::Load);
    }

    let mut entries = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
    let (mut seen, mut sum) = (0u64, 0u64);
    for_each_row(storage, end_hlc, Some(through), &mut |data_id, blob| {
        seen = seen.saturating_add(1);
        if seen > count {
            return false;
        }
        sum = sum.wrapping_add(data_id.digest());
        entries.push(Data {
            data_id,
            blob: bytes::Bytes::copy_from_slice(blob),
        });
        true
    })?;
    if seen != count || sum != digest {
        return Ok(Adoption::Load);
    }
    Ok(Adoption::Matches(Adopted {
        start,
        entries,
        through,
    }))
}

/// Record that the rows above `after` through `through` are the `count`
/// stable entries from `start`. Durable on return.
pub(crate) fn commit(
    storage: &Storage,
    mut batch: Batch,
    start: LogIndex,
    after: Option<Hlc>,
    through: Hlc,
    count: u64,
) -> Result<(), Error> {
    let cf = storage.cf(STABLE_LOG_CF)?;
    batch.put(&cf, encode_key(start, through), encode_record(after, count));
    drop(cf);
    storage.write(batch)?;
    storage.fence()?;
    Ok(())
}

/// Make the rows above `after` through the chunk's last HLC exactly the
/// chunk's entries, and record them. The chunk must hold every snapshot
/// entry in that HLC range.
pub(crate) fn load_chunk(
    storage: &Storage,
    after: Option<Hlc>,
    chunk: &[SnapshotEntry],
) -> Result<Option<Hlc>, Error> {
    let (Some(first), Some(last)) = (chunk.first(), chunk.last()) else {
        return Ok(None);
    };
    let through = last.data.data_id.hlc();
    let wanted: HashSet<DataId> = chunk.iter().map(|e| e.data.data_id).collect();
    let mut held: HashSet<DataId> = HashSet::new();
    let mut batch = Batch::new();
    {
        let cf = storage.cf(DATA_CF)?;
        for_each_row(storage, after, Some(through), &mut |data_id, _| {
            if wanted.contains(&data_id) {
                held.insert(data_id);
            } else {
                batch.delete(&cf, data_id.0);
            }
            true
        })?;
        for entry in chunk {
            if !held.contains(&entry.data.data_id) {
                batch.put(&cf, entry.data.data_id.0, &entry.data.blob);
            }
        }
    }
    let count = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
    commit(storage, batch, first.global_index, after, through, count)?;
    Ok(Some(through))
}

/// Delete every row above `after` through `through`: the snapshots hold
/// nothing there. Recorded as an empty range ending at `through`.
pub(crate) fn clear(
    storage: &Storage,
    next: LogIndex,
    after: Option<Hlc>,
    through: Hlc,
) -> Result<(), Error> {
    let mut batch = Batch::new();
    {
        let cf = storage.cf(DATA_CF)?;
        for_each_row(storage, after, Some(through), &mut |data_id, _| {
            batch.delete(&cf, data_id.0);
            true
        })?;
    }
    commit(storage, batch, next, after, through, 0)
}

/// How many ranges this process adopted without loading, and how many chunks
/// it loaded. For measurement.
static ADOPTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static LOADED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// `(ranges adopted without loading, chunks loaded)` in this process.
#[must_use]
pub fn merged_counts() -> (u64, u64) {
    use std::sync::atomic::Ordering::Relaxed;
    (ADOPTED.load(Relaxed), LOADED.load(Relaxed))
}

/// Entries per loaded chunk, at least: a chunk runs to the end of its last
/// HLC, because the next one starts above it.
const LOAD_CHUNK: usize = 4096;

/// The log's state, as a blocking task needs it.
pub(crate) struct Shared {
    pub(crate) storage: std::sync::Arc<Storage>,
    pub(crate) end_index: std::sync::Arc<SyncMutex<Option<LogIndex>>>,
    pub(crate) end_hlc: std::sync::Arc<SyncMutex<Option<Hlc>>>,
    pub(crate) frontier_hlc: std::sync::Arc<SyncMutex<Option<Hlc>>>,
    pub(crate) events: std::sync::Arc<crossbeam_combinators::Fanout<zslg_log::StableLogEvent>>,
    pub(crate) watermark: std::sync::Arc<crossbeam_combinators::LevelSetter<Option<Hlc>>>,
    pub(crate) merged: std::sync::Arc<Merged>,
}

impl Shared {
    /// From now on, no writer adds a row at or below `to`; on return, none
    /// is still about to.
    fn raise_floor(&self, to: Hlc) {
        let _gate = self.merged.gate.write();
        let mut floor = self.merged.floor.lock();
        if floor.is_none_or(|floor| to > floor) {
            *floor = Some(to);
        }
    }

    /// After a commit: move the log's end and tell the subscribers.
    fn advance(&self, start: LogIndex, after: Option<Hlc>, entries: Vec<Data>, through: Hlc) {
        if let Some(last) = entries.len().checked_sub(1) {
            self.merged
                .checkpoints
                .lock()
                .push(Checkpoint { start, after });
            let end = LogIndex(
                start
                    .raw()
                    .saturating_add(u64::try_from(last).unwrap_or(u64::MAX)),
            );
            *self.end_index.lock() = Some(end);
            zslg_log::metrics::log_index_frontier(zslg_log::metrics::LogType::Stable, end.raw());
            zslg_log::metrics::log_writes(zslg_log::metrics::LogType::Stable, entries.len());
        }
        *self.frontier_hlc.lock() = Some(through);
        let mut index = start;
        for data in entries {
            let _ = self
                .events
                .publish(zslg_log::StableLogEvent::Appended { index, data });
            index = LogIndex(index.raw().saturating_add(1));
        }
        let advanced = {
            let mut end_hlc = self.end_hlc.lock();
            let advanced = end_hlc.is_none_or(|prev| through > prev);
            if advanced {
                *end_hlc = Some(through);
            }
            advanced
        };
        if advanced {
            let _ = self
                .events
                .publish(zslg_log::StableLogEvent::Watermark(through));
            self.watermark.set(Some(through));
            crate::metrics::stable_log_end_hlc_physical_ms(through);
            crate::metrics::stable_log_end_advanced();
        }
    }

    /// Adopt what the manifest holds if this node's rows already are it.
    /// `false`: the snapshots have to be loaded.
    pub(crate) fn adopt(&self, manifest: &RaftManifestState) -> Result<bool, Error> {
        if let Some(target) = manifest.manifest_watermark {
            self.raise_floor(target);
        }
        loop {
            let (end_index, end_hlc) = (*self.end_index.lock(), *self.end_hlc.lock());
            let most = self.merged.most_adopted_at_once;
            match adopt(&self.storage, end_index, end_hlc, manifest, most)? {
                Adoption::UpToDate => return Ok(true),
                Adoption::Load => return Ok(false),
                Adoption::Matches(adopted) => {
                    let count = u64::try_from(adopted.entries.len()).unwrap_or(u64::MAX);
                    commit(
                        &self.storage,
                        Batch::new(),
                        adopted.start,
                        end_hlc,
                        adopted.through,
                        count,
                    )?;
                    ADOPTED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    self.advance(adopted.start, end_hlc, adopted.entries, adopted.through);
                }
            }
        }
    }

    /// Load a stream of snapshot entries, chunk by chunk.
    pub(crate) fn load(
        &self,
        mut rx: crossbeam_combinators::OrderedChannel<
            Result<SnapshotEntry, Error>,
            crossbeam_combinators::Contiguous<LogIndex>,
            crossbeam_combinators::Finite,
        >,
    ) -> Result<usize, Error> {
        let mut chunk: Vec<SnapshotEntry> = Vec::new();
        let mut total = 0usize;
        loop {
            let batch = match rx.ready_batch(crate::appender::STABLE_LOAD_BATCH) {
                Ok(batch) => batch,
                Err(crossbeam_combinators::End::Complete) => {
                    total = total.saturating_add(self.flush(&mut chunk)?);
                    return Ok(total);
                }
                Err(crossbeam_combinators::End::Aborted { reason }) => {
                    return Err(Error::Log(LogError::StreamTruncated {
                        what: reason.label().to_owned(),
                    }));
                }
            };
            for entry in batch {
                let entry = entry?;
                let hlc = entry.data.data_id.hlc();
                if chunk.len() >= LOAD_CHUNK
                    && chunk.last().is_some_and(|l| l.data.data_id.hlc() != hlc)
                {
                    total = total.saturating_add(self.flush(&mut chunk)?);
                }
                chunk.push(entry);
            }
        }
    }

    fn flush(&self, chunk: &mut Vec<SnapshotEntry>) -> Result<usize, Error> {
        let Some(first) = chunk.first() else {
            return Ok(0);
        };
        let after = *self.end_hlc.lock();
        let first_hlc = first.data.data_id.hlc();
        if after.is_some_and(|after| first_hlc <= after) {
            return Err(Error::Log(LogError::StableLogGap(format!(
                "snapshot entry at {first_hlc:?} is not above the stable end {after:?}"
            ))));
        }
        let start = first.global_index;
        if let Some(last) = chunk.last() {
            self.raise_floor(last.data.data_id.hlc());
        }
        let Some(through) = load_chunk(&self.storage, after, chunk)? else {
            return Ok(0);
        };
        LOADED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let n = chunk.len();
        let entries = chunk.drain(..).map(|e| e.data).collect();
        self.advance(start, after, entries, through);
        Ok(n)
    }

    /// The manifest's watermark is past the last snapshot entry: nothing
    /// stable lies in between, so what this node holds there goes.
    pub(crate) fn settle(&self, through: Hlc) -> Result<(), Error> {
        let after = *self.end_hlc.lock();
        if after.is_some_and(|after| through <= after) {
            return Ok(());
        }
        self.raise_floor(through);
        let next = LogIndex::next_after(*self.end_index.lock());
        clear(&self.storage, next, after, through)?;
        self.advance(next, after, Vec::new(), through);
        Ok(())
    }

    /// Entries `from..=until` in order, until `sink` returns `false`.
    pub(crate) fn range(
        &self,
        from: LogIndex,
        until: LogIndex,
        sink: &mut dyn FnMut(LogIndex, Data) -> bool,
    ) -> Result<(), Error> {
        let through = *self.end_hlc.lock();
        let checkpoint = {
            let checkpoints = self.merged.checkpoints.lock();
            let at = checkpoints.partition_point(|c| c.start <= from);
            match at.checked_sub(1).and_then(|i| checkpoints.get(i)) {
                Some(checkpoint) => *checkpoint,
                None => return Ok(()),
            }
        };
        let mut index = checkpoint.start;
        for_each_row(
            &self.storage,
            checkpoint.after,
            through,
            &mut |data_id, blob| {
                let this = index;
                index = LogIndex(index.raw().saturating_add(1));
                if this < from {
                    return true;
                }
                if this > until {
                    return false;
                }
                sink(
                    this,
                    Data {
                        data_id,
                        blob: bytes::Bytes::copy_from_slice(blob),
                    },
                )
            },
        )
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code"
)]
mod tests {
    use std::sync::Arc;

    use bytesize::ByteSize;
    use crossbeam_combinators::Channel;
    use rocksdb_kit::{CfSpec, StorageConfig};
    use zslg_log::StableLogSnapshot;
    use zslg_log_fake::make_data;
    use zslg_snapshot::{SnapshotId, SnapshotMetadata};

    use super::*;
    use crate::StableLog;

    fn storage(root: &std::path::Path) -> Arc<Storage> {
        let cfs = [STABLE_LOG_CF, DATA_CF].map(|cf| CfSpec {
            cf,
            compress: false,
        });
        Storage::open(root, StorageConfig::new(ByteSize::from_mib(64)), &cfs).unwrap()
    }

    async fn open(storage: &Arc<Storage>) -> StableLog {
        StableLog::open_sized(Arc::clone(storage), bytesize::nonzero(1024), true)
            .await
            .unwrap()
    }

    fn put_rows(storage: &Storage, rows: &[Data]) {
        let cf = storage.cf(DATA_CF).unwrap();
        let mut batch = Batch::new();
        for row in rows {
            batch.put(&cf, row.data_id.0, &row.blob);
        }
        drop(cf);
        storage.write(batch).unwrap();
    }

    fn rows(storage: &Storage) -> Vec<DataId> {
        let mut ids = Vec::new();
        for_each_row(storage, None, None, &mut |id, _| {
            ids.push(id);
            true
        })
        .unwrap();
        ids
    }

    /// The manifest after one snapshot of `entries`, first index `start`.
    fn manifest(start: u64, entries: &[Data], watermark: u64, digest: bool) -> RaftManifestState {
        let end = LogIndex(start + u64::try_from(entries.len()).unwrap() - 1);
        let sum = entries
            .iter()
            .fold(0u64, |sum, d| sum.wrapping_add(d.data_id.digest()));
        RaftManifestState {
            manifest: vec![SnapshotMetadata {
                start_hlc: entries.first().unwrap().data_id.hlc(),
                end_hlc: entries.last().unwrap().data_id.hlc(),
                start_index: LogIndex(start),
                end_index: end,
                snapshot_id: SnapshotId::closed(LogIndex(start), end),
                digest: if digest { sum } else { 0 },
            }],
            manifest_watermark: Some(Hlc(watermark)),
            hlc_cutoff: None,
        }
    }

    fn stream(
        start: u64,
        entries: &[Data],
    ) -> Channel<Result<SnapshotEntry, zslg_log::Error>, crossbeam_combinators::Finite> {
        Channel::from_vec(
            entries
                .iter()
                .zip(start..)
                .map(|(data, index)| {
                    Ok(SnapshotEntry {
                        global_index: LogIndex(index),
                        data: data.clone(),
                    })
                })
                .collect(),
        )
    }

    async fn read(log: &StableLog, after: Option<u64>, until: u64) -> Vec<(u64, DataId)> {
        let mut out = Vec::new();
        let mut range = log.range(after.map(LogIndex), LogIndex(until));
        while let Ok(item) = tokio::task::block_in_place(|| range.recv()) {
            let (index, data) = item.unwrap();
            out.push((index.raw(), data.data_id));
        }
        out
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rows_that_are_the_snapshot_are_adopted_without_loading_it() {
        let dir = tempfile::tempdir().unwrap();
        let storage = storage(dir.path());
        let snapshot = [
            make_data(1, 100, b"a"),
            make_data(2, 200, b"b"),
            make_data(3, 300, b"c"),
        ];
        let unstable = make_data(4, 400, b"d");
        put_rows(&storage, &snapshot);
        put_rows(&storage, std::slice::from_ref(&unstable));
        let log = open(&storage).await;

        let adopted = log
            .adopt_manifest(&manifest(0, &snapshot, 350, true))
            .await
            .unwrap();

        assert!(adopted, "count and digest match: nothing to load");
        assert_eq!(log.end_index(), Some(LogIndex(2)));
        assert_eq!(log.end_hlc(), Some(Hlc(350)));
        let ids: Vec<_> = snapshot.iter().map(|d| d.data_id).zip(0u64..).collect();
        let got = read(&log, None, 2).await;
        assert_eq!(
            got,
            ids.iter().map(|(id, i)| (*i, *id)).collect::<Vec<_>>(),
            "the rows read back as the stable entries, by rank"
        );
        assert_eq!(rows(&storage).len(), 4, "the row above the watermark stays");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rows_that_differ_are_made_the_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let storage = storage(dir.path());
        let snapshot = [
            make_data(1, 100, b"a"),
            make_data(2, 200, b"b"),
            make_data(3, 300, b"c"),
        ];
        // This node holds a write that never converged, lacks one that did,
        // holds one between the last entry and the watermark, and one above.
        let never_converged = make_data(9, 150, b"x");
        let after_the_last = make_data(8, 320, b"y");
        let unstable = make_data(4, 400, b"d");
        put_rows(
            &storage,
            &[
                snapshot[0].clone(),
                never_converged.clone(),
                snapshot[2].clone(),
                after_the_last.clone(),
                unstable.clone(),
            ],
        );
        let log = open(&storage).await;
        let state = manifest(0, &snapshot, 350, true);

        assert!(
            !log.adopt_manifest(&state).await.unwrap(),
            "the same count but other ids must not pass for the snapshot"
        );
        assert_eq!(log.end_index(), None, "a refused adoption changes nothing");

        log.append(stream(0, &snapshot)).await.unwrap();
        log.record_end_hlc(Hlc(350)).await.unwrap();

        let mut expected: Vec<DataId> = snapshot.iter().map(|d| d.data_id).collect();
        expected.push(unstable.data_id);
        assert_eq!(
            rows(&storage),
            expected,
            "what the snapshot lacks is gone, what it has is there, the rest untouched"
        );
        assert_eq!(log.end_index(), Some(LogIndex(2)));
        assert_eq!(log.end_hlc(), Some(Hlc(350)));
        assert_eq!(read(&log, Some(0), 2).await.len(), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn as_many_rows_but_other_ids_are_not_the_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let storage = storage(dir.path());
        let snapshot = [
            make_data(1, 100, b"a"),
            make_data(2, 200, b"b"),
            make_data(3, 300, b"c"),
        ];
        put_rows(
            &storage,
            &[
                snapshot[0].clone(),
                make_data(9, 200, b"b"),
                snapshot[2].clone(),
            ],
        );
        let log = open(&storage).await;
        assert!(
            !log.adopt_manifest(&manifest(0, &snapshot, 350, true))
                .await
                .unwrap(),
            "three rows, one of them another write at the same time: the digest tells"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_too_large_to_announce_at_once_is_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let storage = storage(dir.path());
        let snapshot = [
            make_data(1, 100, b"a"),
            make_data(2, 200, b"b"),
            make_data(3, 300, b"c"),
        ];
        put_rows(&storage, &snapshot);
        // Subscribers queue four events, so two entries at most are adopted.
        let log = StableLog::open_sized(Arc::clone(&storage), bytesize::nonzero(4), true)
            .await
            .unwrap();
        let state = manifest(0, &snapshot, 350, true);
        assert!(!log.adopt_manifest(&state).await.unwrap());
        log.append(stream(0, &snapshot)).await.unwrap();
        log.record_end_hlc(Hlc(350)).await.unwrap();
        assert_eq!(log.end_index(), Some(LogIndex(2)));
        assert_eq!(rows(&storage).len(), 3);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn snapshots_are_adopted_one_by_one_up_to_the_first_that_differs() {
        let dir = tempfile::tempdir().unwrap();
        let storage = storage(dir.path());
        let first = [make_data(1, 100, b"a"), make_data(2, 200, b"b")];
        let second = [make_data(3, 300, b"c"), make_data(4, 400, b"d")];
        put_rows(&storage, &first);
        put_rows(&storage, &second[..1]);
        let log = open(&storage).await;
        let mut state = manifest(0, &first, 450, true);
        state
            .manifest
            .extend(manifest(2, &second, 450, true).manifest);

        assert!(
            !log.adopt_manifest(&state).await.unwrap(),
            "the second snapshot has an entry this node lacks"
        );
        assert_eq!(log.end_index(), Some(LogIndex(1)), "the first is adopted");
        assert_eq!(log.end_hlc(), Some(Hlc(200)));

        log.append(stream(2, &second)).await.unwrap();
        log.record_end_hlc(Hlc(450)).await.unwrap();
        assert_eq!(log.end_index(), Some(LogIndex(3)));
        assert_eq!(read(&log, None, 3).await.len(), 4);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_snapshot_without_a_digest_is_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let storage = storage(dir.path());
        let snapshot = [make_data(1, 100, b"a")];
        put_rows(&storage, &snapshot);
        let log = open(&storage).await;
        assert!(
            !log.adopt_manifest(&manifest(0, &snapshot, 150, false))
                .await
                .unwrap()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ranges_and_indexes_survive_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let storage = storage(dir.path());
        let first = [make_data(1, 100, b"a"), make_data(2, 200, b"b")];
        let second = [make_data(3, 300, b"c"), make_data(4, 400, b"d")];
        put_rows(&storage, &first);
        put_rows(&storage, &second);
        {
            let log = open(&storage).await;
            assert!(
                log.adopt_manifest(&manifest(0, &first, 250, true))
                    .await
                    .unwrap()
            );
        }
        let log = open(&storage).await;
        assert_eq!(log.end_index(), Some(LogIndex(1)));
        assert_eq!(log.end_hlc(), Some(Hlc(250)));
        let mut state = manifest(0, &first, 450, true);
        state
            .manifest
            .extend(manifest(2, &second, 450, true).manifest);
        assert!(log.adopt_manifest(&state).await.unwrap());

        let got = read(&log, Some(0), 3).await;
        assert_eq!(
            got,
            vec![
                (1, first[1].data_id),
                (2, second[0].data_id),
                (3, second[1].data_id)
            ],
            "a read from the middle of one range runs on into the next"
        );
    }
}
