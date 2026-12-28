//! What a node keeps on disk, in three column families of one RocksDB:
//!
//! ```text
//!   kmpk_log     view ‖ origin ‖ seq   ─▶  hlc ‖ payload     the streams
//!   kmpk_stable  index                 ─▶  view ‖ origin ‖ seq
//!   kmpk_meta    "v" ‖ view no         ─▶  the view
//!                "voting", "cursor"    ─▶  view-change state, stable cursor
//! ```
//!
//! Entries are stored once, in `kmpk_log`, under the key they arrive with.
//! The stable order is an index over them, not a second copy: `kmpk_stable`
//! maps a position in the order to the entry that holds it.
//!
//! Writes go to RocksDB's write-ahead log without waiting for the disk;
//! [`Store::sync`] makes everything written so far durable in one fsync.
//! That split is the group commit: the node keeps working while a sync runs,
//! and the next sync covers whatever arrived meanwhile.

#![forbid(unsafe_code)]

#[cfg(test)]
use tempfile as _;

use bytes::Bytes;
use bytesize::ByteSize;
use kmpk_node::{LogRead, Persisted, StoreOp};
use kmpk_types::{Ballot, Cursor, Entry, Hlc, NodeId, Position, StreamId, View, ViewNo};
use rocksdb_kit::{Batch, CfSpec, ColumnFamily, Storage, StorageConfig, StorageError};
use std::io::IoSlice;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const LOG: ColumnFamily = ColumnFamily::new("kmpk_log");
const STABLE: ColumnFamily = ColumnFamily::new("kmpk_stable");
const META: ColumnFamily = ColumnFamily::new("kmpk_meta");

/// The column families a [`Store`] needs. A host that keeps more in the same
/// database opens it with these and its own.
pub const FAMILIES: [CfSpec; 3] = [
    CfSpec {
        cf: LOG,
        compress: false,
    },
    CfSpec {
        cf: STABLE,
        compress: false,
    },
    CfSpec {
        cf: META,
        compress: false,
    },
];

const VOTING: &[u8] = b"voting";
const CURSOR: &[u8] = b"cursor";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("stored {what} does not decode: {source}")]
    Decode {
        what: &'static str,
        source: postcard::Error,
    },
    #[error("stored {what} has the wrong length")]
    Malformed { what: &'static str },
}

type Voting = (Option<Ballot>, Option<(Ballot, View)>);

fn log_key(stream: StreamId, seq: u64) -> [u8; 20] {
    let mut key = [0u8; 20];
    key[..8].copy_from_slice(&stream.view.0.to_be_bytes());
    key[8..12].copy_from_slice(&stream.origin.0.to_be_bytes());
    key[12..].copy_from_slice(&seq.to_be_bytes());
    key
}

fn parse_log_key(key: &[u8]) -> Option<(StreamId, u64)> {
    let key: &[u8; 20] = key.try_into().ok()?;
    let stream = StreamId {
        view: ViewNo(u64::from_be_bytes(key[..8].try_into().ok()?)),
        origin: NodeId(u32::from_be_bytes(key[8..12].try_into().ok()?)),
    };
    Some((stream, u64::from_be_bytes(key[12..].try_into().ok()?)))
}

fn view_key(no: ViewNo) -> [u8; 9] {
    let mut key = [b'v'; 9];
    key[1..].copy_from_slice(&no.0.to_be_bytes());
    key
}

fn parse_entry(value: &[u8]) -> Option<Entry> {
    let (hlc, payload) = value.split_first_chunk::<8>()?;
    Some(Entry {
        hlc: Hlc(u64::from_be_bytes(*hlc)),
        payload: Bytes::copy_from_slice(payload),
    })
}

fn decode<'a, T: serde::Deserialize<'a>>(what: &'static str, bytes: &'a [u8]) -> Result<T, Error> {
    postcard::from_bytes(bytes).map_err(|source| Error::Decode { what, source })
}

fn encode<T: serde::Serialize>(what: &'static str, value: &T) -> Result<Vec<u8>, Error> {
    postcard::to_stdvec(value).map_err(|source| Error::Decode { what, source })
}

/// One entry of the stable order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StableRecord {
    /// Its place in the order, counted from 1.
    pub index: u64,
    pub at: Position,
    pub payload: Bytes,
}

#[derive(Clone)]
pub struct Store {
    db: Arc<Storage>,
    /// A read failed. The node cannot be told (its reads do not fail), so
    /// whoever drives it looks here and stops it.
    failed: Arc<AtomicBool>,
}

/// Writes that go to disk together.
pub struct Writes {
    batch: Batch,
    store: Store,
}

impl Store {
    /// Open a database that holds nothing but this store.
    pub fn open(path: &Path, memory: ByteSize) -> Result<Self, Error> {
        let db = Storage::open(path, StorageConfig::new(memory), &FAMILIES)?;
        Ok(Self::in_storage(db))
    }

    /// A store in a database opened with [`FAMILIES`] among its families.
    #[must_use]
    pub fn in_storage(db: Arc<Storage>) -> Self {
        Self {
            db,
            failed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Whether a read has failed since the store was opened.
    #[must_use]
    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn writes(&self) -> Writes {
        Writes {
            batch: Batch::new(),
            store: self.clone(),
        }
    }

    /// Make everything written so far durable.
    pub fn sync(&self) -> Result<(), Error> {
        Ok(self.db.fence()?)
    }

    /// What the node finds on its disk when it starts.
    pub fn persisted(&self) -> Result<Persisted, Error> {
        let meta = self.db.cf(META)?;
        let log = self.db.cf(LOG)?;
        let mut persisted = Persisted::default();

        let mut scan = self.db.scan(&meta);
        scan.seek(b"v");
        while let (Some(key), Some(value)) = (scan.key(), scan.value()) {
            if key.len() != 9 || key.first() != Some(&b'v') {
                break;
            }
            persisted.views.push(decode("view", value)?);
            scan.next();
        }
        scan.status()?;

        if let Some(voting) = self.db.get_pinned(&meta, VOTING)? {
            let (promised, accepted): Voting = decode("voting", &voting)?;
            persisted.promised = promised;
            persisted.accepted = accepted;
        }

        for view in &persisted.views {
            for &origin in &view.origins {
                let stream = StreamId {
                    view: view.no,
                    origin,
                };
                let mut scan = self.db.scan(&log);
                scan.seek_for_prev(log_key(stream, u64::MAX));
                let last = scan.key().and_then(parse_log_key);
                scan.status()?;
                if let Some((found, seq)) = last
                    && found == stream
                {
                    persisted.lens.insert(stream, seq);
                }
            }
        }
        Ok(persisted)
    }

    /// How far the stable order had been handed out when the store was last
    /// written.
    pub fn cursor(&self) -> Result<Cursor, Error> {
        let meta = self.db.cf(META)?;
        match self.db.get_pinned(&meta, CURSOR)? {
            Some(bytes) => decode("cursor", &bytes),
            None => Ok(Cursor::start()),
        }
    }

    fn try_read(&self, stream: StreamId, from: u64, max: usize) -> Result<Vec<Entry>, Error> {
        let log = self.db.cf(LOG)?;
        let mut scan = self.db.scan(&log);
        scan.seek(log_key(stream, from));
        let mut entries = Vec::new();
        let mut expect = from;
        while entries.len() < max {
            let (Some(key), Some(value)) = (scan.key(), scan.value()) else {
                break;
            };
            if parse_log_key(key) != Some((stream, expect)) {
                break;
            }
            entries.push(parse_entry(value).ok_or(Error::Malformed { what: "entry" })?);
            expect = expect.saturating_add(1);
            scan.next();
        }
        scan.status()?;
        Ok(entries)
    }

    /// The stable order after position `after`, at most `max` entries.
    pub fn stable_after(&self, after: u64, max: usize) -> Result<Vec<StableRecord>, Error> {
        let stable = self.db.cf(STABLE)?;
        let log = self.db.cf(LOG)?;
        let mut scan = self.db.scan(&stable);
        let mut index = after.saturating_add(1);
        scan.seek(index.to_be_bytes());
        let mut records = Vec::new();
        while records.len() < max {
            let (Some(key), Some(value)) = (scan.key(), scan.value()) else {
                break;
            };
            if key != index.to_be_bytes() {
                break;
            }
            let (stream, _) = parse_log_key(value).ok_or(Error::Malformed {
                what: "stable index",
            })?;
            let entry = self
                .db
                .get_pinned(&log, value)?
                .and_then(|v| parse_entry(&v))
                .ok_or(Error::Malformed {
                    what: "stable entry",
                })?;
            records.push(StableRecord {
                index,
                at: Position {
                    view: stream.view,
                    hlc: entry.hlc,
                    origin: stream.origin,
                },
                payload: entry.payload,
            });
            index = index.saturating_add(1);
            scan.next();
        }
        scan.status()?;
        Ok(records)
    }
}

impl LogRead for Store {
    fn read(&self, stream: StreamId, from: u64, max: usize) -> Vec<Entry> {
        self.try_read(stream, from, max).unwrap_or_else(|_| {
            self.failed.store(true, Ordering::Relaxed);
            Vec::new()
        })
    }
}

impl Writes {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.batch.is_empty()
    }

    /// Add what the node asked to have stored.
    pub fn op(&mut self, op: &StoreOp) -> Result<(), Error> {
        let db = &self.store.db;
        match op {
            StoreOp::Append {
                stream,
                first_seq,
                entries,
            } => {
                let log = db.cf(LOG)?;
                let mut seq = *first_seq;
                for entry in entries {
                    let hlc = entry.hlc.0.to_be_bytes();
                    let key = log_key(*stream, seq);
                    self.batch.put_vectored(
                        &log,
                        &[IoSlice::new(&key)],
                        &[IoSlice::new(&hlc), IoSlice::new(&entry.payload)],
                    )?;
                    seq = seq.saturating_add(1);
                }
            }
            StoreOp::Truncate { stream, len } => {
                let log = db.cf(LOG)?;
                let from = log_key(*stream, len.saturating_add(1));
                let mut to = log_key(*stream, u64::MAX).to_vec();
                to.push(0);
                self.batch
                    .delete_range(&log, from.as_slice(), to.as_slice());
            }
            StoreOp::Voting { promised, accepted } => {
                let meta = db.cf(META)?;
                let voting: Voting = (*promised, accepted.clone());
                self.batch.put(&meta, VOTING, encode("voting", &voting)?);
            }
            StoreOp::View(view) => {
                let meta = db.cf(META)?;
                self.batch
                    .put(&meta, view_key(view.no), encode("view", view)?);
                self.batch.delete(&meta, VOTING);
            }
        }
        Ok(())
    }

    /// Record that entry `seq` of `stream` is number `index` of the stable
    /// order.
    pub fn stable(&mut self, index: u64, stream: StreamId, seq: u64) -> Result<(), Error> {
        let stable = self.store.db.cf(STABLE)?;
        self.batch
            .put(&stable, index.to_be_bytes(), log_key(stream, seq));
        Ok(())
    }

    /// Record how far the stable order has been handed out.
    pub fn cursor(&mut self, cursor: &Cursor) -> Result<(), Error> {
        let meta = self.store.db.cf(META)?;
        self.batch.put(&meta, CURSOR, encode("cursor", cursor)?);
        Ok(())
    }

    /// Hand the writes to the database. They are readable at once and
    /// durable after the next [`Store::sync`].
    pub fn commit(self) -> Result<(), Error> {
        Ok(self.store.db.write(self.batch)?)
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
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn entry(hlc: u64, payload: &'static [u8]) -> Entry {
        Entry {
            hlc: Hlc(hlc),
            payload: Bytes::from_static(payload),
        }
    }

    #[test]
    fn what_is_written_is_found_again() {
        let dir = tempfile::tempdir().unwrap();
        let members: BTreeSet<NodeId> = [NodeId(1), NodeId(2)].into();
        let view = View::genesis(members);
        let stream = StreamId {
            view: ViewNo(1),
            origin: NodeId(2),
        };
        {
            let store = Store::open(dir.path(), ByteSize::from_mib(16)).unwrap();
            let mut writes = store.writes();
            writes.op(&StoreOp::View(view.clone())).unwrap();
            let ballot = Ballot {
                round: 3,
                node: NodeId(1),
            };
            let voting = StoreOp::Voting {
                promised: Some(ballot),
                accepted: None,
            };
            writes.op(&voting).unwrap();
            let append = StoreOp::Append {
                stream,
                first_seq: 1,
                entries: vec![entry(10, b"a"), entry(11, b"b"), entry(12, b"c")],
            };
            writes.op(&append).unwrap();
            writes.op(&StoreOp::Truncate { stream, len: 2 }).unwrap();
            writes.stable(1, stream, 2).unwrap();
            let cursor = Cursor {
                view: ViewNo(1),
                emitted: BTreeMap::from([(NodeId(2), 2)]),
                index: 1,
            };
            writes.cursor(&cursor).unwrap();
            writes.commit().unwrap();
            store.sync().unwrap();
        }
        let store = Store::open(dir.path(), ByteSize::from_mib(16)).unwrap();
        let persisted = store.persisted().unwrap();
        assert_eq!(persisted.views, vec![view]);
        assert_eq!(persisted.promised.map(|b| b.round), Some(3));
        assert_eq!(persisted.lens, BTreeMap::from([(stream, 2)]));
        assert_eq!(store.read(stream, 2, 10), vec![entry(11, b"b")]);
        assert_eq!(store.cursor().unwrap().index, 1);
        let stable = store.stable_after(0, 10).unwrap();
        assert_eq!(stable.len(), 1);
        assert_eq!(stable[0].payload, Bytes::from_static(b"b"));
        assert_eq!(stable[0].at.hlc, Hlc(11));
        assert!(!store.failed());
    }
}
