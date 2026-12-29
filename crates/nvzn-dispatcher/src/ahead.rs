//! The rows a burst of entries reads, fetched before it is folded.
//!
//! The fold reads a row before it writes it, and with a store larger than its
//! memory that read is most of what an event costs. One read of many rows costs
//! far less than as many reads of one: the engine sorts the keys to files and
//! blocks once, and opens each once. So the burst is run twice:
//!
//! ```text
//!   probe:  every entry ─> its handler, over reads that note the row and fail
//!   fetch:  the rows noted, less those already here, in one read
//!   fold:   every entry ─> its handler, over the fetched rows, else the store
//! ```
//!
//! A probe is a hint and changes nothing. To a projection it looks like a store
//! that fails, which `next` has to pass on in any case; it is never shown a row
//! as missing that may well be there. The price is that it names only the first
//! row it reads for an event: whatever it reads after that, the fold reads from
//! the store as it gets there.
//!
//! The rows live here and not in the store because of who may rely on them. The
//! fold is the store's only writer, so a row it fetched stays the committed one
//! until the fold itself commits a change to it, which [`RowsAhead::committed`]
//! takes in. No other reader sees these rows.

use bytes::Bytes;
use nvzn_projection::{ArcReadTransaction, ReadTransaction, RowKey, Rows, Watermark};
use nvzn_store::{Store, WriteTransactionImpl};
use nvzn_types::{Error, IndexId, ProjectionId, ProjectionTypeId, TenantId};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Rows fetched for one burst, at most. One small event can write thousands of
/// rows, so the entries of a burst do not bound them.
const MAX_ROWS: usize = 4096;

/// The rows fetched for the burst being folded, as of the last commit.
#[derive(Default)]
pub(crate) struct RowsAhead {
    rows: Arc<BTreeMap<RowKey, Option<Bytes>>>,
}

impl RowsAhead {
    /// Forget every row.
    pub(crate) fn clear(&mut self) {
        self.rows = Arc::default();
    }

    /// Fetch what `run` reads through the transaction it is given, from
    /// `committed`: the state as of the last commit. `run` is called until it
    /// has nothing more to run or enough rows are known.
    pub(crate) fn fetch<'a>(
        &mut self,
        store: &'a dyn Store,
        committed: &dyn ReadTransaction,
        mut run: impl FnMut(&mut WriteTransactionImpl<'a>) -> bool,
    ) -> Result<(), Error> {
        let notes = Arc::new(Notes::default());
        let mut probe = WriteTransactionImpl::probe(notes.clone(), store);
        while !notes.full() && run(&mut probe) {}
        drop(probe);

        // What is still here from the burst before is not read again.
        let mut rows = BTreeMap::new();
        let mut missing = Vec::new();
        for key in notes.take() {
            match self.rows.get(&key) {
                Some(row) => {
                    rows.insert(key, row.clone());
                }
                None => missing.push(key),
            }
        }
        let read = committed.get_many_raw(&missing)?;
        rows.extend(missing.into_iter().zip(read));
        self.rows = Arc::new(rows);
        Ok(())
    }

    /// `committed`, answering from the fetched rows where it can.
    pub(crate) fn over<'a>(&self, committed: ArcReadTransaction<'a>) -> ArcReadTransaction<'a> {
        if self.rows.is_empty() {
            return committed;
        }
        Arc::new(AtHand {
            rows: self.rows.clone(),
            committed,
        })
    }

    /// The fetched rows `txn` is about to change, for
    /// [`committed`](Self::committed) once it has.
    pub(crate) fn changed_by(&self, txn: &WriteTransactionImpl<'_>) -> Changed {
        Changed(
            txn.overlay_store
                .iter()
                .filter(|(key, _)| self.rows.contains_key(key))
                .map(|(key, row)| (*key, row.clone()))
                .collect(),
        )
    }

    /// The transaction these changes come from is committed.
    pub(crate) fn committed(&mut self, Changed(changed): Changed) {
        if !changed.is_empty() {
            // Not a copy: the transaction that shared the rows is gone.
            Arc::make_mut(&mut self.rows).extend(changed);
        }
    }
}

/// See [`RowsAhead::changed_by`].
pub(crate) struct Changed(Vec<(RowKey, Option<Bytes>)>);

/// The reads of a probe: each names its row and fails.
#[derive(Default)]
struct Notes {
    asked: Mutex<BTreeSet<RowKey>>,
}

impl Notes {
    fn full(&self) -> bool {
        self.lock().len() >= MAX_ROWS
    }

    fn take(&self) -> BTreeSet<RowKey> {
        std::mem::take(&mut *self.lock())
    }

    fn lock(&self) -> MutexGuard<'_, BTreeSet<RowKey>> {
        self.asked.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl ReadTransaction for Notes {
    fn watermark(&self) -> Result<Watermark, Error> {
        Err(Error::ReadRefused)
    }

    fn get_raw(
        &self,
        tenant_id: TenantId,
        ptid: ProjectionTypeId,
        pid: ProjectionId,
    ) -> Result<Option<Bytes>, Error> {
        let mut asked = self.lock();
        if asked.len() < MAX_ROWS {
            asked.insert((tenant_id, ptid, pid));
        }
        Err(Error::ReadRefused)
    }

    fn scan_raw(
        &self,
        _: TenantId,
        _: ProjectionTypeId,
    ) -> Rows<'_, (ProjectionTypeId, ProjectionId, Bytes)> {
        Box::new(std::iter::once(Err(Error::ReadRefused)))
    }

    fn scan_index(
        &self,
        _: TenantId,
        _: ProjectionTypeId,
        _: IndexId,
        _: ProjectionId,
    ) -> Rows<'_, ProjectionId> {
        Box::new(std::iter::once(Err(Error::ReadRefused)))
    }
}

struct AtHand<'a> {
    rows: Arc<BTreeMap<RowKey, Option<Bytes>>>,
    committed: ArcReadTransaction<'a>,
}

impl ReadTransaction for AtHand<'_> {
    fn watermark(&self) -> Result<Watermark, Error> {
        self.committed.watermark()
    }

    fn get_raw(
        &self,
        tenant_id: TenantId,
        ptid: ProjectionTypeId,
        pid: ProjectionId,
    ) -> Result<Option<Bytes>, Error> {
        match self.rows.get(&(tenant_id, ptid, pid)) {
            Some(row) => Ok(row.clone()),
            None => self.committed.get_raw(tenant_id, ptid, pid),
        }
    }

    fn scan_raw(
        &self,
        tenant_id: TenantId,
        ptid: ProjectionTypeId,
    ) -> Rows<'_, (ProjectionTypeId, ProjectionId, Bytes)> {
        self.committed.scan_raw(tenant_id, ptid)
    }

    fn scan_index(
        &self,
        tenant_id: TenantId,
        ptid: ProjectionTypeId,
        index_id: IndexId,
        q: ProjectionId,
    ) -> Rows<'_, ProjectionId> {
        self.committed.scan_index(tenant_id, ptid, index_id, q)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
mod tests {
    use super::*;
    use crate::testing::{NewTodoV1, PingedV1, Todo, TodoId, User, UserId, event, inmemory};
    use crate::testing::{tenant, tenant_id};
    use nvzn_projection::Projection;
    use nvzn_projector::{ProjectorManager, fold_event};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A state where user `n` has the row `[n]`, counting how it is read.
    #[derive(Default)]
    struct Counted {
        one_by_one: AtomicUsize,
        together: AtomicUsize,
    }

    impl ReadTransaction for Counted {
        fn watermark(&self) -> Result<Watermark, Error> {
            Ok(Watermark::default())
        }
        fn get_raw(
            &self,
            _: TenantId,
            _: ProjectionTypeId,
            pid: ProjectionId,
        ) -> Result<Option<Bytes>, Error> {
            self.one_by_one.fetch_add(1, Ordering::Relaxed);
            Ok(row(pid))
        }
        fn get_many_raw(&self, keys: &[RowKey]) -> Result<Vec<Option<Bytes>>, Error> {
            self.together.fetch_add(keys.len(), Ordering::Relaxed);
            Ok(keys.iter().map(|&(_, _, pid)| row(pid)).collect())
        }
        fn scan_raw(
            &self,
            _: TenantId,
            _: ProjectionTypeId,
        ) -> Rows<'_, (ProjectionTypeId, ProjectionId, Bytes)> {
            Box::new(std::iter::empty())
        }
        fn scan_index(
            &self,
            _: TenantId,
            _: ProjectionTypeId,
            _: IndexId,
            _: ProjectionId,
        ) -> Rows<'_, ProjectionId> {
            Box::new(std::iter::empty())
        }
    }

    fn row(pid: ProjectionId) -> Option<Bytes> {
        Some(Bytes::copy_from_slice(&pid.as_slice()))
    }

    fn user(n: u128) -> RowKey {
        (tenant_id(), User::TYPE_ID, UserId(n).into())
    }

    /// Have the rows of `users` fetched, each asked for by a probe.
    fn fetch(ahead: &mut RowsAhead, committed: &Counted, users: &[u128]) {
        let store = inmemory();
        let mut users = users.iter();
        ahead
            .fetch(&*store, committed, |probe| {
                let Some(&n) = users.next() else { return false };
                let (tenant_id, ptid, pid) = user(n);
                assert!(probe.get_raw(tenant_id, ptid, pid).is_err());
                true
            })
            .unwrap();
    }

    fn get(ahead: &RowsAhead, committed: &Arc<Counted>, n: u128) -> Option<Bytes> {
        let (tenant_id, ptid, pid) = user(n);
        let reads = ahead.over(committed.clone());
        reads.get_raw(tenant_id, ptid, pid).unwrap()
    }

    #[test]
    fn fetched_rows_are_read_together_and_once() {
        let committed = Arc::new(Counted::default());
        let mut ahead = RowsAhead::default();
        fetch(&mut ahead, &committed, &[1, 2, 3, 2, 1]);
        for n in 1..=3 {
            assert_eq!(get(&ahead, &committed, n), row(UserId(n).into()));
        }
        assert_eq!(committed.together.load(Ordering::Relaxed), 3);
        assert_eq!(committed.one_by_one.load(Ordering::Relaxed), 0);

        // The next burst reads what is new to it; what it does not ask for goes.
        fetch(&mut ahead, &committed, &[3, 4]);
        assert_eq!(committed.together.load(Ordering::Relaxed), 4);
        assert_eq!(get(&ahead, &committed, 1), row(UserId(1).into()));
        assert_eq!(committed.one_by_one.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_probe_stops_at_the_most_rows_it_may_fetch() {
        let committed = Arc::new(Counted::default());
        let mut ahead = RowsAhead::default();
        let users: Vec<u128> = (0..).take(MAX_ROWS + 100).collect();
        fetch(&mut ahead, &committed, &users);
        assert_eq!(committed.together.load(Ordering::Relaxed), MAX_ROWS);
    }

    /// Every projection's row of every event is noted, whatever the reads
    /// before it answered, and nothing is staged.
    #[test]
    fn a_probe_goes_on_after_a_refused_read_and_stages_nothing() {
        let mut manager = ProjectorManager::<event::Event>::new(tenant());
        manager.register::<User>().unwrap();
        manager.register::<Todo>().unwrap();
        let store = inmemory();
        let notes = Arc::new(Notes::default());
        let mut probe = WriteTransactionImpl::probe(notes.clone(), &*store);
        for event in [
            event::Event::Pinged(PingedV1 {
                id: UserId(1),
                ts: 1,
            }),
            event::Event::NewTodo(NewTodoV1 {
                id: TodoId(2),
                user_id: UserId(1),
                title: String::new(),
            }),
        ] {
            fold_event(&manager.projectors, tenant(), &event, &mut probe).unwrap();
        }
        assert!(probe.written().is_empty());
        assert_eq!(probe.staged_bytes(), 0);
        let todo = (tenant_id(), Todo::TYPE_ID, TodoId(2).into());
        assert_eq!(notes.take(), BTreeSet::from([user(1), todo]));
    }
}
