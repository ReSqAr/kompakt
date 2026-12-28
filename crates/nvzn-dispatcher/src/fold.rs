//! The stable fold: the stable log, applied in index order to every tenant's
//! projections, one store commit per batch.
//!
//! ```text
//!   txn = store.write();  w = txn.watermark()
//!   entries ready, one at a time, until txn holds `fold_commit` bytes:
//!     Appended{index <= w.index}     ─> skip           (replayed)
//!     Appended{data_id <= w.data_id} ─> stop           (the stable log is corrupt)
//!     Appended{blob}                 ─> apply: tenant_id ‖ payload ─> tenant handler
//!     Watermark(hlc)                 ─> w.hlc = max(w.hlc, hlc)
//!   txn.commit(w) ─> send written refs to subscribers ─> advance FoldState + watch
//! ```
//!
//! A batch is cut by what it writes, not by what it reads: a commit holds every
//! row it writes in memory until it lands, and one small event can write
//! thousands of rows (a map box's fill names its days; each becomes a day, a
//! month and a timeline row and their index entries). Cut by the events'
//! payload instead, a burst of such events was one commit of ~240k rows. The
//! transaction's staged bytes are looked at after each entry: an entry (one
//! write) is never split, so a lone entry above the limit commits alone.
//!
//! The watermark commits atomically with the batch, so the store always covers
//! exactly the applied prefix and a restart resumes above it. Subscribers are
//! sent refs only after the commit, so every ref they get is readable.
//!
//! With `fold_readers` set, a burst is read ahead before it is folded:
//!
//! ```text
//!   burst of ready entries ─┬─> reader 1: apply its share to a transaction that is thrown away
//!                           ├─> reader 2: …
//!                           └─> …                 (the rows they read are now in memory)
//!                           then the fold, one entry at a time, as above
//! ```
//!
//! The fold reads a row before it writes it, and with a store larger than
//! memory that read is a wait for the disk. The fold cannot be spread over
//! threads (projections do not commute), but the waiting can: the readers do
//! the fold's reads early and in parallel, against the state as of the last
//! commit. What they compute is discarded, so being wrong about a row an
//! earlier entry of the same burst changes costs a read, never a result.
//!
//! Every exit is a [`FoldStop`] returned to [`run`], which records it in one
//! place: the metric, the reader-visible [`FoldState`] and the subscribers'
//! cancel are the same fact, and they are wrong the moment they can disagree.
//! The fold holds the store weakly, so dropping the dispatcher's store ends it.

use super::{InnerHandler, Subscribers};
use crate::metrics::{self, EntryOutcome};
use bytes::Bytes;
use crossbeam_combinators::{AbortReason, Channel, Infinite};
use nvzn_projection::{ReadTransaction, Watermark};
use nvzn_store::{Store, WriteTransactionImpl};
use nvzn_types::APP_ID_LEN;
use nvzn_types::FoldState;
use nvzn_types::StopReason;
use nvzn_types::{Error, TenantId};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Weak;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, trace};
use zslg::{Hlc, LogIndex, StableLogEvent};

type LogItem = Result<StableLogEvent, zslg::LogApiError>;

/// What the fold runs on, split off the dispatcher by `finalise`.
pub(super) struct FoldInputs {
    pub(super) store: Weak<dyn Store>,
    pub(super) handlers: BTreeMap<TenantId, InnerHandler>,
    /// The HLC committed through, for async waiters; [`FoldState`] carries the
    /// same value for blocking ones.
    pub(super) watermark: watch::Sender<Option<Hlc>>,
    pub(super) fold_state: FoldState,
    pub(super) subscribers: Subscribers,
    /// What one commit holds in memory, at most (plus the entry that crosses
    /// it): [`WriteTransactionImpl::staged_bytes`] against
    /// [`StoreConfig::fold_commit`](crate::StoreConfig::fold_commit).
    pub(super) fold_commit: usize,
    /// [`StoreConfig::fold_readers`](crate::StoreConfig::fold_readers).
    pub(super) readers: usize,
    pub(super) prefetch: bool,
    /// Entries taken off the log and read ahead, not yet folded.
    pub(super) pending: VecDeque<LogItem>,
}

/// How many entries are read ahead at once, at most.
const BURST: usize = 512;
/// Below this many, starting the readers costs more than they save.
const WORTH_READING_AHEAD: usize = 32;

/// Why the fold ended, and the error [`run`] returns for it, if any.
pub(super) struct FoldStop {
    reason: StopReason,
    error: Option<Error>,
}

impl FoldStop {
    /// An end that is not a fault: `run` returns `Ok`.
    fn clean(reason: StopReason) -> Self {
        Self {
            reason,
            error: None,
        }
    }

    fn failed(reason: StopReason, error: impl Into<Error>) -> Self {
        Self {
            reason,
            error: Some(error.into()),
        }
    }

    /// [`failed`](Self::failed) as a `map_err` argument.
    fn on<E: Into<Error>>(reason: StopReason) -> impl FnOnce(E) -> Self {
        move |error| Self::failed(reason, error)
    }
}

/// Fold `ch` until it ends, `cancel` fires, the store goes, or an entry
/// cannot be folded; `Ok` for an end that is not a fault.
pub(super) fn run(
    mut inputs: FoldInputs,
    mut ch: Channel<LogItem, Infinite>,
    cancel: &CancellationToken,
) -> Result<(), Error> {
    let _span = tracing::info_span!("nvzn_fold").entered();
    let stop = loop {
        match inputs.step(&mut ch, cancel) {
            Ok(()) => continue,
            Err(stop) => break stop,
        }
    };
    inputs.stop(stop)
}

impl FoldInputs {
    fn stop(mut self, FoldStop { reason, error }: FoldStop) -> Result<(), Error> {
        // Cancelled because something outside the fold halted it
        // (`FoldState::halt` recorded why first): that is why it stopped, and
        // it is a failure, not a shutdown.
        let (reason, error) = match (reason, self.fold_state.reason()) {
            (StopReason::Cancelled, Some(halted)) if halted != StopReason::Cancelled => {
                (halted, Some(Error::FoldStopped(halted)))
            }
            _ => (reason, error),
        };
        metrics::fold_stopped(reason);
        self.fold_state.stop(reason);
        // The recorded reason, not `reason`: a fence failure that cancels the
        // fold has already recorded `store_error`, and subscribers are owed
        // that, not a cancel. Fired before `subscribers` drops with `self`, so
        // their streams see the cancel first.
        self.subscribers.cancel_if(self.fold_state.reason());
        error.map_or(Ok(()), Err)
    }

    fn step(
        &mut self,
        ch: &mut Channel<LogItem, Infinite>,
        cancel: &CancellationToken,
    ) -> Result<(), FoldStop> {
        if cancel.is_cancelled() {
            info!("dispatcher cancelled; fold loop stopping");
            return Err(FoldStop::clean(StopReason::Cancelled));
        }
        if self.pending.is_empty() {
            let Ok(first) = ch.recv() else {
                return Err(ended(ch.end_reason()));
            };
            self.pending.push_back(first);
            if self.prefetch || self.readers > 0 {
                while self.pending.len() < BURST
                    && let Some(item) = ch.try_recv()
                {
                    self.pending.push_back(item);
                }
                if self.prefetch {
                    self.prefetch();
                } else {
                    self.read_ahead();
                }
            }
        }
        self.fold_batch(ch)
    }

    /// Have the readers do, early and in parallel, the reads the fold is
    /// about to do for `pending`.
    /// Find out which rows the pending events will read and bring them to
    /// hand in one read, on this thread. A hint only: an event whose reads
    /// depend on what it read first is found out only as far as that.
    fn prefetch(&self) {
        if self.pending.len() < WORTH_READING_AHEAD {
            return;
        }
        let Some(store) = self.store.upgrade() else {
            return;
        };
        let Ok(txn) = store.write() else {
            return;
        };
        let mut txn = txn.probing();
        for item in &self.pending {
            if let Ok(StableLogEvent::Appended { data, .. }) = item {
                let _ = read_for(&self.handlers, &mut txn, &data.blob);
            }
        }
        let _ = store.prefetch(&txn.asked());
    }

    fn read_ahead(&self) {
        let blobs: Vec<&Bytes> = self
            .pending
            .iter()
            .filter_map(|item| match item {
                Ok(StableLogEvent::Appended { data, .. }) => Some(&data.blob),
                _ => None,
            })
            .collect();
        if blobs.len() < WORTH_READING_AHEAD {
            return;
        }
        let Some(store) = self.store.upgrade() else {
            return;
        };
        let (store, handlers) = (&*store, &self.handlers);
        let share = blobs.len().div_ceil(self.readers).max(1);
        std::thread::scope(|scope| {
            for part in blobs.chunks(share) {
                scope.spawn(move || {
                    let Ok(txn) = store.write() else {
                        return;
                    };
                    let mut txn = txn.speculative();
                    for blob in part {
                        // An entry that cannot be applied is the fold's to
                        // report, when it gets there.
                        let _ = read_for(handlers, &mut txn, blob);
                    }
                });
            }
        });
    }

    /// What is pending, then whatever is ready without waiting, in one
    /// commit, until the commit holds `fold_commit` bytes. With readers,
    /// only what is pending: nothing is folded that was not read ahead.
    fn fold_batch(&mut self, ch: &mut Channel<LogItem, Infinite>) -> Result<(), FoldStop> {
        let Some(store) = self.store.upgrade() else {
            info!("dispatcher store dropped; fold loop stopping");
            return Err(FoldStop::clean(StopReason::StoreDropped));
        };

        let started = std::time::Instant::now();
        let mut entries = 0usize;
        let mut txn = store
            .write()
            .map_err(FoldStop::on(StopReason::StoreError))?;
        let mut watermark = txn
            .watermark()
            .map_err(FoldStop::on(StopReason::StoreError))?;

        let mut next = self.pending.pop_front();
        while let Some(item) = next.take() {
            entries = entries.saturating_add(1);
            match item.map_err(FoldStop::on(StopReason::Upstream))? {
                StableLogEvent::Appended { index, data } => {
                    self.fold_appended(&mut txn, &mut watermark, index, data)?;
                }
                StableLogEvent::Watermark(hlc) => {
                    metrics::fold_entry(EntryOutcome::Watermark);
                    watermark.hlc = watermark.hlc.max(Some(hlc));
                }
            }
            if txn.staged_bytes() < self.fold_commit {
                next = self.pending.pop_front();
                if next.is_none() && self.readers == 0 && !self.prefetch {
                    next = ch.try_recv();
                }
            }
        }

        let bytes = txn.staged_bytes();
        let written = txn.written();
        let Watermark { index, hlc, .. } = watermark;
        txn.commit(watermark)
            .map_err(FoldStop::on(StopReason::StoreError))?;
        self.subscribers.publish(&written);

        metrics::fold_batch(entries, bytes, started.elapsed());
        metrics::fold_watermark(index, hlc);

        if let Some(hlc) = hlc {
            let _ = self.watermark.send(Some(hlc));
        }
        Ok(())
    }

    fn fold_appended(
        &self,
        txn: &mut WriteTransactionImpl,
        watermark: &mut Watermark,
        index: LogIndex,
        zslg::Data { data_id, blob }: zslg::Data,
    ) -> Result<(), FoldStop> {
        if Some(index) <= watermark.index {
            metrics::fold_entry(EntryOutcome::Replayed);
            return Ok(());
        }

        if let Some(max_data_id) = watermark.data_id
            && data_id <= max_data_id
        {
            error!(
                ?data_id,
                ?max_data_id,
                log_index = ?index,
                "data ID went backwards: the stable log is corrupt and cannot be \
                 folded past this point"
            );
            return Err(FoldStop::failed(
                StopReason::NonMonotoneDataId,
                Error::NonMonotoneDataId {
                    max_data_id,
                    data_id,
                    index,
                },
            ));
        }

        watermark.index = watermark.index.max(Some(index));
        watermark.data_id = watermark.data_id.max(Some(data_id));
        watermark.hlc = watermark.hlc.max(Some(data_id.hlc()));
        apply(&self.handlers, txn, blob).map_err(FoldStop::on(StopReason::PoisonEntry))
    }
}

/// The stop for a subscription that has ended: only an abort is a fault.
fn ended(reason: AbortReason) -> FoldStop {
    // The subscription is infinite: every end is an abort, and only a cancel
    // is asked for.
    match reason {
        AbortReason::Cancelled | AbortReason::CancelHandleDropped => {
            info!("stable log subscription cancelled; fold loop stopping");
            FoldStop::clean(StopReason::Cancelled)
        }
        AbortReason::ProducerGone { what } => {
            // `what` names the leaf that ended — where to look upstream.
            info!(what, "stable log subscription ended; fold loop stopping");
            FoldStop::failed(StopReason::SubscriptionAborted, Error::SubscriptionAborted)
        }
        other => {
            info!(reason = %other, "stable log subscription aborted; fold loop stopping");
            FoldStop::failed(StopReason::SubscriptionAborted, Error::SubscriptionAborted)
        }
    }
}

/// [`apply`] for a transaction that is thrown away: no entry is counted.
fn read_for(
    handlers: &BTreeMap<TenantId, InnerHandler>,
    txn: &mut WriteTransactionImpl,
    payload: &Bytes,
) -> Result<(), Error> {
    let Some((tenant_id, payload)) = payload.split_first_chunk() else {
        return Ok(());
    };
    let tenant_id = TenantId::from_slice(*tenant_id);
    match handlers.get(&tenant_id) {
        Some(handler) => handler(tenant_id, txn, payload),
        None => Ok(()),
    }
}

fn apply(
    handlers: &BTreeMap<TenantId, InnerHandler>,
    txn: &mut WriteTransactionImpl,
    payload: Bytes,
) -> Result<(), Error> {
    let Some((tenant_id, payload)) = payload.split_first_chunk() else {
        error!(
            len = payload.len(),
            "log entry is too short to carry an tenant ID; a non-nvzn writer shares this log"
        );
        return Err(Error::PayloadTooShort(payload.len(), APP_ID_LEN));
    };

    let tenant_id = TenantId::from_slice(*tenant_id);
    let Some(handler) = handlers.get(&tenant_id) else {
        trace!(
            tenant_id = tenant_id.as_u128(),
            "no handler registered; skipping"
        );
        metrics::fold_entry(EntryOutcome::ForeignTenant);
        return Ok(());
    };

    handler(tenant_id, txn, payload)?;
    metrics::fold_entry(EntryOutcome::Applied);

    Ok(())
}
