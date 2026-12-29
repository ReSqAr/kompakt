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
//! What is ready is taken off the log in bursts of up to [`BURST`] entries, and
//! the rows a burst reads are fetched in one read before it is folded
//! ([`crate::ahead`]). A commit ends with its burst at the latest.
//!
//! Every exit is a [`FoldStop`] returned to [`run`], which records it in one
//! place: the metric, the reader-visible [`FoldState`] and the subscribers'
//! cancel are the same fact, and they are wrong the moment they can disagree.
//! The fold holds the store weakly, so dropping the dispatcher's store ends it.

use super::{InnerHandler, Subscribers};
use crate::ahead::RowsAhead;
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
    /// Taken off the log, not yet folded.
    pub(super) pending: VecDeque<LogItem>,
    pub(super) ahead: RowsAhead,
}

/// Entries taken off the log at once, at most.
const BURST: usize = 512;
/// The burst from which its rows are fetched ahead: running every entry twice
/// pays for itself by the reads it joins, and a small burst joins few.
const WORTH_FETCHING_AHEAD: usize = 32;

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
        let new_burst = self.pending.is_empty();
        if new_burst {
            let Ok(first) = ch.recv() else {
                return Err(ended(ch.end_reason()));
            };
            self.pending.push_back(first);
            while self.pending.len() < BURST
                && let Some(item) = ch.try_recv()
            {
                self.pending.push_back(item);
            }
        }
        self.fold_batch(new_burst)
    }

    /// What is pending, in one commit, until the commit holds `fold_commit`
    /// bytes.
    fn fold_batch(&mut self, new_burst: bool) -> Result<(), FoldStop> {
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

        if new_burst {
            self.fetch_ahead(&*store, &*txn.read_txn)
                .map_err(FoldStop::on(StopReason::StoreError))?;
        }
        txn.read_txn = self.ahead.over(txn.read_txn);

        while let Some(item) = self.pending.pop_front() {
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
            if txn.staged_bytes() >= self.fold_commit {
                break;
            }
        }

        let bytes = txn.staged_bytes();
        let written = txn.written();
        let changed = self.ahead.changed_by(&txn);
        let Watermark { index, hlc, .. } = watermark;
        txn.commit(watermark)
            .map_err(FoldStop::on(StopReason::StoreError))?;
        self.ahead.committed(changed);
        self.subscribers.publish(&written);

        metrics::fold_batch(entries, bytes, started.elapsed());
        metrics::fold_watermark(index, hlc);

        if let Some(hlc) = hlc {
            let _ = self.watermark.send(Some(hlc));
        }
        Ok(())
    }

    /// Have the rows `pending` reads at hand, from `committed`.
    fn fetch_ahead(
        &mut self,
        store: &dyn Store,
        committed: &dyn ReadTransaction,
    ) -> Result<(), Error> {
        if self.pending.len() < WORTH_FETCHING_AHEAD {
            self.ahead.clear();
            return Ok(());
        }
        let mut blobs = self.pending.iter().filter_map(|item| match item {
            Ok(StableLogEvent::Appended { data, .. }) => Some(&data.blob),
            _ => None,
        });
        let handlers = &self.handlers;
        self.ahead.fetch(store, committed, |probe| {
            let Some(blob) = blobs.next() else {
                return false;
            };
            if let Ok((tenant_id, Some(handler), payload)) = route(handlers, blob) {
                // Whatever is wrong with the entry, the fold will find it too,
                // and in its turn.
                let _ = handler(tenant_id, probe, payload);
            }
            true
        })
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

/// Whose entry `payload` is, what folds it (`None` for a tenant this
/// dispatcher does not host), and what is left to fold.
fn route<'a>(
    handlers: &'a BTreeMap<TenantId, InnerHandler>,
    payload: &'a [u8],
) -> Result<(TenantId, Option<&'a InnerHandler>, &'a [u8]), Error> {
    let Some((tenant_id, rest)) = payload.split_first_chunk() else {
        return Err(Error::PayloadTooShort(payload.len(), APP_ID_LEN));
    };
    let tenant_id = TenantId::from_slice(*tenant_id);
    Ok((tenant_id, handlers.get(&tenant_id), rest))
}

fn apply(
    handlers: &BTreeMap<TenantId, InnerHandler>,
    txn: &mut WriteTransactionImpl,
    payload: Bytes,
) -> Result<(), Error> {
    let (tenant_id, handler, payload) = route(handlers, &payload).inspect_err(|_| {
        error!(
            len = payload.len(),
            "log entry is too short to carry an tenant ID; a non-nvzn writer shares this log"
        );
    })?;
    let Some(handler) = handler else {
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
