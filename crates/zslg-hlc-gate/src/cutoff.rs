//! Drives [`HlcGate`] from committed Raft state.
//!
//! ```text
//!   subscribe, then read the initial snapshot   (that order, see below)
//!   for each state carrying an hlc_cutoff:
//!       gate.set_cutoff(c).await
//!           advanced ─> publish c on drained_tx
//!           ignored  ─> count rejected_backwards
//! ```
//!
//! A replica enforces the committed `hlc_cutoff` verbatim — there is no
//! read-time floor against the manifest watermark, because
//! `manifest_watermark <= hlc_cutoff` is already enforced at the Raft write
//! point (`raft_storage::{validate_replicated_state, evaluate_fence}`). A
//! committed cutoff can therefore never sit below snapshot coverage, leaving
//! nothing to floor.
//!
//! The committed cutoff never goes down, and never goes from `Some` back to
//! `None`: the leader proposes only above the committed cutoff, and every
//! Raft member's apply fence rejects anything else
//! (`validate_cutoff_advance`). The loop still calls `set_cutoff`
//! unconditionally and lets the gate arbitrate, so `drained_tx` publishes only
//! what is actually being enforced.
//!
//! On restart the gate is built already enforcing the restored cutoff
//! (`HlcGate::starting_at`), so there is no window before this loop's first
//! `set_cutoff`.

use std::sync::Arc;
use zslg_consensus::RaftStateView;

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::HlcGate;
use crate::metrics::{self, CutoffSetState};
use zslg_time::Hlc;

pub struct CutoffApplier {
    raft_state: Arc<dyn RaftStateView>,
    hlc_gate: Arc<HlcGate>,
    drained_tx: watch::Sender<Option<Hlc>>,
    cancel: CancellationToken,
}

impl CutoffApplier {
    #[must_use]
    pub fn new(
        raft_state: Arc<dyn RaftStateView>,
        hlc_gate: Arc<HlcGate>,
        drained_tx: watch::Sender<Option<Hlc>>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            raft_state,
            hlc_gate,
            drained_tx,
            cancel,
        }
    }

    pub async fn run<E>(self) -> Result<(), E> {
        tracing::info!("cutoff applier: starting");
        // Subscribe before snapshotting: a cutoff committed between the two
        // then arrives as an event, rather than waiting for the next unrelated
        // state change to reveal it.
        let mut rx = self.raft_state.subscribe();

        let initial_state = self.raft_state.snapshot();
        if let Some(initial_cutoff) = initial_state.manifest_state.hlc_cutoff {
            // Published even when `set_cutoff` answers `false`: then the gate
            // already enforces this cutoff or a higher one, either from
            // `HlcGate::starting_at` or from an earlier `set_cutoff` that
            // finished its drain under `set_lock`. Either way the cutoff is
            // drained, and nothing was published before, so this cannot
            // regress the published value.
            let _ = self.hlc_gate.set_cutoff(initial_cutoff).await;
            let _ = self.drained_tx.send(Some(initial_cutoff));
            debug!(cutoff = ?initial_cutoff, "initial hlc cutoff applied");
        }

        loop {
            let state = tokio::select! {
                () = self.cancel.cancelled() => {
                    tracing::info!("cutoff applier: shutdown");
                    return Ok(());
                }
                changed = rx.changed() => match changed {
                    // Level-triggered: the value in hand is the current state,
                    // so there is no lag to fall back from.
                    Ok(()) => rx.borrow_and_update().clone(),
                    Err(_) => {
                        tracing::info!("cutoff applier: raft state channel closed");
                        return Ok(());
                    }
                },
            };

            if let Some(new_cutoff) = state.manifest_state.hlc_cutoff {
                if self.hlc_gate.set_cutoff(new_cutoff).await {
                    metrics::hlc_cutoff_set(CutoffSetState::Accepted);
                    let _ = self.drained_tx.send(Some(new_cutoff));
                    debug!(cutoff = ?new_cutoff, "hlc cutoff drained");
                } else {
                    metrics::hlc_cutoff_set(CutoffSetState::RejectedBackwards);
                }
            }
        }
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
    use std::time::Duration;

    use tokio::sync::watch;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use zslg_consensus::RaftStateHandle;
    use zslg_consensus::{RaftManifestState, RaftState};

    fn state_with(cutoff: Option<Hlc>, watermark: Option<Hlc>) -> RaftState {
        RaftState {
            manifest_state: RaftManifestState {
                manifest: Vec::new(),
                manifest_watermark: watermark,
                hlc_cutoff: cutoff,
            },
            ..RaftState::empty()
        }
    }

    /// Pins that a restart enforces the committed `hlc_cutoff` verbatim, and
    /// that this is enough: since the cutoff can never be committed below the
    /// watermark, enforcing it also excludes everything a committed snapshot
    /// already covers.
    #[tokio::test]
    async fn invariant_restart_enforces_committed_cutoff() {
        let raft_state = RaftStateHandle::new();
        // Valid committed state: watermark == cutoff, the post-snapshot steady state.
        raft_state.replace(state_with(Some(Hlc(100)), Some(Hlc(100))));

        let hlc_cutoff = Arc::new(HlcGate::new());
        let (drained_tx, mut drained_rx) = watch::channel(None);
        let cancel = CancellationToken::new();
        let applier = CutoffApplier::new(
            Arc::new(raft_state.clone()),
            hlc_cutoff.clone(),
            drained_tx,
            cancel.clone(),
        );
        let handle = tokio::spawn(applier.run::<crate::Error>());

        tokio::time::timeout(Duration::from_secs(5), async {
            while *drained_rx.borrow() != Some(Hlc(100)) {
                drained_rx.changed().await.expect("watch alive");
            }
        })
        .await
        .expect("initial cutoff must drain to the committed hlc_cutoff");

        // At or below the cutoff (== watermark): rejected. Strictly above: admitted.
        assert!(hlc_cutoff.check_hlc(Hlc(100)).is_err());
        assert!(hlc_cutoff.check_hlc(Hlc(10)).is_err());
        assert!(hlc_cutoff.check_hlc(Hlc(101)).is_ok());

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(1), handle).await;
    }

    /// A restart, as `zslg-replica-node` wires it: the gate is built from the
    /// restored Raft state, so it rejects at or below the committed cutoff
    /// before the applier has run at all. The applier's first `set_cutoff`
    /// then answers `false` (nothing to advance), and the cutoff must still be
    /// published, or the leader's quorum wait would not see this replica.
    ///
    /// Before the fix the gate started empty and admitted HLC 500 here until
    /// the applier task was first polled (found by anneal's durability model).
    #[tokio::test(flavor = "current_thread")]
    async fn restart_gate_enforces_restored_cutoff_before_the_applier_runs() {
        let raft_state = RaftStateHandle::new();
        raft_state.replace(state_with(Some(Hlc(1_000)), Some(Hlc(1_000))));

        let gate = Arc::new(HlcGate::starting_at(
            raft_state.snapshot().manifest_state.hlc_cutoff,
        ));
        let (drained_tx, mut drained_rx) = watch::channel(None);
        let cancel = CancellationToken::new();
        let applier = CutoffApplier::new(
            Arc::new(raft_state.clone()),
            gate.clone(),
            drained_tx,
            cancel.clone(),
        );
        let handle = tokio::spawn(applier.run::<crate::Error>());

        // The applier task has not been polled yet (current-thread runtime).
        assert!(gate.check_hlc(Hlc(500)).is_err());
        assert!(gate.check_hlc(Hlc(1_000)).is_err());
        assert!(gate.check_hlc(Hlc(1_001)).is_ok());

        tokio::time::timeout(Duration::from_secs(5), async {
            while *drained_rx.borrow() != Some(Hlc(1_000)) {
                drained_rx.changed().await.expect("watch alive");
            }
        })
        .await
        .expect("the restored cutoff is published although the gate already enforced it");
        assert!(gate.check_hlc(Hlc(500)).is_err());

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(1), handle).await;
    }

    /// Defense in depth: the fence (`validate_cutoff_advance`) keeps a lower
    /// cutoff from ever being committed, but if a raft state whose cutoff
    /// regressed below a drained one still reached the applier, `HlcGate`
    /// must leave both the published cutoff and the enforced cutoff untouched.
    #[tokio::test]
    async fn applier_ignores_regressed_cutoff() {
        let raft_state = RaftStateHandle::new();
        raft_state.replace(state_with(Some(Hlc(200)), Some(Hlc(100))));

        let hlc_cutoff = Arc::new(HlcGate::new());
        let (drained_tx, mut drained_rx) = watch::channel(None);
        let cancel = CancellationToken::new();
        let applier = CutoffApplier::new(
            Arc::new(raft_state.clone()),
            hlc_cutoff.clone(),
            drained_tx,
            cancel.clone(),
        );
        let handle = tokio::spawn(applier.run::<crate::Error>());

        // Initial cutoff: 200.
        tokio::time::timeout(Duration::from_secs(5), async {
            while *drained_rx.borrow() != Some(Hlc(200)) {
                drained_rx.changed().await.expect("watch alive");
            }
        })
        .await
        .expect("initial cutoff must drain to 200");

        // A regressed cutoff (150) that still respects the watermark
        // invariant (>= 100). 150 < 200, so HlcGate ignores it.
        raft_state.replace(state_with(Some(Hlc(150)), Some(Hlc(100))));

        // A no-op produces no drained_tx send, so there is nothing to await:
        // yield enough for the single-threaded runtime to run the applier
        // through the (ignored) change, then assert nothing moved.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            *drained_rx.borrow(),
            Some(Hlc(200)),
            "published cutoff must not regress"
        );
        // Still enforcing 200: 150 (the regressed target) is rejected — it would
        // be admitted if the enforced cutoff had regressed to 150.
        assert!(
            hlc_cutoff.check_hlc(Hlc(150)).is_err(),
            "still enforces 200"
        );
        assert!(hlc_cutoff.check_hlc(Hlc(201)).is_ok());

        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(1), handle).await;
    }
}
