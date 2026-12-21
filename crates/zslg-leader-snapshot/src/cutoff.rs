//! `leader:cutoff` — step 1 of the snapshot protocol.
//!
//! ```text
//!   every snapshot.interval:
//!       cutoff = hlc_now() - snapshot.cutoff_timeout,  logical := 0
//!       skip if cutoff <= manifest_watermark           (empty window)
//!       skip if cutoff <= committed hlc_cutoff         (not an advance)
//!       submit AdvanceCutoff{cutoff}
//! ```
//!
//! The lag is what makes the cutoff safe to snapshot against: writes below it
//! have already been accepted or rejected. Zeroing the logical component keeps
//! it a pure instant, so it admits the same writes on every leader.
//!
//! One Raft write, nothing to wait for — which is why it is a separate task
//! from the build. A cutoff keeps advancing while a build sits in its quorum
//! wait, and the build takes whatever is committed when it next runs.

use std::sync::Arc;
use std::time::Duration;
use zslg_consensus::RaftStateView;
use zslg_lifecycle_types::LifecycleError;

use tokio::time::{Instant, MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::Error;
use crate::metrics::{self, SnapshotState, SnapshotStep};
use zslg_consensus::NodeId;
use zslg_consensus::metrics::{LeaderJob, leader_job_ran};
use zslg_consensus::{IntentOutcome, IntentSubmitter, RaftIntent, RaftLeadership};
use zslg_time::Clock;
use zslg_time::Hlc;

/// What the cutoff job reads and writes through.
#[derive(Clone)]
pub struct CutoffHandles {
    pub self_node_id: NodeId,
    pub clock: Arc<dyn Clock>,
    pub leadership: Arc<dyn RaftLeadership>,
    pub raft_state: Arc<dyn RaftStateView>,
    pub intents: Arc<dyn IntentSubmitter>,
}

/// Cutoff tunings.
#[derive(Debug, Clone)]
pub struct CutoffConfig {
    /// How far behind "now" a new cutoff is placed, so in-flight writes below it
    /// have already been accepted or rejected.
    pub cutoff_lag: Duration,
    pub interval: Duration,
}

/// Spawn `leader:cutoff` on the shutdown tree.
pub fn spawn_cutoff<E>(
    shutdown: &mut shutdown::Shutdown<E>,
    handles: CutoffHandles,
    config: CutoffConfig,
) where
    E: From<Error> + From<shutdown::Stopped> + std::fmt::Display + Send + 'static,
{
    let job = CutoffJob { handles, config };
    let cancel = shutdown.token();
    shutdown.spawn("leader:cutoff", async move {
        job.run(cancel).await.map_err(E::from)
    });
}

struct CutoffJob {
    handles: CutoffHandles,
    config: CutoffConfig,
}

impl CutoffJob {
    async fn run(self, cancel: CancellationToken) -> Result<(), Error> {
        info!("leader:cutoff: starting");
        let mut ticker = interval(self.config.interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                _ = ticker.tick() => {
                    let started = Instant::now();
                    self.tick().await;
                    leader_job_ran(LeaderJob::Cutoff, started.elapsed());
                }
            }
        }
        info!("leader:cutoff: shutdown");
        Ok(())
    }

    async fn tick(&self) {
        if !self.handles.leadership.is_leader(self.handles.self_node_id) {
            return;
        }
        let state = self.handles.raft_state.snapshot();
        let watermark = state.manifest_state.manifest_watermark;
        let committed = state.manifest_state.hlc_cutoff;
        let Some(cutoff) = next_cutoff(
            self.handles.clock.as_ref(),
            self.config.cutoff_lag,
            watermark,
            committed,
        ) else {
            debug!(
                ?watermark,
                ?committed,
                "cutoff would not advance past the watermark or the committed cutoff; skipping"
            );
            metrics::snapshot_creation(SnapshotState::NoopEmptyWindow);
            return;
        };

        let started = Instant::now();
        match self
            .handles
            .intents
            .submit(RaftIntent::AdvanceCutoff { cutoff })
            .await
        {
            Ok(IntentOutcome::Applied { .. }) => {
                metrics::snapshot_creation_step(SnapshotStep::SetCutoff, started.elapsed());
                debug!(?cutoff, "hlc cutoff published");
            }
            Ok(IntentOutcome::AlreadySatisfied) => {
                debug!(?cutoff, "hlc cutoff already at or above this value");
            }
            Ok(IntentOutcome::Superseded { reason }) => {
                debug!(?cutoff, %reason, "hlc cutoff superseded; retrying next tick");
            }
            Err(zslg_consensus::Error::Lifecycle(LifecycleError::Shutdown)) => {}
            Err(e) => {
                let e = Error::from(e);
                warn!(error = %e, ?cutoff, "failed to publish hlc cutoff; retrying next tick");
                metrics::snapshot_creation(e.snapshot_state());
            }
        }
    }
}

/// The cutoff to propose, or `None` when it would not advance: when it sits at
/// or below committed snapshot coverage (`watermark`) or at or below the
/// committed cutoff.
///
/// The committed cutoff never goes down: the integrator turns a non-advancing
/// `AdvanceCutoff` into a no-op, and every Raft member's apply fence rejects a
/// lower one (`validate_cutoff_advance`). Reading it here first means this job
/// only ever proposes an advance. Skipping is routine on a fresh leader whose
/// clock has not yet passed the previous leader's cutoff — expected, not an
/// error (CLAUDE.md §12).
#[must_use]
fn next_cutoff(
    clock: &dyn Clock,
    lag: Duration,
    watermark: Option<Hlc>,
    committed: Option<Hlc>,
) -> Option<Hlc> {
    let cutoff = compute_cutoff(clock, lag);
    // `None < Some(_)`, so this is the higher of the two bounds.
    match watermark.max(committed) {
        Some(floor) if cutoff <= floor => None,
        _ => Some(cutoff),
    }
}

/// `HLC now - lag`, logical component zeroed.
///
/// Zeroing matters: the cutoff is compared against write HLCs, and a cutoff
/// carrying a logical counter would reject or admit writes at the same physical
/// millisecond depending on this leader's local event count.
#[must_use]
fn compute_cutoff(clock: &dyn Clock, lag: Duration) -> Hlc {
    let parts = clock.now().parts();
    let lag_ms = zslg_time::duration_as_ms_clamped(lag);
    Hlc::from_parts(zslg_time::HlcParts {
        physical_ms: parts.physical_ms.saturating_sub(lag_ms),
        logical: 0,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
mod tests {
    use super::*;

    /// Pinned to one HLC.
    struct At(Hlc);

    impl Clock for At {
        fn now(&self) -> Hlc {
            self.0
        }
        fn integrate(&self, peer: Hlc) -> Result<Hlc, zslg_time::Error> {
            Ok(peer)
        }
        fn skew_against(&self, _peer: Hlc) -> Duration {
            Duration::ZERO
        }
    }

    fn at_ms(ms: u64) -> Hlc {
        Hlc::from_parts(zslg_time::HlcParts {
            physical_ms: ms,
            logical: 0,
        })
    }

    #[test]
    fn next_cutoff_never_proposes_at_or_below_the_committed_cutoff() {
        let clock = At(at_ms(1_000));
        let lag = Duration::from_millis(100);
        // now - lag = 900.
        assert_eq!(next_cutoff(&clock, lag, None, None), Some(at_ms(900)));
        assert_eq!(
            next_cutoff(&clock, lag, None, Some(at_ms(899))),
            Some(at_ms(900))
        );
        // A fresh leader whose clock trails the committed cutoff proposes nothing.
        assert_eq!(next_cutoff(&clock, lag, None, Some(at_ms(900))), None);
        assert_eq!(next_cutoff(&clock, lag, None, Some(at_ms(950))), None);
        // The watermark still bounds it too.
        assert_eq!(next_cutoff(&clock, lag, Some(at_ms(900)), None), None);
        assert_eq!(
            next_cutoff(&clock, lag, Some(at_ms(800)), Some(at_ms(850))),
            Some(at_ms(900))
        );
    }
}
