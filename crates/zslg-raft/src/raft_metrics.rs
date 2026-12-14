//! The engine's live view of itself: leader, term, membership, applied index.
//! Background watchers (peer registration, state gauges) read it without
//! needing the node that owns the engine.

use raft_kit::RaftMetrics;
use raft_kit::alias::WatchReceiverOf;
use zslg_raft_types::TypeConfig;

/// The engine's metrics channel: `borrow_watched()` for the current value,
/// `changed()` to wait for the next. openraft's receiver wraps tokio's and does
/// not expose it.
pub type MetricsReceiver = WatchReceiverOf<TypeConfig, RaftMetrics<TypeConfig>>;

pub trait RaftMetricsSource: Send + Sync + 'static {
    /// A receiver primed with the current metrics; notified on every change.
    #[must_use]
    fn metrics(&self) -> MetricsReceiver;
}
