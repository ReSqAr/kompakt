//! Sizing and overflow policy of a fan-out.

use std::num::NonZeroUsize;
use std::time::Duration;

/// What the distribution thread does when a subscriber's queue is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowPolicy {
    /// Wait for the slowest subscriber. The data queue backpressures the
    /// producer while the element is delivered.
    Block,
    /// Drop a subscriber whose queue is full or whose consumer is gone.
    Shed,
}

/// The three queue bounds of a fan-out, and how long it batches. The overflow
/// policy is not here: it is a semantic choice, not sizing, and every
/// constructor takes it explicitly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FanoutConfig {
    /// Elements queued between the producer and the distribution thread.
    pub data_cap: NonZeroUsize,
    /// Registrations queued before `subscribe` reports `Full`.
    pub register_cap: NonZeroUsize,
    /// Per-subscriber queue depth: the lag a `Shed` subscriber may build up.
    pub sub_cap: NonZeroUsize,
    /// Batch what follows an idle spell. `None` distributes at once.
    pub linger: Option<Linger>,
}

/// Holding the first element after an idle spell back, so that subscribers are
/// woken once for a burst rather than once per element.
///
/// What was held goes out at once. A `Shed` subscriber's queue needs room for
/// it on top of what it needs without a linger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Linger {
    /// The longest it waits.
    pub time: Duration,
    /// With this many elements held it waits no longer. Below `data_cap`, so
    /// that a producer never finds the queue full because of the wait.
    pub elements: NonZeroUsize,
}

impl FanoutConfig {
    const DEFAULT_CAP: NonZeroUsize = NonZeroUsize::new(1024).expect("nonzero");

    /// The default data and registration bounds with the given subscriber depth.
    #[must_use]
    pub const fn with_sub_cap(sub_cap: NonZeroUsize) -> Self {
        Self {
            data_cap: Self::DEFAULT_CAP,
            register_cap: Self::DEFAULT_CAP,
            sub_cap,
            linger: None,
        }
    }
}

impl Default for FanoutConfig {
    fn default() -> Self {
        Self::with_sub_cap(Self::DEFAULT_CAP)
    }
}
