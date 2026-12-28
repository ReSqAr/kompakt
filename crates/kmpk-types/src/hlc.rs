use serde::{Deserialize, Serialize};

/// A hybrid logical clock stamp: 48 bits of milliseconds, 16 of counter, so
/// that comparing the `u64`s compares `(physical, logical)`.
///
/// Stamps order entries of different origins inside a view. A clock that
/// runs fast or slow changes how long entries take to become stable, never
/// which order they end up in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Hlc(pub u64);

const LOGICAL_BITS: u32 = 16;

impl Hlc {
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self(u64::MAX);

    /// The first stamp of a millisecond.
    #[must_use]
    pub fn from_millis(ms: u64) -> Self {
        Self(ms.checked_shl(LOGICAL_BITS).unwrap_or(u64::MAX))
    }

    #[must_use]
    pub fn millis(self) -> u64 {
        self.0 >> LOGICAL_BITS
    }

    /// The stamp right after this one.
    #[must_use]
    pub fn succ(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// The stamp right before this one.
    #[must_use]
    pub fn pred(self) -> Self {
        Self(self.0.saturating_sub(1))
    }
}
