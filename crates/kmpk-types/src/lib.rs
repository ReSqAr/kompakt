//! The kmpk vocabulary: who is in the cluster, what a view of it is, what a
//! stream and an entry are, where an entry sits in the one total order, and
//! the messages nodes exchange.
//!
//! ```text
//!   view 7 = { members {1,2,3}, origins {1,2,3}, seals of view 6 }
//!     stream (7,1): e1 e2 e3 …      one gapless stream per origin per view,
//!     stream (7,2): e1 e2 …         written only by its origin
//!     stream (7,3): e1 …
//!
//!   total order = by view, then by HLC, then by origin   ([`Position`])
//!               = by HLC, then by origin: a view starts above the stamps
//!                 of the one before ([`View::floor`])
//! ```
//!
//! A view lasts until a node fails, restarts, joins or leaves. Changing it
//! seals every stream of the old view at a length the cluster agrees on, so
//! the old view's entries are a fixed, finite set that sorts before the new
//! view's.

#![forbid(unsafe_code)]

mod hlc;
mod msg;

pub use hlc::Hlc;
pub use msg::{Announce, Ballot, Msg};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// A node's identity. Tied to its disk: a node that lost its disk rejoins
/// under a new id, because the promises it made are gone with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct NodeId(pub u32);

/// A view's number. Views are numbered from 1, without gaps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ViewNo(pub u64);

impl ViewNo {
    /// The view after this one.
    #[must_use]
    pub fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

/// One origin's stream in one view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct StreamId {
    pub view: ViewNo,
    pub origin: NodeId,
}

/// One write: its origin's stamp and the caller's bytes. All the events of
/// one `write` call travel in one entry, which is what makes them atomic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub hlc: Hlc,
    pub payload: Bytes,
}

/// Where an entry sits in the total order. The field order is the order.
///
/// Unique because an origin's stamps strictly increase within a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Position {
    pub view: ViewNo,
    pub hlc: Hlc,
    pub origin: NodeId,
}

/// A cluster configuration and the fixed end of the one before it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct View {
    pub no: ViewNo,
    /// Who votes and whose durable copies count towards a quorum.
    pub members: BTreeSet<NodeId>,
    /// The members that write a stream in this view. A member that was not
    /// reachable when the view was formed is left out, so that its silence
    /// does not hold the stable order back.
    pub origins: BTreeSet<NodeId>,
    /// The length each stream of the previous view was sealed at. Entries
    /// above a seal were never acknowledged and are dropped.
    pub seals: BTreeMap<NodeId, u64>,
    /// No entry of the previous views is stamped above this, and every entry
    /// of this view is: stamps increase along the whole stable order, not
    /// only inside a view.
    pub floor: Hlc,
}

impl View {
    /// The first view of a new cluster: every member writes, nothing is
    /// sealed.
    #[must_use]
    pub fn genesis(members: BTreeSet<NodeId>) -> Self {
        Self {
            no: ViewNo(1),
            origins: members.clone(),
            members,
            seals: BTreeMap::new(),
            floor: Hlc::ZERO,
        }
    }

    /// How many members make a quorum: more than half.
    #[must_use]
    pub fn quorum(&self) -> usize {
        (self.members.len() / 2).saturating_add(1)
    }
}

/// How far the stable order has been handed out: the view being drained and,
/// per stream of it, how many entries have gone. Whoever consumes the stable
/// order stores this with what it built from it, and hands it back on restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    pub view: ViewNo,
    pub emitted: BTreeMap<NodeId, u64>,
    /// How many entries the stable order holds up to here, over all views.
    pub index: u64,
}

impl Cursor {
    /// Before the first entry of the first view.
    #[must_use]
    pub fn start() -> Self {
        Self {
            view: ViewNo(1),
            emitted: BTreeMap::new(),
            index: 0,
        }
    }
}
