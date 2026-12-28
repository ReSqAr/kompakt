use crate::{Entry, Hlc, NodeId, StreamId, View, ViewNo};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// What an origin says about its own stream: the first `commit` entries are
/// durable on a quorum, and every entry after them is stamped above `closed`.
///
/// The second half is what lets a reader stop waiting: once every origin has
/// closed a stamp, nothing can still appear at or below it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Announce {
    pub commit: u64,
    pub closed: Hlc,
}

/// A proposal number for the next view. Higher wins; the node breaks ties.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Ballot {
    pub round: u64,
    pub node: NodeId,
}

/// Everything one node says to another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Msg {
    /// Origin to peer: entries `first_seq..` of the origin's stream, and where
    /// the stream stands. Empty `entries` is a heartbeat.
    Append {
        stream: StreamId,
        first_seq: u64,
        entries: Vec<Entry>,
        announce: Announce,
        /// The sender's clock, so that the receiver's moves past it.
        now: Hlc,
    },
    /// Peer to origin: the first `durable` entries of `stream` are on my disk.
    /// `mine` is the sender's own stream in the same view, so that an idle
    /// node closes stamps at the pace of the traffic it sees.
    AppendAck {
        stream: StreamId,
        durable: u64,
        mine: Option<Announce>,
        now: Hlc,
    },
    /// "Stop taking entries for the view before `view`, and tell me how long
    /// your copies of its streams are."
    Prepare {
        view: ViewNo,
        ballot: Ballot,
    },
    /// The answer: the sender takes no more entries in the old view. `lens`
    /// are its durable stream lengths there, fixed from now on, each with
    /// the stamp of the stream's last entry.
    Promise {
        view: ViewNo,
        ballot: Ballot,
        accepted: Option<(Ballot, View)>,
        lens: BTreeMap<NodeId, (u64, Hlc)>,
    },
    Accept {
        ballot: Ballot,
        view: View,
    },
    Accepted {
        view: ViewNo,
        ballot: Ballot,
    },
    /// "My view is behind yours: send me the views after `after`."
    GetViews {
        after: ViewNo,
    },
    /// Decided views, in order. Also how a decision is announced.
    Views {
        views: Vec<View>,
    },
    /// "Send me entries `from..` of this sealed stream."
    Fetch {
        stream: StreamId,
        from: u64,
    },
    /// The answer to [`Msg::Fetch`]: what the sender has of it.
    Entries {
        stream: StreamId,
        first_seq: u64,
        entries: Vec<Entry>,
    },
}
