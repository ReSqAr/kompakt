//! The merge rule: given where each stream of a view stands, which stream's
//! next entry is the next entry of the stable order — or that it cannot be
//! known yet.
//!
//! ```text
//!   stream 1:  … 17 | 21 25        next = 21
//!   stream 2:  … 19 |              nothing held; closed through 30
//!   stream 3:  … 12 | 40           next = 40
//!
//!   21 is next: stream 3 continues at 40, stream 2 has closed 30 ≥ 21.
//!   Had stream 2 closed only 20, an entry stamped 20½ could still appear
//!   there, and 21 would have to wait.
//! ```
//!
//! An entry may go out when no stream can still produce one that sorts
//! before it. A stream with a next entry cannot: its stamps increase. A
//! stream without one cannot once it has closed the candidate's stamp.

#![forbid(unsafe_code)]

use kmpk_types::{Hlc, NodeId};

#[cfg(test)]
use proptest as _;

/// Where one stream stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Front {
    pub origin: NodeId,
    /// The stamp of the stream's next usable entry, if it has one.
    pub next: Option<Hlc>,
    /// Every entry of the stream that is not usable yet is stamped above
    /// this. [`Hlc::MAX`] for a stream that is complete.
    pub closed: Hlc,
}

/// The origin whose next entry is next in the stable order, if that is
/// already certain.
#[must_use]
pub fn next(fronts: &[Front]) -> Option<NodeId> {
    let (hlc, origin) = fronts
        .iter()
        .filter_map(|f| f.next.map(|hlc| (hlc, f.origin)))
        .min()?;
    fronts
        .iter()
        .all(|f| f.next.is_some() || f.closed >= hlc)
        .then_some(origin)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn front(origin: u32, next: Option<u64>, closed: u64) -> Front {
        Front {
            origin: NodeId(origin),
            next: next.map(Hlc),
            closed: Hlc(closed),
        }
    }

    #[test]
    fn the_smallest_stamp_goes_when_every_idle_stream_has_closed_it() {
        let fronts = [
            front(1, Some(21), 0),
            front(2, None, 30),
            front(3, Some(40), 0),
        ];
        assert_eq!(next(&fronts), Some(NodeId(1)));
    }

    #[test]
    fn an_idle_stream_that_has_not_closed_the_stamp_holds_it_back() {
        let fronts = [front(1, Some(21), 0), front(2, None, 20)];
        assert_eq!(next(&fronts), None);
    }

    #[test]
    fn equal_stamps_go_by_origin() {
        let fronts = [front(2, Some(21), 0), front(1, Some(21), 0)];
        assert_eq!(next(&fronts), Some(NodeId(1)));
    }

    #[test]
    fn nothing_to_emit() {
        assert_eq!(next(&[front(1, None, u64::MAX)]), None);
        assert_eq!(next(&[]), None);
    }
}
