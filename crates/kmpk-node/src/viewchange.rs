//! Sealing a view and agreeing on the next.
//!
//! A view changes when a node is suspected dead, restarts, joins or leaves —
//! never in steady state. The change is one round of Paxos over the value
//! "the next view":
//!
//! ```text
//!   proposer                         members of the current view
//!   Prepare{view n+1, ballot} ─────▶ promise: take no more entries in view n;
//!                             ◀───── Promise{how long my copies of its streams are}
//!   from a quorum: seal each stream at the longest copy reported
//!   Accept{view n+1 = members, origins, seals} ─▶ fetch what is missing below
//!                             ◀───── Accepted   the seals, then accept
//!   from a quorum: decided ── Views{[view n+1]} ─▶ everyone
//! ```
//!
//! Why the seal is safe: an acknowledged entry is on the disks of a quorum,
//! every quorum shares a node with the quorum that promised, and that node
//! reported the entry before it stopped taking entries. So every acknowledged
//! entry is below the seal, and anything above was never acknowledged.
//!
//! Why accepting waits for the entries: a seal may name an entry only one
//! node holds. A decision is a quorum of accepts, so once the view is decided
//! a quorum holds everything below the seals, and the loss of a minority
//! cannot leave a hole in the stable order.
//!
//! When the membership changes, the new members must accept as well, a
//! quorum of them: what the old members hold is then also held by a quorum
//! of the new ones before the old ones may go.
//!
//! Writes keep being acknowledged while a node is merely suspected; they
//! pause only between the promises and the decision, and those above a seal
//! are written again in the new view by their origin.

use crate::replicate::Origin;
use crate::stream::Stream;
use crate::{Deferred, Effect, Node, StoreOp};
use kmpk_types::{Ballot, Hlc, Msg, NodeId, Position, StreamId, View, ViewNo};
use std::collections::{BTreeMap, BTreeSet};

type Promise = (Option<(Ballot, View)>, BTreeMap<NodeId, (u64, Hlc)>);

#[derive(Debug)]
struct Proposer {
    ballot: Ballot,
    promises: BTreeMap<NodeId, Promise>,
    /// Until when to wait for members beyond a quorum.
    collect_until: u64,
    deadline: u64,
    accepting: Option<(View, BTreeSet<NodeId>)>,
}

/// An `Accept` this node will answer once it holds what the view seals.
#[derive(Debug)]
pub(crate) struct PendingAccept {
    ballot: Ballot,
    pub(crate) view: View,
    from: NodeId,
}

#[derive(Debug, Default)]
pub(crate) struct Voting {
    promised: Option<Ballot>,
    accepted: Option<(Ballot, View)>,
    pub(crate) pending: Option<PendingAccept>,
    proposer: Option<Proposer>,
    /// The membership an operator asked for.
    pub(crate) reconfigure: Option<BTreeSet<NodeId>>,
    max_round: u64,
    fenced_since: Option<u64>,
    next_try: u64,
    attempts: u64,
}

impl Voting {
    pub(crate) fn restore(
        &mut self,
        promised: Option<Ballot>,
        accepted: Option<(Ballot, View)>,
        now: u64,
    ) {
        self.max_round = promised.map_or(0, |b| b.round);
        self.fenced_since = promised.map(|_| now);
        self.promised = promised;
        self.accepted = accepted;
    }

    /// Whether this node has promised to take no more entries in its view.
    pub(crate) fn fenced(&self) -> bool {
        self.promised.is_some()
    }

    fn reset(&mut self, now: u64, members: &BTreeSet<NodeId>) {
        let reconfigure = self.reconfigure.take().filter(|want| want != members);
        *self = Self {
            reconfigure,
            next_try: now,
            ..Self::default()
        };
    }
}

impl Node {
    /// A delay that differs between nodes and attempts, so that two
    /// proposers do not keep colliding.
    fn jitter(&self) -> u64 {
        let seed = u64::from(self.cfg.id.0)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add(self.voting.attempts.wrapping_mul(0xBF58_476D_1CE4_E5B9));
        (seed >> 33) % self.cfg.viewchange_ms.max(1)
    }

    pub(crate) fn drive_viewchange(&mut self, out: &mut Vec<Effect>) {
        let me = self.cfg.id;
        let member = self.view().is_some_and(|v| v.members.contains(&me));
        if !member {
            // In no view, or not in this one: keep asking, to hear of a view
            // that includes this node.
            if self.now >= self.voting.next_try {
                self.voting.next_try = self.now.saturating_add(self.cfg.viewchange_ms);
                self.ask_for_views(out);
            }
            return;
        }
        self.try_propose(out);
        let Some(view) = self.view() else { return };
        let timed_out = self
            .voting
            .proposer
            .as_ref()
            .is_some_and(|p| self.now >= p.deadline);
        if self.voting.proposer.is_some() && !timed_out {
            return;
        }
        let suspect = view.origins.iter().any(|o| {
            *o != me
                && self
                    .last_heard
                    .get(o)
                    .is_none_or(|&at| self.now.saturating_sub(at) >= self.cfg.suspect_ms)
        });
        let takeover = self
            .cfg
            .viewchange_ms
            .saturating_mul(2)
            .saturating_add(self.jitter());
        let stuck = self
            .voting
            .fenced_since
            .is_some_and(|at| self.now.saturating_sub(at) >= takeover);
        let wants_change = self
            .voting
            .reconfigure
            .as_ref()
            .is_some_and(|want| *want != view.members);
        // A member that writes no stream: left out of the view, or restarted
        // in a view it wrote in before.
        let idle = self.origin.is_none();
        if (timed_out || suspect || stuck || wants_change || idle)
            && self.now >= self.voting.next_try
        {
            self.start_proposal(out);
        }
    }

    fn start_proposal(&mut self, out: &mut Vec<Effect>) {
        let Some(members) = self.view().map(|v| v.members.clone()) else {
            return;
        };
        self.voting.attempts = self.voting.attempts.saturating_add(1);
        self.voting.max_round = self.voting.max_round.saturating_add(1);
        let ballot = Ballot {
            round: self.voting.max_round,
            node: self.cfg.id,
        };
        let deadline = self
            .now
            .saturating_add(self.cfg.viewchange_ms)
            .saturating_add(self.jitter());
        self.voting.next_try = deadline;
        self.voting.proposer = Some(Proposer {
            ballot,
            promises: BTreeMap::new(),
            collect_until: self.now.saturating_add(self.cfg.grace_ms),
            deadline,
            accepting: None,
        });
        // The ballot leaves only once it is on disk as promised. A node that
        // crashed having used a ballot it does not remember would use it
        // again for another view, and two quorums could accept different
        // views under one ballot.
        self.promise(ballot);
        self.store_voting(out);
        let view = self.cur.next();
        for to in members {
            let msg = Msg::Prepare { view, ballot };
            self.defer(Deferred::Send { to, msg }, out);
        }
    }

    /// Whether a message about `view` is about the next view; if not, the
    /// side that is behind is helped along.
    fn about_next_view(&mut self, from: NodeId, view: ViewNo, out: &mut Vec<Effect>) -> bool {
        if view <= self.cur {
            self.send_views(from, ViewNo(view.0.saturating_sub(1)), out);
            return false;
        }
        if view > self.cur.next() {
            self.send(from, Msg::GetViews { after: self.cur }, out);
            return false;
        }
        true
    }

    /// Give way to a ballot at least as high as any promised so far. `false`
    /// if a higher one was promised.
    fn promise(&mut self, ballot: Ballot) -> bool {
        self.voting.max_round = self.voting.max_round.max(ballot.round);
        if self.voting.promised.is_some_and(|p| ballot < p) {
            return false;
        }
        if self
            .voting
            .proposer
            .as_ref()
            .is_some_and(|p| p.ballot < ballot)
        {
            // Someone else is ahead: let them finish, and take over only if
            // they do not.
            self.voting.proposer = None;
            let wait = self.cfg.viewchange_ms.saturating_add(self.jitter());
            self.voting.next_try = self.now.saturating_add(wait);
        }
        if self
            .voting
            .pending
            .as_ref()
            .is_some_and(|p| p.ballot < ballot)
        {
            self.voting.pending = None;
        }
        self.voting.promised = Some(ballot);
        self.voting.fenced_since.get_or_insert(self.now);
        true
    }

    fn store_voting(&mut self, out: &mut Vec<Effect>) {
        let op = StoreOp::Voting {
            promised: self.voting.promised,
            accepted: self.voting.accepted.clone(),
        };
        self.store(op, out);
    }

    pub(crate) fn on_prepare(
        &mut self,
        from: NodeId,
        view: ViewNo,
        ballot: Ballot,
        out: &mut Vec<Effect>,
    ) {
        if !self.about_next_view(from, view, out) {
            return;
        }
        let Some(current) = self.view() else { return };
        if !current.members.contains(&self.cfg.id) {
            return;
        }
        // The lengths as they are now: nothing is appended to this view's
        // streams once the promise is made, and the promise leaves only
        // after everything appended before it is on disk.
        let lens: BTreeMap<NodeId, (u64, Hlc)> = current
            .origins
            .iter()
            .map(|&origin| {
                let id = StreamId {
                    view: self.cur,
                    origin,
                };
                let held = self.streams.get(&id);
                (origin, held.map_or((0, Hlc::ZERO), |s| (s.len, s.last_hlc)))
            })
            .collect();
        if !self.promise(ballot) {
            return;
        }
        self.store_voting(out);
        let msg = Msg::Promise {
            view,
            ballot,
            accepted: self.voting.accepted.clone(),
            lens,
        };
        self.defer(Deferred::Send { to: from, msg }, out);
    }

    pub(crate) fn on_promise(
        &mut self,
        from: NodeId,
        view: ViewNo,
        ballot: Ballot,
        accepted: Option<(Ballot, View)>,
        lens: BTreeMap<NodeId, (u64, Hlc)>,
    ) {
        if view != self.cur.next() {
            return;
        }
        if let Some(proposer) = self.voting.proposer.as_mut()
            && proposer.ballot == ballot
            && proposer.accepting.is_none()
        {
            proposer.promises.insert(from, (accepted, lens));
        }
    }

    /// With a quorum of promises, and the rest in or given up on: propose.
    fn try_propose(&mut self, out: &mut Vec<Effect>) {
        let Some(view) = self.view() else { return };
        let Some(proposer) = self.voting.proposer.as_ref() else {
            return;
        };
        let promised = proposer.promises.len();
        let waited = promised == view.members.len() || self.now >= proposer.collect_until;
        if proposer.accepting.is_some() || promised < view.quorum() || !waited {
            return;
        }
        // A view someone may already have accepted must be proposed again.
        let adopted = proposer
            .promises
            .values()
            .filter_map(|(accepted, _)| accepted.as_ref())
            .max_by_key(|(ballot, _)| *ballot)
            .map(|(_, view)| view.clone());
        let next = adopted.unwrap_or_else(|| {
            let members = self
                .voting
                .reconfigure
                .clone()
                .unwrap_or_else(|| view.members.clone());
            let origins = proposer
                .promises
                .keys()
                .copied()
                .filter(|n| members.contains(n))
                .collect();
            // Seal each stream at the longest copy reported; the view starts
            // above the stamp of every entry that leaves below a seal.
            let longest: BTreeMap<NodeId, (u64, Hlc)> = view
                .origins
                .iter()
                .map(|&origin| {
                    let longest = proposer
                        .promises
                        .values()
                        .filter_map(|(_, lens)| lens.get(&origin).copied())
                        .max()
                        .unwrap_or((0, Hlc::ZERO));
                    (origin, longest)
                })
                .collect();
            let seals = longest.iter().map(|(&o, &(len, _))| (o, len)).collect();
            let floor = longest
                .values()
                .map(|&(_, hlc)| hlc)
                .max()
                .unwrap_or(Hlc::ZERO)
                .max(view.floor);
            View {
                no: view.no.next(),
                members,
                origins,
                seals,
                floor,
            }
        });
        let ballot = proposer.ballot;
        let to: BTreeSet<NodeId> = view.members.union(&next.members).copied().collect();
        if let Some(proposer) = self.voting.proposer.as_mut() {
            proposer.accepting = Some((next.clone(), BTreeSet::new()));
        }
        for to in to {
            let msg = Msg::Accept {
                ballot,
                view: next.clone(),
            };
            self.send(to, msg, out);
        }
    }

    pub(crate) fn on_accept(
        &mut self,
        from: NodeId,
        ballot: Ballot,
        view: View,
        out: &mut Vec<Effect>,
    ) {
        if !self.about_next_view(from, view.no, out) {
            return;
        }
        let me = self.cfg.id;
        let votes = self.view().is_some_and(|v| v.members.contains(&me));
        if votes {
            let before = self.voting.promised;
            if !self.promise(ballot) {
                return;
            }
            if before != self.voting.promised {
                self.store_voting(out);
            }
        } else if !view.members.contains(&me) {
            return;
        }
        self.voting.pending = Some(PendingAccept { ballot, view, from });
    }

    /// Answer a pending `Accept` once everything below its seals is held.
    pub(crate) fn try_accept(&mut self, out: &mut Vec<Effect>) {
        if self.voting.pending.is_none() || !self.holds_everything() {
            return;
        }
        let Some(pending) = self.voting.pending.take() else {
            return;
        };
        let me = self.cfg.id;
        let msg = Msg::Accepted {
            view: pending.view.no,
            ballot: pending.ballot,
        };
        if self.view().is_some_and(|v| v.members.contains(&me)) {
            self.voting.accepted = Some((pending.ballot, pending.view));
            self.store_voting(out);
        }
        self.defer(
            Deferred::Send {
                to: pending.from,
                msg,
            },
            out,
        );
    }

    pub(crate) fn on_accepted(
        &mut self,
        from: NodeId,
        view: ViewNo,
        ballot: Ballot,
        out: &mut Vec<Effect>,
    ) {
        let Some(current) = self.views.get(&self.cur) else {
            return;
        };
        let Some(proposer) = self.voting.proposer.as_mut() else {
            return;
        };
        let Some((next, accepted)) = proposer.accepting.as_mut() else {
            return;
        };
        if proposer.ballot != ballot || next.no != view {
            return;
        }
        accepted.insert(from);
        let old = accepted.intersection(&current.members).count();
        let new = accepted.intersection(&next.members).count();
        if old < current.quorum() || new < next.quorum() {
            return;
        }
        let next = next.clone();
        let tell: BTreeSet<NodeId> = current.members.union(&next.members).copied().collect();
        self.install(next.clone(), out);
        for to in tell {
            if to != self.cfg.id {
                let views = vec![next.clone()];
                self.send(to, Msg::Views { views }, out);
            }
        }
    }

    /// Enter a decided view: seal the streams of the one before, settle the
    /// writes that were waiting in it, and start a stream if this node
    /// writes one.
    pub(crate) fn install(&mut self, view: View, out: &mut Vec<Effect>) {
        let me = self.cfg.id;
        let old = self.cur;
        self.store(StoreOp::View(view.clone()), out);
        let installed_gen = self.r#gen;

        let mut cut_off = Vec::new();
        let old_origins = self.views.get(&old).map(|v| v.origins.clone());
        for origin in old_origins.unwrap_or_default() {
            let seal = view.seals.get(&origin).copied().unwrap_or(0);
            let id = StreamId { view: old, origin };
            let Some(stream) = self.streams.get_mut(&id) else {
                continue;
            };
            if stream.len <= seal {
                continue;
            }
            if origin == me {
                cut_off = stream.tail_from(seal.saturating_add(1), usize::MAX);
            }
            stream.truncate(seal);
            self.store(
                StoreOp::Truncate {
                    stream: id,
                    len: seal,
                },
                out,
            );
        }

        // Writes at or below the seal are in the log for good; those above
        // never were, and go in again.
        if let Some(origin) = self.origin.take() {
            let seal = view.seals.get(&me).copied().unwrap_or(0);
            let mut again = Vec::new();
            for pending in origin.pending {
                if pending.seq <= seal {
                    out.push(Effect::WriteDone {
                        req: pending.req,
                        at: Position {
                            view: old,
                            hlc: pending.hlc,
                            origin: me,
                        },
                    });
                } else if let Some(entry) = usize::try_from(pending.seq.saturating_sub(seal))
                    .ok()
                    .and_then(|n| cut_off.get(n.saturating_sub(1)))
                {
                    again.push((pending.req, entry.payload.clone()));
                }
            }
            for write in again.into_iter().rev() {
                self.queued.push_front(write);
            }
        }

        self.cur = view.no;
        self.clock.observe(view.floor);
        self.voting.reset(self.now, &view.members);
        self.catchup.clear();
        let member = view.members.contains(&me);
        let writes = member && view.origins.contains(&me) && view.no > self.boot_view;
        if writes {
            self.origin = Some(Origin::new(me, &view, self.now, installed_gen));
            self.streams
                .entry(StreamId {
                    view: view.no,
                    origin: me,
                })
                .or_insert_with(Stream::empty);
        }
        self.views.insert(view.no, view);
        self.reset_heard();
        self.dirty = true;
        let queued: Vec<_> = self.queued.drain(..).collect();
        for (req, payload) in queued {
            if writes {
                self.append_own(req, payload, out);
            } else if member {
                self.queued.push_back((req, payload));
            } else {
                out.push(Effect::WriteFailed { req });
            }
        }
    }
}
