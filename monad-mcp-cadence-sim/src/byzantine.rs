// Copyright (C) 2025 Category Labs, Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

//! Byzantine validators.
//!
//! A Byzantine node runs the honest runtime, but every message it sends to a
//! peer passes through its [`Behaviour`], which can drop, delay, duplicate or
//! rewrite it, and inject messages of its own, at its lifecycle events or at
//! wake-ups it asks for. Messages to itself bypass the behaviour, so its own
//! runtime stays consistent. With repeats on, the repeats of its runtime's
//! messages pass through the behaviour as well.
//!
//! Forged messages carry real signatures, made with the node's own key, so
//! honest nodes accept them. The slot messages keep their fields private to
//! the protocol crate; a forged batch vote is built through its wire form
//! (RLP), as an attacker would craft the bytes.

use std::{sync::Arc, time::Duration};

use alloy_rlp::RlpEncodable;
use cadence::{
    CadenceMessage,
    slot::chorus::{BatchVoteMsg, ChorusMessage, Entry},
    types::{ProposalId, VoteMsg},
};
use monad_mcp_cadence::{spec::proposal::ProposalHeader as _, stub as cadence};
use monad_mcp_common::{
    Lane, ProposalScope, Slot, SlotLifecycle, Timestamp,
    stub::{KeyPair, NodeCredential, NodeId, Signature},
};
use monad_mcp_epoch::stub::EpochHandle;

use crate::{
    da::{DaAnnouncement, mock_header, mock_payload},
    node::SimMessage,
};

/// One message of a Byzantine node for one peer, sent after `delay`.
pub(crate) struct Delivery<M> {
    pub(crate) to: NodeId,
    pub(crate) message: SimMessage<M>,
    pub(crate) delay: Duration,
}

/// What a behaviour sends, and to whom it can.
pub struct Outbox<M> {
    me: NodeId,
    // the validators but this node, in index order
    peers: Vec<NodeId>,
    sends: Vec<Delivery<M>>,
}

impl<M: Clone> Outbox<M> {
    pub(crate) fn new(me: NodeId, peers: Vec<NodeId>) -> Self {
        Self {
            me,
            peers,
            sends: Vec::new(),
        }
    }

    pub fn me(&self) -> NodeId {
        self.me
    }

    pub fn peers(&self) -> &[NodeId] {
        &self.peers
    }

    pub fn send(&mut self, to: NodeId, message: SimMessage<M>) {
        self.send_after(Duration::ZERO, to, message);
    }

    pub fn send_after(&mut self, delay: Duration, to: NodeId, message: SimMessage<M>) {
        self.sends.push(Delivery { to, message, delay });
    }

    pub fn broadcast(&mut self, message: SimMessage<M>) {
        for to in self.peers.clone() {
            self.send(to, message.clone());
        }
    }

    pub(crate) fn take(&mut self) -> Vec<Delivery<M>> {
        std::mem::take(&mut self.sends)
    }
}

/// The deviation of a Byzantine node from the protocol. Every hook may send
/// through the outbox; the defaults behave honestly.
pub trait Behaviour<M: Clone>: Send {
    /// A message of the node's runtime or DA layer for the peer `to`.
    fn on_send(&mut self, now: Timestamp, to: NodeId, message: SimMessage<M>, out: &mut Outbox<M>) {
        let _ = now;
        out.send(to, message);
    }

    /// A slot lifecycle event of the node's runtime.
    fn on_lifecycle(&mut self, now: Timestamp, event: SlotLifecycle, out: &mut Outbox<M>) {
        let _ = (now, event, out);
    }

    /// When the behaviour wants [`Self::on_wake`] next.
    fn next_wake(&self) -> Option<Timestamp> {
        None
    }

    fn on_wake(&mut self, now: Timestamp, out: &mut Outbox<M>) {
        let _ = (now, out);
    }
}

/// A behaviour from a closure over [`Behaviour::on_send`].
pub struct Rewrite<F>(pub F);

impl<M: Clone, F> Behaviour<M> for Rewrite<F>
where
    F: FnMut(Timestamp, NodeId, SimMessage<M>, &mut Outbox<M>) + Send,
{
    fn on_send(&mut self, now: Timestamp, to: NodeId, message: SimMessage<M>, out: &mut Outbox<M>) {
        (self.0)(now, to, message, out);
    }
}

/// Sends nothing from `after` on: a crash.
pub struct Silent {
    after: Timestamp,
}

impl Silent {
    pub fn always() -> Self {
        Self::after(Timestamp::GENESIS)
    }

    pub fn after(after: Timestamp) -> Self {
        Self { after }
    }
}

impl<M: Clone> Behaviour<M> for Silent {
    fn on_send(&mut self, now: Timestamp, to: NodeId, message: SimMessage<M>, out: &mut Outbox<M>) {
        if now < self.after {
            out.send(to, message);
        }
    }
}

/// The batch vote of `voter` for `slot` with `entries`, one per lane, each
/// signed with `key`. Built through the wire form: the message keeps its
/// fields private to the protocol crate.
pub fn signed_batch_vote(slot: Slot, entries: Vec<Entry>, key: &KeyPair) -> BatchVoteMsg {
    #[derive(RlpEncodable)]
    struct SignedEntry {
        entry: Entry,
        signature: Signature,
    }
    #[derive(RlpEncodable)]
    struct BatchVote {
        slot: Slot,
        votes: Vec<SignedEntry>,
    }

    let votes = entries.into_iter().enumerate().map(|(lane, entry)| {
        let lane = Lane::new_unchecked(u8::try_from(lane).expect("few lanes"));
        let scope = ProposalScope::new(slot, lane);
        let VoteMsg {
            vote, signature, ..
        } = VoteMsg::new_signed(scope, entry, key);
        SignedEntry {
            entry: vote,
            signature,
        }
    });
    let wire = BatchVote {
        slot,
        votes: votes.collect(),
    };
    let bytes = alloy_rlp::encode(&wire);
    alloy_rlp::decode_exact(&bytes).expect("the layout of a batch vote")
}

/// The pid of the mock proposal of `proposer` at `(slot, lane)`, the one the
/// proposal flow of this crate seals (see [`crate::da`]).
pub fn mock_pid(proposer: NodeId, slot: Slot, lane: Lane) -> ProposalId {
    let payload = mock_payload(proposer, slot, lane);
    mock_header(proposer, slot, lane, &payload).pid()
}

type ChorusWire<CM> = CadenceMessage<ChorusMessage, CM>;

// the batch vote in a message, if it is one
fn batch_vote<CM>(message: &SimMessage<ChorusWire<CM>>) -> Option<&BatchVoteMsg> {
    match message {
        SimMessage::Cadence(CadenceMessage::Slot(ChorusMessage::BatchVote(vote))) => Some(vote),
        _ => None,
    }
}

fn wire<CM>(vote: BatchVoteMsg) -> SimMessage<ChorusWire<CM>> {
    SimMessage::Cadence(CadenceMessage::Slot(ChorusMessage::BatchVote(vote)))
}

/// Equivocates on its batch votes: to the first half of its peers (in
/// validator order) it votes positive on every lane with a proposer, for the
/// pid it saw or else the mock pid of the lane's proposer; to the other half
/// it votes ⊥ on every lane. Everything else is sent unchanged.
pub struct Equivocate {
    key: Arc<KeyPair>,
    epoch_handle: EpochHandle,
}

impl Equivocate {
    pub fn new(credential: &NodeCredential, epoch_handle: EpochHandle) -> Self {
        let key = credential.vote_key.clone();
        Self { key, epoch_handle }
    }

    fn positive(&self, vote: &BatchVoteMsg) -> Vec<Entry> {
        let slot = vote.slot();
        let proposers = self.epoch_handle.proposers_at(slot).ok();
        let votes = vote.clone().split();
        let entries = votes.into_iter().map(|vote| {
            let lane = vote.scope.lane;
            match (
                vote.vote,
                proposers.as_ref().and_then(|set| set.proposer(lane)),
            ) {
                (Entry::Positive(pid), _) => Entry::Positive(pid),
                (Entry::Negative, Some(proposer)) => {
                    Entry::Positive(mock_pid(proposer, slot, lane))
                }
                (Entry::Negative, None) => Entry::Negative,
            }
        });
        entries.collect()
    }
}

impl<CM: Clone + Send> Behaviour<ChorusWire<CM>> for Equivocate {
    fn on_send(
        &mut self,
        _now: Timestamp,
        to: NodeId,
        message: SimMessage<ChorusWire<CM>>,
        out: &mut Outbox<ChorusWire<CM>>,
    ) {
        let Some(vote) = batch_vote(&message) else {
            out.send(to, message);
            return;
        };
        let half = out.peers().len().div_ceil(2);
        let positive_side = out.peers()[..half].contains(&to);
        let lanes = vote.clone().split().len();
        let entries = match positive_side {
            true => self.positive(vote),
            false => vec![Entry::Negative; lanes],
        };
        out.send(to, wire(signed_batch_vote(vote.slot(), entries, &self.key)));
    }
}

/// From slot 0 on, at the deadline of every slot (by `deadline_of`, opened
/// locally or not), broadcasts a batch vote positive on `lane` and ⊥ on the
/// others. The pid is the mock pid of the lane's proposer; where that is
/// this node, it also broadcasts the signed header, so the DA and header
/// checks of the receivers pass. Its runtime's own batch votes are dropped;
/// everything else is sent unchanged. A lane without a proposer gets ⊥: a
/// positive entry there would void the whole vote.
///
/// After a stall, this vote plus a delayed honest ⊥ vote leaves a receiver
/// with 2f ⊥ and one positive vote on the lane: the backlog attack.
///
/// [`Self::target`] picks the positive lane per slot instead (see
/// [`Target`]). [`Self::resend`] has it send each of these messages again,
/// so that they survive a stall that drops messages, as an attacker would.
/// The lane a [`PositiveForEverything`] node votes positive on, per slot.
#[derive(Clone, Copy, Debug)]
pub enum Target {
    /// this lane, whoever proposes it
    Lane(Lane),
    /// the lane it proposes itself; in a slot where it proposes none, every
    /// entry is ⊥
    Own,
    /// the first lane another node proposes
    Other,
}

pub struct PositiveForEverything {
    me: NodeId,
    key: Arc<KeyPair>,
    epoch_handle: EpochHandle,
    target: Target,
    deadline_of: Box<dyn Fn(Slot) -> Timestamp + Send>,
    next: Slot,
    // (interval, copies): each message is sent again `copies` times
    resend: (Duration, u32),
    // drop the runtime's fast-path certificates and commit votes too
    withhold_fast_path: bool,
}

impl PositiveForEverything {
    pub fn new(
        credential: &NodeCredential,
        epoch_handle: EpochHandle,
        lane: Lane,
        deadline_of: impl Fn(Slot) -> Timestamp + Send + 'static,
    ) -> Self {
        Self {
            me: credential.node_id,
            key: credential.vote_key.clone(),
            epoch_handle,
            target: Target::Lane(lane),
            deadline_of: Box::new(deadline_of),
            next: Slot(0),
            resend: (Duration::ZERO, 0),
            withhold_fast_path: false,
        }
    }

    /// Also drop the fast-path messages of its runtime (fast blocks, fast
    /// commit votes and certificates), not only its batch votes: its runtime
    /// hears every honest vote, so it would otherwise relay the `⊥`
    /// certificates the attack keeps the correct nodes from forming.
    pub fn withhold_fast_path(mut self) -> Self {
        self.withhold_fast_path = true;
        self
    }

    /// Pick the positive lane of each slot by `target`.
    pub fn target(mut self, target: Target) -> Self {
        self.target = target;
        self
    }

    /// Send each forged message `copies` more times, `every` apart.
    pub fn resend(mut self, every: Duration, copies: u32) -> Self {
        self.resend = (every, copies);
        self
    }

    fn broadcast<CM: Clone>(
        &self,
        message: SimMessage<ChorusWire<CM>>,
        out: &mut Outbox<ChorusWire<CM>>,
    ) {
        let (every, copies) = self.resend;
        for copy in 0..=copies {
            for to in out.peers().to_vec() {
                out.send_after(every * copy, to, message.clone());
            }
        }
    }

    fn vote<CM: Clone>(&self, slot: Slot, out: &mut Outbox<ChorusWire<CM>>) {
        let Ok(proposers) = self.epoch_handle.proposers_at(slot) else {
            return;
        };
        let mut entries = vec![Entry::Negative; proposers.num_lanes()];
        let lane = match self.target {
            Target::Lane(lane) => Some(lane),
            Target::Own => proposers.lane_of(&self.me),
            Target::Other => proposers
                .iter()
                .find(|(_, proposer)| proposer.is_some_and(|proposer| proposer != self.me))
                .map(|(lane, _)| lane),
        };
        if let Some((lane, proposer)) =
            lane.and_then(|lane| proposers.proposer(lane).map(|proposer| (lane, proposer)))
        {
            let pid = mock_pid(proposer, slot, lane);
            entries[usize::from(lane)] = Entry::Positive(pid);
            if proposer == self.me {
                let payload = mock_payload(self.me, slot, lane);
                let header = mock_header(self.me, slot, lane, &payload);
                self.broadcast(SimMessage::Da(DaAnnouncement { lane, header }), out);
            }
        }
        self.broadcast(wire(signed_batch_vote(slot, entries, &self.key)), out);
    }
}

impl<CM: Clone + Send> Behaviour<ChorusWire<CM>> for PositiveForEverything {
    fn on_send(
        &mut self,
        _now: Timestamp,
        to: NodeId,
        message: SimMessage<ChorusWire<CM>>,
        out: &mut Outbox<ChorusWire<CM>>,
    ) {
        let fast_path = matches!(
            &message,
            SimMessage::Cadence(CadenceMessage::Slot(
                ChorusMessage::FastCommitVote(_)
                    | ChorusMessage::FastBlock(_)
                    | ChorusMessage::FastCommitQc(_)
            ))
        );
        if batch_vote(&message).is_none() && !(self.withhold_fast_path && fast_path) {
            out.send(to, message);
        }
    }

    fn next_wake(&self) -> Option<Timestamp> {
        Some((self.deadline_of)(self.next))
    }

    fn on_wake(&mut self, now: Timestamp, out: &mut Outbox<ChorusWire<CM>>) {
        while (self.deadline_of)(self.next) <= now {
            self.vote(self.next, out);
            self.next = Slot(self.next.0 + 1);
        }
    }
}
